use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::Read,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::{
    ApiError, CreateTorrentOptions, FileInfos, ManagedTorrent, ManagedTorrentShared, PieceSelector,
    api::TorrentIdOrHash,
    api_error::WithStatus,
    bitv_factory::{BitVFactory, NonPersistentBitVFactory},
    create_torrent,
    create_torrent_file::CreateTorrentResult,
    dht_utils::{ReadMetainfoResult, read_metainfo_from_peer_receiver},
    ip_ranges::IpRanges,
    limits::{Limits, LimitsConfig},
    listen::{Accept, ListenerOptions},
    merge_streams::merge_streams,
    peer_connection::PeerConnectionOptions,
    read_buf::ReadBuf,
    session_persistence::{
        MetadataUpdate, SessionPersistenceStore, json::JsonSessionPersistenceStore,
    },
    session_stats::SessionStats,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactoryExt, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
    stream_connect::{
        ConnectionKind, ConnectionOptions, SocksProxyConfig, StreamConnector, StreamConnectorArgs,
    },
    torrent_state::{
        ManagedTorrentHandle, ManagedTorrentLocked, ManagedTorrentOptions, ManagedTorrentState,
        TorrentMetadata, TorrentStateLive, initializing::TorrentStateInitializing,
    },
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite, PeerStream},
};
use anyhow::{Context, bail};
use arc_swap::ArcSwapOption;
use bencode::bencode_serialize_to_writer;
use buffers::ByteBufOwned;
use bytes::Bytes;
use clone_to_owned::CloneToOwned;
use dht::{Dht, DhtBuilder, DhtConfig, DhtPersistenceConfig, Id20, PersistentDht, dht_listen_addr};
use futures::{
    FutureExt, Stream, StreamExt, TryFutureExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use http::StatusCode;
use itertools::Itertools;
use librqbit_core::{
    crate_version,
    directories::get_configuration_directory,
    magnet::Magnet,
    peer_id::generate_azereus_style,
    spawn_utils::{spawn_with_cancel_in, tracked},
    torrent_metainfo::{TorrentMetaV1Owned, ValidatedTorrentMetaV1Info},
};
use librqbit_lsd::{LocalServiceDiscovery, LocalServiceDiscoveryOptions};
use librqbit_utp::BindDevice;
use parking_lot::RwLock;
use peer_binary_protocol::Handshake;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};
use tokio_stream::StreamMap;
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};
use tracker_comms::{TrackerComms, UdpTrackerClient};

pub const SUPPORTED_SCHEMES: [&str; 3] = ["http:", "https:", "magnet:"];

pub type TorrentId = usize;

struct ParsedTorrentFile {
    meta: TorrentMetaV1Owned,
    torrent_bytes: Bytes,
}

fn torrent_from_bytes(bytes: Bytes) -> anyhow::Result<ParsedTorrentFile> {
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    Ok(ParsedTorrentFile {
        meta: parsed.clone_to_owned(Some(&bytes)),
        torrent_bytes: bytes,
    })
}

fn tracker_key(url: &url::Url) -> String {
    if url.scheme() == "udp" {
        let endpoint = &url[url::Position::BeforeHost..url::Position::BeforePath];
        format!("udp://{}", endpoint.to_ascii_lowercase())
    } else {
        url.as_str().to_owned()
    }
}

struct GatedResolver(Arc<librqbit_core::spawn_utils::NetworkGate>);

impl reqwest::dns::Resolve for GatedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let gate = self.0.clone();
        Box::pin(async move {
            let addresses = gate.resolve(name.as_str(), 0).await?;
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

fn supported_tracker(url: &url::Url, udp_available: bool) -> bool {
    match url.scheme() {
        "http" | "https" => url.has_host(),
        "udp" => udp_available && url.has_host() && url.port().is_some_and(|port| port != 0),
        _ => false,
    }
}

#[derive(Default)]
pub struct SessionDatabase {
    // Reserve identities without exposing unstarted handles to lookup or duplicate adds.
    pending: HashMap<TorrentId, Id20>,
    torrents: HashMap<TorrentId, ManagedTorrentHandle>,
}

impl SessionDatabase {
    fn add_torrent(&mut self, torrent: ManagedTorrentHandle, id: TorrentId) {
        self.torrents.insert(id, torrent);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Registration {
    Create,
    Restore(Id20),
}

// Admission is synchronous. The token bridges the gap between the stop
// check and spawning the worker. Only a result ever returns to the waiter.
struct PersistenceCommit {
    token: tokio_util::task::task_tracker::TaskTrackerToken,
    store: Arc<dyn SessionPersistenceStore>,
}

impl PersistenceCommit {
    fn spawn<T: Send + 'static, F: Future<Output = anyhow::Result<T>> + Send + 'static>(
        self,
        work: impl FnOnce(Arc<dyn SessionPersistenceStore>) -> F + Send + 'static,
    ) -> tokio::task::JoinHandle<anyhow::Result<T>> {
        let tasks = self.token.task_tracker().clone();
        tasks.spawn(tracked(tasks.clone(), async move {
            let _token = self.token;
            work(self.store).await
        }))
    }
}

pub struct Session {
    // Core state and services
    pub(crate) db: RwLock<SessionDatabase>,
    next_id: AtomicUsize,
    pub(crate) bitv_factory: Arc<dyn BitVFactory>,
    spawner: BlockingSpawner,

    // Network
    peer_id: Id20,
    announce_port: Option<u16>,
    listen_addr: Option<SocketAddr>,
    // Replaced by set_dht. Torrents take the DHT when they start.
    dht: RwLock<Option<Dht>>,
    // Serializes set_dht, which awaits while starting a DHT.
    dht_change: tokio::sync::Mutex<()>,
    bind_device: Option<BindDevice>,
    pub(crate) connector: Arc<StreamConnector>,
    reqwest_client: reqwest::Client,
    http_tracker_client: reqwest::Client,
    udp_tracker_client: Option<UdpTrackerClient>,
    peer_info_buffers: Option<crate::peer_info_reader::PeerInfoBudget>,
    peer_info_check: Option<PeerInfoCheck>,
    pub(crate) network_gate: Option<Arc<librqbit_core::spawn_utils::NetworkGate>>,
    disable_trackers: bool,

    // Lifecycle management
    cancellation_token: CancellationToken,
    _cancellation_token_drop_guard: DropGuard,
    // Every task the session and its torrents spawn, so stop() can wait for
    // them to end.
    pub(crate) tasks: TaskTracker,

    // Runtime settings
    output_folder: PathBuf,
    peer_opts: PeerConnectionOptions,
    default_storage_factory: Option<BoxStorageFactory>,
    persistence: Option<Arc<dyn SessionPersistenceStore>>,
    trackers: watch::Sender<HashSet<url::Url>>,

    lsd: Option<LocalServiceDiscovery>,

    // Limits and throttling
    pub(crate) concurrent_initialize_semaphore: Arc<tokio::sync::Semaphore>,
    pub ratelimits: Limits,

    pub blocklist: IpRanges,
    pub allowlist: Option<IpRanges>,

    // Monitoring / tracing / logging
    pub(crate) stats: Arc<SessionStats>,
    root_span: Option<tracing::Span>,

    // Feature flags
    #[cfg(feature = "disable-upload")]
    _disable_upload: bool,
    pub ipv4_only: bool,
    pub peer_limit: Option<usize>,
    client_name_and_version: String,
}

/// A 40 character hex string is a v1 info hash. Checking the length alone
/// also matches URLs that happen to be 40 characters long, such as
/// https://nyaa.si/download/1234567.torrent.
fn is_bare_info_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn torrent_from_url(
    reqwest_client: &reqwest::Client,
    url: &str,
) -> anyhow::Result<ParsedTorrentFile> {
    let response = reqwest_client
        .get(url)
        .send()
        .await
        .context("error downloading torrent metadata")?;
    if !response.status().is_success() {
        bail!("GET {} returned {}", url, response.status())
    }
    let b = response
        .bytes()
        .await
        .with_context(|| format!("error reading response body from {url}"))?;
    torrent_from_bytes(b).context("error decoding torrent")
}

fn compute_only_files_regex<ByteBuf: AsRef<[u8]>>(
    torrent: &ValidatedTorrentMetaV1Info<ByteBuf>,
    filename_re: &str,
) -> anyhow::Result<Vec<usize>> {
    let filename_re = regex::Regex::new(filename_re).context("filename regex is incorrect")?;
    let mut only_files = Vec::new();
    for (idx, fd) in torrent.iter_file_details().enumerate() {
        let full_path = fd.filename.to_pathbuf();
        if filename_re.is_match(full_path.to_str().unwrap()) {
            only_files.push(idx);
        }
    }
    if only_files.is_empty() {
        bail!("none of the filenames match the given regex")
    }
    Ok(only_files)
}

fn compute_only_files(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    only_files: Option<Vec<usize>>,
    only_files_regex: Option<String>,
    list_only: bool,
) -> anyhow::Result<Option<Vec<usize>>> {
    match (only_files, only_files_regex) {
        (Some(_), Some(_)) => {
            bail!("only_files and only_files_regex are mutually exclusive");
        }
        (Some(only_files), None) => {
            let total_files = info.iter_file_lengths().count();
            for id in only_files.iter().copied() {
                if id >= total_files {
                    bail!("file id {} is out of range", id);
                }
            }
            Ok(Some(only_files))
        }
        (None, Some(filename_re)) => {
            let only_files = compute_only_files_regex(info, &filename_re)?;
            for (idx, fd) in info.iter_file_details().enumerate() {
                if !only_files.contains(&idx) {
                    continue;
                }
                if !list_only {
                    info!(filename=?fd.filename, "will download");
                }
            }
            Ok(Some(only_files))
        }
        (None, None) => Ok(None),
    }
}

/// Starts a DHT that runs until `token` is cancelled.
async fn start_dht(
    network_gate: Option<Arc<librqbit_core::spawn_utils::NetworkGate>>,
    config: DhtSessionConfig,
    ipv4_only: bool,
    bind_device: Option<&BindDevice>,
    token: CancellationToken,
) -> anyhow::Result<Dht> {
    if let Some(persistence_config) = config.persistence {
        PersistentDht::create(
            persistence_config,
            config.port,
            ipv4_only,
            config.bootstrap_addrs,
            Some(token),
            bind_device,
            network_gate,
        )
        .await
        .context("error initializing persistent DHT")
    } else {
        let listen_addr = dht_listen_addr(config.port, None, ipv4_only);
        DhtBuilder::with_config(DhtConfig {
            network_gate,
            bootstrap_addrs: config.bootstrap_addrs,
            cancellation_token: Some(token),
            bind_device,
            listen_addr: Some(listen_addr),
            ..Default::default()
        })
        .await
        .context("error initializing DHT")
    }
}

fn merge_two_optional_streams<T>(
    s1: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
    s2: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
) -> Option<BoxStream<'static, T>> {
    match (s1, s2) {
        (Some(s1), None) => Some(Box::pin(s1)),
        (None, Some(s2)) => Some(Box::pin(s2)),
        (Some(s1), Some(s2)) => Some(Box::pin(merge_streams(s1, s2))),
        (None, None) => None,
    }
}

/// Options for adding new torrents to the session.
//
// Serialize/deserialize is for Tauri.
#[derive(Default, Serialize, Deserialize)]
pub struct AddTorrentOptions {
    /// Start in paused state.
    #[serde(default)]
    pub paused: bool,
    /// A regex to only download files matching it.
    pub only_files_regex: Option<String>,
    /// An explicit list of file IDs to download.
    /// To see the file indices, run with "list_only".
    pub only_files: Option<Vec<usize>>,
    /// Allow writing on top of existing files, including when resuming a torrent.
    /// You probably want to set it, however for safety it's not default.
    ///
    /// Even when all the torrent pieces have been written, `overwrite` needs to
    /// be enabled in order to resume/seed the torrent.
    #[serde(default)]
    pub overwrite: bool,
    /// Only list the files in the torrent without starting it.
    #[serde(default)]
    pub list_only: bool,
    /// The output folder for the torrent. If not set, the session's default one will be used.
    pub output_folder: Option<String>,
    /// Sub-folder within session's default output folder. Will error if "output_folder" if also set.
    /// By default, multi-torrent files are downloaded to a sub-folder.
    pub sub_folder: Option<String>,
    /// Peer connection options, timeouts etc. If not set, session's defaults will be used.
    pub peer_opts: Option<PeerConnectionOptions>,

    /// Force a refresh interval for polling trackers.
    pub force_tracker_interval: Option<Duration>,

    #[serde(default)]
    pub disable_trackers: bool,

    #[serde(default)]
    pub ratelimits: LimitsConfig,

    /// Initial peers to start with.
    pub initial_peers: Option<Vec<SocketAddr>>,

    /// Max concurrent connected peers.
    pub peer_limit: Option<usize>,

    /// This is used to restore the session from serialized state.
    pub preferred_id: Option<usize>,

    #[serde(skip)]
    pub storage_factory: Option<BoxStorageFactory>,

    /// Additional trackers used once the torrent's verified metadata identifies it as public.
    pub trackers: Option<Vec<String>>,

    /// Decides which pieces to request first, in place of the readahead of streams.
    #[serde(skip)]
    pub piece_selector: Option<Arc<dyn PieceSelector>>,

    /// Don't upload this torrent: send peers no bitfield or `have` messages, keep them
    /// choked, and disconnect a peer that requests a piece anyway. The `disable-upload`
    /// feature's session option disables upload for every torrent.
    #[serde(default)]
    pub disable_upload: bool,

    /// The pieces the embedder knows the storage holds, as a bitfield in the order of
    /// the `bitfield` message (BEP 3), one bit per piece. The first check validates a
    /// sample of them, as it validates fastresume data, instead of hashing every piece,
    /// and falls back to the full check if any sampled piece fails or the bitfield has
    /// the wrong length. It takes the place of the session's fastresume data, and a
    /// torrent checked again after an error ignores it.
    #[serde(skip)]
    pub initial_pieces: Option<Vec<u8>>,
}

pub struct ListOnlyResponse {
    pub info_hash: Id20,
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub only_files: Option<Vec<usize>>,
    pub output_folder: PathBuf,
    pub seen_peers: Vec<SocketAddr>,
    pub torrent_bytes: Bytes,
}

#[allow(clippy::large_enum_variant)]
pub enum AddTorrentResponse {
    AlreadyManaged(TorrentId, ManagedTorrentHandle),
    ListOnly(ListOnlyResponse),
    /// The session accepted the registration. With persistence enabled, a new
    /// registration has committed to the store. Initialization can still fail
    /// or be interrupted by shutdown. See [`ManagedTorrent::wait_until_initialized`].
    Added(TorrentId, ManagedTorrentHandle),
}

impl AddTorrentResponse {
    pub fn into_handle(self) -> Option<ManagedTorrentHandle> {
        match self {
            Self::AlreadyManaged(_, handle) => Some(handle),
            Self::ListOnly(_) => None,
            Self::Added(_, handle) => Some(handle),
        }
    }
}

pub fn read_local_file_including_stdin(filename: &str) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    if filename == "-" {
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("error reading stdin")?;
    } else {
        std::fs::File::open(filename)
            .context("error opening")?
            .read_to_end(&mut buf)
            .context("error reading")?;
    }
    Ok(buf)
}

pub enum AddTorrent<'a> {
    Url(Cow<'a, str>),
    TorrentFileBytes(Bytes),
}

impl<'a> AddTorrent<'a> {
    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_cli_argument(path: &'a str) -> anyhow::Result<Self> {
        if SUPPORTED_SCHEMES.iter().any(|s| path.starts_with(s)) {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        if path.len() == 40 && !Path::new(path).exists() && Magnet::parse(path).is_ok() {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        Self::from_local_filename(path)
    }

    pub fn from_url(url: impl Into<Cow<'a, str>>) -> Self {
        Self::Url(url.into())
    }

    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::TorrentFileBytes(bytes.into())
    }

    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_local_filename(filename: &str) -> anyhow::Result<Self> {
        let file = read_local_file_including_stdin(filename)
            .with_context(|| format!("error reading local file {filename:?}"))?;
        Ok(Self::TorrentFileBytes(file.into()))
    }

    pub fn into_bytes(self) -> Bytes {
        match self {
            Self::Url(s) => s.into_owned().into_bytes().into(),
            Self::TorrentFileBytes(b) => b,
        }
    }
}

pub enum SessionPersistenceConfig {
    /// Store the JSON snapshot and sidecar files in this folder or the OS-specific default.
    Json { folder: Option<PathBuf> },
    #[cfg(feature = "postgres")]
    Postgres { connection_string: String },
}

impl SessionPersistenceConfig {
    pub fn default_json_persistence_folder() -> anyhow::Result<PathBuf> {
        let dir = get_configuration_directory("session")?;
        Ok(dir.data_dir().to_owned())
    }
}

/// Configuration for the DHT subsystem.
/// Set to `None` in `SessionOptions::dht` to disable DHT entirely.
pub struct DhtSessionConfig {
    /// Bootstrap nodes (host:port or ip:port). Uses built-in defaults if None.
    pub bootstrap_addrs: Option<Vec<String>>,
    /// The DHT listen port. Priority: this explicit port -> persisted port
    /// (when persistence is enabled) -> random. The bind IP is derived from
    /// `SessionOptions::ipv4_only` (`0.0.0.0` if true, `[::]` otherwise).
    /// Use `SessionOptions::bind_device_name` to scope the bind to a specific
    /// network interface.
    pub port: Option<u16>,
    /// Persistence behavior. If None, persistence is disabled.
    pub persistence: Option<DhtPersistenceConfig>,
}

impl Default for DhtSessionConfig {
    fn default() -> Self {
        Self {
            bootstrap_addrs: None,
            port: None,
            persistence: Some(DhtPersistenceConfig::default()),
        }
    }
}

/// Inspect verified BEP 9 info bytes before allocating files and path components.
pub type PeerInfoCheck = Arc<dyn Fn(&[u8]) -> anyhow::Result<()> + Send + Sync>;

pub struct SessionOptions {
    #[cfg(test)]
    pub(crate) no_udp_client: bool,
    /// Control peer and discovery traffic with a shared admission gate.
    /// Install a resolver on the gate for hostnames. Restore requires local
    /// metadata because startup cannot wait for permission to resolve magnets.
    ///
    /// Gated sessions require TCP and disable local service discovery. They
    /// reject incoming listeners, proxies, IP list URLs and PostgreSQL persistence.
    /// Add torrents from bytes or magnets. Direct HTTP and HTTPS torrent URLs
    /// are rejected even when the gate is open.
    pub network_gate: Option<Arc<librqbit_core::spawn_utils::NetworkGate>>,
    /// Reject a magnet lookup before decoding the first hash-verified response.
    pub peer_info_check: Option<PeerInfoCheck>,
    /// Shared limit for concurrent BEP 9 downloads across all magnet lookups.
    pub peer_info_buffer_bytes: Option<usize>,
    /// DHT configuration. Set to None to disable DHT entirely.
    /// Defaults to DHT enabled with persistence.
    pub dht: Option<DhtSessionConfig>,

    /// What network device to bind to for DHT, BT-UDP, BT-TCP, trackers and LSD.
    /// On OSX will use IP(V6)_BOUND_IF, on Linux will use SO_BINDTODEVICE.
    pub bind_device_name: Option<String>,

    /// Disable tracker communication
    pub disable_trackers: bool,

    /// Use saved bitfields to speed up restarts. Requires session persistence.
    pub fastresume: bool,

    /// Restore registrations at startup and save changes as they occur.
    /// The JSON backend writes snapshots. PostgreSQL updates individual rows.
    /// Disabled by default.
    pub persistence: Option<SessionPersistenceConfig>,

    /// The peer ID to use. If not specified, a random one will be generated.
    pub peer_id: Option<Id20>,

    /// Options for listening on TCP and/or uTP for incoming connections.
    pub listen: Option<ListenerOptions>,
    /// Options for connecting to peers (for outgoing connections).
    pub connect: Option<ConnectionOptions>,

    pub default_storage_factory: Option<BoxStorageFactory>,

    pub cancellation_token: Option<CancellationToken>,

    /// how many concurrent torrent initializations can happen
    pub concurrent_init_limit: Option<usize>,

    /// How many blocking threads does the tokio runtime have.
    /// Will limit blocking work to that number to avoid starving the runtime.
    pub runtime_worker_threads: Option<usize>,

    /// the root span to use. If not set will be None.
    pub root_span: Option<tracing::Span>,

    pub ratelimits: LimitsConfig,

    pub blocklist_url: Option<String>,
    pub allowlist_url: Option<String>,

    /// Additional trackers used once a torrent's verified metadata identifies it as public.
    pub trackers: HashSet<url::Url>,

    /// Default peer limit per torrent.
    pub peer_limit: Option<usize>,

    #[cfg(feature = "disable-upload")]
    pub disable_upload: bool,

    /// Disable LSD multicast
    pub disable_local_service_discovery: bool,

    /// Force IPv4 only.
    pub ipv4_only: bool,

    /// Override the client name and version used in User-Agent headers and
    /// peer extended handshakes. Defaults to "rqbit X.Y.Z".
    pub client_name_and_version: Option<String>,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            dht: Some(DhtSessionConfig::default()),
            bind_device_name: None,
            network_gate: None,
            peer_info_check: None,
            peer_info_buffer_bytes: None,
            #[cfg(test)]
            no_udp_client: false,
            disable_trackers: false,
            fastresume: false,
            persistence: None,
            peer_id: None,
            listen: None,
            connect: None,
            default_storage_factory: None,
            cancellation_token: None,
            concurrent_init_limit: None,
            runtime_worker_threads: None,
            root_span: None,
            ratelimits: LimitsConfig::default(),
            blocklist_url: None,
            allowlist_url: None,
            trackers: HashSet::new(),
            peer_limit: None,
            #[cfg(feature = "disable-upload")]
            disable_upload: false,
            disable_local_service_discovery: false,
            ipv4_only: false,
            client_name_and_version: None,
        }
    }
}

fn torrent_file_from_info_bytes(info_bytes: &[u8], trackers: &[url::Url]) -> anyhow::Result<Bytes> {
    #[derive(Serialize)]
    struct Tmp<'a> {
        announce: &'a str,
        #[serde(rename = "announce-list")]
        announce_list: &'a [&'a [url::Url]],
        info: bencode::raw_value::RawValue<&'a [u8]>,
    }

    let mut w = Vec::new();
    let v = Tmp {
        info: bencode::raw_value::RawValue(info_bytes),
        announce: trackers.first().map(|s| s.as_str()).unwrap_or(""),
        announce_list: &[trackers],
    };
    bencode_serialize_to_writer(&v, &mut w)?;
    Ok(w.into())
}

pub(crate) struct CheckedIncomingConnection {
    pub kind: ConnectionKind,
    pub addr: SocketAddr,
    pub reader: BoxAsyncReadVectored,
    pub writer: BoxAsyncWrite,
    pub read_buf: ReadBuf,
    pub handshake: Handshake,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TorrentPrivacy {
    Unknown,
    Public,
    Private,
}

impl TorrentPrivacy {
    fn from_metadata(metadata: Option<&TorrentMetadata>) -> Self {
        match metadata {
            None => Self::Unknown,
            Some(metadata) if metadata.info.info().private => Self::Private,
            Some(_) => Self::Public,
        }
    }
}

struct InternalAddResult {
    info_hash: Id20,
    metadata: Option<TorrentMetadata>,
    trackers: Vec<url::Url>,
    name: Option<String>,
}

impl Session {
    /// Create a new session with default options.
    /// The passed in folder will be used as a default unless overridden per torrent.
    /// DHT is enabled by default. Incoming peer connections require an explicit listener.
    #[inline(never)]
    pub fn new(default_output_folder: PathBuf) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        Self::new_with_opts(default_output_folder, SessionOptions::default())
    }

    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    pub fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// Create a new session with options.
    #[inline(never)]
    pub fn new_with_opts(
        default_output_folder: PathBuf,
        mut opts: SessionOptions,
    ) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        // The listeners, the DHT, and the tracker clients spawn their tasks
        // while the session is created; the scope tracks them.
        let tasks = TaskTracker::new();
        tracked(tasks.clone(), async move {
            if opts.network_gate.is_some() {
                // Reject unsupported paths before starting any sockets or workers.
                #[cfg(feature = "postgres")]
                anyhow::ensure!(
                    !matches!(&opts.persistence, Some(SessionPersistenceConfig::Postgres { .. })),
                    "gated sessions cannot use PostgreSQL persistence"
                );
                anyhow::ensure!(opts.listen.is_none(), "gated sessions cannot accept incoming peers");
                anyhow::ensure!(opts.blocklist_url.is_none() && opts.allowlist_url.is_none(), "gated sessions cannot fetch IP lists");
                anyhow::ensure!(opts.connect.as_ref().is_none_or(|c| c.proxy_url.is_none()), "gated sessions cannot use a proxy");
                anyhow::ensure!(opts.connect.as_ref().is_none_or(|c| c.enable_tcp), "gated sessions require TCP");
                opts.disable_local_service_discovery = true;
            }
            let peer_id = opts
                .peer_id
                .unwrap_or_else(|| generate_azereus_style(*b"rQ", crate_version!()));
            let token = opts.cancellation_token.take().unwrap_or_default();
            // Workers can start before construction finishes. Cancel them on
            // every error or dropped startup future, including during restore.
            let startup = token.clone().drop_guard();
            opts.network_gate = opts.network_gate.map(|gate| Arc::new(gate.for_session(token.clone())));

            #[cfg(feature = "disable-upload")]
            if opts.disable_upload {
                warn!("uploading disabled");
            }

            let bind_device = match opts.bind_device_name.as_ref() {
                Some(name) => Some(
                    BindDevice::new_from_name(name)
                        .with_context(|| format!("error creating bind device {name}"))?,
                ),
                None => None,
            };

            let listen_result = if let Some(listen_opts) = opts.listen.take() {
                Some(
                    listen_opts
                        .start(
                            opts.root_span.as_ref().and_then(|s| s.id()),
                            token.child_token(),
                            bind_device.as_ref(),
                        )
                        .await
                        .context("error starting listeners")?,
                )
            } else {
                None
            };

            let dht = match opts.dht.take() {
                Some(dht_config) => Some(
                    start_dht(
                        opts.network_gate.clone(),
                        dht_config,
                        opts.ipv4_only,
                        bind_device.as_ref(),
                        token.child_token(),
                    )
                    .await?,
                ),
                None => None,
            };
            let peer_opts = opts
                .connect
                .as_ref()
                .and_then(|p| p.peer_opts)
                .unwrap_or_default();

            async fn persistence_factory(
                opts: &SessionOptions,
                spawner: BlockingSpawner,
            ) -> anyhow::Result<(
                Option<Arc<dyn SessionPersistenceStore>>,
                Arc<dyn BitVFactory>,
            )> {
                macro_rules! make_result {
                    ($store:expr) => {
                        if opts.fastresume {
                            Ok((Some($store.clone()), $store))
                        } else {
                            Ok((Some($store), Arc::new(NonPersistentBitVFactory {})))
                        }
                    };
                }

                match &opts.persistence {
                    Some(SessionPersistenceConfig::Json { folder }) => {
                        let folder = match folder.as_ref() {
                            Some(f) => f.clone(),
                            None => SessionPersistenceConfig::default_json_persistence_folder()?,
                        };

                        let s = Arc::new(
                            JsonSessionPersistenceStore::new(folder, spawner)
                                .await
                                .context("error initializing JsonSessionPersistenceStore")?,
                        );

                        make_result!(s)
                    }
                    #[cfg(feature = "postgres")]
                    Some(SessionPersistenceConfig::Postgres { connection_string }) => {
                        use crate::session_persistence::postgres::PostgresSessionStorage;
                        let p = Arc::new(PostgresSessionStorage::new(connection_string).await?);
                        make_result!(p)
                    }
                    None => Ok((None, Arc::new(NonPersistentBitVFactory {}))),
                }
            }

            const DEFAULT_BLOCKING_THREADS_IF_NOT_SET: usize = 8;
            let spawner = BlockingSpawner::new(
                opts.runtime_worker_threads
                    .unwrap_or(DEFAULT_BLOCKING_THREADS_IF_NOT_SET),
            );

            let (persistence, bitv_factory) = persistence_factory(&opts, spawner.clone())
                .await
                .context("error initializing session persistence store")?;

            let proxy_url = opts.connect.as_ref().and_then(|s| s.proxy_url.as_ref());
            let proxy_config = match proxy_url {
                Some(pu) => Some(
                    SocksProxyConfig::parse(pu)
                        .with_context(|| format!("error parsing proxy url {pu}"))?,
                ),
                None => None,
            };

            let client_name_and_version = opts
                .client_name_and_version
                .unwrap_or_else(|| crate::client_name_and_version().to_owned());

            let http_client_builder = || -> anyhow::Result<reqwest::ClientBuilder> {
                let builder = if let Some(proxy_url) = proxy_url {
                    let proxy = reqwest::Proxy::all(proxy_url)
                        .context("error creating socks5 proxy for HTTP")?;
                    reqwest::Client::builder().proxy(proxy)
                } else {
                    #[allow(unused_mut)]
                    let mut b = reqwest::Client::builder();
                    #[cfg(not(windows))]
                    if let Some(bd) = opts.bind_device_name.as_ref() {
                        b = b.interface(bd);
                    }
                    b
                };

                Ok(builder.user_agent(&client_name_and_version))
            };
            let reqwest_client = http_client_builder()?
                .build()
                .context("error building HTTP(S) client")?;
            // An announce URL can carry credentials in its path or query.
            let mut tracker_builder = http_client_builder()?.referer(false);
            if let Some(gate) = &opts.network_gate {
                tracker_builder = tracker_builder.no_proxy().dns_resolver(GatedResolver(gate.clone()));
                // An isolated request cannot lend its driver to a later runtime.
                tracker_builder = tracker_builder.pool_max_idle_per_host(0).timeout(Duration::from_secs(30));
            }
            let http_tracker_client = tracker_builder.build()
                .context("error building HTTP(S) tracker client")?;

            let stream_connector = Arc::new(
                StreamConnector::new(StreamConnectorArgs {
                    enable_tcp: opts.connect.as_ref().map(|c| c.enable_tcp).unwrap_or(true),
                    socks_proxy_config: proxy_config,
                    utp_socket: listen_result.as_ref().and_then(|l| l.utp_socket.clone()),
                    bind_device: bind_device.clone(),
                    ipv4_only: opts.ipv4_only,
                })
                .await
                .context("error creating stream connector")?,
            );

            let blocklist = if let Some(blocklist_url) = opts.blocklist_url {
                info!(url = blocklist_url, "loading p2p blocklist");
                let bl = IpRanges::load_from_url(&reqwest_client, &blocklist_url)
                    .await
                    .with_context(|| format!("error reading blocklist from {blocklist_url}"))?;
                info!(len = bl.len(), "loaded blocklist");
                bl
            } else {
                IpRanges::default()
            };

            let allowlist = if let Some(allowlist_url) = opts.allowlist_url {
                info!(url = allowlist_url, "loading p2p allowlist");
                let al = IpRanges::load_from_url(&reqwest_client, &allowlist_url)
                    .await
                    .with_context(|| format!("error reading allowlist from {allowlist_url}"))?;
                info!(len = al.len(), "loaded allowlist");
                Some(al)
            } else {
                None
            };

            let udp_tracker_client = match UdpTrackerClient::new(
                token.clone(),
                opts.network_gate.clone(),
                bind_device.as_ref(),
            ).await {
                Ok(client) => Some(client),
                Err(_) if opts.network_gate.is_some() && bind_device.is_some() => {
                    warn!("UDP tracker binding unavailable; leaving UDP trackers disabled");
                    None
                }
                Err(error) => return Err(error.context("error creating UDP tracker client")),
            };

            #[cfg(test)]
            let udp_tracker_client = udp_tracker_client.filter(|_| !opts.no_udp_client);

            let lsd = {
                if opts.disable_local_service_discovery {
                    None
                } else {
                    LocalServiceDiscovery::new(LocalServiceDiscoveryOptions {
                        cancel_token: token.clone(),
                        bind_device: bind_device.as_ref(),
                        ..Default::default()
                    })
                    .await
                    .inspect_err(|e| warn!("error starting local service discovery: {e:#}"))
                    .ok()
                }
            };

            let session = Arc::new(Self {
                persistence,
                bitv_factory,
                peer_id,
                dht: RwLock::new(dht),
                dht_change: tokio::sync::Mutex::new(()),
                bind_device: bind_device.clone(),
                peer_opts,
                spawner: spawner.clone(),
                output_folder: default_output_folder,
                next_id: AtomicUsize::new(0),
                db: RwLock::new(Default::default()),
                _cancellation_token_drop_guard: token.clone().drop_guard(),
                cancellation_token: token,
                tasks,
                announce_port: listen_result.as_ref().and_then(|l| l.announce_port),
                listen_addr: listen_result.as_ref().map(|l| l.addr),
                default_storage_factory: opts.default_storage_factory,
                reqwest_client,
                http_tracker_client,
                connector: stream_connector,
                root_span: opts.root_span,
                stats: Arc::new(SessionStats::new()),
                // Restored checks cannot mutate storage until startup succeeds.
                concurrent_initialize_semaphore: Arc::new(tokio::sync::Semaphore::new(0)),
                udp_tracker_client,
                network_gate: opts.network_gate,
                peer_info_check: opts.peer_info_check,
                peer_info_buffers: opts.peer_info_buffer_bytes.map(crate::peer_info_reader::PeerInfoBudget::new),
                ratelimits: Limits::new(opts.ratelimits),
                ipv4_only: opts.ipv4_only,
                trackers: watch::Sender::new(opts.trackers),
                disable_trackers: opts.disable_trackers,
                peer_limit: opts.peer_limit,
                client_name_and_version,

                #[cfg(feature = "disable-upload")]
                _disable_upload: opts.disable_upload,
                blocklist,
                allowlist,
                lsd,
            });

            if let Some(mut listen) = listen_result {
                if let Some(tcp) = listen.tcp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "tcp_listen", addr = ?listen.addr),
                        "tcp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(tcp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                if let Some(utp) = listen.utp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "utp_listen", addr = ?listen.addr),
                        "utp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(utp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                if listen.enable_upnp_port_forwarding
                    && let Some(announce_port) = listen.announce_port
                {
                    info!(port = announce_port, "starting UPnP port forwarder");
                    let bind_device = bind_device.clone();
                    session.spawn(
                        debug_span!(parent: session.rs(), "upnp_forward", port = announce_port),
                        "upnp_forward",
                        Self::task_upnp_port_forwarder(announce_port, bind_device),
                    );
                }
            }

            if let Some(persistence) = session.persistence.as_ref() {
                info!("will use {persistence:?} for session persistence");

                let mut repairs = Vec::new();
                let mut persisted = Vec::new();
                let mut ps = persistence.stream_all().await?;
                let mut added_all = false;
                let mut futs = FuturesUnordered::new();

                while !added_all || !futs.is_empty() {
                    // NOTE: this closure exists purely to workaround rustfmt screwing up when inlining it.
                    let add_torrent_span = |info_hash: &Id20| -> tracing::Span {
                        debug_span!(parent: session.rs(), "add_torrent", info_hash=?info_hash)
                    };
                    tokio::select! {
                        Some(res) = futs.next(), if !futs.is_empty() => {
                            if let Err(e) = res {
                                error!("error adding torrent to session: {e:#}");
                            }
                        }
                        st = ps.next(), if !added_all => {
                            match st {
                                Some(st) => {
                                    let (id, st) = st?;
                                    let span = add_torrent_span(st.info_hash());
                                    let expected = *st.info_hash();
                                    persisted.push((id, expected));
                                    let repair = persistence.needs_repair(&st);
                                    let (add_torrent, mut opts) = match st.into_add_torrent() {
                                        Ok(add) => add,
                                        Err(e) => {
                                            error!(parent: &span, id, "error preparing torrent for restore: {e:#}");
                                            continue;
                                        }
                                    };
                                    // Gated callers may not open admission until construction
                                    // returns. Never resolve a missing sidecar during startup.
                                    anyhow::ensure!(
                                        session.network_gate.is_none() || !matches!(add_torrent, AddTorrent::Url(_)),
                                        "cannot restore torrent {id} without local metadata in a gated session"
                                    );
                                    opts.preferred_id = Some(id);
                                    if repair {
                                        repairs.push(id);
                                    }
                                    let fut = session.register(add_torrent, Some(opts), Registration::Restore(expected));
                                    let fut = fut.instrument(span);
                                    futs.push(fut);
                                },
                                None => added_all = true
                            };
                        }
                    };
                }
                #[cfg(test)]
                if let Ok(barrier) = crate::session_persistence::json::STORE_BARRIER.try_with(Clone::clone)
                    && barrier.point == Some(crate::session_persistence::json::StorePoint::Restore)
                {
                    barrier.entered.notify_one();
                    barrier.release.cancelled().await;
                }
                // Unrestorable rows still own both identities. A later add
                // must not overwrite their metadata or create a second row
                // sharing a sidecar. Retry restore on the next session open.
                {
                    let mut db = session.db.write();
                    for (id, hash) in persisted {
                        if !db.torrents.contains_key(&id) {
                            db.pending.insert(id, hash);
                        }
                    }
                }
                // No await or fallible construction after this point. A
                // canceled constructor cannot leave detached repair writes.
                for id in repairs {
                    if let Some(handle) = session.get(TorrentIdOrHash::Id(id)) {
                        session.repair_registration(handle);
                    }
                }
            }

            session.start_speed_estimator_updater();
            startup.disarm();
            session.concurrent_initialize_semaphore.add_permits(opts.concurrent_init_limit.unwrap_or(3));

            Ok(session)
        })
        .boxed()
    }

    async fn check_incoming_connection(
        self: Arc<Self>,
        addr: SocketAddr,
        kind: ConnectionKind,
        mut reader: BoxAsyncReadVectored,
        writer: BoxAsyncWrite,
    ) -> anyhow::Result<(Arc<TorrentStateLive>, CheckedIncomingConnection)> {
        let rwtimeout = self
            .peer_opts
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let incoming_ip = addr.ip();
        if self.blocklist.has(incoming_ip) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            bail!("Incoming ip {incoming_ip} is in blocklist");
        }
        if self.allowlist.as_ref().is_some_and(|l| !l.has(incoming_ip)) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            bail!("Incoming ip {incoming_ip} is not in allowlist");
        }

        let mut read_buf = ReadBuf::new();
        let h = read_buf
            .read_handshake(&mut reader, rwtimeout)
            .await
            .context("error reading handshake")?;
        trace!("received handshake from {addr}: {:?}", h);

        if h.peer_id == self.peer_id {
            bail!("seems like we are connecting to ourselves, ignoring");
        }

        let (id, torrent) = self
            .db
            .read()
            .torrents
            .iter()
            .find(|(_, t)| t.info_hash() == h.info_hash)
            .map(|(id, t)| (*id, t.clone()))
            .with_context(|| format!("didn't find a matching torrent {:?}", h.info_hash))?;

        let live = torrent
            .live_wait_initializing(Duration::from_secs(5))
            .await
            .with_context(|| format!("torrent {id} is not live, ignoring connection"))?;

        Ok((
            live,
            CheckedIncomingConnection {
                addr,
                reader,
                writer,
                kind,
                handshake: h,
                read_buf,
            },
        ))
    }

    async fn task_listener<A: Accept>(
        self: Arc<Self>,
        l: A,
        max_pending_incoming_handshake_checks: usize,
    ) -> anyhow::Result<()> {
        let mut futs = FuturesUnordered::new();
        let session = Arc::downgrade(&self);
        drop(self);

        loop {
            tokio::select! {
                r = l.accept(), if futs.len() < max_pending_incoming_handshake_checks => {
                    match r {
                        Ok((addr, (read, write))) => {
                            trace!("accepted connection from {addr}");
                            let session = session.upgrade().context("session is dead")?;
                            let span = debug_span!(parent: session.rs(), "incoming", addr=%addr);
                            futs.push(
                                session.check_incoming_connection(addr, A::KIND, Box::new(read), Box::new(write))
                                    .map_err(|e| {
                                        debug!("error checking incoming connection: {e:#}");
                                        e
                                    })
                                    .instrument(span)
                            );
                        }
                        Err(e) => {
                            warn!("error accepting: {e:#}");
                            // Whatever is the reason, ensure we are not stuck trying to
                            // accept indefinitely.
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            continue
                        }
                    }
                },
                // A failed check must match too: a pattern that does not match
                // disables the branch until the next accept, stalling every
                // check that completes meanwhile. The failure is logged above.
                Some(checked) = futs.next(), if !futs.is_empty() => {
                    let Ok((live, checked)) = checked else {
                        continue;
                    };
                    let (addr, kind) = (checked.addr, checked.kind);
                    if let Err(e) = live.add_incoming_peer(checked) {
                        warn!(?addr, ?kind, "error handing over incoming connection: {e:#}");
                    }
                },
                else => continue,
            }
        }
    }

    async fn task_upnp_port_forwarder(
        port: u16,
        bind_device: Option<BindDevice>,
    ) -> anyhow::Result<()> {
        let pf = librqbit_upnp::UpnpPortForwarder::new(vec![port], None, bind_device)?;
        pf.run_forever().await
    }

    pub fn get_dht(&self) -> Option<Dht> {
        self.dht.read().clone()
    }

    /// Starts the DHT with `config`, replacing a running one, or stops it
    /// with `None`. Stopping ends the DHT's peer searches at once, including
    /// those of running torrents, which keep their other peer sources. A
    /// started DHT serves torrents as they start: when they are added or
    /// unpaused.
    pub async fn set_dht(self: &Arc<Self>, config: Option<DhtSessionConfig>) -> anyhow::Result<()> {
        let task = {
            // Serialize admission with terminal stop, but never let an
            // abandoned caller hold the transition lock during shutdown.
            let _admission = self.dht.read();
            anyhow::ensure!(!self.cancellation_token.is_cancelled(), "session stopped");
            let session = self.clone();
            self.tasks.spawn(tracked(self.tasks.clone(), async move {
                session.replace_dht(config).await
            }))
        };
        task.await?
    }

    async fn replace_dht(&self, config: Option<DhtSessionConfig>) -> anyhow::Result<()> {
        let _change = self.dht_change.lock().await;
        anyhow::ensure!(!self.cancellation_token.is_cancelled(), "session stopped");
        if let Some(previous) = self.get_dht() {
            previous.stop_and_wait().await;
            self.dht.write().take();
        }
        anyhow::ensure!(!self.cancellation_token.is_cancelled(), "session stopped");
        let Some(config) = config else {
            return Ok(());
        };
        let dht = tracked(
            self.tasks.clone(),
            start_dht(
                self.network_gate.clone(),
                config,
                self.ipv4_only,
                self.bind_device.as_ref(),
                self.cancellation_token.child_token(),
            ),
        )
        .await?;
        let mut current = self.dht.write();
        anyhow::ensure!(!self.cancellation_token.is_cancelled(), "session stopped");
        *current = Some(dht);
        Ok(())
    }

    fn merge_peer_opts(&self, other: Option<PeerConnectionOptions>) -> PeerConnectionOptions {
        let other = match other {
            Some(o) => o,
            None => self.peer_opts,
        };
        PeerConnectionOptions {
            connect_timeout: other.connect_timeout.or(self.peer_opts.connect_timeout),
            read_write_timeout: other
                .read_write_timeout
                .or(self.peer_opts.read_write_timeout),
            keep_alive_interval: other
                .keep_alive_interval
                .or(self.peer_opts.keep_alive_interval),
            max_request_window: other
                .max_request_window
                .or(self.peer_opts.max_request_window),
            request_stall_timeout: other
                .request_stall_timeout
                .or(self.peer_opts.request_stall_timeout),
        }
    }

    /// Spawn a task in the context of the session.
    #[track_caller]
    pub fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel_in(
            &self.tasks,
            span,
            name,
            self.cancellation_token.clone(),
            fut,
        );
    }

    pub(crate) fn rs(&self) -> Option<tracing::Id> {
        self.root_span.as_ref().and_then(|s| s.id())
    }

    /// Stop the session and all managed tasks.
    pub async fn stop(&self) {
        // Fence publication before taking the snapshot. Pending magnets
        // have no registration yet and must observe shutdown independently.
        self.cancellation_token.cancel();
        self.dht.write().take();
        let torrents = self
            .db
            .read()
            .torrents
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for torrent in torrents {
            // A caller may have stopped polling with the lifecycle mutex
            // held. Terminal shutdown uses the state lock directly. Start
            // checks cancellation under that same lock before reopening.
            if let Err(e) = torrent.pause_and_drain().await {
                debug!("error pausing torrent: {e:#}");
            }
            // The session joins the JSON fastresume writer below. Its sender
            // can outlive shutdown in a paused or partially deleted handle.
            torrent.with_quiesced_state_mut(|state| {
                if let ManagedTorrentState::Paused(paused) = state {
                    paused.chunk_tracker.get_have_pieces_mut().finish();
                }
            });
        }
        // Join canceled workers as well as admitted persistence operations
        // and final bitfield writes that run to completion after cancellation.
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Run a callback given the currently managed torrents.
    pub fn with_torrents<R>(
        &self,
        callback: impl Fn(&mut dyn Iterator<Item = (TorrentId, &ManagedTorrentHandle)>) -> R,
    ) -> R {
        callback(&mut self.db.read().torrents.iter().map(|(id, t)| (*id, t)))
    }

    /// Add a torrent to the session.
    #[inline(never)]
    pub fn add_torrent<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        self.register(add, opts, Registration::Create)
    }

    fn register<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
        registration: Registration,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        let fut = async move {
            self.ensure_running()?;
            let mut opts = opts.unwrap_or_default();
            let add_res = match add {
                AddTorrent::Url(magnet)
                    if magnet.starts_with("magnet:") || is_bare_info_hash(&magnet) =>
                {
                    let magnet = Magnet::parse(&magnet)
                        .context("provided path is not a valid magnet URL")?;
                    let info_hash = magnet
                        .as_id20()
                        .context("magnet link didn't contain a BTv1 infohash")?;
                    if let Some(so) = magnet.get_select_only() {
                        // Only overwrite opts.only_files if user didn't specify
                        if opts.only_files.is_none() {
                            opts.only_files = Some(so);
                        }
                    }

                    InternalAddResult {
                        info_hash,
                        trackers: magnet
                            .trackers
                            .into_iter()
                            .filter_map(|t| url::Url::parse(&t).ok())
                            .collect(),
                        metadata: None,
                        name: magnet.name,
                    }
                }
                other => {
                    let torrent = match other {
                        AddTorrent::Url(url)
                            if url.starts_with("http://") || url.starts_with("https://") =>
                        {
                            anyhow::ensure!(
                                self.network_gate.is_none(),
                                "gated sessions require torrent bytes or a magnet"
                            );
                            torrent_from_url(&self.reqwest_client, &url).await?
                        }
                        AddTorrent::Url(url) => {
                            bail!(
                                "unsupported URL {:?}. Supporting magnet:, http:, and https",
                                url
                            )
                        }
                        AddTorrent::TorrentFileBytes(bytes) => {
                            torrent_from_bytes(bytes).context("error decoding torrent")?
                        }
                    };

                    let trackers = torrent
                        .meta
                        .iter_announce()
                        .unique()
                        .filter_map(|tracker| match std::str::from_utf8(tracker.as_ref()) {
                            Ok(url) => Some(url.to_owned()),
                            Err(_) => {
                                warn!("cannot parse tracker url as utf-8, ignoring");
                                None
                            }
                        })
                        .collect::<Vec<_>>();
                    InternalAddResult {
                        info_hash: torrent.meta.info_hash,
                        metadata: Some(TorrentMetadata::new(
                            torrent.meta.info.data.validate()?,
                            torrent.torrent_bytes,
                            torrent.meta.info.raw_bytes.0,
                        )?),
                        trackers: trackers
                            .iter()
                            .filter_map(|t| url::Url::parse(t).ok())
                            .collect(),
                        name: None,
                    }
                }
            };

            self.add_torrent_internal(add_res, opts, registration).await
        };
        // Retrieving metadata and starting the torrent spawn tasks from the
        // caller's task; the scope tracks them.
        tracked(self.tasks.clone(), fut)
            .instrument(debug_span!(parent: self.rs(), "add_torrent"))
            .boxed()
    }

    fn get_default_subfolder_for_torrent(
        &self,
        info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
        magnet_name: Option<&str>,
    ) -> anyhow::Result<Option<PathBuf>> {
        let files = info
            .iter_file_details()
            .map(|fd| Ok((fd.filename.to_pathbuf(), fd.len)))
            .collect::<anyhow::Result<Vec<(PathBuf, u64)>>>()?;
        if files.len() < 2 {
            return Ok(None);
        }

        fn check_valid(pb: &Path) -> anyhow::Result<()> {
            if pb.components().any(|x| !matches!(x, Component::Normal(_))) {
                bail!("path traversal in torrent name detected")
            }
            Ok(())
        }

        if let Some(name) = info.name()
            && !name.is_empty()
        {
            let pb = PathBuf::from(name.as_ref());
            check_valid(&pb)?;
            return Ok(Some(pb));
        };
        if let Some(name) = magnet_name {
            let pb = PathBuf::from(name);
            check_valid(&pb)?;
            return Ok(Some(pb));
        }
        // Let the subfolder name be the longest filename
        let longest = files
            .iter()
            .max_by_key(|(_, l)| l)
            .unwrap()
            .0
            .file_stem()
            .context("can't determine longest filename")?;
        Ok::<_, anyhow::Error>(Some(PathBuf::from(longest)))
    }

    async fn add_torrent_internal(
        self: &Arc<Self>,
        add_res: InternalAddResult,
        mut opts: AddTorrentOptions,
        registration: Registration,
    ) -> anyhow::Result<AddTorrentResponse> {
        let InternalAddResult {
            info_hash,
            metadata,
            trackers,
            name,
        } = add_res;

        if let Registration::Restore(expected) = registration {
            anyhow::ensure!(
                info_hash == expected,
                "stored metainfo does not match the registered info hash"
            );
        }

        let start_immediately = !opts.paused && !opts.list_only;
        let make_peer_rx = |trackers, privacy| {
            self.make_peer_rx(
                info_hash,
                trackers,
                start_immediately,
                opts.force_tracker_interval,
                opts.initial_peers.clone().unwrap_or_default(),
                privacy,
            )
        };

        let mut seen_peers = Vec::new();
        let mut lookup_peers = None;
        let workers = TaskTracker::new();
        let metadata = match metadata {
            Some(metadata) => metadata,
            None => {
                let peer_rx = make_peer_rx(trackers.clone(), TorrentPrivacy::Unknown).context(
                    "no known way to resolve peers (no DHT, no trackers, no initial_peers)",
                )?;
                // A public magnet can carry a partially polled tracker
                // stream into its live registration. Paused and list-only
                // requests retain the caller's independent cleanup scope.
                let owner = if start_immediately {
                    workers.clone()
                } else {
                    librqbit_core::spawn_utils::current_torrent_workers().unwrap_or_default()
                };
                let resolved = self
                    .lookup_magnet(info_hash, peer_rx, trackers.clone(), opts.peer_opts, owner)
                    .await?;
                // A private torrent must start from its source trackers instead
                // of keeping the mixed discovery stream used for metadata lookup.
                if TorrentPrivacy::from_metadata(Some(&resolved.metadata)) == TorrentPrivacy::Public
                {
                    seen_peers = resolved.seen_peers;
                    if start_immediately {
                        lookup_peers = Some(resolved.peer_rx);
                    }
                }
                resolved.metadata
            }
        };
        let privacy = TorrentPrivacy::from_metadata(Some(&metadata));

        trace!("Torrent metadata: {:#?}", &metadata.info.info());

        let only_files = compute_only_files(
            &metadata.info,
            opts.only_files,
            opts.only_files_regex,
            opts.list_only,
        )?;

        let output_folder = match (opts.output_folder, opts.sub_folder) {
            (None, None) => self.output_folder.join(
                self.get_default_subfolder_for_torrent(&metadata.info, name.as_deref())?
                    .unwrap_or_default(),
            ),
            (Some(o), None) => PathBuf::from(o),
            (Some(_), Some(_)) => {
                bail!("you can't provide both output_folder and sub_folder")
            }
            (None, Some(s)) => self.output_folder.join(s),
        };

        if opts.list_only {
            return Ok(AddTorrentResponse::ListOnly(ListOnlyResponse {
                info_hash,
                info: metadata.info,
                only_files,
                output_folder,
                seen_peers,
                torrent_bytes: metadata.torrent_bytes,
            }));
        }

        let additional_trackers = if privacy == TorrentPrivacy::Public {
            opts.trackers
                .iter()
                .flatten()
                .filter_map(|tracker| url::Url::parse(tracker).ok())
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        let peer_rx = if let Some(lookup_peers) = lookup_peers {
            // Keep discovery running for the source trackers and only start
            // workers for additional URLs that have just become eligible.
            let source_keys: HashSet<_> = trackers.iter().map(tracker_key).collect();
            let extra = additional_trackers
                .iter()
                .filter(|tracker| !source_keys.contains(&tracker_key(tracker)))
                .cloned()
                .collect();
            let peers = merge_streams(lookup_peers, futures::stream::iter(seen_peers)).boxed();
            let peers = merge_two_optional_streams(
                Some(peers),
                self.make_tracker_rx(info_hash, extra, opts.force_tracker_interval),
            );
            merge_two_optional_streams(
                peers,
                self.configured_tracker_rx(
                    info_hash,
                    trackers
                        .iter()
                        .chain(&additional_trackers)
                        .cloned()
                        .collect(),
                    opts.force_tracker_interval,
                ),
            )
        } else if start_immediately {
            make_peer_rx(
                trackers
                    .iter()
                    .chain(&additional_trackers)
                    .cloned()
                    .collect(),
                privacy,
            )
        } else {
            None
        };

        let storage_factory = opts
            .storage_factory
            .take()
            .or_else(|| self.default_storage_factory.as_ref().map(|f| f.clone_box()))
            .unwrap_or_else(|| FilesystemStorageFactory::default().boxed());

        let id = if let Some(id) = opts.preferred_id {
            id
        } else if let Some(p) = self.persistence.as_ref() {
            p.next_id().await?
        } else {
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };

        let _permit = self.spawner.semaphore().acquire_owned().await?;

        // Publish a registration only while its initial start owns the
        // lifecycle lock. A pause must not wait on a peer stream still
        // held by this function while persistence finishes.
        let lifecycle = Arc::new(tokio::sync::Mutex::new(()));
        let _initial_start = lifecycle.clone().lock_owned().await;
        let (managed_torrent, metadata, reservation) = {
            let mut g = self.db.write();
            self.ensure_running()?;
            anyhow::ensure!(
                !g.pending.contains_key(&id) && !g.pending.values().any(|hash| *hash == info_hash),
                "torrent identity is reserved"
            );
            if let Some(handle) = g.torrents.values().find(|t| t.info_hash() == info_hash) {
                handle.ensure_not_deleting()?;
                return Ok(AddTorrentResponse::AlreadyManaged(
                    handle.id(),
                    handle.clone(),
                ));
            }
            anyhow::ensure!(
                !g.torrents.contains_key(&id),
                "torrent ID {id} is already reserved"
            );

            let span = debug_span!(parent: self.rs(), "torrent", id);
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let metadata = Arc::new(metadata);
            let private_tracker = if privacy == TorrentPrivacy::Private {
                trackers
                    .iter()
                    .find(|tracker| supported_tracker(tracker, self.udp_tracker_client.is_some()))
                    .cloned()
            } else {
                None
            };
            let minfo = Arc::new(ManagedTorrentShared {
                id,
                span,
                info_hash,
                trackers: trackers.into_iter().collect(),
                spawner: self.spawner.clone(),
                peer_id: self.peer_id,
                storage_factory,
                options: ManagedTorrentOptions {
                    force_tracker_interval: opts.force_tracker_interval,
                    peer_connect_timeout: peer_opts.connect_timeout,
                    peer_read_write_timeout: peer_opts.read_write_timeout,
                    peer_keep_alive_interval: peer_opts.keep_alive_interval,
                    peer_max_request_window: peer_opts.max_request_window,
                    peer_request_stall_timeout: peer_opts.request_stall_timeout,
                    allow_overwrite: opts.overwrite,
                    output_folder,
                    ratelimits: opts.ratelimits,
                    initial_peers: opts.initial_peers.clone().unwrap_or_default(),
                    private_tracker,
                    additional_trackers,
                    peer_limit: opts.peer_limit.or(self.peer_limit),
                    disable_upload: opts.disable_upload || self.disable_upload_by_default(),
                    piece_selector: opts.piece_selector.clone(),
                    initial_pieces: opts.initial_pieces.clone().map(Vec::into_boxed_slice),
                },
                connector: self.connector.clone(),
                session: Arc::downgrade(self),
                magnet_name: name,
                client_name_and_version: self.client_name_and_version.clone(),
            });

            let initializing = Arc::new(TorrentStateInitializing::new(
                minfo.clone(),
                metadata.clone(),
                only_files.clone(),
                self.spawner
                    .block_in_place(|| minfo.storage_factory.create_and_init(&minfo, &metadata))?,
                false,
            ));
            let handle = Arc::new(ManagedTorrent {
                workers,
                checks: Default::default(),
                lifecycle,
                deletion_pending: Default::default(),
                locked: RwLock::new(ManagedTorrentLocked {
                    paused: opts.paused,
                    pending_peer_rx: Default::default(),
                    state: ManagedTorrentState::Initializing(initializing),
                    only_files,
                }),
                state_change_notify: Notify::new(),
                shared: minfo,
                metadata: ArcSwapOption::new(Some(metadata.clone())),
                invalidations: Default::default(),
            });

            let reservation = if registration == Registration::Create {
                self.admit_commit()?
            } else {
                None
            };
            if reservation.is_some() {
                g.pending.insert(id, info_hash);
            } else {
                g.add_torrent(handle.clone(), id);
            }
            (handle, metadata, reservation)
        };

        let start = move |managed_torrent: ManagedTorrentHandle| {
            let _guards = (_initial_start, _permit);
            let _e = managed_torrent.shared.span.clone().entered();
            managed_torrent
                .start(peer_rx, opts.paused)
                .context("error starting torrent")?;
            if let Some(name) = metadata.info.name() {
                info!(?name, "added torrent");
            }
            Ok(AddTorrentResponse::Added(id, managed_torrent))
        };
        let Some(reservation) = reservation else {
            return start(managed_torrent);
        };
        // A disconnected caller drops only its waiter. Finish the durable
        // operation and publication together, including a failed store.
        let session = self.clone();

        reservation
            .spawn(move |store| async move {
                let result = store.store(id, &managed_torrent).await;
                {
                    let mut db = session.db.write();
                    db.pending.remove(&id);
                    result?;
                    if !session.cancellation_token.is_cancelled() {
                        db.add_torrent(managed_torrent.clone(), id);
                    }
                }
                // The durable row is the commit point. A racing stop may
                // prevent initialization, but cannot turn success into failure.
                match start(managed_torrent.clone()) {
                    Ok(added) => Ok(added),
                    Err(error) => {
                        managed_torrent.locked.write().state = ManagedTorrentState::Error(error);
                        managed_torrent.state_change_notify.notify_waiters();
                        Ok(AddTorrentResponse::Added(id, managed_torrent))
                    }
                }
            })
            .await?
    }

    pub fn get(&self, id: TorrentIdOrHash) -> Option<ManagedTorrentHandle> {
        match id {
            TorrentIdOrHash::Id(id) => self.db.read().torrents.get(&id).cloned(),
            TorrentIdOrHash::Hash(id) => self.db.read().torrents.iter().find_map(|(_, v)| {
                if v.info_hash() == id {
                    Some(v.clone())
                } else {
                    None
                }
            }),
        }
    }

    /// Once admitted, the session continues a persistent deletion even if
    /// the caller stops waiting. A store failure leaves the registration
    /// pending deletion for retry. Requested file cleanup is best effort:
    /// failures removing individual files or directories are logged.
    pub async fn delete(&self, id: TorrentIdOrHash, delete_files: bool) -> anyhow::Result<()> {
        let removed = self.get(id).context("no such torrent in db")?;
        let id = removed.id();
        let lifecycle = removed.lifecycle.clone().lock_owned().await;
        self.ensure_registered(&removed)?;
        // Keep both the ID and hash reserved through all cancellation
        // points. A retry can join the drain on the same registration.
        if let Err(e) = removed.pause_and_drain().await {
            debug!("error pausing torrent before deletion: {e:#}")
        }

        // The check can still own a bitfield temporary file even after
        // observing pause. Keep both identities reserved until it exits.
        removed.checks.close();
        removed.checks.wait().await;
        if let Some(commit) = self.admit_commit()? {
            let session = removed
                .shared
                .session
                .upgrade()
                .context("session dropped")?;
            removed.deletion_pending.store(true, Ordering::Release);
            removed.state_change_notify.notify_waiters();
            return commit
                .spawn(move |store| async move {
                    let _lifecycle = lifecycle;
                    store
                        .delete(id, removed.info_hash())
                        .await
                        .context("deleting torrent from persistence database")?;
                    tokio::task::spawn_blocking(move || {
                        session.finish_delete(removed, delete_files)
                    })
                    .await?
                })
                .await?;
        }
        let _cleanup = self.tasks.token();
        self.ensure_running()?;
        removed.deletion_pending.store(true, Ordering::Release);
        removed.state_change_notify.notify_waiters();
        self.finish_delete(removed, delete_files)
    }

    fn finish_delete(
        &self,
        removed: ManagedTorrentHandle,
        delete_files: bool,
    ) -> anyhow::Result<()> {
        let id = removed.id();
        let metadata = removed
            .metadata
            .load_full()
            .expect("registered torrents have resolved metadata");

        let storage = removed
            .with_quiesced_state_mut(|s| match s.take() {
                ManagedTorrentState::Initializing(p) => p.files.take().ok(),
                ManagedTorrentState::Paused(p) => Some(p.files),
                ManagedTorrentState::Live(l) => l
                    .pause()
                    .inspect_err(|e| warn!(?id, "error pausing torrent: {e:#}"))
                    .ok()
                    .map(|p| p.files),
                _ => None,
            })
            .map(Ok)
            .unwrap_or_else(|| {
                removed
                    .shared
                    .storage_factory
                    .create(removed.shared(), &metadata)
            });

        let result = match (storage, delete_files) {
            (Err(e), true) => Err(e).context("torrent deleted, but could not delete files"),
            (Ok(storage), true) => {
                debug!("will delete files");
                remove_files_and_dirs(&metadata.file_infos, &storage);
                if removed.shared().options.output_folder != self.output_folder
                    && let Err(e) = storage.remove_directory_if_empty(Path::new(""))
                {
                    warn!(
                        ?id,
                        "error removing {:?}: {e:#}",
                        removed.shared().options.output_folder
                    )
                }
                Ok(())
            }
            (_, false) => Ok(()),
        };

        self.db.write().torrents.remove(&id);
        info!(id, "deleted torrent");
        result
    }

    pub fn make_peer_rx_managed_torrent(
        self: &Arc<Self>,
        t: &Arc<ManagedTorrent>,
        announce: bool,
    ) -> Option<PeerStream> {
        let privacy = t
            .with_metadata(|metadata| TorrentPrivacy::from_metadata(Some(metadata)))
            .unwrap_or(TorrentPrivacy::Unknown);
        let trackers = match privacy {
            TorrentPrivacy::Public => t
                .shared()
                .trackers
                .iter()
                .chain(&t.shared().options.additional_trackers)
                .cloned()
                .collect(),
            TorrentPrivacy::Private => t.shared().options.private_tracker.iter().cloned().collect(),
            TorrentPrivacy::Unknown => t.shared().trackers.iter().cloned().collect(),
        };
        self.make_peer_rx(
            t.info_hash(),
            trackers,
            announce,
            t.shared().options.force_tracker_interval,
            t.shared().options.initial_peers.clone(),
            privacy,
        )
    }

    // Get a peer stream from both DHT and trackers.
    fn make_peer_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        mut trackers: Vec<url::Url>,
        announce: bool,
        force_tracker_interval: Option<Duration>,
        initial_peers: Vec<SocketAddr>,
        privacy: TorrentPrivacy,
    ) -> Option<PeerStream> {
        let dht_rx = if privacy == TorrentPrivacy::Private {
            None
        } else {
            self.dht.read().as_ref().map(|dht| {
                dht.get_peers(info_hash, if announce { self.announce_port } else { None })
            })
        };

        let lsd_rx = if privacy == TorrentPrivacy::Private {
            None
        } else {
            self.lsd.as_ref().map(|lsd| {
                lsd.announce(info_hash, if announce { self.announce_port } else { None })
            })
        };

        if privacy == TorrentPrivacy::Private {
            trackers
                .retain(|tracker| supported_tracker(tracker, self.udp_tracker_client.is_some()));
            if trackers.len() > 1 {
                warn!(?info_hash, "using only the first supported private tracker");
                trackers.truncate(1);
            }
        }
        let trackers: HashSet<_> = trackers.into_iter().collect();
        let configured_rx = if privacy == TorrentPrivacy::Public {
            self.configured_tracker_rx(info_hash, trackers.clone(), force_tracker_interval)
        } else {
            None
        };
        let tracker_rx = merge_two_optional_streams(
            self.make_tracker_rx(info_hash, trackers, force_tracker_interval),
            configured_rx,
        );

        let initial_peers_rx = if privacy == TorrentPrivacy::Private || initial_peers.is_empty() {
            None
        } else {
            Some(futures::stream::iter(initial_peers))
        };
        merge_two_optional_streams(
            merge_two_optional_streams(
                merge_two_optional_streams(dht_rx, tracker_rx),
                initial_peers_rx,
            ),
            lsd_rx,
        )
    }

    /// Replaces the additional trackers for verified public torrents.
    /// Running torrents update their extra tracker streams as they are polled.
    pub fn set_trackers(&self, trackers: HashSet<url::Url>) {
        self.trackers.send_if_modified(|current| {
            if *current == trackers {
                return false;
            }
            *current = trackers;
            true
        });
    }

    fn configured_tracker_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        source_trackers: HashSet<url::Url>,
        interval: Option<Duration>,
    ) -> Option<PeerStream> {
        if self.disable_trackers {
            return None;
        }
        let mut configured = self.trackers.subscribe();
        let session = Arc::downgrade(self);
        let source_keys: HashSet<_> = source_trackers.iter().map(tracker_key).collect();
        Some(
            async_stream::stream! {
                let mut streams = StreamMap::new();
                loop {
                    let urls: HashMap<_, _> = configured
                        .borrow_and_update()
                        .iter()
                        .map(|url| (tracker_key(url), url.clone()))
                        .collect();
                    let removed: Vec<_> = streams.keys()
                        .filter(|key| !urls.contains_key(*key)).cloned().collect();
                    for key in removed {
                        streams.remove(&key);
                    }
                    {
                        let Some(session) = session.upgrade() else { break; };
                        // Deletion can race with one last poll of the peer-adder.
                        // A replacement tracker list must not reach a removed torrent.
                        if session.get(TorrentIdOrHash::Hash(info_hash)).is_none() {
                            break;
                        }
                        for (key, url) in urls {
                            if !source_keys.contains(&key)
                                && !streams.contains_key(&key)
                                && let Some(stream) = session.make_tracker_rx(
                                    info_hash, [url].into_iter().collect(), interval,
                                )
                            {
                                streams.insert(key, stream);
                            }
                        }
                    }
                    loop {
                        tokio::select! {
                            biased;
                            result = configured.changed() => {
                                if result.is_err() { return; }
                                break;
                            }
                            peer = streams.next(), if !streams.is_empty() => {
                                if let Some((_, peer)) = peer { yield peer; }
                            }
                        }
                    }
                }
            }
            .boxed(),
        )
    }

    fn make_tracker_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        mut trackers: HashSet<url::Url>,
        force_tracker_interval: Option<Duration>,
    ) -> Option<PeerStream> {
        if self.disable_trackers {
            return None;
        }
        let mut keys = HashSet::new();
        trackers.retain(|url| keys.insert(tracker_key(url)));
        let tracker_rx_stats = PeerRxTorrentInfo {
            info_hash,
            session: Arc::downgrade(self),
        };
        TrackerComms::start(
            info_hash,
            self.peer_id,
            trackers,
            Box::new(tracker_rx_stats),
            force_tracker_interval,
            self.announce_port().unwrap_or(4240),
            self.http_tracker_client.clone(),
            self.udp_tracker_client.clone(),
            self.network_gate.clone(),
        )
    }

    fn admit_commit(&self) -> anyhow::Result<Option<PersistenceCommit>> {
        let commit = self.persistence.as_ref().map(|store| PersistenceCommit {
            token: self.tasks.token(),
            store: store.clone(),
        });
        self.ensure_running()?;
        Ok(commit)
    }

    // Run only for a missing sidecar or an unverified legacy tracker list.
    fn repair_registration(&self, handle: ManagedTorrentHandle) {
        let Ok(Some(commit)) = self.admit_commit() else {
            return;
        };
        let Ok(guard) = handle.lifecycle.clone().try_lock_owned() else {
            return;
        };
        commit.spawn(move |store| async move {
            let _guard = guard;
            if let Err(error) = store.repair_registration(&handle).await {
                warn!(?error, "error repairing torrent metadata");
            }
            Ok(())
        });
    }

    async fn finish_update(
        &self,
        commit: Option<PersistenceCommit>,
        guard: tokio::sync::OwnedMutexGuard<()>,
        handle: &ManagedTorrentHandle,
        paused: bool,
        drain: bool,
    ) -> anyhow::Result<()> {
        let Some(commit) = commit else {
            if drain {
                handle.workers.wait().await;
            }
            return self.ensure_running();
        };
        let update = MetadataUpdate {
            id: handle.id(),
            info_hash: handle.info_hash(),
            is_paused: paused,
            only_files: handle.only_files(),
        };
        let workers = handle.workers.clone();
        commit
            .spawn(move |store| async move {
                let _guard = guard;
                if drain {
                    workers.wait().await;
                }
                // The runtime change has already taken effect. Reporting a
                // failed resume here would invite a retry on a live torrent.
                if let Err(error) = store.update_metadata(update).await {
                    warn!(
                        ?error,
                        "runtime change applied but session metadata was not saved"
                    );
                }
                Ok(())
            })
            .await?
    }

    #[cfg(feature = "disable-upload")]
    fn disable_upload_by_default(&self) -> bool {
        self._disable_upload
    }

    #[cfg(not(feature = "disable-upload"))]
    fn disable_upload_by_default(&self) -> bool {
        false
    }

    fn ensure_registered(&self, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.get(TorrentIdOrHash::Id(handle.id()))
                .is_some_and(|current| Arc::ptr_eq(&current, handle)),
            "torrent was removed"
        );
        Ok(())
    }

    async fn lock_for_update(
        &self,
        handle: &ManagedTorrentHandle,
    ) -> anyhow::Result<tokio::sync::OwnedMutexGuard<()>> {
        let guard = handle.lifecycle.clone().lock_owned().await;
        self.ensure_registered(handle)?;
        handle.ensure_not_deleting()?;
        Ok(guard)
    }

    /// Pause this torrent.
    /// Success reflects the runtime state. A subsequent failure to save
    /// session metadata is logged and does not roll back the change.
    pub async fn pause(&self, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let guard = self.lock_for_update(handle).await?;
        let commit = self.admit_commit()?;
        if let Err(error) = handle.begin_pause() {
            drop(commit);
            if self.network_gate.is_some() {
                handle.workers.wait().await;
            }
            return Err(error);
        }
        self.finish_update(commit, guard, handle, true, self.network_gate.is_some())
            .await
    }

    /// Resume this torrent.
    /// Success reflects the runtime state. A subsequent failure to save
    /// session metadata is logged and does not roll back the change.
    pub async fn unpause(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let guard = self.lock_for_update(handle).await?;
        handle.prepare_restart().await;
        let commit = self.admit_commit()?;
        tracked(self.tasks.clone(), async {
            let peer_rx = self.make_peer_rx_managed_torrent(handle, true);
            handle.start(peer_rx, false)?;
            self.finish_update(commit, guard, handle, false, false)
                .await
        })
        .await
    }

    /// Change the set of file indices selected for download.
    /// Success reflects the runtime state. A subsequent failure to save
    /// session metadata is logged and does not roll back the change.
    pub async fn update_only_files(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        let guard = self.lock_for_update(handle).await?;
        // Capture intent before admission checks for a racing terminal pause.
        let paused = handle.is_paused();
        let commit = self.admit_commit()?;
        handle.update_only_files(only_files)?;
        self.finish_update(commit, guard, handle, paused, false)
            .await
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    pub fn announce_port(&self) -> Option<u16> {
        self.announce_port
    }

    fn ensure_running(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.cancellation_token.is_cancelled(), "session stopped");
        Ok(())
    }

    // The caller may stop polling its add future. Let the session drive
    // cancellation and join the lookup, even while admission is closed.
    async fn lookup_magnet(
        self: &Arc<Self>,
        info_hash: Id20,
        peer_rx: PeerStream,
        trackers: Vec<url::Url>,
        peer_opts: Option<PeerConnectionOptions>,
        owner: TaskTracker,
    ) -> anyhow::Result<ResolveMagnetResult> {
        use librqbit_core::spawn_utils::{NetworkGate, with_torrent_workers};
        use tokio_util::task::AbortOnDropHandle;
        let session = self.clone();
        let task = owner.track_future(with_torrent_workers(owner.clone(), async move {
            let lookup = NetworkGate::run(
                session.network_gate.clone(),
                session.resolve_magnet(info_hash, peer_rx, &trackers, peer_opts),
            );
            tokio::select! {
                biased;
                _ = session.cancellation_token.cancelled() => bail!("session stopped"),
                result = lookup => result,
            }
        }));
        AbortOnDropHandle::new(self.tasks.spawn(tracked(self.tasks.clone(), task))).await?
    }

    async fn resolve_magnet(
        self: &Arc<Self>,
        info_hash: Id20,
        peer_rx: PeerStream,
        trackers: &[url::Url],
        peer_opts: Option<PeerConnectionOptions>,
    ) -> anyhow::Result<ResolveMagnetResult> {
        match read_metainfo_from_peer_receiver(
            self.peer_id,
            info_hash,
            self.peer_info_buffers.clone(),
            peer_rx,
            Some(self.merge_peer_opts(peer_opts)),
            self.connector.clone(),
            self.client_name_and_version.clone(),
        )
        .await
        {
            ReadMetainfoResult::Found {
                info_bytes,
                rx,
                seen,
            } => {
                let crate::peer_info_reader::PeerInfo {
                    bytes: info_bytes,
                    _permit,
                } = info_bytes;
                let info = decode_peer_info(&info_bytes, self.peer_info_check.as_ref())?;
                trace!(?info, "received result from DHT");
                let info = info.validate()?;
                Ok(ResolveMagnetResult {
                    metadata: TorrentMetadata::new(
                        info,
                        torrent_file_from_info_bytes(info_bytes.as_ref(), trackers)?,
                        info_bytes,
                    )?,
                    peer_rx: rx,
                    seen_peers: {
                        let seen = seen.into_iter().collect_vec();
                        for peer in &seen {
                            trace!(?peer, "seen")
                        }
                        seen
                    },
                })
            }
            ReadMetainfoResult::ChannelClosed { .. } => {
                bail!("input address stream exhausted, no way to discover torrent metainfo")
            }
        }
    }

    pub async fn create_and_serve_torrent(
        self: &Arc<Self>,
        path: &Path,
        opts: CreateTorrentOptions<'_>,
    ) -> Result<(CreateTorrentResult, ManagedTorrentHandle), ApiError> {
        if !path.exists() {
            return Err(ApiError::from((
                StatusCode::BAD_REQUEST,
                "path doesn't exist",
            )));
        }

        let torrent = create_torrent(path, opts, &self.spawner)
            .await
            .with_status(StatusCode::BAD_REQUEST)?;

        let bytes = torrent.as_bytes()?;

        let handle = self
            .add_torrent(
                AddTorrent::TorrentFileBytes(bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    output_folder: Some(
                        torrent
                            .output_folder
                            .to_str()
                            .context("invalid utf-8")?
                            .to_owned(),
                    ),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("error adding to session")?;

        Ok((torrent, handle))
    }
}

pub(crate) struct ResolveMagnetResult {
    pub metadata: TorrentMetadata,
    pub peer_rx: PeerStream,
    pub seen_peers: Vec<SocketAddr>,
}

fn remove_files_and_dirs(infos: &FileInfos, files: &dyn TorrentStorage) {
    let mut all_dirs = HashSet::new();
    for (id, fi) in infos.iter().enumerate() {
        if fi.attrs.padding {
            continue;
        }
        let mut fname = &*fi.relative_filename;
        if let Err(e) = files.remove_file(id, fname) {
            warn!(?fi.relative_filename, error=?e, "could not delete file");
        } else {
            debug!(?fi.relative_filename, "deleted the file")
        }
        while let Some(parent) = fname.parent() {
            if parent != Path::new("") {
                all_dirs.insert(parent);
            }
            fname = parent;
        }
    }

    let all_dirs = {
        let mut v = all_dirs.into_iter().collect::<Vec<_>>();
        v.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        v
    };
    for dir in all_dirs {
        if let Err(e) = files.remove_directory_if_empty(dir) {
            warn!("error removing {dir:?}: {e:#}");
        } else {
            debug!("removed {dir:?}")
        }
    }
}

// The session can hold the tracker stream while a torrent initializes.
struct PeerRxTorrentInfo {
    info_hash: Id20,
    session: Weak<Session>,
}

impl tracker_comms::TorrentStatsProvider for PeerRxTorrentInfo {
    fn get(&self) -> tracker_comms::TrackerCommsStats {
        let mt = self
            .session
            .upgrade()
            .and_then(|session| session.get(TorrentIdOrHash::Hash(self.info_hash)));
        let mt = match mt {
            Some(mt) => mt,
            None => {
                trace!(info_hash=?self.info_hash, "can't find torrent in the session, using default stats");
                return Default::default();
            }
        };
        let stats = mt.stats();

        use crate::torrent_state::stats::TorrentStatsState as TS;
        use tracker_comms::TrackerCommsStatsState as S;

        tracker_comms::TrackerCommsStats {
            downloaded_bytes: stats.progress_bytes,
            total_bytes: stats.total_bytes,
            uploaded_bytes: stats.uploaded_bytes,
            torrent_state: match stats.state {
                TS::Initializing { .. } => S::Initializing,
                TS::Live => S::Live,
                TS::Paused => S::Paused,
                TS::Error => S::None,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use buffers::ByteBuf;
    use itertools::Itertools;
    use librqbit_core::torrent_metainfo::{TorrentMetaV1, torrent_from_bytes};

    use super::{is_bare_info_hash, torrent_file_from_info_bytes};

    #[test]
    fn test_is_bare_info_hash() {
        assert!(is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a10"
        ));
        assert!(is_bare_info_hash(
            "08ADA5A7A6183AAE1E09D831DF6748D566095A10"
        ));
        // 40 characters, but a URL.
        assert!(!is_bare_info_hash(
            "https://nyaa.si/download/2164312.torrent"
        ));
        assert!(!is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a1"
        ));
    }

    #[test]
    fn test_torrent_file_from_info_and_bytes() {
        fn get_trackers(info: &TorrentMetaV1<ByteBuf>) -> Vec<url::Url> {
            info.iter_announce()
                .filter_map(|t| std::str::from_utf8(t.as_ref()).ok().map(|t| t.to_owned()))
                .filter_map(|t| t.parse().ok())
                .collect_vec()
        }

        let orig_full_torrent =
            include_bytes!("../resources/ubuntu-21.04-desktop-amd64.iso.torrent");
        let parsed = torrent_from_bytes(&orig_full_torrent[..]).unwrap();
        let parsed_trackers = get_trackers(&parsed);

        let generated_torrent =
            torrent_file_from_info_bytes(parsed.info.raw_bytes.as_ref(), &parsed_trackers).unwrap();
        let generated_parsed = torrent_from_bytes(generated_torrent.as_ref()).unwrap();
        assert_eq!(parsed.info_hash, generated_parsed.info_hash);
        assert_eq!(parsed.info, generated_parsed.info);
        assert_eq!(parsed_trackers, get_trackers(&generated_parsed));
    }
}

#[cfg(test)]
#[tokio::test]
async fn gated_sessions_do_not_start_ungated_transports() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/test", listener.local_addr()?);
    let options = || SessionOptions {
        network_gate: Some(Arc::default()),
        dht: None,
        ..Default::default()
    };
    for opts in [
        SessionOptions {
            listen: Some(ListenerOptions::default()),
            ..options()
        },
        SessionOptions {
            blocklist_url: Some(url.clone()),
            ..options()
        },
        SessionOptions {
            allowlist_url: Some(url.clone()),
            ..options()
        },
        SessionOptions {
            connect: Some(ConnectionOptions {
                proxy_url: Some("socks5://127.0.0.1:9".into()),
                ..Default::default()
            }),
            ..options()
        },
    ] {
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            Session::new_with_opts(dir.path().into(), opts),
        )
        .await?;
        if let Ok(session) = result {
            session.stop().await;
            bail!("accepted a transport outside the gate");
        }
    }
    let session = Session::new_with_opts(dir.path().into(), options()).await?;
    assert!(session.lsd.is_none());
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        session.add_torrent(AddTorrent::from_url(url), None),
    )
    .await;
    session.stop().await;
    assert!(result?.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    Ok(())
}

fn decode_peer_info(
    bytes: &bytes::Bytes,
    check: Option<&PeerInfoCheck>,
) -> anyhow::Result<librqbit_core::torrent_metainfo::TorrentMetaV1Info<ByteBufOwned>> {
    if let Some(check) = check {
        check(bytes)?;
    }
    let info = bencode::from_bytes::<
        librqbit_core::torrent_metainfo::TorrentMetaV1Info<buffers::ByteBuf>,
    >(bytes)
    .map_err(|error| error.into_kind())?;
    Ok(info.clone_to_owned(Some(bytes)))
}

#[test]
fn peer_info_rejection_precedes_typed_decode() {
    let bytes = bytes::Bytes::from_static(b"de");
    let check: PeerInfoCheck = Arc::new(|raw| {
        assert_eq!(raw, b"de");
        anyhow::bail!("budget exceeded")
    });
    assert_eq!(
        decode_peer_info(&bytes, Some(&check))
            .unwrap_err()
            .to_string(),
        "budget exceeded"
    );
    assert!(decode_peer_info(&bytes, None).is_err());
}

#[tokio::test]
async fn dht_replacement_releases_the_socket_and_respects_terminal_stop() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(Arc::default()),
            ipv4_only: true,
            dht: None,
            listen: None,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let config = |port| {
        Some(DhtSessionConfig {
            port,
            bootstrap_addrs: Some(vec![]),
            persistence: None,
        })
    };
    session.set_dht(config(None)).await?;
    let addr = session.get_dht().unwrap().listen_addr();
    session.set_dht(config(Some(addr.port()))).await?;
    session.set_dht(None).await?;
    drop(std::net::UdpSocket::bind(addr)?);
    session.set_dht(config(None)).await?;
    let mut retained = std::pin::pin!(session.set_dht(None));
    tokio::select! {biased; _ = &mut retained => panic!("transition should yield"), _ = std::future::ready(()) => {}}
    tokio::time::timeout(Duration::from_secs(3), session.stop()).await?;
    assert!(session.set_dht(config(None)).await.is_err());
    assert!(session.get_dht().is_none());
    Ok(())
}
