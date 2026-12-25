pub mod initializing;
pub mod live;
pub mod paused;
pub mod stats;
mod streaming;
pub mod utils;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use arc_swap::ArcSwapOption;
use buffers::ByteBufOwned;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use librqbit_core::hash_id::Id20;
use librqbit_core::lengths::{Lengths, ValidPieceIndex};

use librqbit_core::spawn_utils::{spawn_in, spawn_with_cancel};
use librqbit_core::torrent_metainfo::ValidatedTorrentMetaV1Info;
pub use live::*;
use parking_lot::RwLock;

use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::warn;

use crate::Session;
use crate::chunk_tracker::ChunkTracker;
use crate::file_info::FileInfo;
use crate::file_ops::InitialCheckPaused;
use crate::limits::LimitsConfig;
use crate::piece_selector::PieceSelector;
use crate::session::TorrentId;
use crate::spawn_utils::BlockingSpawner;
use crate::storage::BoxStorageFactory;
use crate::stream_connect::StreamConnector;
use crate::torrent_state::stats::LiveStats;
use crate::type_aliases::FileInfos;
use crate::type_aliases::PeerStream;

use initializing::TorrentStateInitializing;

use self::paused::TorrentStatePaused;
pub use self::stats::{TorrentStats, TorrentStatsState};
pub use self::streaming::FileStream;

// State machine transitions.
//
// - error -> initializing
// - initializing -> paused
// - paused -> live
// - live -> paused
//
// - initializing -> error
// - live -> error
pub enum ManagedTorrentState {
    Initializing(Arc<TorrentStateInitializing>),
    Paused(TorrentStatePaused),
    Live(Arc<TorrentStateLive>),
    Error(anyhow::Error),

    // This is used when swapping between states, outside world should never see it.
    None,
}

impl ManagedTorrentState {
    pub fn name(&self) -> &'static str {
        match self {
            ManagedTorrentState::Initializing(_) => "initializing",
            ManagedTorrentState::Paused(_) => "paused",
            ManagedTorrentState::Live(_) => "live",
            ManagedTorrentState::Error(_) => "error",
            ManagedTorrentState::None => "<invalid: none>",
        }
    }

    fn assert_paused(self) -> TorrentStatePaused {
        match self {
            Self::Paused(paused) => paused,
            _ => panic!("Expected paused state"),
        }
    }

    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, Self::None)
    }
}

pub(crate) struct ManagedTorrentLocked {
    // The torrent might not be in "paused" state technically,
    // but the intention might be for it to stay paused.
    //
    // This should change only on "unpause".
    pub(crate) paused: bool,
    // The discovery stream from the latest start request during the initial check.
    // A Mutex makes the stream Send-only behind this state's RwLock. The write
    // guard already gives exclusive access, so callers use get_mut().
    pub(crate) pending_peer_rx: parking_lot::Mutex<Option<PeerStream>>,
    pub(crate) state: ManagedTorrentState,
    pub(crate) only_files: Option<Vec<usize>>,
}

#[derive(Default)]
pub(crate) struct ManagedTorrentOptions {
    pub force_tracker_interval: Option<Duration>,
    pub peer_connect_timeout: Option<Duration>,
    pub peer_read_write_timeout: Option<Duration>,
    pub peer_keep_alive_interval: Option<Duration>,
    pub peer_max_request_window: Option<usize>,
    pub peer_request_stall_timeout: Option<Duration>,
    pub allow_overwrite: bool,
    pub output_folder: PathBuf,
    pub ratelimits: LimitsConfig,
    pub initial_peers: Vec<SocketAddr>,
    // Keep the first source tracker for private torrents across pause and resume.
    pub private_tracker: Option<url::Url>,
    // The persisted source list can be reused to look up metadata, so keep extras separate.
    pub additional_trackers: Vec<url::Url>,
    pub peer_limit: Option<usize>,
    pub disable_upload: bool,
    pub piece_selector: Option<Arc<dyn PieceSelector>>,
    /// The embedder's bitfield for the first check; see
    /// [`AddTorrentOptions::initial_pieces`](crate::AddTorrentOptions::initial_pieces).
    pub initial_pieces: Option<Box<[u8]>>,
}

impl ManagedTorrentOptions {
    pub const fn disable_upload(&self) -> bool {
        self.disable_upload
    }
}

// Torrent bencodee "info" + some precomputed fields based on it for frequent access.
pub struct TorrentMetadata {
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub torrent_bytes: Bytes,
    pub info_bytes: Bytes,
    pub file_infos: FileInfos,
}

impl TorrentMetadata {
    pub(crate) fn new(
        info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
        torrent_bytes: Bytes,
        info_bytes: Bytes,
    ) -> anyhow::Result<Self> {
        let file_infos = info
            .iter_file_details_ext()
            .map(|fd| {
                Ok::<_, anyhow::Error>(FileInfo {
                    relative_filename: fd.details.filename.to_pathbuf(),
                    offset_in_torrent: fd.offset,
                    piece_range: fd.pieces,
                    len: fd.details.len,
                    attrs: fd.details.attrs(),
                })
            })
            .collect::<anyhow::Result<Vec<FileInfo>>>()?;

        Ok(Self {
            info,
            torrent_bytes,
            info_bytes,
            file_infos,
        })
    }

    pub fn lengths(&self) -> &Lengths {
        self.info.lengths()
    }
}

/// Common information about torrent shared among all possible states.
///
// The reason it's not inlined into ManagedTorrent is to break the Arc cycle:
// ManagedTorrent contains the current torrent state, which in turn needs access to a bunch
// of stuff, but it shouldn't access the state.
pub struct ManagedTorrentShared {
    pub id: TorrentId,
    pub info_hash: Id20,
    pub(crate) spawner: BlockingSpawner,
    pub trackers: HashSet<url::Url>,
    pub peer_id: Id20,
    pub span: tracing::Span,
    pub(crate) options: ManagedTorrentOptions,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) storage_factory: BoxStorageFactory,
    pub(crate) session: Weak<Session>,

    // "dn" from magnet link
    pub(crate) magnet_name: Option<String>,

    pub(crate) client_name_and_version: String,
}

impl ManagedTorrentShared {
    pub(crate) fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

pub struct ManagedTorrent {
    // A pause publishes its state before asynchronous cleanup completes.
    // Keep the drain reachable even if the pausing caller is canceled.
    pub(crate) workers: tokio_util::task::TaskTracker,
    // Pause only signals the check. Deletion has to join its storage writes.
    pub(crate) checks: tokio_util::task::TaskTracker,
    pub(crate) lifecycle: Arc<tokio::sync::Mutex<()>>,
    // Set under the lifecycle lock before the first destructive persistence
    // operation. Duplicate adds also check it without waiting for that lock.
    pub(crate) deletion_pending: AtomicBool,
    // Static torrent configuration that doesn't change.
    pub shared: Arc<ManagedTorrentShared>,
    // Torrent metadata. Maybe be None when the magnet is resolving (not implemented yet)
    pub metadata: ArcSwapOption<TorrentMetadata>,
    pub(crate) state_change_notify: Notify,
    pub(crate) locked: RwLock<ManagedTorrentLocked>,
    // Incremented by invalidate_pieces() under `locked` before any storage drops data, so
    // that a stream can tell whether what it read may come from a replaced piece.
    pub(crate) invalidations: AtomicU64,
}

impl ManagedTorrent {
    pub(crate) fn ensure_not_deleting(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.deletion_pending.load(Ordering::Acquire),
            "torrent deletion pending"
        );
        Ok(())
    }

    pub fn id(&self) -> TorrentId {
        self.shared.id
    }

    pub fn name(&self) -> Option<String> {
        if let Some(m) = &*self.metadata.load() {
            return m
                .info
                .name()
                .map(|n| n.into_owned())
                .or_else(|| self.shared.magnet_name.clone());
        }
        self.shared.magnet_name.clone()
    }

    pub fn shared(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    /// The resolved on-disk folder this torrent's files are written under.
    pub fn output_folder(&self) -> &Path {
        &self.shared.options.output_folder
    }

    pub fn with_metadata<R>(
        &self,
        mut f: impl FnMut(&Arc<TorrentMetadata>) -> R,
    ) -> anyhow::Result<R> {
        let r = self.metadata.load();
        let r = r.as_ref().context("torrent is not resolved")?;
        Ok(f(r))
    }

    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    pub fn only_files(&self) -> Option<Vec<usize>> {
        self.locked.read().only_files.clone()
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&ManagedTorrentState) -> R) -> R {
        f(&self.locked.read().state)
    }

    pub(crate) fn with_quiesced_state_mut<R>(
        &self,
        f: impl FnOnce(&mut ManagedTorrentState) -> R,
    ) -> R {
        f(&mut self.lock_quiesced_state().state)
    }

    pub(crate) fn with_chunk_tracker<R>(
        &self,
        f: impl FnOnce(&ChunkTracker) -> R,
    ) -> anyhow::Result<R> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Paused(p) => Ok(f(&p.chunk_tracker)),
            ManagedTorrentState::Live(l) => Ok(f(l
                .lock_read("chunk_tracker")
                .get_chunks()
                .context("error getting chunks")?)),
            _ => bail!("no chunk tracker, torrent neither paused nor live"),
        }
    }

    /// The torrent's verified pieces, as a bitfield in the order of the `bitfield` message
    /// (BEP 3), once its first check has finished: what an embedder that tracks its storage's
    /// pieces, as with [`AddTorrentOptions::initial_pieces`](crate::AddTorrentOptions::initial_pieces),
    /// records after a full check.
    pub fn have_pieces(&self) -> anyhow::Result<Vec<u8>> {
        self.with_chunk_tracker(|chunks| chunks.get_have_pieces().as_bytes().to_vec())
    }

    /// The bytes received so far of each of `pieces`, in their order, whether
    /// or not they have passed their hash checks. An invalid index counts none.
    pub fn received_piece_bytes(&self, pieces: &[u32]) -> anyhow::Result<Vec<u64>> {
        self.with_chunk_tracker(|chunks| {
            let lengths = chunks.get_lengths();
            pieces
                .iter()
                .map(|&piece| {
                    lengths
                        .validate_piece_index(piece)
                        .map_or(0, |piece| chunks.received_bytes(piece))
                })
                .collect()
        })
    }

    /// Sample a live table without waiting on a busy torrent or shard.
    pub fn try_peer_table_stats(&self) -> live::peers::PeerTableSample {
        use live::peers::PeerTableSample;
        let Some(locked) = self.locked.try_read() else {
            return PeerTableSample::Busy;
        };
        // Borrow through the snapshot so a concurrent pause cannot leave
        // the profiler responsible for tearing down the last live handle.
        match &locked.state {
            ManagedTorrentState::Live(live) => live
                .peer_table_stats()
                .map_or(PeerTableSample::Busy, PeerTableSample::Live),
            _ => PeerTableSample::Inactive,
        }
    }

    /// Get the live state if the torrent is live.
    pub fn live(&self) -> Option<Arc<TorrentStateLive>> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Live(live) => Some(live.clone()),
            _ => None,
        }
    }

    // Get live torrent but wait a bit until it's initialized if it is
    pub(crate) async fn live_wait_initializing(
        &self,
        duration: Duration,
    ) -> Option<Arc<TorrentStateLive>> {
        timeout(duration, self.wait_until_initialized())
            .await
            .ok()?
            .ok()?;
        self.live()
    }

    // Wait for storage without keeping state snapshots and stream lookups
    // behind a potentially slow disk operation.
    fn lock_quiesced_state(&self) -> parking_lot::RwLockWriteGuard<'_, ManagedTorrentLocked> {
        loop {
            let live = self.live();
            if let Some(live) = live.as_ref() {
                self.shared
                    .spawner
                    .block_in_place(|| live.quiesce_storage());
            }
            let g = self.locked.write();
            if let ManagedTorrentState::Live(current) = &g.state
                && !live.as_ref().is_some_and(|live| Arc::ptr_eq(live, current))
            {
                continue;
            }
            return g;
        }
    }

    // Lifecycle callers serialize transitions, but never hold a state
    // guard while waiting for workers. A canceled wait leaves the tracker
    // closed so the next transition can finish the same drain.
    pub(crate) fn begin_pause(&self) -> anyhow::Result<()> {
        let result = self.pause();
        self.workers.close();
        result
    }

    pub(crate) async fn pause_and_drain(&self) -> anyhow::Result<()> {
        let result = self.begin_pause();
        self.workers.wait().await;
        result
    }

    pub(crate) async fn prepare_restart(&self) {
        if self.workers.is_closed() {
            self.workers.wait().await;
        }
    }

    async fn stop_with_error(&self, live: &Arc<TorrentStateLive>, error: anyhow::Error) {
        let _lifecycle = self.lifecycle.lock().await;
        self.shared
            .spawner
            .block_in_place(|| live.quiesce_storage());
        let mut g = self.locked.write();
        if !matches!(&g.state, ManagedTorrentState::Live(current) if Arc::ptr_eq(live, current)) {
            return;
        }
        if let Err(err) = live.pause() {
            warn!(
                id = self.shared.id,
                info_hash = ?self.shared.info_hash,
                "error pausing live torrent during fatal error handling: {err:#}",
            );
        }
        // The receiver uses the failing generation's own cancellation
        // token. Leave joining to the next lifecycle operation.
        self.workers.close();
        g.state = ManagedTorrentState::Error(error);
        self.state_change_notify.notify_waiters();
    }

    /// peer_rx: the peer stream. If start_paused=false, must be set.
    /// start_paused: if set, the torrent will initialize (check file integrity), but will not start
    pub(crate) fn start(
        self: &Arc<Self>,
        peer_rx: Option<PeerStream>,
        start_paused: bool,
    ) -> anyhow::Result<()> {
        fn _start<'a>(
            t: &'a Arc<ManagedTorrent>,
            peer_rx: Option<PeerStream>,
            start_paused: bool,
            session: Arc<Session>,
            g: Option<parking_lot::RwLockWriteGuard<'a, ManagedTorrentLocked>>,
            token: CancellationToken,
        ) -> anyhow::Result<()> {
            let mut g = g.unwrap_or_else(|| t.locked.write());
            anyhow::ensure!(!token.is_cancelled(), "session stopped");

            match &g.state {
                ManagedTorrentState::Live(_) => {
                    bail!("torrent is already live");
                }
                ManagedTorrentState::Initializing(init) => {
                    let init = init.clone();
                    *g.pending_peer_rx.get_mut() = peer_rx;
                    init.clear_pause_request();
                    if !init.try_start_check() {
                        return Ok(());
                    }

                    let t = t.clone();
                    let span = t.shared().span.clone();
                    let token = token.clone();

                    let checking = t.checks.token();
                    spawn_in(
                        &session.tasks.clone(),
                        debug_span!(parent: span.clone(), "initialize_and_start"),
                        "initialize_and_start",
                        async move {
                            let _checking = checking;
                            let concurrent_init_semaphore =
                                session.concurrent_initialize_semaphore.clone();
                            // Queued checks can exit immediately. Once admitted, let
                            // the check finish any filesystem mutations before the
                            // trackers drain. Shutdown requests a pause between pieces.
                            let _permit = tokio::select! {
                                biased;
                                _ = token.cancelled() => {
                                    init.finish_check();
                                    return Ok(());
                                }
                                permit = concurrent_init_semaphore.acquire() =>
                                    permit.context("bug: concurrent init semaphore was closed")?,
                            };

                            let check_result = init.check().await;
                            let mut g = t.locked.write();
                            init.finish_check();
                            // Shutdown may already have finished this registration.
                            // Drop the check result and its writer instead of publishing it.
                            if token.is_cancelled() {
                                return Ok(());
                            }
                            if !matches!(
                                &g.state,
                                ManagedTorrentState::Initializing(current) if Arc::ptr_eq(current, &init)
                            ) {
                                debug!("torrent changed state during the initial check");
                                return Ok(());
                            }

                            let start_paused = g.paused;
                            let peer_rx = g.pending_peer_rx.get_mut().take();
                            match check_result {
                                Ok(paused) => {
                                    g.state = ManagedTorrentState::Paused(paused);
                                    t.state_change_notify.notify_waiters();
                                    _start(&t, peer_rx, start_paused, session, Some(g), token)
                                }
                                Err(err) if err.is::<InitialCheckPaused>() => {
                                    if start_paused {
                                        debug!("initial check paused");
                                        t.state_change_notify.notify_waiters();
                                        return Ok(());
                                    }
                                    // A resume can arrive after the check observes cancellation.
                                    _start(&t, peer_rx, false, session, Some(g), token)
                                }
                                Err(err) => {
                                    let result = anyhow::anyhow!("{err:?}");
                                    g.state = ManagedTorrentState::Error(err);
                                    t.state_change_notify.notify_waiters();
                                    Err(result)
                                }
                            }
                        },
                    );
                    Ok(())
                }
                ManagedTorrentState::Paused(_) => {
                    if start_paused {
                        return Ok(());
                    }
                    let paused = g.state.take().assert_paused();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let live = TorrentStateLive::new(paused, tx, token.clone(), t.workers.clone())?;
                    g.state = ManagedTorrentState::Live(live.clone());
                    t.state_change_notify.notify_waiters();

                    spawn_fatal_errors_receiver(t, &live, rx, token);
                    if let Some(peer_rx) = peer_rx {
                        spawn_peer_adder(&live, peer_rx);
                    }
                    Ok(())
                }
                ManagedTorrentState::Error(_) => {
                    let metadata = t.metadata.load_full().expect("TODO");
                    let initializing = Arc::new(TorrentStateInitializing::new(
                        t.shared.clone(),
                        metadata.clone(),
                        g.only_files.clone(),
                        t.shared
                            .storage_factory
                            .create_and_init(t.shared(), &metadata)?,
                        true,
                    ));
                    g.state = ManagedTorrentState::Initializing(initializing.clone());
                    t.state_change_notify.notify_waiters();

                    // Recurse.
                    _start(t, peer_rx, start_paused, session, Some(g), token)
                }
                ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
            }
        }

        let session = self
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let mut g = self.locked.write();
        // Shutdown can quiesce this registration independently of a
        // suspended caller. It must never race a late tracker reopen.
        anyhow::ensure!(
            !session.cancellation_token().is_cancelled(),
            "session stopped"
        );
        self.workers.reopen();
        if g.paused == start_paused
            && let ManagedTorrentState::Initializing(init) = &g.state
            && init.is_check_running()
        {
            // Keep the pending stream from the request that is already in effect.
            return Ok(());
        }
        g.paused = start_paused;
        let cancellation_token = session.cancellation_token().child_token();

        _start(
            self,
            peer_rx,
            start_paused,
            session,
            Some(g),
            cancellation_token,
        )
    }

    pub fn is_paused(&self) -> bool {
        self.locked.read().paused
    }

    /// Wake peers waiting for a piece to request, after the torrent's
    /// [`PieceSelector`] or its storage's reservations changed.
    pub fn reselect_pieces(&self) {
        if let Some(live) = self.live() {
            live.reselect_pieces();
        }
    }

    /// Reconnect at once the peers that died and wait out a backoff, and
    /// those dropped as not needed, for a stream that needs data now. A
    /// torrent without streams can lose its peers to idle timeouts, and
    /// otherwise its next stream waits for the backoff to end.
    pub fn reconnect_peers(&self) {
        if let Some(live) = self.live() {
            live.reconnect_dead_peers();
            live.reconnect_all_not_needed_peers();
        }
    }

    /// Mark completed pieces as missing, for a storage that no longer holds their data, so that
    /// they are downloaded again when needed. Works whether the torrent is live or paused.
    ///
    /// For each piece the torrent has, the storage is told through
    /// [`TorrentStorage::on_piece_invalidated_if`](crate::storage::TorrentStorage::on_piece_invalidated_if)
    /// with no writer check. Storage may drop the piece then. If it refuses,
    /// the piece stays completed.
    /// Pieces the torrent doesn't have are skipped. Returns the number of pieces marked missing.
    ///
    /// Peers already told about these pieces are not told otherwise, and requests for them are
    /// refused, so this suits torrents that don't upload.
    pub fn invalidate_pieces(&self, pieces: &[ValidPieceIndex]) -> anyhow::Result<usize> {
        self.invalidate_pieces_if(pieces, None)
    }

    /// Like [`Self::invalidate_pieces`], with an optional check on the
    /// initiating writer. `None` performs ordinary eviction. `Some` can refer
    /// to a writer from another torrent. Storage checks that its writes are
    /// still enabled before removing the data.
    pub fn invalidate_pieces_if(
        &self,
        pieces: &[ValidPieceIndex],
        writes_enabled: Option<&AtomicBool>,
    ) -> anyhow::Result<usize> {
        let mut g = self.locked.write();
        self.ensure_not_deleting()?;
        self.invalidations.fetch_add(1, Ordering::Release);
        match &mut g.state {
            ManagedTorrentState::Live(live) => live.invalidate_pieces(pieces, writes_enabled),
            ManagedTorrentState::Paused(paused) => {
                Ok(paused.invalidate_pieces(pieces, writes_enabled))
            }
            s => bail!("can't invalidate pieces of a torrent in {} state", s.name()),
        }
    }

    /// Pause the torrent if it's live.
    pub(crate) fn pause(&self) -> anyhow::Result<()> {
        let mut g = self.lock_quiesced_state();
        match &g.state {
            ManagedTorrentState::Live(live) => {
                let paused = live.pause()?;
                g.state = ManagedTorrentState::Paused(paused);
                g.paused = true;
                self.state_change_notify.notify_waiters();
                Ok(())
            }
            ManagedTorrentState::Initializing(init) => {
                let init = init.clone();
                g.paused = true;
                *g.pending_peer_rx.get_mut() = None;
                init.request_pause();
                self.state_change_notify.notify_waiters();
                Ok(())
            }
            ManagedTorrentState::Paused(_) => {
                bail!("torrent is already paused");
            }
            ManagedTorrentState::Error(_) => {
                bail!("can't pause torrent in error state")
            }
            ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
        }
    }

    /// Get stats.
    pub fn stats(&self) -> TorrentStats {
        use stats::TorrentStatsState as S;
        let mut resp = TorrentStats {
            total_bytes: self
                .metadata
                .load()
                .as_ref()
                .map(|r| r.info.lengths().total_length())
                .unwrap_or_default(),
            file_progress: Vec::new(),
            state: S::Error,
            error: None,
            progress_bytes: 0,
            uploaded_bytes: 0,
            finished: false,
            live: None,
        };

        {
            let g = self.locked.read();
            match &g.state {
                ManagedTorrentState::Initializing(i) => {
                    resp.state = S::Initializing { paused: g.paused };
                    resp.progress_bytes = i.checked_bytes.load(Ordering::Relaxed);
                }
                ManagedTorrentState::Paused(p) => {
                    resp.state = S::Paused;
                    let hns = p.hns();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.file_progress = p.chunk_tracker.per_file_have_bytes().to_owned();
                }
                ManagedTorrentState::Live(l) => {
                    resp.state = S::Live;
                    let live_stats = LiveStats::from(l.as_ref());
                    let hns = l.get_hns().unwrap_or_default();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.uploaded_bytes = l.get_uploaded_bytes();
                    resp.file_progress = l
                        .lock_read("file_progress")
                        .get_chunks()
                        .ok()
                        .map(|c| c.per_file_have_bytes().to_owned())
                        .unwrap_or_default();
                    resp.live = Some(live_stats);
                }
                ManagedTorrentState::Error(e) => {
                    resp.state = S::Error;
                    resp.error = Some(format!("{e:?}"))
                }
                ManagedTorrentState::None => {
                    resp.state = S::Error;
                    resp.error = Some("bug: torrent in broken \"None\" state".to_string());
                }
            }
        }

        resp
    }

    #[inline(never)]
    pub fn wait_until_initialized(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            // TODO: rewrite, this polling is horrible
            loop {
                self.ensure_not_deleting()?;
                let done = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) => Ok(false),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("bug: torrent state is None"),
                    _ => Ok(true),
                })?;
                if done {
                    return Ok(());
                }
                let _ = timeout(
                    Duration::from_millis(100),
                    self.state_change_notify.notified(),
                )
                .await;
            }
        }
        .boxed()
    }

    #[inline(never)]
    pub fn wait_until_completed(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            // TODO: rewrite, this polling is horrible
            let live = loop {
                self.ensure_not_deleting()?;
                let live = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) | ManagedTorrentState::Paused(_) => {
                        Ok(None)
                    }
                    ManagedTorrentState::Live(l) => Ok(Some(l.clone())),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("bug: torrent state is None"),
                })?;
                if let Some(live) = live {
                    break live;
                }
                let _ = timeout(Duration::from_secs(1), self.state_change_notify.notified()).await;
            };

            live.wait_until_completed().await;
            Ok(())
        }
        .boxed()
    }

    // Returns true if needed to unpause torrent.
    // This is just implementation detail - it's easier to pause/unpause than to tinker with internals.
    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context("torrent is not resolved")?;
        let file_count = metadata.file_infos.len();
        for f in only_files.iter().copied() {
            if f >= file_count {
                anyhow::bail!("only_files contains invalid value {f}")
            }
        }

        // if live, need to update chunk tracker
        // - if already finished: need to pause, then unpause (to reopen files etc)
        // if paused, need to update chunk tracker

        let mut g = self.locked.write();
        match &mut g.state {
            ManagedTorrentState::Initializing(_) => bail!("can't update initializing torrent"),
            ManagedTorrentState::Error(_) => {}
            ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => {
                p.update_only_files(only_files)?;
            }
            ManagedTorrentState::Live(l) => {
                l.update_only_files(only_files)?;
            }
        };

        g.only_files = Some(only_files.iter().copied().collect());
        Ok(())
    }
}

pub type ManagedTorrentHandle = Arc<ManagedTorrent>;

fn spawn_fatal_errors_receiver(
    state: &Arc<ManagedTorrent>,
    live: &Arc<TorrentStateLive>,
    rx: tokio::sync::oneshot::Receiver<anyhow::Error>,
    token: CancellationToken,
) {
    let span = state.shared.span.clone();
    let id = state.shared.id;
    let info_hash = state.shared.info_hash;
    let state = Arc::downgrade(state);
    let live = Arc::downgrade(live);
    spawn_with_cancel::<&'static str>(
        debug_span!(parent: span, "fatal_errors_receiver"),
        "fatal_errors_receiver",
        token,
        async move {
            let e = match rx.await {
                Ok(e) => e,
                Err(_) => return Ok(()),
            };
            if let (Some(state), Some(live)) = (state.upgrade(), live.upgrade()) {
                state.stop_with_error(&live, e).await;
            } else {
                warn!(
                    ?id,
                    ?info_hash,
                    "tried to stop the torrent with error, but couldn't upgrade the arc"
                );
            }
            Ok(())
        },
    );
}

fn spawn_peer_adder(live: &Arc<TorrentStateLive>, mut peer_rx: PeerStream) {
    live.spawn(
        debug_span!(parent: live.torrent().span.clone(), "external_peer_adder"),
        format!("[{}]external_peer_adder", live.shared.id),
        {
            let live = live.clone();
            async move {
                let live = {
                    let weak = Arc::downgrade(&live);
                    drop(live);
                    weak
                };

                loop {
                    match timeout(Duration::from_secs(5), peer_rx.next()).await {
                        Ok(Some(peer)) => {
                            trace!(?peer, "received peer");
                            let live = match live.upgrade() {
                                Some(live) => live,
                                None => return Ok(()),
                            };
                            live.add_peer_if_not_seen(peer)?;
                        }
                        Ok(None) => {
                            debug!("peer_rx closed, closing peer adder");
                            return Ok(());
                        }
                        // If timeout, check if the torrent is live.
                        Err(_) if live.strong_count() == 0 => {
                            debug!("timed out waiting for peers, torrent isn't live, closing peer adder");
                            return Ok(());
                        }
                        Err(_) => continue,
                    }
                }
            }
        },
    );
}
