// The main logic of rqbit is here - connecting to peers, reading and writing messages
// to them, tracking peer state etc.
//
// ## Architecture
// There are many tasks cooperating to download the torrent. Tasks communicate both with message passing
// and shared memory.
//
// ### Shared locked state
// Shared state is access by almost all actors through RwLocks.
//
// There's one source of truth (TorrentStateLocked) for which chunks we have, need, and what peers are we waiting them from.
//
// Peer states that are important to the outsiders (tasks other than manage_peer) are in a sharded hash-map (DashMap)
//
// ### Tasks (actors)
// Peer adder task:
// - spawns new peers as they become known. It pulls them from a queue. The queue is filled in by DHT and torrent trackers.
//   Also gets updated when peers are reconnecting after errors.
//
// Each peer has one main task "manage_peer". It's composed of 2 futures running as one task through tokio::select:
// - "manage_peer" - this talks to the peer over network and calls callbacks on PeerHandler. The callbacks are not async,
//   and are supposed to finish quickly (apart from writing to disk, which is accounted for as "spawn_blocking").
// - "peer_chunk_requester" - this continuously sends requests for chunks to the peer.
//   it may steal chunks/pieces from other peers.
//
// ## Peer lifecycle
// Outgoing peers move from Queued to Connecting to Live. An incoming
// connection can enter Live directly or take over an idle or queued address.
// On disconnect, release in-flight work and remove a source-only entry.
// If the peer advertised a different listener, retain it under its own address.
// A failed outgoing attempt normally schedules a retry with backoff. A
// listener learned from an incoming peer can instead stay dormant until
// discovery or a reconnect scan. Deferred peers wake when demand returns.
//
// > NOTE: deadlock notice:
// > peers and stateLocked are behind 2 different locks.
// > if you lock them in different order, this may deadlock.
// >
// > so don't lock them both at the same time at all, or at the worst lock them in the
// > same order (peers one first, then the global one).

pub mod peer;
pub mod peers;
pub mod stats;

use std::{
    borrow::Cow,
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use buffers::{ByteBuf, ByteBufOwned};
use clone_to_owned::CloneToOwned;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, Lengths, ValidPieceIndex},
    spawn_utils::{spawn_with_cancel, spawn_with_cancel_in},
    speed_estimator::SpeedEstimator,
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use peer_binary_protocol::{
    Handshake, Message, Piece, Request,
    extended::{
        self, ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
};
use tokio::sync::{
    Notify, OwnedSemaphorePermit, Semaphore,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};

use itertools::Either;

use crate::{
    Error,
    chunk_tracker::{ChunkMarkingResult, ChunkTracker, HaveNeededSelected},
    file_ops::FileOps,
    limits::Limits,
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    piece_tracker::{AcquireRequest, AcquireResult, ChunkClaim, PieceTracker},
    session::CheckedIncomingConnection,
    session_stats::SessionStats,
    stream_connect::ConnectionKind,
    torrent_state::{peer::Peer, utils::atomic_inc},
    type_aliases::{BF, FilePriorities, FileStorage, PeerHandle},
};

use self::{
    peer::{
        PeerRx, PeerState, PeerTx, RemoveInflightRequestResult,
        stats::{
            atomic::PeerCountersAtomic as AtomicPeerCounters,
            snapshot::{PeerStatsFilter, PeerStatsSnapshot},
        },
    },
    peers::PeerStates,
    stats::{atomic::AtomicStats, snapshot::StatsSnapshot},
};

use super::{
    ManagedTorrentShared, TorrentMetadata,
    paused::TorrentStatePaused,
    streaming::TorrentStreams,
    utils::{TimedExistence, timeit},
};

fn make_piece_bitfield(lengths: &Lengths) -> BF {
    BF::from_boxed_slice(vec![0; lengths.piece_bitfield_bytes()].into_boxed_slice())
}

pub(crate) struct TorrentStateLocked {
    // Coordinates piece state: what chunks we have, need, and what pieces are in-flight.
    // If this is None, the torrent was paused, and this live state is useless, and needs to be dropped.
    pub(crate) pieces: Option<PieceTracker>,

    // The sorted file list in which order to download them.
    file_priorities: FilePriorities,

    // If this is None, then it was already used
    fatal_errors_tx: Option<tokio::sync::oneshot::Sender<anyhow::Error>>,

    unflushed_bitv_bytes: u64,
}

impl TorrentStateLocked {
    pub(crate) fn get_chunks(&self) -> crate::Result<&ChunkTracker> {
        self.pieces
            .as_ref()
            .map(|p| p.chunks())
            .ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces(&self) -> crate::Result<&PieceTracker> {
        self.pieces.as_ref().ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces_mut(&mut self) -> crate::Result<&mut PieceTracker> {
        self.pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)
    }

    fn try_flush_bitv(&mut self, shared: &ManagedTorrentShared, flush_async: bool) {
        if self.unflushed_bitv_bytes == 0 {
            return;
        }
        trace!("trying to flush bitfield");
        if let Some(Err(e)) = self
            .pieces
            .as_mut()
            .map(|pt| pt.flush_have_pieces(flush_async))
        {
            warn!(id=?shared.id, info_hash = ?shared.info_hash, "error flushing bitfield: {e:#}");
        } else {
            trace!("flushed bitfield");
            self.unflushed_bitv_bytes = 0;
        }
    }
}

const FLUSH_BITV_EVERY_BYTES: u64 = 16 * 1024 * 1024;

pub enum AddIncomingPeerResult {
    Added,
    AlreadyActive,
    ConcurrencyLimitReached,
}

pub struct TorrentStateLive {
    pub(crate) workers: tokio_util::task::TaskTracker,
    peers: PeerStates,
    pub(crate) shared: Arc<ManagedTorrentShared>,
    metadata: Arc<TorrentMetadata>,
    _locked: RwLock<TorrentStateLocked>,

    pub(crate) files: FileStorage,

    // Pause takes this exclusively before handing off storage. Completion
    // holds it across storage publication and the engine's HAVE update.
    piece_completion: RwLock<()>,
    per_piece_locks: Vec<Mutex<()>>,

    stats: AtomicStats,
    lengths: Lengths,

    // Limits how many active (occupying network resources) peers there are at a moment in time.
    peer_semaphore: Arc<Semaphore>,

    // The queue for peer manager to connect to them.
    peer_queue_tx: UnboundedSender<SocketAddr>,

    finished_notify: Notify,
    new_pieces_notify: Notify,

    down_speed_estimator: SpeedEstimator,
    up_speed_estimator: SpeedEstimator,
    cancellation_token: CancellationToken,

    session_stats: Arc<SessionStats>,

    pub(crate) streams: Arc<TorrentStreams>,
    have_broadcast_tx: tokio::sync::broadcast::Sender<ValidPieceIndex>,

    ratelimit_upload_tx: tokio::sync::mpsc::UnboundedSender<(
        tokio::sync::mpsc::UnboundedSender<WriterRequest>,
        ChunkInfo,
    )>,
    ratelimits: Limits,
}

impl TorrentStateLive {
    fn max_request_window(&self) -> usize {
        self.shared
            .options
            .peer_max_request_window
            .unwrap_or(DEFAULT_PEER_REQUEST_WINDOW)
            .max(1)
    }

    pub(crate) fn new(
        paused: TorrentStatePaused,
        fatal_errors_tx: tokio::sync::oneshot::Sender<anyhow::Error>,
        cancellation_token: CancellationToken,
        workers: tokio_util::task::TaskTracker,
    ) -> anyhow::Result<Arc<Self>> {
        let (peer_queue_tx, peer_queue_rx) = unbounded_channel();
        let session = paused
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let session_stats = session.stats.clone();
        let down_speed_estimator = SpeedEstimator::default();
        let up_speed_estimator = SpeedEstimator::default();

        let have_bytes = paused.chunk_tracker.get_hns().have_bytes;
        let lengths = *paused.chunk_tracker.get_lengths();

        // TODO: make it configurable
        let file_priorities = {
            let mut pri = (0..paused.metadata.file_infos.len()).collect::<Vec<usize>>();
            // sort by filename, cause many torrents have random sort order.
            pri.sort_unstable_by_key(|id| {
                paused
                    .metadata
                    .file_infos
                    .get(*id)
                    .map(|fi| fi.relative_filename.as_path())
            });
            pri
        };

        let (have_broadcast_tx, _) = tokio::sync::broadcast::channel(128);

        let (ratelimit_upload_tx, ratelimit_upload_rx) = tokio::sync::mpsc::unbounded_channel::<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>();
        let ratelimits = Limits::new(paused.shared.options.ratelimits);

        let state = Arc::new(TorrentStateLive {
            shared: paused.shared.clone(),
            metadata: paused.metadata.clone(),
            peers: PeerStates::new(
                session_stats.peers.clone(),
                paused.shared.options.disable_upload(),
            ),
            _locked: RwLock::new(TorrentStateLocked {
                pieces: Some(PieceTracker::new(paused.chunk_tracker)),
                file_priorities,
                fatal_errors_tx: Some(fatal_errors_tx),
                unflushed_bitv_bytes: 0,
            }),
            files: paused.files,
            stats: AtomicStats {
                have_bytes: AtomicU64::new(have_bytes),
                ..Default::default()
            },
            lengths,
            peer_semaphore: Arc::new(Semaphore::new(
                paused.shared.options.peer_limit.unwrap_or(128),
            )),
            new_pieces_notify: Notify::new(),
            peer_queue_tx,
            finished_notify: Notify::new(),
            down_speed_estimator,
            up_speed_estimator,
            workers,
            cancellation_token,
            have_broadcast_tx,
            session_stats,
            streams: paused.streams,
            piece_completion: RwLock::new(()),
            per_piece_locks: (0..lengths.total_pieces())
                .map(|_| Mutex::new(()))
                .collect(),
            ratelimit_upload_tx,
            ratelimits,
        });

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "speed_estimator_updater"),
            format!("[{}]speed_estimator_updater", state.shared.id),
            {
                let state = Arc::downgrade(&state);
                async move {
                    loop {
                        let state = match state.upgrade() {
                            Some(state) => state,
                            None => return Ok(()),
                        };
                        let now = Instant::now();
                        let stats = state.stats_snapshot();
                        let fetched = stats.fetched_bytes;
                        // A pause takes the chunk tracker after cancelling
                        // this task, which may already be waiting for the
                        // lock; the torrent is then paused, not failed.
                        let Ok(remaining) = state
                            .lock_read("get_remaining_bytes")
                            .get_chunks()
                            .map(|chunks| chunks.get_remaining_bytes())
                        else {
                            return Ok(());
                        };
                        state
                            .down_speed_estimator
                            .add_snapshot(fetched, Some(remaining), now);
                        state
                            .up_speed_estimator
                            .add_snapshot(stats.uploaded_bytes, None, now);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            },
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "peer_adder"),
            format!("[{}]peer_adder", state.shared.id),
            state.clone().task_peer_adder(peer_queue_rx),
        );

        state.spawn(
            debug_span!(parent: state.shared.span.clone(), "upload_scheduler"),
            format!("[{}]upload_scheduler", state.shared.id),
            state.clone().task_upload_scheduler(ratelimit_upload_rx),
        );
        Ok(state)
    }

    #[track_caller]
    pub(crate) fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = crate::Result<()>> + Send + 'static,
    ) {
        // The session tracks the torrent's tasks, so stopping it waits for
        // them.
        match self.shared.session.upgrade() {
            Some(session) => spawn_with_cancel_in(
                &session.tasks,
                span,
                name,
                self.cancellation_token.clone(),
                self.workers
                    .track_future(librqbit_core::spawn_utils::with_torrent_workers(
                        self.workers.clone(),
                        librqbit_core::spawn_utils::NetworkGate::run(
                            session.network_gate.clone(),
                            fut,
                        ),
                    )),
            ),
            None => spawn_with_cancel(span, name, self.cancellation_token.clone(), fut),
        };
    }

    pub fn down_speed_estimator(&self) -> &SpeedEstimator {
        &self.down_speed_estimator
    }

    pub fn up_speed_estimator(&self) -> &SpeedEstimator {
        &self.up_speed_estimator
    }

    pub(crate) fn add_incoming_peer(
        self: &Arc<Self>,
        checked_peer: CheckedIncomingConnection,
    ) -> anyhow::Result<AddIncomingPeerResult> {
        use dashmap::mapref::entry::Entry;
        let (tx, rx) = unbounded_channel();
        let permit = match self.peer_semaphore.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                debug!("limit of live peers reached, dropping incoming peer");
                self.peers.with_peer(checked_peer.addr, |p| {
                    atomic_inc(&p.stats.counters.incoming_connections);
                });
                return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
            }
        };

        let counters = match self.peers.states.entry(checked_peer.addr) {
            Entry::Occupied(mut occ) => {
                let peer = occ.get_mut();
                if let Err(e) = peer.incoming_connection(
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                ) {
                    match e {
                        peer::IncomingConnectionResult::AlreadyActive => {
                            debug!(
                                addr = %checked_peer.addr,
                                kind = %checked_peer.kind,
                                "peer already active, ignoring incoming connection"
                            );
                            return Ok(AddIncomingPeerResult::AlreadyActive);
                        }
                    }
                }
                peer.stats.counters.clone()
            }
            Entry::Vacant(vac) => {
                atomic_inc(&self.peers.stats.seen);
                atomic_inc(&self.peers.session_stats.seen);
                let peer = Peer::new_live_for_incoming_connection(
                    *vac.key(),
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                );
                let counters = peer.stats.counters.clone();
                vac.insert(peer);
                counters
            }
        };
        atomic_inc(&counters.incoming_connections);

        self.spawn(
            debug_span!(
                parent: self.shared.span.clone(),
                "manage_incoming_peer",
                addr = %checked_peer.addr
            ),
            format!(
                "[{}][addr={}]manage_incoming_peer",
                self.shared.id, checked_peer.addr
            ),
            aframe!(
                self.clone()
                    .task_manage_incoming_peer(checked_peer, counters, tx, rx, permit)
            ),
        );
        Ok(AddIncomingPeerResult::Added)
    }

    async fn task_upload_scheduler(
        self: Arc<Self>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<(
            tokio::sync::mpsc::UnboundedSender<WriterRequest>,
            ChunkInfo,
        )>,
    ) -> crate::Result<()> {
        while let Some((tx, ci)) = rx.recv().await {
            tokio::select! {
                _ = tx.closed() => {
                    continue;
                }
                res = self.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                    res?;
                }
            };
            if let Some(session) = self.shared.session.upgrade() {
                tokio::select! {
                    _ = tx.closed() => {
                        continue;
                    }
                    res = session.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                        res?;
                    }
                }
            }
            let _ = tx.send(WriterRequest::ReadChunkRequest(ci));
        }
        Ok(())
    }

    fn incoming_handler(
        self: &Arc<Self>,
        addr: SocketAddr,
        counters: Arc<AtomicPeerCounters>,
        tx: PeerTx,
    ) -> PeerHandler {
        PeerHandler {
            addr,
            incoming: true,
            advertised_listener: Mutex::new(None),
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(self.max_request_window())),
            state: self.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: self.cancellation_token.child_token(),
            client_name_and_version: self.shared.client_name_and_version().to_owned(),
        }
    }

    // Drive the real disconnect and cleanup callbacks separately so an
    // eviction can finish in between, without relying on socket timing.
    #[cfg(test)]
    pub(crate) fn closing_seed_for_test(
        self: &Arc<Self>,
        source: SocketAddr,
        listener: SocketAddr,
        previously_advertised: bool,
    ) -> impl FnOnce() -> crate::Result<()> + use<> {
        if previously_advertised {
            let failed = peers::Disconnect {
                completed_scans: self.peers.completed_scans(),
                needed: true,
                closing: false,
            };
            assert_eq!(self.peers.remember_listener(listener, failed), None);
            assert_eq!(self.peers.stats().dead, 1);
        }
        let (tx, mut rx) = unbounded_channel();
        let peer = Peer::new_live_for_incoming_connection(
            source,
            Id20::default(),
            tx.clone(),
            &self.peers,
            ConnectionKind::Tcp,
        );
        let handler = self.incoming_handler(source, peer.stats.counters.clone(), tx);
        *handler.advertised_listener.lock() = Some(listener);
        self.peers.states.insert(source, peer);
        let count = self.lengths.total_pieces() as usize;
        self.peers
            .update_bitfield(
                source,
                BF::from_boxed_slice(vec![0xff; count.div_ceil(8)].into_boxed_slice()),
                count,
            )
            .unwrap();
        self.disconnect_all_peers_that_have_full_torrent();
        assert!(matches!(
            rx.try_recv(),
            Ok(WriterRequest::Disconnect(Ok(())))
        ));
        move || handler.on_peer_died(None)
    }

    async fn task_manage_incoming_peer(
        self: Arc<Self>,
        checked_peer: CheckedIncomingConnection,
        counters: Arc<AtomicPeerCounters>,
        tx: PeerTx,
        rx: PeerRx,
        permit: OwnedSemaphorePermit,
    ) -> crate::Result<()> {
        let handler = self.incoming_handler(checked_peer.addr, counters, tx);
        let _token_guard = handler.cancel_token.clone().drop_guard();
        let options = PeerConnectionOptions {
            connect_timeout: self.shared.options.peer_connect_timeout,
            read_write_timeout: self.shared.options.peer_read_write_timeout,
            keep_alive_interval: self.shared.options.peer_keep_alive_interval,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            checked_peer.addr,
            self.shared.info_hash,
            self.shared.peer_id,
            &handler,
            Some(options),
            self.shared.spawner.clone(),
            self.shared.connector.clone(),
        );
        let requester = handler.task_peer_chunk_requester();

        let res = tokio::select! {
            r = requester => {r}
            r = peer_connection.manage_peer_incoming(
                rx,
                checked_peer,
                self.have_broadcast_tx.subscribe()
            ) => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        };
        drop(permit);
        Ok(())
    }

    async fn task_manage_outgoing_peer(
        self: Arc<Self>,
        addr: SocketAddr,
        permit: OwnedSemaphorePermit,
    ) -> crate::Result<()> {
        let state = self;
        let Some((rx, tx)) = state
            .peers
            .try_start_dial(addr, || !state.is_finished_and_no_active_streams())
        else {
            return Ok(());
        };
        let counters = state
            .peers
            .with_peer(addr, |p| p.stats.counters.clone())
            .ok_or(Error::BugPeerNotFound)?;

        let handler = PeerHandler {
            addr,
            incoming: false,
            advertised_listener: Mutex::new(None),
            on_bitfield_notify: Default::default(),
            flow_control: Mutex::new(PeerFlowControl::new(state.max_request_window())),
            state: state.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: state.cancellation_token.child_token(),
            client_name_and_version: state.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();

        let options = PeerConnectionOptions {
            connect_timeout: state.shared.options.peer_connect_timeout,
            read_write_timeout: state.shared.options.peer_read_write_timeout,
            keep_alive_interval: state.shared.options.peer_keep_alive_interval,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            addr,
            state.shared.info_hash,
            state.shared.peer_id,
            &handler,
            Some(options),
            state.shared.spawner.clone(),
            state.shared.connector.clone(),
        );
        let requester = aframe!(
            handler
                .task_peer_chunk_requester()
                .instrument(debug_span!("chunk_requester"))
        );
        let conn_manager = aframe!(
            peer_connection
                .manage_peer_outgoing(rx, state.have_broadcast_tx.subscribe())
                .instrument(debug_span!("peer_connection"))
        );

        handler
            .counters
            .outgoing_connection_attempts
            .fetch_add(1, Ordering::Relaxed);
        let res = tokio::select! {
            r = requester => {r}
            r = conn_manager => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        }
        drop(permit);
        Ok(())
    }

    fn enqueue_peer(
        &self,
        addr: SocketAddr,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<SocketAddr>> {
        atomic_inc(&self.peers.activity.queue_depth);
        self.peer_queue_tx.send(addr).inspect_err(|_| {
            self.peers
                .activity
                .queue_depth
                .fetch_sub(1, Ordering::Relaxed);
        })
    }

    async fn task_peer_adder(
        self: Arc<Self>,
        mut peer_queue_rx: UnboundedReceiver<SocketAddr>,
    ) -> crate::Result<()> {
        let state = self;
        loop {
            let addr = peer_queue_rx.recv().await.ok_or(Error::TorrentIsNotLive)?;
            state
                .peers
                .activity
                .queue_depth
                .fetch_sub(1, Ordering::Relaxed);
            if state.peers.disable_upload
                && !state
                    .peers
                    .should_dial(addr, || !state.is_finished_and_no_active_streams())
            {
                continue;
            }

            let permit = state.peer_semaphore.clone().acquire_owned().await?;
            state.spawn(
                debug_span!(parent: state.shared.span.clone(), "manage_peer", peer = ?addr),
                format!("[{}][addr={addr}]manage_peer", state.shared.id),
                aframe!(state.clone().task_manage_outgoing_peer(addr, permit)),
            );
        }
    }

    pub fn torrent(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    pub fn info(&self) -> &ValidatedTorrentMetaV1Info<ByteBufOwned> {
        &self.metadata.info
    }
    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }
    pub fn peer_id(&self) -> Id20 {
        self.shared.peer_id
    }
    pub(crate) fn file_ops(&self) -> FileOps<'_> {
        FileOps::new(&self.metadata.info, &*self.files, &self.metadata.file_infos)
    }

    pub(crate) fn lock_read(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockReadGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.read()), reason)
    }
    pub(crate) fn lock_write(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockWriteGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.write()), reason)
    }

    fn set_peer_live(&self, handle: PeerHandle, h: Handshake, connection_kind: ConnectionKind) {
        self.peers.with_peer_mut(handle, "set_peer_live", |p| {
            p.connecting_to_live(h.peer_id, &self.peers, connection_kind);
        });
    }

    pub fn get_uploaded_bytes(&self) -> u64 {
        self.stats.uploaded_bytes.load(Ordering::Relaxed)
    }
    pub fn get_downloaded_bytes(&self) -> u64 {
        self.stats
            .downloaded_and_checked_bytes
            .load(Ordering::Acquire)
    }

    pub fn get_approx_have_bytes(&self) -> u64 {
        self.stats.have_bytes.load(Ordering::Relaxed)
    }

    pub fn get_hns(&self) -> Option<HaveNeededSelected> {
        self.lock_read("get_hns")
            .get_chunks()
            .ok()
            .map(|c| *c.get_hns())
    }

    fn transmit_haves(&self, index: ValidPieceIndex) {
        let _ = self.have_broadcast_tx.send(index);
    }

    fn screened_peer(
        &self,
        mut addr: SocketAddr,
        source: Option<IpAddr>,
    ) -> crate::Result<Option<SocketAddr>> {
        let session = self
            .shared
            .session
            .upgrade()
            .ok_or(Error::SessionDestroyed)?;

        if session.ipv4_only && addr.is_ipv6() {
            atomic_inc(&self.peers.activity.rejected_ipv6);
            debug!(?addr, "skipping ipv6 peer (ipv4_only=true)");
            // BEP 10's IPv6 address can be an alternative to the IPv4
            // transport. Keep the advertised port and screen the fallback.
            let Some(IpAddr::V4(ip)) = source else {
                return Ok(None);
            };
            addr.set_ip(IpAddr::V4(ip));
        }

        if addr.port() == 0 {
            atomic_inc(&self.peers.activity.rejected_port_zero);
            debug!(?addr, "skipping peer with port 0");
            return Ok(None);
        }

        if session.blocklist.has(addr.ip()) {
            session
                .stats
                .counters
                .blocked_outgoing
                .fetch_add(1, Ordering::Relaxed);
            atomic_inc(&self.peers.activity.rejected_blocklist);
            debug!(?addr, "blocked outgoing connection (by the blacklist)");
            return Ok(None);
        }

        if session
            .allowlist
            .as_ref()
            .is_some_and(|l| !l.has(addr.ip()))
        {
            session
                .stats
                .counters
                .blocked_outgoing
                .fetch_add(1, Ordering::Relaxed);
            atomic_inc(&self.peers.activity.rejected_allowlist);
            debug!(?addr, "blocked outgoing connection (by the allowlist)");
            return Ok(None);
        }

        Ok(Some(addr))
    }

    pub(crate) fn add_peer_if_not_seen(&self, addr: SocketAddr) -> crate::Result<bool> {
        if self.screened_peer(addr, None)?.is_none() {
            return Ok(false);
        }
        match self.peers.add_if_not_seen(addr) {
            Some(handle) => handle,
            None => return Ok(false),
        };

        self.enqueue_peer(addr)
            .ok()
            .ok_or(Error::TorrentIsNotLive)?;
        Ok(true)
    }

    pub(super) fn peer_table_stats(&self) -> Option<peers::PeerTableStats> {
        self.peers.try_snapshot()
    }

    pub fn stats_snapshot(&self) -> StatsSnapshot {
        use Ordering::*;
        let downloaded_bytes = self.stats.downloaded_and_checked_bytes.load(Relaxed);
        StatsSnapshot {
            downloaded_and_checked_bytes: downloaded_bytes,
            downloaded_and_checked_pieces: self.stats.downloaded_and_checked_pieces.load(Relaxed),
            fetched_bytes: self.stats.fetched_bytes.load(Relaxed),
            uploaded_bytes: self.stats.uploaded_bytes.load(Relaxed),
            total_piece_download_ms: self.stats.total_piece_download_ms.load(Relaxed),
            peer_stats: self.peers.stats(),
        }
    }

    pub fn per_peer_stats_snapshot(&self, filter: PeerStatsFilter) -> PeerStatsSnapshot {
        PeerStatsSnapshot {
            peers: self
                .peers
                .states
                .iter()
                .filter(|e| filter.state.matches(e.value().get_state()))
                .map(|e| (e.key().to_string(), e.value().into()))
                .collect(),
        }
    }

    pub async fn wait_until_completed(&self) {
        loop {
            // The selection can change again before a notified waiter runs.
            // Subscribe before checking so completion cannot race the wait.
            let finished = self.finished_notify.notified();
            if self.is_finished() {
                return;
            }
            finished.await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_cancellation(&self) {
        self.cancellation_token.cancelled().await;
    }

    pub(crate) fn quiesce_storage(&self) {
        self.cancellation_token.cancel();
        let _completion = self.piece_completion.write();
        self.files.quiesce_writes();
    }

    pub(crate) fn pause(&self) -> anyhow::Result<TorrentStatePaused> {
        debug_assert!(self.cancellation_token.is_cancelled());
        let mut g = self.lock_write("pause");

        // It should be impossible to make a fatal error after pausing.
        g.fatal_errors_tx.take();

        let piece_tracker = g
            .pieces
            .take()
            .context("bug: pausing already paused torrent")?;
        let files = self.files.take()?;
        for piece in piece_tracker.incomplete_pieces() {
            files.release_piece(piece);
        }
        let chunk_tracker = piece_tracker.into_chunks();

        Ok(TorrentStatePaused {
            shared: self.shared.clone(),
            metadata: self.metadata.clone(),
            files,
            chunk_tracker,
            streams: self.streams.clone(),
        })
    }

    pub(crate) fn on_fatal_error(&self, e: anyhow::Error) -> anyhow::Result<()> {
        let mut g = self.lock_write("fatal_error");
        let tx = g
            .fatal_errors_tx
            .take()
            .context("fatal_errors_tx already taken")?;
        let res = anyhow::anyhow!("fatal error: {:?}", e);
        if tx.send(e).is_err() {
            warn!(id=self.shared.id, info_hash=?self.shared.info_hash, "there's nowhere to send fatal error, receiver is dead");
        }
        Err(res)
    }

    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let hns = self
            .lock_write("update_only_files")
            .get_pieces_mut()?
            .update_only_files(&self.metadata.file_infos, only_files)?;
        // With the state lock released. A dying peer holds its shard of the peer table
        // while it asks whether the torrent is finished (on_peer_died), so touching the
        // table under the state lock is the reverse order, and the two deadlock.
        if hns.finished() {
            // Deselection can satisfy a waiter without another piece arriving.
            self.finished_notify.notify_waiters();
        } else {
            self.reconnect_all_not_needed_peers();
        }
        Ok(())
    }

    // If we have all selected pieces but not necessarily all pieces.
    pub(crate) fn is_finished(&self) -> bool {
        self.get_hns().map(|h| h.finished()).unwrap_or_default()
    }

    fn has_active_streams_unfinished_files(&self, state: &TorrentStateLocked) -> bool {
        let chunks = match state.get_chunks() {
            Ok(c) => c,
            Err(_) => return false,
        };
        self.streams
            .streamed_file_ids()
            .any(|file_id| !chunks.is_file_finished(&self.metadata.file_infos[file_id]))
    }

    // We might have the torrent "finished" i.e. no selected files. But if someone is streaming files despite
    // them being selected, we aren't fully "finished".
    fn is_finished_and_no_active_streams(&self) -> bool {
        self.is_finished()
            && !self.has_active_streams_unfinished_files(
                &self.lock_read("is_finished_and_dont_need_peers"),
            )
    }

    fn complete_verified_piece(
        &self,
        id: ValidPieceIndex,
        download_time: Duration,
    ) -> anyhow::Result<u64> {
        let completion = self.piece_completion.read();
        // A hash check can finish on this generation after pause has moved
        // its storage. Don't call the old storage in that case.
        if self.cancellation_token.is_cancelled() {
            anyhow::bail!("torrent stopped before piece completion");
        }
        let stored = self.files.on_piece_completed(id);
        let mut g = self.lock_write("complete_verified_piece");
        let locked = &mut **g;
        let pieces = locked.get_pieces_mut()?;
        if let Err(error) = stored {
            pieces.mark_piece_hash_failed(id);
            self.files.release_piece(id);
            self.new_pieces_notify.notify_waiters();
            return Err(error.context("file storage could not complete a verified piece"));
        }
        self.mark_piece_hash_ok(pieces, id);

        let piece_len = self.lengths.piece_length(id) as u64;
        self.stats
            .downloaded_and_checked_bytes
            .fetch_add(piece_len, Ordering::Release);
        self.stats
            .downloaded_and_checked_pieces
            .fetch_add(1, Ordering::Release);
        self.stats
            .have_bytes
            .fetch_add(piece_len, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.stats
            .total_piece_download_ms
            .fetch_add(download_time.as_millis() as u64, Ordering::Relaxed);

        self.streams
            .wake_streams_on_piece_completed(id, self.metadata.lengths());

        locked.unflushed_bitv_bytes += piece_len;
        if locked.unflushed_bitv_bytes >= FLUSH_BITV_EVERY_BYTES {
            locked.try_flush_bitv(&self.shared, true)
        }

        let chunks = locked.get_chunks()?;
        if chunks.is_finished() {
            if chunks.get_selected_pieces()[id.get_usize()] {
                locked.try_flush_bitv(&self.shared, false);
                info!(id=self.shared.id, info_hash=?self.shared.info_hash, "torrent finished downloading");
            }
            self.finished_notify.notify_waiters();

            if !self.has_active_streams_unfinished_files(locked) {
                // prevent deadlocks.
                drop(g);
                drop(completion);
                // There is not point being connected to peers that have all the torrent, when
                // we don't need anything from them, and they don't need anything from us.
                self.disconnect_all_peers_that_have_full_torrent();
            }
        }
        Ok(piece_len)
    }

    fn disconnect_all_peers_that_have_full_torrent(&self) {
        for mut pe in self.peers.states.iter_mut() {
            if let Some(live) = pe.value_mut().get_live_mut()
                && live.has_full_torrent(self.lengths.total_pieces() as usize)
            {
                let _ = live.request_close();
            }
        }
    }

    // Marks a verified piece as had, together with the files it belongs to, so that
    // invalidate_pieces() never sees one counted without the other.
    fn mark_piece_hash_ok(&self, pieces: &mut PieceTracker, id: ValidPieceIndex) {
        pieces.mark_piece_hash_ok(id);
        for (idx, file_info) in self
            .metadata
            .file_infos
            .iter()
            .enumerate()
            .skip_while(|(_, fi)| !fi.piece_range.contains(&id.get()))
            .take_while(|(_, fi)| fi.piece_range.contains(&id.get()))
        {
            let _remaining = pieces.update_file_have_on_piece_completed(id, idx, file_info);
        }
    }

    pub(crate) fn invalidate_pieces(
        &self,
        pieces: &[ValidPieceIndex],
        writes_enabled: Option<&AtomicBool>,
    ) -> anyhow::Result<usize> {
        let mut invalidated = 0;
        {
            let mut g = self.lock_write("invalidate_pieces");
            let locked = &mut **g;
            for &id in pieces {
                let tracker = locked.get_pieces_mut()?;
                if !tracker.chunks().is_piece_have(id) {
                    continue;
                }
                if let Err(e) = self.files.on_piece_invalidated_if(id, writes_enabled) {
                    debug!(?id, "storage declined piece invalidation: {e:#}");
                    continue;
                }
                tracker.mark_piece_missing(id, &self.metadata.file_infos);
                let len = self.metadata.lengths().piece_length(id) as u64;
                self.stats.have_bytes.fetch_sub(len, Ordering::Relaxed);
                locked.unflushed_bitv_bytes += len;
                invalidated += 1;
            }
            if invalidated > 0 {
                locked.try_flush_bitv(&self.shared, true);
            }
        }
        if invalidated > 0 {
            // Wake peers waiting for something to request, and bring back the ones
            // dropped as not needed once the torrent finished. The peer table is touched
            // with the state lock released, as in update_only_files().
            self.new_pieces_notify.notify_waiters();
            self.reconnect_all_not_needed_peers();
        }
        Ok(invalidated)
    }

    pub(crate) fn reselect_pieces(&self) {
        self.new_pieces_notify.notify_waiters();
    }

    /// Queue every dead outgoing peer now, resetting its backoff and
    /// invalidating any retry that still owns the destination.
    pub(crate) fn reconnect_dead_peers(&self) {
        let _scan = self.peers.dead_scans.begin();
        self.peers
            .states
            .iter_mut()
            .filter_map(|mut p| p.value_mut().reconnect_dead_peer(&self.peers))
            .map(|socket_addr| self.enqueue_peer(socket_addr))
            .take_while(|r| r.is_ok())
            .last();
    }

    pub(crate) fn reconnect_all_not_needed_peers(&self) {
        let _scan = self.peers.deferred_scans.begin();
        self.peers
            .states
            .iter_mut()
            .filter_map(|mut p| p.value_mut().reconnect_not_needed_peer(&self.peers))
            .map(|socket_addr| self.enqueue_peer(socket_addr))
            .take_while(|r| r.is_ok())
            .last();
    }

    async fn task_send_pex_to_peer(
        self: Arc<Self>,
        this_peer_addr: SocketAddr,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        // As per BEP 11 we should not send more than 50 peers at once
        // (here it also applies to fist message, should be OK as we anyhow really have more)
        const MAX_SENT_PEERS: usize = 50;
        // As per BEP 11 recommended interval is min 60 seconds
        const PEX_MESSAGE_INTERVAL: Duration = Duration::from_secs(60);

        let mut connected = Vec::with_capacity(MAX_SENT_PEERS);
        let mut dropped = Vec::with_capacity(MAX_SENT_PEERS);
        let mut peer_view_of_live_peers = HashSet::new();

        // Wait 10 seconds before sending the first message to assure that peer will stay with us
        tokio::time::sleep(Duration::from_secs(10)).await;

        let mut interval = tokio::time::interval(PEX_MESSAGE_INTERVAL);

        loop {
            interval.tick().await;

            // This task should die with the cancellation token, but check defensively just in case.
            if tx.is_closed() {
                return Ok(());
            }

            {
                let live_peers = self.peers.live_outgoing_peers.read();
                connected.clear();
                dropped.clear();

                connected.extend(
                    live_peers
                        .difference(&peer_view_of_live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
                dropped.extend(
                    peer_view_of_live_peers
                        .difference(&live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
            }

            trace!(connected_len = connected.len(), dropped_len = dropped.len());

            let peer_ip_non_local = match this_peer_addr.ip() {
                IpAddr::V4(a) => !a.is_loopback() && !a.is_private(),
                IpAddr::V6(a) => !a.is_loopback() && !a.is_unique_local(),
            };

            let other_ip_is_local = |addr: &IpAddr| match addr {
                IpAddr::V4(a) => a.is_loopback() || a.is_private(),
                IpAddr::V6(a) => {
                    a.is_loopback() || a.is_unicast_link_local() || a.is_unique_local()
                }
            };

            let filter = |addr: &SocketAddr| !(peer_ip_non_local && other_ip_is_local(&addr.ip()));

            // BEP 11 - Dont send closed if they are now in live
            // it's assured by mutual exclusion of two  above sets  if in sent_peers_live, it cannot be in addrs_live_to_sent,
            // and addrs_closed_to_sent are only filtered addresses from sent_peers_live

            if !connected.is_empty() || !dropped.is_empty() {
                let pex_msg = extended::ut_pex::UtPex::from_addrs(
                    connected.iter().copied(),
                    dropped.iter().copied(),
                );
                if tx.send(WriterRequest::UtPex(pex_msg)).is_err() {
                    return Ok(()); // Peer disconnected
                }

                for addr in &dropped {
                    peer_view_of_live_peers.remove(addr);
                }
                peer_view_of_live_peers.extend(connected.iter().filter(|a| filter(a)).copied());
            }
        }
    }
}

const DEFAULT_PEER_REQUEST_WINDOW: usize = 128;

struct PeerFlowControl {
    i_am_choked: bool,
    request_window: usize,
    // When the peer last delivered a requested chunk, or was first asked for
    // one while it had none in flight.
    last_delivery: Instant,
}

impl PeerFlowControl {
    fn new(max_request_window: usize) -> Self {
        Self {
            i_am_choked: true,
            request_window: max_request_window,
            last_delivery: Instant::now(),
        }
    }
}

// All peer state that would never be used by other actors should pe put here.
// This state tracks a live peer.
struct PeerHandler {
    state: Arc<TorrentStateLive>,
    counters: Arc<AtomicPeerCounters>,
    // Semantically, we don't need a lock here, as this is only requested from
    // one future (requester + manage_peer).
    //
    // However as PeerConnectionHandler takes &self everywhere, we need shared mutability.
    // RefCell would do, but tokio is unhappy when we use it.
    flow_control: Mutex<PeerFlowControl>,

    // This is used to unpause chunk requester once the bitfield
    // is received.
    on_bitfield_notify: Notify,

    addr: SocketAddr,
    incoming: bool,
    advertised_listener: Mutex<Option<SocketAddr>>,
    tx: PeerTx,

    first_message_received: AtomicBool,

    cancel_token: CancellationToken,

    client_name_and_version: String,
}

impl PeerConnectionHandler for &'_ PeerHandler {
    fn on_connected(&self, connection_time: Duration) {
        self.counters
            .outgoing_connections
            .fetch_add(1, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.counters
            .total_time_connecting_ms
            .fetch_add(connection_time.as_millis() as u64, Ordering::Relaxed);
    }

    async fn on_received_message(&self, message: Message<'_>) -> anyhow::Result<()> {
        // The first message must be "bitfield", but if it's not sent,
        // assume the bitfield is all zeroes and was sent.
        if !matches!(&message, Message::Bitfield(..))
            && !self.first_message_received.swap(true, Ordering::Relaxed)
        {
            self.on_bitfield_notify.notify_waiters();
        }

        match message {
            Message::Request(request) => {
                self.on_download_request(request)
                    .context("on_download_request")?;
            }
            Message::Bitfield(b) => self
                .on_bitfield(b.clone_to_owned(None))
                .context("on_bitfield")?,
            Message::Choke => self.on_i_am_choked(),
            Message::Unchoke => self.on_i_am_unchoked(),
            Message::Interested => self.on_peer_interested(),
            Message::Piece(piece) => self
                .on_received_piece(piece)
                .await
                .context("on_received_piece")?,
            Message::KeepAlive => {
                trace!("keepalive received");
            }
            Message::Have(h) => self.on_have(h),
            Message::NotInterested => {
                trace!("received \"not interested\", but we don't process it yet")
            }
            Message::Cancel(_) => {
                trace!("received \"cancel\", but we don't process it yet")
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(
                metadata_piece_id,
            ))) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant ut_metadata message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.send_metadata_piece(metadata_piece_id)
                        .with_context(|| {
                            format!("error sending metadata piece {metadata_piece_id}")
                        })?;
                }
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant PEX message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.on_pex_message(pex);
                }
            }
            message => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    "received unsupported message {:?}, ignoring", message
                );
            }
        };
        Ok(())
    }

    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize> {
        let g = self.state.lock_read("serialize_bitfield_message_to_buf");
        let msg = Message::Bitfield(ByteBuf(g.get_chunks()?.get_have_pieces().as_bytes()));
        let len = msg.serialize(buf, &Default::default)?;
        trace!("sending: {:?}, length={}", &msg, len);
        Ok(len)
    }

    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()> {
        self.state.set_peer_live(self.addr, handshake, ckind);
        Ok(())
    }

    fn on_uploaded_bytes(&self, bytes: u32) {
        self.counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .stats
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
        self.state.file_ops().read_chunk(self.addr, chunk, buf)
    }

    async fn on_extended_handshake(
        &self,
        hs: &ExtendedHandshake<ByteBuf<'_>>,
    ) -> anyhow::Result<()> {
        if let Some(client_name) = hs.v.as_ref().and_then(format_peer_client_name) {
            self.state
                .peers
                .with_live_mut(self.addr, "update peer client name", |live| {
                    live.client_name = Some(client_name);
                });
        }

        if let Some(reqq) = hs.reqq.and_then(|reqq| usize::try_from(reqq).ok())
            && reqq > 0
        {
            let request_window = reqq.min(self.state.max_request_window());
            let mut flow = self.lock_flow_control("update request window");
            if flow.request_window != request_window {
                debug!(
                    reqq,
                    request_window, "updated peer request window from extended handshake"
                );
                flow.request_window = request_window;
                self.notify_request_slots_changed();
            }
        }

        if !self.state.metadata.info.info().private && hs.m.ut_pex.is_some() {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_pex_to_peer(self.addr, self.tx.clone()),
            );
        }
        // The TCP source port need not be the peer's listening port.
        // Keep the latest accepted destination local to this connection.
        if self.incoming
            && let Some(port) = hs.port()
        {
            let addr = SocketAddr::new(hs.ip_addr().unwrap_or(self.addr.ip()), port);
            if let Some(addr) = self.state.screened_peer(addr, Some(self.addr.ip()))? {
                *self.advertised_listener.lock() = Some(addr);
            }
        }

        Ok(())
    }

    fn should_send_bitfield(&self) -> bool {
        if self.state.torrent().options.disable_upload() {
            return false;
        }

        self.state.get_approx_have_bytes() > 0
    }

    fn should_unchoke(&self) -> bool {
        !self.state.torrent().options.disable_upload()
    }

    fn should_transmit_have(&self, id: ValidPieceIndex) -> bool {
        if self.state.shared.options.disable_upload() {
            return false;
        }
        let have = self
            .state
            .peers
            .with_live(self.addr, |l| {
                l.bitfield.get(id.get_usize()).map(|p| *p).unwrap_or(true)
            })
            .unwrap_or(true);
        !have
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        let info_bytes = &self.state.metadata.info_bytes;
        if !info_bytes.is_empty()
            && let Ok(len) = info_bytes.len().try_into()
        {
            handshake.metadata_size = Some(len);
        }

        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

impl PeerHandler {
    fn on_peer_died(self, error: Option<crate::Error>) -> crate::Result<()> {
        let peers = &self.state.peers;
        // A reconnect scan can pass the listener's shard while we wait for
        // the source shard or release its pieces under the torrent lock.
        let completed_scans = peers.completed_scans();
        let handle = self.addr;
        use dashmap::mapref::entry::Entry;
        let mut pe = match peers.states.entry(handle) {
            Entry::Occupied(peer) => peer,
            Entry::Vacant(_) => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr=?handle,
                    "bug: peer not found in table. Forgetting it forever"
                );
                return Ok(());
            }
        };
        let prev = pe.get_mut().take_state(peers);

        let closing = matches!(&prev, PeerState::Live(live) if live.closing);
        match prev {
            PeerState::Connecting(_) => {}
            PeerState::Live(live) => {
                let mut g = self.state.lock_write("mark_chunk_requests_canceled");

                // Release all pieces owned by this peer (fixes the bug where pieces
                // could be in both queue_pieces AND inflight_pieces after peer death)
                let released = g.get_pieces_mut()?.release_pieces_owned_by(self.addr);
                for &piece in &released {
                    self.state.files.release_piece(piece);
                }
                if !released.is_empty() {
                    trace!(
                        "peer dead, released {} in-flight pieces back to queue",
                        released.len()
                    );
                }

                // Also handle any active chunk-level inflight requests.
                let mut had_inflight = false;
                for req in live.inflight_requests() {
                    had_inflight = true;
                    trace!(
                        "peer dead, marking chunk request cancelled, index={}, chunk={}",
                        req.piece_index.get(),
                        req.chunk_index
                    );
                }

                if !released.is_empty() || had_inflight {
                    self.state.new_pieces_notify.notify_waiters();
                }
            }
            PeerState::NotNeeded => {
                // Restore it as std::mem::take() replaced it above.
                pe.get_mut().set_state(PeerState::NotNeeded, peers);
                return Ok(());
            }
            s @ PeerState::Queued | s @ PeerState::Dead => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr = ?handle,
                    "bug: peer was in a wrong state {s:?}, ignoring it forever"
                );
                peers.account_removal(&pe.remove());
                return Ok(());
            }
        };

        if error.is_some() {
            self.counters.errors.fetch_add(1, Ordering::Relaxed);
        }

        let listener = self.advertised_listener.into_inner();
        if self.incoming && !pe.get().dialable() && listener.is_none() {
            peers.account_removal(&pe.remove());
            return Ok(());
        }

        // Demand may have returned after we asked the writer to close, even
        // if the entire eviction scan finished before this callback started.
        let needed = !self.state.is_finished_and_no_active_streams();
        if self.incoming || closing || error.is_none() {
            let disconnect = peers::Disconnect {
                completed_scans,
                needed,
                closing: closing || error.is_none(),
            };
            if pe.get().dialable() || listener == Some(handle) {
                pe.get_mut().confirm_listener();
                let queue = pe.get_mut().finish_disconnect(disconnect, peers);
                drop(pe);
                if queue {
                    self.state
                        .enqueue_peer(handle)
                        .map_err(|_| Error::TorrentIsNotLive)?;
                }
            } else {
                peers.account_removal(&pe.remove());
            }
            if let Some(addr) = listener
                && addr != handle
                && let Some(dest) = peers.remember_listener(addr, disconnect)
            {
                self.state
                    .enqueue_peer(dest)
                    .map_err(|_| Error::TorrentIsNotLive)?;
            }
            return Ok(());
        }

        if !needed {
            pe.get_mut().set_state(PeerState::NotNeeded, peers);
            return Ok(());
        }

        pe.get_mut().set_state(PeerState::Dead, peers);

        let backoff = pe.get_mut().stats.backoff.next();

        if let Some(dur) = backoff {
            if cfg!(feature = "_disable_reconnect_test") {
                return Ok(());
            }
            let retry = pe.get_mut().begin_retry();
            drop(pe);
            self.state.clone().spawn(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "wait_for_peer",
                    peer = ?handle,
                    duration = format!("{dur:?}")
                ),
                format!("[{}][addr={}]wait_for_peer", self.state.shared.id, handle),
                async move {
                    trace!("waiting to reconnect again");
                    self.state.peers.activity.wait_for_retry(dur).await;
                    trace!("finished waiting");
                    let should_requeue = self
                        .state
                        .peers
                        .with_peer_mut(handle, "dead_to_queued", |peer| {
                            peer.retry_elapsed(retry, &self.state.peers)
                        })
                        .unwrap_or(false);
                    // A torrent that paused or stopped while we waited has
                    // closed its peer queue; that ends the wait, no error.
                    if should_requeue && self.state.enqueue_peer(handle).is_err() {
                        debug!("the torrent stopped before the peer was queued again");
                    }
                    Ok::<_, Error>(())
                },
            );
        } else {
            debug!("dropping peer, backoff exhausted");
            peers.account_removal(&pe.remove());
        };
        Ok(())
    }

    /// Acquire a piece for this peer: try steal (10x) → reserve → join a shared piece →
    /// steal (3x).
    ///
    /// Returns the piece index to download and whether the peer joined it, requesting its
    /// chunks from the last one backwards, or None if no pieces are available.
    fn acquire_next_piece(&self) -> crate::Result<Option<ValidPieceIndex>> {
        if self.is_choked() {
            debug!("we are choked, can't acquire piece");
            return Ok(None);
        }

        // Steal info to process after releasing the peer lock
        let mut steal_info: Option<(SocketAddr, ValidPieceIndex)> = None;

        let result = self
            .state
            .peers
            .with_live_mut(self.addr, "acquire_next_piece", |live| {
                let mut g = self.state.lock_write("acquire_next_piece");

                let bf = &live.bitfield;
                // Extract references to disjoint fields
                let TorrentStateLocked {
                    pieces,
                    file_priorities,
                    ..
                } = &mut **g;
                let pieces = pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)?;
                let selector = self.state.shared.options.piece_selector.as_deref();
                let mut shared_pieces = Vec::new();
                if let Some(selector) = selector {
                    selector.shared_pieces(&mut |piece, tier| {
                        shared_pieces.push((piece, tier));
                        true
                    });
                }
                let priority_pieces = match selector {
                    Some(selector) => {
                        let mut selected = Vec::new();
                        selector.priority_pieces(&mut |piece| {
                            selected.push(piece);
                            true
                        });
                        Either::Left(selected.into_iter())
                    }
                    None => Either::Right(self.state.streams.iter_next_pieces(&self.state.lengths)),
                };
                let result = pieces.acquire_piece(AcquireRequest {
                    peer: self.addr,
                    peer_avg_time: self.counters.average_piece_download_time(),
                    priority_pieces,
                    file_priorities,
                    file_infos: &self.state.metadata.file_infos,
                    peer_has_piece: |p| bf.get(p.get() as usize).map(|v| *v) == Some(true),
                    can_steal: |p| {
                        self.state.per_piece_locks[p.get_usize()]
                            .try_lock()
                            .is_some()
                    },
                    can_reserve: |p| self.state.files.reserve_piece(p),
                    queued_pieces: selector.is_none_or(|s| s.download_other_pieces()),
                    shared_pieces: &shared_pieces,
                });

                match result {
                    AcquireResult::Reserved(piece) => {
                        trace!("reserved piece {}", piece);
                        Ok(Some(piece))
                    }
                    AcquireResult::Joined(piece) => {
                        debug!("joined shared piece {}", piece);
                        Ok(Some(piece))
                    }
                    AcquireResult::Stolen { piece, from_peer } => {
                        debug!("stole piece {} from {}", piece, from_peer);
                        // Store steal info to process after releasing peer lock to avoid deadlock
                        steal_info = Some((from_peer, piece));
                        Ok(Some(piece))
                    }
                    AcquireResult::NoneAvailable => Ok(None),
                }
            })
            .transpose()
            .map(|r| r.flatten());

        // Process steal notification outside the peer lock to avoid deadlock
        if let Some((from_peer, piece)) = steal_info {
            self.state.peers.on_steal(from_peer, self.addr, piece);
            // With the old owner's requests cancelled, their chunks are free.
            if let Ok(pieces) = self
                .state
                .lock_write("release_cancelled_claims")
                .get_pieces_mut()
            {
                pieces.release_cancelled_claims(piece, from_peer);
            }
        }

        result
    }

    fn on_download_request(&self, request: Request) -> anyhow::Result<()> {
        if self.state.torrent().options.disable_upload() {
            anyhow::bail!("upload disabled, but peer requested a piece")
        }

        let piece_index = match self.state.lengths.validate_piece_index(request.index) {
            Some(p) => p,
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (piece index is invalid). Ignoring.",
                    request
                );
            }
        };

        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            request.begin,
            request.length,
        ) {
            Some(d) => d,
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (chunk data is invalid). Ignoring.",
                    request
                );
            }
        };

        if !self
            .state
            .lock_read("is_chunk_ready_to_upload")
            .get_chunks()?
            .is_chunk_ready_to_upload(&chunk_info)
        {
            anyhow::bail!(
                "got request for a chunk that is not ready to upload. chunk {:?}",
                chunk_info
            );
        }

        self.state
            .ratelimit_upload_tx
            .send((self.tx.clone(), chunk_info))?;
        Ok(())
    }

    fn on_have(&self, have: u32) {
        let Some(piece) = self.state.lengths.validate_piece_index(have) else {
            warn!(
                id = self.state.shared.id,
                info_hash = ?self.state.shared.info_hash,
                addr = ?self.addr,
                "received have {} out of range",
                have
            );
            return;
        };

        let updated = self
            .state
            .peers
            .with_live_mut(self.addr, "on_have", |live| {
                // Some clients send their first HAVE without a bitfield.
                let initialized = live.bitfield.is_empty();
                if initialized {
                    live.bitfield = make_piece_bitfield(&self.state.lengths);
                }
                if live.bitfield.replace(piece.get_usize(), true) {
                    return None;
                }
                trace!("updated bitfield with have={}", have);
                self.state
                    .peers
                    .update_seeder_flag(live, self.state.lengths.total_pieces() as usize);
                if live.seeder {
                    debug!("peer has full torrent");
                }
                Some(initialized)
            })
            .flatten();

        if let Some(initialized) = updated {
            if initialized {
                self.on_bitfield_notify.notify_waiters();
            }
            // Reuse the per-peer notification the request loop already
            // registers before selecting. A choked peer rechecks on UNCHOKE.
            if !self.is_choked() && self.should_recheck_announced_piece(piece) {
                self.notify_request_slots_changed();
            }
        }
    }

    fn should_recheck_announced_piece(&self, piece: ValidPieceIndex) -> bool {
        // Probe only the announced piece. Selection itself may reserve storage
        // and take a write lock. Changes to the selection already wake peers.
        let locked = self.state.lock_read("piece announced");
        let Ok(pieces) = locked.get_pieces() else {
            return false;
        };
        if !pieces.needs_blocks(piece) {
            return false;
        }

        let queued = pieces.chunks().is_selected_piece_queued(piece);
        let Some(selector) = self.state.shared.options.piece_selector.as_deref() else {
            return queued
                || (!pieces.is_inflight(piece)
                    && self.state.streams.wants_piece(&self.state.lengths, piece));
        };

        if queued && selector.download_other_pieces() {
            return true;
        }
        let mut wanted = false;
        if !pieces.is_inflight(piece) {
            selector.priority_pieces(&mut |p| {
                wanted = p == piece;
                !wanted
            });
        }
        if !wanted {
            selector.shared_pieces(&mut |p, _| {
                wanted = p == piece;
                !wanted
            });
        }
        wanted
    }

    fn on_bitfield(&self, bitfield: ByteBufOwned) -> anyhow::Result<()> {
        if bitfield.as_ref().len() != self.state.lengths.piece_bitfield_bytes() {
            anyhow::bail!(
                "dropping peer as its bitfield has unexpected size. Got {}, expected {}",
                bitfield.as_ref().len(),
                self.state.lengths.piece_bitfield_bytes(),
            );
        }
        let bf = BF::from_boxed_slice(bitfield.0.to_vec().into_boxed_slice());
        if let Some(true) = bf
            .get(..self.state.lengths.total_pieces() as usize)
            .map(|s| s.all())
        {
            debug!("peer has full torrent");
        }
        self.state
            .peers
            .update_bitfield(self.addr, bf, self.state.lengths.total_pieces() as usize);
        self.on_bitfield_notify.notify_waiters();
        Ok(())
    }

    async fn wait_for_any_notify(&self, notify: &Notify, check: impl Fn() -> bool) {
        loop {
            // To remove possibility of races, we first grab a token, then check
            // if we need it, and only if so, await.
            let notified = notify.notified();
            if check() {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_bitfield(&self) {
        self.wait_for_any_notify(&self.on_bitfield_notify, || {
            self.state
                .peers
                .with_live(self.addr, |live| !live.bitfield.is_empty())
                .unwrap_or_default()
        })
        .await;
    }

    async fn wait_for_request_slot(&self) -> crate::Result<()> {
        loop {
            let Some(notify) = self.request_slots_changed() else {
                return Ok(());
            };
            let notified = notify.notified();
            if self.can_send_request() {
                return Ok(());
            }
            self.check_stalled()?;
            match self.time_until_stalled() {
                // Wakes up to check again when the peer would have stalled.
                Some(remaining) => {
                    let _ = tokio::time::timeout(remaining, notified).await;
                }
                None => notified.await,
            }
        }
    }

    /// Returns how long the peer may still hold requests without delivering
    /// a chunk, if a stall timeout is set and it holds any.
    fn time_until_stalled(&self) -> Option<Duration> {
        let limit = self.state.shared.options.peer_request_stall_timeout?;
        if self.requested_inflight_count().unwrap_or_default() == 0 {
            return None;
        }
        let since = self.lock_flow_control("time_until_stalled").last_delivery;
        Some(limit.saturating_sub(since.elapsed()))
    }

    /// Fails once the peer has held requests for the stall timeout without
    /// delivering any chunk. Ending the requester disconnects the peer, which
    /// returns its in-flight pieces to the queue.
    fn check_stalled(&self) -> crate::Result<()> {
        if self.time_until_stalled() == Some(Duration::ZERO) {
            debug!("peer delivered no requested chunk within the stall timeout, disconnecting");
            return Err(Error::Timeout("peer delivered no requested chunk"));
        }
        Ok(())
    }

    // The job of this is to request chunks and also to keep peer alive.
    // The moment this ends, the peer is disconnected.
    async fn task_peer_chunk_requester(&self) -> crate::Result<()> {
        let handle = self.addr;
        self.wait_for_bitfield().await;

        let mut update_interest = {
            let mut current = false;
            move |h: &PeerHandler, new_value: bool| -> crate::Result<()> {
                if new_value != current {
                    h.tx.send(if new_value {
                        WriterRequest::Message(Message::Interested)
                    } else {
                        WriterRequest::Message(Message::NotInterested)
                    })
                    .ok()
                    .ok_or(Error::PeerTaskDead)?;
                    current = new_value;
                }
                Ok(())
            }
        };

        loop {
            // Created before the check, so that invalidated pieces arriving after it still wake us.
            let pieces_invalidated = self.state.new_pieces_notify.notified();
            // If we have full torrent, we don't need to request more pieces.
            // However we might still need to seed them to the peer.
            if self.state.is_finished_and_no_active_streams() {
                update_interest(self, false)?;
                if self
                    .state
                    .peers
                    .close_idle_seed(self.addr, self.state.lengths.total_pieces() as usize)?
                {
                    debug!("nothing left to do, neither of us is interested, disconnecting peer");
                    // wait until the receiver gets the message so that it doesn't finish with an error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    return Ok(());
                } else {
                    // TODO: wait for a notification of interest, e.g. update of selected files or new streams or change
                    // in peer interest. Invalidated pieces already wake us.
                    let _ = tokio::time::timeout(Duration::from_secs(5), pieces_invalidated).await;
                    continue;
                }
            }

            update_interest(self, true)?;
            self.check_stalled()?;
            aframe!(self.wait_for_request_slot()).await?;

            // Acquire a piece using the strategy: try steal (10x) → reserve → steal (3x).
            let new_piece_notify = self.state.new_pieces_notify.notified();
            // A chunk of ours arriving can leave a shared piece more to duplicate.
            let slots = self.request_slots_changed();
            let slot_freed = slots.as_ref().map(|notify| notify.notified());
            let next = match self.acquire_next_piece()? {
                Some(next) => next,
                None => {
                    debug!("no pieces to request");
                    let woken = async {
                        match slot_freed {
                            Some(slot_freed) => tokio::select! {
                                _ = new_piece_notify => {}
                                _ = slot_freed => {}
                            },
                            None => new_piece_notify.await,
                        }
                    };
                    match aframe!(tokio::time::timeout(
                        // Half of default rw timeout not to race with it.
                        Duration::from_secs(5),
                        woken
                    ))
                    .await
                    {
                        Ok(()) => debug!("woken up, new pieces might be available"),
                        Err(_) => debug!("woken up by sleep timer"),
                    }
                    continue;
                }
            };

            // Chunks are claimed one at a time, so the owner and the peers that joined a
            // shared piece, coming from its other end, request each chunk once, and
            // duplicate only its last few; a piece stolen with chunks already received
            // fetches only the rest.
            while let Some(chunk) = self.claim_chunk(next).await? {
                let request = Request {
                    index: next.get(),
                    begin: chunk.offset,
                    length: chunk.size,
                };

                aframe!(self.wait_for_request_slot()).await?;

                self.state
                    .ratelimits
                    .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                    .await?;

                if let Some(session) = self.state.torrent().session.upgrade() {
                    session
                        .ratelimits
                        .prepare_for_download(NonZeroU32::new(request.length).unwrap())
                        .await?;
                }

                aframe!(self.wait_for_request_slot()).await?;

                match self
                    .state
                    .peers
                    .with_live_mut(handle, "add chunk request", |live| {
                        // The waits above can outlast the claim. Sending the
                        // request anyway would leave it in flight with no
                        // claim, and claiming the chunk again would find it.
                        // Checked under the peer's lock, so a steal after
                        // this cancels the request.
                        let claimed = self
                            .state
                            .lock_read("check chunk claim")
                            .get_pieces()
                            .is_ok_and(|pieces| {
                                pieces.holds_claim(next, chunk.chunk_index as usize, handle)
                            });
                        if !claimed {
                            return None;
                        }
                        let idle = live.requested_inflight_count() == 0;
                        Some((live.add_inflight_request(chunk), idle))
                    }) {
                    Some(None) => {
                        trace!(?chunk, "the claim was lost before the request was sent");
                        continue;
                    }
                    Some(Some((true, idle))) => {
                        // A peer is measured from its first request, not
                        // from its last delivery before it went idle.
                        if idle {
                            self.lock_flow_control("first request").last_delivery = Instant::now();
                        }
                    }
                    Some(Some((false, _))) => {
                        // This request was already in-flight for this peer for this chunk.
                        // This might happen in theory, but not very likely.
                        //
                        // Example:
                        // someone stole a piece from us, and then died, the piece became "needed" again, and we reserved it
                        // all before the piece request was processed by us.
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "we already requested {:?} previously",
                            chunk
                        );
                        continue;
                    }
                    // peer died
                    None => return Ok(()),
                };

                if self
                    .tx
                    .send(WriterRequest::Message(Message::Request(request)))
                    .is_err()
                {
                    return Ok(());
                }
            }
        }
    }

    /// Claims the next chunk of `piece` for this peer to request, from its last chunk
    /// backwards if the peer joined it. While the peer holds as many requests as a
    /// shared piece allows, waits for one to be answered, so the piece's other chunks
    /// stay free for its other participants. None once the piece is complete or no
    /// longer ours.
    async fn claim_chunk(&self, piece: ValidPieceIndex) -> crate::Result<Option<ChunkInfo>> {
        loop {
            // Created before the claim, so that an answer arriving after it still wakes us.
            let slots = self.request_slots_changed();
            let answered = slots.as_ref().map(|notify| notify.notified());
            let claimed = self
                .state
                .lock_write("claim_chunk")
                .get_pieces_mut()?
                .claim_chunk(piece, self.addr);
            match claimed {
                ChunkClaim::Chunk { index, duplicate } => {
                    trace!(%piece, chunk = index, duplicate, "claimed chunk");
                    return Ok(self.state.lengths.iter_chunk_infos(piece).nth(index));
                }
                ChunkClaim::Full => {
                    trace!(%piece, "holding a shared piece's share, waiting for a chunk");
                    let Some(answered) = answered else {
                        return Ok(None);
                    };
                    self.check_stalled()?;
                    let wait = self.time_until_stalled().unwrap_or(Duration::from_secs(5));
                    let _ = tokio::time::timeout(wait, answered).await;
                }
                ChunkClaim::Done => {
                    trace!(%piece, "nothing left to claim");
                    return Ok(None);
                }
            }
        }
    }

    fn on_i_am_choked(&self) {
        self.lock_flow_control("i_am_choked = true").i_am_choked = true;
        // A choking peer drops our requests, so its shared pieces go on without it.
        let left = match self
            .state
            .lock_write("leave_shared_pieces")
            .get_pieces_mut()
        {
            Ok(pieces) => pieces.leave_shared_pieces(self.addr),
            Err(_) => Vec::new(),
        };
        debug!(?left, "we are choked, leaving shared pieces");
        // The torrent's lock is released first: peers lock before it.
        if !left.is_empty() {
            self.state
                .peers
                .with_live_mut(self.addr, "cancel_left_shared_pieces", |live| {
                    for piece in &left {
                        live.cancel_inflight_requests_for_piece(*piece);
                    }
                });
        }
        self.notify_request_slots_changed();
    }

    fn on_peer_interested(&self) {
        trace!("peer is interested");
        self.state.peers.mark_peer_interested(self.addr, true);
    }

    fn on_i_am_unchoked(&self) {
        trace!("we are unchoked");
        self.lock_flow_control("i_am_choked = false").i_am_choked = false;
        self.notify_request_slots_changed();
    }

    async fn on_received_piece(&self, piece: Piece<ByteBuf<'_>>) -> anyhow::Result<()> {
        let piece_index = self
            .state
            .lengths
            .validate_piece_index(piece.index)
            .with_context(|| format!("peer sent an invalid piece {}", piece.index))?;
        let chunk_info = match self.state.lengths.chunk_info_from_received_data(
            piece_index,
            piece.begin,
            piece.len().try_into().context("bug")?,
        ) {
            Some(i) => i,
            None => {
                anyhow::bail!("peer sent us an invalid piece {:?}", piece,);
            }
        };

        // Peer chunk/byte counters.
        self.counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.counters.fetched_chunks.fetch_add(1, Ordering::Relaxed);

        let should_process = self
            .state
            .peers
            .with_live_mut(self.addr, "inflight_requests.remove", |h| {
                match h.remove_inflight_request(&chunk_info) {
                    RemoveInflightRequestResult::Expected => Ok(true),
                    RemoveInflightRequestResult::LateCanceled => {
                        trace!(?piece, "peer sent us a chunk we did not ask for");
                        Ok(false)
                    }
                    RemoveInflightRequestResult::Unexpected => anyhow::bail!(
                        "peer sent us a piece we did not ask. Inflight requests: {:?}. Got: {:?}",
                        h.inflight_requests_debug(),
                        piece,
                    ),
                }
            })
            .context("peer not found")??;

        if !should_process {
            return Ok(());
        }

        self.lock_flow_control("chunk delivered").last_delivery = Instant::now();

        // This one is used to calculate download speed.
        self.state
            .stats
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .fetched_bytes
            .fetch_add(piece.len() as u64, Ordering::Relaxed);

        fn write_to_disk(
            state: &TorrentStateLive,
            addr: PeerHandle,
            counters: &AtomicPeerCounters,
            piece: &Piece<ByteBuf<'_>>,
            chunk_info: &ChunkInfo,
        ) -> anyhow::Result<()> {
            let index = piece.index;

            // Serialize writes and chunk publication for the same piece. The
            // last writer moves it out of inflight before releasing the lock,
            // so nobody can change its bytes during or after the hash check.
            // Piece selection only tries this lock while holding state.
            let ppl_guard = state.per_piece_locks[chunk_info.piece_index.get_usize()].lock();
            {
                let g = state.lock_read("check_steal");
                let pieces = g.get_pieces()?;
                match pieces.get_inflight(chunk_info.piece_index) {
                    // The owner, or a peer that joined the shared piece.
                    Some(inflight) if inflight.is_participant(addr) => {}
                    Some(inflight) => {
                        debug!(
                            "in-flight piece {} was stolen by {}, ignoring",
                            chunk_info.piece_index, inflight.peer
                        );
                        return Ok(());
                    }
                    None => {
                        debug!(
                            "in-flight piece {} not found. it was probably completed by someone else",
                            chunk_info.piece_index
                        );
                        return Ok(());
                    }
                };

                if pieces
                    .chunks()
                    .is_chunk_downloaded(chunk_info.piece_index, chunk_info.chunk_index as usize)
                {
                    return Ok(());
                }
            }

            if !cfg!(feature = "_disable_disk_write_net_benchmark") {
                match state.file_ops().write_chunk(addr, piece, chunk_info) {
                    Ok(()) => {}
                    Err(_) if state.cancellation_token.is_cancelled() => return Ok(()),
                    Err(e) => {
                        error!(
                            id = state.shared.id,
                            info_hash = ?state.shared.info_hash,
                            "FATAL: error writing chunk to disk: {e:#}"
                        );
                        return state.on_fatal_error(e);
                    }
                };
            }

            let full_piece_download_time = {
                let mut g = state.lock_write("mark_chunk_downloaded");
                let chunk_marking_result = g.get_pieces_mut()?.mark_chunk_downloaded(piece);
                trace!(?piece, chunk_marking_result=?chunk_marking_result);

                match chunk_marking_result {
                    Some(ChunkMarkingResult::Completed) => {
                        trace!(
                            "all chunks for piece={} are written, checking hash",
                            piece.index
                        );
                        // Move to checking before dropping the per-piece mutex.
                        g.get_pieces_mut()?.take_inflight(chunk_info.piece_index)
                    }
                    Some(ChunkMarkingResult::PreviouslyCompleted) => {
                        // TODO: we might need to send cancellations here.
                        debug!("piece={} was done by someone else, ignoring", piece.index);
                        return Ok(());
                    }
                    Some(ChunkMarkingResult::NotCompleted) => {
                        // Another participant's duplicate of this chunk is not needed.
                        let others = g.get_pieces_mut()?.other_claimants(
                            chunk_info.piece_index,
                            chunk_info.chunk_index as usize,
                            addr,
                        );
                        drop(g);
                        for peer in others {
                            state.peers.with_live_mut(peer, "cancel_duplicate", |live| {
                                live.cancel_inflight_request(chunk_info);
                            });
                        }
                        None
                    }
                    None => {
                        anyhow::bail!(
                            "bogus data received: {:?}, cannot map this to a chunk, dropping peer",
                            piece
                        );
                    }
                }
            };

            // Chunk writes and tracking are settled before hashing begins.
            drop(ppl_guard);

            let Some(completed) = full_piece_download_time else {
                return Ok(());
            };
            let full_piece_download_time = completed.started.elapsed();
            // The other participants of a shared piece have requests left for it.
            let others: Vec<PeerHandle> = completed
                .participants()
                .filter(|peer| *peer != addr)
                .collect();
            for peer in &others {
                state
                    .peers
                    .with_live_mut(*peer, "cancel_shared_piece", |live| {
                        live.cancel_inflight_requests_for_piece(chunk_info.piece_index);
                    });
            }

            let checked = state
                .file_ops()
                .check_piece(chunk_info.piece_index)
                .with_context(|| format!("error checking piece={index}"));
            let checked = match checked {
                Ok(checked) => checked,
                Err(e) => {
                    // A check that could not run decides nothing; the piece
                    // goes back to the queue rather than staying unrequested.
                    let mut g = state.lock_write("mark_piece_unchecked");
                    g.get_pieces_mut()?
                        .mark_piece_hash_failed(chunk_info.piece_index);
                    state.files.release_piece(chunk_info.piece_index);
                    state.new_pieces_notify.notify_waiters();
                    return Err(e);
                }
            };
            let outcome = match checked {
                true => &state.session_stats.counters.hash_checks_passed,
                false => &state.session_stats.counters.hash_checks_failed,
            };
            outcome.fetch_add(1, Ordering::Relaxed);
            match checked {
                true => {
                    let piece_len = state.complete_verified_piece(
                        chunk_info.piece_index,
                        full_piece_download_time,
                    )?;

                    // Per-peer piece counters.
                    counters.on_piece_completed(piece_len, full_piece_download_time);
                    state.peers.reset_peer_backoff(addr);

                    trace!(piece = index, "successfully downloaded and verified");

                    state.transmit_haves(chunk_info.piece_index);
                }
                false if !others.is_empty() => {
                    // Several peers sent its chunks, so the corrupt one is unknown: fetch it
                    // again from one peer, whose failure then tells.
                    warn!(
                        id = state.shared.id,
                        info_hash = ?state.shared.info_hash,
                        ?addr,
                        "checksum for shared piece={} did not validate. fetching it from one peer.",
                        index
                    );
                    let mut g = state.lock_write("mark_shared_piece_broken");
                    g.get_pieces_mut()?
                        .mark_shared_piece_hash_failed(chunk_info.piece_index);
                    state.files.release_piece(chunk_info.piece_index);
                    state.new_pieces_notify.notify_waiters();
                }
                false => {
                    warn!(
                        id = state.shared.id,
                        info_hash = ?state.shared.info_hash,
                        ?addr,
                        "checksum for piece={} did not validate. disconnecting peer.", index
                    );
                    let mut g = state.lock_write("mark_piece_broken");
                    g.get_pieces_mut()?
                        .mark_piece_hash_failed(chunk_info.piece_index);
                    state.files.release_piece(chunk_info.piece_index);
                    state.new_pieces_notify.notify_waiters();
                    anyhow::bail!("i am probably a bogus peer. dying.")
                }
            };
            Ok(())
        }

        self.state
            .shared
            .spawner
            .block_in_place_with_semaphore(|| {
                write_to_disk(&self.state, self.addr, &self.counters, &piece, &chunk_info)
            })
            .await
            .with_context(|| format!("error processing received chunk {chunk_info:?}"))?;

        Ok(())
    }

    fn send_metadata_piece(&self, piece_id: u32) -> anyhow::Result<()> {
        let data = &self.state.metadata.info_bytes;
        let metadata_size = data.len();
        if metadata_size == 0 {
            anyhow::bail!("peer requested for info metadata but we don't have it")
        }
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;

        if piece_id as usize > total_pieces {
            bail!("piece out of bounds")
        }

        let offset = piece_id * CHUNK_SIZE;
        let end = (offset + CHUNK_SIZE).min(data.len().try_into()?);
        let total_size: u32 = data
            .len()
            .try_into()
            .context("can't send metadata: len doesn't fit into u32")?;
        let data = data.slice(offset as usize..end as usize);

        self.tx
            .send(WriterRequest::UtMetadata(UtMetadata::Data(
                UtMetadataData::from_bytes(piece_id, total_size, data.into()),
            )))
            .context("error sending UtMetadata: channel closed")?;
        Ok(())
    }

    fn on_pex_message(&self, msg: UtPex<ByteBuf<'_>>) {
        msg.dropped_peers()
            .chain(msg.added_peers())
            .for_each(|peer| {
                self.state
                    .add_peer_if_not_seen(peer.addr)
                    .map_err(|error| {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            ?peer,
                            "failed to add peer: {error:#}"
                        );
                        error
                    })
                    .ok();
            });
    }

    fn is_choked(&self) -> bool {
        self.lock_flow_control("is_choked").i_am_choked
    }

    fn requested_inflight_count(&self) -> Option<usize> {
        self.state
            .peers
            .with_live(self.addr, |live| live.requested_inflight_count())
    }

    fn can_send_request(&self) -> bool {
        let (i_am_choked, request_window) = {
            let flow = self.lock_flow_control("can_send_request");
            (flow.i_am_choked, flow.request_window)
        };

        if i_am_choked {
            return false;
        }

        self.requested_inflight_count()
            .is_some_and(|requested| requested < request_window)
    }

    fn lock_flow_control(
        &self,
        reason: &'static str,
    ) -> TimedExistence<MutexGuard<'_, PeerFlowControl>> {
        TimedExistence::new(timeit(reason, || self.flow_control.lock()), reason)
    }

    fn request_slots_changed(&self) -> Option<Arc<Notify>> {
        self.state
            .peers
            .with_live(self.addr, |live| live.request_slots_changed())
    }

    fn notify_request_slots_changed(&self) {
        if let Some(notify) = self.request_slots_changed() {
            notify.notify_waiters();
        }
    }
}

fn format_peer_client_name(value: &ByteBuf<'_>) -> Option<String> {
    let client_name = String::from_utf8_lossy(value.as_ref()).trim().to_string();
    if client_name.is_empty() {
        return None;
    }

    Some(client_name)
}
