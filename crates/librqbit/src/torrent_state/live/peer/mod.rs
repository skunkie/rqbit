pub mod stats;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, atomic::Ordering};

use librqbit_core::hash_id::Id20;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::{Message, Request};

use tokio::sync::{
    Notify,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

use crate::peer_connection::WriterRequest;
use crate::stream_connect::ConnectionKind;
use crate::type_aliases::BF;

use super::{PeerStates, peers::Disconnect};

pub(crate) type InflightRequest = ChunkInfo;
pub(crate) type PeerRx = UnboundedReceiver<WriterRequest>;
pub(crate) type PeerTx = UnboundedSender<WriterRequest>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Destination {
    SourceOnly,
    // No attempt or retry timer yet. Discovery can activate this listener.
    Advertised,
    Known,
    BackingOff(u64),
}

#[derive(Debug)]
pub(crate) struct Peer {
    pub addr: SocketAddr,
    state: PeerState,
    pub stats: stats::atomic::PeerStats,
    destination: Destination,
}

impl Peer {
    pub fn new_live_for_incoming_connection(
        addr: SocketAddr,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Self {
        let state = PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind));
        for counter in [&counters.session_stats, &counters.stats] {
            counter.inc(&state);
        }
        Self {
            addr,
            state,
            stats: Default::default(),
            destination: Destination::SourceOnly,
        }
    }

    pub fn new_outgoing(addr: SocketAddr, state: PeerState) -> Self {
        Self {
            addr,
            destination: Destination::Advertised,
            stats: Default::default(),
            state,
        }
    }

    pub fn dialable(&self) -> bool {
        self.destination != Destination::SourceOnly
    }

    pub fn confirm_listener(&mut self) {
        if !self.dialable() {
            self.destination = Destination::Advertised;
        }
    }

    pub fn untried_listener(&self) -> bool {
        self.destination == Destination::Advertised
            && matches!(self.state, PeerState::Dead | PeerState::NotNeeded)
    }

    pub fn discover(&mut self, counters: &PeerStates) -> Option<SocketAddr> {
        // An announcement during an incoming connection confirms its port,
        // but does not count as an outgoing attempt.
        if matches!(self.state, PeerState::Live(_)) {
            self.confirm_listener();
            return None;
        }
        if self.untried_listener() {
            self.mark_queued(counters);
            return Some(self.addr);
        }
        None
    }

    // A retry may outlive an explicit reconnect or even a replacement
    // entry at the same address. Only its original owner can consume it.
    pub(super) fn begin_retry(&mut self) -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        self.destination = Destination::BackingOff(id);
        id
    }

    pub(super) fn retry_elapsed(&mut self, id: u64, peers: &PeerStates) -> bool {
        if self.destination != Destination::BackingOff(id) {
            return false;
        }
        self.destination = Destination::Known;
        if matches!(self.state, PeerState::Dead) {
            self.mark_queued(peers);
            return true;
        }
        false
    }

    pub(super) fn finish_disconnect(&mut self, disconnect: Disconnect, peers: &PeerStates) -> bool {
        // An eviction wakes deferred seeds, but only an explicit reconnect
        // can override a pending retry after an incoming failure.
        if matches!(self.destination, Destination::BackingOff(_)) && !disconnect.closing {
            if disconnect.overlaps_dead_scan(peers) {
                self.stats.reset_backoff();
                self.mark_queued(peers);
                return true;
            }
            if disconnect.needed {
                self.set_state(PeerState::Dead, peers);
                return false;
            }
        }
        let next = disconnect.next_state(peers);
        // If the retry elapsed during an incoming takeover, we still owe
        // the outgoing dial. A pending timer will do that work itself.
        if matches!(next, PeerState::Queued)
            || (matches!(next, PeerState::Dead) && self.destination == Destination::Known)
        {
            self.mark_queued(peers);
            return true;
        }
        self.set_state(next, peers);
        false
    }

    pub fn mark_queued(&mut self, counters: &PeerStates) {
        if matches!(self.destination, Destination::BackingOff(_)) {
            self.destination = Destination::Known;
        }
        self.set_state(PeerState::Queued, counters);
    }

    pub(crate) fn reconnect_not_needed_peer(
        &mut self,
        counters: &PeerStates,
    ) -> Option<SocketAddr> {
        if !self.dialable() || !matches!(self.get_state(), PeerState::NotNeeded) {
            return None;
        }
        self.mark_queued(counters);
        Some(self.addr)
    }

    /// Queues a dead peer that can be dialed, resetting its backoff.
    pub(crate) fn reconnect_dead_peer(&mut self, counters: &PeerStates) -> Option<SocketAddr> {
        if !self.dialable() || !matches!(self.get_state(), PeerState::Dead) {
            return None;
        }
        self.stats.reset_backoff();
        self.mark_queued(counters);
        Some(self.addr)
    }
}

#[derive(Debug, Default)]
pub(crate) enum PeerState {
    #[default]
    // Awaiting a dial attempt. An incoming connection can take over first.
    Queued,
    Connecting(PeerTx),
    Live(LivePeerState),
    // Disconnected after an error. A retry may be pending, or an advertised
    // listener may be waiting for discovery or an explicit reconnect.
    Dead,
    // Deferred because download demand ended or both peers have all pieces.
    NotNeeded,
}

impl std::fmt::Display for PeerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl PeerState {
    pub fn name(&self) -> &'static str {
        match self {
            PeerState::Queued => "queued",
            PeerState::Connecting(_) => "connecting",
            PeerState::Live(_) => "live",
            PeerState::Dead => "dead",
            PeerState::NotNeeded => "not needed",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IncomingConnectionResult {
    #[error("peer already active")]
    AlreadyActive,
}

impl Peer {
    pub fn get_state(&self) -> &PeerState {
        &self.state
    }

    pub fn take_state(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(Default::default(), counters)
    }

    pub fn destroy(self, counters: &PeerStates) {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.dec(&self.state);
        }
        if self.dialable() && matches!(&self.state, PeerState::Live(..)) {
            counters.live_outgoing_peers.write().remove(&self.addr);
        }
    }

    pub fn set_state(&mut self, new: PeerState, counters: &PeerStates) -> PeerState {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.incdec(&self.state, &new);
        }
        if !self.dialable() {
            if let Some(count) = counters.activity.terminal_count(&self.state) {
                count.fetch_sub(1, Ordering::Relaxed);
            }
            if let Some(count) = counters.activity.terminal_count(&new) {
                count.fetch_add(1, Ordering::Relaxed);
            }
        }
        if self.dialable() {
            if matches!(&self.state, PeerState::Live(..)) {
                counters.live_outgoing_peers.write().remove(&self.addr);
            }
            if matches!(&new, PeerState::Live(..))
                && self
                    .stats
                    .counters
                    .outgoing_connections
                    .load(Ordering::Relaxed)
                    > 0
            {
                counters.live_outgoing_peers.write().insert(self.addr);
            }
        }

        std::mem::replace(&mut self.state, new)
    }

    pub fn get_live(&self) -> Option<&LivePeerState> {
        match &self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn get_live_mut(&mut self) -> Option<&mut LivePeerState> {
        match &mut self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn queued_to_connecting(&mut self, counters: &PeerStates) -> Option<(PeerRx, PeerTx)> {
        match &self.state {
            PeerState::Queued => {
                let (tx, rx) = unbounded_channel();
                let tx_2 = tx.clone();
                // An incoming connection can take over a queued address before
                // we dial. Only an actual outgoing attempt consumes discovery.
                self.destination = Destination::Known;
                self.set_state(PeerState::Connecting(tx), counters);
                Some((rx, tx_2))
            }
            _ => None,
        }
    }

    pub fn incoming_connection(
        &mut self,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Result<(), IncomingConnectionResult> {
        if matches!(&self.state, PeerState::Connecting(..) | PeerState::Live(..)) {
            return Err(IncomingConnectionResult::AlreadyActive);
        }
        match self.take_state(counters) {
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => {
                self.set_state(
                    PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind)),
                    counters,
                );
            }
            PeerState::Connecting(..) | PeerState::Live(..) => unreachable!(),
        }
        Ok(())
    }

    pub fn connecting_to_live(
        &mut self,
        peer_id: Id20,
        counters: &PeerStates,
        conn_kind: ConnectionKind,
    ) -> Option<&mut LivePeerState> {
        if let PeerState::Connecting(_) = &self.state {
            let tx = match self.take_state(counters) {
                PeerState::Connecting(tx) => tx,
                _ => unreachable!(),
            };
            self.set_state(
                PeerState::Live(LivePeerState::new(peer_id, tx, false, conn_kind)),
                counters,
            );
            self.get_live_mut()
        } else {
            None
        }
    }

    pub fn set_not_needed(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(PeerState::NotNeeded, counters)
    }
}

#[derive(Debug)]
pub(crate) struct LivePeerState {
    #[allow(dead_code)]
    peer_id: Id20,

    pub client_name: Option<String>,

    pub peer_interested: bool,

    // Keep the live state (including inflight work) until the task exits.
    // A graceful close can race with renewed demand, even on a socket error.
    pub closing: bool,

    // This is used to track the pieces the peer has.
    pub bitfield: BF,

    // Whether the bitfield above covers the whole torrent, i.e. the peer is a seeder.
    // Cached so that the aggregate seeder counter can be maintained on transitions
    // instead of scanning every peer's bitfield on each stats call. Kept in sync
    // with the bitfield by PeerStates::update_seeder_flag.
    pub seeder: bool,

    // When the peer sends us data this is used to track if we asked for it.
    inflight_requests: HashSet<InflightRequest>,

    // Bounded tolerance for chunks that arrive after we cancel requests.
    // This is intentionally approximate: we track a count instead of storing every
    // canceled chunk, so a peer is not disconnected for racing our cancel messages.
    late_cancelled_request_tolerance: u32,

    request_slots_changed: Arc<Notify>,

    // The main channel to send requests to peer.
    pub tx: PeerTx,

    pub connection_kind: ConnectionKind,
}

impl LivePeerState {
    pub fn new(
        peer_id: Id20,
        tx: PeerTx,
        initial_interested: bool,
        connection_kind: ConnectionKind,
    ) -> Self {
        LivePeerState {
            peer_id,
            client_name: None,
            peer_interested: initial_interested,
            closing: false,
            bitfield: BF::default(),
            seeder: false,
            inflight_requests: Default::default(),
            late_cancelled_request_tolerance: 0,
            request_slots_changed: Default::default(),
            tx,
            connection_kind,
        }
    }

    pub fn request_close(&mut self) -> crate::Result<()> {
        if !self.closing {
            self.tx
                .send(WriterRequest::Disconnect(Ok(())))
                .map_err(|_| crate::Error::PeerTaskDead)?;
            self.closing = true;
        }
        Ok(())
    }

    pub fn has_full_torrent(&self, total_pieces: usize) -> bool {
        self.bitfield.get(0..total_pieces).is_some_and(|s| s.all())
    }

    pub fn request_slots_changed(&self) -> Arc<Notify> {
        self.request_slots_changed.clone()
    }

    pub fn requested_inflight_count(&self) -> usize {
        self.inflight_requests.len()
    }

    pub fn add_inflight_request(&mut self, chunk: ChunkInfo) -> bool {
        self.inflight_requests.insert(chunk)
    }

    pub fn remove_inflight_request(&mut self, chunk: &ChunkInfo) -> RemoveInflightRequestResult {
        if self.inflight_requests.remove(chunk) {
            self.request_slots_changed.notify_waiters();
            return RemoveInflightRequestResult::Expected;
        }

        if self.late_cancelled_request_tolerance > 0 {
            // This may be any unexpected chunk, not necessarily the exact canceled
            // one, but the tolerance is bounded by cancels we sent.
            self.late_cancelled_request_tolerance -= 1;
            RemoveInflightRequestResult::LateCanceled
        } else {
            RemoveInflightRequestResult::Unexpected
        }
    }

    /// Cancels one request, as when another peer's copy of the chunk arrived.
    pub fn cancel_inflight_request(&mut self, chunk: &ChunkInfo) {
        if self.inflight_requests.remove(chunk) {
            let _ = self
                .tx
                .send(WriterRequest::Message(Message::Cancel(Request {
                    index: chunk.piece_index.get(),
                    begin: chunk.offset,
                    length: chunk.size,
                })));
            self.late_cancelled_request_tolerance += 1;
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn cancel_inflight_requests_for_piece(&mut self, piece: ValidPieceIndex) {
        let tx = &self.tx;
        let late_cancelled_request_tolerance = &mut self.late_cancelled_request_tolerance;
        let before = self.inflight_requests.len();
        self.inflight_requests.retain(|req| {
            if req.piece_index == piece {
                let _ = tx.send(WriterRequest::Message(Message::Cancel(Request {
                    index: piece.get(),
                    begin: req.offset,
                    length: req.size,
                })));
                *late_cancelled_request_tolerance += 1;
                false
            } else {
                true
            }
        });

        if self.inflight_requests.len() != before {
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn inflight_requests(&self) -> impl Iterator<Item = &InflightRequest> {
        self.inflight_requests.iter()
    }

    pub fn inflight_requests_debug(&self) -> &HashSet<InflightRequest> {
        &self.inflight_requests
    }
}

pub(crate) enum RemoveInflightRequestResult {
    Expected,
    LateCanceled,
    Unexpected,
}
