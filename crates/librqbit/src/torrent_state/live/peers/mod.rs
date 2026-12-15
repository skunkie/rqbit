use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::{collections::HashSet, net::SocketAddr, sync::Arc};

use dashmap::DashMap;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

use crate::{
    torrent_state::utils::{TimedExistence, atomic_dec, atomic_inc},
    type_aliases::{BF, PeerHandle},
};

use self::stats::{AggregatePeerStats, AggregatePeerStatsAtomic};

use super::peer::{LivePeerState, Peer, PeerRx, PeerState, PeerTx};

pub mod stats;

/// Result of sampling one registered torrent without waiting for locks.
#[derive(Debug)]
pub enum PeerTableSample {
    Inactive,
    Busy,
    Live(PeerTableStats),
}

/// Per-live-table diagnostics. Gauges can change between reads.
#[derive(Debug)]
pub struct PeerTableStats {
    /// Process-local serial, reset on live table replacement.
    pub serial: u32,
    pub entries: usize,
    pub capacity: usize,
    pub queued: u32,
    pub connecting: u32,
    pub live: u32,
    pub dead: u32,
    pub not_needed: u32,
    pub dead_without_address: u32,
    pub not_needed_without_address: u32,
    pub queue_depth: u32,
    pub retry_waits: u32,
    pub inserted: u32,
    pub removed: u32,
    pub rejected_ipv6: u32,
    pub rejected_port_zero: u32,
    pub rejected_blocklist: u32,
    pub rejected_allowlist: u32,
}

#[derive(Default)]
pub(crate) struct Activity {
    pub dead_without_address: AtomicU32,
    pub not_needed_without_address: AtomicU32,
    pub queue_depth: AtomicU32,
    pub retry_waits: AtomicU32,
    pub removed: AtomicU32,
    pub rejected_ipv6: AtomicU32,
    pub rejected_port_zero: AtomicU32,
    pub rejected_blocklist: AtomicU32,
    pub rejected_allowlist: AtomicU32,
}

impl Activity {
    pub fn terminal_count(&self, state: &PeerState) -> Option<&AtomicU32> {
        match state {
            PeerState::Dead => Some(&self.dead_without_address),
            PeerState::NotNeeded => Some(&self.not_needed_without_address),
            _ => None,
        }
    }

    pub async fn wait_for_retry(&self, delay: std::time::Duration) {
        struct Wait<'a>(&'a AtomicU32);
        impl Drop for Wait<'_> {
            fn drop(&mut self) {
                atomic_dec(self.0);
            }
        }
        atomic_inc(&self.retry_waits);
        let _wait = Wait(&self.retry_waits);
        tokio::time::sleep(delay).await;
    }
}

// Snapshot completed scans before teardown. Compare to starts under the
// destination shard: even a scan already past that shard is then visible.
#[must_use]
pub(super) struct ReconnectScan<'a>(&'a AtomicU32);

impl Drop for ReconnectScan<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Relaxed);
    }
}

#[derive(Default)]
pub(super) struct ReconnectScans {
    started: AtomicU32,
    completed: AtomicU32,
}

impl ReconnectScans {
    pub(super) fn begin(&self) -> ReconnectScan<'_> {
        self.started.fetch_add(1, Relaxed);
        ReconnectScan(&self.completed)
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct CompletedScans {
    dead: u32,
    deferred: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Disconnect {
    pub completed_scans: CompletedScans,
    pub needed: bool,
    pub closing: bool,
}

impl Disconnect {
    pub(super) fn overlaps_dead_scan(self, peers: &PeerStates) -> bool {
        self.completed_scans.dead != peers.dead_scans.started.load(Relaxed)
    }

    pub fn next_state(self, peers: &PeerStates) -> PeerState {
        if (self.closing && self.needed)
            || self.overlaps_dead_scan(peers)
            || self.completed_scans.deferred != peers.deferred_scans.started.load(Relaxed)
        {
            PeerState::Queued
        } else if self.needed {
            PeerState::Dead
        } else {
            PeerState::NotNeeded
        }
    }
}

pub(crate) struct PeerStates {
    serial: u32,
    pub(super) disable_upload: bool,
    pub(super) dead_scans: ReconnectScans,
    pub(super) deferred_scans: ReconnectScans,
    pub activity: Activity,
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // This keeps track of live addresses we connected to, for PEX.
    pub live_outgoing_peers: RwLock<HashSet<PeerHandle>>,
    pub stats: AggregatePeerStatsAtomic,
    pub states: DashMap<PeerHandle, Peer>,
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
    }
}

impl PeerStates {
    pub fn new(session_stats: Arc<AggregatePeerStatsAtomic>, disable_upload: bool) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(1);
        Self {
            session_stats,
            disable_upload,
            serial: NEXT.fetch_add(1, Relaxed),
            dead_scans: Default::default(),
            deferred_scans: Default::default(),
            activity: Default::default(),
            live_outgoing_peers: Default::default(),
            stats: Default::default(),
            states: Default::default(),
        }
    }

    pub fn try_snapshot(&self) -> Option<PeerTableStats> {
        // Avoid copying addresses or iterating over every bucket. Never hold
        // more than one read guard, or block a capture behind a busy shard.
        let (mut entries, mut capacity) = (0, 0);
        for shard in self.states.shards() {
            let table = shard.try_read()?;
            entries += table.len();
            capacity += table.capacity();
        }
        let s = self.stats();
        let a = &self.activity;
        Some(PeerTableStats {
            serial: self.serial,
            entries,
            capacity,
            queued: s.queued,
            connecting: s.connecting,
            live: s.live,
            dead: s.dead,
            not_needed: s.not_needed,
            dead_without_address: a.dead_without_address.load(Relaxed),
            not_needed_without_address: a.not_needed_without_address.load(Relaxed),
            queue_depth: a.queue_depth.load(Relaxed),
            retry_waits: a.retry_waits.load(Relaxed),
            inserted: s.seen,
            removed: a.removed.load(Relaxed),
            rejected_ipv6: a.rejected_ipv6.load(Relaxed),
            rejected_port_zero: a.rejected_port_zero.load(Relaxed),
            rejected_blocklist: a.rejected_blocklist.load(Relaxed),
            rejected_allowlist: a.rejected_allowlist.load(Relaxed),
        })
    }

    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    pub(super) fn completed_scans(&self) -> CompletedScans {
        CompletedScans {
            dead: self.dead_scans.completed.load(Relaxed),
            deferred: self.deferred_scans.completed.load(Relaxed),
        }
    }

    pub fn add_if_not_seen(&self, addr: SocketAddr) -> Option<PeerHandle> {
        self.insert_outgoing(addr, None)
    }

    /// Publish after releasing the source entry, which may share this shard.
    /// Return the address only if the caller must send a queue message.
    pub(super) fn remember_listener(
        &self,
        addr: SocketAddr,
        disconnect: Disconnect,
    ) -> Option<PeerHandle> {
        self.insert_outgoing(addr, Some(disconnect))
    }

    fn insert_outgoing(
        &self,
        addr: SocketAddr,
        advertised: Option<Disconnect>,
    ) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        match self.states.entry(addr) {
            Entry::Occupied(mut entry) => {
                let peer = entry.get_mut();
                let Some(disconnect) = advertised else {
                    // For download-only torrents, streams, file selection and
                    // eviction wake deferred peers. Discovery alone is not demand.
                    if self.disable_upload && matches!(peer.get_state(), PeerState::NotNeeded) {
                        return None;
                    }
                    return peer.discover(self);
                };
                peer.confirm_listener();
                // A returning seed can advertise the same listener from a
                // different source port. Only dormant listeners have no
                // connection or outgoing retry to preserve.
                if peer.untried_listener() {
                    match disconnect.next_state(self) {
                        PeerState::Queued => {
                            peer.mark_queued(self);
                            return Some(addr);
                        }
                        PeerState::NotNeeded => {
                            peer.set_not_needed(self);
                        }
                        // A failure must not hide a seed from later eviction.
                        _ => {}
                    }
                }
                None
            }
            Entry::Vacant(vac) => {
                let state = advertised.map_or(PeerState::Queued, |d| d.next_state(self));
                let queued = matches!(state, PeerState::Queued);
                let peer = Peer::new_outgoing(addr, state);
                for stats in [&self.stats, &self.session_stats] {
                    stats.inc(peer.get_state());
                    atomic_inc(&stats.seen);
                }
                vac.insert(peer);
                queued.then_some(addr)
            }
        }
    }

    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    #[cfg(test)]
    fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        self.account_removal(&p);
        Some(p)
    }

    pub(super) fn account_removal(&self, p: &Peer) {
        let s = p.get_state();
        if !p.dialable()
            && let Some(count) = self.activity.terminal_count(s)
        {
            atomic_dec(count);
        }
        atomic_inc(&self.activity.removed);
        self.stats.dec(s);
        self.session_stats.dec(s);
    }

    pub fn close_idle_seed(&self, handle: PeerHandle, total_pieces: usize) -> crate::Result<bool> {
        self.with_live_mut(handle, "close_idle_seed", |live| {
            if live.peer_interested || !live.has_full_torrent(total_pieces) {
                return Ok(false);
            }
            live.request_close()?;
            Ok(true)
        })
        .unwrap_or(Ok(false))
    }

    pub fn mark_peer_interested(&self, handle: PeerHandle, is_interested: bool) -> Option<bool> {
        self.with_live_mut(handle, "mark_peer_interested", |live| {
            let prev = live.peer_interested;
            live.peer_interested = is_interested;
            prev
        })
    }

    pub fn update_bitfield(
        &self,
        handle: PeerHandle,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            live.bitfield = bitfield;
            self.update_seeder_flag(live, total_pieces);
        })
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync. Must be called on every
    // bitfield change of a live peer.
    pub fn update_seeder_flag(&self, live: &mut LivePeerState, total_pieces: usize) {
        let seeder = live.has_full_torrent(total_pieces);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    // Waiting for a permit and scheduling the task both leave time for an
    // incoming takeover. Claim the queue entry only if demand still exists.
    pub fn try_start_dial(
        &self,
        addr: PeerHandle,
        needed: impl FnOnce() -> bool,
    ) -> Option<(PeerRx, PeerTx)> {
        self.with_peer_mut(addr, "try_start_dial", |peer| {
            if !self.dial_needed(peer, needed) {
                return None;
            }
            peer.queued_to_connecting(self)
        })?
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    // Check demand under the shard lock. An eviction must either be visible
    // here or see NotNeeded in its subsequent scan. A stale queue message
    // cannot overwrite an incoming connection that took over the address.
    pub fn should_dial(&self, handle: PeerHandle, needed: impl FnOnce() -> bool) -> bool {
        self.with_peer_mut(handle, "should_dial", |peer| self.dial_needed(peer, needed))
            .unwrap_or(false)
    }

    fn dial_needed(&self, peer: &mut Peer, needed: impl FnOnce() -> bool) -> bool {
        if !matches!(peer.get_state(), PeerState::Queued) {
            return false;
        }
        if !self.disable_upload || needed() {
            return true;
        }
        peer.set_not_needed(self);
        false
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: SocketAddr,
        to_peer: SocketAddr,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::hash_id::Id20;

    use super::*;
    use crate::stream_connect::ConnectionKind;

    const TOTAL_PIECES: usize = 8;

    #[test]
    fn diagnostics_skip_busy_shards_and_follow_removal() {
        let p = make_peer_states();
        let addr = "127.0.0.1:9999".parse().unwrap();
        p.add_if_not_seen(addr).unwrap();
        assert!(p.add_if_not_seen(addr).is_none());
        let guard = p.states.get_mut(&addr).unwrap();
        assert!(p.try_snapshot().is_none());
        drop(guard);
        let s = p.try_snapshot().unwrap();
        assert_eq!((s.entries, s.inserted, s.queued), (1, 1, 1));
        assert!(s.capacity >= s.entries);
        p.drop_peer(addr).unwrap();
        let end = p.try_snapshot().unwrap();
        assert_eq!((end.entries, end.removed, end.queued), (0, 1, 0));
        assert_eq!(end.serial, s.serial);
        assert_ne!(make_peer_states().try_snapshot().unwrap().serial, s.serial);
        assert_eq!(p.session_stats.snapshot().queued, 0);
    }

    #[tokio::test]
    async fn cancelled_wait_leaves_no_pending_retry() {
        let activity = Activity::default();
        let mut future = Box::pin(activity.wait_for_retry(std::time::Duration::from_secs(60)));
        assert!(futures::poll!(&mut future).is_pending());
        assert_eq!(activity.retry_waits.load(Relaxed), 1);
        drop(future);
        assert_eq!(activity.retry_waits.load(Relaxed), 0);
    }

    #[test]
    fn distinguishes_incoming_only_from_dialable_terminal_peers() {
        let p = make_peer_states();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let addr = "127.0.0.1:1234".parse().unwrap();
        let mut incoming = Peer::new_live_for_incoming_connection(
            addr,
            Id20::new([1; 20]),
            tx,
            &p,
            ConnectionKind::Tcp,
        );
        incoming.set_state(PeerState::Dead, &p);
        p.states.insert(addr, incoming);
        let other = "127.0.0.1:2345".parse().unwrap();
        p.add_if_not_seen(other).unwrap();
        p.with_peer_mut(other, "test", |peer| peer.set_state(PeerState::Dead, &p))
            .unwrap();
        let s = p.try_snapshot().unwrap();
        assert_eq!((s.dead, s.dead_without_address), (2, 1));
        p.with_peer_mut(addr, "test", |peer| peer.set_not_needed(&p))
            .unwrap();
        let s = p.try_snapshot().unwrap();
        assert_eq!(
            (s.dead_without_address, s.not_needed_without_address),
            (0, 1)
        );
        p.drop_peer(addr).unwrap();
        assert_eq!(p.try_snapshot().unwrap().not_needed_without_address, 0);
    }

    fn disconnect(needed: bool) -> Disconnect {
        Disconnect {
            completed_scans: CompletedScans::default(),
            needed,
            closing: false,
        }
    }

    #[test]
    fn advertised_listener_does_not_replace_a_known_seed_or_queue_it_twice() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        assert_eq!(peers.remember_listener(addr, disconnect(false)), None);
        assert_eq!(peers.remember_listener(addr, disconnect(true)), None);
        assert_eq!(peers.stats().not_needed, 1);
        assert_eq!(peers.stats().seen, 1);
        assert_eq!(
            peers.with_peer_mut(addr, "test", |p| p.reconnect_not_needed_peer(&peers)),
            Some(Some(addr))
        );
        assert_eq!(peers.remember_listener(addr, disconnect(true)), None);
        assert_eq!(peers.stats().queued, 1);
        assert_eq!(peers.stats().dead, 0);
        assert_eq!(peers.session_stats.snapshot().queued, 1);
    }

    #[test]
    fn reconnect_during_listener_handoff_queues_the_destination_once() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        let pending = disconnect(false);
        drop(peers.deferred_scans.begin());
        assert_eq!(peers.remember_listener(addr, pending), Some(addr));
        assert_eq!(peers.add_if_not_seen(addr), None);
        assert_eq!(peers.stats().queued, 1);
        assert_eq!(peers.stats().not_needed, 0);
    }

    #[test]
    fn listener_published_after_a_scan_passed_its_shard_is_queued_once() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        let scan = peers.deferred_scans.begin();
        assert!(!peers.states.contains_key(&addr));
        let pending = Disconnect {
            completed_scans: peers.completed_scans(),
            ..disconnect(true)
        };
        assert!(matches!(pending.next_state(&peers), PeerState::Queued));
        drop(scan);
        assert_eq!(peers.remember_listener(addr, pending), Some(addr));
        assert_eq!(peers.add_if_not_seen(addr), None);
        assert_eq!(peers.stats().queued, 1);
        let later = Disconnect {
            completed_scans: peers.completed_scans(),
            ..disconnect(true)
        };
        assert!(matches!(later.next_state(&peers), PeerState::Dead));
    }

    #[test]
    fn discovery_preserves_outgoing_backoff_after_listener_activation() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        assert_eq!(peers.remember_listener(addr, disconnect(true)), None);
        assert_eq!(peers.add_if_not_seen(addr), Some(addr));
        let _connection = peers.try_start_dial(addr, || true).unwrap();
        peers
            .with_peer_mut(addr, "failed attempt", |peer| {
                peer.set_state(PeerState::Dead, &peers)
            })
            .unwrap();
        assert_eq!(peers.add_if_not_seen(addr), None);
        let closing = Disconnect {
            closing: true,
            ..disconnect(true)
        };
        assert_eq!(peers.remember_listener(addr, closing), None);
        assert_eq!(peers.remember_listener(addr, disconnect(false)), None);
        assert_eq!(peers.stats().dead, 1);
        assert_eq!(peers.stats().queued, 0);
    }

    #[test]
    fn discovery_during_an_incoming_connection_does_not_consume_a_dial() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let peer = Peer::new_live_for_incoming_connection(
            addr,
            Id20::default(),
            tx,
            &peers,
            ConnectionKind::Tcp,
        );
        peers.states.insert(addr, peer);
        assert_eq!(peers.add_if_not_seen(addr), None);
        peers
            .with_peer_mut(addr, "incoming failure", |p| {
                p.set_state(PeerState::Dead, &peers)
            })
            .unwrap();
        assert_eq!(peers.add_if_not_seen(addr), Some(addr));
        assert_eq!(peers.add_if_not_seen(addr), None);
        assert_eq!(peers.stats().queued, 1);
    }

    #[test]
    fn expired_retry_during_incoming_takeover_requeues_on_failure() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let _connection = peers.try_start_dial(addr, || true).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "takeover", |peer| {
                peer.set_state(PeerState::Dead, &peers);
                let retry = peer.begin_retry();
                peer.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
                    .unwrap();
                assert!(!peer.retry_elapsed(retry, &peers));
                assert!(peer.finish_disconnect(disconnect(true), &peers));
            })
            .unwrap();
        assert_eq!(peers.stats().queued, 1);
        assert_eq!(peers.add_if_not_seen(addr), None);
        assert_eq!(peers.remember_listener(addr, disconnect(false)), None);
        assert_eq!(peers.stats().queued, 1);
    }

    #[test]
    fn incoming_failure_preserves_pending_backoff_and_ignores_superseded_timers() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let _connection = peers.try_start_dial(addr, || true).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "takeover", |peer| {
                peer.set_state(PeerState::Dead, &peers);
                let old = peer.begin_retry();
                peer.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
                    .unwrap();
                assert!(!peer.finish_disconnect(disconnect(true), &peers));
                assert_eq!(peer.discover(&peers), None);
                assert_eq!(peer.reconnect_dead_peer(&peers), Some(addr));
                let _new_connection = peer.queued_to_connecting(&peers).unwrap();
                peer.set_state(PeerState::Dead, &peers);
                let current = peer.begin_retry();
                assert!(!peer.retry_elapsed(old, &peers));
                assert!(peer.retry_elapsed(current, &peers));
                assert!(!peer.retry_elapsed(current, &peers));
            })
            .unwrap();
        assert_eq!(peers.stats().queued, 1);
    }

    #[test]
    fn eviction_scan_does_not_override_pending_retry_on_incoming_failure() {
        overlap_incoming_failure(false);
    }

    #[test]
    fn explicit_reconnect_overrides_pending_retry_on_incoming_failure() {
        overlap_incoming_failure(true);
    }

    fn overlap_incoming_failure(explicit: bool) {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let _connection = peers.try_start_dial(addr, || true).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "takeover", |peer| {
                peer.set_state(PeerState::Dead, &peers);
                let retry = peer.begin_retry();
                peer.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
                    .unwrap();
                let scan = if explicit {
                    peers.dead_scans.begin()
                } else {
                    peers.deferred_scans.begin()
                };
                let pending = Disconnect {
                    completed_scans: peers.completed_scans(),
                    ..disconnect(true)
                };
                drop(scan);
                assert_eq!(peer.finish_disconnect(pending, &peers), explicit);
                assert_eq!(peer.retry_elapsed(retry, &peers), !explicit);
                assert!(!peer.retry_elapsed(retry, &peers));
            })
            .unwrap();
        assert_eq!(peers.stats().queued, 1);
    }

    #[test]
    fn eviction_after_demand_ends_wakes_the_seed_before_its_old_timer() {
        for overlapping in [false, true] {
            let peers = make_peer_states();
            let addr = "127.0.0.1:1234".parse().unwrap();
            peers.add_if_not_seen(addr).unwrap();
            let _connection = peers.try_start_dial(addr, || true).unwrap();
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            peers
                .with_peer_mut(addr, "takeover", |peer| {
                    peer.set_state(PeerState::Dead, &peers);
                    let retry = peer.begin_retry();
                    peer.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
                        .unwrap();
                    let pending = disconnect(false);
                    if overlapping {
                        drop(peers.deferred_scans.begin());
                        assert!(peer.finish_disconnect(pending, &peers));
                    } else {
                        assert!(!peer.finish_disconnect(pending, &peers));
                        let _scan = peers.deferred_scans.begin();
                        assert_eq!(peer.reconnect_not_needed_peer(&peers), Some(addr));
                    }
                    assert!(!peer.retry_elapsed(retry, &peers));
                })
                .unwrap();
            assert_eq!(peers.stats().queued, 1);
            assert!(peers.try_start_dial(addr, || true).is_some());
        }
    }

    #[test]
    fn permit_wait_rechecks_demand_before_connecting() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        assert!(peers.should_dial(addr, || true));
        assert!(peers.try_start_dial(addr, || false).is_none());
        assert_eq!(peers.stats().not_needed, 1);
        let (live, _rx) = add_live_peer(&peers, "127.0.0.1:4321");
        assert!(peers.try_start_dial(live, || true).is_none());
        assert_eq!(peers.stats().live, 1);
    }

    #[test]
    fn stale_dial_after_permit_wait_skips_a_deferred_peer() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        assert!(peers.should_dial(addr, || true));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "takeover", |peer| {
                peer.incoming_connection(Id20::default(), tx, &peers, ConnectionKind::Tcp)
                    .unwrap();
                assert!(!peer.finish_disconnect(disconnect(false), &peers));
            })
            .unwrap();
        assert!(peers.try_start_dial(addr, || true).is_none());
        assert_eq!(peers.stats().not_needed, 1);
    }

    #[test]
    fn incoming_takeover_preserves_the_first_outgoing_attempt() {
        for advertised in [false, true] {
            let peers = make_peer_states();
            let address = "127.0.0.1:1234";
            if advertised {
                assert_eq!(
                    peers.remember_listener(address.parse().unwrap(), disconnect(true)),
                    None
                );
            }
            let (addr, _rx) = add_live_peer(&peers, address);
            assert!(!peers.should_dial(addr, || true));
            assert_eq!(peers.add_if_not_seen(addr), None);
            peers
                .with_peer_mut(addr, "incoming failure", |peer| {
                    peer.set_state(disconnect(true).next_state(&peers), &peers)
                })
                .unwrap();
            assert_eq!(peers.stats().dead, 1);
            assert_eq!(
                peers.add_if_not_seen(addr),
                Some(addr),
                "advertised={advertised}"
            );
            assert_eq!(peers.add_if_not_seen(addr), None);
            assert!(peers.should_dial(addr, || true));
            let _connection = peers.try_start_dial(addr, || true).unwrap();
        }
    }

    #[test]
    fn a_stale_queue_message_preserves_the_incoming_connection() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert!(!peers.should_dial(addr, || false));
        assert_eq!(peers.stats().live, 1);
        assert_eq!(peers.stats().not_needed, 0);
    }

    #[test]
    fn a_queued_seed_can_be_deferred_and_activated_again() {
        let peers = make_peer_states();
        let addr = "127.0.0.1:1234".parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        assert!(!peers.should_dial(addr, || false));
        for _ in 0..3 {
            assert_eq!(peers.add_if_not_seen(addr), None);
        }
        assert_eq!(peers.stats().queued, 0);
        assert_eq!(peers.stats().not_needed, 1);
        assert_eq!(
            peers.with_peer_mut(addr, "test", |p| p.reconnect_not_needed_peer(&peers)),
            Some(Some(addr))
        );
        assert!(peers.should_dial(addr, || true));
        assert_eq!(peers.stats().queued, 1);
    }

    #[test]
    fn discovery_can_activate_an_idle_listener_on_an_upload_enabled_torrent() {
        let peers = PeerStates::new(Default::default(), false);
        let addr = "127.0.0.1:1234".parse().unwrap();
        assert_eq!(peers.remember_listener(addr, disconnect(false)), None);
        assert_eq!(peers.add_if_not_seen(addr), Some(addr));
        assert_eq!(peers.add_if_not_seen(addr), None);
    }

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states() -> PeerStates {
        PeerStates::new(Default::default(), true)
    }

    // Returns the peer handle, keeping the receiving end of the peer channel alive.
    fn add_live_peer(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerRx) {
        let addr: SocketAddr = addr.parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.incoming_connection(Id20::default(), tx, peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        (addr, rx)
    }

    fn live_seeders(peers: &PeerStates) -> (u32, u32) {
        (
            peers.stats().live_seeders,
            peers.session_stats.snapshot().live_seeders,
        )
    }

    #[test]
    fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        // Repeated updates must not double-count.
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.drop_peer(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn bitfield_completed_piece_by_piece_counts_as_seeder() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();

        for piece in 0..TOTAL_PIECES {
            peers
                .with_live_mut(addr, "test", |live| {
                    *live.bitfield.get_mut(piece).unwrap() = true;
                    peers.update_seeder_flag(live, TOTAL_PIECES);
                })
                .unwrap();
            let expected = u32::from(piece == TOTAL_PIECES - 1);
            assert_eq!(live_seeders(&peers), (expected, expected));
        }
    }

    #[test]
    fn seeder_is_uncounted_when_peer_leaves_live_state() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .with_peer_mut(addr, "test", |peer| peer.set_not_needed(&peers))
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn seeders_are_counted_per_peer() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");

        peers
            .update_bitfield(a, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .update_bitfield(b, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (2, 2));

        peers.drop_peer(a).unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));
    }
}
