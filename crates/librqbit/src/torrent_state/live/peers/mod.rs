use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::{collections::HashSet, net::SocketAddr, sync::Arc};

use dashmap::DashMap;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

use crate::{
    Error,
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

pub(crate) struct PeerStates {
    serial: u32,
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
    pub fn new(session_stats: Arc<AggregatePeerStatsAtomic>) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(1);
        Self {
            session_stats,
            serial: NEXT.fetch_add(1, Relaxed),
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

    pub fn add_if_not_seen(&self, addr: SocketAddr) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        match self.states.entry(addr) {
            Entry::Occupied(_) => None,
            Entry::Vacant(vac) => {
                let _entry = vac.insert(Peer::new_with_outgoing_address(addr));
                atomic_inc(&self.stats.queued);
                atomic_inc(&self.session_stats.queued);

                atomic_inc(&self.stats.seen);
                atomic_inc(&self.session_stats.seen);
                Some(addr)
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

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        let s = p.get_state();
        if p.outgoing_address.is_none()
            && let Some(count) = self.activity.terminal_count(s)
        {
            atomic_dec(count);
        }
        atomic_inc(&self.activity.removed);
        self.stats.dec(s);
        self.session_stats.dec(s);

        Some(p)
    }

    pub fn is_peer_not_interested_and_has_full_torrent(
        &self,
        handle: PeerHandle,
        total_pieces: usize,
    ) -> bool {
        self.with_live(handle, |live| {
            !live.peer_interested && live.has_full_torrent(total_pieces)
        })
        .unwrap_or(false)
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

    pub fn mark_peer_connecting(&self, h: PeerHandle) -> crate::Result<(PeerRx, PeerTx)> {
        let rx = self
            .with_peer_mut(h, "mark_peer_connecting", |peer| {
                peer.idle_to_connecting(self)
                    .ok_or(Error::BugInvalidPeerState)
            })
            .ok_or(Error::BugPeerNotFound)??;
        Ok(rx)
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    pub fn mark_peer_not_needed(&self, handle: PeerHandle) -> Option<PeerState> {
        let prev = self.with_peer_mut(handle, "mark_peer_not_needed", |peer| {
            peer.set_not_needed(self)
        })?;
        Some(prev)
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
        p.mark_peer_not_needed(addr).unwrap();
        let s = p.try_snapshot().unwrap();
        assert_eq!(
            (s.dead_without_address, s.not_needed_without_address),
            (0, 1)
        );
        p.drop_peer(addr).unwrap();
        assert_eq!(p.try_snapshot().unwrap().not_needed_without_address, 0);
    }

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states() -> PeerStates {
        PeerStates::new(Default::default())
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

        peers.mark_peer_not_needed(addr).unwrap();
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
