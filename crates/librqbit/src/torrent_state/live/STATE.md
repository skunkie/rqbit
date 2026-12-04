# Live Torrent State Architecture

This document describes the shared state used during live torrent downloading and the invariants that are maintained.

## Key Data Structures

### 1. `PieceTracker` (in `piece_tracker.rs`)

Coordinates piece download state in `TorrentStateLocked`. It wraps
`ChunkTracker` and tracks pieces that peers are downloading or that are
awaiting verification and storage completion.

| Field | Contents |
| --- | --- |
| `chunks` | The engine's completion bitfield, queue, and per-chunk state |
| `inflight` | Piece downloads with an owner, optional joiners, and outstanding chunk claims |
| `checking` | Pieces that have received all their chunks and are awaiting verification or storage completion |

`take_inflight()` moves a piece into `checking` and returns its previous
download record, including its start time. `mark_piece_hash_ok()`
publishes completion after verification and storage completion succeed.
`mark_piece_hash_failed()` requeues the piece after either step fails.

### 2. `ChunkTracker` (in `chunk_tracker.rs`)

Tracks piece/chunk download progress. Wrapped by `PieceTracker`.

| Field | Type | Description |
|-------|------|-------------|
| `have` | `BitVec` | Pieces fully downloaded and verified |
| `queue_pieces` | `BitVec` | Pieces needed but not currently being downloaded |
| `chunk_status` | `BitVec` | Per-chunk completion status |

### 3. `inflight_requests` (in `LivePeerState`)

```rust
HashSet<ChunkInfo>  // aka InflightRequest

struct ChunkInfo {
    piece_index: ValidPieceIndex,
    chunk_index: u32,
    offset: u32,
    size: u32,
}
```

Per-peer tracking of which chunks have been requested from this peer. Used for:
- Knowing which chunks to expect from peer
- Detecting unexpected data ("peer sent us a piece we did not ask")
- Cleanup when peer dies

## Piece State Invariant

The normal stages of a piece download are

```
have[piece] = true                    → COMPLETED (published)
inflight.contains(piece)              → IN_FLIGHT (being downloaded)
checking.contains(piece)              → CHECKING (hash or storage completion pending)
queue_pieces[piece] = true            → QUEUED (needed, waiting)
otherwise                             → NOT_NEEDED
```

File reselection preserves the progress of pieces in `inflight` and
`checking`. Queued acquisition also checks both sets before reserving
a piece for a new peer.

### Chunk-Piece Consistency

A peer's outstanding requests normally belong to a piece it owns or has
joined. Requests can remain briefly while a steal or completion cancels
them.

## State Transitions

### Normal Download Flow

```
QUEUED → IN_FLIGHT → CHECKING → COMPLETED
```

1. `PieceTracker::acquire_piece()`:
   - Finds piece in `queue_pieces` (or steals from slow peer)
   - Calls `chunks.reserve_needed_piece(p)` → clears `queue_pieces[p] = false`
   - Inserts into `inflight[p] = (peer, now)`
   - Returns `AcquireResult::Reserved(p)` or `AcquireResult::Stolen { piece, from_peer }`

2. Chunk requesting:
   - For each chunk in piece, insert into `inflight_requests`
   - Send Request message to peer

3. Data arrival in `on_received_piece`
   - Remove chunk from `inflight_requests`
   - Write the chunk and mark it complete under the per-piece mutex
   - Move the piece to `checking` after the last chunk. Release the
     per-piece mutex before checking the hash.

4. Piece completion
   - After the hash passes, take the shared completion guard and check
     whether pause has canceled the live state.
   - Run the storage completion callback before setting `have[p]`
     and waking readers. The storage callback runs outside the live-state lock.
   - Requeue the piece and release its storage reservation if the hash check
     or storage completion fails.

### Piece Stealing Flow

```
IN_FLIGHT (peer A) → IN_FLIGHT (peer B)
```

`PieceTracker::acquire_piece()` with steal logic:
1. Finds piece in `inflight` owned by slow peer (elapsed > threshold × avg_time)
2. Updates `inflight[p].peer = self`
3. Updates `inflight[p].started = now`
4. Returns `AcquireResult::Stolen { piece, from_peer }`

Caller then:
5. Calls `peers.on_steal(from_peer, to_peer, piece)`:
   - Sends Cancel messages to victim peer
   - Removes chunks from victim's `inflight_requests`
6. Stealer requests chunks:
   - Inserts into own `inflight_requests`
   - Sends Request messages

**Note:** Stealing does NOT call `reserve_needed_piece()` because the piece is already in `inflight`, not in `queue_pieces`.

### Peer Death Flow

```
IN_FLIGHT → QUEUED (for pieces owned by dead peer)
```

1. `on_peer_died()`:
   - Takes `LivePeerState` (consumes it)
   - Calls `PieceTracker::release_pieces_owned_by(peer_addr)`

2. `release_pieces_owned_by()`:
   - Passes shared downloads to remaining participants when possible
   - Removes the downloads left without an owner from `inflight`
   - For each removed piece, calls `chunks.mark_piece_broken_if_not_have(piece)`
   - This sets `queue_pieces[p] = true` and clears `chunk_status` for piece
   - Returns the released pieces so storage can drop their reservations

This maintains the invariant: pieces transition cleanly from IN_FLIGHT → QUEUED.

### Verification and Storage Failure Flow

```
CHECKING → QUEUED
```

The piece is already in `checking` when hashing or the storage callback
fails. The engine clears its chunk status, requeues it, and releases its
storage reservation under the live-state lock.

### Pause Flow

```
IN_FLIGHT or CHECKING → QUEUED
```

1. `quiesce_storage()` cancels the live state, waits for any active
   completion to publish, and lets storage drain writes where needed.
   This step runs outside the managed and live-state locks.
2. `pause()` transfers storage and releases reservations for pieces in
   `inflight` and `checking`. `PieceTracker::into_chunks()` requeues both
   sets and returns the chunk tracker for resume.
3. Pieces already published as complete keep their completion bits until
   ordinary invalidation evicts them.

## Architectural Notes

### State Encapsulation

Piece state is coordinated by `PieceTracker`:
- `ChunkTracker`: `have`, `queue_pieces`, `chunk_status` (wrapped)
- `PieceTracker`: `inflight` and `checking` (owned)
- `LivePeerState`: `inflight_requests` (per-peer, separate)

`PieceTracker` methods ensure atomic state transitions that maintain invariants. Direct access to `ChunkTracker` is read-only via `chunks()`.

### Lock Ordering

To avoid deadlocks, locks must be acquired in a consistent order:

1. `peers` lock (via `with_live_mut` / `with_peer_mut`) - DashMap per-peer locks
2. `TorrentStateLive` lock (via `lock_write` / `lock_read`) - global torrent state

Chunk writers acquire the per-piece mutex before the live-state lock.
Piece selection already holds the live-state lock, so it may only try
to acquire the per-piece mutex. Completion takes its shared guard before
the live-state lock and holds it through publication. Pause waits on the
exclusive completion guard before taking either torrent state lock.

**Critical Rule: Never access other peers while holding a peer lock.**

The `peers` field is a `DashMap<PeerHandle, Peer>` which uses sharded locking. When you hold
a lock on one peer's shard via `with_live_mut` or `with_peer_mut`, you must NOT:
- Call `with_peer`, `with_live_mut`, `with_peer_mut` on a different peer
- Iterate over the peers DashMap
- Call any method that internally accesses other peers (e.g., `on_steal`)

This is because:
1. Thread A holds write lock on shard S1 (peer X)
2. Thread A tries to access peer Y which is in shard S2
3. Thread B holds/waits for shard S2 and wants shard S1
4. Deadlock!

**Example of what NOT to do:**
```rust
// BAD - accessing other peers inside with_live_mut
self.peers.with_live_mut(self.addr, "example", |live| {
    // ... do something ...
    self.peers.on_steal(other_peer, self.addr, piece);  // DEADLOCK RISK!
});
```

**Correct pattern:**
```rust
// GOOD - collect info inside closure, process outside
let steal_info = self.peers.with_live_mut(self.addr, "example", |live| {
    // ... return data needed for on_steal ...
    Some((other_peer, piece))
});
if let Some((from_peer, piece)) = steal_info {
    self.peers.on_steal(from_peer, self.addr, piece);  // Safe - no peer lock held
}
```

Care must be taken when modifying state transition logic to maintain this ordering.

### Acquire Strategy

`PieceTracker::acquire_piece()` tries these steps in order.

1. **Try steal (10x threshold)** - Very slow peers get pieces stolen first
2. **Try shared pieces** - Help with urgent pieces already in flight
3. **Try reserve** - Check priority pieces, then queued pieces
4. **Try steal (3x threshold)** - Moderately slow peers as fallback

This balances fairness with efficiency - we prefer reserving new pieces but will steal from slow peers to avoid bottlenecks.
