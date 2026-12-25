use std::{
    cmp::Reverse,
    io,
    net::{Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use crate::{
    Error, INACTIVITY_TIMEOUT, REQUERY_INTERVAL, RESPONSE_TIMEOUT,
    bprotocol::{
        self, AnnouncePeer, CompactNodeInfo, CompactNodeInfoOwned, ErrorDescription,
        FindNodeRequest, GetPeersRequest, Message, MessageKind, Node, PingRequest, Response, Want,
    },
    peer_store::PeerStore,
    routing_table::{InsertResult, NodeStatus, RoutingTable},
};
use backon::{ExponentialBuilder, Retryable};
use bencode::ByteBufOwned;
use dashmap::DashMap;
use futures::{
    FutureExt, Stream, StreamExt, TryFutureExt, future::BoxFuture, stream::FuturesUnordered,
};

use leaky_bucket::RateLimiter;
use librqbit_core::{
    compact_ip::{CompactSerialize, CompactSerializeFixedLen},
    crate_version,
    hash_id::Id20,
    peer_id::generate_azereus_style,
    spawn_utils::{NetworkGate, spawn_with_cancel},
};
use librqbit_dualstack_sockets::{BindDevice, BindOpts, UdpSocket};
use parking_lot::RwLock;

use serde::Serialize;
use tokio::sync::mpsc::{Receiver, Sender, channel, unbounded_channel};

use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};

fn now() -> Instant {
    Instant::now()
}

#[derive(Debug, Serialize)]
pub struct DhtStats {
    #[serde(serialize_with = "crate::utils::serialize_id20")]
    pub id: Id20,
    pub outstanding_requests: usize,
    pub routing_table_size: usize,
    pub routing_table_size_v6: usize,
}

// Only the low 16 bits go on the wire. A delayed cancellation or send
// failure must never remove a newer request after that ID wraps.
struct PendingRequest<'a> {
    dht: &'a DhtState,
    sequence: u64,
    addr: SocketAddr,
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        self.dht.remove_pending(self.sequence, self.addr);
    }
}

struct OutstandingRequest {
    sequence: u64,
    done: tokio::sync::oneshot::Sender<crate::Result<ResponseOrError>>,
}

// A policy change can suspend the writer after dequeue, even while
// send_to is waiting for socket readiness. Check each actual send poll.
struct SendPermit {
    // Replies and fire-and-forget announces have no waiting request.
    request: Option<CancellationToken>,
    deadline: tokio::time::Instant,
    generation: Option<u64>,
    owner: Option<Sender<SocketAddr>>,
}

impl SendPermit {
    async fn send_if_current<T>(
        &self,
        gate: Option<&NetworkGate>,
        send: impl Future<Output = T>,
    ) -> Option<T> {
        tokio::pin!(send);
        let write = std::future::poll_fn(|cx| {
            if !self.valid(gate) {
                return Poll::Ready(None);
            }
            send.as_mut().poll(cx).map(Some)
        });
        // A stalled socket cannot wake the writer when a search ends.
        // Replies have no owner, but share the same queue and send bound.
        let revoked = async {
            if let Some(cancel) = &self.request {
                cancel.cancelled().await;
            } else if let Some(owner) = &self.owner {
                owner.closed().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            _ = revoked => None,
            _ = tokio::time::sleep_until(self.deadline) => None,
            result = write => result,
        }
    }

    fn valid(&self, gate: Option<&NetworkGate>) -> bool {
        tokio::time::Instant::now() < self.deadline
            && self.generation == gate.map(NetworkGate::generation)
            && !self.owner.as_ref().is_some_and(|owner| owner.is_closed())
    }
}

pub struct WorkerSendRequest {
    permit: SendPermit,
    // If this is set, we are tracking the response in inflight_by_transaction_id
    our_tid: Option<u64>,
    message: Message<ByteBufOwned>,
    addr: SocketAddr,
}

#[derive(Debug)]
struct MaybeUsefulNode {
    id: Id20,
    addr: SocketAddr,
    last_request: Instant,
    last_response: Option<Instant>,
    errors_in_a_row: usize,
    returned_peers: bool,
}

fn make_rate_limiter() -> RateLimiter {
    // TODO: move to configuration, i'm lazy.
    let dht_queries_per_second = std::env::var("DHT_QUERIES_PER_SECOND")
        .map(|v| v.parse().expect("couldn't parse DHT_QUERIES_PER_SECOND"))
        .unwrap_or(250usize);

    let per_100_ms = dht_queries_per_second / 10;

    RateLimiter::builder()
        .initial(per_100_ms)
        .max(dht_queries_per_second)
        .interval(Duration::from_millis(100))
        .fair(false)
        .refill(per_100_ms)
        .build()
}

trait RecursiveRequestCallbacks: Sized + Send + Sync + 'static {
    fn on_request_start(&self, req: &RecursiveRequest<Self>, target_node: Id20, addr: SocketAddr);
    fn on_request_end(
        &self,
        req: &RecursiveRequest<Self>,
        target_node: Id20,
        addr: SocketAddr,
        resp: &crate::Result<ResponseOrError>,
    );
}

struct RecursiveRequestCallbacksGetPeers {
    // Id20::from_str("00000fffffffffffffffffffffffffffffffffff").unwrap()
    min_distance_to_announce: Id20,
    announce_port: Option<u16>,
}

impl RecursiveRequestCallbacks for RecursiveRequestCallbacksGetPeers {
    fn on_request_start(&self, _: &RecursiveRequest<Self>, _: Id20, _: SocketAddr) {}

    fn on_request_end(
        &self,
        req: &RecursiveRequest<Self>,
        target_node: Id20,
        addr: SocketAddr,
        resp: &crate::Result<ResponseOrError>,
    ) {
        let announce_port = match self.announce_port {
            Some(a) => a,
            None => return,
        };
        let resp = match resp {
            Ok(ResponseOrError::Response(resp)) => resp,
            _ => return,
        };
        let token = match &resp.token {
            Some(token) => token,
            None => return,
        };
        if req.info_hash.distance(&target_node) > self.min_distance_to_announce {
            trace!(
                "not announcing, {:?} is too far from {:?}",
                target_node, req.info_hash
            );
            return;
        }
        let (tid, message) = req.dht.create_request(
            Request::Announce {
                info_hash: req.info_hash,
                token: token.clone(),
                port: announce_port,
            },
            addr,
        );

        let _ = req.dht.worker_sender.try_send(WorkerSendRequest {
            permit: req.dht.permit(Some(req.peer_tx.clone())),
            our_tid: Some(tid),
            message,
            addr,
        });
    }
}

struct RecursiveRequestCallbacksFindNodes {}
impl RecursiveRequestCallbacks for RecursiveRequestCallbacksFindNodes {
    fn on_request_start(&self, req: &RecursiveRequest<Self>, target_node: Id20, addr: SocketAddr) {
        let mut rt = req.dht.get_table_for_addr(addr).write();
        match rt.add_node(target_node, addr) {
            InsertResult::WasExisting | InsertResult::ReplacedBad(_) | InsertResult::Added => {
                rt.mark_outgoing_request(&target_node, now());
            }
            InsertResult::Ignored => {}
        }
    }

    fn on_request_end(
        &self,
        req: &RecursiveRequest<Self>,
        target_node: Id20,
        addr: SocketAddr,
        resp: &crate::Result<ResponseOrError>,
    ) {
        let mut table = req.dht.get_table_for_addr(addr).write();
        if resp.is_ok() {
            table.mark_response(&target_node, now());
        } else {
            table.mark_error(&target_node);
        }
    }
}

struct RecursiveRequest<C: RecursiveRequestCallbacks> {
    max_depth: usize,
    useful_nodes_limit: usize,
    info_hash: Id20,
    request: Request,
    dht: Arc<DhtState>,
    useful_nodes: RwLock<Vec<MaybeUsefulNode>>,
    peer_tx: Sender<SocketAddr>,
    node_tx: tokio::sync::mpsc::UnboundedSender<(Option<Id20>, SocketAddr, usize)>,
    callbacks: C,
}

const PEER_BACKLOG: usize = 256;

// UDP announcements are hints. Never retain a blocked producer and its
// entire response when the consumer stops polling either address family.
fn offer_peer(tx: &Sender<SocketAddr>, peer: SocketAddr) -> crate::Result<()> {
    use tokio::sync::mpsc::error::TrySendError;
    match tx.try_send(peer) {
        Ok(()) | Err(TrySendError::Full(_)) => Ok(()),
        Err(TrySendError::Closed(_)) => Err(Error::ReceiverDead),
    }
}

pub struct RequestPeersStream {
    rx: Receiver<SocketAddr>,
    cancel_join_handle_v4: tokio::task::JoinHandle<()>,
    cancel_join_handle_v6: tokio::task::JoinHandle<()>,
}

impl RequestPeersStream {
    fn new(dht: Arc<DhtState>, info_hash: Id20, announce_port: Option<u16>) -> Self {
        let (peer_tx, peer_rx) = channel(PEER_BACKLOG);
        let make = |is_v4: bool, dht: Arc<DhtState>, peer_tx: Sender<SocketAddr>| {
            let (node_tx, node_rx) = unbounded_channel();
            let rp = Arc::new(RecursiveRequest {
                max_depth: 4,
                info_hash,
                useful_nodes_limit: 256,
                request: Request::GetPeers(info_hash),
                dht,
                useful_nodes: RwLock::new(Vec::new()),
                peer_tx,
                node_tx,
                callbacks: RecursiveRequestCallbacksGetPeers {
                    min_distance_to_announce: Id20::from_str(
                        "0000ffffffffffffffffffffffffffffffffffff",
                    )
                    .unwrap(),
                    announce_port,
                },
            });
            rp.request_peers_forever(node_rx, is_v4)
        };

        let v4 = make(true, dht.clone(), peer_tx.clone());
        let v6 = make(false, dht, peer_tx);

        Self {
            rx: peer_rx,
            cancel_join_handle_v4: v4,
            cancel_join_handle_v6: v6,
        }
    }
}

impl Drop for RequestPeersStream {
    fn drop(&mut self) {
        self.cancel_join_handle_v4.abort();
        self.cancel_join_handle_v6.abort();
    }
}

impl Stream for RequestPeersStream {
    type Item = SocketAddr;

    #[inline(never)]
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

impl RecursiveRequest<RecursiveRequestCallbacksFindNodes> {
    async fn find_node_for_routing_table(
        dht: Arc<DhtState>,
        target: Id20,
        addrs: impl Iterator<Item = SocketAddr>,
    ) -> crate::Result<()> {
        let (node_tx, mut node_rx) = unbounded_channel();
        let req = RecursiveRequest {
            max_depth: 4,
            info_hash: target,
            request: Request::FindNode(target),
            dht,
            useful_nodes_limit: 32,
            useful_nodes: RwLock::new(Vec::new()),
            peer_tx: channel(1).0,
            node_tx,
            callbacks: RecursiveRequestCallbacksFindNodes {},
        };

        let request_one = |id, addr, depth| {
            req.request_one(id, addr, depth)
                .map_err(|e| {
                    debug!("error: {e:#}");
                    e
                })
                .instrument(debug_span!(
                    "find_node",
                    target = format!("{target:?}"),
                    addr = addr.to_string()
                ))
        };

        let mut futs = FuturesUnordered::new();

        let mut initial_addrs = 0;
        for addr in addrs {
            futs.push(request_one(None, addr, 0));
            initial_addrs += 1;
        }

        let mut successes = 0;
        let mut errors = 0;

        loop {
            tokio::select! {
                biased;

                r = node_rx.recv() => {
                    let (id, addr, depth) = r.unwrap();
                    futs.push(request_one(id, addr, depth))
                },
                f = futs.next() => {
                    let f = match f {
                        Some(f) => f,
                        None => {
                            // find_node recursion finished.
                            break;
                        }
                    };
                    if f.is_ok() {
                        successes += 1;
                    } else {
                        errors += 1;
                    }
                }
            }
        }
        if successes == 0 {
            return Err(Error::NoSuccessfulLookups { errors });
        }
        debug!(
            "finished, successes = {successes}, errors = {errors}, initial_addrs = {initial_addrs}"
        );
        Ok(())
    }
}

impl RecursiveRequest<RecursiveRequestCallbacksGetPeers> {
    fn request_peers_forever(
        self: &Arc<Self>,
        mut node_rx: tokio::sync::mpsc::UnboundedReceiver<(Option<Id20>, SocketAddr, usize)>,
        is_v4: bool,
    ) -> tokio::task::JoinHandle<()> {
        let this = self.clone();
        spawn_with_cancel(
            debug_span!(parent: None, "get_peers", is_v4, info_hash = format!("{:?}", self.info_hash)),
            "get_peers",
            self.dht.cancellation_token.clone(),
            NetworkGate::run(self.dht.network_gate.clone(), async move {
                let this = &this;
                // Looper adds root nodes to the queue every 60 seconds.
                let looper = {
                    async move {
                        let mut iteration = 0;
                        loop {
                            trace!("iteration {}", iteration);
                            let sleep = match this.get_peers_root(is_v4) {
                                Ok(0) => Duration::from_secs(1),
                                Ok(n) if n < 8 => REQUERY_INTERVAL / 8 * (n as u32),
                                Ok(_) => REQUERY_INTERVAL,
                                Err(e) => {
                                    error!("dht: error in get_peers_root(): {e:#}");
                                    return Err::<(), crate::Error>(e);
                                }
                            };
                            tokio::time::sleep(sleep).await;
                            iteration += 1;
                        }
                    }
                };
                tokio::pin!(looper);

                let mut futs = FuturesUnordered::new();
                loop {
                    tokio::select! {
                        addr = node_rx.recv() => {
                            let (id, addr, depth) = addr.unwrap();
                            futs.push(
                                this.request_one(id, addr, depth)
                                    .map_err(|e| debug!("error: {e:#}"))
                                    .instrument(debug_span!("addr", addr=addr.to_string()))
                            );
                        }
                        Some(_) = futs.next(), if !futs.is_empty() => {}
                        r = &mut looper => {
                            return r
                        }
                    }
                }
            }),
        )
    }

    fn get_peers_root(&self, is_v4: bool) -> crate::Result<usize> {
        let mut count = 0;
        let table = if is_v4 {
            &self.dht.routing_table_v4
        } else {
            &self.dht.routing_table_v6
        };
        for (id, addr) in table
            .read()
            .sorted_by_distance_from(self.info_hash, now())
            .iter()
            .map(|n| (n.id(), n.addr()))
            .take(8)
        {
            count += 1;
            self.node_tx
                .send((Some(id), addr, 0))
                .ok()
                .ok_or(Error::DhtDead)?;
        }

        Ok(count)
    }
}

impl<C: RecursiveRequestCallbacks> RecursiveRequest<C> {
    async fn request_one(
        &self,
        id: Option<Id20>,
        addr: SocketAddr,
        depth: usize,
    ) -> crate::Result<()> {
        if let Some(id) = id {
            self.callbacks.on_request_start(self, id, addr);
        }

        let response = self
            .dht
            .request(
                self.request.clone(),
                addr,
                matches!(self.request, Request::GetPeers(_)).then(|| self.peer_tx.clone()),
            )
            .await
            .inspect(|r| {
                self.mark_node_responded(addr, r);
            });
        if let Some(id) = id {
            self.callbacks.on_request_end(self, id, addr, &response);
        }

        let response = match response {
            Ok(ResponseOrError::Response(r)) => r,
            Ok(ResponseOrError::Error(e)) => {
                debug!("error response: {e:?}");
                return Err(Error::ErrorResponse);
            }
            Err(e) => {
                self.mark_node_error(addr);
                return Err(e);
            }
        };

        if let Some(peers) = response.values {
            for peer in peers {
                offer_peer(&self.peer_tx, peer.0)?;
            }
        }

        let node_it = response
            .nodes
            .iter()
            .flat_map(|n| n.iter().map(|n| n.as_socketaddr()))
            .chain(
                response
                    .nodes6
                    .iter()
                    .flat_map(|n| n.iter().map(|n| n.as_socketaddr())),
            )
            .filter(|node| addr.is_ipv4() == node.addr.is_ipv4());

        let now = now();

        for node in node_it {
            let should_request = self.should_request_node(node.id, node.addr, depth, now);
            trace!(
                "should_request={}, id={:?}, addr={}, depth={}/{}",
                should_request, node.id, node.addr, depth, self.max_depth
            );
            if should_request {
                self.node_tx
                    .send((Some(node.id), node.addr, depth + 1))
                    .ok()
                    .ok_or(Error::ReceiverDead)?;
            }
        }
        Ok(())
    }

    fn mark_node_error(&self, addr: SocketAddr) -> bool {
        self.useful_nodes
            .write()
            .iter_mut()
            .find(|n| n.addr == addr)
            .map(|n| {
                n.errors_in_a_row += 1;
            })
            .is_some()
    }

    fn mark_node_responded(&self, addr: SocketAddr, response: &ResponseOrError) -> bool {
        self.useful_nodes
            .write()
            .iter_mut()
            .find(|n| n.addr == addr)
            .map(|node| {
                node.last_response = Some(now());
                node.errors_in_a_row = 0;
                match response {
                    ResponseOrError::Response(r) => {
                        node.returned_peers =
                            r.values.as_ref().map(|c| !c.is_empty()).unwrap_or(false)
                    }
                    ResponseOrError::Error(_) => {
                        node.returned_peers = false;
                    }
                }
            })
            .is_some()
    }

    fn should_request_node(
        &self,
        node_id: Id20,
        addr: SocketAddr,
        depth: usize,
        now: Instant,
    ) -> bool {
        if depth >= self.max_depth {
            return false;
        }

        let mut closest_nodes = self.useful_nodes.write();

        // If recently requested, ignore
        if let Some(existing) = closest_nodes.iter_mut().find(|n| n.id == node_id) {
            if now - existing.last_request > Duration::from_secs(60) {
                existing.last_request = now;
                return true;
            }
            return false;
        }

        closest_nodes.push(MaybeUsefulNode {
            id: node_id,
            addr,
            last_request: now,
            last_response: None,
            returned_peers: false,
            errors_in_a_row: 0,
        });

        closest_nodes.sort_by_key(|n| {
            let has_returned_peers_desc = Reverse(n.returned_peers);
            let has_responded_desc = Reverse(n.last_response.is_some() as u8);
            let distance = n.id.distance(&self.info_hash);
            let freshest_response = n.last_response.map(|r| now - r).unwrap_or(Duration::MAX);
            (
                has_returned_peers_desc,
                has_responded_desc,
                distance,
                freshest_response,
            )
        });
        if closest_nodes.len() > self.useful_nodes_limit {
            let popped = closest_nodes.pop().unwrap();
            if popped.id == node_id {
                return false;
            }
        }
        true
    }
}

pub struct DhtState {
    id: Id20,
    next_transaction_id: AtomicU64,

    // Created requests: (transaction_id, addr) => Requests.
    // If we get a response, it gets removed from here.
    inflight_by_transaction_id: DashMap<(u16, SocketAddr), OutstandingRequest>,

    routing_table_v4: RwLock<RoutingTable>,
    routing_table_v6: RwLock<RoutingTable>,
    listen_addr: SocketAddr,

    // Sending requests to the worker.
    rate_limiter: RateLimiter,
    // This is to send raw messages
    worker_sender: Sender<WorkerSendRequest>,
    network_gate: Option<Arc<NetworkGate>>,

    cancellation_token: CancellationToken,

    worker: tokio_util::task::TaskTracker,
    pub(crate) peer_store: PeerStore,
}

impl DhtState {
    fn new_internal(
        id: Id20,
        sender: Sender<WorkerSendRequest>,
        routing_table_v4: Option<RoutingTable>,
        routing_table_v6: Option<RoutingTable>,
        listen_addr: SocketAddr,
        peer_store: PeerStore,
        cancellation_token: CancellationToken,
    ) -> Self {
        let routing_table_v4 = routing_table_v4.unwrap_or_else(|| RoutingTable::new(id, None));
        let routing_table_v6 = routing_table_v6.unwrap_or_else(|| RoutingTable::new(id, None));
        Self {
            id,
            worker: Default::default(),
            next_transaction_id: AtomicU64::new(0),
            inflight_by_transaction_id: Default::default(),
            routing_table_v4: RwLock::new(routing_table_v4),
            routing_table_v6: RwLock::new(routing_table_v6),
            worker_sender: sender,
            network_gate: None,
            listen_addr,
            rate_limiter: make_rate_limiter(),
            peer_store,
            cancellation_token,
        }
    }

    fn permit(&self, owner: Option<Sender<SocketAddr>>) -> SendPermit {
        SendPermit {
            request: None,
            deadline: tokio::time::Instant::now() + RESPONSE_TIMEOUT,
            generation: self.network_gate.as_deref().map(NetworkGate::generation),
            owner,
        }
    }

    fn remove_pending(&self, sequence: u64, addr: SocketAddr) -> Option<OutstandingRequest> {
        self.inflight_by_transaction_id
            .remove_if(&(sequence as u16, addr), |_, request| {
                request.sequence == sequence
            })
            .map(|(_, request)| request)
    }

    fn enqueue(&self, request: WorkerSendRequest) -> crate::Result<()> {
        use tokio::sync::mpsc::error::TrySendError;
        self.worker_sender
            .try_send(request)
            .map_err(|error| match error {
                TrySendError::Full(_) => Error::SendQueueFull,
                TrySendError::Closed(_) => Error::DhtDead,
            })
    }

    async fn request(
        &self,
        request: Request,
        addr: SocketAddr,
        owner: Option<Sender<SocketAddr>>,
    ) -> crate::Result<ResponseOrError> {
        self.rate_limiter.acquire_one().await;
        let (tid, message) = self.create_request(request, addr);
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.inflight_by_transaction_id.insert(
            (tid as u16, addr),
            OutstandingRequest {
                sequence: tid,
                done: tx,
            },
        );
        let _pending = PendingRequest {
            dht: self,
            sequence: tid,
            addr,
        };
        trace!("sending {message:?}");
        let cancel = CancellationToken::new();
        let _cancel = cancel.clone().drop_guard();
        let mut permit = self.permit(owner);
        permit.request = Some(cancel);
        let deadline = permit.deadline;
        self.enqueue(WorkerSendRequest {
            permit,
            our_tid: Some(tid),
            message,
            addr,
        })?;
        tokio::time::timeout_at(deadline, rx)
            .await
            .map_err(|_| Error::ResponseTimeout(RESPONSE_TIMEOUT))?
            .map_err(|_| Error::DhtDead)?
    }

    fn create_request(&self, request: Request, addr: SocketAddr) -> (u64, Message<ByteBufOwned>) {
        let transaction_id = self.next_transaction_id.fetch_add(1, Ordering::Relaxed);
        let transaction_id_buf = [(transaction_id >> 8) as u8, (transaction_id & 0xff) as u8];

        let want = if addr.is_ipv6() {
            Some(Want::V6)
        } else {
            Some(Want::V4)
        };

        let message = match request {
            Request::GetPeers(info_hash) => Message {
                transaction_id: ByteBufOwned::from(transaction_id_buf.as_ref()),
                version: None,
                ip: None,
                kind: MessageKind::GetPeersRequest(GetPeersRequest {
                    id: self.id,
                    info_hash,
                    want,
                }),
            },
            Request::FindNode(target) => Message {
                transaction_id: ByteBufOwned::from(transaction_id_buf.as_ref()),
                version: None,
                ip: None,
                kind: MessageKind::FindNodeRequest(FindNodeRequest {
                    id: self.id,
                    target,
                    want,
                }),
            },
            Request::Ping => Message {
                transaction_id: ByteBufOwned::from(transaction_id_buf.as_ref()),
                version: None,
                ip: None,
                kind: MessageKind::PingRequest(PingRequest { id: self.id }),
            },
            Request::Announce {
                info_hash,
                token,
                port,
            } => Message {
                kind: MessageKind::AnnouncePeer(AnnouncePeer {
                    id: self.id,
                    implied_port: 0,
                    info_hash,
                    port,
                    token,
                }),
                transaction_id: ByteBufOwned::from(transaction_id_buf.as_ref()),
                version: None,
                ip: None,
            },
        };
        (transaction_id, message)
    }

    fn generate_compact_nodes_both(
        &self,
        target: Id20,
        want: Want,
    ) -> (
        Option<CompactNodeInfoOwned<SocketAddrV4>>,
        Option<CompactNodeInfoOwned<SocketAddrV6>>,
    ) {
        let now = now();
        match want {
            Want::V4 => (
                Some(self.generate_compact_nodes(target, &self.routing_table_v4.read(), now)),
                None,
            ),
            Want::V6 => (
                None,
                Some(self.generate_compact_nodes(target, &self.routing_table_v6.read(), now)),
            ),
            Want::Both => (
                Some(self.generate_compact_nodes(target, &self.routing_table_v4.read(), now)),
                Some(self.generate_compact_nodes(target, &self.routing_table_v6.read(), now)),
            ),
            Want::None => (None, None),
        }
    }

    fn get_table_for_addr(&self, addr: SocketAddr) -> &RwLock<RoutingTable> {
        if addr.is_ipv4() {
            &self.routing_table_v4
        } else {
            &self.routing_table_v6
        }
    }

    fn generate_compact_nodes<A>(
        &self,
        target: Id20,
        table: &RoutingTable,
        now: Instant,
    ) -> CompactNodeInfo<ByteBufOwned, A>
    where
        A: CompactSerialize + CompactSerializeFixedLen + FromSocketAddr,
        Node<A>: CompactSerialize + CompactSerializeFixedLen,
    {
        let it = table
            .sorted_by_distance_from(target, now)
            .into_iter()
            .filter_map(|r| {
                Some(Node {
                    id: r.id(),
                    addr: A::from_socket_addr(r.addr())?,
                })
            })
            .take(8);
        CompactNodeInfo::new_from_iter(it)
    }

    fn on_received_message(
        self: &Arc<Self>,
        msg: Message<ByteBufOwned>,
        addr: SocketAddr,
    ) -> crate::Result<()> {
        match &msg.kind {
            // If it's a response to a request we made, find the request task, notify it with the response,
            // and let it handle it.
            MessageKind::Error(_) | MessageKind::Response(_) => {
                let tid = msg
                    .get_our_transaction_id()
                    .ok_or(Error::BadTransactionId)?;
                let request = match self
                    .inflight_by_transaction_id
                    .remove(&(tid, addr))
                    .map(|(_, v)| v)
                {
                    Some(req) => req,
                    None => {
                        trace!(?msg, "outstanding request not found");
                        return Err(Error::RequestNotFound);
                    }
                };

                let response_or_error = match msg.kind {
                    MessageKind::Error(e) => ResponseOrError::Error(e),
                    MessageKind::Response(r) => ResponseOrError::Response(r),
                    _ => unreachable!(),
                };
                match request.done.send(Ok(response_or_error)) {
                    Ok(_) => {}
                    Err(e) => {
                        debug!(
                            "received response, but the receiver task is closed: {:?}",
                            e
                        );
                    }
                }
                return Ok(());
            }
            _ => {}
        };

        trace!("received query from {addr}: {msg:?}");

        match &msg.kind {
            // Otherwise, respond to a query.
            MessageKind::PingRequest(req) => {
                let message = Message {
                    transaction_id: msg.transaction_id,
                    version: None,
                    ip: Some(addr),
                    kind: MessageKind::Response(bprotocol::Response {
                        id: self.id,
                        ..Default::default()
                    }),
                };
                self.get_table_for_addr(addr)
                    .write()
                    .mark_last_query(&req.id, now());
                self.enqueue(WorkerSendRequest {
                    permit: self.permit(None),
                    our_tid: None,
                    message,
                    addr,
                })?;
                Ok(())
            }
            MessageKind::AnnouncePeer(ann) => {
                self.get_table_for_addr(addr)
                    .write()
                    .mark_last_query(&ann.id, now());
                let added = self.peer_store.store_peer(ann, addr);
                trace!("{addr}: added_peer={added}, announce={ann:?}");
                let message = Message {
                    transaction_id: msg.transaction_id,
                    version: None,
                    ip: Some(addr),
                    kind: MessageKind::Response(bprotocol::Response {
                        id: self.id,
                        ..Default::default()
                    }),
                };
                self.enqueue(WorkerSendRequest {
                    permit: self.permit(None),
                    our_tid: None,
                    message,
                    addr,
                })?;
                Ok(())
            }
            MessageKind::GetPeersRequest(req) => {
                let want = req
                    .want
                    .unwrap_or(if addr.is_ipv6() { Want::V6 } else { Want::V4 });
                let (nodes, nodes6) = self.generate_compact_nodes_both(req.info_hash, want);
                let compact_peer_info = self.peer_store.get_for_info_hash(req.info_hash, want);
                self.get_table_for_addr(addr)
                    .write()
                    .mark_last_query(&req.id, now());
                let message = Message {
                    transaction_id: msg.transaction_id,
                    version: None,
                    ip: Some(addr),
                    kind: MessageKind::Response(bprotocol::Response {
                        id: self.id,
                        nodes,
                        nodes6,
                        values: Some(compact_peer_info),
                        token: Some(ByteBufOwned::from(
                            &self.peer_store.gen_token_for(req.id, addr)[..],
                        )),
                    }),
                };
                self.enqueue(WorkerSendRequest {
                    permit: self.permit(None),
                    our_tid: None,
                    message,
                    addr,
                })?;
                Ok(())
            }
            MessageKind::FindNodeRequest(req) => {
                let want = req
                    .want
                    .unwrap_or(if addr.is_ipv6() { Want::V6 } else { Want::V4 });
                let (nodes, nodes6) = self.generate_compact_nodes_both(req.target, want);
                self.get_table_for_addr(addr)
                    .write()
                    .mark_last_query(&req.id, now());
                let message = Message {
                    transaction_id: msg.transaction_id,
                    version: None,
                    ip: Some(addr),
                    kind: MessageKind::Response(bprotocol::Response {
                        id: self.id,
                        nodes,
                        nodes6,
                        ..Default::default()
                    }),
                };
                self.enqueue(WorkerSendRequest {
                    permit: self.permit(None),
                    our_tid: None,
                    message,
                    addr,
                })?;
                Ok(())
            }
            _ => unreachable!(),
        }
    }

    pub fn get_stats(&self) -> DhtStats {
        DhtStats {
            id: self.id,
            outstanding_requests: self.inflight_by_transaction_id.len(),
            routing_table_size: self.routing_table_v4.read().len(),
            routing_table_size_v6: self.routing_table_v6.read().len(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Request {
    GetPeers(Id20),
    FindNode(Id20),
    Announce {
        info_hash: Id20,
        token: ByteBufOwned,
        port: u16,
    },
    Ping,
}

enum ResponseOrError {
    Response(Response<ByteBufOwned>),
    Error(ErrorDescription<ByteBufOwned>),
}

impl core::fmt::Debug for ResponseOrError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Response(r) => write!(f, "{r:?}"),
            Self::Error(e) => write!(f, "{e:?}"),
        }
    }
}

struct DhtWorker {
    dht: Arc<DhtState>,
}

// Windows fails recv_from on a UDP socket with these for a single datagram, and the socket keeps
// working afterwards:
// - WSAEMSGSIZE: the datagram was longer than the buffer and got truncated.
// - WSAENETRESET: an earlier send_to got an ICMP time exceeded back.
// - WSAECONNRESET: an earlier send_to got an ICMP port unreachable back.
fn is_datagram_error(e: &std::io::Error) -> bool {
    const WSAEMSGSIZE: i32 = 10040;
    const WSAENETRESET: i32 = 10052;
    const WSAECONNRESET: i32 = 10054;
    cfg!(windows)
        && matches!(
            e.raw_os_error(),
            Some(WSAEMSGSIZE | WSAENETRESET | WSAECONNRESET)
        )
}

fn should_rebind(error: &io::Error) -> bool {
    // Darwin can return EADDRNOTAVAIL on an already-bound UDP socket.
    cfg!(any(target_os = "macos", test)) && error.kind() == io::ErrorKind::AddrNotAvailable
}

impl DhtWorker {
    fn on_send_error(&self, tid: u64, addr: SocketAddr, err: crate::Error) {
        if let Some(OutstandingRequest { done, .. }) = self.dht.remove_pending(tid, addr) {
            let _ = done.send(Err(err)).is_err();
        };
    }

    async fn bootstrap_hostname(&self, hostname: &str) -> crate::Result<()> {
        let addrs = if let Ok(addr) = hostname.parse::<SocketAddr>() {
            vec![addr]
        } else if let Some(gate) = &self.dht.network_gate {
            let (host, port) = hostname
                .rsplit_once(':')
                .and_then(|(h, p)| Some((h.to_owned(), p.parse::<u16>().ok()?)))
                .ok_or_else(|| Error::lookup(hostname, io::ErrorKind::InvalidInput.into()))?;
            let resolver = gate.clone();
            NetworkGate::transport(
                Some(gate),
                async move { resolver.resolve(&host, port).await },
            )
            .await
            .and_then(std::convert::identity)
            .map_err(|e| Error::lookup(hostname, e))?
        } else {
            tokio::net::lookup_host(hostname)
                .await
                .map_err(|e| Error::lookup(hostname, e))?
                .collect()
        };
        let v4 = RecursiveRequest::find_node_for_routing_table(
            self.dht.clone(),
            self.dht.id,
            addrs.iter().copied().filter(|a| a.is_ipv4()),
        )
        .instrument(debug_span!("v4"));

        let v6 = RecursiveRequest::find_node_for_routing_table(
            self.dht.clone(),
            self.dht.id,
            addrs.iter().copied().filter(|a| a.is_ipv6()),
        )
        .instrument(debug_span!("v6"));

        let (v4, v6) = tokio::join!(v4, v6);
        v4.or(v6)
    }

    async fn bootstrap_hostname_with_backoff(&self, addr: &str) -> crate::Result<()> {
        let backoff = ExponentialBuilder::new()
            .with_max_delay(Duration::from_secs(60))
            .with_jitter()
            .with_total_delay(Some(Duration::from_secs(86400)))
            .without_max_times();

        (|| self.bootstrap_hostname(addr))
            .retry(backoff)
            .notify(|error, retry_in| {
                warn!(?retry_in, ?addr, "error in bootstrap: {error:#}");
            })
            .instrument(debug_span!("bootstrap", hostname = addr))
            .await
    }

    async fn bootstrap(&self, bootstrap_addrs: &[String]) -> crate::Result<()> {
        let mut futs = FuturesUnordered::new();

        for addr in bootstrap_addrs.iter() {
            futs.push(self.bootstrap_hostname_with_backoff(addr));
        }
        let mut successes = 0;
        while let Some(resp) = futs.next().await {
            if resp.is_ok() {
                successes += 1
            }
        }
        if successes == 0 {
            return Err(Error::BootstrapFailed);
        }
        Ok(())
    }

    async fn bucket_refresher(&self, is_v4: bool) -> crate::Result<()> {
        let (tx, mut rx) = unbounded_channel();

        let table = if is_v4 {
            &self.dht.routing_table_v4
        } else {
            &self.dht.routing_table_v6
        };

        let mut futs = FuturesUnordered::new();
        let filler = async {
            let mut interval = tokio::time::interval(INACTIVITY_TIMEOUT);
            interval.tick().await;
            let mut iteration = 0;
            loop {
                interval.tick().await;
                let now = now();
                let mut found = 0;

                for bucket in table.read().iter_buckets() {
                    if now - bucket.leaf.last_refreshed < INACTIVITY_TIMEOUT {
                        continue;
                    }
                    found += 1;
                    let random_id = bucket.random_within();
                    tx.send(random_id).unwrap();
                }
                trace!("iteration {}, refreshing {} buckets", iteration, found);
                iteration += 1;
            }
        };

        tokio::pin!(filler);

        loop {
            tokio::select! {
                _ = &mut filler => {},
                random_id = rx.recv() => {
                    let random_id = random_id.unwrap();
                    let addrs = table
                        .read()
                        .sorted_by_distance_from(random_id, now())
                        .iter()
                        .map(|n| n.addr())
                        .take(8).collect::<Vec<_>>();
                    futs.push(
                        RecursiveRequest::find_node_for_routing_table(
                            self.dht.clone(), random_id, addrs.into_iter()
                        ).instrument(debug_span!("refresh_bucket"))
                    );
                },
                _ = futs.next(), if !futs.is_empty() => {},
            }
        }
    }

    async fn pinger(&self, is_v4: bool) -> crate::Result<()> {
        let table = if is_v4 {
            &self.dht.routing_table_v4
        } else {
            &self.dht.routing_table_v6
        };
        let mut futs = FuturesUnordered::new();
        let mut interval = tokio::time::interval(INACTIVITY_TIMEOUT / 4);
        let (tx, mut rx) = unbounded_channel();
        let looper = async {
            let mut iteration = 0;
            loop {
                interval.tick().await;
                let mut found = 0;
                let now = now();
                for node in table.read().iter() {
                    if matches!(
                        node.status(now),
                        NodeStatus::Questionable | NodeStatus::Unknown
                    ) {
                        found += 1;
                        tx.send((node.id(), node.addr())).unwrap();
                    }
                }
                trace!("iteration {}, pinging {} nodes", iteration, found);
                iteration += 1;
            }
        };

        tokio::pin!(looper);

        loop {
            tokio::select! {
                _ = &mut looper => {},
                r = rx.recv() => {
                    let (id, addr) = r.unwrap();
                    futs.push(async move {
                        table.write().mark_outgoing_request(&id, now());
                        match self.dht.request(Request::Ping, addr, None).await {
                            Ok(_) => {
                                table.write().mark_response(&id, now());
                            },
                            Err(e) => {
                                table.write().mark_error(&id);
                                debug!("error: {e:#}");
                            }
                        }
                    }.instrument(debug_span!("ping", addr=addr.to_string())))
                },
                _ = futs.next(), if !futs.is_empty() => {},
            }
        }
    }

    const REBIND_INITIAL_DELAY: Duration = Duration::from_millis(250);

    // Replace only the socket. The running searches and routing tables refer to the same
    // DhtState and must survive a network change.
    async fn framer(
        &self,
        mut socket: UdpSocket,
        bind_opts: BindOpts<'_>,
        mut input_rx: Receiver<WorkerSendRequest>,
        output_tx: Sender<(Message<ByteBufOwned>, SocketAddr)>,
        #[cfg(test)] mut receive_errors: Option<tokio::sync::mpsc::UnboundedReceiver<io::Error>>,
    ) -> crate::Result<()> {
        const WARN_RETRY_DELAY: Duration = Duration::from_secs(2);
        const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
        let mut retry_delay = Self::REBIND_INITIAL_DELAY;
        loop {
            let result = self
                .frame_on_socket(
                    &socket,
                    &mut input_rx,
                    &output_tx,
                    &mut retry_delay,
                    #[cfg(test)]
                    &mut receive_errors,
                )
                .await;
            let receive_error = match result {
                Err(Error::Recv(error)) if should_rebind(&error) => error,
                result => return result,
            };
            debug!(error = %receive_error, "DHT UDP receive failed; rebinding the socket");
            drop(socket);

            let rebind = async {
                loop {
                    tokio::time::sleep(retry_delay).await;
                    // A successful receive resets the backoff, so this logs once
                    // per prolonged interruption.
                    if retry_delay == WARN_RETRY_DELAY {
                        warn!(
                            addr = %self.dht.listen_addr,
                            error = %receive_error,
                            "DHT UDP socket recovery has required multiple retries"
                        );
                    }
                    retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                    match UdpSocket::bind_udp(self.dht.listen_addr, bind_opts) {
                        Ok(socket) => break socket,
                        Err(error) => {
                            debug!(%error, ?retry_delay, "could not rebind DHT UDP socket")
                        }
                    }
                }
            };
            // Keep consuming requests while unbound so the send queue does not grow
            // throughout an outage.
            let reject_sends = async {
                while let Some(request) = input_rx.recv().await {
                    if let Some(tid) = request.our_tid {
                        self.on_send_error(
                            tid,
                            request.addr,
                            Error::Send(io::ErrorKind::AddrNotAvailable.into()),
                        );
                    }
                }
                Err(Error::DhtDead)
            };
            socket = tokio::select! {
                socket = rebind => socket,
                result = reject_sends => return result,
            };
            info!(addr = %self.dht.listen_addr, "DHT UDP socket rebound");
        }
    }

    async fn frame_on_socket(
        &self,
        socket: &UdpSocket,
        input_rx: &mut Receiver<WorkerSendRequest>,
        output_tx: &Sender<(Message<ByteBufOwned>, SocketAddr)>,
        retry_delay: &mut Duration,
        #[cfg(test)] receive_errors: &mut Option<tokio::sync::mpsc::UnboundedReceiver<io::Error>>,
    ) -> crate::Result<()> {
        let writer = async {
            let mut buf = Vec::new();
            while let Some(WorkerSendRequest {
                permit,
                our_tid,
                message,
                addr,
            }) = input_rx.recv().await
            {
                if our_tid.is_none() {
                    trace!("{}: sending {:?}", addr, &message);
                }
                buf.clear();
                bprotocol::serialize_message(
                    &mut buf,
                    message.transaction_id,
                    message.version,
                    message.ip,
                    message.kind,
                )
                .unwrap();
                let sent = permit
                    .send_if_current(self.dht.network_gate.as_deref(), socket.send_to(&buf, addr))
                    .await;
                let Some(sent) = sent else {
                    if let Some(tid) = our_tid {
                        self.on_send_error(tid, addr, Error::ReceiverDead);
                    }
                    continue;
                };
                if let Err(e) = sent {
                    debug!("error sending to {addr}: {e:#}");
                    if let Some(tid) = our_tid {
                        self.on_send_error(tid, addr, Error::Send(e));
                    }
                }
            }
            Err(Error::DhtDead)
        };
        let reader = async {
            let mut buf = vec![0u8; 16384];
            loop {
                let received = socket.recv_from(&mut buf);
                #[cfg(test)]
                let received = async {
                    match receive_errors {
                        Some(errors) => tokio::select! {
                            Some(error) = errors.recv() => Err(error),
                            result = received => result,
                        },
                        None => received.await,
                    }
                };
                let (size, addr) = match received.await {
                    Ok(datagram) => {
                        *retry_delay = Self::REBIND_INITIAL_DELAY;
                        datagram
                    }
                    Err(e) if is_datagram_error(&e) => {
                        debug!("ignoring UDP receive error: {e:#}");
                        continue;
                    }
                    Err(e) => return Err(Error::Recv(e)),
                };
                match bprotocol::deserialize_message::<ByteBufOwned>(&buf[..size]) {
                    Ok(msg) => match output_tx.send((msg, addr)).await {
                        Ok(_) => {}
                        Err(_) => return Err(Error::DhtDead),
                    },
                    Err(e) => debug!("{}: error deserializing incoming message: {}", addr, e),
                }
            }
        };
        let result = tokio::select! {
            err = writer => err,
            err = reader => err,
        };
        result
    }

    async fn start(
        self,
        socket: UdpSocket,
        bind_opts: BindOpts<'_>,
        in_rx: Receiver<WorkerSendRequest>,
        bootstrap_addrs: &[String],
        #[cfg(test)] receive_errors: Option<tokio::sync::mpsc::UnboundedReceiver<io::Error>>,
    ) -> crate::Result<()> {
        let (out_tx, mut out_rx) = channel(1);
        let framer = self
            .framer(
                socket,
                bind_opts,
                in_rx,
                out_tx,
                #[cfg(test)]
                receive_errors,
            )
            .instrument(debug_span!("dht_framer"));

        let bootstrap = self.bootstrap(bootstrap_addrs);
        let mut bootstrap_done = false;

        let response_reader = {
            let this = &self;
            async move {
                while let Some((response, addr)) = out_rx.recv().await {
                    if let Err(e) = this.dht.on_received_message(response, addr) {
                        debug!("error in on_response, addr={:?}: {}", addr, e)
                    }
                }
                Err(Error::DhtDead)
            }
        }
        .instrument(debug_span!("dht_response_reader"));

        let pinger_v4 = self.pinger(true).instrument(debug_span!("pinger_v4"));
        let bucket_refresher_v4 = self
            .bucket_refresher(true)
            .instrument(debug_span!("bucket_refresher_v4"));

        let pinger_v6 = self.pinger(false).instrument(debug_span!("pinger_v6"));
        let bucket_refresher_v6 = self
            .bucket_refresher(false)
            .instrument(debug_span!("bucket_refresher_v6"));

        tokio::pin!(framer);
        tokio::pin!(bootstrap);
        tokio::pin!(response_reader);
        tokio::pin!(pinger_v4);
        tokio::pin!(bucket_refresher_v4);
        tokio::pin!(pinger_v6);
        tokio::pin!(bucket_refresher_v6);

        loop {
            tokio::select! {
                err = &mut framer => {
                    return Error::task_finished(&"framer", err);
                },
                result = &mut bootstrap, if !bootstrap_done => {
                    bootstrap_done = true;
                    result?;
                },
                err = &mut pinger_v4 => {
                    return Error::task_finished(&"pinger_v4", err);
                },
                err = &mut bucket_refresher_v4 => {
                    return Error::task_finished(&"bucket_refresher_v4", err);
                },
                err = &mut pinger_v6 => {
                    return Error::task_finished(&"pinger_v6", err);
                },
                err = &mut bucket_refresher_v6 => {
                    return Error::task_finished(&"bucket_refresher_v6", err);
                },
                err = &mut response_reader => {
                    return Error::task_finished(&"response_reader", err);
                }
            }
        }
    }
}

#[derive(Default)]
pub struct DhtConfig<'a> {
    pub network_gate: Option<Arc<librqbit_core::spawn_utils::NetworkGate>>,
    pub peer_id: Option<Id20>,
    pub bootstrap_addrs: Option<Vec<String>>,
    pub routing_table: Option<RoutingTable>,
    pub routing_table_v6: Option<RoutingTable>,
    pub listen_addr: Option<SocketAddr>,
    pub peer_store: Option<PeerStore>,
    pub cancellation_token: Option<CancellationToken>,
    pub bind_device: Option<&'a BindDevice>,
}

impl DhtState {
    pub async fn new() -> crate::Result<Arc<Self>> {
        Self::with_config(DhtConfig::default()).await
    }
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    #[inline(never)]
    pub fn with_config<'a>(mut config: DhtConfig<'a>) -> BoxFuture<'a, crate::Result<Arc<Self>>> {
        async move {
            let addr = config
                .listen_addr
                .unwrap_or((Ipv6Addr::UNSPECIFIED, 0).into());
            let bind_opts = BindOpts {
                device: config.bind_device,
                ..Default::default()
            };
            let socket =
                UdpSocket::bind_udp(addr, bind_opts).map_err(|e| Error::Bind(Box::new(e)))?;
            let bind_device = config.bind_device.cloned();

            let listen_addr = socket.bind_addr();
            info!("DHT listening on {:?}", listen_addr);

            let peer_id = config
                .peer_id
                .unwrap_or_else(|| generate_azereus_style(*b"rQ", crate_version!()));
            info!("starting up DHT with peer id {:?}", peer_id);
            let bootstrap_addrs = config
                .bootstrap_addrs
                .unwrap_or_else(|| crate::DHT_BOOTSTRAP.iter().map(|v| v.to_string()).collect());

            let token = config.cancellation_token.take().unwrap_or_default();

            let (in_tx, in_rx) = channel(1024);
            let mut state = Self::new_internal(
                peer_id,
                in_tx,
                config.routing_table,
                config.routing_table_v6,
                listen_addr,
                config.peer_store.unwrap_or_else(|| PeerStore::new(peer_id)),
                token,
            );
            state.network_gate = config.network_gate.clone();
            let state = Arc::new(state);

            spawn_with_cancel(
                debug_span!("dht"),
                "dht",
                state.cancellation_token.clone(),
                state
                    .worker
                    .track_future(librqbit_core::spawn_utils::NetworkGate::run(
                        config.network_gate,
                        {
                            let state = state.clone();
                            async move {
                                let worker = DhtWorker { dht: state };
                                let bind_opts = BindOpts {
                                    device: bind_device.as_ref(),
                                    ..Default::default()
                                };
                                worker
                                    .start(
                                        socket,
                                        bind_opts,
                                        in_rx,
                                        &bootstrap_addrs,
                                        #[cfg(test)]
                                        None,
                                    )
                                    .await
                            }
                        },
                    )),
            );
            state.worker.close();
            Ok(state)
        }
        .boxed()
    }

    /// Wait until the worker has released its bound socket.
    pub async fn stop_and_wait(&self) {
        self.cancellation_token.cancel();
        self.worker.wait().await;
    }

    pub fn get_peers(
        self: &Arc<Self>,
        info_hash: Id20,
        announce_port: Option<u16>,
    ) -> RequestPeersStream {
        RequestPeersStream::new(self.clone(), info_hash, announce_port)
    }

    pub fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    pub fn stats(&self) -> DhtStats {
        self.get_stats()
    }

    pub fn with_routing_tables<R, F: FnOnce(&RoutingTable, &RoutingTable) -> R>(&self, f: F) -> R {
        f(&self.routing_table_v4.read(), &self.routing_table_v6.read())
    }

    // pub fn clone_routing_table(&self) -> RoutingTable {
    //     self.routing_table.read().clone()
    // }
}

trait FromSocketAddr: Sized {
    fn from_socket_addr(addr: SocketAddr) -> Option<Self>;
}

impl FromSocketAddr for SocketAddrV4 {
    fn from_socket_addr(addr: SocketAddr) -> Option<Self> {
        match addr {
            SocketAddr::V4(a) => Some(a),
            _ => None,
        }
    }
}

impl FromSocketAddr for SocketAddrV6 {
    fn from_socket_addr(addr: SocketAddr) -> Option<Self> {
        match addr {
            SocketAddr::V6(a) => Some(a),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{Ipv4Addr, SocketAddr},
        time::Duration,
    };

    use bencode::ByteBufOwned;
    use tokio::net::UdpSocket;

    use super::{DhtConfig, DhtState};
    use crate::{
        Dht,
        bprotocol::{self, MessageKind},
    };

    async fn start_dht(bootstrap_addr: SocketAddr) -> Dht {
        DhtState::with_config(DhtConfig {
            listen_addr: Some((Ipv4Addr::LOCALHOST, 0).into()),
            bootstrap_addrs: Some(vec![bootstrap_addr.to_string()]),
            ..Default::default()
        })
        .await
        .unwrap()
    }

    async fn assert_answers_ping(dht: &Dht) {
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        client
            .send_to(
                b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe",
                dht.listen_addr(),
            )
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let len = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match client.recv_from(&mut buf).await {
                    Ok((len, addr)) if addr == dht.listen_addr() => return len,
                    _ => continue,
                }
            }
        })
        .await
        .expect("the DHT stopped answering");
        let response = bprotocol::deserialize_message::<ByteBufOwned>(&buf[..len]).unwrap();
        assert!(matches!(response.kind, MessageKind::Response(_)));
    }

    #[tokio::test]
    async fn test_get_peers_stream_ends_when_dht_stops() {
        use futures::StreamExt;

        // Stays open, so the bootstrap query gets neither an answer nor an ICMP error.
        let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let dht = start_dht(silent.local_addr().unwrap()).await;
        let mut peers = dht.get_peers(crate::Id20::new([7; 20]), None);

        dht.cancellation_token().cancel();
        let next = tokio::time::timeout(Duration::from_secs(5), peers.next())
            .await
            .expect("the stream ends once the DHT stops");
        assert_eq!(next, None);
    }

    #[tokio::test]
    async fn test_active_dht_search_continues_after_socket_rebind() {
        use futures::StreamExt;
        use librqbit_core::{compact_ip::Compact, spawn_utils::tracked};
        use tokio::sync::mpsc::unbounded_channel;
        use tokio_util::{sync::CancellationToken, task::TaskTracker};

        use super::{BindOpts, DhtWorker, io};
        use crate::{
            Id20, bprotocol::Response, peer_store::PeerStore, routing_table::RoutingTable,
        };

        let bind_opts = BindOpts::default();
        let socket =
            super::UdpSocket::bind_udp((Ipv4Addr::LOCALHOST, 0).into(), bind_opts).unwrap();
        let listen_addr = socket.bind_addr();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let remote_addr = remote.local_addr().unwrap();
        let local_id = Id20::new([1; 20]);
        let remote_id = Id20::new([2; 20]);
        let mut routing = RoutingTable::new(local_id, None);
        routing.add_node(remote_id, remote_addr);
        let (send_tx, send_rx) = tokio::sync::mpsc::channel(1024);
        let (receive_error_tx, receive_errors) = unbounded_channel();
        let dht = std::sync::Arc::new(DhtState::new_internal(
            local_id,
            send_tx,
            Some(routing),
            None,
            listen_addr,
            PeerStore::new(local_id),
            CancellationToken::new(),
        ));
        let worker = DhtWorker { dht: dht.clone() };
        let token = dht.cancellation_token().clone();
        let task = tokio::spawn(async move {
            let bootstrap = [remote_addr.to_string()];
            tokio::select! {
                _ = token.cancelled() => Ok(()),
                result = worker.start(socket, bind_opts, send_rx, &bootstrap, Some(receive_errors)) => result,
            }
        });
        let tasks = TaskTracker::new();
        let info_hash = Id20::new([7; 20]);
        let mut peers = tracked(tasks.clone(), async { dht.get_peers(info_hash, None) }).await;

        let next_query = async || {
            let mut buf = [0; 2048];
            loop {
                let (len, source) = remote.recv_from(&mut buf).await.unwrap();
                assert_eq!(source, listen_addr);
                let message = bprotocol::deserialize_message::<ByteBufOwned>(&buf[..len]).unwrap();
                if let MessageKind::GetPeersRequest(query) = message.kind {
                    assert_eq!(query.info_hash, info_hash);
                    break message.transaction_id;
                }
            }
        };
        let transaction_id = tokio::time::timeout(Duration::from_secs(3), next_query())
            .await
            .expect("the active search should send a get_peers query");

        receive_error_tx
            .send(io::ErrorKind::AddrNotAvailable.into())
            .unwrap();
        let port_holder = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match UdpSocket::bind(listen_addr).await {
                    Ok(socket) => break socket,
                    Err(error) if error.kind() == io::ErrorKind::AddrInUse => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("failed to bind the DHT port: {error}"),
                }
            }
        })
        .await
        .expect("the DHT should release its failed socket");

        // Force the initial rebind to fail, then return the port to the DHT.
        tokio::time::sleep(DhtWorker::REBIND_INITIAL_DELAY * 2).await;
        drop(port_holder);

        let discovered_peer = (Ipv4Addr::LOCALHOST, 12345).into();
        let peer_response = |transaction_id, peer| {
            let mut reply = Vec::new();
            bprotocol::serialize_message(
                &mut reply,
                transaction_id,
                None,
                None,
                MessageKind::Response(Response {
                    id: remote_id,
                    values: Some(vec![Compact(peer)]),
                    ..Default::default()
                }),
            )
            .unwrap();
            reply
        };
        let reply = peer_response(transaction_id.clone(), discovered_peer);
        let peer = tokio::time::timeout(Duration::from_secs(3), async {
            let mut retry = tokio::time::interval(Duration::from_millis(25));
            loop {
                tokio::select! {
                    peer = peers.next() => break peer,
                    _ = retry.tick() => {
                        remote.send_to(&reply, listen_addr).await.unwrap();
                    }
                }
            }
        })
        .await
        .expect("the original search should receive a peer after the socket rebinds");
        assert_eq!(peer, Some(discovered_peer));

        // A search with one routing table node requeries at one eighth of the interval.
        let query_timeout = crate::REQUERY_INTERVAL / 8 + Duration::from_secs(3);
        let fresh_transaction_id = tokio::time::timeout(query_timeout, next_query())
            .await
            .expect("the original search should send a fresh query from the rebound socket");
        assert_ne!(fresh_transaction_id, transaction_id);
        let second_peer = (Ipv4Addr::LOCALHOST, 12346).into();
        let reply = peer_response(fresh_transaction_id, second_peer);
        remote.send_to(&reply, listen_addr).await.unwrap();
        let peer = tokio::time::timeout(Duration::from_secs(3), peers.next())
            .await
            .expect("the original search should receive the reply to its fresh query");
        assert_eq!(peer, Some(second_peer));

        dht.cancellation_token().cancel();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(peers);
        tasks.close();
        tokio::time::timeout(Duration::from_secs(3), tasks.wait())
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_rebind_warns_once_until_a_datagram_is_received() {
        use std::{io, sync::Arc};

        use tokio::sync::mpsc::{UnboundedSender, channel, unbounded_channel};
        use tokio_util::sync::CancellationToken;
        use tracing::{Event, Level, Subscriber, instrument::WithSubscriber};
        use tracing_subscriber::{Layer, layer::Context, prelude::*};

        use super::{BindOpts, DhtWorker};
        use crate::{Id20, peer_store::PeerStore};

        struct RecoveryEvents(UnboundedSender<Level>);

        impl<S: Subscriber> Layer<S> for RecoveryEvents {
            fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
                let metadata = event.metadata();
                let dht_target = module_path!().strip_suffix("::tests").unwrap();
                if metadata.target() == dht_target
                    && matches!(*metadata.level(), Level::INFO | Level::WARN)
                {
                    self.0.send(*metadata.level()).unwrap();
                }
            }
        }

        let bind_opts = BindOpts::default();
        let socket =
            super::UdpSocket::bind_udp((Ipv4Addr::LOCALHOST, 0).into(), bind_opts).unwrap();
        let listen_addr = socket.bind_addr();
        let id = Id20::new([1; 20]);
        let (send_tx, send_rx) = tokio::sync::mpsc::channel(1024);
        let (datagram_tx, mut datagrams) = channel(1);
        let (receive_error_tx, receive_errors) = unbounded_channel();
        let (event_tx, mut events) = unbounded_channel();
        let subscriber = tracing_subscriber::registry().with(RecoveryEvents(event_tx));
        let token = CancellationToken::new();
        let dht = Arc::new(DhtState::new_internal(
            id,
            send_tx,
            None,
            None,
            listen_addr,
            PeerStore::new(id),
            token.clone(),
        ));
        let worker = DhtWorker { dht };
        let worker_token = token.clone();
        let task = tokio::spawn(
            async move {
                tokio::select! {
                    _ = worker_token.cancelled() => Ok(()),
                    result = worker.framer(socket, bind_opts, send_rx, datagram_tx, Some(receive_errors)) => result,
                }
            }
            .with_subscriber(subscriber),
        );

        let mut rebind = async || {
            receive_error_tx
                .send(io::ErrorKind::AddrNotAvailable.into())
                .unwrap();
            let mut warnings = 0;
            tokio::time::timeout(Duration::from_secs(35), async {
                loop {
                    match events.recv().await.expect("the framer should keep running") {
                        Level::WARN => warnings += 1,
                        Level::INFO => break warnings,
                        _ => unreachable!(),
                    }
                }
            })
            .await
            .expect("the DHT should rebind and log its new socket")
        };

        assert_eq!(rebind().await, 0, "the first rebind should stay quiet");
        // Each bind succeeds, but the socket receives another error before a datagram.
        // Warn on the fourth attempt, which uses the two-second backoff.
        for (attempt, expected_warnings) in (2..).zip([0, 0, 1, 0, 0, 0]) {
            assert_eq!(rebind().await, expected_warnings, "attempt {attempt}");
        }

        // The real loopback datagram may arrive after the runtime's next poll.
        tokio::time::resume();
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        remote
            .send_to(
                b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe",
                listen_addr,
            )
            .await
            .unwrap();
        let (message, source) = tokio::time::timeout(Duration::from_secs(3), datagrams.recv())
            .await
            .expect("the rebound socket should receive a datagram")
            .unwrap();
        assert!(matches!(message.kind, MessageKind::PingRequest(_)));
        assert_eq!(source, remote.local_addr().unwrap());
        tokio::time::pause();
        let started_at = tokio::time::Instant::now();
        assert_eq!(rebind().await, 0, "a new interruption should stay quiet");
        assert!(
            started_at.elapsed() < Duration::from_secs(1),
            "a successful receive should reset the retry delay"
        );

        // Leave the event receiver alive until the scoped worker has stopped.
        token.cancel();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    // On Windows, an ICMP port unreachable that comes back for an earlier send_to makes the next
    // recv_from on the same UDP socket fail with WSAECONNRESET (os error 10054).
    #[tokio::test]
    async fn test_dht_answers_after_icmp_port_unreachable() {
        // Nothing listens on this port once the socket is dropped.
        let closed = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap();
        let dht = start_dht(closed).await;

        // Let the bootstrap query reach the closed port and the ICMP error come back.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_answers_ping(&dht).await;
    }

    // On Windows, a datagram longer than the receive buffer makes recv_from fail with
    // WSAEMSGSIZE (os error 10040).
    #[tokio::test]
    async fn test_dht_answers_after_oversized_datagram() {
        // Stays open, so the bootstrap query gets neither an answer nor an ICMP error.
        let silent = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let dht = start_dht(silent.local_addr().unwrap()).await;

        // Some platforms refuse to send a datagram this large, which is fine.
        let _ = silent.send_to(&[0u8; 20_000], dht.listen_addr()).await;
        assert_answers_ping(&dht).await;
    }
}

#[test]
fn queued_datagrams_require_the_same_policy_and_live_search() {
    let gate = NetworkGate::default();
    assert!(gate.open(gate.close()));
    let (owner, stream) = channel(1);
    let permit = SendPermit {
        request: None,
        deadline: tokio::time::Instant::now() + RESPONSE_TIMEOUT,
        generation: Some(gate.generation()),
        owner: Some(owner),
    };
    assert!(permit.valid(Some(&gate)));
    let next = gate.close();
    assert!(!permit.valid(Some(&gate)));
    assert!(gate.open(next));
    assert!(!permit.valid(Some(&gate)));
    let current = SendPermit {
        generation: Some(gate.generation()),
        ..permit
    };
    assert!(current.valid(Some(&gate)));
    drop(stream);
    assert!(!current.valid(Some(&gate)));
}

#[cfg(test)]
mod send_tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::time::timeout;
    use tokio_util::task::TaskTracker;
    const LIMIT: Duration = Duration::from_secs(3);

    fn state(
        local: SocketAddr,
        remote: SocketAddr,
    ) -> (Arc<DhtState>, Receiver<WorkerSendRequest>) {
        let (tx, rx) = channel(1);
        let id = Id20::new([1; 20]);
        let mut routing = RoutingTable::new(id, None);
        routing.add_node(Id20::new([2; 20]), remote);
        let dht = DhtState::new_internal(
            id,
            tx,
            Some(routing),
            None,
            local,
            PeerStore::new(id),
            CancellationToken::new(),
        );
        (Arc::new(dht), rx)
    }

    #[tokio::test]
    async fn dropping_a_search_after_send_releases_unanswered_requests() {
        let socket =
            UdpSocket::bind_udp((Ipv4Addr::LOCALHOST, 0).into(), BindOpts::default()).unwrap();
        let remote = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (dht, rx) = state(socket.bind_addr(), remote.local_addr().unwrap());
        let worker = DhtWorker { dht: dht.clone() };
        let (tx, _out) = channel(1);
        let framer = tokio::spawn(async move {
            tokio::select! {
                _ = worker.dht.cancellation_token.cancelled() => (),
                result = worker.framer(socket, BindOpts::default(), rx, tx, None) => panic!("framer stopped: {result:?}"),
            }
        });
        let tasks = TaskTracker::new();
        let peers = librqbit_core::spawn_utils::tracked(tasks.clone(), async {
            dht.get_peers(Id20::new([7; 20]), None)
        })
        .await;
        let mut buf = [0; 2048];
        let (size, _) = timeout(LIMIT, remote.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let packet = bprotocol::deserialize_message::<ByteBufOwned>(&buf[..size]).unwrap();
        assert!(matches!(packet.kind, MessageKind::GetPeersRequest(_)));
        assert_eq!(dht.stats().outstanding_requests, 1);
        drop(peers);
        tasks.close();
        timeout(LIMIT, tasks.wait()).await.unwrap();
        let remaining = dht.stats().outstanding_requests;
        dht.cancellation_token.cancel();
        timeout(LIMIT, framer).await.unwrap().unwrap();
        assert_eq!(remaining, 0);
    }

    #[tokio::test]
    async fn a_full_queue_rejects_only_excess_work_and_recovers() {
        let remote = (Ipv4Addr::LOCALHOST, 12345).into();
        let (dht, mut rx) = state((Ipv4Addr::LOCALHOST, 0).into(), remote);
        let mut first = Box::pin(dht.request(Request::Ping, remote, None));
        assert!(futures::poll!(&mut first).is_pending());
        for _ in 0..8 {
            assert!(matches!(
                dht.request(Request::Ping, remote, None).await,
                Err(Error::SendQueueFull)
            ));
            assert_eq!(dht.stats().outstanding_requests, 1);
        }
        let sent = rx.recv().await.unwrap();
        drop(first);
        assert_eq!(dht.stats().outstanding_requests, 0);
        // Reuse a wire ID while a delayed error for its previous owner arrives.
        let old = sent.our_tid.unwrap();
        dht.next_transaction_id
            .store(old + 65536, Ordering::Relaxed);
        let mut next = Box::pin(dht.request(Request::Ping, remote, None));
        assert!(futures::poll!(&mut next).is_pending());
        let current = rx.recv().await.unwrap();
        let worker = DhtWorker { dht: dht.clone() };
        worker.on_send_error(old, remote, Error::ReceiverDead);
        assert_eq!(dht.stats().outstanding_requests, 1);
        worker.on_send_error(current.our_tid.unwrap(), remote, Error::ReceiverDead);
        assert!(matches!(next.await, Err(Error::ReceiverDead)));
        assert_eq!(dht.stats().outstanding_requests, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_and_canceled_requests_release_a_backpressured_writer() {
        let remote = (Ipv4Addr::LOCALHOST, 12345).into();
        let (dht, mut rx) = state((Ipv4Addr::LOCALHOST, 0).into(), remote);
        for expire in [true, false] {
            let mut request = Box::pin(dht.request(Request::Ping, remote, None));
            assert!(futures::poll!(&mut request).is_pending());
            let queued = rx.recv().await.unwrap();
            let (ready, blocked) = tokio::sync::oneshot::channel::<()>();
            let send = queued.permit.send_if_current(None, blocked);
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            if expire {
                tokio::time::advance(RESPONSE_TIMEOUT).await;
                assert!(matches!(request.await, Err(Error::ResponseTimeout(_))));
            } else {
                drop(request);
            }
            assert_eq!(dht.stats().outstanding_requests, 0);
            assert!(matches!(futures::poll!(&mut send), Poll::Ready(None)));
            drop(ready);
            assert!(
                queued
                    .permit
                    .send_if_current(None, async { true })
                    .await
                    .is_none()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn search_drop_wakes_stalled_announce_without_socket_readiness() {
        let remote = (Ipv4Addr::LOCALHOST, 12345).into();
        let (dht, _rx) = state((Ipv4Addr::LOCALHOST, 0).into(), remote);
        let (owner, stream) = channel(1);
        let permit = dht.permit(Some(owner));
        let (started, blocked) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn(async move {
            permit
                .send_if_current(None, async move {
                    started.send(()).unwrap();
                    std::future::pending::<()>().await
                })
                .await
        });
        blocked.await.unwrap();
        drop(stream);
        // Only the search sender can wake the writer before its deadline.
        assert_eq!(timeout(LIMIT, writer).await.unwrap().unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_replies_and_announces_expire_from_enqueue_time() {
        let remote = (Ipv4Addr::LOCALHOST, 12345).into();
        let (dht, _rx) = state((Ipv4Addr::LOCALHOST, 0).into(), remote);
        let (owner, _stream) = channel(1);
        for search in [None, Some(owner)] {
            let permit = dht.permit(search);
            let send = permit.send_if_current(None, std::future::pending::<()>());
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            tokio::time::advance(RESPONSE_TIMEOUT).await;
            assert!(matches!(futures::poll!(&mut send), Poll::Ready(None)));
            assert!(permit.send_if_current(None, async { true }).await.is_none());
        }
    }

    #[tokio::test]
    async fn backpressured_send_rechecks_policy_and_owner_before_writing() {
        for change in ["revoke", "close", "unchanged"] {
            let gate = NetworkGate::default();
            assert!(gate.open(gate.close()));
            let (owner, stream) = channel(1);
            let permit = SendPermit {
                request: None,
                deadline: tokio::time::Instant::now() + RESPONSE_TIMEOUT,
                generation: Some(gate.generation()),
                owner: Some(owner),
            };
            let (ready, pending) = tokio::sync::oneshot::channel();
            let socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let remote = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let destination = remote.local_addr().unwrap();
            {
                let send = permit.send_if_current(Some(&gate), async {
                    pending.await.unwrap();
                    socket.send_to(b"query", destination).await.unwrap();
                });
                tokio::pin!(send);
                assert!(futures::poll!(&mut send).is_pending());
                match change {
                    "revoke" => drop(stream),
                    "close" => assert!(gate.open(gate.close())),
                    _ => (),
                }
                ready.send(()).unwrap();
                assert_eq!(send.await.is_some(), change == "unchanged");
            }
            // A marker on the same socket makes a skipped send observable
            // without waiting for a negative receive timeout.
            socket.send_to(b"end", destination).await.unwrap();
            let mut buf = [0; 16];
            let (size, _) = timeout(LIMIT, remote.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            let expected: &[u8] = if change == "unchanged" {
                b"query"
            } else {
                b"end"
            };
            assert_eq!(&buf[..size], expected);
        }
    }
}

#[tokio::test]
async fn stalled_peer_stream_bounds_both_producers_and_resumes_after_drain() {
    let (tx, mut rx) = channel(PEER_BACKLOG);
    let produce = |addr: SocketAddr| {
        let producer = tx.clone();
        tokio::spawn(async move {
            for _ in 0..PEER_BACKLOG * 4 {
                offer_peer(&producer, addr).unwrap();
                tokio::task::yield_now().await;
            }
        })
    };
    let v4 = produce("127.0.0.1:1".parse().unwrap());
    let v6 = produce("[::1]:1".parse().unwrap());
    v4.await.unwrap();
    v6.await.unwrap();
    assert_eq!(rx.len(), PEER_BACKLOG);
    while rx.try_recv().is_ok() {}
    let next = "127.0.0.1:2".parse().unwrap();
    offer_peer(&tx, next).unwrap();
    assert_eq!(rx.try_recv().unwrap(), next);
    drop(rx);
    assert!(matches!(offer_peer(&tx, next), Err(Error::ReceiverDead)));
}
