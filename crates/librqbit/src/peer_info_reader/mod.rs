use std::{net::SocketAddr, sync::Arc, time::Duration};

use buffers::ByteBuf;
use bytes::Bytes;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, last_element_size},
};
use parking_lot::{Mutex, RwLock};
use peer_binary_protocol::{
    Handshake, Message,
    extended::{
        ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
    },
};
use sha1w::{ISha1, Sha1};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc::UnboundedSender};
use tracing::trace;

use crate::{
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    spawn_utils::BlockingSpawner,
    stream_connect::{ConnectionKind, StreamConnector},
};

#[derive(Clone)]
pub(crate) struct PeerInfoBudget {
    limit: usize,
    available: Arc<Semaphore>,
}

impl PeerInfoBudget {
    pub fn new(limit: usize) -> Self {
        let limit = limit.min(Semaphore::MAX_PERMITS);
        Self {
            limit,
            available: Arc::new(Semaphore::new(limit)),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PeerInfo {
    pub bytes: Bytes,
    // Retain the charge through oneshot delivery and the winning decode.
    pub _permit: Option<OwnedSemaphorePermit>,
}

pub(crate) async fn read_metainfo_from_peer(
    addr: SocketAddr,
    peer_id: Id20,
    info_hash: Id20,
    peer_connection_options: Option<PeerConnectionOptions>,
    buffers: Option<PeerInfoBudget>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> anyhow::Result<PeerInfo> {
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let (writer_tx, writer_rx) = tokio::sync::mpsc::unbounded_channel::<WriterRequest>();
    let progress = Arc::new(Progress::default());
    let stall = peer_connection_options
        .and_then(|options| options.request_stall_timeout)
        .unwrap_or(Duration::from_secs(30));
    let handler = Handler {
        progress: progress.clone(),
        addr,
        info_hash,
        writer_tx,
        result_tx: Mutex::new(Some(result_tx)),
        locked: RwLock::new(None),
        buffers,
        client_name_and_version,
    };
    let connection = PeerConnection::new(
        addr,
        info_hash,
        peer_id,
        handler,
        peer_connection_options,
        BlockingSpawner::new(1),
        connector,
    );

    let result_reader = result_rx;
    let (_, brx) = tokio::sync::broadcast::channel(1);
    let connection_runner = async move { connection.manage_peer_outgoing(writer_rx, brx).await };

    tokio::select! {
        result = result_reader => Ok(result?),
        () = stalled(&progress, stall) => anyhow::bail!("metadata transfer stalled"),
        whatever = connection_runner => match whatever {
            Ok(_) => anyhow::bail!("connection runner completed first"),
            Err(e) => Err(e.into())
        }
    }
}

#[derive(Default)]
struct Progress {
    handshake: Notify,
    transfer: Notify,
}

// Keepalives cannot extend either deadline. Waiting in the session's
// fair memory queue is local backpressure, not a stalled peer.
async fn stalled(progress: &Progress, limit: Duration) {
    if tokio::time::timeout(limit, progress.handshake.notified())
        .await
        .is_err()
    {
        return;
    }
    progress.transfer.notified().await;
    while tokio::time::timeout(limit, progress.transfer.notified())
        .await
        .is_ok()
    {}
}

#[derive(Default)]
struct HandlerLocked {
    metadata_size: u32,
    total_pieces: usize,
    buffer: Vec<u8>,
    permit: Option<OwnedSemaphorePermit>,
    received_pieces: Vec<bool>,
}

impl HandlerLocked {
    async fn new(metadata_size: u32, buffers: Option<&PeerInfoBudget>) -> anyhow::Result<Self> {
        if metadata_size == 0 || metadata_size > 32 * 1024 * 1024 {
            anyhow::bail!("invalid metadata size {}", metadata_size);
        }
        // Keep the peer connected while a different lookup owns the budget.
        // Dropping the connection future cancels its place in the queue.
        let permit = if let Some(pool) = buffers {
            anyhow::ensure!(
                metadata_size as usize <= pool.limit,
                "metadata exceeds session budget"
            );
            Some(
                pool.available
                    .clone()
                    .acquire_many_owned(metadata_size)
                    .await?,
            )
        } else {
            None
        };
        let buffer = vec![0u8; metadata_size as usize];
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;
        let received_pieces = vec![false; total_pieces];
        Ok(Self {
            metadata_size,
            received_pieces,
            buffer,
            permit,
            total_pieces,
        })
    }
    fn finish(self) -> PeerInfo {
        PeerInfo {
            bytes: self.buffer.into(),
            _permit: self.permit,
        }
    }

    fn piece_size(&self, index: u32) -> usize {
        if index as usize == self.total_pieces - 1 {
            last_element_size(self.metadata_size as u64, CHUNK_SIZE as u64)
                .try_into()
                .unwrap()
        } else {
            CHUNK_SIZE as usize
        }
    }
    fn record_piece(
        &mut self,
        d: &UtMetadataData<ByteBuf>,
        info_hash: &Id20,
    ) -> anyhow::Result<bool> {
        let piece = d.piece();
        if piece as usize >= self.total_pieces {
            anyhow::bail!("wrong index");
        }
        let offset = (piece * CHUNK_SIZE) as usize;
        let size = self.piece_size(piece);
        if d.len() != size {
            anyhow::bail!(
                "expected length of piece {} to be {}, but got {}",
                piece,
                size,
                d.len()
            );
        }
        if self.received_pieces[piece as usize] {
            anyhow::bail!("already received piece {}", piece);
        }
        d.copy_to_slice(&mut self.buffer[offset..offset + d.len()]);
        self.received_pieces[piece as usize] = true;

        if self.received_pieces.iter().all(|p| *p) {
            // check metadata
            let mut hash = Sha1::new();
            hash.update(&self.buffer);
            if hash.finish() != info_hash.0 {
                anyhow::bail!("info checksum invalid");
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

struct Handler {
    progress: Arc<Progress>,
    addr: SocketAddr,
    info_hash: Id20,
    writer_tx: UnboundedSender<WriterRequest>,
    result_tx: Mutex<Option<tokio::sync::oneshot::Sender<PeerInfo>>>,
    locked: RwLock<Option<HandlerLocked>>,
    buffers: Option<PeerInfoBudget>,
    client_name_and_version: String,
}

impl PeerConnectionHandler for Handler {
    fn should_send_bitfield(&self) -> bool {
        false
    }

    fn serialize_bitfield_message_to_buf(&self, _buf: &mut [u8]) -> anyhow::Result<usize> {
        Ok(0)
    }

    fn on_handshake(&self, handshake: Handshake, _kind: ConnectionKind) -> anyhow::Result<()> {
        if !handshake.supports_extended() {
            anyhow::bail!(
                "this peer does not support extended handshaking, which is a prerequisite to download metadata"
            )
        }
        Ok(())
    }

    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
        trace!("{}: received message: {:?}", self.addr, msg);

        if let Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(utdata))) = msg {
            let piece_ready = self
                .locked
                .write()
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("unsolicited metadata"))?
                .record_piece(&utdata, &self.info_hash)?;
            self.progress.transfer.notify_one();
            if piece_ready {
                let buf = self.locked.write().take().unwrap().finish();
                self.result_tx
                    .lock()
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("oneshot is consumed"))?
                    .send(buf)
                    .map_err(|_| anyhow::anyhow!("torrent info received, but consumer closed"))?;
            }
        }
        Ok(())
    }

    fn on_uploaded_bytes(&self, _bytes: u32) {}

    fn read_chunk(&self, _chunk: &ChunkInfo, _buf: &mut [u8]) -> anyhow::Result<()> {
        anyhow::bail!("the peer is not supposed to be requesting chunks")
    }

    async fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf<'_>>,
    ) -> anyhow::Result<()> {
        // An update cannot replace a live request or wait on its own permit.
        if self.locked.read().is_some() {
            return Ok(());
        }
        let metadata_size = match extended_handshake.metadata_size {
            Some(metadata_size) => metadata_size,
            None => anyhow::bail!("peer does not have metadata_size"),
        };

        if extended_handshake.m.ut_metadata.is_none() {
            anyhow::bail!("peer does not support ut_metadata");
        }

        self.writer_tx
            .send(WriterRequest::Message(Message::Unchoke))?;
        self.writer_tx
            .send(WriterRequest::Message(Message::Interested))?;

        self.progress.handshake.notify_one();
        let inner = HandlerLocked::new(metadata_size, self.buffers.as_ref()).await?;
        let total_pieces = inner.total_pieces;

        self.locked.write().replace(inner);
        self.progress.transfer.notify_one();

        for i in 0..total_pieces {
            self.writer_tx
                .send(WriterRequest::Message(Message::Extended(
                    ExtendedMessage::UtMetadata(UtMetadata::Request(i.try_into()?)),
                )))?;
        }
        Ok(())
    }

    fn should_transmit_have(&self, _id: librqbit_core::lengths::ValidPieceIndex) -> bool {
        false
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

#[tokio::test]
async fn metadata_reservations_span_peers_and_release_on_delivery_or_cancel() {
    let pool = PeerInfoBudget::new(100);
    let other_lookup = pool.clone();
    assert!(HandlerLocked::new(0, Some(&pool)).await.is_err());
    assert!(HandlerLocked::new(101, Some(&pool)).await.is_err());
    let first = HandlerLocked::new(70, Some(&pool)).await.unwrap();
    let other = HandlerLocked::new(30, Some(&pool)).await.unwrap();
    {
        let cancelled = HandlerLocked::new(100, Some(&other_lookup));
        tokio::select! {
            biased;
            _ = cancelled => panic!("admitted over budget"),
            _ = std::future::ready(()) => {}
        }
    }
    let mut second = std::pin::pin!(HandlerLocked::new(31, Some(&other_lookup)));
    drop(other);
    let delivered = first.finish();
    tokio::select! {
        biased;
        _ = &mut second => panic!("released before decode"),
        _ = std::future::ready(()) => {}
    }
    drop(delivered);
    let resumed = tokio::time::timeout(std::time::Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pool.available.available_permits(), 69);
    drop(resumed);
    assert_eq!(pool.available.available_permits(), 100);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_peer_releases_the_waiting_magnet_without_reconnecting() {
    let pool = PeerInfoBudget::new(100);
    let peer = |id| {
        let (writer_tx, requests) = tokio::sync::mpsc::unbounded_channel();
        (
            Handler {
                progress: Arc::new(Progress::default()),
                addr: "127.0.0.1:1".parse().unwrap(),
                info_hash: Id20::new([id; 20]),
                writer_tx,
                result_tx: Mutex::new(None),
                locked: RwLock::new(None),
                buffers: Some(pool.clone()),
                client_name_and_version: String::new(),
            },
            requests,
        )
    };
    let (silent, _silent_requests) = peer(3);
    let deadline = stalled(&silent.progress, Duration::from_secs(2));
    tokio::select! {
        _ = deadline => {}
        _ = async {
            for _ in 0..3 {
                silent.on_received_message(Message::KeepAlive).await.unwrap();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        } => panic!("keepalives cannot replace an extended handshake"),
    }
    let (first, _requests) = peer(1);
    let (second, mut requests) = peer(2);
    let mut handshake = ExtendedHandshake::new();
    handshake.metadata_size = Some(100);
    first.on_extended_handshake(&handshake).await.unwrap();
    let mut waiting = std::pin::pin!(second.on_extended_handshake(&handshake));
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("second connection must wait"),
        _ = std::future::ready(()) => {}
    }
    {
        let mut timeout = std::pin::pin!(stalled(&first.progress, Duration::from_secs(2)));
        tokio::select! {
            biased;
            _ = &mut timeout => panic!("new transfer stalled immediately"),
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        first.on_received_message(Message::KeepAlive).await.unwrap();
        first.on_extended_handshake(&handshake).await.unwrap();
        tokio::time::timeout(Duration::from_millis(1500), timeout)
            .await
            .unwrap();
    }
    tokio::select! {
        _ = stalled(&second.progress, Duration::from_secs(1)) => panic!("capacity wait timed out"),
        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
    }
    drop(first);
    tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(requests.len(), 3);
    requests.close();
}
