// SPDX-FileCopyrightText: 2026 TorrPlay
//
// SPDX-License-Identifier: Apache-2.0

use std::{net::Ipv4Addr, sync::Arc, time::Duration};

use anyhow::Context;
use librqbit_core::lengths::{Lengths, ValidPieceIndex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, PieceSelector, Session, SessionOptions,
    create_torrent, spawn_utils::BlockingSpawner,
};

const BLOCK_BYTES: u32 = 16 * 1024;
const UNCHOKE: u8 = 1;
const HAVE: u8 = 4;
const BITFIELD: u8 = 5;
const REQUEST: u8 = 6;
const PIECE: u8 = 7;

struct FirstPiece {
    piece: ValidPieceIndex,
    share: bool,
    checked: Notify,
}

impl PieceSelector for FirstPiece {
    fn priority_pieces(&self, f: &mut dyn FnMut(ValidPieceIndex) -> bool) {
        f(self.piece);
    }

    fn download_other_pieces(&self) -> bool {
        // Selection registers its wakeups before invoking the selector.
        self.checked.notify_one();
        false
    }

    fn shared_pieces(&self, f: &mut dyn FnMut(ValidPieceIndex, u8) -> bool) {
        if self.share {
            f(self.piece, 0);
        }
    }
}

async fn send(peer: &mut TcpStream, id: u8, payload: &[u8]) -> anyhow::Result<()> {
    peer.write_u32(u32::try_from(payload.len() + 1)?).await?;
    peer.write_u8(id).await?;
    peer.write_all(payload).await?;
    Ok(())
}

async fn accept_peer(listener: &TcpListener, bitfield: u8, id: u8) -> anyhow::Result<TcpStream> {
    let (mut peer, _) = listener.accept().await?;
    peer.set_nodelay(true)?;
    let mut handshake = [0; 68];
    peer.read_exact(&mut handshake).await?;
    handshake[20..28].fill(0);
    handshake[48..].copy_from_slice(b"-RQBIT-test-have-001");
    handshake[67] = id;
    peer.write_all(&handshake).await?;
    send(&mut peer, BITFIELD, &[bitfield]).await?;
    send(&mut peer, UNCHOKE, &[]).await?;
    Ok(peer)
}

async fn read_request(peer: &mut TcpStream) -> anyhow::Result<[u8; 12]> {
    loop {
        let size = peer.read_u32().await?;
        anyhow::ensure!(size <= 1024, "unexpected test peer message length");
        let mut message = vec![0; size as usize];
        peer.read_exact(&mut message).await?;
        if let [REQUEST, request @ ..] = message.as_slice() {
            return request
                .try_into()
                .context("the block request has three fields");
        }
    }
}

async fn send_block(peer: &mut TcpStream, request: &[u8; 12]) -> anyhow::Result<()> {
    let mut block = vec![0; 8 + BLOCK_BYTES as usize];
    block[..8].copy_from_slice(&request[..8]);
    send(peer, PIECE, &block).await
}

async fn start_client(dir: &tempfile::TempDir) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await
}

async fn wait_for_idle(selector: &FirstPiece) {
    // Wait for the first selection and drain any trailing request-slot
    // notifications from the handshake or the last block.
    selector.checked.notified().await;
    while timeout(Duration::from_millis(100), selector.checked.notified())
        .await
        .is_ok()
    {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_peer_rechecks_selection_when_it_gains_a_wanted_piece() -> anyhow::Result<()> {
    let files = tempfile::tempdir()?;
    for name in ["first.bin", "second.bin"] {
        tokio::fs::write(files.path().join(name), vec![0; BLOCK_BYTES as usize]).await?;
    }
    let bytes = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(BLOCK_BYTES),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let client_dir = tempfile::tempdir()?;
    let client = start_client(&client_dir).await?;
    let selector = Arc::new(FirstPiece {
        piece: Lengths::new(u64::from(BLOCK_BYTES) * 2, BLOCK_BYTES)?
            .validate_piece_index(0)
            .context("the first piece exists")?,
        share: false,
        checked: Notify::new(),
    });
    let exchange = async {
        client
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![listener.local_addr()?]),
                    only_files: Some(vec![0]),
                    piece_selector: Some(selector.clone()),
                    ..Default::default()
                }),
            )
            .await?;
        let mut peer = accept_peer(&listener, 0, b'1').await?;
        wait_for_idle(&selector).await;
        let quiet = Duration::from_millis(100);
        for index in [1_u32, 1, 7] {
            send(&mut peer, HAVE, &index.to_be_bytes()).await?;
        }
        assert!(
            timeout(quiet, selector.checked.notified()).await.is_err(),
            "irrelevant, duplicate, and out-of-range HAVEs left the picker idle"
        );

        send(&mut peer, HAVE, &0_u32.to_be_bytes()).await?;
        let request = timeout(Duration::from_secs(2), read_request(&mut peer))
            .await
            .context("request for the new piece waited for the idle timer")??;
        assert_eq!(&request[..4], &0_u32.to_be_bytes());
        Ok::<_, anyhow::Error>(())
    };
    let result = timeout(Duration::from_secs(10), exchange).await;
    client.stop().await;
    result.context("the peer exchange timed out")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_peer_can_finish_a_shared_piece_after_have() -> anyhow::Result<()> {
    let files = tempfile::tempdir()?;
    let piece_bytes = BLOCK_BYTES * 2;
    let path = files.path().join("shared.bin");
    tokio::fs::write(&path, vec![0; piece_bytes as usize]).await?;
    let bytes = create_torrent(
        &path,
        CreateTorrentOptions {
            piece_length: Some(piece_bytes),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;
    let owner_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let helper_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let client_dir = tempfile::tempdir()?;
    let client = start_client(&client_dir).await?;
    let selector = Arc::new(FirstPiece {
        piece: Lengths::new(u64::from(piece_bytes), piece_bytes)?.last_piece_id(),
        share: true,
        checked: Notify::new(),
    });
    let exchange = async {
        let torrent = client
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![
                        owner_listener.local_addr()?,
                        helper_listener.local_addr()?,
                    ]),
                    piece_selector: Some(selector.clone()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("the shared torrent exists")?;
        let mut owner = accept_peer(&owner_listener, 0x80, b'1').await?;
        let first = read_request(&mut owner).await?;
        let last = read_request(&mut owner).await?;
        assert_eq!(&first[4..8], &0_u32.to_be_bytes());
        assert_eq!(&last[4..8], &BLOCK_BYTES.to_be_bytes());
        send_block(&mut owner, &first).await?;
        while torrent.received_piece_bytes(&[0])? != [u64::from(BLOCK_BYTES)] {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wait_for_idle(&selector).await;

        let mut helper = accept_peer(&helper_listener, 0, b'2').await?;
        wait_for_idle(&selector).await;
        send(&mut helper, HAVE, &0_u32.to_be_bytes()).await?;
        let request = timeout(Duration::from_secs(2), read_request(&mut helper))
            .await
            .context("request for the outstanding shared block waited for the idle timer")??;
        assert_eq!(request, last, "the helper requests the withheld block");
        send_block(&mut helper, &request).await?;
        torrent.wait_until_completed().await?;
        assert_eq!(torrent.have_pieces()?, [0x80]);
        Ok::<_, anyhow::Error>(())
    };
    let result = timeout(Duration::from_secs(10), exchange).await;
    client.stop().await;
    result.context("the peer exchange timed out")?
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompletionCheckpoint {
    HashRead,
    Publish,
    FailPublish,
}

struct CompletionGate {
    checkpoint: CompletionCheckpoint,
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[derive(Clone)]
struct CheckpointStorageFactory(Arc<parking_lot::Mutex<Option<CompletionGate>>>);

struct CheckpointStorage {
    files: Box<dyn crate::storage::TorrentStorage>,
    factory: CheckpointStorageFactory,
}

impl CheckpointStorage {
    fn checkpoint(&self, accepts: impl FnOnce(CompletionCheckpoint) -> bool) -> anyhow::Result<()> {
        let gate = {
            let mut armed = self.factory.0.lock();
            if armed.as_ref().is_some_and(|gate| accepts(gate.checkpoint)) {
                armed.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            gate.release.recv_timeout(Duration::from_secs(5))?;
            anyhow::ensure!(
                gate.checkpoint != CompletionCheckpoint::FailPublish,
                "injected piece publication failure"
            );
        }
        Ok(())
    }
}

impl crate::storage::StorageFactory for CheckpointStorageFactory {
    type Storage = CheckpointStorage;

    fn create(
        &self,
        shared: &crate::ManagedTorrentShared,
        metadata: &crate::TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        use crate::storage::filesystem::FilesystemStorageFactory;
        Ok(CheckpointStorage {
            files: Box::new(FilesystemStorageFactory::default().create(shared, metadata)?),
            factory: self.clone(),
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        use crate::storage::StorageFactoryExt;
        self.clone().boxed()
    }
}

impl crate::storage::TorrentStorage for CheckpointStorage {
    fn init(
        &mut self,
        shared: &crate::ManagedTorrentShared,
        metadata: &crate::TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.files.init(shared, metadata)
    }

    fn pread_exact(&self, file: usize, offset: u64, bytes: &mut [u8]) -> anyhow::Result<()> {
        self.checkpoint(|point| point == CompletionCheckpoint::HashRead)?;
        self.files.pread_exact(file, offset, bytes)
    }

    fn pwrite_all(&self, file: usize, offset: u64, bytes: &[u8]) -> anyhow::Result<()> {
        self.files.pwrite_all(file, offset, bytes)
    }

    fn ensure_file_length(&self, file: usize, length: u64) -> anyhow::Result<()> {
        self.files.ensure_file_length(file, length)
    }

    fn remove_file(&self, file: usize, path: &std::path::Path) -> anyhow::Result<()> {
        self.files.remove_file(file, path)
    }

    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.files.remove_directory_if_empty(path)
    }

    fn take(&self) -> anyhow::Result<Box<dyn crate::storage::TorrentStorage>> {
        Ok(Box::new(Self {
            files: self.files.take()?,
            factory: self.factory.clone(),
        }))
    }

    fn on_piece_completed(&self, _piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.checkpoint(|point| point != CompletionCheckpoint::HashRead)
    }
}

async fn pause_at_piece_completion(checkpoint: CompletionCheckpoint) -> anyhow::Result<()> {
    use crate::storage::StorageFactoryExt;

    let source = tempfile::tempdir()?;
    let path = source.path().join("completion.bin");
    tokio::fs::write(&path, vec![0; BLOCK_BYTES as usize]).await?;
    let bytes = create_torrent(
        &path,
        CreateTorrentOptions {
            piece_length: Some(BLOCK_BYTES),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let destination = tempfile::tempdir()?;
    let client = start_client(&destination).await?;
    let storage = CheckpointStorageFactory(Default::default());

    let exchange = async {
        let torrent = client
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![listener.local_addr()?]),
                    storage_factory: Some(storage.clone().boxed()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("the test torrent exists")?;
        torrent.wait_until_initialized().await?;
        let mut peer = accept_peer(&listener, 0x80, b'1').await?;
        let request = read_request(&mut peer).await?;
        let (entered, at_checkpoint) = tokio::sync::oneshot::channel();
        let (release, wait_for_release) = std::sync::mpsc::channel();
        *storage.0.lock() = Some(CompletionGate {
            checkpoint,
            entered,
            release: wait_for_release,
        });
        send_block(&mut peer, &request).await?;
        timeout(Duration::from_secs(3), at_checkpoint).await??;
        if checkpoint == CompletionCheckpoint::HashRead {
            // The hash is still waiting outside the publication guard.
            client.pause(&torrent).await?;
            assert_eq!(torrent.have_pieces()?, [0]);
            release.send(())?;
        } else {
            let snapshot = torrent.clone();
            let reading = tokio::task::spawn_blocking(move || snapshot.have_pieces());
            let have = timeout(Duration::from_secs(2), reading)
                .await
                .context("a storage callback must leave the torrent state lock free")???;
            assert_eq!(have, [0], "the piece is absent until storage publishes it");
            if checkpoint == CompletionCheckpoint::FailPublish {
                release.send(())?;
                timeout(Duration::from_secs(3), peer.read_to_end(&mut Vec::new())).await??;
                assert_eq!(torrent.have_pieces()?, [0]);
                assert_eq!(torrent.received_piece_bytes(&[0])?, [0]);
                let retry = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
                torrent
                    .live()
                    .context("the torrent remains live after a rejected publication")?
                    .add_peer_if_not_seen(retry.local_addr()?)?;
                let mut peer = accept_peer(&retry, 0x80, b'2').await?;
                assert_eq!(read_request(&mut peer).await?, request);
                send_block(&mut peer, &request).await?;
                torrent.wait_until_completed().await?;
                assert_eq!(torrent.have_pieces()?, [0x80]);
                return Ok(());
            }
            let live = torrent.live().context("the torrent is live before pause")?;
            let paused = torrent.clone();
            let pause = tokio::task::spawn_blocking(move || paused.pause());
            timeout(Duration::from_secs(3), live.wait_for_cancellation()).await?;
            let snapshot = torrent.clone();
            let reading = tokio::task::spawn_blocking(move || snapshot.have_pieces());
            let have = timeout(Duration::from_secs(2), reading)
                .await
                .context("pause must leave state lookups free while storage drains")???;
            assert_eq!(have, [0]);
            release.send(())?;
            timeout(Duration::from_secs(3), pause).await???;
        }
        drop(peer);
        let expected_have = if checkpoint == CompletionCheckpoint::Publish {
            0x80
        } else {
            0
        };
        assert_eq!(torrent.have_pieces()?, [expected_have]);
        client.unpause(&torrent).await?;
        if expected_have == 0 {
            // Pause interrupted hashing. Resume must request the block again.
            torrent
                .live()
                .context("the torrent is live after resume")?
                .add_peer_if_not_seen(listener.local_addr()?)?;
            let mut resumed_peer = accept_peer(&listener, 0x80, b'2').await?;
            let new_request = read_request(&mut resumed_peer).await?;
            assert_eq!(new_request, request);
            send_block(&mut resumed_peer, &new_request).await?;
            torrent.wait_until_completed().await?;
        }
        assert_eq!(torrent.have_pieces()?, [0x80]);
        Ok::<_, anyhow::Error>(())
    };
    let result = timeout(Duration::from_secs(12), exchange).await;
    client.stop().await;
    result.context("the controlled piece completion exchange timed out")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_before_publication_requeues_the_piece() -> anyhow::Result<()> {
    pause_at_piece_completion(CompletionCheckpoint::HashRead).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publication_before_pause_preserves_the_piece() -> anyhow::Result<()> {
    pause_at_piece_completion(CompletionCheckpoint::Publish).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_publication_leaves_the_piece_available_for_retry() -> anyhow::Result<()> {
    pause_at_piece_completion(CompletionCheckpoint::FailPublish).await
}
