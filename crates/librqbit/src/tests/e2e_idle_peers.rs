use std::{net::Ipv4Addr, sync::Arc, time::Duration};

use anyhow::Context;
use librqbit_core::lengths::ValidPieceIndex;
use tempfile::TempDir;
use tokio::time::{Instant, timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ManagedTorrent, PeerConnectionOptions,
    PieceSelector, Session, SessionOptions, create_torrent,
    listen::ListenerOptions,
    spawn_utils::BlockingSpawner,
    tests::test_util::{
        TestPeerMetadata, create_default_random_dir_with_torrents, setup_test_logging,
    },
};

/// How long the seeder lets a peer send nothing before dropping it.
const SEEDER_IDLE_TIMEOUT: Duration = Duration::from_secs(1);

/// Selects nothing, as a memory torrent without streams does, so the
/// client's peer connection stays idle without the torrent finishing.
struct NothingSelected;

impl PieceSelector for NothingSelected {
    fn priority_pieces(&self, _f: &mut dyn FnMut(ValidPieceIndex) -> bool) {}

    fn download_other_pieces(&self) -> bool {
        false
    }
}

fn options(listen: bool) -> SessionOptions {
    SessionOptions {
        dht: None,
        persistence: None,
        disable_local_service_discovery: true,
        peer_id: Some(TestPeerMetadata::good().as_peer_id()),
        listen: listen.then(|| ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            enable_upnp_port_forwarding: false,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A seeder that drops idle peers after [`SEEDER_IDLE_TIMEOUT`], and an idle
/// client torrent connected to it with `keep_alive_interval`.
struct IdlePair {
    seeder: Arc<Session>,
    client: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    _files: TempDir,
    _client_dir: TempDir,
}

impl IdlePair {
    async fn start(keep_alive_interval: Option<Duration>) -> anyhow::Result<Self> {
        setup_test_logging();
        let files = create_default_random_dir_with_torrents(1, 65536, Some("test_e2e_idle"));
        let torrent = create_torrent(
            files.path(),
            CreateTorrentOptions {
                name: None,
                piece_length: Some(16384),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let bytes = torrent.as_bytes()?;

        let seeder = Session::new_with_opts(files.path().into(), options(true)).await?;
        timeout(
            Duration::from_secs(10),
            seeder
                .add_torrent(
                    AddTorrent::from_bytes(bytes.clone()),
                    Some(AddTorrentOptions {
                        output_folder: Some(files.path().to_str().unwrap().to_owned()),
                        overwrite: true,
                        peer_opts: Some(PeerConnectionOptions {
                            read_write_timeout: Some(SEEDER_IDLE_TIMEOUT),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .context("the seeded torrent")?
                .wait_until_completed(),
        )
        .await??;
        let peer = seeder.listen_addr().context("the seeder's address")?;

        let client_dir = TempDir::with_prefix("test_e2e_idle_client")?;
        let client = Session::new_with_opts(client_dir.path().into(), options(false)).await?;
        let handle = client
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![peer]),
                    overwrite: true,
                    piece_selector: Some(Arc::new(NothingSelected)),
                    peer_opts: Some(PeerConnectionOptions {
                        keep_alive_interval,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("the idle torrent")?;
        let pair = Self {
            seeder,
            client,
            handle,
            _files: files,
            _client_dir: client_dir,
        };
        pair.wait_for_live_peers(1, Duration::from_secs(10))
            .await
            .context("the client never connected")?;
        Ok(pair)
    }

    fn live_peers(&self) -> usize {
        self.handle
            .live()
            .map_or(0, |live| live.stats_snapshot().peer_stats.live as usize)
    }

    async fn wait_for_live_peers(&self, count: usize, within: Duration) -> anyhow::Result<()> {
        timeout(within, async {
            while self.live_peers() != count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .with_context(|| format!("{} live peers, not {count}", self.live_peers()))
    }

    async fn stop(self) {
        self.client.stop().await;
        self.seeder.stop().await;
    }
}

/// A torrent's keep-alive interval reaches its peer connections, so an idle
/// peer that drops silent connections stays connected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keep_alives_keep_an_idle_peer() -> anyhow::Result<()> {
    let pair = IdlePair::start(Some(SEEDER_IDLE_TIMEOUT / 4)).await?;
    tokio::time::sleep(SEEDER_IDLE_TIMEOUT * 3).await;
    assert_eq!(pair.live_peers(), 1, "the idle peer stayed connected");
    pair.stop().await;
    Ok(())
}

/// reconnect_peers connects a peer that died at once, rather than after
/// its backoff.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_peers_skips_the_backoff() -> anyhow::Result<()> {
    let pair = IdlePair::start(None).await?;
    pair.wait_for_live_peers(0, SEEDER_IDLE_TIMEOUT * 5)
        .await
        .context("the seeder never dropped the silent peer")?;
    let reconnecting = Instant::now();
    pair.handle.reconnect_peers();
    pair.wait_for_live_peers(1, Duration::from_secs(1))
        .await
        .context("the peer did not reconnect promptly")?;
    tracing::info!(elapsed = ?reconnecting.elapsed(), "reconnected");
    pair.stop().await;
    Ok(())
}

#[tokio::test]
async fn filtered_addresses_never_enter_the_queue_even_when_finished() -> anyhow::Result<()> {
    let files = create_default_random_dir_with_torrents(1, 65536, Some("peer_filters"));
    let bytes = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;
    let lists = TempDir::new()?;
    let list = |name: &str, range: &str| -> anyhow::Result<String> {
        let path = lists.path().join(name);
        std::fs::write(&path, format!("test:{range}\n"))?;
        Ok(url::Url::from_file_path(path).unwrap().into())
    };
    let session = Session::new_with_opts(
        files.path().into(),
        SessionOptions {
            ipv4_only: true,
            disable_trackers: true,
            blocklist_url: Some(list("block", "127.0.0.3-127.0.0.4")?),
            allowlist_url: Some(list("allow", "127.0.0.1-127.0.0.5")?),
            ..options(false)
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                disable_upload: true,
                overwrite: true,
                output_folder: Some(files.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("finished torrent")?;
    timeout(Duration::from_secs(10), handle.wait_until_completed()).await??;
    let live = handle.live().context("live torrent")?;
    let mut admitted = 0;
    for _ in 0..2 {
        for addr in [
            "[::1]:2222",
            "127.0.0.1:0",
            "127.0.0.3:2222",
            "127.0.0.9:2222",
        ] {
            admitted += usize::from(live.add_peer_if_not_seen(addr.parse()?)?);
        }
    }
    let stats = handle.try_peer_table_stats();
    let session_peers = session.stats.peers.snapshot();
    let blocked = session
        .stats
        .counters
        .blocked_outgoing
        .load(std::sync::atomic::Ordering::Relaxed);
    drop(live);
    session.stop().await;
    assert_eq!(admitted, 0);
    let crate::PeerTableSample::Live(stats) = stats else {
        anyhow::bail!("missing live sample: {stats:?}");
    };
    assert_eq!(
        (
            stats.entries,
            stats.inserted,
            stats.queue_depth,
            stats.not_needed
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(
        (
            session_peers.queued,
            session_peers.not_needed,
            session_peers.seen
        ),
        (0, 0, 0)
    );
    assert_eq!(
        (
            stats.rejected_ipv6,
            stats.rejected_port_zero,
            stats.rejected_blocklist,
            stats.rejected_allowlist
        ),
        (2, 2, 2, 2)
    );
    assert_eq!(blocked, 4);
    Ok(())
}

enum Advertisement {
    Ipv6Alternative,
    Ipv6AlternativeZeroPort,
    Rejected,
    MissingPieces,
    Rediscovered,
    UnselectedStream,
    Complete,
    ClosingSamePort,
    ClosingDifferentPort,
    ClosingRepeatedListener,
    ClosedRepeatedListener,
}

async fn advertised_peer(case: Advertisement) -> anyhow::Result<()> {
    let unselected = matches!(case, Advertisement::UnselectedStream);
    let alternative = matches!(
        case,
        Advertisement::Ipv6Alternative | Advertisement::Ipv6AlternativeZeroPort
    );
    let reject = matches!(
        case,
        Advertisement::Rejected | Advertisement::Ipv6AlternativeZeroPort
    );
    let closing = matches!(
        case,
        Advertisement::ClosingSamePort | Advertisement::ClosingDifferentPort
    );
    let repeated = matches!(
        case,
        Advertisement::ClosingRepeatedListener | Advertisement::ClosedRepeatedListener
    );
    let complete = closing
        || repeated
        || matches!(
            case,
            Advertisement::Complete | Advertisement::Ipv6Alternative
        );
    use librqbit_core::Id20;
    use peer_binary_protocol::{
        Handshake, Message,
        extended::{ExtendedMessage, PeerExtendedMessageIds, handshake::ExtendedHandshake},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    let files = create_default_random_dir_with_torrents(1, 65536, Some("advertised"));
    let bytes = create_torrent(
        files.path(),
        CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;
    let download = TempDir::new()?;
    if complete {
        std::fs::copy(files.path().join("0.data"), download.path().join("0.data"))?;
    }
    let local = || SessionOptions {
        ipv4_only: alternative,
        disable_trackers: true,
        ..options(true)
    };
    let seed = Session::new_with_opts(files.path().into(), local()).await?;
    let client = Session::new_with_opts(download.path().into(), local()).await?;
    let result = timeout(Duration::from_secs(10), async {
        let seeded = seed
            .add_torrent(
                AddTorrent::from_bytes(bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    output_folder: Some(files.path().to_str().unwrap().to_owned()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("seed")?;
        seeded.wait_until_completed().await?;
        let handle = client
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    output_folder: Some(download.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    disable_upload: true,
                    only_files: unselected.then(Vec::new),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("client")?;
        handle.wait_until_initialized().await?;
        if complete {
            handle.wait_until_completed().await?;
        }
        let listener = seed.listen_addr().context("seed address")?;
        if closing || repeated {
            let mut source = listener;
            if !matches!(case, Advertisement::ClosingSamePort) {
                source.set_port(if listener.port() == 1234 { 1235 } else { 1234 });
            }
            let live = handle.live().context("live torrent")?;
            let finish_close = live.closing_seed_for_test(source, listener, repeated);
            let piece = handle.with_metadata(|m| m.lengths().last_piece_id())?;
            if matches!(case, Advertisement::ClosedRepeatedListener) {
                finish_close()?;
                anyhow::ensure!(handle.invalidate_pieces(&[piece])? == 1);
            } else {
                anyhow::ensure!(handle.invalidate_pieces(&[piece])? == 1);
                finish_close()?;
            }
            handle.wait_until_completed().await?;
            return Ok(());
        }
        // No tracker, DHT or initial seed. The incoming handshake is the client's
        // only way to learn the address to use for the next connection.
        let port = listener.port();
        let mut stream =
            TcpStream::connect(client.listen_addr().context("client address")?).await?;
        anyhow::ensure!(stream.local_addr()?.port() != port);
        let mut buf = [0; 1024];
        let size = Handshake::new(handle.info_hash(), Id20::new([42; 20]))
            .serialize_unchecked_len(&mut buf);
        stream.write_all(&buf[..size]).await?;
        stream.read_exact(&mut buf[..68]).await?;
        let mut hs = ExtendedHandshake::new();
        if alternative {
            hs.ipv6 = Some(std::net::Ipv6Addr::LOCALHOST.into());
        }
        hs.p = Some(if reject { 0 } else { u32::from(port) });
        let size = Message::Extended(ExtendedMessage::Handshake(hs))
            .serialize(&mut buf, &PeerExtendedMessageIds::my)?;
        stream.write_all(&buf[..size]).await?;
        stream.shutdown().await?;
        let stats = loop {
            if let crate::PeerTableSample::Live(s) = handle.try_peer_table_stats()
                && s.inserted > 0
                && s.live == 0
                && (s.dead + s.not_needed > 0 || (reject && s.removed > 0))
                && s.entries as u64 == u64::from(s.dead) + u64::from(s.not_needed)
            {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(stats.rejected_ipv6, u32::from(alternative));
        if reject {
            anyhow::ensure!(
                stats.rejected_port_zero == 1 && stats.entries == 0 && stats.queue_depth == 0,
                "{stats:?}"
            );
        } else {
            anyhow::ensure!(
                stats.entries == 1 && stats.not_needed == u32::from(complete || unselected),
                "{stats:?}"
            );
            if complete || unselected {
                let live = handle.live().context("running torrent")?;
                for _ in 0..3 {
                    anyhow::ensure!(
                        !live.add_peer_if_not_seen(listener)?,
                        "idle listener requeued"
                    );
                }
                if unselected {
                    let mut reader = handle.clone().stream(0).await?;
                    let mut data = Vec::new();
                    reader.read_to_end(&mut data).await?;
                    anyhow::ensure!(data == std::fs::read(files.path().join("0.data"))?);
                    return Ok(());
                }
                let piece = handle.with_metadata(|m| m.lengths().last_piece_id())?;
                anyhow::ensure!(handle.invalidate_pieces(&[piece])? == 1);
            }
            if matches!(case, Advertisement::Rediscovered) {
                let live = handle.live().context("running torrent")?;
                let addr = seed.listen_addr().context("seed address")?;
                anyhow::ensure!(
                    live.add_peer_if_not_seen(addr)?,
                    "discovery did not queue the listener"
                );
                anyhow::ensure!(!live.add_peer_if_not_seen(addr)?, "listener queued twice");
            } else if !complete {
                handle.reconnect_peers();
            }
            handle.wait_until_completed().await?;
            loop {
                if let crate::PeerTableSample::Live(after) = handle.try_peer_table_stats()
                    && after.entries == 1
                    && after.queued == 0
                    && after.connecting == 0
                    && after.live == 0
                    && after.not_needed == 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await;
    client.stop().await;
    seed.stop().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_advertised_port_zero_and_removes_the_source() -> anyhow::Result<()> {
    advertised_peer(Advertisement::Rejected).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipv4_only_recovers_evicted_piece_despite_ipv6_alternative() -> anyhow::Result<()> {
    advertised_peer(Advertisement::Ipv6Alternative).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipv4_only_rejects_zero_port_even_with_ipv6_alternative() -> anyhow::Result<()> {
    advertised_peer(Advertisement::Ipv6AlternativeZeroPort).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnects_to_advertised_port_without_discovery() -> anyhow::Result<()> {
    advertised_peer(Advertisement::MissingPieces).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opening_an_unselected_stream_wakes_the_only_deferred_seed() -> anyhow::Result<()> {
    advertised_peer(Advertisement::UnselectedStream).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovers_evicted_piece_from_advertised_port() -> anyhow::Result<()> {
    advertised_peer(Advertisement::Complete).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_activates_an_advertised_listener_once() -> anyhow::Result<()> {
    advertised_peer(Advertisement::Rediscovered).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_during_close_recovers_same_port_seed() -> anyhow::Result<()> {
    advertised_peer(Advertisement::ClosingSamePort).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_during_close_recovers_distinct_port_seed() -> anyhow::Result<()> {
    advertised_peer(Advertisement::ClosingDifferentPort).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_during_close_recovers_repeated_listener() -> anyhow::Result<()> {
    advertised_peer(Advertisement::ClosingRepeatedListener).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_after_close_recovers_repeated_listener() -> anyhow::Result<()> {
    advertised_peer(Advertisement::ClosedRepeatedListener).await
}
