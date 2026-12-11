use std::{net::Ipv4Addr, time::Duration};

use anyhow::{Context, bail};
use librqbit_core::magnet::Magnet;
use rand::RngExt;
use tokio::{
    spawn,
    time::{interval, timeout},
};
use tracing::{Instrument, error, error_span, info};

use crate::{
    AddTorrentOptions, AddTorrentResponse, ConnectionOptions, ListenerMode, Session,
    SessionOptions, SessionPersistenceConfig, create_torrent,
    listen::ListenerOptions,
    spawn_utils::BlockingSpawner,
    tests::test_util::{
        DropChecks, TestPeerMetadata, create_default_random_dir_with_torrents, setup_test_logging,
        wait_until_i_am_the_last_task,
    },
};

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_download_tcp() {
    _test_e2e_download_timeout_and_cleanups(ListenerMode::TcpOnly).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_e2e_download_utp() {
    _test_e2e_download_timeout_and_cleanups(ListenerMode::UtpOnly).await
}

async fn _test_e2e_download_timeout_and_cleanups(mode: ListenerMode) {
    let timeout = std::env::var("E2E_TIMEOUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(180);

    let drop_checks = DropChecks::default();
    tokio::time::timeout(
        Duration::from_secs(timeout),
        _test_e2e_download(mode, &drop_checks),
    )
    .await
    .context("test_e2e_download timed out")
    .unwrap();

    // Wait to ensure everything is dropped.
    wait_until_i_am_the_last_task().await.unwrap();

    drop_checks.check().unwrap();
}

async fn _test_e2e_download(mode: ListenerMode, drop_checks: &DropChecks) {
    setup_test_logging();
    match crate::try_increase_nofile_limit() {
        Ok(limit) => info!(limit, "increased ulimit"),
        Err(e) => error!(error=?e, "error increasing ulimit"),
    };

    // 1. Create a torrent
    // Ideally (for a more complicated test) with N files, and at least N pieces that span 2 files.

    let piece_length: u32 = 16384 * 2;
    let file_length: usize = 8 * 1000 * 1000; // uneven files will make pieces cross file boundaries

    // Not setting this too high as 64 causes too many open files on osx on github runners.
    let num_files: usize = 8;

    let tempdir =
        create_default_random_dir_with_torrents(num_files, file_length, Some("rqbit_e2e"));
    let torrent_file = create_torrent(
        dbg!(tempdir.path()),
        crate::CreateTorrentOptions {
            piece_length: Some(piece_length),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();

    let num_servers = std::env::var("E2E_NUM_SERVERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32u8);

    let torrent_file_bytes = torrent_file.as_bytes().unwrap();
    let mut futs = Vec::new();

    // 2. Start N servers that are serving that torrent, and return their IP:port combos.
    //    Disable DHT on each.
    for i in 0..num_servers {
        let torrent_file_bytes = torrent_file_bytes.clone();
        let tempdir = tempdir.path().to_owned();
        let drop_checks = drop_checks.clone();
        let fut = spawn(
            async move {
                let peer_id = TestPeerMetadata {
                    server_id: i,
                    max_random_sleep_ms: rand::rng().random_range(0u8..16),
                }
                .as_peer_id();
                let listen_port = 15100u16 + i as u16;
                let session = crate::Session::new_with_opts(
                    std::env::temp_dir().join("does_not_exist"),
                    SessionOptions {
                        dht: None,
                        peer_id: Some(peer_id),
                        listen: Some(ListenerOptions {
                            mode,
                            listen_addr: (Ipv4Addr::LOCALHOST, listen_port).into(),
                            ..Default::default()
                        }),
                        root_span: Some(error_span!(parent: None, "server", id = i)),
                        disable_local_service_discovery: true,
                        ..Default::default()
                    },
                )
                .await
                .context("error starting session")?;

                drop_checks.add(&session, format!("server session {i}"));

                info!("started session");

                let handle = session
                    .add_torrent(
                        crate::AddTorrent::TorrentFileBytes(torrent_file_bytes),
                        Some(AddTorrentOptions {
                            overwrite: true,
                            output_folder: Some(tempdir.to_str().unwrap().to_owned()),
                            ..Default::default()
                        }),
                    )
                    .await
                    .context("error adding torrent")?;
                let h = handle.into_handle().context("into_handle()")?;

                drop_checks.add(&h.shared, format!("server {i} torrent shared handle"));

                let mut interval = interval(Duration::from_millis(100));

                info!("added torrent");
                loop {
                    interval.tick().await;
                    let is_live = h
                        .with_state(|s| match s {
                            crate::ManagedTorrentState::Initializing(_) => Ok(false),
                            crate::ManagedTorrentState::Live(l) => {
                                if !l.is_finished() {
                                    bail!("torrent went live, but expected it to be finished");
                                }
                                Ok(true)
                            }
                            crate::ManagedTorrentState::Error(e) => bail!("error: {e:#}"),
                            _ => bail!("broken state"),
                        })
                        .context("error checking for torrent liveness")?;
                    if is_live {
                        break;
                    }
                }
                info!("torrent is live");
                let addr = session
                    .listen_addr()
                    .context("expected listen_addr to be set")?;
                Ok::<_, anyhow::Error>((session, addr))
            }
            .instrument(error_span!("server", id = i)),
        );
        futs.push(timeout(Duration::from_secs(30), fut));
    }

    let mut peers = Vec::new();

    // This is around just not to drop.
    let mut _servers = Vec::new();
    for (id, peer) in futures::future::join_all(futs)
        .await
        .into_iter()
        .enumerate()
    {
        let (server, peer) = peer
            .with_context(|| format!("join error, server={id}"))
            .unwrap()
            .with_context(|| format!("timeout, server={id}"))
            .unwrap()
            .with_context(|| format!("server couldn't start, server={id}"))
            .unwrap();
        peers.push(peer);
        _servers.push(server);
    }

    info!("started all servers, starting client");

    let client_iters = std::env::var("E2E_CLIENT_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1usize);

    let magnet = Magnet::from_id20(torrent_file.info_hash(), Vec::new(), None).to_string();

    // 3. Start a client with the initial peers, and download the file.
    for _ in 0..client_iters {
        let root = tempfile::TempDir::with_prefix("rqbit_e2e_client").unwrap();
        let outdir = root.path().join("out");
        let session_persistence = root.path().join("session");
        let session = Session::new_with_opts(
            outdir.to_owned(),
            SessionOptions {
                dht: None,
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(session_persistence),
                }),
                listen: if mode.utp_enabled() {
                    Some(ListenerOptions {
                        mode: ListenerMode::UtpOnly,
                        listen_addr: ([127, 0, 0, 1], 15099).into(),
                        ..Default::default()
                    })
                } else {
                    None
                },
                connect: Some(ConnectionOptions {
                    enable_tcp: mode.tcp_enabled(),
                    ..Default::default()
                }),
                fastresume: true,
                disable_local_service_discovery: true,
                root_span: Some(error_span!("client")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        drop_checks.add(&session, "client session");

        info!("started client session");

        let (id, handle) = {
            let r = session
                .add_torrent(
                    crate::AddTorrent::Url((&magnet).into()),
                    Some(AddTorrentOptions {
                        initial_peers: Some(peers.clone()),
                        // only_files: Some(vec![0]),
                        overwrite: false,
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();

            match r {
                AddTorrentResponse::AlreadyManaged(_, _) => todo!(),
                AddTorrentResponse::ListOnly(_) => todo!(),
                AddTorrentResponse::Added(id, h) => (id, h),
            }
        };

        info!("added handle");

        {
            let stats_printer = {
                let handle = handle.clone();
                async move {
                    let mut interval = interval(Duration::from_millis(100));

                    loop {
                        interval.tick().await;
                        let stats = handle.stats();
                        let live = match &stats.live {
                            Some(live) => live,
                            None => continue,
                        };
                        let pstats = &live.snapshot.peer_stats;

                        info!(
                            progress_percent =
                                format!("{}", stats.progress_percent_human_readable()),
                            peers = format!("{:?}", pstats),
                        );
                    }
                }
            }
            .instrument(error_span!("stats_printer"));

            let timeout = timeout(Duration::from_secs(180), handle.wait_until_completed());

            tokio::pin!(stats_printer);
            tokio::pin!(timeout);

            let mut stats_finished = false;
            loop {
                tokio::select! {
                    r = &mut timeout => {
                        r.unwrap().unwrap();
                        break;
                    }
                    _ = &mut stats_printer, if !stats_finished => {
                        stats_finished = true;
                    }
                }
            }
        }

        info!("handle is completed");
        tokio::time::timeout(Duration::from_secs(5), session.delete(id.into(), false))
            .await
            .context("timeout deleting torrent")
            .unwrap()
            .context("error deleting")
            .unwrap();

        info!("deleted handle");

        // 4. After downloading, recheck its integrity.
        let handle = session
            .add_torrent(
                crate::AddTorrent::TorrentFileBytes(torrent_file_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();

        info!("re-added handle");

        timeout(Duration::from_secs(30), async {
            let mut interval = interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                let b = handle
                    .with_state(|s| match s {
                        crate::ManagedTorrentState::Initializing(_) => Ok(false),
                        crate::ManagedTorrentState::Paused(p) => {
                            assert_eq!(p.chunk_tracker.get_hns().needed_bytes, 0);
                            Ok(true)
                        }
                        _ => bail!("bugged state"),
                    })
                    .unwrap();
                if b {
                    break;
                }
            }
        })
        .await
        .unwrap();

        tokio::time::timeout(
            Duration::from_secs(5),
            session.delete(handle.id().into(), true),
        )
        .await
        .context("timeout")
        .unwrap()
        .context("error deleting")
        .unwrap();

        // Ensure the files were deleted from the filesystem.
        let d = std::fs::read_dir(&outdir)
            .context("read_dir outdir")
            .unwrap();
        assert_eq!(
            d.into_iter().count(),
            0,
            "{outdir:?} was not empty after deletion"
        );

        info!("all good");
    }
}

mod tracker_privacy {
    use std::{
        io::ErrorKind,
        net::{Ipv4Addr, SocketAddr, SocketAddrV4},
        sync::Arc,
        time::Duration,
    };

    use anyhow::{Context, ensure};
    use librqbit_core::{Id20, magnet::Magnet};
    use peer_binary_protocol::{
        Handshake, Message,
        extended::{
            ExtendedMessage, PeerExtendedMessageIds,
            handshake::ExtendedHandshake,
            ut_metadata::{UtMetadata, UtMetadataData},
        },
    };
    use sha1w::{ISha1, Sha1};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::{mpsc, oneshot},
        task::JoinHandle,
        time::timeout,
    };
    use url::Url;

    use crate::{
        AddTorrent, AddTorrentOptions, Session, SessionOptions, SessionPersistenceConfig,
        api::TorrentIdOrHash, read_buf::ReadBuf, torrent_from_bytes,
        type_aliases::BoxAsyncReadVectored,
    };

    const TIMEOUT: Duration = Duration::from_secs(5);
    const QUIET: Duration = Duration::from_millis(200);
    const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(1);
    const PAUSED_QUIET: Duration = Duration::from_millis(1100);
    const NAME: &str = "tracker-privacy.bin";
    const CONTENT: &[u8] = b"local tracker privacy fixture";

    struct Tracker {
        url: Url,
        announces: mpsc::UnboundedReceiver<()>,
        stop: oneshot::Sender<()>,
        task: JoinHandle<anyhow::Result<()>>,
    }

    impl Tracker {
        async fn start(
            peer: Option<SocketAddrV4>,
            mut release_response: Option<oneshot::Receiver<()>>,
        ) -> anyhow::Result<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let url = Url::parse(&format!("http://{}/announce", listener.local_addr()?))?;
            let (seen, announces) = mpsc::unbounded_channel();
            let (stop, stopping) = oneshot::channel();
            let mut body = b"d8:intervali60e5:peers".to_vec();
            if let Some(peer) = peer {
                body.extend_from_slice(b"6:");
                body.extend_from_slice(&peer.ip().octets());
                body.extend_from_slice(&peer.port().to_be_bytes());
            } else {
                body.extend_from_slice(b"0:");
            }
            body.push(b'e');
            let mut response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .into_bytes();
            response.extend_from_slice(&body);

            let task = tokio::spawn(async move {
                let serve = async {
                    loop {
                        let (socket, _) = listener.accept().await?;
                        let connection = async {
                            let mut reader = BufReader::new(socket);
                            let mut line = String::new();
                            reader.read_line(&mut line).await?;
                            if !line.starts_with("GET /announce?") {
                                return Ok(());
                            }
                            loop {
                                line.clear();
                                if reader.read_line(&mut line).await? == 0 {
                                    return Ok(());
                                }
                                if line == "\r\n" {
                                    break;
                                }
                            }
                            let _ = seen.send(());
                            if let Some(release) = release_response.take()
                                && release.await.is_err()
                            {
                                return Ok(());
                            }
                            reader.get_mut().write_all(&response).await
                        };
                        // Pausing can cancel the request after it was recorded,
                        // before the client has read the response.
                        if let Err(error) = connection.await
                            && !matches!(
                                error.kind(),
                                ErrorKind::BrokenPipe
                                    | ErrorKind::ConnectionReset
                                    | ErrorKind::ConnectionAborted
                            )
                        {
                            return Err(error.into());
                        }
                    }
                };
                tokio::select! {
                    result = serve => result,
                    _ = stopping => Ok(()),
                }
            });
            Ok(Self {
                url,
                announces,
                stop,
                task,
            })
        }

        async fn next_announce(&mut self) -> anyhow::Result<()> {
            timeout(TIMEOUT, self.announces.recv())
                .await
                .with_context(|| format!("no announce at {}", self.url))?
                .context("tracker stopped")
        }

        async fn expect_quiet(&mut self) -> anyhow::Result<()> {
            self.expect_quiet_for(QUIET).await
        }

        async fn expect_quiet_for(&mut self, interval: Duration) -> anyhow::Result<()> {
            ensure!(
                timeout(interval, self.announces.recv()).await.is_err(),
                "unexpected announce at {}",
                self.url
            );
            Ok(())
        }

        async fn stop(self) -> anyhow::Result<()> {
            let _ = self.stop.send(());
            timeout(TIMEOUT, self.task).await???;
            Ok(())
        }
    }

    fn fixture(private: bool, tracker: &Url, fallback: Option<&Url>) -> Vec<u8> {
        let mut sha1 = Sha1::new();
        sha1.update(CONTENT);
        let mut bytes = format!("d8:announce{}:{tracker}", tracker.as_str().len()).into_bytes();
        if let Some(fallback) = fallback {
            bytes.extend_from_slice(
                format!(
                    "13:announce-listll{}:{tracker}el{}:{fallback}ee",
                    tracker.as_str().len(),
                    fallback.as_str().len(),
                )
                .as_bytes(),
            );
        }
        bytes.extend_from_slice(
            format!(
                "4:infod6:lengthi{}e4:name{}:{NAME}12:piece lengthi16384e6:pieces20:",
                CONTENT.len(),
                NAME.len(),
            )
            .as_bytes(),
        );
        bytes.extend_from_slice(&sha1.finish());
        if private {
            bytes.extend_from_slice(b"7:privatei1e");
        }
        bytes.extend_from_slice(b"ee");
        bytes
    }

    fn local_session() -> SessionOptions {
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            ..Default::default()
        }
    }

    // librqbit seeders withhold private metadata. Use a fixture peer that
    // serves one metadata block to exercise receipt of the private flag.
    async fn serve_metadata(
        listener: TcpListener,
        hash: Id20,
        info: Vec<u8>,
        stopped: oneshot::Receiver<()>,
    ) -> anyhow::Result<()> {
        let serve = async {
            let (socket, _) = listener.accept().await?;
            let (read, mut write) = socket.into_split();
            let mut read: BoxAsyncReadVectored = Box::new(read);
            let mut reader = ReadBuf::new();
            let handshake = reader.read_handshake(&mut read, TIMEOUT).await?;
            ensure!(handshake.info_hash == hash);
            let mut buffer = [0; 1024];
            let size =
                Handshake::new(hash, Id20::new([42; 20])).serialize_unchecked_len(&mut buffer);
            write.write_all(&buffer[..size]).await?;
            let metadata_size = u32::try_from(info.len())?;
            let mut extended = ExtendedHandshake::new();
            extended.metadata_size = Some(metadata_size);
            let size = Message::Extended(ExtendedMessage::Handshake(extended))
                .serialize(&mut buffer, &PeerExtendedMessageIds::my)?;
            write.write_all(&buffer[..size]).await?;

            loop {
                if matches!(
                    reader.read_message(&mut read, TIMEOUT).await?,
                    Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(0)))
                ) {
                    break;
                }
            }
            let size = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(
                UtMetadataData::from_bytes(0, metadata_size, info.as_slice().into()),
            )))
            .serialize(&mut buffer, &PeerExtendedMessageIds::my)?;
            write.write_all(&buffer[..size]).await?;
            // Let the client finish processing the block before closing.
            std::future::pending::<anyhow::Result<()>>().await
        };
        tokio::select! {
            result = serve => result,
            _ = stopped => Ok(()),
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum MagnetStart {
        Live,
        Paused,
        ResumeDuringCheck,
        RepeatStartDuringCheck,
    }

    async fn verify_magnet(private: bool, start: MagnetStart) -> anyhow::Result<()> {
        let metadata_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let SocketAddr::V4(peer) = metadata_listener.local_addr()? else {
            anyhow::bail!("expected an IPv4 metadata peer");
        };

        let initial_peer = if private {
            Some(TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?)
        } else {
            None
        };

        let (release, wait) = oneshot::channel();
        let mut primary = Tracker::start(Some(peer), Some(wait)).await?;
        let mut session_extra = Tracker::start(None, None).await?;
        let mut torrent_extra = Tracker::start(None, None).await?;
        let bytes = fixture(private, &primary.url, None);
        let parsed = torrent_from_bytes(&bytes)
            .map_err(|error| anyhow::anyhow!("invalid test fixture: {error:?}"))?;
        let hash = parsed.info_hash;
        let magnet = Magnet::from_id20(hash, vec![primary.url.to_string()], None).to_string();
        let (stop_peer, peer_stopped) = oneshot::channel();
        let metadata_peer = tokio::spawn(serve_metadata(
            metadata_listener,
            hash,
            parsed.info.raw_bytes.0.to_vec(),
            peer_stopped,
        ));

        let download_dir = tempfile::tempdir()?;
        let downloader = Session::new_with_opts(
            download_dir.path().to_path_buf(),
            SessionOptions {
                trackers: [session_extra.url.clone()].into_iter().collect(),
                ..local_session()
            },
        )
        .await?;
        let result = async {
            let initialization_gate = if matches!(
                start,
                MagnetStart::ResumeDuringCheck | MagnetStart::RepeatStartDuringCheck
            ) {
                let semaphore = &downloader.concurrent_initialize_semaphore;
                Some(
                    semaphore
                        .acquire_many(semaphore.available_permits().try_into()?)
                        .await?,
                )
            } else {
                None
            };
            let retrieve = downloader.add_torrent(
                AddTorrent::from_url(magnet),
                Some(AddTorrentOptions {
                    paused: matches!(start, MagnetStart::Paused | MagnetStart::ResumeDuringCheck),
                    force_tracker_interval: Some(ANNOUNCE_INTERVAL),
                    initial_peers: initial_peer
                        .as_ref()
                        .map(|peer| anyhow::Ok(vec![peer.local_addr()?]))
                        .transpose()?,
                    trackers: Some(vec![torrent_extra.url.to_string()]),
                    ..Default::default()
                }),
            );
            let check_lookup = async {
                primary.next_announce().await?;
                if let Some(peer) = &initial_peer {
                    let _ = timeout(TIMEOUT, peer.accept()).await??;
                }
                tokio::try_join!(session_extra.expect_quiet(), torrent_extra.expect_quiet())?;
                release
                    .send(())
                    .map_err(|()| anyhow::anyhow!("tracker stopped"))
            };
            let (response, ()) =
                timeout(TIMEOUT, async { tokio::try_join!(retrieve, check_lookup) }).await??;
            let handle = response.into_handle().context("magnet was not added")?;
            ensure!(handle.with_metadata(|metadata| metadata.info.info().private)? == private);
            if let Some(gate) = initialization_gate {
                downloader.unpause(&handle).await?;
                drop(gate);
            }
            timeout(TIMEOUT, handle.wait_until_initialized()).await??;
            if start == MagnetStart::Paused {
                tokio::try_join!(session_extra.expect_quiet(), torrent_extra.expect_quiet())?;
                downloader.unpause(&handle).await?;
            }
            if private {
                primary.next_announce().await?;
                tokio::try_join!(session_extra.expect_quiet(), torrent_extra.expect_quiet())?;
            } else {
                tokio::try_join!(session_extra.next_announce(), torrent_extra.next_announce())?;
                if matches!(
                    start,
                    MagnetStart::Live | MagnetStart::RepeatStartDuringCheck
                ) {
                    // Keep the public lookup stream instead of starting a second primary monitor.
                    primary.expect_quiet().await?;
                } else {
                    primary.next_announce().await?;
                }
            }

            downloader.pause(&handle).await?;
            tokio::try_join!(
                primary.expect_quiet_for(PAUSED_QUIET),
                session_extra.expect_quiet_for(PAUSED_QUIET),
                torrent_extra.expect_quiet_for(PAUSED_QUIET),
            )?;
            downloader.unpause(&handle).await?;
            primary.next_announce().await?;
            if let Some(peer) = &initial_peer {
                tokio::try_join!(session_extra.expect_quiet(), torrent_extra.expect_quiet())?;
                ensure!(
                    timeout(QUIET, peer.accept()).await.is_err(),
                    "connected to an initial peer after verifying private metadata"
                );
            } else {
                tokio::try_join!(session_extra.next_announce(), torrent_extra.next_announce())?;
            }
            // The stored source list is also used for magnet fallback if the
            // session loses its saved metadata file.
            assert_eq!(
                handle.shared().trackers,
                [primary.url.clone()].into_iter().collect()
            );

            anyhow::Ok(())
        }
        .await;

        timeout(TIMEOUT, downloader.stop()).await?;
        let _ = stop_peer.send(());
        timeout(TIMEOUT, metadata_peer).await???;
        tokio::try_join!(primary.stop(), session_extra.stop(), torrent_extra.stop())?;
        result
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn public_magnets_use_extras_only_after_metadata_verifies() -> anyhow::Result<()> {
        verify_magnet(false, MagnetStart::Live).await?;
        verify_magnet(false, MagnetStart::Paused).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resuming_public_magnet_during_initial_check_keeps_tracker_discovery()
    -> anyhow::Result<()> {
        verify_magnet(false, MagnetStart::ResumeDuringCheck).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeating_start_during_initial_check_keeps_the_magnet_lookup_stream()
    -> anyhow::Result<()> {
        verify_magnet(false, MagnetStart::RepeatStartDuringCheck).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn canceling_an_initializing_torrent_does_not_keep_the_session_alive()
    -> anyhow::Result<()> {
        let tracker = Tracker::start(None, None).await?;
        let dir = tempfile::tempdir()?;
        let session = Session::new_with_opts(dir.path().to_path_buf(), local_session()).await?;
        let semaphore = &session.concurrent_initialize_semaphore;
        let gate = semaphore
            .acquire_many(semaphore.available_permits().try_into()?)
            .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(fixture(false, &tracker.url, None)),
                None,
            )
            .await?
            .into_handle()
            .context("torrent was not added")?;
        let weak_session = Arc::downgrade(&session);
        session.cancellation_token().cancel();
        session.tasks.close();
        timeout(TIMEOUT, session.tasks.wait()).await?;
        drop(gate);
        drop(handle);
        drop(session);
        tracker.stop().await?;
        assert!(
            weak_session.upgrade().is_none(),
            "pending tracker discovery retained the canceled session"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restore_skips_unverified_legacy_trackers_and_loads_other_torrents()
    -> anyhow::Result<()> {
        let mut legacy = Tracker::start(None, None).await?;
        let primary = Tracker::start(None, None).await?;
        let fallback = Tracker::start(None, None).await?;
        let dir = tempfile::tempdir()?;
        let bytes = fixture(true, &primary.url, Some(&fallback.url));
        let hash = torrent_from_bytes(&bytes)
            .map_err(|error| anyhow::anyhow!("invalid test fixture: {error:?}"))?
            .info_hash;
        tokio::fs::write(dir.path().join(format!("{hash:?}.torrent")), bytes).await?;
        let database_path = dir.path().join("session.json");
        let database = serde_json::json!({
            "torrents": {
                "0": {
                    "info_hash": Id20::new([42; 20]).as_string(),
                    "trackers": [legacy.url.as_str()],
                    "output_folder": dir.path(),
                    "only_files": null,
                    "is_paused": false
                },
                "1": {
                    "info_hash": hash.as_string(),
                    "trackers": [fallback.url.as_str(), primary.url.as_str()],
                    "output_folder": dir.path(),
                    "only_files": null,
                    "is_paused": true
                }
            }
        });
        tokio::fs::write(&database_path, serde_json::to_vec(&database)?).await?;
        let session = timeout(
            TIMEOUT,
            Session::new_with_opts(
                dir.path().to_path_buf(),
                SessionOptions {
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(dir.path().to_path_buf()),
                    }),
                    ..local_session()
                },
            ),
        )
        .await??;
        let result = async {
            assert!(session.get(TorrentIdOrHash::Id(0)).is_none());
            let live = session
                .get(TorrentIdOrHash::Id(1))
                .context("valid torrent was not restored")?;
            assert_eq!(live.info_hash(), hash);
            assert!(live.is_paused());
            legacy.expect_quiet().await?;
            let saved: serde_json::Value =
                serde_json::from_slice(&tokio::fs::read(database_path).await?)?;
            assert_eq!(
                saved["torrents"]["1"]["trackers"],
                serde_json::json!([primary.url.as_str(), fallback.url.as_str()])
            );
            anyhow::Ok(())
        }
        .await;
        timeout(TIMEOUT, session.stop()).await?;
        tokio::try_join!(legacy.stop(), primary.stop(), fallback.stop())?;
        result
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn private_magnets_never_announce_to_extras() -> anyhow::Result<()> {
        verify_magnet(true, MagnetStart::Live).await?;
        verify_magnet(true, MagnetStart::Paused).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn private_uploads_never_announce_to_extras() -> anyhow::Result<()> {
        verify_private_upload(false, false).await?;
        verify_private_upload(true, false).await?;
        verify_private_upload(true, true).await
    }

    async fn verify_private_upload(
        include_torrent_extra: bool,
        include_fallback: bool,
    ) -> anyhow::Result<()> {
        let mut primary = Tracker::start(None, None).await?;
        let mut session_extra = Tracker::start(None, None).await?;
        let mut torrent_extra = Tracker::start(None, None).await?;
        let mut fallback = Tracker::start(None, None).await?;
        let bytes = fixture(
            true,
            &primary.url,
            include_fallback.then_some(&fallback.url),
        );
        let dir = tempfile::tempdir()?;
        let session = Session::new_with_opts(
            dir.path().to_path_buf(),
            SessionOptions {
                trackers: [session_extra.url.clone()].into_iter().collect(),
                ..local_session()
            },
        )
        .await?;
        let result = async {
            let handle = session
                .add_torrent(
                    AddTorrent::from_bytes(bytes),
                    Some(AddTorrentOptions {
                        trackers: include_torrent_extra
                            .then(|| vec![torrent_extra.url.to_string()]),
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .context("private upload was not added")?;
            timeout(TIMEOUT, handle.wait_until_initialized()).await??;
            primary.next_announce().await?;
            tokio::try_join!(session_extra.expect_quiet(), torrent_extra.expect_quiet())?;
            session.pause(&handle).await?;
            session.unpause(&handle).await?;
            primary.next_announce().await?;
            tokio::try_join!(
                session_extra.expect_quiet(),
                torrent_extra.expect_quiet(),
                fallback.expect_quiet(),
            )?;
            anyhow::Ok(())
        }
        .await;

        timeout(TIMEOUT, session.stop()).await?;
        tokio::try_join!(
            primary.stop(),
            session_extra.stop(),
            torrent_extra.stop(),
            fallback.stop()
        )?;
        result
    }
}
