// SPDX-FileCopyrightText: 2021 Igor Katson
// SPDX-FileCopyrightText: 2026 TorrPlay
// SPDX-License-Identifier: Apache-2.0

use super::*;
use librqbit_core::spawn_utils::NetworkGate;

#[tokio::test]
async fn open_gate_rejects_direct_torrent_urls_without_connecting() -> anyhow::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(NetworkGate::default());
    assert!(gate.open(gate.generation()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate),
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        for scheme in ["http", "https"] {
            let url = format!("{scheme}://{addr}/test.torrent");
            tokio::select! {
                biased;
                _ = listener.accept() => anyhow::bail!("gated session connected over {scheme}"),
                response = session.add_torrent(AddTorrent::from_url(url), None) => {
                    ensure!(response.is_err(), "accepted direct {scheme} torrent URL");
                }
            }
        }
        ensure!(timeout(QUIET, listener.accept()).await.is_err());
        anyhow::Ok(())
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_gate_drains_stalled_http_tracker() -> anyhow::Result<()> {
    use tokio::io::AsyncReadExt;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = Url::parse(&format!("http://{}/announce", listener.local_addr()?))?;
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(NetworkGate::default());
    assert!(gate.open(gate.close()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate.clone()),
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        session
            .add_torrent(AddTorrent::from_bytes(fixture(true, &url, None)), None)
            .await?;
        let (mut socket, _) = listener.accept().await?;
        // Accept an announce but withhold its reply. Closing admission
        // must release the connection even though the caller is frozen.
        let mut first = [0; 1];
        socket.read_exact(&mut first).await?;
        gate.close();
        gate.wait_drained().await;
        let mut rest = Vec::new();
        socket.read_to_end(&mut rest).await?;
        ensure!(first[0] == b'G');
        anyhow::Ok(())
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_gated_start_releases_dht_before_gate_reuse() -> anyhow::Result<()> {
    use tokio::net::UdpSocket;
    for invalid_tcp in [true, false] {
        let dir = tempfile::tempdir()?;
        let gate = Arc::new(NetworkGate::default());
        let remote = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
            .await?
            .local_addr()?
            .port();
        let token = tokio_util::sync::CancellationToken::new();
        let _cleanup = token.clone().drop_guard();
        let result = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                network_gate: Some(gate.clone()),
                cancellation_token: Some(token),
                ipv4_only: true,
                dht: Some(crate::session::DhtSessionConfig {
                    bootstrap_addrs: Some(vec![remote.local_addr()?.to_string()]),
                    port: Some(port),
                    persistence: None,
                }),
                connect: Some(crate::ConnectionOptions {
                    enable_tcp: !invalid_tcp,
                    ..Default::default()
                }),
                // Exercise a second failure after transport validation.
                client_name_and_version: (!invalid_tcp).then(|| "invalid\nheader".to_owned()),
                ..local_session()
            },
        )
        .await;
        if let Ok(session) = result {
            session.stop().await;
            anyhow::bail!("invalid startup succeeded");
        }
        let _port = timeout(Duration::from_secs(1), async {
            loop {
                match UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)).await {
                    Ok(socket) => return std::io::Result::Ok(socket),
                    Err(e) if e.kind() == ErrorKind::AddrInUse => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    Err(e) => return Err(e),
                }
            }
        })
        .await
        .context("failed startup retained the DHT socket")??;
        assert!(gate.open(gate.close()));
        ensure!(
            timeout(QUIET, remote.recv_from(&mut [0; 1024]))
                .await
                .is_err()
        );
    }
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gated_postgres_is_rejected_before_connecting() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    for open in [false, true] {
        let gate = Arc::new(NetworkGate::default());
        if open {
            assert!(gate.open(gate.close()));
        }
        let startup = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                network_gate: Some(gate),
                persistence: Some(SessionPersistenceConfig::Postgres {
                    connection_string: format!(
                        "postgres://fixture@{}/test?sslmode=disable",
                        listener.local_addr()?
                    ),
                }),
                ..local_session()
            },
        );
        tokio::select! {
            _ = listener.accept() => anyhow::bail!("gated startup contacted PostgreSQL"),
            result = timeout(TIMEOUT, startup) => {
                if let Ok(session) = result? {
                    session.stop().await;
                    anyhow::bail!("gated PostgreSQL startup succeeded");
                }
            }
        }
        ensure!(timeout(QUIET, listener.accept()).await.is_err());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_cancels_unpolled_magnet_even_with_admission_closed() -> anyhow::Result<()> {
    use tokio_util::sync::CancellationToken;
    for open in [true, false] {
        let dir = tempfile::tempdir()?;
        let gate = Arc::new(NetworkGate::default());
        let entered = CancellationToken::new();
        let dropped = CancellationToken::new();
        let started = entered.clone();
        let stopped = dropped.clone();
        assert!(gate.set_resolver(move |_| {
            let guard = stopped.clone().drop_guard();
            let started = started.clone();
            async move {
                let _guard = guard;
                started.cancel();
                std::future::pending().await
            }
        }));
        if open {
            assert!(gate.open(gate.close()));
        }
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                network_gate: Some(gate.clone()),
                ..local_session()
            },
        )
        .await?;
        let hash = Id20::new([5; 20]);
        let magnet = Magnet::from_id20(hash, vec!["http://tracker.invalid/announce".into()], None)
            .to_string();
        let mut add = session.add_torrent(AddTorrent::from_url(magnet.clone()), None);
        ensure!(futures::poll!(&mut add).is_pending());
        if open {
            timeout(TIMEOUT, entered.cancelled()).await?;
        }
        // Stop must not depend on the caller polling or dropping add.
        let stopped = timeout(Duration::from_secs(2), session.stop()).await;
        let canceled = timeout(QUIET, &mut add).await;
        drop(add);
        if stopped.is_err() {
            gate.close();
            timeout(TIMEOUT, session.stop()).await?;
        }
        stopped?;
        ensure!(canceled?.is_err());
        ensure!(dropped.is_cancelled() == open);
        ensure!(session.get(TorrentIdOrHash::Hash(hash)).is_none());
        ensure!(
            session
                .add_torrent(AddTorrent::from_url(magnet), None)
                .await
                .is_err()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gated_pause_and_delete_join_the_torrents_isolated_jobs() -> anyhow::Result<()> {
    check_transport_drain(Drain::Pause).await?;
    check_transport_drain(Drain::Delete).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_joins_isolated_job_after_abandoned_pause() -> anyhow::Result<()> {
    check_transport_drain(Drain::AbandonPause).await
}

#[derive(Clone, Copy)]
enum Drain {
    Pause,
    Delete,
    AbandonPause,
}

async fn check_transport_drain(drain: Drain) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(NetworkGate::default());
    assert!(gate.open(gate.close()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate.clone()),
            disable_trackers: true,
            ..local_session()
        },
    )
    .await?;
    let result = hold_transport(&session, gate, drain).await;
    timeout(TIMEOUT, session.stop()).await?;
    result
}

async fn hold_transport(
    session: &Arc<Session>,
    gate: Arc<NetworkGate>,
    drain: Drain,
) -> anyhow::Result<()> {
    let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
    let handle = session
        .add_torrent(AddTorrent::from_bytes(bytes), None)
        .await?
        .into_handle()
        .context("missing registration")?;
    timeout(TIMEOUT, handle.wait_until_initialized()).await??;
    let live = handle.live().context("expected a live torrent")?;
    let (started, entered) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let worker = gate.clone();
    live.spawn(tracing::Span::none(), "held transport", async move {
        let _ = NetworkGate::transport(Some(&worker), async move {
            tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
            })
            .await
            .unwrap();
        })
        .await;
        Ok(())
    });
    timeout(TIMEOUT, entered).await??;
    let mut stop = Box::pin(async {
        if matches!(drain, Drain::Delete) {
            session
                .delete(TorrentIdOrHash::Id(handle.id()), false)
                .await
        } else {
            session.pause(&handle).await
        }
    });
    tokio::select! {
        biased;
        result = &mut stop => anyhow::bail!("returned before the transport drained: {result:?}"),
        cancelled = timeout(TIMEOUT, live.wait_for_cancellation()) => cancelled?,
    }
    // Let the outer task exit. Only its isolated job remains.
    timeout(TIMEOUT, async {
        while live.workers.len() > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    ensure!(live.workers.is_closed() && !live.workers.is_empty());
    if matches!(drain, Drain::AbandonPause) {
        // Release the lifecycle mutex while the transport is still held.
        // Deletion must join the drain even though pause changed the state.
        drop(stop);
        ensure!(handle.is_paused());
        let removal = session.delete(TorrentIdOrHash::Id(handle.id()), false);
        tokio::pin!(removal);
        let pending = futures::poll!(&mut removal).is_pending();
        release.send(())?;
        ensure!(pending, "deletion overtook the abandoned pause drain");
        timeout(TIMEOUT, removal).await??;
        ensure!(session.unpause(&handle).await.is_err());
    } else {
        release.send(())?;
        timeout(TIMEOUT, stop).await??;
    }
    ensure!(live.workers.is_empty());
    ensure!(gate.generation() & 1 == 1);
    anyhow::Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_gate_cancels_pending_tracker_dns_without_an_os_fallback() -> anyhow::Result<()> {
    use tokio_util::sync::CancellationToken;
    let gate = Arc::new(NetworkGate::default());
    let entered = CancellationToken::new();
    let dropped = CancellationToken::new();
    let started = entered.clone();
    let stopped = dropped.clone();
    assert!(gate.set_resolver(move |name| {
        let started = started.clone();
        let guard = stopped.clone().drop_guard();
        async move {
            let _guard = guard;
            assert_eq!(name, "tracker.invalid");
            started.cancel();
            std::future::pending().await
        }
    }));
    assert!(gate.open(gate.close()));
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate.clone()),
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        let bytes = fixture(true, &Url::parse("http://tracker.invalid/announce")?, None);
        session
            .add_torrent(AddTorrent::from_bytes(bytes), None)
            .await?;
        entered.cancelled().await;
        gate.close();
        gate.wait_drained().await;
        ensure!(dropped.is_cancelled());
        anyhow::Ok(())
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}
