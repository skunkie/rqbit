// SPDX-FileCopyrightText: 2021 Igor Katson
// SPDX-FileCopyrightText: 2026 TorrPlay
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceling_an_initializing_torrent_does_not_keep_the_session_alive() -> anyhow::Result<()> {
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
async fn shutdown_ignores_retained_pause_and_delete_futures() -> anyhow::Result<()> {
    for delete in [false, true] {
        let dir = tempfile::tempdir()?;
        let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
        assert!(gate.open(gate.close()));
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                network_gate: Some(gate),
                disable_trackers: true,
                ..local_session()
            },
        )
        .await?;
        let result = timeout(TIMEOUT, async {
            let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
            let handle = session
                .add_torrent(AddTorrent::from_bytes(bytes), None)
                .await?
                .into_handle()
                .context("missing registration")?;
            handle.wait_until_initialized().await?;
            let held = handle.workers.token();
            let mut operation = Box::pin(async {
                if delete {
                    session
                        .delete(TorrentIdOrHash::Id(handle.id()), false)
                        .await
                } else {
                    session.pause(&handle).await
                }
            });
            ensure!(futures::poll!(&mut operation).is_pending());
            drop(held);
            // Nothing polls operation until shutdown has joined all workers.
            timeout(Duration::from_secs(1), session.stop())
                .await
                .context("shutdown waited for caller polling")?;
            ensure!(handle.workers.is_empty());
            ensure!(operation.await.is_err());
            ensure!(session.get(TorrentIdOrHash::Id(handle.id())).is_some());
            ensure!(session.unpause(&handle).await.is_err());
            anyhow::Ok(())
        })
        .await;
        timeout(TIMEOUT, session.stop()).await?;
        result??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_interrupts_tracker_in_uncollected_magnet_result() -> anyhow::Result<()> {
    use tokio::io::AsyncReadExt;
    use tokio_util::sync::CancellationToken;
    struct Ready(CancellationToken);
    impl std::task::Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.cancel();
        }
    }
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer = listener.local_addr()?;
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker = Url::parse(&format!("http://{}/announce", http.local_addr()?))?;
    let bytes = fixture(false, &tracker, None);
    let parsed = torrent_from_bytes(&bytes).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let hash = parsed.info_hash;
    let info = parsed.info.raw_bytes.0.to_vec();
    let magnet = Magnet::from_id20(hash, vec![tracker.to_string()], None).to_string();
    let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
    let revision = gate.close();
    assert!(gate.open(revision));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate.clone()),
            ..local_session()
        },
    )
    .await?;
    let mut add = session.add_torrent(
        AddTorrent::from_url(magnet),
        Some(AddTorrentOptions {
            initial_peers: Some(vec![peer]),
            ..Default::default()
        }),
    );
    // The join handle wakes this caller only when the lookup task
    // returns. Keep the completed result alive without collecting it.
    let ready = CancellationToken::new();
    let waker = std::task::Waker::from(Arc::new(Ready(ready.clone())));
    let (release, waiting) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let seeder = tokio::spawn(async move {
        waiting.await?;
        serve_metadata(listener, hash, info, stopped).await
    });
    let result = timeout(TIMEOUT, async {
        ensure!(
            add.as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        let (socket, _) = http.accept().await?;
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        loop {
            line.clear();
            ensure!(socket.read_line(&mut line).await? > 0);
            if line == "\r\n" {
                break;
            }
        }
        ensure!(!ready.is_cancelled());
        release
            .send(())
            .map_err(|_| anyhow::anyhow!("metadata peer stopped"))?;
        ready.cancelled().await;
        ensure!(session.get(TorrentIdOrHash::Hash(hash)).is_none());
        timeout(Duration::from_secs(1), session.stop())
            .await
            .context("uncollected lookup held the tracker")?;
        ensure!(socket.read(&mut [0; 1]).await? == 0);
        ensure!(
            gate.current(revision | 1),
            "shutdown changed the shared admission policy"
        );
        ensure!((&mut add).await.is_err());
        anyhow::Ok(())
    })
    .await;
    drop(add);
    gate.close();
    timeout(TIMEOUT, session.stop()).await?;
    let _ = stop.send(());
    timeout(TIMEOUT, seeder).await???;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completion_waiter_follows_resume_and_file_selection() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            disable_trackers: true,
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
        let handle = session
            .add_torrent(AddTorrent::from_bytes(bytes), None)
            .await?
            .into_handle()
            .context("missing handle")?;
        handle.wait_until_initialized().await?;
        let mut waiting = handle.wait_until_completed();
        ensure!(futures::poll!(&mut waiting).is_pending());
        session.pause(&handle).await?;
        ensure!(futures::poll!(&mut waiting).is_pending());
        session.unpause(&handle).await?;
        ensure!(futures::poll!(&mut waiting).is_pending());
        session
            .update_only_files(&handle, &Default::default())
            .await?;
        ensure!(handle.stats().finished);
        // Reselect the missing file before the waiter consumes the notification.
        session.update_only_files(&handle, &[0].into()).await?;
        ensure!(!handle.stats().finished);
        ensure!(
            futures::poll!(&mut waiting).is_pending(),
            "a stale completion notification satisfied the new selection"
        );
        session
            .update_only_files(&handle, &Default::default())
            .await?;
        waiting.await
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test]
async fn shutdown_interrupts_waiters_during_initial_check() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(dir.path().into(), local_session()).await?;
    let semaphore = &session.concurrent_initialize_semaphore;
    let hold = semaphore
        .acquire_many(semaphore.available_permits().try_into()?)
        .await?;
    let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
    let handle = session
        .add_torrent(AddTorrent::from_bytes(bytes), None)
        .await?
        .into_handle()
        .context("missing handle")?;
    let mut initialized = handle.wait_until_initialized();
    let mut completed = handle.wait_until_completed();
    ensure!(futures::poll!(&mut initialized).is_pending());
    ensure!(futures::poll!(&mut completed).is_pending());
    // A queued check must not require a permit to observe shutdown.
    timeout(TIMEOUT, session.stop()).await?;
    drop(hold);
    ensure!(timeout(TIMEOUT, initialized).await?.is_err());
    ensure!(timeout(TIMEOUT, completed).await?.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_delete_reserves_the_registration_until_retry_drains_it() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
    assert!(gate.open(gate.close()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate),
            disable_trackers: true,
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
        let add = || {
            session.add_torrent(
                AddTorrent::from_bytes(bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
        };
        let handle = add().await?.into_handle().context("missing registration")?;
        handle.wait_until_initialized().await?;
        let held = handle.workers.token();
        let id = handle.id();
        {
            let mut deleting = Box::pin(session.delete(TorrentIdOrHash::Id(id), false));
            ensure!(futures::poll!(&mut deleting).is_pending());
            ensure!(
                session.get(TorrentIdOrHash::Id(id)).is_some(),
                "lost draining ID"
            );
            ensure!(Arc::ptr_eq(&handle, &add().await?.into_handle().unwrap()));
        }
        ensure!(handle.is_paused());
        let mut waiting = handle.wait_until_completed();
        ensure!(futures::poll!(&mut waiting).is_pending());
        let mut retry = Box::pin(session.delete(TorrentIdOrHash::Hash(handle.info_hash()), false));
        ensure!(futures::poll!(&mut retry).is_pending());
        // An admitted check may still be writing after peer workers drain.
        let checking = handle.checks.token();
        drop(held);
        handle.workers.wait().await;
        ensure!(futures::poll!(&mut retry).is_pending());
        ensure!(session.get(TorrentIdOrHash::Id(id)).is_some());
        drop(checking);
        retry.await?;
        ensure!(waiting.await.is_err());
        ensure!(session.get(TorrentIdOrHash::Id(id)).is_none());
        let replacement = add().await?.into_handle().context("missing replacement")?;
        ensure!(!Arc::ptr_eq(&replacement, &handle));
        ensure!(session.unpause(&handle).await.is_err());
        anyhow::Ok(())
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fatal_recovery_waits_for_the_failed_generation() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
    assert!(gate.open(gate.close()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate),
            disable_trackers: true,
            ..local_session()
        },
    )
    .await?;
    let result = timeout(TIMEOUT, async {
        let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(bytes),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing torrent")?;
        handle.wait_until_initialized().await?;
        let live = handle.live().context("expected live state")?;
        let mut waiting = handle.wait_until_completed();
        ensure!(futures::poll!(&mut waiting).is_pending());
        let held = live.workers.token();
        ensure!(
            live.on_fatal_error(anyhow::anyhow!("fixture storage failure"))
                .is_err()
        );
        live.wait_for_cancellation().await;
        while handle.live().is_some() {
            tokio::task::yield_now().await;
        }
        ensure!(waiting.await.is_err());
        ensure!(handle.wait_until_initialized().await.is_err());
        let mut resume = Box::pin(session.unpause(&handle));
        ensure!(
            futures::poll!(&mut resume).is_pending(),
            "restarted before cleanup"
        );
        ensure!(handle.live().is_none());
        drop(held);
        resume.await?;
        handle.wait_until_initialized().await?;
        ensure!(!Arc::ptr_eq(
            &live,
            &handle.live().context("restart failed")?
        ));
        anyhow::Ok(())
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_drains_tracker_started_before_magnet_metadata_arrived() -> anyhow::Result<()> {
    use tokio_util::sync::CancellationToken;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer = listener.local_addr()?;
    let tracker = Url::parse("http://tracker.invalid/announce")?;
    let bytes = fixture(false, &tracker, None);
    let parsed = torrent_from_bytes(&bytes).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let hash = parsed.info_hash;
    let info = parsed.info.raw_bytes.0.to_vec();
    let magnet = Magnet::from_id20(hash, vec![tracker.to_string()], None).to_string();
    let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
    let entered = CancellationToken::new();
    let release = CancellationToken::new();
    let held = release.clone();
    let started = entered.clone();
    assert!(gate.set_resolver(move |_| {
        let held = held.clone();
        let started = started.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                started.cancel();
                tokio::runtime::Handle::current().block_on(held.cancelled());
            })
            .await
            .unwrap();
            std::future::pending().await
        }
    }));
    assert!(gate.open(gate.close()));
    let dir = tempfile::tempdir()?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            network_gate: Some(gate),
            ..local_session()
        },
    )
    .await?;
    let (stop, stopped) = oneshot::channel();
    let seeder = tokio::spawn(async move {
        timeout(TIMEOUT, entered.cancelled()).await?;
        serve_metadata(listener, hash, info, stopped).await
    });
    let result = timeout(TIMEOUT, async {
        // Hold initialization so the only possible worker at pause
        // is the tracker carried over from metadata retrieval.
        let semaphore = &session.concurrent_initialize_semaphore;
        let _hold = semaphore
            .acquire_many(semaphore.available_permits().try_into()?)
            .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_url(magnet),
                Some(AddTorrentOptions {
                    initial_peers: Some(vec![peer]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing magnet")?;
        let pause = session.pause(&handle);
        tokio::pin!(pause);
        ensure!(
            futures::poll!(&mut pause).is_pending(),
            "pause lost the lookup transport"
        );
        release.cancel();
        pause.await
    })
    .await;
    release.cancel();
    timeout(TIMEOUT, session.stop()).await?;
    let _ = stop.send(());
    timeout(TIMEOUT, seeder).await???;
    result?
}
