// SPDX-FileCopyrightText: 2021 Igor Katson
// SPDX-FileCopyrightText: 2026 TorrPlay
// SPDX-License-Identifier: Apache-2.0

use super::*;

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
async fn resuming_public_magnet_during_initial_check_keeps_tracker_discovery() -> anyhow::Result<()>
{
    verify_magnet(false, MagnetStart::ResumeDuringCheck).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeating_start_during_initial_check_keeps_the_magnet_lookup_stream() -> anyhow::Result<()>
{
    verify_magnet(false, MagnetStart::RepeatStartDuringCheck).await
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_udp_is_skipped_on_private_start_and_resume() -> anyhow::Result<()> {
    let mut http = Tracker::start(None, None).await?;
    let bytes = fixture(
        true,
        &Url::parse("udp://127.0.0.1:9/announce")?,
        Some(&http.url),
    );
    let dir = tempfile::tempdir()?;
    let gate = Arc::new(librqbit_core::spawn_utils::NetworkGate::default());
    assert!(gate.open(gate.close()));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            no_udp_client: true,
            network_gate: Some(gate.clone()),
            ..local_session()
        },
    )
    .await?;
    let result = async {
        let handle = session.add_torrent(AddTorrent::from_bytes(bytes), None)
            .await?.into_handle().context("private upload was not added")?;
        http.next_announce().await?;
        let live = handle.live().context("torrent is live")?;
        let token = live.workers.token();
        let paused = session.pause(&handle);
        tokio::pin!(paused);
        tokio::select! {
            biased;
            result = &mut paused => anyhow::bail!("pause returned with a worker still active: {result:?}"),
            cancelled = timeout(TIMEOUT, live.wait_for_cancellation()) => cancelled?,
        }
        ensure!(live.workers.is_closed());
        drop(token);
        timeout(TIMEOUT, paused).await??;
        session.unpause(&handle).await?;
        http.next_announce().await?;
        anyhow::Ok(())
    }.await;
    gate.close();
    timeout(TIMEOUT, session.stop()).await?;
    http.stop().await?;
    result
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
                    trackers: include_torrent_extra.then(|| vec![torrent_extra.url.to_string()]),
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
