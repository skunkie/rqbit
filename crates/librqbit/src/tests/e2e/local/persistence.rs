// SPDX-FileCopyrightText: 2021 Igor Katson
// SPDX-FileCopyrightText: 2026 TorrPlay
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::session_persistence::json::{STORE_BARRIER, StoreBarrier, StorePoint};
use RegistrationScenario::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skipped_restore_reserves_id_and_hash_before_creating_storage() -> anyhow::Result<()> {
    let tracker = Url::parse("http://127.0.0.1:9/announce")?;
    let original = fixture(true, &tracker, None);
    let other = fixture(false, &tracker, None);
    let hash = torrent_from_bytes(&original)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?
        .info_hash;
    for swapped in [false, true] {
        let dir = tempfile::tempdir()?;
        let sidecar = dir.path().join(format!("{hash:?}.torrent"));
        let folder = dir.path().join("old");
        let db = dir.path().join("session.json");
        let row = serde_json::json!({"torrents":{"42":{
            "info_hash":hash.as_string(), "trackers":[tracker.as_str()],
            "output_folder":folder, "only_files":null,"is_paused":true
        }}});
        tokio::fs::write(&db, serde_json::to_vec(&row)?).await?;
        if swapped {
            tokio::fs::write(&sidecar, &other).await?;
        }
        let open = || {
            Session::new_with_opts(
                dir.path().into(),
                SessionOptions {
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(dir.path().into()),
                    }),
                    disable_trackers: true,
                    ..local_session()
                },
            )
        };
        let session = timeout(TIMEOUT, open()).await??;
        let empty = session.get(TorrentIdOrHash::Id(42)).is_none();
        let mut rejected = true;
        for (bytes, preferred_id) in [(&original, None), (&other, Some(42))] {
            rejected &= session
                .add_torrent(
                    AddTorrent::from_bytes(bytes.clone()),
                    Some(AddTorrentOptions {
                        preferred_id,
                        paused: true,
                        overwrite: true,
                        output_folder: Some(dir.path().join("new").display().to_string()),
                        ..Default::default()
                    }),
                )
                .await
                .is_err();
        }
        timeout(TIMEOUT, session.stop()).await?;
        assert!(empty && rejected);
        assert!(!folder.exists() && !dir.path().join("new").exists());
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&tokio::fs::read(db).await?)?,
            row
        );
        if swapped {
            assert_eq!(tokio::fs::read(&sidecar).await?, other);
        } else {
            assert!(!sidecar.exists());
        }
        tokio::fs::write(&sidecar, &original).await?;
        let reopened = timeout(TIMEOUT, open()).await??;
        let handle = reopened.get(TorrentIdOrHash::Id(42));
        timeout(TIMEOUT, reopened.stop()).await?;
        assert_eq!(handle.context("restore after repair")?.info_hash(), hash);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_skips_unverified_legacy_trackers_and_loads_other_torrents() -> anyhow::Result<()> {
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
        drop(live.lifecycle.lock().await);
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
async fn fastresume_shutdown_joins_flusher_with_retained_delete() -> anyhow::Result<()> {
    fastresume_shutdown(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fastresume_shutdown_flushes_paused_torrent() -> anyhow::Result<()> {
    fastresume_shutdown(false).await
}

async fn fastresume_shutdown(deleting: bool) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    let barrier = StoreBarrier {
        point: Some(StorePoint::Unlink),
        entered: Default::default(),
        release: Default::default(),
    };
    let session = STORE_BARRIER
        .scope(
            barrier.clone(),
            Session::new_with_opts(
                dir.path().into(),
                SessionOptions {
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(folder.clone()),
                    }),
                    fastresume: true,
                    disable_trackers: true,
                    ..local_session()
                },
            ),
        )
        .await?;
    let result = timeout(TIMEOUT, async {
        let tracker = Url::parse("http://127.0.0.1:9/announce")?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(fixture(true, &tracker, None)),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing original")?;
        handle.wait_until_initialized().await?;
        let bitfield = folder.join(format!("{:?}.bitv", handle.info_hash()));
        ensure!(tokio::fs::read(&bitfield).await? == [0]);
        // A dirty snapshot must reach disk even while the handle survives stop.
        handle.with_quiesced_state_mut(|state| {
            let crate::ManagedTorrentState::Paused(paused) = state else {
                panic!("expected a paused torrent");
            };
            paused
                .chunk_tracker
                .get_have_pieces_mut()
                .as_slice_mut()
                .set(0, true);
        });
        let mut deletion = Box::pin(session.delete(handle.id().into(), false));
        if deleting {
            tokio::select! {
                biased;
                _ = barrier.entered.notified() => (),
                result = &mut deletion => anyhow::bail!("delete passed barrier: {result:?}"),
            }
        }
        barrier.release.cancel();
        timeout(Duration::from_secs(1), session.stop())
            .await
            .context("stop waited for the bitfield sender")?;
        if deleting {
            let sidecar = bitfield.with_extension("torrent");
            tokio::fs::write(&sidecar, b"replacement").await?;
            tokio::fs::write(&bitfield, [1]).await?;
            deletion.await?;
            assert_eq!(tokio::fs::read(sidecar).await?, b"replacement");
            assert_eq!(tokio::fs::read(bitfield).await?, [1]);
        } else {
            ensure!(
                tokio::fs::read(&bitfield).await? == [0x80],
                "missing final snapshot"
            );
        }
        anyhow::Ok(())
    })
    .await;
    barrier.release.cancel();
    let stopped = timeout(TIMEOUT, session.stop()).await;
    result??;
    stopped?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_add_during_delete_keeps_distinct_handles() -> anyhow::Result<()> {
    json_add_with_reserved_id(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_add_after_canceled_delete_keeps_distinct_handles() -> anyhow::Result<()> {
    json_add_with_reserved_id(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_json_delete_cannot_restore_a_row_without_metadata() -> anyhow::Result<()> {
    partial_json_delete(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_json_delete_allows_retry_by_hash_and_readd() -> anyhow::Result<()> {
    partial_json_delete(true).await
}

async fn partial_json_delete(retry: bool) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    let start = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                fastresume: false,
                disable_trackers: true,
                ..local_session()
            },
        )
    };
    let session = start().await?;
    let result = timeout(TIMEOUT, async {
        let tracker = Url::parse("http://127.0.0.1:9/announce")?;
        let add = || {
            session.add_torrent(
                AddTorrent::from_bytes(fixture(true, &tracker, None)),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    ..Default::default()
                }),
            )
        };
        let handle = add().await?.into_handle().context("missing registration")?;
        handle.wait_until_initialized().await?;
        let mut waiting = handle.wait_until_completed();
        ensure!(futures::poll!(&mut waiting).is_pending());
        let id = TorrentIdOrHash::Id(handle.id());
        let hash = TorrentIdOrHash::Hash(handle.info_hash());
        let base = folder.join(format!("{:?}", handle.info_hash()));
        let bitfield = base.with_extension("bitv");
        ensure!(base.with_extension("torrent").is_file());
        // The first unlink succeeds, but the second path is a directory.
        tokio::fs::create_dir(&bitfield).await?;
        ensure!(session.delete(id, false).await.is_err());
        ensure!(waiting.await.is_err());
        ensure!(!base.with_extension("torrent").exists());
        ensure!(session.get(hash).is_some());
        let selection = [0].into_iter().collect();
        if retry {
            ensure!(
                session.unpause(&handle).await.is_err(),
                "resumed a partially deleted torrent"
            );
        }
        ensure!(
            session
                .update_only_files(&handle, &selection)
                .await
                .is_err(),
            "file selection recreated the deleted row"
        );
        ensure!(session.pause(&handle).await.is_err());
        ensure!(handle.clone().stream(0).await.is_err());
        ensure!(handle.wait_until_completed().await.is_err());
        ensure!(handle.invalidate_pieces(&[]).is_err());
        ensure!(
            add().await.is_err(),
            "duplicate add returned an incomplete registration"
        );
        tokio::fs::remove_dir(&bitfield).await?;
        if retry {
            session.delete(hash, false).await?;
            ensure!(session.get(id).is_none());
            let replacement = add().await?.into_handle().context("missing replacement")?;
            replacement.wait_until_initialized().await?;
            ensure!(!Arc::ptr_eq(&handle, &replacement));
            ensure!(base.with_extension("torrent").is_file());
        }
        anyhow::Ok(hash)
    })
    .await;
    timeout(TIMEOUT, session.stop()).await?;
    drop(session);
    let hash = result??;
    // Check the row itself too. An offline magnet restore can silently fail.
    let json: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
    ensure!(json["torrents"].as_object().context("missing rows")?.len() == usize::from(retry));
    let reopened = timeout(TIMEOUT, start()).await??;
    let restored = reopened.get(hash).is_some();
    timeout(TIMEOUT, reopened.stop()).await?;
    ensure!(restored == retry, "unexpected offline restore");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_delete_retry_persists_removal_before_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    let start = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                disable_trackers: true,
                ..local_session()
            },
        )
    };
    let barrier = StoreBarrier {
        point: Some(StorePoint::Removed),
        entered: Default::default(),
        release: Default::default(),
    };
    let session = STORE_BARRIER.scope(barrier.clone(), start()).await?;
    let result = timeout(TIMEOUT, async {
        let tracker = Url::parse("http://127.0.0.1:9/announce")?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(fixture(true, &tracker, None)),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing original")?;
        handle.wait_until_initialized().await?;
        let id = TorrentIdOrHash::Id(handle.id());
        let tmp = folder.join("session.json.tmp");
        tokio::fs::create_dir(&tmp).await?;
        tokio::select! {
            biased;
            _ = barrier.entered.notified() => (),
            result = session.delete(id, false) =>
                anyhow::bail!("delete passed removal: {result:?}"),
        }
        barrier.release.cancel();
        ensure!(
            session
                .update_only_files(&handle, &[0].into_iter().collect())
                .await
                .is_err(),
            "canceled deletion allowed a metadata write"
        );
        // A failed flush must leave the registration available for retry.
        ensure!(
            session.delete(id, false).await.is_err(),
            "flush failure hidden"
        );
        ensure!(session.get(id).is_some());
        tokio::fs::remove_dir(&tmp).await?;
        session.delete(id, false).await?;
        anyhow::Ok(id)
    })
    .await;
    barrier.release.cancel();
    timeout(TIMEOUT, session.stop()).await?;
    drop(session);
    let id = result??;
    let reopened = start().await?;
    let restored = reopened.get(id).is_some();
    timeout(TIMEOUT, reopened.stop()).await?;
    ensure!(!restored, "deleted torrent returned on restart");
    let json: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
    ensure!(
        json["torrents"]
            .as_object()
            .is_some_and(|rows| rows.is_empty()),
        "stale JSON row"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_add_commits_once_and_delete_joins_initial_bitfield() -> anyhow::Result<()> {
    for point in [BeforeInsert, AfterInsert, Bitfield, FailedFlush] {
        json_registration_at(point).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_delete_serializes_unlink_with_retry_and_shutdown() -> anyhow::Result<()> {
    json_registration_at(Unlink).await?;
    json_registration_at(StopDuringUnlink).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gated_restore_rejects_missing_metadata_before_network_admission() -> anyhow::Result<()> {
    json_registration_at(MissingMetadata).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unrelated_insert_retries_failed_pause_on_restart() -> anyhow::Result<()> {
    json_registration_at(FailedPauseFlush).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_reports_live_state_when_metadata_flush_fails() -> anyhow::Result<()> {
    json_registration_at(FailedResumeFlush).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_joins_metadata_and_delete_without_polling_either_waiter() -> anyhow::Result<()> {
    for change in [Pause, Resume, Selection] {
        json_registration_at(change).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_add_result_agrees_with_restart_during_shutdown() -> anyhow::Result<()> {
    json_registration_at(CommitDuringShutdown).await?;
    json_registration_at(FailedCommitDuringShutdown).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restoring_existing_rows_does_not_write_the_database_or_sidecars() -> anyhow::Result<()> {
    json_registration_at(ReadOnlyRestore).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_restore_leaves_the_original_snapshot_for_immediate_reopen() -> anyhow::Result<()>
{
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    tokio::fs::create_dir(&folder).await?;
    let source = Url::parse("http://127.0.0.1:9/announce")?;
    let bytes = fixture(true, &source, None);
    let hash = torrent_from_bytes(&bytes)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?
        .info_hash;
    tokio::fs::write(folder.join(format!("{hash:?}.torrent")), bytes).await?;
    let bitfield = folder.join(format!("{hash:?}.bitv"));
    // A legacy row needs a tracker repair only after successful startup.
    let original = serde_json::to_vec_pretty(&serde_json::json!({"torrents":{"1":{
        "info_hash": hash.as_string(), "trackers": [], "output_folder":dir.path(),
        "only_files":null, "is_paused":true
    }}}))?;
    let path = folder.join("session.json");
    tokio::fs::write(&path, &original).await?;
    let start = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                fastresume: true,
                disable_trackers: true,
                ..local_session()
            },
        )
    };
    let barrier = StoreBarrier {
        point: Some(StorePoint::Restore),
        entered: Default::default(),
        release: Default::default(),
    };
    let mut restoring = Box::pin(STORE_BARRIER.scope(barrier.clone(), start()));
    tokio::select! {
        held = timeout(TIMEOUT, barrier.entered.notified()) => held?,
        _ = &mut restoring => anyhow::bail!("restore did not reach publication"),
    }
    // Keep startup suspended long enough for an incorrectly admitted check
    // to publish its bitfield. The same row must initialize on a clean reopen.
    let premature = timeout(QUIET, async {
        while !bitfield.exists() && !bitfield.with_extension("bitv.tmp").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    drop(restoring);
    ensure!(
        premature.is_err(),
        "restored check started before startup committed"
    );
    assert_eq!(tokio::fs::read(&path).await?, original);
    let reopened = timeout(TIMEOUT, start()).await??;
    let restored = timeout(TIMEOUT, async {
        let handle = reopened
            .get(TorrentIdOrHash::Hash(hash))
            .context("missing restored torrent")?;
        handle.wait_until_initialized().await
    })
    .await;
    let added = timeout(
        TIMEOUT,
        reopened.add_torrent(
            AddTorrent::from_bytes(fixture(false, &source, None)),
            Some(AddTorrentOptions {
                paused: true,
                overwrite: true,
                ..Default::default()
            }),
        ),
    )
    .await;
    timeout(TIMEOUT, reopened.stop()).await?;
    restored??;
    ensure!(bitfield.is_file());
    let id = added??.into_handle().context("replacement missing")?.id();
    let db: serde_json::Value = serde_json::from_slice(&tokio::fs::read(path).await?)?;
    assert!(db["torrents"].get(id.to_string()).is_some());
    assert_eq!(db["torrents"]["1"]["trackers_are_source_urls"], true);
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegistrationScenario {
    BeforeInsert,
    AfterInsert,
    Bitfield,
    FailedFlush,
    Unlink,
    StopDuringUnlink,
    MissingMetadata,
    FailedPauseFlush,
    FailedResumeFlush,
    Pause,
    Resume,
    Selection,
    CommitDuringShutdown,
    FailedCommitDuringShutdown,
    ReadOnlyRestore,
}

impl RegistrationScenario {
    fn store_point(self) -> Option<StorePoint> {
        match self {
            BeforeInsert => Some(StorePoint::BeforeInsert),
            AfterInsert | CommitDuringShutdown | FailedCommitDuringShutdown => {
                Some(StorePoint::AfterInsert)
            }
            Bitfield => Some(StorePoint::Bitfield),
            Unlink | StopDuringUnlink => Some(StorePoint::Unlink),
            Pause | Resume | Selection => Some(StorePoint::Metadata),
            FailedFlush | FailedPauseFlush | FailedResumeFlush | MissingMetadata
            | ReadOnlyRestore => None,
        }
    }
}

async fn json_registration_at(scenario: RegistrationScenario) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    let start = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                fastresume: true,
                disable_trackers: true,
                ..local_session()
            },
        )
    };
    let barrier = StoreBarrier {
        point: scenario.store_point(),
        entered: Default::default(),
        release: Default::default(),
    };
    let session = STORE_BARRIER.scope(barrier.clone(), start()).await?;
    let result = timeout(TIMEOUT, async {
        let tracker = Url::parse("http://127.0.0.1:9/announce")?;
        let add = |id, private| {
            session.add_torrent(
                AddTorrent::from_bytes(fixture(private, &tracker, None)),
                Some(AddTorrentOptions {
                    paused: !matches!(scenario, Pause | FailedPauseFlush),
                    overwrite: true,
                    preferred_id: Some(id),
                    ..Default::default()
                }),
            )
        };
        let id = TorrentIdOrHash::Id(42);
        match scenario {
            FailedPauseFlush => {
                let handle = add(42, true).await?.into_handle().context("missing A")?;
                handle.wait_until_initialized().await?;
                let tmp = folder.join("session.json.tmp");
                tokio::fs::create_dir(&tmp).await?;
                session.pause(&handle).await?;
                ensure!(handle.is_paused());
                tokio::fs::remove_dir(tmp).await?;
                let b = add(43, false).await?.into_handle().context("missing B")?;
                b.wait_until_initialized().await?;
            }
            FailedResumeFlush => {
                let handle = add(42, true).await?.into_handle().context("missing A")?;
                handle.wait_until_initialized().await?;
                let tmp = folder.join("session.json.tmp");
                tokio::fs::create_dir(&tmp).await?;
                session.unpause(&handle).await?;
                assert!(handle.live().is_some());
                tokio::fs::remove_dir(tmp).await?;
                let db: serde_json::Value =
                    serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
                assert_eq!(db["torrents"]["42"]["is_paused"], true);
                session.pause(&handle).await?;
                session.unpause(&handle).await?;
                let db: serde_json::Value =
                    serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
                assert_eq!(db["torrents"]["42"]["is_paused"], false);
            }
            Pause | Resume | Selection => {
                let a = add(42, true).await?.into_handle().context("missing A")?;
                a.wait_until_initialized().await?;
                let b = add(43, false).await?.into_handle().context("missing B")?;
                b.wait_until_initialized().await?;
                let files = [0].into_iter().collect();
                let mut update = Box::pin(async {
                    match scenario {
                        Pause => session.pause(&a).await,
                        Resume => session.unpause(&a).await,
                        _ => session.update_only_files(&a, &files).await,
                    }
                });
                tokio::select! {
                    _ = barrier.entered.notified() => (),
                    result = &mut update => anyhow::bail!("metadata not held: {result:?}"),
                }
                let mut deleting = Box::pin(session.delete(b.id().into(), false));
                while b.ensure_not_deleting().is_ok() {
                    ensure!(futures::poll!(&mut deleting).is_pending());
                    tokio::task::yield_now().await;
                }
                let mut stopping = Box::pin(session.stop());
                ensure!(futures::poll!(&mut stopping).is_pending());
                barrier.release.cancel();
                stopping.await;
                ensure!(session.get(b.id().into()).is_none());
                update.await?;
                deleting.await?;
                let db: serde_json::Value =
                    serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
                let row = &db["torrents"]["42"];
                assert_eq!(row["is_paused"], scenario != Resume);
                if scenario == Selection {
                    assert_eq!(row["only_files"], serde_json::json!([0]));
                }
            }
            CommitDuringShutdown | FailedCommitDuringShutdown => {
                let mut adding = add(42, true);
                tokio::select! {
                    _ = barrier.entered.notified() => (),
                    _ = &mut adding => anyhow::bail!("store not held"),
                }
                let fail = scenario == FailedCommitDuringShutdown;
                let tmp = folder.join("session.json.tmp");
                if fail {
                    tokio::fs::create_dir(&tmp).await?;
                }
                let mut stopping = Box::pin(session.stop());
                ensure!(futures::poll!(&mut stopping).is_pending());
                barrier.release.cancel();
                stopping.await;
                if fail {
                    ensure!(adding.await.is_err());
                    tokio::fs::remove_dir(tmp).await?;
                } else {
                    let response = adding.await?;
                    let crate::AddTorrentResponse::Added(42, handle) = response else {
                        anyhow::bail!("committed add missing")
                    };
                    ensure!(handle.wait_until_initialized().await.is_err());
                }
                ensure!(add(43, false).await.is_err());
            }
            ReadOnlyRestore => {
                let old = add(42, true)
                    .await?
                    .into_handle()
                    .context("missing original")?;
                old.wait_until_initialized().await?;
                // Even an attempted rewrite fails. Restoration should only read.
                tokio::fs::create_dir(folder.join("session.json.tmp")).await?;
                tokio::fs::create_dir(folder.join(format!("{:?}.torrent.tmp", old.info_hash())))
                    .await?;
            }
            MissingMetadata => {
                let old = add(42, false)
                    .await?
                    .into_handle()
                    .context("missing torrent")?;
                old.wait_until_initialized().await?;
                tokio::fs::remove_file(folder.join(format!("{:?}.torrent", old.info_hash())))
                    .await?;
            }
            Unlink | StopDuringUnlink => {
                let old = add(42, true)
                    .await?
                    .into_handle()
                    .context("missing torrent")?;
                old.wait_until_initialized().await?;
                let mut deletion = Box::pin(session.delete(id, false));
                tokio::select! {
                    _ = barrier.entered.notified() => (),
                    _ = &mut deletion => anyhow::bail!("unlink not held"),
                }
                drop(deletion);
                ensure!(old.lifecycle.try_lock().is_err());
                if scenario == StopDuringUnlink {
                    let mut stopping = Box::pin(session.stop());
                    ensure!(futures::poll!(&mut stopping).is_pending());
                    barrier.release.cancel();
                    stopping.await;
                    ensure!(
                        !folder
                            .join(format!("{:?}.torrent", old.info_hash()))
                            .exists()
                    );
                    return anyhow::Ok(());
                }
                let mut retry = Box::pin(session.delete(id, false));
                ensure!(futures::poll!(&mut retry).is_pending());
                barrier.release.cancel();
                ensure!(retry.await.is_err(), "retry deleted a second time");
                let new = add(42, true)
                    .await?
                    .into_handle()
                    .context("missing replacement")?;
                new.wait_until_initialized().await?;
                ensure!(
                    folder
                        .join(format!("{:?}.torrent", new.info_hash()))
                        .is_file()
                );
            }
            Bitfield => {
                let old = add(42, true).await?.into_handle().context("no handle")?;
                barrier.entered.notified().await;
                let mut deletion = Box::pin(session.delete(id, false));
                ensure!(futures::poll!(&mut deletion).is_pending());
                ensure!(session.get(id).is_some());
                // A blocked initial check must still precede destructive
                // removal. A duplicate can only see the original handle.
                let duplicate = add(42, true)
                    .await?
                    .into_handle()
                    .context("lost reservation")?;
                ensure!(Arc::ptr_eq(&old, &duplicate));
                barrier.release.cancel();
                deletion.await?;
                ensure!(!folder.join(format!("{:?}.bitv", old.info_hash())).exists());
                let new = add(42, true)
                    .await?
                    .into_handle()
                    .context("replacement missing")?;
                new.wait_until_initialized().await?;
                ensure!(!Arc::ptr_eq(&old, &new));
            }
            FailedFlush => {
                let tmp = folder.join("session.json.tmp");
                tokio::fs::create_dir(&tmp).await?;
                ensure!(add(42, true).await.is_err());
                ensure!(session.get(id).is_none());
                ensure!(!std::fs::read_dir(&folder)?.any(|entry| {
                    entry.is_ok_and(|e| e.path().extension().is_some_and(|ext| ext == "torrent"))
                }));
                tokio::fs::remove_dir(&tmp).await?;
                add(43, false)
                    .await?
                    .into_handle()
                    .context("missing second handle")?
                    .wait_until_initialized()
                    .await?;
                let db: serde_json::Value =
                    serde_json::from_slice(&tokio::fs::read(folder.join("session.json")).await?)?;
                ensure!(db["torrents"].get("42").is_none());
            }
            BeforeInsert | AfterInsert => {
                let mut adding = add(42, true);
                tokio::select! {
                    _ = barrier.entered.notified() => (),
                    _ = &mut adding => anyhow::bail!("store not held"),
                }
                drop(adding);
                ensure!(session.get(id).is_none());
                ensure!(add(43, true).await.is_err());
                ensure!(add(42, false).await.is_err());
                barrier.release.cancel();
                while session.get(id).is_none() {
                    tokio::task::yield_now().await;
                }
                let handle = add(42, true)
                    .await?
                    .into_handle()
                    .context("retry missing")?;
                handle.wait_until_initialized().await?;
                ensure!(session.with_torrents(|all| all.count()) == 1);
            }
        }
        anyhow::Ok(())
    })
    .await;
    barrier.release.cancel();
    timeout(TIMEOUT, session.stop()).await?;
    result.with_context(|| format!("{scenario:?}"))??;
    drop(session);
    if scenario == MissingMetadata {
        let gated = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                network_gate: Some(Arc::default()),
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                ..local_session()
            },
        );
        match timeout(TIMEOUT, gated).await? {
            Ok(unexpected) => {
                unexpected.stop().await;
                anyhow::bail!("gated restore accepted missing metadata");
            }
            Err(error) => assert!(
                error.to_string().contains("without local metadata"),
                "{error:#}"
            ),
        }
        return Ok(());
    }
    let reopened = timeout(TIMEOUT, start()).await??;
    let ids = reopened.with_torrents(|all| all.map(|(id, _)| id).collect::<Vec<_>>());
    let paused = reopened
        .get(TorrentIdOrHash::Id(42))
        .is_some_and(|h| h.is_paused());
    timeout(TIMEOUT, reopened.stop()).await?;
    match scenario {
        FailedPauseFlush => {
            assert!(ids.contains(&42) && ids.contains(&43));
            assert!(
                paused,
                "failed pause must survive the next successful snapshot"
            );
        }
        StopDuringUnlink | FailedCommitDuringShutdown => assert!(ids.is_empty()),
        FailedFlush => assert_eq!(ids, [43]),
        _ => assert_eq!(ids, [42]),
    }
    Ok(())
}

async fn json_add_with_reserved_id(cancel: bool) -> anyhow::Result<()> {
    use crate::AddTorrentResponse;
    let dir = tempfile::tempdir()?;
    let barrier = StoreBarrier {
        point: Some(StorePoint::Unlink),
        entered: Default::default(),
        release: Default::default(),
    };
    let session = STORE_BARRIER
        .scope(
            barrier.clone(),
            Session::new_with_opts(
                dir.path().into(),
                SessionOptions {
                    persistence: Some(SessionPersistenceConfig::Json {
                        folder: Some(dir.path().join("session")),
                    }),
                    disable_trackers: true,
                    ..local_session()
                },
            ),
        )
        .await?;
    let result = timeout(TIMEOUT, async {
        let tracker = Url::parse("http://127.0.0.1:9/announce")?;
        let add = |private, preferred_id| {
            session.add_torrent(
                AddTorrent::from_bytes(fixture(private, &tracker, None)),
                Some(AddTorrentOptions {
                    paused: true,
                    preferred_id,
                    output_folder: Some(
                        dir.path()
                            .join(if private { "old" } else { "new" })
                            .to_string_lossy()
                            .into_owned(),
                    ),
                    ..Default::default()
                }),
            )
        };
        let old = add(true, None)
            .await?
            .into_handle()
            .context("missing original")?;
        old.wait_until_initialized().await?;
        let id = old.id();
        let base = dir
            .path()
            .join("session")
            .join(format!("{:?}", old.info_hash()));
        ensure!(base.with_extension("torrent").is_file());
        tokio::fs::write(base.with_extension("bitv"), [0]).await?;
        // Stop polling after JSON releases the ID but before session cleanup.
        let mut deleting = Box::pin(session.delete(TorrentIdOrHash::Id(id), false));
        tokio::select! {
            biased;
            _ = barrier.entered.notified() => (),
            result = &mut deleting => anyhow::bail!("delete passed barrier: {result:?}"),
        }
        let pending = (!cancel).then_some(deleting);
        ensure!(
            add(false, Some(id)).await.is_err(),
            "reserved ID matched a different hash"
        );
        let AddTorrentResponse::Added(new_id, new) = add(false, None).await? else {
            anyhow::bail!("different torrent resolved to the deleting registration");
        };
        ensure!(id != new_id && old.info_hash() != new.info_hash());
        new.wait_until_initialized().await?;
        ensure!(Arc::ptr_eq(
            &old,
            &session.get(id.into()).context("lost original")?
        ));
        if let Some(deleting) = pending {
            // An API lookup can still see the draining registration. A
            // file selection queued now must not recreate the removed row.
            let draining = session
                .get(id.into())
                .context("missing draining registration")?;
            let selection = [0].into_iter().collect();
            let mut update = Box::pin(session.update_only_files(&draining, &selection));
            ensure!(futures::poll!(&mut update).is_pending());
            barrier.release.cancel();
            // Neither deregistration nor guard release needs the retained waiter.
            ensure!(update.await.is_err(), "updated a deleted torrent");
            deleting.await?;
            let json: serde_json::Value = serde_json::from_slice(
                &tokio::fs::read(dir.path().join("session/session.json")).await?,
            )?;
            ensure!(
                json["torrents"].get(id.to_string()).is_none(),
                "deleted row returned"
            );
        } else {
            barrier.release.cancel();
            drop(old.lifecycle.lock().await);
        }
        ensure!(session.get(id.into()).is_none());
        ensure!(
            !base.with_extension("torrent").exists(),
            "stale torrent metadata"
        );
        ensure!(!base.with_extension("bitv").exists(), "stale bitfield");
        ensure!(Arc::ptr_eq(
            &new,
            &session.get(new_id.into()).context("lost replacement")?
        ));
        ensure!(Arc::ptr_eq(
            &new,
            &add(false, None)
                .await?
                .into_handle()
                .context("missing duplicate")?
        ));
        anyhow::Ok(())
    })
    .await;
    barrier.release.cancel();
    timeout(TIMEOUT, session.stop()).await?;
    result?
}

#[tokio::test]
async fn shutdown_joins_bitfield_publication_before_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("session");
    let start = || {
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                persistence: Some(SessionPersistenceConfig::Json {
                    folder: Some(folder.clone()),
                }),
                fastresume: true,
                disable_trackers: true,
                ..local_session()
            },
        )
    };
    let barrier = StoreBarrier {
        point: Some(StorePoint::Bitfield),
        entered: Default::default(),
        release: Default::default(),
    };
    let session = STORE_BARRIER.scope(barrier.clone(), start()).await?;
    let result = timeout(TIMEOUT, async {
        let bytes = fixture(true, &Url::parse("http://127.0.0.1:9/announce")?, None);
        let handle = session
            .add_torrent(AddTorrent::from_bytes(bytes), None)
            .await?
            .into_handle()
            .context("missing handle")?;
        barrier.entered.notified().await;
        let mut stopping = Box::pin(session.stop());
        ensure!(
            timeout(QUIET, &mut stopping).await.is_err(),
            "shutdown abandoned an admitted bitfield write"
        );
        anyhow::Ok(handle.info_hash())
    })
    .await;
    barrier.release.cancel();
    timeout(TIMEOUT, session.stop()).await?;
    let hash = result??;
    let file = folder.join(format!("{hash:?}.bitv"));
    ensure!(file.is_file());
    ensure!(!file.with_extension("bitv.tmp").exists());
    drop(session);

    let reopened = timeout(TIMEOUT, start()).await??;
    let restored = timeout(TIMEOUT, async {
        let handle = reopened
            .get(TorrentIdOrHash::Hash(hash))
            .context("missing restored registration")?;
        handle.wait_until_initialized().await
    })
    .await;
    timeout(TIMEOUT, reopened.stop()).await?;
    restored?
}
