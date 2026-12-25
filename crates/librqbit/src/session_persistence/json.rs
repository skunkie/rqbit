use std::{any::TypeId, collections::HashMap, path::PathBuf};

use crate::{
    api::TorrentIdOrHash,
    bitv::{BitV, DiskBackedBitV},
    bitv_factory::BitVFactory,
    session::TorrentId,
    spawn_utils::BlockingSpawner,
    storage::filesystem::FilesystemStorageFactory,
    torrent_state::ManagedTorrentHandle,
    type_aliases::BF,
};
use anyhow::{Context, bail};
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use itertools::Itertools;
use librqbit_core::Id20;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, trace, warn};

use super::{MetadataUpdate, SerializedTorrent, SessionPersistenceStore};

#[cfg(test)]
tokio::task_local! {
    pub(crate) static STORE_BARRIER: StoreBarrier;
}

#[derive(Serialize, Deserialize, Default)]
struct SerializedSessionDatabase {
    // A deletion can release the persisted row before the session releases
    // its registration. Never recycle automatic IDs within a running store.
    #[serde(skip)]
    next_id: TorrentId,
    torrents: HashMap<usize, SerializedTorrent>,
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StorePoint {
    BeforeInsert,
    AfterInsert,
    Metadata,
    Bitfield,
    Unlink,
    Removed,
    Restore,
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct StoreBarrier {
    pub point: Option<StorePoint>,
    pub entered: std::sync::Arc<tokio::sync::Notify>,
    pub release: tokio_util::sync::CancellationToken,
}

pub struct JsonSessionPersistenceStore {
    #[cfg(test)]
    barrier: Option<StoreBarrier>,
    output_folder: PathBuf,
    db_filename: PathBuf,
    db_content: tokio::sync::RwLock<SerializedSessionDatabase>,
    spawner: BlockingSpawner,
}

impl std::fmt::Debug for JsonSessionPersistenceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON database: {:?}", self.output_folder)
    }
}

impl JsonSessionPersistenceStore {
    #[cfg(test)]
    async fn hold(&self, point: StorePoint) {
        if let Some(barrier) = &self.barrier
            && barrier.point == Some(point)
        {
            barrier.entered.notify_one();
            barrier.release.cancelled().await;
        }
    }

    pub async fn new(output_folder: PathBuf, spawner: BlockingSpawner) -> anyhow::Result<Self> {
        let db_filename = output_folder.join("session.json");
        tokio::fs::create_dir_all(&output_folder)
            .await
            .with_context(|| {
                format!("couldn't create directory {output_folder:?} for session storage")
            })?;

        let mut db: SerializedSessionDatabase = match tokio::fs::File::open(&db_filename).await {
            Ok(f) => {
                let mut buf = Vec::new();
                let mut rdr = tokio::io::BufReader::new(f);
                rdr.read_to_end(&mut buf).await?;

                serde_json::from_reader(&buf[..]).context("error deserializing session database")?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => {
                return Err(e).context(format!("error opening session file {db_filename:?}"));
            }
        };

        if let Some(max) = db.torrents.keys().max() {
            db.next_id = max.saturating_add(1);
        }

        Ok(Self {
            #[cfg(test)]
            barrier: STORE_BARRIER.try_with(Clone::clone).ok(),
            db_filename,
            output_folder,
            db_content: tokio::sync::RwLock::new(db),
            spawner,
        })
    }

    async fn to_hash(&self, id: TorrentIdOrHash) -> anyhow::Result<Id20> {
        match id {
            TorrentIdOrHash::Id(id) => self
                .db_content
                .read()
                .await
                .torrents
                .get(&id)
                .map(|v| *v.info_hash())
                .context("not found"),
            TorrentIdOrHash::Hash(h) => Ok(h),
        }
    }

    async fn flush(&self) -> anyhow::Result<()> {
        let db = self.db_content.write().await;
        self.flush_locked(&db).await
    }

    async fn flush_locked(&self, db_content: &SerializedSessionDatabase) -> anyhow::Result<()> {
        let tmp_filename = format!("{}.tmp", self.db_filename.to_str().unwrap());
        let mut tmp = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_filename)
            .await
            .with_context(|| format!("error opening {tmp_filename:?}"))?;
        trace!(?tmp_filename, "opened temp file");

        let mut buf = Vec::new();
        serde_json::to_writer(&mut buf, db_content).context("error serializing")?;

        trace!(?tmp_filename, "serialized DB as JSON");
        tmp.write_all(&buf)
            .await
            .with_context(|| format!("error writing {tmp_filename:?}"))?;
        trace!(?tmp_filename, "wrote to temp file");

        tmp.flush()
            .await
            .context("flushing JSON before publication")?;
        tokio::fs::rename(&tmp_filename, &self.db_filename)
            .await
            .context("error renaming persistence file")?;
        trace!(filename=?self.db_filename, "wrote persistence");
        Ok(())
    }

    fn torrent_bytes_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.torrent"))
    }

    fn bitv_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.bitv"))
    }

    async fn write_sidecar(
        &self,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<Option<PathBuf>> {
        let torrent_bytes = torrent
            .metadata
            .load()
            .as_ref()
            .map(|i| i.torrent_bytes.clone())
            .unwrap_or_default();

        let sidecar =
            (!torrent_bytes.is_empty()).then(|| self.torrent_bytes_filename(&torrent.info_hash()));
        if let Some(path) = &sidecar {
            // An existing registration may be reopening its metadata. A
            // failed write must never truncate the last usable copy.
            let temporary = path.with_extension("torrent.tmp");
            let write = async {
                tokio::fs::write(&temporary, &torrent_bytes).await?;
                tokio::fs::rename(&temporary, path).await
            }
            .await;
            if let Err(error) = write {
                let _ = tokio::fs::remove_file(&temporary).await;
                return Err(error).with_context(|| format!("writing {path:?}"));
            }
        }

        Ok(sidecar)
    }

    fn source_trackers(torrent: &ManagedTorrentHandle) -> Vec<String> {
        let shared = torrent.shared();
        // Keep the private torrent's first source first when reconstructing a
        // magnet after metadata loss. The rest of the source set is unordered.
        let first = shared.options.private_tracker.as_ref();
        first
            .into_iter()
            .chain(
                shared
                    .trackers
                    .iter()
                    .filter(|tracker| Some(*tracker) != first),
            )
            .map(|tracker| tracker.to_string())
            .collect()
    }

    async fn modify(
        &self,
        id: TorrentId,
        hash: Id20,
        change: impl FnOnce(&mut SerializedTorrent),
    ) -> anyhow::Result<()> {
        let mut db = self.db_content.write().await;
        let row = db
            .torrents
            .get_mut(&id)
            .filter(|row| row.info_hash == hash)
            .context("torrent changed owner")?;
        // The runtime has already applied this metadata. Keep it dirty if
        // the write fails so the next full snapshot retries it.
        change(row);
        #[cfg(test)]
        self.hold(StorePoint::Metadata).await;
        self.flush_locked(&db).await
    }

    async fn insert(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        if !torrent
            .shared
            .storage_factory
            .is_type_id(TypeId::of::<FilesystemStorageFactory>())
        {
            bail!("storages other than FilesystemStorageFactory are not supported");
        }

        let st = SerializedTorrent {
            trackers: Self::source_trackers(torrent),
            trackers_are_source_urls: true,
            info_hash: torrent.info_hash(),
            // we don't serialize this here, but to a file instead.
            torrent_bytes: Default::default(),
            only_files: torrent.only_files().clone(),
            is_paused: torrent.is_paused(),
            output_folder: torrent.shared().options.output_folder.clone(),
        };

        let sidecar = self.write_sidecar(torrent).await?;
        let mut db = self.db_content.write().await;
        db.next_id = db.next_id.max(id.saturating_add(1));
        #[cfg(test)]
        self.hold(StorePoint::BeforeInsert).await;
        let previous = db.torrents.insert(id, st);
        #[cfg(test)]
        self.hold(StorePoint::AfterInsert).await;
        if let Err(error) = self.flush_locked(&db).await {
            if let Some(previous) = previous {
                db.torrents.insert(id, previous);
            } else {
                db.torrents.remove(&id);
                if let Some(path) = sidecar
                    && !db
                        .torrents
                        .values()
                        .any(|row| row.info_hash == torrent.info_hash())
                {
                    drop(db);
                    if let Err(e) = tokio::fs::remove_file(path).await {
                        warn!(error=?e, "could not remove uncommitted torrent metadata");
                    }
                }
            }
            return Err(error);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl BitVFactory for JsonSessionPersistenceStore {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        match DiskBackedBitV::new(filename, self.spawner.clone()).await {
            Ok(bitv) => Ok(Some(bitv.into_dyn())),
            Err(e) => {
                if let Some(e) = e.downcast_ref::<std::io::Error>()
                    && matches!(e.kind(), std::io::ErrorKind::NotFound)
                {
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }

    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        tokio::fs::remove_file(&filename)
            .await
            .with_context(|| format!("error removing {filename:?}"))
    }

    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        let tmp_filename = format!("{}.tmp", filename.to_str().context("bug")?);
        let mut dst = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_filename)
            .await
            .with_context(|| format!("error opening temporary bitfield {tmp_filename:?}"))?;
        tokio::io::copy(&mut b.as_raw_slice(), &mut dst)
            .await
            .with_context(|| format!("error writing temporary bitfield {tmp_filename:?}"))?;
        #[cfg(test)]
        self.hold(StorePoint::Bitfield).await;
        tokio::fs::rename(&tmp_filename, &filename)
            .await
            .with_context(|| format!("error renaming {tmp_filename:?} to {filename:?}"))?;
        trace!(?filename, "stored initial check bitfield");
        Ok(DiskBackedBitV::new(filename.clone(), self.spawner.clone())
            .await
            .with_context(|| format!("error reopening bitfield {filename:?}"))?
            .into_dyn())
    }
}

#[async_trait]
impl SessionPersistenceStore for JsonSessionPersistenceStore {
    async fn next_id(&self) -> anyhow::Result<TorrentId> {
        let mut db = self.db_content.write().await;
        let id = db.next_id;
        db.next_id = id.checked_add(1).context("torrent ID space exhausted")?;
        Ok(id)
    }

    async fn delete(&self, id: TorrentId, info_hash: Id20) -> anyhow::Result<()> {
        debug!(?id, "attempting to delete");
        // The session reserves the ID and hash until deletion succeeds.
        // Retry the flush and both removals even if cancellation consumed
        // the in-memory row before any of those steps finished.
        {
            let mut db = self.db_content.write().await;
            if let Some(row) = db.torrents.get(&id) {
                anyhow::ensure!(row.info_hash == info_hash, "torrent ID {id} changed owner");
                db.torrents.remove(&id);
            }
        }
        #[cfg(test)]
        self.hold(StorePoint::Removed).await;
        self.flush().await?;
        #[cfg(test)]
        self.hold(StorePoint::Unlink).await;
        for path in [
            self.torrent_bytes_filename(&info_hash),
            self.bitv_filename(&info_hash),
        ] {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e).with_context(|| format!("removing {path:?}")),
            }
        }

        Ok(())
    }

    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent> {
        let mut st = self
            .db_content
            .read()
            .await
            .torrents
            .get(&id)
            .cloned()
            .context("no torrent found")?;
        let mut buf = Vec::new();
        let torrent_bytes_filename = self.torrent_bytes_filename(&st.info_hash);
        let mut torrent_bytes_file = match tokio::fs::File::open(&torrent_bytes_filename).await {
            Ok(f) => f,
            Err(e) => {
                warn!(error=?e, filename=?torrent_bytes_filename, "error opening torrent bytes file");
                return Ok(st);
            }
        };
        if let Err(e) = torrent_bytes_file.read_to_end(&mut buf).await {
            warn!(error=?e, filename=?torrent_bytes_filename, "error reading torrent bytes file");
        } else {
            st.torrent_bytes = buf.into();
        }
        return Ok(st);
    }

    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>> {
        let all_ids = self
            .db_content
            .read()
            .await
            .torrents
            .keys()
            .copied()
            .collect_vec();
        Ok(futures::stream::iter(all_ids)
            .then(move |id| async move { self.get(id).await.map(move |st| (id, st)) })
            .boxed())
    }

    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        self.insert(id, torrent).await
    }

    fn needs_repair(&self, row: &SerializedTorrent) -> bool {
        row.torrent_bytes.is_empty() || !row.trackers_are_source_urls
    }

    async fn repair_registration(&self, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        // Replace legacy lists only from verified source metadata. Never
        // persist terminal shutdown's pause in place of the original intent.
        self.write_sidecar(torrent).await?;
        let trackers = Self::source_trackers(torrent);
        self.modify(torrent.id(), torrent.info_hash(), |row| {
            row.trackers = trackers;
            row.trackers_are_source_urls = true;
        })
        .await
    }

    async fn update_metadata(&self, update: MetadataUpdate) -> anyhow::Result<()> {
        self.modify(update.id, update.info_hash, |row| {
            row.only_files = update.only_files;
            row.is_paused = update.is_paused;
        })
        .await
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_bitfield_write_reports_temporary_path() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let store =
            JsonSessionPersistenceStore::new(dir.path().into(), BlockingSpawner::new(1)).await?;
        let hash = Id20::new([7; 20]);
        let tmp = store.bitv_filename(&hash).with_extension("bitv.tmp");
        // /dev/full fails writes without consuming disk space.
        std::os::unix::fs::symlink("/dev/full", &tmp)?;
        let result = store
            .store_initial_check(
                TorrentIdOrHash::Hash(hash),
                BF::from_boxed_slice(Box::new([0x80])),
            )
            .await;
        let error = result.err().context("writing to /dev/full succeeded")?;
        assert!(error.to_string().contains(&format!("{tmp:?}")), "{error:#}");
        assert!(!store.bitv_filename(&hash).exists());
        Ok(())
    }
}
