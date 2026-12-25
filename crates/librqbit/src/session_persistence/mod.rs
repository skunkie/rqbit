pub mod json;
#[cfg(feature = "postgres")]
pub mod postgres;

use std::path::PathBuf;

use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use librqbit_core::Id20;
use librqbit_core::magnet::Magnet;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    AddTorrent, AddTorrentOptions, bitv_factory::BitVFactory, session::TorrentId,
    torrent_state::ManagedTorrentHandle,
};

#[derive(Serialize, Deserialize, Clone)]
pub struct SerializedTorrent {
    #[serde(
        serialize_with = "serialize_info_hash",
        deserialize_with = "deserialize_info_hash"
    )]
    info_hash: Id20,
    #[serde(skip)]
    torrent_bytes: Bytes,
    trackers: Vec<String>,
    #[serde(default)]
    trackers_are_source_urls: bool,
    output_folder: PathBuf,
    only_files: Option<Vec<usize>>,
    is_paused: bool,
}

impl SerializedTorrent {
    pub fn info_hash(&self) -> &Id20 {
        &self.info_hash
    }
    pub fn into_add_torrent(self) -> anyhow::Result<(AddTorrent<'static>, AddTorrentOptions)> {
        let add_torrent = if !self.torrent_bytes.is_empty() {
            AddTorrent::TorrentFileBytes(self.torrent_bytes)
        } else {
            // Legacy lists can mix source URLs with opt-in trackers. Without
            // metadata, using that list could announce to an opt-in tracker.
            anyhow::ensure!(
                self.trackers_are_source_urls || self.trackers.is_empty(),
                "cannot restore a torrent without metadata or known source trackers"
            );
            let magnet = Magnet::from_id20(self.info_hash, self.trackers, None).to_string();
            AddTorrent::from_url(magnet)
        };

        let opts = AddTorrentOptions {
            paused: self.is_paused,
            output_folder: Some(
                self.output_folder
                    .to_str()
                    .context("broken path")?
                    .to_owned(),
            ),
            only_files: self.only_files,
            overwrite: true,
            ..Default::default()
        };

        Ok((add_torrent, opts))
    }
}

// Snapshot the user's transition before terminal shutdown pauses live handles.
pub struct MetadataUpdate {
    pub id: TorrentId,
    pub info_hash: Id20,
    pub is_paused: bool,
    pub only_files: Option<Vec<usize>>,
}

// TODO: make this info_hash first, ID-second.
#[async_trait]
pub trait SessionPersistenceStore: core::fmt::Debug + Send + Sync + BitVFactory {
    async fn next_id(&self) -> anyhow::Result<TorrentId>;
    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()>;
    async fn delete(&self, id: TorrentId, info_hash: Id20) -> anyhow::Result<()>;
    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent>;
    async fn update_metadata(&self, update: MetadataUpdate) -> anyhow::Result<()>;
    // Stores with separate metadata files can opt into repair after restore.
    fn needs_repair(&self, _row: &SerializedTorrent) -> bool {
        false
    }
    async fn repair_registration(&self, _torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        Ok(())
    }
    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>>;
}

fn serialize_info_hash<S>(id: &Id20, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    id.as_string().serialize(serializer)
}

fn deserialize_info_hash<'de, D>(deserializer: D) -> Result<Id20, D::Error>
where
    D: Deserializer<'de>,
{
    Id20::deserialize(deserializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magnet_fallback_requires_source_tracker_provenance() -> anyhow::Result<()> {
        let trackers = [
            "http://127.0.0.1:2/announce?a=1+b%20c&tr=unexpected&b=2",
            "http://127.0.0.1:1/announce",
        ];
        let legacy = serde_json::json!({
            "info_hash": Id20::new([42; 20]).as_string(),
            "trackers": trackers,
            "output_folder": "fixture",
            "only_files": null,
            "is_paused": false,
        });
        let torrent: SerializedTorrent = serde_json::from_value(legacy.clone())?;
        assert!(torrent.into_add_torrent().is_err());

        let mut marked = legacy;
        marked["trackers_are_source_urls"] = true.into();
        let selection: Vec<_> = (0..=Magnet::MAX_SELECTIONS).collect();
        marked["only_files"] = serde_json::to_value(&selection)?;
        let torrent: SerializedTorrent = serde_json::from_value(marked)?;
        let (source, options) = torrent.into_add_torrent()?;
        let AddTorrent::Url(magnet) = source else {
            anyhow::bail!("expected a magnet fallback");
        };
        assert_eq!(Magnet::parse(&magnet)?.trackers, trackers);
        assert!(options.trackers.is_none());
        assert_eq!(options.only_files, Some(selection));
        assert_eq!(Magnet::parse(&magnet)?.get_select_only(), None);
        Ok(())
    }
}
