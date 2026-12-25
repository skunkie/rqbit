use std::{fs::File, path::PathBuf};

use anyhow::Context;
use bitvec::{boxed::BitBox, order::Msb0, slice::BitSlice, vec::BitVec};
use tracing::debug_span;

use crate::{spawn_utils::BlockingSpawner, storage::filesystem::OurFileExt};

pub trait BitV: Send + Sync {
    fn as_slice(&self) -> &BitSlice<u8, Msb0>;
    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0>;
    fn into_dyn(self) -> Box<dyn BitV>;
    fn as_bytes(&self) -> &[u8];
    fn flush(&mut self, flush_async: bool) -> anyhow::Result<()>;
    /// Release any background writer after the last snapshot, even if a
    /// caller retains the paused torrent beyond session shutdown.
    fn finish(&mut self) {}
}

pub type BoxBitV = Box<dyn BitV>;

struct DiskFlushRequest {
    snapshot: BitBox<u8, Msb0>,
}

fn write_or_invalidate(
    file: &File,
    write: impl FnOnce(&File) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    if let Err(error) = write(file) {
        // A delete or recheck may have replaced the path while this write
        // was pending. Invalidate only our open file. A zero-length bitfield
        // fails fastresume validation and forces a full check.
        if let Err(e) = file.set_len(0) {
            tracing::error!("error invalidating bitfield after a failed write: {e:#}");
        }
        return Err(error);
    }
    Ok(())
}

pub struct DiskBackedBitV {
    bv: BitBox<u8, Msb0>,
    flush_tx: Option<tokio::sync::mpsc::UnboundedSender<DiskFlushRequest>>,
}

impl Drop for DiskBackedBitV {
    fn drop(&mut self) {
        self.finish();
    }
}

// NOTE on mmap. rqbit used it for a while, but it has issues on slow disks.
// We want writes to bitv to be instant in RAM. However when disk is slow, occasionally
// the writes stall which blocks the executor.
// Thus this separate "thread" of flushing was implemented.
impl DiskBackedBitV {
    pub async fn new(filename: PathBuf, spawner: BlockingSpawner) -> anyhow::Result<Self> {
        let buf = tokio::fs::read(&filename)
            .await
            .with_context(|| format!("error reading {filename:?}"))?;
        let bv = BitVec::from_vec(buf).into_boxed_bitslice();

        // blocking file to avoid double-buffering and double-memcpy
        let file = spawner
            .block_in_place_with_semaphore(|| {
                std::fs::OpenOptions::new()
                    .write(true)
                    .create(false)
                    .open(&filename)
            })
            .await
            .with_context(|| format!("error opening {filename:?}"))?;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DiskFlushRequest>();
        librqbit_core::spawn_utils::spawn(
            debug_span!("diskbitv-flusher", ?filename),
            format!("DiskBackedBitV::flusher {filename:?}"),
            async move {
                loop {
                    let Some(mut req) = rx.recv().await else {
                        break;
                    };
                    while let Ok(r) = rx.try_recv() {
                        req = r;
                    }

                    if let Err(e) = spawner
                        .block_in_place_with_semaphore(|| {
                            write_or_invalidate(&file, |file| {
                                file.pwrite_all(0, req.snapshot.as_raw_slice())
                            })
                        })
                        .await
                    {
                        tracing::error!(?filename, "error writing to bitv: {e:#}");
                        break;
                    }

                    if let Err(e) = spawner
                        .block_in_place_with_semaphore(|| file.sync_all())
                        .await
                    {
                        tracing::error!(?filename, "error fsyncing bitv: {e:#}");
                    }
                }

                Ok::<_, anyhow::Error>(())
            },
        );
        Ok(Self {
            bv,
            flush_tx: Some(tx),
        })
    }
}

#[async_trait::async_trait]
impl BitV for BitBox<u8, Msb0> {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        self.as_bitslice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        self.as_mut_bitslice()
    }

    fn as_bytes(&self) -> &[u8] {
        self.as_raw_slice()
    }

    fn flush(&mut self, _flush_async: bool) -> anyhow::Result<()> {
        Ok(())
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        Box::new(self)
    }
}

impl BitV for DiskBackedBitV {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        self.bv.as_bitslice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        self.bv.as_mut_bitslice()
    }

    fn as_bytes(&self) -> &[u8] {
        self.bv.as_raw_slice()
    }

    fn flush(&mut self, _flush_async: bool) -> anyhow::Result<()> {
        let req = DiskFlushRequest {
            snapshot: self.bv.clone(),
        };
        self.flush_tx
            .as_ref()
            .context("bitfield writer closed")?
            .send(req)
            .context("flusher task is dead")
    }

    fn finish(&mut self) {
        if let Some(tx) = self.flush_tx.take()
            && tx
                .send(DiskFlushRequest {
                    snapshot: self.bv.clone(),
                })
                .is_err()
        {
            tracing::warn!("error flushing final bitfield: flusher task is dead");
        }
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        Box::new(self)
    }
}

impl BitV for Box<dyn BitV> {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        (**self).as_slice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        (**self).as_slice_mut()
    }

    fn as_bytes(&self) -> &[u8] {
        (**self).as_bytes()
    }

    fn flush(&mut self, flush_async: bool) -> anyhow::Result<()> {
        (**self).flush(flush_async)
    }

    fn finish(&mut self) {
        (**self).finish();
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn partial_write(file: &File) -> anyhow::Result<()> {
        file.pwrite_all(0, &[0xff])?;
        Err(std::io::Error::from(std::io::ErrorKind::WriteZero).into())
    }

    #[test]
    fn failed_write_invalidates_partial_fastresume_snapshot() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("torrent.bitv");
        fs::write(&path, [0, 0])?;
        let writer = File::options().write(true).open(&path)?;
        let error = write_or_invalidate(&writer, partial_write).unwrap_err();
        assert_eq!(
            error.downcast::<std::io::Error>()?.kind(),
            std::io::ErrorKind::WriteZero
        );
        assert!(fs::read(path)?.is_empty());
        Ok(())
    }

    #[test]
    fn failed_old_writer_preserves_replacement_fastresume_snapshot() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("torrent.bitv");
        let old = File::create(&path)?;
        fs::rename(&path, dir.path().join("retired.bitv"))?;
        fs::write(&path, [0x80, 0x40])?;

        assert!(write_or_invalidate(&old, partial_write).is_err());
        assert_eq!(old.metadata()?.len(), 0);
        assert_eq!(fs::read(path)?, [0x80, 0x40]);
        Ok(())
    }
}
