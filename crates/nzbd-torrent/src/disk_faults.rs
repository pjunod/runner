//! Payload storage that tests can fill up or stall, for driving the real
//! engine into its error and checking states. Absent from production builds.

use librqbit::storage::filesystem::FilesystemStorageFactory;
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{ManagedTorrentShared, TorrentMetadata};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Default)]
pub struct DiskFaults {
    /// Writes and file sizing fail with the system's "no space left" error.
    pub full: AtomicBool,
    /// Reads wait until this is cleared, so a disk check does not end.
    pub stalled: AtomicBool,
}

impl DiskFaults {
    fn check_space(&self) -> std::io::Result<()> {
        // ENOSPC, on both Linux and macOS.
        const NO_SPACE: i32 = 28;
        if self.full.load(Ordering::SeqCst) {
            return Err(std::io::Error::from_raw_os_error(NO_SPACE));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct FaultyStorageFactory(pub(crate) Arc<DiskFaults>);

impl StorageFactory for FaultyStorageFactory {
    type Storage = FaultyStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(FaultyStorage {
            inner: Box::new(FilesystemStorageFactory::default().create(shared, metadata)?),
            faults: self.0.clone(),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

pub(crate) struct FaultyStorage {
    inner: Box<dyn TorrentStorage>,
    faults: Arc<DiskFaults>,
}

impl TorrentStorage for FaultyStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buffer: &mut [u8]) -> anyhow::Result<()> {
        while self.faults.stalled.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.inner.pread_exact(file_id, offset, buffer)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buffer: &[u8]) -> anyhow::Result<()> {
        self.faults.check_space()?;
        self.inner.pwrite_all(file_id, offset, buffer)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.faults.check_space()?;
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            inner: self.inner.take()?,
            faults: self.faults.clone(),
        }))
    }
}
