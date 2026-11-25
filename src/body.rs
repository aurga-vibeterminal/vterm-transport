use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

use crate::limits::{GLOBAL_MAX_CONCURRENT_SPILLS, GLOBAL_SPOOL_QUOTA};
use crate::{Result, TransportError, TransportLimits};

fn remove_spool_file(path: PathBuf) {
    if path.as_os_str().is_empty() {
        return;
    }
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn_blocking(move || {
            let _ = std::fs::remove_file(path);
        });
    } else {
        let _ = std::fs::remove_file(path);
    }
}

pub enum OutboundBody {
    Empty,
    Bytes(Bytes),
    Reader {
        len: Option<u64>,
        reader: Pin<Box<dyn AsyncRead + Send + Unpin>>,
    },
}

impl std::fmt::Debug for OutboundBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => f.write_str("Empty"),
            Self::Bytes(bytes) => f.debug_tuple("Bytes").field(&bytes.len()).finish(),
            Self::Reader { len, .. } => f.debug_struct("Reader").field("len", len).finish(),
        }
    }
}

impl OutboundBody {
    pub fn from_vec(data: Vec<u8>) -> Self {
        if data.is_empty() {
            Self::Empty
        } else {
            Self::Bytes(Bytes::from(data))
        }
    }

    pub fn len(&self) -> Option<u64> {
        match self {
            Self::Empty => Some(0),
            Self::Bytes(bytes) => Some(bytes.len() as u64),
            Self::Reader { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == Some(0)
    }

    pub async fn from_file(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let file = tokio::fs::File::open(path).await?;
        let len = file.metadata().await?.len();
        Ok(Self::Reader {
            len: Some(len),
            reader: Box::pin(file),
        })
    }

    pub(crate) async fn read_chunk(&mut self, max: usize) -> Result<Option<Bytes>> {
        match self {
            Self::Empty => Ok(None),
            Self::Bytes(bytes) => {
                if bytes.is_empty() {
                    return Ok(None);
                }
                let take = max.min(bytes.len());
                Ok(Some(bytes.split_to(take)))
            }
            Self::Reader { reader, .. } => {
                let mut buffer = BytesMut::zeroed(max);
                let read = reader.read(&mut buffer).await?;
                if read == 0 {
                    return Ok(None);
                }
                buffer.truncate(read);
                Ok(Some(buffer.freeze()))
            }
        }
    }
}

#[derive(Debug)]
pub struct ReceivedTempFile {
    path: PathBuf,
    len: u64,
    budget: Arc<SpoolBudget>,
    reserved: u64,
}

impl ReceivedTempFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub async fn read_all(&self) -> std::io::Result<Vec<u8>> {
        tokio::fs::read(&self.path).await
    }

    /// Prevent deletion and transfer ownership of the on-disk body.
    pub fn persist(mut self) -> PathBuf {
        std::mem::take(&mut self.path)
    }
}

impl Drop for ReceivedTempFile {
    fn drop(&mut self) {
        remove_spool_file(std::mem::take(&mut self.path));
        self.budget.release(self.reserved, true);
    }
}

#[derive(Debug, Default)]
struct SpoolUsage {
    files: usize,
    bytes: u64,
}

static GLOBAL_SPOOL_USAGE: Mutex<SpoolUsage> = Mutex::new(SpoolUsage { files: 0, bytes: 0 });

#[derive(Debug)]
pub(crate) struct SpoolBudget {
    max_files: usize,
    max_bytes: u64,
    usage: Mutex<SpoolUsage>,
}

impl SpoolBudget {
    pub(crate) fn new(limits: &TransportLimits) -> Arc<Self> {
        Arc::new(Self {
            max_files: limits.max_concurrent_spills,
            max_bytes: limits.per_connection_spool_quota,
            usage: Mutex::new(SpoolUsage::default()),
        })
    }

    fn acquire_file(&self) -> Result<()> {
        let mut usage = self.usage.lock().unwrap();
        if usage.files >= self.max_files {
            return Err(TransportError::ResourceLimit(
                "too many concurrent spooled bodies",
            ));
        }
        usage.files += 1;
        drop(usage);
        let mut global = GLOBAL_SPOOL_USAGE.lock().unwrap();
        if global.files >= GLOBAL_MAX_CONCURRENT_SPILLS {
            self.usage.lock().unwrap().files -= 1;
            return Err(TransportError::ResourceLimit(
                "process-wide concurrent spool limit exceeded",
            ));
        }
        global.files += 1;
        Ok(())
    }

    fn reserve(&self, bytes: u64) -> Result<()> {
        let mut usage = self.usage.lock().unwrap();
        let total = usage
            .bytes
            .checked_add(bytes)
            .ok_or(TransportError::ResourceLimit(
                "inbound spool quota exceeded",
            ))?;
        if total > self.max_bytes {
            return Err(TransportError::ResourceLimit(
                "inbound spool quota exceeded",
            ));
        }
        usage.bytes = total;
        drop(usage);
        let mut global = GLOBAL_SPOOL_USAGE.lock().unwrap();
        let Some(global_total) = global.bytes.checked_add(bytes) else {
            let mut local = self.usage.lock().unwrap();
            local.bytes = local.bytes.saturating_sub(bytes);
            return Err(TransportError::ResourceLimit(
                "process-wide inbound spool quota exceeded",
            ));
        };
        if global_total > GLOBAL_SPOOL_QUOTA {
            let mut local = self.usage.lock().unwrap();
            local.bytes = local.bytes.saturating_sub(bytes);
            return Err(TransportError::ResourceLimit(
                "process-wide inbound spool quota exceeded",
            ));
        }
        global.bytes = global_total;
        Ok(())
    }

    fn release(&self, bytes: u64, file: bool) {
        let mut usage = self.usage.lock().unwrap();
        usage.bytes = usage.bytes.saturating_sub(bytes);
        if file {
            usage.files = usage.files.saturating_sub(1);
        }
        drop(usage);
        let mut global = GLOBAL_SPOOL_USAGE.lock().unwrap();
        global.bytes = global.bytes.saturating_sub(bytes);
        if file {
            global.files = global.files.saturating_sub(1);
        }
    }
}

#[derive(Debug)]
pub enum ReceivedBody {
    Empty,
    Memory(Bytes),
    TempFile(ReceivedTempFile),
}

impl ReceivedBody {
    pub fn len(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Memory(bytes) => bytes.len() as u64,
            Self::TempFile(file) => file.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn into_vec(self) -> Result<Vec<u8>> {
        match self {
            Self::Empty => Ok(Vec::new()),
            Self::Memory(bytes) => Ok(bytes.to_vec()),
            Self::TempFile(file) => Ok(file.read_all().await?),
        }
    }
}

pub struct BodyAssembler {
    limits: TransportLimits,
    declared_len: Option<u64>,
    received: u64,
    storage: Option<AssemblyStorage>,
    budget: Arc<SpoolBudget>,
    spool_reserved: u64,
    has_spool_slot: bool,
}

enum AssemblyStorage {
    Memory(BytesMut),
    File {
        path: PathBuf,
        file: tokio::fs::File,
    },
}

impl BodyAssembler {
    pub async fn new(declared_len: Option<u64>, limits: TransportLimits) -> Result<Self> {
        let budget = SpoolBudget::new(&limits);
        Self::new_with_budget(declared_len, limits, budget).await
    }

    pub(crate) async fn new_with_budget(
        declared_len: Option<u64>,
        limits: TransportLimits,
        budget: Arc<SpoolBudget>,
    ) -> Result<Self> {
        limits.validate()?;
        if let Some(len) = declared_len {
            if len > limits.max_body_size {
                return Err(TransportError::BodyTooLarge {
                    max: limits.max_body_size,
                    actual: len,
                });
            }
        }
        let uses_file = declared_len.is_some_and(|len| len > limits.memory_body_threshold as u64);
        let storage = if uses_file {
            Self::create_file(&limits, &budget).await?
        } else {
            let capacity = declared_len
                .unwrap_or(0)
                .min(limits.memory_body_threshold as u64) as usize;
            AssemblyStorage::Memory(BytesMut::with_capacity(capacity))
        };
        Ok(Self {
            limits,
            declared_len,
            received: 0,
            storage: Some(storage),
            budget,
            spool_reserved: 0,
            has_spool_slot: uses_file,
        })
    }

    async fn create_file(
        limits: &TransportLimits,
        budget: &Arc<SpoolBudget>,
    ) -> Result<AssemblyStorage> {
        budget.acquire_file()?;
        if let Err(error) = tokio::fs::create_dir_all(&limits.spool_directory).await {
            budget.release(0, true);
            return Err(error.into());
        }
        let directory = limits.spool_directory.clone();
        let path_result = match tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix("vterm-request-")
                .suffix(".spool")
                .tempfile_in(directory)
                .and_then(|file| {
                    let (_std_file, path) = file.keep().map_err(|error| error.error)?;
                    Ok(path)
                })
        })
        .await
        {
            Ok(result) => result,
            Err(error) => {
                budget.release(0, true);
                return Err(TransportError::Message(error.to_string()));
            }
        };
        let path = match path_result {
            Ok(path) => path,
            Err(error) => {
                budget.release(0, true);
                return Err(error.into());
            }
        };
        let file = tokio::fs::OpenOptions::new().write(true).open(&path).await;
        let file = match file {
            Ok(file) => file,
            Err(error) => {
                let _ = tokio::fs::remove_file(&path).await;
                budget.release(0, true);
                return Err(error.into());
            }
        };
        Ok(AssemblyStorage::File { path, file })
    }

    pub async fn push(&mut self, chunk: &[u8]) -> Result<()> {
        let new_len =
            self.received
                .checked_add(chunk.len() as u64)
                .ok_or(TransportError::BodyTooLarge {
                    max: self.limits.max_body_size,
                    actual: u64::MAX,
                })?;
        if new_len > self.limits.max_body_size {
            return Err(TransportError::BodyTooLarge {
                max: self.limits.max_body_size,
                actual: new_len,
            });
        }
        if let Some(declared) = self.declared_len {
            if new_len > declared {
                return Err(TransportError::BodyTooLarge {
                    max: declared,
                    actual: new_len,
                });
            }
        }

        let should_spill = matches!(self.storage.as_ref(), Some(AssemblyStorage::Memory(memory)) if memory.len() + chunk.len() > self.limits.memory_body_threshold);
        if should_spill {
            let previous = match self.storage.take().expect("assembler storage must exist") {
                AssemblyStorage::Memory(memory) => memory,
                AssemblyStorage::File { .. } => unreachable!(),
            };
            let file_storage = Self::create_file(&self.limits, &self.budget).await?;
            self.has_spool_slot = true;
            self.storage = Some(file_storage);
            if let Some(AssemblyStorage::File { file, .. }) = self.storage.as_mut() {
                self.budget.reserve(previous.len() as u64)?;
                self.spool_reserved += previous.len() as u64;
                file.write_all(&previous).await?;
            }
        }

        match self.storage.as_mut().expect("assembler storage must exist") {
            AssemblyStorage::Memory(memory) => memory.extend_from_slice(chunk),
            AssemblyStorage::File { file, .. } => {
                self.budget.reserve(chunk.len() as u64)?;
                self.spool_reserved += chunk.len() as u64;
                file.write_all(chunk).await?
            }
        }
        self.received = new_len;
        Ok(())
    }

    pub async fn finish(mut self) -> Result<ReceivedBody> {
        if let Some(declared) = self.declared_len {
            if declared != self.received {
                return Err(TransportError::Message(format!(
                    "declared body length {declared} differs from received {}",
                    self.received
                )));
            }
        }
        if self.received == 0 {
            return Ok(ReceivedBody::Empty);
        }
        match self.storage.take().expect("assembler storage must exist") {
            AssemblyStorage::Memory(memory) => Ok(ReceivedBody::Memory(memory.freeze())),
            AssemblyStorage::File { path, mut file } => {
                file.flush().await?;
                file.sync_data().await?;
                drop(file);
                self.has_spool_slot = false;
                Ok(ReceivedBody::TempFile(ReceivedTempFile {
                    path,
                    len: self.received,
                    budget: self.budget.clone(),
                    reserved: std::mem::take(&mut self.spool_reserved),
                }))
            }
        }
    }
}

impl Drop for BodyAssembler {
    fn drop(&mut self) {
        if let Some(AssemblyStorage::File { path, file }) = self.storage.take() {
            drop(file);
            remove_spool_file(path);
        }
        self.budget
            .release(self.spool_reserved, self.has_spool_slot);
        self.spool_reserved = 0;
        self.has_spool_slot = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(threshold: usize) -> TransportLimits {
        let mut limits = TransportLimits::default();
        limits.memory_body_threshold = threshold;
        limits.max_body_size = 1024;
        limits.per_connection_spool_quota = 1024;
        limits.spool_directory =
            std::env::temp_dir().join(format!("vterm-transport-test-{}", uuid::Uuid::new_v4()));
        limits
    }

    #[tokio::test]
    async fn stays_in_memory_at_threshold() {
        let mut assembler = BodyAssembler::new(Some(4), limits(4)).await.unwrap();
        assembler.push(b"1234").await.unwrap();
        assert!(matches!(
            assembler.finish().await.unwrap(),
            ReceivedBody::Memory(_)
        ));
    }

    #[tokio::test]
    async fn spills_unknown_body_after_threshold_and_preserves_data() {
        let mut assembler = BodyAssembler::new(None, limits(4)).await.unwrap();
        assembler.push(b"1234").await.unwrap();
        assembler.push(b"567").await.unwrap();
        let body = assembler.finish().await.unwrap();
        assert!(matches!(body, ReceivedBody::TempFile(_)));
        assert_eq!(body.into_vec().await.unwrap(), b"1234567");
    }

    #[tokio::test]
    async fn rejects_declared_length_overrun() {
        let mut assembler = BodyAssembler::new(Some(2), limits(4)).await.unwrap();
        assert!(assembler.push(b"123").await.is_err());
    }

    #[tokio::test]
    async fn enforces_shared_spill_file_limit() {
        let mut limits = limits(4);
        limits.max_concurrent_spills = 1;
        let budget = SpoolBudget::new(&limits);
        let first = BodyAssembler::new_with_budget(Some(5), limits.clone(), budget.clone())
            .await
            .unwrap();
        assert!(
            BodyAssembler::new_with_budget(Some(5), limits.clone(), budget.clone())
                .await
                .is_err()
        );
        drop(first);
        assert!(BodyAssembler::new_with_budget(Some(5), limits, budget)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn enforces_shared_spool_byte_quota() {
        let mut limits = limits(4);
        limits.max_body_size = 8;
        limits.per_connection_spool_quota = 8;
        limits.max_concurrent_spills = 2;
        let budget = SpoolBudget::new(&limits);
        let mut first = BodyAssembler::new_with_budget(Some(5), limits.clone(), budget.clone())
            .await
            .unwrap();
        first.push(b"12345").await.unwrap();
        let mut second = BodyAssembler::new_with_budget(Some(5), limits, budget)
            .await
            .unwrap();
        assert!(second.push(b"6789").await.is_err());
    }
}
