use std::path::PathBuf;

use crate::{Result, TransportError, MAX_FRAME_PLAINTEXT};

pub(crate) const GLOBAL_MAX_CONCURRENT_SPILLS: usize = 64;
pub(crate) const GLOBAL_SPOOL_QUOTA: u64 = 16 * 1024 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct TransportLimits {
    pub max_metadata_size: usize,
    pub memory_body_threshold: usize,
    pub max_body_size: u64,
    pub max_open_requests: usize,
    pub max_open_messages: usize,
    pub max_concurrent_spills: usize,
    pub per_connection_spool_quota: u64,
    pub initial_message_credit: u32,
    pub connection_credit: u32,
    pub spool_directory: PathBuf,
}

impl Default for TransportLimits {
    fn default() -> Self {
        Self {
            max_metadata_size: 10 * 1024 * 1024,
            memory_body_threshold: 8 * 1024 * 1024,
            max_body_size: 2 * 1024 * 1024 * 1024,
            max_open_requests: 128,
            max_open_messages: 64,
            max_concurrent_spills: 8,
            per_connection_spool_quota: 4 * 1024 * 1024 * 1024,
            initial_message_credit: 2,
            connection_credit: 128,
            spool_directory: std::env::temp_dir().join("vterm-request-transport"),
        }
    }
}

impl TransportLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_metadata_size == 0 {
            return Err(TransportError::ResourceLimit(
                "maximum metadata size must be nonzero",
            ));
        }
        if self.memory_body_threshold == 0 {
            return Err(TransportError::ResourceLimit(
                "memory body threshold must be nonzero",
            ));
        }
        if self.max_body_size < self.memory_body_threshold as u64 {
            return Err(TransportError::ResourceLimit(
                "maximum body size is below memory threshold",
            ));
        }
        if self.max_open_requests == 0 || self.max_open_messages == 0 {
            return Err(TransportError::ResourceLimit(
                "open request/message limits must be nonzero",
            ));
        }
        if self.max_concurrent_spills == 0 {
            return Err(TransportError::ResourceLimit(
                "spill concurrency must be nonzero",
            ));
        }
        if self.per_connection_spool_quota < self.max_body_size {
            return Err(TransportError::ResourceLimit(
                "spool quota must allow at least one maximum-sized body",
            ));
        }
        if self.initial_message_credit == 0 || self.connection_credit == 0 {
            return Err(TransportError::ResourceLimit(
                "flow-control credits must be nonzero",
            ));
        }
        if self.connection_credit < self.initial_message_credit {
            return Err(TransportError::ResourceLimit(
                "connection credit is below message credit",
            ));
        }
        debug_assert!(MAX_FRAME_PLAINTEXT < u16::MAX as usize);
        Ok(())
    }
}
