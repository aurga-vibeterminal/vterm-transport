use crate::RequestId;

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("request frame is too short: expected at least {expected} bytes, got {actual}")]
    FrameTooShort { expected: usize, actual: usize },
    #[error("invalid request frame magic")]
    InvalidMagic,
    #[error("unsupported request frame version {0}")]
    UnsupportedVersion(u8),
    #[error("unknown request frame kind {0}")]
    UnknownFrameKind(u8),
    #[error("invalid request frame flags 0x{0:04x}")]
    InvalidFlags(u16),
    #[error("request frame payload length mismatch: declared {declared}, actual {actual}")]
    PayloadLengthMismatch { declared: usize, actual: usize },
    #[error("request frame exceeds the {max}-byte plaintext limit: {actual}")]
    FrameTooLarge { max: usize, actual: usize },
    #[error("request id zero is reserved")]
    ReservedRequestId,
    #[error("request {0} is already open")]
    DuplicateRequest(RequestId),
    #[error("request {0} is not open")]
    UnknownRequest(RequestId),
    #[error("request {request_id} message {message_sequence} is already open")]
    DuplicateMessage {
        request_id: RequestId,
        message_sequence: u32,
    },
    #[error("request {request_id} has no open message {message_sequence}")]
    UnknownMessage {
        request_id: RequestId,
        message_sequence: u32,
    },
    #[error(
        "request {request_id} message {message_sequence} expected chunk {expected}, got {actual}"
    )]
    ChunkSequence {
        request_id: RequestId,
        message_sequence: u32,
        expected: u32,
        actual: u32,
    },
    #[error("request {request_id} message {message_sequence} length mismatch: declared {declared}, received {received}")]
    BodyLengthMismatch {
        request_id: RequestId,
        message_sequence: u32,
        declared: u64,
        received: u64,
    },
    #[error("transport resource limit exceeded: {0}")]
    ResourceLimit(&'static str),
    #[error("message body exceeds the {max}-byte limit: {actual}")]
    BodyTooLarge { max: u64, actual: u64 },
    #[error("invalid frame transition for request {request_id}: {detail}")]
    InvalidTransition {
        request_id: RequestId,
        detail: &'static str,
    },
    #[error("message metadata error: {0}")]
    Message(String),
    #[error("body I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("body worker stopped before completing")]
    BodyWorkerStopped,
}

pub type Result<T> = std::result::Result<T, TransportError>;
