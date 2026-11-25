//! Multiplexed request transport shared by vterm clients and servers.
//!
//! This crate deliberately stops below WebSocket/TLS setup and application
//! request execution. It owns the v10 request frame format, correlation IDs,
//! bounded body storage, assembly state, and fair outbound scheduling.

mod body;
mod crypto;
mod error;
mod frame;
mod id;
mod inbound;
mod limits;
mod message;
mod outbound;

pub use body::{BodyAssembler, OutboundBody, ReceivedBody, ReceivedTempFile};
pub use crypto::{decrypt_request_frame, encrypt_request_frame};
pub use error::{Result, TransportError};
pub use frame::{FrameKind, RequestFrame, RequestFrameHeader, MAX_FRAME_PLAINTEXT};
pub use id::RequestId;
pub use inbound::{InboundEvent, InboundMultiplexer};
pub use limits::TransportLimits;
pub use message::{decode_received_message, encode_message, EncodedMessage, ReceivedMessage};
pub use outbound::{OutboundCommand, OutboundMultiplexer, OutboundRequest};
