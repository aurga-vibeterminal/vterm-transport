use std::collections::HashMap;

use bytes::{BufMut, BytesMut};
use vterm_core::protocol::Message;

use crate::{
    body::SpoolBudget, BodyAssembler, FrameKind, ReceivedMessage, RequestFrame, RequestId, Result,
    TransportError, TransportLimits,
};

#[derive(Debug)]
pub enum InboundEvent {
    RequestStarted {
        request_id: RequestId,
        response: bool,
    },
    Message {
        request_id: RequestId,
        message_sequence: u32,
        message: ReceivedMessage,
    },
    RequestFinished(RequestId),
    Cancelled {
        request_id: RequestId,
        reason: String,
    },
    Error {
        request_id: RequestId,
        message: String,
    },
    WindowUpdate(RequestFrame),
    /// Metadata completed for a message whose body streams incrementally
    /// (see `set_stream_classifier`): body frames follow as `StreamChunk`
    /// events instead of being spooled into a `ReceivedBody`.
    StreamStarted {
        request_id: RequestId,
        message_sequence: u32,
        metadata: Message,
    },
    /// One body chunk of a streaming message. The accompanying
    /// `WindowUpdate` event carries the flow-control credit as usual.
    StreamChunk {
        request_id: RequestId,
        message_sequence: u32,
        payload: bytes::Bytes,
    },
    /// A streaming message ended cleanly (MessageEnd received).
    StreamEnded {
        request_id: RequestId,
        message_sequence: u32,
    },
    /// One body frame was absorbed into an assembling message. Emitted per
    /// body frame so clients can surface live download progress; `declared`
    /// is the frame header's body length when the sender declared one.
    BodyProgress {
        request_id: RequestId,
        received: u64,
        declared: Option<u64>,
    },
}

struct RequestState {
    messages: HashMap<u32, MessageState>,
}

struct MessageState {
    next_chunk_sequence: u32,
    metadata_len: u64,
    metadata: BytesMut,
    body: BodyAssembler,
    received_body_len: u64,
    declared_body_len: Option<u64>,
    /// Parsed once the metadata bytes are complete; drives classification.
    parsed_metadata: Option<Message>,
    /// Streaming bodies are surfaced chunk-by-chunk, never spooled.
    streaming: bool,
}

pub struct InboundMultiplexer {
    limits: TransportLimits,
    requests: HashMap<RequestId, RequestState>,
    open_messages: usize,
    spool_budget: std::sync::Arc<SpoolBudget>,
    stream_classifier: Option<std::sync::Arc<dyn Fn(&Message) -> bool + Send + Sync>>,
}

impl InboundMultiplexer {
    pub fn new(limits: TransportLimits) -> Result<Self> {
        limits.validate()?;
        let spool_budget = SpoolBudget::new(&limits);
        Ok(Self {
            limits,
            requests: HashMap::new(),
            open_messages: 0,
            spool_budget,
            stream_classifier: None,
        })
    }

    /// Classify messages whose bodies should stream incrementally: when the
    /// metadata of a message completes and the classifier accepts it, the
    /// body surfaces as `StreamStarted`/`StreamChunk`/`StreamEnded` events
    /// instead of being assembled into a `ReceivedBody` (no spooling, no
    /// `max_body_size` cap).
    pub fn set_stream_classifier(
        &mut self,
        classifier: impl Fn(&Message) -> bool + Send + Sync + 'static,
    ) {
        self.stream_classifier = Some(std::sync::Arc::new(classifier));
    }

    pub async fn accept(&mut self, frame: RequestFrame) -> Result<Vec<InboundEvent>> {
        let request_id = frame.header.request_id;
        match frame.header.kind {
            FrameKind::RequestStart | FrameKind::ResponseStart => {
                if self.requests.len() >= self.limits.max_open_requests {
                    return Err(TransportError::ResourceLimit("too many inbound requests"));
                }
                if self
                    .requests
                    .insert(
                        request_id,
                        RequestState {
                            messages: HashMap::new(),
                        },
                    )
                    .is_some()
                {
                    return Err(TransportError::DuplicateRequest(request_id));
                }
                Ok(vec![InboundEvent::RequestStarted {
                    request_id,
                    response: frame.header.kind == FrameKind::ResponseStart,
                }])
            }
            FrameKind::MessageStart => {
                if self.open_messages >= self.limits.max_open_messages {
                    return Err(TransportError::ResourceLimit("too many inbound messages"));
                }
                if frame.payload.len() != 8 {
                    return Err(TransportError::Message(
                        "message start metadata length must be eight bytes".into(),
                    ));
                }
                let metadata_len = u64::from_le_bytes(frame.payload[..8].try_into().unwrap());
                if metadata_len > self.limits.max_metadata_size as u64 {
                    return Err(TransportError::BodyTooLarge {
                        max: self.limits.max_metadata_size as u64,
                        actual: metadata_len,
                    });
                }
                let request = self
                    .requests
                    .get_mut(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                let message_sequence = frame.header.message_sequence;
                if request.messages.contains_key(&message_sequence) {
                    return Err(TransportError::DuplicateMessage {
                        request_id,
                        message_sequence,
                    });
                }
                let body = BodyAssembler::new_with_budget(
                    frame.header.declared_body_len,
                    self.limits.clone(),
                    self.spool_budget.clone(),
                )
                .await?;
                request.messages.insert(
                    message_sequence,
                    MessageState {
                        next_chunk_sequence: 0,
                        metadata_len,
                        metadata: BytesMut::with_capacity(metadata_len as usize),
                        body,
                        received_body_len: 0,
                        declared_body_len: frame.header.declared_body_len,
                        parsed_metadata: None,
                        streaming: false,
                    },
                );
                self.open_messages += 1;
                Ok(Vec::new())
            }
            FrameKind::Metadata | FrameKind::Body => {
                let message_sequence = frame.header.message_sequence;
                let request = self
                    .requests
                    .get_mut(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                let message = request.messages.get_mut(&message_sequence).ok_or(
                    TransportError::UnknownMessage {
                        request_id,
                        message_sequence,
                    },
                )?;
                if frame.header.chunk_sequence != message.next_chunk_sequence {
                    return Err(TransportError::ChunkSequence {
                        request_id,
                        message_sequence,
                        expected: message.next_chunk_sequence,
                        actual: frame.header.chunk_sequence,
                    });
                }
                message.next_chunk_sequence = message.next_chunk_sequence.wrapping_add(1);
                let mut stream_event = None;
                match frame.header.kind {
                    FrameKind::Metadata => {
                        if message.metadata.len() as u64 + frame.payload.len() as u64
                            > message.metadata_len
                        {
                            return Err(TransportError::BodyTooLarge {
                                max: message.metadata_len,
                                actual: message.metadata.len() as u64 + frame.payload.len() as u64,
                            });
                        }
                        message.metadata.extend_from_slice(&frame.payload);
                        // Metadata complete: classify streaming bodies before
                        // the first body frame can arrive.
                        if message.parsed_metadata.is_none()
                            && message.metadata.len() as u64 == message.metadata_len
                        {
                            let metadata = Message::deserialize(&message.metadata)
                                .map_err(|error| TransportError::Message(error.to_string()))?;
                            if self
                                .stream_classifier
                                .as_ref()
                                .is_some_and(|classify| classify(&metadata))
                            {
                                message.streaming = true;
                                stream_event = Some(InboundEvent::StreamStarted {
                                    request_id,
                                    message_sequence,
                                    metadata: metadata.clone(),
                                });
                            }
                            message.parsed_metadata = Some(metadata);
                        }
                    }
                    FrameKind::Body => {
                        if message.metadata.len() as u64 != message.metadata_len {
                            return Err(TransportError::InvalidTransition {
                                request_id,
                                detail: "body arrived before metadata completed",
                            });
                        }
                        message.received_body_len += frame.payload.len() as u64;
                        if message.streaming {
                            stream_event = Some(InboundEvent::StreamChunk {
                                request_id,
                                message_sequence,
                                payload: frame.payload.clone(),
                            });
                        } else {
                            message.body.push(&frame.payload).await?;
                        }
                    }
                    _ => unreachable!(),
                }
                let mut credit = BytesMut::with_capacity(4);
                credit.put_u32_le(1);
                let progress = if frame.header.kind == FrameKind::Body {
                    vec![InboundEvent::BodyProgress {
                        request_id,
                        received: message.received_body_len,
                        declared: message.declared_body_len,
                    }]
                } else {
                    Vec::new()
                };
                let mut events = vec![InboundEvent::WindowUpdate(RequestFrame::new(
                    FrameKind::WindowUpdate,
                    request_id,
                    message_sequence,
                    0,
                    None,
                    credit.freeze(),
                )?)];
                events.extend(progress);
                if let Some(event) = stream_event {
                    events.push(event);
                }
                Ok(events)
            }
            FrameKind::MessageEnd => {
                let message_sequence = frame.header.message_sequence;
                let request = self
                    .requests
                    .get_mut(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                let message = request.messages.remove(&message_sequence).ok_or(
                    TransportError::UnknownMessage {
                        request_id,
                        message_sequence,
                    },
                )?;
                self.open_messages = self.open_messages.saturating_sub(1);
                if message.metadata.len() as u64 != message.metadata_len {
                    return Err(TransportError::BodyLengthMismatch {
                        request_id,
                        message_sequence,
                        declared: message.metadata_len,
                        received: message.metadata.len() as u64,
                    });
                }
                if let Some(declared) = message.declared_body_len {
                    if declared != message.received_body_len {
                        return Err(TransportError::BodyLengthMismatch {
                            request_id,
                            message_sequence,
                            declared,
                            received: message.received_body_len,
                        });
                    }
                }
                if message.streaming {
                    return Ok(vec![InboundEvent::StreamEnded {
                        request_id,
                        message_sequence,
                    }]);
                }
                let metadata = match message.parsed_metadata {
                    Some(metadata) => metadata,
                    None => Message::deserialize(&message.metadata)
                        .map_err(|error| TransportError::Message(error.to_string()))?,
                };
                let body = message.body.finish().await?;
                Ok(vec![InboundEvent::Message {
                    request_id,
                    message_sequence,
                    message: ReceivedMessage { metadata, body },
                }])
            }
            FrameKind::RequestEnd => {
                let request = self
                    .requests
                    .remove(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                if !request.messages.is_empty() {
                    return Err(TransportError::InvalidTransition {
                        request_id,
                        detail: "request ended with open messages",
                    });
                }
                Ok(vec![InboundEvent::RequestFinished(request_id)])
            }
            FrameKind::Cancel | FrameKind::Error => {
                // A request's inbound framing is retired at RequestEnd, but
                // its handler/response may still be active. Cancellation and
                // correlated errors therefore remain valid after that point.
                let _ = self.remove_request(request_id);
                let text = String::from_utf8(frame.payload.to_vec())
                    .map_err(|error| TransportError::Message(error.to_string()))?;
                if frame.header.kind == FrameKind::Cancel {
                    Ok(vec![InboundEvent::Cancelled {
                        request_id,
                        reason: text,
                    }])
                } else {
                    Ok(vec![InboundEvent::Error {
                        request_id,
                        message: text,
                    }])
                }
            }
            FrameKind::WindowUpdate => {
                if frame.payload.len() != 4 {
                    return Err(TransportError::Message(
                        "window update must contain a u32 credit".into(),
                    ));
                }
                Ok(Vec::new())
            }
        }
    }

    pub fn decode_window_update(frame: &RequestFrame) -> Result<u32> {
        if frame.header.kind != FrameKind::WindowUpdate || frame.payload.len() != 4 {
            return Err(TransportError::Message("invalid window update".into()));
        }
        Ok(u32::from_le_bytes(frame.payload[..4].try_into().unwrap()))
    }

    fn remove_request(&mut self, request_id: RequestId) -> Result<()> {
        let request = self
            .requests
            .remove(&request_id)
            .ok_or(TransportError::UnknownRequest(request_id))?;
        self.open_messages = self.open_messages.saturating_sub(request.messages.len());
        Ok(())
    }

    pub fn abort_all(&mut self) {
        self.requests.clear();
        self.open_messages = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{encode_message, OutboundCommand, OutboundMultiplexer, OutboundRequest};
    use vterm_common::SessionId;

    /// A streaming-classified message must surface its body as ordered
    /// StreamChunk events (never spooled) and end with StreamEnded.
    #[tokio::test]
    async fn streams_classified_message_bodies() {
        let limits = TransportLimits::default();
        let (mut outbound, tx) = OutboundMultiplexer::new(limits.clone()).unwrap();
        let mut inbound = InboundMultiplexer::new(limits).unwrap();
        inbound.set_stream_classifier(|message| matches!(message, Message::SaveFile { .. }));
        let id = RequestId::new();
        let body: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        tx.send(OutboundCommand::Start(OutboundRequest {
            request_id: id,
            response: false,
        }))
        .await
        .unwrap();
        tx.send(OutboundCommand::Message {
            request_id: id,
            message_sequence: 0,
            message: crate::EncodedMessage {
                metadata: encode_message(Message::SaveFile {
                    session_id: SessionId::new(),
                    path: "file".into(),
                    data: vec![],
                })
                .unwrap()
                .metadata,
                body: crate::OutboundBody::from_vec(body.clone()),
            },
        })
        .await
        .unwrap();
        tx.send(OutboundCommand::Finish(id)).await.unwrap();

        let mut started = false;
        let mut ended = false;
        let mut reassembled = Vec::new();
        loop {
            let frame = outbound.next_frame().await.unwrap().unwrap();
            if frame.header.kind == FrameKind::WindowUpdate {
                continue;
            }
            for event in inbound.accept(frame).await.unwrap() {
                match event {
                    InboundEvent::WindowUpdate(update) => {
                        tx.send(OutboundCommand::AddCredit {
                            request_id: update.header.request_id,
                            message_sequence: update.header.message_sequence,
                            credits: InboundMultiplexer::decode_window_update(&update).unwrap(),
                        })
                        .await
                        .unwrap();
                    }
                    InboundEvent::StreamStarted { metadata, .. } => {
                        assert!(matches!(metadata, Message::SaveFile { .. }));
                        assert!(!started, "duplicate StreamStarted");
                        started = true;
                    }
                    InboundEvent::StreamChunk { payload, .. } => {
                        assert!(started, "chunk before StreamStarted");
                        assert!(!ended, "chunk after StreamEnded");
                        reassembled.extend_from_slice(&payload);
                    }
                    InboundEvent::StreamEnded { .. } => {
                        assert!(started, "StreamEnded before StreamStarted");
                        ended = true;
                    }
                    InboundEvent::Message { .. } => {
                        panic!("streaming message must not be assembled")
                    }
                    InboundEvent::RequestFinished(_) => {
                        assert!(started && ended);
                        assert_eq!(reassembled, body);
                        return;
                    }
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn round_trips_a_multiplexed_message() {
        let limits = TransportLimits::default();
        let (mut outbound, tx) = OutboundMultiplexer::new(limits.clone()).unwrap();
        let mut inbound = InboundMultiplexer::new(limits).unwrap();
        let id = RequestId::new();
        tx.send(OutboundCommand::Start(OutboundRequest {
            request_id: id,
            response: false,
        }))
        .await
        .unwrap();
        tx.send(OutboundCommand::Message {
            request_id: id,
            message_sequence: 0,
            message: encode_message(Message::SaveFile {
                session_id: SessionId::new(),
                path: "file".into(),
                data: vec![9; 100_000],
            })
            .unwrap(),
        })
        .await
        .unwrap();
        tx.send(OutboundCommand::Finish(id)).await.unwrap();

        let mut received = None;
        loop {
            let frame = outbound.next_frame().await.unwrap().unwrap();
            if frame.header.kind == FrameKind::WindowUpdate {
                continue;
            }
            let events = inbound.accept(frame).await.unwrap();
            for event in events {
                match event {
                    InboundEvent::WindowUpdate(update) => {
                        tx.send(OutboundCommand::AddCredit {
                            request_id: update.header.request_id,
                            message_sequence: update.header.message_sequence,
                            credits: InboundMultiplexer::decode_window_update(&update).unwrap(),
                        })
                        .await
                        .unwrap();
                    }
                    InboundEvent::Message { message, .. } => received = Some(message),
                    InboundEvent::RequestFinished(_) => {
                        let restored = crate::decode_received_message(received.unwrap())
                            .await
                            .unwrap();
                        assert!(
                            matches!(restored, Message::SaveFile { data, .. } if data == vec![9; 100_000])
                        );
                        return;
                    }
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn accepts_cancellation_after_request_input_finished() {
        let mut inbound = InboundMultiplexer::new(TransportLimits::default()).unwrap();
        let request_id = RequestId::new();
        inbound
            .accept(
                RequestFrame::new(
                    FrameKind::RequestStart,
                    request_id,
                    0,
                    0,
                    None,
                    bytes::Bytes::new(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        inbound
            .accept(
                RequestFrame::new(
                    FrameKind::RequestEnd,
                    request_id,
                    0,
                    0,
                    None,
                    bytes::Bytes::new(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let events = inbound
            .accept(
                RequestFrame::new(
                    FrameKind::Cancel,
                    request_id,
                    0,
                    0,
                    None,
                    bytes::Bytes::from_static(b"cancelled"),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            events.as_slice(),
            [InboundEvent::Cancelled { request_id: id, reason }] if *id == request_id && reason == "cancelled"
        ));
    }
}
