use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::{mpsc, Notify};

use crate::frame::MAX_FRAME_PAYLOAD;
use crate::{
    EncodedMessage, FrameKind, RequestFrame, RequestId, Result, TransportError, TransportLimits,
};

#[derive(Debug)]
pub struct OutboundRequest {
    pub request_id: RequestId,
    pub response: bool,
}

#[derive(Debug)]
pub enum OutboundCommand {
    Control(RequestFrame),
    Start(OutboundRequest),
    Message {
        request_id: RequestId,
        message_sequence: u32,
        message: EncodedMessage,
    },
    Finish(RequestId),
    Cancel {
        request_id: RequestId,
        reason: String,
    },
    Error {
        request_id: RequestId,
        message: String,
    },
    AddCredit {
        request_id: RequestId,
        message_sequence: u32,
        credits: u32,
    },
}

struct RequestState {
    finish_requested: bool,
    open_messages: usize,
}

struct MessageState {
    request_id: RequestId,
    message_sequence: u32,
    declared_body_len: Option<u64>,
    credit: u32,
    chunks: mpsc::Receiver<ProducedItem>,
}

struct ProducedChunk {
    kind: FrameKind,
    sequence: u32,
    payload: Bytes,
}

enum ProducedItem {
    Chunk(ProducedChunk),
    End,
    Error(String),
}

pub struct OutboundMultiplexer {
    limits: TransportLimits,
    requests: HashMap<RequestId, RequestState>,
    messages: VecDeque<MessageState>,
    control: VecDeque<RequestFrame>,
    commands: mpsc::Receiver<OutboundCommand>,
    notify: Arc<Notify>,
    connection_credit: u32,
}

impl OutboundMultiplexer {
    pub fn new(limits: TransportLimits) -> Result<(Self, mpsc::Sender<OutboundCommand>)> {
        limits.validate()?;
        let connection_credit = limits.connection_credit;
        let (tx, commands) = mpsc::channel(limits.max_open_requests * 2);
        Ok((
            Self {
                limits,
                requests: HashMap::new(),
                messages: VecDeque::new(),
                control: VecDeque::new(),
                commands,
                notify: Arc::new(Notify::new()),
                connection_credit,
            },
            tx,
        ))
    }

    pub async fn next_frame(&mut self) -> Result<Option<RequestFrame>> {
        loop {
            while let Ok(command) = self.commands.try_recv() {
                self.apply(command)?;
            }
            if let Some(frame) = self.control.pop_front() {
                return Ok(Some(frame));
            }
            if let Some(frame) = self.next_data_frame()? {
                return Ok(Some(frame));
            }

            if self.commands.is_closed() && self.requests.is_empty() && self.messages.is_empty() {
                return Ok(None);
            }

            // Arm the notification before checking the queues a second time.
            // This closes the producer-ready race without polling or sleeps.
            let notify = self.notify.clone();
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            while let Ok(command) = self.commands.try_recv() {
                self.apply(command)?;
            }
            if let Some(frame) = self.control.pop_front() {
                return Ok(Some(frame));
            }
            if let Some(frame) = self.next_data_frame()? {
                return Ok(Some(frame));
            }

            tokio::select! {
                command = self.commands.recv() => {
                    if let Some(command) = command {
                        self.apply(command)?;
                    }
                }
                _ = &mut notified, if !self.messages.is_empty() => {}
            }
        }
    }

    fn apply(&mut self, command: OutboundCommand) -> Result<()> {
        match command {
            OutboundCommand::Control(frame) => self.control.push_back(frame),
            OutboundCommand::Start(request) => {
                if self.requests.len() >= self.limits.max_open_requests {
                    return Err(TransportError::ResourceLimit("too many outbound requests"));
                }
                if self.requests.contains_key(&request.request_id) {
                    return Err(TransportError::DuplicateRequest(request.request_id));
                }
                self.requests.insert(
                    request.request_id,
                    RequestState {
                        finish_requested: false,
                        open_messages: 0,
                    },
                );
                self.control.push_back(RequestFrame::new(
                    if request.response {
                        FrameKind::ResponseStart
                    } else {
                        FrameKind::RequestStart
                    },
                    request.request_id,
                    0,
                    0,
                    None,
                    Bytes::new(),
                )?);
            }
            OutboundCommand::Message {
                request_id,
                message_sequence,
                message,
            } => {
                let request = self
                    .requests
                    .get_mut(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                if request.finish_requested {
                    return Err(TransportError::InvalidTransition {
                        request_id,
                        detail: "message queued after request finish",
                    });
                }
                if self.messages.len() >= self.limits.max_open_messages {
                    return Err(TransportError::ResourceLimit("too many outbound messages"));
                }
                if self.messages.iter().any(|state| {
                    state.request_id == request_id && state.message_sequence == message_sequence
                }) {
                    return Err(TransportError::DuplicateMessage {
                        request_id,
                        message_sequence,
                    });
                }
                let metadata_len = message.metadata.len() as u64;
                if metadata_len > self.limits.max_metadata_size as u64 {
                    return Err(TransportError::BodyTooLarge {
                        max: self.limits.max_metadata_size as u64,
                        actual: metadata_len,
                    });
                }
                let body_len = message.body.len();
                if body_len.is_some_and(|len| len > self.limits.max_body_size) {
                    return Err(TransportError::BodyTooLarge {
                        max: self.limits.max_body_size,
                        actual: body_len.unwrap(),
                    });
                }
                let mut start_payload = BytesMut::with_capacity(8);
                start_payload.put_u64_le(metadata_len);
                self.control.push_back(RequestFrame::new(
                    FrameKind::MessageStart,
                    request_id,
                    message_sequence,
                    0,
                    body_len,
                    start_payload.freeze(),
                )?);

                let capacity = self.limits.initial_message_credit.max(2) as usize;
                let (tx, chunks) = mpsc::channel(capacity);
                let notify = self.notify.clone();
                tokio::spawn(async move {
                    produce_message_chunks(message, tx, notify).await;
                });
                self.messages.push_back(MessageState {
                    request_id,
                    message_sequence,
                    declared_body_len: body_len,
                    credit: self.limits.initial_message_credit,
                    chunks,
                });
                request.open_messages += 1;
            }
            OutboundCommand::Finish(request_id) => {
                let request = self
                    .requests
                    .get_mut(&request_id)
                    .ok_or(TransportError::UnknownRequest(request_id))?;
                request.finish_requested = true;
                self.maybe_finish_request(request_id)?;
            }
            OutboundCommand::Cancel { request_id, reason } => {
                self.remove_request(request_id);
                self.control.push_back(RequestFrame::new(
                    FrameKind::Cancel,
                    request_id,
                    0,
                    0,
                    None,
                    bounded_control_payload(reason),
                )?);
            }
            OutboundCommand::Error {
                request_id,
                message,
            } => {
                self.remove_request(request_id);
                self.control.push_back(RequestFrame::new(
                    FrameKind::Error,
                    request_id,
                    0,
                    0,
                    None,
                    bounded_control_payload(message),
                )?);
            }
            OutboundCommand::AddCredit {
                request_id,
                message_sequence,
                credits,
            } => {
                if credits == 0 {
                    return Ok(());
                }
                let Some(state) = self.messages.iter_mut().find(|state| {
                    state.request_id == request_id && state.message_sequence == message_sequence
                }) else {
                    // The acknowledgement for the final chunk may cross the
                    // locally queued MessageEnd, or arrive after the request
                    // was cancelled. The per-message credit is meaningless
                    // once the producer state has been retired, but the peer
                    // only grants credit for frames it actually consumed, so
                    // the connection-level credit must still be restored —
                    // dropping it here permanently leaks send budget and
                    // eventually stalls every request on this connection.
                    self.connection_credit = self
                        .connection_credit
                        .saturating_add(credits)
                        .min(self.limits.connection_credit);
                    return Ok(());
                };
                state.credit = state
                    .credit
                    .saturating_add(credits)
                    .min(self.limits.initial_message_credit);
                self.connection_credit = self
                    .connection_credit
                    .saturating_add(credits)
                    .min(self.limits.connection_credit);
            }
        }
        Ok(())
    }

    fn next_data_frame(&mut self) -> Result<Option<RequestFrame>> {
        let count = self.messages.len();
        for _ in 0..count {
            let mut state = self.messages.pop_front().expect("message count changed");
            if state.credit == 0 || self.connection_credit == 0 {
                self.messages.push_back(state);
                continue;
            }
            match state.chunks.try_recv() {
                Ok(ProducedItem::Chunk(chunk)) => {
                    state.credit -= 1;
                    self.connection_credit -= 1;
                    let frame = RequestFrame::new(
                        chunk.kind,
                        state.request_id,
                        state.message_sequence,
                        chunk.sequence,
                        None,
                        chunk.payload,
                    )?;
                    self.messages.push_back(state);
                    return Ok(Some(frame));
                }
                Ok(ProducedItem::End) => {
                    let request_id = state.request_id;
                    let message_sequence = state.message_sequence;
                    self.control.push_back(RequestFrame::new(
                        FrameKind::MessageEnd,
                        request_id,
                        message_sequence,
                        0,
                        state.declared_body_len,
                        Bytes::new(),
                    )?);
                    if let Some(request) = self.requests.get_mut(&request_id) {
                        request.open_messages = request.open_messages.saturating_sub(1);
                    }
                    self.maybe_finish_request(request_id)?;
                }
                Ok(ProducedItem::Error(message)) => {
                    let request_id = state.request_id;
                    self.remove_request(request_id);
                    self.control.push_back(RequestFrame::new(
                        FrameKind::Error,
                        request_id,
                        0,
                        0,
                        None,
                        bounded_control_payload(message),
                    )?);
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    self.messages.push_back(state);
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    let request_id = state.request_id;
                    self.remove_request(request_id);
                    self.control.push_back(RequestFrame::new(
                        FrameKind::Error,
                        request_id,
                        0,
                        0,
                        state.declared_body_len,
                        bounded_control_payload("message body producer stopped".to_string()),
                    )?);
                }
            }
        }
        Ok(None)
    }

    fn maybe_finish_request(&mut self, request_id: RequestId) -> Result<()> {
        let ready = self
            .requests
            .get(&request_id)
            .is_some_and(|state| state.finish_requested && state.open_messages == 0);
        if ready {
            self.requests.remove(&request_id);
            self.control.push_back(RequestFrame::new(
                FrameKind::RequestEnd,
                request_id,
                0,
                0,
                None,
                Bytes::new(),
            )?);
        }
        Ok(())
    }

    fn remove_request(&mut self, request_id: RequestId) {
        self.requests.remove(&request_id);
        self.messages.retain(|state| state.request_id != request_id);
    }
}

fn bounded_control_payload(message: String) -> Bytes {
    let bytes = message.into_bytes();
    if bytes.len() <= MAX_FRAME_PAYLOAD {
        Bytes::from(bytes)
    } else {
        Bytes::copy_from_slice(&bytes[..MAX_FRAME_PAYLOAD])
    }
}

async fn produce_message_chunks(
    mut message: EncodedMessage,
    tx: mpsc::Sender<ProducedItem>,
    notify: Arc<Notify>,
) {
    let mut sequence = 0u32;
    for metadata in message.metadata.chunks(MAX_FRAME_PAYLOAD) {
        if tx
            .send(ProducedItem::Chunk(ProducedChunk {
                kind: FrameKind::Metadata,
                sequence,
                payload: Bytes::copy_from_slice(metadata),
            }))
            .await
            .is_err()
        {
            return;
        }
        sequence = sequence.wrapping_add(1);
        notify.notify_one();
    }
    loop {
        match message.body.read_chunk(MAX_FRAME_PAYLOAD).await {
            Ok(Some(payload)) => {
                if tx
                    .send(ProducedItem::Chunk(ProducedChunk {
                        kind: FrameKind::Body,
                        sequence,
                        payload,
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
                sequence = sequence.wrapping_add(1);
                notify.notify_one();
            }
            Ok(None) => break,
            Err(error) => {
                let _ = tx.send(ProducedItem::Error(error.to_string())).await;
                drop(tx);
                notify.notify_one();
                return;
            }
        }
    }
    let _ = tx.send(ProducedItem::End).await;
    drop(tx);
    notify.notify_one();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode_message;
    use vterm_common::SessionId;
    use vterm_core::protocol::Message;

    #[tokio::test]
    async fn emits_start_message_chunks_and_end() {
        let limits = TransportLimits::default();
        let (mut mux, tx) = OutboundMultiplexer::new(limits).unwrap();
        let request_id = RequestId::new();
        tx.send(OutboundCommand::Start(OutboundRequest {
            request_id,
            response: false,
        }))
        .await
        .unwrap();
        tx.send(OutboundCommand::Message {
            request_id,
            message_sequence: 0,
            message: encode_message(Message::FetchHistoryRaw {
                session_id: SessionId::new(),
                before_offset: 1,
                max_bytes: 2,
            })
            .unwrap(),
        })
        .await
        .unwrap();
        tx.send(OutboundCommand::Finish(request_id)).await.unwrap();

        let mut kinds = Vec::new();
        while kinds.last() != Some(&FrameKind::RequestEnd) {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(1), mux.next_frame())
                .await
                .unwrap_or_else(|_| panic!("timed out after frames {kinds:?}"))
                .unwrap()
                .unwrap();
            kinds.push(frame.header.kind);
        }
        assert_eq!(kinds[0], FrameKind::RequestStart);
        assert_eq!(kinds[1], FrameKind::MessageStart);
        assert!(kinds.contains(&FrameKind::Metadata));
        assert!(kinds.contains(&FrameKind::MessageEnd));
        assert_eq!(kinds.last(), Some(&FrameKind::RequestEnd));
    }

    #[tokio::test]
    async fn round_robins_large_messages_at_frame_granularity() {
        let limits = TransportLimits::default();
        let (mut mux, tx) = OutboundMultiplexer::new(limits).unwrap();
        let first = RequestId::new();
        let second = RequestId::new();
        for (request_id, fill) in [(first, 1u8), (second, 2u8)] {
            tx.send(OutboundCommand::Start(OutboundRequest {
                request_id,
                response: false,
            }))
            .await
            .unwrap();
            tx.send(OutboundCommand::Message {
                request_id,
                message_sequence: 0,
                message: EncodedMessage {
                    metadata: Bytes::from_static(b"{}"),
                    body: crate::OutboundBody::from_vec(vec![fill; MAX_FRAME_PAYLOAD * 3]),
                },
            })
            .await
            .unwrap();
            tx.send(OutboundCommand::Finish(request_id)).await.unwrap();
        }

        let mut body_order = Vec::new();
        while body_order.len() < 4 {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(1), mux.next_frame())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if matches!(frame.header.kind, FrameKind::Metadata | FrameKind::Body) {
                tx.send(OutboundCommand::AddCredit {
                    request_id: frame.header.request_id,
                    message_sequence: frame.header.message_sequence,
                    credits: 1,
                })
                .await
                .unwrap();
            }
            if frame.header.kind == FrameKind::Body {
                body_order.push(frame.header.request_id);
            }
        }
        assert_eq!(body_order, vec![first, second, first, second]);
    }

    async fn send_small_request(tx: &mpsc::Sender<OutboundCommand>, request_id: RequestId) {
        tx.send(OutboundCommand::Start(OutboundRequest {
            request_id,
            response: false,
        }))
        .await
        .unwrap();
        tx.send(OutboundCommand::Message {
            request_id,
            message_sequence: 0,
            message: encode_message(Message::FetchHistoryRaw {
                session_id: SessionId::new(),
                before_offset: 1,
                max_bytes: 2,
            })
            .unwrap(),
        })
        .await
        .unwrap();
        tx.send(OutboundCommand::Finish(request_id)).await.unwrap();
    }

    #[tokio::test]
    async fn restores_connection_credit_from_late_window_updates() {
        let limits = TransportLimits {
            connection_credit: 2,
            initial_message_credit: 2,
            ..TransportLimits::default()
        };
        let (mut outbound, tx) = OutboundMultiplexer::new(limits).unwrap();

        // First request retires while a connection credit remains.
        let first = RequestId::new();
        send_small_request(&tx, first).await;
        loop {
            let frame =
                tokio::time::timeout(std::time::Duration::from_secs(1), outbound.next_frame())
                    .await
                    .expect("first request should complete")
                    .unwrap()
                    .unwrap();
            if frame.header.kind == FrameKind::RequestEnd {
                break;
            }
        }

        // Second request spends the last connection credit on its data
        // chunk; its end-of-message marker is then gated on new credit.
        let second = RequestId::new();
        send_small_request(&tx, second).await;
        loop {
            let frame =
                tokio::time::timeout(std::time::Duration::from_secs(1), outbound.next_frame())
                    .await
                    .expect("second request data frame should flow")
                    .unwrap()
                    .unwrap();
            if matches!(frame.header.kind, FrameKind::Metadata | FrameKind::Body) {
                break;
            }
        }

        // The acknowledgement for the first request arrives only now, after
        // its producer state was retired. It must still restore the
        // connection-level credit so the second request can finish.
        tx.send(OutboundCommand::AddCredit {
            request_id: first,
            message_sequence: 0,
            credits: 1,
        })
        .await
        .unwrap();

        loop {
            let frame =
                tokio::time::timeout(std::time::Duration::from_secs(1), outbound.next_frame())
                    .await
                    .expect("late window updates must restore connection credit")
                    .unwrap()
                    .unwrap();
            if frame.header.kind == FrameKind::RequestEnd {
                break;
            }
        }
    }
}
