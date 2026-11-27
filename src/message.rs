use bytes::Bytes;
use vterm_core::protocol::{ByteData, Message};

use crate::{OutboundBody, ReceivedBody, Result, TransportError};

#[derive(Debug)]
pub struct EncodedMessage {
    pub metadata: Bytes,
    pub body: OutboundBody,
}

#[derive(Debug)]
pub struct ReceivedMessage {
    pub metadata: Message,
    pub body: ReceivedBody,
}

pub fn encode_message(message: Message) -> Result<EncodedMessage> {
    let (metadata, body) = match message {
        Message::SaveFile {
            session_id,
            path,
            data,
        } => (
            Message::SaveFile {
                session_id,
                path,
                data: Vec::new(),
            },
            OutboundBody::from_vec(data),
        ),
        Message::FileContent {
            session_id,
            path,
            data,
            diff_ranges,
            error,
        } => (
            Message::FileContent {
                session_id,
                path,
                data: Vec::new(),
                diff_ranges,
                error,
            },
            OutboundBody::from_vec(data),
        ),
        Message::HistoryRawChunk {
            session_id,
            start_offset,
            end_offset,
            data,
        } => (
            Message::HistoryRawChunk {
                session_id,
                start_offset,
                end_offset,
                data: Vec::new(),
            },
            OutboundBody::from_vec(data),
        ),
        Message::TranscribeAudio {
            window_id,
            event_id,
            context,
            data,
            compressed,
        } => (
            Message::TranscribeAudio {
                window_id,
                event_id,
                context,
                data: ByteData::default(),
                compressed,
            },
            OutboundBody::from_vec(data.0),
        ),
        Message::GitDiffResult {
            session_id,
            path,
            diff,
        } => (
            Message::GitDiffResult {
                session_id,
                path,
                diff: Vec::new(),
            },
            OutboundBody::from_vec(diff),
        ),
        Message::PathContentList {
            session_id,
            path,
            items,
            listing_generation,
        } if !items.is_empty() => {
            let body = Message::PathContentList {
                session_id,
                path: path.clone(),
                items,
                listing_generation,
            }
            .to_binary_frame()
            .expect("PathContentList always has a binary transport frame");
            (
                Message::PathContentList {
                    session_id,
                    path,
                    items: Vec::new(),
                    listing_generation,
                },
                OutboundBody::from_vec(body),
            )
        }
        Message::ScreenComputerUseResult {
            request_id,
            server_id,
            mut result,
            error,
            ..
        } => {
            let image_data = result
                .as_mut()
                .map(|response| response.take_image_data())
                .unwrap_or_default();
            (
                Message::ScreenComputerUseResult {
                    request_id,
                    server_id,
                    result,
                    error,
                    image_data: ByteData::default(),
                },
                OutboundBody::from_vec(image_data),
            )
        }
        // Bulk messages whose metadata carries no raw-bytes field (e.g.
        // DownloadResult) flow through the fallback arm with an empty body;
        // senders that stream a file off disk overwrite `body` afterwards.
        other => (other, OutboundBody::Empty),
    };
    let metadata = metadata
        .serialize()
        .map_err(|error| TransportError::Message(error.to_string()))?;
    Ok(EncodedMessage {
        metadata: Bytes::from(metadata),
        body,
    })
}

pub async fn decode_received_message(received: ReceivedMessage) -> Result<Message> {
    let body = received.body.into_vec().await?;
    match received.metadata {
        Message::SaveFile {
            session_id,
            path,
            data,
        } if data.is_empty() => Ok(Message::SaveFile {
            session_id,
            path,
            data: body,
        }),
        Message::FileContent {
            session_id,
            path,
            data,
            diff_ranges,
            error,
        } if data.is_empty() => Ok(Message::FileContent {
            session_id,
            path,
            data: body,
            diff_ranges,
            error,
        }),
        Message::HistoryRawChunk {
            session_id,
            start_offset,
            end_offset,
            data,
        } if data.is_empty() => Ok(Message::HistoryRawChunk {
            session_id,
            start_offset,
            end_offset,
            data: body,
        }),
        Message::TranscribeAudio {
            window_id,
            event_id,
            context,
            data,
            compressed,
        } if data.is_empty() => Ok(Message::TranscribeAudio {
            window_id,
            event_id,
            context,
            data: ByteData(body),
            compressed,
        }),
        Message::GitDiffResult {
            session_id,
            path,
            diff,
        } if diff.is_empty() => Ok(Message::GitDiffResult {
            session_id,
            path,
            // Raw bytes: the client decodes with the user-selected encoding.
            diff: body,
        }),
        Message::PathContentList { items, .. } if items.is_empty() && !body.is_empty() => {
            Message::from_transport_binary(&body)
                .map_err(|error| TransportError::Message(error.to_string()))
        }
        Message::ScreenComputerUseResult {
            request_id,
            server_id,
            mut result,
            error,
            image_data,
        } if image_data.is_empty() => {
            if let Some(response) = &mut result {
                response.restore_image_data(body);
            }
            Ok(Message::ScreenComputerUseResult {
                request_id,
                server_id,
                result,
                error,
                image_data: ByteData::default(),
            })
        }
        metadata if body.is_empty() => Ok(metadata),
        _ => Err(TransportError::Message(
            "message metadata does not accept a transport body".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vterm_common::{FileListItem, SessionId};

    #[tokio::test]
    async fn extracts_and_restores_save_file_body() {
        let message = Message::SaveFile {
            session_id: SessionId::new(),
            path: "x".into(),
            data: vec![3; 128],
        };
        let encoded = encode_message(message).unwrap();
        assert_eq!(encoded.body.len(), Some(128));
        let metadata = Message::deserialize(&encoded.metadata).unwrap();
        assert!(matches!(metadata, Message::SaveFile { ref data, .. } if data.is_empty()));
        let restored = decode_received_message(ReceivedMessage {
            metadata,
            body: ReceivedBody::Memory(Bytes::from(vec![3; 128])),
        })
        .await
        .unwrap();
        assert!(matches!(restored, Message::SaveFile { data, .. } if data == vec![3; 128]));
    }

    #[tokio::test]
    async fn git_diff_result_body_stays_raw_bytes() {
        // GBK-encoded diff content ("你好" in GBK) must survive the transport
        // as raw bytes — the client decodes with the user-selected encoding.
        let gbk_diff = b"diff --git \xC4\xE3\xBA\xC3".to_vec();
        let message = Message::GitDiffResult {
            session_id: SessionId::new(),
            path: "a.txt".into(),
            diff: gbk_diff.clone(),
        };
        let encoded = encode_message(message).unwrap();
        assert_eq!(encoded.body.len(), Some(gbk_diff.len() as u64));
        let metadata = Message::deserialize(&encoded.metadata).unwrap();
        assert!(matches!(metadata, Message::GitDiffResult { ref diff, .. } if diff.is_empty()));
        let restored = decode_received_message(ReceivedMessage {
            metadata,
            body: ReceivedBody::Memory(Bytes::from(gbk_diff.clone())),
        })
        .await
        .unwrap();
        assert!(matches!(restored, Message::GitDiffResult { ref diff, .. } if *diff == gbk_diff));
    }

    #[tokio::test]
    async fn path_content_list_uses_compact_binary_body() {
        let session_id = SessionId::new();
        let mut modified = FileListItem::file("Cargo.toml".into());
        modified.git_modified = true;
        let mut ignored = FileListItem::directory("target".into());
        ignored.git_ignored = true;
        let encoded = encode_message(Message::PathContentList {
            session_id,
            path: "C:\\work".into(),
            items: vec![modified.clone(), ignored.clone()],
            listing_generation: 7,
        })
        .unwrap();
        let metadata = Message::deserialize(&encoded.metadata).unwrap();
        assert!(matches!(
            metadata,
            Message::PathContentList { ref items, .. } if items.is_empty()
        ));
        let OutboundBody::Bytes(body) = encoded.body else {
            panic!("non-empty path listing must use an in-memory body")
        };
        assert!(body.starts_with(b"VTP1"));

        let restored = decode_received_message(ReceivedMessage {
            metadata,
            body: ReceivedBody::Memory(body),
        })
        .await
        .unwrap();
        assert!(matches!(
            restored,
            Message::PathContentList { path, items, .. }
                if path == "C:\\work" && items == vec![modified, ignored]
        ));
    }

    #[tokio::test]
    async fn computer_use_screenshot_uses_binary_body() {
        let snapshot = vterm_common::computer_use::Snapshot {
            observation: vterm_common::computer_use::Observation {
                protocol: vterm_common::computer_use::PROTOCOL.into(),
                session_id: "s".into(),
                observation_id: "o".into(),
                source: "main".into(),
                captured_at_unix_ms: 1,
                native_width: 1,
                native_height: 1,
                image_width: 1,
                image_height: 1,
                orientation: "landscape".into(),
                mapping_revision: 1,
                mime_type: "image/png".into(),
                cursor: None,
            },
            data: vec![1, 2, 3, 4],
        };
        let encoded = encode_message(Message::ScreenComputerUseResult {
            request_id: "r".into(),
            server_id: None,
            result: Some(vterm_common::computer_use::ComputerUseResponse::Snapshot(
                snapshot,
            )),
            error: None,
            image_data: Default::default(),
        })
        .unwrap();
        let metadata = Message::deserialize(&encoded.metadata).unwrap();
        let OutboundBody::Bytes(body) = encoded.body else {
            panic!("screenshot must use a binary body")
        };
        assert_eq!(body.as_ref(), &[1, 2, 3, 4]);
        let restored = decode_received_message(ReceivedMessage {
            metadata,
            body: ReceivedBody::Memory(body),
        })
        .await
        .unwrap();
        assert!(matches!(
            restored,
            Message::ScreenComputerUseResult {
                result: Some(vterm_common::computer_use::ComputerUseResponse::Snapshot(ref snapshot)),
                ..
            } if snapshot.data == vec![1, 2, 3, 4]
        ));
    }
}
