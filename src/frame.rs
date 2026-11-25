use bytes::{BufMut, Bytes, BytesMut};

use crate::{RequestId, Result, TransportError};

pub const MAX_FRAME_PLAINTEXT: usize = 60 * 1024;
pub const FRAME_MAGIC: [u8; 4] = *b"VRQ1";
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 44;
pub const UNKNOWN_BODY_LEN: u64 = u64::MAX;
pub const MAX_FRAME_PAYLOAD: usize = MAX_FRAME_PLAINTEXT - FRAME_HEADER_LEN;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    RequestStart = 1,
    ResponseStart = 2,
    MessageStart = 3,
    Metadata = 4,
    Body = 5,
    MessageEnd = 6,
    RequestEnd = 7,
    Cancel = 8,
    Error = 9,
    WindowUpdate = 10,
}

impl TryFrom<u8> for FrameKind {
    type Error = TransportError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::RequestStart),
            2 => Ok(Self::ResponseStart),
            3 => Ok(Self::MessageStart),
            4 => Ok(Self::Metadata),
            5 => Ok(Self::Body),
            6 => Ok(Self::MessageEnd),
            7 => Ok(Self::RequestEnd),
            8 => Ok(Self::Cancel),
            9 => Ok(Self::Error),
            10 => Ok(Self::WindowUpdate),
            other => Err(TransportError::UnknownFrameKind(other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrameHeader {
    pub kind: FrameKind,
    pub flags: u16,
    pub request_id: RequestId,
    pub message_sequence: u32,
    pub chunk_sequence: u32,
    pub payload_len: u32,
    pub declared_body_len: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame {
    pub header: RequestFrameHeader,
    pub payload: Bytes,
}

impl RequestFrame {
    pub fn new(
        kind: FrameKind,
        request_id: RequestId,
        message_sequence: u32,
        chunk_sequence: u32,
        declared_body_len: Option<u64>,
        payload: impl Into<Bytes>,
    ) -> Result<Self> {
        let payload = payload.into();
        if payload.len() > MAX_FRAME_PAYLOAD {
            return Err(TransportError::FrameTooLarge {
                max: MAX_FRAME_PAYLOAD,
                actual: payload.len(),
            });
        }
        Ok(Self {
            header: RequestFrameHeader {
                kind,
                flags: 0,
                request_id,
                message_sequence,
                chunk_sequence,
                payload_len: payload.len() as u32,
                declared_body_len,
            },
            payload,
        })
    }

    pub fn encode(&self) -> Result<Bytes> {
        if self.header.flags != 0 {
            return Err(TransportError::InvalidFlags(self.header.flags));
        }
        if self.payload.len() != self.header.payload_len as usize {
            return Err(TransportError::PayloadLengthMismatch {
                declared: self.header.payload_len as usize,
                actual: self.payload.len(),
            });
        }
        let total_len = FRAME_HEADER_LEN + self.payload.len();
        if total_len > MAX_FRAME_PLAINTEXT {
            return Err(TransportError::FrameTooLarge {
                max: MAX_FRAME_PLAINTEXT,
                actual: total_len,
            });
        }
        let mut encoded = BytesMut::with_capacity(total_len);
        encoded.extend_from_slice(&FRAME_MAGIC);
        encoded.put_u8(FRAME_VERSION);
        encoded.put_u8(self.header.kind as u8);
        encoded.put_u16_le(self.header.flags);
        encoded.extend_from_slice(self.header.request_id.as_bytes());
        encoded.put_u32_le(self.header.message_sequence);
        encoded.put_u32_le(self.header.chunk_sequence);
        encoded.put_u32_le(self.header.payload_len);
        encoded.put_u64_le(self.header.declared_body_len.unwrap_or(UNKNOWN_BODY_LEN));
        encoded.extend_from_slice(&self.payload);
        Ok(encoded.freeze())
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        if data.len() < FRAME_HEADER_LEN {
            return Err(TransportError::FrameTooShort {
                expected: FRAME_HEADER_LEN,
                actual: data.len(),
            });
        }
        if data.len() > MAX_FRAME_PLAINTEXT {
            return Err(TransportError::FrameTooLarge {
                max: MAX_FRAME_PLAINTEXT,
                actual: data.len(),
            });
        }
        if data[..4] != FRAME_MAGIC {
            return Err(TransportError::InvalidMagic);
        }
        if data[4] != FRAME_VERSION {
            return Err(TransportError::UnsupportedVersion(data[4]));
        }
        let kind = FrameKind::try_from(data[5])?;
        let flags = u16::from_le_bytes([data[6], data[7]]);
        if flags != 0 {
            return Err(TransportError::InvalidFlags(flags));
        }
        let mut request_id = [0u8; 16];
        request_id.copy_from_slice(&data[8..24]);
        let request_id = RequestId::from_bytes(request_id)?;
        let message_sequence = u32::from_le_bytes(data[24..28].try_into().unwrap());
        let chunk_sequence = u32::from_le_bytes(data[28..32].try_into().unwrap());
        let payload_len = u32::from_le_bytes(data[32..36].try_into().unwrap());
        let raw_body_len = u64::from_le_bytes(data[36..44].try_into().unwrap());
        let actual_payload_len = data.len() - FRAME_HEADER_LEN;
        if payload_len as usize != actual_payload_len {
            return Err(TransportError::PayloadLengthMismatch {
                declared: payload_len as usize,
                actual: actual_payload_len,
            });
        }
        Ok(Self {
            header: RequestFrameHeader {
                kind,
                flags,
                request_id,
                message_sequence,
                chunk_sequence,
                payload_len,
                declared_body_len: (raw_body_len != UNKNOWN_BODY_LEN).then_some(raw_body_len),
            },
            payload: Bytes::copy_from_slice(&data[FRAME_HEADER_LEN..]),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> RequestId {
        RequestId::from_bytes([7; 16]).unwrap()
    }

    #[test]
    fn golden_request_start_frame() {
        let frame =
            RequestFrame::new(FrameKind::RequestStart, id(), 0, 0, None, b"ab".as_slice()).unwrap();
        let encoded = frame.encode().unwrap();
        assert_eq!(&encoded[..4], b"VRQ1");
        assert_eq!(encoded[4], 1);
        assert_eq!(encoded[5], FrameKind::RequestStart as u8);
        assert_eq!(&encoded[8..24], &[7; 16]);
        assert_eq!(&encoded[32..36], &2u32.to_le_bytes());
        assert_eq!(&encoded[36..44], &u64::MAX.to_le_bytes());
        assert_eq!(&encoded[44..], b"ab");
        assert_eq!(RequestFrame::decode(&encoded).unwrap(), frame);
    }

    #[test]
    fn rejects_boundaries_and_bad_lengths() {
        let payload = vec![1; MAX_FRAME_PAYLOAD];
        let frame = RequestFrame::new(
            FrameKind::Body,
            id(),
            1,
            0,
            Some(payload.len() as u64),
            payload,
        )
        .unwrap();
        assert_eq!(frame.encode().unwrap().len(), MAX_FRAME_PLAINTEXT);
        assert!(matches!(
            RequestFrame::new(
                FrameKind::Body,
                id(),
                1,
                0,
                None,
                vec![0; MAX_FRAME_PAYLOAD + 1]
            ),
            Err(TransportError::FrameTooLarge { .. })
        ));
        let mut encoded = frame.encode().unwrap().to_vec();
        encoded[32..36].copy_from_slice(&1u32.to_le_bytes());
        assert!(matches!(
            RequestFrame::decode(&encoded),
            Err(TransportError::PayloadLengthMismatch { .. })
        ));
    }

    #[test]
    fn rejects_truncated_unknown_and_zero_id() {
        assert!(matches!(
            RequestFrame::decode(&[0; 4]),
            Err(TransportError::FrameTooShort { .. })
        ));
        let mut encoded = RequestFrame::new(FrameKind::Cancel, id(), 0, 0, None, Bytes::new())
            .unwrap()
            .encode()
            .unwrap()
            .to_vec();
        encoded[5] = 99;
        assert!(matches!(
            RequestFrame::decode(&encoded),
            Err(TransportError::UnknownFrameKind(99))
        ));
        encoded[5] = FrameKind::Cancel as u8;
        encoded[8..24].fill(0);
        assert!(matches!(
            RequestFrame::decode(&encoded),
            Err(TransportError::ReservedRequestId)
        ));
    }
}
