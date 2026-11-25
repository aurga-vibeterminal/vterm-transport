use std::sync::{Arc, Mutex};

use vterm_core::crypto::{is_encrypted_message_frame, MessageCrypto, TRANSPORT_TAG_REQUEST};

use crate::{RequestFrame, Result, TransportError};

pub fn encrypt_request_frame(
    frame: &RequestFrame,
    crypto: &Arc<Mutex<MessageCrypto>>,
) -> Result<Vec<Vec<u8>>> {
    let encoded = frame.encode()?;
    let mut plaintext = Vec::with_capacity(1 + encoded.len());
    plaintext.push(TRANSPORT_TAG_REQUEST);
    plaintext.extend_from_slice(&encoded);
    crypto
        .lock()
        .map_err(|_| TransportError::Message("message crypto lock poisoned".into()))?
        .encrypt_frame(&plaintext)
        .map_err(|error| TransportError::Message(error.to_string()))
}

pub fn decrypt_request_frame(
    data: &[u8],
    crypto: &Arc<Mutex<MessageCrypto>>,
) -> Result<Option<RequestFrame>> {
    if !is_encrypted_message_frame(data) {
        return Err(TransportError::Message(
            "unencrypted frame on encrypted request connection".into(),
        ));
    }
    let plaintext = crypto
        .lock()
        .map_err(|_| TransportError::Message("message crypto lock poisoned".into()))?
        .decrypt_frame(data)
        .map_err(|error| TransportError::Message(error.to_string()))?;
    let Some(plaintext) = plaintext else {
        return Ok(None);
    };
    let Some((&tag, payload)) = plaintext.split_first() else {
        return Err(TransportError::Message(
            "empty encrypted request frame".into(),
        ));
    };
    if tag != TRANSPORT_TAG_REQUEST {
        return Err(TransportError::Message(format!(
            "unexpected encrypted request transport tag {tag}"
        )));
    }
    RequestFrame::decode(payload).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use vterm_core::crypto::MessageCryptoHandshake;

    fn crypto_pair() -> (Arc<Mutex<MessageCrypto>>, Arc<Mutex<MessageCrypto>>) {
        let mut initiator = MessageCryptoHandshake::new_initiator().unwrap();
        let mut responder = MessageCryptoHandshake::new_responder().unwrap();
        responder
            .read_frame(&initiator.write_frame().unwrap())
            .unwrap();
        initiator
            .read_frame(&responder.write_frame().unwrap())
            .unwrap();
        responder
            .read_frame(&initiator.write_frame().unwrap())
            .unwrap();
        (
            Arc::new(Mutex::new(initiator.into_transport().unwrap())),
            Arc::new(Mutex::new(responder.into_transport().unwrap())),
        )
    }

    #[test]
    fn max_request_frame_uses_one_noise_message_and_round_trips() {
        let (sender, receiver) = crypto_pair();
        let frame = RequestFrame::new(
            crate::FrameKind::Body,
            crate::RequestId::new(),
            1,
            2,
            Some(crate::frame::MAX_FRAME_PAYLOAD as u64),
            Bytes::from(vec![7; crate::frame::MAX_FRAME_PAYLOAD]),
        )
        .unwrap();
        let encrypted = encrypt_request_frame(&frame, &sender).unwrap();
        assert_eq!(encrypted.len(), 1);
        let decoded = decrypt_request_frame(&encrypted[0], &receiver)
            .unwrap()
            .unwrap();
        assert_eq!(decoded, frame);
    }
}
