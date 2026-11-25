use std::fmt;

use crate::{Result, TransportError};

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RequestId([u8; 16]);

impl RequestId {
    pub const ZERO: Self = Self([0; 16]);

    pub fn new() -> Self {
        Self(*uuid::Uuid::new_v4().as_bytes())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Result<Self> {
        let id = Self(bytes);
        if id == Self::ZERO {
            return Err(TransportError::ReservedRequestId);
        }
        Ok(id)
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl Default for RequestId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", uuid::Uuid::from_bytes(self.0))
    }
}

impl fmt::Debug for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RequestId").field(&self.to_string()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_is_reserved() {
        assert!(matches!(
            RequestId::from_bytes([0; 16]),
            Err(TransportError::ReservedRequestId)
        ));
    }

    #[test]
    fn generated_ids_are_nonzero_and_distinct() {
        let first = RequestId::new();
        let second = RequestId::new();
        assert_ne!(first, RequestId::ZERO);
        assert_ne!(first, second);
    }
}
