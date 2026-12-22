use crate::{KeyPrefix, options::Millis};
use sha2::{Digest, Sha256};
use std::fmt;

// A shared hash tag keeps all keys in one cluster slot for each Lua call.
pub(crate) struct StreamKeys {
    base: String,
    tag: String,
}

impl StreamKeys {
    pub(crate) fn new(prefix: &KeyPrefix, stream_id: &str) -> Self {
        // A `}` in the id would end the hash tag before the id ends, and `%` marks an escape.
        let tag = stream_id.replace('%', "%25").replace('}', "%7D");
        Self {
            base: format!("{}:{{{tag}}}", prefix.as_str()),
            tag,
        }
    }

    pub(crate) fn slot(&self) -> u16 {
        crc16::State::<crc16::XMODEM>::calculate(self.tag.as_bytes()) % 16384
    }

    pub(crate) fn meta(&self) -> String {
        format!("{}:meta", self.base)
    }

    pub(crate) fn log(&self) -> String {
        format!("{}:log", self.base)
    }

    pub(crate) fn producers(&self) -> String {
        format!("{}:producers", self.base)
    }

    pub(crate) fn tries(&self, store: u128) -> String {
        format!("{}:tries:{store:032x}", self.base)
    }

    pub(crate) fn requests(&self, producer: &ProducerDigest) -> String {
        format!("{}:requests:{producer}", self.base)
    }

    pub(crate) fn recent(&self, producer: &ProducerDigest) -> [String; 2] {
        [0, 1].map(|bucket| format!("{}:recent:{producer}:{bucket}", self.base))
    }
}

/// The first 16 bytes of SHA-256 of a Producer field. A field can be as long as its Workflow id,
/// so the keys of a Producer have this in hex.
pub(crate) struct ProducerDigest([u8; 16]);

impl From<&[u8]> for ProducerDigest {
    fn from(field: &[u8]) -> Self {
        let mut digest = [0; 16];
        digest.copy_from_slice(&Sha256::digest(field)[..16]);
        Self(digest)
    }
}

impl ProducerDigest {
    /// Returns where the periods of the Producer start within `period`. Producers then replace
    /// their hashes at different times, and not all at the end of a period.
    pub(crate) fn offset(&self, period: Millis) -> u64 {
        let mut head = [0; 8];
        head.copy_from_slice(&self.0[..8]);
        u64::from_be_bytes(head) % period.get()
    }
}

impl fmt::Display for ProducerDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}
