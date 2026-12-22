use crate::{
    KeyPrefix,
    options::{Buckets, Millis},
};
use sha2::{Digest, Sha256};
use std::{fmt, num::NonZeroU64};

// The prefix and the bucket are the hash tag, so the keys of a Stream share one cluster slot for
// each Lua call, and each prefix has its own hash tags.
pub(crate) struct StreamKeys {
    base: String,
    tag: String,
}

/// Returns the key of the count of buckets of a prefix.
pub(crate) fn buckets_key(prefix: &KeyPrefix) -> String {
    let prefix = prefix.as_str();
    format!("{prefix}:{{{prefix}/buckets}}")
}

impl StreamKeys {
    // The prefix has no `{`, `}` or `/`, so the tag is the first `{...}` of a key whatever
    // characters the id has, and no two prefixes or buckets have the same tag.
    pub(crate) fn new(prefix: &KeyPrefix, buckets: Buckets, stream_id: &str) -> Self {
        let mut head = [0; 8];
        head.copy_from_slice(&Sha256::digest(stream_id.as_bytes())[..8]);
        let bucket = u64::from_be_bytes(head) % NonZeroU64::from(buckets.get());
        let prefix = prefix.as_str();
        let tag = format!("{prefix}/{bucket}");
        Self {
            base: format!("{prefix}:{{{tag}}}:{stream_id}"),
            tag,
        }
    }

    pub(crate) fn slot(&self) -> u16 {
        crc16::State::<crc16::XMODEM>::calculate(self.tag.as_bytes()) % 16384
    }

    // The id has no end mark, so keys stay unique only while no suffix ends with `:` and another
    // suffix.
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
        [0, 1].map(|parity| format!("{}:recent:{producer}:{parity}", self.base))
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

#[cfg(test)]
mod tests {
    use super::*;

    // A Store of another release or language must find every Stream in the same bucket.
    #[test]
    fn the_bucket_of_a_stream_never_changes() {
        // Each count that isn't a power of two tells a modulo from a mask of the hash.
        let vectors = [
            ("s", 64, 61, 8779),
            ("orders-42", 64, 20, 16046),
            ("Grüße/流", 64, 17, 6938),
            ("{", 64, 16, 2875),
            ("}", 64, 15, 15192),
            ("%", 64, 48, 5376),
            ("a{b}c%7D", 64, 40, 5128),
            ("s", 1000, 461, 3885),
            ("orders-42", 1000, 164, 13432),
        ];
        let prefix = KeyPrefix::default();
        for (stream_id, count, bucket, slot) in vectors {
            let keys = StreamKeys::new(&prefix, Buckets::try_from(count).unwrap(), stream_id);
            let base = format!("temporal-streams:{{temporal-streams/{bucket}}}:{stream_id}");
            assert_eq!(keys.meta(), format!("{base}:meta"));
            assert_eq!(keys.log(), format!("{base}:log"));
            assert_eq!(keys.producers(), format!("{base}:producers"));
            assert_eq!(keys.slot(), slot, "{stream_id} in {count}");
        }
        let one = Buckets::try_from(1).unwrap();
        let p = "p".parse().unwrap();
        let keys = StreamKeys::new(&p, one, "s");
        assert_eq!(keys.tries(0xab), format!("p:{{p/0}}:s:tries:{:032x}", 0xab));
        assert_eq!(keys.slot(), 14467);
        assert_eq!(
            buckets_key(&prefix),
            "temporal-streams:{temporal-streams/buckets}"
        );
        assert_eq!(buckets_key(&p), "p:{p/buckets}");
    }

    // The Store finds the node of a Stream by the slot of its tag, so Redis must take that tag
    // from each key, for every prefix that the Store accepts.
    #[test]
    fn redis_takes_the_tag_of_the_bucket_from_a_key() {
        let buckets = Buckets::try_from(64).unwrap();
        let prefixes = (' '..='~').filter_map(|c| format!("a{c}b").parse::<KeyPrefix>().ok());
        for prefix in prefixes {
            for stream_id in ["s", "{", "}", "{x}", "}{"] {
                let keys = StreamKeys::new(&prefix, buckets, stream_id);
                let key = keys.meta();
                // Redis hashes what is between the first `{` of a key and the first `}` after it.
                let (_, rest) = key.split_once('{').unwrap();
                let (tag, _) = rest.split_once('}').unwrap();
                assert_eq!(tag, keys.tag, "{key}");
            }
        }
    }
}
