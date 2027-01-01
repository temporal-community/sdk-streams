use crate::{KeyPrefix, options::Buckets};
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;

// The prefix and the bucket are the hash tag, so the keys of a Stream share one cluster slot for
// each Lua call, and each prefix has its own hash tags.
pub(crate) struct StreamKeys {
    bucket: String,
    base: String,
    tag: String,
}

/// Returns the Redis key that stores the bucket count for `prefix`.
pub(crate) fn buckets_key(prefix: &KeyPrefix) -> String {
    let prefix = prefix.as_str();
    format!("{prefix}:{{{prefix}/buckets}}")
}

impl StreamKeys {
    // A prefix can't contain `{`, `}` or `/`. So the tag is the first `{...}` of a key, even when
    // the Stream id has braces, and each pair of prefix and bucket has a different tag.
    pub(crate) fn new(prefix: &KeyPrefix, buckets: Buckets, stream_id: &str) -> Self {
        let mut head = [0; 8];
        head.copy_from_slice(&Sha256::digest(stream_id.as_bytes())[..8]);
        let bucket = u64::from_be_bytes(head) % NonZeroU64::from(buckets.get());
        let prefix = prefix.as_str();
        let tag = format!("{prefix}/{bucket}");
        let bucket = format!("{prefix}:{{{tag}}}");
        Self {
            base: format!("{bucket}:{stream_id}"),
            bucket,
            tag,
        }
    }

    pub(crate) fn slot(&self) -> u16 {
        crc16::State::<crc16::XMODEM>::calculate(self.tag.as_bytes()) % 16384
    }

    // A Stream id can contain `:`, so no suffix may end with `:` and another suffix. A suffix
    // `x:meta` could give the Stream `s` the meta key of the Stream `s:x`.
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

    pub(crate) fn window(&self, store: u128) -> String {
        format!("{}:window:{store:032x}", self.base)
    }

    /// Returns the shared outbox key for this bucket. Stream keys have a suffix after the id, so a
    /// Stream called `outbox` uses different keys.
    pub(crate) fn outbox(&self) -> String {
        format!("{}:outbox", self.bucket)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A Store of another release or language must find every Stream in the same bucket.
    #[test]
    fn the_bucket_of_a_stream_never_changes() {
        // A count of 1000 distinguishes modulo from a bit mask.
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
        assert_eq!(
            keys.window(0xab),
            format!("p:{{p/0}}:s:window:{:032x}", 0xab)
        );
        assert_eq!(keys.outbox(), "p:{p/0}:outbox");
        assert_eq!(keys.slot(), 14467);
        assert_eq!(
            buckets_key(&prefix),
            "temporal-streams:{temporal-streams/buckets}"
        );
        assert_eq!(buckets_key(&p), "p:{p/buckets}");
    }

    // Redis and the Store must use the same hash tag for a key, or the Store looks for the Stream
    // on the wrong node. This holds for every prefix that the Store accepts, and for a Stream id
    // with braces.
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
