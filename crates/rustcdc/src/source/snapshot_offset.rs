//! What a snapshot row carries as [`SourceMetadata::offset`](crate::core::SourceMetadata::offset).
//!
//! A snapshot row has no log position, so its offset names the row. The offset travels further
//! than the row does — CloudEvents ids, table columns, dead letters — and past any transform
//! that masks the key, so it must not reveal the key. A plain hash would: a low-entropy key is
//! recovered by hashing every candidate.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::core::{Error, Result};

/// The secret that turns a row's key into its published offset.
///
/// Kept in the snapshot's checkpoint, so a row read again after a restart carries the same
/// offset, and never published: `Debug` redacts it, and progress reports leave it out.
#[derive(Clone, PartialEq, Eq)]
pub struct SnapshotOffsetKey([u8; 32]);

impl SnapshotOffsetKey {
    pub(crate) fn generate() -> Result<Self> {
        let mut key = [0_u8; 32];
        getrandom::fill(&mut key).map_err(|error| {
            Error::StateError(format!(
                "the operating system supplied no randomness for the snapshot's offset key: \
                 {error}"
            ))
        })?;
        Ok(Self(key))
    }

    /// 128 bits identifying the row `key` of `table`, the same on every read.
    pub(crate) fn row_id(&self, table: &str, key: &str) -> String {
        let mut hash = Sha256::new();
        hash.update(self.0);
        // Length first, so no table and key pair reads as another.
        hash.update((table.len() as u64).to_be_bytes());
        hash.update(table);
        hash.update(key);
        // Truncated, which also rules out extending the hash of a secret prefix.
        hex(&hash.finalize()[..16])
    }

    /// A blocking snapshot row's offset.
    #[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
    pub(crate) fn row_offset(
        &self,
        snapshot_id: &str,
        schema: &str,
        table: &str,
        key: &str,
    ) -> String {
        let table = format!("{schema}.{table}");
        let row = self.row_id(&table, key);
        format!("snapshot:{snapshot_id}:{table}:{row}")
    }
}

/// Read a blocking snapshot's own checkpoint payload.
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlserver"))]
pub(crate) fn decode_snapshot_checkpoint<T: serde::de::DeserializeOwned>(
    payload: &[u8],
    source: &str,
) -> Result<T> {
    serde_json::from_slice(payload).map_err(|error| {
        Error::CheckpointError(format!(
            "the {source} snapshot checkpoint cannot be resumed ({error}). A checkpoint written \
             in the middle of a snapshot is read only by the version that wrote it: finish the \
             snapshot with that version, or remove the checkpoint to start the snapshot over"
        ))
    })
}

impl std::fmt::Debug for SnapshotOffsetKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotOffsetKey(redacted)")
    }
}

impl Serialize for SnapshotOffsetKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex(&self.0))
    }
}

impl<'de> Deserialize<'de> for SnapshotOffsetKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let malformed = || serde::de::Error::custom("a snapshot offset key is 64 hex digits");
        if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(malformed());
        }
        let mut key = [0_u8; 32];
        for (index, byte) in key.iter_mut().enumerate() {
            *byte =
                u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).map_err(|_| malformed())?;
        }
        Ok(Self(key))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(all(
    test,
    any(feature = "postgres", feature = "mysql", feature = "sqlserver")
))]
mod tests {
    use super::*;

    #[test]
    fn a_row_offset_is_stable_across_a_checkpoint_and_distinct_per_table_and_row() {
        let key = SnapshotOffsetKey::generate().unwrap();
        let stored = serde_json::to_string(&key).unwrap();
        let resumed: SnapshotOffsetKey = serde_json::from_str(&stored).unwrap();
        let offset = key.row_offset("s1", "a", "users", r#"["7"]"#);
        assert_eq!(resumed.row_offset("s1", "a", "users", r#"["7"]"#), offset);
        assert_ne!(key.row_offset("s1", "b", "users", r#"["7"]"#), offset);
        assert_ne!(key.row_offset("s1", "a", "users", r#"["8"]"#), offset);
    }

    /// Without the key, guessing the row must not reproduce its offset.
    #[test]
    fn two_snapshots_give_one_row_different_offsets() {
        let first = SnapshotOffsetKey::generate().unwrap();
        let second = SnapshotOffsetKey::generate().unwrap();
        assert_ne!(
            first.row_offset("s1", "a", "users", r#"["7"]"#),
            second.row_offset("s1", "a", "users", r#"["7"]"#)
        );
    }

    #[test]
    fn the_key_is_not_printed_and_a_malformed_one_is_refused() {
        let key = SnapshotOffsetKey([0xab; 32]);
        assert_eq!(format!("{key:?}"), "SnapshotOffsetKey(redacted)");
        for malformed in [r#""""#, r#""abcd""#, &format!("\"{}\"", "zz".repeat(32))] {
            assert!(serde_json::from_str::<SnapshotOffsetKey>(malformed).is_err());
        }
    }
}
