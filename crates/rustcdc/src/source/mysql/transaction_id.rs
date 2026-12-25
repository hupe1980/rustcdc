//! Which transaction the binlog is in, derived from the binlog itself.
//!
//! The id must come out the same in every session that decodes a transaction: it is part of
//! the CloudEvents id and the stable fingerprint, and the in-transaction resume checks it.

use sha2::{Digest, Sha256};

/// The open transaction and the GTID announced for the next one.
#[derive(Debug, Default)]
pub(super) struct TransactionTracker {
    gtid: Option<String>,
    open: Option<u64>,
}

impl TransactionTracker {
    /// A GTID event: it names the transaction (or DDL) that follows.
    pub(super) fn announce(&mut self, gtid: String) {
        self.gtid = Some(gtid);
    }

    /// The open transaction's id.
    pub(super) fn current(&self) -> Option<u64> {
        self.open
    }

    /// Open a transaction at the event ending at `file:pos`.
    pub(super) fn begin(&mut self, binlog_file: &str, pos: u64) -> u64 {
        let id = transaction_id(self.gtid.as_deref(), binlog_file, pos);
        self.open = Some(id);
        id
    }

    /// Close the open transaction, returning its id. An end with no transaction open (the
    /// stream started inside one) is identified where it stands.
    pub(super) fn end(&mut self, binlog_file: &str, pos: u64) -> u64 {
        let gtid = self.gtid.take();
        self.open
            .take()
            .unwrap_or_else(|| transaction_id(gtid.as_deref(), binlog_file, pos))
    }
}

/// A transaction's id: from its GTID when it has one, which is the same on every server of a
/// replication topology, else from the binlog coordinate of its first event.
fn transaction_id(gtid: Option<&str>, binlog_file: &str, pos: u64) -> u64 {
    let mut digest = Sha256::new();
    digest.update(b"rustcdc/mysql/transaction\x00");
    match gtid {
        Some(gtid) => {
            digest.update(b"gtid\x00");
            digest.update(gtid.as_bytes());
        }
        None => {
            digest.update(b"pos\x00");
            digest.update(binlog_file.as_bytes());
            digest.update(b"\x00");
            digest.update(pos.to_le_bytes());
        }
    }
    let bytes: [u8; 8] = digest.finalize()[..8]
        .try_into()
        .expect("a SHA-256 digest is 32 bytes");
    u64::from_le_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One transaction as the binlog presents it, decoded by a tracker: its GTID, if any, then
    /// BEGIN ending at `begin_end`, then the XID at `commit_end`.
    fn decode(tracker: &mut TransactionTracker, gtid: Option<&str>, begin_end: u64) -> u64 {
        if let Some(gtid) = gtid {
            tracker.announce(gtid.to_string());
        }
        let id = tracker.begin("mysql-bin.000003", begin_end);
        assert_eq!(tracker.current(), Some(id));
        let ended = tracker.end("mysql-bin.000003", begin_end + 500);
        assert_eq!(ended, id, "the XID closes the transaction BEGIN opened");
        assert_eq!(tracker.current(), None);
        id
    }

    #[test]
    fn the_same_transaction_gets_the_same_id_in_two_sessions() {
        // Session 1 decodes from the binlog head; session 2 resumes just before the second
        // transaction, as a restart inside it does.
        for gtid in [None, Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:42")] {
            let mut first = TransactionTracker::default();
            decode(
                &mut first,
                gtid.map(|_| "3e11fa47-71ca-11e1-9e33-c80aa9429562:41"),
                200,
            );
            let original = decode(&mut first, gtid, 900);

            let mut second = TransactionTracker::default();
            assert_eq!(decode(&mut second, gtid, 900), original, "gtid: {gtid:?}");
        }
    }

    #[test]
    fn distinct_transactions_get_distinct_ids() {
        let mut tracker = TransactionTracker::default();
        let a = decode(&mut tracker, None, 200);
        let b = decode(&mut tracker, None, 900);
        assert_ne!(a, b, "two positions");
        let c = decode(&mut tracker, Some("0-1-7"), 900);
        let d = decode(&mut tracker, Some("0-1-8"), 900);
        assert_ne!(
            c, d,
            "two GTIDs at one position (a compressed payload, another server)"
        );
        assert_ne!(
            transaction_id(None, "mysql-bin.000003", 900),
            transaction_id(None, "mysql-bin.000004", 900)
        );
    }

    #[test]
    fn a_gtid_names_only_the_transaction_after_it() {
        let mut tracker = TransactionTracker::default();
        decode(&mut tracker, Some("0-1-7"), 200);
        // That transaction consumed its GTID; the next has none and is named by position.
        let id = decode(&mut tracker, None, 900);
        assert_eq!(id, transaction_id(None, "mysql-bin.000003", 900));
    }
}
