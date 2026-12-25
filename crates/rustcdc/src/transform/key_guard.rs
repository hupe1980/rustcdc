//! Refusing a stage that detaches an event from its message key.

use crate::core::{Error, Event, Operation, Result};

/// Whether an event had a usable message key, checked again after each stage.
///
/// [`Event::primary_key`] names key *columns*; the values are read from the row. A stage that
/// removes a key column therefore leaves an event that is published unkeyed with no error:
/// compaction stops collapsing the row, a delete is no longer tombstoned, and an upsert
/// consumer starts inserting duplicates.
///
/// Setting `primary_key` to `None` is the way to declare events keyless on purpose, and
/// passes the check. One type rather than a check per chain, so the server's own chain and
/// [`TransformPipeline`](super::TransformPipeline) cannot disagree.
#[derive(Debug, Clone, Copy)]
pub struct KeyGuard {
    keyed: bool,
}

impl KeyGuard {
    /// Record whether the event arrives with a key its row can supply.
    #[must_use]
    pub fn capture(event: &Event) -> Self {
        Self {
            keyed: is_row(event) && event.has_resolvable_key(),
        }
    }

    pub(super) fn is_keyed(self) -> bool {
        self.keyed
    }

    /// Check the event `stage` left behind.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TransformError`] naming the stage when it detached the key.
    pub fn check(self, stage: &str, event: &Event) -> Result<()> {
        if self.keyed && is_detached(event) {
            return Err(destroyed(stage, event));
        }
        Ok(())
    }
}

/// Snapshot rows count: they are keyed like any other.
fn is_row(event: &Event) -> bool {
    matches!(
        event.op,
        Operation::Insert | Operation::Update | Operation::Delete | Operation::Read
    )
}

/// The event names key columns its row does not carry.
pub(super) fn is_detached(event: &Event) -> bool {
    !event.has_resolvable_key() && event.declares_key() && is_row(event)
}

pub(super) fn destroyed(stage: &str, event: &Event) -> Error {
    Error::TransformError(format!(
        "{stage}: transform removed the event's primary-key values for table '{}'. Its key \
         columns are {:?}, and the row no longer carries all of them, so it would be \
         published without a key. Keep the key columns, or rename one with a top-level \
         field_mapping rename, which renames the key with it. A custom transform may set \
         `Event::primary_key = None` to declare the events keyless.",
        event.qualified_table_name(),
        event.primary_key.as_deref().unwrap_or(&[]),
    ))
}
