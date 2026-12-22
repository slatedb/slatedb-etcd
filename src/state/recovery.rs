//! The rules of a restore that replaces a cluster whose last writes can be lost, such as after
//! the loss of its majority. See `docs/administration.md#recover-a-lost-cluster`.
//!
//! - Clients can hold revisions that the backup does not have. So the restored revision jumps by
//!   `bump_revision`, and the restore compacts through it. A watch from a lost revision then
//!   gets "compacted" and reads again, as after `etcdutl snapshot restore --bump-revision
//!   --mark-compacted`.
//! - A key with a lease can name an owner that gave it up in a lost write. So the restore drops
//!   every lease and every key that has one.
//! - The host can name key prefixes that the new cluster must not have.
//!
//! The rows that go away need the user key. Current rows come first in an image and carry the
//! lease, so one pass knows the dropped keys before it reads their hash records and versions.
//! The physical compaction of the new cluster removes the other old versions.

use std::collections::HashSet;

use prost::Message;

use super::*;
use crate::mvcc::{self, hash};

/// A restore that replaces a cluster whose last writes can be lost.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    /// Raise the revision by this much. It must be more than the writes that can be lost.
    pub bump_revision: i64,
    /// Leave out the keys with these prefixes.
    pub drop_prefixes: Vec<Vec<u8>>,
}

impl Recovery {
    /// Refuse values that would drop every key or not raise the revision.
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.bump_revision > 0,
            "a recovery must raise the revision by at least 1"
        );
        ensure!(
            self.drop_prefixes.iter().all(|prefix| !prefix.is_empty()),
            "a recovery cannot drop the empty prefix"
        );
        Ok(())
    }
}

/// The MVCC position of the backup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Position {
    /// The revision of the backup.
    revision: i64,
    /// The boundary through which the backup has no obsolete versions.
    compacted: i64,
}

/// Selects the rows of an image that a restore copies.
pub(super) struct Filter {
    skip: fn(&[u8]) -> bool,
    recovery: Option<Recovery>,
    /// The user keys with a lease.
    leased: HashSet<Vec<u8>>,
    revision: i64,
    compacted: Option<i64>,
    pending: Option<compaction::Progress>,
}

impl Filter {
    pub(super) fn new(skip: fn(&[u8]) -> bool, recovery: Option<Recovery>) -> Self {
        Self {
            skip,
            recovery,
            leased: HashSet::new(),
            revision: 1,
            compacted: None,
            pending: None,
        }
    }

    /// Return true when the restore copies the row. Call this for each row in image order.
    pub(super) fn copies(&mut self, key: &[u8], value: &[u8]) -> Result<bool> {
        if (self.skip)(key) {
            return Ok(false);
        }
        let Some(recovery) = &self.recovery else {
            return Ok(true);
        };
        let number = || -> Result<i64> {
            Ok(i64::from_be_bytes(
                value.try_into().context("invalid revision row")?,
            ))
        };
        // `rows` writes these for the new revision.
        if key == mvcc::REVISION {
            self.revision = number()?;
            return Ok(false);
        }
        if key == mvcc::COMPACT_REVISION {
            self.compacted = Some(number()?);
            return Ok(false);
        }
        if key == compaction::PENDING {
            self.pending =
                Some(serde_json::from_slice(value).context("invalid compaction progress")?);
            return Ok(false);
        }
        if key == compaction::HASH_CACHE
            || key.starts_with(crate::lease::PREFIX)
            || key.starts_with(crate::watch::EVENTS)
        {
            return Ok(false);
        }
        let prefixed = |user: &[u8]| recovery.drop_prefixes.iter().any(|p| user.starts_with(p));
        if let Some(user) = key.strip_prefix(mvcc::CURRENT) {
            let row =
                crate::proto::mvccpb::KeyValue::decode(value).context("invalid current row")?;
            if row.lease != 0 {
                self.leased.insert(user.to_vec());
                return Ok(false);
            }
            return Ok(!prefixed(user));
        }
        let user = if key.starts_with(crate::maintenance::HASH) {
            hash::hash_record_key(value)?
        } else if key.starts_with(mvcc::HISTORY) {
            mvcc::history_user_key(key)?
        } else {
            return Ok(true);
        };
        Ok(!prefixed(&user) && !self.leased.contains(&user))
    }

    /// The position of the image after its last row, for a recovery.
    pub(super) fn position(&self) -> Option<Position> {
        self.recovery.as_ref()?;
        let compacted = self.compacted.unwrap_or(-1);
        Some(Position {
            revision: self.revision,
            compacted: self
                .pending
                .as_ref()
                .map_or(compacted, |pending| pending.done),
        })
    }
}

/// The MVCC rows of the new cluster: the raised revision, compacted through itself, and a
/// physical compaction that removes the old versions.
pub(super) fn rows(
    recovery: &Recovery,
    position: &Position,
) -> Result<Vec<(&'static [u8], Vec<u8>)>> {
    let revision = position
        .revision
        .checked_add(recovery.bump_revision)
        .context("the raised revision is too large")?;
    let pending = compaction::Progress::through(revision, position.compacted);
    Ok(vec![
        (mvcc::REVISION, revision.to_be_bytes().to_vec()),
        (mvcc::COMPACT_REVISION, revision.to_be_bytes().to_vec()),
        (compaction::PENDING, serde_json::to_vec(&pending)?),
    ])
}
