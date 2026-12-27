//! What a deletion takes out of the database, so that it can be put back if the deletion is refused.
//!
//! A commit that fails may be in the file all the same (`store/mend.rs`). Whoever asked for the deletion was told it failed,
//! and may never ask again: what it was to delete has to be there.

use std::ops::Range;

use redb::{ReadableTable, TableDefinition, WriteTransaction};

use super::GROUP_LIVES;
use crate::MetaError;

/// Rows taken out of a table, and the table.
pub(super) enum Taken {
    Records(
        TableDefinition<'static, &'static [u8], &'static [u8]>,
        Vec<(Vec<u8>, Vec<u8>)>,
    ),
    Numbers(
        TableDefinition<'static, &'static [u8], u64>,
        Vec<(Vec<u8>, u64)>,
    ),
    /// A group's record in [`GROUP_LIVES`].
    Life(String, Vec<u8>),
}

impl std::fmt::Debug for Taken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Taken({} rows)", self.len())
    }
}

impl Taken {
    /// How many rows.
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Records(_, rows) => rows.len(),
            Self::Numbers(_, rows) => rows.len(),
            Self::Life(..) => 1,
        }
    }

    pub(super) fn put_back(&self, txn: &WriteTransaction) -> Result<(), MetaError> {
        match self {
            Self::Records(table, rows) => {
                let mut table = txn.open_table(*table)?;
                for (key, value) in rows {
                    table.insert(key.as_slice(), value.as_slice())?;
                }
            }
            Self::Numbers(table, rows) => {
                let mut table = txn.open_table(*table)?;
                for (key, value) in rows {
                    table.insert(key.as_slice(), value)?;
                }
            }
            Self::Life(group, record) => {
                txn.open_table(GROUP_LIVES)?
                    .insert(group.as_str(), record.as_slice())?;
            }
        }
        Ok(())
    }
}

/// Every key there is.
pub(super) fn all() -> Range<Vec<u8>> {
    // No key begins with this byte: each begins with a group's id, which is text.
    Vec::new()..vec![0xff]
}

/// Takes the rows with a key in `range` that is `wanted` out of `table`.
pub(super) fn take(
    txn: &WriteTransaction,
    table: TableDefinition<'static, &'static [u8], &'static [u8]>,
    range: &Range<Vec<u8>>,
    mut wanted: impl FnMut(&[u8]) -> Result<bool, MetaError>,
) -> Result<Taken, MetaError> {
    let mut open = txn.open_table(table)?;
    let mut rows = Vec::new();
    for entry in open.range(range.start.as_slice()..range.end.as_slice())? {
        let (key, value) = entry?;
        if wanted(key.value())? {
            rows.push((key.value().to_vec(), value.value().to_vec()));
        }
    }
    for (key, _) in &rows {
        open.remove(key.as_slice())?;
    }
    Ok(Taken::Records(table, rows))
}
