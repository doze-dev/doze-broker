//! Deleting a group: everything the database holds of it, in one write.

use kafka_wire::ids::GroupId;

use super::undo::Taken;
use super::{GROUP_LIVES, MetaStore, lock, offsets, shares};
use crate::MetaError;

/// What a deleted group had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeletedGroup {
    /// How many committed offsets and share-partition states went.
    pub removed: usize,
    /// It was recorded as having had members.
    pub had_life: bool,
}

impl MetaStore {
    /// Forgets everything of `group`: its committed offsets, its share-partition states and the record of its members.
    ///
    /// # Errors
    /// A failed write, in which case all of it is still there.
    pub fn delete_group(&self, group: &GroupId) -> Result<DeletedGroup, MetaError> {
        let _one_at_a_time = lock(&self.write);
        let mut txn = self.begin()?;
        let offsets = offsets::remove_group(&txn, group)?;
        let states = shares::remove_group(&txn, group, None)?;
        let life = txn
            .open_table(GROUP_LIVES)?
            .remove(group.as_str())?
            .map(|v| Taken::Life(group.as_str().to_owned(), v.value().to_vec()));
        let gone = DeletedGroup {
            removed: offsets.len() + states.len(),
            had_life: life.is_some(),
        };
        if gone.removed == 0 && !gone.had_life {
            return Ok(gone);
        }
        txn.or_put_back([offsets, states].into_iter().chain(life));
        txn.commit()?;
        Ok(gone)
    }
}
