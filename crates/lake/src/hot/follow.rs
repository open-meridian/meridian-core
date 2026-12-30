//! What a reader member's hot layer does with the writer's change log: what
//! it follows applied, and what it did not follow, or lets go, dropped.

use super::*;

impl HotStore {
    /// A reader member's following (contract v30, stage B): changes the
    /// writer committed to `partition`, applied to what is held as the
    /// writer's own commit applies them -- a dataset's rows added, anything
    /// else that could change what its keys answer evicting the dataset --
    /// and a closed day's amendment or an assessment, which can change any
    /// dataset's rows, evicting everything held.
    pub fn follow(&self, partition: &str, changes: &[meridian_changes::Change]) {
        if partition == meridian_changes::CONTROL {
            let amended = changes.iter().any(|change| {
                change.kind == crate::store::CONTROL_CLOSED_DAY
                    || change.kind == crate::store::CONTROL_ASSESSMENT
            });
            if amended {
                self.evict_all();
            }
            return;
        }
        // A range's rows are its dataset's (step 3d).
        let partition = crate::range::dataset_of(partition);
        let mut rows = Vec::with_capacity(changes.len());
        for change in changes {
            // Rows served and not kept were never the record's, nor held.
            if change.kind == "served" {
                continue;
            }
            match DataType::named(&change.kind)
                .and_then(|data_type| Observation::decode(data_type, &change.body).ok())
            {
                Some(row) => rows.push(row),
                None => {
                    self.evict_dataset(partition);
                    return;
                }
            }
        }
        self.apply(&mut self.layer(), partition, rows.iter(), &BTreeSet::new());
    }

    /// Everything held of a dataset dropped: a reader's partition whose
    /// changes it did not follow. Everything held, where that is `control`,
    /// whose changes can change any dataset's rows ([`Self::follow`]).
    pub fn forget_dataset(&self, partition: &str) {
        if partition == meridian_changes::CONTROL {
            return self.evict_all();
        }
        self.evict_dataset(crate::range::dataset_of(partition));
    }

    /// Changes a reader lets go, their range's database not having answered
    /// it yet: those of `control` change what is held as [`Self::follow`]
    /// has them, and a range's drop its dataset's, which another of its
    /// ranges may have been read for.
    pub fn let_go(&self, partition: &str, changes: &[meridian_changes::Change]) {
        if partition == meridian_changes::CONTROL {
            return self.follow(partition, changes);
        }
        self.forget_dataset(partition);
    }
}
