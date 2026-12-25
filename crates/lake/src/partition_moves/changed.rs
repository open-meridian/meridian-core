//! A move's changes of its range's row in the record (M2 4.2, 2.3).

use super::*;
use meridian_changes::assignment::NotSet;
use meridian_changes::token::Token;

impl Mover {
    /// `change` on `item` for `by`, given up on in time as not known: the
    /// lock every move takes is held no longer than that by a record that
    /// does not answer.
    pub(super) fn set(
        &self,
        item: &Item,
        change: &Change,
        by: &assignment::Mover,
    ) -> std::result::Result<Token, NotSet> {
        let (open, _) = self.record.as_ref().expect("moves through the record");
        assignment::set(&self.asks, open, item, change, by)
    }
}
