//! A move's changes of its partition's row in the record (M2 4.2, 2.3).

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

    /// The record's abort of an intended move that did not let go (M2 4.2,
    /// Abort): open under its group again, its token as the record holds it. Not made,
    /// the row stays `moving`, for the mover or the next holder of its seat
    /// to undo from the record (Crashes); said.
    pub(super) fn abort_record(&self, intended: &Intended) {
        let (_, seated) = self.record.as_ref().expect("intended through the record");
        let abort = Change::Abort {
            read: intended.moving.clone(),
        };
        let aborted = Self::seated(seated).and_then(|mover| {
            let set = |change: &Change| self.set(&intended.item, change, &mover);
            let refused = match set(&abort) {
                Ok(_) => return Ok(()),
                Err(refused) => refused.to_string(),
            };
            // Its source's seat taken since: the same move under a new
            // token, undone as it is now.
            let now = self.assigned_now(&intended.item.item);
            match now.map_err(|unread| format!("{refused}; not read since: {unread}"))? {
                Some(read) if intended.moving.only_taken_since(&read) => {
                    set(&Change::Abort { read }).map_err(|failed| failed.to_string())?;
                    Ok(())
                }
                _ => Err(refused),
            }
        });
        if let Err(failed) = aborted {
            tracing::warn!(
                partition = intended.item.item,
                %failed,
                "a move that did not switch is not known aborted in the record: undone from the \
                 record while it holds it moving"
            );
        }
    }
}
