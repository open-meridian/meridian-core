//! What a listing of every account over pages is held to (M2 section 5,
//! rule 4): one number, the record's sequence that the map of the book its
//! first page was read by is as of. A later page is answered only where the
//! record has changed nothing of the book since, for what moved between two
//! pages is given by both of them, or by neither.

use meridian_changes::feed::{changes_after, Change, MOST};

use super::*;

/// Whether `change` can move what a listing of the book is cut by: the
/// book's owner map, or an account from one partition to another. An
/// account placed for the first time moves nothing.
fn moves_the_book(change: &Change) -> bool {
    change.touches(BOOK) || (change.what.starts_with("account:") && change.was.is_some())
}

impl PostgresStore {
    /// The record's sequence this member's map of the book is as of, from
    /// the map it holds: the record is asked only where it holds none yet.
    /// 0 where no record is wired.
    pub(crate) fn listed_as_of(&self) -> Result<u64> {
        let Some(placing) = self.placing.get() else {
            return Ok(0);
        };
        let held = || {
            let feed = placing.feed.lock().expect("the feed poisoned");
            feed.as_ref().map(|follower| follower.watermark())
        };
        if let Some(at) = held() {
            return Ok(at);
        }
        self.owners_in_record()
            .map_err(StoreError::nothing_recorded)?;
        Ok(held().unwrap_or(0))
    }

    /// Whether the record has changed the book since `at`, read within the
    /// bound a listing of it has. One that does not answer refuses the
    /// page, to be asked again, naming the control database.
    pub(crate) fn changed_since(&self, at: u64) -> Result<bool> {
        let Some(placing) = self.placing.get() else {
            return Ok(false);
        };
        let changed = placing.asks.list_in_time(&placing.open, move |client| {
            let mut after = at;
            loop {
                let changes = changes_after(client, after, MOST)?;
                if changes.iter().any(moves_the_book) {
                    return Ok(true);
                }
                match changes.last() {
                    Some(last) if changes.len() >= MOST as usize => after = last.sequence,
                    _ => return Ok(false),
                }
            }
        });
        changed.map_err(|words| {
            StoreError::RecordUnread(meridian_changes::serving::to_ask_again(format!(
                "whether the book moved since the listing's first page cannot be read from the \
                 record, in the control database: {words}"
            )))
        })
    }
}
