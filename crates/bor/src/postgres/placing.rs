//! An account's partition through the ownership record (M2 4.5; DL
//! 2026-12-20, "CONSENSUS: rows 4d L9 ... and 4e", option B): the record is
//! the index. A first placement is the record's `account` row and its
//! `AccountPlaced` record, written under the book's login before the
//! book's own `book_account` row; the row is unique, so a second first
//! placement answers the first's partition. A member that has not seen an
//! account reads the record's row on its cache miss only, never per act. A silent control database stops
//! first placements, naming it (T12). Where no record is wired -- a sole
//! writer, which takes no seat -- nothing is placed or read here.

use std::sync::Arc;

use meridian_changes::assignment::Seated;
use meridian_changes::seat::{silent, silent_where_cancelled};

use super::*;
use crate::partition_moves::OpenRecord;

/// The ownership record a writer places and looks up its accounts
/// through, and its own seat in it as held at each ask.
pub(super) struct Placing {
    open: Arc<OpenRecord>,
    seated: Arc<Seated>,
}

impl PostgresStore {
    /// Each first placement made through the ownership record `open` makes
    /// sessions on, and each account this store has not seen looked up
    /// there (M2 4.5), this writer's seat as `seated` answers it at each
    /// ask. Set once.
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing { open, seated });
    }

    /// `account_id` placed in `partition` in the record first (M2 4.5):
    /// the partition the record holds it in, the first placement's where it
    /// was placed already. `partition` itself where no record is wired. A
    /// record that does not answer refuses the placement, naming the
    /// control database (T12); nothing is placed in the book then.
    pub(crate) fn placed_in_record(&self, account_id: &str, partition: &str) -> Result<String> {
        let Some(placing) = self.placing.get() else {
            return Ok(partition.to_string());
        };
        let placed_not = |words: String| {
            StoreError::Unavailable(format!("account {account_id} cannot be placed: {words}"))
        };
        let mut client = (placing.open)().map_err(|failed| placed_not(silent(&failed)))?;
        meridian_changes::account::place(&mut client, account_id, partition).map_err(placed_not)
    }

    /// `account_id`'s row moved in the record from `from` to `to`, after
    /// its close in `from` and before its open in `to` (M2 4.2's last
    /// paragraph; DL 2026-12-20, 4e option B), at this member's seat as
    /// held now: won only by the holder of the seat of the writer group
    /// `from` is in. Nothing where no record is wired. The record's row is
    /// read first (DL 2026-12-20, item 4 Q2), and is the target-side check
    /// before an open handed on: a row in `to` is the switch made (by the
    /// source's writer, or before an answer was lost), and the open goes
    /// ahead with nothing more written; a row in `from` is switched here
    /// where this member writes `from`, and handed to the group that does
    /// otherwise, as its close was -- never switched at another group's
    /// seat; a row in neither, or none, is refused, named, and nothing
    /// opened: it is left for a person. A record that does not answer
    /// refuses, naming the control database, and the move's open is not
    /// made by it.
    pub(crate) fn switched_in_record(&self, account_id: &str, from: &str, to: &str) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let not_switched = |words: String| {
            StoreError::Unavailable(format!(
                "account {account_id}'s move from {from} to {to} is not switched in the record: \
                 {words}: ask again"
            ))
        };
        match self.recorded(account_id)? {
            Some(Some(held)) if held == to => return Ok(()),
            Some(Some(held)) if held == from => {}
            held => {
                let holds = match held.flatten() {
                    Some(partition) => format!("the record holds it in {partition}"),
                    None => "the record holds no row of it".to_string(),
                };
                tracing::warn!(
                    account_id,
                    from,
                    to,
                    holds,
                    "an account's move is left for a person: the record names neither of its \
                     partitions, and it is not opened"
                );
                return Err(not_switched(format!("{holds}, neither {from} nor {to}")));
            }
        }
        if !self.groups.owns(from) {
            let group = self.groups.owner(from);
            meridian_bus::owners::hand_to_named(group);
            return Err(StoreError::NotOwned {
                group,
                partition: from.to_string(),
            });
        }
        let holder = (placing.seated)().ok_or_else(|| {
            not_switched(format!(
                "this member holds no seat of {from}'s writer group in it"
            ))
        })?;
        match meridian_changes::account::move_to(&*placing.open, account_id, from, to, &holder) {
            Ok(_) => Ok(()),
            Err(meridian_changes::assignment::NotSet::Refused(words)) => {
                match self.recorded(account_id)? {
                    Some(Some(held)) if held == to => Ok(()),
                    _ => Err(not_switched(words)),
                }
            }
            Err(failed) => Err(not_switched(failed.to_string())),
        }
    }

    /// The partition the record holds `account_id` in, read on this
    /// member's cache miss (M2 4.5): `Some(None)` where the record holds no
    /// row of it; none where no record is wired. An index, never cached
    /// here: the book's own row is where it is written. A record that does
    /// not answer refuses, to be asked again, naming the control database
    /// -- never taken for no row (M2 §5 rule 8).
    pub(crate) fn recorded(&self, account_id: &str) -> Result<Option<Option<String>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "account {account_id}'s partition cannot be read: {words}: ask again"
            ))
        };
        let mut client = (placing.open)().map_err(|failed| unread(silent(&failed)))?;
        let held = meridian_changes::account::now(&mut client, account_id)
            .map_err(|failed| unread(silent_where_cancelled(failed)))?;
        Ok(Some(held))
    }

    /// `account_id`'s row in this database's book, in `partition` (`key`
    /// its placement key): fixed at its creation, so an account placed
    /// already keeps its own. Answers its partition.
    pub(crate) fn place_first_at(
        &self,
        account_id: &str,
        key: &str,
        partition: &str,
    ) -> Result<String> {
        let mut conn = self.conn()?;
        conn.execute(
            "INSERT INTO book_account (account_id, partition, placement_key) VALUES ($1, $2, $3)
             ON CONFLICT (account_id) DO NOTHING",
            &[&account_id, &partition, &key],
        )
        .map_err(unavailable)?;
        let placed: String = conn
            .query_one(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account_id],
            )
            .map_err(unavailable)?
            .get(0);
        self.place(account_id, &placed);
        Ok(placed)
    }

    /// `partition`'s writer group as the record's row holds it (M2 2.3,
    /// A11), where the record is wired and answers with a row of it; none
    /// otherwise, for its heads to name it as before.
    pub(crate) fn owner_in_record(&self, partition: &str) -> Option<u32> {
        let placing = self.placing.get()?;
        let mut client = (placing.open)().ok()?;
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: partition.into(),
        };
        meridian_changes::assignment::now(&mut client, &item)
            .ok()
            .flatten()
            .map(|held| held.writer_group)
    }

    /// Where this store last found `account_id`, from its cache alone.
    pub(crate) fn placement_cached(&self, account_id: &str) -> Option<String> {
        self.placed
            .lock()
            .expect("placements poisoned")
            .get(account_id)
            .cloned()
    }

    /// Whether this store looks its accounts up in the record.
    pub(crate) fn looks_up_in_record(&self) -> bool {
        self.placing.get().is_some()
    }
}
