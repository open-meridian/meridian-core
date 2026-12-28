//! A read naming one account, over several databases (M2 section 5; DL
//! 2026-12-25 01:49): read in the database the record names for the
//! account's partition, and its answer held against what that database
//! held in the answer's own snapshot -- the partition's head, and the
//! account's own row. No other database is asked for the account.

use super::shares::Found;
use super::Spread;
use crate::postgres::{answering_naming, Answered, NotOpened, PostgresStore, Share};
use crate::store::{Result, Store, StoreError, CONTROL_PARTITION};
use meridian_bus::routing::asked;

/// What the account's rows, beside its partition's head, say of an answer.
enum Placed {
    /// The answer is the account's, or the account is empty.
    Here,
    /// The account is in this partition: read there.
    In(String),
    /// The record names this database for the partition asked, another than
    /// the one that answered: read there.
    Named(u32),
}

/// A read of `account_id` held for its open in `partition`.
fn unopened(account_id: &str, partition: &str) -> StoreError {
    StoreError::Held(format!(
        "account {account_id}'s move to partition {partition} is under way, and it is not opened \
         there yet: ask again in a moment"
    ))
}

impl Spread {
    /// A read naming `account_id`, in the database the record names for its
    /// partition. The partition moved or taken over under the read: made
    /// again once by the map read again ([`Spread::found_again`]), then
    /// refused, with no wait (DL 2026-12-25 02:07, 2). The account moved to
    /// another partition under it, or the record naming another database for
    /// its partition than this member's map: made again there, once.
    /// Switched in the record and not opened yet: waited for
    /// within the hold, as an act on it is, then refused to be asked again,
    /// naming the account and its move -- never answered empty; and so is one
    /// a database, or the record, does not answer. Over replicas
    /// nothing is waited for: the primary answers what its replica refuses.
    ///
    /// The book's own `~control` is the control partition's, database 0's
    /// alone, and never moves: no other database is asked for a row of it
    /// (PR 257; DL 2026-12-23 22:59, ruling 1).
    pub(super) fn read_held<T>(
        &self,
        account_id: &str,
        read: impl Fn(&PostgresStore) -> Result<T>,
    ) -> Result<T> {
        if self.count() == 1 {
            return read(self.home()).map_err(StoreError::nothing_recorded);
        }
        let hold = if self.replicas {
            std::time::Duration::ZERO
        } else {
            crate::moves::hold_now()
        };
        crate::moves::holding(hold, || self.read_where_placed(account_id, &read)).map_err(
            |refused| match refused {
                StoreError::Held(words) => StoreError::RecordUnread(words),
                refused => refused.nothing_recorded(),
            },
        )
    }

    /// `partition` opened first where the record names it this writer's and
    /// it is not open yet, for a read as for a write
    /// ([`PostgresStore::opens_first`]). A read addressed to this writer that
    /// its view does not name the owner of reads the record's row first. One
    /// not opened, or the record silent, is read as before; one whose head's
    /// database does not answer within the bound of a head is refused by
    /// name, as where a read is made again there, never held for its pool.
    pub(super) fn opens_asked(&self, partition: &str) -> Result<()> {
        if self.replicas || !self.own().looks_up_in_record() {
            return Ok(());
        }
        if !self.groups.owns(partition) {
            if meridian_bus::routing::asked::now().is_none() {
                return Ok(());
            }
            let Ok(Some(row)) = self.own().row_in_record(partition) else {
                return Ok(());
            };
            for store in &self.stores {
                store.sees_row(partition, &row);
            }
        }
        if !self.groups.owns(partition) {
            return Ok(());
        }
        let store = self.database(self.of(partition));
        if store.serves(partition).is_err() {
            store.head_at(partition, false).map_err(|failed| {
                StoreError::RecordUnread(format!(
                    "partition {partition}'s head in database {} could not be read ({failed}): \
                     ask again",
                    store.database_number()
                ))
            })?;
            return Ok(());
        }
        match store.opens_first(partition) {
            Err(NotOpened::Refused(failed)) => {
                tracing::debug!(partition, %failed, "a partition read is not opened yet");
                Ok(())
            }
            read => Ok(read?),
        }
    }

    /// The store asked whose `partition` is: its database's where this
    /// member's view holds it its group's, else its group's home's.
    pub(super) fn asked_at(&self, partition: &str) -> &PostgresStore {
        self.database(match self.groups.owns(partition) {
            true => self.of(partition),
            false => meridian_changes::databases::of_group(self.groups.mine(), self.count()),
        })
    }

    /// `account_id` placed first, by `key`, under the hold an act of an
    /// account placed there is under ([`Store::act_stamped`]; M5 5.3): its
    /// partition let go, or not opened yet, is waited for within it, each
    /// try from a fresh look, and past it the act is to be asked again.
    pub(super) fn placed_first_held(&self, account_id: &str, key: &str) -> Result<String> {
        let mut partition = crate::store::placement_of(key, self.partition_count());
        let mut raised_again = false;
        crate::moves::holding(crate::moves::hold_now(), || loop {
            // What an earlier try was refused for is not this one's.
            asked::forget();
            let words = match self.placed_first_now(account_id, key, &mut partition) {
                Err(StoreError::Unavailable(words)) if meridian_changes::is_not_served(&words) => {
                    words
                }
                placed => return placed,
            };
            // Whose it is, before why it is not served here: a partition
            // that left this member's group is "not the owner". Its head is
            // asked only where a move holds it, never one in a database that
            // may be silent (E3). A record not read names no owner.
            let moving = meridian_changes::moves::is_opened_not_yet(&words);
            match self.asked_at(&partition).looked_at(&partition, moving) {
                Err(StoreError::NotOwned { group, .. }) if group == self.groups.mine() => {}
                Err(refused) if refused.names_an_owner() => return Err(refused),
                _ => {}
            }
            // Its database raised again, once an act.
            if !std::mem::replace(&mut raised_again, true) && self.raise_again()? {
                continue;
            }
            self.route_again(&partition);
            return Err(match moving {
                true => StoreError::Held(words),
                false => StoreError::Unavailable(words),
            });
        })?
    }

    /// One try of [`Self::placed_first_held`]: in the record first, where it
    /// is wired (M2 4.5). Its answer is the `partition`, the first
    /// placement's where it was placed already, and the book's row is made in
    /// that partition's database, with its journal. Placed since by
    /// another act and moved, its newest change by the record no first
    /// placement: nothing here is waited for, and the inner refusal says so
    /// at once, the act itself to find the account where it is.
    fn placed_first_now(
        &self,
        account_id: &str,
        key: &str,
        partition: &mut String,
    ) -> Result<Result<String>> {
        if let Err(unserved) = self.served(partition) {
            // Placed since by another act, it may have moved off it.
            if !matches!(self.placement_needed(account_id), Ok(false)) {
                return Err(unserved);
            }
        }
        *partition = match self.own().placed_in_record(account_id, partition) {
            Err(moved @ StoreError::Held(_)) => return Ok(Err(moved)),
            placed => placed?,
        };
        self.placed_first_in(account_id, key, partition).map(Ok)
    }

    /// `partition`'s item served here, else refused by name, its database
    /// never waited on (E3).
    fn served(&self, partition: &str) -> Result<()> {
        let store = self.database(self.of(partition));
        store.serves(partition).map_err(StoreError::Unavailable)
    }

    /// `account_id`'s first row in the book, in `partition`, where the
    /// record placed it ([`PostgresStore::place_first_at`]). That partition
    /// is found first as an act of an account placed there finds it, and no
    /// row made where such an act is refused: another writer group's, for a
    /// request the broker delivered, is "not the owner" with its facts (M5
    /// 5.3); this one's, moved here and not opened yet, is opened from the
    /// record (M2 4.2 step 5). Its head let go here all the same: held
    /// ([`Self::held_for_its_open`]).
    fn placed_first_in(&self, account_id: &str, key: &str, partition: &str) -> Result<String> {
        let wired = self.own().looks_up_in_record();
        if wired {
            match self.asked_at(partition).looked_at(partition, false) {
                // In another of its group's databases than this member knew.
                Err(StoreError::NotOwned { group, .. }) if group == self.groups.mine() => {
                    self.owners_read_again()?;
                }
                looked => looked?,
            }
            self.served(partition)?;
            self.database(self.of(partition)).opens_first(partition)?;
        }
        let store = self.database(self.of(partition));
        match store.place_first_at(account_id, key, partition) {
            Err(StoreError::Held(words)) if wired => Err(self.held_for_its_open(partition, words)?),
            placed => placed,
        }
    }

    /// The owners read again from the record for an act, whose silence is
    /// told as its every other is ([`StoreError::RecordUnread`]).
    pub(super) fn owners_read_again(&self) -> Result<()> {
        match PostgresStore::read_owners_from(&self.stores) {
            Err(StoreError::Unavailable(words)) => Err(StoreError::RecordUnread(words)),
            read => read.map(drop),
        }
    }

    /// What a first act is answered where `partition`'s head is let go in
    /// the database this member holds it in (`words`): held for its open, as
    /// an act of an account placed there is, once the record is read for
    /// whose it is by now. Another group's: "not the owner", with its facts.
    /// This group's in another of its databases: learnt, for the next try.
    fn held_for_its_open(&self, partition: &str, words: String) -> Result<StoreError> {
        let mine = self.groups.mine();
        match self.asked_at(partition).looked_at(partition, true) {
            Err(StoreError::NotOwned { group, .. }) if group == mine => {}
            looked => looked?,
        }
        let Some(row) = self.own().row_in_record(partition)? else {
            return Ok(StoreError::Held(words));
        };
        let store = self.database(self.of(partition));
        if store.learnt_elsewhere(partition, &row)? {
            self.route_again(partition);
        } else if !asked::delivered() && row.moving_to.is_none() && row.writer_group != mine {
            // The book's own jobs skip "not the owner" in silence, as its
            // owner's to do; of an account with no row, no owner's job does.
            return Ok(StoreError::NotPlaced(words));
        }
        Ok(StoreError::Held(words))
    }

    /// [`Self::read_held`], as the record and the databases stand now: held
    /// ([`StoreError::Held`]) where the account's move is not opened yet.
    fn read_where_placed<T>(
        &self,
        account_id: &str,
        read: &impl Fn(&PostgresStore) -> Result<T>,
    ) -> Result<T> {
        let placed = self.placed_now(account_id)?;
        let mut partition = placed
            .clone()
            .unwrap_or_else(|| crate::store::first_partition_of(account_id).to_string());
        if partition == CONTROL_PARTITION {
            let answer = read(self.home())?;
            meridian_changes::held::note(0);
            return Ok(answer);
        }
        self.opens_asked(&partition)?;
        let mut found = Found::new();
        let (mut crossed_before, mut followed, mut named) = (false, false, false);
        let mut last = None;
        loop {
            // What a test arms to move the account, or its partition,
            // between the look and the read.
            meridian_changes::moves::points::reached("book.read.held", account_id)
                .map_err(StoreError::Unavailable)?;
            let share = Share {
                partitions: vec![partition.clone()],
                // Closed here toward another partition, its row names that
                // one: the read names the account, so its row takes nothing
                // from the answer.
                also: vec![account_id.to_string()],
                not: Vec::new(),
                routed: [(partition.clone(), self.routed(&partition, &found))].into(),
            };
            let asked = self.sent(&partition, &found);
            // Made again in another database: its head asked first, within
            // the bound of a head in a database the read was not sent to, so
            // one out of reach, or silent, refuses the read by name and never
            // holds it for its pool's 30 s, or for good.
            if last.is_some_and(|last| last != asked) {
                self.database(asked)
                    .head_at(&partition, false)
                    .map_err(|failed| {
                        StoreError::Unavailable(format!(
                            "partition {partition}'s head in database {asked}, where account \
                             {account_id} is read again, could not be read ({failed}): ask again"
                        ))
                    })?;
            }
            last = Some(asked);
            let store = self.database(asked);
            let (answered, rows) = answering_naming(&share, account_id, || read(store))?;
            let answer = match answered {
                Answered::Whole(answer) => answer,
                Answered::Crossed(_) if crossed_before => {
                    return Err(StoreError::Unavailable(format!(
                        "partition {partition} moved, or was taken over, while account \
                         {account_id} was read: ask again"
                    )))
                }
                Answered::Crossed(crossed) => {
                    crossed_before = true;
                    found = self.found_again(&crossed).map_err(|failed| {
                        StoreError::Unavailable(format!(
                            "partition {partition} moved, or was taken over, while account \
                             {account_id} was read, and where it is now could not be read: \
                             {failed}"
                        ))
                    })?;
                    continue;
                }
            };
            let nowhere = placed.is_none() && !followed;
            match self.placed_by(account_id, (&partition, asked), &rows, nowhere, followed)? {
                Placed::Here => {
                    // Where what is held from the answer was read
                    // (verify-b2-part1-fixes V1).
                    meridian_changes::held::note(asked as usize);
                    return Ok(answer);
                }
                Placed::Named(_) if named => {
                    return Err(StoreError::Unavailable(format!(
                        "partition {partition} moved again while account {account_id} was \
                         read: ask again"
                    )))
                }
                Placed::Named(database) => {
                    named = true;
                    found.insert(partition.clone(), database);
                }
                Placed::In(_) if followed => {
                    return Err(StoreError::Unavailable(format!(
                        "account {account_id} moved again while it was read: ask again"
                    )))
                }
                Placed::In(other) => {
                    followed = true;
                    partition = other;
                }
            }
        }
    }

    /// Whether an answer read in `partition`'s database is `account_id`'s,
    /// by the account's row there in each of the answer's snapshots:
    ///
    /// - **It names the partition asked**: it is.
    /// - **It names another**: closed there. The record still holding the
    ///   account in the partition asked, its move is not switched yet, and
    ///   nothing of it is anywhere else: it is. Else read where the record
    ///   holds it.
    /// - **The record names another database** for the partition asked than
    ///   `asked`, the one that answered, where the answer is not the row's
    ///   own: read there. A member whose map holds no word of a partition
    ///   sends its read to its owner's home, where a head never written to
    ///   stands open, and the account's book came back empty, a good answer
    ///   (M2 5: only from the database the record names for the item).
    /// - **There is none**: the account is empty where the record holds no
    ///   row of it (`nowhere` where it was asked already) or its newest
    ///   change is its first placement. Else its move was switched and is not
    ///   opened yet: held. So is one `followed` here by another database's
    ///   row alone.
    fn placed_by(
        &self,
        account_id: &str,
        (partition, asked): (&str, u32),
        rows: &[Option<String>],
        nowhere: bool,
        followed: bool,
    ) -> Result<Placed> {
        debug_assert!(
            !rows.is_empty(),
            "a read naming an account looks at its row"
        );
        let none = rows.iter().any(Option::is_none);
        // The book's own keys are where they start, and never move.
        if rows.iter().all(|row| row.as_deref() == Some(partition))
            || !crate::store::is_account(account_id)
            || (nowhere && rows.iter().all(Option::is_none))
        {
            return Ok(Placed::Here);
        }
        let Some(held) = self.own().recorded_now(account_id)?.flatten() else {
            // Its row's own word, where the record has none.
            let named = rows.iter().rev().flatten().find(|row| *row != partition);
            return match named {
                Some(other) => Ok(Placed::In(other.clone())),
                None if none && followed => Err(unopened(account_id, partition)),
                None => Ok(Placed::Here),
            };
        };
        if held.partition != partition {
            // This member's caches named where it was: the record's word from
            // now on, so the next read asks there first.
            for store in &self.stores {
                if store.placement_cached(account_id).is_some() {
                    store.learn_recorded(account_id, &held.partition);
                }
            }
            return Ok(Placed::In(held.partition));
        }
        if let Some(named) = held
            .database
            .filter(|named| *named != asked && *named < self.count())
        {
            return Ok(Placed::Named(named));
        }
        if none && !held.placed_first() {
            return Err(unopened(account_id, partition));
        }
        Ok(Placed::Here)
    }
}
