//! An account's partition through the ownership record (M2 4.5; DL
//! 2026-12-20, "CONSENSUS: rows 4d L9 ... and 4e", option B): the record is
//! the index. A first placement is the record's `account` row and its
//! `AccountPlaced` record, written under the book's login before the
//! book's own `book_account` row; the row is unique, so a second first
//! placement answers the first's partition. A member that has not seen an
//! account reads the record's row on its cache miss only, never per act. A silent control database stops
//! first placements, naming it (T12). Where no record is wired -- a sole
//! writer, which takes no seat -- nothing is placed or read here. A
//! partition moved into a writer's group is learnt from the record's row
//! and opened by that writer (M2 4.2 step 5; DL 2026-12-20, ruling A).

use std::sync::Arc;

use meridian_changes::assignment::{Assigned, Seated};
use meridian_changes::reach::{out_of_reach, Out, Reach};
use meridian_changes::seat::{silent, silent_where_cancelled};

use super::*;
use crate::partition_moves::OpenRecord;

/// The space of the locks on a partition's copied accounts
/// ([`PostgresStore::lock_copies`]): this with the partition's hash in its
/// low half, apart from [`PARTITION_LOCKS`].
const COPY_LOCKS: i64 = 0x626f_6f6c_0000_0000_u64 as i64;

/// How long a let-go waits for a move's copy to end: past it, the next
/// sweep's.
const LET_GO_WAITS: std::time::Duration = std::time::Duration::from_secs(1);

/// The key of the lock on `partition`'s copied accounts.
fn copy_lock_key(partition: &str) -> i64 {
    COPY_LOCKS | (partition_lock(partition) & 0xffff_ffff)
}

/// The record's store name for the book's partitions.
const BOOK: &str = "bor";

/// A partition, its writer group and its token by the record's feed, and
/// whether that token is another than at the last look.
type Owned = (String, u32, meridian_changes::token::Token, bool);

/// The ownership record a writer places and looks up its accounts
/// through, and its own seat in it as held at each ask.
pub(super) struct Placing {
    open: Arc<OpenRecord>,
    seated: Arc<Seated>,
    /// The book's owner map, kept by the record's feed (M2 2.3,
    /// list-then-watch): none until its first list.
    feed: std::sync::Mutex<Option<meridian_changes::feed::Follower>>,
    /// The partitions this member does not reach.
    reach: Reach,
}

impl PostgresStore {
    /// Each first placement made through the ownership record `open` makes
    /// sessions on, and each account this store has not seen looked up
    /// there (M2 4.5), this writer's seat as `seated` answers it at each
    /// ask. Set once.
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing {
            open,
            seated,
            feed: std::sync::Mutex::new(None),
            reach: Reach::new(BOOK),
        });
    }

    /// How many databases this store's member runs.
    fn databases_run(&self) -> u32 {
        self.databases.get().map_or(1, |linked| linked.len() as u32)
    }

    /// The record followed for the partitions this member does not reach
    /// ([`meridian_changes::reach`]): as it starts and every few seconds.
    /// Nothing where no record is wired.
    pub fn look_out_of_reach(&self) -> std::result::Result<(), String> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let mut client = (placing.open)()?;
        placing
            .reach
            .look(&mut client, self.databases_run())
            .map(|_| ())
    }

    /// The partitions in a database this member does not run, by the record
    /// as last followed; none where every one is in reach, or no record is
    /// wired.
    fn out_of_reach(&self) -> Result<Option<Arc<Out>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let out = placing
            .reach
            .out(|| (placing.open)(), self.databases_run())
            .map_err(|failed| {
                StoreError::Unavailable(format!(
                    "where the book's partitions are could not be read: {}: ask again",
                    silent(&failed)
                ))
            })?;
        Ok(Some(out).filter(|out| !out.is_empty()))
    }

    /// Refused where `account_id` is in a partition out of this member's
    /// reach: never answered as an account the book does not hold, nor from
    /// a row of it here.
    pub(super) fn reaches(&self, account_id: &str) -> Result<()> {
        // The book's own keys have no row in the record, and are read with
        // it silent.
        if !crate::store::is_account(account_id) {
            return Ok(());
        }
        match self.out_of_reach()? {
            Some(out) => self.reached_by(&out, account_id),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for a write: by what is known, never making the
    /// first read of the record ([`Reach::known`]).
    pub(super) fn writes_reach(&self, account_id: &str) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        match known.filter(|out| !out.is_empty()) {
            Some(out) if crate::store::is_account(account_id) => self.reached_by(&out, account_id),
            _ => Ok(()),
        }
    }

    /// Where some partition is out of reach, an account's is the record's:
    /// a row here may be of a book an older binary began again. One the
    /// record does not answer for is its row's here, where it has one.
    fn reached_by(&self, out: &Out, account_id: &str) -> Result<()> {
        let partition = match self.recorded(account_id) {
            Ok(Some(Some(partition))) => Some(partition),
            Ok(_) => self.account_row(account_id)?,
            Err(silent) => Some(self.account_row(account_id)?.ok_or(silent)?),
        };
        match partition.and_then(|partition| out.refuses(&partition)) {
            Some(why) => Err(StoreError::Unavailable(format!(
                "account {account_id} is not reached: {why}"
            ))),
            None => Ok(()),
        }
    }

    /// Refused where `partition` is out of this member's reach.
    pub(super) fn reaches_partition(&self, partition: &str) -> Result<()> {
        match self.out_of_reach()?.and_then(|out| out.refuses(partition)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// Refused where a read over every account would leave one out for a
    /// partition out of this member's reach (M2 section 5 rule 4: whole, or
    /// refused).
    pub(super) fn reaches_every_account(&self) -> Result<()> {
        match self
            .out_of_reach()?
            .and_then(|out| out.refuses_among(|_| true))
        {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// Every account with a row in this database.
    pub(super) fn accounts_here(&self) -> Result<Vec<String>> {
        if stamping() || sharing() {
            return self.reading(|tx| accounts_of(tx));
        }
        accounts_of(&mut *self.conn()?)
    }

    /// The accounts here that this member reaches, and how many partitions
    /// it does not. One the record places in a partition out of reach is
    /// left, though an older binary began it again here.
    pub(super) fn reached_accounts(&self) -> Result<crate::store::InReach> {
        let mut accounts = self.accounts_here()?;
        let Some((placing, out)) = self.placing.get().zip(self.out_of_reach()?) else {
            return Ok(crate::store::InReach { accounts, left: 0 });
        };
        let placed = (placing.open)()
            .and_then(|mut client| meridian_changes::account::among(&mut client, &accounts))
            .map_err(|failed| {
                StoreError::Unavailable(format!(
                    "where the book's accounts are could not be read: {}: ask again",
                    silent(&failed)
                ))
            })?;
        accounts.retain(|account| {
            placed
                .get(account)
                .is_none_or(|partition| out.refuses(partition).is_none())
        });
        Ok(crate::store::InReach {
            accounts,
            left: out.len(),
        })
    }

    /// `scope` admits `account_id`, and every account the read answers for
    /// is in this member's reach: the one it names, else its scope's.
    pub(super) fn admits(&self, scope: &crate::store::Scope, account_id: &str) -> Result<()> {
        scope.admit(account_id)?;
        match scope {
            _ if !account_id.is_empty() => self.reaches(account_id),
            crate::store::Scope::Everything => self.reaches_every_account(),
            crate::store::Scope::Within(accounts) => accounts
                .iter()
                .try_for_each(|account| self.reaches(account)),
        }
    }

    /// Refused where the record's `held` places its account in a database
    /// this member does not run, read now: never placed again here.
    fn placed_in_reach(
        &self,
        account_id: &str,
        held: &meridian_changes::account::Recorded,
    ) -> Result<()> {
        match held.database.filter(|d| *d >= self.databases_run()) {
            Some(past) => Err(StoreError::Unavailable(format!(
                "account {account_id} is not reached: {}",
                out_of_reach(BOOK, &held.partition, past)
            ))),
            None => Ok(()),
        }
    }

    /// `account_id` placed in `partition` in the record first (M2 4.5):
    /// the partition the record holds it in, the first placement's where it
    /// was placed already. `partition` itself where no record is wired. A
    /// record that does not answer refuses the placement, naming the
    /// control database (T12); nothing is placed in the book then.
    ///
    /// Asked only where the book holds no row of it. Placed in the record
    /// already, its newest change decides (DL 2026-12-20, rows part 5 item
    /// 4, Q1): a first placement is placed again where the record holds it
    /// -- its writer stopped between the record's row and the book's; a
    /// move's switch, a seed, or none is held for the book's own open and
    /// refused, to be asked again, naming the account and its partition.
    /// No other database's journal is read.
    pub(crate) fn placed_in_record(&self, account_id: &str, partition: &str) -> Result<String> {
        let Some(placing) = self.placing.get() else {
            return Ok(partition.to_string());
        };
        let placed_not = |words: String| {
            StoreError::Unavailable(format!("account {account_id} cannot be placed: {words}"))
        };
        let mut client = (placing.open)().map_err(|failed| placed_not(silent(&failed)))?;
        if let Some(held) =
            meridian_changes::account::recorded(&mut client, account_id).map_err(placed_not)?
        {
            self.placed_in_reach(account_id, &held)?;
            if !held.placed_first() {
                return Err(unopened(account_id, &held));
            }
            return Ok(held.partition);
        }
        // Never begun here in a partition whose journal is elsewhere.
        self.reaches_partition(partition)?;
        meridian_changes::account::place(&mut client, account_id, partition).map_err(placed_not)
    }

    /// Where the record holds `account_id`, this store's database holding
    /// no row of it (M2 4.5; DL 2026-12-20, rows part 5 item 4, Q1): the
    /// record's row and its newest change, read on this miss in one
    /// statement, decide -- no other database asked. None where no record
    /// is wired: its heads decide as before. One holding no row of it
    /// refuses the act as not placed. One that does not answer refuses
    /// it, to be asked again, naming the control database: never taken for
    /// no row, so never placed in the partition an account starts in (M2
    /// section 5 rule 8; T12).
    ///
    /// - Another group's partition: that group answers for it.
    /// - This group's, in another of its databases (the one the record's
    ///   item row names): acted on there.
    /// - This group's, in this database: a first placement is placed again
    ///   in it -- its act makes its row there; any other cause, or none,
    ///   is held for the book's own open, which alone passes, then refused
    ///   to be asked again, naming the account and the partition.
    pub(super) fn found_in_record(&self, account_id: &str) -> Result<Option<Found>> {
        let held = match self.recorded_now(account_id)? {
            None => return Ok(None),
            // Never placed: the record is the index, and only its first
            // placement places an account (M2 4.5). Placed by its next
            // write, never taken for one in the partition an account
            // starts in.
            Some(None) => {
                return Err(StoreError::NotPlaced(format!(
                    "account {account_id} is placed in no partition the record holds: its next \
                     write places it first: ask again"
                )))
            }
            Some(Some(held)) => held,
        };
        self.placed_in_reach(account_id, &held)?;
        let named = held.partition.clone();
        if !self.groups.owns(&named) {
            return Ok(Some(Found::Elsewhere(named)));
        }
        if self.database_of_partition(&named, held.database) != self.database_number() {
            return Ok(Some(Found::Elsewhere(named)));
        }
        Ok(Some(if held.placed_first() {
            Found::Nowhere(named)
        } else {
            Found::Opening(named)
        }))
    }

    /// The database `partition` is written in: the one the record's item
    /// row names (`named`, M2 2.3), else the one this member took it in
    /// with its seat, where its group owns it still by the view, else its
    /// owner's home: once moved to another group, where this member took it
    /// says nothing (review rows PR 1, R5 F4). No database is asked.
    pub(crate) fn database_of_partition(&self, partition: &str, named: Option<u32>) -> u32 {
        let count = self.databases_run();
        named
            .filter(|d| *d < count)
            .or_else(|| {
                self.placed_in(partition)
                    .filter(|d| *d < count && self.groups.owns(partition))
            })
            .unwrap_or_else(|| {
                meridian_changes::databases::of_group(self.groups.owner(partition), count)
            })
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

    /// `account_id` copied into this database from `source`, the database
    /// its move's close was made in, for the open kept under `key` (step
    /// 3d; section 6.4, "a move between databases copies the data"; M2 4.2
    /// step 3). Nothing where this one holds the open already.
    ///
    /// The close entry decides which row of the account is the one it
    /// closed with: the close named the partition it goes to in that row,
    /// in its own transaction, so a row naming any other partition is one a
    /// database never let go of -- its let-go failed after an earlier open
    /// -- and what stands beside it is older than the close (review rows PR
    /// 1, R5 F5). `source`'s row naming it is copied, unless `source` is
    /// this database, which holds it already; so does this one where a
    /// move of the partition the account goes to brought it. Where neither
    /// names it, the open is refused, to be asked again, naming the
    /// partition the account comes from: that partition moved to another
    /// database between the close and the open, so the database it is in
    /// now is not the one the close was made in, and the account is never
    /// opened without its data.
    ///
    /// The one database asked is the one the open's key names, never every
    /// database whose row names the partition: copied from one the account
    /// left before, the move back then never opened (the second review of
    /// #149, F1; M2 4.2, Abort; T9). What this database kept of the account
    /// from before it left is let go first, its entries kept: the copy adds
    /// rows by their own keys, and would leave what was projected here then
    /// in place of what its own database projected since.
    pub(crate) fn brought_from(
        &self,
        source: &PostgresStore,
        account_id: &str,
        key: &str,
    ) -> Result<()> {
        if self.holds_entry(account_id, key)? {
            return Ok(());
        }
        let Some((from, closing)) = crate::moves::opens_close(key) else {
            return Ok(());
        };
        let toward = source.close_at(account_id, from, closing)?;
        let closed = |row: Option<String>| row.is_some() && row == toward;
        let kept = self.account_row(account_id)?;
        if std::ptr::eq(self, source) || !closed(source.account_row(account_id)?) {
            if closed(kept) {
                return Ok(());
            }
            return Err(StoreError::Unavailable(format!(
                "account {account_id} is not opened: the database {from} is in now holds no row \
                 of it as it closed there: ask again"
            )));
        }
        if kept.is_some() && !closed(kept) {
            let gone = self.forget_moved_out(account_id)?;
            tracing::info!(
                account_id,
                gone,
                "an account moved back to a database that had not let it go: what it kept is let go"
            );
        }
        let added = self.copy_account_from(source, account_id)?;
        tracing::info!(
            account_id,
            from = source.database_number(),
            added,
            "an account's move copied it into this database"
        );
        Ok(())
    }

    /// The partition `account_id`'s close in `from` at sequence `closing`
    /// goes to, by the entry itself; none where this database holds none.
    fn close_at(&self, account_id: &str, from: &str, closing: u64) -> Result<Option<String>> {
        self.conn()?
            .query_opt(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                      WHERE account_id = $1 AND partition = $2 AND first_sequence = $3"
                ),
                &[&account_id, &from, &(closing as i64)],
            )
            .map_err(unavailable)?
            .map(|row| entry_of(&row))
            .transpose()
            .map(|close| close.as_ref().and_then(crate::journal::closes))
    }

    /// The key the open of `entry`'s move is kept under, where `entry` closes
    /// its account toward `partition`.
    fn opens_toward(entry: &crate::journal::Entry, partition: &str) -> Option<String> {
        crate::journal::closes(entry)
            .is_some_and(|to| to == partition)
            .then(|| {
                crate::moves::open_key(&entry.account_id, &entry.partition, entry.first_sequence)
            })
    }

    /// The lock on `partition`'s copied accounts in `tx`'s database, waited
    /// for no longer than `bound`: whether it was had. Where it was not,
    /// `tx` is to be undone. It orders one database's let-go of what a move
    /// copied there against one database's copy, and says nothing of where
    /// the partition is: the ownership record alone says that (M2 4.2,
    /// Abort). A key of its own, never [`partition_lock`]'s: a copy holds it
    /// for as long as its accounts take, and a takeover ends every session
    /// holding its group's partition locks.
    pub(super) fn lock_copies(
        tx: &mut Transaction<'_>,
        partition: &str,
        bound: std::time::Duration,
    ) -> Result<bool> {
        let bounded = bound.as_millis().max(1).to_string();
        match tx.execute(
            "SELECT pg_advisory_xact_lock($1)
               FROM (SELECT set_config('lock_timeout', $2, true),
                            set_config('statement_timeout', $2, true)) AS bounded",
            &[&copy_lock_key(partition), &bounded],
        ) {
            Ok(_) => Ok(true),
            Err(failed)
                if matches!(
                    failed.code(),
                    Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE)
                        | Some(&postgres::error::SqlState::QUERY_CANCELED)
                ) =>
            {
                Ok(false)
            }
            Err(failed) => Err(unavailable(failed)),
        }
    }

    /// What this database projected of the accounts `partition` places let
    /// go, their entries kept, in one transaction here (M2 4.2, Abort; DL
    /// 2026-12-22, "PR 1b session 5's questions", 1): the lock a move's copy
    /// into this database holds while it places ([`Self::lock_copies`]);
    /// then `written`, read under it: the database that holds the partition
    /// whole now, or none where nothing here is to go; then the accounts,
    /// and their rows. A move is `moving` in the record before it copies
    /// anything, so a copy committed before the lock was had is seen by that
    /// read, and one begun after waits for this to end. Where the lock is
    /// not had within [`LET_GO_WAITS`], nothing goes: the next sweep's.
    ///
    /// An account closed here toward `partition` whose open `written` does
    /// not hold yet is kept, row and projections: they are what its open
    /// copies ([`Self::brought_from`]), and no other database holds them.
    /// Its move lets it go once it opens. Says how many accounts went.
    pub(crate) fn forget_partition<'a>(
        &self,
        partition: &str,
        written: impl Fn() -> Result<Option<&'a PostgresStore>>,
    ) -> Result<usize> {
        // Nothing here to let go, on most sweeps: no lock taken, and the
        // record not asked again.
        if self.accounts_in(partition)?.is_empty() {
            return Ok(0);
        }
        let mut conn = self.conn()?;
        let gone = transaction::write(&mut conn, unavailable, |tx| {
            if !Self::lock_copies(tx, partition, LET_GO_WAITS)? {
                tx.undo();
                tracing::info!(
                    partition,
                    "a partition's copies are left to the next sweep: a move is copying it here"
                );
                return Ok(Vec::new());
            }
            // However many its accounts (section 10a).
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            let Some(written) = written()? else {
                return Ok(Vec::new());
            };
            let waits = Self::waiting_for_opens(tx, partition, written)?;
            if !waits.is_empty() {
                tracing::info!(
                    accounts = ?waits,
                    partition,
                    "accounts closed toward a partition written elsewhere are kept for their opens"
                );
            }
            let listed: Vec<String> = tx
                .query(
                    "SELECT account_id FROM book_account
                      WHERE partition = $1 AND NOT account_id = ANY($2)",
                    &[&partition, &waits],
                )
                .map_err(unavailable)?
                .iter()
                .map(|row| row.get(0))
                .collect();
            // A test moves an account here, or begins a move of the
            // partition: listed, and nothing let go yet.
            meridian_changes::moves::points::reached("book.let-go.listed", partition)
                .map_err(StoreError::Unavailable)?;
            Self::forget_rows(tx, partition, &listed)
        })?;
        let mut placed = self.placed.lock().expect("placements poisoned");
        for account in &gone {
            placed.remove(account);
        }
        Ok(gone.len())
    }

    /// Of the accounts `tx`'s database places in `partition`, those closed
    /// here toward it by a move whose open is not in `written`, the database
    /// that holds `partition`'s entries whole.
    fn waiting_for_opens(
        tx: &mut Transaction<'_>,
        partition: &str,
        written: &PostgresStore,
    ) -> Result<Vec<String>> {
        let moves = tx
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                      WHERE kind = $2 AND account_id IN (
                            SELECT account_id FROM book_account WHERE partition = $1)"
                ),
                &[&partition, &crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?;
        let mut waits = std::collections::BTreeSet::new();
        for row in &moves {
            let entry = entry_of(row)?;
            if let Some(open) = Self::opens_toward(&entry, partition) {
                if !written.holds_entry(&entry.account_id, &open)? {
                    waits.insert(entry.account_id);
                }
            }
        }
        Ok(waits.into_iter().collect())
    }

    /// `accounts`' rows in `tx`'s database let go where they still name
    /// `partition`, their entries kept: each account's own row first, so
    /// one an open is bringing in just then, or took into another
    /// partition here since, is that open's and stays whole. Answers those
    /// that went.
    fn forget_rows(
        tx: &mut Transaction<'_>,
        partition: &str,
        accounts: &[String],
    ) -> Result<Vec<String>> {
        let gone: Vec<String> = tx
            .query(
                "DELETE FROM book_account WHERE partition = $1 AND account_id = ANY($2)
                 RETURNING account_id",
                &[&partition, &accounts],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for table in ACCOUNT_TABLES
            .iter()
            .filter(|table| !["book_account", "book_entry"].contains(table))
        {
            tx.execute(
                &format!("DELETE FROM {table} WHERE account_id = ANY($1)"),
                &[&gone],
            )
            .map_err(unavailable)?;
        }
        Ok(gone)
    }

    /// Of the accounts `tx`'s database places in `partition` -- of `among`
    /// alone where given -- those whose row is one it never let go (review
    /// rows PR 1, R5 F5; M2 4.5: the source's close entry decides): the
    /// account's last move in `partition` is its close there, so it left,
    /// and no close toward `partition` held here still waits for its open.
    /// `partition`'s entries are here whole: this database writes it, or a
    /// move has just copied them. An account whose database failed to let
    /// it go after its open keeps such a row; it names a partition of
    /// another database's, and nothing reads it for the account's, until
    /// that partition arrives here beside it.
    pub(super) fn left_behind(
        tx: &mut Transaction<'_>,
        partition: &str,
        among: Option<&[String]>,
    ) -> Result<Vec<String>> {
        let moves = tx
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                      WHERE kind = $2 AND account_id IN (
                            SELECT a.account_id
                              FROM book_account a
                              JOIN book_entry e ON e.account_id = a.account_id
                                               AND e.partition = a.partition AND e.kind = $2
                             WHERE a.partition = $1
                               AND ($3::text[] IS NULL OR a.account_id = ANY($3)))"
                ),
                &[&partition, &crate::journal::ACCOUNT_MOVED, &among],
            )
            .map_err(unavailable)?;
        let mut by: std::collections::BTreeMap<String, Vec<crate::journal::Entry>> =
            Default::default();
        for row in &moves {
            let entry = entry_of(row)?;
            by.entry(entry.account_id.clone()).or_default().push(entry);
        }
        let left = |moves: &[crate::journal::Entry]| {
            let last = moves
                .iter()
                .filter(|entry| entry.partition == partition)
                .max_by_key(|entry| entry.first_sequence);
            let waits = moves
                .iter()
                .filter_map(|close| Self::opens_toward(close, partition))
                .any(|open| !moves.iter().any(|entry| entry.idempotency_key == open));
            last.is_some_and(|entry| crate::journal::closes(entry).is_some()) && !waits
        };
        Ok(by
            .into_iter()
            .filter(|(_, moves)| left(moves))
            .map(|(account, _)| account)
            .collect())
    }

    /// The accounts `tx`'s database places in `partition`, in order, but
    /// those that left it ([`Self::left_behind`], of `among` alone where
    /// given): what a move of `partition` copies.
    pub(super) fn placed_here(
        tx: &mut Transaction<'_>,
        partition: &str,
        among: Option<&[String]>,
    ) -> Result<(Vec<String>, Vec<String>)> {
        let left = Self::left_behind(tx, partition, among)?;
        let placed = tx
            .query(
                "SELECT account_id FROM book_account
                  WHERE partition = $1 AND NOT account_id = ANY($2) ORDER BY account_id",
                &[&partition, &left],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        Ok((placed, left))
    }

    /// `partition` arriving in `tx`'s database, its entries copied and its
    /// accounts `placed`: each row here that names it for an account that
    /// left it is let go now, with what stands beside it, its entries kept
    /// ([`Self::left_behind`]). Left, it would be the account's from the
    /// moment the partition is written here: its writes taken in a
    /// partition it closed in, and copied over its own when the partition
    /// moves on.
    pub(super) fn let_go_left(
        tx: &mut Transaction<'_>,
        partition: &str,
        placed: &[String],
    ) -> Result<Vec<String>> {
        let others: Vec<String> = tx
            .query(
                "SELECT account_id FROM book_account
                  WHERE partition = $1 AND NOT account_id = ANY($2)",
                &[&partition, &placed],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        if others.is_empty() {
            return Ok(others);
        }
        let left = Self::left_behind(tx, partition, Some(&others))?;
        Self::forget_rows(tx, partition, &left)
    }

    /// `gone`, let go here as `partition` arrived ([`Self::let_go_left`]),
    /// found nowhere by this store from now on, until looked up again.
    pub(super) fn unplace(&self, partition: &str, gone: &[String]) {
        if gone.is_empty() {
            return;
        }
        let mut placed = self.placed.lock().expect("placements poisoned");
        for account in gone {
            placed.remove(account);
        }
        tracing::info!(
            partition,
            ?gone,
            "a partition arrived beside rows of accounts that had left it: let go"
        );
    }

    /// The partition the record holds `account_id` in, read on this
    /// member's cache miss (M2 4.5): `Some(None)` where the record holds no
    /// row of it; none where no record is wired. An index, never cached
    /// here: the book's own row is where it is written. A record that does
    /// not answer refuses, to be asked again, naming the control database
    /// -- never taken for no row (M2 §5 rule 8).
    pub(crate) fn recorded(&self, account_id: &str) -> Result<Option<Option<String>>> {
        Ok(self
            .recorded_now(account_id)?
            .map(|held| held.map(|held| held.partition)))
    }

    /// [`Self::recorded`], with its row's newest change and its
    /// partition's database, read in one statement (DL 2026-12-20, rows
    /// part 5 item 4, Q1).
    pub(crate) fn recorded_now(
        &self,
        account_id: &str,
    ) -> Result<Option<Option<meridian_changes::account::Recorded>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "account {account_id}'s partition cannot be read: {words}: ask again"
            ))
        };
        let mut client = (placing.open)().map_err(|failed| unread(silent(&failed)))?;
        let held = meridian_changes::account::recorded(&mut client, account_id)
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
    /// A11): `Some(None)` where the record holds no row of it; none where
    /// no record is wired, for its heads to name it as before. A record
    /// that does not answer refuses, to be asked again, naming the control
    /// database: never answered from a database's head instead (DL
    /// 2026-12-20, rows part 5 item 4, Q4; M2 section 5 rule 8; T12).
    pub(crate) fn owner_in_record(&self, partition: &str) -> Result<Option<Option<u32>>> {
        Ok(self
            .assigned_in_record(partition, "writer group")?
            .map(|held| held.map(|held| held.writer_group)))
    }

    /// The database the record's row of `partition` names, for an account's
    /// open to copy from: read for the open, since another group's move of
    /// it leaves this member's view as it was. None where no record is
    /// wired or its row names none of the book's; one that does not answer
    /// refuses, as [`Self::owner_in_record`] does.
    pub(crate) fn database_in_record(&self, partition: &str) -> Result<Option<u32>> {
        let count = self.databases_run();
        Ok(self
            .assigned_in_record(partition, "database")?
            .flatten()
            .and_then(|held| held.database)
            .filter(|named| *named < count))
    }

    /// `partition`'s row in the record, read for its `what`.
    fn assigned_in_record(&self, partition: &str, what: &str) -> Result<Option<Option<Assigned>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "partition {partition}'s {what} cannot be read: {words}: ask again"
            ))
        };
        let mut client = (placing.open)().map_err(|failed| unread(silent(&failed)))?;
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: partition.into(),
        };
        let held = meridian_changes::assignment::now(&mut client, &item)
            .map_err(|failed| unread(silent_where_cancelled(failed.to_string())))?;
        Ok(Some(held))
    }

    /// Whether `partition`, which this database's row of an account names,
    /// is this group's and written in another of its databases, the one
    /// the record names for it: the account closed here toward it (M2 4.2,
    /// steps 2 to 5; 4.5). Where the record holds the account is read
    /// before it is acted on -- held here until its switch, never routed
    /// between the group's databases (review rows PR 1, R1 F4). With no
    /// record wired, never.
    pub(super) fn closed_toward_another(&self, partition: &str) -> bool {
        self.looks_up_in_record()
            && self.groups.owns(partition)
            && self
                .home_of(partition)
                .is_some_and(|home| !std::ptr::eq(home.as_ref(), self))
    }

    /// Each of the book's partitions with its writer group and its token as
    /// the record's feed holds them (M2 2.3, "the feed": list-then-watch), read where
    /// the record is wired: listed at the first ask, then the changes
    /// after the watermark followed, the items listed again only where
    /// one touches the book; and whether its token is another than at the
    /// last ask, or this is the first: moved away and back between two
    /// asks, its group reads the same and what a writer holds of it is from
    /// before (M2 section 5, rule 5). None where no record is wired, for the
    /// heads to name them as before. A record that does not answer refuses,
    /// naming the control database, and the map stays as it was.
    pub(crate) fn owners_in_record(&self) -> Result<Option<Vec<Owned>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "the book's writer groups cannot be read from the record: {words}: ask again"
            ))
        };
        let mut client = (placing.open)().map_err(|failed| unread(silent(&failed)))?;
        let mut feed = placing.feed.lock().expect("the feed poisoned");
        let before: std::collections::BTreeMap<String, _> = feed
            .iter()
            .flat_map(|follower| follower.items())
            .map(|held| (held.item.clone(), held.assigned.token))
            .collect();
        match feed.as_mut() {
            Some(follower) => {
                follower
                    .follow(&mut client)
                    .map_err(|failed| unread(silent_where_cancelled(failed)))?;
            }
            None => {
                *feed = Some(
                    meridian_changes::feed::Follower::list(&mut client, "bor", None)
                        .map_err(|failed| unread(silent_where_cancelled(failed)))?,
                );
            }
        }
        Ok(feed.as_ref().map(|follower| {
            follower
                .items()
                .iter()
                .map(|held| {
                    let token = held.assigned.token;
                    let reassigned = before.get(&held.item) != Some(&token);
                    (
                        held.item.clone(),
                        held.assigned.writer_group,
                        token,
                        reassigned,
                    )
                })
                .collect()
        }))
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

    /// `partition`'s row in the record, read where this store's writer
    /// finds its head let go or held above its token (M2 4.2 step 5; 7.1:
    /// the refreshed map is the learn; DL 2026-12-20, ruling A). None where
    /// no record is wired or it holds no row of it: nothing is learnt, and
    /// the head decides as before. A record that does not answer refuses
    /// that item's act alone, to be asked again, naming the control
    /// database and the partition: never compared, so never fenced, and its
    /// writer never steps down (M2 6.1; 4.1; section 5 rule 8; T12).
    pub(crate) fn row_in_record(&self, partition: &str) -> Result<Option<Assigned>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let mut client = (placing.open)().map_err(|failed| unlearnt(partition, silent(&failed)))?;
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: partition.into(),
        };
        meridian_changes::assignment::now(&mut client, &item)
            .map_err(|failed| unlearnt(partition, failed))
    }

    /// Whether `row`, read just before, is this writer's to learn: open,
    /// naming this member's group and this database, and this member
    /// still holding its group's seat at the token it took it under, read
    /// after the row. The row's token is `greatest(assignment.epoch,
    /// seat.epoch)` (M2 2.3): read before a later take of the seat, it is
    /// this seat's or a move's; read after one, the seat read after it
    /// names the later take, and a writer deposed never learns its
    /// successor's token. A seat that cannot be read refuses as
    /// [`Self::row_in_record`] does.
    pub(crate) fn mine_to_learn(&self, partition: &str, row: &Assigned) -> Result<bool> {
        Ok(row.database == Some(self.database_number()) && self.my_seats(partition, row)?)
    }

    /// Whether `partition`, its head let go here, is this writer's in
    /// another of the book's databases by `row`, read just before -- moved
    /// home, its group unchanged, its open not made or not known here (M2
    /// 4.2 step 5, and Crashes after step 4): learnt then in every
    /// database's store, each of which routes by its own (review rows PR 1,
    /// R5 F3), so the act goes where the record names and opens it there.
    /// Learnt from the record's answer alone, under the seat
    /// [`Self::mine_to_learn`] asks for: where the record is silent, what
    /// the member holds of the partition stays.
    pub(super) fn learnt_elsewhere(&self, partition: &str, row: &Assigned) -> Result<bool> {
        let others = self.other_databases();
        let elsewhere = |d: u32| others.iter().any(|other| other.database_number() == d);
        if !row.database.is_some_and(elsewhere) || !self.my_seats(partition, row)? {
            return Ok(false);
        }
        self.fence.learn(partition, row.token, row.database);
        for other in &others {
            other.fence.learn(partition, row.token, row.database);
        }
        self.groups.assign(partition, Some(row.writer_group));
        Ok(true)
    }

    /// Whether `row` is open naming this writer's group, whose seat this
    /// member still holds ([`Self::mine_to_learn`]), whatever database it
    /// names.
    fn my_seats(&self, partition: &str, row: &Assigned) -> Result<bool> {
        Ok(row.moving_to.is_none() && self.seat_still_held(partition, row)?)
    }

    /// Whether `row`, read just before, has a move of `partition` from this
    /// writer's group and this database under way, not switched yet: the
    /// item is its source's, under its unchanged token, until its head is
    /// let go (M2 4.2 steps 1 and 2).
    pub(crate) fn moving_from_here(&self, partition: &str, row: &Assigned) -> Result<bool> {
        Ok(row.moving_to.is_some()
            && row.database == Some(self.database_number())
            && self.seat_still_held(partition, row)?)
    }

    /// Whether `row` names this writer's group, and this member still holds
    /// that group's seat at the token it took it under, read after the row.
    fn seat_still_held(&self, partition: &str, row: &Assigned) -> Result<bool> {
        if row.writer_group != self.groups.mine() {
            return Ok(false);
        }
        let Some(placing) = self.placing.get() else {
            return Ok(false);
        };
        let Some(held) = (placing.seated)() else {
            return Ok(false);
        };
        let seat = meridian_changes::seat::Seat {
            store: "bor".into(),
            writer_group: self.groups.mine(),
            writer_groups: self.groups.count(),
        };
        let mut client = (placing.open)().map_err(|failed| unlearnt(partition, silent(&failed)))?;
        let now = meridian_changes::seat::now(&mut client, &seat)
            .map_err(|failed| unlearnt(partition, silent_where_cancelled(failed)))?;
        Ok(now.holder.as_deref() == Some(held.holder.as_str())
            && (now.generation, now.epoch) == (held.seat.generation, held.seat.epoch))
    }

    /// `partition` moved into this writer's group, opened here by this
    /// writer under the record's token for it (M2 4.2 step 5, and Crashes
    /// after step 4: the target, or the target group's next writer,
    /// finishes step 5 from the record; DL 2026-12-20, ruling A). The mover
    /// never opens at another group's partition. The record names the
    /// target only after the mover's copy was compared with the source's
    /// close (steps 3-4), so the head is opened at the last entry this
    /// database holds, its own chain compared with that entry's digest, no
    /// other database asked: a silent one holds no open. A head open here
    /// already under the row's token is answered as it is. Anything else
    /// holds the item unserved, named. Answers the epoch.
    pub(crate) fn open_moved_in(&self, partition: &str, row: &Assigned) -> Result<u64> {
        let here = self.database_number();
        let mine = self.groups.mine();
        let tip = self.tip(partition)?.ok_or_else(|| {
            StoreError::Held(format!(
                "partition {partition} is moving between databases: ask again in a moment"
            ))
        })?;
        if !tip.let_go {
            // Opened already: the open below finds it so, never opened
            // twice.
            return self.open_under(partition, tip.head, mine, &tip.head_digest, Some(row.token));
        }
        let chained = tip.held >= tip.head
            && self.chain_of(partition, 0, &[], tip.held)?.ok().as_ref() == Some(&tip.held_digest);
        if !chained {
            let words = meridian_changes::not_served(
                partition,
                &format!(
                    "its head in book database {here}, where the record names it, is let go, and \
                     the entries held there do not chain to its last at sequence {}: unserved \
                     until it is reconciled",
                    tip.held
                ),
            );
            self.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        }
        self.groups.assign(partition, Some(mine));
        let epoch =
            self.open_under(partition, tip.held, mine, &tip.held_digest, Some(row.token))?;
        tracing::info!(
            partition,
            group = mine,
            database = here,
            closing = tip.held,
            epoch,
            "a partition moved into this writer group is opened by its writer from the record"
        );
        Ok(epoch)
    }

    /// `partition` opened by this writer from the record's row for it --
    /// the handed-on open (M2 4.2 step 5; DL 2026-12-20, ruling A) -- where
    /// the row is open naming this writer's group and this database, and
    /// this member still holds its group's seat: the item's token learnt,
    /// and its head opened ([`Self::open_moved_in`]). Its epoch; none where
    /// the record is not wired, or its row is not this writer's to open.
    pub fn open_from_record(&self, partition: &str) -> Result<Option<u64>> {
        let Some(row) = self.row_in_record(partition)? else {
            return Ok(None);
        };
        if !self.mine_to_learn(partition, &row)? {
            return Ok(None);
        }
        self.fence.learn(partition, row.token, row.database);
        self.groups.assign(partition, Some(row.writer_group));
        match self.open_moved_in(partition, &row) {
            // Refused at the head as fenced (M2 3.3, lower): a later take
            // of this writer's seat raised the head past the token just
            // learnt, between the seat's read and the open. The token
            // learnt is dropped, and this member steps down (4.1 step 4;
            // DL 2026-12-20, rows 5f's stopped questions, B).
            Err(StoreError::Fenced(fenced)) => {
                self.fence.unlearn_fenced(partition);
                Err(StoreError::Fenced(fenced))
            }
            opened => opened.map(Some),
        }
    }

    /// `partition`'s head in `other`, the move's other side, fenced before
    /// this store opens it, where the move is finished or undone under a
    /// generation above the one held there (DL 2026-12-19, M2 batch 1219b
    /// item 1; normal moves change nothing): a let-go head raised to
    /// `(generation, 0)`, its state unchanged, and the open goes on. An
    /// open head naming `named` -- opened from a change the record lost --
    /// is fenced the same way, and the item is named and opened nowhere;
    /// `other` silent, the open waits for it. Either way this store holds
    /// the item unserved, naming why, and the move stays as the record
    /// holds it.
    pub(crate) fn fence_other_side(
        &self,
        partition: &str,
        other: &PostgresStore,
        named: u32,
        generation: u32,
    ) -> Result<()> {
        let d = other.database_number();
        let why = match other.fence_head(partition, generation, named) {
            Ok(None) | Ok(Some(false)) => return Ok(()),
            Ok(Some(true)) => format!(
                "its head in book database {d} is open beside its move's, opened from a change \
                 the record lost: fenced there, and opened nowhere until it is reconciled"
            ),
            Err(failed) => format!(
                "book database {d} did not answer the fence of its head there, which its open \
                 waits for: {failed}"
            ),
        };
        let words = meridian_changes::not_served(partition, &why);
        self.hold_one(partition, words.clone());
        tracing::warn!(partition, database = d, %words, "a move's open waits on its other side");
        Err(StoreError::Unavailable(words))
    }
}

/// `partition`'s token not learnt, its row or its seat in the record not
/// read (`words`): refused to be asked again, naming the control database
/// and the partition (M2 6.1; section 5 rule 8).
fn unlearnt(partition: &str, words: String) -> StoreError {
    StoreError::Unavailable(format!(
        "partition {partition}'s token is not learnt: the control database's row of it cannot \
         be read ({words}): ask again"
    ))
}

/// `account_id` held for the book's own open of it, where the record
/// holds it (`held`) and that partition's database holds no row of it: a
/// move switched and not opened, a seed of a close not opened, or a row
/// whose change the record keeps none of (DL 2026-12-20, rows part 5 item
/// 4, Q1). Waited for within the hold, then refused to be asked again,
/// naming the account and the partition.
pub(super) fn unopened(account_id: &str, held: &meridian_changes::account::Recorded) -> StoreError {
    let cause = held.cause.as_deref().unwrap_or("no change row");
    StoreError::Held(format!(
        "account {account_id} is in partition {} by the record ({cause}) and not opened there \
         yet: ask again in a moment",
        held.partition
    ))
}
