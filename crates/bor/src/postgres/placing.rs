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

use meridian_changes::as_read::{
    by_type, in_time, opened as session_on, AsRead, Asks, Kept, OpenByType,
};
use meridian_changes::assignment::{Assigned, Seated};
use meridian_changes::generation::Unread;
use meridian_changes::reach::Reach;
use meridian_changes::seat::{silent, silent_where_cancelled};

use super::*;
use crate::partition_moves::OpenRecord;

mod adopted;
mod entries;
mod listed;
mod reach;

/// The space of the locks on a partition's copied accounts
/// ([`PostgresStore::lock_copies`]): this with the partition's hash in its
/// low half, apart from [`PARTITION_LOCKS`].
const COPY_LOCKS: i64 = 0x626f_6f6c_0000_0000_u64 as i64;

/// How long a let-go waits for a move's copy to end: past it, the next
/// sweep's.
pub(super) const LET_GO_WAITS: std::time::Duration = std::time::Duration::from_secs(1);

/// How long the record's write of a first placement is waited for (M2 6.1):
/// its answer lost, the same placement asked again answers the first's.
const PLACES_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

/// The key of the lock on `partition`'s copied accounts.
fn copy_lock_key(partition: &str) -> i64 {
    COPY_LOCKS | (partition_lock(partition) & 0xffff_ffff)
}

/// Whether `client`'s database holds the book's own entry of `account_id`
/// kept under `key`.
pub(super) fn entry_held(
    client: &mut impl GenericClient,
    account_id: &str,
    key: &str,
) -> Result<bool> {
    let held = client.query_opt(
        "SELECT 1 FROM book_entry WHERE account_id = $1 AND idempotency_key = $2
          AND sender IN ('book', '')",
        &[&account_id, &key],
    );
    Ok(held.map_err(unavailable)?.is_some())
}

/// How many of `opens`, each the book's own key of a move of `account`'s,
/// the database `written` holds. One not answering in time is refused.
pub(super) fn opened(written: &PostgresStore, account: &str, opens: &[String]) -> Result<usize> {
    let (of, asked) = (account.to_string(), opens.to_vec());
    let held: i64 = written.asked(account, move |tx| {
        tx.query_one(
            "SELECT count(DISTINCT idempotency_key) FROM book_entry
              WHERE account_id = $1 AND idempotency_key = ANY($2) AND sender IN ('book', '')",
            &[&of, &asked],
        )
        .map(|row| row.get(0))
    })?;
    Ok(held as usize)
}

/// The record's store name for the book's partitions.
const BOOK: &str = "bor";

/// A partition, its writer group, its database and its token by the record's
/// feed, and whether that token is another than at the last look.
type Owned = (
    String,
    u32,
    Option<u32>,
    meridian_changes::token::Token,
    bool,
);

/// The ownership record a writer places and looks up its accounts
/// through, and its own seat in it as held at each ask.
pub(super) struct Placing {
    open: Arc<OpenRecord>,
    seated: Arc<Seated>,
    /// The book's owner map, kept by the record's feed (M2 2.3,
    /// list-then-watch): none until its first list.
    feed: std::sync::Mutex<Option<meridian_changes::feed::Follower>>,
    /// The partitions this member does not reach.
    reach: Arc<Reach>,
    /// The asks of the record made for an account or a partition, none of
    /// them under a lock: counted apart from [`in_time`]'s, which many
    /// first reads at once would refuse the acts made under one.
    /// One given up on is ended, its session with it.
    asks: Asks,
}

impl Placing {
    /// What `ask` reads on a session of its own, waited for no longer than
    /// [`meridian_changes::as_read::ANSWERS_WITHIN`]: a record that takes
    /// the connection and never answers is silent then (M2 6.1; T12).
    fn asked<T: Send + 'static>(
        &self,
        ask: impl FnOnce(postgres::Client) -> std::result::Result<T, String> + Send + 'static,
    ) -> std::result::Result<T, String> {
        let open = Arc::clone(&self.open);
        self.asks
            .in_time(move || {
                let client = session_on(&*open)?;
                ask(client).map_err(silent_where_cancelled)
            })
            .unwrap_or_else(|why| Err(silent(&why)))
    }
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
            reach: Arc::new(Reach::new(BOOK)),
            asks: Asks::default(),
        });
    }

    /// The owners' read of the record ([`Self::owners_in_record`]) made on
    /// sessions `open` makes, in place of the placing's: the same sessions
    /// in a binary, one refused for a right its login lacks told by its
    /// type. Set once.
    pub fn names_through_record(&self, open: Arc<OpenByType>) {
        let _ = self.naming.set(open);
    }

    /// How many databases this store's member runs.
    fn databases_run(&self) -> u32 {
        self.databases.get().map_or(1, |linked| linked.len() as u32)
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
        let account = account_id.to_string();
        let (held, client) = placing
            .asked(move |mut client| {
                Ok((
                    meridian_changes::account::recorded(&mut client, &account)?,
                    Kept::new(client),
                ))
            })
            .map_err(placed_not)?;
        if let Some(held) = held {
            self.placed_in_reach(account_id, &held)?;
            if !held.placed_first() {
                return Err(unopened(account_id, &held));
            }
            return Ok(held.partition);
        }
        // Never begun here in a partition whose journal is elsewhere.
        self.reaches_partition(partition)?;
        meridian_changes::moves::points::reached("book.place.asked", account_id)
            .map_err(StoreError::Unavailable)?;
        let (account, partition) = (account_id.to_string(), partition.to_string());
        placing
            .asks
            .within(PLACES_WITHIN, move || {
                meridian_changes::account::place(&mut client.taken(), &account, &partition)
            })
            .unwrap_or_else(|why| Err(silent(&why)))
            .map_err(placed_not)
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
        if self.written_elsewhere(account_id, &held)? {
            return Ok(Some(Found::Elsewhere(named)));
        }
        Ok(Some(if held.placed_first() {
            Found::Nowhere(named)
        } else {
            Found::Opening(named)
        }))
    }

    /// [`Self::found`] for an act this member's view holds in another
    /// group's partition, read before its owner is named (M2 4.5, "which
    /// wins: the record's row"; 6.2; DL 2026-12-24, "an act that lands on a
    /// member of a silent database's group" and "PR 257's hand-on after
    /// its review"). The store asked is its own group's home, which may be
    /// silent while the account's is not.
    ///
    /// - A key that is no account's never moves: its owner is where it
    ///   starts, nothing read. A pause, on `~control`, never waits on a
    ///   database that is not its own.
    /// - One partition, one database, or no record wired:
    ///   [`Self::found`]. With one database there is no other to be
    ///   silent, and this database's row is read first as it always was.
    /// - Several databases: the record is asked first. Naming another
    ///   group's partition, that group answers for it and no database is
    ///   asked -- one read of this database fewer than [`Self::found`]
    ///   makes.
    /// - Naming a partition of this group's in another of its databases:
    ///   acted on there, this one asked nothing. Its own row says nothing
    ///   of an account written elsewhere: silent, it refused an act on a
    ///   healthy database for its outage; stale, left by a let-go that
    ///   failed, it held the act for as long as it stayed.
    /// - Naming a partition written here, or holding no row: this
    ///   database's own row, read as another database's is
    ///   ([`Self::account_row_asked`]); unread, the act is refused, to be
    ///   asked again. The record naming this group's partition and the row
    ///   another group's, the account is between its close and its switch
    ///   in the record, this group's to make (M2 4.2): held for it,
    ///   whatever database the row's partition is written in, never sent
    ///   on to the group it goes to. Otherwise the row decides as in
    ///   [`Self::found`]. A record holding no row is never taken for an
    ///   account placed nowhere while that row is unread: the seed reads
    ///   the journals, so an account placed before it and never written
    ///   has a row here and none in the record.
    /// - The record not answering (M2 6.1): this database's own row
    ///   settles it where it holds one, as before the record was asked
    ///   first -- a row naming a partition written here is answered with
    ///   no record read. No row, or the row unread, is refused naming the
    ///   control database: never "not placed".
    ///
    /// The bound on the own row's read is [`Self::asked`]'s: on the
    /// checkout's wait and on the statement, not on the pool's check of an
    /// idle session, which a database that went silent holds until the
    /// network ends it (`tcp_user_timeout`).
    pub(super) fn found_by_record_first(&self, account_id: &str) -> Result<Found> {
        if !crate::store::is_account(account_id) {
            return Ok(Found::Here(first_partition_of(account_id).to_string()));
        }
        if self.partitions < 2 || self.other_databases().is_empty() {
            return self.found(account_id);
        }
        match self.recorded_now(account_id) {
            Ok(None) => self.found(account_id),
            // INTERIM(v32): the record names a partition the book has closed and moved on from, the account opened elsewhere since -- after a rollback to a release from before the record, a move there and an upgrade again -- so once the member of the account's group has forgotten it, its acts are refused naming the closed partition's group, which holds them, until then; ended by the seed run again, which follows the journals (the second review of PR 257's hand-on, finding 1)
            // INTERIM(v32): the record names a partition the book has closed and moved on from where the control database lost the move's switch, by a failover or by a restore to before it: the account's acts are refused as after a rollback, until then; ended by the reconcile of the record with the books at its new generation (the second review of PR 257's hand-on, finding 1)
            Ok(Some(Some(held))) if !self.groups.owns(&held.partition) => {
                Ok(Found::Elsewhere(held.partition))
            }
            Ok(Some(Some(held))) if self.written_elsewhere(account_id, &held)? => {
                Ok(Found::Elsewhere(held.partition))
            }
            Ok(Some(held)) => match self.account_row_asked(account_id)? {
                Some(here) if held.is_some() && !self.groups.owns(&here) => {
                    Ok(Found::Switching(here))
                }
                here => self.found_beside(account_id, here),
            },
            Err(silent) => match self.account_row_asked(account_id) {
                Ok(Some(here)) => self.found_beside(account_id, Some(here)),
                _ => Err(silent),
            },
        }
    }

    /// Whether the record's row `held` of `account_id`, in a partition of
    /// this group's, places it in another of the book's databases.
    fn written_elsewhere(
        &self,
        account_id: &str,
        held: &meridian_changes::account::Recorded,
    ) -> Result<bool> {
        self.placed_in_reach(account_id, held)?;
        Ok(self.database_of_partition(&held.partition, held.database) != self.database_number())
    }

    /// Whether `account_id` needs placing by this database's own row of
    /// it, read as another database's is ([`Self::account_row_asked`]):
    /// none, it does. Unread, it is refused, to be asked again, never
    /// placed first (M2 section 5 rule 8). [`Store::placement_needed`]
    /// asks it of the database the record's first placement names, and of
    /// its own for an account the record holds no row of: one placed
    /// before the record's seed and never written has a row here and none
    /// in the record (DL 2026-12-24, as [`Self::found_by_record_first`]). With
    /// one database there is no other to be silent, and the read waits for
    /// the pool as every read of it does: a busy pool is no refusal.
    pub(crate) fn placement_needed_by_row(&self, account_id: &str) -> Result<bool> {
        if self.partitions < 2 || self.placement_cached(account_id).is_some() {
            return Ok(false);
        }
        match self.own_row(account_id)? {
            Some(partition) => {
                self.place(account_id, &partition);
                Ok(false)
            }
            None => Ok(true),
        }
    }

    /// The database `partition` is written in: the one the record's item
    /// row names (`named`, M2 2.3), else the one this member took it in
    /// with its seat, where its group owns it still by the view: once moved
    /// to another group, where this member took it says nothing (review
    /// rows PR 1, R5 F4). Else the one the record's feed last named for it,
    /// and its owner's home where the record names none. No database is
    /// asked.
    pub(crate) fn database_of_partition(&self, partition: &str, named: Option<u32>) -> u32 {
        let count = self.databases_run();
        named
            .filter(|d| *d < count)
            .or_else(|| {
                self.placed_in(partition)
                    .filter(|d| *d < count && self.groups.owns(partition))
            })
            .or_else(|| self.groups.database(partition).filter(|d| *d < count))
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
    /// before an open: a row in `to` is the switch made (by the
    /// source's writer, or before an answer was lost), and the open goes
    /// ahead with nothing more written; a row in `from` is switched here
    /// where this member writes `from`, and refused as not the owner's
    /// otherwise, naming the group that does -- never switched at another
    /// group's seat; a row in neither, or none, is refused, named, and nothing
    /// opened: it is left for a person. A record that does not answer
    /// refuses, naming the control database, and the move's open is not
    /// made by it.
    /// Whether this call made the switch.
    ///
    /// `read` is the account's newest change as the move read it before the
    /// account's journal ([`Self::last_change_in_record`]): refused, to be
    /// asked again, where the account was changed since.
    pub(crate) fn switched_in_record(
        &self,
        account_id: &str,
        from: &str,
        to: &str,
        read: Option<i64>,
    ) -> Result<bool> {
        let Some(placing) = self.placing.get() else {
            return Ok(false);
        };
        let not_switched = |words: String| {
            StoreError::Unavailable(format!(
                "account {account_id}'s move from {from} to {to} is not switched in the record: \
                 {words}: ask again"
            ))
        };
        match self.recorded(account_id)? {
            Some(Some(held)) if held == to => return Ok(false),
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
        let moved = meridian_changes::account::move_to(
            &placing.asks,
            &placing.open,
            account_id,
            from,
            to,
            &holder,
            read,
        );
        match moved {
            Ok(_) => Ok(true),
            Err(meridian_changes::assignment::NotSet::Refused(words)) => {
                match self.recorded(account_id)? {
                    Some(Some(held)) if held == to => Ok(false),
                    _ => Err(not_switched(words)),
                }
            }
            // It may have landed: asked again, the row read first says.
            Err(meridian_changes::assignment::NotSet::Failed(words)) => {
                Err(StoreError::Unavailable(format!(
                    "account {account_id}'s move from {from} to {to} is not known to be switched \
                     in the record: {words}: ask again"
                )))
            }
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
    /// from before it left is let go within the copy, its entries kept: the
    /// copy adds rows by their own keys, and would leave what was projected
    /// here then in place of what its own database projected since.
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
        // Another group's member brings it where that group writes it: a
        // copy here would be given beside its source's until the open.
        if toward.as_ref().is_some_and(|to| !self.groups.owns(to)) {
            return Ok(());
        }
        let closed = |row: Option<String>| toward.is_some() && row == toward;
        if std::ptr::eq(self, source) || !closed(source.account_row(account_id)?) {
            if closed(self.account_row(account_id)?) {
                return Ok(());
            }
            // INTERIM(v33): an account closed whose open finds no row of it to copy, in the database the partition it left is in, is not opened: every retry is refused here and it stays closed, opened nowhere, its entries kept in the database it left; it takes its open lost once that database has let go of it, by a failover that lost a commit its standby never had or by one database restored alone (a_settled_open_its_targets_failover_lost_is_made_again_once, ignored); ended by the admin's act for a close no database holds
            return Err(StoreError::Unavailable(format!(
                "account {account_id} is not opened: the database {from} is in now holds no row \
                 of it as it closed there: ask again"
            )));
        }
        meridian_changes::moves::points::reached("book.account.copying", account_id)
            .map_err(StoreError::Unavailable)?;
        let added =
            self.copy_account_for(source, account_id, toward.as_deref().map(|to| (key, to)))?;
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
    pub(super) fn opens_toward(entry: &crate::journal::Entry, partition: &str) -> Option<String> {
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
    /// holding its group's partition locks. Had, `tx` runs under the
    /// session's own `statement_timeout` again: `bound` is the lock's alone.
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
            Ok(_) => tx
                .batch_execute("SET LOCAL statement_timeout TO DEFAULT")
                .map(|()| true)
                .map_err(unavailable),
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

    /// Whether `account`, its row in `tx`'s database locked, closed here
    /// toward `partition` by a move whose open is not in `written`, the
    /// database that holds `partition`'s entries whole. That one not
    /// answering in time is refused, never taken for one that opened it.
    pub(super) fn waits_for_its_open(
        tx: &mut Transaction<'_>,
        account: &str,
        partition: &str,
        written: &PostgresStore,
    ) -> Result<bool> {
        let moves = tx
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry WHERE kind = $2 AND account_id = $1"
                ),
                &[&account, &crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?;
        let mut opens = Vec::new();
        for row in &moves {
            opens.extend(Self::opens_toward(&entry_of(row)?, partition));
        }
        if opens.is_empty() {
            return Ok(false);
        }
        Ok(opened(written, account, &opens)? < opens.len())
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
    pub(super) fn unplace_left(&self, partition: &str, gone: &[String]) {
        if gone.is_empty() {
            return;
        }
        for account in gone {
            self.unplace(account);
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
            StoreError::RecordUnread(format!(
                "account {account_id}'s partition cannot be read: {words}: ask again"
            ))
        };
        let account = account_id.to_string();
        placing
            .asked(move |mut client| meridian_changes::account::recorded(&mut client, &account))
            .map(Some)
            .map_err(unread)
    }

    /// The sequence of `account_id`'s newest change in the record; none
    /// where it keeps none, and where no record is wired. One that does not
    /// answer refuses, to be asked again.
    pub(crate) fn last_change_in_record(&self, account_id: &str) -> Result<Option<i64>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let account = account_id.to_string();
        placing
            .asked(move |mut client| meridian_changes::account::last_change(&mut client, &account))
            .map_err(|words| {
                StoreError::Unavailable(format!(
                    "account {account_id}'s newest change in the record cannot be read: {words}: \
                     ask again"
                ))
            })
    }

    /// `account_id`'s row in this database's book, in `partition` (`key`
    /// its placement key): fixed at its creation, so an account placed
    /// already keeps its own. Answers its partition. Under the partition's
    /// head here: one let go is written elsewhere, whatever this member's
    /// map says, and its hold is asked past any look the connection made.
    /// A row made of an account that has moved is undone and refused, to be
    /// asked again: its placement was read before the move.
    pub(crate) fn place_first_at(
        &self,
        account_id: &str,
        key: &str,
        partition: &str,
    ) -> Result<String> {
        meridian_changes::moves::points::reached("book.place.recorded", account_id)
            .map_err(StoreError::Unavailable)?;
        let mut conn = self.conn()?;
        let placed = transaction::write(&mut conn, unavailable, |tx| {
            let held = heads::lock_head(tx, partition)?;
            self.serves(partition).map_err(StoreError::Unavailable)?;
            if held.is_some_and(|held| held.let_go) {
                return Err(StoreError::NotPlaced(format!(
                    "account {account_id} cannot be placed now: {partition} is let go in {}, and \
                     where it is written is not read here yet; ask again",
                    self.named_here()
                )));
            }
            let made = tx
                .execute(
                    "INSERT INTO book_account (account_id, partition, placement_key)
                 VALUES ($1, $2, $3) ON CONFLICT (account_id) DO NOTHING",
                    &[&account_id, &partition, &key],
                )
                .map_err(unavailable)?;
            // Asked after the insert, which waits for a settle letting go of
            // the row: the entries committed with it are seen here.
            if made > 0 && Self::ever_moved(tx, account_id)? {
                return Err(StoreError::NotPlaced(format!(
                    "account {account_id} cannot be placed first in {partition}: it has moved \
                     since its placement was read; ask again"
                )));
            }
            let row = tx
                .query_one(
                    "SELECT partition FROM book_account WHERE account_id = $1",
                    &[&account_id],
                )
                .map_err(unavailable)?;
            Ok(row.get::<_, String>(0))
        })?;
        self.place(account_id, &placed);
        Ok(placed)
    }

    /// Whether `tx`'s database holds an entry of a move of `account`: one
    /// that ever moved is never placed first.
    fn ever_moved(tx: &mut Transaction<'_>, account: &str) -> Result<bool> {
        tx.query_one(
            "SELECT EXISTS (SELECT FROM book_entry WHERE account_id = $1 AND kind = $2)",
            &[&account, &crate::journal::ACCOUNT_MOVED],
        )
        .map(|row| row.get(0))
        .map_err(unavailable)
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
            StoreError::RecordUnread(format!(
                "partition {partition}'s {what} cannot be read: {words}: ask again"
            ))
        };
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: partition.into(),
        };
        placing
            .asked(move |mut client| meridian_changes::assignment::now(&mut client, &item))
            .map(Some)
            .map_err(unread)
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

    /// Each of the book's partitions with its writer group, its database and its token as
    /// the record's feed holds them (M2 2.3, "the feed": list-then-watch), read where
    /// the record is wired: listed at the first ask, then the changes
    /// after the watermark followed, the items listed again only where
    /// one touches the book; and whether its token is another than at the
    /// last ask, or this is the first: moved away and back between two
    /// asks, its group reads the same and what a writer holds of it is from
    /// before (M2 section 5, rule 5). None where no record is wired, for the
    /// heads to name them as before. A record that does not answer refuses,
    /// naming the control database, and the map stays as it was; a session
    /// refused for a right its login lacks (SQLSTATE 42501, by its type
    /// where [`Self::names_through_record`] is wired) refuses in the
    /// server's words, naming the right, never as that silence (the
    /// take-over's rule B as re-ruled, condition 2; CTO 2026-12-24).
    pub(crate) fn owners_in_record(&self) -> Result<Option<Vec<Owned>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "the book's writer groups cannot be read from the record: {words}: ask again"
            ))
        };
        // By the naming's own opener where one is set: a session refused for
        // a right its login lacks is told by its type.
        let open = match self.naming.get() {
            Some(open) => Arc::clone(open),
            None => by_type(&placing.open),
        };
        // The feed is not held while the record is asked, and is followed to
        // its end within the bound a listing has.
        let held = || placing.feed.lock().expect("the feed poisoned");
        let followed = held().clone();
        let now = placing
            .asks
            .list_in_time_by_type(&open, move |client| {
                meridian_changes::feed::Follower::now(followed, client, BOOK)
            })
            .map_err(|failed| match failed {
                Unread::NoRight(words) => unread(format!(
                    "this login lacks a right the read needs, which its grant gives: {words}"
                )),
                Unread::Failed(words) => unread(words),
            })?;
        let mut feed = held();
        let before: std::collections::BTreeMap<String, _> = feed
            .iter()
            .flat_map(|follower| follower.items())
            .map(|held| (held.item.clone(), held.assigned.token))
            .collect();
        now.kept(&mut feed);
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
                        held.assigned.database,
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
        let open = Arc::clone(&placing.open);
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: partition.into(),
        };
        in_time(move || {
            let mut client = session_on(&*open)?;
            meridian_changes::assignment::now(&mut client, &item)
        })
        .map_err(|failed| token_not_read(partition, failed))
    }

    /// Each open head here naming this writer's group that the take `by`
    /// did not answer and the record places in another group or database: a
    /// failover lost the let-go of a move that took it there. Read in the
    /// record, before a raise's transaction, so the raise leaves it alone
    /// (M2 2.2; 4.6). One the record holds no row of is raised with the
    /// rest. Where the record does not answer, refused: nothing is raised.
    /// And the rows of those whose writer group is past the count, which no
    /// take answers and this group raises.
    pub(super) fn placed_away(
        &self,
        client: &mut impl GenericClient,
        by: &meridian_changes::TookOver,
    ) -> Result<Unanswered> {
        let mut found = Unanswered::default();
        if !self.looks_up_in_record() || by.token.is_none() {
            return Ok(found);
        }
        for head in client
            .query(
                "SELECT partition, writer_group FROM book_partition_head
                  WHERE state = 'open' ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .filter(|head| owned_in_row(self.groups, head))
        {
            let partition: String = head.get(0);
            if partition == CONTROL_PARTITION || by.answers(&partition) {
                continue;
            }
            let (mine, count) = (self.groups.mine(), self.groups.count());
            let row = self.row_in_record(&partition);
            let Some(row) = row.map_err(StoreError::at_a_raise)? else {
                continue;
            };
            if row.placed_away(mine, count, self.database_number()) {
                tracing::warn!(
                    partition,
                    group = row.writer_group,
                    database = row.database,
                    "a head open here under this writer group is placed elsewhere by the record: \
                     not raised"
                );
                found.away.insert(partition);
            } else if row.writer_group >= count {
                found.past.push(meridian_changes::assignment::ItemToken {
                    item: partition,
                    assigned: row,
                });
            }
        }
        Ok(found)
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
        Ok(row.database == Some(self.database_number()) && self.open_at_my_seat(partition, row)?)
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
        if !row.database.is_some_and(elsewhere) || !self.open_at_my_seat(partition, row)? {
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
    /// names. Refused, to be asked again, where the seat is this same
    /// member's at another token than the one it holds: its own later take,
    /// made for another of its databases, deposes nobody (M2 4.1 step 4).
    /// Never compared, and the look comes forward and takes the seat again
    /// (4.6).
    fn open_at_my_seat(&self, partition: &str, row: &Assigned) -> Result<bool> {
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

    /// Whether this member says which seat it holds.
    pub(super) fn knows_its_seat(&self) -> bool {
        let placing = self.placing.get();
        placing.is_some_and(|placing| (placing.seated)().is_some())
    }

    /// Whether `row` names this writer's group, and this member still holds
    /// that group's seat at the token it took it under, read after the row.
    /// One that reads the seat is another member's steps down, as one
    /// refused at the head does (M2 3.4).
    pub(super) fn seat_still_held(&self, partition: &str, row: &Assigned) -> Result<bool> {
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
        let (open, asked) = (Arc::clone(&placing.open), seat.clone());
        let now = in_time(move || {
            let mut client = session_on(&*open)?;
            meridian_changes::seat::now(&mut client, &asked).map_err(silent_where_cancelled)
        })
        .map_err(|failed| token_not_read(partition, failed))?;
        if now.holder.as_deref() != Some(held.holder.as_str()) {
            return Ok(meridian_changes::owning::still_seated(&held, &now));
        }
        if (now.generation, now.epoch) != (held.seat.generation, held.seat.epoch) {
            self.fence.seat_found_at(meridian_changes::token::Token {
                generation: now.generation,
                epoch: now.epoch,
            });
            self.watch.unsettled();
            return Err(StoreError::RecordUnread(
                meridian_changes::seat::held_since(partition, &seat, &now),
            ));
        }
        Ok(true)
    }

    /// `partition` moved into this writer's group, opened here by this
    /// writer under the record's token for it (M2 4.2 step 5, and Crashes
    /// after step 4: the target, or the target group's next writer,
    /// finishes step 5 from the record; DL 2026-12-20, ruling A). The mover
    /// never opens at another group's partition. The record names the
    /// target only after the mover's copy was compared with the source's
    /// close (steps 3-4), and says the sequence it closed at: the head is
    /// opened there, and only where it is let go here exactly there and
    /// marked whole, as the copy's last commit left it, its digest its last
    /// entry's, no other database asked: a silent one holds no open. Its
    /// chain is not taken again: where the move copied, the mover compared
    /// it under the hold.
    /// Any other head let go -- its row keeping no close, or let go past it
    /// -- is refused, to be asked again, and nothing is written: whether it
    /// is a move undone (4.2, Abort) or one the record lost is the mover's
    /// to find, which reads the other databases.
    /// It is opened only where its own digest is its last entry's
    /// ([`Self::open_under`]): the partition back at a close it left this
    /// database at, its copy lost, stands let go there with its entries and
    /// none of its accounts. A head open here already under the row's token is answered as it is.
    /// Anything else holds the item unserved, named. Answers the epoch.
    /// `read` is that row and the seat it is opened by, asked again at the head.
    pub(crate) fn open_moved_in(
        &self,
        partition: &str,
        row: &Assigned,
        read: Option<&AsRead>,
    ) -> Result<u64> {
        let here = self.database_number();
        let mine = self.groups.mine();
        let found = self.tip(partition)?;
        let tip = match (found.clone(), row.closed_sequence) {
            (Some(tip), _) => tip,
            // The head the copy made here, lost with the rest of it.
            (None, Some(_)) => Tip::default(),
            (None, None) => {
                return Err(StoreError::Held(format!(
                    "partition {partition} is moving between databases: ask again in a moment"
                )))
            }
        };
        if row.short_of_close(partition, "", tip.head).is_none()
            && !whole::known_whole(row.closed_sequence, tip.head, tip.whole)
        {
            let words = whole::not_whole_words(partition, &self.named_here());
            return Err(self.hold_as_found(partition, read, found.as_ref(), words));
        }
        if !tip.let_go && row.short_of_close(partition, "", tip.head).is_none() {
            // Opened already: the open below finds it so, never opened
            // twice. Or its let-go alone lost, its head open under an older
            // token: opened only exactly at the close.
            let closing = row.closed_sequence.unwrap_or(tip.head);
            return self.open_under(
                partition,
                closing,
                mine,
                &tip.head_digest,
                Some(row.token),
                read,
            );
        }
        let closing = match row.closed_sequence {
            Some(closed) if tip.head <= closed => closed,
            closed => return Err(self.left_to_the_mover(partition, tip.head, closed)),
        };
        // By the head, the copy's last commit here: the entries alone may be
        // whole, and the accounts copied after them lost.
        let holds = match tip.head == closing {
            true => tip.held,
            false => tip.held.min(tip.head),
        };
        if holds != closing {
            let words = meridian_changes::assignment::not_the_close(
                partition,
                &self.named_here(),
                closing,
                holds,
            );
            return Err(self.hold_as_found(partition, read, found.as_ref(), words));
        }
        // No chain is taken here. Where the move copied, the mover took the
        // target's again to this close under the source's hold and compared
        // it with the source's digest before the commit that set the mark,
        // and what a failover loses of that copy is its end, never its
        // middle. Taken from 0 it grew with the partition inside its first
        // write's hold (section 6.8; PR CI 52089942902). A move between two
        // groups in one database copies nothing and compares only the last
        // entry's digest: no chain is taken on that path, at the switch or
        // here. Given up here: an entry altered or missing in the middle
        // after that commit. The scrub names it, within `scrub.intervalDays`;
        // it records a finding and holds nothing. An altered one is found
        // sooner, when its account is replayed; a missing one is not found
        // by the replay. As in a partition that never moved. That the
        // head's digest is its last entry's is asked under the head's lock
        // ([`Self::open_under`]).
        let epoch = self.open_under(
            partition,
            tip.held,
            mine,
            &tip.held_digest,
            Some(row.token),
            read,
        )?;
        self.groups.assign(partition, Some(mine));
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

    /// Why `partition`, let go here at `sequence`, is not its writer's to
    /// open: it is not the copy of the last move, which `closed` there.
    fn left_to_the_mover(&self, partition: &str, sequence: u64, closed: Option<u64>) -> StoreError {
        let close = closed.map_or_else(
            || "the record keeps no close of a move of it".to_string(),
            |closed| format!("its last move closed at {closed}"),
        );
        StoreError::Unavailable(meridian_changes::not_served(
            partition,
            &format!(
                "its head in {} is let go at sequence {sequence}, and {close}: opened by its \
                 mover's next sweep, once the other databases are read; ask again",
                self.named_here()
            ),
        ))
    }

    /// This database, as this store's messages name it.
    pub(crate) fn named_here(&self) -> String {
        format!("book database {}", self.database_number())
    }

    /// What this writer's open of `partition` goes by: `row`, as read, and
    /// its own seat as it holds it now. None where no record is wired.
    pub(super) fn writers_reading(
        &self,
        partition: &str,
        row: &Assigned,
    ) -> Result<Option<AsRead>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let actor = (placing.seated)().ok_or_else(|| {
            token_not_read(partition, "this member holds no seat of its group".into())
        })?;
        Ok(Some(AsRead::new(
            Arc::clone(&placing.open),
            meridian_changes::assignment::Item {
                store: "bor".into(),
                item: partition.into(),
            },
            row.clone(),
            meridian_changes::seat::Seat {
                store: "bor".into(),
                writer_group: self.groups.mine(),
                writer_groups: self.groups.count(),
            },
            actor,
        )))
    }

    /// `partition` opened by this writer from the record's row for it --
    /// the follower's open (M2 4.2 step 5; DL 2026-12-20, ruling A) -- where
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
        let read = self.writers_reading(partition, &row)?;
        match self.open_moved_in(partition, &row, read.as_ref()) {
            // Refused at the head as fenced (M2 3.3, lower): a later take
            // of this writer's seat raised the head past the token just
            // learnt, between the seat's read and the open. The token
            // learnt is dropped, and this member steps down (4.1 step 4;
            // DL 2026-12-20, rows 5f's stopped questions, B).
            Err(StoreError::Fenced(fenced)) => {
                self.fence.unlearn_fenced(partition);
                Err(StoreError::Fenced(fenced))
            }
            Err(failed) => Err(failed),
            // Learnt from what the open answered, never before it.
            Ok(epoch) => {
                self.fence.learn(partition, row.token, row.database);
                self.groups.assign(partition, Some(row.writer_group));
                Ok(Some(epoch))
            }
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
        read: Option<&AsRead>,
    ) -> Result<()> {
        let d = other.database_number();
        let why = match other.fence_head(partition, generation, named, read) {
            Ok(None) | Ok(Some(false)) => return Ok(()),
            Ok(Some(true)) => format!(
                "its head in book database {d} is open beside its move's, opened from a change \
                 the record lost: fenced there, and opened nowhere until it is reconciled"
            ),
            // Refused by the record, not by the other side: held as the move
            // holds it, which ends where another mover opened it first.
            Err(failed) if read.is_some_and(|read| read.still().is_err()) => return Err(failed),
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

/// What a head let go here holds in its digest's place once this database
/// has let the partition's accounts go ([`PostgresStore::forget_partition`];
/// M2 4.2 step 5): neither copied from nor opened. Never an entry's digest,
/// nor an empty chain's: a partition closed at 0 can place accounts.
pub(crate) const ACCOUNTS_LET_GO: &[u8] = b"accounts let go";

/// The words `partition` is held unserved with where its head in `place`
/// is at the sequence it is opened at, `sequence`, and the head's digest,
/// `digest`, is not its last entry's.
pub(super) fn not_its_last_entrys(
    partition: &str,
    place: &str,
    sequence: u64,
    digest: &[u8],
) -> String {
    let why = if digest == ACCOUNTS_LET_GO {
        "its accounts were let go there once it was open in another"
    } else {
        "its digest there is not its last entry's"
    };
    meridian_changes::not_served(
        partition,
        &format!(
            "its head in {place} is at sequence {sequence}, and {why}: unserved until it is copied \
             again"
        ),
    )
}

/// `partition`'s token not learnt, its row or its seat in the record not
/// read (`words`): refused to be asked again, naming the control database
/// and the partition (M2 6.1; section 5 rule 8).
fn token_not_read(partition: &str, words: String) -> StoreError {
    StoreError::RecordUnread(format!(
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

/// What the record says of the open heads this writer's group owns in a
/// database and its take did not answer
/// ([`PostgresStore::placed_away`]).
#[derive(Default)]
pub(super) struct Unanswered {
    /// Placed in another group or database: not raised.
    pub(super) away: std::collections::BTreeSet<String>,
    /// Each whose row names a writer group past the count, with that row.
    past: Vec<meridian_changes::assignment::ItemToken>,
}

impl Unanswered {
    /// `by` with these rows among its items: what each last closed at, as
    /// the take's own items say it. Never what a head is raised to.
    pub(super) fn with(&self, by: &meridian_changes::TookOver) -> meridian_changes::TookOver {
        let mut read = by.clone();
        read.items.extend(self.past.iter().cloned());
        read
    }
}
