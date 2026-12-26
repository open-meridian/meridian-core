//! The one way an act on the ownership record's word reaches a head (M2
//! 4.2, 3.3): the head's lock, then the record's row and the actor's seat
//! as they are then, then the act. Nothing is done where either changed
//! since the act was decided, or the record does not answer in time. The
//! order in this database is the group's row, the head, the record.

use meridian_changes::as_read::AsRead;
use meridian_changes::assignment::Assigned;
use meridian_changes::back_open::{Held as HeldIn, State, Stray};
use meridian_changes::token::Token;

use super::*;

/// A head as an act holds it, under its lock.
pub(super) struct Held {
    pub let_go: bool,
    pub sequence: u64,
    pub digest: Vec<u8>,
    pub token: Token,
    pub writer_group: Option<u32>,
    /// It says this database holds the partition whole ([`whole`]).
    pub whole: bool,
}

impl Tip {
    /// This head of `place`'s, held at `token`, as the one rule reads it. It
    /// says it is whole by its mark and its own rows, its accounts not let
    /// go since.
    pub(crate) fn held_in(&self, place: &str, token: Token) -> HeldIn {
        let whole = self.whole && self.head_digest == self.held_digest;
        HeldIn {
            place: place.to_string(),
            state: match self.let_go {
                true => State::LetGo { whole },
                false => State::Open,
            },
            head: self.head,
            rows: self.held,
            token,
        }
    }
}

impl PostgresStore {
    /// `partition`'s head here locked in `tx`, none where it holds none,
    /// and what the act goes by asked of the record again under that lock.
    /// `read` is none only where no record is wired. `tx` stands idle no
    /// longer than [`OPEN_BOUND`] from here on. An open at `under` meeting a
    /// head held above it is fenced, whatever the record says or whether it
    /// answers: its writer steps down (M2 3.3, lower; 4.1 step 4). `act`
    /// names the act, for a test to stop it before the lock and change what
    /// the record says: no release build has the stop.
    pub(super) fn lock_as_read(
        &self,
        act: &'static str,
        tx: &mut Transaction<'_>,
        partition: &str,
        read: Option<&AsRead>,
        under: Option<Token>,
    ) -> Result<Option<Held>> {
        if cfg!(debug_assertions) {
            meridian_changes::moves::points::reached(act, partition)
                .map_err(StoreError::Unavailable)?;
        }
        let held = lock_head(tx, partition)?;
        if let (Some(held), Some(mine)) = (&held, under) {
            if held.token > mine {
                let head = held.token;
                return Err(meridian_changes::Fenced { mine, head }.into());
            }
        }
        if let Some(read) = read {
            read.still().map_err(|changed| {
                StoreError::Unavailable(format!(
                    "{partition}'s head in {} is left as it is: {changed}",
                    self.named_here()
                ))
            })?;
            // INTERIM(v32): a partition's head is held locked for both waits of an act that asks the record and then the book's other databases, 750 ms each and so about 1.5 s in all, and its writes wait that long behind it; ended by both waits going by one deadline, as the lake's do
            // Each wait under this lock is counted from here on by itself:
            // the record's and another database's end in time one by one,
            // and together would pass what this transaction may stand idle.
            tx.batch_execute("").map_err(unavailable)?;
        }
        Ok(held)
    }

    /// What `decide` makes of `partition`'s head here, none where it has
    /// none, under that head's lock and once the record is asked again: what
    /// it reads of another database is read after both (M2 4.2). `then`
    /// follows while the lock is still held, and nothing is written.
    pub(crate) fn under_its_lock<T>(
        &self,
        act: &'static str,
        partition: &str,
        read: &AsRead,
        decide: impl FnOnce(Option<Tip>) -> Result<T>,
        then: impl FnOnce(&T),
    ) -> Result<T> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            self.lock_as_read(act, tx, partition, Some(read), None)?;
            let decided = decide(tip_of(&mut **tx, partition)?)?;
            // Read for longer than the lock is held, it is not held now.
            tx.batch_execute("").map_err(unavailable)?;
            then(&decided);
            tx.undo();
            Ok(decided)
        })
    }

    /// `partition` held unserved here with `words`, decided on its head as
    /// `found`, none where it had none: under that head's lock and on the
    /// record's word, and only while the head is still so. An open by
    /// another since is not held; one after waits for the lock, and ends the
    /// hold. Answers the refusal, whose words say which.
    pub(crate) fn hold_as_found(
        &self,
        partition: &str,
        read: Option<&AsRead>,
        found: Option<&Tip>,
        words: String,
    ) -> StoreError {
        let run = || -> Result<()> {
            meridian_changes::moves::points::reached("book.hold.found", partition)
                .map_err(StoreError::Unavailable)?;
            let mut conn = self.conn()?;
            transaction::write(&mut conn, unavailable, |tx| {
                let held = self.lock_as_read("book.look.hold", tx, partition, read, None)?;
                let same = match (&held, found) {
                    (None, None) => true,
                    (Some(held), Some(tip)) => {
                        (held.let_go, held.sequence, held.token.epoch, held.whole)
                            == (tip.let_go, tip.head, tip.epoch, tip.whole)
                            && held.digest == tip.head_digest
                    }
                    _ => false,
                };
                if !same {
                    return Err(StoreError::Unavailable(format!(
                        "{partition}'s head in {} changed since it was read: ask again",
                        self.named_here()
                    )));
                }
                self.hold_one(partition, words.clone());
                tx.undo();
                Ok(())
            })
        };
        match run() {
            Ok(()) => StoreError::Unavailable(words),
            Err(failed) => failed,
        }
    }

    /// Each item of the take `by` whose open head here is behind the
    /// sequence its last move closed at, or not known to hold what that move
    /// copied, or gone, which this writer's raise passed by: held unserved
    /// and named (M2 4.2 step 5). Looked for first, then each held under its
    /// head's lock as it is then. By what the take answered: the record is
    /// not asked again, so a silent one leaves none served short.
    pub(super) fn hold_short(
        &self,
        client: &mut postgres::Client,
        by: &meridian_changes::TookOver,
    ) -> Result<()> {
        let (here, place) = (self.database_number(), self.named_here());
        let moved: Vec<&str> = by
            .items
            .iter()
            .filter(|held| held.assigned.closed_sequence.is_some())
            .map(|held| held.item.as_str())
            .filter(|item| !by.lives_elsewhere(item, here))
            .collect();
        if moved.is_empty() {
            return Ok(());
        }
        let short = |partition: &str, head: Option<(bool, u64, bool)>| {
            let (let_go, holds, marked) = head.unwrap_or_default();
            if let_go {
                return None;
            }
            by.short_of_close(partition, &place, holds).or_else(|| {
                (!whole::known_whole(by.closed_at(partition), holds, marked))
                    .then(|| whole::not_whole_words(partition, &place))
            })
        };
        let heads: std::collections::BTreeMap<String, (bool, u64, bool)> = client
            .query(
                "SELECT partition, state = 'let-go', sequence, copy_whole
                   FROM book_partition_head WHERE partition = ANY($1)",
                &[&moved],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let sequence = row.get::<_, i64>(2).max(0) as u64;
                (row.get(0), (row.get(1), sequence, row.get(3)))
            })
            .collect();
        for partition in moved {
            if short(partition, heads.get(partition).copied()).is_none() {
                continue;
            }
            meridian_changes::moves::points::reached("book.hold.found", partition)
                .map_err(StoreError::Unavailable)?;
            transaction::write(client, unavailable, |tx| {
                let held = lock_head(tx, partition)?;
                let head = held.map(|held| (held.let_go, held.sequence, held.whole));
                if let Some(words) = short(partition, head) {
                    tracing::warn!(partition, %words, "a partition is behind its last move's close");
                    self.hold_one(partition, words);
                }
                tx.undo();
                Ok(())
            })?;
        }
        Ok(())
    }

    /// What this member holds of `partition` after a mover's act on it was
    /// refused: a move's hold of it ends where another mover opened it here
    /// first, as its head says under its lock. One for another reason stays.
    pub(crate) fn held_as_found(&self, partition: &str) {
        let moving =
            meridian_changes::not_served(partition, meridian_changes::moves::OPENED_NOT_YET);
        if self.fence.serves(partition).err().as_ref() != Some(&moving) {
            return;
        }
        let found = self.conn().and_then(|mut conn| {
            transaction::write(&mut conn, unavailable, |tx| {
                if lock_head(tx, partition)?.is_some_and(|held| !held.let_go) {
                    self.fence
                        .serve_held_for(&std::collections::BTreeMap::from([(
                            partition.to_string(),
                            moving.clone(),
                        )]));
                }
                Ok(())
            })
        });
        if let Err(failed) = found {
            tracing::warn!(partition, %failed, "a partition's head was not read: it stays held");
        }
    }

    /// Under `partition`'s head's lock in `tx`: that head, as `tip` has it,
    /// is still the source it is `owed` from
    /// ([`Owed::refused_from`]).
    pub(super) fn still_owed(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        owed: Owed,
        read: &AsRead,
        tip: &Tip,
    ) -> Result<()> {
        // Its transaction keeps the switch's own bound, which the copy that
        // follows needs: never the shorter one of an open.
        let token = head_locked(tx, partition)?.map(|held| held.token);
        let source = tip.held_in(&self.named_here(), token.unwrap_or_default());
        owed.refused_from(read.row(), &source)
            .map_err(|why| StoreError::Unavailable(meridian_changes::not_served(partition, &why)))
    }

    /// `partition`'s head here let go in `tx` at `closing`, for a move or an
    /// owed copy that goes by `read`: naming `group` where it goes to
    /// another database (M2 4.2 step 2). An owed copy's source is let go
    /// only at exactly its last move's close, and a move's only where its
    /// head is known to hold what its last move copied, and is held at the
    /// record's token ([`Self::at_the_records_token`]). Within one database
    /// nothing is copied, and the head says it is whole; toward another it
    /// says so no more: what is left here is an earlier stay's.
    pub(super) fn let_go_as_read(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        closing: u64,
        group: Option<u32>,
        read: &AsRead,
    ) -> Result<()> {
        let held = self.lock_as_read("book.look.let-go", tx, partition, Some(read), None)?;
        let row = read.row();
        let mut stamped = None;
        if let Some(held) = held.as_ref().filter(|_| row.moving_to.is_some()) {
            if row.writer_group < self.groups.count() {
                self.at_the_records_token(partition, held, row)?;
            } else {
                stamped = Some(self.stamped_past_the_count(partition, held, row)?);
            }
        }
        if row.moving_to.is_some()
            && held.is_some_and(|held| {
                !held.let_go && !whole::known_whole(row.closed_sequence, held.sequence, held.whole)
            })
        {
            return Err(StoreError::Unavailable(whole::not_whole_words(
                partition,
                &self.named_here(),
            )));
        }
        if let Some(closed) = row.closed_sequence.filter(|closed| *closed != closing) {
            if row.moving_to.is_none() {
                return Err(StoreError::Unavailable(
                    meridian_changes::assignment::not_the_close(
                        partition,
                        &self.named_here(),
                        closed,
                        closing,
                    ),
                ));
            }
        }
        tx.execute(
            "UPDATE book_partition_head
                SET state = 'let-go', writer_group = coalesce($2, writer_group),
                    copy_whole = $2::integer IS NULL,
                    generation = coalesce($3, generation), epoch = coalesce($4, epoch)
              WHERE partition = $1",
            &[
                &partition,
                &group.map(|group| group as i32),
                &stamped.map(|token| i32::try_from(token.generation).unwrap_or(i32::MAX)),
                &stamped.map(|token| i64::try_from(token.epoch).unwrap_or(i64::MAX)),
            ],
        )
        .map_err(unavailable)?;
        Ok(())
    }

    /// `partition`'s head here, `held` under its lock, is at the whole token
    /// of its `moving` row. Every take of its group's seat mints one, so the
    /// newest take's raise is then committed here: one that lands later, on
    /// a timeline that lost the let-go, would write past the close (M2 4.2
    /// step 2). Asked before a source is let go, and before the record
    /// switches a move from one found let go; never of an undo.
    pub(super) fn at_the_records_token(
        &self,
        partition: &str,
        held: &Held,
        row: &Assigned,
    ) -> Result<()> {
        if held.token == row.token {
            return Ok(());
        }
        let ends = match row.writer_group < self.groups.count() {
            true => "a take of its writer group's seat is not raised there yet; ask again".into(),
            false => raised_again(row),
        };
        Err(StoreError::Unavailable(format!(
            "{partition} is not moved yet: its head in {} is held under {}, and the record's row \
             holds {}: {ends}",
            self.named_here(),
            held.token,
            row.token
        )))
    }

    /// The token writer group `group` last raised to in this database, as
    /// its own row here keeps it (the control head for group 0): written by
    /// its raise in one transaction with every head it raised, under their
    /// locks. So a head held at exactly this token was raised by that group,
    /// and one asked of under its head's lock is as that raise left it.
    /// None where the group has no row here.
    pub(crate) fn raised_to(&self, group: u32) -> Result<Option<Token>> {
        let (_, own) = look::group_row(&mut *self.conn()?, group).map_err(unavailable)?;
        Ok(own.map(|row| row.token))
    }

    /// `refused`, an act on `partition` here where this writer's take is not
    /// raised, its head naming writer group `named`: by the partition's name
    /// where the record names a group past the count for it. No take of this
    /// group's answers it, so none is raised in a database that holds only
    /// such ones.
    pub(super) fn past_the_count_here(
        &self,
        partition: &str,
        named: Option<u32>,
        refused: StoreError,
    ) -> StoreError {
        if named.is_none_or(|group| group < self.groups.count()) {
            return refused;
        }
        match self.row_in_record(partition) {
            Ok(Some(row)) if row.writer_group >= self.groups.count() => {
                let why = format!("its head in {} is not raised", self.named_here());
                StoreError::Unavailable(past_the_count(partition, &row, &why))
            }
            _ => refused,
        }
    }

    /// The token the mover lifts a head to, `held` under its lock, in its
    /// let-go of a partition whose `moving` row names a writer group past
    /// the count (M2 4.2): the row's, since nobody takes that group's seat
    /// and raises it. Only the copy its last move left: let go, whole and
    /// exactly at the close, so nothing is written there but by an open on
    /// the record's word. Any other is not let go.
    fn stamped_past_the_count(
        &self,
        partition: &str,
        held: &Held,
        row: &Assigned,
    ) -> Result<Token> {
        let left = held.let_go && held.whole && row.closed_sequence == Some(held.sequence);
        if left && held.token <= row.token {
            return Ok(row.token);
        }
        let why = "its head there is not the copy its last move left";
        Err(StoreError::Unavailable(past_the_count(partition, row, why)))
    }

    /// What `decide` makes of `partition`'s head here, open where the record
    /// `read` names another database, and of its digest: under its lock,
    /// once the record is asked again. An earlier source is let go at the
    /// sequence it is at, naming the group the record does, marked whole no
    /// more, as a move toward another database leaves it; a mismatch changes
    /// nothing here, and is given to `hold` while the lock is held.
    pub(crate) fn settle_stray(
        &self,
        partition: &str,
        read: &AsRead,
        decide: impl FnOnce(HeldIn, Vec<u8>) -> Result<Option<Stray>>,
        hold: impl FnOnce(&str),
    ) -> Result<Option<Stray>> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held = self.lock_as_read("book.look.stray", tx, partition, Some(read), None)?;
            let tip = tip_of(&mut **tx, partition)?;
            let Some((held, tip)) = held.zip(tip).filter(|(held, _)| !held.let_go) else {
                // Let go by another act since it was listed.
                tx.undo();
                return Ok(None);
            };
            let decided = decide(tip.held_in(&self.named_here(), held.token), held.digest)?;
            match &decided {
                Some(Stray::LetGo) => {
                    let group = read.row().writer_group as i32;
                    tx.execute(
                        "UPDATE book_partition_head
                            SET state = 'let-go', writer_group = $2, copy_whole = false
                          WHERE partition = $1",
                        &[&partition, &group],
                    )
                    .map_err(unavailable)?;
                }
                Some(Stray::Mismatch(words)) => {
                    // Read for longer than the lock is held, it is not held now.
                    tx.batch_execute("").map_err(unavailable)?;
                    hold(words);
                    tx.undo();
                }
                None => tx.undo(),
            }
            Ok(decided)
        })
    }

    /// The digest a head of `partition` here at `sequence` has: that of the
    /// entry ending there, and none for a head at 0. None where no entry
    /// ends there.
    pub(crate) fn digest_at(&self, partition: &str, sequence: u64) -> Result<Option<Vec<u8>>> {
        if sequence == 0 {
            return Ok(Some(Vec::new()));
        }
        let entry = self
            .conn()?
            .query_opt(
                "SELECT digest FROM book_entry WHERE partition = $1 AND last_sequence = $2",
                &[&partition, &(sequence as i64)],
            )
            .map_err(unavailable)?;
        Ok(entry.map(|row| row.get::<_, Option<Vec<u8>>>(0).unwrap_or_default()))
    }

    /// `held`, `partition`'s head here, is not one a mover after this one
    /// opened: a copy owed under an open row never goes over a head open at
    /// that row's token or a later one, whole at its close: one short of it
    /// is what the copy is for.
    pub(super) fn not_served_since(
        &self,
        partition: &str,
        held: &Held,
        read: Option<&AsRead>,
    ) -> Result<()> {
        let Some(row) = read.map(AsRead::row).filter(|row| {
            row.moving_to.is_none()
                && !held.let_go
                && held.token >= row.token
                && held.sequence >= row.closed_sequence.unwrap_or(0)
        }) else {
            return Ok(());
        };
        Err(StoreError::Unavailable(format!(
            "{partition}'s head in {} is open under {}, and the record's row holds {}: not copied \
             over",
            self.named_here(),
            held.token,
            row.token
        )))
    }

    /// What this database projected of the accounts `partition` places let
    /// go, their entries kept: the partition is in another database, which
    /// holds them whole, as `elsewhere` finds with the sequence this head is
    /// at, asked under its lock after the record. The head let go here keeps
    /// the close it let go at and says first, in its digest's place, that
    /// its accounts are let go ([`placing::ACCOUNTS_LET_GO`]): it is neither
    /// copied from nor opened after, a stop between the two included (M2 4.2
    /// step 5). Says how many accounts.
    ///
    /// Each account goes in its own transaction, under the head's lock, only
    /// while the head and the record still say so, and only where its own
    /// row still names this partition: a partition moved back meanwhile
    /// keeps the rest, one open here keeps them all, and an account moved to
    /// another partition here is that one's.
    ///
    /// Before the head's lock, each of these transactions takes the lock a
    /// move's copy into this database holds while it places
    /// ([`Self::lock_copies`]): no copy that found an account's rows here is
    /// committed without them. Not had within [`placing::LET_GO_WAITS`], the
    /// rest is the next sweep's.
    ///
    /// `elsewhere` answers the database that holds the partition whole, none
    /// where none is known to. An account closed here toward `partition`
    /// whose open that one does not hold yet is kept, row and projections:
    /// they are what its open copies ([`Self::brought_from`]), and no other
    /// database holds them. Its move lets it go once it opens.
    pub fn forget_partition<'a>(
        &self,
        partition: &str,
        read: Option<&AsRead>,
        elsewhere: &dyn Fn(u64) -> Result<Option<&'a PostgresStore>>,
    ) -> Result<usize> {
        if read.is_some_and(|read| {
            let row = read.row();
            row.moving_to.is_none() && row.database == Some(self.database_number())
        }) {
            return Ok(0);
        }
        let accounts = self.accounts_in(partition)?;
        meridian_changes::moves::points::reached("book.forget.listed", partition)
            .map_err(StoreError::Unavailable)?;
        let mut conn = self.conn()?;
        let whole = transaction::write(&mut conn, unavailable, |tx| {
            if !Self::lock_copies(tx, partition, placing::LET_GO_WAITS)? {
                tx.undo();
                return Ok(None);
            }
            let held = self.lock_as_read("book.look.forget", tx, partition, read, None)?;
            let Some(held) = held.filter(|held| held.let_go) else {
                tx.undo();
                return Ok(None);
            };
            let Some(whole) = elsewhere(held.sequence)? else {
                tx.undo();
                return Ok(None);
            };
            tx.execute(
                "UPDATE book_partition_head SET last_digest = $2, copy_whole = false
                  WHERE partition = $1",
                &[&partition, &placing::ACCOUNTS_LET_GO],
            )
            .map_err(unavailable)?;
            Ok(Some(whole))
        })?;
        let Some(whole) = whole else {
            return Ok(0);
        };
        meridian_changes::moves::points::reached("book.forget.marked", partition)
            .map_err(StoreError::Unavailable)?;
        let mut gone = 0;
        for (nth, account) in accounts.iter().enumerate() {
            let its = transaction::write(&mut conn, unavailable, |tx| {
                if !Self::lock_copies(tx, partition, placing::LET_GO_WAITS)? {
                    tx.undo();
                    return Ok(None);
                }
                let held =
                    self.lock_as_read("book.look.forget-account", tx, partition, read, None)?;
                if !held.is_some_and(|held| held.let_go && held.digest == placing::ACCOUNTS_LET_GO)
                {
                    tx.undo();
                    return Ok(None);
                }
                // Under its row's lock: a close made here since the accounts
                // were listed is seen, and none is made before this ends.
                let kept = if !named_by(tx, account, partition)? {
                    Some("placed in another partition here since")
                } else if Self::waits_for_its_open(tx, account, partition, whole)? {
                    Some("closed toward the partition here, and not opened there yet")
                } else {
                    None
                };
                if kept.is_some() {
                    tx.undo();
                    return Ok(Some(kept));
                }
                meridian_changes::moves::points::reached("book.forget.account", partition)
                    .map_err(StoreError::Unavailable)?;
                Self::forget_account(tx, account)?;
                Ok(Some(None))
            })?;
            match its {
                Some(None) => {
                    gone += 1;
                    self.unplace(account);
                }
                Some(Some(kept)) => tracing::info!(
                    partition,
                    account,
                    kept,
                    "an account is not let go with its partition"
                ),
                None => {
                    tracing::info!(
                        partition,
                        gone,
                        kept = accounts.len() - nth,
                        "a partition moved back, or copied here again, while its accounts were let \
                         go here: the rest are kept"
                    );
                    return Ok(gone);
                }
            }
        }
        Ok(gone)
    }

    /// What this database projected of `account_id` let go, its entries
    /// kept (step 3d; section 6.4): the account moved to another database,
    /// which holds it whole, as its row here said when it was read, naming
    /// `partition`. Only while it still does, under that row's lock, and
    /// only where the account's last move in that partition, by the entries
    /// here, is not its open there: one that is came back since, by itself
    /// or with its partition, and its row is the open one (DL 2026-12-25
    /// 05:02, 3). Nor where a close made here toward `partition` has no open
    /// in `written`, the database that holds the account, as a partition's
    /// let-go asks ([`Self::waits_for_its_open`]): its row is the one that
    /// open copies. No answer there is an error, nothing let go. Entries are
    /// committed with the row or before it, so none is missed under its
    /// lock. Its row goes too, so no read of every
    /// account here finds it; an act sent here finds its close and goes on
    /// there. Says how many rows went.
    pub fn forget_moved_out(
        &self,
        account_id: &str,
        partition: &str,
        written: &PostgresStore,
    ) -> Result<u64> {
        meridian_changes::moves::points::reached("book.account.left", account_id)
            .map_err(StoreError::Unavailable)?;
        let mut conn = self.conn()?;
        let gone = transaction::write(&mut conn, unavailable, |tx| {
            bounded(tx)?;
            if !named_by(tx, account_id, partition)?
                || opened_last(tx, account_id, partition)?
                || Self::waits_for_its_open(tx, account_id, partition, written)?
            {
                return Ok(None);
            }
            Self::forget_account(tx, account_id).map(Some)
        })?;
        if gone.is_some() {
            self.unplace(account_id);
        }
        Ok(gone.unwrap_or(0))
    }

    /// `partition`'s head made here, empty, where this database holds none
    /// and an act needs it (DL 2026-12-19, the absent-head consensus: a
    /// serve finding no head row at its own database makes it there): one
    /// of the book's partitions this writer's group owns, at sequence 0,
    /// named its group, under this writer's token for it, made only at or
    /// above the greatest generation of this database's heads, compared in
    /// the statement that makes it (M2 3.3; N1). Nothing is read from
    /// another database. Made below, refused as fenced, nothing made; a
    /// partition the book does not have or another group's, refused as
    /// the book having none.
    ///
    /// The record is asked first: one whose last move closed has neither
    /// the mark nor an entry here to say its copy is whole ([`whole`]), so
    /// it is held and named, and one the record holds moving waits.
    pub(super) fn make_absent_head(&self, tx: &mut Transaction<'_>, partition: &str) -> Result<()> {
        let named =
            (0..self.partition_count()).any(|n| crate::store::partition_named(n) == partition);
        if !named || !self.groups.owns(partition) {
            return Err(StoreError::Unavailable(format!(
                "the book has no partition {partition}"
            )));
        }
        if let Some(row) = self.row_in_record(partition)? {
            if row.moving_to.is_some() {
                return Err(StoreError::Held(moving_words(partition)));
            }
            if !whole::known_whole(row.closed_sequence, 0, false) {
                let words = whole::not_whole_words(partition, &self.named_here());
                self.hold_one(partition, words.clone());
                return Err(StoreError::Unavailable(words));
            }
        }
        let token = self.fence.token_of(partition);
        let made = tx
            .execute(
                &format!(
                    "INSERT INTO book_partition_head (partition, sequence, epoch, origin,
                                                      writer_group, generation)
                     SELECT $1::text, 0, $2::bigint, $3::text, $4::integer, $5::integer
                      WHERE $5::integer >= {}
                     ON CONFLICT (partition) DO NOTHING",
                    meridian_changes::captured::greatest_generation_of(BOOK_HEADS)
                ),
                &[
                    &partition,
                    &(token.epoch as i64),
                    &meridian_changes::origin(),
                    &(self.groups.mine() as i32),
                    &i32::try_from(token.generation).unwrap_or(i32::MAX),
                ],
            )
            .map_err(unavailable)?;
        if made == 0
            && tx
                .query_opt(
                    "SELECT 1 FROM book_partition_head WHERE partition = $1",
                    &[&partition],
                )
                .map_err(unavailable)?
                .is_none()
        {
            return Err(
                meridian_changes::captured::made_below(tx, BOOK_HEADS, token)
                    .map_err(unavailable)?
                    .into(),
            );
        }
        tracing::info!(
            partition,
            generation = token.generation,
            epoch = token.epoch,
            "an act found no head of its partition at its own database: made there, empty"
        );
        Ok(())
    }
}

/// The words a write is asked to wait with where the record holds
/// `partition` moving and no head here says so.
pub(super) fn moving_words(partition: &str) -> String {
    format!("partition {partition} is moving by the record: ask again in a moment")
}

/// `tx` waits for a lock, and stands idle, no longer than [`OPEN_BOUND`]
/// from here on.
fn bounded(tx: &mut Transaction<'_>) -> Result<()> {
    tx.batch_execute(&format!(
        "SET LOCAL lock_timeout = {bound};
         SET LOCAL idle_in_transaction_session_timeout = {bound}",
        bound = OPEN_BOUND.as_millis()
    ))
    .map_err(unavailable)
}

/// Whether `account`'s row here, locked in `tx`, names `partition`.
pub(super) fn named_by(tx: &mut Transaction<'_>, account: &str, partition: &str) -> Result<bool> {
    Ok(tx
        .query_opt(
            "SELECT partition FROM book_account WHERE account_id = $1 FOR UPDATE",
            &[&account],
        )
        .map_err(unavailable)?
        .is_some_and(|row| row.get::<_, &str>(0) == partition))
}

/// Whether the last move of `account` in `partition`, by the entries in
/// `tx`'s database, opened it there.
fn opened_last(tx: &mut Transaction<'_>, account: &str, partition: &str) -> Result<bool> {
    tx.query_opt(
        &format!(
            "SELECT {ENTRY_COLUMNS} FROM book_entry
              WHERE account_id = $1 AND partition = $2 AND kind = $3
              ORDER BY first_sequence DESC LIMIT 1"
        ),
        &[&account, &partition, &crate::journal::ACCOUNT_MOVED],
    )
    .map_err(unavailable)?
    .map_or(Ok(false), |last| {
        Ok(crate::journal::opens(&entry_of(&last)?))
    })
}

/// `partition`'s head here locked in `tx`, none where it holds none. `tx`
/// is bounded from here on ([`bounded`]).
pub(super) fn lock_head(tx: &mut Transaction<'_>, partition: &str) -> Result<Option<Held>> {
    bounded(tx)?;
    head_locked(tx, partition)
}

/// [`lock_head`], `tx` bounded as it was.
fn head_locked(tx: &mut Transaction<'_>, partition: &str) -> Result<Option<Held>> {
    Ok(tx
        .query_opt(
            "SELECT state, sequence, coalesce(last_digest, ''::bytea), generation, epoch,
                    writer_group, copy_whole
               FROM book_partition_head WHERE partition = $1 FOR UPDATE",
            &[&partition],
        )
        .map_err(unavailable)?
        .map(|row| Held {
            let_go: row.get::<_, &str>(0) == meridian_changes::moves::LET_GO,
            sequence: row.get::<_, i64>(1).max(0) as u64,
            digest: row.get(2),
            token: meridian_changes::captured::stored(row.get(3), row.get(4)),
            writer_group: row.get::<_, Option<i32>>(5).map(|group| group as u32),
            whole: row.get(6),
        }))
}

/// What ends a wait on the writer group `row` names, past the count.
pub(crate) fn raised_again(row: &Assigned) -> String {
    format!(
        "raise the count of writer groups to {} again",
        row.writer_group + 1
    )
}

/// The words `partition` is held in whose `row` names a writer group past
/// the count, and why nothing is made of it.
pub(crate) fn past_the_count(partition: &str, row: &Assigned, why: &str) -> String {
    let why = format!(
        "the record names writer group {} for it, past the count of them, and {why}: {}",
        row.writer_group,
        raised_again(row)
    );
    meridian_changes::not_served(partition, &why)
}

/// Refused where the record says otherwise by now than a move of
/// `partition` under way goes by: its source's seat taken since, or the
/// mover's own.
pub(crate) fn not_changed(partition: &str, read: Option<&AsRead>) -> Result<()> {
    let asked = read.map_or(Ok(()), AsRead::not_changed);
    asked.map_err(|why| StoreError::Unavailable(format!("{partition} is not moved: {why}")))
}
