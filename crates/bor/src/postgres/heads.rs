//! The one way an act on the ownership record's word reaches a head (M2
//! 4.2, 3.3): the head's lock, then the record's row and the actor's seat
//! as they are then, then the act. Nothing is done where either changed
//! since the act was decided, or the record does not answer in time. The
//! order in this database is the group's row, the head, the record.

use meridian_changes::as_read::AsRead;
use meridian_changes::token::Token;

use super::*;

/// What a head let go here holds in its digest's place from the first act
/// of a copy into it until its last: the accounts here are not whole, and
/// none is let go any more. Neither copied from nor opened, as
/// [`placing::ACCOUNTS_LET_GO`].
pub(super) const COPY_BEGUN: &[u8] = b"copy begun";

/// Whether `digest` says its head's accounts are not whole here.
pub(super) fn accounts_not_whole(digest: &[u8]) -> bool {
    digest == placing::ACCOUNTS_LET_GO || digest == COPY_BEGUN
}

/// A head as an act holds it, under its lock.
pub(super) struct Held {
    pub let_go: bool,
    pub sequence: u64,
    pub digest: Vec<u8>,
    pub token: Token,
    pub writer_group: Option<u32>,
}

impl PostgresStore {
    /// `partition`'s head here locked in `tx`, none where it holds none,
    /// and what the act goes by asked of the record again under that lock.
    /// `read` is none only where no record is wired. `tx` stands idle no
    /// longer than [`OPEN_BOUND`] from here on. An open at `under` meeting a
    /// head held above it is fenced, whatever the record says or whether it
    /// answers: its writer steps down (M2 3.3, lower; 4.1 step 4).
    pub(super) fn lock_as_read(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        read: Option<&AsRead>,
        under: Option<Token>,
    ) -> Result<Option<Held>> {
        tx.batch_execute(&format!(
            "SET LOCAL lock_timeout = {bound};
             SET LOCAL idle_in_transaction_session_timeout = {bound}",
            bound = OPEN_BOUND.as_millis()
        ))
        .map_err(unavailable)?;
        let held = tx
            .query_opt(
                "SELECT state, sequence, coalesce(last_digest, ''::bytea), generation, epoch,
                        writer_group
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
            });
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
        }
        Ok(held)
    }

    /// `partition`'s head here let go in `tx` at `closing`, for a move or an
    /// owed copy that goes by `read`: naming `group` where it goes to
    /// another database (M2 4.2 step 2). An owed copy's source is let go
    /// only at exactly its last move's close.
    pub(super) fn let_go_as_read(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        closing: u64,
        group: Option<u32>,
        read: &AsRead,
    ) -> Result<()> {
        self.lock_as_read(tx, partition, Some(read), None)?;
        let row = read.row();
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
                SET state = 'let-go', writer_group = coalesce($2, writer_group)
              WHERE partition = $1",
            &[&partition, &group.map(|group| group as i32)],
        )
        .map_err(unavailable)?;
        Ok(())
    }

    /// The first act of a copy of `partition` into this database: under its
    /// head's lock, on the record's word, and before any row of it is
    /// written. Accounts being let go here stop at the next one, those left
    /// are the copy's to write over, and the head says they are not whole
    /// until the copy's last commit. No head is held while it copies.
    pub(crate) fn begin_copy(&self, partition: &str, read: Option<&AsRead>) -> Result<()> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let Some(held) = self.lock_as_read(tx, partition, read, None)? else {
                return Ok(());
            };
            self.not_served_since(partition, &held, read)?;
            if held.let_go && held.digest == placing::ACCOUNTS_LET_GO {
                tx.execute(
                    "UPDATE book_partition_head SET last_digest = $2 WHERE partition = $1",
                    &[&partition, &COPY_BEGUN],
                )
                .map_err(unavailable)?;
            }
            Ok(())
        })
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
    pub fn forget_partition(
        &self,
        partition: &str,
        read: Option<&AsRead>,
        elsewhere: &dyn Fn(u64) -> Result<bool>,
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
        let marked = transaction::write(&mut conn, unavailable, |tx| {
            let held = self.lock_as_read(tx, partition, read, None)?;
            let Some(held) = held.filter(|held| held.let_go) else {
                return Ok(false);
            };
            if !elsewhere(held.sequence)? {
                return Ok(false);
            }
            tx.execute(
                "UPDATE book_partition_head SET last_digest = $2 WHERE partition = $1",
                &[&partition, &placing::ACCOUNTS_LET_GO],
            )
            .map_err(unavailable)?;
            Ok(true)
        })?;
        if !marked {
            return Ok(0);
        }
        meridian_changes::moves::points::reached("book.forget.marked", partition)
            .map_err(StoreError::Unavailable)?;
        let mut gone = 0;
        for (nth, account) in accounts.iter().enumerate() {
            let its = transaction::write(&mut conn, unavailable, |tx| {
                let held = self.lock_as_read(tx, partition, read, None)?;
                if !held.is_some_and(|held| held.let_go && held.digest == placing::ACCOUNTS_LET_GO)
                {
                    return Ok(None);
                }
                let named: Option<String> = tx
                    .query_opt(
                        "SELECT partition FROM book_account WHERE account_id = $1 FOR UPDATE",
                        &[&account],
                    )
                    .map_err(unavailable)?
                    .map(|row| row.get(0));
                if named.as_deref() != Some(partition) {
                    return Ok(Some(false));
                }
                meridian_changes::moves::points::reached("book.forget.account", partition)
                    .map_err(StoreError::Unavailable)?;
                Self::forget_account(tx, account)?;
                Ok(Some(true))
            })?;
            match its {
                Some(true) => {
                    gone += 1;
                    self.unplace(account);
                }
                Some(false) => tracing::info!(
                    partition,
                    account,
                    "an account placed in another partition here since is not let go with this one"
                ),
                None => {
                    tracing::info!(
                        partition,
                        gone,
                        kept = accounts.len() - nth,
                        "a partition moved back while its accounts were let go here: the rest are \
                         kept"
                    );
                    return Ok(gone);
                }
            }
        }
        Ok(gone)
    }
}
