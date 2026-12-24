//! What the sweep owes a partition the record holds open: its open where
//! its move's was not made, or its copy again (M2 4.2, step 5 and Crashes).
//! It is decided under the lock of the partition's head in the database the
//! record names, the record asked again first, and what the other databases
//! hold is read after that: never on heads read before. The lake's is the
//! same (`meridian-lake`'s `owed`).

use super::*;
use crate::postgres::ACCOUNTS_LET_GO;

/// What a partition whose head is let go is owed.
enum Owed {
    /// Nothing: opened meanwhile.
    Nothing,
    /// Its copy again, its last move having closed at this sequence.
    Copied(u64),
    /// Its open as a move's target, which the record's row says.
    Switched,
    /// Its open from its own chain: a let-go no switch followed.
    Reopened,
    /// To be held unserved here and in this other database, so named.
    Held(String, usize),
}

/// Where a partition is copied again from.
enum Again {
    /// Nowhere: what was found missing is here by now.
    Whole,
    /// This database, whose head of it names this writer group.
    From(usize, u32),
    /// None, or more than one: to be held unserved with these words.
    Held(String),
}

impl Mover {
    /// `partition`'s head let go in the database its `open` row names,
    /// opened again there ([`Self::reopen`]) where no other database holds
    /// its head open and written past sequence 0 (every database is made
    /// with an unwritten head of each partition). One that does is a
    /// mismatch the record does not settle
    /// (M2 4.7 step 5, T22: a lost `moving` commit -- the record taken back
    /// to the source while the target opened): the item is held unserved
    /// on both sides, naming the two databases, never guessed. A database
    /// not read reopens nothing this time.
    fn open_let_go(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = row.database.unwrap_or(0) as usize;
        let named = self.named(partition, here)?;
        let read = self.reading(partition, row)?.expect("through the record");
        meridian_changes::moves::points::reached("book.owed.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let owed = named.under_its_lock(
            "book.look.owed",
            partition,
            &read,
            |tip| self.let_go_owed(partition, row, here, tip),
            |owed| {
                if let Owed::Held(words, there) = owed {
                    self.stores[*there].hold_one(partition, words.clone());
                    named.hold_one(partition, words.clone());
                }
            },
        )?;
        match owed {
            Owed::Nothing => Ok(()),
            Owed::Copied(closed) => self.copy_again(partition, row, here, closed),
            Owed::Switched => self.open_switched(partition, row, here),
            Owed::Reopened => self.reopen(partition, row),
            Owed::Held(words, _) => Err(StoreError::Unavailable(words)),
        }
    }

    /// What `partition` is owed in database `here`, which its open `row`
    /// names, where its head there, under its lock, is as `tip`.
    fn let_go_owed(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        tip: Option<Tip>,
    ) -> Result<Owed> {
        let Some(tip) = tip.filter(|tip| tip.let_go) else {
            return Ok(Owed::Nothing);
        };
        if let Some(there) = self.open_elsewhere(partition, here)? {
            return Ok(Owed::Held(open_in_both(partition, here, there), there));
        }
        // Not known to hold what its last move copied: what an earlier
        // stay left there at the same close, the copy lost.
        if !whole::known_whole(row.closed_sequence, tip.head, tip.whole) {
            return Ok(Owed::Copied(row.closed_sequence.unwrap_or(0)));
        }
        // A copy's head, let go at the row's close naming its group: the
        // target of a move the record switched whose open failed
        // (`Switched::LetGo`).
        let the_copys =
            row.closed_sequence == Some(tip.head) && tip.writer_group == Some(row.writer_group);
        Ok(if tip.held != tip.head || the_copys {
            Owed::Switched
        } else {
            Owed::Reopened
        })
    }

    /// The database other than `here` that holds `partition`'s head open and
    /// written past sequence 0, none where none does. One not read in time
    /// is no answer.
    fn open_elsewhere(&self, partition: &str, here: usize) -> Result<Option<usize>> {
        let of = partition.to_string();
        self.elsewhere(move |stores| {
            for (d, other) in stores.iter().enumerate().filter(|(d, _)| *d != here) {
                if other
                    .tip(&of)?
                    .is_some_and(|tip| !tip.let_go && tip.head > 0)
                {
                    return Ok(Some(d));
                }
            }
            Ok(None)
        })
    }

    /// Refused where `partition`, about to be opened in database `here`, is
    /// open in another ([`Self::open_elsewhere`]): asked under the lock of
    /// the head it is opened at.
    pub(super) fn open_nowhere_else(&self, partition: &str, here: usize) -> Result<()> {
        match self.open_elsewhere(partition, here)? {
            Some(there) => Err(StoreError::Unavailable(open_in_both(
                partition, here, there,
            ))),
            None => Ok(()),
        }
    }

    /// What `look` finds in this book's databases, asked under a head's lock
    /// in one of them: waited for as a read of the record there is.
    pub(super) fn elsewhere<T: Send + 'static>(
        &self,
        look: impl FnOnce(&[Arc<PostgresStore>]) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let stores = self.stores.clone();
        meridian_changes::as_read::elsewhere_in_time(move || look(&stores))
            .map_err(StoreError::Unavailable)?
    }

    /// Database `here`, which the record names for `partition`.
    fn named(&self, partition: &str, here: usize) -> Result<&Arc<PostgresStore>> {
        self.stores.get(here).ok_or_else(|| {
            StoreError::Unavailable(format!(
                "the record names database {here} for {partition}, which this book does not reach"
            ))
        })
    }

    /// What `partition`, its `row` open, is owed where its `head` in the
    /// database the row names is not open under it (M2 4.2 step 5): copied
    /// again where the head is behind its last move's close, or gone, or not
    /// known to hold what that move copied, or at it from an earlier stay, its
    /// accounts let go there since;
    /// opened where it is let go, or open exactly at the close under an
    /// older token naming another group, its let-go alone lost. Nothing
    /// where it is open.
    pub(super) fn owed(&self, partition: &str, row: &Assigned, head: Option<&Head>) -> Result<()> {
        meridian_changes::moves::points::reached("book.owed.listed", partition)
            .map_err(StoreError::Unavailable)?;
        let here = row.database.unwrap_or(0) as usize;
        let Some(head) = head else {
            return match row.closed_sequence {
                Some(closed) => self.copy_again(partition, row, here, closed),
                None => Ok(()),
            };
        };
        match row.closed_sequence {
            Some(closed)
                if head.sequence < closed
                    || (head.accounts_let_go && head.sequence == closed)
                    || (!head.let_go
                        && !whole::known_whole(Some(closed), head.sequence, head.whole)) =>
            {
                self.copy_again(partition, row, here, closed)
            }
            _ if head.let_go => self.open_let_go(partition, row),
            Some(closed)
                if head.sequence == closed
                    && head.token < row.token
                    && head
                        .writer_group
                        .is_some_and(|named| named != row.writer_group) =>
            {
                self.open_switched(partition, row, here)
            }
            _ => Ok(()),
        }
    }

    /// `partition` copied again into database `here`, which its open `row`
    /// names and which lost the end of the copy its move made there: step 3
    /// run again from the record's row (M2 4.2 step 5; DL 2026-12-23), from
    /// the one other database that holds it whole at `closed`, its last
    /// move's close, its accounts not let go there since
    /// ([`PostgresStore::forget_partition`]) -- its head let go there, or
    /// back open there under an older token, its let-go lost too, and let
    /// go again. A database that never held it is none, though it reads the
    /// same as a close at 0. The copy is compared as a move's is, the record is not
    /// written, and the row's group opens it: this mover its own, another
    /// group's writer its own.
    /// None such, or more than one: named with each database read, nothing
    /// copied. A database not read copies nothing this time.
    fn copy_again(&self, partition: &str, row: &Assigned, here: usize, closed: u64) -> Result<()> {
        let to = self.named(partition, here)?;
        let reading = self.reading(partition, row)?.expect("through the record");
        meridian_changes::moves::points::reached("book.again.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let again = to.under_its_lock(
            "book.look.copy-again",
            partition,
            &reading,
            |tip| self.whole_at(partition, row, here, closed, tip),
            |again| {
                if let Again::Held(words) = again {
                    to.hold_one(partition, words.clone());
                }
            },
        )?;
        let (source, from) = match again {
            Again::Whole => return Ok(()),
            Again::Held(words) => return Err(StoreError::Unavailable(words)),
            Again::From(there, from) => (&self.stores[there], from),
        };
        if row.writer_group >= self.groups.count() {
            return Ok(());
        }
        let (_, seated) = self.record.as_ref().expect("moves through the record");
        let generation = Self::seated(seated)
            .map_err(StoreError::Unavailable)?
            .seat
            .generation;
        meridian_changes::moves::points::reached("book.again.read", partition)
            .map_err(StoreError::Unavailable)?;
        let switch = |closing: u64| -> std::result::Result<_, String> {
            if closing != closed {
                return Err(assignment::not_the_close(
                    partition,
                    &source.named_here(),
                    closed,
                    closing,
                ));
            }
            self.fence_other(partition, (source, from), to, generation, &reading)
                .map_err(|failed| failed.to_string())?;
            Ok(row.token)
        };
        match self.warm_and_switch(
            partition,
            row.writer_group,
            &Asked::default(),
            from,
            source,
            to,
            Some(&Switching {
                switch: &switch,
                read: &reading,
            }),
        )? {
            Ended::Moved(_) => {
                tracing::warn!(
                    partition,
                    group = row.writer_group,
                    database = here,
                    closed,
                    "a partition whose move's copy was lost after its switch is copied again"
                );
                Ok(())
            }
            Ended::Aborted(..) => Err(StoreError::Unavailable(format!(
                "{partition} was not copied again into book database {here} at its last move's \
                 close {closed}: tried again by the next sweep"
            ))),
        }
    }

    /// The one database `partition` is copied again from into `here`, whose
    /// head of it, under its lock, is as `tip` ([`Self::copy_again`]).
    fn whole_at(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        closed: u64,
        tip: Option<Tip>,
    ) -> Result<Again> {
        if tip.is_some_and(|tip| {
            tip.head >= closed
                && !(tip.head == closed && tip.head_digest == ACCOUNTS_LET_GO)
                && whole::known_whole(Some(closed), tip.head, tip.whole)
        }) {
            return Ok(Again::Whole);
        }
        let (of, under) = (partition.to_string(), row.token);
        let (whole, read) = self.elsewhere(move |stores| {
            let mut whole = Vec::new();
            let mut read = Vec::new();
            for (d, store) in stores.iter().enumerate() {
                let head = store.heads_held()?.remove(&of).unwrap_or_default();
                let tip = store.tip(&of)?.unwrap_or_default();
                read.push((
                    if head.accounts_let_go {
                        format!("{}, its accounts let go,", store.named_here())
                    } else {
                        store.named_here()
                    },
                    tip.head.min(tip.held),
                ));
                // A head let go, or open under an older token: every database
                // is made with one of each partition. At 0 an entry can't tell
                // them apart, and what the partition holds is its accounts: an
                // open head there places one.
                let left = head.let_go
                    || (head.token < under && (closed > 0 || !store.accounts_in(&of)?.is_empty()));
                if d != here
                    && left
                    && (tip.head, tip.held) == (closed, closed)
                    && tip.head_digest == tip.held_digest
                {
                    whole.push((d, tip.writer_group));
                }
            }
            Ok((whole, read))
        })?;
        Ok(match whole[..] {
            [(source, from)] => Again::From(source, from.unwrap_or(row.writer_group)),
            _ => Again::Held(assignment::close_held_by(
                partition,
                closed,
                whole.len(),
                &read,
            )),
        })
    }
}

/// The words `partition` is held unserved with where the record names
/// database `here`, its head let go there, and it is open in `there`.
fn open_in_both(partition: &str, here: usize, there: usize) -> String {
    meridian_changes::not_served(
        partition,
        &format!(
            "the record names book database {here}, where its head is let go, and its head is open \
             in book database {there}: unserved until it is reconciled"
        ),
    )
}
