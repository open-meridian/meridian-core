//! What the sweep owes a range the record holds open: its open where its
//! move's was not made, or its copy again (M2 4.2, step 5 and Crashes). It
//! is decided under the lock of the range's row in the database the record
//! names, the record asked again first, and what the other databases hold
//! is read after that: never on rows read before.

use meridian_changes::back_open::{self, Held};
use meridian_changes::token::Token;

use super::*;
use crate::postgres::RangeTip;

/// What a range is owed, as its row, the record and the other databases'
/// rows say together.
enum Owed<'a> {
    /// Nothing: opened meanwhile, or not this sweep's.
    Nothing,
    /// Its open, from its own rows: a let-go no switch followed.
    Reopen,
    /// Its switch again, from this database's row, which names the group.
    Switch(&'a Arc<PostgresStore>, u32),
    /// The same between databases, its row there open or this one short of
    /// its close, asked of that row again under its own lock.
    From(back_open::Owed, &'a Arc<PostgresStore>, u32),
    /// To be held unserved in each of these databases' stores, so named.
    Hold(String, Vec<&'a Arc<PostgresStore>>),
}

impl Mover {
    /// `partition`, its row `row` the record holds `open`, where its row in
    /// the database the record names is a move's target let go after the
    /// record's switch, its open owed (M2 4.2, Crashes, after step 4: the
    /// record says the target, which finishes step 5 from it): opened there
    /// at its source's close under the row's token, the switch run again.
    /// Its source is that row itself where the move stayed in its database
    /// (let go naming its own group, another group whose home is that
    /// database), else another database's row let go at the same head
    /// naming the row's group whose own rows there reach that head (a move
    /// between databases, whose rows both name the target; never a stale
    /// pointer, which holds none of them). Any other row: left as it is.
    /// Its row open in another database, where a failover lost its let-go:
    /// that move finished from it where it is shown to be its source still
    /// ([`back_open::source_of`]), and nothing opened anywhere else (T22):
    /// the range held unserved there and here, named.
    ///
    /// Behind the sequence its last move closed at, or gone: a failover
    /// lost the end of its copy, and it is copied again from the one other
    /// database that holds it whole there ([`Self::whole_at`]; 4.2 step 5).
    /// Open exactly at that close under an older token, its let-go alone
    /// lost: let go again and opened, as its move would have.
    pub(super) fn open_owed(&self, partition: &str, row: &Assigned) -> Result<()> {
        let here = self.database_named(partition, row.database)?;
        if here.range_tip(partition)?.is_some_and(|tip| tip.closed) {
            return Ok(());
        }
        let read = self.reading(partition, row)?;
        meridian_changes::moves::points::reached("lake.owed.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let owed = here.under_its_lock(
            partition,
            &read,
            |tip| self.owed(partition, row, here, tip.as_ref()),
            |owed| {
                if let Owed::Hold(words, stores) = owed {
                    for store in stores {
                        store.hold_one(partition, words.clone());
                    }
                }
            },
        )?;
        match owed {
            // Opened by another mover since: this member's hold of it ends.
            Owed::Nothing => {
                here.held_as_found(partition);
                Ok(())
            }
            Owed::Hold(words, _) => Err(StoreError::Unavailable(words)),
            Owed::Switch(source, from) => {
                self.switch_owed(partition, &read, source, from, here, None)
            }
            Owed::From(owed, source, from) => {
                self.switch_owed(partition, &read, source, from, here, Some(owed))
            }
            // Asked once more under the lock its open is made in.
            Owed::Reopen => {
                meridian_changes::moves::points::reached("lake.owed.listed", partition)
                    .map_err(StoreError::Unavailable)?;
                self.reopen(partition, &read, &|tip| match self.owed(
                    partition,
                    row,
                    here,
                    Some(tip),
                )? {
                    Owed::Reopen => Ok(()),
                    Owed::Hold(words, _) => Err(StoreError::Unavailable(words)),
                    _ => Err(StoreError::Unavailable(format!(
                        "{partition}'s rows in the lake's databases changed since they were \
                             read: not reopened"
                    ))),
                })
            }
        }
    }

    /// What `partition` is owed in `here`, the database its open `row`
    /// names, where its row, under its lock, is as `tip`
    /// ([`Self::open_owed`]).
    fn owed(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        tip: Option<&RangeTip>,
    ) -> Result<Owed<'_>> {
        if tip.is_some_and(|tip| tip.closed) {
            return Ok(Owed::Nothing);
        }
        let holds = tip.map_or(0, |tip| tip.head);
        if let Some(closed) = row
            .closed_sequence
            .filter(|closed| tip.is_none() || holds < *closed)
        {
            return self.whole_at(partition, row, here, closed);
        }
        let Some(tip) = tip else {
            return Ok(Owed::Nothing);
        };
        let named_here = |named: u32| {
            (named != row.writer_group && Arc::ptr_eq(self.database_of(named), here))
                .then(|| self.stores.iter().find(|store| Arc::ptr_eq(store, here)))
                .flatten()
                .map(|here| Owed::Switch(here, named))
        };
        if !tip.let_go {
            return Ok(tip
                .writer_group
                .filter(|_| row.closed_sequence == Some(tip.head))
                .and_then(named_here)
                .unwrap_or(Owed::Nothing));
        }
        // A database not read opens nothing this time.
        let group = row.writer_group;
        let rows = self.rows_held(partition)?;
        if let Some(owed) = self.back_open(partition, row, here, &rows) {
            return Ok(owed);
        }
        let mut at_home = None;
        for (other, (its, _)) in self.stores.iter().zip(rows) {
            let Some(its) = its.filter(|_| !Arc::ptr_eq(other, here)) else {
                continue;
            };
            if at_home.is_none()
                && its.let_go
                && its.writer_group == Some(group)
                && its.head == tip.head
                && its.held == its.head
            {
                at_home = Some(Owed::Switch(other, group));
            }
        }
        let source = match tip.writer_group {
            Some(named) if named == group => at_home,
            Some(named) => named_here(named),
            None => None,
        };
        // None: an abort found after its source let go, or a stale mover's
        // let-go under a row already undone: opened again from its own rows
        // (4.2, Abort).
        Ok(source.unwrap_or(Owed::Reopen))
    }

    /// What `partition` is owed where it is let go in `here`, the database
    /// its open `row` names, and open in another of `rows`, each database's:
    /// none where no other holds it open. Its last move's source, its let-go
    /// lost: that move finished from it (M2 4.2 step 5). Any other: a
    /// mismatch the record does not settle (4.7 step 5, T22: a lost `moving`
    /// commit, the record taken back to the source while the target opened),
    /// held unserved on every side, naming the databases and why, never
    /// guessed.
    fn back_open(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        rows: &[(Option<RangeTip>, Option<Token>)],
    ) -> Option<Owed<'_>> {
        let open: Vec<_> = (self.stores.iter().zip(rows))
            .filter(|(store, (tip, _))| {
                !Arc::ptr_eq(store, here)
                    && tip.as_ref().is_some_and(|tip| !tip.let_go && !tip.closed)
            })
            .map(|(store, _)| store)
            .collect();
        if open.is_empty() {
            return None;
        }
        let at = self
            .stores
            .iter()
            .position(|store| Arc::ptr_eq(store, here))?;
        let source = back_open::source_of(row, at, &self.as_held(rows));
        Some(match source {
            Ok(source) => {
                let named = rows[source].0.as_ref().and_then(|tip| tip.writer_group);
                Owed::From(
                    back_open::Owed::Finish,
                    &self.stores[source],
                    named.unwrap_or(row.writer_group),
                )
            }
            Err(why) => {
                let places: Vec<_> = open.iter().map(|store| store.named_here()).collect();
                let words = meridian_changes::not_served(
                    partition,
                    &format!(
                        "the record names {}, where its row is let go, and its row is open in \
                         {}: unserved until it is reconciled ({why})",
                        here.named_here(),
                        places.join(" and ")
                    ),
                );
                Owed::Hold(words, [&self.stores[at]].into_iter().chain(open).collect())
            }
        })
    }

    /// Each database's row of a range, as the one rule reads it.
    fn as_held(&self, rows: &[(Option<RangeTip>, Option<Token>)]) -> Vec<Option<Held>> {
        (self.stores.iter().zip(rows))
            .map(|(store, (tip, token))| {
                let tip = tip.as_ref()?;
                Some(tip.held_in(&store.named_here(), token.unwrap_or_default()))
            })
            .collect()
    }

    /// The copy of `partition` again, owed from the one database other than
    /// `here` that holds it whole at `closed`, its last move's close, and
    /// the group its row there names: its row let go there, or back open
    /// there under a token below the `row`'s of its generation, its let-go
    /// lost too. None such, or more than one, or a database that holds it
    /// past that close: the range held unserved, named with each database
    /// read (M2 4.2 step 5; 10.16). A database not read answers none this
    /// time.
    fn whole_at(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        closed: u64,
    ) -> Result<Owed<'_>> {
        let mut whole = Vec::new();
        let mut read = Vec::new();
        let rows = self.rows_held(partition)?;
        let mut why = back_open::none_past(closed, &self.as_held(&rows)).err();
        for (store, (tip, held)) in self.stores.iter().zip(rows) {
            let tip = tip.unwrap_or_default();
            read.push((store.named_here(), tip.head));
            // No row, no copy: absent, it reads the same as a close at 0.
            let left = tip.let_go || held.is_some_and(|held| held < row.token);
            if !Arc::ptr_eq(store, here) && left && (tip.head, tip.held) == (closed, closed) {
                if let Some(held) = held.filter(|_| !tip.let_go) {
                    let of = back_open::of_this_generation(row, &store.named_here(), held);
                    why = why.or(of.err());
                }
                whole.push((store, tip.writer_group.unwrap_or(row.writer_group)));
            }
        }
        if let ([(source, from)], None) = (&whole[..], &why) {
            return Ok(Owed::From(back_open::Owed::CopyAgain, source, *from));
        }
        let words = assignment::close_held_by(partition, closed, whole.len(), &read, why);
        let here = self.stores.iter().filter(|store| Arc::ptr_eq(store, here));
        Ok(Owed::Hold(words, here.collect()))
    }

    /// `partition`'s row in each of the lake's databases, and the token it
    /// is held at there: asked under the row's lock in one of them, and
    /// waited for as a read of the record there is.
    pub(super) fn rows_held(
        &self,
        partition: &str,
    ) -> Result<Vec<(Option<RangeTip>, Option<Token>)>> {
        let (stores, of) = (self.stores.clone(), partition.to_string());
        meridian_changes::as_read::elsewhere_in_time(move || {
            stores
                .iter()
                .map(|store| Ok((store.range_tip(&of)?, store.token_held(&of)?)))
                .collect()
        })
        .map_err(StoreError::Unavailable)?
    }

    /// `partition`'s switch run again from its open `row`, from `source`,
    /// whose row names `from`, into `here`, the database the row names:
    /// copied and compared as a move's is, opened there under the row's
    /// token, the record not written.
    fn switch_owed(
        &self,
        partition: &str,
        read: &AsRead,
        source: &Arc<PostgresStore>,
        from: u32,
        here: &Arc<PostgresStore>,
        owed: Option<back_open::Owed>,
    ) -> Result<()> {
        let row = read.row();
        let group = row.writer_group;
        if group >= self.groups.count() {
            return Ok(());
        }
        meridian_changes::moves::points::reached("lake.owed.listed", partition)
            .map_err(StoreError::Unavailable)?;
        // Its source's row in another database fenced before the open, where
        // this mover's generation is above it (DL 2026-12-19, M2 batch 1219b
        // item 1).
        let generation = read.generation();
        let token = row.token;
        let closed = row.closed_sequence;
        let switch = move |closing: u64| -> std::result::Result<_, String> {
            if let Some(closed) = closed.filter(|closed| closing < *closed) {
                return Err(assignment::not_the_close(
                    partition,
                    &source.named_here(),
                    closed,
                    closing,
                ));
            }
            if !Arc::ptr_eq(source, here) {
                self.fence_other(partition, source, from, here, generation, read)
                    .map_err(|failed| failed.to_string())?;
            }
            crate::postgres::at_look("lake.look.switch-owed", partition)?;
            read.still()?;
            Ok(token)
        };
        match self.warm_and_switch(
            partition,
            group,
            &Asked::default(),
            from,
            source,
            here,
            Some(&Switching {
                switch: &switch,
                named: None,
                read,
                owed,
            }),
        )? {
            Ended::Moved(_) => {
                tracing::info!(
                    partition,
                    group,
                    "a move's target let go after the record's switch is opened from the record"
                );
                Ok(())
            }
            Ended::Aborted(aborted, _) => {
                let words = format!(
                    "{partition}'s target, let go after the record's switch, does not hold it at \
                     its source's close: not opened"
                );
                // Neither side is served from what differs.
                if owed == Some(back_open::Owed::Finish)
                    && aborted.cause == MoveAbortCause::Digest as i32
                {
                    source.hold_one(partition, words.clone());
                    here.hold_one(partition, words.clone());
                }
                Err(StoreError::Unavailable(words))
            }
        }
    }
}
