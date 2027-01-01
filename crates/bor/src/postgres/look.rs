//! A writer's look at the database's timeline, and what its start adopts
//! (M2 4.6): its token is good in a database only on the identity it was
//! made good on. The group's own row keeps the two together -- the control
//! head for group 0, its `book_writer_group` row for a later group -- as
//! the raise wrote them, and the writer holds the same pair
//! ([`meridian_changes::Fence::pair`]). No item's head says either.

use super::*;
use meridian_changes::timeline::{
    good_here, held_against, look, Look, NotGood, Timeline, IDENTITY,
};
use meridian_changes::token::Token;
use meridian_changes::TookOver;

/// A writer group's own row: its token, and the identity it was raised on,
/// empty where the raise that wrote it kept none.
pub(super) struct GroupRow {
    pub token: Token,
    pub good_on: String,
}

/// The database's identity now, and `group`'s own row in it, none where it
/// has none, read by one statement with no lock.
pub(super) fn group_row(
    client: &mut impl GenericClient,
    group: u32,
) -> std::result::Result<(String, Option<GroupRow>), postgres::Error> {
    let own = if group == 0 {
        "SELECT generation, epoch, database_identity FROM book_partition_head
          WHERE $1 = 0 AND partition = 'control'"
    } else {
        "SELECT generation, epoch, database_identity FROM book_writer_group
          WHERE writer_group = $1"
    };
    let row = client.query_one(
        &format!(
            "SELECT now.identity, own.generation, own.epoch, own.database_identity
               FROM (SELECT {IDENTITY} AS identity) AS now LEFT JOIN ({own}) AS own ON true"
        ),
        &[&(group as i32)],
    )?;
    let own = row
        .get::<_, Option<i32>>(1)
        .zip(row.get::<_, Option<i64>>(2))
        .map(|(generation, epoch)| GroupRow {
            token: meridian_changes::captured::stored(generation, epoch),
            good_on: row.get(3),
        });
    Ok((row.get(0), own))
}

/// The identity `groups`' own row now keeps in `tx`, beside the token the
/// raise in `tx` has just set it to: the server's. Every group's row, at
/// one group, as their tokens are.
pub(super) fn keep_identity(
    tx: &mut Transaction<'_>,
    groups: Groups,
) -> std::result::Result<String, postgres::Error> {
    if !groups.several() {
        tx.execute(
            &format!("UPDATE book_writer_group SET database_identity = {IDENTITY}"),
            &[],
        )?;
    }
    let kept = if groups.holds_control() {
        tx.query_one(
            &format!(
                "UPDATE book_partition_head SET database_identity = {IDENTITY}
                  WHERE partition = $1 RETURNING database_identity"
            ),
            &[&CONTROL_PARTITION],
        )
    } else {
        tx.query_one(
            &format!(
                "UPDATE book_writer_group SET database_identity = {IDENTITY}
                  WHERE writer_group = $1 RETURNING database_identity"
            ),
            &[&(groups.mine() as i32)],
        )
    }?;
    Ok(kept.get(0))
}

impl PostgresStore {
    /// Whether what this writer presents was made good on `now`, the
    /// identity the statement that locked the head answered (M2 3.3).
    /// Refused to be asked again otherwise, nothing written, and the next
    /// connection looks; on an older timeline than the one held, `tx`'s
    /// connection is dropped, and nothing is brought forward.
    pub(super) fn good_here(
        &self,
        tx: &mut Transaction<'_>,
        good_on: Option<&str>,
        now: &str,
    ) -> Result<()> {
        match good_here(good_on, now) {
            Ok(()) => return Ok(()),
            Err(NotGood::Older) => meridian_changes::timeline::discard(tx),
            Err(NotGood::Look) => self.watch.unsettled(),
        }
        Err(StoreError::Unavailable(
            meridian_changes::timeline::NOT_GOOD_HERE.into(),
        ))
    }

    /// Hold no token and no identity of a take from here, in any of
    /// `stores`, a member's ([`meridian_changes::Fence::forget_taken`]).
    /// Every store's looks excluded first and all held out until the last
    /// has forgotten: a look puts the seat it took again into the member's
    /// other stores ([`Self::follow_on`]) under its own store's exclusion
    /// alone, so one still in flight as each forgot by itself left its take
    /// in a store that had forgotten already. No look waits for another
    /// store's exclusion under its own.
    pub(crate) fn forget_taken_in(stores: &[&Self]) {
        let _alone: Vec<_> = stores.iter().map(|store| store.watch.alone()).collect();
        for store in stores {
            store.fence.forget_taken();
        }
    }

    /// Whether a connection taken now is looked at before it is used: where
    /// the watch says its database's timeline moved, or a look is still to
    /// settle. Never under a caller's time (M2 4.6): refused by the
    /// database's name, to be asked again, nothing changed and no look under
    /// way waited for; the next ask with no end looks, or the timer. A
    /// writer of no token has no look to make.
    pub(super) fn looks_first(&self) -> Result<bool> {
        let moved = self.watch.moved();
        if !moved || !meridian_changes::answering::ends() {
            return Ok(moved);
        }
        if self.fence.epoch() == 0 {
            return Ok(false);
        }
        Err(StoreError::Unavailable(
            meridian_changes::timeline::looked_at_first(&self.named_here()),
        ))
    }

    /// Follow the database's timeline on `conn` for this writer (M2 4.6):
    /// the pair it holds compared with its group's row, one look at a time.
    /// Nothing where it writes under no token. Once begun it is ended by no
    /// request's deadline: a seat taken again is raised, whoever's ask
    /// looked.
    pub(super) fn follow_on(&self, conn: &mut Connection) -> Result<Timeline> {
        meridian_changes::answering::for_others(|| self.followed_on(conn))
    }

    fn followed_on(&self, conn: &mut Connection) -> Result<Timeline> {
        let _alone = self.watch.alone();
        let (mine, held) = self.fence.pair();
        let sent = self.fence.sent_on();
        if mine.epoch == 0 {
            return Ok(Timeline::Same);
        }
        let retake = meridian_changes::seat::retake_of(self.retakes_as);
        let decide = |now: &str, row: Option<GroupRow>, seated: bool| {
            let held = held_against(held.as_deref(), sent.as_deref(), now);
            look(mine, held, now, row.map(|row| row.token), seated)
        };
        let (now, row) = group_row(&mut **conn, self.groups.mine()).map_err(unavailable)?;
        let found = decide(&now, row, retake.is_some());
        // Passed by a later take of this member's own whose answer was lost
        // ([`meridian_changes::Fence::passed`]): the seat is taken again,
        // whatever the database says of the take held here.
        let decided = match found {
            Look::Same | Look::Raise if retake.is_some() && self.fence.passed() => Look::Retake,
            _ => found.clone(),
        };
        let by = match decided {
            Look::Same | Look::InRecovery => {
                self.make_holds(conn)?;
                if decided == Look::Same {
                    self.fence.still_good();
                }
                self.watch.settled(&now);
                return Ok(Timeline::Same);
            }
            Look::Older => {
                meridian_changes::timeline::discard(&mut **conn);
                return Err(StoreError::Unavailable(
                    "the connection reached an older timeline than the one this writer holds: \
                     ask again"
                        .into(),
                ));
            }
            Look::NotMine(above) => {
                self.watch.settled(&now);
                return Ok(Timeline::NotMine(above.epoch));
            }
            // Its take, not raised here yet: raised now, nothing taken
            // again. With what the writer learnt since of the items there.
            Look::Raise => {
                self.learn_above(conn)?;
                self.fence.awaiting(self.groups.mine())
            }
            // The seat taken again through the record under a fresh epoch,
            // with no lock and no transaction held across its call. From
            // before it is asked, no commit passes here until the raise
            // below commits. Not taken again: nothing raised, nothing
            // settled.
            Look::Retake => {
                let mut by = by_this_member(meridian_changes::timeline::DATABASE_TIMELINE);
                if let Some(retake) = &retake {
                    self.fence.retaking();
                    match retake(&by, mine.epoch) {
                        Ok(taken) => {
                            by.token = Some(taken.token);
                            by.items = taken.items;
                        }
                        // What was raised here is good still, and is served:
                        // no other took the seat (M2 6.1). The next act that
                        // finds the later take brings the look forward.
                        Err(why) if found == Look::Same => {
                            tracing::warn!(%why, "the seat is not taken again: served as raised here");
                            self.make_holds(conn)?;
                            self.fence.still_good();
                            self.watch.settled(&now);
                            return Ok(Timeline::Same);
                        }
                        Err(why) => {
                            self.watch.unsettled();
                            return Ok(Timeline::NotRetaken(why));
                        }
                    }
                    self.fence.hold_taken(&by);
                    // A re-take is a take: the seat's other databases hold
                    // it as one, each raised at its own next look (4.6).
                    for store in self.other_databases() {
                        store.hold_taken(&by);
                        store.watch.unsettled();
                    }
                }
                by
            }
        };
        // How the raise ends: another writer's row found above under the
        // lock, or raised.
        enum Looked {
            NotMine(u64),
            Raised(Token, String),
        }
        // Read from the record before the raise. The record silent: nothing
        // raised here and nothing committed, and the next connection looks
        // again.
        let unanswered = match self.placed_away(&mut **conn, &by) {
            Ok(unanswered) => unanswered,
            Err(StoreError::Unavailable(why)) => {
                self.watch.unsettled();
                return Ok(Timeline::NotRetaken(why));
            }
            Err(other) => return Err(other),
        };
        let retaken = decided == Look::Retake && retake.is_some();
        // A seat taken again for a new timeline whose raise a look before
        // this one could not commit is that timeline's raise still.
        let moved = by.why == meridian_changes::timeline::DATABASE_TIMELINE;
        let looked = transaction::write_ending(
            conn,
            unavailable,
            |tx| {
                // The lock order's first step (`raise`): every raise here
                // waits at it, so the group's row stands as read under it.
                // The record has said whose the seat is, where it was taken
                // again; where not, another writer may have raised since.
                if !retaken {
                    tx.execute(
                        "SELECT 1 FROM book_partition_head WHERE partition = $1 FOR UPDATE",
                        &[&CONTROL_PARTITION],
                    )
                    .map_err(unavailable)?;
                    let (now, row) =
                        group_row(&mut **tx, self.groups.mine()).map_err(unavailable)?;
                    if let Look::NotMine(above) = decide(&now, row, false) {
                        return Ok(Looked::NotMine(above.epoch));
                    }
                }
                let (token, identity) = raise(
                    tx,
                    &by,
                    &unanswered,
                    self.groups,
                    self.retakes_as,
                    self.database_number(),
                )
                .map_err(unavailable)?;
                Ok(Looked::Raised(token, identity))
            },
            |looked, commit| match looked {
                Looked::NotMine(epoch) => Ok(Timeline::NotMine(epoch)),
                Looked::Raised(token, identity) => {
                    // Its own raise is its pair, both parts as the raise
                    // answered them, before the raise can be read (R9). From
                    // before it, every connection taken waits for this look,
                    // which settles only once the holds are made; one taken
                    // already writes nothing short, by its own compare (the
                    // batch's, of a head below its writer's token).
                    self.watch.unsettled();
                    self.fence
                        .adopt_committing_on(token, identity.clone(), || commit.commit())
                        .map_err(unavailable)?;
                    self.fence.owe_holds(token, unanswered.with(&by));
                    if !moved {
                        tracing::info!(
                            epoch = token.epoch,
                            identity,
                            "the book's database had no raise of this writer's: raised under the token it holds"
                        );
                        return Ok(Timeline::First);
                    }
                    // Until here, about a round trip past the raise's commit,
                    // a book held of what was lost can still answer a read
                    // that names the later token another member said.
                    meridian_changes::timeline::count_raised();
                    tracing::warn!(
                        epoch = token.epoch,
                        identity,
                        "the book's database is on a new timeline: the epoch is raised, and followers past it reload"
                    );
                    Ok(Timeline::Moved(token.epoch))
                }
            },
        )?;
        if matches!(looked, Timeline::First | Timeline::Moved(_)) {
            self.make_holds(conn)?;
            self.settled_as_raised();
        }
        Ok(looked)
    }

    /// What the raise made here passed by, held (M2 4.2 step 5): each
    /// partition short of its last move's close. Kept where its session is
    /// lost, and made before any look settles.
    fn make_holds(&self, conn: &mut Connection) -> Result<()> {
        let Some(by) = self.fence.holds_owed() else {
            return Ok(());
        };
        let made = self.hold_short(conn, &by);
        match &made {
            Ok(()) => self.fence.holds_made(),
            Err(_) => self.watch.unsettled(),
        }
        made
    }

    /// The watch settled on the identity this writer's raise here was made
    /// good on, its holds made. Where a later take is held here since,
    /// nothing is: the next connection looks.
    fn settled_as_raised(&self) {
        if let (_, Some(good_on)) = self.fence.pair() {
            self.watch.settled(&good_on);
        }
    }

    /// Raise `by`, a take not raised here yet, or the one held here since,
    /// where the seat was taken again for another of its databases (M2 4.6):
    /// that one as a look raises it. So is this one where a look raised it
    /// here already, or one was sent and not answered: on another timeline
    /// since, or its raise lost, the seat is taken again, and one token is
    /// never raised twice (4.6). One passed by a later take of this member's
    /// own is not raised: the look takes the seat again. No look runs beside it
    /// ([`meridian_changes::timeline::Watch::alone`]), which would raise the
    /// same take, or a later one, between what is read here and the raise.
    /// Whether it is raised; refused as fenced where another's is above it.
    pub fn raise_held(&self, by: &TookOver) -> Result<bool> {
        // The connection first: every writer waiting for a look holds one.
        let mut conn = self.pool.get().map_err(unavailable)?;
        let alone = self.watch.alone();
        if self.fence.unraised(by) {
            self.fence.hold_taken(by);
            return self.take_over_on(&mut conn, by).map(|_| true);
        }
        drop(alone);
        if let Timeline::NotMine(above) = self.follow_on(&mut conn)? {
            return Err(StoreError::Unavailable(meridian_changes::passed_by(above)));
        }
        Ok(self.fence.presented_seat().1.is_some())
    }

    /// The raise of `by`, held already, on `conn`.
    pub(super) fn take_over_on(&self, conn: &mut Connection, by: &TookOver) -> Result<u64> {
        // A partition switched into this group and opened here since the
        // record answered the take: learnt before the raise, as a look
        // learns it (M2 7.1), and raised past.
        if by.token.is_some() {
            self.learn_above(conn)?;
        }
        let by = &self.fence.with_learnt(by.clone(), self.groups.mine());
        let unanswered = self.placed_away(&mut **conn, by)?;
        let (token, identity) = transaction::write(conn, unavailable, |tx| {
            // A deposed writer stopped mid-entry holds the head row it took.
            if self.groups.several() {
                // Only its own group's deposed writer: another group's sessions
                // hold their own partitions, never this group's.
                end_deposed_holders(tx, self.groups).map_err(unavailable)?;
            } else {
                meridian_changes::end_deposed_writers(&mut **tx, &["book_partition_head"])
                    .map_err(unavailable)?;
            }
            let here = self.database_number();
            let raised = raise(tx, by, &unanswered, self.groups, self.retakes_as, here)
                .map_err(unavailable)?;
            self.fence.raise_sent(raised.0, &raised.1);
            Ok(raised)
        })?;
        // With the identity it was made good on, and a token per item, as
        // the record answered them (M2 2.3, 4.6). As after a look's raise,
        // nothing is settled before its holds are made.
        self.watch.unsettled();
        self.fence.adopt_raised(by, token, identity);
        self.fence.owe_holds(token, unanswered.with(by));
        self.make_holds(conn)?;
        self.settled_as_raised();
        Ok(token.epoch)
    }

    /// Learn, from the record, each open head this group owns here above
    /// the token held for it (M2 7.1: the refreshed map is the learn): one
    /// a move opened in this database since the take, before the writer
    /// raises its other heads here, at a look or at the take itself. One
    /// that is not this writer's to learn stays unlearnt, and refuses the
    /// raise as another's.
    pub(super) fn learn_above(&self, conn: &mut Connection) -> Result<()> {
        if !self.looks_up_in_record() {
            return Ok(());
        }
        let heads = conn
            .query(
                "SELECT partition, writer_group, generation, epoch FROM book_partition_head
                  WHERE state = 'open' ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?;
        for head in heads.iter().filter(|head| owned_in_row(self.groups, head)) {
            let partition: String = head.get(0);
            let held = meridian_changes::captured::stored(head.get(2), head.get(3));
            if held <= self.fence.token_of(&partition) {
                continue;
            }
            let row = self.row_in_record(&partition);
            if let Some(row) = row.map_err(StoreError::at_a_raise)? {
                let mine = self.mine_to_learn(&partition, &row);
                if mine.map_err(StoreError::at_a_raise)? {
                    self.fence.learn(&partition, row.token, row.database);
                }
            }
        }
        Ok(())
    }

    /// Take the seat over at a start whose group's row was not made good on
    /// the identity its database has now (M2 4.6, "a start"): through the
    /// record where this process's writer holds its seat there.
    pub(super) fn start_on_a_new_timeline(&self) -> Result<u64> {
        let mut by: TookOver = by_this_member(meridian_changes::timeline::DATABASE_TIMELINE);
        if let Some(retake) = meridian_changes::seat::retake_of(self.retakes_as) {
            let taken = retake(&by, 0).map_err(|why| {
                StoreError::Unavailable(format!(
                    "{}: {why}",
                    meridian_changes::timeline::NOT_RETAKEN
                ))
            })?;
            by.token = Some(taken.token);
            by.items = taken.items;
        }
        crate::store::Store::take_over(self, &by)
    }
}
