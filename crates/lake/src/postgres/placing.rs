//! A new lake dataset placed in the ownership record before its first
//! write (M2 10.7, amended: DL 2026-12-20, "CONSENSUS: rows 4d L9"): the
//! writer reads the record's count, computes the dataset's rendezvous owner
//! over it, and inserts the dataset's row only where that owner is its own
//! group, under its own seat; another group's dataset is answered "not the
//! owner", naming that group. The row first, then the head, made at the
//! generation the insert answered (3.3, N1) by the write's own
//! transaction: a crash between the two is finished by the next write,
//! which finds the row naming its group. No lake transaction is held
//! across the record's calls (pooler-safe). With one writer group it is
//! placed the same way (2.1, 6.1; DL 2026-12-22, ruling 1(b)). The record
//! is asked too where a raise, or a write to a range held or held above its
//! writer's token, goes by what it says.

use std::sync::Arc;

use meridian_changes::as_read::in_time;
use meridian_changes::assignment::{self, Assigned, Change, Item, NotSet, Seated};
use meridian_changes::generation::Unread;
use meridian_changes::reach::{out_of_reach, Reach};
use meridian_changes::seat::{silent, silent_where_cancelled, Now, Seat};
use meridian_changes::token::Token;

use super::*;
use crate::partition_moves::OpenRecord;

/// The ownership record a writer places its new datasets through, and its
/// own seat in it as held at each ask.
pub(super) struct Placing {
    pub(super) open: Arc<OpenRecord>,
    pub(super) seated: Arc<Seated>,
    /// What this member does not reach.
    reach: Reach,
    /// The record's row of each held range as it last answered before a
    /// write ([`PostgresStore::ask_held`]): what that write is compared
    /// with under the dataset's lock, the record not read there.
    answered: std::sync::Mutex<BTreeMap<String, Option<Assigned>>>,
}

/// How the pin opens the session it reads the record's rows on
/// ([`PostgresStore::names_through_record`]): one refused for a right its
/// login lacks told by its type.
pub type OpenByType = dyn Fn() -> std::result::Result<postgres::Client, Unread> + Send + Sync;

/// The open ranges here naming a writer's group that its raise passes by,
/// each with the words it is held unserved with: placed by the record in
/// another group (`Ok`), as one past the count short of its last move's close
/// is, or to be asked of again (`Err`), placed in another
/// of this group's databases or a split's child the record did not answer
/// for.
pub(super) type Away = BTreeMap<String, std::result::Result<String, String>>;

/// What refuses `item`'s write alone where the record does not answer for
/// it: to be asked again, naming the control database and the item.
fn unlearnt(item: &str, words: String) -> StoreError {
    StoreError::RecordUnread(format!(
        "{item}'s token is not learnt: the control database's row of it cannot be read \
         ({words}): ask again"
    ))
}

/// `refused` where the record did not answer: the same words, and marked to
/// be asked again where its write was routed.
fn unread(refused: StoreError) -> StoreError {
    match refused {
        StoreError::Unavailable(words) => StoreError::RecordUnread(words),
        refused => refused,
    }
}

/// The record's store name for the lake's items.
pub(super) const LAKE: &str = "lake";

impl PostgresStore {
    /// Each of a writer's `stores` given the ownership record its member
    /// moves items through ([`Self::places_through_record`]), whatever the
    /// count of its groups; none where no record is named to it.
    pub fn all_through_record(
        stores: &[Arc<PostgresStore>],
        record: Option<(Arc<OpenRecord>, Arc<Seated>)>,
    ) {
        let Some((open, seated)) = record else {
            return;
        };
        for store in stores {
            store.places_through_record(Arc::clone(&open), Arc::clone(&seated));
        }
    }

    /// Each new dataset this writer is asked to write placed first in the
    /// ownership record `open` makes sessions on, under this writer's seat
    /// as `seated` answers it at each ask (M2 10.7; L9), and each range it
    /// splits split there ([`super::split`]). Set once. Its raises ask the
    /// record of what the take did not name ([`Self::placed_away`]).
    pub fn places_through_record(&self, open: Arc<OpenRecord>, seated: Arc<Seated>) {
        let _ = self.placing.set(Placing {
            open,
            seated,
            reach: Reach::new(LAKE),
            answered: Default::default(),
        });
    }

    /// The record followed for what this member does not reach
    /// ([`meridian_changes::reach`]): as it starts and every few seconds.
    /// Nothing where no record is wired.
    pub fn look_out_of_reach(&self) -> std::result::Result<(), String> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let mut client = (placing.open)()?;
        placing.reach.look(&mut client, self.databases).map(|_| ())
    }

    /// Refused where one of the ranges `of` names is in a database this
    /// member does not run, by the record as last followed: never answered
    /// without it, nor from what a move left of it here.
    pub(super) fn reaches(&self, of: impl Fn(&str) -> bool) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let out = placing
            .reach
            .out(|| (placing.open)(), self.databases)
            .map_err(|failed| {
                StoreError::Unavailable(format!(
                    "where the lake's ranges are could not be read: {}: ask again",
                    silent(&failed)
                ))
            })?;
        match out.refuses_among(of) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for a write to `partition`: by what is known, never
    /// asking the record ([`Reach::known`]).
    pub(super) fn writes_reach(&self, partition: &str) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        match known.and_then(|out| out.refuses(partition)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for every range of `datasets`.
    pub(super) fn reaches_all_of(&self, datasets: &[String]) -> Result<()> {
        self.reaches(|item| {
            datasets
                .iter()
                .any(|dataset| crate::range::is_of(item, dataset))
        })
    }

    /// The ownership record this store's member reads where its items are
    /// (M2 2.3, the feed; 5 rules 2 to 4), where it is wired: the one its
    /// new datasets are placed through.
    pub(crate) fn record_open(&self) -> Option<Arc<OpenRecord>> {
        self.placing.get().map(|placing| Arc::clone(&placing.open))
    }

    /// The pin's read of the record ([`Self::named_by_record`]) made on
    /// sessions `open` makes, in place of the placing's: the same sessions
    /// in a binary, one refused for a right its login lacks told by its
    /// type. Set once.
    pub fn names_through_record(&self, open: Arc<OpenByType>) {
        let _ = self.naming.set(open);
    }

    /// The writer group the record's row names for each of the lake's
    /// items -- under a move, its source's, which owns it until the switch
    /// (M2 4.2) -- in one statement; none where no record is wired. Nothing
    /// is named by a record not read. A session not opened, or
    /// not passed by its look, is refused naming the control database's
    /// silence, and so is a read that ran past its timeout; one refused for a right its login lacks (SQLSTATE
    /// 42501, by its type where [`Self::names_through_record`] is wired) is
    /// never called silence: its words are the server's, its code kept,
    /// naming the right (the take-over's rule B as re-ruled, condition 2;
    /// CTO 2026-12-24). A read refused so keeps the server's words too.
    pub(super) fn named_by_record(&self) -> Result<Option<BTreeMap<String, u32>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "the lake's unnamed ranges are not named their writer groups: the ownership \
                 record's rows of them cannot be read ({words}): nothing is pinned"
            ))
        };
        let opened = match self.naming.get() {
            Some(open) => open(),
            None => (placing.open)().map_err(Unread::Failed),
        };
        let mut client = opened.map_err(|failed| match failed {
            Unread::NoRight(words) => unread(format!(
                "this login lacks a right the read needs, which its grant gives: {words}"
            )),
            Unread::Failed(words) => unread(silent(&words)),
        })?;
        let rows = rows_of_all(&mut client).map_err(unread)?;
        Ok(Some(
            rows.into_iter()
                .map(|(item, row)| (item, row.writer_group))
                .collect(),
        ))
    }

    /// Each of `datasets` not yet begun in this database placed in the
    /// record, before the write's transaction, on `conn` with none open;
    /// and any split of theirs owed there made first.
    pub(super) fn placed_first(&self, conn: &mut Connection, datasets: &[&str]) -> Result<()> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        for dataset in datasets {
            self.writes_reach(dataset)?;
        }
        self.finish_owed_splits(conn, datasets);
        for dataset in datasets {
            if self
                .placed
                .lock()
                .expect("placed poisoned")
                .contains_key(*dataset)
            {
                continue;
            }
            // Begun in this database already: placed by the record's seed,
            // or by an earlier write.
            let begun = conn
                .query_opt(
                    "SELECT 1 FROM lake_partition WHERE dataset = $1",
                    &[dataset],
                )
                .map_err(unavailable)?
                .is_some();
            let token = if begun {
                None
            } else {
                Some(self.place(placing, dataset)?)
            };
            self.placed
                .lock()
                .expect("placed poisoned")
                .insert(dataset.to_string(), token);
        }
        Ok(())
    }

    /// The token a dataset with no head here was placed under, where the
    /// writer places through the record: its head is made at its
    /// generation, epoch 0 (N1), and raised by the commit's compare. None
    /// where nothing is placed here: no record, or a split's child. A child's head is made by its split beside its
    /// parent's, under the parent's token, and its row in the record by that
    /// split too ([`super::split`]): it is never placed here.
    pub(super) fn placed_at(&self, partition: &str) -> Result<Option<Token>> {
        if self.placing.get().is_none() || crate::range::dataset_of(partition) != partition {
            return Ok(None);
        }
        let mut placed = self.placed.lock().expect("placed poisoned");
        match placed.get(partition).copied() {
            Some(Some(token)) => Ok(Some(token)),
            _ => {
                placed.remove(partition);
                Err(StoreError::Unavailable(format!(
                    "dataset {partition} is not placed in the ownership record yet: ask again"
                )))
            }
        }
    }

    /// Whether the ownership record's own answer places `partition` in this
    /// database under this writer: in the take it holds, or as it placed the
    /// dataset since.
    pub fn recorded_here(&self, partition: &str) -> bool {
        self.fence.placed_in(partition) == Some(self.database)
            || matches!(
                self.placed.lock().expect("placed poisoned").get(partition),
                Some(Some(_))
            )
    }

    /// `dataset` placed again at its next write: its head was not made
    /// under the token it was placed under (M2 3.3 N1), which the record
    /// answers no more.
    pub(super) fn unplace(&self, dataset: &str) {
        self.placed.lock().expect("placed poisoned").remove(dataset);
    }

    /// The database the record names for `item`, as this writer's take, or
    /// what it placed or learnt since, answered it
    /// ([`meridian_changes::Fence::placed_in`]).
    pub fn placed_in(&self, item: &str) -> Option<u32> {
        self.fence.placed_in(item)
    }

    /// Each open range here naming this writer's group that the take `by`
    /// did not answer and the record places in another group or database,
    /// naming where: as the book's (`placed_away`). One the record holds no
    /// row of is raised with the rest, but where its split was lost here
    /// ([`Self::split_lost`]), and one it places in a group past the
    /// count, but where it is short of its last move's close. Where the record does not answer,
    /// refused, nothing raised -- but for a split's child, which no take
    /// names where it was split after the seed: that child alone is passed
    /// by, and the rest raised and served (M2 6.2, E3; DL 2026-12-23). It is
    /// asked of before its next write ([`Self::ask_held`]), never raised
    /// unasked: a child the seed gave a row moves on its own, and a failover
    /// brings its old row back.
    // INTERIM(v32): a lake with one writer group whose ownership record is in a separate database can't bring up or fail over its writer while that database is silent; where the record is in the lake's only database nothing changes; until M2 4.1 states it as the design's limit
    // INTERIM(v32): a split's child passed by here while the ownership record is silent is raised at its next write alone, so one not written again keeps the token before this take on the database's new timeline; until each child has a row of its own in the record, which a take answers
    pub(super) fn placed_away(
        &self,
        client: &mut impl GenericClient,
        by: &meridian_changes::TookOver,
    ) -> Result<Away> {
        let mut away = Away::new();
        let Some(placing) = self.placing.get().filter(|_| by.token.is_some()) else {
            return Ok(away);
        };
        let unanswered: Vec<(String, u64)> = client
            .query(
                // One a split closed is no item and admits no write (M2
                // 2.2; `heads_in`): the seed gave it no row.
                "SELECT dataset, writer_group, head FROM lake_partition
                  WHERE state = 'open' AND closed_at IS NULL ORDER BY dataset",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .filter(|head| owned_in_row(self.groups, head))
            .map(|head| {
                (
                    head.get::<_, String>(0),
                    head.get::<_, i64>(2).max(0) as u64,
                )
            })
            .filter(|(range, _)| !by.answers(range))
            .collect();
        if unanswered.is_empty() {
            return Ok(away);
        }
        let unread = |words: String| {
            StoreError::Unavailable(format!(
                "the ownership record's rows of the ranges this writer's take did not answer \
                 cannot be read ({words}): nothing is raised"
            ))
        };
        // Asked no more once it has not answered: each ask waits as long.
        // INTERIM(v33): this look's session with the ownership record is opened with no bound of its own, so where the record's server takes the connection and never answers, the look, and a write that waits on it, is held for as long as that lasts (seen with a test's opener; the shipped one by reading); ended by the proposal for M2 4.1.1(d), which bounds a take on such a server
        let mut record = (placing.open)().map_err(|failed| silent(&failed));
        // One group's take names no dataset begun since the seed, which may
        // be every one: their rows are read together.
        let mut all = match &mut record {
            Ok(client) if !self.groups.several() => Some(rows_of_all(client)),
            _ => None,
        };
        let (mine, count) = (self.groups.mine(), self.groups.count());
        for (range, head) in unanswered {
            let item = Item {
                store: LAKE.into(),
                item: range,
            };
            let row = match (&all, &mut record) {
                (Some(Ok(rows)), _) => Ok(rows.get(&item.item).cloned()),
                (Some(Err(words)), _) => Err(words.clone()),
                (None, Ok(client)) => {
                    assignment::now(client, &item).map_err(silent_where_cancelled)
                }
                (None, Err(words)) => Err(words.clone()),
            };
            // No row of it: every row is read, once, for a range split from
            // it, whichever writer that is with.
            if let (Ok(None), None, Ok(client)) = (&row, &all, &mut record) {
                all = Some(rows_of_all(client));
            }
            let row = match &all {
                Some(Err(words)) => Err(words.clone()),
                _ => row,
            };
            match row {
                Ok(Some(row)) if row.placed_away(mine, count, self.database) => {
                    let words = elsewhere(&item.item, &row);
                    let held = match row.names_another(mine, count) {
                        true => Ok(words),
                        false => Err(words),
                    };
                    away.insert(item.item, held);
                }
                // Past the count, short of its last move's close: served by
                // no group, as one the take answered (`raise`).
                Ok(Some(row)) if row.writer_group >= count => {
                    let short = row.short_of_close(&item.item, &self.named_here(), head);
                    away.extend(short.map(|words| (item.item, Ok(words))));
                }
                // Split, and the split lost here: its ranges are the
                // record's.
                Ok(None) => {
                    let rows = all.iter().flatten().flatten();
                    let lost = self.split_lost(&item.item, rows, |range| {
                        let sql = "SELECT 1 FROM lake_partition WHERE dataset = $1";
                        let held = client.query_opt(sql, &[&range]);
                        Ok(held.map_err(unavailable)?.is_some())
                    })?;
                    away.extend(lost.map(|words| (item.item, Ok(words))));
                }
                Ok(Some(_)) => {}
                Err(words) if crate::range::dataset_of(&item.item) != item.item => {
                    let held = not_asked(&item.item, &words);
                    away.insert(item.item, Err(held));
                    record = Err(words);
                }
                Err(words) => return Err(unread(words)),
            }
        }
        Ok(away)
    }

    /// Each range of `away` held unserved by this writer: its row here is
    /// below the token this writer took, and a commit would raise it (M2
    /// 3.3, higher). Until it is opened here again, a write finds it placed
    /// here ([`Self::ask_held`]), or this writer's next raise.
    pub(super) fn hold_away(&self, away: &Away) {
        for (range, held) in away {
            let (Ok(words) | Err(words)) = held;
            tracing::warn!(range, %words, "a range open here is not raised");
            self.fence
                .hold_as_recorded(range, words.clone(), held.is_ok());
        }
    }

    /// `item`'s token learnt from the record's row for it, where this
    /// writer finds its head held above the token it holds for it (M2 2.3:
    /// a token per item, from the record; 4.2 step 5; 7.1: the refreshed
    /// map is the learn; DL 2026-12-20, ruling A): a range moved into this
    /// writer's group, its head opened under the switch's token. Four
    /// ways:
    ///
    /// - **Learnt** where the row names this writer's group and this
    ///   database -- open, or moving from here: its source's under its
    ///   unchanged token until the let-go (4.2 steps 1 and 2), which every
    ///   caller reads under the head's lock before it compares -- and this
    ///   member still holds its group's seat at the
    ///   token it took it under, read after the row: read before a later
    ///   take of the seat, the row's token is this seat's or a move's; read
    ///   after one, the seat names the later take, and a writer deposed
    ///   never learns its successor's token.
    /// - **Refused** -- nothing learnt, and the head decides as before --
    ///   where the record is not wired, holds no row of it, or its row
    ///   names another group or database, or a seat another holds.
    /// - **Asked again** where the seat is this same member's at another
    ///   token than the one it holds: its own later take, made for another
    ///   of its databases, deposes nobody (4.1 step 4). Never compared, and
    ///   the look comes forward and takes the seat again (4.6).
    /// - **Not read** where the record does not answer: that item's write
    ///   alone is refused, to be asked again, naming the control database
    ///   and the item -- never compared, so never fenced, and its writer
    ///   never steps down (M2 6.1, "commits and reads go on under the
    ///   tokens members hold"; 4.1; section 5 rule 8; T12).
    ///
    /// The record's row for it is its own, else that of the nearest range it
    /// was split from ([`crate::range::lineage`]): while its split is owed
    /// there ([`super::split`]) a child has none, and stays with its
    /// parent's group under the token its head was at (section 6.1).
    ///
    /// The book's writer learns the same way.
    pub(super) fn learn_from_record(&self, item: &str) -> Result<()> {
        if let Some((row, seat)) = self.row_in_record(item)? {
            self.learnt(item, &row, seat)?;
        }
        Ok(())
    }

    /// The record's row for `item` or the nearest range it was split from,
    /// and this group's seat read after it ([`Self::placed_now`]); none where
    /// no record is wired or it holds none.
    pub(super) fn row_in_record(&self, item: &str) -> Result<Option<(Assigned, SeatRead)>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let (row, seat) = self
            .placed_now(placing, &lakes(item))
            .map_err(|failed| unlearnt(item, failed))?;
        Ok(row.map(|row| (row, seat)))
    }

    /// Whether `row`, with `seat` read after it, is this writer's to learn
    /// ([`Self::learn_from_record`]), and then learnt.
    pub(super) fn learnt(&self, item: &str, row: &Assigned, seat: SeatRead) -> Result<bool> {
        let mine = self.groups.mine();
        if row.writer_group != mine || row.database != Some(self.database) {
            return Ok(false);
        }
        let Some(seated) = self.placing.get().and_then(|placing| (placing.seated)()) else {
            return Ok(false);
        };
        let seat = seat.map_err(|failed| unlearnt(item, failed))?;
        if !self.still_seated(&seat, item, &seated)? {
            return Ok(false);
        }
        self.fence.learn(item, row.token, row.database);
        self.groups.assign(item, Some(mine));
        Ok(true)
    }

    /// Whether this member still holds its group's seat at the token it took
    /// it under, as `seated` says it. One that reads the seat is another
    /// member's steps down, as one refused at the head does (M2 3.4).
    /// Refused, to be asked again, where the
    /// record holds it as this same member's at another: its own later take,
    /// its answer lost. The next look takes the seat again (M2 4.6).
    fn still_seated(&self, now: &Now, item: &str, seated: &assignment::Mover) -> Result<bool> {
        if now.holder.as_deref() != Some(seated.holder.as_str()) {
            return Ok(meridian_changes::owning::still_seated(seated, now));
        }
        if (now.generation, now.epoch) != (seated.seat.generation, seated.seat.epoch) {
            self.fence.seat_found_at(Token {
                generation: now.generation,
                epoch: now.epoch,
            });
            self.watch.unsettled();
            return Err(StoreError::RecordUnread(
                meridian_changes::seat::held_since(item, &self.its_seat(), now),
            ));
        }
        Ok(true)
    }

    /// Whether `now`, this group's seat as read, is another member's
    /// ([`Self::still_seated`]): never where this member knows none of its
    /// own.
    pub(super) fn seat_lost(&self, item: &str, now: &Now) -> Result<bool> {
        match self.placing.get().and_then(|placing| (placing.seated)()) {
            Some(seated) => Ok(!self.still_seated(now, item, &seated)?),
            None => Ok(false),
        }
    }

    /// Before the transaction of a write to `dataset` of rows with `anchors`:
    /// each range they go to that this writer holds as the record had it at
    /// its raise, asked of the record again ([`Self::ask_held`]). Nothing is
    /// read, `anchors` included, where nothing is held.
    pub(super) fn asked_first(
        &self,
        dataset: &str,
        anchors: impl FnOnce() -> Result<std::collections::BTreeSet<u16>>,
    ) -> Result<()> {
        let held = self.held_ranges(dataset);
        if held.is_empty() {
            return Ok(());
        }
        let anchors = anchors()?;
        for range in held {
            let (_, lo, hi) = crate::range::parse(&range);
            if anchors.range(lo..=hi).next().is_some() {
                self.ask_held(&range)?;
            }
        }
        Ok(())
    }

    /// The `children` of `parent`'s split held as it is: named to its group
    /// `named` (section 6.1), in its database, and at the token learnt for it
    /// where that is above the seat's, which each child's head was made at:
    /// the record answers the same for a child once it holds the split, so
    /// none is asked for.
    pub(super) fn held_as_their_parent(
        &self,
        parent: &str,
        children: &[String],
        named: Option<u32>,
    ) {
        let token = self.fence.token_of(parent);
        let database = self.fence.placed_in(parent);
        for child in children {
            self.groups.assign(child, named);
            if token > self.fence.token() {
                self.fence.learn(child, token, database);
            } else if let Some(database) = database {
                self.fence.place(child, database);
            }
        }
    }

    /// The anchors a transaction recording `rows` of `dataset` places them
    /// by, for [`Self::asked_first`]: each key's as it is held, by the look
    /// that transaction makes, whichever subject the row names. Its own look,
    /// not [`crate::service::anchors_of_rows`], as it guards the transaction:
    /// a key not held goes by each subject it is sent under, where the
    /// transaction goes by the first, so it asks of more ranges, never fewer.
    pub(super) fn recorded_by<'a>(
        &self,
        dataset: &str,
        rows: impl Iterator<Item = &'a Observation> + Clone,
    ) -> Result<std::collections::BTreeSet<u16>> {
        let mut conn = self.conn()?;
        let from_latest = self.latest_all(&mut *conn)?;
        let latest = latest_of_each(&mut *conn, dataset, rows.clone(), from_latest)?;
        Ok(rows
            .map(|row| {
                latest
                    .get(&key_of(row))
                    .map_or_else(|| crate::range::hash(row.subject()), |held| held.anchor)
            })
            .collect())
    }

    /// The ranges of `dataset` this writer holds as the record had them.
    pub(super) fn held_ranges(&self, dataset: &str) -> Vec<String> {
        let mut held = self.fence.held_as_recorded();
        held.retain(|range| crate::range::is_of(range, dataset));
        held
    }

    /// `item`, where it is held as the record had it at this writer's raise,
    /// asked of the record again, with no lock, no transaction and no
    /// connection to this database held meanwhile (M2 2.3; 3.3): its mover,
    /// in another process, may have copied it again or moved it back since.
    /// Refused where the record does not answer. Else its write goes on, and
    /// is answered by the range's row where that names another writer, or by
    /// [`Self::served_now`]. Another group's by the record and by its row
    /// here, it is not this writer's to hold: the hold ends.
    pub(super) fn ask_held(&self, item: &str) -> Result<()> {
        if self.placing.get().is_none() || !self.fence.is_held_as_recorded(item) {
            return Ok(());
        }
        let row = self.recorded_row(item).map_err(|unread| {
            self.fence.ask_again(item, unread.clone());
            StoreError::RecordUnread(unread)
        })?;
        if row.is_none() {
            if let Some(words) = self.split_lost_now(item)? {
                self.fence.record_answered(item, Err(words));
                return Ok(());
            }
        }
        let (mine, count) = (self.groups.mine(), self.groups.count());
        if let Some(placing) = self.placing.get() {
            let mut answered = placing.answered.lock().expect("answers poisoned");
            answered.insert(item.to_string(), row.clone());
        }
        let away = row.filter(|row| row.placed_away(mine, count, self.database));
        let given = away
            .as_ref()
            .filter(|row| row.moving_to.is_none() && row.writer_group != mine)
            .map(|row| row.writer_group);
        if let (Some(group), Err(words)) = (given, self.fence.serves(item)) {
            if self
                .range_tip(item)?
                .is_some_and(|tip| tip.writer_group == Some(group))
            {
                self.fence
                    .serve_held_for(&BTreeMap::from([(item.to_string(), words)]));
                return Ok(());
            }
        }
        match away {
            None => self.fence.record_answered(item, Ok(())),
            Some(row) if row.names_another(mine, count) => {
                self.fence.record_answered(item, Err(elsewhere(item, &row)))
            }
            Some(row) => self.fence.ask_again(item, elsewhere(item, &row)),
        }
        Ok(())
    }

    /// The words `item`, open here and in no row of the record, is held
    /// with where one of `rows`, the record's, is a range it was split into,
    /// whichever writer group and database that is with, and this database
    /// holds no row of it by `held`: a restore to before the split, whose
    /// record names the split's ranges and not the one they came of. What it
    /// held is reconciled, never written on beside them nor split again (M2
    /// 2.3; 4.7 step 5; DL 2026-12-24 23:16, 2; 2026-12-25 02:12, 1).
    // INTERIM(v32): a range split after the point its database is restored to is held unserved, with every row it holds, by the first take of its writer group, wherever the record places the split's ranges, and its split is never made again from the record, until a restore's reconcile (M2 4.7)
    fn split_lost<'a>(
        &self,
        item: &str,
        rows: impl Iterator<Item = (&'a String, &'a Assigned)>,
        mut held: impl FnMut(&str) -> Result<bool>,
    ) -> Result<Option<String>> {
        let of_it = rows
            .filter(|(range, _)| *range != item)
            .filter(|(range, _)| crate::range::lineage(range).iter().any(|of| of == item));
        for (range, row) in of_it {
            if !held(range)? {
                let database = row
                    .database
                    .map_or_else(|| "no database".into(), |d| format!("lake database {d}"));
                return Ok(Some(meridian_changes::not_served(
                    item,
                    &format!(
                        "the ownership record places {range}, split from it, in writer group {} \
                         in {database}, and {} holds no row of it: the split was lost there, and \
                         it is served again once that database is reconciled with the record",
                        row.writer_group,
                        self.named_here()
                    ),
                )));
            }
        }
        Ok(None)
    }

    /// [`Self::split_lost`] of `item`, held so, by the record's rows now.
    /// Refused, the hold kept, where they cannot be read.
    fn split_lost_now(&self, item: &str) -> Result<Option<String>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let open = Arc::clone(&placing.open);
        let rows = in_time(move || rows_of_all(&mut open().map_err(|failed| silent(&failed))?));
        let rows = rows.map_err(|words| {
            let unread = format!("{item}'s split cannot be read ({words}): ask again");
            self.fence.ask_again(item, unread.clone());
            StoreError::RecordUnread(unread)
        })?;
        self.split_lost(item, rows.iter(), |range| {
            Ok(self.range_tip(range)?.is_some())
        })
    }

    /// Refused where this writer holds `item` and does not serve it (M2
    /// 4.1, the new owner's side, per item; E3). One held as the record had
    /// it, which the record has answered since ([`Self::ask_held`]), is
    /// compared with its row in `tx`: served from here where neither holds
    /// it any more. Any other is refused from memory: nothing is waited for
    /// under the locks `tx` holds.
    pub(super) fn served_now(&self, tx: &mut Transaction<'_>, item: &str) -> Result<()> {
        let Err(words) = self.fence.serves(item) else {
            return Ok(());
        };
        if !self.fence.is_record_answered(item) {
            // Held since a database did not answer the take, its own words
            // say so, and the write is tried where that one answers now
            // (`Spread::routed`); else the record has not answered for it.
            return Err(match self.held_unserved(item, words) {
                StoreError::Unavailable(words) if !meridian_changes::is_not_served(&words) => {
                    StoreError::RecordUnread(words)
                }
                held => held,
            });
        }
        // The answer read before the lock: the record places the range
        // elsewhere only after its row here is let go, which `tx` sees.
        let answered = self.placing.get().and_then(|placing| {
            let answered = placing.answered.lock().expect("answers poisoned");
            answered.get(item).cloned()
        });
        match answered {
            Some(row) => self.admitted_as(tx, item, row)?,
            None => return Err(StoreError::Unavailable(words)),
        }
        self.fence
            .serve_held_for(&BTreeMap::from([(item.to_string(), words)]));
        self.fence
            .serves(item)
            .map_err(|words| self.held_unserved(item, words))
    }

    /// What refuses a write to `item`, held unserved with `words`: told
    /// apart by its hold, never by them. One held since with others is not
    /// known, so to be asked again.
    fn held_unserved(&self, item: &str, words: String) -> StoreError {
        if self.fence.is_stated(item, &words) {
            StoreError::Unserved(words)
        } else {
            StoreError::Unavailable(words)
        }
    }

    /// The record's row for `item`; none where it holds none, or no record
    /// is wired. An error in the words to refuse with where it does not
    /// answer.
    fn recorded_row(&self, item: &str) -> std::result::Result<Option<Assigned>, String> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let unread = |words: String| {
            format!(
                "{item}'s row in the control database cannot be read ({words}): not raised, ask \
                 again"
            )
        };
        let (open, named) = (Arc::clone(&placing.open), lakes(item));
        in_time(move || {
            let mut record = open().map_err(|failed| silent(&failed))?;
            assignment::now(&mut record, &named).map_err(silent_where_cancelled)
        })
        .map_err(unread)
    }

    /// This writer's group's seat.
    fn its_seat(&self) -> Seat {
        Seat {
            store: LAKE.into(),
            writer_group: self.groups.mine(),
            writer_groups: self.groups.count(),
        }
    }

    /// The record's row for `item`, else for the nearest range it was split
    /// from ([`crate::range::lineage`]), and this group's seat read after it,
    /// all in one deadline ([`in_time`]). The seat's own failure is its
    /// own: a row that decides alone needs no seat.
    fn placed_now(&self, placing: &Placing, item: &Item) -> std::result::Result<Read, String> {
        let (open, seat, item) = (Arc::clone(&placing.open), self.its_seat(), item.clone());
        in_time(move || {
            let mut client = open().map_err(|failed| silent(&failed))?;
            let mut row = None;
            for named in crate::range::lineage(&item.item) {
                row =
                    assignment::now(&mut client, &lakes(&named)).map_err(silent_where_cancelled)?;
                if row.is_some() {
                    break;
                }
            }
            let seat = meridian_changes::seat::now(&mut client, &seat);
            Ok((row, seat.map_err(silent_where_cancelled)))
        })
    }

    /// Refused, with nothing raised, where the record places the open range
    /// `item`, its head below this writer's token for it, elsewhere, or where
    /// it is behind the sequence its last move closed at: this writer's
    /// raise passed it by, or a failover brought it back (M2 2.2; 4.2 step
    /// 5; 4.6). A record that does not answer refuses that write alone, to
    /// be asked again. One the record holds no row of is raised, as a take
    /// raises it. Read under the row's lock in `tx`, at the first write to a
    /// head below its writer's token alone -- a dataset's first, made below
    /// it (3.3 N1), and one its writer's raise did not reach: every write
    /// after finds it at the token.
    pub(super) fn admitted_below(&self, tx: &mut Transaction<'_>, item: &str) -> Result<()> {
        let row = self.recorded_row(item).map_err(StoreError::RecordUnread)?;
        self.admitted_as(tx, item, row)
    }

    /// [`Self::admitted_below`], by the record's `row` for `item`.
    fn admitted_as(
        &self,
        tx: &mut Transaction<'_>,
        item: &str,
        row: Option<Assigned>,
    ) -> Result<()> {
        let Some(row) = row else {
            return Ok(());
        };
        let (mine, count) = (self.groups.mine(), self.groups.count());
        if row.placed_away(mine, count, self.database) {
            // In this writer's own other database, it is nobody else's to
            // record: asked again, never passed over by the stream.
            // INTERIM(v32): where a failover left a range short of its last move's close in the database the ownership record places it in, and another failover reopened its old row, further on, in another database of the same writer group, each write to it goes to the further one and is refused here, UNAVAILABLE naming the range and the record's database, and that group's stream stops behind it, until the range's mover has copied it again from the one other database holding it whole at that close, or, where not exactly one does or a database holds it past that close, until a person restores it
            let words = elsewhere(item, &row);
            return Err(match row.names_another(mine, count) {
                true => StoreError::Unserved(words),
                false => StoreError::Unavailable(words),
            });
        }
        if row.closed_sequence.is_none() {
            return Ok(());
        }
        let head: i64 = tx
            .query_one(
                "SELECT head FROM lake_partition WHERE dataset = $1",
                &[&item],
            )
            .map_err(unavailable)?
            .get(0);
        match row.short_of_close(item, &self.named_here(), head.max(0) as u64) {
            Some(words) => Err(StoreError::Unserved(words)),
            None => Ok(()),
        }
    }

    /// `dataset` placed: its row as the record holds it where there is one,
    /// else inserted for this group where the record's count makes it this
    /// group's; within the write's deadline, the record's calls each
    /// bounded by its session's statement timeout (6.4).
    fn place(&self, placing: &Placing, dataset: &str) -> Result<Token> {
        let begun_not = |words: String| {
            StoreError::Unavailable(format!("dataset {dataset} cannot be begun: {words}"))
        };
        // Within the write's own deadline (10.7): answered before it, as a
        // held write is ([`meridian_changes::moves::hold_now`]).
        if meridian_changes::moves::hold_now().is_zero() {
            return Err(begun_not(
                "the write's deadline is too near for the ownership record to place it: ask \
                 again"
                    .into(),
            ));
        }
        let item = lakes(dataset);
        let mine = self.groups.mine();
        let (held, seat) =
            (self.placed_now(placing, &item)).map_err(|why| unread(begun_not(why)))?;
        let assigned = match held {
            Some(assigned) => assigned,
            None => {
                // The owner over the record's count, never this member's
                // configured one (4.3 step 5).
                let seat = seat.map_err(|why| unread(begun_not(why)))?;
                let count = seat.writer_groups.ok_or_else(|| {
                    begun_not("the ownership record holds no count for the lake yet".into())
                })?;
                let owner = meridian_changes::groups::owner(dataset, count);
                if owner != mine {
                    // Handed here as its ranges' group, and no range here.
                    self.read_ranges_from_record(placing, dataset)?;
                    // INTERIM(v32): the lake's hand-on of a write of rows to a group with no range of its dataset here, marked for the bus to pass, until A2 (v32.2) has each write's asker address its owners.
                    meridian_bus::owners::hand_to(owner);
                    return Err(StoreError::NotOwned {
                        partition: dataset.to_string(),
                        group: owner,
                    });
                }
                self.insert(placing, &item, begun_not)?
            }
        };
        self.placed_here(dataset, &assigned)
    }

    /// The dataset's row inserted for this group in this database, under
    /// this writer's seat; on a refusal, the row the record holds read
    /// back: the winner's, where another took it first.
    fn insert(
        &self,
        placing: &Placing,
        item: &Item,
        begun_not: impl Fn(String) -> StoreError,
    ) -> Result<Assigned> {
        let dataset = item.item.as_str();
        let by = (placing.seated)()
            .ok_or_else(|| begun_not("this writer holds no seat in the ownership record".into()))?;
        meridian_changes::moves::points::reached("lake.place.assign", dataset)
            .map_err(StoreError::Unavailable)?;
        let change = Change::Assign {
            writer_group: self.groups.mine(),
            database: self.database,
        };
        match assignment::set(&*placing.open, item, &change, &by) {
            Ok(token) => {
                meridian_changes::moves::points::reached("lake.place.assigned", dataset)
                    .map_err(StoreError::Unavailable)?;
                Ok(Assigned {
                    writer_group: self.groups.mine(),
                    database: Some(self.database),
                    moving_to: None,
                    token,
                    closed_sequence: None,
                    // Its insert answers the token alone.
                    item_epoch: None,
                })
            }
            Err(NotSet::Failed(words)) => Err(unread(begun_not(words))),
            Err(NotSet::Refused(words)) => {
                let read = self.placed_now(placing, item);
                let (held, seat) = read.map_err(|why| unread(begun_not(why)))?;
                if let Some(held) = held {
                    return Ok(held);
                }
                let seat = seat.map_err(|why| unread(begun_not(why)))?;
                self.still_seated(&seat, dataset, &by)?;
                // Refused and still not there: split, its ranges held where
                // this member has not read them (DL 2026-12-22, follow-up 1).
                // Read now, so the write asked again goes to them.
                self.read_ranges_from_record(placing, dataset)?;
                Err(begun_not(format!("{words}: ask again")))
            }
        }
    }

    /// The writer group of each range of `dataset`, as the record names it,
    /// read into this member's view. Not read, the view is read again on its
    /// own timer. Refused where the record places a range with this writer
    /// in this database, which holds no row of it: the split it holds was
    /// lost here with its rows, and they are begun again by nothing (M2 4.7
    /// step 5; DL 2026-12-24 22:37, 1).
    fn read_ranges_from_record(&self, placing: &Placing, dataset: &str) -> Result<()> {
        let open = Arc::clone(&placing.open);
        let rows = in_time(move || {
            let mut client = open().map_err(|failed| silent(&failed))?;
            rows_of_all(&mut client)
        });
        let rows = match rows {
            Ok(rows) => rows,
            Err(failed) => {
                tracing::warn!(dataset, %failed, "a split dataset's ranges were not read again");
                return Ok(());
            }
        };
        let ranges = rows
            .into_iter()
            .filter(|(item, _)| item != dataset && crate::range::dataset_of(item) == dataset);
        let mut here = Vec::new();
        for (range, row) in ranges {
            self.groups.assign(&range, Some(row.writer_group));
            let mine = (self.groups.mine(), Some(self.database), None);
            if (row.writer_group, row.database, row.moving_to) == mine {
                here.push(range);
            }
        }
        for range in here {
            if self.range_tip(&range)?.is_none() {
                let words = format!(
                    "the ownership record places it in {}, which holds no row of it: its split \
                     was lost there, and it is served again once that database is reconciled \
                     with the record",
                    self.named_here()
                );
                return Err(StoreError::Unserved(meridian_changes::not_served(
                    &range, &words,
                )));
            }
        }
        Ok(())
    }

    /// The row the record holds of `dataset`, answered for this writer: its
    /// token where it names this group in this database; another group's,
    /// "not the owner" naming it; another database's, or one under a move,
    /// refused naming where. One a move closed was held here and its row is
    /// lost: held unserved and named, copied again and never begun again at
    /// 1 over the rows it had (M2 4.2 step 5).
    fn placed_here(&self, dataset: &str, assigned: &Assigned) -> Result<Token> {
        let mine = self.groups.mine();
        // Before its group, which the count may have left behind too.
        if let Some(database) = assigned.database.filter(|d| *d >= self.databases) {
            return Err(StoreError::Unavailable(out_of_reach(
                LAKE, dataset, database,
            )));
        }
        if assigned.writer_group != mine {
            self.groups.assign(dataset, Some(assigned.writer_group));
            meridian_bus::owners::hand_to(assigned.writer_group);
            return Err(StoreError::NotOwned {
                partition: dataset.to_string(),
                group: assigned.writer_group,
            });
        }
        // Routed there from now on ([`crate::spread::Spread::of`]).
        if let (Some(database), None) = (assigned.database, assigned.moving_to) {
            self.fence.place(dataset, database);
        }
        if assigned.database != Some(self.database) || assigned.moving_to.is_some() {
            return Err(StoreError::Unavailable(format!(
                "dataset {dataset} cannot be begun in the lake's database {}: the ownership \
                 record places it in database {}{}: ask again",
                self.database,
                assigned
                    .database
                    .map_or_else(|| "none".to_string(), |d| d.to_string()),
                if assigned.moving_to.is_some() {
                    ", under a move"
                } else {
                    ""
                }
            )));
        }
        self.groups.assign(dataset, Some(mine));
        if let Some(closed) = assigned.closed_sequence {
            return Err(self.not_at_the_close(dataset, closed, 0));
        }
        Ok(assigned.token)
    }
}

/// A row of the record, and a seat read after it.
type Read = (Option<Assigned>, SeatRead);

/// This writer's group's seat as the record held it, or the words of the
/// record's silence.
pub(super) type SeatRead = std::result::Result<Now, String>;

/// The record's row of each of the lake's items, in one statement. An error
/// in the words of its silence.
fn rows_of_all(
    record: &mut impl GenericClient,
) -> std::result::Result<BTreeMap<String, Assigned>, String> {
    let listed = assignment::list(record, LAKE, None).map_err(silent_where_cancelled)?;
    Ok(listed
        .items
        .into_iter()
        .map(|held| (held.item, held.assigned))
        .collect())
}

/// `item` of the lake, as the record names it.
fn lakes(item: &str) -> Item {
    Item {
        store: LAKE.into(),
        item: item.to_string(),
    }
}

/// Refused, to be asked again: `partition` is written in no database that
/// answered, and `database`, which may hold it, did not.
pub(crate) fn whereabouts_unread(
    partition: &str,
    database: u32,
    failed: &StoreError,
) -> StoreError {
    StoreError::Unavailable(format!(
        "where {partition} is written is not known: lake database {database}, which may hold it, \
         could not be read ({failed}): ask again"
    ))
}

/// Why `range`, a split's child open here that its writer's take did not
/// name, is not served yet: the record did not answer where it is.
fn not_asked(range: &str, words: &str) -> String {
    meridian_changes::not_served(
        range,
        &format!("where the ownership record places it cannot be read ({words}): ask again"),
    )
}

/// Why `range`, open here, is not served by this writer: `row` places it
/// elsewhere.
fn elsewhere(range: &str, row: &Assigned) -> String {
    meridian_changes::not_served(
        range,
        &format!(
            "the ownership record places it in writer group {}, database {}, not with this writer",
            row.writer_group,
            row.database
                .map_or_else(|| "none".to_string(), |d| d.to_string()),
        ),
    )
}
