//! What the sweep owes a range the record holds open: its open where its
//! move's was not made, or its copy again (M2 4.2, step 5 and Crashes). It
//! is decided under the lock of the range's row in the database the record
//! names, the record asked again first, and what the other databases hold
//! is read after that: never on rows read before.

use meridian_changes::back_open::{self, Held};
use meridian_changes::last_switch;
use meridian_changes::token::Token;
use meridian_clock::Deadline;

use super::*;
use crate::postgres::RangeTip;

mod let_go_here;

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
    /// Its open owed to a writer group past the count, its copy here whole
    /// at the close, or its own rows after an undone move: moved on from
    /// them. None where its source is in another database, else a group
    /// whose row this is.
    On(Option<u32>),
    /// To be held unserved in each of these databases' stores, so named:
    /// what the databases hold is a mismatch, or one did not answer.
    Hold(String, Vec<&'a Arc<PostgresStore>>, Found),
}

/// How the sweep leaves a range it neither moves nor opens.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AsIs {
    /// Written by the group the count places it in, its own past the count.
    PastTheCount,
    /// Held unserved, by name.
    Held,
}

/// What a range is held for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Found {
    Mismatch,
    /// Not known to be one: a database that did not answer, or a count to be
    /// raised again.
    Waits,
}

/// The database a range's last move left, none where the record does not say,
/// or why it did not answer ([`AsRead::moved_from`]).
type From = std::result::Result<Option<u32>, String>;

/// One database's row of a range and the token it is held at, none where it
/// has none, or why it did not answer.
pub(super) struct Row(std::result::Result<Option<(RangeTip, Token)>, String>);

impl Row {
    pub(super) fn tip(&self) -> Option<&RangeTip> {
        self.0.as_ref().ok()?.as_ref().map(|(tip, _)| tip)
    }

    pub(super) fn token(&self) -> Option<Token> {
        self.0.as_ref().ok()?.as_ref().map(|(_, token)| *token)
    }

    fn is_open(&self) -> bool {
        self.tip().is_some_and(|tip| !tip.let_go && !tip.closed)
    }
}

/// `partition`'s row in `store`'s database, waited for until `by`, and never
/// longer than a read of the record under a lock is.
pub(super) fn row_held(store: &Arc<PostgresStore>, partition: &str, by: Deadline) -> Row {
    Row(read_by(store, partition, by, |asked, of| {
        let tip = asked.range_tip(of)?;
        Ok(tip.zip(asked.token_held(of)?))
    }))
}

/// What `read` answers of `partition` in `store`'s database, waited for
/// until `by`, or why it did not.
pub(super) fn read_by<T: Send + 'static>(
    store: &Arc<PostgresStore>,
    partition: &str,
    by: Deadline,
    read: impl FnOnce(&PostgresStore, &str) -> Result<T> + Send + 'static,
) -> std::result::Result<T, String> {
    let (answer, answered) = std::sync::mpsc::channel();
    let (asked, of) = (Arc::clone(store), partition.to_string());
    let ask = move || {
        let read = meridian_changes::as_read::elsewhere_in_time(move || read(&asked, &of));
        let _ = answer.send(read.and_then(|read| read.map_err(|failed| failed.to_string())));
    };
    let left = by.left();
    match std::thread::Builder::new().spawn(ask) {
        Ok(_) => answered
            .recv_timeout(left)
            .unwrap_or_else(|_| Err("not answered in time".into())),
        Err(failed) => Err(failed.to_string()),
    }
}

/// Whether the writer group the count places a range in has raised it, held
/// at `held` in the database its `row` names, the row's own group past the
/// count: `raised` is what that group last raised to there
/// ([`PostgresStore::raised_to`]). Above the row's token only a raise holds
/// it. At exactly the row's it is told by `raised`: the record's seed brings
/// a row's epoch to its open range's, so a range its writer raised stands
/// equal to its row from then on, as one does that a switch or the going
/// group left open and nobody raised; only the first is at the token the
/// placed group raised to. Below the row's, not raised.
fn raised_as_placed(row: &Assigned, held: Token, raised: Option<Token>) -> bool {
    held > row.token || (held == row.token && raised == Some(held))
}

/// The words a range is held in whose open is owed to a writer group past
/// the count, and why it is not moved on.
pub(super) fn past_the_count(partition: &str, row: &Assigned, why: &str) -> String {
    let group = row.writer_group;
    let why = format!(
        "its open is owed to writer group {group}, past the count of them, and {why}: raise the \
         count of writer groups to {} again",
        group + 1
    );
    meridian_changes::not_served(partition, &why)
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
    /// lost the end of its copy, and it is copied again from the database
    /// that move left, whole there ([`Self::whole_at`]; 4.2 step 5).
    /// Open exactly at that close under an older token, its let-go alone
    /// lost: let go again and opened, as its move would have.
    ///
    /// The one way a range the record holds `open` is let go, copied or
    /// opened where its row there is not open: the sweep's, and a move's
    /// asked for by the count or by hand ([`Self::owing`]). Answers the
    /// switch it ran, none where it reopened the range or owed it nothing.
    /// Owed to a group past the count: moved on ([`Self::moved_on`]), to
    /// `to` where a move to it was asked for.
    pub(super) fn open_owed(
        &self,
        partition: &str,
        row: &Assigned,
        asked: &Asked,
        to: Option<u32>,
    ) -> Result<Option<Ended>> {
        let here = self.database_named(partition, row.database)?;
        if here.range_tip(partition)?.is_some_and(|tip| tip.closed) {
            return Ok(None);
        }
        let read = self.reading(partition, row)?;
        meridian_changes::moves::points::reached("lake.owed.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let from = read.moved_from();
        let owed = here.under_its_lock(
            partition,
            &read,
            |tip, by| self.owed_now(partition, row, here, tip.as_ref(), by, &from),
            |owed| {
                if let Owed::Hold(words, stores, found) = owed {
                    for store in stores {
                        store.hold_owed(partition, words.clone(), *found == Found::Mismatch);
                    }
                }
            },
        )?;
        match owed {
            // Opened by another mover since: this member's hold of it ends.
            Owed::Nothing => {
                here.held_as_found(partition);
                Ok(None)
            }
            Owed::Hold(words, ..) => Err(StoreError::Unavailable(words)),
            Owed::On(left) => {
                let to = to.filter(|to| *to < self.groups.count());
                let to = to.unwrap_or_else(|| self.placed(partition));
                // A split dataset's range is moved to no other database.
                if held::of_a_split(partition) && !Arc::ptr_eq(self.database_of(to), here) {
                    let at = (row.writer_group, self.number_of(here) as u32);
                    let (groups, databases) = (self.groups.count(), self.stores.len() as u32);
                    let words = held::past_the_count(partition, at, groups, databases);
                    return Err(StoreError::Unavailable(words));
                }
                self.moved_on(partition, row, here, (left, to), asked)
                    .map(Some)
            }
            Owed::Switch(source, from) => self
                .switch_owed(partition, &read, (source, from), here, None, asked)
                .map(Some),
            Owed::From(owed, source, from) => self
                .switch_owed(partition, &read, (source, from), here, Some(owed), asked)
                .map(Some),
            // Asked once more under the lock its open is made in.
            Owed::Reopen => {
                meridian_changes::moves::points::reached("lake.owed.listed", partition)
                    .map_err(StoreError::Unavailable)?;
                self.reopen(partition, &read, &|tip, by| match self.owed_now(
                    partition,
                    row,
                    here,
                    Some(tip),
                    by,
                    &from,
                )? {
                    Owed::Reopen => Ok(()),
                    Owed::Hold(words, ..) => Err(StoreError::Unavailable(words)),
                    _ => Err(StoreError::Unavailable(format!(
                        "{partition}'s rows in the lake's databases changed since they were \
                             read: not reopened"
                    ))),
                })
                .map(|()| None)
            }
        }
    }

    /// `partition`'s row in the record, where a move of it to `to`, a group
    /// and its database, finds something owed first ([`Self::open_owed`]).
    /// None where its row in the database the record names is open; where a
    /// move is under way, which its intent refuses; and for a move home the
    /// record has named with no close of one there, which left its pointer
    /// at home at most.
    pub(super) fn owing(&self, partition: &str, to: (u32, u32)) -> Result<Option<Assigned>> {
        let row = self.assigned_now(partition)?;
        let Some(row) = row.filter(|row| row.moving_to.is_none()) else {
            return Ok(None);
        };
        let here = self.database_named(partition, row.database)?;
        let head = here.heads_held()?.remove(partition);
        let home = row.closed_sequence.is_none()
            && (row.writer_group, row.database) == (to.0, Some(to.1))
            && (head.as_ref()).is_none_or(|head| head.writer_group == Some(row.writer_group));
        Ok(Some(row).filter(|row| !home && owes(row, head.as_ref())))
    }

    /// [`Self::owed`], and what follows where the group its open is owed to
    /// is past the count, lowered since: nobody writes for that group, so
    /// nothing is opened for it. Its copy `here`, whole at the close, is
    /// what the range is moved on from; one that is not, one without its
    /// latest versions, one open there with its let-go lost, or a source back
    /// open, is held until the group is back. An undone move's reopen is
    /// moved on too where the count places the range in this database: open
    /// under its old group, it would be the placed one's at once, whose
    /// place is past writes the old group never took. Not one whose row
    /// still names the target the undone move let it go to, in another
    /// database: the place there is not its writes', and it is held too.
    fn owed_now(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        tip: Option<&RangeTip>,
        by: Deadline,
        from: &From,
    ) -> Result<Owed<'_>> {
        let owed = self.owed(partition, row, here, tip, by, from)?;
        if row.writer_group < self.groups.count() {
            return Ok(owed);
        }
        let reaches = tip.is_some_and(RangeTip::reaches_head);
        let whole = reaches && row.closed_sequence == tip.map(|tip| tip.head);
        let placed = || self.database_of(self.placed(partition));
        // Its own group's place is the one its writes wait at, and the switch
        // reads the place of the group its row names.
        let own = tip.is_some_and(|tip| tip.writer_group == Some(row.writer_group));
        // The record keeps no name of its last move's source, but the epoch
        // that move's switch minted: a row let go below it was let go for
        // that switch and is not opened since, and names the source.
        let its_source = || -> Result<bool> {
            let held = here.token_held(partition)?;
            Ok(held.zip(row.item_epoch).is_some_and(|(held, switched)| {
                held.generation == row.token.generation && held.epoch < switched
            }))
        };
        Ok(match owed {
            Owed::Reopen if whole && own && Arc::ptr_eq(placed(), here) => {
                Owed::On(Some(row.writer_group))
            }
            Owed::Reopen => {
                let why = match (whole, own) {
                    (false, _) => "its row there is not let go at its last move's close",
                    (_, false) => {
                        "its row there names the group an undone move let it go to, not its own"
                    }
                    _ => "the count places it in another database",
                };
                let words = past_the_count(partition, row, why);
                Owed::Hold(words, self.beside(here, Vec::new()), Found::Waits)
            }
            // Its let-go lost: only its group's writer raises what is open.
            Owed::Switch(..) if tip.is_some_and(|tip| !tip.let_go) => {
                let why = "its row there is open at the close, its let-go lost";
                let words = past_the_count(partition, row, why);
                Owed::Hold(words, self.beside(here, Vec::new()), Found::Waits)
            }
            Owed::Switch(source, _)
                if whole && !own && Arc::ptr_eq(source, here) && !its_source()? =>
            {
                let why = "its row there names another group, not shown to be its last move's \
                           source";
                let words = past_the_count(partition, row, why);
                Owed::Hold(words, self.beside(here, Vec::new()), Found::Waits)
            }
            // Not from a copy that names another group and is owed again from
            // another database: it is not whole here.
            Owed::Switch(source, left) if whole && (own || Arc::ptr_eq(source, here)) => {
                let on = Owed::On(Some(left).filter(|_| Arc::ptr_eq(source, here)));
                self.without_latest(partition, row, here, by).unwrap_or(on)
            }
            Owed::Switch(..) | Owed::From(..) => {
                let open = match owed {
                    Owed::From(back_open::Owed::Finish, source, _) => vec![source],
                    _ => Vec::new(),
                };
                let why = "its copy there is not all that is owed";
                let words = past_the_count(partition, row, why);
                Owed::Hold(words, self.beside(here, open), Found::Waits)
            }
            owed => owed,
        })
    }

    /// A move of `partition` where the record places it in a group past the
    /// count and it is open there: the group the count places it in raises
    /// and writes it, and no move takes it from there.
    // INTERIM(v32): a range open under a writer group past a lowered count keeps that group's name in the ownership record, is moved by nothing, and is written by the group the count places it in above the record's token for the row, or at it once the record's seed has brought the row to it (I1, I2), until the count is raised again; and one left at the own row of a group that never raised it, by a raise writing the rows of every group past its count before the count was raised part-way, or new at the control head's token, is refused at each write and not held by the sweep; and one let go for such a group and moved on, its let-go lost by a failover between the mover's last look and the record's switch, is open to a raise past its close; and one whose move onward was aborted after it raised the let-go row is held too, the source of its last move no longer shown; ended by rows part 6, a lowering refused while a going group holds an item
    ///
    /// Refused, naming the count to go back to.
    pub(super) fn moved_past_the_count(&self, partition: &str) -> Result<()> {
        let Some(row) = self.assigned_now(partition)? else {
            return Ok(());
        };
        let group = row.writer_group;
        if group < self.groups.count() {
            return Ok(());
        }
        let tip = self
            .database_named(partition, row.database)?
            .range_tip(partition)?;
        if tip.is_none_or(|tip| tip.let_go) {
            return Ok(());
        }
        Err(StoreError::FailedPrecondition {
            field: "partition",
            words: format!(
                "{partition} is not moved: the ownership record names writer group {group} for it, \
                 past the count of them, and the group the count places it in writes it: raise the \
                 count of writer groups to {} again",
                group + 1
            ),
        })
    }

    /// Whether the sweep leaves `partition`, its open `row`'s head `head`,
    /// as it is: past the count, as [`Self::moved_past_the_count`]; or
    /// written past its last move's close under the name of the group that
    /// move took it from, which a lowered count let go on. That one no
    /// group serves: held by name, for a person.
    // INTERIM(v32): a range written past a move's close by the group it left, its let-go lost and the count lowered between, is served by no group once the count is raised again, and is named by the sweep for a person; ended by rows part 6, a lowering refused while a going group holds an item
    pub(super) fn left_written(
        &self,
        partition: &str,
        row: &Assigned,
        head: Option<&Head>,
    ) -> Option<AsIs> {
        let head = head.filter(|head| !head.let_go)?;
        let past = |closed| head.sequence > closed;
        let count = self.groups.count();
        if row.writer_group >= count {
            let named = head.writer_group == Some(row.writer_group);
            let written = (row.closed_sequence)
                .is_none_or(|closed| past(closed) || named && head.sequence == closed);
            return written.then(|| self.past_the_count_as(partition, row, head));
        }
        let named = head
            .writer_group
            .filter(|named| *named != row.writer_group)?;
        row.closed_sequence.filter(|closed| past(*closed))?;
        let why = format!(
            "its row there is written past its last move's close by writer group {named}, which \
             that move took it from for group {}: opened nowhere until it is reconciled",
            row.writer_group
        );
        if let Some(here) = row.database.and_then(|d| self.stores.get(d as usize)) {
            here.hold_owed(
                partition,
                meridian_changes::not_served(partition, &why),
                true,
            );
        }
        Some(AsIs::Held)
    }

    /// `partition`, its open `row`'s group past the count, held by name while
    /// the group the count places it in has not raised its open `head`
    /// ([`raised_as_placed`]), or does not reach it there.
    /// Compared again under its row's lock. Raised, this mover's own hold of
    /// it ends.
    fn past_the_count_as(&self, partition: &str, row: &Assigned, head: &Head) -> AsIs {
        let Ok(here) = self.database_named(partition, row.database) else {
            return AsIs::Held;
        };
        // A split dataset's range the count places in another database has a
        // way back of its own, said once ([`held::past_the_count`]).
        let at = (row.writer_group, self.number_of(here) as u32);
        self.left_where_it_is(partition, at, self.placed(partition));
        // What that group raised to there, asked only of a range at exactly
        // its row's token, which the two tokens alone do not tell, and read
        // before the row's lock is asked for: a raise since lifts the range
        // above its row's token.
        let raised = match head.token == row.token {
            true => match here.raised_to(self.placed(partition)) {
                Ok(raised) => raised,
                Err(failed) => {
                    tracing::warn!(partition, %failed, "a range past the count was not looked at");
                    return AsIs::Held;
                }
            },
            false => None,
        };
        if raised_as_placed(row, head.token, raised) {
            here.settled(partition);
            return AsIs::PastTheCount;
        }
        let why = format!(
            "its row in {} is not raised by writer group {}, which the count places it in",
            here.named_here(),
            self.placed(partition)
        );
        let words = past_the_count(partition, row, &why);
        let looked = self.reading(partition, row).and_then(|read| {
            here.under_its_lock(
                partition,
                &read,
                |tip, _| {
                    let open = tip.is_some_and(|tip| !tip.let_go && !tip.closed);
                    let held = here.token_held(partition)?;
                    Ok(open && held.is_some_and(|held| !raised_as_placed(row, held, raised)))
                },
                |held| match held {
                    true => here.hold_owed(partition, words.clone(), false),
                    false => here.settled(partition),
                },
            )
        });
        match looked {
            Ok(true) => tracing::warn!(partition, %words, "a range past the count is held"),
            Ok(false) => return AsIs::PastTheCount,
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range past the count was not looked at")
            }
        }
        AsIs::Held
    }

    /// How many ranges stand past the count, said where that changed.
    pub(super) fn say_past(&self, past: usize) {
        let before = self.past.swap(past, std::sync::atomic::Ordering::Relaxed);
        if past != before {
            let count = self.groups.count();
            tracing::warn!(
                past,
                count,
                "ranges whose rows name a writer group past the count are written by the groups \
                 it places them in, and moved by nothing until it is raised again"
            );
        }
    }

    /// A move onward of `partition`, its row's group past the count, looked
    /// at once more under the lock of its row in `source` just before the
    /// record's switch at `closing`: let go still, whole at the row's close
    /// and at its token. Any other move goes by its let-go.
    pub(super) fn let_go_still(
        &self,
        source: &PostgresStore,
        partition: &str,
        read: &AsRead,
        closing: u64,
    ) -> std::result::Result<(), String> {
        let row = read.row();
        if row.writer_group < self.groups.count() {
            return Ok(());
        }
        let stands = |tip: Option<RangeTip>, _| {
            let let_go = tip.is_some_and(|tip| {
                tip.let_go && !tip.closed && tip.reaches_head() && tip.head == closing
            });
            Ok(let_go
                && row.closed_sequence == Some(closing)
                && source.token_held(partition)? == Some(row.token))
        };
        match source.under_its_lock(partition, read, stands, |_| ()) {
            Ok(true) => Ok(()),
            Ok(false) => Err(format!(
                "{partition} is not switched: its row in {} is not let go as this move left it",
                source.named_here()
            )),
            Err(failed) => Err(failed.to_string()),
        }
    }

    /// The writer group the count places `partition` in.
    fn placed(&self, partition: &str) -> u32 {
        let dataset = crate::range::dataset_of(partition);
        meridian_changes::groups::owner(dataset, self.groups.count())
    }

    /// `partition` moved on from its copy `here`, whole at its last move's
    /// close, to writer group `to`: an ordinary move, the record written
    /// first, under a new token. In a stream, only within one
    /// database: `left`, the group its row there still names, stopped at the
    /// range's writes and its place is where they are taken from. Let go to
    /// a group in another database, the place kept is that group's alone.
    fn moved_on(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        (left, to): (Option<u32>, u32),
        asked: &Asked,
    ) -> Result<Ended> {
        let within = left.is_some() && Arc::ptr_eq(self.database_of(to), here);
        if here.stream_key()?.is_some() && !within {
            // INTERIM(v32): in ha, a range whose open is owed to a writer group in another database is held unserved once the count of writer groups is lowered past it, until the count is raised again; ended by lowering a count finishing every move first
            let why = "the place in the write-ahead stream its writes are taken from is kept for \
                       that group alone";
            let words = past_the_count(partition, row, why);
            here.hold_one(partition, words.clone());
            return Err(StoreError::Unavailable(words));
        }
        if !self.target_ready(partition, to, &mut Silent::default()) {
            return Err(StoreError::Unavailable(format!(
                "{partition} is not moved on to writer group {to} yet: its writer has not taken \
                 over"
            )));
        }
        self.move_from(partition, (row.writer_group, here), to, asked)
    }

    /// What `partition` is owed in `here`, the database its open `row`
    /// names, where its row, under its lock, is as `tip`
    /// ([`Self::open_owed`]). What it reads of the others is answered by
    /// `by`. One that is not is named in the hold, where the act rests on
    /// it: for its last move's copy, the database that move left, `from`, as
    /// the record says it ([`back_open::counts_for_the_open`]); every one for
    /// a copy again, or where the record doesn't say; for a reopen, the one
    /// the row let go points to, or every one where it points nowhere; none
    /// for a switch within this database.
    fn owed(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        tip: Option<&RangeTip>,
        by: Deadline,
        from: &From,
    ) -> Result<Owed<'_>> {
        if tip.is_some_and(|tip| tip.closed) {
            return Ok(Owed::Nothing);
        }
        let holds = tip.map_or(0, |tip| tip.head);
        if let Some(closed) = row
            .closed_sequence
            .filter(|closed| tip.is_none() || holds < *closed)
        {
            return self.whole_at(partition, row, here, closed, by, from);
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
        let group = row.writer_group;
        let mut rows = self.rows_held(partition, by);
        let mut source = None;
        if tip.writer_group == Some(group) {
            match last_switch::reached(from, self.stores.len(), "lake") {
                Ok(named) => source = named,
                Err(why) => {
                    let why = format!("the database its last move left is not known: {why}");
                    let words = meridian_changes::not_served(partition, &why);
                    let stores = self.beside(here, Vec::new());
                    return Ok(Owed::Hold(words, stores, Found::Waits));
                }
            }
            if row.closed_sequence == Some(tip.head) {
                let at = self.number_of(here);
                let held = self.as_held(&rows);
                for (d, held) in held.iter().enumerate() {
                    if !back_open::counts_for_the_open(d, at, source, tip.head, held.as_ref()) {
                        rows[d] = Row(Ok(None));
                    }
                }
            }
        }
        let points_to = tip
            .writer_group
            .filter(|named| *named != group)
            .map(|named| self.database_of(named));
        let rests_on = |store: &Arc<PostgresStore>| match points_to {
            Some(to) if Arc::ptr_eq(to, here) => row.closed_sequence != Some(tip.head),
            Some(to) => Arc::ptr_eq(to, store),
            None => true,
        };
        let open = (self.stores.iter().zip(&rows))
            .filter(|(store, read)| !Arc::ptr_eq(store, here) && read.is_open())
            .map(|(store, _)| store);
        let open: Vec<_> = open.collect();
        if let Some(words) = self.silent(partition, here, &rows, |store| {
            !open.is_empty() || rests_on(store)
        }) {
            return Ok(Owed::Hold(words, self.beside(here, open), Found::Waits));
        }
        if let Some(owed) = self.back_open(partition, row, here, &rows) {
            return Ok(owed);
        }
        let held = self.as_held(&rows);
        if let Some(past) = held
            .iter()
            .flatten()
            .find(|it| it.head.max(it.rows) > tip.head)
        {
            let why = format!(
                "{} let it go at sequence {}, and {} holds it through {}: opened nowhere until it \
                 is reconciled ({})",
                here.named_here(),
                tip.head,
                past.place,
                past.head.max(past.rows),
                back_open::NO_COMMAND_YET
            );
            let words = meridian_changes::not_served(partition, &why);
            return Ok(Owed::Hold(
                words,
                self.beside(here, Vec::new()),
                Found::Mismatch,
            ));
        }
        // Neither of these: an abort found after its source let go, or a
        // stale mover's let-go under a row already undone.
        let owed = match tip.writer_group {
            Some(named) if named == group => {
                self.let_go_here(partition, row, here, tip, &rows, source)
            }
            Some(named) => named_here(named).unwrap_or(Owed::Reopen),
            None => Owed::Reopen,
        };
        // Opened from the rows it has here: they are asked for first.
        let from_here = match &owed {
            Owed::Reopen => true,
            Owed::Switch(source, _) => Arc::ptr_eq(source, here),
            _ => false,
        };
        let instead =
            from_here.then(|| self.not_from_here(partition, row, (here, tip), &rows, by, from));
        Ok(instead.flatten().unwrap_or(owed))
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
        rows: &[Row],
    ) -> Option<Owed<'_>> {
        let open: Vec<_> = (self.stores.iter().zip(rows))
            .filter(|(store, read)| !Arc::ptr_eq(store, here) && read.is_open())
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
                let named = rows[source].tip().and_then(|tip| tip.writer_group);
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
                Owed::Hold(words, self.beside(here, open), Found::Mismatch)
            }
        })
    }

    /// `here`, as this mover holds it, and `others`.
    fn beside<'a>(
        &'a self,
        here: &Arc<PostgresStore>,
        others: Vec<&'a Arc<PostgresStore>>,
    ) -> Vec<&'a Arc<PostgresStore>> {
        let here = self.stores.iter().filter(|store| Arc::ptr_eq(store, here));
        here.chain(others).collect()
    }

    /// The words `partition` is held in for the databases that did not
    /// answer among `rows`, of those `rests_on` says the act rests on: none
    /// where each of those did.
    fn silent(
        &self,
        partition: &str,
        here: &Arc<PostgresStore>,
        rows: &[Row],
        rests_on: impl Fn(&Arc<PostgresStore>) -> bool,
    ) -> Option<String> {
        let silent: Vec<_> = (self.stores.iter().zip(rows))
            .filter(|(store, _)| rests_on(store))
            .filter_map(|(store, read)| {
                let failed = read.0.as_ref().err()?;
                Some(format!("{} did not answer ({failed})", store.named_here()))
            })
            .collect();
        (!silent.is_empty()).then(|| {
            let why = format!(
                "the record names {}, where its row is not open, and what is owed there rests on \
                 every database that may hold it: {}",
                here.named_here(),
                silent.join(" and ")
            );
            meridian_changes::not_served(partition, &why)
        })
    }

    /// Each database's row of a range, as the one rule reads it.
    fn as_held(&self, rows: &[Row]) -> Vec<Option<Held>> {
        (self.stores.iter().zip(rows))
            .map(|(store, read)| {
                let tip = read.tip()?;
                Some(tip.held_in(&store.named_here(), read.token().unwrap_or_default()))
            })
            .collect()
    }

    /// The copy of `partition` again, owed from the database its last move
    /// came from, as the record names it, `from` (6.2), where it holds it
    /// whole at `closed`, that move's close, and the group its row there
    /// names: its row let go there, or back open there under a token below
    /// the `row`'s of its generation, its let-go lost too. Not whole there,
    /// though another is, which an earlier move left, or a database that
    /// holds it past that close: the range held unserved, named with each
    /// database read (M2 4.2 step 5; 10.16). Where no switch names the
    /// source, the one database whole; none such, or more than one, is held
    /// so. A database that does not answer, or the record: held, and asked
    /// again.
    fn whole_at(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        closed: u64,
        by: Deadline,
        from: &From,
    ) -> Result<Owed<'_>> {
        let hold = |words, found| Ok(Owed::Hold(words, self.beside(here, Vec::new()), found));
        let named = match last_switch::reached(from, self.stores.len(), "lake") {
            Ok(named) => named,
            Err(unsaid) => {
                let why = format!("it is not copied again at its last move's close {closed}: ");
                let words = meridian_changes::not_served(partition, &(why + &unsaid));
                return hold(words, Found::Waits);
            }
        };
        let (mut whole, mut others, mut read) = (Vec::new(), 0, Vec::new());
        let rows = self.rows_held(partition, by);
        if let Some(words) = self.silent(partition, here, &rows, |_| true) {
            return hold(words, Found::Waits);
        }
        let mut why = back_open::none_past(closed, &self.as_held(&rows)).err();
        let copy = rows[self.number_of(here)].tip().cloned();
        for (d, (store, row_there)) in self.stores.iter().zip(rows).enumerate() {
            let held = row_there.token();
            let tip = row_there.tip().cloned().unwrap_or_default();
            read.push((store.named_here(), tip.head));
            // No row, no copy: absent, it reads the same as a close at 0.
            let left = tip.let_go || held.is_some_and(|held| held < row.token);
            if !Arc::ptr_eq(store, here) && left && tip.whole_for(closed, copy.as_ref()) {
                if named.is_some_and(|named| named != d) {
                    others += 1;
                    continue;
                }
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
        let mut next = String::new();
        if let (Some(named), [], None) = (named, &whole[..], &why) {
            let source = self.stores[named].named_here();
            why = Some(last_switch::source_not_whole(&source, others));
            next = last_switch::next_restore(&source, &here.named_here(), closed);
        }
        let words = assignment::close_held_by(partition, closed, whole.len(), &read, why);
        hold(words + &next, Found::Mismatch)
    }

    /// `partition`'s row in each of the lake's databases, asked of all at
    /// once under the row's lock in one of them, and waited for until `by`.
    fn rows_held(&self, partition: &str, by: Deadline) -> Vec<Row> {
        std::thread::scope(|scope| {
            let asked: Vec<_> = (self.stores.iter())
                .map(|store| scope.spawn(move || row_held(store, partition, by)))
                .collect();
            let not_asked = |_| Row(Err("not asked".into()));
            (asked.into_iter())
                .map(|asked| asked.join().unwrap_or_else(not_asked))
                .collect()
        })
    }

    /// `partition`'s switch run again from its open `row`, from `source`,
    /// whose row names `from`, into `here`, the database the row names:
    /// copied and compared as a move's is, opened there under the row's
    /// token, the record not written. `asked` is the move it was asked by.
    fn switch_owed(
        &self,
        partition: &str,
        read: &AsRead,
        (source, from): (&Arc<PostgresStore>, u32),
        here: &Arc<PostgresStore>,
        owed: Option<back_open::Owed>,
        asked: &Asked,
    ) -> Result<Ended> {
        let row = read.row();
        let group = row.writer_group;
        meridian_changes::moves::points::reached("lake.owed.listed", partition)
            .map_err(StoreError::Unavailable)?;
        // Its source's row in another database fenced before the open, where
        // this mover's generation is above it (DL 2026-12-19, M2 batch 1219b
        // item 1).
        let generation = read.generation();
        let token = row.token;
        let closed = row.closed_sequence;
        let across = !Arc::ptr_eq(source, here);
        // Before anything is copied, and again before the open: the source
        // may let them go between, and what the copy left is asked of then.
        if across {
            Self::hold_without_latest(partition, source, here)?;
        }
        let switch = move |closing: u64| -> std::result::Result<_, String> {
            if let Some(closed) = closed.filter(|closed| closing < *closed) {
                return Err(assignment::not_the_close(
                    partition,
                    &source.named_here(),
                    closed,
                    closing,
                ));
            }
            if across {
                Self::hold_without_latest(partition, source, here)
                    .map_err(|failed| failed.to_string())?;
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
            asked,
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
            Ended::Moved(moved) => {
                tracing::info!(
                    partition,
                    group,
                    "a move's target let go after the record's switch is opened from the record"
                );
                Ok(Ended::Moved(moved))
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
                    source.hold_owed(partition, words.clone(), true);
                    here.hold_owed(partition, words.clone(), true);
                }
                Err(StoreError::Unavailable(words))
            }
        }
    }

    /// Refused, and `partition` held unserved by name in `here`, where
    /// `source` let its latest versions go, as it does once the range has
    /// opened elsewhere, and `here` lost some of its copy since (M2 4.2 step
    /// 5; DL 2026-12-24 22:37, 2): a copy from there brings rows and not
    /// their latest versions. Opened, its latest reads would miss those keys,
    /// or answer an older version, and say nothing. Not where `here` holds
    /// all `source` does, and the latest versions of it: its open alone was
    /// lost. Asked of the source, whose let-go is one transaction: while it
    /// holds them a copy brings each, whatever `here` was left with.
    // INTERIM(v33): a price range held here has no way back of its own: its rows are whole at its source, and nothing makes their latest versions again, so its writes and latest reads are refused by name until the target's database is restored to hold them; ended by latest versions made again from the rows
    fn hold_without_latest(
        partition: &str,
        source: &PostgresStore,
        here: &PostgresStore,
    ) -> Result<()> {
        let Some((left, reach)) = Self::latest_in_neither(partition, source, here)? else {
            return Ok(());
        };
        let why = format!(
            "{} holds {left}, and {}, which holds its rows through {reach}, let their latest \
             versions go once it had opened elsewhere: not copied from there, nor opened, until \
             the latest versions are restored there, or {0} holds the rows and their latest \
             versions both",
            here.named_here(),
            source.named_here(),
        );
        let words = meridian_changes::not_served(partition, &why);
        here.hold_owed(partition, words.clone(), true);
        Err(StoreError::Unserved(words))
    }

    /// Where `source` let `partition`'s latest versions go and `here` does
    /// not hold them whole beside its every row: what `here` holds, in
    /// words, and the sequence `source`'s rows reach. None where a copy from
    /// `source` brings them, or `here` needs none.
    pub(super) fn latest_in_neither(
        partition: &str,
        source: &PostgresStore,
        here: &PostgresStore,
    ) -> Result<Option<(String, u64)>> {
        if !source.let_its_latest_go_unbounded(partition)? {
            return Ok(None);
        }
        let (reach, _) = source.range_tip_held(partition)?;
        let (holds, _) = here.range_tip_held(partition)?;
        let left = match holds {
            _ if holds == reach && here.latest_whole(partition)? => return Ok(None),
            _ if holds == reach => "its rows and not the latest version of each".to_string(),
            0 => "no row of it".to_string(),
            _ => format!("its rows through sequence {holds}"),
        };
        Ok(Some((left, reach)))
    }
}
