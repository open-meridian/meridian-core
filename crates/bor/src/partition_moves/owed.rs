//! What the sweep owes a partition the record holds open: its open where
//! its move's was not made, or its copy again (M2 4.2, step 5 and Crashes).
//! It is decided under the lock of the partition's head in the database the
//! record names, the record asked again first, and what the other databases
//! hold is read after that: never on heads read before. The lake's is the
//! same (`meridian-lake`'s `owed`).

use meridian_changes::as_read::AsRead;
use meridian_changes::back_open::Held;
use meridian_changes::last_switch;
use meridian_changes::token::Token;

use super::strays::Listed;
use super::*;
use crate::postgres::{past_the_count, raised_again, ACCOUNTS_LET_GO};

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
    /// Its last move finished from this database, whose head of it is back
    /// open and names this writer group.
    Finished(usize, u32),
    /// To be held unserved here and in these other databases, so named: what
    /// they hold is a mismatch.
    Held(String, Vec<usize>),
    /// To be held here, and in these other databases, for what is no
    /// mismatch: until a database that did not answer, so named, does, or
    /// until the count of writer groups is raised again.
    Waits(String, Vec<usize>),
    /// Its open owed to a writer group past the count, its copy here whole
    /// at the close: moved on from it.
    On,
}

/// What an `open` row's partition is owed by its head as listed
/// ([`Mover::owed`]).
enum Due {
    Nothing,
    /// Its copy again, at this close.
    CopyAgain(u64),
    /// Its open, or its last move's finish.
    LetGo,
    /// Its open over a head whose let-go alone was lost.
    Switched,
    /// Its head is open past its last move's close under the name of this
    /// writer group, another than its row's: a person's to settle.
    Misnamed(u32),
}

/// What `row`'s partition is owed where its `head` in the database the row
/// names is so, of `count` writer groups.
fn due(row: &Assigned, head: Option<&Head>, count: u32) -> Due {
    let Some(head) = head else {
        return row.closed_sequence.map_or(Due::Nothing, Due::CopyAgain);
    };
    match row.closed_sequence {
        Some(closed)
            if head.sequence < closed
                || (head.accounts_let_go && head.sequence == closed)
                || (!head.let_go
                    && !whole::known_whole(Some(closed), head.sequence, head.whole)) =>
        {
            Due::CopyAgain(closed)
        }
        _ if head.let_go => Due::LetGo,
        Some(closed)
            if head.sequence == closed
                && head.token < row.token
                && head
                    .writer_group
                    .is_some_and(|named| named != row.writer_group) =>
        {
            Due::Switched
        }
        Some(closed) if head.sequence > closed => match head.writer_group {
            Some(named)
                if named != row.writer_group && row.writer_group < count && named < count =>
            {
                Due::Misnamed(named)
            }
            _ => Due::Nothing,
        },
        _ => Due::Nothing,
    }
}

/// Whether the writer group the count places a partition in has raised its
/// head, held at `held` in the database its `row` names, the row's own group
/// past the count: `raised` is what that group last raised to there
/// ([`PostgresStore::raised_to`]). Above the row's token only a raise holds
/// it. At exactly the row's it is told by `raised`: the record's seed brings
/// a row's epoch to its open head's, so a head its writer raised stands equal
/// to its row from then on, as one does that a switch or the going group left
/// open and nobody raised; only the first is at the token the placed group
/// raised to. Below the row's, not raised.
fn raised_as_placed(row: &Assigned, held: Token, raised: Option<Token>) -> bool {
    held > row.token || (held == row.token && raised == Some(held))
}

/// The database a partition's last move left, none where the record does not
/// say, or why it did not answer ([`AsRead::moved_from`]).
pub(super) type From = std::result::Result<Option<u32>, String>;

/// Where a partition is copied again from.
enum Again {
    /// Nowhere: what was found missing is here by now.
    Whole,
    /// This database, whose head of it names this writer group.
    From(usize, u32),
    /// None, or more than one: to be held unserved with these words.
    Held(String),
    /// To be held so for what is no mismatch: until a database that did not
    /// answer does, or until the count of writer groups is raised again.
    Waits(String),
}

/// What a partition whose last move is owed its end is owed once it is
/// done here ([`Mover::owed`]).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Left {
    Nothing,
    /// To be moved on from here: nobody writes for its writer group.
    On,
}

impl Mover {
    /// `partition`'s head let go in the database its `open` row names,
    /// opened again there ([`Self::reopen`]) where no other database holds
    /// its head open and written past sequence 0 (every database is made
    /// with an unwritten head of each partition). One that does is its last
    /// move's source, its let-go lost, and that move is finished from it
    /// ([`back_open::source_of`]; M2 4.2 step 5); or a mismatch the record
    /// does not settle (4.7 step 5, T22: a lost `moving` commit -- the
    /// record taken back to the source while the target opened): the item is
    /// held unserved on every side, naming the databases and why, never
    /// guessed. A database not read reopens nothing this time.
    fn open_let_go(&self, partition: &str, row: &Assigned) -> Result<Left> {
        let here = row.database.unwrap_or(0) as usize;
        let named = self.named(partition, here)?;
        let read = self.reading(partition, row)?.expect("through the record");
        meridian_changes::moves::points::reached("book.owed.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let from = read.moved_from();
        let owed = named.under_its_lock(
            "book.look.owed",
            partition,
            &read,
            |tip| {
                let whole = tip
                    .as_ref()
                    .is_some_and(|tip| tip.held == tip.head && tip.whole && of_the_copy(row, tip));
                let owed = self.let_go_owed(partition, row, here, tip, &from)?;
                Ok(self.or_moved_on(partition, row, owed, whole))
            },
            |owed| {
                self.settled(partition);
                match owed {
                    Owed::Held(words, there) => {
                        for there in there {
                            self.stores[*there].hold_owed(partition, words.clone(), true);
                        }
                        named.hold_owed(partition, words.clone(), true);
                    }
                    Owed::Waits(words, there) => {
                        for there in there {
                            self.stores[*there].hold_owed(partition, words.clone(), false);
                        }
                        named.hold_owed(partition, words.clone(), false);
                    }
                    _ => {}
                }
            },
        )?;
        match owed {
            Owed::On => return Ok(Left::On),
            Owed::Finished(there, from) => self.switch_owed(
                partition,
                &read,
                (there, from),
                here,
                back_open::Owed::Finish,
            ),
            Owed::Nothing => Ok(()),
            Owed::Copied(closed) => self.copy_again(partition, row, here, closed),
            Owed::Switched => self.open_switched(partition, row, here),
            Owed::Reopened => self.reopen(partition, row),
            Owed::Held(words, _) | Owed::Waits(words, _) => Err(StoreError::Unavailable(words)),
        }?;
        Ok(Left::Nothing)
    }

    /// `owed` where the group `row` names is past the count, lowered since:
    /// nobody writes for it, so nothing is opened for it. Its copy `whole` at
    /// the close is what it is moved on from; one that is not, or a source
    /// back open, is held until the group is back; and so is one let go past
    /// it, by a move undone since: nothing opens for a group past the count.
    fn or_moved_on(&self, partition: &str, row: &Assigned, owed: Owed, whole: bool) -> Owed {
        let there = match &owed {
            _ if row.writer_group < self.groups.count() => return owed,
            Owed::Switched if whole => return Owed::On,
            Owed::Switched => Vec::new(),
            Owed::Finished(there, _) => vec![*there],
            Owed::Copied(_) | Owed::Reopened => Vec::new(),
            _ => return owed,
        };
        let why = "its copy there is not all that is owed";
        Owed::Waits(past_the_count(partition, row, why), there)
    }

    /// `partition`'s head open in the database its `row` names, held there
    /// unserved with `words` while `still` says so of it under its lock, and
    /// refused with them.
    fn held_open(
        &self,
        partition: &str,
        row: &Assigned,
        words: String,
        mismatch: bool,
        still: impl Fn(&Tip) -> bool,
    ) -> Result<()> {
        let named = self.named(partition, row.database.unwrap_or(0) as usize)?;
        let read = self.reading(partition, row)?.expect("through the record");
        let held = named.under_its_lock(
            "book.look.hold-open",
            partition,
            &read,
            |tip| Ok(tip.is_some_and(|tip| !tip.let_go && still(&tip))),
            |held| {
                self.settled(partition);
                if *held {
                    named.hold_owed(partition, words.clone(), mismatch);
                }
            },
        )?;
        match held {
            true => Err(StoreError::Unavailable(words)),
            false => Err(StoreError::Unavailable(format!(
                "{partition}'s head in {} changed since it was read: ask again",
                named.named_here()
            ))),
        }
    }

    /// `partition` moved on from its copy in the database `row` names, whole
    /// at its last move's close, to the writer group the count places it in:
    /// an ordinary move, the record written first, under a new token. The
    /// caller runs one move at a time.
    pub(super) fn moved_on(&self, partition: &str, row: &Assigned) -> Result<Ended> {
        let to = meridian_changes::groups::owner(partition, self.groups.count());
        if !self.database_of(to).group_ready(to)? {
            return Err(StoreError::Unavailable(format!(
                "{partition} is not moved on to writer group {to} yet: its writer has not taken \
                 over"
            )));
        }
        let here = row.database.unwrap_or(0) as usize;
        self.named(partition, here)?;
        self.run_alone(partition, to, &Asked::default(), Some(here))
    }

    /// This mover's own holds of `partition` end, whichever database's store
    /// has one: what it found since is nothing against it, or is held anew.
    fn settled(&self, partition: &str) {
        for store in &self.stores {
            store.settled(partition);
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
        from: &From,
    ) -> Result<Owed> {
        let Some(tip) = tip.filter(|tip| tip.let_go) else {
            return Ok(Owed::Nothing);
        };
        let (held, open) = match self.counted(partition, row, here, &tip, from) {
            Ok(counted) => counted,
            Err(silent) => {
                let why = format!("whether it is opened in book database {here} is not known: ");
                let words = meridian_changes::not_served(partition, &(why + &silent));
                return Ok(Owed::Waits(words, Vec::new()));
            }
        };
        if let Some(there) = opened_in(&open, here) {
            if row.writer_group == self.groups.mine() && whole_over(row, here, &tip, &held) {
                return Ok(Owed::Switched);
            }
            return self.back_open(partition, row, (here, &tip), there, &held);
        }
        // Not known to hold what its last move copied: what an earlier
        // stay left there at the same close, the copy lost.
        if !whole::known_whole(row.closed_sequence, tip.head, tip.whole) {
            return Ok(Owed::Copied(row.closed_sequence.unwrap_or(0)));
        }
        if let Some((past, words)) = further_on(partition, here, &tip, &held) {
            return Ok(Owed::Held(words, vec![past]));
        }
        // A copy's head, let go at the row's close naming its group: the
        // target of a move the record switched whose open failed
        // (`Switched::LetGo`).
        Ok(if tip.held != tip.head || of_the_copy(row, &tip) {
            Owed::Switched
        } else {
            Owed::Reopened
        })
    }

    /// What `partition`, let go in database `here`, which its open `row`
    /// names, as `tip`, and open in `there`, is owed: its last move finished
    /// from its source, or a hold. Two heads that differ at the close are
    /// held on that alone: copied and compared entry by entry, they would be
    /// so again at every sweep, its moves waiting.
    fn back_open(
        &self,
        partition: &str,
        row: &Assigned,
        (here, tip): (usize, &Tip),
        there: usize,
        held: &[Option<Held>],
    ) -> Result<Owed> {
        Ok(match back_open::source_of(row, here, held) {
            Ok(source) => {
                let from = self.stores[source].tip(partition)?.unwrap_or_default();
                if from.head == tip.head && from.head_digest != tip.head_digest {
                    let why = differ_at(tip.head);
                    let words = open_in_both(partition, here, &[source], Some(&why));
                    return Ok(Owed::Held(words, vec![source]));
                }
                Owed::Finished(source, from.writer_group.unwrap_or(row.writer_group))
            }
            Err(why) => {
                let open = |held: &Option<Held>| {
                    held.as_ref()
                        .is_some_and(|held| held.state == back_open::State::Open)
                };
                let mut every: Vec<usize> = (0..held.len())
                    .filter(|d| *d != here && open(&held[*d]))
                    .collect();
                if every.is_empty() {
                    every.push(there);
                }
                Owed::Held(open_in_both(partition, here, &every, Some(&why)), every)
            }
        })
    }

    /// The databases asked before a head let go as `tip` in `here`, its
    /// `row`'s database, is opened there. For the copy its last move made,
    /// every one, and the one that move left where the record says it, `from`
    /// ([`AsRead::moved_from`]): the open rests on that one and its own alone
    /// ([`back_open::counts_for_the_open`]). For any other let-go, the
    /// one its head names, where it was let go toward; none where it names
    /// another group than the row's here, as a move within one database
    /// leaves it, which waits for no other; every one where it says neither.
    fn asked_of(
        &self,
        row: &Assigned,
        here: usize,
        tip: &Tip,
        from: &From,
    ) -> std::result::Result<(Vec<usize>, Option<usize>), String> {
        let every = || (0..self.stores.len()).collect();
        if of_the_copy(row, tip) {
            let source = last_switch::reached(from, self.stores.len(), "book")?;
            return Ok((every(), source));
        }
        let named = tip.writer_group.filter(|to| *to < self.groups.count());
        let count = self.stores.len() as u32;
        let toward = named.map(|to| meridian_changes::databases::of_group(to, count) as usize);
        let asked = match toward {
            Some(there) if there != here => vec![here, there],
            Some(_) if named != Some(row.writer_group) => vec![here],
            _ => every(),
        };
        Ok((asked, None))
    }

    /// What counts of `partition` in each database, about to be opened in
    /// `here` from its head there as `tip` is, and whether it is open and
    /// written there ([`Self::asked_of`]); or which that the open rests on
    /// did not answer.
    fn counted(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        tip: &Tip,
        from: &From,
    ) -> std::result::Result<(Vec<Option<Held>>, Vec<bool>), String> {
        let (asked, source) = self.asked_of(row, here, tip, from)?;
        let of = partition.to_string();
        let read = self.each_elsewhere(asked, move |store| {
            Ok((held_in(store, &of)?, open_in(store, &of)?))
        });
        let counted = read.into_iter().enumerate().map(|(d, read)| {
            let held = read.as_ref().and_then(|read| read.as_ref().ok());
            let held = held.and_then(|(held, _)| held.as_ref());
            match back_open::counts_for_the_open(d, here, source, tip.head, held) {
                true => read.unwrap_or(Ok((None, false))),
                false => Ok((None, false)),
            }
        });
        let counted: std::result::Result<Vec<_>, String> = counted.collect();
        Ok(counted?.into_iter().unzip())
    }

    /// Refused where `partition`, about to be opened in database `here` from
    /// its head there as `tip` was, is open, or held further on, in another
    /// that counts ([`Self::counted`]): asked under the lock of that head.
    pub(super) fn open_nowhere_else(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        tip: &Tip,
        from: &From,
    ) -> Result<()> {
        let (held, open) = self
            .counted(partition, row, here, tip, from)
            .map_err(StoreError::Unavailable)?;
        let refused = match opened_in(&open, here) {
            Some(there) => Some(open_in_both(partition, here, &[there], None)),
            None => further_on(partition, here, tip, &held).map(|(_, words)| words),
        };
        refused.map_or(Ok(()), |words| Err(StoreError::Unavailable(words)))
    }

    /// What `one` reads in each database of `asked`, none for the others,
    /// under a head's lock in one of them: asked of all at once, and waited
    /// for as a read of the record there is. One that does not answer, or not
    /// in time, is named in its own place, and answers for no other.
    fn each_elsewhere<T: Send + 'static>(
        &self,
        asked: Vec<usize>,
        one: impl Fn(&PostgresStore) -> Result<T> + Send + Sync + 'static,
    ) -> Vec<Option<std::result::Result<T, String>>> {
        let one = Arc::new(one);
        let looks = asked.iter().map(|d| {
            let (d, store, one) = (*d, Arc::clone(&self.stores[*d]), Arc::clone(&one));
            (self.stores[d].asks(), move || (d, one(&store)))
        });
        let mut read: Vec<_> = self.stores.iter().map(|_| None).collect();
        let mut silent = String::new();
        for answer in meridian_changes::as_read::each_in_time(looks) {
            match answer {
                Ok((d, answer)) => read[d] = Some(answer.map_err(|failed| failed.to_string())),
                Err(why) => silent = why,
            }
        }
        for d in asked {
            let place = self.stores[d].named_here();
            let answer = read[d].take().unwrap_or_else(|| Err(silent.clone()));
            read[d] = Some(answer.map_err(|failed| {
                format!("{place} did not answer ({failed}); asked again by the next sweep")
            }));
        }
        read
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
    pub(super) fn named(&self, partition: &str, here: usize) -> Result<&Arc<PostgresStore>> {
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
    /// where it is open. Then what its other databases hold open beside it
    /// ([`Self::strays`]), and only with nothing left against it does this
    /// mover's own hold of it end: a mismatch found again is never served
    /// in between. `listed` is every database's heads.
    /// One owed to a writer group past the count is answered as to be moved
    /// on, nothing of it done.
    pub(super) fn owed(&self, partition: &str, row: &Assigned, listed: &Listed) -> Result<Left> {
        meridian_changes::moves::points::reached("book.owed.listed", partition)
            .map_err(StoreError::Unavailable)?;
        let here = row.database.unwrap_or(0) as usize;
        let named = self.named(partition, here)?.named_here();
        let heads = listed[here].as_ref().ok_or_else(|| {
            StoreError::Unavailable(format!("{named} did not answer: ask again in a moment"))
        })?;
        let past = row.writer_group >= self.groups.count();
        let head = heads.get(partition);
        let placed = meridian_changes::groups::owner(partition, self.groups.count());
        // What that group raised to there, asked only of a head at exactly
        // its row's token, which the two tokens alone do not tell, and read
        // before the head's lock is asked for: a raise since lifts the head
        // above its row's token.
        let at_its_rows = |head: &&Head| past && !head.let_go && head.token == row.token;
        let raised = match head.filter(at_its_rows) {
            Some(_) => self.named(partition, here)?.raised_to(placed)?,
            None => None,
        };
        let unraised = head.is_some_and(|head| past && !raised_as_placed(row, head.token, raised));
        let left = match due(row, head, self.groups.count()) {
            // Open there and not raised by the group the count places it in,
            // or not reached by it there ([`raised_as_placed`]).
            Due::Nothing | Due::Switched if unraised => {
                let why = format!(
                    "its head in {named} is not raised by writer group {placed}, which the count \
                     places it in"
                );
                let words = past_the_count(partition, row, &why);
                self.held_open(partition, row, words, false, |tip| {
                    let held = Token {
                        generation: tip.generation,
                        epoch: tip.epoch,
                    };
                    !raised_as_placed(row, held, raised)
                })?;
                Left::Nothing
            }
            Due::Nothing => Left::Nothing,
            Due::CopyAgain(closed) => {
                self.copy_again(partition, row, here, closed)?;
                Left::Nothing
            }
            Due::LetGo => self.open_let_go(partition, row)?,
            Due::Misnamed(by) => {
                let words = self.misnamed_words(partition, row, by);
                self.held_open(partition, row, words, true, |tip| {
                    tip.writer_group == Some(by)
                })?;
                Left::Nothing
            }
            Due::Switched => {
                self.open_switched(partition, row, here)?;
                Left::Nothing
            }
        };
        if left == Left::On {
            return Ok(left);
        }
        if self.strays(partition, row, listed)? {
            self.settled(partition);
        }
        Ok(left)
    }

    /// The words a partition is held in whose head, open past its last
    /// move's close, names writer group `by` and not its row's. No take
    /// raises it: its row's group is not the one it names, and `by`'s take
    /// leaves what the record places in another group.
    // INTERIM(v32): a partition whose let-go within one database a failover lost, then written past its close by the group the count placed it in while its own was past the count, is held unserved and named once the count is raised again, for a person to settle; ended by rows part 6, a lowering refused while a going group holds an item
    fn misnamed_words(&self, partition: &str, row: &Assigned, by: u32) -> String {
        let why = format!(
            "it is open past its last move's close at {} under writer group {by}, and the record \
             names writer group {}: written since by the group it names, for a person to settle",
            row.closed_sequence.unwrap_or(0),
            row.writer_group
        );
        meridian_changes::not_served(partition, &why)
    }

    /// Why `partition` is not moved where its open `row` names a writer
    /// group past the count and its head there is open: the group the count
    /// places it in raises and writes it, under the going group's name.
    // INTERIM(v32): a partition whose row names a writer group past a lowered count keeps that name and is not moved until the count is raised again, written by the group the count places it in above the record's token for the row, or at it once the record's seed has brought the row to it; and one let go for such a group and moved on, its let-go lost by a failover between the mover's last look and the switch, is open to a raise past its close; ended by rows part 6, a lowering refused while a going group holds an item
    pub(super) fn open_past_the_count(
        &self,
        partition: &str,
        row: &Assigned,
    ) -> Result<Option<StoreError>> {
        if !self.past_the_count(row) || row.moving_to.is_some() {
            return Ok(None);
        }
        let named = self.named(partition, row.database.unwrap_or(0) as usize)?;
        let open = named.tip(partition)?.is_some_and(|tip| !tip.let_go);
        let words = format!(
            "{partition} is not moved: the record names writer group {} for it, past the count of \
             {}, and it is written by the group the count places it in: {}",
            row.writer_group,
            self.groups.count(),
            raised_again(row)
        );
        Ok(open.then_some(StoreError::Precondition {
            field: "partition",
            words,
        }))
    }

    /// Refused where `partition`, about to be moved from its `row`, is still
    /// owed its last move, or its undoing, once what the sweep does of it is
    /// done here ([`Self::owed`]), or is held as a mismatch: a move by hand
    /// or by the count has no shorter way to that head than the sweep's. It
    /// waits for no database the move does not name. One to be moved on is
    /// moved on by this move, where `source` is the database it is in.
    pub(super) fn nothing_owed(
        &self,
        partition: &str,
        row: &Assigned,
        source: &PostgresStore,
    ) -> Result<()> {
        if row.moving_to.is_some() {
            return Ok(());
        }
        if let Some(refused) = self.open_past_the_count(partition, row)? {
            return Err(refused);
        }
        let here = row.database.unwrap_or(0) as usize;
        let named = self.named(partition, here)?;
        let heads = named.heads_held()?;
        if !matches!(
            due(row, heads.get(partition), self.groups.count()),
            Due::Nothing
        ) {
            let mut listed: Vec<_> = self.stores.iter().map(|_| None).collect();
            listed[here] = Some(heads);
            let left = self.owed(partition, row, &listed)?;
            if left == Left::On && std::ptr::eq(&**named, source) {
                return Ok(());
            }
            if !matches!(
                due(row, named.heads_held()?.get(partition), self.groups.count()),
                Due::Nothing
            ) {
                return Err(StoreError::Unavailable(format!(
                    "{partition} is not moved yet: its writer has still to open it in {}, where \
                     its last move placed it; ask again",
                    named.named_here()
                )));
            }
        }
        match named.mismatch(partition) {
            Some(words) => Err(StoreError::Unavailable(words)),
            None => Ok(()),
        }
    }

    /// `partition` copied again into database `here`, which its open `row`
    /// names and which lost the end of the copy its move made there: step 3
    /// run again from the record's row (M2 4.2 step 5; DL 2026-12-23), from
    /// the database that move came from, as the record names it
    /// ([`AsRead::moved_from`]; 6.2), where it holds it whole at `closed`, its
    /// last move's close, its accounts not let go there since
    /// ([`PostgresStore::forget_partition`]) -- its head let go there, or
    /// back open there under an older token, its let-go lost too, and let
    /// go again. A database that never held it is none, though it reads the
    /// same as a close at 0. The copy is compared as a move's is, the record is not
    /// written, and the row's group opens it: this mover its own, another
    /// group's writer its own.
    /// Not whole there: named with each database read, nothing copied, though
    /// another is whole, which an earlier move left. Where no switch names
    /// the source, from the one database that is whole; none such, or more
    /// than one, is named so. A database not read, or the record, copies
    /// nothing this time.
    fn copy_again(&self, partition: &str, row: &Assigned, here: usize, closed: u64) -> Result<()> {
        let to = self.named(partition, here)?;
        let reading = self.reading(partition, row)?.expect("through the record");
        meridian_changes::moves::points::reached("book.again.asked", partition)
            .map_err(StoreError::Unavailable)?;
        let from = reading.moved_from();
        let again = to.under_its_lock(
            "book.look.copy-again",
            partition,
            &reading,
            |tip| {
                Ok(
                    match self.whole_at(partition, row, here, closed, tip, &from)? {
                        Again::From(..) if row.writer_group >= self.groups.count() => {
                            let why = "its copy there is not all that is owed";
                            Again::Waits(past_the_count(partition, row, why))
                        }
                        again => again,
                    },
                )
            },
            |again| {
                self.settled(partition);
                match again {
                    Again::Held(words) => to.hold_owed(partition, words.clone(), true),
                    Again::Waits(words) => to.hold_owed(partition, words.clone(), false),
                    _ => {}
                }
            },
        )?;
        match again {
            Again::Whole => Ok(()),
            Again::Held(words) | Again::Waits(words) => Err(StoreError::Unavailable(words)),
            Again::From(there, from) => self.switch_owed(
                partition,
                &reading,
                (there, from),
                here,
                back_open::Owed::CopyAgain,
            ),
        }
    }

    /// `partition`'s switch run again from its open row, as `reading` has
    /// it, from database `there`, whose head of it names `from`, into
    /// `here`, the database the row names: copied and compared as a move's
    /// is, at exactly the row's close, the record not written.
    fn switch_owed(
        &self,
        partition: &str,
        reading: &AsRead,
        (there, from): (usize, u32),
        here: usize,
        owed: back_open::Owed,
    ) -> Result<()> {
        let row = reading.row();
        let (source, to) = (&self.stores[there], self.named(partition, here)?);
        let closed = row.closed_sequence.unwrap_or(0);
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
            self.fence_other(partition, (source, from), to, generation, reading)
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
                read: reading,
                owed: Some(owed),
                opens_in: &|partition| self.written_in(partition),
            }),
        )? {
            Ended::Moved(_) => {
                tracing::warn!(
                    partition,
                    group = row.writer_group,
                    database = here,
                    closed,
                    ?owed,
                    "a partition whose move lost its copy or its source's let-go after its switch \
                     is brought to its close again"
                );
                Ok(())
            }
            // Neither side is served from what differs.
            Ended::Aborted(aborted, _)
                if owed == back_open::Owed::Finish
                    && aborted.cause == MoveAbortCause::Digest as i32 =>
            {
                let why = differ_at(closed);
                let words = open_in_both(partition, here, &[there], Some(&why));
                source.hold_owed(partition, words.clone(), true);
                to.hold_owed(partition, words.clone(), true);
                Err(StoreError::Unavailable(words))
            }
            Ended::Aborted(..) => Err(StoreError::Unavailable(format!(
                "{partition} was not copied again into book database {here} at its last move's \
                 close {closed}: tried again by the next sweep"
            ))),
        }
    }

    /// The one database `partition` is copied again from into `here`, whose
    /// head of it, under its lock, is as `tip`, the record naming `from` as
    /// its last move's source ([`Self::copy_again`]).
    fn whole_at(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        closed: u64,
        tip: Option<Tip>,
        from: &From,
    ) -> Result<Again> {
        if tip.is_some_and(|tip| {
            tip.head >= closed
                && !(tip.head == closed && tip.head_digest == ACCOUNTS_LET_GO)
                && whole::known_whole(Some(closed), tip.head, tip.whole)
        }) {
            return Ok(Again::Whole);
        }
        let waits = |silent: String| {
            let why = format!("it is not copied again at its last move's close {closed}: ");
            let words = meridian_changes::not_served(partition, &(why + &silent));
            Ok(Again::Waits(words))
        };
        let source = match last_switch::reached(from, self.stores.len(), "book") {
            Ok(source) => source,
            Err(unsaid) => return waits(unsaid),
        };
        let (of, under) = (partition.to_string(), row.token);
        // A head let go, or open under an older token: every database is made
        // with one of each partition. At 0 an entry can't tell them apart, and
        // what the partition holds is its accounts: an open head there places
        // one.
        let each = self.each_elsewhere((0..self.stores.len()).collect(), move |store| {
            let head = store.heads_held()?.remove(&of).unwrap_or_default();
            let left = head.let_go
                || (head.token < under && (closed > 0 || !store.accounts_in(&of)?.is_empty()));
            let tip = store.tip(&of)?.unwrap_or_default();
            Ok(Some((held_in(store, &of)?, head, left, tip)))
        });
        let each: std::result::Result<Vec<_>, String> = each.into_iter().flatten().collect();
        let each = match each {
            Ok(each) => each,
            Err(silent) => return waits(silent),
        };
        let held: Vec<Option<Held>> = each
            .iter()
            .map(|read| read.as_ref().and_then(|(held, ..)| held.clone()))
            .collect();
        let mut why = back_open::none_past(closed, &held).err();
        let (mut whole, mut others, mut read) = (Vec::new(), 0, Vec::new());
        for (d, (_, head, left, tip)) in each.into_iter().flatten().enumerate() {
            let place = self.stores[d].named_here();
            if d != here
                && left
                && (tip.head, tip.held) == (closed, closed)
                && tip.head_digest == tip.held_digest
            {
                // Not asked for its mark, which every source lacks: a let-go
                // toward another database clears it. A move by the record lets
                // go only of one known whole (`let_go_as_read`); one with no
                // record wired, and a stray's settle, don't ask.
                if source.is_some_and(|source| source != d) {
                    others += 1;
                } else {
                    if !head.let_go {
                        let of = back_open::of_this_generation(row, &place, head.token);
                        why = why.or(of.err());
                    }
                    whole.push((d, tip.writer_group));
                }
            }
            read.push((
                match head.accounts_let_go {
                    true => format!("{place}, its accounts let go,"),
                    false => place,
                },
                tip.head.min(tip.held),
            ));
        }
        let mut next = String::new();
        if let (Some(source), [], None) = (source, &whole[..], &why) {
            let of = |d: usize| self.stores[d].named_here();
            why = Some(last_switch::source_not_whole(&of(source), others));
            next = last_switch::next_restore(&of(source), &of(here), closed);
        }
        Ok(match whole[..] {
            [(source, from)] if why.is_none() => {
                Again::From(source, from.unwrap_or(row.writer_group))
            }
            _ => Again::Held(
                assignment::close_held_by(partition, closed, whole.len(), &read, why) + &next,
            ),
        })
    }
}

/// `store`'s head of `partition`, as the one rule reads it: none where it
/// has none, or one no one wrote, open at 0 with no account placed at it, as
/// every database is made with.
pub(super) fn held_in(store: &PostgresStore, partition: &str) -> Result<Option<Held>> {
    let Some(tip) = store.tip(partition)? else {
        return Ok(None);
    };
    if !tip.let_go && tip.head.max(tip.held) == 0 && store.accounts_in(partition)?.is_empty() {
        return Ok(None);
    }
    let head = store.heads_held()?.remove(partition).unwrap_or_default();
    Ok(Some(tip.held_in(&store.named_here(), head.token)))
}

/// Whether the copy in `here`, let go as `tip`, is whole at its `row`'s
/// close, and each head open elsewhere, as `held`, is below that close under
/// an older token: an earlier move's, never the last one's source. The
/// copy's open asks no other database, so it is opened first, and what is
/// open below it is judged after ([`Mover::strays`]).
fn whole_over(row: &Assigned, here: usize, tip: &Tip, held: &[Option<Held>]) -> bool {
    let whole = whole::known_whole(row.closed_sequence, tip.head, tip.whole);
    let others = held.iter().enumerate().filter(|(d, _)| *d != here);
    whole
        && tip.held == tip.head
        && of_the_copy(row, tip)
        && others.filter_map(|(_, held)| held.as_ref()).all(|held| {
            held.state != back_open::State::Open
                || (held.head.max(held.rows) < tip.head && held.token < row.token)
        })
        && further_on("", here, tip, held).is_none()
}

/// Whether a head let go as `tip` is the copy the last move of `row`'s
/// partition made: at the row's close, naming its group.
fn of_the_copy(row: &Assigned, tip: &Tip) -> bool {
    row.closed_sequence == Some(tip.head) && tip.writer_group == Some(row.writer_group)
}

/// Whether `store` holds `partition`'s head open and written, past sequence
/// 0 or an account placed at it.
fn open_in(store: &PostgresStore, partition: &str) -> Result<bool> {
    let tip = store.tip(partition)?.filter(|tip| !tip.let_go);
    Ok(match tip {
        Some(tip) => tip.head > 0 || !store.accounts_in(partition)?.is_empty(),
        None => false,
    })
}

/// The first database other than `here` that holds `partition` past its
/// head let go there, as `tip` is, and the words it is held with: it was
/// written to by a move the record does not hold, and an open here would
/// start a second history (M2 4.7 step 5).
fn further_on(
    partition: &str,
    here: usize,
    tip: &Tip,
    held: &[Option<Held>],
) -> Option<(usize, String)> {
    let holds = |held: &Held| held.head.max(held.rows);
    let (there, past) = held.iter().enumerate().find_map(|(d, held)| {
        let held = held.as_ref().filter(|held| holds(held) > tip.head)?;
        (d != here).then_some((d, held))
    })?;
    let words = meridian_changes::not_served(
        partition,
        &format!(
            "the record names book database {here}, where its head is let go at {}, and {} holds it \
             through {}: written after a move the record does not hold, and unserved until it is \
             reconciled ({})",
            tip.head,
            past.place,
            holds(past),
            back_open::NO_COMMAND_YET
        ),
    );
    Some((there, words))
}

/// The first database other than `here` that is `open`.
fn opened_in(open: &[bool], here: usize) -> Option<usize> {
    (0..open.len()).find(|d| *d != here && open[*d])
}

/// Why a move closed at `closed` is not finished from a source that differs
/// from its copy there.
fn differ_at(closed: u64) -> String {
    format!("the two differ at its last move's close {closed}")
}

/// The words `partition` is held unserved with where the record names
/// database `here`, its head let go there, and it is open in `there`; and
/// `why` its last move is not finished from there, where that was asked.
fn open_in_both(partition: &str, here: usize, there: &[usize], why: Option<&str>) -> String {
    let there: Vec<_> = there.iter().map(|d| format!("book database {d}")).collect();
    let why = why.map_or_else(String::new, |why| format!(" ({why})"));
    meridian_changes::not_served(
        partition,
        &format!(
            "the record names book database {here}, where its head is let go, and its head is open \
             in {}: unserved until it is reconciled{why}",
            there.join(" and ")
        ),
    )
}
