//! What an act on a head goes by, asked of the ownership record again under
//! that head's lock (M2 4.2, 3.3): the item's row, and after it the seat of
//! whoever acts. The order says what neither alone does: a seat unchanged
//! after the row was read is one no later holder acted under before it.
//!
//! The record is another database, so its locks and a store's can wait for
//! each other where no database sees it. Every read of it here ends in
//! [`ANSWERS_WITHIN`], whatever its server does.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::time::Duration;

use meridian_clock::Deadline;

use crate::answering::{self, Waited};
use crate::assignment::{self, Assigned, Item, Mover};
use crate::generation::{said, Unread};
use crate::last_switch;
use crate::seat::{self, silent, silent_where_cancelled, Seat};
use crate::serving;
use crate::token::Token;

/// How a session on the record is opened.
pub type OpenRecord = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// [`OpenRecord`], a session refused for a right its login lacks told by its
/// type.
pub type OpenByType = dyn Fn() -> Result<postgres::Client, Unread> + Send + Sync;

/// `open`'s sessions, none of its refusals told as a right lacked.
pub fn by_type(open: &Arc<OpenRecord>) -> Arc<OpenByType> {
    let open = Arc::clone(open);
    Arc::new(move || open().map_err(Unread::Failed))
}

/// A session `open` makes for an ask given a time, or that the record is
/// silent; one refused for a right its login lacks, in the server's words
/// ([`serving::lacks_a_right`]).
pub fn opened(
    open: impl FnOnce() -> Result<postgres::Client, String>,
) -> Result<postgres::Client, String> {
    let opened = open().map_err(|failed| match serving::lacks_a_right(&failed) {
        true => failed,
        false => silent(&failed),
    });
    #[cfg(feature = "scratch")]
    let opened = opened.map(|mut client| {
        crate::scratch::read_only::opened(&mut client);
        client
    });
    opened
}

/// How long a read of the record made under a store's lock is waited for:
/// below the second a store's own transaction may stand idle, so the act is
/// refused by name and its locks let go by itself.
pub const ANSWERS_WITHIN: Duration = Duration::from_millis(750);

/// How long a look at the record that may list a store's items is waited
/// for in all, once the record has answered its first statement (M2 6.1): a
/// record with many items is slow, not silent.
pub const LISTS_WITHIN: Duration = serving::STATEMENT_TIMEOUT;

/// The reads given up on and still waiting on their server, each past its
/// own bound, at most: past it a read is refused unasked, so a record that
/// takes connections and never answers can't gather threads.
const UNANSWERED_AT_MOST: usize = 32;

static ASKING: AtomicUsize = AtomicUsize::new(0);

/// As [`ASKING`], of a store's other databases: counted apart, so one that
/// never answers refuses no read of the record.
static LOOKING: AtomicUsize = AtomicUsize::new(0);

/// What `ask` reads of the record, waited for no longer than
/// [`ANSWERS_WITHIN`]: past it the record is silent, and the ask is ended
/// with its session just after ([`answering::given_up_at`]). Nor past the end
/// of the request it is read for ([`answering::read_within`]), taken here: the
/// thread that reads does not know it. Never a change of the record.
pub fn in_time<T: Send + 'static>(
    ask: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let within = answering::read_within(ANSWERS_WITHIN);
    answered(&ASKING, silent, within, ask)
}

/// [`ANSWERS_WITHIN`] from now, whoever asks.
fn whole_bound() -> Waited {
    (ANSWERS_WITHIN, Deadline::after(ANSWERS_WITHIN)).into()
}

/// Why an ask `waited` for so long is refused: where its request's end cut
/// it short, by that, and its database is not called silent for it.
fn not_answered(waited: Waited) -> String {
    let words = format!("{GIVEN_UP} {} ms", waited.within.as_millis());
    match waited.by_request {
        true => format!("{}: {words}", seat::CALLERS_TIME_ENDED),
        false => words,
    }
}

/// What an ask given up on unanswered says.
const GIVEN_UP: &str = "not answered within";

/// What an ask says that Postgres refused for a row another transaction
/// holds locked ([`in_one_sweep`]): an answer, and not the record's silence.
pub const ROW_LOCKED: &str =
    "a row it reads of the ownership record is locked by another transaction";

/// How long before its ask is given up on a wait for a locked row ends, for
/// Postgres's refusal to come back in.
const REFUSAL_COMES_BACK: Duration = Duration::from_millis(250);

thread_local! {
    /// Whether the sweep this thread asks for has found a row locked; none
    /// where it asks for no sweep ([`in_one_sweep`]).
    static FOUND_LOCKED: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// `sweep`, each read it makes of an item or a seat of the record refused by
/// Postgres itself where another transaction holds the row it reads, before
/// the ask is given up on: a locked row is so told from a silent record. One
/// sweep waits for locked rows once in all: after the first found, its reads
/// wait for none, the read-back of a change whose answer was lost among them.
/// Its changes of the record themselves, and what is asked outside a sweep,
/// wait as they did.
pub fn in_one_sweep<T>(sweep: impl FnOnce() -> T) -> T {
    asking_for(Some(Arc::default()), sweep)
}

/// `ask` made on this thread for the sweep that has `found`, if any.
fn asking_for<T>(found: Option<Arc<AtomicBool>>, ask: impl FnOnce() -> T) -> T {
    struct Before(Option<Arc<AtomicBool>>);
    impl Drop for Before {
        fn drop(&mut self) {
            FOUND_LOCKED.replace(self.0.take());
        }
    }
    let _before = Before(FOUND_LOCKED.replace(found));
    ask()
}

/// `ask`, for another thread to make for the sweep this one asks for.
fn for_the_sweep<T>(ask: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let found = FOUND_LOCKED.with_borrow(Clone::clone);
    move || asking_for(found, ask)
}

/// The one row `function` of the record answers, given `of`, which reads
/// rows under a lock on each. In a sweep, its wait for one is bounded in the
/// same statement, so it costs no round trip, and ends with it.
pub(crate) fn read_locking(
    client: &mut postgres::Client,
    function: &str,
    of: [&(dyn postgres::types::ToSql + Sync); 2],
) -> Result<postgres::Row, postgres::Error> {
    let [store, item] = of;
    let Some(found) = FOUND_LOCKED.with_borrow(Clone::clone) else {
        let read = format!("SELECT * FROM {function}($1, $2)");
        return client.query_one(&read, &[store, item]);
    };
    let waits = match found.load(Ordering::SeqCst) {
        true => Duration::ZERO,
        false => answering::left()
            .unwrap_or(ANSWERS_WITHIN)
            .saturating_sub(REFUSAL_COMES_BACK),
    };
    // The function reads the bound's row, so it is called after it is set.
    let read = format!(
        "SELECT answer.* FROM (SELECT set_config('lock_timeout', $3, true) AS set) AS bounded
          CROSS JOIN LATERAL
                {function}(CASE WHEN bounded.set IS NOT NULL THEN $1::text END, $2) AS answer"
    );
    // At least 1 ms: 0 would be no bound.
    let waits = waits.as_millis().max(1).to_string();
    let answer = client.query_one(&read, &[store, item, &waits]);
    if answer.as_ref().is_err_and(row_locked) {
        found.store(true, Ordering::SeqCst);
    }
    answer
}

fn row_locked(failed: &postgres::Error) -> bool {
    failed.code() == Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE)
}

/// The words of `failed`, a [`read_locking`]'s.
pub(crate) fn said_locking(failed: &postgres::Error) -> String {
    match row_locked(failed) {
        true => format!("{ROW_LOCKED}: {}", said(failed)),
        false => said(failed),
    }
}

/// What `look` reads of a store's other databases under a lock in one of
/// them, waited for as [`in_time`] waits for the record.
pub fn elsewhere_in_time<T: Send + 'static>(
    look: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let words = |failed: &str| format!("the store's other databases were not read: {failed}");
    answered(&LOOKING, words, whole_bound(), move || Ok(look()))
}

/// The asks of one of a store's databases not answered yet, counted for it
/// alone: one that never answers refuses no ask of another.
#[derive(Clone, Default)]
pub struct Asks(Arc<Mutex<BTreeMap<u64, Deadline>>>);

impl Asks {
    /// What `look` reads of this database, its connection's checkout with
    /// it, waited for no longer than [`ANSWERS_WITHIN`], nor than the request
    /// it is read for has ([`answering::read_within`]).
    pub fn in_time<T: Send + 'static>(
        &self,
        look: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let within = answering::read_within(ANSWERS_WITHIN);
        one_of(each_within(within, ANSWERS_WITHIN, [(self, look)]))
    }

    /// [`Self::in_time`], of a change of this database: waited for no longer
    /// than `bound`, nor than its caller's own time ([`answering::until`]),
    /// and not ended by the request it is made for.
    pub fn within<T: Send + 'static>(
        &self,
        bound: Duration,
        look: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, String> {
        let within = answering::within(bound);
        one_of(each_within(within.into(), bound, [(self, look)]))
    }

    /// What `read` reads in a session on the record `open` opens, which may
    /// list a store's items: a record that has not answered its first
    /// statement within [`ANSWERS_WITHIN`] is silent, and one that has is
    /// given [`LISTS_WITHIN`] in all, the opening with it; neither past its
    /// caller's own time ([`answering::until`]).
    pub fn list_in_time<T: Send + 'static>(
        &self,
        open: &Arc<OpenRecord>,
        read: impl FnOnce(&mut postgres::Client) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        self.list_in_time_by_type(&by_type(open), read)
            .map_err(|unread| unread.to_string())
    }

    /// [`Self::list_in_time`], a session refused for a right its login lacks
    /// told by its type and never as the record's silence.
    pub fn list_in_time_by_type<T: Send + 'static>(
        &self,
        open: &Arc<OpenByType>,
        read: impl FnOnce(&mut postgres::Client) -> Result<T, String> + Send + 'static,
    ) -> Result<T, Unread> {
        let (answers_within, answered_by) = answering::within(ANSWERS_WITHIN);
        let (lists_within, listed_by) = answering::within(LISTS_WITHIN);
        let lists_until = Deadline::after(LISTS_WITHIN);
        let asked = in_its_callers_time(answered_by)
            .and_then(|()| self.began(Deadline::after(ANSWERS_WITHIN)));
        let ask = Ask(self.clone(), asked.map_err(|why| silent(&why))?);
        let (say, said) = mpsc::channel();
        let open = Arc::clone(open);
        std::thread::Builder::new()
            .name("record-list".into())
            .spawn(for_the_sweep(move || {
                answering::given_up_at(answered_by);
                let mut lacks = None;
                let opening = || {
                    open().map_err(|failed| {
                        lacks = failed.no_right().then(|| failed.clone());
                        failed.to_string()
                    })
                };
                let read = opened(opening).and_then(|mut client| {
                    client
                        .simple_query("SELECT 1")
                        .map_err(|failed| silent(&failed.to_string()))?;
                    ask.waited_for_until(lists_until);
                    answering::given_up_at(listed_by);
                    let _ = say.send(None);
                    read(&mut client).map_err(silent_where_cancelled)
                });
                let read = read.map_err(|failed| lacks.unwrap_or(Unread::Failed(failed)));
                let _ = say.send(Some(read));
                drop(ask);
            }))
            .map_err(|failed| silent(&failed.to_string()))?;
        let (mut within, mut until) = (answers_within, answered_by);
        loop {
            match said.recv_timeout(until.left()) {
                Ok(Some(read)) => return read,
                Ok(None) => (within, until) = (lists_within, listed_by),
                Err(_) => {
                    let failed = format!("{GIVEN_UP} {} ms", within.as_millis());
                    return Err(Unread::Failed(silent(&failed)));
                }
            }
        }
    }

    /// One more ask, its own bound ending at `until`, its number: none while
    /// [`UNANSWERED_AT_MOST`] are given up on and still waiting. One within
    /// its own bound is not counted, whenever its caller ended it, so many at
    /// once are refused nothing.
    fn began(&self, until: Deadline) -> Result<u64, String> {
        let mut waiting = self.0.lock().expect("the asks poisoned");
        let given_up = waiting
            .values()
            .filter(|until| until.left().is_zero())
            .count();
        if given_up >= UNANSWERED_AT_MOST {
            return Err(format!("{given_up} reads are not answered"));
        }
        let ask = waiting.last_key_value().map_or(0, |(last, _)| last + 1);
        waiting.insert(ask, until);
        Ok(ask)
    }
}

/// Refused where nothing is left until `end`, an ask's caller's.
fn in_its_callers_time(end: Deadline) -> Result<(), String> {
    match end.left().is_zero() {
        true => Err(seat::CALLERS_TIME_SPENT.to_string()),
        false => Ok(()),
    }
}

/// An ask of a database, over when dropped: answered, refused or panicked.
struct Ask(Asks, u64);

impl Ask {
    /// Its own bound ends at `until` from here on, where it is not given up on
    /// yet: its database has answered, and is slow, not silent.
    fn waited_for_until(&self, until: Deadline) {
        let mut waiting = self.0 .0.lock().expect("the asks poisoned");
        if let Some(at) = waiting.get_mut(&self.1) {
            if !at.left().is_zero() {
                *at = until;
            }
        }
    }
}

impl Drop for Ask {
    fn drop(&mut self) {
        if let Ok(mut waiting) = self.0 .0.lock() {
            waiting.remove(&self.1);
        }
    }
}

/// Several databases asked at once, each on its own thread: the answers as
/// they come, then why for each that gave none within [`ANSWERS_WITHIN`].
pub fn each_in_time<'a, T: Send + 'static, L: FnOnce() -> T + Send + 'static>(
    looks: impl IntoIterator<Item = (&'a Asks, L)>,
) -> impl Iterator<Item = Result<T, String>> {
    let within = answering::within(ANSWERS_WITHIN);
    each_within(within.into(), ANSWERS_WITHIN, looks)
}

fn one_of<T>(mut answers: impl Iterator<Item = Result<T, String>>) -> Result<T, String> {
    answers.next().unwrap_or_else(|| Err("not asked".into()))
}

/// `looks` waited for as `waited` says, each counted as given up on past its
/// own `bound` alone.
fn each_within<'a, T: Send + 'static, L: FnOnce() -> T + Send + 'static>(
    waited: Waited,
    bound: Duration,
    looks: impl IntoIterator<Item = (&'a Asks, L)>,
) -> impl Iterator<Item = Result<T, String>> {
    let until = waited.until;
    let (answer, answers) = mpsc::channel();
    let own = Deadline::after(bound);
    let mut asked = 0;
    for (asks, look) in looks {
        asked += 1;
        let look = for_the_sweep(look);
        let begun = in_its_callers_time(until)
            .and_then(|()| asks.began(own))
            .and_then(|ask| {
                let (ask, answer) = (Ask(asks.clone(), ask), answer.clone());
                std::thread::Builder::new()
                    .name("database-read".into())
                    .spawn(move || {
                        let _ask = ask;
                        answering::given_up_at(until);
                        let _ = answer.send(Ok(look()));
                    })
                    .map_err(|failed| failed.to_string())
            });
        if let Err(why) = begun {
            let _ = answer.send(Err(why));
        }
    }
    (0..asked).map(move |_| {
        answers
            .recv_timeout(until.left())
            .unwrap_or_else(|_| Err(not_answered(waited)))
    })
}

fn answered<T: Send + 'static>(
    asking: &'static AtomicUsize,
    silent: fn(&str) -> String,
    waited: Waited,
    ask: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    struct Asking(&'static AtomicUsize);
    impl Drop for Asking {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let until = waited.until;
    in_its_callers_time(until).map_err(|spent| silent(&spent))?;
    let before = asking.fetch_add(1, Ordering::SeqCst);
    let asking = Asking(asking);
    if before >= UNANSWERED_AT_MOST {
        return Err(silent(&format!("{before} reads are not answered")));
    }
    let (answer, answered) = mpsc::channel();
    let ask = for_the_sweep(ask);
    std::thread::Builder::new()
        .name("record-read".into())
        .spawn(move || {
            let _asking = asking;
            answering::given_up_at(until);
            let _ = answer.send(ask());
            close_left();
        })
        .map_err(|failed| silent(&failed.to_string()))?;
    let answer = answered.recv_timeout(until.left());
    answer.unwrap_or_else(|_| Err(silent(&not_answered(waited))))
}

/// The kept sessions dropped and not closed yet.
static LEFT: Mutex<Vec<postgres::Client>> = Mutex::new(Vec::new());

/// A session on the record kept from one ask to the next, or by an ask that
/// may be refused unasked. Closing one waits for its server, and whoever
/// drops it may hold a lock: it is closed by a read of the record, in the
/// time that has, never by the thread that drops it. No read to be had, the
/// next one closes it.
pub struct Kept(Option<postgres::Client>);

impl Kept {
    pub fn new(client: postgres::Client) -> Self {
        Self(Some(client))
    }

    /// The session itself, for the thread of an ask, which may wait for it.
    pub fn taken(mut self) -> postgres::Client {
        self.0.take().expect("held until taken or dropped")
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        if let Some(client) = self.0.take() {
            let mut left = LEFT.lock().unwrap_or_else(PoisonError::into_inner);
            left.push(client);
            drop(left);
            // Its thread closes what is left once it has answered.
            let _ = answered(&ASKING, silent, whole_bound(), || Ok(()));
        }
    }
}

/// Each session left is closed here, one at a time: another read closes the
/// next while this one waits.
fn close_left() {
    let next = || {
        let mut left = LEFT.lock().unwrap_or_else(PoisonError::into_inner);
        left.pop()
    };
    while let Some(client) = next() {
        drop(client);
    }
}

/// The item's row and the actor's seat as an act read them.
#[derive(Clone)]
pub struct AsRead {
    open: Arc<OpenRecord>,
    item: Item,
    row: Assigned,
    seat: Seat,
    actor: Mover,
    /// One session for the acts made on one reading.
    session: Arc<Mutex<Option<Kept>>>,
}

impl AsRead {
    pub fn new(open: Arc<OpenRecord>, item: Item, row: Assigned, seat: Seat, actor: Mover) -> Self {
        Self {
            open,
            item,
            row,
            seat,
            actor,
            session: Arc::default(),
        }
    }

    /// The row this act goes by.
    pub fn row(&self) -> &Assigned {
        &self.row
    }

    /// The generation of the seat it acts by.
    pub fn generation(&self) -> u32 {
        self.actor.seat.generation
    }

    /// As after this move's switch, which answered `token` at `closing`: open
    /// in its target. A row that was open already, its open owed, stays it.
    pub fn switched(&self, token: Token, closing: u64) -> Self {
        let mut next = self.clone();
        if let Some((group, database)) = self.row.moving_to {
            next.row = Assigned {
                writer_group: group,
                database: Some(database),
                moving_to: None,
                token,
                closed_sequence: Some(closing),
                // The switch minted it, above every seat's.
                item_epoch: self.row.item_epoch.map(|_| token.epoch),
            };
        }
        next
    }

    /// As after this move's abort: open where it was, its token unchanged.
    pub fn aborted(&self) -> Self {
        let mut next = self.clone();
        next.row.moving_to = None;
        next
    }

    /// As [`Self::still`], for a move under way that asks between its parts,
    /// so as to end where its row or its seat changed and not at its let-go:
    /// a record that does not answer, or whose row is locked, or that its
    /// request left no time to ask, ends nothing, the let-go asks again. Nor
    /// does one that refuses this mover's login a right, which says nothing
    /// of the row.
    pub fn not_changed(&self) -> Result<(), String> {
        self.still().or_else(|why| match why {
            why if why.contains(seat::CONTROL_SILENT) || why.contains(ROW_LOCKED) => Ok(()),
            why if serving::lacks_a_right(&why) => Ok(()),
            why if why.contains(seat::CALLERS_TIME_SPENT) => Ok(()),
            why if why.contains(seat::CALLERS_TIME_ENDED) => Ok(()),
            why => Err(why),
        })
    }

    /// The database the item's last move came from, where the change of its
    /// switch says so ([`last_switch::source_of`]), read before a lock is
    /// held on what it is for: a row still as this reading has it, asked
    /// under the lock ([`Self::still`]), was switched by no other since.
    pub fn moved_from(&self) -> Result<Option<u32>, String> {
        let (item, row) = (self.item.clone(), self.row.clone());
        self.ask(move |client| last_switch::source_of(client, &item, &row))
    }

    /// What `read` answers in this reading's session, or in a new one where
    /// it has none that answers, in the time a read of the record has.
    fn ask<T: Send + 'static>(
        &self,
        read: impl Fn(&mut postgres::Client) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let ask = self.clone();
        in_time(move || {
            let keeps = |client| {
                if let Ok(mut kept) = ask.session.lock() {
                    *kept = Some(Kept::new(client));
                }
            };
            let kept = ask.session.lock().ok().and_then(|mut kept| kept.take());
            if let Some(mut client) = kept.map(Kept::taken) {
                match read(&mut client) {
                    // Refused for a locked row, it answers too.
                    Err(why) if !why.contains(ROW_LOCKED) => {}
                    answer => {
                        keeps(client);
                        return answer;
                    }
                }
            }
            let mut client = opened(&*ask.open)?;
            let answer = read(&mut client).map_err(silent_where_cancelled)?;
            keeps(client);
            Ok(answer)
        })
    }

    /// Whether the record still says what this act goes by, or why the act
    /// is not made: its row or its actor's seat changed, or the record silent.
    pub fn still(&self) -> Result<(), String> {
        let (item, seat) = (self.item.clone(), self.seat.clone());
        let (row, held) = self.ask(move |client| {
            let row = assignment::now(client, &item)?;
            Ok((row, seat::now(client, &seat)?))
        })?;
        let item = &self.item.item;
        if row.as_ref() != Some(&self.row) {
            return Err(format!(
                "the ownership record's row of {item} changed since it was read: nothing done on \
                 what it said"
            ));
        }
        if held.holder.as_deref() != Some(self.actor.holder.as_str())
            || (held.generation, held.epoch) != (self.actor.seat.generation, self.actor.seat.epoch)
        {
            return Err(format!(
                "{} no longer holds the seat it acts on {item} by: nothing done by it",
                self.actor.holder
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// A server that takes a connection and never answers is silent in time.
    #[test]
    fn a_record_that_never_answers_is_silent_in_time() {
        let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "postgres://nobody@{}/record?sslmode=disable",
            hangs.local_addr().unwrap()
        );
        let began = std::time::Instant::now();
        let asked = in_time(move || {
            postgres::Client::connect(&url, postgres::NoTls)
                .map(|_| ())
                .map_err(|failed| failed.to_string())
        });
        assert!(asked.unwrap_err().contains(seat::CONTROL_SILENT));
        assert!(began.elapsed() < Duration::from_secs(1));
    }

    /// Another database that never answers is given up on in time, and named
    /// as what it is, not as the record.
    #[test]
    fn a_database_that_never_answers_is_given_up_on_in_time() {
        let (_held, silent) = std::sync::mpsc::channel::<()>();
        let began = std::time::Instant::now();
        let looked = elsewhere_in_time(move || silent.recv_timeout(Duration::from_secs(3)));
        assert!(began.elapsed() < Duration::from_secs(1));
        let words = looked.unwrap_err();
        assert!(words.contains("other databases"), "{words}");
        assert!(!words.contains(seat::CONTROL_SILENT), "{words}");
    }

    /// An ask made in its caller's own time is waited for no longer than what
    /// is left of it, on whichever thread it is read.
    #[test]
    fn an_ask_is_given_up_on_at_its_callers_end() {
        let (_held, silent) = std::sync::mpsc::channel::<()>();
        let began = std::time::Instant::now();
        let asks = Asks::default();
        let asked = answering::until(Deadline::after(Duration::from_millis(100)), || {
            asks.in_time(move || silent.recv_timeout(Duration::from_secs(3)))
        });
        assert!(asked.is_err());
        assert!(began.elapsed() < Duration::from_millis(400));
    }

    /// An ask with nothing left of its caller's time is refused unasked, and
    /// said so: its database is not called silent for it.
    #[test]
    fn an_ask_with_its_callers_time_spent_is_refused_unasked() {
        let asks = Asks::default();
        let (looks, asked) = mpsc::channel();
        let opens = looks.clone();
        let open: Arc<OpenRecord> = Arc::new(move || {
            let _ = opens.send("listed");
            Err("not opened".to_string())
        });
        let (looked, listed) = answering::until(Deadline::after(Duration::ZERO), || {
            let looked = asks.in_time(move || looks.send("looked").is_ok());
            (looked, asks.list_in_time(&open, |_| Ok(())))
        });
        for words in [silent(&looked.unwrap_err()), listed.unwrap_err()] {
            assert!(words.contains("its caller's time was spent"), "{words}");
            assert!(!words.contains(seat::CONTROL_SILENT), "{words}");
        }
        // Each dropped with nothing said, whichever thread had it.
        drop(open);
        assert_eq!(asked.recv(), Err(mpsc::RecvError), "asked");
    }

    /// A read of the record's row made for a request ends before the
    /// request's deadline, whoever counts it; spent, the record is not asked,
    /// and is not called silent for it. A change of the record does not end
    /// by that deadline: its answer is waited for.
    #[test]
    fn a_requests_read_of_the_record_ends_before_its_deadline() {
        const SLOW: Duration = Duration::from_millis(600);
        let asks = Asks::default();
        let by = |left: u64, ask: &dyn Fn() -> Result<(), String>| {
            let began = Instant::now();
            let ends = began + Duration::from_millis(left);
            let asked = meridian_bus::read_after::within_deadline(Some(ends), ask);
            (asked, began.elapsed())
        };
        let slow = || crate::answering::tests::waits(SLOW);
        let reads: [&dyn Fn() -> Result<(), String>; 2] = [
            &|| {
                in_time(move || {
                    slow();
                    Ok(())
                })
            },
            &|| asks.in_time(slow).map_err(|why| silent(&why)),
        ];
        for read in reads {
            let (refused, took) = by(500, read);
            assert!(refused.is_err() && took < Duration::from_millis(500));
            let (refused, _) = by(0, read);
            let words = refused.unwrap_err();
            assert!(words.contains(seat::CALLERS_TIME_SPENT), "{words}");
            assert!(!words.contains(seat::CONTROL_SILENT), "{words}");
        }
        assert_eq!(by(0, &|| asks.within(ANSWERS_WITHIN, slow)).0, Ok(()));
    }

    /// A read given up on at its request's end, sooner than its record is
    /// called silent, says so in words of its own, which no one takes for a
    /// silence: the record answers in 400 ms, and the caller has 500 ms left.
    /// Its own bound passed, it is silent, whatever its request has left.
    #[test]
    fn a_read_its_request_gives_up_on_is_no_silence() {
        let waited = |left: u64, answers: u64| {
            let ends = Instant::now() + Duration::from_millis(left);
            let slow = Duration::from_millis(answers);
            meridian_bus::read_after::within_deadline(Some(ends), || {
                let record = in_time(move || {
                    crate::answering::tests::waits(slow);
                    Ok(())
                });
                let asks = Asks::default();
                let database = asks.in_time(move || crate::answering::tests::waits(slow));
                let unread = |why: String| crate::serving::unanswered(&why);
                [record.unwrap_err(), unread(database.unwrap_err())]
            })
        };
        for words in waited(500, 400) {
            assert!(words.contains("its caller's time ended"), "{words}");
            assert!(!crate::serving::is_silence(&words), "{words}");
        }
        for words in waited(5_000, 1_000) {
            assert!(crate::serving::is_silence(&words), "{words}");
        }
    }

    /// A reading of an item open at its writer, the record asked by `open`.
    fn read_by(open: Arc<OpenRecord>) -> AsRead {
        let token = Token {
            generation: 1,
            epoch: 1,
        };
        let row = Assigned {
            writer_group: 0,
            database: Some(0),
            moving_to: None,
            token,
            closed_sequence: None,
            item_epoch: None,
        };
        let seat = Seat {
            store: "bor".into(),
            writer_group: 0,
            writer_groups: 1,
        };
        let item = Item {
            store: "bor".into(),
            item: "P0".into(),
        };
        let actor = Mover {
            holder: "bor-0".into(),
            seat: token,
        };
        AsRead::new(open, item, row, seat, actor)
    }

    /// A move that asks between its parts whether its row changed is not
    /// ended by its request's time, as it is not by a silent record: the
    /// act it goes on to asks again, and is refused.
    #[test]
    fn a_requests_time_spent_says_nothing_changed() {
        let read = read_by(Arc::new(|| Err("asked".into())));
        meridian_bus::read_after::within_deadline(Some(Instant::now()), || {
            let refused = read.still().unwrap_err();
            assert!(refused.contains(seat::CALLERS_TIME_SPENT), "{refused}");
            assert_eq!(read.not_changed(), Ok(()));
        });
    }

    /// A session refused for a right its login lacks is told in the server's
    /// words, never as the record's silence; and a move under way, which
    /// asks between its parts, is ended by it no more than by a silence.
    #[test]
    fn a_session_refused_for_a_right_is_no_silence_and_ends_no_move() {
        let lacks = "the connect to the record: permission denied [sqlstate 42501]";
        let refused = opened(|| Err(lacks.into())).err().expect("refused");
        assert_eq!(refused, lacks);
        for words in [lacks, "no route to host"] {
            let read = read_by(Arc::new(|| Err(words.into())));
            assert!(read.still().unwrap_err().contains(words), "{words}");
            assert_eq!(read.not_changed(), Ok(()), "{words}");
        }
    }

    /// Asks ended by their callers refuse no other ask of a database that is
    /// slow and answers, until each is past its own bound.
    #[test]
    fn asks_ended_by_their_callers_are_not_given_up_on() {
        let asks = Asks::default();
        let (_held, slow) = mpsc::channel::<()>();
        let slow = Arc::new(Mutex::new(slow));
        let began = Instant::now();
        let look = || {
            let slow = Arc::clone(&slow);
            move || drop(slow.lock().map(|slow| slow.recv()))
        };
        let many = (0..UNANSWERED_AT_MOST).map(|_| (&asks, look()));
        let mut ended = answering::until(Deadline::after(Duration::from_millis(100)), || {
            each_in_time(many)
        });
        assert!(ended.all(|answer| answer.is_err()));
        assert!(began.elapsed() < ANSWERS_WITHIN, "ended by their callers");
        assert_eq!(asks.in_time(|| true), Ok(true));
        // One more, waited for to its own bound, which is after each of theirs.
        assert!(asks.in_time(look()).is_err());
        let refused = asks.in_time(|| true).unwrap_err();
        assert!(refused.contains("are not answered"), "{refused}");
    }

    /// A database that never answers holds up no other's answer, and asked
    /// past the most, it alone is refused unasked.
    #[test]
    fn one_database_that_never_answers_holds_up_no_other() {
        let (silent, healthy) = (Asks::default(), Asks::default());
        let (release, held) = mpsc::channel::<()>();
        let held = Arc::new(Mutex::new(held));
        let ask = |answers: bool| {
            let held = Arc::clone(&held);
            move || {
                if !answers {
                    let _ = held.lock().map(|held| held.recv());
                }
                answers
            }
        };
        let began = Instant::now();
        let mut both = each_in_time([(&silent, ask(false)), (&healthy, ask(true))]);
        assert_eq!(both.next(), Some(Ok(true)));
        assert!(began.elapsed() < ANSWERS_WITHIN);
        assert!(matches!(both.next(), Some(Err(_))));
        assert_eq!(both.next(), None);
        assert!(began.elapsed() < Duration::from_secs(1));

        let many = (0..UNANSWERED_AT_MOST).map(|_| (&silent, ask(false)));
        assert!(each_in_time(many).all(|answer| answer.is_err()));
        let began = Instant::now();
        let refused = silent.in_time(ask(true)).unwrap_err();
        assert!(refused.contains("are not answered"), "{refused}");
        assert!(began.elapsed() < ANSWERS_WITHIN);
        assert_eq!(healthy.in_time(ask(true)), Ok(true));
        // Answered again: each ask over, the next is asked.
        drop(release);
        let until = Instant::now() + Duration::from_secs(5);
        while silent.in_time(ask(true)).is_err() && Instant::now() < until {
            std::thread::yield_now();
        }
        assert_eq!(silent.in_time(ask(true)), Ok(true));
    }

    /// Listings of a database that has answered are slow, not given up on,
    /// for as long as each is waited for: as many as may be given up on
    /// refuse no other ask of it. One given up on before it answered is.
    #[tokio::test(start_paused = true)]
    async fn a_listing_still_waited_for_is_not_counted_as_given_up_on() {
        let asks = Asks::default();
        let ask = || {
            let asked = asks.began(Deadline::after(ANSWERS_WITHIN));
            asked.map(|ask| Ask(asks.clone(), ask))
        };
        let many = || -> Vec<Ask> { (0..UNANSWERED_AT_MOST).map(|_| ask().unwrap()).collect() };
        let listing = many();
        for ask in &listing {
            ask.waited_for_until(Deadline::after(LISTS_WITHIN));
        }
        tokio::time::advance(ANSWERS_WITHIN).await;
        assert!(ask().is_ok());
        tokio::time::advance(LISTS_WITHIN).await;
        assert!(ask().is_err());
        drop(listing);
        let given_up = many();
        tokio::time::advance(ANSWERS_WITHIN).await;
        assert!(ask().is_err());
        for ask in &given_up {
            ask.waited_for_until(Deadline::after(LISTS_WITHIN));
        }
        assert!(ask().is_err());
    }
}
