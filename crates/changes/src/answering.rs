//! Whether a store's database answers, and the sessions that say so (M2
//! 6.2; DL 2026-12-25, "A silent database is marked by a check").
//!
//! **A database is not answering** while a check of it has gone unanswered
//! for [`ANSWERS_WITHIN`] and nothing has been heard from it since: worked
//! out at each ask, never a flag a loop clears. A check is an ask no lock or
//! statement delays: the empty query a session is given at checkout, a
//! connection being opened, or one look, started by a waiter that finds no
//! free session and has heard nothing for the bound ([`Sessions::get`]) and
//! made on a thread of its own, under no caller's time: the waiter leaves it
//! at its own end, or with the bound of a check already out. A statement
//! marks nothing, nor does a check its caller's time cuts short: its session
//! is closed, and a look started as its caller leaves. Heard is the server's:
//! its bytes, its reset or its close, not a wait this member or its kernel
//! ends. While it is not answering, asks are refused at once by its name, one
//! at a time let through to look.
//!
//! **A session is ended only by its caller's own time** ([`until`]). The
//! driver's blocking client has no way to end a statement whose server keeps
//! its end and answers nothing, and waits for that answer again as it is
//! dropped. So each session runs over a stream of this module's
//! ([`Listening`]), which fails the read it waits in as that time ends. A
//! COMMIT ended so would have no known outcome: no write runs under a
//! caller's time but one whose lost answer is ruled safe to ask again.
//!
//! A known limit: a server that answers checks and no statement is not
//! marked. Its pool's sessions are held, and waiters refused as busy.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::Duration;

use meridian_clock::Deadline;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::config::{Host, SslMode, SslNegotiation};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};

use crate::as_read::ANSWERS_WITHIN;
use crate::seat::CALLERS_TIME_ENDED;
use crate::tls::DatabaseTls;
use crate::DATABASE_GIVE_UP;

/// How often a waiter looks at whether its database still answers.
const LOOKS_EVERY: Duration = Duration::from_millis(100);

/// When a check is ended: just past its bound, its database known by then as
/// not answering.
const CHECKED_WITHIN: Duration = ANSWERS_WITHIN.saturating_add(LOOKS_EVERY);

/// What a refusal says of a database that is not answering.
pub const NOT_ANSWERING: &str = "does not answer";

/// What a read ended by its caller's own time says ([`until`]).
pub const NO_ANSWER_IN_TIME: &str = "no answer came in the time the ask is given";

thread_local! {
    /// The end of the time this thread's asks are given ([`until`]).
    static UNTIL: Cell<Option<Deadline>> = const { Cell::new(None) };
    /// Whether what this thread asks is for other requests too
    /// ([`for_others`]).
    static FOR_OTHERS: Cell<bool> = const { Cell::new(false) };
    /// The end of the wait for a session this thread is in, where its caller
    /// has one ([`Sessions::get_timeout`]): its check's too.
    static CHECKOUT: Cell<Option<Deadline>> = const { Cell::new(None) };
    /// Whether what this thread asks is a session's check, given its bound.
    static CHECKS: Cell<bool> = const { Cell::new(false) };
    /// Whether the session this thread gives back is to be closed.
    static CLOSES: Cell<bool> = const { Cell::new(false) };
}

// INTERIM(v32): a write's statement is not ended by its caller's time, and the deadline is not read again before COMMIT (M3 4.5 checks 4 and 5), so a write that meets a silent database is answered when the connection gives up, up to 5 s, and its asker is told nothing in its time; until the async conversions end its statements, the lake's with item 15 (A1) and the book's at v33.12, and v32 item 2 reads the deadline before COMMIT
/// `ask` made on this thread, each session it waits on ended at `end`: a
/// blocking client's connection is read on the thread that asks.
pub fn until<T>(end: Deadline, ask: impl FnOnce() -> T) -> T {
    let sooner = UNTIL.get().filter(|before| before.left() < end.left());
    ended_at(sooner.unwrap_or(end), ask)
}

/// Whether this thread's asks are given an end ([`until`]).
pub fn ends() -> bool {
    UNTIL.get().is_some()
}

/// `bound` from now and its end, or what is left of this thread's asks where
/// that is sooner, for what is asked for it on another.
pub fn within(bound: Duration) -> (Duration, Deadline) {
    sooner_of(bound, UNTIL.get())
}

/// How long an ask is waited for, its end, and whether that is the end of the
/// request it is made for, sooner than its own.
#[derive(Clone, Copy)]
pub(crate) struct Waited {
    pub(crate) within: Duration,
    pub(crate) until: Deadline,
    pub(crate) by_request: bool,
}

impl From<(Duration, Deadline)> for Waited {
    fn from((within, until): (Duration, Deadline)) -> Self {
        Self {
            within,
            until,
            by_request: false,
        }
    }
}

/// [`within`], of a read made for the request this thread answers: no longer
/// than that request has ([`callers_end`]). Never of a change, whose answer
/// is waited for once it is sent.
pub(crate) fn read_within(bound: Duration) -> Waited {
    let callers = callers_end();
    let (within, until) = sooner_of(bound, callers.map(|(end, _)| end));
    Waited {
        within,
        until,
        by_request: within < bound && callers.is_some_and(|(_, request)| request),
    }
}

fn sooner_of(bound: Duration, end: Option<Deadline>) -> (Duration, Deadline) {
    match end.map(|end| (end.left(), end)) {
        Some(sooner) if sooner.0 < bound => sooner,
        _ => (bound, Deadline::after(bound)),
    }
}

/// The deadline of the request this thread answers, where what it asks is
/// that one's alone ([`for_others`]).
fn requests_deadline() -> Option<std::time::Instant> {
    match FOR_OTHERS.get() {
        true => None,
        false => meridian_bus::read_after::deadline(),
    }
}

/// When whoever waits for what this thread asks stops waiting, where that is
/// known: its asks' own end ([`until`]), or the deadline of the request it
/// answers, less the time the answer needs to get back, where that is
/// sooner. A read of the record ends then, and a wait for a session sooner
/// ([`checkout_end`]). A statement ends by [`until`] alone. With it, whether
/// it is the request's. One instant, however often it is read.
fn callers_end() -> Option<(Deadline, bool)> {
    let back = Duration::from_nanos(meridian_bus::constants::ANSWER_BACK.unsigned_abs());
    let request = requests_deadline().map(|at| at.checked_sub(back).unwrap_or(at));
    let request = request.map(|at| (Deadline::at(at), true));
    let asks = UNTIL.get().map(|end| (end, false));
    let ends = [asks, request].into_iter().flatten();
    ends.min_by_key(|(end, _)| end.left())
}

/// When a wait for a session ends for its caller, its check with it:
/// [`callers_end`], and for a request the smaller of
/// `CHECKOUT_WAIT_MOST_SECONDS` and half of what its deadline leaves (M3 4.5,
/// check 3; 8.1), so what it asks on the session has the rest. Read once a
/// wait: half of what is left is another instant at each read.
fn checkout_end() -> Option<(Deadline, bool)> {
    let whole = callers_end();
    let Some(at) = requests_deadline() else {
        return whole;
    };
    let half = Deadline::at(at).left() / 2;
    let most = meridian_bus::constants::CHECKOUT_WAIT_MOST_SECONDS;
    let half = Deadline::after(half.min(most));
    match whole {
        Some((end, _)) if end.left() <= half.left() => whole,
        _ => Some((half, true)),
    }
}

/// `ask` made on this thread for other requests too, a batch's by its
/// leader, or for none, a sweep's; or what follows an act's first write,
/// which its request's time does not end. No wait of it ends by the deadline
/// this thread has, and it knows of none. One set inside it
/// is its own, for a hold ([`crate::moves::hold_now`]), and ends no wait for
/// a session still.
pub fn for_others<T>(ask: impl FnOnce() -> T) -> T {
    let before = FOR_OTHERS.replace(true);
    let _before = Restores(|| FOR_OTHERS.set(before));
    meridian_bus::read_after::within_deadline(None, ask)
}

/// Whether nothing is left until `end`, where there is one.
fn spent(end: Option<Deadline>) -> bool {
    end.is_some_and(|end| end.left().is_zero())
}

fn ended_at<T>(end: Deadline, ask: impl FnOnce() -> T) -> T {
    let before = UNTIL.replace(Some(end));
    let _before = Restores(|| UNTIL.set(before));
    ask()
}

/// What this thread held before an ask, restored however it is left.
struct Restores<F: FnMut()>(F);

impl<F: FnMut()> Drop for Restores<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// This thread's asks, for one waited for elsewhere until `given_up`, ended
/// just after it: whoever waits has given up by then, in its own words.
pub(crate) fn given_up_at(given_up: Deadline) {
    UNTIL.set(Some(Deadline::after(given_up.left() + LOOKS_EVERY)));
}

/// What is left until whoever waits for this thread's ask gives up on it
/// ([`given_up_at`]); none where its asks are given no end.
pub(crate) fn left() -> Option<Duration> {
    let end = UNTIL.get();
    end.map(|end| end.left().saturating_sub(LOOKS_EVERY))
}

/// How long a pool asked outside [`Sessions`] is waited on before it is
/// asked again ([`from_pool_within`]). Each ask made while none is idle
/// begins another open, up to the pool's size.
pub const ASKED_AGAIN_EVERY: Duration = Duration::from_millis(100);

/// What a pool says of a wait that ended with no attempt's words to give.
const NO_WORDS: &str = "timed out waiting for connection";

// INTERIM(v33): a session refused for its login or its password is taken for a database that did not answer, and its asker told to ask again, which mends neither, by the book ([`Sessions`]) and, at a read of their changes, by the configuration, instrument and street stores (asked here): the pool gives the refusal's words without an SQLSTATE; until the wait for a session is the request's own task's, v33.12, and keeps the refusal's code
/// A session from `pool`, waited for as long as the pool's own time
/// ([`from_pool_within`]).
pub fn from_pool<M: r2d2::ManageConnection>(
    pool: &r2d2::Pool<M>,
) -> Result<r2d2::PooledConnection<M>, r2d2::Error> {
    from_pool_within(pool, pool.connection_timeout())
}

// INTERIM(v32): the waiters on the four pools asked here (the configuration, instrument and street stores' and the dashboard's sign-in) are not served in the order they asked, so on a pool wholly held one that asked later may be given the session and one before it refused at the pool's own 30 s; until a request's wait for a session ends by its deadline there too (M3 4.5 check 3, v32 item 2), when none waits that long
/// A session from `pool`, waited for `wait` at most and no longer than its
/// caller's own time ([`until`]), the pool asked again every
/// [`ASKED_AGAIN_EVERY`]. A pool that keeps none idle wakes no waiter when a
/// session is given back broken and dropped: asked once, a waiter on a pool
/// wholly held slept out its wait beside a database that answers. Each ask
/// joins the pool's queue again at its end, and no place is kept as
/// [`Sessions`] keeps one, so waiters are not served in the order they
/// asked. None in the time, it is refused in the pool's words with the last
/// attempt's own, kept here: each ask that times out takes them from the
/// pool, and the last may find none. Where the pool has a session open by
/// then, it is refused in the pool's bare words, where an ask had them: the
/// pool is full, and an attempt's may be of a failure that is over.
pub fn from_pool_within<M: r2d2::ManageConnection>(
    pool: &r2d2::Pool<M>,
    wait: Duration,
) -> Result<r2d2::PooledConnection<M>, r2d2::Error> {
    let caller = UNTIL.get().filter(|end| end.left() < wait);
    let end = caller.unwrap_or_else(|| Deadline::after(wait));
    let (mut said, mut bare) = (None, None);
    loop {
        match pool.get_timeout(end.left().min(ASKED_AGAIN_EVERY)) {
            Ok(session) => return Ok(session),
            Err(none) if none.to_string() != NO_WORDS => said = Some(none),
            Err(none) => bare = Some(none),
        }
        if end.left().is_zero() {
            let refused = match pool.state().connections {
                0 => said.or(bare),
                _ => bare.or(said),
            };
            return Err(refused.expect("asked once at least"));
        }
    }
}

/// What the checks of a database asked and what was heard from it, by every
/// session a store has on it.
pub struct Answers {
    name: Mutex<String>,
    said: Mutex<Said>,
}

struct Said {
    /// The end of the bound of the first check since anything was heard.
    unanswered: Option<Deadline>,
    /// The end of the bound since it was last heard from.
    quiet: Deadline,
    /// Whether a look is under way.
    looking: bool,
}

impl Answers {
    /// Of the database `name` says, as a refusal names it.
    pub fn of(name: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            name: Mutex::new(name.into()),
            said: Mutex::new(Said {
                unanswered: None,
                quiet: Deadline::after(ANSWERS_WITHIN),
                looking: false,
            }),
        })
    }

    /// Named `name` from here on.
    pub fn named(&self, name: impl Into<String>) {
        *self.name.lock().unwrap_or_else(PoisonError::into_inner) = name.into();
    }

    fn said(&self) -> std::sync::MutexGuard<'_, Said> {
        self.said.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A check was sent.
    fn checked(&self) {
        self.said()
            .unanswered
            .get_or_insert_with(|| Deadline::after(ANSWERS_WITHIN));
    }

    /// The server was heard.
    fn heard(&self) {
        let mut said = self.said();
        said.unanswered = None;
        said.quiet = Deadline::after(ANSWERS_WITHIN);
    }

    /// The end of the bound of a check already sent and unanswered: none
    /// where none is out.
    fn check_out(&self) -> Option<Deadline> {
        self.said().unanswered
    }

    /// Whether nothing was heard from it for the bound, asked or not.
    fn quiet(&self) -> bool {
        self.said().quiet.left().is_zero()
    }

    /// Why an ask of it is refused, where it is not answering by what was
    /// checked and heard until now.
    pub fn refusal(&self) -> Option<String> {
        let unanswered = self.said().unanswered;
        let silent = unanswered.is_some_and(|end| end.left().is_zero());
        silent.then(|| {
            let name = self.name.lock().unwrap_or_else(PoisonError::into_inner);
            format!("{name} {NOT_ANSWERING}: ask again")
        })
    }

    /// Why an ask of it that was given up on, for `why`, is refused: by its
    /// name, whether it is not answering or its sessions are all held.
    pub fn given_up_on(&self, why: &str) -> String {
        self.refusal().unwrap_or_else(|| {
            let name = self.name.lock().unwrap_or_else(PoisonError::into_inner);
            format!("{name}: {why}")
        })
    }
}

/// The one look under way; the next may be once it is dropped.
struct Looking(Arc<Answers>);

impl Looking {
    /// None where another is under way.
    fn begun(answers: &Arc<Answers>) -> Option<Self> {
        let before = std::mem::replace(&mut answers.said().looking, true);
        (!before).then(|| Self(Arc::clone(answers)))
    }
}

impl Drop for Looking {
    fn drop(&mut self) {
        self.0.said().looking = false;
    }
}

/// Why no session was given.
#[derive(Debug)]
pub enum NoSession {
    /// The database is not answering: refused by its name.
    NotAnswering(String),
    /// None was free for as long as the ask waits for one, made for no one
    /// request or given its turn: nothing is said of the database.
    Busy(String),
    /// Every session was held through the wait of an ask made for a request,
    /// whichever end it had: refused for load (M3 4.5, check 3). Nothing of
    /// it was sent, so it is asked again either way, its database known to
    /// answer or not.
    NoneFree(String),
    /// The time of the request it is asked for was over before it waited, or
    /// ended as the session given it was opened or checked: nothing is known
    /// of its database, and it is no silence of it ([`CALLERS_TIME_ENDED`]).
    TimeEnded(String),
}

impl std::fmt::Display for NoSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (NoSession::NotAnswering(why)
        | NoSession::Busy(why)
        | NoSession::NoneFree(why)
        | NoSession::TimeEnded(why)) = self;
        f.write_str(why)
    }
}

impl std::error::Error for NoSession {}

/// A session from a store's pool, back in it once dropped and its place
/// then the next waiter's: in that order, as the fields are.
pub struct Session {
    session: r2d2::PooledConnection<Opens>,
    /// Whether its connection is closed then ([`Self::closed_where`]).
    closes: Option<Arc<AtomicBool>>,
    _place: OwnedSemaphorePermit,
}

impl Session {
    /// Its connection closed as it is given back, where `closes` is set by
    /// then, and none opened in its place until one is next asked for: a
    /// server's session keeps what it learnt of each table it read for as
    /// long as it lives.
    pub fn closed_where(&mut self, closes: Arc<AtomicBool>) {
        self.closes = Some(closes);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // The session is dropped next, on this thread, and its pool asks
        // `has_broken` of it.
        let closes = self.closes.as_ref();
        CLOSES.set(closes.is_some_and(|closes| closes.load(Ordering::Relaxed)));
    }
}

impl std::ops::Deref for Session {
    type Target = postgres::Client;
    fn deref(&self) -> &postgres::Client {
        &self.session
    }
}

impl std::ops::DerefMut for Session {
    fn deref_mut(&mut self) -> &mut postgres::Client {
        &mut self.session
    }
}

/// Wakes the thread that waits for its place.
struct Wakes(Thread);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// A store's pool of sessions on one database, and whether it answers.
#[derive(Clone)]
pub struct Sessions {
    pool: r2d2::Pool<Opens>,
    /// A place for each session the pool may have, given in the order they
    /// were asked for: the pool's own queue is left to look at the database,
    /// and joined again at its end.
    places: Arc<Semaphore>,
    opens: Opens,
    answers: Arc<Answers>,
}

/// How a pool's sessions are made: [`Sessions::new`], or
/// [`Sessions::without_waiting`].
pub type Made = fn(
    r2d2::Builder<Opens>,
    postgres::Config,
    DatabaseTls,
    Arc<Answers>,
) -> Result<Sessions, r2d2::Error>;

impl Sessions {
    /// `pool`'s, on the database `config` names, `answers` told of each.
    pub fn new(
        pool: r2d2::Builder<Opens>,
        config: postgres::Config,
        tls: DatabaseTls,
        answers: Arc<Answers>,
    ) -> Result<Self, r2d2::Error> {
        let opens = Opens::new(config, tls, Some(Arc::clone(&answers)));
        let pool = crate::built(pool.test_on_check_out(true), opens.clone())?;
        Ok(Self::of(pool, opens, answers))
    }

    /// [`Self::new`], made whether its database answers or not: an ask while
    /// it does not is refused as any other is.
    pub fn without_waiting(
        pool: r2d2::Builder<Opens>,
        config: postgres::Config,
        tls: DatabaseTls,
        answers: Arc<Answers>,
    ) -> Result<Self, r2d2::Error> {
        let opens = Opens::new(config, tls, Some(Arc::clone(&answers)));
        let pool = pool.test_on_check_out(true).build_unchecked(opens.clone());
        Ok(Self::of(pool, opens, answers))
    }

    fn of(pool: r2d2::Pool<Opens>, opens: Opens, answers: Arc<Answers>) -> Self {
        let places = Arc::new(Semaphore::new(pool.max_size() as usize));
        Self {
            pool,
            places,
            opens,
            answers,
        }
    }

    pub fn answers(&self) -> &Arc<Answers> {
        &self.answers
    }

    /// The pool's own time for a session.
    pub fn wait(&self) -> Duration {
        self.pool.connection_timeout()
    }

    /// A session, waited for as long as the pool's own time.
    pub fn get(&self) -> Result<Session, NoSession> {
        self.get_timeout(self.pool.connection_timeout())
    }

    /// A session that has answered its check, waited for `wait` at most, in
    /// the order asked, and no longer than its caller's own time ([`until`]),
    /// nor than half of what the request it is asked for has left
    /// ([`checkout_end`]).
    /// Its database not answering, then or meanwhile, it is refused by name;
    /// held up by the pool alone, by itself; ended by the request's time, by
    /// that. Every session held until its wait ended, whichever end came
    /// first, one asked for a request is refused for load.
    pub fn get_timeout(&self, wait: Duration) -> Result<Session, NoSession> {
        let (callers, request) = checkout_end().unzip();
        let before = CHECKOUT.replace(callers);
        let _before = Restores(|| CHECKOUT.set(before));
        let sooner = callers.filter(|end| end.left() < wait);
        let by_request = sooner.is_some() && request == Some(true);
        let end = sooner.unwrap_or_else(|| Deadline::after(wait));
        if self.answers.refusal().is_some() {
            self.look(None)?;
        }
        if by_request && end.left().is_zero() {
            return Err(NoSession::TimeEnded(CALLERS_TIME_ENDED.into()));
        }
        let waker = Waker::from(Arc::new(Wakes(thread::current())));
        let mut waits = Context::from_waker(&waker);
        let mut turn = pin!(Arc::clone(&self.places).acquire_owned());
        let mut place = None;
        let mut busy = "timed out waiting for connection: every session is held".to_string();
        while !end.left().is_zero() {
            let next = end.left().min(LOOKS_EVERY);
            if place.is_none() {
                if let Poll::Ready(given) = turn.as_mut().poll(&mut waits) {
                    place = Some(given.expect("the places are never closed"));
                }
            }
            match place.take() {
                Some(given) => match self.pool.get_timeout(next) {
                    // Unasked, its caller's time over: idle again.
                    Ok(_) if spent(callers) => place = Some(given),
                    Ok(session) => {
                        return Ok(Session {
                            session,
                            closes: None,
                            _place: given,
                        })
                    }
                    Err(none) => (place, busy) = (Some(given), none.to_string()),
                },
                None => thread::park_timeout(next),
            }
            if let Some(why) = self.answers.refusal() {
                return Err(NoSession::NotAnswering(why));
            }
            // Quiet ends before the bound of a check sent since it was last
            // heard from: a look then is waited for until that bound ends.
            // Waited for to its own end, this ask waited two.
            if self.answers.quiet() {
                self.look(self.answers.check_out())?;
            }
        }
        Err(match place {
            None if requests_deadline().is_some() => {
                NoSession::NoneFree(self.answers.given_up_on(&busy))
            }
            Some(_) if by_request => NoSession::TimeEnded(format!("{CALLERS_TIME_ENDED}: {busy}")),
            _ => NoSession::Busy(busy),
        })
    }

    /// One look at the database outside the pool, waited for by the ask that
    /// starts it: refused by its name where it is not answering after that,
    /// or while another's look is under way. Beside a check `out` already it
    /// is waited for until that check's bound ends, and is not made after.
    fn look(&self, out: Option<Deadline>) -> Result<(), NoSession> {
        if !spent(out) {
            let ends = [CHECKOUT.get(), out].into_iter().flatten();
            let waited = ends.min_by_key(Deadline::left);
            self.opens.look_on(thread::Builder::new(), waited);
        }
        match self.answers.refusal() {
            Some(why) => Err(NoSession::NotAnswering(why)),
            None => Ok(()),
        }
    }
}

/// Opens a database's sessions, each over a [`Listening`] stream.
#[derive(Clone)]
pub struct Opens {
    config: postgres::Config,
    watched: Watched,
}

impl Opens {
    /// `config`'s sessions, over TLS as it asks; `answers` told of each.
    pub fn new(
        mut config: postgres::Config,
        tls: DatabaseTls,
        answers: Option<Arc<Answers>>,
    ) -> Self {
        // The stream is given to the connector only where the driver leaves
        // the server's answer about TLS to it, so all three modes do. A
        // socket's file has no name to hand it: such a session is the
        // driver's own.
        let asks = config.get_ssl_negotiation() == SslNegotiation::Postgres;
        let mode = config.get_ssl_mode();
        let named = |host: &Host| matches!(host, Host::Tcp(_));
        if config.get_hosts().iter().all(named) {
            config.ssl_mode(SslMode::Require);
            config.ssl_negotiation(SslNegotiation::Direct);
        }
        Self {
            config,
            watched: Watched {
                tls,
                mode,
                asks,
                looks: false,
                answers,
            },
        }
    }

    /// A session, given up on where the server takes the connection and has
    /// not answered within [`DATABASE_GIVE_UP`].
    pub fn open(&self) -> Result<postgres::Client, postgres::Error> {
        let end = Deadline::after(DATABASE_GIVE_UP);
        until(end, || self.connects(&self.config, self.watched.clone()))
    }

    /// [`Self::look`] on a thread of its own, where none is under way: it
    /// ends by itself, whoever started it, and is waited for here until
    /// `waited` at most. One whose thread does not start is no look, and
    /// marks nothing.
    fn look_on(&self, thread: thread::Builder, waited: Option<Deadline>) {
        let answers = self.watched.answers.as_ref();
        let Some(looking) = answers.and_then(Looking::begun) else {
            return;
        };
        let (ends, ended) = mpsc::channel::<()>();
        let opens = self.clone();
        let started = thread.name("database-look".into()).spawn(move || {
            opens.look();
            drop(looking);
            drop(ends);
        });
        if let Err(failed) = started {
            tracing::warn!(%failed, "a look at a database was not started");
        }
        // Nothing is sent: the look's end closes the channel.
        match waited {
            Some(end) => drop(ended.recv_timeout(end.left())),
            None => drop(ended.recv()),
        }
    }

    /// A connection closed at the server's first byte, whatever it says, or
    /// as a check ends. Its bound is its own beside a check already out too:
    /// one cut short there could leave a check nobody waits for, and mark a
    /// database that answers.
    fn look(&self) {
        let mut config = self.config.clone();
        config.connect_timeout(ANSWERS_WITHIN);
        let mut watched = self.watched.clone();
        watched.looks = true;
        let end = Deadline::after(CHECKED_WITHIN);
        let _ = ended_at(end, || self.connects(&config, watched));
    }

    fn connects(
        &self,
        config: &postgres::Config,
        watched: Watched,
    ) -> Result<postgres::Client, postgres::Error> {
        let answers = watched.answers.clone();
        if let Some(answers) = &answers {
            answers.checked();
        }
        let opened = config.connect(watched);
        if let Some(answers) = answers {
            if opened.as_ref().err().is_none_or(|why| refused(why)) {
                answers.heard();
            }
        }
        opened
    }
}

/// Whether `failed` is the server's word, not a wait that ended here.
fn refused(failed: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(failed), |failed| failed.source())
        .find_map(|cause| cause.downcast_ref::<io::Error>())
        .is_none_or(by_the_server)
}

/// Whether `failed` is the server's reset or close: a wait this member's
/// kernel gave up on, or a network it can't reach, is not.
fn by_the_server(failed: &io::Error) -> bool {
    use io::ErrorKind::{BrokenPipe, ConnectionRefused, ConnectionReset, UnexpectedEof};
    matches!(
        failed.kind(),
        BrokenPipe | ConnectionRefused | ConnectionReset | UnexpectedEof
    )
}

impl r2d2::ManageConnection for Opens {
    type Connection = postgres::Client;
    type Error = postgres::Error;

    fn connect(&self) -> Result<postgres::Client, postgres::Error> {
        self.open()
    }

    /// The check each session taken from the pool is given. The pool drops
    /// one that failed and offers another, not waited for where its database
    /// is known by then as not answering. One its caller's time cuts short
    /// before its bound marks nothing: a look starts as its caller leaves.
    /// None other is checked for that caller: it would be ended too.
    fn is_valid(&self, client: &mut postgres::Client) -> Result<(), postgres::Error> {
        let callers = CHECKOUT.get();
        if spent(callers) {
            return Ok(());
        }
        let answers = self.watched.answers.as_ref();
        let within = match answers.and_then(|answers| answers.refusal()) {
            Some(_) => Duration::ZERO,
            None => CHECKED_WITHIN,
        };
        #[cfg(not(feature = "scratch"))]
        let asks = "";
        #[cfg(feature = "scratch")]
        let asks = crate::scratch::read_only::checked_out();
        let own = Deadline::after(within);
        let sooner = callers.filter(|end| end.left() < own.left());
        CHECKS.set(callers.is_none_or(|end| end.left() >= ANSWERS_WITHIN));
        let checked = ended_at(sooner.unwrap_or(own), || client.simple_query(asks));
        let counted = CHECKS.replace(false);
        if checked.is_err() && !counted && spent(callers) {
            self.look_on(thread::Builder::new(), callers);
        }
        checked.map(|_| ())
    }

    fn has_broken(&self, client: &mut postgres::Client) -> bool {
        CLOSES.take() || client.is_closed()
    }
}

/// The connector that hands the driver a session's stream, TLS or in the
/// clear as its configuration asked, over a [`Listening`] one.
#[derive(Clone)]
pub struct Watched {
    tls: DatabaseTls,
    mode: SslMode,
    /// Whether the server is asked for TLS first, as the driver asks it.
    asks: bool,
    /// Whether it ends at the server's first byte.
    looks: bool,
    answers: Option<Arc<Answers>>,
}

type Failed = Box<dyn std::error::Error + Send + Sync>;

/// A [`Watched`] stream being opened to the host named.
pub struct Opening {
    watched: Watched,
    host: String,
}

impl<S> MakeTlsConnect<S> for Watched
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = Stream;
    type TlsConnect = Opening;
    type Error = Failed;

    fn make_tls_connect(&mut self, host: &str) -> Result<Opening, Failed> {
        Ok(Opening {
            watched: self.clone(),
            host: host.to_string(),
        })
    }
}

impl<S> TlsConnect<S> for Opening
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = Stream;
    type Error = Failed;
    type Future = Pin<Box<dyn Future<Output = Result<Stream, Failed>> + Send>>;

    fn connect(self, socket: S) -> Self::Future {
        let Opening { mut watched, host } = self;
        Box::pin(async move {
            let mut socket = Listening {
                socket,
                answers: watched.answers.clone(),
                ends: None,
                ended: false,
            };
            let inner: Box<dyn TlsStream + Send + Unpin> = if secures(&watched, &mut socket).await?
            {
                let tls = &mut watched.tls;
                let tls = MakeTlsConnect::<Listening<S>>::make_tls_connect(tls, &host)?;
                Box::new(tls.connect(socket).await?)
            } else {
                Box::new(socket)
            };
            let answers = watched.answers;
            Ok(Stream { inner, answers })
        })
    }
}

/// Whether `socket` goes on over TLS: as the driver settles it for each
/// `sslmode`, the server asked first (the protocol's SSLRequest).
async fn secures<S>(watched: &Watched, socket: &mut S) -> Result<bool, Failed>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !watched.looks && (watched.mode == SslMode::Disable || !watched.asks) {
        return Ok(watched.mode != SslMode::Disable);
    }
    const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
    socket.write_all(&SSL_REQUEST).await?;
    match socket.read_u8().await? {
        _ if watched.looks => Err("the server answers".into()),
        b'S' => Ok(true),
        _ if watched.mode == SslMode::Prefer => Ok(false),
        _ => Err("server does not support TLS".into()),
    }
}

/// A session's socket: tells its database's [`Answers`] what is heard, and
/// ends the read its caller's time ends in.
pub struct Listening<S> {
    socket: S,
    answers: Option<Arc<Answers>>,
    ends: Option<Pin<Box<tokio::time::Sleep>>>,
    ended: bool,
}

impl<S: AsyncRead + Unpin> AsyncRead for Listening<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.ended {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        if let Poll::Ready(read) = Pin::new(&mut self.socket).poll_read(cx, into) {
            if let Some(answers) = &self.answers {
                if read.as_ref().err().is_none_or(by_the_server) {
                    answers.heard();
                }
            }
            return Poll::Ready(read);
        }
        self.ends = UNTIL.get().map(|end| Box::pin(end.passed()));
        let ends = self.ends.as_mut().map(|ends| ends.as_mut().poll(cx));
        if !ends.is_some_and(|ends| ends.is_ready()) {
            return Poll::Pending;
        }
        self.ended = true;
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            NO_ANSWER_IN_TIME,
        )))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Listening<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        from: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.ended {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        Pin::new(&mut self.socket).poll_write(cx, from)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for Listening<S> {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

/// A session's stream, over TLS or the socket itself: tells its database's
/// [`Answers`] of each check sent.
pub struct Stream {
    inner: Box<dyn TlsStream + Send + Unpin>,
    answers: Option<Arc<Answers>>,
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, into)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        from: &[u8],
    ) -> Poll<io::Result<usize>> {
        let wrote = Pin::new(&mut self.inner).poll_write(cx, from);
        if let (true, Poll::Ready(Ok(_)), Some(answers)) = (CHECKS.get(), &wrote, &self.answers) {
            answers.checked();
        }
        wrote
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl TlsStream for Stream {
    fn channel_binding(&self) -> ChannelBinding {
        self.inner.channel_binding()
    }
}

#[cfg(test)]
pub(crate) mod tests;
