//! Whether a store's database answers, and the sessions that say so (M2
//! 6.2; DL 2026-12-25, "CTO batch 1225c", A3).
//!
//! **A database is not answering** while an ask of it that holds a session,
//! or is connecting, was sent more than [`ANSWERS_WITHIN`] ago and nothing
//! was heard from it since: worked out at each ask from what was sent and
//! heard, never a flag a loop clears. Later asks are then refused at once,
//! by its name, but one at a time, let through to look; whatever is heard
//! ends it. A wait for the pool alone marks nothing ([`Sessions::get`]).
//!
//! **An ask given up on is ended.** The driver's blocking client has no way
//! to end a statement whose server keeps its end and answers nothing, and
//! waits for that answer again as it is dropped. So each session runs over a
//! stream of this module's ([`Watched`]), which fails the read it waits in:
//! at the end of the caller's time ([`until`]), or where the database is
//! silent past doubt ([`Stream::gives_up`]). The session is closed by it,
//! and a COMMIT it was waiting for has no known outcome, as one whose
//! connection the network ended.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use meridian_clock::Deadline;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio_postgres::config::{Host, SslMode, SslNegotiation};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};

use crate::as_read::ANSWERS_WITHIN;
use crate::serving::STATEMENT_TIMEOUT;
use crate::tls::DatabaseTls;
use crate::DATABASE_GIVE_UP;

/// How often a session waiting for its database looks at whether to go on.
const LOOKS_EVERY: Duration = Duration::from_millis(100);

/// What a refusal says of a database that is not answering.
pub const NOT_ANSWERING: &str = "does not answer";

thread_local! {
    /// The end of the time this thread's asks are given ([`until`]).
    static UNTIL: Cell<Option<Deadline>> = const { Cell::new(None) };
    /// Whether this thread's transaction runs without the serving session's
    /// statement_timeout ([`crate::serving::unbounded`]).
    static UNBOUNDED: Cell<bool> = const { Cell::new(false) };
    /// Whether the checkout under way on this thread had a session's check
    /// not answered: the pool then offers it no other to wait on as long.
    static NOT_CHECKED: Cell<bool> = const { Cell::new(false) };
}

/// `ask` made on this thread, each session it waits on ended at `end`: a
/// blocking client's connection is read on the thread that asks.
pub fn until<T>(end: Deadline, ask: impl FnOnce() -> T) -> T {
    struct Before(Option<Deadline>);
    impl Drop for Before {
        fn drop(&mut self) {
            UNTIL.set(self.0);
        }
    }
    let before = Before(UNTIL.get());
    let sooner = before.0.filter(|before| before.left() < end.left());
    UNTIL.set(Some(sooner.unwrap_or(end)));
    ask()
}

/// This thread's asks, for one waited for elsewhere until `given_up`, ended
/// just after it: whoever waits has given up by then, in its own words.
pub(crate) fn given_up_at(given_up: Deadline) {
    UNTIL.set(Some(Deadline::after(given_up.left() + LOOKS_EVERY)));
}

/// This thread's transaction has no statement_timeout: it is long, not
/// unanswered, until the thread takes its next session.
pub(crate) fn runs_unbounded() {
    UNBOUNDED.set(true);
}

/// What was sent to a database and heard from it, by every session a store
/// has on it.
pub struct Answers {
    name: Mutex<String>,
    said: Mutex<Said>,
}

#[derive(Default)]
struct Said {
    /// The end of the time the first ask sent since anything was heard is
    /// given.
    unanswered: Option<Deadline>,
    /// How many times it was heard from.
    heard: u64,
    /// How often it had been heard from where a session's check, which no
    /// load makes slow, was last not answered.
    unchecked: Option<u64>,
    /// Whether one ask is let through to look.
    looking: bool,
}

impl Answers {
    /// Of the database `name` says, as a refusal names it.
    pub fn of(name: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            name: Mutex::new(name.into()),
            said: Mutex::default(),
        })
    }

    /// Named `name` from here on.
    pub fn named(&self, name: impl Into<String>) {
        *self.name.lock().unwrap_or_else(PoisonError::into_inner) = name.into();
    }

    fn said(&self) -> std::sync::MutexGuard<'_, Said> {
        self.said.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An ask was sent, or a connection begun.
    fn sent(&self) {
        self.said()
            .unanswered
            .get_or_insert_with(|| Deadline::after(ANSWERS_WITHIN));
    }

    /// Something was heard: an answer, a refusal, or a session's end.
    fn heard(&self) {
        let mut said = self.said();
        said.unanswered = None;
        said.heard += 1;
    }

    fn times_heard(&self) -> u64 {
        self.said().heard
    }

    /// Why an ask of it is refused, where it is not answering by what was
    /// sent and heard until now.
    pub fn refusal(&self) -> Option<String> {
        let silent = self.said().silent();
        silent.then(|| self.words())
    }

    /// Why an ask of it that was given up on, for `why`, is refused: by its
    /// name, whether it is not answering or its sessions are all held.
    pub fn given_up_on(&self, why: &str) -> String {
        self.refusal().unwrap_or_else(|| {
            let name = self.name.lock().unwrap_or_else(PoisonError::into_inner);
            format!("{name}: {why}")
        })
    }

    /// Why an ask of it is refused.
    fn words(&self) -> String {
        let name = self.name.lock().unwrap_or_else(PoisonError::into_inner);
        format!("{name} {NOT_ANSWERING}: ask again")
    }

    /// An ask let through: any while it answers, one at a time while it does
    /// not, the rest refused by its name.
    fn admits(self: &Arc<Self>) -> Result<Admitted, String> {
        let mut said = self.said();
        let looks = said.silent();
        if looks && said.looking {
            drop(said);
            return Err(self.words());
        }
        said.looking |= looks;
        Ok(Admitted(looks.then(|| Arc::clone(self))))
    }
}

impl Said {
    fn silent(&self) -> bool {
        self.unanswered.is_some_and(|end| end.left().is_zero())
    }
}

/// An ask let through; where it looks, the next may once it is dropped.
struct Admitted(Option<Arc<Answers>>);

impl Drop for Admitted {
    fn drop(&mut self) {
        if let Some(answers) = &self.0 {
            answers.said().looking = false;
        }
    }
}

/// Why no session was given.
#[derive(Debug)]
pub enum NoSession {
    /// The database is not answering: refused by its name.
    NotAnswering(String),
    /// Every session was held for as long as the ask waits for one: nothing
    /// is said of the database.
    Busy(r2d2::Error),
}

impl std::fmt::Display for NoSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NoSession::NotAnswering(why) => f.write_str(why),
            NoSession::Busy(busy) => busy.fmt(f),
        }
    }
}

impl std::error::Error for NoSession {}

/// A session from a store's pool.
pub type Session = r2d2::PooledConnection<Opens>;

/// A store's pool of sessions on one database, and whether it answers.
#[derive(Clone)]
pub struct Sessions {
    pool: r2d2::Pool<Opens>,
    answers: Arc<Answers>,
}

impl Sessions {
    /// `pool`'s, on the database `config` names, `answers` told of each.
    pub fn new(
        pool: r2d2::Builder<Opens>,
        config: postgres::Config,
        tls: DatabaseTls,
        answers: Arc<Answers>,
    ) -> Result<Self, r2d2::Error> {
        let opens = Opens::new(config, tls, Some(Arc::clone(&answers)));
        let pool = pool.test_on_check_out(true).build(opens)?;
        Ok(Self { pool, answers })
    }

    pub fn answers(&self) -> &Arc<Answers> {
        &self.answers
    }

    /// A session, waited for as long as the pool's own time.
    pub fn get(&self) -> Result<Session, NoSession> {
        self.get_timeout(self.pool.connection_timeout())
    }

    /// A session that has answered its check, waited for `wait` at most
    /// while every one is held. Its database not answering, meanwhile or at
    /// the check, it is refused by name; held up by the pool alone, by
    /// itself.
    pub fn get_timeout(&self, wait: Duration) -> Result<Session, NoSession> {
        UNBOUNDED.set(false);
        let end = Deadline::after(wait);
        // The one let through to look finds no session where each has ended:
        // those the pool opens meanwhile look too, and it waits no longer
        // than any ask of a database that does not answer.
        let mut looks_until = None;
        loop {
            let admitted = self.answers.admits().map_err(NoSession::NotAnswering)?;
            if admitted.0.is_some() {
                let looks_until =
                    looks_until.get_or_insert_with(|| Deadline::after(ANSWERS_WITHIN));
                if looks_until.left().is_zero() {
                    return Err(NoSession::NotAnswering(self.answers.words()));
                }
            }
            NOT_CHECKED.set(false);
            match self.pool.get_timeout(end.left().min(LOOKS_EVERY)) {
                Ok(session) => return Ok(session),
                Err(_) if NOT_CHECKED.get() => {
                    return Err(NoSession::NotAnswering(self.answers.words()))
                }
                Err(busy) if end.left().is_zero() => return Err(NoSession::Busy(busy)),
                Err(_) => {}
            }
        }
    }
}

/// Opens a database's sessions, each over a [`Watched`] stream.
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
        let bounded = config
            .get_options()
            .is_some_and(|options| options.contains("statement_timeout="));
        Self {
            config,
            watched: Watched {
                tls,
                mode,
                asks,
                bounded,
                answers,
            },
        }
    }

    /// A session, given up on where the server takes the connection and has
    /// not answered within [`DATABASE_GIVE_UP`].
    pub fn open(&self) -> Result<postgres::Client, postgres::Error> {
        let answers = self.watched.answers.as_ref();
        if let Some(answers) = answers {
            answers.sent();
        }
        let opened = until(Deadline::after(DATABASE_GIVE_UP), || {
            self.config.connect(self.watched.clone())
        });
        // Refused is an answer; no answer in time is none.
        if opened.as_ref().err().is_some_and(|why| !timed_out(why)) {
            if let Some(answers) = answers {
                answers.heard();
            }
        }
        opened
    }
}

/// Whether `failed` is a wait that ended with no answer.
fn timed_out(failed: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(failed);
    while let Some(next) = cause {
        if let Some(io) = next.downcast_ref::<io::Error>() {
            return io.kind() == io::ErrorKind::TimedOut;
        }
        cause = next.source();
    }
    false
}

impl r2d2::ManageConnection for Opens {
    type Connection = postgres::Client;
    type Error = postgres::Error;

    fn connect(&self) -> Result<postgres::Client, postgres::Error> {
        self.open()
    }

    /// The check each session taken from the pool is given: not answered in
    /// [`ANSWERS_WITHIN`], by it or any other, its database is silent past
    /// doubt. One that had ended is dropped, and the pool gives another.
    fn is_valid(&self, client: &mut postgres::Client) -> Result<(), postgres::Error> {
        let within = match NOT_CHECKED.get() {
            true => Duration::ZERO,
            false => ANSWERS_WITHIN,
        };
        let before = self.watched.answers.as_ref().map(|a| a.times_heard());
        let check = Deadline::after(within);
        let checked = until(check, || client.simple_query("").map(|_| ()));
        if let (Err(_), Some(answers)) = (&checked, &self.watched.answers) {
            let mut said = answers.said();
            if Some(said.heard) == before && check.left().is_zero() {
                said.unchecked = before;
                NOT_CHECKED.set(true);
            }
        }
        checked
    }

    fn has_broken(&self, client: &mut postgres::Client) -> bool {
        client.is_closed()
    }
}

/// The connector that hands the driver a session's stream, TLS or in the
/// clear as its configuration asked, watched by this module.
#[derive(Clone)]
pub struct Watched {
    tls: DatabaseTls,
    mode: SslMode,
    /// Whether the server is asked for TLS first, as the driver asks it.
    asks: bool,
    /// Whether each statement ends at [`STATEMENT_TIMEOUT`] by itself.
    bounded: bool,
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
            let secured = async {
                match secures(&watched, socket).await? {
                    (socket, true) => {
                        let tls = MakeTlsConnect::<S>::make_tls_connect(&mut watched.tls, &host)?;
                        let stream = tls.connect(socket).await?;
                        Ok::<Box<dyn TlsStream + Send + Unpin>, Failed>(Box::new(stream))
                    }
                    (socket, false) => Ok(Box::new(Clear(socket)) as _),
                }
            };
            let inner = Deadline::after(DATABASE_GIVE_UP)
                .ends(secured)
                .await
                .ok_or_else(|| io::Error::from(io::ErrorKind::TimedOut))??;
            Ok(Stream {
                inner,
                answers: watched.answers,
                bounded: watched.bounded,
                waits: None,
                looks: None,
                ended: false,
            })
        })
    }
}

/// `socket`, and whether it goes on over TLS: as the driver settles it for
/// each `sslmode`, the server asked first (the protocol's SSLRequest).
async fn secures<S>(watched: &Watched, mut socket: S) -> Result<(S, bool), Failed>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if watched.mode == SslMode::Disable || !watched.asks {
        return Ok((socket, watched.mode != SslMode::Disable));
    }
    const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
    socket.write_all(&SSL_REQUEST).await?;
    match socket.read_u8().await? {
        b'S' => Ok((socket, true)),
        _ if watched.mode == SslMode::Prefer => Ok((socket, false)),
        _ => Err("server does not support TLS".into()),
    }
}

/// A session's stream: tells its database's [`Answers`] what is sent and
/// heard, and ends a read given up on.
pub struct Stream {
    inner: Box<dyn TlsStream + Send + Unpin>,
    answers: Option<Arc<Answers>>,
    bounded: bool,
    /// The answer it waits for; none where nothing is asked of it.
    waits: Option<Waits>,
    looks: Option<Pin<Box<tokio::time::Sleep>>>,
    ended: bool,
}

/// A wait for a session's answer.
struct Waits {
    /// How often its database had been heard from as it was sent.
    heard: u64,
    /// The end of the bound every ask is given.
    answered_by: Deadline,
    /// The end of the time a bounded statement can take.
    cancelled_by: Deadline,
    /// Past it with no look taken, nothing waited here: a blocking client's
    /// connection is read only while it is asked something.
    looked_by: Deadline,
}

impl Stream {
    fn waits_from_now(&mut self) {
        self.waits = Some(Waits {
            heard: self.answers.as_ref().map_or(0, |a| a.times_heard()),
            answered_by: Deadline::after(ANSWERS_WITHIN),
            cancelled_by: Deadline::after(STATEMENT_TIMEOUT + ANSWERS_WITHIN),
            looked_by: Deadline::after(LOOKS_EVERY * 5),
        });
    }

    fn heard(&mut self) {
        self.waits = None;
        if let Some(answers) = &self.answers {
            answers.heard();
        }
    }

    /// Why this wait ends now, where it does: its caller's time passed
    /// ([`until`]); or nothing was heard from its database since it was
    /// sent, by this session or any other, and either a session's check sent
    /// since went unanswered, or the server's own end of the statement
    /// ([`STATEMENT_TIMEOUT`]) and the bound passed. Slow is neither.
    fn gives_up(&self, waits: &Waits) -> Option<String> {
        if UNTIL.get().is_some_and(|end| end.left().is_zero()) {
            return Some("no answer came in the time the ask is given".into());
        }
        let answers = self.answers.as_ref()?;
        let said = answers.said();
        if said.heard != waits.heard {
            return None;
        }
        let checked = said.unchecked == Some(waits.heard) && waits.answered_by.left().is_zero();
        let cancelled = self.bounded && !UNBOUNDED.get() && waits.cancelled_by.left().is_zero();
        drop(said);
        (checked || cancelled).then(|| answers.words())
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.ended {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        if let Poll::Ready(read) = Pin::new(&mut self.inner).poll_read(cx, into) {
            self.heard();
            return Poll::Ready(read);
        }
        match &mut self.waits {
            Some(waits) if !waits.looked_by.left().is_zero() => {
                waits.looked_by = Deadline::after(LOOKS_EVERY * 5);
            }
            _ => self.waits_from_now(),
        }
        loop {
            if let Some(why) = self.waits.as_ref().and_then(|waits| self.gives_up(waits)) {
                self.ended = true;
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, why)));
            }
            let left = UNTIL.get().map_or(LOOKS_EVERY, |end| end.left());
            let looks = Box::pin(Deadline::after(left.min(LOOKS_EVERY)).passed());
            if self.looks.insert(looks).as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        from: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.ended {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        // The protocol's Terminate has no answer.
        const TERMINATE: [u8; 5] = [b'X', 0, 0, 0, 4];
        let wrote = Pin::new(&mut self.inner).poll_write(cx, from);
        if matches!(wrote, Poll::Ready(Ok(_))) && from != TERMINATE {
            self.waits_from_now();
            if let Some(answers) = &self.answers {
                answers.sent();
            }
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

/// A session's stream in the clear.
struct Clear<S>(S);

impl<S: AsyncRead + Unpin> AsyncRead for Clear<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        into: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, into)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Clear<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        from: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, from)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for Clear<S> {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}
