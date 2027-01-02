//! What is heard, and `sslmode` as the driver settles it by itself, against
//! listeners that answer as a server does and need no database.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::JoinHandle;

use super::*;
use crate::tls;

/// This thread waits `time`, as a server that is slow does or a test that
/// lets time pass.
#[expect(
    clippy::disallowed_methods,
    reason = "a test's own wait, no transaction open (rule 1 binds transactions)"
)]
pub(crate) fn waits(time: Duration) {
    std::thread::sleep(time);
}

/// A socket that fails each read so.
struct Fails(io::ErrorKind);

impl AsyncRead for Fails {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(self.0.into()))
    }
}

/// A session's read the member's kernel gave up on, or a network it can't
/// reach, leaves its database marked; the server's reset or close ends it.
#[test]
fn a_read_the_kernel_gave_up_on_is_not_heard() {
    use io::ErrorKind::*;
    for (ends, still) in [
        (TimedOut, true),
        (HostUnreachable, true),
        (ConnectionReset, false),
        (UnexpectedEof, false),
    ] {
        let answers = Answers::of("database 7");
        answers.said().unanswered = Some(Deadline::after(Duration::ZERO));
        let mut session = Listening {
            socket: Fails(ends),
            answers: Some(Arc::clone(&answers)),
            ends: None,
            ended: false,
        };
        let mut byte = [0];
        let mut into = ReadBuf::new(&mut byte);
        let mut polls = Context::from_waker(Waker::noop());
        let read = Pin::new(&mut session).poll_read(&mut polls, &mut into);
        assert!(matches!(read, Poll::Ready(Err(_))));
        assert_eq!(answers.refusal().is_some(), still, "{ends:?}");
        assert_eq!(refused(&io::Error::from(ends)), !still, "{ends:?}");
    }
}

/// A key and a certificate for `localhost`, its own authority, made for this
/// test in a folder of its own that goes with it.
fn made() -> (rustls::ServerConfig, DatabaseTls) {
    static MADE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let nth = MADE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let folder = format!("meridian-answering-{}-{nth}", std::process::id());
    let folder = std::env::temp_dir().join(folder);
    std::fs::create_dir(&folder).unwrap();
    let at = |name: &str| folder.join(name).to_str().unwrap().to_string();
    let (asks, key, cert) = (at("asks"), at("key"), at("cert"));
    let says = "[req]\nprompt=no\ndistinguished_name=n\nx509_extensions=x\n[n]\nCN=localhost\n\
        [x]\nsubjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n";
    std::fs::write(&asks, says).unwrap();
    let made = std::process::Command::new("openssl")
        .args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
        ])
        .args(["-config", &asks, "-keyout", &key, "-out", &cert])
        .output()
        .expect("openssl, which every image with ca-certificates has");
    assert!(made.status.success(), "{made:?}");
    let server = rustls::ServerConfig::builder_with_provider(tls::provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            tls::certificates(&cert).unwrap(),
            tls::private_key(&key).unwrap(),
        )
        .unwrap();
    let trusts = tls::config_with(rustls::RootCertStore::empty(), Some(&cert)).unwrap();
    for file in [asks, key, cert] {
        std::fs::remove_file(file).unwrap();
    }
    std::fs::remove_dir(folder).unwrap();
    (server, DatabaseTls::new(trusts))
}

/// A server of one session, offering TLS where it is given a certificate:
/// whether the session began over it, or none where it never began.
fn server(offers: Option<rustls::ServerConfig>) -> (u16, JoinHandle<Option<bool>>) {
    /// The startup message read and the session let in, by what it says.
    fn begins(mut session: impl Read + Write) -> Option<()> {
        let mut length = [0; 4];
        session.read_exact(&mut length).ok()?;
        let mut startup = vec![0; u32::from_be_bytes(length) as usize - 4];
        session.read_exact(&mut startup).ok()?;
        assert!(startup.starts_with(&[0, 3, 0, 0]), "not in the clear");
        // AuthenticationOk, ReadyForQuery.
        session.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").ok()?;
        let _ = session.read(&mut [0; 16]);
        Some(())
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = thread::spawn(move || {
        let (mut client, _): (TcpStream, _) = listener.accept().unwrap();
        let mut asked = [0; 8];
        client.read_exact(&mut asked).unwrap();
        assert_eq!(asked, [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]);
        client
            .write_all(if offers.is_some() { b"S" } else { b"N" })
            .unwrap();
        let Some(offers) = offers else {
            return begins(client).map(|()| false);
        };
        let session = rustls::ServerConnection::new(Arc::new(offers)).unwrap();
        begins(rustls::StreamOwned::new(session, client)).map(|()| true)
    });
    (port, served)
}

/// A look whose caller's time is over is answered all the same: ended with
/// it, it would leave a database that answers marked.
#[test]
fn a_look_is_given_its_bound_whatever_is_left_to_its_caller() {
    let (port, served) = server(None);
    let config = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u");
    let answers = Answers::of("database 7");
    let opens = Opens::new(
        config.parse().unwrap(),
        made().1,
        Some(Arc::clone(&answers)),
    );
    until(Deadline::after(Duration::ZERO), || opens.look());
    assert!(answers.said().unanswered.is_none());
    assert_eq!(served.join().unwrap(), None);
}

/// A waiter that finds its database quiet while a check of it is already
/// out looks for what is left of that check's bound and no longer: the
/// database is known by then as not answering, whatever a look would hear
/// after, and a look given a bound of its own had the ask wait two. Quiet is
/// counted from when the database was last heard, so it ends before the
/// bound of any check sent after: here by 300 ms.
#[test]
fn a_look_beside_a_check_already_out_ends_with_that_checks_bound() {
    // Every session taken, none answered or closed.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let held: Vec<TcpStream> = listener.incoming().flatten().collect();
        drop(held);
    });
    let config = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u");
    let pool = crate::pool(2).connection_timeout(Duration::from_secs(10));
    let answers = Answers::of("database 7");
    let sessions = Sessions::without_waiting(pool, config.parse().unwrap(), made().1, answers);
    let sessions = sessions.unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "no session is held: the test's own wait, before its first ask"
    )]
    thread::sleep(Duration::from_millis(300));

    let asked = std::time::Instant::now();
    let refused = sessions.get().err().expect("no session of a silent one");
    let took = asked.elapsed();
    assert!(matches!(refused, NoSession::NotAnswering(_)), "{refused}");
    assert!(took >= ANSWERS_WITHIN, "its check's bound, whole: {took:?}");
    assert!(
        took < ANSWERS_WITHIN + 2 * LOOKS_EVERY,
        "and no second: {took:?}"
    );
}

/// How a session with `mode` began on a server that `offers` TLS or not, by
/// this module's stream and by the driver alone: the same.
fn began(mode: &str, offers: bool) -> Option<bool> {
    let [ours, driver] = [true, false].map(|ours| {
        let (certified, trusts) = made();
        let (port, served) = server(offers.then_some(certified));
        let url = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u sslmode={mode}");
        let config: postgres::Config = url.parse().unwrap();
        let opened = match ours {
            true => Opens::new(config, trusts, None).open(),
            false => config.connect(trusts),
        };
        let opened = opened.map(drop).map_err(|failed| failed.to_string());
        let began = served.join().unwrap();
        assert_eq!(opened.is_ok(), began.is_some(), "{opened:?}");
        began
    });
    assert_eq!(ours, driver, "not as the driver settles it");
    ours
}

#[test]
fn prefer_goes_over_tls_where_it_is_offered() {
    assert_eq!(began("prefer", true), Some(true));
}

#[test]
fn prefer_goes_on_in_the_clear_where_it_is_not() {
    assert_eq!(began("prefer", false), Some(false));
}

#[test]
fn require_goes_over_tls_where_it_is_offered() {
    assert_eq!(began("require", true), Some(true));
}

#[test]
fn require_is_refused_where_it_is_not() {
    assert_eq!(began("require", false), None);
}

/// How long after its caller's own end an ask may still be out: the host.
const LATE: Duration = Duration::from_millis(250);

/// A server of as many sessions as are asked for, in the clear, that answers
/// each query until it falls silent; then it keeps its end and says nothing.
struct Stops {
    port: u16,
    silent: Arc<AtomicBool>,
    /// How many connections it was asked for.
    asked: Arc<std::sync::atomic::AtomicUsize>,
}

impl Stops {
    /// Each answer `after` its query.
    fn answering(after: Duration) -> Self {
        Self::starting(0, after)
    }

    /// [`Self::answering`], once its first `refused` connections are refused
    /// as Postgres refuses each while it starts (57P03).
    fn starting(refused: usize, after: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stops = Self {
            port: listener.local_addr().unwrap().port(),
            silent: Arc::default(),
            asked: Arc::default(),
        };
        let (silent, asked) = (Arc::clone(&stops.silent), Arc::clone(&stops.asked));
        thread::spawn(move || {
            for client in listener.incoming() {
                let starts = asked.fetch_add(1, Ordering::SeqCst) < refused;
                let (mut client, silent) = (client.unwrap(), Arc::clone(&silent));
                thread::spawn(move || {
                    let mut answer: &[u8] = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                    while client.read(&mut [0; 512]).is_ok_and(|read| read > 0) {
                        waits(after);
                        if silent.load(Ordering::SeqCst) {
                            continue;
                        }
                        if starts {
                            answer = b"E\0\0\0\x3eSFATAL\0VFATAL\0C57P03\0\
                                Mthe database system is starting up\0\0";
                        }
                        if client.write_all(answer).is_err() || starts {
                            return;
                        }
                        answer = b"I\0\0\0\x04Z\0\0\0\x05I";
                    }
                });
            }
        });
        stops
    }

    fn falls_silent(&self) {
        self.silent.store(true, Ordering::SeqCst);
    }

    /// `size` sessions at most on it, one opened and answered.
    fn pool(&self, size: u32) -> (Sessions, Session) {
        let port = self.port;
        let url = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u sslmode=disable");
        let pool = r2d2::Pool::builder().max_size(size).min_idle(Some(0));
        let answers = Answers::of("database 7");
        let pool = Sessions::new(pool, url.parse().unwrap(), made().1, answers).unwrap();
        let session = pool.get().unwrap();
        (pool, session)
    }
}

/// A raw pool whose database was starting as a waiter first asked, and is up
/// with its one session held as the wait ends, refuses it as full, in the
/// bare words: what an attempt said before the session opened is over. One
/// whose database is starting yet has the last attempt's. Neither goes out as
/// a silent database: a pool keeps the driver's words for a failure, "db
/// error" for this one, and not its SQLSTATE (57P03).
#[test]
fn a_pool_full_as_a_wait_ends_is_not_refused_for_a_start_that_is_over() {
    use crate::serving::{described, is_silence};
    let second = Duration::from_secs(1);
    let pool = |port: u16| {
        let url = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u sslmode=disable");
        let opens = Opens::new(url.parse().unwrap(), made().1, None);
        let pool = crate::pool(1).connection_timeout(second);
        pool.build_unchecked(opens)
    };

    // Each answer comes between two slices of the waiter's, not as one ends.
    let up = Stops::starting(1, ASKED_AGAIN_EVERY / 2);
    let full = pool(up.port);
    let waiter = {
        let full = full.clone();
        thread::spawn(move || from_pool(&full).map(drop))
    };
    while up.asked.load(Ordering::SeqCst) == 0 {
        waits(Duration::from_millis(5));
    }
    // Asked once, so ahead of a waiter that joins the queue again and again.
    let held = full.get_timeout(second * 10).expect("it is up");
    let refused = waiter.join().unwrap().expect_err("its session is held");
    drop(held);
    assert_eq!(refused.to_string(), NO_WORDS);
    assert!(!is_silence(&described(&refused)), "{refused}");

    let down = Stops::starting(usize::MAX, Duration::ZERO);
    let refused = from_pool(&pool(down.port)).map(drop);
    let refused = refused.expect_err("it is starting");
    assert_eq!(refused.to_string(), format!("{NO_WORDS}: db error"));
    assert!(!is_silence(&described(&refused)), "{refused}");
}

/// An ask of `pool` by a caller with `left`, refused no later than it ends.
fn refused_in_time(pool: &Sessions, left: Duration) {
    let began = std::time::Instant::now();
    let asked = until(Deadline::after(left), || pool.get().map(drop));
    let took = began.elapsed();
    assert!(asked.is_err(), "given a session");
    assert!(took < left + LATE, "out {took:?} of {left:?}");
}

const SHORT: Duration = Duration::from_millis(500);

/// Every session held as the server stops, and nobody asks for longer than
/// 500 ms: each is refused at its own end, and the looks they start mark the
/// database, within the bound it is quiet for and a look's.
#[test]
fn a_stopped_server_is_marked_by_short_callers_with_every_session_held() {
    let server = Stops::answering(Duration::ZERO);
    let (pool, session) = server.pool(1);
    let _held = std::mem::ManuallyDrop::new(session);
    server.falls_silent();
    let began = std::time::Instant::now();
    while pool.answers().refusal().is_none() {
        refused_in_time(&pool, SHORT);
        let out = began.elapsed();
        assert!(out < ANSWERS_WITHIN * 2 + SHORT + LATE, "unmarked: {out:?}");
    }
}

/// The look goes on past the caller that started it, under no end of its:
/// it marks the database though nobody asks again.
#[test]
fn a_look_goes_on_past_the_caller_that_started_it() {
    let server = Stops::answering(Duration::ZERO);
    let (pool, session) = server.pool(1);
    let _held = std::mem::ManuallyDrop::new(session);
    server.falls_silent();
    waits(ANSWERS_WITHIN);
    refused_in_time(&pool, SHORT / 5);
    assert_eq!(pool.answers().refusal(), None);
    waits(ANSWERS_WITHIN);
    assert!(pool.answers().refusal().is_some());
}

/// Many that wait at once start one look.
#[test]
fn many_waiters_start_one_look() {
    let server = Stops::answering(Duration::ZERO);
    let (pool, session) = server.pool(1);
    let _held = std::mem::ManuallyDrop::new(session);
    server.falls_silent();
    waits(ANSWERS_WITHIN);
    let before = server.asked.load(Ordering::SeqCst);
    thread::scope(|threads| {
        for _ in 0..8 {
            threads.spawn(|| refused_in_time(&pool, SHORT));
        }
    });
    assert_eq!(server.asked.load(Ordering::SeqCst) - before, 1);
}

/// A look whose thread does not start is none: it marks nothing, and the
/// next ask may look.
#[test]
fn a_look_that_does_not_start_marks_nothing() {
    let server = Stops::answering(Duration::ZERO);
    let (pool, session) = server.pool(1);
    let _held = std::mem::ManuallyDrop::new(session);
    server.falls_silent();
    let before = server.asked.load(Ordering::SeqCst);
    let more_than_there_is = thread::Builder::new().stack_size(1 << 62);
    pool.opens.look_on(more_than_there_is, None);
    waits(ANSWERS_WITHIN + LATE);
    assert_eq!(server.asked.load(Ordering::SeqCst), before);
    assert_eq!(pool.answers().refusal(), None);
    assert!(!pool.answers().said().looking);
}

/// Held by statements past the bound, a database that answers each look is
/// never marked by callers that leave before it does.
#[test]
fn a_database_that_answers_is_not_marked_by_callers_gone_before_its_look() {
    let server = Stops::answering(SHORT / 5);
    let (pool, _held) = server.pool(1);
    let began = std::time::Instant::now();
    while began.elapsed() < ANSWERS_WITHIN * 3 {
        refused_in_time(&pool, SHORT / 10);
        assert_eq!(pool.answers().refusal(), None);
    }
}

/// A look beside a check whose bound is nearly over is left by its waiter as
/// that ends, and keeps its own: a database that answers it later than what
/// was left is refused to that one ask, and is not left marked.
#[test]
fn a_look_beside_a_check_nearly_out_goes_on_past_its_waiter() {
    let server = Stops::answering(SHORT / 5);
    let (pool, _held) = server.pool(1);
    let out = Deadline::after(SHORT / 25);
    pool.answers().said().unanswered = Some(out);
    let began = std::time::Instant::now();
    let refused = pool.look(pool.answers().check_out());
    assert!(matches!(refused, Err(NoSession::NotAnswering(_))));
    assert!(began.elapsed() < SHORT / 5, "{:?}", began.elapsed());
    waits(LATE);
    assert_eq!(pool.answers().refusal(), None);
}

/// A server of `size` idle sessions, each answered `after` its query.
fn idle(size: u32, after: Duration) -> (Stops, Sessions) {
    let server = Stops::answering(after);
    let (pool, first) = server.pool(size);
    let held: Vec<_> = (1..size).map(|_| pool.get().unwrap()).collect();
    drop((first, held));
    assert_eq!(pool.pool.state().idle_connections, size);
    (server, pool)
}

/// A check its caller's time cuts short is none: it marks nothing, and a
/// look started as its caller leaves marks the database, though nobody asks
/// again.
#[test]
fn a_check_its_caller_cuts_short_marks_nothing_and_a_look_does() {
    let (server, pool) = idle(1, Duration::ZERO);
    server.falls_silent();
    refused_in_time(&pool, SHORT / 5);
    assert_eq!(pool.pool.state().idle_connections, 0, "its session is kept");
    assert!(pool.answers().said().looking, "no look was started");
    waits(ANSWERS_WITHIN + LATE);
    assert!(pool.answers().refusal().is_some());
}

/// A database that answers later than its callers wait is marked by none of
/// them, each refused at its own end.
#[test]
fn a_database_that_answers_is_not_marked_by_checks_cut_short() {
    let (_server, pool) = idle(2, SHORT / 2);
    let began = std::time::Instant::now();
    while began.elapsed() < ANSWERS_WITHIN * 3 {
        refused_in_time(&pool, SHORT / 5);
        assert_eq!(pool.answers().refusal(), None);
    }
}

/// A caller with no end beside one cut short: its own check marks a silent
/// database at the bound, as if it had asked alone.
#[test]
fn a_long_caller_beside_a_short_one_still_marks() {
    let (server, pool) = idle(2, Duration::ZERO);
    server.falls_silent();
    let began = std::time::Instant::now();
    thread::scope(|threads| {
        threads.spawn(|| refused_in_time(&pool, SHORT / 5));
        let long = pool.get().map(drop);
        assert!(matches!(long, Err(NoSession::NotAnswering(_))), "{long:?}");
        assert!(began.elapsed() < ANSWERS_WITHIN + LATE);
    });
}

/// One short caller costs a slow database one session, not each idle one.
#[test]
fn a_check_cut_short_ends_its_own_session_alone() {
    let (_server, pool) = idle(4, SHORT / 2);
    refused_in_time(&pool, SHORT / 5);
    assert_eq!(pool.pool.state().idle_connections, 3);
}

/// An ask by a request whose caller waits `left` more, the bus having said
/// so: refused before its caller is gone.
fn refused_before_its_caller_is_gone(left: Duration, ask: impl FnOnce() -> bool) {
    let began = std::time::Instant::now();
    let refused = meridian_bus::read_after::within_deadline(Some(began + left), ask);
    let took = began.elapsed();
    assert!(refused && took < left, "out {took:?} of {left:?}");
}

/// The wait for a free session, and a session's check, end before the
/// deadline of the request they are made for, the time its answer needs to
/// get back kept.
#[test]
fn a_requests_wait_for_a_session_ends_before_its_deadline() {
    for idle in [false, true] {
        let server = Stops::answering(Duration::ZERO);
        let (pool, session) = server.pool(1);
        let mut held = Some(session);
        if idle {
            held = None;
        }
        server.falls_silent();
        refused_before_its_caller_is_gone(SHORT, || pool.get().is_err());
        std::mem::forget(held);
    }
}

/// What `ask` takes, made for a request whose caller waits `left` more.
fn takes(left: Duration, ask: impl FnOnce()) -> Duration {
    let began = std::time::Instant::now();
    meridian_bus::read_after::within_deadline(Some(began + left), ask);
    began.elapsed()
}

/// A request waits for a session half of what its deadline leaves (M3 4.5,
/// check 3), so what it asks next has the other half; its check is in that
/// wait, and a silent database is marked all the same.
#[test]
fn a_requests_wait_for_a_session_ends_at_half_of_what_is_left() {
    let server = Stops::answering(Duration::ZERO);
    let (full, _held) = server.pool(1);
    let took = takes(SHORT * 4, || assert!(full.get().is_err()));
    assert!(took >= SHORT * 2 && took < SHORT * 2 + LATE, "{took:?}");
    assert_eq!(full.answers().refusal(), None);
    let (server, idle) = idle(1, Duration::ZERO);
    server.falls_silent();
    let half = Duration::from_millis(600);
    let took = takes(half * 2, || assert!(idle.get().is_err()));
    assert!(took >= half && took < CHECKED_WITHIN, "{took:?}");
    waits(CHECKED_WITHIN + LATE);
    assert!(idle.answers().refusal().is_some(), "unmarked");
}

/// Requests that each wait half of their time mark a stopped server with
/// every session held, within the bound it is quiet for and a look's; and
/// never one that answers, however late.
#[test]
fn requests_that_wait_half_their_time_mark_the_silent_alone() {
    let (stopped, slow) = (
        Stops::answering(Duration::ZERO),
        Stops::answering(SHORT / 2),
    );
    let (stops, session) = stopped.pool(1);
    let _held = std::mem::ManuallyDrop::new(session);
    let (answers, _busy) = slow.pool(1);
    stopped.falls_silent();
    let began = std::time::Instant::now();
    while stops.answers().refusal().is_none() {
        takes(SHORT, || assert!(stops.get().is_err()));
        let out = began.elapsed();
        assert!(out < ANSWERS_WITHIN * 2 + SHORT + LATE, "unmarked: {out:?}");
    }
    let began = std::time::Instant::now();
    while began.elapsed() < ANSWERS_WITHIN * 3 {
        takes(SHORT, || assert!(answers.get().is_err()));
        assert_eq!(answers.answers().refusal(), None);
    }
}

/// The end of a request's time is one instant, however often it is read: a
/// check that finds it passed, and the wait that looks after it, agree, so
/// no session is given unchecked.
#[test]
fn a_requests_end_is_one_instant() {
    let ends = std::time::Instant::now() + SHORT;
    meridian_bus::read_after::within_deadline(Some(ends), || {
        let read = || format!("{:?}", callers_end());
        let first = read();
        waits(SHORT / 100);
        assert_eq!(first, read());
    });
}

/// A session not had by its request's end is no silence: the pool's, where
/// its database answers and every session is held, and the caller's time
/// where the one free was still being checked. Not had in the pool's own
/// time, it is worded as before.
#[test]
fn a_session_not_had_in_its_requests_time_is_no_silence() {
    use crate::serving::{described, is_silence};
    let asked = |pool: &Sessions, left: Duration| {
        let ends = std::time::Instant::now() + left;
        let asked = || pool.get().map(drop).unwrap_err();
        described(&meridian_bus::read_after::within_deadline(
            Some(ends),
            asked,
        ))
    };
    let (_answers, full, _held) = {
        let server = Stops::answering(Duration::ZERO);
        let (pool, session) = server.pool(1);
        (server, pool, session)
    };
    let (_slow, checked) = idle(1, SHORT);
    let held = asked(&full, SHORT);
    assert!(held.contains("every session is held"), "{held}");
    let unchecked = asked(&checked, SHORT);
    let spent = asked(&full, Duration::ZERO);
    for words in [&unchecked, &spent] {
        assert!(words.contains("its caller's time ended"), "{words}");
    }
    for words in [held, unchecked, spent] {
        assert!(!is_silence(&words), "{words}");
    }
    let own = described(&full.get_timeout(SHORT / 5).map(drop).unwrap_err());
    assert!(is_silence(&own), "{own}");
}

/// So it is where the wait ends by an end of its own, sooner than its
/// request's ([`Sessions::get_timeout`]'s): which came first says nothing of
/// the database. Made for no request, or for others too, it is the pool's.
#[test]
fn a_requests_wait_with_a_sooner_end_of_its_own_is_refused_for_load() {
    let server = Stops::answering(Duration::ZERO);
    let (full, _held) = server.pool(1);
    let asked = || full.get_timeout(SHORT / 2).map(drop).unwrap_err();
    let ends = std::time::Instant::now() + Duration::from_secs(20);
    let of_a_request =
        |ask: &dyn Fn() -> NoSession| meridian_bus::read_after::within_deadline(Some(ends), ask);
    let refused = of_a_request(&asked);
    assert!(matches!(refused, NoSession::NoneFree(_)), "{refused:?}");
    let refused = of_a_request(&|| until(Deadline::after(SHORT / 2), asked));
    assert!(matches!(refused, NoSession::NoneFree(_)), "{refused:?}");
    let for_all = of_a_request(&|| for_others(asked));
    for own in [asked(), for_all] {
        assert!(matches!(own, NoSession::Busy(_)), "{own:?}");
    }
}

/// A request's wait through which every session was held is refused for load
/// though it ends within a look at its database, quiet by then: with no word
/// of whether that answers, which isn't known. So it is not once a place in
/// the pool was had, nor where the database is known not to answer, which is
/// refused by its name.
#[test]
fn a_requests_wait_cut_short_within_a_look_is_refused_for_load() {
    let asked = |pool: &Sessions| {
        pool.answers().said().quiet = Deadline::after(Duration::ZERO);
        let ends = std::time::Instant::now() + SHORT;
        let asked = || pool.get().map(drop).unwrap_err();
        meridian_bus::read_after::within_deadline(Some(ends), asked)
    };
    let server = Stops::answering(Duration::ZERO);
    let (full, _held) = server.pool(1);
    server.falls_silent();
    let refused = asked(&full);
    assert!(full.answers().said().looking, "no look was under way");
    let NoSession::NoneFree(words) = refused else {
        panic!("{refused:?}");
    };
    let held = "database 7: timed out waiting for connection: every session is held";
    assert_eq!(words, held);
    waits(CHECKED_WITHIN + LATE);
    let named = asked(&full);
    assert!(matches!(named, NoSession::NotAnswering(_)), "{named:?}");
    let (server, checked) = idle(1, Duration::ZERO);
    server.falls_silent();
    let had = asked(&checked);
    assert!(matches!(had, NoSession::TimeEnded(_)), "{had:?}");
}

/// What is asked on a session once it is given is not ended by the deadline
/// of the request: a write's statement and its COMMIT are answered.
#[test]
fn a_requests_statement_is_not_ended_by_its_deadline() {
    let (_server, pool) = idle(1, SHORT);
    let mut session = pool.get().unwrap();
    let now = std::time::Instant::now();
    meridian_bus::read_after::within_deadline(Some(now), || session.simple_query("")).unwrap();
    assert!(now.elapsed() >= SHORT);
}

/// A wait made for others' requests too ends at none of theirs: the one
/// that asks for them all is not theirs to be refused by.
#[test]
fn a_wait_made_for_others_too_does_not_end_at_ones_deadline() {
    let server = Stops::answering(Duration::ZERO);
    let (pool, session) = server.pool(1);
    thread::scope(|threads| {
        threads.spawn(move || {
            waits(SHORT);
            drop(session);
        });
        let now = std::time::Instant::now();
        let given = meridian_bus::read_after::within_deadline(Some(now), || {
            for_others(|| pool.get().is_ok())
        });
        assert!(given);
    });
}

/// A panic inside a request leaves its deadline on no thread: what the thread
/// does next is given a session.
#[test]
fn a_panic_inside_a_request_refuses_no_later_work_of_its_thread() {
    let (_server, pool) = idle(1, Duration::ZERO);
    let now = std::time::Instant::now();
    let caught = std::panic::catch_unwind(|| {
        meridian_bus::read_after::within_deadline(Some(now), || panic!("inside a request"))
    });
    assert!(caught.is_err());
    assert_eq!(meridian_bus::read_after::deadline(), None);
    assert!(pool.get().is_ok());
}

/// A batch waits at a move's hold for the hold, whatever its leader's caller
/// has left; what it asks for itself alone has what it was given for it.
#[test]
fn a_hold_made_for_others_too_is_the_whole_hold() {
    use crate::moves::{hold, hold_now};
    let now = Some(std::time::Instant::now());
    meridian_bus::read_after::within_deadline(now, || {
        assert_eq!(hold_now(), Duration::ZERO);
        for_others(|| {
            assert_eq!(hold_now(), hold());
            let none = meridian_bus::read_after::within_deadline(now, hold_now);
            assert_eq!(none, Duration::ZERO);
        });
        assert_eq!(hold_now(), Duration::ZERO);
    });
}
