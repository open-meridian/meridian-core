//! Whether a database answers, by the sessions a store has on it (DL
//! 2026-12-25, "CTO batch 1225c", A3), and an ask given up on.

use super::*;
use meridian_changes::answering::{Answers, NoSession, Opens, Session, Sessions, NOT_ANSWERING};
use meridian_changes::as_read::{Asks, OpenRecord, ANSWERS_WITHIN};

/// Past the bound by no more than this: a look each 100 ms, and the host.
const LATE: Duration = Duration::from_millis(600);

/// `size` sessions at most on the database `url` names, its serving
/// sessions' statements ended at 5 s.
fn sessions(url: &str, size: u32) -> Sessions {
    let mut config: postgres::Config = url.parse().unwrap();
    let named = config.get_options().unwrap_or_default().to_string();
    config.options(&format!("{named} -c statement_timeout=5000"));
    let tls = meridian_changes::tls::database_tls().unwrap();
    let pool = meridian_changes::pool(size);
    Sessions::new(pool, config, tls, Answers::of("database 7")).unwrap()
}

fn clear(url: &str) -> String {
    let and = if url.contains('?') { '&' } else { '?' };
    format!("{url}{and}sslmode=disable")
}

/// `ask`'s refusal by the database's name, and how long it took.
fn refused(ask: impl FnOnce() -> Result<Session, NoSession>) -> (bool, Duration) {
    let began = Instant::now();
    let by_name = matches!(ask(), Err(NoSession::NotAnswering(why))
        if why.contains("database 7") && why.contains(NOT_ANSWERING));
    (by_name, began.elapsed())
}

/// Every session of a healthy database held past the bound: an ask that
/// waited for one is refused by itself and marks nothing, and the next is
/// given one as soon as it is let go.
#[test]
fn a_full_pool_marks_no_healthy_database() {
    let pool = sessions(&clear(&url()), 2);
    let held = [pool.get().unwrap(), pool.get().unwrap()];
    let waited = pool.get_timeout(ANSWERS_WITHIN * 2);
    assert!(matches!(waited, Err(NoSession::Busy(_))));
    assert_eq!(pool.answers().refusal(), None);
    drop(held);
    assert!(pool.get_timeout(ANSWERS_WITHIN).is_ok());
}

/// Silent: the first ask is refused by name at the bound, then many at once
/// are refused at once but the one let through to look; and an answer ends
/// it.
#[test]
fn a_silent_database_refuses_at_once_but_one_that_looks_until_it_answers() {
    let silence = Silence::before(&url());
    let pool = sessions(&clear(&silence.through(&url())), 4);
    drop(pool.get().unwrap());
    silence.falls();
    let (by_name, took) = refused(|| pool.get());
    assert!(by_name && took < ANSWERS_WITHIN + LATE, "{took:?}");
    let asked: Vec<_> = (0..8)
        .map(|_| {
            let pool = pool.clone();
            std::thread::spawn(move || refused(|| pool.get()))
        })
        .collect();
    let asked: Vec<_> = asked.into_iter().map(|ask| ask.join().unwrap()).collect();
    assert!(asked.iter().all(|(by_name, _)| *by_name), "{asked:?}");
    let looked = asked.iter().filter(|(_, took)| *took > ANSWERS_WITHIN / 2);
    assert!(looked.count() <= 1, "{asked:?}");
    silence.ends();
    let until = Instant::now() + SERVED_WITHIN;
    while pool.get().is_err() {
        assert!(Instant::now() < until, "never given a session again");
        std::thread::sleep(ANSWERS_WITHIN / 10);
    }
    assert_eq!(pool.answers().refusal(), None);
}

/// Statements that wait on a lock past the bound, on every session or on
/// one of a database asked nothing else, mark nothing, though more ask for a
/// session than there are: the server answers a look.
#[test]
fn statements_that_wait_on_a_lock_mark_no_healthy_database() {
    let (url, _made) = isolated();
    let mut holder = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    holder.batch_execute("CREATE TABLE held (id INT)").unwrap();
    for (size, asks) in [(1, 1), (2, 6)] {
        let pool = sessions(&clear(&url), size);
        let mut held = holder.transaction().unwrap();
        held.batch_execute("LOCK TABLE held IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        std::thread::scope(|threads| {
            for _ in 0..asks {
                threads.spawn(|| {
                    let mut session = pool.get().expect("refused by a healthy database");
                    session.batch_execute("SELECT * FROM held").unwrap();
                });
            }
            let until = Instant::now() + ANSWERS_WITHIN * 4;
            while Instant::now() < until {
                std::thread::sleep(ANSWERS_WITHIN / 20);
                assert_eq!(pool.answers().refusal(), None, "{asks} asks");
            }
            held.rollback().unwrap();
        });
    }
}

/// Every session held, by statements and idle, as the server stops behind a
/// host that still takes connections: one waiter's look marks it within two
/// bounds, and later asks are refused at once.
#[test]
fn a_stopped_server_is_known_by_a_waiter_where_every_session_is_held() {
    let silence = Silence::before(&url());
    let pool = sessions(&clear(&silence.through(&url())), 2);
    let _held = std::mem::ManuallyDrop::new([pool.get().unwrap(), pool.get().unwrap()]);
    silence.falls();
    let asks = || {
        let pool = pool.clone();
        std::thread::spawn(move || refused(|| pool.get_timeout(SERVED_WITHIN)))
    };
    let waited: Vec<_> = (0..4).map(|_| asks()).collect();
    for ask in waited {
        let (by_name, took) = ask.join().unwrap();
        assert!(by_name && took < ANSWERS_WITHIN * 2 + LATE, "{took:?}");
    }
    let mut asked: Vec<_> = (0..4).map(|_| asks()).collect();
    let asked: Vec<_> = asked.drain(..).map(|ask| ask.join().unwrap()).collect();
    let at_once = asked.iter().filter(|(_, took)| *took < LATE);
    assert!(at_once.count() >= 3, "{asked:?}");
    assert!(asked.iter().all(|(by_name, _)| *by_name), "{asked:?}");
}

/// Waiters are given a session in the order they asked, however long each
/// has waited.
#[test]
fn a_waiter_keeps_its_place() {
    let pool = sessions(&clear(&url()), 1);
    let held = pool.get().unwrap();
    let given = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|threads| {
        for waiter in 0..5 {
            let (pool, given) = (&pool, &given);
            threads.spawn(move || {
                let _session = pool.get().unwrap();
                given.lock().unwrap().push(waiter);
            });
            std::thread::sleep(Duration::from_millis(30));
        }
        drop(held);
    });
    assert_eq!(*given.lock().unwrap(), [0, 1, 2, 3, 4]);
}

/// An ask waits for a session no longer than its caller does: past that time
/// it would hold its thread, and end each session it was offered.
#[test]
fn an_ask_waits_for_a_session_no_longer_than_its_caller() {
    let pool = sessions(&clear(&url()), 1);
    let _held = pool.get().unwrap();
    let began = Instant::now();
    let end = meridian_clock::Deadline::after(ANSWERS_WITHIN);
    let waited =
        meridian_changes::answering::until(end, || pool.get_timeout(SERVED_WITHIN).map(drop));
    assert!(matches!(waited, Err(NoSession::Busy(_))));
    assert!(began.elapsed() < ANSWERS_WITHIN + LATE);
}

/// A COMMIT that takes longer than a serving statement may, its database
/// heard from by nobody else meanwhile, is not ended by us: its answer comes.
#[test]
fn a_commit_that_takes_long_is_answered_as_committed() {
    let (url, _made) = isolated();
    let mut session = sessions(&clear(&url), 1).get().unwrap();
    session
        .batch_execute(
            "CREATE TABLE slow (id INT);
             CREATE FUNCTION sleeps() RETURNS trigger LANGUAGE plpgsql AS
                 $$ BEGIN PERFORM pg_sleep(6.5); RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER at_commit AFTER INSERT ON slow
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION sleeps()",
        )
        .unwrap();
    let mut tx = session.transaction().unwrap();
    tx.batch_execute("SET LOCAL statement_timeout = 0; INSERT INTO slow VALUES (1)")
        .unwrap();
    let began = Instant::now();
    tx.commit().expect("ended before its answer");
    assert!(began.elapsed() > Duration::from_secs(6));
    let kept = session.query_one("SELECT count(*) FROM slow", &[]).unwrap();
    assert_eq!(kept.get::<_, i64>(0), 1);
}

/// A read ended by its caller's own time, on a database already known as not
/// answering, does not end that: only the server's word does.
#[test]
fn a_session_ended_by_its_callers_time_is_not_heard() {
    let silence = Silence::before(&url());
    let pool = sessions(&clear(&silence.through(&url())), 2);
    let mut held = pool.get().unwrap();
    silence.falls();
    assert!(refused(|| pool.get()).0);
    let end = meridian_clock::Deadline::after(ANSWERS_WITHIN / 5);
    let read = meridian_changes::answering::until(end, || held.batch_execute("SELECT 1"));
    assert!(read.is_err());
    assert!(pool.answers().refusal().is_some());
}

/// Asks of a record that takes connections and answers nothing, more than
/// may be given up on at once: each is ended with its session, so none is
/// counted still, and the record is asked again as soon as it answers.
#[test]
fn an_ask_given_up_on_is_ended_and_leaves_the_count() {
    let silence = Silence::before(&url());
    let config = clear(&silence.through(&url())).parse().unwrap();
    let tls = meridian_changes::tls::database_tls().unwrap();
    let opens = Opens::new(config, tls, None);
    let open: Arc<OpenRecord> = Arc::new(move || opens.open().map_err(|failed| failed.to_string()));
    let asks = Asks::default();
    let ask = |asks: &Asks| {
        let open = Arc::clone(&open);
        asks.in_time(move || open()?.simple_query("SELECT 1").map_err(|f| f.to_string()))
    };
    silence.falls();
    std::thread::scope(|threads| {
        for _ in 0..40 {
            threads.spawn(|| assert!(ask(&asks).is_err()));
        }
    });
    silence.ends();
    std::thread::sleep(LATE);
    let answered = ask(&asks);
    assert!(matches!(answered, Ok(Ok(_))), "{:?}", answered.err());
}

/// A request to a silent database is refused before its caller is gone,
/// however little it waits, and marks it: the next ask is refused by the
/// database's name.
#[test]
fn a_request_to_a_silent_database_is_refused_before_its_caller_is_gone() {
    const LEFT: Duration = Duration::from_millis(700);
    let (url, _made) = isolated();
    PostgresStore::connect(&url, 1)
        .unwrap()
        .migrate(&meridian_clock::SystemClock)
        .unwrap();
    let silence = Silence::before(&url);
    // Never dropped: a session with a server that never answers.
    let store = PostgresStore::connect(&clear(&silence.through(&url)), 2).unwrap();
    let store = std::mem::ManuallyDrop::new(store);
    store.journal("ACC-LATE").unwrap();
    silence.falls();
    let late = || {
        let began = Instant::now();
        let read = || store.journal("ACC-LATE").map(drop);
        let refused = meridian_bus::read_after::within_deadline(Some(began + LEFT), read);
        assert!(began.elapsed() < LEFT, "{:?}", began.elapsed());
        refused.expect_err("its database is silent").to_string()
    };
    late();
    std::thread::sleep(ANSWERS_WITHIN);
    assert!(late().contains(NOT_ANSWERING));
}

/// Every session held by reads that wait, their database answering: an ask
/// by a request is refused for load as its own time ends, with a retry-after
/// (M3 4.5, check 3), and not as a database that does not answer.
#[test]
fn a_request_that_no_session_is_free_for_is_refused_for_load() {
    let (url, store) = isolated();
    let mut locks = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut locked = locks.transaction().unwrap();
    locked
        .batch_execute("LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    std::thread::scope(|threads| {
        for _ in 0..2 {
            threads.spawn(|| store.head_epoch());
        }
        let waits = "SELECT count(*) FROM pg_locks
                      WHERE NOT granted AND relation = 'book_partition_head'::regclass";
        let began = std::time::Instant::now();
        while locked.query_one(waits, &[]).unwrap().get::<_, i64>(0) < 2 {
            let waited = began.elapsed();
            assert!(waited < std::time::Duration::from_secs(4), "never held");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let ends = std::time::Instant::now() + std::time::Duration::from_millis(800);
        let asked = || store.head_epoch().map(drop);
        let refused = meridian_bus::read_after::within_deadline(Some(ends), asked);
        locked.rollback().unwrap();
        let refused = refused.expect_err("no session is free").on_the_bus();
        let reason = meridian_bus::read_refusal(&refused).map(|(reason, ..)| reason);
        let overloaded = meridian_pb::v1::RefusalReason::Overloaded as i32;
        assert_eq!(reason, Some(overloaded), "{refused}");
        let after = meridian_bus::refusal_retry_after(&refused);
        assert_eq!(after, Some(1), "{refused}");
    });
}
