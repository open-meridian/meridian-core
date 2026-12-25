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
    silence.fallen.store(false, Ordering::SeqCst);
    let until = Instant::now() + SERVED_WITHIN;
    while pool.get().is_err() {
        assert!(Instant::now() < until, "never given a session again");
        std::thread::sleep(ANSWERS_WITHIN / 10);
    }
    assert_eq!(pool.answers().refusal(), None);
}

/// A statement under way as its database falls silent is ended, by name,
/// once another ask's check is not answered; alone, once the server would
/// have ended it. One that is slow on a database that answers goes on.
#[test]
fn a_statement_under_way_is_ended_by_silence_and_not_by_time() {
    let silence = Silence::before(&url());
    let pool = sessions(&clear(&silence.through(&url())), 4);
    let sleeps = |seconds: &str| {
        let (mut session, asks) = (pool.get().unwrap(), format!("SELECT pg_sleep({seconds})"));
        std::thread::spawn(move || {
            let began = Instant::now();
            let ran = session.batch_execute(&asks);
            let said = ran.map_err(|failed| meridian_changes::serving::described(&failed));
            (said, began.elapsed())
        })
    };
    let slow = sleeps("2");
    std::thread::sleep(ANSWERS_WITHIN + LATE);
    drop(pool.get().unwrap());
    assert_eq!(slow.join().unwrap().0, Ok(()));

    let under_way = sleeps("0.5");
    std::thread::sleep(ANSWERS_WITHIN / 10);
    silence.falls();
    assert!(refused(|| pool.get()).0);
    let (said, took) = under_way.join().unwrap();
    assert!(said.unwrap_err().contains("database 7"));
    assert!(took < ANSWERS_WITHIN + LATE * 2, "{took:?}");

    let silence = Silence::before(&url());
    let pool = sessions(&clear(&silence.through(&url())), 4);
    let mut alone = pool.get().unwrap();
    silence.falls();
    let began = Instant::now();
    let said = alone.batch_execute("SELECT 1").unwrap_err();
    let bound = meridian_changes::serving::STATEMENT_TIMEOUT + ANSWERS_WITHIN;
    assert!(meridian_changes::serving::described(&said).contains("database 7"));
    assert!(began.elapsed() < bound + LATE, "{:?}", began.elapsed());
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
    silence.fallen.store(false, Ordering::SeqCst);
    std::thread::sleep(LATE);
    let answered = ask(&asks);
    assert!(matches!(answered, Ok(Ok(_))), "{:?}", answered.err());
}
