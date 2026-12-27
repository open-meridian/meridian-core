//! A writer whose login every server of the broker refuses gives its Lease
//! up (M2 4.1.2; DL 2026-12-26, 1226y.1), and nothing less steps one down:
//! on the broker of [`super::refused`], which answers of a login what it is
//! told to. What a server answers is tested at a real one, in
//! crates/bus/tests/nats/login_refused.rs.

use meridian_bus::LoginAnswer;

use super::super::asked::{verdict, NotTaking, NOT_READY_LOGIN_REFUSED, NOT_READY_NO_CONNECTION};
use super::super::refused::REFUSED_AT_THE_LOGIN;
use super::super::SERVING_ON;
use super::refused::{a_broker, a_standby_looking, a_writer_watched, holder, Broker, SECOND};
use super::*;

/// The member's connection is lost and a server refuses its login since;
/// asked on purpose, the broker's servers answer `answers`.
fn refused_at_the_login(broker: &Broker, answers: LoginAnswer) {
    *broker.answers.lock().unwrap() = answers;
    broker.login.store(true, Ordering::SeqCst);
    broker.lost.store(true, Ordering::SeqCst);
}

fn rounds(broker: &Broker) -> u64 {
    broker.rounds.load(Ordering::SeqCst)
}

/// Until the broker's servers have been asked `times` times.
async fn asked(broker: &Broker, times: u64) {
    for _ in 0..200 {
        if rounds(broker) >= times {
            return;
        }
        tokio::time::sleep(SECOND / 10).await;
    }
    panic!("not asked {times} times in 20 s");
}

/// A rollback brings back a broker that doesn't know the store's new login:
/// the writer had no connection, so nothing was refused it on one, and it
/// kept its Lease and served nobody. Refused for its lease's duration, it
/// has every server asked, once, and gives the Lease up with this cause.
/// With no connection and no login refused it writes on, asking nothing.
#[tokio::test(start_paused = true)]
async fn a_leased_writer_whose_login_every_server_refuses_gives_its_lease_up_once() {
    let (broker, api, _elector, _serving_on, downs) = a_writer_watched("login-refused").await;
    broker.lost.store(true, Ordering::SeqCst);
    tokio::time::sleep(30 * SECOND).await;
    assert!(downs.lock().unwrap().is_empty(), "the broker is only down");
    assert_eq!(rounds(&broker), 0);
    refused_at_the_login(&broker, LoginAnswer::Refused);
    tokio::time::sleep(5 * SECOND).await;
    assert!(downs.lock().unwrap().is_empty(), "under its lease's 6 s");
    assert_eq!(rounds(&broker), 0);
    assert_eq!(holder(&api), Some("bor-a_1".into()));
    tokio::time::sleep(30 * SECOND).await;
    assert_eq!(*downs.lock().unwrap(), [REFUSED_AT_THE_LOGIN]);
    assert_eq!(rounds(&broker), 1);
    assert_eq!(holder(&api), Some(String::new()), "its lease given up");
    assert_eq!(
        broker.reconnects.load(Ordering::SeqCst),
        0,
        "it has no connection to make again"
    );
}

/// One server that takes the login, or none that answers, is no verdict:
/// the writer keeps its Lease, and has them asked again no sooner than a
/// lease duration later.
#[tokio::test(start_paused = true)]
async fn a_writer_whose_login_one_server_takes_or_none_answers_writes_on() {
    for (named, answers) in [
        ("login-taken", LoginAnswer::NotRefused),
        ("login-unanswered", LoginAnswer::NoAnswer),
    ] {
        let (broker, api, _elector, _serving_on, downs) = a_writer_watched(named).await;
        refused_at_the_login(&broker, answers);
        tokio::time::sleep(60 * SECOND).await;
        assert!(downs.lock().unwrap().is_empty(), "{answers:?}");
        assert_eq!(holder(&api), Some("bor-a_1".into()), "{answers:?}");
        let asked = rounds(&broker);
        assert!(
            (5..=10).contains(&asked),
            "{answers:?}: asked {asked} times in 60 s, at most once in 6 s"
        );
    }
}

/// A connection made while the servers are asked ends the count, whatever
/// they answer: also one lost again since, its server refusing the login
/// anew.
#[tokio::test(start_paused = true)]
async fn a_writer_connected_while_its_login_is_asked_writes_on() {
    for (named, lost_again) in [("login-connected", false), ("login-lost-again", true)] {
        let (broker, api, _elector, _serving_on, downs) = a_writer_watched(named).await;
        *broker.answers_in.lock().unwrap() = 2 * SECOND;
        refused_at_the_login(&broker, LoginAnswer::Refused);
        asked(&broker, 1).await;
        broker.made_again(0, false);
        if lost_again {
            refused_at_the_login(&broker, LoginAnswer::Refused);
        }
        tokio::time::sleep(5 * SECOND).await;
        assert!(downs.lock().unwrap().is_empty(), "{named}");
        assert_eq!(holder(&api), Some("bor-a_1".into()), "{named}");
    }
}

/// Refused at the login for under a lease duration on each of two losses,
/// a connection made between them: counted from each loss alone.
#[tokio::test(start_paused = true)]
async fn a_login_refused_before_a_connection_made_is_not_counted_after_it() {
    let (broker, _api, _elector, _serving_on, downs) = a_writer_watched("login-twice").await;
    for _ in 0..2 {
        refused_at_the_login(&broker, LoginAnswer::Refused);
        tokio::time::sleep(4 * SECOND).await;
        broker.made_again(0, false);
    }
    tokio::time::sleep(30 * SECOND).await;
    assert_eq!(rounds(&broker), 0);
    assert!(downs.lock().unwrap().is_empty());
}

/// Told to stop, before the servers are asked or while they are, it ends
/// by its stop, and its Lease is its stop's to release.
#[tokio::test(start_paused = true)]
async fn a_writer_told_to_stop_is_not_stepped_down_by_a_refused_login() {
    for (named, asked_first) in [("login-stopping", 0), ("login-stop-between", 1)] {
        let (broker, api, _elector, serving_on, downs) = a_writer_watched(named).await;
        *broker.answers_in.lock().unwrap() = 2 * SECOND;
        refused_at_the_login(&broker, LoginAnswer::Refused);
        asked(&broker, asked_first).await;
        serving_on.0.at.send_replace(SERVING_ON);
        tokio::time::sleep(30 * SECOND).await;
        assert_eq!(rounds(&broker), asked_first, "{named}");
        assert!(downs.lock().unwrap().is_empty(), "{named}");
        assert_eq!(holder(&api), Some("bor-a_1".into()), "{named}");
    }
}

/// A standby whose login is refused says so, at warn, once of each loss,
/// by the loop that says its verdict; the word is gone with a connection
/// made. It takes no free Lease throughout, as with no connection at all.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_login_is_refused_says_so_once_and_takes_nothing() {
    let logged = Warned::default();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer({
                let logged = logged.clone();
                move || logged.clone()
            })
            .finish(),
    );
    let (broker, bus) = a_broker("login-standby");
    let seen = Arc::new(Asked::asking(&bus, "book"));
    let api = Unreliable::default();
    let _looking = a_standby_looking(&api, "bor-b_1", &seen);
    tokio::spawn(verdict(Arc::clone(&bus), "book", Arc::clone(&seen)));
    for losses in 1..=2 {
        broker.lost.store(true, Ordering::SeqCst);
        tokio::time::sleep(33 * SECOND / 10).await;
        assert_eq!(logged.count(NOT_READY_NO_CONNECTION), losses);
        assert_eq!(logged.count(NOT_READY_LOGIN_REFUSED), losses - 1);
        refused_at_the_login(&broker, LoginAnswer::Refused);
        // Between two of its asks, a second apart: as the bus says it.
        tokio::time::sleep(3 * SECOND / 10).await;
        assert_eq!(logged.count(NOT_READY_LOGIN_REFUSED), losses);
        tokio::time::sleep(94 * SECOND / 10).await;
        assert_eq!(seen.not_taking(), Some(NotTaking::NoConnection));
        assert!(!seen.is_ready());
        assert_eq!(logged.count(NOT_READY_LOGIN_REFUSED), losses, "said once");
        assert_eq!(logged.count(NOT_READY_NO_CONNECTION), losses);
        assert_eq!(holder(&api), None, "the free Lease is not taken");
        // At a server that takes the login, and refuses its asks.
        broker.made_again(0, true);
        tokio::time::sleep(3 * SECOND).await;
        assert_eq!(logged.count(NOT_READY_LOGIN_REFUSED), losses);
    }
    let said = String::from_utf8_lossy(&logged.0.lock().unwrap()).into_owned();
    assert!(said
        .lines()
        .filter(|line| line.contains(NOT_READY_LOGIN_REFUSED))
        .all(|line| line.contains(" WARN ")));
}
