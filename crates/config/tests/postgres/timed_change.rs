//! M2 2.3, 6.1: a change to the record is given up on in time by a record
//! that stops answering, as not known; one that is slow is not.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

use super::account::moving_accounts;
use super::assignment::{intent, item, movable, opener};
use super::ownership::client;
use super::*;
use meridian_changes::as_read::{in_time, AsRead, Asks, OpenRecord, ANSWERS_WITHIN, LISTS_WITHIN};
use meridian_changes::assignment::{self, Change, Item, Moved, NotSet};
use meridian_changes::scratch::silence::Silence;
use meridian_changes::scratch::unanswered::Frozen;
use meridian_changes::seat::Seat;

/// Each change of an item's row, with the item, the record it is made to,
/// and what makes it.
fn each_change() -> Vec<(Scratch, PostgresStore, Item, Change, assignment::Mover)> {
    let changes = ["intent", "switch", "abort", "assign", "split"];
    changes
        .into_iter()
        .map(|what| {
            let store = if what == "split" { "lake" } else { "bor" };
            let (url, kept, mover) = movable(&format!("own_timed_{what}"), store);
            let mut record = client(&url);
            let of = item(store, "P1");
            let read = assignment::now(&mut record, &of).unwrap().unwrap();
            let to = (1 - read.writer_group, 1);
            let first = intent(&read, to, "first");
            let moving = assignment::Assigned {
                moving_to: Some(to),
                ..read.clone()
            };
            let (of, change) = match what {
                "intent" => (of, first),
                "split" => (
                    of,
                    Change::Split {
                        read,
                        children: ["P1/low".into(), "P1/high".into()],
                    },
                ),
                "assign" => (
                    item(store, "P9"),
                    Change::Assign {
                        writer_group: 0,
                        database: 0,
                    },
                ),
                moves => {
                    let made = assignment::call(&mut record, &of, &first, &mover);
                    assert!(matches!(made, assignment::Set::Won(_)), "{made:?}");
                    let change = match moves {
                        "switch" => Change::Switch {
                            read: moving,
                            kind: Moved::Partition,
                            closed_sequence: 7,
                        },
                        _ => Change::Abort { read: moving },
                    };
                    (of, change)
                }
            };
            (url, kept, of, change, mover)
        })
        .collect()
}

/// `ask`, given up on as not known within a change's time and what its
/// read-back waits for a first answer.
fn given_up(ask: impl FnOnce() -> Result<(), NotSet>) {
    let began = Instant::now();
    match ask() {
        Err(NotSet::Failed(words)) if words.contains("not known whether it landed") => {}
        other => panic!("known: {other:?}"),
    }
    let took = began.elapsed();
    let bound = LISTS_WITHIN + ANSWERS_WITHIN;
    assert!(took < bound + Duration::from_secs(1), "{took:?}");
    assert!(took > ANSWERS_WITHIN, "given up on as a read is: {took:?}");
}

/// Frozen as the change is under way: not known, and in time.
#[test]
fn each_change_on_a_record_that_stops_answering_is_not_known_in_time() {
    std::thread::scope(|threads| {
        for (url, _kept, of, change, mover) in each_change() {
            threads.spawn(move || {
                let frozen = Frozen::at(&url, change.function());
                given_up(|| {
                    assignment::set(&Asks::default(), &frozen.open(), &of, &change, &mover)
                        .map(|_| ())
                });
                frozen.answers();
            });
        }
        threads.spawn(|| {
            let (url, _store, [zero, _]) = moving_accounts("own_timed_acc");
            let read = super::account::newest(&url);
            let frozen = Frozen::at(&url, "ownership_move_account");
            let asks = Asks::default();
            given_up(|| {
                let open = frozen.open();
                meridian_changes::account::move_to(&asks, &open, "ACC-1", "P0", "P1", &zero, read)
                    .map(|_| ())
            });
            frozen.answers();
        });
    });
}

/// Every commit of a change to the record at `url` waits 2 s, as it does
/// for a standby that is slow.
fn commits_wait(url: &Scratch) {
    client(url)
        .batch_execute(
            "CREATE FUNCTION waits() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF current_setting('waits.once', true) IS DISTINCT FROM 'done' THEN
                     PERFORM pg_sleep(2), set_config('waits.once', 'done', false);
                 END IF;
                 RETURN NULL;
             END $$;
             CREATE CONSTRAINT TRIGGER waits AFTER INSERT ON ownership_change
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION waits()",
        )
        .unwrap();
}

/// A commit that waits longer than a read of the record may is not ended.
#[test]
fn each_change_whose_commit_waits_two_seconds_is_made() {
    let made = |url: &Scratch, ask: &dyn Fn(&Arc<OpenRecord>)| {
        commits_wait(url);
        let began = Instant::now();
        ask(&opener(url));
        assert!(began.elapsed() >= Duration::from_secs(2), "it waited");
    };
    std::thread::scope(|threads| {
        for (url, _kept, of, change, mover) in each_change() {
            threads.spawn(move || {
                made(&url, &|open| {
                    assignment::set(&Asks::default(), open, &of, &change, &mover).unwrap();
                });
            });
        }
        threads.spawn(|| {
            let (url, _store, [zero, _]) = moving_accounts("own_waits_acc");
            let read = super::account::newest(&url);
            made(&url, &|open| {
                let asks = Asks::default();
                meridian_changes::account::move_to(&asks, open, "ACC-1", "P0", "P1", &zero, read)
                    .unwrap();
            });
        });
    });
}

/// Every row of the record a change of an item or an account writes.
fn rows(url: &Scratch) -> Vec<String> {
    let mut record = client(url);
    [
        "ownership_assignment",
        "ownership_account",
        "ownership_change",
    ]
    .iter()
    .flat_map(|table| {
        record
            .query(&format!("SELECT t::text FROM {table} t ORDER BY 1"), &[])
            .unwrap()
    })
    .map(|row| row.get(0))
    .collect()
}

/// The record at `url` answers its first statement once `ask` has given up
/// and its thread, not ended yet, goes on: nothing is sent, then or for as
/// long as a change has, and the words say so.
fn sent_nothing(url: &Scratch, ask: impl FnOnce(&Arc<OpenRecord>) -> Result<(), NotSet>) {
    let (answers, late) = mpsc::channel::<()>();
    let (late, connects, opened) = (Mutex::new(late), opener(url), Arc::new(AtomicUsize::new(0)));
    let opens = Arc::clone(&opened);
    let open: Arc<OpenRecord> = Arc::new(move || {
        opens.fetch_add(1, Ordering::SeqCst);
        let client = connects();
        let _ = late.lock().unwrap().recv();
        client
    });
    let before = rows(url);
    let answer = ask(&open);
    answers.send(()).unwrap();
    let until = Instant::now() + LISTS_WITHIN + Duration::from_secs(1);
    while Instant::now() < until {
        assert_eq!(rows(url), before, "sent after its caller gave up");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        Arc::strong_count(&open),
        1,
        "its thread went on and is over"
    );
    assert_eq!(opened.load(Ordering::SeqCst), 1, "nothing to read back");
    match answer {
        Err(NotSet::Failed(words)) if words.contains("nothing was sent") => {}
        other => panic!("not said as not sent: {other:?}"),
    }
}

/// M2 2.3: a change its caller gave up on before it was sent is never sent.
#[test]
fn a_change_its_caller_gave_up_on_before_it_was_sent_is_never_sent() {
    std::thread::scope(|threads| {
        for (url, _kept, of, change, mover) in each_change() {
            threads.spawn(move || {
                sent_nothing(&url, |open| {
                    assignment::set(&Asks::default(), open, &of, &change, &mover).map(|_| ())
                });
            });
        }
        threads.spawn(|| {
            let (url, _store, [zero, _]) = moving_accounts("own_unsent_acc");
            let read = super::account::newest(&url);
            sent_nothing(&url, |open| {
                let asks = Asks::default();
                meridian_changes::account::move_to(&asks, open, "ACC-1", "P0", "P1", &zero, read)
                    .map(|_| ())
            });
        });
    });
}

/// A reading of P1 that has asked the record once, its session `kept` on it.
fn asked_once(url: &str, named: &'static str, mover: &assignment::Mover) -> AsRead {
    let url = url.to_string();
    let open: Arc<OpenRecord> = Arc::new(move || {
        let config = url.parse::<postgres::Config>();
        let mut config = config.map_err(|failed| failed.to_string())?;
        let client = config.application_name(named).connect(postgres::NoTls);
        client.map_err(|failed| failed.to_string())
    });
    let of = item("bor", "P1");
    let row = assignment::now(&mut open().unwrap(), &of).unwrap().unwrap();
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let read = AsRead::new(open, of, row, seat, mover.clone());
    read.still().unwrap();
    read
}

/// M2 6.1: with as many reads of the record unanswered as may be, so that
/// nothing more is asked of it, whoever drops a reading waits for no server;
/// the session it kept is closed by a read asked since.
#[test]
fn a_kept_session_is_never_closed_by_whoever_drops_it() {
    let (url, _kept, mover) = movable("own_kept_closed", "bor");
    let silence = Silence::before(&url);
    let silent = asked_once(&silence.through(&url), "kept_silent", &mover);
    let answers = asked_once(&url, "kept_answers", &mover);
    silence.falls();
    let (release, held) = mpsc::channel::<()>();
    let held = Arc::new(Mutex::new(held));
    std::thread::scope(|threads| {
        for _ in 0..32 {
            let held = Arc::clone(&held);
            threads.spawn(move || {
                let _ = in_time(move || {
                    let _ = held.lock().map(|held| held.recv());
                    Ok(())
                });
            });
        }
    });
    let refused = in_time(|| Ok(())).unwrap_err();
    assert!(refused.contains("are not answered"), "{refused}");

    let (dropped, over) = mpsc::channel();
    std::thread::spawn(move || {
        drop(answers);
        drop(silent);
        let _ = dropped.send(());
    });
    let over = over.recv_timeout(Duration::from_secs(2));
    over.expect("its caller waits for a server that never answers");
    let mut record = client(&url);
    let mut sessions = || -> i64 {
        let kept = "SELECT count(*) FROM pg_stat_activity
                     WHERE application_name = 'kept_answers' AND datname = current_database()";
        record.query_one(kept, &[]).unwrap().get(0)
    };
    assert_eq!(sessions(), 1, "closed by none yet");
    drop(release);
    let until = Instant::now() + Duration::from_secs(5);
    while sessions() > 0 && Instant::now() < until {
        let _ = in_time(|| Ok(()));
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(sessions(), 0, "closed by a read asked since");
}
