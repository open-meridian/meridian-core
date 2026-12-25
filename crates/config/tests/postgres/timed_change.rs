//! M2 2.3, 6.1: a change to the record is given up on in time by a record
//! that stops answering, as not known; one that is slow is not.

use std::time::{Duration, Instant};

use super::account::moving_accounts;
use super::assignment::{intent, item, movable, opener};
use super::ownership::client;
use super::*;
use meridian_changes::as_read::{Asks, OpenRecord, ANSWERS_WITHIN, LISTS_WITHIN};
use meridian_changes::assignment::{self, Change, Item, Moved, NotSet};
use meridian_changes::scratch::unanswered::Frozen;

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
            let frozen = Frozen::at(&url, "ownership_move_account");
            let asks = Asks::default();
            given_up(|| {
                let open = frozen.open();
                meridian_changes::account::move_to(&asks, &open, "ACC-1", "P0", "P1", &zero)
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
            made(&url, &|open| {
                let asks = Asks::default();
                meridian_changes::account::move_to(&asks, open, "ACC-1", "P0", "P1", &zero)
                    .unwrap();
            });
        });
    });
}
