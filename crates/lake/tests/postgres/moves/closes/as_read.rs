//! M2 4.2, 3.3: an act on a range's row made on the ownership record's word
//! asks the record again under that row's lock, and is not made where the
//! range's row there or the actor's seat changed since; what the member
//! holds in memory follows the act's outcome.

use super::deposed::once_at;
use super::taken_back::{moved, streamed};
use super::*;
use std::time::Duration;

/// `then` run once by a mover's stop, however often it stops.
fn once(then: impl FnOnce() + Send + 'static) -> impl Fn() + Send + Sync + 'static {
    let then = std::sync::Mutex::new(Some(then));
    move || then.lock().unwrap().take().expect("once")()
}

/// The mover of group 0's seat, taken by `holder`, over one database.
fn by(zero: &Arc<PostgresStore>, record: &Scratch, holder: &str) -> Mover {
    mover(zero, Settings::default()).through_record(opener(record), taken_by(record, holder))
}

fn let_go_here(url: &str, partition: &str) {
    session(url)
        .execute(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
}

/// Review 2 of the moves, finding 2: the first mover lists a range let go
/// by a move undone; the next one opens it again and lets it go for a move
/// of its own. The first then does not open it: the range is another
/// group's, whose token no take of the movers' seat raises.
#[test]
fn a_mover_deposed_since_it_listed_a_range_does_not_open_it_again() {
    let (url, zero, dataset, record) = let_go_lost("lake_rule_reopen");
    session(&url)
        .execute(
            "UPDATE lake_partition SET state = 'let-go', writer_group = 1, epoch = $2
              WHERE dataset = $1",
            &[&dataset, &(now(&record, &dataset).token.epoch as i64)],
        )
        .unwrap();
    let first = by(&zero, &record, "lake-0-first");
    let (store, at, of) = (Arc::clone(&zero), record.clone(), dataset.clone());
    once_at(
        "lake.owed.listed",
        &dataset,
        once(move || {
            let later = by(&store, &at, "lake-0-later");
            later.finish_or_undo();
            stopped_at(&later, "lake.switch.let-go", &of, 0);
        }),
    );
    first.finish_or_undo();
    points::disarm("lake.owed.listed", &dataset);
    assert!(now(&record, &dataset).moving_to.is_some());
    assert_eq!(
        range_row(&url, &dataset).3,
        "let-go",
        "opened by a mover deposed since"
    );
}

/// Finding 7: the range is moved back to the database the first mover
/// copies it from, and opened there. The first does not let it go, nor its
/// latest versions.
#[test]
fn a_mover_deposed_since_it_chose_a_source_does_not_let_it_go() {
    let (a, record, partition, _) = moved_across_then("lake-rule-source", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    no_stream(&a);
    let first = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-first"));
    let (later, at, of) = (a.mover(), record.clone(), partition.clone());
    once_at(
        "lake.copy.read",
        &partition,
        once(move || {
            let later = later.through_record(opener(&at), taken_by(&at, "lake-0-later"));
            later.finish_or_undo();
            assert!(later.begin(&of));
            let back = later.run(&of, 0, &Asked::default());
            assert!(matches!(back, Ok(Ended::Moved(_))), "moved back: {back:?}");
        }),
    );
    first.finish_or_undo();
    points::disarm("lake.copy.read", &partition);
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.database), (0, Some(0)));
    assert_eq!(
        range_row(&a.urls[0], &partition).3,
        "open",
        "let go where it is served by a mover deposed since"
    );
}

/// Finding 10: another mover opened the range first, and the act is
/// refused. The range is not left held here, on either way to its open.
#[test]
fn an_open_another_mover_made_first_leaves_no_hold() {
    let undone = {
        let (url, zero, dataset, record) = seated_lake("lake_rule_held");
        let_go_here(&url, &dataset);
        (url, zero, dataset, record)
    };
    let owed = {
        let (url, zero, dataset, record) = let_go_lost("lake_rule_owed");
        let_go_here(&url, &dataset);
        (url, zero, dataset, record)
    };
    for (which, (url, zero, dataset, record)) in [("undone", undone), ("owed", owed)] {
        let first = by(&zero, &record, "lake-0-first");
        let (store, at) = (Arc::clone(&zero), record.clone());
        once_at(
            "lake.owed.listed",
            &dataset,
            once(move || {
                by(&store, &at, "lake-0-later").finish_or_undo();
            }),
        );
        first.finish_or_undo();
        points::disarm("lake.owed.listed", &dataset);
        assert_eq!(range_row(&url, &dataset).3, "open", "{which}");
        let served = zero.item_served(&dataset);
        assert!(served.is_ok(), "{which}: open, and held: {served:?}");
    }
}

/// A record whose server takes connections and answers nothing.
fn never_answers() -> (
    std::net::TcpListener,
    Arc<meridian_lake::partition_moves::OpenRecord>,
) {
    let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hangs.local_addr().unwrap().port();
    let open = move || {
        postgres::Client::connect(
            &format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable"),
            postgres::NoTls,
        )
        .map_err(|failed| failed.to_string())
    };
    (hangs, Arc::new(open))
}

/// A write to a range opened above its writer's token learns the token from
/// the record under the dataset's lock: one that never answers refuses it
/// in time.
#[test]
fn a_write_whose_record_never_answers_is_refused_in_time() {
    let (a, record, partition, _) = moved_across_then("lake-rule-hangs", |_, _, _| ());
    no_stream(&a);
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    let store = Arc::clone(&a.ones[1]);
    let (hangs, open) = never_answers();
    store.places_through_record(open, Arc::new(|| None));
    let (said, wrote) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let row = trade(&partition, "late", "BTC-USD", 31);
        let _ = said.send(
            store
                .record(&partition, vec![row], 4_000)
                .map(|_| ())
                .map_err(|failed| failed.to_string()),
        );
    });
    let refused = wrote
        .recv_timeout(Duration::from_secs(5))
        .expect("answered in time, its record never answering")
        .expect_err("written with its record silent");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );
    drop(hangs);
}

/// Review of session 10, finding 1: a write to a range short of its last
/// move's close asks the record once, before its transaction, and is
/// refused there on that answer: the record is not read under the
/// dataset's lock.
#[test]
fn a_write_to_a_range_short_of_its_close_asks_the_record_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (a, record, partition, closed) = moved_across_then("lake-rule-once", |url, of, whole| {
        back_at(url, of, whole - 1, "open")
    });
    no_stream(&a);
    let store = &a.ones[1];
    let (open, asked) = (opener(&record), Arc::new(AtomicUsize::new(0)));
    let counted = Arc::clone(&asked);
    store.places_through_record(
        Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            open()
        }),
        Arc::new(|| None),
    );
    store
        .take_over(&take_items_of(&record, 1, "lake-1"))
        .unwrap();
    let before = asked.load(Ordering::SeqCst);
    let row = trade(&partition, "late", "BTC-USD", 31);
    let words = store
        .record(&partition, vec![row], 4_000)
        .expect_err("short of its close")
        .to_string();
    both_said(&words, closed, closed - 1);
    assert_eq!(asked.load(Ordering::SeqCst) - before, 1, "{words}");
}

/// The same review, finding 5: a range this writer holds as the record had
/// it, whose row here names another group since, is that group's: retention
/// over the dataset does not wait for a silent record about it.
#[test]
fn a_removal_does_not_ask_about_a_held_range_another_group_owns() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (a, record, partition, _) = moved_across_then("lake-rule-removal", |url, of, whole| {
        back_at(url, of, whole - 1, "open")
    });
    no_stream(&a);
    let store = &a.ones[1];
    let (open, silent) = (opener(&record), Arc::new(AtomicBool::new(false)));
    let now_silent = Arc::clone(&silent);
    store.places_through_record(
        Arc::new(move || match now_silent.load(Ordering::SeqCst) {
            true => Err("no answer".into()),
            false => open(),
        }),
        Arc::new(|| None),
    );
    store
        .take_over(&take_items_of(&record, 1, "lake-1"))
        .unwrap();
    assert!(store.item_served(&partition).is_err(), "held");
    session(&a.urls[1])
        .execute(
            "UPDATE lake_partition SET writer_group = 0 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    store.read_owners().unwrap();
    silent.store(true, Ordering::SeqCst);
    let removed = meridian_lake::Store::remove_before(&**store, &partition, 1, "a test", 5_000);
    assert!(removed.is_ok(), "{removed:?}");
}

/// A source brought back open with its row fenced, its epoch 0, still holds
/// the range whole at its last move's close: the copy is made again from it.
#[test]
fn a_copy_is_made_again_from_a_source_open_at_epoch_0() {
    let (a, record, partition, closed) = moved_across_then("lake-rule-fenced", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    no_stream(&a);
    session(&a.urls[0])
        .execute(
            "UPDATE lake_partition SET writer_group = 0, state = 'open', epoch = 0
              WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    assert_eq!(head_of(&a.urls[1], &partition), closed);
}

/// The same finding: the record gives the held range to another group, and
/// the row here names it too. The first write that asks ends the hold; one
/// after it is refused by the row, a silent record or not.
#[test]
fn a_hold_ends_where_the_record_and_the_row_name_another_group() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (a, record, partition, _) = moved_across_then("lake-rule-given", |url, of, whole| {
        back_at(url, of, whole - 1, "open")
    });
    no_stream(&a);
    let store = &a.ones[1];
    let (open, silent) = (opener(&record), Arc::new(AtomicBool::new(false)));
    let now_silent = Arc::clone(&silent);
    store.places_through_record(
        Arc::new(move || match now_silent.load(Ordering::SeqCst) {
            true => Err("no answer".into()),
            false => open(),
        }),
        Arc::new(|| None),
    );
    store
        .take_over(&take_items_of(&record, 1, "lake-1"))
        .unwrap();
    let write = || {
        store
            .record(
                &partition,
                vec![trade(&partition, "late", "BTC-USD", 31)],
                4_000,
            )
            .map(|_| ())
            .expect_err("another group's")
            .to_string()
    };
    session(&record)
        .execute(
            "UPDATE ownership_assignment SET writer_group = 0 WHERE store = 'lake' AND item = $1",
            &[&partition],
        )
        .unwrap();
    // The row here not naming it yet: still held.
    write();
    assert!(store.item_served(&partition).is_err(), "held");
    session(&a.urls[1])
        .execute(
            "UPDATE lake_partition SET writer_group = 0 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    write();
    let held = store.item_served(&partition);
    assert!(held.is_ok(), "another group's, and held here: {held:?}");
    silent.store(true, Ordering::SeqCst);
    let words = write();
    assert!(
        !words.contains(meridian_changes::seat::CONTROL_SILENT),
        "waits for a record it does not need: {words}"
    );
}

/// A range held for a move's open whose refusal was the last this member
/// heard of it: the open was committed after all, and the database did not
/// answer the look that would have ended the hold. The next sweep ends it.
/// Before, a row found open was owed nothing, and the hold stayed until the
/// member took its seat again.
#[test]
fn a_hold_left_on_a_range_since_open_is_ended_by_the_next_sweep() {
    let (a, record, partition) = streamed("lake-read-left");
    moved(&a, &record, &partition);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    a.zeros[1].hold_moving(&partition);
    a.zeros[1].item_served(&partition).expect_err("held");
    sweep(&a, &record);
    let served = a.zeros[1].item_served(&partition);
    assert!(served.is_ok(), "open, and held: {served:?}");
}
