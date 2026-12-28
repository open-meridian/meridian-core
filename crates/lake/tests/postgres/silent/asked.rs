//! The ownership record silent as a frozen server is, and what asks it
//! outside a read's look for its datasets: a member's start, a writer's
//! take, a move and its let-go. Each is refused or left in time, and holds
//! nothing behind it (M2 6.1; T12).

use super::super::moves::mover_of;
use super::super::reads::{moved_away, reader};
use super::super::split::seeded;
use super::record::{in_time, Record};
use super::*;
use meridian_changes::moves::points;
use meridian_changes::seat::CONTROL_SILENT;
use meridian_lake::partition_moves::{Asked, Ended};
use std::sync::atomic::{AtomicUsize, Ordering};

/// One ask of a store, refused in its words.
type Ask = Box<dyn FnOnce(&PostgresStore) -> Result<(), String> + Send>;

/// `said` refuses by the record's silence, to be asked again.
fn by_the_record<T: std::fmt::Debug, E: std::fmt::Display>(what: &str, said: Result<T, E>) {
    let refused = said.map_err(|failed| failed.to_string());
    let refused = refused.expect_err(what);
    assert!(refused.contains(CONTROL_SILENT), "{what}: {refused}");
}

/// What a member asks as it starts: what it does not reach, on its timer
/// too, and at the first read where that has not been answered; the group
/// of each range nobody named; and, at its take, the rows its take did not
/// answer.
#[test]
fn a_members_start_waits_in_time_for_a_record_that_never_answers() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "start");
    let kept = seeded("lake_record_start", 2, &[]);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let store = stores[0].clone();
    store.places_through_record(record.open.clone(), mover_of(&kept));
    record.hangs_after(0);
    let asks: [(&str, Ask); 4] = [
        ("the look", Box::new(|store| store.look_out_of_reach())),
        (
            "the first read",
            Box::new(move |store| {
                let read = store.read(&first_day(&dataset, &subject));
                read.map(|_| ()).map_err(|failed| failed.to_string())
            }),
        ),
        (
            "the pin",
            Box::new(|store| {
                let pinned = store.pin_owners().map(|_| ());
                pinned.map_err(|failed| failed.to_string())
            }),
        ),
        (
            "the take",
            Box::new(|store| {
                let took = store.take_over(&meridian_changes::TookOver {
                    member: "lake-0".into(),
                    token: Some(meridian_changes::token::Token {
                        generation: 1,
                        epoch: 9,
                    }),
                    ..meridian_changes::TookOver::unnamed("a test's take")
                });
                took.map(|_| ()).map_err(|failed| failed.to_string())
            }),
        ),
    ];
    for (what, ask) in asks {
        let (store, before) = (store.clone(), record.opened());
        by_the_record(what, in_time(move || ask(&store)));
        assert_eq!(record.opened() - before, 1, "{what} asks once");
    }
    record.answers();
    store.look_out_of_reach().expect("the record answers");
}

/// A read delivered to a member that has not heard yet where the lake's
/// ranges are: refused UNAVAILABLE with a retry-after, the control database
/// named. Before, in words alone, with no status.
#[test]
fn a_read_delivered_before_the_record_says_what_is_in_reach_is_told_to_be_asked_again() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "reach");
    let kept = seeded("lake_record_reach", 2, &[]);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let store = stores[0].clone();
    store.places_through_record(record.open.clone(), mover_of(&kept));
    record.hangs_after(0);
    let refused = in_time(move || {
        meridian_bus::routing::asked::within_any(|| {
            let read = store.read(&first_day(&dataset, &subject)).map(drop);
            read.map_err(|failed| failed.on_the_bus())
        })
    });
    let refused = refused.expect_err("a read before the record answers");
    let status = meridian_bus::read_refusal_status(&refused).map(|(status, _, _)| status);
    let unavailable = Some(meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(status, unavailable, "{refused}");
    let after = meridian_bus::refusal_retry_after(&refused);
    assert_eq!(after, Some(1), "{refused}");
    assert!(refused.contains(CONTROL_SILENT), "{refused}");
}

/// A move by hand reads its range's row before it is intended, under the
/// lock every move takes: refused in time, nothing intended, and the next
/// is made.
#[test]
fn a_move_refused_by_a_record_that_never_answers_holds_no_other() {
    let (a, record, _mover, seated) = moved_away("lake-record-intent");
    let record = Record::behind(&record);
    let mover = Arc::new(a.mover().through_record(record.open.clone(), seated));
    let run = || {
        let (mover, dataset) = (mover.clone(), a.dataset.clone());
        in_time(move || mover.run(&dataset, 0, &Asked::default()))
    };
    // Which database the range is in, then its row.
    for answered in 0..3 {
        record.hangs_after(answered);
        by_the_record("the move", run());
        record.answers();
    }
    let home = run();
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
}

/// The let-go of what a move left of its latest versions reads the range's
/// row after the switch: not answered, the move is made all the same, in
/// time, and the let-go is the sweep's.
#[test]
fn a_move_whose_let_go_the_record_never_answers_is_made_in_time() {
    let (a, record, _mover, seated) = moved_away("lake-record-let-go");
    let record = Arc::new(Record::behind(&record));
    let mover = Arc::new(
        a.mover()
            .through_record(record.open.clone(), seated.clone()),
    );
    let (hangs, asked) = (record.clone(), Arc::<AtomicUsize>::default());
    let from = asked.clone();
    let as_it_lets_go = Arc::new(move |_: &str| {
        from.store(hangs.opened(), Ordering::SeqCst);
        hangs.hangs_after(0);
        Ok(())
    });
    points::arm("lake.copies.let-go", &a.dataset, as_it_lets_go);
    let (moves, dataset) = (mover.clone(), a.dataset.clone());
    let home = in_time(move || moves.run(&dataset, 0, &Asked::default()));
    points::disarm("lake.copies.let-go", &a.dataset);
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
    assert_eq!(record.opened() - asked.load(Ordering::SeqCst), 1);
    record.answers();
    in_time(move || mover.sweep());
    let reader = reader(&a, record.open.clone(), &seated);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
}
