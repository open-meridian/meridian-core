//! A range its writer's take held unserved, as the ownership record had it
//! then, and repaired since by the mover: in group 0's process, over stores
//! of its own, so nothing it does is seen in the writer's memory (M2 4.2
//! step 5; 4.1 step 2). The writer asks the record again at its next write.

use super::closes::{
    back_at, before_the_let_go, head_of, moved_across_then, no_stream, row_gone, session, sweep,
    take_items_of,
};
use super::*;

fn written(store: &impl meridian_lake::Store, partition: &str, key: &str) -> Result<(), String> {
    store
        .record(partition, vec![trade(partition, key, "BTC-USD", 31)], 4_000)
        .map(|_| ())
        .map_err(|failed| failed.to_string())
}

/// Writer group `group`'s stores of both databases in a process of their
/// own, their seat held as `by` took it.
fn writer_of(
    a: &Across,
    record: &Scratch,
    group: u32,
    component: &'static str,
    seated: &Arc<std::sync::Mutex<assignment::Mover>>,
) -> Vec<Arc<PostgresStore>> {
    a.urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            let store = PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap())
                .with_databases(2)
                .in_database(d as u32)
                .retaking_as(component);
            let seated = Arc::clone(seated);
            store.places_through_record(
                opener(record),
                Arc::new(move || Some(seated.lock().unwrap().clone())),
            );
            store.read_owners().unwrap();
            Arc::new(store)
        })
        .collect()
}

fn seat_of(by: &meridian_changes::TookOver) -> assignment::Mover {
    assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    }
}

fn spread_of(stores: &[Arc<PostgresStore>]) -> meridian_lake::spread::Spread {
    meridian_lake::spread::Spread::new(stores.to_vec(), stores[0].groups())
}

/// Group 1's writer started over a range short of its last close in
/// database 1, which it holds unserved, naming why; then the range copied
/// again and opened by the mover.
struct Repaired {
    a: Across,
    record: Scratch,
    partition: String,
    closed: i64,
    stores: Vec<Arc<PostgresStore>>,
    seated: Arc<std::sync::Mutex<assignment::Mover>>,
}

fn repaired(tag: &str, component: &'static str) -> Repaired {
    let (a, record, partition, closed) = moved_across_then(tag, |_, _, _| {});
    no_stream(&a);
    before_the_let_go(&partition, || sweep(&a, &record));
    back_at(&a.urls[1], &partition, closed - 1, "open");
    let by = take_items_of(&record, 1, "lake-1");
    let seated = Arc::new(std::sync::Mutex::new(seat_of(&by)));
    let stores = writer_of(&a, &record, 1, component, &seated);
    let spread = spread_of(&stores);
    meridian_lake::Store::take_over(&spread, &by).expect("raised");
    let refused = written(&spread, &partition, "short").expect_err("short of its close");
    assert!(refused.contains("closed at sequence"), "{refused}");
    assert_eq!(head_of(&a.urls[1], &partition), closed - 1, "written short");
    sweep(&a, &record);
    assert_eq!(head_of(&a.urls[1], &partition), closed, "copied again");
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    Repaired {
        a,
        record,
        partition,
        closed,
        stores,
        seated,
    }
}

/// Before, the writer held the range by its take's reading alone, and
/// refused every write until its next start.
#[test]
fn a_range_copied_again_by_the_mover_is_written_by_its_own_writer() {
    let r = repaired("lake_repair_short", "lake-repair-test-short");
    written(&spread_of(&r.stores), &r.partition, "after").expect("repaired, and written");
    assert_eq!(head_of(&r.a.urls[1], &r.partition), r.closed + 1);
}

/// A range whose row a failover lost under its writer, which found it so at
/// a write and held it, no take since: written once the mover copied it
/// again. Before, held until the writer's next raise, the record not asked.
#[test]
fn a_range_whose_row_was_lost_is_written_once_it_is_copied_again() {
    let (a, record, partition, closed) = moved_across_then("lake_repair_lost", |_, _, _| {});
    no_stream(&a);
    before_the_let_go(&partition, || sweep(&a, &record));
    let by = take_items_of(&record, 1, "lake-1");
    let seated = Arc::new(std::sync::Mutex::new(seat_of(&by)));
    let stores = writer_of(&a, &record, 1, "lake-repair-test-lost", &seated);
    let spread = spread_of(&stores);
    meridian_lake::Store::take_over(&spread, &by).expect("raised");
    row_gone(&a.urls[1], &partition);
    let refused = written(&*stores[1], &partition, "lost").expect_err("never begun again");
    assert!(refused.contains("closed at sequence"), "{refused}");
    assert!(stores[1].item_served(&partition).is_err(), "held");
    sweep(&a, &record);
    assert_eq!(head_of(&a.urls[1], &partition), closed, "copied again");
    written(&*stores[1], &partition, "after").expect("repaired, and written");
    assert_eq!(head_of(&a.urls[1], &partition), closed + 1);
}

/// The same with the seat taken again by a look in between: what that take
/// raised is served, and the hold of the take before it is gone. Before,
/// the range was raised at the new token and refused with the old words.
#[test]
fn a_range_raised_by_a_look_is_not_held_for_the_take_before_it() {
    let component = "lake-repair-test-look";
    let r = repaired("lake_repair_look", component);
    meridian_changes::seat::retake_through(component, {
        let (record, seated) = (r.record.to_string(), Arc::clone(&r.seated));
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = take_items_of(&record, 1, "lake-1");
            *seated.lock().unwrap() = seat_of(&by);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    r.stores[1].hold_moving("coinbase-1:moving");
    r.stores[1].known_by("another/00000001");
    let looked = meridian_lake::Store::follow_timeline(&*r.stores[1]);
    assert!(
        matches!(looked, Ok(meridian_changes::timeline::Timeline::Moved(_))),
        "{looked:?}"
    );
    assert_eq!(r.stores[1].item_served(&r.partition), Ok(()));
    assert!(
        r.stores[1].item_served("coinbase-1:moving").is_err(),
        "a move's hold is the move's"
    );
    written(&*r.stores[1], &r.partition, "after").expect("raised, and written");
    assert_eq!(head_of(&r.a.urls[1], &r.partition), r.closed + 1);
}

/// A range a failover brought back open in the database it had moved out
/// of, held there by its old group's writer as placed elsewhere, and moved
/// back to that group since. Before, refused as elsewhere at every write
/// until the writer's next start.
#[test]
fn a_range_held_as_elsewhere_is_written_once_it_is_moved_back() {
    let (a, record, partition, closed) = moved_across_then("lake_repair_away", |_, _, _| {});
    no_stream(&a);
    sweep(&a, &record);
    let let_go = range_row(&a.urls[0], &partition);
    back_at(&a.urls[0], &partition, closed, "open");
    let row = |epoch: i64, group: i32, state: &str| {
        session(&a.urls[0])
            .execute(
                "UPDATE lake_partition SET epoch = $2, writer_group = $3, state = $4
                  WHERE dataset = $1",
                &[&partition, &epoch, &group, &state],
            )
            .unwrap();
    };
    row(1, 0, "open");
    let by = take_items_of(&record, 0, "lake-0-again");
    let seated = Arc::new(std::sync::Mutex::new(seat_of(&by)));
    let stores = writer_of(&a, &record, 0, "lake-repair-test-away", &seated);
    let spread = spread_of(&stores);
    meridian_lake::Store::take_over(&spread, &by).expect("raised");
    let refused = written(&*stores[0], &partition, "left").expect_err("placed elsewhere");
    assert!(refused.contains("places it in writer group 1"), "{refused}");
    // Its let-go there again, and the move home by the mover.
    row(let_go.1, let_go.0, "let-go");
    let mover = a.mover().through_record(opener(&record), {
        let seated = Arc::clone(&seated);
        Arc::new(move || Some(seated.lock().unwrap().clone()))
    });
    assert!(mover.begin(&partition));
    let ran = mover.run(&partition, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "moved back: {ran:?}");
    sweep_as(&a, &record, &seated);
    let (group, _, _, state) = range_row(&a.urls[0], &partition);
    assert_eq!((group, state.as_str()), (0, "open"));
    for store in &stores {
        store.read_owners().unwrap();
    }
    written(&*stores[0], &partition, "home").expect("moved back, and written");
    assert_eq!(head_of(&a.urls[0], &partition), closed + 1);
}

/// The mover's sweep under the seat `seated` holds, taking none again.
fn sweep_as(a: &Across, record: &Scratch, seated: &Arc<std::sync::Mutex<assignment::Mover>>) {
    let seated = Arc::clone(seated);
    a.mover()
        .through_record(
            opener(record),
            Arc::new(move || Some(seated.lock().unwrap().clone())),
        )
        .finish_or_undo();
}
