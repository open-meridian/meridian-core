//! M2 4.1 step 2 and 4.6 beside 4.2 step 5 in the lake: the mover's sweep,
//! in group 0's process, opens the range it owes another group at the token
//! the record answers for it, which from that group's next take is the
//! take's own, before that group's member has raised it. The raise goes by
//! the group's own row, never by a range's.

use super::closes::{head_of, moved_across_then, session, sweep, take_items_of};
use super::*;
use meridian_changes::timeline::Timeline;

/// Group 1's own row in `url`, and how many takeover rows `member` has at
/// its token.
fn raised_by(url: &str, member: &str) -> ((i32, i64), i64) {
    let mut client = session(url);
    let row = client
        .query_one(
            "SELECT generation, epoch FROM lake_writer_group WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    let (generation, epoch): (i32, i64) = (row.get(0), row.get(1));
    let own = client
        .query_one(
            "SELECT count(*) FROM lake_writer_took_over
              WHERE generation = $1 AND epoch = $2 AND member = $3",
            &[&generation, &epoch, &member],
        )
        .unwrap()
        .get(0);
    ((generation, epoch), own)
}

fn stored(by: &meridian_changes::TookOver) -> (i32, i64) {
    let token = by.token.expect("a token");
    (token.generation as i32, token.epoch as i64)
}

/// The range `partition` written once by group 1's `store`.
fn written(store: &PostgresStore, partition: &str, key: &str) -> Result<(), String> {
    store
        .record(partition, vec![trade(partition, key, "BTC-USD", 31)], 4_000)
        .map(|_| ())
        .map_err(|failed| failed.to_string())
}

/// Group 1's member of database 1, its take raised, a range of its own
/// written, and one moved into its group since, not opened.
fn serving(
    tag: &str,
    component: &'static str,
) -> (Across, Scratch, String, Arc<PostgresStore>, String) {
    let (a, record, partition, _) = moved_across_then(tag, |_, _, _| {});
    let store = Arc::new(
        PostgresStore::connect(&a.urls[1], 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_databases(2)
            .in_database(1)
            .retaking_as(component),
    );
    let by = take_items_of(&record, 1, "lake-1");
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    store.places_through_record(opener(&record), Arc::new(move || Some(seated.clone())));
    store.take_over(&by).expect("raised at its start");
    let own = (0..)
        .map(|n| unique(&format!("coinbase-1:own{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 1)
        .unwrap();
    written(&store, &own, "first").expect("written");
    (a, record, partition, store, own)
}

/// Group 1's member takes its seat, and the mover sweeps before the member
/// raises. Before, the raise read the range the sweep had opened as another
/// writer's raise at its own token, and was refused.
#[test]
fn a_sweep_between_a_take_and_its_raise_leaves_the_raise_sound() {
    let (a, record, partition, closed) = moved_across_then("lake_raise_start", |_, _, _| {});
    let by = take_items_of(&record, 1, "lake-1");
    sweep(&a, &record);
    let (_, epoch, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(((generation, epoch), &*state), (stored(&by), "open"));
    let one = &a.ones[1];
    one.places_through_record(opener(&record), Arc::new(|| None));
    one.take_over(&by).expect("its own take raised");
    assert_eq!(
        raised_by(&a.urls[1], "lake-1"),
        (stored(&by), 1),
        "the group's row at the take, and its takeover said"
    );
    assert_eq!(range_row(&a.urls[1], &partition).1, epoch, "as it stood");
    one.take_over(&by).expect("raised already");
    assert_eq!(raised_by(&a.urls[1], "lake-1").1, 1, "said once");
    written(one, &partition, "after").expect("written");
    assert_eq!(head_of(&a.urls[1], &partition), closed + 1);
}

/// The same on a serving member's look, which takes the seat again and is
/// not started again: before, refused at that look and every one after.
#[test]
fn a_sweep_between_a_looks_take_and_its_raise_leaves_the_raise_sound() {
    let component = "lake-raise-test-look";
    let (a, record, partition, store, own) = serving("lake_raise_look", component);
    let a = Arc::new(a);
    meridian_changes::seat::retake_through(component, {
        let (a, record) = (Arc::downgrade(&a), Arc::new(record));
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = take_items_of(&record, 1, "lake-1");
            sweep(&a.upgrade().expect("the databases"), &record);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    store.known_by("another/00000001");
    let looked = store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    for range in [&partition, &own] {
        written(&store, range, "after").expect("written");
    }
}

/// One token minted twice (review-b1-pr2 A-F1, B-3): the group's own row at
/// it under another member's takeover is that member's, whatever a range's
/// row holds.
#[test]
fn a_token_another_member_raised_is_refused_with_a_range_open_at_it() {
    let (a, record, partition, _) = moved_across_then("lake_raise_twice", |_, _, _| {});
    let by = take_items_of(&record, 1, "lake-1");
    let one = &a.ones[1];
    one.places_through_record(opener(&record), Arc::new(|| None));
    one.take_over(&by).expect("raised");
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    let refused = one
        .take_over(&meridian_changes::TookOver {
            member: "lake-1-other".into(),
            ..by.clone()
        })
        .expect_err("another member's token")
        .to_string();
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
    assert_eq!(raised_by(&a.urls[1], "lake-1-other"), (stored(&by), 0));
}

/// A range opened at a token before any raise there; another member raises
/// at that token first, and it is that one's from then on.
#[test]
fn the_first_raise_at_a_token_wins_over_an_open_at_it() {
    let (a, record, partition, _) = moved_across_then("lake_raise_first", |_, _, _| {});
    let by = take_items_of(&record, 1, "lake-1");
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    let one = &a.ones[1];
    one.places_through_record(opener(&record), Arc::new(|| None));
    one.take_over(&meridian_changes::TookOver {
        member: "lake-1-other".into(),
        ..by.clone()
    })
    .expect("the first raise at it");
    let refused = one
        .take_over(&by)
        .expect_err("raised by another")
        .to_string();
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
    assert_eq!(raised_by(&a.urls[1], "lake-1"), (stored(&by), 0));
}

/// M2 4.6: a writer whose raise was lost commits nothing there from before
/// its seat is asked for again. Before, until the answer was held, a commit
/// passed under the take before with the identity it was made good on.
#[test]
fn a_range_is_not_written_between_the_seat_asked_for_again_and_its_raise() {
    let component = "lake-raise-test-between";
    let (a, record, _, store, own) = serving("lake_raise_between", component);
    let lowered = session(&a.urls[1])
        .execute(
            "UPDATE lake_writer_group SET epoch = epoch - 1 WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    assert_eq!(lowered, 1);
    let said = Arc::new(std::sync::Mutex::new(None));
    meridian_changes::seat::retake_through(component, {
        let (store, said, own) = (Arc::downgrade(&store), Arc::clone(&said), own.clone());
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = take_items_of(&record, 1, "lake-1");
            let store = store.upgrade().expect("the store");
            *said.lock().unwrap() = Some(written(&store, &own, "between"));
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    let looked = store.follow_timeline();
    let between = said.lock().unwrap().take().expect("asked again");
    let refused = between.expect_err("committed under the take before the re-take");
    assert!(
        refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
        "{refused}"
    );
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    written(&store, &own, "after").expect("written after");
}

/// M2 4.6: a re-take is a take, held by the seat's other databases as one.
/// This member takes its seat again for database 0 alone, on a new
/// timeline: in database 1, with nothing amiss there, neither a range it
/// held nor one opened there since at the new token is written before that
/// take is raised there too. Before, database 1 kept the take before it:
/// the first was committed under it, the second refused as fenced.
#[test]
fn a_seat_taken_again_for_one_database_is_raised_in_the_other_before_a_commit_there() {
    let component = "lake-raise-test-beside";
    let (a, record, partition, store, own) = serving("lake_raise_beside", component);
    let record = Arc::new(record);
    let other = Arc::new(
        PostgresStore::connect(&a.urls[0], 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_databases(2)
            .retaking_as(component),
    );
    other.places_through_record(opener(&record), Arc::new(|| None));
    let stores = [Arc::clone(&other), Arc::clone(&store)];
    for linked in &stores {
        linked.link_databases(&stores);
    }
    let ((generation, first), _) = raised_by(&a.urls[1], "lake-1");
    other
        .take_over(&meridian_changes::TookOver {
            token: Some(meridian_changes::captured::stored(generation, first)),
            member: "lake-1".into(),
            ..meridian_changes::TookOver::unnamed("a test's start")
        })
        .expect("raised at its start");
    meridian_changes::seat::retake_through(component, {
        let record = Arc::clone(&record);
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = take_items_of(&record, 1, "lake-1");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    other.known_by("another/00000001");
    let looked = other.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    let again = other.epoch();
    assert!(again > first as u64);
    sweep(&a, &record);
    let mut client = session(&a.urls[1]);
    let identity = meridian_changes::timeline::database_identity(&mut client).unwrap();
    for range in [&own, &partition] {
        // Its connections not looked at first: the commit's own compare.
        store.timeline_watch().settled(&identity);
        let refused = written(&store, range, "between")
            .expect_err("committed before the take was raised here");
        assert!(
            refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
            "{refused}"
        );
    }
    for range in [&own, &partition] {
        written(&store, range, "after").expect("raised, and written");
    }
    let (row, raised) = raised_by(&a.urls[1], meridian_changes::member());
    assert_eq!(
        (row.1 as u64, raised),
        (again, 1),
        "the same take, raised once"
    );
}
