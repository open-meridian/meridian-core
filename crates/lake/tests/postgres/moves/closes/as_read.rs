//! M2 4.2, 3.3: an act on a range's row made on the ownership record's word
//! asks the record again under that row's lock, and is not made where the
//! range's row there or the actor's seat changed since; what the member
//! holds in memory follows the act's outcome.

use super::deposed::once_at;
use super::*;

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
