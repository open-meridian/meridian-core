//! M2 4.2 step 5: a partition is held on its head as it is under its lock,
//! never on a head read before another mover, or its writer, opened it.

use super::*;
use meridian_changes::moves::points;

/// `partition`'s head in `url` as its open at the record's close leaves it.
fn opened_by_another(url: &str, record: &Scratch, partition: &str, group: i32) {
    let row = now(record, partition);
    losing(url)
        .execute(
            "UPDATE book_partition_head
                SET state = 'open', sequence = $2, copy_whole = true, writer_group = $3,
                    generation = $4, epoch = $5
              WHERE partition = $1",
            &[
                &partition,
                &(row.closed_sequence.expect("a close") as i64),
                &group,
                &(row.token.generation as i32),
                &(row.token.epoch as i64),
            ],
        )
        .unwrap();
}

/// At `point` for `partition`, once: opened in `url` by another.
fn opened_at(point: &'static str, moved: &MovedAcross) {
    let (url, record, of) = (
        moved.urls[1].to_string(),
        moved.record.clone(),
        moved.partition.clone(),
    );
    points::arm(
        point,
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            opened_by_another(&url, &record, &of, 1);
            Ok(())
        }),
    );
}

/// The writer's open finds the copy short, and the partition is opened
/// before it says so.
#[test]
fn a_partition_opened_since_its_writer_found_it_short_is_not_held() {
    let moved = moved_across("bor_holds_open", 2);
    moved.accounts_lost();
    opened_at("book.hold.found", &moved);
    let (store, opened) = moved.open_asked();
    points::disarm("book.hold.found", &moved.partition);
    assert!(opened.is_err(), "{opened:?}");
    let served = store.serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// A raise passes a head short of its close by, and it is opened before
/// the raise holds it.
#[test]
fn a_partition_opened_since_a_raise_passed_it_by_is_not_held() {
    let moved = moved_across("bor_holds_raise", 2);
    moved.accounts_lost();
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let store = moved.targets_store();
    opened_at("book.hold.found", &moved);
    store.take_over(&by).expect("raised");
    points::disarm("book.hold.found", &moved.partition);
    let served = store.serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// The sweep finds no database to copy a partition from, and it is made
/// whole and opened before the sweep holds it.
#[test]
fn a_partition_made_whole_since_the_sweep_looked_is_not_held() {
    let moved = moved_across("bor_holds_sweep", 2);
    moved.accounts_lost();
    tail_lost(&moved.urls[0], &moved.partition);
    opened_at("book.again.asked", &moved);
    moved.sweep("bor-0-next");
    points::disarm("book.again.asked", &moved.partition);
    let served = moved.stores[1].serves(&moved.partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// A mover deposed as it finishes a move holds both sides, and the next one
/// finishes it: the first is refused, and its hold of the open side ends.
#[test]
fn a_move_another_mover_finished_first_leaves_no_hold() {
    finished_first_at("book.finish.held", "bor_holds_moving");
}

/// The same, deposed just before it fences the other side. Before, that
/// refusal was read as the other database's silence, and the open partition
/// stayed held for a fence nobody would make.
#[test]
fn a_move_another_mover_finished_before_its_fence_leaves_no_hold() {
    finished_first_at("book.look.fence", "bor_holds_fence");
}

fn finished_first_at(point: &'static str, tag: &str) {
    let moved = moved_across(tag, 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    super::as_read::stopped(&mover, &moved.record, &moved.partition, 0);
    let first = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        taken_by(&moved.record, "bor-0-first"),
    );
    let urls: Vec<String> = moved.urls.iter().map(|url| url.to_string()).collect();
    let (record, of) = (moved.record.clone(), moved.partition.clone());
    points::arm(
        point,
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            // As another process's mover: its own stores.
            let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
            let stores = super::super::super::moved_in::members_stores(&urls, &record, 0);
            mover_over(
                stores.clone(),
                stores[0].groups(),
                &record,
                taken_by(&record, "bor-0-later"),
            )
            .finish_or_undo();
            assert!(now(&record, &of).moving_to.is_none(), "finished or undone");
            Ok(())
        }),
    );
    first.finish_or_undo();
    points::disarm(point, &moved.partition);
    let here = now(&moved.record, &moved.partition).database.unwrap() as usize;
    let tip = moved.stores[here].tip(&moved.partition).unwrap().unwrap();
    assert!(!tip.let_go, "{tip:?}");
    let served = moved.stores[here].serves(&moved.partition);
    assert!(served.is_ok(), "open, and held: {served:?}");
}

/// A partition the take gives a close and whose head here is gone: held and
/// named by the raise itself, not left to its first act.
#[test]
fn a_raise_holds_a_partition_whose_head_is_gone() {
    let moved = moved_across("bor_holds_gone", 2);
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    losing(&moved.urls[1])
        .execute(
            "DELETE FROM book_partition_head WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    let words = store
        .serves(&moved.partition)
        .expect_err("held unserved and named");
    assert!(
        words.contains(&format!("closed at sequence {}", moved.closed)),
        "{words}"
    );
}

/// A raise holds by the close its take was told, which the record has
/// replaced since: the partition was moved back out, and this database then
/// lost its end. The hold stands while the partition is another's, and its
/// next open here ends it.
#[test]
fn a_hold_by_a_close_since_replaced_ends_at_the_next_open_here() {
    let moved = super::lower::open_across("bor_holds_replaced");
    let was = head(&moved.urls[1], &moved.partition).1;
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let first = moved.targets_store();
    first
        .take_over(&by)
        .expect("raised, then lost with the rest");
    let ran = moved.moved_back();
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET state = 'open', epoch = $2 WHERE partition = $1",
            &[&moved.partition, &was],
        )
        .unwrap();
    super::lower::end_lost(&moved.urls[1], &moved.partition);
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    store
        .serves(&moved.partition)
        .expect_err("held by the close it was told");
    let row = now(&moved.record, &moved.partition);
    assert_eq!((row.writer_group, row.database), (0, Some(0)), "replaced");
    let again = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    )
    .run(&moved.partition, 1, &Asked::default());
    assert!(matches!(again, Ok(Ended::Moved(_))), "{again:?}");
    let opened = store.open_from_record(&moved.partition);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let served = store.serves(&moved.partition);
    assert!(served.is_ok(), "opened again, and held: {served:?}");
    super::super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
}

/// Group 0's member with its seat taken and raised in both databases of
/// `moved`: its stores, and the book's mover, over them.
fn group_0s_member(moved: &MovedAcross) -> (Vec<Arc<PostgresStore>>, Mover) {
    let urls: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let by = super::super::super::moved_in::take_of(&moved.record, 0, "bor-0-next");
    let stores = super::super::super::moved_in::members_stores(&urls, &moved.record, 0);
    for store in &stores {
        store.take_over(&by).expect("raised");
    }
    let seat = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    let mover = mover_over(stores.clone(), stores[0].groups(), &moved.record, seat);
    (stores, mover)
}

/// A partition of the mover's own group copied again, its open refused: it
/// is held on both sides, until the next sweep opens it, or this one finds
/// it open, committed after all or by another. Before, a head found open
/// was owed nothing, and the hold stayed: the member refused the partition
/// until it took its seat again.
#[test]
fn a_copy_made_again_whose_open_was_refused_is_served_by_the_next_sweep() {
    for committed in [false, true] {
        let moved = super::lower::open_across(&format!("bor_holds_again_{committed}"));
        // Its source's accounts stay: the failover came before their let-go.
        let accounts = "book.look.forget";
        points::arm(
            accounts,
            &moved.partition,
            Arc::new(|_: &str| Err("not yet".into())),
        );
        let ran = moved.moved_back();
        points::disarm(accounts, &moved.partition);
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
        super::lower::end_lost(&moved.urls[0], &moved.partition);
        let (stores, mover) = group_0s_member(&moved);
        let refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (url, record, of) = (
            moved.urls[0].to_string(),
            moved.record.clone(),
            moved.partition.clone(),
        );
        let met = Arc::clone(&refused);
        points::arm(
            "book.open.asked",
            &moved.partition,
            Arc::new(move |_: &str| -> Result<(), String> {
                met.store(true, std::sync::atomic::Ordering::SeqCst);
                if committed {
                    opened_by_another(&url, &record, &of, 0);
                }
                Err("the database's answer was lost".into())
            }),
        );
        let said = super::looks::said_by(|| format!("{:?}", mover.finish_or_undo()));
        points::disarm("book.open.asked", &moved.partition);
        assert!(refused.load(std::sync::atomic::Ordering::SeqCst), "{said}");
        assert_eq!(
            stores[0].serves(&moved.partition).is_ok(),
            committed,
            "held while its open is owed, and no longer"
        );
        mover.finish_or_undo();
        let served = stores[0].serves(&moved.partition);
        assert!(served.is_ok(), "committed: {committed}: {served:?}");
        assert_eq!(head(&moved.urls[0], &moved.partition).3, "open");
        super::super::super::seats::act_once(stores[0].as_ref(), &moved.account).expect("written");
    }
}

/// A copy made again whose mover stopped before its source, back open, was
/// let go. Before, held in both for good.
#[test]
fn a_copy_made_again_beside_a_source_still_open_is_finished_by_the_next_sweep() {
    let moved = moved_across("bor_fault_2", 2);
    moved.accounts_lost();
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_partition_head SET writer_group = 0, state = 'open', generation = 1
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    points::arm(
        "book.look.let-go",
        &moved.partition,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    moved.sweep("bor-0-stopped");
    points::disarm("book.look.let-go", &moved.partition);
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.moving_to, None, "the record's row is open");
    assert!(moved.accounts(1).contains(&moved.account), "the copy whole");
    let said = super::looks::said_by(|| {
        moved.sweep("bor-0-next");
        String::new()
    });
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go", "{said}");
}
