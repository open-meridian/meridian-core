//! M2 4.1 step 2; 4.2 step 2 and Crashes: a take of the seat of a writer
//! group while the record moves a partition out of it. The take raises that
//! head with the others, and a source is let go, or switched from, only at
//! the token the record holds: a take not raised there yet ends the move.

use super::super::super::moved_in::take_of;
use super::super::super::seats::act_once;
use super::as_read::{once_at, stopped};
use super::*;
use std::sync::Mutex;
use std::time::Duration;

/// Moved from database 0 and open in database 1, written there by its
/// group's writer, whose store is answered.
pub(super) fn opened_and_written(tag: &str) -> (MovedAcross, Arc<PostgresStore>) {
    let moved = moved_across(tag, 2);
    let by = take_of(&moved.record, 1, "bor-1-first");
    let urls: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let (store, opened) = super::super::super::moved_in::open_asked_once_raised(
        &urls,
        &moved.record,
        &moved.partition,
        &by,
    );
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    act_once(store.as_ref(), &moved.account).expect("written once open");
    (moved, store)
}

pub(super) fn mover_back(moved: &MovedAcross) -> Mover {
    mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    )
}

/// One more act by `store`: where the partition's head is after it.
fn written_again(moved: &MovedAcross, store: &PostgresStore) -> u64 {
    act_once(store, &moved.account).expect("written");
    store.tip(&moved.partition).unwrap().expect("a head").head
}

/// A take of its group's seat raises a head whose partition the record is
/// moving out: the writer before it is fenced at once, and the one that took
/// the seat serves the partition while it moves.
#[test]
fn a_take_raises_a_head_whose_partition_the_record_moves() {
    let (moved, before) = opened_and_written("bor_take_raises");
    super::back_open::in_record(
        &moved,
        "state = 'moving', target_group = 0, target_database = 0",
    );
    let by = take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    let head = || store.tip(&moved.partition).unwrap().expect("a head").head;
    let was = head();
    let late = act_once(before.as_ref(), &moved.account);
    assert_eq!(head(), was, "the writer before it wrote: {late:?}");
    late.expect_err("fenced");
    store.serves(&moved.partition).expect("served");
    assert!(written_again(&moved, &store) > was);
}

/// A take answered before a move's intent and raised only once a failover
/// of the source's database has lost the let-go: what its writer writes then
/// is never past the close the partition is switched at.
#[test]
fn a_raise_after_a_lost_let_go_writes_nothing_past_a_switchs_close() {
    let (moved, _) = opened_and_written("bor_take_late");
    let by = take_of(&moved.record, 1, "bor-1-again");
    let mover = mover_back(&moved);
    let was = head(&moved.urls[1], &moved.partition);
    let (url, of) = (moved.urls[1].to_string(), moved.partition.clone());
    let (late, account) = (moved.targets_store(), moved.account.clone());
    let raised = by.clone();
    once_at("book.switch.committed", &moved.partition, move |_| {
        losing(&url)
            .execute(
                "UPDATE book_partition_head SET state = 'open', writer_group = 1, copy_whole = true
                  WHERE partition = $1",
                &[&of],
            )
            .unwrap();
        late.take_over(&raised).expect("raised on the new timeline");
        act_once(late.as_ref(), &account).expect("written there");
    });
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    meridian_changes::moves::points::disarm("book.switch.committed", &moved.partition);
    let row = now(&moved.record, &moved.partition);
    let source = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert_eq!(
        (row.database, row.moving_to),
        (Some(1), None),
        "switched at {:?}, its source at {}: {ran:?}",
        row.closed_sequence,
        source.head
    );
    assert_eq!(
        head(&moved.urls[1], &moved.partition),
        was,
        "left as it was"
    );
    // Raised, the same move carries what is written since.
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    let written = written_again(&moved, &store);
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(
        (row.database, row.closed_sequence),
        (Some(0), Some(written))
    );
}

/// A move left with its source let go, its group's seat taken since and not
/// raised there: the sweep does not switch it on that head, and does once
/// the raise has stamped it.
#[test]
fn a_move_is_switched_from_a_let_go_source_only_at_the_records_token() {
    let (moved, _) = opened_and_written("bor_take_sweep");
    stopped(&mover_back(&moved), &moved.record, &moved.partition, 0);
    let by = take_of(&moved.record, 1, "bor-1-again");
    let row = now(&moved.record, &moved.partition);
    let source = head(&moved.urls[1], &moved.partition);
    assert!(row.moving_to.is_some() && source.3 == "let-go", "{row:?}");
    assert!(source.1 < row.token.epoch as i64, "{source:?}: {row:?}");
    moved.sweep("bor-0-next");
    let after = now(&moved.record, &moved.partition);
    assert_eq!(after, row, "switched below the record's token");
    moved.targets_store().take_over(&by).expect("raised");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "let-go");
    moved.sweep("bor-0-later");
    let after = now(&moved.record, &moved.partition);
    assert_eq!((after.writer_group, after.moving_to), (0, None));
}

/// A sweep says how many moves it left standing: one whose source is let go,
/// its group's seat taken in the record and the raise held back. With the
/// raise released, the next finishes it and leaves none. A mover whose seat
/// another has taken counts none: they are that one's.
#[test]
fn a_sweep_says_how_many_moves_it_left_standing() {
    let (moved, _) = opened_and_written("bor_take_standing");
    stopped(&mover_back(&moved), &moved.record, &moved.partition, 0);
    let by = take_of(&moved.record, 1, "bor-1-again");
    let row = now(&moved.record, &moved.partition);
    let source = head(&moved.urls[1], &moved.partition);
    assert!(row.moving_to.is_some() && source.3 == "let-go", "{row:?}");
    let bus = Bus::single(
        "bor-take-standing",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    let swept_by = |holder: &str| {
        let mover = mover_over(
            moved.stores.clone(),
            moved.stores[0].groups(),
            &moved.record,
            taken_by(&moved.record, holder),
        );
        let (bus, store) = (&bus, Arc::clone(&moved.stores[0]));
        move || meridian_bor::partition_moves::look(bus, store.as_ref(), &mover)
    };
    let deposed = swept_by("bor-0-next");
    let swept = deposed();
    assert!(swept.ended.is_empty(), "{swept:?}");
    assert_eq!(swept.standing, Some(1));
    assert_eq!(now(&moved.record, &moved.partition), row, "left moving");
    let mover = swept_by("bor-0-later");
    assert_eq!(deposed().standing, Some(0), "another's to finish");
    assert_eq!(now(&moved.record, &moved.partition), row, "left moving");
    moved.targets_store().take_over(&by).expect("raised");
    let swept = mover();
    assert!(
        matches!(&swept.ended[..], [Ended::Moved(_), ..]),
        "{swept:?}"
    );
    assert_eq!(swept.standing, Some(0), "{swept:?}");
    assert_eq!(now(&moved.record, &moved.partition).moving_to, None);
}

/// The same within one database, where the mover's own group is the source.
#[test]
fn a_move_within_one_database_is_switched_only_at_the_records_token() {
    let (url, stores, record) = seated_book("bor_take_one_database");
    let partition = group_zeros(&record, 0);
    let mover = |holder: &str| {
        let by = take_of(&record, 0, holder);
        let seat = assignment::Mover {
            holder: holder.into(),
            seat: by.token.unwrap(),
        };
        let stores = vec![Arc::clone(&stores[0])];
        let groups = Groups::new(0, 2).unwrap();
        (mover_unraised(stores, groups, &record, seat), by)
    };
    let (first, by) = mover("bor-0-first");
    stores[0].take_over(&by).expect("raised");
    stopped_at(&first, "book.switch.let-go", &partition);
    let (next, by) = mover("bor-0-next");
    let row = now(&record, &partition);
    assert!(row.moving_to.is_some(), "{row:?}");
    next.finish_or_undo();
    assert_eq!(now(&record, &partition), row, "switched below its token");
    assert_eq!(head(&url, &partition).3, "let-go");
    stores[0].take_over(&by).expect("raised");
    next.finish_or_undo();
    let after = now(&record, &partition);
    assert_eq!((after.writer_group, after.moving_to), (1, None));
}

/// A take of the source's seat while its partition is copied out: the move
/// ends undone in the same run, before the target is written further, and
/// the writer that took the seat serves the partition.
#[test]
fn a_take_during_the_copy_undoes_the_move_in_the_same_run() {
    let (moved, _) = opened_and_written("bor_take_copy");
    let mover = mover_back(&moved);
    let (record, store) = (moved.record.to_string(), Arc::new(Mutex::new(None)));
    let taken = Arc::clone(&store);
    let urls: Vec<String> = moved.urls.iter().map(|url| url.to_string()).collect();
    once_at("book.copy.accounts", &moved.partition, move |_| {
        let by = take_of(&record, 1, "bor-1-again");
        let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
        let next = super::super::super::moved_in::members_stores(&urls, &record, 1).swap_remove(1);
        next.take_over(&by).expect("raised");
        *taken.lock().unwrap() = Some(next);
    });
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    meridian_changes::moves::points::disarm("book.copy.accounts", &moved.partition);
    let row = now(&moved.record, &moved.partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None),
        "not undone in its run: {ran:?}"
    );
    let words = format!("{ran:?}");
    assert!(words.contains("changed since it was read"), "{words}");
    let store = store.lock().unwrap().take().expect("taken");
    store.serves(&moved.partition).expect("served");
    written_again(&moved, &store);
}

/// The same while the move waits at its gate: it ends there and then, and
/// not at the end of its wait.
#[test]
fn a_take_while_a_move_waits_at_its_gate_undoes_it() {
    let (moved, _) = opened_and_written("bor_take_gate");
    let lag = std::env::temp_dir().join(unique("bor-take-gate"));
    std::fs::write(&lag, "3600000").unwrap();
    let seat = mover_of(&moved.record);
    take_raised(&moved.stores, &moved.record, &seat);
    let mover = Mover::new(
        moved.stores.clone(),
        moved.stores[0].groups(),
        Settings {
            switch: Duration::from_secs(20),
            lag_file: Some(lag.clone()),
            ..Default::default()
        },
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(opener(&moved.record), fixed(seat));
    let record = moved.record.to_string();
    let taking = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(700));
        take_of(&record, 1, "bor-1-again");
    });
    let began = std::time::Instant::now();
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    taking.join().unwrap();
    std::fs::remove_file(&lag).unwrap();
    assert!(began.elapsed() < Duration::from_secs(10), "{ran:?}");
    let row = now(&moved.record, &moved.partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None), "{ran:?}");
}

/// A move left with its source let go is undone though a take of its group's
/// seat is not raised there yet: an undo waits for no raise.
#[test]
fn a_move_is_undone_with_a_take_of_its_source_not_raised() {
    let (moved, _) = opened_and_written("bor_take_undone");
    stopped(&mover_back(&moved), &moved.record, &moved.partition, 0);
    moved.set(0, "copy_whole = false");
    let by = take_of(&moved.record, 1, "bor-1-again");
    moved.sweep("bor-0-next");
    let row = now(&moved.record, &moved.partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None), "held by it");
    let source = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(!source.let_go && source.whole, "{source:?}");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    written_again(&moved, &store);
}

/// Before its group's first take is raised, a store's heads are below the
/// tokens the record was seeded with: a move is refused, to be asked again,
/// and changes nothing; and it runs once the take is raised.
#[test]
fn a_move_before_its_groups_first_take_is_raised_is_refused_to_be_asked_again() {
    let moved = written_in_the_first("bor_take_first", 2);
    let seat = mover_of(&moved.record);
    let (stores, groups) = (moved.stores.clone(), moved.stores[0].groups());
    let mover = mover_unraised(stores, groups, &moved.record, seat.clone());
    let was = head(&moved.urls[0], &moved.partition);
    let row = now(&moved.record, &moved.partition);
    let refused = mover.run(&moved.partition, 1, &Asked::default());
    let Err(meridian_bor::store::StoreError::Unavailable(words)) = &refused else {
        panic!("{refused:?}");
    };
    assert!(
        words.contains("is not raised there yet; ask again"),
        "{words}"
    );
    assert_eq!(head(&moved.urls[0], &moved.partition), was);
    assert_eq!(now(&moved.record, &moved.partition), row, "undone");
    take_raised(&moved.stores, &moved.record, &seat);
    let ran = mover.run(&moved.partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
}

/// A copy let go at its close for a group that is live is its writer's to
/// raise: a move of it by hand stamps nothing and is not made.
#[test]
fn a_live_groups_let_go_head_is_not_stamped_by_a_move() {
    let moved = moved_across("bor_take_live", 2);
    take_of(&moved.record, 1, "bor-1-again");
    let was = head(&moved.urls[1], &moved.partition);
    let ran = mover_back(&moved).run(&moved.partition, 0, &Asked::default());
    ran.expect_err("its open is owed to its writer");
    assert_eq!(head(&moved.urls[1], &moved.partition), was);
}

/// A take of the source's seat between its let-go and the switch: the move
/// is undone in the same run, its source open again for the group that took
/// it, and not left let go to the next sweep.
#[test]
fn a_take_between_the_let_go_and_the_switch_undoes_the_move_in_the_same_run() {
    let (moved, _) = opened_and_written("bor_take_between");
    let mover = mover_back(&moved);
    let record = moved.record.to_string();
    let took = Arc::new(Mutex::new(None));
    let taken = Arc::clone(&took);
    once_at("book.switch.committed", &moved.partition, move |_| {
        *taken.lock().unwrap() = Some(take_of(&record, 1, "bor-1-again"));
    });
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    meridian_changes::moves::points::disarm("book.switch.committed", &moved.partition);
    let row = now(&moved.record, &moved.partition);
    let place = (row.writer_group, row.database, row.moving_to);
    assert_eq!(place, (1, Some(1), None), "{ran:?}");
    ran.expect_err("not switched");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open");
    let by = took.lock().unwrap().take().expect("taken");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    written_again(&moved, &store);
}

/// A record and another database both slow to answer, waited for under one
/// lock, each within its own time: together they pass what the session may
/// stand idle, and its server does not end it.
#[test]
fn an_undos_waits_under_one_lock_are_each_in_time() {
    let (moved, _) = opened_and_written("bor_take_waits");
    // Let go past its last move's close, the record open: an undo's.
    moved.set(1, "state = 'let-go'");
    let seat = mover_of(&moved.record);
    let (open, slow) = (
        opener(&moved.record),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    let late = Arc::clone(&slow);
    let mover = Mover::new(
        moved.stores.clone(),
        moved.stores[0].groups(),
        Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(
        Arc::new(move || {
            if late.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(500));
            }
            open()
        }),
        fixed(seat),
    );
    let url = Scratch::clone(&moved.urls[0]);
    once_at("book.look.reopen", &moved.partition, move |_| {
        slow.store(true, std::sync::atomic::Ordering::SeqCst);
        let (release, _) = silenced(&url);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1100));
            drop(release);
        });
    });
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    meridian_changes::moves::points::disarm("book.look.reopen", &moved.partition);
    // Under load the second may be given up on in time too, and named.
    let named = |refused: String| refused.contains("did not answer");
    assert!(
        ran.as_ref()
            .map_or_else(|refused| named(refused.to_string()), |_| true),
        "{ran:?}"
    );
}
