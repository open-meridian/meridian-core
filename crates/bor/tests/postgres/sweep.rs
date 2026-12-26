//! Rows PR 1b: a mover whose seat another took, still letting go what it
//! read the record for before (M2 4.2, Abort; DL 2026-12-22, "rows PR 1b
//! session 3's traces", its "not sure": a deposed mover's sweep racing a
//! new mover's finished move to the same target). Its delete, landing after
//! the new mover's copy, takes the only projections there are.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Mutex};

use super::copies::aborted_with_its_copies_left;
use super::moved_in::left::{held_whole, moved_and_never_let_go};
use super::moved_in::swept;
use super::moves::{
    group_zeros, mover_of, mover_over, now, placed_in, seated_databases, stopped_at, taken_by,
};
use super::placing::moved_by_request;
use super::*;
use meridian_bor::partition_moves::{opens_handed_on, Asked, Ended, Mover};
use meridian_changes::moves::points;

/// The next holder of the mover's seat, its mover over the same databases.
fn next_mover(h: &TwoDatabases) -> Mover {
    let stores: Vec<Arc<PostgresStore>> = (0..h.urls.len() as u32)
        .map(|d| h.zero.1.database(d).clone())
        .collect();
    let groups = stores[0].groups();
    let seat = taken_by(&h.record, "bor-0-next");
    mover_over(stores, groups, &h.record, seat).handing_opens(opens_handed_on(h.zero.0.clone()))
}

/// An account of a partition group 0 writes, written once, and what
/// database 0 holds of it.
async fn written(h: &TwoDatabases, tag: &str) -> (String, String, (Option<String>, Vec<String>)) {
    let partition = partition_of(0, 3);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let held = blocking(|| held_whole(h, 0, &account));
    assert_eq!(held.0.as_deref(), Some(partition.as_str()));
    (partition, account, held)
}

/// `account` whole in database `d`, where the record names its partition.
fn whole_where_the_record_names_it(
    h: &TwoDatabases,
    partition: &str,
    account: &str,
    d: usize,
    held: &(Option<String>, Vec<String>),
) {
    let row = now(&h.record, partition);
    assert_eq!((row.database, row.moving_to), (Some(d as u32), None));
    assert_eq!(
        &held_whole(h, d, account),
        held,
        "the account's rows where the record names its partition, database {d}"
    );
}

/// A let-go decided on a row the record no longer holds: refused by name.
fn refused_as_changed(gone: meridian_bor::store::Result<usize>) {
    let refused = gone.expect_err("let go on what the record no longer says");
    let words = refused.to_string();
    assert!(words.contains("changed since it was read"), "{words}");
}

/// The first window: the sweep, letting go what an aborted move copied into
/// database 1, read the row open in database 0; the next mover then moved
/// the partition to database 1, opened there; and the sweep's delete lands
/// there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_movers_sweep_leaves_what_a_new_movers_finished_move_placed() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let (partition, account, held) = written(&h, "ACC-SWEEP-OPENED").await;
    blocking(|| aborted_with_its_copies_left(&h.mover, &partition));
    let ran = Arc::new(AtomicBool::new(false));
    let (inner, then) = (Arc::downgrade(&h), ran.clone());
    points::arm(
        "book.forget.listed",
        &partition,
        Arc::new(move |partition: &str| {
            if !then.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                let moved = next_mover(&h).run(partition, 1, &Asked::default());
                assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
            }
            Ok(())
        }),
    );
    refused_as_changed(blocking(|| h.mover.let_go_copies(&partition)));
    points::disarm("book.forget.listed", &partition);
    assert!(ran.load(Ordering::SeqCst), "moved within the sweep");
    blocking(|| whole_where_the_record_names_it(&h, &partition, &account, 1, &held));
    blocking(move || drop(h));
}

/// The second window: the sweep's delete lands once the next mover's copy
/// has committed in database 1, and before its switch. The target's head is
/// let go all the while: by the aborted move, and by this one's copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_movers_sweep_leaves_what_a_new_mover_copied_and_has_not_switched() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let (partition, account, held) = written(&h, "ACC-SWEEP-COPIED").await;
    blocking(|| aborted_with_its_copies_left(&h.mover, &partition));
    let (read, has_read) = mpsc::channel::<()>();
    let (go, may_go) = mpsc::channel::<()>();
    let (done, is_done) = mpsc::channel::<()>();
    let waits = Mutex::new((read, may_go));
    points::arm(
        "book.forget.listed",
        &partition,
        Arc::new(move |_: &str| {
            let waits = waits.lock().unwrap();
            // Its first pass alone: nobody waits on a second.
            if waits.0.send(()).is_ok() {
                let _ = waits.1.recv_timeout(std::time::Duration::from_secs(20));
            }
            Ok(())
        }),
    );
    let sweep = {
        let (h, partition) = (h.clone(), partition.clone());
        std::thread::spawn(move || {
            refused_as_changed(h.mover.let_go_copies(&partition));
            let _ = done.send(());
        })
    };
    blocking(|| has_read.recv_timeout(std::time::Duration::from_secs(20))).expect("swept");
    drop(has_read);
    let next = blocking(|| next_mover(&h));
    let copied = Mutex::new((go, is_done));
    points::arm(
        "book.switch.copied",
        &partition,
        Arc::new(move |_: &str| {
            let copied = copied.lock().unwrap();
            copied.0.send(()).map_err(|lost| lost.to_string())?;
            copied
                .1
                .recv_timeout(std::time::Duration::from_secs(1))
                .map_err(|late| format!("the sweep did not end: {late}"))
        }),
    );
    let moved = blocking(|| next.run(&partition, 1, &Asked::default()));
    points::disarm("book.switch.copied", &partition);
    points::disarm("book.forget.listed", &partition);
    blocking(|| sweep.join()).expect("swept");
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    blocking(|| whole_where_the_record_names_it(&h, &partition, &account, 1, &held));
    blocking(move || drop((next, h)));
}

/// The same delete at the end of a move that was made: its source let go
/// after its switch, once the next mover has moved the partition back
/// there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_movers_let_go_of_its_source_leaves_a_partition_moved_back_there() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let (partition, account, held) = written(&h, "ACC-SWEEP-BACK").await;
    let ran = Arc::new(AtomicBool::new(false));
    let (inner, then) = (Arc::downgrade(&h), ran.clone());
    points::arm(
        "book.switch.between",
        &partition,
        Arc::new(move |partition: &str| {
            if !then.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                let next = next_mover(&h);
                // The target opened by its own writer first, as the sweep
                // hands it on.
                let opened = h.one.1.database(1).open_from_record(partition);
                assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
                let back = next.run(partition, 0, &Asked::default());
                assert!(matches!(back, Ok(Ended::Moved(_))), "{back:?}");
            }
            Ok(())
        }),
    );
    let moved = blocking(|| h.mover.run(&partition, 1, &Asked::default()));
    points::disarm("book.switch.between", &partition);
    assert!(ran.load(Ordering::SeqCst), "moved back within the move");
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    blocking(|| whole_where_the_record_names_it(&h, &partition, &account, 0, &held));
    blocking(move || drop(h));
}

/// An account whose row names the partition as the sweep lists what to let
/// go, and that is moved into another partition of the same database before
/// the delete: its rows there are its own now, and stay. Before, the delete
/// went by the account alone and took them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_moved_into_another_partition_here_since_it_was_listed_keeps_its_rows() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let (first, left, to) = (partition_of(0, 3), partition_of(1, 0), partition_of(0, 1));
    let account = accounts_in("ACC-SWEEP-LISTED", &first, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    // Database 0 a source of `left` once: its head there let go, which is
    // what a sweep lets accounts go beside.
    blocking(|| {
        for group in [0, 1] {
            let ran = h.mover.run(&left, group, &Asked::default());
            assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
        }
        let _ = h.one.1.database(1).open_from_record(&left);
        assert!(h.zero.1.database(0).tip(&left).unwrap().unwrap().let_go);
    });
    moved_and_never_let_go(&h, &account, &left).await;
    let ran = Arc::new(AtomicBool::new(false));
    let (inner, then) = (Arc::downgrade(&h), ran.clone());
    let (runtime, moved) = (tokio::runtime::Handle::current(), account.clone());
    let target = to.clone();
    points::arm(
        "book.forget.listed",
        &left,
        Arc::new(move |_: &str| {
            if !then.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                runtime
                    .block_on(moved_by_request(&h, 0, &moved, &target))
                    .expect("moved into another partition of this database");
            }
            Ok(())
        }),
    );
    blocking(|| swept(&h));
    points::disarm("book.forget.listed", &left);
    assert!(ran.load(Ordering::SeqCst), "moved within the let-go");
    let held = blocking(|| held_whole(&h, 0, &account));
    assert_eq!(held.0.as_deref(), Some(to.as_str()), "its row, in {to}");
    assert_ne!(held.1.last().unwrap(), "book_attributes: ", "{held:?}");
    blocking(move || drop(h));
}

/// How many sessions in the database at `url` wait for a lock.
fn waiting_at(url: &str) -> i64 {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity
              WHERE wait_event_type = 'Lock' AND datname = current_database()",
            &[],
        )
        .unwrap()
        .get(0)
}

/// A move aborted, its copies being let go in its target, and a second move
/// of the partition there begun meanwhile: its copy waits for the let-go,
/// and all it places is there afterwards. Before, the second move copied
/// and switched beside the let-go, which then took what it had placed.
#[test]
fn a_move_begun_while_an_aborted_moves_copies_are_let_go_keeps_what_it_places() {
    let (urls, stores, record) = seated_databases("bor_sweep_second", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let first = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    aborted_with_its_copies_left(&first, &partition);
    let begun = Arc::new(Mutex::new(None));
    let (second, target) = (begun.clone(), urls[1].to_string());
    let next = {
        let (stores, record) = (stores.clone(), record.clone());
        move || {
            let seat = taken_by(&record, "bor-0-next");
            mover_over(stores.clone(), stores[0].groups(), &record, seat)
        }
    };
    let ran = AtomicBool::new(false);
    points::arm(
        "book.forget.account",
        &partition,
        Arc::new(move |partition: &str| {
            // The second move lets its own source go here too.
            if ran.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            let (next, partition) = (next(), partition.to_string());
            let moving = std::thread::spawn(move || next.run(&partition, 1, &Asked::default()));
            let within = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !moving.is_finished() && waiting_at(&target) == 0 {
                assert!(std::time::Instant::now() < within, "neither moved nor held");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            *second.lock().unwrap() = Some(moving);
            Ok(())
        }),
    );
    let gone = first.let_go_copies(&partition);
    points::disarm("book.forget.account", &partition);
    let moved = begun.lock().unwrap().take().expect("begun").join().unwrap();
    assert!(
        matches!(moved, Ok(Ended::Moved(_))),
        "{moved:?}; let go: {gone:?}"
    );
    let row = now(&record, &partition);
    assert_eq!((row.database, row.moving_to), (Some(1), None));
    assert_eq!(stores[1].accounts_in(&partition).unwrap(), [account]);
}

/// The control database silent as a let-go reads the record under its lock:
/// nothing goes (M2 6.1), and a later let-go takes the copies.
#[test]
fn a_let_go_that_cannot_read_the_record_again_lets_nothing_go() {
    let (_urls, stores, record) = seated_databases("bor_sweep_silent", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let (mover, silent) = silenced_mover(&stores, &record);
    let reached = Arc::new(AtomicBool::new(false));
    let then = reached.clone();
    points::arm(
        "book.forget.listed",
        &partition,
        Arc::new(move |_: &str| {
            silent();
            then.store(true, Ordering::SeqCst);
            Ok(())
        }),
    );
    stopped_at(&mover, "book.switch.copied", &partition);
    points::disarm("book.forget.listed", &partition);
    assert!(reached.load(Ordering::SeqCst), "silent within the let-go");
    let held = |d: usize| stores[d].accounts_in(&partition).unwrap();
    assert_eq!(
        (held(0), held(1)),
        (vec![account.clone()], vec![account.clone()])
    );
    // The next holder of the seat, the record answering: undone, and let go.
    let seat = taken_by(&record, "bor-0-next");
    let next = mover_over(stores.clone(), stores[0].groups(), &record, seat);
    assert!(next.finish_or_undo().is_empty(), "nothing moved");
    assert_eq!((held(0), held(1)), (vec![account], vec![]));
}

/// Group 0's mover over `stores`, and what silences its record from then
/// on: no connection made to it, and none it holds left.
pub(super) fn silenced_mover(
    stores: &[Arc<PostgresStore>],
    record: &Scratch,
) -> (Mover, impl Fn() + Send + Sync + 'static) {
    let silent = Arc::new(AtomicBool::new(false));
    // Its own sessions' name: the record's database is other tests' too.
    let named = unique("mover");
    let its = named.clone();
    let (seat, url, said) = (mover_of(record), record.to_string(), silent.clone());
    super::moves::movers::take_raised(stores, record, &seat);
    let mover = Mover::new(
        stores.to_vec(),
        stores[0].groups(),
        meridian_bor::partition_moves::Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(
        Arc::new(move || {
            if said.load(Ordering::SeqCst) {
                return Err("the control database does not answer".into());
            }
            url.parse::<postgres::Config>()
                .and_then(|mut to| to.application_name(&its).connect(postgres::NoTls))
                .map_err(|failed| failed.to_string())
        }),
        Arc::new(move || Some(seat.clone())),
    );
    let url = record.to_string();
    let silence = move || {
        if silent.swap(true, Ordering::SeqCst) {
            return;
        }
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .execute(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
                  WHERE application_name = $1",
                &[&named],
            )
            .unwrap();
    };
    (mover, silence)
}

/// A takeover in a move's target, by the group the partition's head there
/// names, while the move's copy places accounts beside it, ends no session
/// of the copy's: its lock is not the partition's, whose holders a takeover
/// ends.
#[test]
fn a_takeover_in_the_target_does_not_end_a_copy_holding_its_lock() {
    let (urls, stores, record) = seated_databases("bor_sweep_takeover", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let taken = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let (target, took) = (urls[1].clone(), taken.clone());
    points::arm(
        "book.copy.accounts",
        &partition,
        Arc::new(move |_: &str| {
            let held: i64 = postgres::Client::connect(&target, postgres::NoTls)
                .and_then(|mut client| {
                    client.query_one(
                        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
                           AND database = (SELECT oid FROM pg_database
                                            WHERE datname = current_database())",
                        &[],
                    )
                })
                .map_err(|failed| failed.to_string())?
                .get(0);
            if held > 0 {
                let next = PostgresStore::connect(&target, 2)
                    .unwrap()
                    .with_groups(meridian_changes::groups::Groups::new(0, 2).unwrap())
                    .with_partitions(8);
                next.take_over(&meridian_changes::TookOver::unnamed("a test"))
                    .map_err(|failed| failed.to_string())?;
                took.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }),
    );
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    points::disarm("book.copy.accounts", &partition);
    assert!(taken.load(Ordering::SeqCst) > 0, "taken over in the copy");
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    assert_eq!(stores[1].accounts_in(&partition).unwrap(), [account]);
}

/// An aborted move's copy in the target names the target's group, and the
/// sweep's pins read each database's heads in turn, the last read winning:
/// after each sweep the partition's owner is the one the record names (DL
/// 2026-12-24 22:30, 3), so no move home is asked for, nothing is left
/// `moving`, and its writer writes. Whether the abort let its copies go or
/// left them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_sweep_after_an_aborted_move_leaves_the_partition_with_its_owner() {
    let mut said = Vec::new();
    for copies_left in [false, true] {
        let h = blocking(two_databases_handing_opens);
        let (partition, account, _) = written(&h, "ACC-SWEEP-OWNER").await;
        blocking(|| match copies_left {
            true => aborted_with_its_copies_left(&h.mover, &partition),
            false => stopped_at(&h.mover, "book.switch.copied", &partition),
        });
        let row = blocking(|| now(&h.record, &partition));
        assert_eq!((row.writer_group, row.moving_to), (0, None), "aborted");
        for sweep in 0..3 {
            let ended = blocking(|| swept(&h)).len();
            let row = blocking(|| now(&h.record, &partition));
            let owner = h.zero.1.database(0).groups().owner(&partition);
            let wrote = write_once(&h.zero.0, &account, 2 + sweep).await;
            said.push((
                (copies_left, sweep),
                (ended, owner, row.writer_group, row.moving_to, wrote.is_ok()),
            ));
        }
        blocking(move || drop(h));
    }
    let wrong: Vec<_> = said
        .iter()
        .filter(|(_, stands)| *stands != (0, 0, 0, None, true))
        .collect();
    assert!(
        wrong.is_empty(),
        "(copies left, sweep), (moves ended, owner here, the record's, moving to, written): \
         {wrong:?} of {said:?}"
    );
}

/// A mark dropped before its move began leaves the partition free, and one a
/// move takes over is freed as it ends, a later one's mark left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_mark_is_free_dropped_before_its_move_and_as_its_move_ends() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let (partition, _, _) = written(&h, "ACC-MARK").await;
    blocking(|| {
        let marked = h.mover.mark(&partition).expect("free");
        assert!(h.mover.mark(&partition).is_none(), "a move is under way");
        drop(marked);
        let marked = (h.mover.mark(&partition)).expect("free: its move never began");
        let ran = (h.mover).run_marked(&partition, 1, &Asked::default(), marked);
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
        let _later = h.mover.mark(&partition).expect("free: its move ended");
        assert!(h.mover.mark(&partition).is_none(), "the later one's stands");
    });
    blocking(move || drop(h));
}
