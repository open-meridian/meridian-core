//! M2 4.2, 3.3: an act on a head made on what the ownership record said is
//! made only while the record still says it, asked again under the head's
//! lock. Each test stops one act between its read and its lock, and lets a
//! later mover act there.

use super::*;
use meridian_changes::moves::points;
use std::sync::Mutex;
use std::time::Duration;

/// `then` run once, where an act on `partition` first reaches `point`.
pub(super) fn once_at(
    point: &'static str,
    partition: &str,
    then: impl Fn(&str) + Send + Sync + 'static,
) {
    points::arm(
        point,
        partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            then(partition);
            Ok(())
        }),
    );
}

/// `mover`'s move of `partition` to `target`, its source let go and not
/// switched: another takes the mover's seat once the let-go is committed.
pub(super) fn stopped(mover: &Mover, record: &str, partition: &str, target: u32) {
    let record = record.to_string();
    once_at("book.switch.committed", partition, move |_| {
        let open = || {
            postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
        };
        let seat = Seat {
            store: "bor".into(),
            writer_group: 0,
            writer_groups: 2,
        };
        meridian_changes::seat::take(&open, &seat, "bor-0-stops-it", "a test's mover").unwrap();
    });
    let ran = mover.run(partition, target, &Asked::default());
    points::disarm("book.switch.committed", partition);
    assert!(ran.is_err(), "not switched: {ran:?}");
}

/// An account placed writes its row and no entry: its partition's sequence
/// and digest say nothing of it.
#[test]
fn an_account_placed_writes_no_entry() {
    let (url, stores, record) = seated_book("bor_placed_no_entry");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    let tip = stores[0].tip(&partition).unwrap().expect("a head");
    assert_eq!((tip.head, tip.held), (0, 0));
    assert!(tip.head_digest.is_empty(), "{tip:?}");
    let entries: i64 = losing(&url)
        .query_one(
            "SELECT count(*) FROM book_entry WHERE account_id = $1",
            &[&account],
        )
        .unwrap()
        .get(0);
    assert_eq!(entries, 0);
    assert!(stores[0]
        .accounts_in(&partition)
        .unwrap()
        .contains(&account));
}

/// The target's writer read the record and checked the chain; a move back
/// then let the head go again at the same close. Before, the open landed,
/// and two databases' heads were open once that move was finished.
#[test]
fn an_open_overtaken_by_a_move_back_opens_nothing() {
    let moved = moved_across("bor_rule_open", 2);
    let (back, record) = (mover_by(&moved, "bor-0-back"), moved.record.to_string());
    let urls: Vec<String> = moved.urls.iter().map(|url| url.to_string()).collect();
    once_at("book.open.asked", &moved.partition, move |partition| {
        // Opened by another process of its writer's: a move leaves one still
        // owed its open as it is.
        let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
        let (_, opened) =
            super::super::super::moved_in::open_asked_of_its_writer(&urls, &record, partition);
        assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
        stopped(&back, &record, partition, 0);
    });
    let (_, opened) = moved.open_asked();
    points::disarm("book.open.asked", &moved.partition);
    assert_eq!(
        head(&moved.urls[1], &moved.partition).3,
        "let-go",
        "opened under a row the record has changed since: {opened:?}"
    );
    assert!(opened.is_err(), "{opened:?}");
    moved.sweep("bor-0-next");
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "open");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "let-go");
}

/// A sweep lists a head let go under an open row and stalls; the next
/// holder of its seat opens it again and lets it go for a move. Before, the
/// first opened what the second had let go.
#[test]
fn a_mover_deposed_since_it_listed_a_head_does_not_open_it_again() {
    let (urls, stores, record) = seated_databases("bor_rule_reopen", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    losing(&urls[0])
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let mover = |holder: &str| {
        mover_over(
            stores.clone(),
            stores[0].groups(),
            &record,
            taken_by(&record, holder),
        )
    };
    let first = mover("bor-0-first");
    let (later, at) = (mover("bor-0-later"), record.to_string());
    once_at("book.owed.listed", &partition, move |partition| {
        later.finish_or_undo();
        stopped(&later, &at, partition, 1);
    });
    first.finish_or_undo();
    points::disarm("book.owed.listed", &partition);
    assert!(now(&record, &partition).moving_to.is_some());
    assert_eq!(
        head(&urls[0], &partition).3,
        "let-go",
        "opened by a mover deposed since"
    );
}

/// A mover chose the source it copies again from and stalled; the next one
/// copied it, it was opened, and moved back to that source and written.
/// Before, the first let go of the head served there.
#[test]
fn a_mover_deposed_since_it_chose_a_source_does_not_let_it_go() {
    let moved = Arc::new(moved_across("bor_rule_source", 2));
    moved.accounts_lost();
    let first = mover_by(&moved, "bor-0-first");
    let then = Arc::clone(&moved);
    once_at("book.again.read", &moved.partition, move |partition| {
        then.served_again();
        let ran = mover_by(&then, "bor-0-back").run(partition, 0, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    });
    first.finish_or_undo();
    points::disarm("book.again.read", &moved.partition);
    assert_eq!(
        head(&moved.urls[0], &moved.partition).3,
        "open",
        "let go by a mover deposed since"
    );
}

/// A leftover account, listed to be let go with its partition, is moved to
/// another partition of that database meanwhile. Before, its row went.
#[test]
fn an_account_moved_to_another_partition_is_not_let_go_with_its_old_one() {
    let moved = moved_across("bor_rule_account", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let sweeping = mover_by(&moved, "bor-0-sweeps");
    let other = group_zeros(&moved.record, 1);
    let (url, account, to) = (
        moved.urls[0].to_string(),
        moved.account.clone(),
        other.clone(),
    );
    once_at("book.forget.marked", &moved.partition, move |_| {
        losing(&url)
            .execute(
                "UPDATE book_account SET partition = $2 WHERE account_id = $1",
                &[&account, &to],
            )
            .unwrap();
    });
    sweeping.let_go_copies(&moved.partition).unwrap();
    points::disarm("book.forget.marked", &moved.partition);
    let held: Vec<String> = losing(&moved.urls[0])
        .query(
            "SELECT partition FROM book_account WHERE account_id = $1",
            &[&moved.account],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(held, [other], "let go with a partition it has left");
}

/// A sweep read that a partition is open elsewhere, and a move back then
/// copied it here and has not let its source go yet: open there still, at
/// the close and the token the sweep read, so the record's row alone says
/// that the copy here is a fresh one. Not marked, and its accounts kept.
#[test]
fn a_fresh_copy_is_not_marked_let_go_on_what_was_read_before_it() {
    let moved = moved_across("bor_rule_mark", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let [sweeping, back] = super::forgets::both_by(&moved, "bor-0-sweeps");
    let (copied, is_copied) = std::sync::mpsc::channel();
    let (go_on, goes_on) = std::sync::mpsc::channel::<()>();
    let goes_on = Mutex::new(goes_on);
    once_at("book.switch.copied", &moved.partition, move |_| {
        copied.send(()).unwrap();
        let _ = goes_on
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10));
    });
    let (is_copied, back) = (Mutex::new(is_copied), Mutex::new(Some(back)));
    let moving = Arc::new(Mutex::new(None));
    let kept = Arc::clone(&moving);
    once_at("book.forget.listed", &moved.partition, move |partition| {
        let (back, partition) = (back.lock().unwrap().take().unwrap(), partition.to_string());
        *kept.lock().unwrap() = Some(std::thread::spawn(move || {
            format!("{:?}", back.run(&partition, 0, &Asked::default()))
        }));
        let copied = is_copied.lock().unwrap();
        copied
            .recv_timeout(Duration::from_secs(10))
            .expect("copied");
    });
    let gone = sweeping.let_go_copies(&moved.partition);
    let source = head(&moved.urls[1], &moved.partition).3;
    let copy = moved.stores[0].tip(&moved.partition).unwrap().unwrap();
    let accounts = moved.accounts(0);
    go_on.send(()).unwrap();
    let ran = moving.lock().unwrap().take().expect("moved back").join();
    points::disarm("book.forget.listed", &moved.partition);
    points::disarm("book.switch.copied", &moved.partition);
    assert_eq!(source, "open", "the move back: {ran:?}");
    assert!(copy.let_go && copy.whole, "a fresh copy marked: {gone:?}");
    assert!(accounts.contains(&moved.account), "{gone:?}");
}

/// Accounts let go one by one while a move back copies them in. Before,
/// each waited for the other until the database ended one.
#[test]
fn a_move_back_while_accounts_are_let_go_ends_in_no_deadlock() {
    let moved = Arc::new(moved_across("bor_rule_deadlock", 2));
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let [sweeping, back] = super::forgets::both_by(&moved, "bor-0-sweeps");
    let back = Arc::new(back);
    let (said, ran) = std::sync::mpsc::channel();
    once_at("book.forget.account", &moved.partition, move |partition| {
        let (back, said, partition) = (Arc::clone(&back), said.clone(), partition.to_string());
        std::thread::spawn(move || {
            let ran = back.run(&partition, 0, &Asked::default());
            let _ = said.send(format!("{ran:?}"));
        });
        std::thread::sleep(Duration::from_millis(600));
    });
    let gone = sweeping.let_go_copies(&moved.partition);
    points::disarm("book.forget.account", &moved.partition);
    let ran = ran.recv_timeout(Duration::from_secs(30)).expect("ended");
    assert!(gone.is_ok(), "{gone:?}; the move back: {ran}");
    assert!(ran.starts_with("Ok(Moved"), "{ran}; let go: {gone:?}");
    assert!(moved.accounts(0).contains(&moved.account));
}

/// A record that takes a connection and never answers. Before, the open
/// waited for it without a limit.
#[test]
fn an_open_whose_record_never_answers_is_refused_in_time() {
    let moved = moved_across("bor_rule_hangs", 2);
    let store = moved.targets_store();
    let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hangs.local_addr().unwrap().port();
    let silent = Arc::new(
        PostgresStore::connect(&moved.urls[1], 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8),
    );
    drop(store);
    silent.places_through_record(
        Arc::new(move || {
            postgres::Client::connect(
                &format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable"),
                postgres::NoTls,
            )
            .map_err(|failed| failed.to_string())
        }),
        super::super::super::placing::held_now(&moved.record, 1, 2),
    );
    let (said, opened) = std::sync::mpsc::channel();
    let partition = moved.partition.clone();
    std::thread::spawn(move || {
        let _ = said.send(
            silent
                .open_from_record(&partition)
                .map_err(|e| e.to_string()),
        );
    });
    let opened = opened
        .recv_timeout(Duration::from_secs(5))
        .expect("answered in time, its record never answering");
    let refused = opened.expect_err("opened with its record silent");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );
    drop(hangs);
}
