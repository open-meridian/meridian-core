//! What the book answers a request the broker delivered that it cannot
//! decide, the ownership record silent (M2 6.1; M5 5.3).

use super::super::silent::{record, run, Swept};
use super::*;
use meridian_changes::scratch::silence::Silence;
use std::sync::atomic::AtomicBool;

/// An account's move delivered to its writer, and one delivered to a member
/// that never placed the account: refused UNAVAILABLE with a retry-after,
/// the control database named, and nothing closed. Before, the read of the
/// account's newest change refused it in words alone, with no status.
#[test]
fn a_move_delivered_with_the_record_silent_is_told_to_be_asked_again_and_closes_nothing() {
    run(async {
        let silence = Arc::new(Silence::before(&url()));
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    2 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let (from, to) = (partition_of(0, 0), partition_of(1, 0));
        let account = accounts_in("ACC-MOVE-UNREAD", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        // Past the stores, whose own reads the silence refuses.
        let entries = || {
            h.urls
                .iter()
                .map(|url| {
                    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
                    let count = "SELECT count(*) FROM book_entry WHERE account_id = $1";
                    client
                        .query_one(count, &[&account])
                        .unwrap()
                        .get::<_, i64>(0)
                })
                .collect::<Vec<_>>()
        };
        let before = blocking(entries);
        silence.falls();
        blocking(|| {
            let placed = |book: &Spread| Store::partition_now(book, &account).ok().flatten();
            assert_eq!(
                placed(&h.zero.1).as_ref(),
                Some(&from),
                "kept by its writer"
            );
            assert_eq!(placed(&h.one.1), None, "never placed by the other member");
            for owner in ["g0", "g1"] {
                let refused = asked::within_any(|| moved_at(&h, owner, &account, &to));
                let refused = refused.unwrap_err();
                hold_ended(&refused);
                assert!(refused.contains("control database"), "{owner}: {refused}");
            }
            assert_eq!(entries(), before, "nothing closed");
        });
        Ok(())
    });
}

/// `bor.partitions` raised after this member started, and one of the book's
/// databases not saying which heads it holds: an account's move to a
/// partition past the member's count is refused as unread, to be asked
/// again, never as one the book does not have (M2 section 5, rule 8). Once
/// it answers, only a partition no database holds is. Before, the database's
/// error was taken for no such partition, a final answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_to_a_partition_a_silent_database_may_hold_is_never_told_there_is_none() {
    let h = blocking(two_databases);
    let from = partition_of(0, 0);
    let account = accounts_in("ACC-MOVE-HEADS", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        for url in &h.urls {
            let raised = PostgresStore::connect(url, 1).unwrap();
            raised.make_partitions(9).unwrap();
        }
        let ask = |to: &str| moved_at(&h, "g0", &account, to).unwrap_err();
        let none_such = |refused: &str| refused.contains("the book has no partition");
        let mut one = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        one.batch_execute("ALTER TABLE book_partition_head RENAME TO heads_unread")
            .unwrap();
        let unread = ask("P8");
        let control = ask(meridian_bor::store::CONTROL_PARTITION);
        one.batch_execute("ALTER TABLE heads_unread RENAME TO book_partition_head")
            .unwrap();
        assert!(!none_such(&unread), "{unread}");
        assert!(unread.contains("the book is unavailable"), "{unread}");
        assert!(
            none_such(&control),
            "no account's, whoever answers: {control}"
        );
        let absent = ask("P9");
        assert!(none_such(&absent), "{absent}");
    });
    blocking(move || drop(h));
}

/// A read delivered to a member that has not heard yet where the book's
/// partitions are, and one that asks where its accounts are, a partition out
/// of the member's reach: refused UNAVAILABLE with a retry-after, the control
/// database named. Before, in words alone, with no status.
#[test]
fn a_read_delivered_before_the_record_says_what_is_in_reach_is_told_to_be_asked_again() {
    let h = databases_placing(2, None, &[(partition_of(0, 0), 2)]);
    let (url, silent) = (h.record.to_string(), Arc::new(AtomicBool::new(true)));
    let told = Arc::clone(&silent);
    let member = record::asking(&h, move || match told.load(Ordering::SeqCst) {
        true => Err("no route to host".into()),
        false => postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
    });
    let store = member.database(0);
    let told_again = |what: &str, read: Result<(), StoreError>| {
        let refused = read.expect_err(what).on_the_bus();
        hold_ended(&refused);
        assert!(refused.contains("control database"), "{what}: {refused}");
    };
    asked::within_any(|| {
        told_again("an account's entries", store.journal("ACC-NEVER").map(drop));
        told_again("every account", Store::accounts(store.as_ref()).map(drop));
        silent.store(false, Ordering::SeqCst);
        store.look_out_of_reach().expect("the record answers");
        silent.store(true, Ordering::SeqCst);
        let reached = store.accounts_in_reach().map(drop);
        told_again("the accounts in reach", reached);
    });
}

/// An account's first act delivered, the record silent as it is asked where
/// it holds the account, and, by another account, as it is told to place it
/// first: refused UNAVAILABLE with a retry-after, the control database named,
/// and no database of the book has a row. Before, in words alone.
#[test]
fn a_first_placement_delivered_with_the_record_silent_is_told_to_be_asked_again() {
    let silence = Arc::new(Silence::before(&url()));
    let h = databases_placing(2, None, &[]);
    let through = silence.through(&h.record);
    let member = record::asking(&h, move || {
        postgres::Client::connect(&through, postgres::NoTls).map_err(|e| e.to_string())
    });
    let mine = partition_of(0, 0);
    let mut accounts = (0..)
        .map(|n| format!("ACC-FIRST-UNREAD-{n}"))
        .filter(|account| meridian_bor::store::placement_of(account, 8) == mine);
    let refused = |account: &str| {
        let refused = asked::within_any(|| {
            let placed = Store::place_first(member.as_ref(), account, account);
            placed.expect_err("the record is silent").on_the_bus()
        });
        assert!(refused.contains("control database"), "{refused}");
        assert!(refused.contains(account), "{refused}");
        for url in &h.urls {
            let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let row = "SELECT 1 FROM book_account WHERE account_id = $1";
            assert!(client.query_opt(row, &[&account]).unwrap().is_none());
        }
        refused
    };
    let told = accounts.next().unwrap();
    let falls = Arc::clone(&silence);
    meridian_changes::moves::points::arm(
        "book.place.asked",
        &told,
        Arc::new(move |_| {
            falls.falls();
            Ok(())
        }),
    );
    let as_told = refused(&told);
    let as_asked = refused(&accounts.next().unwrap());
    assert_ne!(as_told, as_asked);
    let words = |refused: &String| meridian_bus::read_refusal_status(refused).is_none();
    assert!(
        ![&as_told, &as_asked].into_iter().any(words),
        "{as_told}; {as_asked}"
    );
    hold_ended(&as_told);
    hold_ended(&as_asked);
}

/// An account's first act delivered to a member whose login the record
/// refuses a session: told the right in the server's words, with no
/// retry-after and no "ask again", and placed nowhere. Before, told as the
/// control database's silence.
#[test]
fn a_first_placement_refused_for_a_right_is_not_told_to_be_asked_again() {
    let words = "the connect to the record: permission denied for database [sqlstate 42501]";
    let h = databases_placing(2, None, &[]);
    let member = record::asking(&h, move || Err(words.into()));
    let mine = partition_of(0, 0);
    let account = (0..)
        .map(|n| format!("ACC-FIRST-RIGHT-{n}"))
        .find(|account| meridian_bor::store::placement_of(account, 8) == mine)
        .unwrap();
    let refused = asked::within_any(|| {
        let placed = Store::place_first(member.as_ref(), &account, &account);
        placed.expect_err("its login lacks a right").on_the_bus()
    });
    assert!(
        refused.contains(words) && refused.contains(&account),
        "{refused}"
    );
    assert!(!refused.contains("ask again"), "{refused}");
    assert!(
        !refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );
    silence_told::stands(&refused);
    for url in &h.urls {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        let row = "SELECT 1 FROM book_account WHERE account_id = $1";
        assert!(client.query_opt(row, &[&account]).unwrap().is_none());
    }
}
