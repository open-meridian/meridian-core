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
