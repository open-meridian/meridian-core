//! PR 257's hand-on, after its review (DL 2026-12-24, "PR 257's hand-on
//! after its review"; M2 4.2, 4.5, 6.1): an act for another group's account
//! while the record is silent, and an account between its close and its
//! switch, with two groups sharing a database. The book hands no act on
//! since: a member names the act's owner, and its asker asks there (M5 5.3).

use super::*;

/// Writer group 2's member of a book of three groups over two databases,
/// as the chart places them (`bor.writerGroups: 3`, `bor.databases: 2`):
/// at home in database 0, which it shares with group 0. Its sessions on
/// the record are refused once the flag beside it is set, as a control
/// database that does not answer.
fn sharing_a_database(tag: &str) -> (Placing, Arc<std::sync::atomic::AtomicBool>) {
    let groups = Groups::new(2, 3).unwrap();
    let record = book_record(tag, 3, 2);
    let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let open: Arc<meridian_bor::partition_moves::OpenRecord> = {
        let (open, gone) = (opener(&record), Arc::clone(&gone));
        Arc::new(move || {
            if gone.load(Ordering::SeqCst) {
                Err("connection refused".to_string())
            } else {
                open()
            }
        })
    };
    let urls: Vec<Scratch> = (0..2)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(8).unwrap();
            url
        })
        .collect();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .map(|url| {
            let store = Arc::new(
                PostgresStore::connect(url, 2)
                    .unwrap()
                    .with_groups(groups)
                    .with_partitions(8),
            );
            store.pin_owners().unwrap();
            store.places_through_record(Arc::clone(&open), unseated());
            store
        })
        .collect();
    Store::adopt(stores[0].as_ref()).unwrap();
    let spread = Arc::new(meridian_bor::spread::Spread::new(stores, groups));
    (
        Placing {
            urls,
            spread,
            record,
        },
        gone,
    )
}

/// A partition writer group `group` owns at three groups.
fn of_three(group: u32) -> String {
    (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 3) == group)
        .unwrap_or_else(|| panic!("group {group} owns a partition at three groups"))
}

/// `account`'s row in the book at `url`, naming `partition`.
fn book_row_made(url: &str, account: &str, partition: &str) {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
            &[&account, &partition],
        )
        .unwrap();
}

/// CTO batch B of 2026-12-24 (M2 6.1: "commits and reads go on under the
/// tokens members hold"; DL 2026-12-24, "PR 257's hand-on after its
/// review"): with the control database silent, an act for an account of
/// another group's whose partition is written in this member's own
/// database -- two groups sharing one of several databases -- is said to be
/// its owner's by the member's own row, read where the record did not
/// answer. An account this database holds no row of is refused, to be
/// asked again, naming the control database: the view alone names no
/// owner. Before, the record's silence refused the first too, its row unread.
#[test]
fn an_act_for_an_account_of_a_group_sharing_this_members_database_is_handed_on_while_the_record_is_silent(
) {
    let (book, gone) = sharing_a_database("bor_share_silent");
    let theirs = of_three(0);
    let (held, absent) = (account_for(&theirs), account_for(&theirs));
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    for account in [&held, &absent] {
        meridian_changes::account::place(&mut client, account, &theirs).unwrap();
        // Found by this member while the record answers: its view of it.
        assert_eq!(
            Store::partition_of(book.spread.as_ref(), account).as_deref(),
            Some(theirs.as_str())
        );
    }
    book_row_made(&book.urls[0], &held, &theirs);
    gone.store(true, Ordering::SeqCst);
    match decided_in(&book, &held, "share-silent") {
        Err(refused) => assert!(
            refused.starts_with("NotOwned") && refused.contains("group: 0"),
            "group 0's, by the member's own row: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition}, another group's partition"),
    }
    match decided_in(&book, &absent, "share-silent-absent") {
        Err(refused) => assert!(
            refused.starts_with("RecordUnread(") && refused.contains(CONTROL_SILENT),
            "refused, naming the control database: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition} with the record silent"),
    }
}

/// The review of PR 257's hand-on, finding 1, with several databases (M2
/// 4.2, between the close and the switch: "the account has no writer";
/// 4.5, "re-routes once"): an account closed in a partition of this
/// group's toward one of a group sharing its database, the record not
/// switched yet, is held for its switch by the member the record names --
/// never said to be the group's it goes to, which would name this one by
/// the record's row. Before, the record naming
/// this group's partition, the member's own row decided as a row of its
/// own partition does: the other group's, at home in this database, was
/// taken for where the account is, and the act handed on.
#[test]
fn an_account_closed_toward_a_group_sharing_this_members_database_is_held_for_its_switch() {
    let (book, _) = sharing_a_database("bor_share_switching");
    let (mine, theirs) = (of_three(2), of_three(0));
    let account = account_for(&mine);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &mine).unwrap();
    book_row_made(&book.urls[0], &account, &theirs);
    // This member's view names where its close said it went.
    book.spread.database(0).learn_placement(&account, &theirs);
    match decided_in(&book, &account, "share-switching") {
        Err(refused) => assert!(
            refused.starts_with("Held(") && refused.contains(&format!("moving to {theirs}")),
            "held for its switch: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition} between its close and its switch"),
    }
}

/// The same finding where the book has one database (DL 2026-12-24: there
/// an act's owner is read as before the record was asked first, the
/// member's own row first): an account closed by group 0 toward a
/// partition of group 1's, its switch not made, written through each
/// group's member, is refused to be asked again, and asked of at most one
/// other. Before, group 1's member handed it to group 0 by the record's
/// row and group 0's handed it back by its own, until the caller's
/// deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_between_its_close_and_its_switch_is_not_sent_back_and_forth_in_one_database() {
    let h = blocking(|| databases(1, None));
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-BOUNCE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let within = std::time::Duration::from_secs(3);
    // Found by group 1's member where it starts: its view of it.
    write_within(&h.one.0, &account, "found", within)
        .await
        .expect("asked of group 0 and answered");
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    for (group, bus) in [(1, &h.one.0), (0, &h.zero.0)] {
        let handed = h.broker.handed.load(Ordering::SeqCst);
        let refused = write_within(bus, &account, "between", within).await;
        let handed = h.broker.handed.load(Ordering::SeqCst) - handed;
        assert!(
            refused.is_err() && handed <= 1,
            "through group {group}'s member, asked {handed} times more: {refused:?}"
        );
    }
    blocking(move || drop(h));
}

/// The second review of PR 257's hand-on, finding 5 (DL 2026-12-24): where
/// the book has one database, a first placement's own row is read as every
/// read of it is, waiting for the pool: its sessions all busy for two
/// seconds, the account is placed once one is free. Before, it was refused
/// after the second another database's read is bounded by, with no other
/// database to be silent.
#[test]
fn a_first_placement_in_the_only_database_waits_for_a_busy_pool_and_is_placed() {
    const SESSIONS: u32 = 2;
    let record = record_of("bor_pool_busy", 2);
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let groups = Groups::new(0, 2).unwrap();
    let store = Arc::new(
        PostgresStore::connect(&url, SESSIONS)
            .unwrap()
            .with_groups(groups)
            .with_partitions(8),
    );
    store.pin_owners().unwrap();
    store.places_through_record(opener(&record), unseated());
    Store::adopt(store.as_ref()).unwrap();
    let spread = meridian_bor::spread::Spread::new(vec![Arc::clone(&store)], groups);
    let partition = group_zeros();
    let account = account_for(&partition);
    // Each session waits for the journal, which one outside the pool holds.
    let mut holder = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut held = holder.transaction().unwrap();
    held.batch_execute("LOCK TABLE book_entry IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    std::thread::scope(|scope| {
        for _ in 0..SESSIONS {
            scope.spawn(|| Store::journal(store.as_ref(), "ACC-BUSY").unwrap());
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while held
            .query_one(
                "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = 'book_entry'::regclass",
                &[],
            )
            .unwrap()
            .get::<_, i64>(0)
            < i64::from(SESSIONS)
        {
            assert!(std::time::Instant::now() < deadline, "the pool is not busy");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let needed = scope.spawn(|| Store::placement_needed(&spread, &account));
        std::thread::sleep(std::time::Duration::from_secs(2));
        held.rollback().unwrap();
        assert!(
            needed.join().unwrap().expect("refused for a busy pool"),
            "never placed"
        );
    });
    assert_eq!(
        Store::place_first(&spread, &account, &account).unwrap(),
        partition
    );
    assert_eq!(
        book_row(&url, &account).as_deref(),
        Some(partition.as_str())
    );
}
