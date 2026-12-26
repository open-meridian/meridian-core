//! Which database a partition is in, by the one the record names for it and
//! no database's heads (M2 2.2, "per-item database"; 6.2).

use super::*;

/// Group 1's partition the record places in database 2, neither group's
/// home, is found there by group 0's member with its owner's home silent;
/// one the record places nowhere is its owner's home's. No database is asked
/// for either, so neither is waited on.
#[test]
fn a_partition_is_in_the_database_the_record_names_with_its_owners_home_silent() {
    let placed = [(partition_of(1, 0), 2)];
    let silence = Arc::new(Silence::before(&url()));
    let h = databases_reached(3, None, &placed, &|d, url| match d {
        1 => silence.through(url),
        _ => url.to_string(),
    });
    let _swept = Swept::after(&h);
    silence.falls();
    let nowhere = (8..)
        .map(meridian_bor::store::partition_named)
        .find(|partition| meridian_changes::groups::owner(partition, 2) == 1)
        .unwrap();
    let (asked, named) = std::sync::mpsc::channel();
    for (partition, database) in [(placed[0].0.clone(), 2), (nowhere, 1)] {
        let (spread, asked) = (Arc::clone(&h.zero.1), asked.clone());
        let of = partition.clone();
        std::thread::spawn(move || asked.send(spread.of(&of)));
        let found = named.recv_timeout(Duration::from_secs(1));
        assert_eq!(found, Ok(database), "{partition}");
    }
    // Its connections to the silent database are left to end by themselves.
    std::mem::forget(h);
}

/// DL 2026-12-25 01:10, 2: a partition the record places nowhere is its
/// owner's home's to answer for only with an open head there. With none, a
/// read of every account is refused naming it, never answered without it.
#[test]
fn a_partition_placed_nowhere_with_no_head_at_its_owners_home_is_refused_by_name() {
    let h = two_databases();
    let partition = partition_of(1, 0);
    let run = |url: &str, sql: &str| {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        assert_eq!(client.execute(sql, &[&partition]).unwrap(), 1, "{sql}");
    };
    run(
        &h.record,
        "DELETE FROM ownership_assignment WHERE store = 'bor' AND item = $1",
    );
    let groups = meridian_changes::groups::Groups::new(0, 2).unwrap();
    let stores: Vec<_> = h
        .urls
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 2).unwrap();
            let store = store.with_groups(groups).with_partitions(8);
            store.places_through_record(super::placing::opener(&h.record), Arc::new(|| None));
            Arc::new(store)
        })
        .collect();
    PostgresStore::read_owners_from(&stores).unwrap();
    let book = meridian_bor::spread::Spread::new(stores, groups).over_replicas();
    let open = Store::accounts(&book);
    assert!(open.is_ok(), "its head open at home: {open:?}");
    run(
        &h.urls[1],
        "DELETE FROM book_partition_head WHERE partition = $1",
    );
    let read = Store::accounts(&book);
    assert!(
        matches!(&read, Err(meridian_bor::store::StoreError::Unavailable(why))
            if why.contains(&partition)),
        "no head at home: {read:?}"
    );
}

/// A book over two databases with no record wired, which no binary starts:
/// an account the second one holds is looked for in neither, by a read or
/// an act, and refused in words that say why, never "placed nowhere".
#[test]
fn an_account_of_several_databases_with_no_record_is_refused_and_never_looked_for() {
    let h = two_databases();
    let account = unique("ACC-UNRECORDED");
    let stores: Vec<_> = h
        .urls
        .iter()
        .map(|url| Arc::new(PostgresStore::connect(url, 2).unwrap().with_partitions(8)))
        .collect();
    stores[1].place_first(&account, &account).unwrap();
    let groups = meridian_changes::groups::Groups::one();
    let book = meridian_bor::spread::Spread::new(stores, groups);
    let refused = |failed: Option<meridian_bor::store::StoreError>| {
        let said = format!("{failed:?}");
        assert!(
            said.starts_with("Some(Unavailable(") && said.contains("no ownership record"),
            "{said}"
        );
    };
    refused(book.book(&account).err());
    refused(super::super::seats::act_once(&book, &account).err());
}

/// DL 2026-12-25 01:10, 3: a partition moved between two databases of one
/// group since its writer last read the record. The writer's next act there
/// goes to where it is now, and reads the map again from the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_act_follows_a_partition_moved_between_its_groups_databases_before_the_next_look() {
    let partition = partition_of(1, 0);
    let placed = [(partition.clone(), 0)];
    let h = blocking(|| databases_placing(2, None, &placed));
    let account = accounts_in("ACC-FOLLOWS", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &account, "before", SERVED_WITHIN)
        .await
        .unwrap();
    let moved = blocking(|| {
        // Its head at home at its token, as its group's next take raises it.
        let on = |url: &str| postgres::Client::connect(url, postgres::NoTls).unwrap();
        let token = on(&h.urls[0])
            .query_one(
                "SELECT generation, epoch FROM book_partition_head WHERE partition = $1",
                &[&partition],
            )
            .unwrap();
        on(&h.urls[1])
            .execute(
                "UPDATE book_partition_head SET generation = $2, epoch = $3 WHERE partition = $1",
                &[&partition, &token.get::<_, i32>(0), &token.get::<_, i64>(1)],
            )
            .unwrap();
        meridian_bor::partition_moves::rebalance(&h.zero.0, h.zero.1.as_ref(), &h.mover)
    });
    let seen = h.one.1.of(&partition);
    let written = write_within(&h.one.0, &account, "after", SERVED_WITHIN).await;
    let now = h.one.1.of(&partition);
    assert!(written.is_ok(), "{moved:?}, seen in {seen}: {written:?}");
    assert_eq!((seen, now), (0, 1), "{moved:?}");
    // And its map is the record's from then on, not from its next look.
    let map = h.one.1.own().groups().database(&partition);
    assert_eq!(map, Some(1), "its map after the act");
    blocking(move || drop(h));
}

/// This member's group's account in a partition of its own in database 1,
/// its home database 0, and its view still naming the other group's
/// partition the account left, once `spoiled` has had its home: where its
/// act is decided.
fn decided_on_an_old_view(tag: &str, spoiled: impl FnOnce(&Silence, &str, &str, &str)) {
    let (mine, theirs) = (partition_of(0, 0), partition_of(1, 0));
    let placed = [(mine.clone(), 1)];
    let silence = Arc::new(Silence::before(&url()));
    run(async {
        // Never dropped: its pools would wait for their silent sessions.
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &placed, &|d, url| match d {
                    0 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let account = accounts_in(tag, &mine, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        for d in 0..2 {
            h.zero.1.database(d).learn_placement(&account, &theirs);
        }
        let decided = blocking(|| {
            spoiled(&silence, &h.urls[0], &account, &theirs);
            let mut reached = None;
            let acted = h
                .zero
                .1
                .act(&account, "", "old-view", b"old-view", &mut |book, _| {
                    reached = Some(book.partition.clone());
                    Err(meridian_bor::store::StoreError::Invalid("decided".into()))
                });
            reached.ok_or_else(|| format!("not decided: {:?}", acted.map(|_| ())))
        });
        match decided {
            Ok(there) if there == mine => Ok(()),
            other => Err(format!("{other:?}, not in {mine}")),
        }
    });
}

/// With its home silent, an act on an old view is decided in database 1,
/// where the record places the account, and nothing waits on the silent
/// home. Before, the act looked for the account's own row at home first,
/// and was refused for the outage.
#[test]
fn an_act_on_an_old_view_is_decided_where_the_record_says_with_its_home_silent() {
    decided_on_an_old_view("ACC-OLD-VIEW", |silence, _, _, _| silence.falls());
}

/// Its home answering with a row a let-go left behind, naming the other
/// group's partition: decided all the same. Before, it was held as between
/// its close and its switch for as long as that row stayed.
#[test]
fn an_act_on_an_old_view_is_decided_where_the_record_says_past_a_stale_row_at_home() {
    decided_on_an_old_view("ACC-OLD-ROW", |_, home, account, theirs| {
        postgres::Client::connect(home, postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[&account, &theirs],
            )
            .unwrap();
    });
}
