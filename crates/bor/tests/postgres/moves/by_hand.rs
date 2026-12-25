//! A move asked for by hand of a partition that is not in its owner's
//! home: its source is the database the record's row names, whoever asks
//! (DL 2026-12-25 01:32).

use super::*;
use meridian_bor::partition_moves::{serve, MOVE_PARTITION};

/// The databases raised from one to two, and the partition not brought
/// home yet: written in the database it is moved to.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_not_brought_home_yet_is_moved_by_hand_to_the_group_whose_home_it_is_in() {
    moved_by_hand_from(2, 0).await;
}

/// Written in neither group's home.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_in_neither_groups_home_is_moved_by_hand_from_the_database_the_record_names() {
    moved_by_hand_from(3, 2).await;
}

/// Group 1's partition, placed by the record in `database` of `databases`
/// and not in group 1's home, moved by hand to group 0 at the running book:
/// every entry of it is where the record then names, the database it left
/// admits nothing, and the next write goes on from them.
async fn moved_by_hand_from(databases: usize, database: u32) {
    let partition = partition_of(1, 0);
    let mut h = blocking(|| databases_placing(databases, None, &[(partition.clone(), database)]));
    let account = accounts_in("ACC-BY-HAND", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    for n in 0..3 {
        write_once(&h.one.0, &account, n).await.unwrap();
    }
    let before = blocking(|| {
        // Its empty head at home under its token too: no guard on a head's
        // token stands between a wrong source and its close.
        let on = |url: &str| postgres::Client::connect(url, postgres::NoTls).unwrap();
        let token = on(&h.urls[database as usize])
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
        heads_of(&h.urls, &partition)
    });
    let wrote = before[database as usize].head;
    assert!(wrote > 3, "written where the record names: {before:?}");
    let idle = Mover::new(
        vec![h.zero.1.database(0).clone()],
        h.zero.1.database(0).groups(),
        Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    );
    let mover = Arc::new(std::mem::replace(&mut h.mover, idle));
    let store: Arc<dyn Store> = h.zero.1.clone();
    serve(&h.zero.0, &store, &mover);
    send(
        &h.zero.0,
        MOVE_PARTITION,
        &MoveBookPartitionRequest {
            partition: partition.clone(),
            target_group: 0,
            reason: "group 1 is being serviced".into(),
        },
        Some(PERSON),
    )
    .await
    .expect("the move is begun");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !blocking(|| mover.begin(&partition)) {
        assert!(std::time::Instant::now() < deadline, "the move ends");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let row = blocking(|| now(&h.record, &partition));
    let tips = blocking(|| heads_of(&h.urls, &partition));
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "{row:?} {tips:?}"
    );
    assert_eq!(
        row.closed_sequence,
        Some(wrote),
        "closed at its end: {tips:?}"
    );
    assert!(tips[0].head >= wrote, "its entries are there: {tips:?}");
    for (d, tip) in tips.iter().enumerate().skip(1) {
        assert!(tip.let_go || tip.head == 0, "database {d}: {tips:?}");
    }
    let written = write_once(&h.zero.0, &account, 3).await;
    let after = blocking(|| heads_of(&h.urls, &partition));
    assert!(written.is_ok(), "{written:?} {after:?}");
    assert_eq!(after[0].head, wrote + 1, "{after:?}");
    let held = blocking(|| numbered(&h.urls[0], &partition));
    assert_eq!(held.first().map(|entry| entry.0), Some(1), "{held:?}");
    blocking(move || drop((mover, store, h)));
}

/// Moved to group 1 in database 1, its old head in database 0 back open and
/// naming group 0 (the let-go lost by a failover), and this member's view
/// from before the move: the group a move by hand is asked against is the
/// one the record's row names. The record silent, it is refused to be asked
/// again, by a check and never by what the view or a head says.
#[test]
fn a_move_by_hand_goes_by_the_group_the_record_names_and_not_an_old_heads() {
    let moved = closes::moved_across("byhandgroup", 2);
    let partition = moved.partition.clone();
    postgres::Client::connect(moved.url(0), postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE book_partition_head SET writer_group = 0, state = 'open' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let groups = moved.stores[0].groups();
    let ask = |mover: &Mover, target_group: u32| {
        // The view as it was before the move, at each ask.
        groups.assign(&partition, Some(0));
        mover.check(&MoveBookPartitionRequest {
            partition: partition.clone(),
            target_group,
            reason: "a test".into(),
        })
    };
    let seat = taken_by(&moved.record, "bor-0-again");
    let mover = mover_over(moved.stores.clone(), groups, &moved.record, seat.clone());
    match ask(&mover, 1) {
        Err(meridian_bor::store::StoreError::Malformed { words, .. }) => {
            assert_eq!(words, format!("writer group 1 owns {partition} already"))
        }
        other => panic!("asked of the group that owns it: {other:?}"),
    }
    assert_eq!(ask(&mover, 0).expect("the record's group"), 1);
    assert_eq!(
        (groups.owner(&partition), groups.database(&partition)),
        (1, Some(1))
    );
    let silent = Mover::new(
        moved.stores.clone(),
        groups,
        Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(Arc::new(|| Err("no route to host".into())), fixed(seat));
    for target in [0, 1] {
        let refused = ask(&silent, target);
        assert!(
            matches!(
                refused,
                Err(meridian_bor::store::StoreError::Unavailable(_))
            ),
            "{refused:?}"
        );
    }
}
