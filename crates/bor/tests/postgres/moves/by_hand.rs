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
