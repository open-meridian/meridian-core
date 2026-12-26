//! A partition's open is its own group's writer's alone, and its move the
//! control group's (M2 4.2 step 5; DL 2026-12-20, ruling A), whichever
//! member is asked.

use super::*;

/// A member never opens another writer group's partition: moved to group 1
/// and let go still, it is not opened by group 0's member, asked for its
/// open in either database or by a pass of its follower; group 1's member's
/// follower opens it, under the token the record holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_moved_partition_is_never_opened_by_another_writer_groups_member() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-S5D-OTHER", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let (ended, opens) = moved_counting_opens(&h, &partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        assert_eq!(opens, 0, "the mover opened group 1's partition");
        for d in 0..2 {
            let opened = h.zero.1.database(d).open_from_record(&partition);
            assert!(matches!(opened, Ok(None)), "database {d}: {opened:?}");
        }
        followed_once(&h.zero.1);
        let tips = heads_of(&h.urls, &partition);
        assert!(tips.iter().all(|tip| tip.let_go), "opened: {tips:?}");
        followed_once(&h.one.1);
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened by its writer: {tips:?}");
        let row = assignment::now(
            &mut postgres::Client::connect(&h.record, postgres::NoTls).unwrap(),
            &item(&partition),
        );
        let row = row.unwrap().expect("the record holds a row of it");
        assert_eq!(tips[1].epoch, row.token.epoch, "{tips:?}");
    });
    blocking(move || drop(h));
}

/// B, condition 2: a deployment admin's move of a partition asked of a
/// member that does not run the moves is answered "not the owner", asked
/// once more of the control group, and run by its mover. The target
/// group's follower opens the partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partitions_move_asked_of_a_member_that_does_not_run_the_moves_is_run_by_the_control_group_handed_on_once(
) {
    use meridian_bor::partition_moves::{refuse_moves, serve, MOVE_PARTITION};
    let TwoDatabases {
        zero,
        one,
        mover,
        broker,
        urls,
        record,
    } = blocking(two_databases);
    let mover = Arc::new(mover);
    let store: Arc<dyn Store> = zero.1.clone();
    serve(&zero.0, &store, &mover);
    refuse_moves(&one.0, one.1.database(0).clone());
    follows(&one.1);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-5H-B2", &partition, 1, &zero.0, zero.1.as_ref()).await;
    write_once(&zero.0, &accounts[0], 1).await.unwrap();
    HANDED_IN_ORDER.lock().unwrap().clear();
    let asked = send(
        &one.0,
        MOVE_PARTITION,
        &MoveBookPartitionRequest {
            partition: partition.clone(),
            target_group: 1,
            reason: "asked of group 1's member".into(),
        },
        Some(PERSON),
    )
    .await;
    assert!(asked.is_ok(), "run by the control group: {asked:?}");
    // The move runs on the control group's own thread: until the record
    // names group 1 and its writer has opened the head, twenty seconds.
    let moved = blocking(|| {
        let began = std::time::Instant::now();
        loop {
            let row = assignment::now(
                &mut postgres::Client::connect(&record, postgres::NoTls).unwrap(),
                &item(&partition),
            )
            .unwrap()
            .expect("the record holds a row of it");
            let there = (row.writer_group, row.moving_to) == (1, None)
                && !heads_of(&urls, &partition)[1].let_go;
            if there || began.elapsed() > std::time::Duration::from_secs(20) {
                return there;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    });
    assert!(moved, "moved to group 1 by the control group's mover");
    let handed = handed_by_message(MOVE_PARTITION);
    assert_eq!(
        handed.values().map(Vec::as_slice).collect::<Vec<_>>(),
        [&[0][..]],
        "the request, asked once more, of the control group, and no other: {handed:?}"
    );
    blocking(move || drop((mover, store, zero, one, broker, urls, record)));
}
