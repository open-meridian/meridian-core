//! The handed-on open and move (M2 4.2 step 5; DL 2026-12-20, ruling A):
//! what a writer group's member answers another's asking it over the bus.

use super::*;

/// `partition`'s open handed by group 0's member of `h` to group 1's, as
/// the mover hands it on, naming writer group `named`: what it answered.
fn open_handed_to_group_one(
    h: &TwoDatabases,
    partition: &str,
    named: u32,
) -> meridian_bus::HandlerReply {
    use meridian_bor::partition_moves::MOVE_PARTITION;
    let bus = &h.zero.0;
    let now = bus.clock().now_ns();
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            topic: MOVE_PARTITION.into(),
            publisher_instance_id: bus.instance_id().to_string(),
            message_id: format!("partition-open:{partition}:{named}:{now}"),
            published_at_ns: now,
            deadline_ns: bus.deadline_from(now),
            ..Default::default()
        }),
        payload_type: "meridian.v1.MoveBookPartitionRequest".into(),
        payload: MoveBookPartitionRequest {
            partition: partition.to_string(),
            target_group: named,
            ..Default::default()
        }
        .encode_to_vec(),
    };
    bus.hand_to_owner(1, MOVE_PARTITION, envelope)
}

/// B, condition 3: an open handed to a member naming another writer group
/// than its own is refused, nothing opened and nothing handed on; the same
/// hand-on naming its own group opens the partition. Before, the member
/// opened whatever partition was handed to it, whichever group the
/// request named.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_open_handed_on_naming_another_writer_group_is_refused_and_opens_nothing() {
    let h = blocking(two_databases);
    meridian_bor::partition_moves::serve_opens(
        &h.one.0,
        (0..h.urls.len() as u32)
            .map(|d| h.one.1.database(d).clone())
            .collect(),
    );
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-5H-B3", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let (ended, opens) = moved_counting_opens(&h, &partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        assert_eq!(opens, 0, "the mover opened group 1's partition");
        let handed = h.broker.handed.load(Ordering::SeqCst);
        let refused = open_handed_to_group_one(&h, &partition, 0);
        assert!(
            refused.is_err(),
            "handed to group 1's member to open for group 0, and answered: {refused:?}"
        );
        let tips = heads_of(&h.urls, &partition);
        assert!(tips[1].let_go, "nothing opened: {tips:?}");
        assert_eq!(
            h.broker.handed.load(Ordering::SeqCst),
            handed + 1,
            "nothing handed on from there"
        );
        open_handed_to_group_one(&h, &partition, 1).expect("handed to group 1 for group 1");
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened by its writer: {tips:?}");
    });
    blocking(move || drop(h));
}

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
        followed_once(&h.zero.1, true);
        let tips = heads_of(&h.urls, &partition);
        assert!(tips.iter().all(|tip| tip.let_go), "opened: {tips:?}");
        followed_once(&h.one.1, true);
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
/// member that does not run the moves -- one that serves the handed-on
/// open on the same topic -- is the control group's: handed on to it once,
/// run by its mover, and never taken as an open. The mover's own hand-on
/// of the open to the target group follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partitions_move_asked_of_a_member_that_does_not_run_the_moves_is_run_by_the_control_group_handed_on_once(
) {
    use meridian_bor::partition_moves::{serve, MOVE_PARTITION};
    let TwoDatabases {
        zero,
        one,
        mover,
        broker,
        urls,
        record,
    } = blocking(two_databases_handing_opens);
    let mover = Arc::new(mover);
    let store: Arc<dyn Store> = zero.1.clone();
    serve(&zero.0, &store, &mover);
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
    let (opens, asks): (Vec<_>, Vec<_>) = handed
        .iter()
        .partition(|(message, _)| message.starts_with("partition-open:"));
    assert_eq!(
        asks.iter()
            .map(|(_, way)| way.as_slice())
            .collect::<Vec<_>>(),
        [&[0][..]],
        "the request, handed on once, to the control group: {handed:?}"
    );
    assert_eq!(
        opens
            .iter()
            .map(|(_, way)| way.as_slice())
            .collect::<Vec<_>>(),
        [&[1][..]],
        "the open, handed on by the mover to group 1 once: {handed:?}"
    );
    blocking(move || drop((mover, store, zero, one, broker, urls, record)));
}
