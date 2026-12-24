//! B1 PR 2, part 4b-iii: the book takes its seat through the ownership
//! record (M2 2.3, 3.3, 4.1, 4.6): its takeover raises to the record's
//! token and mints none, its commits compare lower / equal / higher under
//! the head's lock, and a new timeline re-takes the seat.

use super::*;
use meridian_changes::timeline::Timeline;
use meridian_changes::token::Token;

fn token(epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(Token {
            generation: 1,
            epoch,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    }
}

/// M2 4.1 step 2, 3.2: a takeover raises every head of its group to the
/// record's token and mints none; a token below what the heads hold is
/// refused, nothing written (3.3, lower). Its migrate seeds the seat from
/// the greatest it holds (2.5).
#[test]
fn a_takeover_raises_the_books_heads_to_the_records_token_and_mints_none() {
    let (url, store) = isolated();
    assert_eq!(store.adopt().unwrap(), 1);
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.epoch(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let below: i64 = admin
        .query_one(
            "SELECT count(*) FROM book_partition_head WHERE epoch <> 41",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(below, 0, "every head raised to the token");
    let standby = PostgresStore::connect(&url, 1).unwrap();
    let refused = standby
        .take_over(&token(7))
        .expect_err("a token below the heads'");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(store.head_epoch().unwrap(), 41, "nothing written");
    assert_eq!(store.seed_epochs(1).unwrap(), vec![(0, 41)]);
}

/// M2 3.3: a commit under the head's lock -- lower refused, equal passes,
/// higher raises the head to the writer's token and passes (a head the
/// takeover did not reach). Before, only the exact epoch passed.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_raises_a_head_below_its_writers_token_and_passes() {
    let (url, writer) = blocking(isolated);
    let (bus, writer) = wired_with(writer);
    assert_eq!(blocking(|| writer.take_over(&token(41))).unwrap(), 41);
    blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .execute(
                "UPDATE book_partition_head SET epoch = 30 WHERE partition <> 'control'",
                &[],
            )
            .unwrap();
    });
    open(&bus, &unique("ACC"), &unique("INS")).await;
    let held: Vec<i64> = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .query(
                "SELECT DISTINCT epoch FROM book_partition_head WHERE sequence > 0",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    });
    assert_eq!(held, vec![41], "the head written was raised to the token");
}

/// M2 4.6: a new timeline re-takes the seat through the record before the
/// heads are raised -- to the re-take's token, none minted -- and a re-take
/// refused raises nothing and commits nothing there.
#[test]
fn a_new_timeline_re_takes_the_books_seat_before_the_raise() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("bor-seat-test-retake");
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    meridian_changes::seat::retake_through(
        "bor-seat-test-retake",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    assert!(
        matches!(store.follow_timeline().unwrap(), Timeline::NotRetaken(_)),
        "a re-take refused"
    );
    let held: i64 = admin
        .query_one(
            "SELECT epoch FROM book_partition_head WHERE partition = 'control'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(held, 41, "nothing raised");
    let refused = store
        .head_epoch()
        .expect_err("nothing read there not retaken");
    assert!(refused.to_string().contains("not taken again"), "{refused}");
    meridian_changes::seat::retake_through(
        "bor-seat-test-retake",
        Arc::new(|by: &meridian_changes::TookOver, _: u64| {
            assert_eq!(by.why, meridian_changes::timeline::DATABASE_TIMELINE);
            Ok(Token {
                generation: 1,
                epoch: 50,
            })
        }),
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(50));
    assert_eq!(store.epoch(), 50);
    assert_eq!(store.head_epoch().unwrap(), 50);
    // What M2 section 5 rule 5's bound reads past the bound: the head
    // compared in its statement, both parts, with the token the writer
    // holds; a lower token held sees a higher head, a higher one another.
    use meridian_changes::held::Shown;
    let held = Token {
        generation: 1,
        epoch: 50,
    };
    assert_eq!(store.token(), held);
    let below = Token {
        generation: 1,
        epoch: 49,
    };
    let above = Token {
        generation: 2,
        epoch: 1,
    };
    assert_eq!(
        [held, below, above].map(|token| store.head_shows(token).unwrap()),
        [Shown::Held, Shown::Higher, Shown::Other]
    );
}

/// M2 4.6 (review-b1-pr2 A-F4, B-1): while one connection's look re-takes
/// the seat through the record, every other connection taken on the new
/// timeline waits on that look, and is handed out only once it settled:
/// never at the old epoch before the re-take. Before, only the first
/// connection after the sighting looked, and a second one went on at once.
#[test]
fn a_connection_taken_while_another_re_takes_the_seat_waits_for_the_re_take() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 4)
        .unwrap()
        .retaking_as("bor-seat-test-window");
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    let entered = std::sync::Mutex::new(entered);
    meridian_changes::seat::retake_through(
        "bor-seat-test-window",
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(Token {
                generation: 1,
                epoch: 50,
            })
        }),
    );
    store.timeline_watch().opened("another/00000002");
    std::thread::scope(|scope| {
        let first = scope.spawn(|| store.head_epoch().unwrap());
        in_retake.recv().unwrap();
        let second = scope.spawn(|| store.head_epoch().unwrap());
        std::thread::sleep(std::time::Duration::from_millis(1500));
        let handed_out = second.is_finished();
        release.send(()).unwrap();
        assert!(
            !handed_out,
            "a connection was handed out on the new timeline while the re-take was in flight"
        );
        assert_eq!(first.join().unwrap(), 50);
        assert_eq!(
            second.join().unwrap(),
            50,
            "the second read after the re-take"
        );
    });
}

/// M2 3.2 (review-b1-pr2 A-F2, B-3): a seated writer's raise with no token
/// is refused by name and mints nothing in the book; and a token equal to
/// the heads' is "raised already" only where this writer's own takeover row
/// is there, else refused as fenced.
#[test]
fn a_seated_book_writer_mints_nothing_and_an_equal_token_of_another_is_fenced() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("bor-seat-test-mint");
    meridian_changes::seat::retake_through(
        "bor-seat-test-mint",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("not in this test".to_string())),
    );
    let refused = store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .expect_err("a seated writer's raise with no token");
    assert!(
        refused
            .to_string()
            .contains(meridian_changes::seat::MINTS_NONE),
        "{refused}"
    );
    let by = |member: &str| meridian_changes::TookOver {
        member: member.to_string(),
        ..token(41)
    };
    assert_eq!(store.take_over(&by("writer-a")).unwrap(), 41);
    assert_eq!(
        store.take_over(&by("writer-a")).unwrap(),
        41,
        "its own again"
    );
    let refused = store
        .take_over(&by("writer-b"))
        .expect_err("another writer's token at the epoch held");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
}

/// R4 (review-b1-pr2-r2-a; ruled 2026-12-13): a takeover is a token's, not
/// an epoch's. An epoch a writer adopts at a later generation, recorded by
/// no takeover there, is recorded as its own takeover at that generation,
/// though an earlier generation's takeover holds the same epoch: the two
/// stay two (M2 2.4; decisions/031). Before, the lookup read the epoch
/// alone, found the earlier generation's row and recorded nothing.
#[test]
fn an_epoch_adopted_at_a_later_generation_is_recorded_beside_the_earlier_ones_takeover() {
    use meridian_changes::groups::Groups;
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    drop(migrated);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "UPDATE book_partition_head SET writer_group = 1, epoch = 5, generation = 2
              WHERE partition <> 'control';
             INSERT INTO book_writer_group (writer_group, epoch, origin, generation)
             VALUES (1, 5, 'a test', 2);
             INSERT INTO book_writer_took_over
                (generation, epoch, member, partitions, why, origin, at_ns)
             VALUES (1, 5, 'the earlier one', '{P0}', 'a test', 'a test', 1);",
        )
        .unwrap();
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8);
    assert_eq!(store.adopt().unwrap(), 5);
    let recorded: Vec<(i32, String, i32)> = admin
        .query(
            "SELECT generation, why, coalesce(array_length(partitions, 1), 0)
               FROM book_writer_took_over WHERE epoch = 5 ORDER BY generation",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        recorded,
        vec![
            (1, "a test".to_string(), 1),
            (2, meridian_changes::groups::ASSIGNED.to_string(), 8)
        ],
        "two takeovers at one epoch in two generations stay two"
    );
}

/// R4 (ruled 2026-12-13): the migrate's stamp takes the takeovers' rows
/// with the heads -- no row is left at generation 0 beside a live epoch --
/// and each takeover's record keeps the key it was sent to `~control`
/// under, so none is sent again; only an epoch minted again at a later
/// generation is keyed by its generation too.
#[test]
fn the_stamp_takes_the_takeovers_rows_and_their_records_keep_their_keys() {
    let (url, store) = isolated();
    assert_eq!(store.adopt().unwrap(), 1);
    store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    let keys = |store: &PostgresStore| -> Vec<String> {
        store
            .control_records_owed()
            .unwrap()
            .into_iter()
            .map(|owed| owed.key)
            .filter(|key| key.starts_with("control-record:took-over:"))
            .collect()
    };
    let before = keys(&store);
    assert_eq!(before, vec!["control-record:took-over:2".to_string()]);
    store.stamp_generation(3).unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let stamped: Vec<(i32, i64)> = admin
        .query(
            "SELECT generation, epoch FROM book_writer_took_over ORDER BY 1, 2",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(stamped, vec![(3, 2)], "the takeover's row stamped");
    assert_eq!(keys(&store), before, "sent again under another key");
    // The same epoch answered again at the next generation: another
    // takeover, another record.
    store
        .take_over(&meridian_changes::TookOver {
            token: Some(Token {
                generation: 4,
                epoch: 2,
            }),
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .unwrap();
    assert_eq!(
        keys(&store),
        vec![
            "control-record:took-over:2".to_string(),
            "control-record:took-over:4:2".to_string()
        ]
    );
}

/// R2 (review-b1-pr2-r2-a): a head never written at a later generation --
/// as a restore's stamp leaves one no owner has taken -- is never brought
/// down to an earlier generation's token, whatever its epoch: the earlier
/// writer's batch is refused as fenced and the head is as it was (M2 3.3,
/// 4.7 step 4; restore 5.5, 5.7). Before, "never written above" took it at
/// the writer's own token and the batch committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_head_never_written_at_a_later_generation_is_not_brought_down() {
    use meridian_bor::partition_moves::rebalance;
    use meridian_bor::store::placement_of;
    let (url, migrated) = blocking(isolated);
    let (broker, zero, zero_store, mover) = blocking(|| raised_to_two(&url, 15));
    let (one, one_store) = blocking(|| group_member(&url, &broker, 1, 2, 8));
    let epoch = blocking(|| Store::adopt(one_store.as_ref())).unwrap() as i64;
    blocking(|| rebalance(&zero, zero_store.as_ref(), &mover));
    // P4 is group 1's and never written: stamped one generation up, at an
    // epoch no takeover recorded.
    let stamped: (i64, i32, i64) = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let row = admin
            .query_one(
                "UPDATE book_partition_head SET generation = generation + 1, epoch = $1
                  WHERE partition = 'P4' RETURNING sequence, generation, epoch",
                &[&(epoch + 5)],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    });
    assert_eq!(stamped.0, 0, "P4 was written before the test wrote it");
    let account = (0..)
        .map(|n| unique(&format!("ACC-LATER-{n}")))
        .find(|a| placement_of(a, 8) == "P4")
        .unwrap();
    blocking(|| one_store.place_first(&account, &account)).unwrap();
    let refused = send(
        &one,
        RECORD_OPENING_BALANCE,
        &opening(&account, "INS-AAPL"),
        Some(PERSON),
    )
    .await;
    let held: (i64, i32, i64) = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let row = admin
            .query_one(
                "SELECT sequence, generation, epoch FROM book_partition_head
                  WHERE partition = 'P4'",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    });
    let refused = refused.map(|_| "committed");
    assert_eq!(
        held, stamped,
        "the head was brought down to an earlier generation's token: {refused:?}"
    );
    assert!(
        refused
            .as_ref()
            .is_err_and(|refused| refused.contains(meridian_changes::FENCED)),
        "{refused:?}"
    );
    blocking(move || drop((zero, one, zero_store, one_store, mover, migrated)));
}

/// R9 (review-b1-pr2-r2-a): a raise on a new timeline is adopted whole, the
/// token the raise answered -- never its epoch beside the generation the
/// fence held. A sole writer's raise takes the greatest generation its
/// heads hold: adopted with the fence's own, an earlier one, its next
/// commit was refused as fenced by its own raise.
#[tokio::test(flavor = "multi_thread")]
async fn a_sole_writers_raise_on_a_new_timeline_is_adopted_whole() {
    let (url, writer) = blocking(isolated);
    let (bus, writer) = wired_with(writer);
    assert_eq!(blocking(|| writer.adopt()).unwrap(), 1);
    blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .batch_execute(
                "UPDATE book_partition_head SET generation = 3;
                 UPDATE book_partition_head SET database_identity = 'another/00000001'
                  WHERE partition = 'control';",
            )
            .unwrap();
    });
    assert_eq!(
        blocking(|| writer.follow_timeline()).unwrap(),
        Timeline::Moved(2)
    );
    let committed = send(
        &bus,
        RECORD_OPENING_BALANCE,
        &opening(&unique("ACC"), &unique("INS")),
        Some(PERSON),
    )
    .await
    .map(|_| "committed");
    assert_eq!(
        committed,
        Ok("committed"),
        "its own raise fenced the writer"
    );
}

/// review-245-r6 F2 (debug-245-r7's shape, the book's): the book's writer
/// of a group past the first, a sole member told the record, started on a
/// database its migrate had not stamped. With several groups it raises by
/// itself where it adopts, at the greatest generation its rows hold -- 0
/// before the stamp; the stamp then moved its group's row to the record's
/// generation under it, and its next entry was refused as fenced by its
/// own row. It adopts only once its look finds the stamp
/// ([`PostgresStore::stamped`], what a writer told the record waits on
/// before it adopts), and its entry commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_book_writer_of_a_second_group_raises_by_itself_only_after_the_stamp_and_commits() {
    use meridian_bor::store::placement_of;
    let (url, migrated) = blocking(isolated);
    let broker = Arc::new(GroupsBroker {
        inner: MemoryBackend::new(),
        groups: Default::default(),
        handed: AtomicU64::new(0),
    });
    // The control group's member names each partition's group, as it does
    // before it adopts.
    let (zero, zero_store) = blocking(|| group_member(&url, &broker, 0, 2, 8));
    let (one, one_store) = blocking(|| group_member(&url, &broker, 1, 2, 8));
    let (adopted_before, epoch) = blocking(|| {
        std::thread::scope(|scope| {
            let starting = scope.spawn(|| {
                while !one_store.stamped().unwrap() {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                Store::adopt(one_store.as_ref()).unwrap()
            });
            std::thread::sleep(std::time::Duration::from_millis(700));
            let adopted_before = starting.is_finished();
            // The migrate's stamp, arriving.
            migrated.stamp_generation(3).unwrap();
            (adopted_before, starting.join().unwrap())
        })
    });
    let partition: String = blocking(|| {
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT partition FROM book_partition_head
                  WHERE writer_group = 1 AND partition <> 'control' ORDER BY 1 LIMIT 1",
                &[],
            )
            .unwrap()
            .get(0)
    });
    let account = (0..)
        .map(|n| unique(&format!("ACC-STAMP-{n}")))
        .find(|a| placement_of(a, 8) == partition)
        .unwrap();
    blocking(|| one_store.place_first(&account, &account)).unwrap();
    let committed = send(
        &one,
        RECORD_OPENING_BALANCE,
        &opening(&account, "INS-AAPL"),
        Some(PERSON),
    )
    .await
    .map(|_| "committed");
    assert_eq!(
        committed,
        Ok("committed"),
        "its entry after the stamp is refused by its own group's row"
    );
    assert!(
        !adopted_before,
        "it raised by itself before its rows were stamped"
    );
    let row: (i32, i64) = blocking(|| {
        let row = postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT generation, epoch FROM book_writer_group WHERE writer_group = 1",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1))
    });
    assert_eq!(
        row,
        (3, epoch as i64),
        "its group's row is at the token it raised to, the stamp's generation"
    );
    blocking(move || drop((zero, one, zero_store, one_store, migrated)));
}

/// `token(epoch)` with the group's items as a take answers them, each at
/// its own token (M2 2.3, 4.1 step 1).
fn with_items(epoch: u64, items: &[(&str, u64)]) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        items: items
            .iter()
            .map(|(item, epoch)| meridian_changes::assignment::ItemToken {
                item: item.to_string(),
                assigned: meridian_changes::assignment::Assigned {
                    writer_group: 0,
                    database: Some(0),
                    moving_to: None,
                    token: Token {
                        generation: 1,
                        epoch: *epoch,
                    },
                },
            })
            .collect(),
        ..token(epoch)
    }
}

/// Rows part 3a (M2 2.3, 3.3, 4.1 step 2): two items of one group at
/// different tokens -- one a move raised past the seat's epoch -- are each
/// raised to their own by the takeover, and a commit on the item above the
/// seat compares with that item's token and passes. Before, every head was
/// raised to the seat's token, and the writer held one token.
#[tokio::test(flavor = "multi_thread")]
async fn each_item_is_raised_to_its_own_token_and_a_commit_compares_with_it() {
    let (url, writer) = blocking(isolated);
    let (bus, writer) = wired_with(writer);
    assert_eq!(blocking(|| writer.take_over(&token(41))).unwrap(), 41);
    open(&bus, &unique("ACC"), &unique("INS")).await;
    let written: String = blocking(|| {
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT partition FROM book_partition_head
                  WHERE sequence > 0 AND partition <> 'control'",
                &[],
            )
            .unwrap()
            .get(0)
    });
    let by = with_items(45, &[(written.as_str(), 50), ("control", 45)]);
    assert_eq!(blocking(|| writer.take_over(&by)).unwrap(), 45);
    let heads = || -> Vec<(String, i64)> {
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query(
                "SELECT partition, epoch FROM book_partition_head
                  WHERE epoch <> 45 ORDER BY partition",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    };
    assert_eq!(
        blocking(heads),
        vec![(written.clone(), 50)],
        "the item above the seat at its own token, every other at the seat's"
    );
    // Another account placed in that partition: its head at 50, the
    // writer's token for it 50, so its commit passes there.
    let sequence = || -> i64 {
        postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT sequence FROM book_partition_head WHERE partition = $1",
                &[&written],
            )
            .unwrap()
            .get(0)
    };
    let before = blocking(sequence);
    for _ in 0..64 {
        open(&bus, &unique("ACC"), &unique("INS")).await;
        if blocking(sequence) > before {
            break;
        }
    }
    let after = blocking(sequence);
    assert!(after > before, "a commit passed on {written}: {after}");
    assert_eq!(blocking(heads), vec![(written, 50)]);
}

/// Rows part 3a (M2 2.3): a rebuild compares each head with the writer's
/// token for that item, as a commit does -- an item the record answered
/// above the seat's is rebuilt at its own, not refused as another's.
#[test]
fn a_rebuild_compares_each_head_with_its_items_token() {
    let (_url, writer) = isolated();
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let by = with_items(45, &[("P0", 50)]);
    assert_eq!(writer.take_over(&by).unwrap(), 45);
    writer
        .rebuild()
        .expect("each head at the writer's token for its item");
}

/// M2 3.3, a head first made (DL 2026-12-18 CONSENSUS N1, the store's
/// side): a head row is made only under a generation at or above the
/// greatest any head of its database holds, compared in the statement that
/// makes it. A mover a restore's stop missed, its group's row at an old
/// generation, opens a partition the database had no head for: refused as
/// fenced, the generation it lost to carried and the epoch absent, and no
/// row made. A row already there is not made, and opens as before.
#[test]
fn a_head_is_never_made_under_a_generation_below_its_databases() {
    let (url, store) = isolated();
    let fresh = unique("P-made");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "INSERT INTO book_writer_group (writer_group, epoch, generation) VALUES (1, 5, 1)
               ON CONFLICT (writer_group) DO UPDATE SET epoch = 5, generation = 1;
             UPDATE book_partition_head SET generation = 2, epoch = 3 WHERE partition = 'control'",
        )
        .unwrap();
    let refused = store
        .open_at(&fresh, 0, 1, &[])
        .expect_err("a head made under generation 1 where the database holds 2");
    let words = refused.to_string();
    assert!(words.contains(meridian_changes::FENCED), "{words}");
    assert!(
        words.contains("the partition's generation 2 epoch 0"),
        "the generation it lost to, the epoch absent: {words}"
    );
    let made: i64 = admin
        .query_one(
            "SELECT count(*) FROM book_partition_head WHERE partition = $1",
            &[&fresh],
        )
        .unwrap()
        .get(0);
    assert_eq!(made, 0, "no head made");
    // At the database's generation it is made, at the group's token.
    admin
        .execute(
            "UPDATE book_writer_group SET generation = 2 WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    assert_eq!(store.open_at(&fresh, 0, 1, &[]).unwrap(), 5);
}

/// Two book databases, each migrated with `count` partitions, under one
/// member of one group, the second's sessions bounded by `bound` where one
/// is given (`statement_timeout`, ms): what a silent database is made of.
fn two_book_databases(
    count: u32,
    bound: Option<u32>,
) -> (Vec<Scratch>, meridian_bor::spread::Spread, Scratch) {
    let urls: Vec<Scratch> = (0..2)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(count).unwrap();
            url
        })
        .collect();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            let url = match (d, bound) {
                (1, Some(ms)) => {
                    let joined = if url.contains('?') { '&' } else { '?' };
                    format!("{url}{joined}options=-c%20statement_timeout%3D{ms}")
                }
                _ => url.to_string(),
            };
            Arc::new(
                PostgresStore::connect(&url, 2)
                    .unwrap()
                    .with_partitions(count),
            )
        })
        .collect();
    // Placing and looking its accounts up in the book's record at its
    // seat (M2 4.5).
    let record = super::placing::taken_book_record("bor_seats_two", 1, 2);
    let seated = super::placing::held_now(&record, 0, 1);
    super::placing::through_record(&stores, &record, &seated);
    let spread = meridian_bor::spread::Spread::new(stores, meridian_changes::groups::Groups::one());
    (urls, spread, record)
}

/// `with_items`, each item in the database the record names for it.
fn with_items_in(epoch: u64, items: &[(&str, u32, u64)]) -> meridian_changes::TookOver {
    let mut by = with_items(
        epoch,
        &items
            .iter()
            .map(|(item, _, epoch)| (*item, *epoch))
            .collect::<Vec<_>>(),
    );
    for (held, (_, database, _)) in by.items.iter_mut().zip(items) {
        held.assigned.database = Some(*database);
    }
    by
}

fn epoch_in(url: &str, partition: &str) -> i64 {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT epoch FROM book_partition_head WHERE partition = $1",
            &[&partition],
        )
        .unwrap()
        .get(0)
}

/// Rows part 3b (M2 4.1 step 2, A11): a takeover raises each item in the
/// database the record names for it, one transaction per database, and
/// only there. Before, only the member's home database (and one found
/// ahead of it) was raised, every head there whatever database held the
/// item's data.
#[test]
fn each_item_is_raised_in_the_database_the_record_names_and_only_there() {
    let (urls, spread, _record) = two_book_databases(2, None);
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 50)]);
    assert_eq!(Store::take_over(&spread, &by).unwrap(), 45);
    assert_eq!(epoch_in(&urls[0], "P0"), 45, "P0 raised where it lives");
    assert_eq!(epoch_in(&urls[1], "P1"), 50, "P1 raised where it lives");
    assert!(
        epoch_in(&urls[0], "P1") < 45,
        "P1 not raised in a database the record does not name for it"
    );
    assert!(
        epoch_in(&urls[1], "P0") < 45,
        "P0 not raised in a database the record does not name for it"
    );
}

/// M2 section 5 rule 5, "The grain": in a database the record names for
/// some of its items and not for the control partition, whose head a take
/// leaves as it is there, the bound's head read is of one of those items
/// at the token held for it, above the seat's or not. It never says another
/// holds the seat: that is the seat's own database's to say.
#[test]
fn a_head_read_where_the_control_partition_is_not_is_of_an_item_there() {
    use meridian_changes::held::Shown;
    let (urls, spread, _record) = two_book_databases(2, None);
    let shows = |d: u32| {
        let store = spread.database(d);
        store.head_shows(Store::token(store.as_ref())).unwrap()
    };
    for (seat, item) in [(45, 45), (47, 50)] {
        let by = with_items_in(seat, &[("control", 0, seat), ("P1", 1, item)]);
        assert_eq!(Store::take_over(&spread, &by).unwrap(), seat);
        assert!(epoch_in(&urls[1], "control") < 45, "not raised there");
        assert_eq!([shows(0), shows(1)], [Shown::Held, Shown::Held]);
    }
    // Another holder's raise, at both.
    let raise = |d: usize, partition: &str| {
        postgres::Client::connect(&urls[d], postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE book_partition_head SET epoch = 60 WHERE partition = $1",
                &[&partition],
            )
            .unwrap();
    };
    raise(1, "P1");
    raise(0, "control");
    assert_eq!([shows(0), shows(1)], [Shown::Higher, Shown::Other]);
}

/// T11 and E3 (M2 4.1 step 2, 6.2; DL 2026-12-19, an act needing an item
/// its member has not served): one of a group's databases silent at the
/// raise -- its head table locked past its sessions' bound -- leaves the
/// member serving the others' items. An act needing one of its items is
/// refused UNAVAILABLE naming the item and that database, until the
/// database answers; then the raise commits there and the act goes on.
/// Before (rows part 3b), the whole takeover failed closed: this test
/// replaces the one that asked that,
/// `a_database_silent_at_the_raise_fails_the_takeover_naming_it`.
#[test]
fn a_database_silent_at_the_raise_refuses_its_items_by_name_and_the_rest_are_served() {
    use meridian_bor::store::placement_of;
    let (urls, spread, _record) = two_book_databases(2, Some(1000));
    let placed_in = |partition: &str| loop {
        let account = unique("ACC-silent");
        if placement_of(&account, 2) == partition {
            assert_eq!(
                Store::place_first(&spread, &account, &account).unwrap(),
                partition
            );
            break account;
        }
    };
    // Placed and acted on: placing it is the act's first need of its item.
    let acted_in = |partition: &str| loop {
        let account = unique("ACC-silent");
        if placement_of(&account, 2) == partition {
            break Store::place_first(&spread, &account, &account)
                .and_then(|_| act_once(&spread, &account));
        }
    };
    // P0 written at home once while every database answers, as a running
    // book's partitions are.
    assert!(Store::adopt(&spread).unwrap() > 0);
    act_once(&spread, &placed_in("P0")).expect("every database answers");
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    let started = std::time::Instant::now();
    assert_eq!(
        Store::take_over(&spread, &by).expect("the answering database's items are served"),
        45
    );
    let took = started.elapsed();
    assert!(
        took < std::time::Duration::from_secs(10),
        "answered only after {took:?}"
    );
    act_once(&spread, &placed_in("P0")).expect("P0's database answered: served");
    let refused = acted_in("P1").expect_err("P1's database is silent");
    let words = refused.to_string();
    assert!(
        matches!(refused, meridian_bor::store::StoreError::Unavailable(_)),
        "{refused:?}"
    );
    assert!(
        words.contains("P1") && words.contains("book database 1"),
        "{words}"
    );
    admin.batch_execute("ROLLBACK").unwrap();
    act_once(&spread, &placed_in("P1")).expect("served once its database answers");
    assert_eq!(
        epoch_in(&urls[1], "P1"),
        45,
        "raised where the record names it"
    );
}

/// Rows part 4a (A11; 3c's finding 1): an item the record names is written
/// in the database the record names for it, found without reading any
/// other database's head. With one database silent, a commit on an item not
/// yet settled at home commits where the record names an answering
/// database, and is refused naming the item and the silent database where
/// it names that one; neither waits on the silent database unnamed. Before,
/// the book found each partition by reading every database's head, and a
/// commit at home on one not settled there was refused UNAVAILABLE, the
/// silent database's head read timed out, the item not named.
#[test]
fn a_record_named_item_is_routed_to_its_database_and_a_silent_one_holds_up_no_other() {
    use meridian_bor::store::placement_of;
    let (urls, spread, _record) = two_book_databases(2, Some(1000));
    let placed_in = |partition: &str| loop {
        let account = unique("ACC-routed");
        if placement_of(&account, 2) == partition {
            assert_eq!(
                Store::place_first(&spread, &account, &account).unwrap(),
                partition
            );
            break account;
        }
    };
    assert!(Store::adopt(&spread).unwrap() > 0);
    // Taken while every database answers, and placed where the record
    // names each item; nothing written, so no head yet to find either by.
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    assert_eq!(Store::take_over(&spread, &by).unwrap(), 45);
    let (p0, p1) = (placed_in("P0"), placed_in("P1"));
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(46, &[("P0", 0, 46), ("P1", 1, 46)]);
    assert_eq!(
        Store::take_over(&spread, &by).expect("the answering database's items are served"),
        46
    );
    act_once(&spread, &p0).expect("P0's database, which the record names, answers");
    let refused = act_once(&spread, &p1).expect_err("P1's database is silent");
    let words = refused.to_string();
    assert!(
        words.contains("P1") && words.contains("book database 1"),
        "{words}"
    );
    admin.batch_execute("ROLLBACK").unwrap();
    act_once(&spread, &p1).expect("served once its database answers");
    assert_eq!(
        epoch_in(&urls[1], "P1"),
        46,
        "written where the record names it"
    );
}

/// Rows part 4a (3c's finding 2): a partition found by its heads -- no
/// record names it -- is not settled where a head read failed. Its head
/// further on in database 1, that database silent: routed home for now,
/// and found in database 1 once it answers. Before, the failed read was
/// skipped and home settled for good, so a write to it went on at home
/// while its head was further on in database 1: a split chain, but for
/// the commit's own look at the other heads.
#[test]
fn a_silent_head_read_settles_nothing() {
    let (urls, spread, _record) = two_book_databases(2, None);
    let mut one = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    one.execute(
        "UPDATE book_partition_head SET sequence = 5, writer_group = 0 WHERE partition = 'P1'",
        &[],
    )
    .unwrap();
    assert_eq!(spread.of("P1"), 1, "found where its head is furthest on");
    let (urls, spread, _record) = two_book_databases(2, Some(1000));
    let mut one = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    one.execute(
        "UPDATE book_partition_head SET sequence = 5, writer_group = 0 WHERE partition = 'P1'",
        &[],
    )
    .unwrap();
    one.batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    assert_eq!(spread.of("P1"), 0, "database 1 silent: home, for now");
    one.batch_execute("ROLLBACK").unwrap();
    assert_eq!(
        spread.of("P1"),
        1,
        "found where its head is once database 1 answers"
    );
}

/// One act on a new account by `writer`, as the shared suite's book hook
/// acts: an attribute set. The store's error, said, when refused.
fn act_once_said(writer: &PostgresStore) -> Result<(), String> {
    act_once(writer, &unique("ACC-item")).map_err(|refused| refused.to_string())
}

/// One act on `account` by `writer`: an attribute set.
pub(super) fn act_once(
    writer: &dyn Store,
    account: &str,
) -> Result<(), meridian_bor::store::StoreError> {
    use meridian_bor::decide::{set_attribute, Context};
    use meridian_bor::store::Decided;
    let account = account.to_string();
    let request = SetAccountAttributeRequest {
        account_id: account.clone(),
        attribute: Some(set_account_attribute_request::Attribute::WaitsForCompliance(false)),
        reason: "an item's token".into(),
        idempotency_key: String::new(),
    };
    let now = meridian_changes::now_ns();
    let ctx = Context {
        acting_for: PERSON.into(),
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    Store::act(
        writer,
        &account,
        "",
        &format!("{account}-key"),
        &request.encode_to_vec(),
        &mut |book, head| {
            let made = set_attribute(book, head, &ctx, &request)?;
            Ok(Decided {
                entry: made.entry,
                book: made.book,
                changes: made.changes,
                reply: Vec::new(),
            })
        },
    )
    .map(|_| ())
}

/// T17 per item (M2 2.3, 3.3; rows part 3b): an item the record answered
/// above the seat's token compares with its own, both ways. Equal passes; a
/// head below it -- one its take did not reach -- is raised to the item's
/// token and passes (higher); a take at a later generation, its epoch below
/// both, fences it (an old generation). Before, the higher case was refused:
/// a head is raised only to the group's own epoch, the seat's, never to an
/// item's above it.
#[test]
fn an_items_own_token_compares_equal_higher_and_by_generation() {
    let (url, writer) = isolated();
    assert_eq!(writer.adopt().unwrap(), 1);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let partitions: Vec<String> = admin
        .query(
            "SELECT partition FROM book_partition_head WHERE partition <> 'control'",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let items: Vec<(&str, u64)> = partitions.iter().map(|p| (p.as_str(), 50)).collect();
    assert_eq!(writer.take_over(&with_items(45, &items)).unwrap(), 45);
    act_once_said(&writer).expect("equal: the item's own token");
    admin
        .execute(
            "UPDATE book_partition_head SET epoch = 40 WHERE partition <> 'control'",
            &[],
        )
        .unwrap();
    act_once_said(&writer).expect("higher: a head below the item's token is raised to it");
    let held: Vec<i64> = admin
        .query(
            "SELECT DISTINCT epoch FROM book_partition_head
              WHERE partition <> 'control' AND sequence > 0",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        held,
        vec![50],
        "the head written raised to the item's token"
    );
    let later = meridian_changes::TookOver {
        token: Some(Token {
            generation: 2,
            epoch: 1,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    };
    assert_eq!(
        PostgresStore::connect(&url, 1)
            .unwrap()
            .take_over(&later)
            .unwrap(),
        1
    );
    let refused = act_once_said(&writer).expect_err("an old generation");
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
}

/// T26 per item (M2 4.6, 2.3; rows part 3b): an item the record answered
/// above the seat's token, on a new database timeline, is raised with the
/// rest to the re-take's fresh token -- the greatest minted, above every
/// item's -- and the writer's commits on it pass under that token, not the
/// item's old one.
#[test]
fn a_re_take_on_a_new_timeline_raises_an_item_above_the_seat_to_its_token() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("bor-seat-test-retake-item");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let partitions: Vec<String> = admin
        .query(
            "SELECT partition FROM book_partition_head WHERE partition <> 'control'",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let items: Vec<(&str, u64)> = partitions.iter().map(|p| (p.as_str(), 50)).collect();
    assert_eq!(store.take_over(&with_items(45, &items)).unwrap(), 45);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    meridian_changes::seat::retake_through(
        "bor-seat-test-retake-item",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Ok(Token {
                generation: 1,
                epoch: 60,
            })
        }),
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(store.epoch(), 60);
    act_once_said(&store).expect("a commit under the re-take's token");
    let below: i64 = admin
        .query_one(
            "SELECT count(*) FROM book_partition_head WHERE epoch <> 60",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(below, 0, "every head at the re-take's token");
}

/// Each head's (partition, sequence, epoch, state), the control's left out.
fn heads_held(admin: &mut postgres::Client) -> Vec<(String, i64, i64, String)> {
    admin
        .query(
            "SELECT partition, sequence, epoch, state FROM book_partition_head
              WHERE partition <> 'control' ORDER BY partition",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// M2 3.3, 4.2 step 2 (rows part 4b): a head a move let go (state
/// `let-go`) admits nothing, whatever token is presented. At its writer's
/// own token (equal) and below it (the writer's higher) the commit is
/// refused, nothing written and the head not raised; it keeps the token it
/// was let go under. Before, a head let go was an epoch of -1 (a pointer),
/// and a head at a writer's epoch was let go by nothing.
#[test]
fn a_let_go_head_admits_nothing_at_an_equal_or_a_higher_token() {
    use meridian_bor::store::StoreError;
    let (url, writer) = isolated();
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(45)).unwrap(), 45);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition <> 'control'",
            &[],
        )
        .unwrap();
    let account = unique("ACC-let-go");
    let before = heads_held(&mut admin);
    let refused = act_once(&*writer, &account).expect_err("equal: a let-go head");
    assert!(matches!(refused, StoreError::Held(_)), "{refused}");
    assert_eq!(heads_held(&mut admin), before, "nothing written");
    admin
        .execute(
            "UPDATE book_partition_head SET epoch = 40 WHERE partition <> 'control'",
            &[],
        )
        .unwrap();
    let before = heads_held(&mut admin);
    let refused = act_once(&*writer, &account).expect_err("higher: a let-go head");
    assert!(matches!(refused, StoreError::Held(_)), "{refused}");
    assert_eq!(
        heads_held(&mut admin),
        before,
        "nothing written, and the let-go head not raised to the writer's token"
    );
    assert!(before
        .iter()
        .all(|(_, _, epoch, state)| *epoch == 40 && state == "let-go"));
}

/// M2 4.1 step 2; 3.3 (DL 2026-12-20, rows 5f's stopped questions, A): a
/// takeover through the record stamps each let-go head the record gives
/// its group in this database to its item's token, let go still. One the
/// record names in another database, and one the take answered nothing
/// of, are left as they are. Before, the raise passed over every let-go
/// head: it stayed below the take's token, and an open under a token
/// before the take's was admitted after it.
#[test]
fn a_takeover_stamps_each_let_go_head_the_record_gives_it_here_to_its_items_token_and_opens_none() {
    let (url, writer) = isolated();
    writer.make_partitions(4).unwrap();
    writer.adopt().unwrap();
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition IN ('P0', 'P1', 'P2')",
            &[],
        )
        .unwrap();
    let by = with_items_in(45, &[("P0", 0, 50), ("P1", 1, 50), ("P3", 0, 45)]);
    assert_eq!(writer.take_over(&by).unwrap(), 45);
    let heads: Vec<(String, i64, String)> = heads_held(&mut admin)
        .into_iter()
        .map(|(partition, _, epoch, state)| (partition, epoch, state))
        .collect();
    let said = |partition: &str, epoch: i64, state: &str| {
        (partition.to_string(), epoch, state.to_string())
    };
    assert_eq!(
        heads,
        [
            said("P0", 50, "let-go"),
            said("P1", 41, "let-go"),
            said("P2", 41, "let-go"),
            said("P3", 45, "open"),
        ],
        "P0 the record gives it here; P1 it names elsewhere; P2 the take answered nothing of"
    );
    // A let-go head not among the take's items is left as it is, though
    // its row names this group and the open heads are listed by the row
    // (DL 2026-12-20, rows 5h's questions, 2): the stamp goes by the
    // take's own answer alone, never the head's `writer_group`.
    let named: Option<i32> = admin
        .query_one(
            "SELECT writer_group FROM book_partition_head WHERE partition = 'P2'",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        named.is_none_or(|group| group == 0),
        "P2's row names this writer's group, or none: {named:?}"
    );
    assert_eq!(
        heads[2],
        said("P2", 41, "let-go"),
        "a let-go head not among the take's items is left as it is"
    );
}

/// M2 3.3, lower; 4.2, Abort (DL 2026-12-20, rows 5h's questions, 2): a
/// head let go, its group's seat then taken, is not reopened under the
/// token it held before the take -- an abort's reopen by a mover that
/// read the record before the take: refused as fenced, let go still at
/// the take's token. (Red before the take stamped let-go heads, at
/// 77dd8676, by reading: the head stayed at 41 and the reopen's compare
/// passed.)
#[test]
fn a_reopen_of_a_let_go_head_under_a_token_before_its_groups_take_is_refused_as_fenced() {
    let (url, writer) = isolated();
    writer.make_partitions(2).unwrap();
    writer.adopt().unwrap();
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = 'P0'",
            &[],
        )
        .unwrap();
    let by = with_items(50, &[("P0", 50), ("P1", 50)]);
    assert_eq!(writer.take_over(&by).unwrap(), 50);
    let reopened = writer.reopen_let_go(
        "P0",
        0,
        Token {
            generation: 1,
            epoch: 44,
        },
    );
    assert!(
        matches!(reopened, Err(meridian_bor::store::StoreError::Fenced(_))),
        "the reopen under a token before the take's was not refused as fenced: {reopened:?}"
    );
    let heads: Vec<(i64, String)> = heads_held(&mut admin)
        .into_iter()
        .map(|(_, _, epoch, state)| (epoch, state))
        .collect();
    assert_eq!(
        heads,
        [(50, "let-go".to_string()), (50, "open".to_string())],
        "P0 let go still, at the take's token"
    );
}

/// The re-review of b496c411, finding 2 (and the review of 6ff9564e,
/// finding 3), kept at the store for the open no record gives a token (DL
/// 2026-12-20, rows 5h's questions, 4): a mover whose writer took no seat
/// through the record opens a partition at its target group's own epoch
/// here (`open_at`), read with that group's row held. Frozen there
/// (`book.open.epoch`), it holds no takeover in the database past the
/// open's bound: that group's takeover waits for the row with the control
/// head held, another group's waits behind it for the control head, the
/// database ends the open's session once it has been idle in its
/// transaction for the bound, and both go on. The open then fails, and
/// the head is as it was. The opener is frozen for eight seconds or until
/// both takeovers have ended.
#[test]
fn an_open_at_its_groups_own_epoch_frozen_with_that_groups_row_held_holds_no_takeover_past_the_opens_bound(
) {
    use meridian_changes::moves::points;
    const FROZEN: std::time::Duration = std::time::Duration::from_secs(8);
    const PARTITION: &str = "P3";
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let (ones, zeros, mover) = (
        store_of(&url, 1, 2),
        store_of(&url, 0, 2),
        store_of(&url, 0, 2),
    );
    // Each group's epoch here: group 1's in its own row.
    takes_over(&zeros)().expect("group 0's first takeover");
    takes_over(&ones)().expect("group 1's first takeover");
    let before = mover.tip(PARTITION).unwrap().expect("a head");
    type Took = std::thread::JoinHandle<Result<u64, String>>;
    type Frozen = Arc<std::sync::Mutex<Option<(Took, Took, std::time::Duration)>>>;
    let frozen: Frozen = Default::default();
    points::arm("book.open.epoch", PARTITION, {
        let (frozen, url) = (Arc::clone(&frozen), url.to_string());
        let (ones, zeros) = (Arc::clone(&ones), Arc::clone(&zeros));
        Arc::new(move |_| {
            // Group 1's takeover waits for its row, which the open holds.
            let ones = std::thread::spawn(takes_over(&ones));
            let waits = lock_waits(&url, |waits| waits >= 1 || ones.is_finished());
            if waits < 1 || ones.is_finished() {
                return Err("group 1's takeover did not wait for the open".into());
            }
            // Group 0's, behind it.
            let began = std::time::Instant::now();
            let zeros = std::thread::spawn(takes_over(&zeros));
            while !(ones.is_finished() && zeros.is_finished()) && began.elapsed() < FROZEN {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            *frozen.lock().unwrap() = Some((ones, zeros, began.elapsed()));
            Ok(())
        })
    });
    let opened = mover.open_at(PARTITION, before.head, 1, &before.head_digest);
    points::disarm("book.open.epoch", PARTITION);
    let (ones_took, zeros_took, waited) = frozen
        .lock()
        .unwrap()
        .take()
        .expect("the open was frozen with group 1's row held, and group 1's takeover waited");
    let (ones_took, zeros_took) = (ones_took.join().unwrap(), zeros_took.join().unwrap());
    // The open's bound, one second idle, and three quarters of a second
    // for the two takeovers after it.
    assert!(
        waited < std::time::Duration::from_millis(1_750),
        "group 0's takeover, behind group 1's, ended within the open's bound of a mover frozen \
         at its open: {waited:?} ({zeros_took:?}, {ones_took:?})"
    );
    ones_took.expect("group 1's takeover");
    zeros_took.expect("group 0's takeover");
    assert!(
        opened.is_err(),
        "the open failed, its session ended: {opened:?}"
    );
    let after = mover.tip(PARTITION).unwrap().expect("a head");
    assert_eq!(
        (after.writer_group, after.let_go, after.head),
        (before.writer_group, before.let_go, before.head),
        "the head as it was: {after:?}"
    );
}

/// Guard (M2 3.3: a token only grows): a let-go head held above the token
/// the take answered for it -- the other side's fence at a later token --
/// is never brought down by the takeover.
#[test]
fn a_takeover_never_brings_down_a_let_go_head_held_above_its_items_token() {
    let (url, writer) = isolated();
    writer.make_partitions(2).unwrap();
    writer.adopt().unwrap();
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET state = 'let-go', epoch = 60 WHERE partition = 'P0'",
            &[],
        )
        .unwrap();
    let by = with_items(50, &[("P0", 50), ("P1", 50)]);
    assert_eq!(writer.take_over(&by).unwrap(), 50);
    let heads: Vec<(i64, String)> = heads_held(&mut admin)
        .into_iter()
        .map(|(_, _, epoch, state)| (epoch, state))
        .collect();
    assert_eq!(
        heads,
        [(60, "let-go".to_string()), (50, "open".to_string())],
        "P0 kept above the take's token, let go; P1 raised"
    );
}

/// Guard: a takeover with no token (a sole member's, no seat through the
/// record) mints its epoch and raises its open heads as
/// before, and leaves a let-go head as it is.
#[test]
fn a_takeover_with_no_token_leaves_a_let_go_head_as_it_is() {
    let (url, writer) = isolated();
    writer.make_partitions(2).unwrap();
    writer.adopt().unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = 'P0'",
            &[],
        )
        .unwrap();
    let before = heads_held(&mut admin);
    let raised = writer
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap() as i64;
    let after = heads_held(&mut admin);
    assert_eq!(after[0], before[0], "the let-go head, as it was");
    assert!(raised > before[0].2, "{raised} {before:?}");
    assert_eq!(
        (after[1].2, after[1].3.as_str()),
        (raised, "open"),
        "{after:?}"
    );
}

/// The read of the heads for the ownership record's seed refuses a server
/// in recovery, asked in the read's own snapshot, in words the migrate's
/// wait makes again: a standby that has not caught up answered epochs
/// below the primary's, and the seed was made from them. A standby is
/// stood in for here by a function of the server's name in the test's own
/// schema, looked in before `pg_catalog` by the second store's sessions.
#[test]
fn the_seeds_read_refuses_a_server_in_recovery() {
    let (url, store) = isolated();
    store
        .seed_held(1, 0, 1)
        .expect("a primary's heads are read");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let schema: String = admin
        .query_one("SELECT current_schema()::text", &[])
        .unwrap()
        .get(0);
    admin
        .batch_execute(
            "CREATE FUNCTION pg_is_in_recovery() RETURNS boolean LANGUAGE sql AS 'SELECT true'",
        )
        .unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let standby = PostgresStore::connect(
        &format!(
            "{}{separator}options=-c%20search_path%3D{schema},pg_catalog",
            &*url
        ),
        1,
    )
    .unwrap();
    let refused = match standby.seed_held(1, 0, 1) {
        Ok(_) => panic!("the heads were read on a server in recovery"),
        Err(refused) => refused.to_string(),
    };
    assert!(
        refused.contains("the database system is in recovery mode"),
        "not in words the migrate's wait makes again: {refused}"
    );
}

/// A read refused on a standby is made on another session at the next
/// attempt, so it reaches the primary once the wait has found it. The
/// store's pool kept the session that was refused: alive, it was handed
/// out again to every attempt, and a migrate whose pool had reconnected to
/// a primary just demoted was refused until its bound ran out, the primary
/// answering beside it. The read now takes a session its caller makes for
/// the attempt. The stand-in answers "in recovery" to the session a store's
/// pool held when it was opened, and to no other.
#[test]
fn a_seeds_read_refused_on_a_standby_is_made_on_another_session() {
    let (url, _primary) = isolated();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let schema: String = admin
        .query_one("SELECT current_schema()::text", &[])
        .unwrap()
        .get(0);
    admin
        .batch_execute(
            "CREATE TABLE seed_standby (pid integer NOT NULL);
             CREATE FUNCTION pg_is_in_recovery() RETURNS boolean LANGUAGE sql STABLE AS
               'SELECT EXISTS (SELECT 1 FROM seed_standby WHERE pid = pg_backend_pid())'",
        )
        .unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let standby = format!(
        "{}{separator}application_name=seed-standby-read&options=-c%20search_path%3D{schema},pg_catalog",
        &*url
    );
    let store = PostgresStore::connect(&standby, 1).unwrap();
    let held = admin
        .execute(
            "INSERT INTO seed_standby
             SELECT pid FROM pg_stat_activity
              WHERE application_name = 'seed-standby-read' AND datname = current_database()",
            &[],
        )
        .unwrap();
    assert_eq!(held, 1, "the store's one session");
    assert!(
        store.seed_held(1, 0, 1).is_err(),
        "the session the pool held is not the standby's"
    );
    let read = (0..2).any(|_| {
        let mut session = postgres::Client::connect(&standby, postgres::NoTls).unwrap();
        PostgresStore::seed_held_on(&mut session, 1, 0, 1).is_ok()
    });
    assert!(
        read,
        "a read on a session of its own was refused as the pool's was"
    );
}
