//! B1 PR 2, part 4b-ii: the lake's takeover, as one of the stores that hold
//! a seat in the ownership record (M2 2.1, 3.3, 4.1).

use super::*;
use meridian_changes::groups::Groups;

/// The key a dataset's batch takes its lock under, as the lake hashes it
/// (FNV-1a in the dataset locks' space): what another database's writer of
/// the same dataset holds on the same server.
fn dataset_lock(dataset: &str) -> i64 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in dataset.bytes() {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    0x6c61_6b65_0000_0000_u64 as i64 | i64::from(hash)
}

/// B12: a takeover ends its own group's deposed writer's sessions in its own
/// database alone. A session of another database on the same server holding
/// a dataset lock under the same key -- another lake's writer, or another
/// of this lake's databases (section 6.4) -- is never ended: advisory locks
/// are keyed per database, and the book's filter is by database too.
#[test]
fn b12_a_takeover_never_ends_a_session_of_another_database_holding_the_same_key() {
    clocked();
    let urls = two_databases();
    let dataset = loop {
        let dataset = unique("coinbase-1:daily");
        if meridian_changes::groups::owner(&dataset, 2) == 0 {
            break dataset;
        }
    };
    let writer = PostgresStore::connect(&urls[0], 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    writer
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    writer
        .record(
            &dataset,
            vec![close(&dataset, "a", &unique("LCL-BTC"), "2026-10-01", 1)],
            10,
        )
        .unwrap();
    // A session of the other database, holding the same dataset's key.
    let mut other = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    other
        .execute("SELECT pg_advisory_lock($1)", &[&dataset_lock(&dataset)])
        .unwrap();
    let standby = PostgresStore::connect(&urls[0], 1)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    standby
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    assert!(
        other.query_one("SELECT 1", &[]).is_ok(),
        "the takeover ended a session of another database"
    );
}

pub(super) fn token(epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(meridian_changes::token::Token {
            generation: 1,
            epoch,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    }
}

/// B1 PR 2, part 4b-iii (M2 4.1 step 2, 3.2, 3.3): the lake's takeover
/// raises the control head and its ranges to the record's token and mints
/// none; a token below what they hold is refused, nothing written; a batch
/// on a range below the writer's token raises it and commits (higher), where
/// before only the exact epoch passed. Its migrate seeds the seat from the
/// greatest it holds (2.5).
#[test]
fn the_lakes_takeover_and_commits_go_by_the_records_token() {
    let (url, writer) = isolated("lake-seat-token");
    let dataset = unique("coinbase-1:daily");
    let subject = unique("LCL-BTC");
    assert_eq!(writer.adopt().unwrap(), 1);
    writer
        .record(
            &dataset,
            vec![close(&dataset, "a", &subject, "2026-10-01", 1)],
            10,
        )
        .unwrap();
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    assert_eq!(writer.epoch(), 41);
    let standby = PostgresStore::connect(&url, 1).unwrap();
    let refused = standby
        .take_over(&token(7))
        .expect_err("a token below the heads'");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET epoch = 30 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    writer
        .record(
            &dataset,
            vec![close(&dataset, "b", &subject, "2026-10-02", 2)],
            20,
        )
        .expect("a range below the writer's token is raised, and the batch commits");
    let held: i64 = admin
        .query_one(
            "SELECT epoch FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .get(0);
    assert_eq!(held, 41);
    assert_eq!(writer.seed_epochs(1).unwrap(), vec![(0, 41)]);
}

/// M2 4.6: a new timeline re-takes the lake's seat through the record
/// before the raise -- to the re-take's token, none minted -- and a re-take
/// refused raises nothing.
#[test]
fn a_new_timeline_re_takes_the_lakes_seat_before_the_raise() {
    use meridian_changes::timeline::Timeline;
    let (url, migrated) = isolated("lake-seat-retake");
    drop(migrated);
    let writer = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("lake-seat-test-retake");
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    assert_eq!(writer.follow_timeline().unwrap(), Timeline::Same);
    writer.known_by("another/00000001");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_change_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    meridian_changes::seat::retake_through(
        "lake-seat-test-retake",
        std::sync::Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    assert!(
        matches!(writer.follow_timeline().unwrap(), Timeline::NotRetaken(_)),
        "a re-take refused"
    );
    let held: i64 = admin
        .query_one(
            "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(held, 41, "nothing raised");
    let refused = writer
        .head_epoch()
        .expect_err("nothing read there not retaken");
    assert!(refused.to_string().contains("not taken again"), "{refused}");
    meridian_changes::seat::retake_through(
        "lake-seat-test-retake",
        std::sync::Arc::new(|by: &meridian_changes::TookOver, _: u64| {
            assert_eq!(by.why, meridian_changes::timeline::DATABASE_TIMELINE);
            Ok(meridian_changes::token::Token {
                generation: 1,
                epoch: 50,
            }
            .into())
        }),
    );
    assert_eq!(writer.follow_timeline().unwrap(), Timeline::Moved(50));
    assert_eq!(writer.epoch(), 50);
    // What M2 section 5 rule 5's bound reads past the bound: the head
    // compared in its statement, both parts, with the token the writer
    // holds; a lower token held sees a higher head, a higher one another.
    use meridian_changes::held::Shown;
    let held = meridian_changes::token::Token {
        generation: 1,
        epoch: 50,
    };
    assert_eq!(writer.token(), held);
    let below = meridian_changes::token::Token {
        generation: 1,
        epoch: 49,
    };
    let above = meridian_changes::token::Token {
        generation: 2,
        epoch: 1,
    };
    assert_eq!(
        [held, below, above].map(|token| writer.head_shows(token).unwrap()),
        [Shown::Held, Shown::Higher, Shown::Other]
    );
}

/// M2 4.6 (review-b1-pr2 A-F4, B-1): while one connection's look re-takes
/// the lake's seat through the record, every other connection taken on the
/// new timeline waits on that look, and is handed out only once it settled.
#[test]
fn a_connection_taken_while_another_re_takes_the_lakes_seat_waits_for_the_re_take() {
    use meridian_changes::timeline::Timeline;
    let (url, migrated) = isolated("lake-seat-window");
    drop(migrated);
    let writer = PostgresStore::connect(&url, 4)
        .unwrap()
        .retaking_as("lake-seat-test-window");
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    assert_eq!(writer.follow_timeline().unwrap(), Timeline::Same);
    writer.known_by("another/00000001");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_change_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, released) = (
        std::sync::Mutex::new(entered),
        std::sync::Mutex::new(released),
    );
    meridian_changes::seat::retake_through(
        "lake-seat-test-window",
        std::sync::Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(meridian_changes::token::Token {
                generation: 1,
                epoch: 50,
            }
            .into())
        }),
    );
    writer.timeline_watch().opened("another/00000002");
    std::thread::scope(|scope| {
        let first = scope.spawn(|| writer.head_epoch().unwrap());
        in_retake.recv().unwrap();
        let second = scope.spawn(|| writer.head_epoch().unwrap());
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
/// is refused by name and mints nothing in the lake; and a token equal to
/// the heads' is "raised already" only where this writer's own takeover row
/// is there, else refused as fenced.
#[test]
fn a_seated_lake_writer_mints_nothing_and_an_equal_token_of_another_is_fenced() {
    let (url, migrated) = isolated("lake-seat-mint");
    drop(migrated);
    let writer = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("lake-seat-test-mint");
    meridian_changes::seat::retake_through(
        "lake-seat-test-mint",
        std::sync::Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("not in this test".to_string())
        }),
    );
    let refused = writer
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
    assert_eq!(writer.take_over(&by("writer-a")).unwrap(), 41);
    assert_eq!(
        writer.take_over(&by("writer-a")).unwrap(),
        41,
        "its own again"
    );
    // Another writer's process, with a store of its own.
    let refused = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("lake-seat-test-mint")
        .take_over(&by("writer-b"))
        .expect_err("another writer's token at the epoch held");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
}

/// M2 3.3 (review-b1-pr2 B-4): a head let go by a move (state `let-go`)
/// admits nothing: retention over a dataset holding one leaves it let go,
/// at the token it keeps. Before (a pointer, epoch -1), its compare read -1
/// as 0 and raised it to the writer's epoch, opening the range in a second
/// database.
#[test]
fn retention_never_raises_a_pointer_to_the_writers_epoch() {
    use meridian_lake::Store as _;
    let (url, migrated) = isolated("lake-seat-pointer");
    drop(migrated);
    let writer = PostgresStore::connect(&url, 2).unwrap();
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let dataset = "pointer-1:daily";
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "INSERT INTO lake_partition (dataset, head, epoch, writer_group, state)
             VALUES ($1, 0, 7, 0, 'let-go')",
            &[&dataset],
        )
        .unwrap();
    writer
        .remove_before(dataset, 2_000, "retention", 3_000)
        .expect("retention over a dataset holding a range let go");
    let row = admin
        .query_one(
            "SELECT epoch, state FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    assert_eq!(
        (row.get::<_, i64>(0), row.get::<_, String>(1)),
        (7, "let-go".to_string()),
        "the range let go was raised to the writer's epoch, or opened"
    );
}

/// A split's children are made at the parent's token as compared, both
/// parts (review-b1-pr2-r2 R1; M2 3.3, 4.1 E1): never at generation 0 with
/// a live epoch, which a deposed writer of the same group, at an earlier
/// epoch of the parent's generation, would be above and raise.
#[test]
fn a_splits_children_take_the_parents_generation_with_its_epoch() {
    let (url, writer) = isolated("lake-split-generation");
    let dataset = unique("coinbase-1:live");
    assert_eq!(writer.adopt().unwrap(), 1);
    let at = |epoch| meridian_changes::TookOver {
        token: Some(meridian_changes::token::Token {
            generation: 3,
            epoch,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    };
    assert_eq!(writer.take_over(&at(5)).unwrap(), 5);
    writer
        .record(
            &dataset,
            vec![close(&dataset, "a", &unique("LCL-BTC"), "2026-10-01", 1)],
            10,
        )
        .unwrap();
    // The deposed writer of the same group, still at (3, 5).
    let deposed = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(deposed.adopt().unwrap(), 5);
    let successor = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(successor.take_over(&at(7)).unwrap(), 7);
    let split = successor
        .split_partition(&dataset, "admin-1", "a busy dataset", 20)
        .unwrap();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let held: Vec<(i32, i64)> = client
        .query(
            "SELECT generation, epoch FROM lake_partition WHERE parent = $1 ORDER BY dataset",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(held, vec![(3, 7), (3, 7)], "{:?}", split.children);
    // The deposed writer commits on neither child.
    for key in ["b", "c", "d", "e"] {
        let refused = deposed
            .record(
                &dataset,
                vec![close(&dataset, key, &unique("LCL-BTC"), "2026-10-02", 2)],
                30,
            )
            .expect_err("a deposed writer's batch on a child");
        assert!(
            refused.to_string().contains(meridian_changes::FENCED),
            "{refused}"
        );
    }
}

/// Group 1 of two, leading database 1 of two, its own row there at
/// `(generation, epoch)`: adopted at its start.
fn leading_database_one(urls: &[Scratch], generation: i32, epoch: i64) -> PostgresStore {
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .execute(
            &format!(
                "INSERT INTO lake_writer_group
                    (writer_group, epoch, origin, generation, database_identity)
                 VALUES (1, $1, 'a test', $2, {})
                 ON CONFLICT (writer_group)
                 DO UPDATE SET epoch = EXCLUDED.epoch, generation = EXCLUDED.generation,
                               database_identity = EXCLUDED.database_identity",
                meridian_changes::timeline::IDENTITY
            ),
            &[&epoch, &generation],
        )
        .unwrap();
    PostgresStore::connect(&urls[1], 2)
        .unwrap()
        .with_groups(meridian_changes::groups::Groups::new(1, 2).unwrap())
        .with_databases(2)
        .in_database(1)
}

/// R3 (review-b1-pr2-r2-a): the leader's raise of its database's control
/// head on each look compares tokens, generation then epoch, as its
/// takeover's does. A deposed leader at an earlier generation and a higher
/// epoch raises nothing: the head stays the token the record answered its
/// successor (M2 2.3, 3.3). Before, the epoch alone was compared, and the
/// head became (g + 1, 9), a token nobody was given.
#[test]
fn a_deposed_leaders_look_never_raises_its_databases_control_head_past_a_later_generation() {
    let urls = two_databases();
    let deposed = leading_database_one(&urls, 1, 9);
    assert_eq!(deposed.adopt().unwrap(), 9);
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    // Its successor's takeover, after a raise of the generation: (2, 2).
    admin
        .execute(
            "UPDATE lake_change_head SET generation = 2, epoch = 2 WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let found = deposed.follow_timeline().unwrap();
    let row = admin
        .query_one(
            "SELECT generation, epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    assert_eq!(
        (row.get::<_, i32>(0), row.get::<_, i64>(1)),
        (2, 2),
        "a deposed leader's look wrote the control head: {found:?}"
    );
}

/// R4 (review-b1-pr2-r2-a; ruled 2026-12-13): an epoch a writer adopts at
/// a later generation, recorded by no takeover there, is recorded as its
/// own at that generation, though an earlier generation's takeover holds
/// the same epoch: the two stay two (M2 2.4; decisions/031). Before, the
/// lookup read the epoch alone and recorded nothing.
#[test]
fn an_epoch_the_lake_adopts_at_a_later_generation_is_recorded_beside_the_earlier_ones_takeover() {
    let urls = two_databases();
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .execute(
            "INSERT INTO lake_writer_took_over
                (generation, epoch, member, partitions, why, origin, at_ns)
             VALUES (1, 9, 'the earlier one', '{}', 'a test', 'a test', 1)",
            &[],
        )
        .unwrap();
    let writer = leading_database_one(&urls, 2, 9);
    assert_eq!(writer.adopt().unwrap(), 9);
    let recorded: Vec<(i32, String)> = admin
        .query(
            "SELECT generation, why FROM lake_writer_took_over WHERE epoch = 9
              ORDER BY generation",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        recorded,
        vec![
            (1, "a test".to_string()),
            (2, meridian_changes::groups::ASSIGNED.to_string())
        ],
        "two takeovers at one epoch in two generations stay two"
    );
}

/// R4 (ruled 2026-12-13): the migrate's stamp takes the takeovers' rows
/// with the heads, so none is left at generation 0 beside a live epoch.
#[test]
fn the_lakes_stamp_takes_the_takeovers_rows() {
    let (url, writer) = isolated("lake-stamp-took-over");
    assert_eq!(writer.adopt().unwrap(), 1);
    writer
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    writer.stamp_generation(3).unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let stamped: Vec<(i32, i64)> = admin
        .query(
            "SELECT generation, epoch FROM lake_writer_took_over ORDER BY 1, 2",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(stamped, vec![(3, 2)], "the takeover's row stamped");
}

/// The CTO's condition 4 on the stamp race's fix (2026-12-13; M2 2.5, 3.1):
/// once the migrate has stamped the record's generation, a writer's start,
/// a sole member's raise, a batch on a new range and a move each inherit
/// it -- none leaves a row at generation 0, which a writer waiting for the
/// stamp ([`PostgresStore::stamped`]) could then adopt from.
#[test]
fn after_the_stamp_a_start_a_sole_raise_and_a_move_leave_no_row_at_generation_0() {
    use meridian_lake::postgres::Switched;
    let (url, before_zero, before_one, _dataset, _lower, upper, _low, _high) =
        two_groups_and_a_split_of("lake-stamped", 0);
    assert!(!before_zero.stamped().unwrap(), "no stamp yet");
    before_zero.stamp_generation(3).unwrap();
    assert!(
        before_zero.stamped().unwrap(),
        "the control head is stamped"
    );
    drop((before_zero, before_one));
    let member = |group: u32| {
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(group, 2).unwrap())
    };
    // A start, each group's.
    let (zero, one) = (member(0), member(1));
    zero.adopt().unwrap();
    one.adopt().unwrap();
    // A sole member's raise.
    one.take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    // A batch on a range not there before, in each group.
    for (writer, group) in [(&zero, 0), (&one, 1)] {
        let dataset = (0..)
            .map(|n| unique(&format!("coinbase-1:st{n}")))
            .find(|dataset| meridian_changes::groups::owner(dataset, 2) == group)
            .unwrap();
        let subject = unique("LCL-BTC");
        writer
            .record(
                &dataset,
                vec![close(&dataset, "a", &subject, "2026-10-01", 1)],
                2_000,
            )
            .expect("a batch under the stamped generation commits");
    }
    // A move, group 0's range to group 1.
    let ended = zero
        .switch_range(
            &zero,
            &upper,
            1,
            std::time::Duration::from_secs(5),
            false,
            0,
        )
        .unwrap();
    assert!(matches!(ended, Switched::Moved { .. }), "{ended:?}");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    for table in [
        "lake_change_head",
        "lake_partition",
        "lake_writer_group",
        "lake_writer_took_over",
    ] {
        let at_none: i64 = admin
            .query_one(
                &format!("SELECT count(*) FROM {table} WHERE generation = 0"),
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(at_none, 0, "{table} holds a row at generation 0");
    }
}

/// Rows part 3a (M2 2.3, 3.3, 4.1 step 2): two datasets of one group at
/// different tokens -- one a move raised past the seat's epoch -- are each
/// raised to their own by the takeover, and a batch on the one above the
/// seat compares with that item's token and commits. Before, every range
/// was raised to the seat's token, and the writer held one token.
#[test]
fn each_dataset_is_raised_to_its_own_token_and_a_batch_compares_with_it() {
    let (url, writer) = isolated("lake-item-tokens");
    let (above, at_seat) = (unique("coinbase-1:daily"), unique("coinbase-2:daily"));
    let subject = unique("LCL-BTC");
    assert_eq!(writer.adopt().unwrap(), 1);
    for dataset in [&above, &at_seat] {
        writer
            .record(
                dataset,
                vec![close(dataset, "a", &subject, "2026-10-01", 1)],
                10,
            )
            .unwrap();
    }
    let item = |dataset: &str, epoch: u64| meridian_changes::assignment::ItemToken {
        item: dataset.to_string(),
        assigned: meridian_changes::assignment::Assigned {
            writer_group: 0,
            database: Some(0),
            moving_to: None,
            token: meridian_changes::token::Token {
                generation: 1,
                epoch,
            },
            closed_sequence: None,
            item_epoch: None,
        },
    };
    let by = meridian_changes::TookOver {
        items: vec![item(&above, 50), item(&at_seat, 41)],
        ..token(41)
    };
    assert_eq!(writer.take_over(&by).unwrap(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let epoch = |admin: &mut postgres::Client, dataset: &str| -> i64 {
        admin
            .query_one(
                "SELECT epoch FROM lake_partition WHERE dataset = $1",
                &[&dataset],
            )
            .unwrap()
            .get(0)
    };
    assert_eq!(
        (epoch(&mut admin, &above), epoch(&mut admin, &at_seat)),
        (50, 41)
    );
    writer
        .record(
            &above,
            vec![close(&above, "b", &subject, "2026-10-02", 2)],
            20,
        )
        .expect("the batch compares with the dataset's own token");
    writer
        .record(
            &at_seat,
            vec![close(&at_seat, "b", &subject, "2026-10-02", 2)],
            20,
        )
        .expect("and the other with the seat's");
    assert_eq!(
        (epoch(&mut admin, &above), epoch(&mut admin, &at_seat)),
        (50, 41)
    );
}

/// M2 3.3, a head first made (DL 2026-12-18 CONSENSUS N1, the store's
/// side): a head row is made only under a generation at or above the
/// greatest any head of its database holds, compared in the statement that
/// makes it. A member a restore's stop missed, holding an old-generation
/// token, begins a dataset the database had no head for: refused as
/// fenced, the generation it lost to carried and the epoch absent, and no
/// row made.
#[test]
fn a_head_is_never_made_under_a_generation_below_its_databases() {
    let (url, writer) = isolated("lake-made-head");
    let (written, fresh) = (unique("coinbase-1:daily"), unique("coinbase-2:daily"));
    let subject = unique("LCL-BTC");
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    writer
        .record(
            &written,
            vec![close(&written, "a", &subject, "2026-10-01", 1)],
            10,
        )
        .unwrap();
    // A later generation's head in the same database: the restored
    // deployment's, which this writer's stop missed.
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET generation = 2, epoch = 3 WHERE dataset = $1",
            &[&written],
        )
        .unwrap();
    let refused = writer
        .record(
            &fresh,
            vec![close(&fresh, "a", &subject, "2026-10-01", 1)],
            10,
        )
        .expect_err("a head made under generation 1 where the database holds 2");
    let words = refused.to_string();
    assert!(words.contains(meridian_changes::FENCED), "{words}");
    assert!(
        words.contains("the partition's generation 2 epoch 0"),
        "the generation it lost to, the epoch absent: {words}"
    );
    let made: i64 = admin
        .query_one(
            "SELECT count(*) FROM lake_partition WHERE dataset = $1",
            &[&fresh],
        )
        .unwrap()
        .get(0);
    assert_eq!(made, 0, "no head made");
}

/// Two lake databases under one member of one group, each store in its
/// own, the second's sessions bounded by `bound` where one is given
/// (`statement_timeout`, ms): what a silent database is made of.
fn two_lake_databases(
    bound: Option<u32>,
) -> (
    Vec<Scratch>,
    Vec<Arc<PostgresStore>>,
    meridian_lake::spread::Spread,
) {
    two_lake_databases_as("lake", bound.map(|ms| (1, ms)))
}

/// [`two_lake_databases`], its seat re-taken as `component`, the bound on
/// the sessions of the database `bounded` names.
pub(super) fn two_lake_databases_as(
    component: &'static str,
    bounded: Option<(usize, u32)>,
) -> (
    Vec<Scratch>,
    Vec<Arc<PostgresStore>>,
    meridian_lake::spread::Spread,
) {
    lake_databases_as(component, 2, bounded)
}

/// `count` lake databases as [`two_lake_databases_as`] has two.
fn lake_databases_as(
    component: &'static str,
    count: usize,
    bounded: Option<(usize, u32)>,
) -> (
    Vec<Scratch>,
    Vec<Arc<PostgresStore>>,
    meridian_lake::spread::Spread,
) {
    clocked();
    let urls = databases(count);
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            let url = match bounded {
                Some((silent, ms)) if silent == d => {
                    let joined = if url.contains('?') { '&' } else { '?' };
                    format!("{url}{joined}options=-c%20statement_timeout%3D{ms}")
                }
                _ => url.to_string(),
            };
            Arc::new(
                PostgresStore::connect(&url, 4)
                    .unwrap()
                    .with_groups(Groups::one())
                    .with_databases(count as u32)
                    .in_database(d as u32)
                    .retaking_as(component),
            )
        })
        .collect();
    let spread = meridian_lake::spread::Spread::new(stores.clone(), Groups::one());
    (urls, stores, spread)
}

/// `token(epoch)` with the group's datasets as a take answers them, each
/// at its own token in the database the record names for it.
pub(super) fn with_items_in(epoch: u64, items: &[(&str, u32, u64)]) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        items: items
            .iter()
            .map(
                |(item, database, epoch)| meridian_changes::assignment::ItemToken {
                    item: item.to_string(),
                    assigned: meridian_changes::assignment::Assigned {
                        writer_group: 0,
                        database: Some(*database),
                        moving_to: None,
                        token: meridian_changes::token::Token {
                            generation: 1,
                            epoch: *epoch,
                        },
                        closed_sequence: None,
                        item_epoch: None,
                    },
                },
            )
            .collect(),
        ..token(epoch)
    }
}

fn dataset_epoch_in(url: &str, dataset: &str) -> i64 {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT epoch FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .get(0)
}

/// Rows part 3b (M2 4.1 step 2, A11): the lake's takeover raises each
/// dataset in the database the record names for it, one transaction per
/// database, and only there. Before, only the member's home database (and
/// one found ahead of it) was raised, every dataset there whatever database
/// held its data.
#[test]
fn each_dataset_is_raised_in_the_database_the_record_names_and_only_there() {
    let (urls, stores, spread) = two_lake_databases(None);
    let (here, there) = (unique("coinbase-1:daily"), unique("coinbase-2:daily"));
    let subject = unique("LCL-BTC");
    for store in &stores {
        assert_eq!(store.adopt().unwrap(), 1);
        for dataset in [&here, &there] {
            store
                .record(
                    dataset,
                    vec![close(dataset, "a", &subject, "2026-10-01", 1)],
                    10,
                )
                .unwrap();
        }
    }
    let by = with_items_in(45, &[(&here, 0, 45), (&there, 1, 50)]);
    assert_eq!(meridian_lake::Store::take_over(&spread, &by).unwrap(), 45);
    assert_eq!(
        dataset_epoch_in(&urls[0], &here),
        45,
        "raised where it lives"
    );
    assert_eq!(
        dataset_epoch_in(&urls[1], &there),
        50,
        "raised where it lives"
    );
    assert!(
        dataset_epoch_in(&urls[0], &there) < 45,
        "not raised in a database the record does not name for it"
    );
    assert!(
        dataset_epoch_in(&urls[1], &here) < 45,
        "not raised in a database the record does not name for it"
    );
}

/// T11 and E3 (M2 4.1 step 2, 6.2; DL 2026-12-19, an act needing an item
/// its member has not served): one of a group's lake databases silent at
/// the raise -- its heads locked past its sessions' bound -- leaves the
/// member serving the other's datasets. A write needing one of its datasets
/// is refused UNAVAILABLE naming the dataset and that database, until the
/// database answers; then the raise commits there and the write goes on.
/// Before (rows part 3b), the whole takeover failed closed: this test
/// replaces the one that asked that,
/// `a_lake_database_silent_at_the_raise_fails_the_takeover_naming_it`.
#[test]
fn a_lake_database_silent_at_the_raise_refuses_its_datasets_by_name_and_serves_the_rest() {
    let (urls, stores, spread) = two_lake_databases(Some(1000));
    let (here, there) = (unique("coinbase-1:daily"), unique("coinbase-2:daily"));
    let subject = unique("LCL-BTC");
    let mut n = 0;
    let mut record = |dataset: &str| {
        n += 1;
        meridian_lake::Store::record(
            &spread,
            dataset,
            vec![close(dataset, "a", &subject, &format!("2026-10-{n:02}"), n)],
            10 * n,
        )
    };
    // Each begun in the database the record names for it, and written once
    // through the member while both answer: where its head is is found, as
    // a running lake's datasets are.
    assert!(meridian_lake::Store::adopt(&spread).unwrap() > 0);
    assert!(stores[1].adopt().unwrap() > 0);
    stores[1]
        .record(
            &there,
            vec![close(&there, "a", &subject, "2026-09-01", 1)],
            1,
        )
        .unwrap();
    record(&here).expect("both answer");
    record(&there).expect("both answer");
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[(&here, 0, 45), (&there, 1, 45)]);
    let started = std::time::Instant::now();
    assert_eq!(
        meridian_lake::Store::take_over(&spread, &by)
            .expect("the answering database's datasets are served"),
        45
    );
    let took = started.elapsed();
    assert!(
        took < std::time::Duration::from_secs(10),
        "answered only after {took:?}"
    );
    record(&here).expect("its database answered: served");
    let refused = record(&there).expect_err("its database is silent");
    let words = refused.to_string();
    assert!(
        matches!(refused, meridian_lake::store::StoreError::Unavailable(_)),
        "{refused:?}"
    );
    assert!(
        words.contains(&there) && words.contains("lake database 1"),
        "{words}"
    );
    admin.batch_execute("ROLLBACK").unwrap();
    record(&there).expect("served once its database answers");
    assert_eq!(
        dataset_epoch_in(&urls[1], &there),
        45,
        "raised where the record names it"
    );
    let at_home: i64 = postgres::Client::connect(&urls[0], postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM lake_partition WHERE dataset = $1",
            &[&there],
        )
        .unwrap()
        .get(0);
    assert_eq!(at_home, 0, "never written at home, while silent or after");
}

/// M2 4.1 step 2 beside 4.6: a database silent at the take's raise, the
/// seat taken again for another database meanwhile, and that take raised in
/// the silent one by a look once it answers. Its datasets are served from
/// the next write that needs one, under that take: the one before it, which
/// the silent database never held, is not raised there any more.
#[test]
fn a_lake_database_silent_at_the_raise_is_served_under_the_seat_taken_again_since() {
    use meridian_changes::timeline::Timeline;
    let component = "lake-seat-test-silent-again";
    let (urls, stores, spread) = two_lake_databases_as(component, Some((1, 1000)));
    let there = unique("coinbase-2:daily");
    let subject = unique("LCL-BTC");
    let written = |at: i64| {
        let day = format!("2026-10-{at:02}");
        let row = close(&there, "a", &subject, &day, at);
        meridian_lake::Store::record(&spread, &there, vec![row], 10 * at)
    };
    assert!(meridian_lake::Store::adopt(&spread).unwrap() > 0);
    assert!(stores[1].adopt().unwrap() > 0);
    let first = close(&there, "a", &subject, "2026-09-01", 1);
    stores[1].record(&there, vec![first], 1).unwrap();
    written(1).expect("both answer");
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[(&there, 1, 45)]);
    meridian_lake::Store::take_over(&spread, &by).expect("the answering database is served");
    written(2).expect_err("its database is silent");
    meridian_changes::seat::retake_through(component, {
        let there = there.clone();
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = with_items_in(60, &[(&there, 1, 60)]);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    stores[0].known_by("another/00000001");
    assert_eq!(stores[0].follow_timeline().unwrap(), Timeline::Moved(60));
    admin.batch_execute("ROLLBACK").unwrap();
    stores[1].follow_timeline().expect("it answers");
    assert_eq!(dataset_epoch_in(&urls[1], &there), 60, "raised by its look");
    written(3).expect("served once its database answers");
}

/// M2 4.6: a take a silent database's look raised once it answered, lost
/// there by a failover: the next write that needs one of its datasets takes
/// the seat again. Before, the same token was raised a second time, on the
/// new timeline, and a follower past what was lost could not tell.
#[test]
fn a_take_a_lake_database_raised_and_lost_is_not_raised_there_twice() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let component = "lake-seat-test-raised-twice";
    let (urls, stores, spread) = two_lake_databases_as(component, Some((1, 1000)));
    let there = unique("coinbase-2:daily");
    let subject = unique("LCL-BTC");
    let written = |at: i64| {
        let day = format!("2026-10-{at:02}");
        let row = close(&there, "a", &subject, &day, at);
        meridian_lake::Store::record(&spread, &there, vec![row], 10 * at)
    };
    assert!(meridian_lake::Store::adopt(&spread).unwrap() > 0);
    assert!(stores[1].adopt().unwrap() > 0);
    let first = close(&there, "a", &subject, "2026-09-01", 1);
    stores[1].record(&there, vec![first], 1).unwrap();
    written(1).expect("both answer");
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[(&there, 1, 45)]);
    meridian_lake::Store::take_over(&spread, &by).expect("the answering database is served");
    admin.batch_execute("ROLLBACK").unwrap();
    stores[1].follow_timeline().expect("raised by its look");
    assert_eq!(dataset_epoch_in(&urls[1], &there), 45);
    let taken = Arc::new(AtomicUsize::new(0));
    meridian_changes::seat::retake_through(component, {
        let (there, taken) = (there.clone(), Arc::clone(&taken));
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            taken.fetch_add(1, Ordering::SeqCst);
            let by = with_items_in(60, &[(&there, 1, 60)]);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    // Its failover, the raise lost.
    admin
        .batch_execute(
            "SET session_replication_role = replica;
             UPDATE lake_change_head SET epoch = 44 WHERE partition = 'control';
             UPDATE lake_writer_group SET epoch = 44;
             UPDATE lake_partition SET epoch = 44;
             DELETE FROM lake_writer_took_over WHERE epoch = 45;",
        )
        .unwrap();
    stores[1].known_by("another/00000001");
    written(2).expect("taken again, and served");
    assert_eq!(taken.load(Ordering::SeqCst), 1, "the seat taken again");
    assert_eq!(dataset_epoch_in(&urls[1], &there), 60, "a fresh epoch");
}

/// M2 6.2, E3: the seat taken again for a database on a new timeline, and
/// database 0 silent after. A database that did not fail over raises that
/// take asking database 0 nothing, and is read and written. Before, the
/// take's reason was read as its own: it asked for the plugin shards'
/// numbers, and was refused for as long as database 0 did not answer.
#[test]
fn a_healthy_lake_database_raises_a_re_take_with_database_0_silent() {
    use meridian_changes::timeline::Timeline;
    let component = "lake-seat-test-healthy";
    let (urls, stores, spread) = lake_databases_as(component, 3, Some((0, 1000)));
    let there = unique("coinbase-2:daily");
    let subject = unique("LCL-BTC");
    let written = |at: i64| {
        let day = format!("2026-10-{at:02}");
        let row = close(&there, "a", &subject, &day, at);
        meridian_lake::Store::record(&spread, &there, vec![row], 10 * at)
    };
    assert!(meridian_lake::Store::adopt(&spread).unwrap() > 0);
    for store in &stores[1..] {
        assert!(store.adopt().unwrap() > 0);
    }
    let first = close(&there, "a", &subject, "2026-09-01", 1);
    stores[2].record(&there, vec![first], 1).unwrap();
    written(1).expect("every database answers");
    let by = with_items_in(45, &[(&there, 2, 45)]);
    meridian_lake::Store::take_over(&spread, &by).expect("raised");
    written(2).expect("raised");
    meridian_changes::seat::retake_through(component, {
        let there = there.clone();
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = with_items_in(60, &[(&there, 2, 60)]);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    stores[1].known_by("another/00000001");
    assert_eq!(stores[1].follow_timeline().unwrap(), Timeline::Moved(60));
    let mut admin = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "BEGIN; LOCK TABLE lake_change_head, lake_shard_fence IN ACCESS EXCLUSIVE MODE",
        )
        .unwrap();
    let read = stores[2].read_dataset(&there, DataType::Price, 0, 0);
    read.expect("read, database 0 silent");
    written(3).expect("written, database 0 silent");
    assert_eq!(dataset_epoch_in(&urls[2], &there), 60, "under the re-take");
    admin.batch_execute("ROLLBACK").unwrap();
}

/// M2 4.6: a database failed over without a plugin shard's fence row, and
/// raised there first by a take made for another reason, a lapsed lease's:
/// the row is made from database 0's, and the shard's writer before it is
/// refused. Before, the raise read the take's reason alone, made no row and
/// kept the new identity, so no look after it made one either: a write
/// stamped below the shard's epoch made the row itself, and was recorded.
#[test]
fn a_lapsed_leases_take_on_a_new_timeline_makes_the_shard_rows_it_lost() {
    use meridian_lake::store::{ShardStamp, StoreError};
    let (urls, stores, spread) = lake_databases_as("lake-seat-test-shards", 3, None);
    let there = unique("coinbase-2:daily");
    let (subject, instance) = (unique("LCL-BTC"), unique("feed"));
    assert!(meridian_lake::Store::adopt(&spread).unwrap() > 0);
    for store in &stores[1..] {
        assert!(store.adopt().unwrap() > 0);
    }
    let written = |at: i64, epoch: u64| {
        let day = format!("2026-10-{at:02}");
        let row = close(&there, "a", &subject, &day, at);
        let stamp = [ShardStamp::of(&instance, 1, epoch)];
        let mut done = stores[2].record_parts(&there, vec![vec![row]], &stamp, 10 * at);
        done.remove(0)
    };
    let by = with_items_in(45, &[(&there, 2, 45)]);
    meridian_lake::Store::take_over(&spread, &by).expect("raised");
    written(1, 9).expect("the shard's writer");
    postgres::Client::connect(&urls[0], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO lake_shard_fence (instance, shard, epoch) VALUES ($1, 1, 9)",
            &[&instance],
        )
        .unwrap();
    postgres::Client::connect(&urls[2], postgres::NoTls)
        .unwrap()
        .batch_execute(
            "DELETE FROM lake_shard_fence;
             UPDATE lake_change_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
        )
        .unwrap();
    let lapsed = with_items_in(60, &[(&there, 2, 60)]);
    assert_ne!(lapsed.why, meridian_changes::timeline::DATABASE_TIMELINE);
    meridian_lake::Store::take_over(&spread, &lapsed).expect("raised");
    let stale = written(2, 8);
    assert!(
        matches!(stale, Err(StoreError::ShardFenced(_))),
        "{stale:?}"
    );
    written(3, 9).expect("the shard's writer, still");
}

/// T17 per item (M2 2.3, 3.3; rows part 3b): a dataset the record answered
/// above the seat's token compares with its own, both ways. Equal passes;
/// its row below it -- one its take did not reach -- is raised to the
/// dataset's token and passes (higher); a take at a later generation, its
/// epoch below both, fences it (an old generation).
#[test]
fn a_datasets_own_token_compares_equal_higher_and_by_generation() {
    let (url, writer) = isolated("lake-item-t17");
    let dataset = unique("coinbase-1:daily");
    let subject = unique("LCL-BTC");
    assert_eq!(writer.adopt().unwrap(), 1);
    let mut n = 0;
    let mut record = |writer: &PostgresStore| {
        n += 1;
        writer
            .record(
                &dataset,
                vec![close(
                    &dataset,
                    "a",
                    &subject,
                    &format!("2026-10-{n:02}"),
                    n,
                )],
                10 * n,
            )
            .map(|_| ())
            .map_err(|refused| refused.to_string())
    };
    record(&writer).unwrap();
    let by = with_items_in(45, &[(&dataset, 0, 50)]);
    assert_eq!(writer.take_over(&by).unwrap(), 45);
    record(&writer).expect("equal: the dataset's own token");
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET epoch = 40 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    record(&writer).expect("higher: a row below the dataset's token is raised to it");
    assert_eq!(
        dataset_epoch_in(&url, &dataset),
        50,
        "raised to the dataset's token"
    );
    let later = meridian_changes::TookOver {
        token: Some(meridian_changes::token::Token {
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
    let refused = record(&writer).expect_err("an old generation");
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
}

/// Each of `dataset`'s rows: (dataset, head, epoch, state).
pub(super) fn rows_held(
    admin: &mut postgres::Client,
    dataset: &str,
) -> Vec<(String, i64, i64, String)> {
    admin
        .query(
            "SELECT dataset, head, epoch, state FROM lake_partition
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/') ORDER BY dataset",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// M2 3.3, 4.2 step 2 (rows part 4b): a range's row a move let go (state
/// `let-go`) admits nothing, whatever token is presented. At its writer's
/// own token (equal) and below it (the writer's higher) the write is
/// refused, nothing written and the row not raised; it keeps the token it
/// was let go under. Before, a row let go was an epoch of -1 (a pointer),
/// and a row at a writer's epoch was let go by nothing.
#[test]
fn a_let_go_range_admits_nothing_at_an_equal_or_a_higher_token() {
    use meridian_lake::store::StoreError;
    let (url, writer) = isolated("lake-let-go");
    let dataset = unique("coinbase-1:daily");
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let subject = unique("LCL-BTC");
    writer
        .record(
            &dataset,
            vec![close(&dataset, "a", &subject, "2026-10-01", 1)],
            10,
        )
        .unwrap();
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET state = 'let-go'
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/')",
            &[&dataset],
        )
        .unwrap();
    let before = rows_held(&mut admin, &dataset);
    assert!(!before.is_empty());
    let refused = writer
        .record(
            &dataset,
            vec![close(&dataset, "b", &subject, "2026-10-02", 2)],
            20,
        )
        .expect_err("equal: a let-go range");
    assert!(matches!(refused, StoreError::Held(_)), "{refused}");
    assert_eq!(rows_held(&mut admin, &dataset), before, "nothing written");
    admin
        .execute(
            "UPDATE lake_partition SET epoch = 30
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/')",
            &[&dataset],
        )
        .unwrap();
    let before = rows_held(&mut admin, &dataset);
    let refused = writer
        .record(
            &dataset,
            vec![close(&dataset, "c", &subject, "2026-10-03", 3)],
            30,
        )
        .expect_err("higher: a let-go range");
    assert!(matches!(refused, StoreError::Held(_)), "{refused}");
    assert_eq!(
        rows_held(&mut admin, &dataset),
        before,
        "nothing written, and the let-go range not raised to the writer's token"
    );
    assert!(before
        .iter()
        .all(|(_, _, epoch, state)| *epoch == 30 && state == "let-go"));
}

/// The read of the heads for the ownership record's seed refuses a server
/// in recovery, asked in the read's own snapshot, in words the migrate's
/// wait makes again: a standby that has not caught up answered epochs
/// below the primary's, and the seed was made from them. A standby is
/// stood in for here by a function of the server's name in the test's own
/// schema, looked in before `pg_catalog` by the second store's sessions.
#[test]
fn the_seeds_read_refuses_a_server_in_recovery() {
    let (url, store) = isolated("seed-read-standby");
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
    let (url, _primary) = isolated("seed-read-session");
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
