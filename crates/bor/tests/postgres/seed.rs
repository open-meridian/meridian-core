//! v32 item 1's stage, part 2: the ownership record seeded from the book's
//! databases (M2 2.4, 2.5): each partition with the database its open head
//! is in and its greatest epoch, a pointer head with no open head anywhere
//! refused by name, the accounts from the journals' close and open entries,
//! every change row marked backfilled, and the seed run again minting
//! nothing below a head.

use super::*;
use meridian_changes::account::Placed;
use meridian_changes::assignment::{self, Head, Item};
use meridian_changes::groups::owner;
use meridian_changes::seat::{self, Seat};

/// The record's client, at `record`.
fn record_client(record: &Scratch) -> postgres::Client {
    postgres::Client::connect(record, postgres::NoTls).unwrap()
}

/// What one book database's migrate seeds, as `meridian_member::record`
/// seeds it: its groups' seats, then its items in `database`, then its
/// accounts.
pub(super) fn seed_database(
    record: &mut postgres::Client,
    store: &PostgresStore,
    count: u32,
    database: u32,
    databases: u32,
) -> Vec<Head> {
    for (group, epoch) in store.seed_epochs(count).unwrap() {
        let seat = Seat {
            store: "bor".into(),
            writer_group: group,
            writer_groups: count,
        };
        seat::seed(record, &seat, epoch).unwrap();
    }
    let heads = store.seed_heads(count, database, databases).unwrap();
    for head in &heads {
        assignment::seed_head(record, "bor", database, head).unwrap();
    }
    let open: Vec<String> = heads
        .iter()
        .filter(|head| head.epoch >= 0)
        .map(|head| head.item.clone())
        .collect();
    meridian_changes::account::seed_valid_from(record, &store.seed_accounts(&open).unwrap())
        .unwrap();
    heads
}

fn plant(url: &Scratch, statements: &str) {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .batch_execute(statements)
        .unwrap();
}

/// M2 2.5, at two writer groups and two databases, as v31 leaves them: a
/// partition moved to database 0 (a pointer in database 1, its open head in
/// database 0) is seeded with database 0 and its open head's epoch, in
/// either database's order; a head no one wrote in a database not its
/// group's home is no head of the item; the sequence passes the greatest
/// epoch anywhere, a group's epoch above every head included; and a pointer
/// head with no open head anywhere stops the seed by name at the check.
#[test]
fn the_seed_takes_each_partitions_open_head_and_database_and_stops_at_a_pointer_alone() {
    assert_eq!((owner("P0", 2), owner("P3", 2)), (1, 0));
    for first in [1, 0] {
        let (zero_url, zero) = isolated();
        let (one_url, one) = isolated();
        zero.make_partitions(4).unwrap();
        one.make_partitions(4).unwrap();
        // P0, group 1's (home database 1), moved to group 0 in database 0; P3
        // group 0's at home, written; P1 and P2 whichever group's, P2 a pointer
        // in its home and opened nowhere. Group 1's own row above every head.
        let p2_home = meridian_changes::databases::of_group(owner("P2", 2), 2);
        let (p2_pointer, p2_other) = if p2_home == 0 {
            (&zero_url, &one_url)
        } else {
            (&one_url, &zero_url)
        };
        plant(
            &zero_url,
            "UPDATE book_partition_head SET epoch = 11, sequence = 7, writer_group = 0
              WHERE partition = 'P0';
             UPDATE book_partition_head SET epoch = 4, sequence = 2 WHERE partition = 'P3';",
        );
        plant(
            &one_url,
            "UPDATE book_partition_head SET state = 'let-go', sequence = 5, writer_group = 0
              WHERE partition = 'P0';
             INSERT INTO book_writer_group (writer_group, epoch) VALUES (1, 30)
                 ON CONFLICT (writer_group) DO UPDATE SET epoch = 30;",
        );
        plant(
            p2_pointer,
            "UPDATE book_partition_head SET state = 'let-go', sequence = 3 WHERE partition = 'P2'",
        );
        let _ = p2_other;
        let record_url = Scratch::ownership_record(
            &url(),
            &unique("bor_seed_record").to_lowercase().replace('-', "_"),
        );
        let mut record = record_client(&record_url);
        // Database 1 first (P0's pointer before its open head), then database
        // 0 first, as the chart runs them.
        if first == 1 {
            let heads = seed_database(&mut record, &one, 2, 1, 2);
            assert!(
                heads
                    .iter()
                    .all(|head| head.item != "control" && head.item != "P3"),
                "database 1 seeds neither control nor a head of group 0's it never wrote: {heads:?}"
            );
            seed_database(&mut record, &zero, 2, 0, 2);
        } else {
            seed_database(&mut record, &zero, 2, 0, 2);
            seed_database(&mut record, &one, 2, 1, 2);
        }
        let now = |item: &str| {
            assignment::now(
                &mut record_client(&record_url),
                &Item {
                    store: "bor".into(),
                    item: item.into(),
                },
            )
            .unwrap()
            .unwrap()
        };
        let p0 = now("P0");
        assert_eq!((p0.writer_group, p0.database), (0, Some(0)), "{p0:?}");
        let p3 = now("P3");
        assert_eq!((p3.writer_group, p3.database), (0, Some(0)), "{p3:?}");
        assert!(p0.token.epoch >= 11 && p3.token.epoch >= 4);
        // The sequence past every epoch, group 1's row's 30 included.
        let minted: i64 = record
            .query_one("SELECT last_value FROM ownership_epoch", &[])
            .unwrap()
            .get(0);
        assert!(minted >= 30, "the next epoch minted is above 30: {minted}");
        let refused = seat::check_seed(&mut record, "bor").expect_err("P2 is a pointer alone");
        assert!(
            refused.contains(
                "item seed refused: bor's item P2 has a pointer head and no open head anywhere"
            ),
            "{refused}"
        );
    }
}

/// M2 2.5, review-b1-rows-1-2 F1: a database added later (`bor.databases`
/// 1 -> 2) holds a head no one wrote of every partition, and the one of a
/// partition whose group's home it is reads as that group's. A written head
/// outranks it, in either database's order, as v31's furthest head does
/// (`read_owner`): the partition is where it is written, and the seed is not
/// refused.
#[test]
fn a_written_head_outranks_one_no_one_wrote_in_either_databases_order() {
    assert_eq!(owner("P0", 2), 1);
    assert_eq!(meridian_changes::databases::of_group(1, 2), 1);
    for first in [0, 1] {
        let (zero_url, zero) = isolated();
        let (_one_url, one) = isolated();
        zero.make_partitions(4).unwrap();
        one.make_partitions(4).unwrap();
        // Written in database 0 only, as one database left it; database
        // 1's head of it is as `make_partitions` made it.
        plant(
            &zero_url,
            "UPDATE book_partition_head SET epoch = 11, sequence = 7 WHERE partition = 'P0'",
        );
        let record_url = Scratch::ownership_record(
            &url(),
            &unique("bor_seed_written").to_lowercase().replace('-', "_"),
        );
        let mut record = record_client(&record_url);
        if first == 0 {
            seed_database(&mut record, &zero, 2, 0, 2);
            seed_database(&mut record, &one, 2, 1, 2);
        } else {
            seed_database(&mut record, &one, 2, 1, 2);
            seed_database(&mut record, &zero, 2, 0, 2);
        }
        let p0 = assignment::now(
            &mut record,
            &Item {
                store: "bor".into(),
                item: "P0".into(),
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (p0.writer_group, p0.database),
            (1, Some(0)),
            "database {first} first: {p0:?}"
        );
        assert!(p0.token.epoch >= 11, "{p0:?}");
        seat::check_seed(&mut record, "bor").unwrap();
    }
}

/// The migrate's seed gives the control partition a row, group 0's in
/// database 0, on a book no one has written: so a command of `~control` on
/// `any` names its owner by the record's row, not by the rule alone.
#[test]
fn the_seed_gives_the_control_partition_a_row_before_anything_is_written() {
    let record_url = Scratch::ownership_record(
        &url(),
        &unique("bor_seed_control").to_lowercase().replace('-', "_"),
    );
    let mut record = record_client(&record_url);
    for database in [1, 0] {
        let (_url, store) = isolated();
        store.make_partitions(4).unwrap();
        seed_database(&mut record, &store, 2, database, 2);
    }
    let control = Item {
        store: "bor".into(),
        item: "control".into(),
    };
    let row = assignment::now(&mut record, &control).unwrap().unwrap();
    assert_eq!((row.writer_group, row.database), (0, Some(0)), "{row:?}");
}

/// M2 2.5, review-b1-rows-1-2 F2: what a database holds for the seed is
/// read as one snapshot of it. A writer that commits between the reads --
/// here a head raised past every epoch read before it -- is read wholly or
/// not at all: never a group's epoch from before it and a head from after.
#[test]
fn the_seed_reads_its_database_as_one_snapshot() {
    let (url, store) = isolated();
    store.make_partitions(2).unwrap();
    plant(
        &url,
        "UPDATE book_partition_head SET epoch = 5, sequence = 1 WHERE partition = 'P0'",
    );
    let raised = url.clone();
    meridian_changes::moves::points::arm(
        "book.seed.read",
        "seed",
        Arc::new(move |_| {
            plant(
                &raised,
                "UPDATE book_partition_head SET epoch = 50 WHERE partition = 'P0'",
            );
            Ok(())
        }),
    );
    let held = store.seed_held(1, 0, 1);
    meridian_changes::moves::points::disarm("book.seed.read", "seed");
    let held = held.unwrap();
    let p0 = held.heads.iter().find(|head| head.item == "P0").unwrap();
    assert_eq!(
        (held.epochs.clone(), p0.epoch),
        (vec![(0, 5)], 5),
        "one snapshot: the group's epoch and P0's head as they were together"
    );
}

/// M2 2.5 (re-runnable), T23: the seed run again -- after a rollback whose
/// writer raised a head past the record's sequence -- takes the greatest
/// again and moves the sequence past it, so the next epoch minted is above
/// every head, by the item's seed alone; where nothing changed it writes no
/// change row.
#[test]
fn the_seed_run_again_mints_nothing_below_a_head() {
    let (url, store) = isolated();
    store.make_partitions(2).unwrap();
    plant(
        &url,
        "UPDATE book_partition_head SET epoch = 5, sequence = 1 WHERE partition = 'P0'",
    );
    let record_url = Scratch::ownership_record(
        &super::url(),
        &unique("bor_rerun").to_lowercase().replace('-', "_"),
    );
    let mut record = record_client(&record_url);
    seed_database(&mut record, &store, 1, 0, 1);
    seat::check_seed(&mut record, "bor").unwrap();
    let head = |record: &mut postgres::Client| -> i64 {
        record
            .query_one("SELECT last_sequence FROM ownership_change_head", &[])
            .unwrap()
            .get(0)
    };
    let seeded = head(&mut record);
    seed_database(&mut record, &store, 1, 0, 1);
    assert_eq!(
        head(&mut record),
        seeded,
        "nothing changed, nothing written"
    );
    // A writer of the release before raised P0 past the record's sequence.
    // Its items seeded alone, without the seats' seed, which reads the same
    // head: the item seed itself moves the sequence past it (review-b1-
    // rows-1-2 F9).
    plant(
        &url,
        "UPDATE book_partition_head SET epoch = 900 WHERE partition = 'P0'",
    );
    for head in store.seed_heads(1, 0, 1).unwrap() {
        assignment::seed_head(&mut record, "bor", 0, &head).unwrap();
    }
    seat::check_seed(&mut record, "bor").unwrap();
    let minted: i64 = record
        .query_one("SELECT nextval('ownership_epoch')", &[])
        .unwrap()
        .get(0);
    assert!(minted > 900, "minted {minted}, at or below a head");
    let backfilled: bool = record
        .query_one(
            "SELECT bool_and(backfilled) FROM ownership_change WHERE what LIKE 'assignment:%'",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(backfilled, "every item seed's row is marked backfilled");
}

/// M2 2.5, 4.5, 2.4: the accounts' rows from the journals' close and open
/// entries -- an account never moved in its partition, its valid time its
/// first entry's; one moved in the partition its open names, its valid
/// time the open's; one closed and not yet opened in the partition its
/// close names, with no valid time (a gap) -- each change row backfilled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_accounts_are_seeded_from_the_journals_close_and_open_entries() {
    use meridian_domain::v1::MoveAccountRequest;
    let (_url, migrated) = blocking(isolated);
    blocking(|| migrated.make_partitions(4).unwrap());
    let (bus, store) = wired_with(Arc::clone(&migrated));
    let (stayed, moved, closed) = (
        unique("ACC-SEED-STAYED"),
        unique("ACC-SEED-MOVED"),
        unique("ACC-SEED-CLOSED"),
    );
    for account in [&stayed, &moved, &closed] {
        open(&bus, account, &unique("INS-SEED")).await;
    }
    let other = |account: &str| {
        let from = Store::partition_of(store.as_ref(), account).unwrap();
        (0..4)
            .map(meridian_bor::store::partition_named)
            .find(|partition| *partition != from)
            .unwrap()
    };
    let move_to = |account: &str, to: &str| MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "the seed's test".into(),
        idempotency_key: String::new(),
    };
    let moved_to = blocking(|| other(&moved));
    send(
        &bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &move_to(&moved, &moved_to),
        Some(PERSON),
    )
    .await
    .unwrap();
    let closed_to = blocking(|| other(&closed));
    meridian_changes::moves::points::arm(
        "book.account.closed",
        &closed,
        Arc::new(|_| Err("stopped after the close".to_string())),
    );
    let stopped = send(
        &bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &move_to(&closed, &closed_to),
        Some(PERSON),
    )
    .await;
    meridian_changes::moves::points::disarm("book.account.closed", &closed);
    assert!(stopped.is_err(), "stopped between its close and its open");
    let journal_at = |account: &str, partition: &str, kind: Option<&str>| -> i64 {
        let entries = store.journal(account).unwrap();
        entries
            .iter()
            .filter(|entry| entry.partition == partition)
            .filter(|entry| kind.is_none_or(|kind| entry.meta.kind == kind))
            .map(|entry| entry.cause.committed_at_ns)
            .next()
            .unwrap()
    };
    let (stayed_in, stayed_at, moved_at) = blocking(|| {
        let stayed_in = Store::partition_of(store.as_ref(), &stayed).unwrap();
        (
            stayed_in.clone(),
            journal_at(&stayed, &stayed_in, None),
            journal_at(
                &moved,
                &moved_to,
                Some(meridian_bor::journal::ACCOUNT_MOVED),
            ),
        )
    });
    let placed: Vec<Placed> = blocking(|| {
        let heads = store.seed_heads(1, 0, 1).unwrap();
        let open: Vec<String> = heads.into_iter().map(|head| head.item).collect();
        store.seed_accounts(&open).unwrap()
    })
    .into_iter()
    .filter(|placed| [&stayed, &moved, &closed].contains(&&placed.account))
    .collect();
    let mut expected = vec![
        Placed {
            account: stayed.clone(),
            partition: stayed_in,
            valid_from_ns: Some(stayed_at),
        },
        Placed {
            account: moved.clone(),
            partition: moved_to,
            valid_from_ns: Some(moved_at),
        },
        Placed {
            account: closed.clone(),
            partition: closed_to,
            valid_from_ns: None,
        },
    ];
    expected.sort_by(|a, b| a.account.cmp(&b.account));
    let mut placed = placed;
    placed.sort_by(|a, b| a.account.cmp(&b.account));
    assert_eq!(placed, expected);
}

/// The book's last migration at v31's close (v31b, aa0fb4f8): an upgrade
/// from v31 starts from here.
const V31_BOOK: i64 = 17;

/// M2 2.5 across the upgrade itself (the CTO's check of the rows plan,
/// point 3): a book at v31's schema, at two writer groups, holding a
/// partition moved away and never opened (a pointer alone) and group 1's
/// own epoch above every head, migrated to this release and seeded: the
/// record's sequence passes group 1's epoch, the greatest anywhere, and the
/// check refuses the pointer-only partition by name.
#[test]
fn an_upgrade_from_v31_takes_the_greatest_epoch_and_refuses_a_pointer_alone_by_name() {
    clocked();
    let url = Scratch::database(&super::url(), &unique("bor_from_v31").replace('-', "_"));
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .batch_execute(meridian_bor::migrations::HISTORY)
        .unwrap();
    for migration in meridian_bor_migrations::MIGRATIONS
        .iter()
        .filter(|migration| migration.version <= V31_BOOK)
    {
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_bor::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    // As v31 leaves it: P1 moved by group 0 to a partition never opened,
    // its head a pointer alone; group 1 taken over at 40, above every head.
    client
        .batch_execute(
            "INSERT INTO book_partition_head (partition, sequence, epoch, origin, writer_group)
                 VALUES ('P1', 3, -1, '', 0), ('P2', 6, 9, '', 1)
                 ON CONFLICT (partition) DO UPDATE
                 SET sequence = excluded.sequence, epoch = excluded.epoch,
                     writer_group = excluded.writer_group;
             INSERT INTO book_writer_group (writer_group, epoch) VALUES (1, 40)
                 ON CONFLICT (writer_group) DO UPDATE SET epoch = 40;",
        )
        .unwrap();
    let store = PostgresStore::connect(&url, 2).unwrap();
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("v31's book migrates to this release");
    // The pointer let go at its sequence, its epoch as v31 left it; the open
    // head open (M2 3.3, 2.5; rows part 4b).
    let states: Vec<(String, String, i64, i64)> = client
        .query(
            "SELECT partition, state, sequence, epoch FROM book_partition_head
              WHERE partition IN ('P1', 'P2') ORDER BY partition",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    assert_eq!(
        states,
        vec![
            ("P1".to_string(), "let-go".to_string(), 3, -1),
            ("P2".to_string(), "open".to_string(), 6, 9),
        ]
    );
    let record_url = Scratch::ownership_record(
        &super::url(),
        &unique("bor_from_v31_record")
            .to_lowercase()
            .replace('-', "_"),
    );
    let mut record = record_client(&record_url);
    seed_database(&mut record, &store, 2, 0, 1);
    let minted: i64 = record
        .query_one("SELECT nextval('ownership_epoch')", &[])
        .unwrap()
        .get(0);
    assert!(minted > 40, "minted {minted}, at or below group 1's epoch");
    let p2 = assignment::now(
        &mut record,
        &Item {
            store: "bor".into(),
            item: "P2".into(),
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!((p2.writer_group, p2.database), (1, Some(0)), "{p2:?}");
    let refused = seat::check_seed(&mut record, "bor").expect_err("P1 is a pointer alone");
    assert!(
        refused.contains(
            "item seed refused: bor's item P1 has a pointer head and no open head anywhere"
        ),
        "{refused}"
    );
}

/// M2 2.4, 2.5 ("the per-group epoch tables and shard fences included";
/// ruled 2026-12-14): each database's shard fences are read for the seed,
/// and the record's shard row takes the greatest across databases, its
/// sequence past it, so a take through the record never mints at or below
/// a fence the book keeps.
#[test]
fn the_seed_takes_each_shard_fence_at_its_greatest_across_databases() {
    let (zero_url, zero) = isolated();
    let (one_url, one) = isolated();
    plant(
        &zero_url,
        "INSERT INTO book_shard_fence (instance, shard, epoch) VALUES ('plugin-x', 3, 12),
                                                                     ('plugin-y', 0, 5)",
    );
    plant(
        &one_url,
        "INSERT INTO book_shard_fence (instance, shard, epoch) VALUES ('plugin-x', 3, 40)",
    );
    assert_eq!(
        zero.seed_shards().unwrap(),
        vec![
            seat::ShardFence {
                instance: "plugin-x".into(),
                shard: 3,
                epoch: 12
            },
            seat::ShardFence {
                instance: "plugin-y".into(),
                shard: 0,
                epoch: 5
            },
        ]
    );
    let record_url = Scratch::ownership_record(
        &url(),
        &unique("bor_seed_shards").to_lowercase().replace('-', "_"),
    );
    let mut record = record_client(&record_url);
    // As the migrate reads them: in the seed's one snapshot.
    for store in [&one, &zero] {
        for fence in store.seed_held(1, 0, 1).unwrap().shards {
            seat::seed_shard(&mut record, &fence.instance, fence.shard, fence.epoch, None).unwrap();
        }
    }
    let rows: Vec<(String, i32, i64)> = record
        .query(
            "SELECT instance, shard, epoch FROM ownership_shard ORDER BY instance, shard",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("plugin-x".to_string(), 3, 40),
            ("plugin-y".to_string(), 0, 5)
        ]
    );
    let minted: i64 = record
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0);
    assert!(minted >= 40, "the next epoch minted is above 40: {minted}");
}

/// Whatever a session holds of what the stamp writes, the stamp waits for it
/// holding no head that comes after it in the raise's order: the control
/// head, the group rows, then the heads by name. The second's row stands
/// before the first's in the table, so a stamp that locks as it scans holds
/// the second while it waits. Both cases are run before either is said.
#[test]
fn the_stamp_locks_what_it_writes_in_the_raises_order() {
    let mut held_on = Vec::new();
    for holds in [
        "SELECT FROM book_partition_head WHERE partition = 'P0' FOR UPDATE",
        "SELECT FROM book_writer_group WHERE writer_group = 1 FOR SHARE",
    ] {
        let (url, store) = isolated();
        let mut other = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        other
            .batch_execute(
                "DELETE FROM book_partition_head WHERE partition IN ('P0', 'P1');
                 INSERT INTO book_writer_group (writer_group, epoch, origin) VALUES (1, 3, '')
                 ON CONFLICT DO NOTHING;
                 INSERT INTO book_partition_head (partition, sequence, epoch, writer_group, state)
                 VALUES ('P1', 7, 3, 0, 'open'), ('P0', 7, 3, 0, 'open');",
            )
            .unwrap();
        let mut tx = other.transaction().unwrap();
        assert_eq!(tx.query(holds, &[]).unwrap().len(), 1);
        let mut looks = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let free = std::thread::scope(|scope| {
            let stamp = scope.spawn(|| store.stamp_generation(5));
            let waits = (0..200).any(|_| {
                std::thread::sleep(std::time::Duration::from_millis(50));
                looks
                    .query_one(
                        "SELECT EXISTS (SELECT FROM pg_stat_activity
                                         WHERE datname = current_database()
                                           AND wait_event_type = 'Lock')",
                        &[],
                    )
                    .unwrap()
                    .get(0)
            });
            let free = looks
                .query(
                    "SELECT FROM book_partition_head WHERE partition = 'P1'
                        FOR UPDATE SKIP LOCKED",
                    &[],
                )
                .unwrap()
                .len();
            tx.commit().unwrap();
            assert!(waits, "the stamp did not wait on {holds}");
            stamp.join().unwrap().expect("stamped once let through");
            free
        });
        if free == 0 {
            held_on.push(holds);
        }
    }
    assert!(
        held_on.is_empty(),
        "the second held while it waited: {held_on:#?}"
    );
}

/// A migrate on a database stamped already waits for nobody at the control
/// head, which a raise holds as long as its COMMIT waits for a standby. One
/// that found a row unstamped, and waits there, judges it again once let
/// through: what the raise it waited for stamped is not stamped over.
#[test]
fn a_stamp_with_nothing_left_to_stamp_waits_for_no_raise() {
    let (url, store) = isolated();
    let mut raises = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut stamps_while = |writes: &str| {
        let mut raise = raises.transaction().unwrap();
        let held = "SELECT FROM book_partition_head WHERE partition = 'control' FOR UPDATE";
        assert_eq!(raise.query(held, &[]).unwrap().len(), 1);
        raise.batch_execute(writes).unwrap();
        std::thread::scope(|scope| {
            let stamp = scope.spawn(|| store.stamp_generation(5).unwrap());
            let answered = (0..60).any(|_| {
                std::thread::sleep(std::time::Duration::from_millis(50));
                stamp.is_finished()
            });
            raise.commit().unwrap();
            (answered, stamp.join().unwrap())
        })
    };
    let raised = stamps_while(
        "
                 UPDATE book_partition_head SET generation = 6 WHERE generation = 0;
                 UPDATE book_writer_group SET generation = 6 WHERE generation = 0;",
    );
    assert_eq!(raised, (false, 0), "stamped over what a raise stamped");
    assert_eq!(
        stamps_while(""),
        (true, 0),
        "it waited with nothing to stamp"
    );
}
