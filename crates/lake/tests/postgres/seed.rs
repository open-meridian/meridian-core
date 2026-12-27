//! v32 item 1's stage, part 2: the ownership record seeded from the lake's
//! databases (M2 2.4, 2.5): each dataset and range with the database its
//! open head is in and its greatest epoch, the lake's `control` from
//! database 0 alone, and a pointer head with no open head anywhere refused
//! by name.

use super::*;
use meridian_changes::assignment::{self, Item};
use meridian_changes::groups::owner;
use meridian_changes::seat::{self, Seat};

/// What one lake database's migrate seeds, as `meridian_member::record`
/// seeds it: its groups' seats, then its items in `database`.
fn seed_database(record: &mut postgres::Client, store: &PostgresStore, database: u32) {
    for (group, epoch) in store.seed_epochs(2).unwrap() {
        let seat = Seat {
            store: "lake".into(),
            writer_group: group,
            writer_groups: 2,
        };
        seat::seed(record, &seat, epoch).unwrap();
    }
    for head in store.seed_heads(2, database, 2).unwrap() {
        assignment::seed_head(record, "lake", database, &head).unwrap();
    }
}

/// M2 2.5 at two writer groups and two databases: a dataset moved out of
/// its group's home database (a pointer there, its open head written in the
/// other) is seeded with the database its open head is in and that head's
/// epoch, whichever database seeds first; `control` is database 0's, at
/// group 0; and a dataset whose only head is a pointer stops the check by
/// name.
#[test]
fn the_lake_seed_takes_each_datasets_open_head_and_stops_at_a_pointer_alone() {
    clocked();
    let urls = two_databases();
    let named = |group: u32, tag: &str| loop {
        let dataset = unique(&format!("{tag}-1:daily"));
        if owner(&dataset, 2) == group {
            break dataset;
        }
    };
    // Group 1's home is database 1: moved to group 0, in database 0.
    let (moved, alone) = (named(1, "seed-moved"), named(1, "seed-alone"));
    let plant = |url: &Scratch, statements: &str| {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .batch_execute(statements)
            .unwrap()
    };
    plant(
        &urls[1],
        &format!(
            "INSERT INTO lake_partition (dataset, head, epoch, writer_group) VALUES
                 ('{moved}', 4, -1, 0), ('{alone}', 2, -1, 0)"
        ),
    );
    plant(
        &urls[0],
        &format!(
            "INSERT INTO lake_partition (dataset, head, epoch, writer_group) VALUES
                 ('{moved}', 9, 17, 0)"
        ),
    );
    let record_url = Scratch::ownership_record(
        &test_database(),
        &unique("lake_seed").replace(['-', ':'], "_"),
    );
    let mut record = postgres::Client::connect(&record_url, postgres::NoTls).unwrap();
    let stores: Vec<PostgresStore> = urls
        .iter()
        .map(|url| PostgresStore::connect(url, 2).unwrap())
        .collect();
    assert!(
        stores[1]
            .seed_heads(2, 1, 2)
            .unwrap()
            .iter()
            .all(|head| head.item != meridian_changes::CONTROL),
        "control is database 0's alone"
    );
    seed_database(&mut record, &stores[1], 1);
    seed_database(&mut record, &stores[0], 0);
    let now = |record: &mut postgres::Client, item: &str| {
        assignment::now(
            record,
            &Item {
                store: "lake".into(),
                item: item.into(),
            },
        )
        .unwrap()
        .unwrap()
    };
    let seeded = now(&mut record, &moved);
    assert_eq!(
        (seeded.writer_group, seeded.database),
        (0, Some(0)),
        "{seeded:?}"
    );
    assert!(seeded.token.epoch >= 17, "{seeded:?}");
    let control = now(&mut record, meridian_changes::CONTROL);
    assert_eq!((control.writer_group, control.database), (0, Some(0)));
    let refused = seat::check_seed(&mut record, "lake").expect_err("a pointer alone");
    assert!(
        refused.contains(&format!(
            "item seed refused: lake's item {alone} has a pointer head and no open head anywhere"
        )),
        "{refused}"
    );
}

/// M2 2.5, review-b1-rows-1-2 F2: what a lake database holds for the seed
/// is read as one snapshot of it: a writer raising `control` between the
/// reads is read wholly or not at all.
#[test]
fn the_lake_seed_reads_its_database_as_one_snapshot() {
    let (url, store) = isolated("lake_seed_snapshot");
    let plant = |url: &Scratch, statements: &str| {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .batch_execute(statements)
            .unwrap();
    };
    plant(
        &url,
        "UPDATE lake_change_head SET epoch = 5 WHERE partition = 'control'",
    );
    let raised = url.clone();
    meridian_changes::moves::points::arm(
        "lake.seed.read",
        "seed",
        Arc::new(move |_| {
            plant(
                &raised,
                "UPDATE lake_change_head SET epoch = 50 WHERE partition = 'control'",
            );
            Ok(())
        }),
    );
    let held = store.seed_held(1, 0, 1);
    meridian_changes::moves::points::disarm("lake.seed.read", "seed");
    let held = held.unwrap();
    let control = held
        .heads
        .iter()
        .find(|head| head.item == meridian_changes::CONTROL)
        .unwrap();
    assert_eq!(
        control.epoch, 5,
        "one snapshot: control's head as the epochs read it, not the raise after them"
    );
    assert!(
        held.epochs.iter().all(|(_, epoch)| *epoch < 50),
        "{:?}",
        held.epochs
    );
}

/// M2 2.4, 2.5 ("shard fences included"; ruled 2026-12-14): the lake's
/// shard fences are read for the seed, each (instance, shard) and its epoch.
#[test]
fn the_lake_seed_reads_its_shard_fences() {
    let (fenced_url, store) = isolated("lake_seed_shards");
    postgres::Client::connect(&fenced_url, postgres::NoTls)
        .unwrap()
        .batch_execute(
            "INSERT INTO lake_shard_fence (instance, shard, epoch) VALUES ('plugin-x', 1, 9)",
        )
        .unwrap();
    let fences = vec![seat::ShardFence {
        instance: "plugin-x".into(),
        shard: 1,
        epoch: 9,
    }];
    assert_eq!(store.seed_shards().unwrap(), fences);
    assert_eq!(
        store.seed_held(1, 0, 1).unwrap().shards,
        fences,
        "the migrate reads them in the seed's one snapshot"
    );
}

/// Review-b1-rows-1-2 F10 (ruled into part 3a with the lineage): a range a
/// split closed admits no write and has no writer to fence -- its rows are
/// read up to its close, through the store's lineage -- so it is no item of
/// the record's (M2 2.2's states are `open` and `moving`; 2.5's seed names
/// no lineage). Its children, open, are items.
#[test]
fn a_range_a_split_closed_is_not_seeded_as_an_item() {
    let (url, store) = isolated("lake_seed_closed");
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .batch_execute(
            "INSERT INTO lake_partition (dataset, head, epoch, writer_group, closed_at) VALUES
                 ('split-1:daily', 5, 7, 0, 5);
             INSERT INTO lake_partition (dataset, head, epoch, writer_group, lo, hi, parent)
             VALUES ('split-1:daily/0-32767', 8, 7, 0, 0, 32767, 'split-1:daily'),
                    ('split-1:daily/32768-65535', 6, 7, 0, 32768, 65535, 'split-1:daily')",
        )
        .unwrap();
    let items: Vec<String> = store
        .seed_heads(1, 0, 1)
        .unwrap()
        .into_iter()
        .map(|head| head.item)
        .filter(|item| item.starts_with("split-1"))
        .collect();
    assert_eq!(
        items,
        vec![
            "split-1:daily/0-32767".to_string(),
            "split-1:daily/32768-65535".to_string()
        ]
    );
}

/// Whatever a session holds of what the stamp writes, the stamp waits for it
/// holding no range that comes after it in the raise's order: the control
/// head, the group rows, then the ranges by name. The second's row stands
/// before the first's in the table, so a stamp that locks as it scans holds
/// the second while it waits. Both cases are run before either is said.
#[test]
fn the_stamp_locks_what_it_writes_in_the_raises_order() {
    let mut held_on = Vec::new();
    for holds in [
        "SELECT FROM lake_partition WHERE dataset = 'a:first' FOR UPDATE",
        "SELECT FROM lake_writer_group WHERE writer_group = 1 FOR SHARE",
    ] {
        let (url, store) = isolated("lake_stamp_locks");
        let mut other = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        other
            .batch_execute(
                "DELETE FROM lake_partition WHERE dataset IN ('a:first', 'b:second');
                 INSERT INTO lake_writer_group (writer_group, epoch, origin) VALUES (1, 3, '')
                 ON CONFLICT DO NOTHING;
                 INSERT INTO lake_partition (dataset, head, epoch, writer_group, state)
                 VALUES ('b:second', 7, 3, 0, 'open'), ('a:first', 7, 3, 0, 'open');",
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
                    "SELECT FROM lake_partition WHERE dataset = 'b:second'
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
    let (url, store) = isolated("lake_stamp_free");
    let mut raises = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut stamps_while = |writes: &str| {
        let mut raise = raises.transaction().unwrap();
        let held = "SELECT FROM lake_change_head WHERE partition = 'control' FOR UPDATE";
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
                 UPDATE lake_change_head SET generation = 6 WHERE generation = 0;
                 UPDATE lake_writer_group SET generation = 6 WHERE generation = 0;
                 UPDATE lake_partition SET generation = 6 WHERE generation = 0;",
    );
    assert_eq!(raised, (false, 0), "stamped over what a raise stamped");
    assert_eq!(
        stamps_while(""),
        (true, 0),
        "it waited with nothing to stamp"
    );
}
