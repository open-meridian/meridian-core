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
