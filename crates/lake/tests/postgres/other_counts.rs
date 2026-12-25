//! A member whose counts of writer groups or databases are not the ones a
//! range was moved under (DL 2026-12-23, "A member whose counts differ"):
//! it reckons the range read where the ownership record does not name it.
//! What it answers is right, or refused; never the row a move left.

use super::held_split::{all, migrated, owned, recorded, started};
use super::let_go_latest::{keys_of, reading};
use super::moves::{now, opener, record_of, taken_of};
use super::never_split::{every_query, restated, written};
use super::*;
use meridian_changes::groups::Groups;
use meridian_clock::SystemClock;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
use meridian_lake::store::StoreError;

/// What a reader answered, by the kind of read; each refusal in its words.
type Said = Vec<(String, Result<String, String>)>;

/// Every kind of read of `a`'s dataset by `reader`: its rows, its counts,
/// and what else is told of it.
fn every_kind(a: &Across, reader: &Spread) -> Said {
    fn of<T, E: ToString>(
        kind: impl ToString,
        read: Result<T, E>,
        shown: impl FnOnce(T) -> String,
    ) -> (String, Result<String, String>) {
        let read = read.map(shown).map_err(|refused| refused.to_string());
        (kind.to_string(), read)
    }
    let dataset = a.dataset.as_str();
    let mut said = Vec::new();
    for (n, query) in every_query(a).iter().enumerate() {
        let kind = format!("read {n}: {:?} {}", query.data_type, query.latest_only);
        said.push(of(kind, reader.read(query), |rows| {
            format!("{:?}", keys_of(&rows))
        }));
    }
    let every = reader.read_dataset(dataset, DataType::Trade, i64::MAX, 0);
    said.push(of("the dataset", every, |rows| {
        format!("{:?}", keys_of(&rows))
    }));
    let dated = reader.dated_on(dataset, &["2026-10-07".to_string()], 0, 100);
    said.push(of("dated on", dated, |rows| {
        format!("{:?}", keys_of(&rows))
    }));
    said.push(of("counts", reader.counts(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("in force", reader.rows_in_force(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("unconverted", reader.unconverted_counts(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("closed days", reader.closed_day_counts(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("quality", reader.quality_counts(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("heads", reader.heads(), |by| {
        format!("{:?}", by.get(dataset))
    }));
    said.push(of("lowest kept", reader.lowest_kept(dataset), |at| {
        format!("{at:?}")
    }));
    said.push(of("dated range", reader.dated_range(dataset), |at| {
        format!("{at:?}")
    }));
    said
}

/// A dataset never split, moved to writer group `target` of `count` over two
/// databases, and so to database 1, then restated there: read by a member
/// of `groups` groups over `databases` databases, one that had read it
/// before the move and one that had not.
fn read_at_other_counts(tag: &str, count: u32, target: u32, groups: u32, databases: usize) {
    let a = written(tag);
    let record = record_of(&tag.replace('-', "_"), &a.dataset, count, (0, 0));
    let member = |group: u32| -> Vec<Arc<PostgresStore>> {
        let groups = Groups::new(group, count).unwrap();
        let store = |d: usize| {
            PostgresStore::connect(&a.urls[d], 4)
                .unwrap()
                .with_groups(groups)
                .with_databases(2)
                .in_database(d as u32)
        };
        (0..2).map(|d| Arc::new(store(d))).collect()
    };
    let writer = |group: u32| {
        let stores = member(group);
        let writer = Spread::new(stores.clone(), stores[0].groups());
        writer.adopt().unwrap();
        writer
    };
    // The head at the record's token, as its writer's take leaves it.
    let taken = |d: usize| {
        let token = now(&record, &a.dataset).token;
        postgres::Client::connect(&a.urls[d], postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
                &[
                    &a.dataset,
                    &(token.generation as i32),
                    &(token.epoch as i64),
                ],
            )
            .unwrap();
    };
    let third = (databases > 2).then(two_databases);
    let extra = third.as_ref().map(|urls| &urls[0]);
    let of = |groups: u32, extra: Option<&Scratch>| reading(&a, extra, groups, Some(&record));
    writer(target);
    let kept = of(groups, extra);
    let sound = of(count, None);
    // Before the move, it reads as a sound member does.
    if groups == 1 {
        assert_eq!(
            every_kind(&a, &kept),
            every_kind(&a, &sound),
            "before the move"
        );
    }
    let stores = member(0);
    let moves = Settings {
        switch: std::time::Duration::from_secs(5),
        ..Default::default()
    };
    let mover = Mover::new(
        stores.clone(),
        stores[0].groups(),
        moves,
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_of(&record, "lake-0", count));
    let ended = mover.run(&a.dataset, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    taken(1);
    let judged = |when: &str| {
        let right = every_kind(&a, &of(count, None));
        assert!(
            right.iter().all(|(_, read)| read.is_ok()),
            "{when}: {right:#?}"
        );
        assert_eq!(
            every_kind(&a, &sound),
            right,
            "{when}: a sound member's map followed"
        );
        let mut wrong = Vec::new();
        for (who, reader) in [("kept", &kept), ("new", &of(groups, extra))] {
            for ((kind, read), (_, right)) in every_kind(&a, reader).iter().zip(&right) {
                let stands = match read {
                    Ok(_) => read == right,
                    Err(words) => words.contains(&a.dataset) && words.contains("database 1"),
                };
                if !stands {
                    wrong.push(format!("{who}, {kind}: {read:?}, not {right:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{when}:\n{}", wrong.join("\n"));
    };
    judged("moved");
    // By its owner seated in the record: the switch left the head under the
    // record's token, which a writer of no seat is fenced by.
    restated(&a, &started(&a.urls, target, count, &record).lake);
    taken(1);
    judged("restated");
}

/// The count of writer groups lowered past the group a dataset was moved to.
#[test]
fn a_moved_dataset_is_answered_rightly_or_refused_at_a_lowered_group_count() {
    read_at_other_counts("lake-counts-lowered", 2, 1, 1, 2);
}

/// The count of databases raised: the dataset's group is then reckoned to
/// write the database it was moved from.
#[test]
fn a_moved_dataset_is_answered_rightly_or_refused_at_a_raised_database_count() {
    read_at_other_counts("lake-counts-raised", 4, 3, 4, 3);
}

/// A row for a moved dataset sent through a seated writer of `groups` groups
/// over `databases` databases, the record's counts being `count` and two:
/// refused, no row held anywhere, and its owner writes on.
fn write_at_other_counts(tag: &str, count: u32, target: u32, groups: u32, databases: usize) {
    let urls = super::databases(databases);
    let record = recorded(tag, &urls[..2], count);
    let members = all(&urls[..2], count, &record);
    let dataset = owned("othercounts", &[(count, 0), (groups, 0)]);
    let row = |key: &str| vec![trade(&dataset, key, "BTC-USD", 10)];
    members[0].lake.record(&dataset, row("t0"), 1_000).unwrap();
    let zero = &members[0];
    let moves = Settings {
        switch: std::time::Duration::from_secs(5),
        ..Default::default()
    };
    let clock = Arc::new(SystemClock);
    let mover = Mover::new(zero.stores.clone(), zero.stores[0].groups(), moves, clock)
        .through_record(opener(&record), taken_of(&record, "lake-0", count));
    let ended = mover.run(&dataset, target, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    for member in &members {
        member.lake.read_owners_again().unwrap();
    }
    let to = &members[target as usize].lake;
    to.record(&dataset, row("t1"), 2_000).unwrap();
    let named = now(&record, &dataset);
    migrated(&record, &urls, groups);
    let held = || -> Vec<i64> {
        urls.iter()
            .map(|url| {
                postgres::Client::connect(url, postgres::NoTls)
                    .unwrap()
                    .query_one(
                        "SELECT count(*) FROM lake_row WHERE dataset = $1",
                        &[&dataset],
                    )
                    .unwrap()
                    .get(0)
            })
            .collect()
    };
    let before = held();
    let stale = started(&urls, 0, groups, &record);
    let wrote = stale.lake.record(&dataset, row("late"), 3_000);
    assert_eq!(now(&record, &dataset), named, "{wrote:?}");
    // Or, before any token is compared, for a database its take never
    // raised: no identity of it is held (M2 3.3).
    let not_raised = |words: &String| words == meridian_changes::timeline::NOT_GOOD_HERE;
    assert!(
        matches!(
            &wrote,
            Err(StoreError::Fenced(_) | StoreError::NotOwned { .. })
        ) || matches!(&wrote, Err(StoreError::Unavailable(words)) if not_raised(words)),
        "{wrote:?}"
    );
    assert_eq!(held(), before, "{wrote:?}");
    let on = to.record(&dataset, row("t2"), 4_000);
    assert_eq!(on.unwrap().recorded, 1, "its owner writes on");
}

/// A seated writer of a lowered group count.
#[test]
fn a_writer_of_a_lowered_group_count_writes_no_moved_dataset() {
    write_at_other_counts("lake-writes-lowered", 2, 1, 1, 2);
}

/// A seated writer of a raised database count.
#[test]
fn a_writer_of_a_raised_database_count_writes_no_moved_dataset() {
    write_at_other_counts("lake-writes-raised", 4, 3, 4, 3);
}

/// The record silent, a member of the record's own counts answers a moved
/// dataset by the map it holds: one from before the move is refused or
/// right, never as the source was left; one from after it answers.
#[test]
fn with_the_record_silent_a_moved_dataset_is_answered_by_the_map_held() {
    let a = written("lake-counts-silent");
    let record = record_of("lake_counts_silent", &a.dataset, 2, (0, 0));
    let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let member = || {
        let groups = Groups::new(0, 2).unwrap();
        let store = |d: usize| {
            let store = PostgresStore::connect(&a.urls[d], 4)
                .unwrap()
                .with_groups(groups)
                .with_databases(2)
                .in_database(d as u32);
            let (silent, open) = (Arc::clone(&silent), opener(&record));
            let opened = move || {
                if silent.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err("connection refused".to_string());
                }
                open()
            };
            store.places_through_record(Arc::new(opened), Arc::new(|| None));
            Arc::new(store)
        };
        Spread::new((0..2).map(store).collect(), groups)
    };
    let (before, after) = (member(), member());
    every_kind(&a, &before);
    let mover = a
        .mover()
        .through_record(opener(&record), super::moves::mover_of(&record));
    let ended = mover.run(&a.dataset, 1, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let token = now(&record, &a.dataset).token;
    postgres::Client::connect(&a.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET generation = $2, epoch = $3 WHERE dataset = $1",
            &[
                &a.dataset,
                &(token.generation as i32),
                &(token.epoch as i64),
            ],
        )
        .unwrap();
    let right = every_kind(&a, &after);
    assert!(right.iter().all(|(_, read)| read.is_ok()), "{right:#?}");
    silent.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(every_kind(&a, &after), right, "the map of after the move");
    for ((kind, read), (_, right)) in every_kind(&a, &before).iter().zip(&right) {
        assert!(
            read.is_err() || read == right,
            "{kind}: {read:?}, not {right:?}"
        );
    }
}
