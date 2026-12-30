//! The mover's sweep beside a silent database (M2 6.2; DL 2026-12-25 02:12,
//! 4): asked once, whatever the number of datasets the others hold.

use super::*;
use meridian_changes::now_ns;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};

/// Five datasets in the first database and the second silent: the sweep
/// waits for it once, under the lock every move takes, and each dataset is
/// left as it is. Before, it was asked of again for each dataset, twice.
/// Answering again, it is asked by the next sweep.
#[test]
fn a_sweep_asks_a_silent_database_once_whatever_the_datasets_beside_it() {
    let lake = Lake::new();
    let datasets: Vec<String> = (0..5)
        .map(|n| lake.standing_in(0, &format!("swept{n}")).0)
        .collect();
    let named: Vec<&str> = datasets.iter().map(String::as_str).collect();
    let record = super::super::split::seeded("lake_silent_sweep", 2, &named);
    let (stores, _member) = lake.fresh();
    let mover = Mover::new(
        stores,
        Groups::new(0, 2).unwrap(),
        Settings::default(),
        Arc::new(SystemClock),
    )
    .through_record(
        super::super::moves::opener(&record),
        super::super::moves::mover_of(&record),
    );
    let mut admin = lake.silent(1);
    admin
        .batch_execute("LOCK TABLE lake_latest IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let asked = now_ns();
    assert_eq!(mover.sweep().len(), 0, "nothing to move");
    let took = Duration::from_nanos((now_ns() - asked) as u64);
    assert!(took >= Duration::from_secs(1), "not silent: {took:?}");
    assert!(took < Duration::from_secs(4), "asked again: {took:?}");
    admin.batch_execute("ROLLBACK").unwrap();
    for dataset in &datasets {
        assert_eq!((lake.heads(0, dataset), lake.heads(1, dataset)), (1, 0));
    }
    let asked = now_ns();
    mover.sweep();
    let took = Duration::from_nanos((now_ns() - asked) as u64);
    assert!(took < Duration::from_secs(1), "answering again: {took:?}");
}

/// Three writer groups over the two databases, groups 0 and 2 writing the
/// first and both seated: a dataset of group 0's in it, group 2's by the
/// count, and group 0's mover, which waits for a rollout as a member's does.
fn beside(lake: &Lake, tag: &str) -> (Mover, Arc<PostgresStore>, String) {
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| owner(dataset, 3) == 2)
        .unwrap();
    let stores_of = |group: u32| -> Vec<Arc<PostgresStore>> {
        (0..2)
            .map(|d| {
                let url = &lake.urls[d as usize];
                let joined = if url.contains('?') { '&' } else { '?' };
                let bounded = format!("{url}{joined}options=-c%20statement_timeout%3D1000");
                let store = PostgresStore::connect(&bounded, 4).unwrap();
                let store = store.with_groups(Groups::new(group, 3).unwrap());
                Arc::new(store.with_databases(2).in_database(d))
            })
            .collect()
    };
    let one_group = PostgresStore::connect(&lake.urls[0], 1).unwrap();
    one_group.adopt().unwrap();
    one_group
        .record(&dataset, vec![day(&dataset, "LCL-BTC", 1)], 1_000)
        .unwrap();
    postgres::Client::connect(&lake.urls[0], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET writer_group = 0 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    let tag = format!("lake_silent_{tag}");
    let record = super::super::split::seeded(&tag, 3, &[&dataset]);
    let open: Arc<meridian_lake::partition_moves::OpenRecord> = Arc::new({
        // Kept by what opens it: the mover outlives this fixture.
        let (record, open) = (record.clone(), super::super::moves::opener(&record));
        move || {
            let _kept = &record;
            open()
        }
    });
    let stores = stores_of(0);
    let zero = stores[0].clone();
    let held = super::super::split::Held::default();
    let seat = super::super::split::wired(&stores[0], open.clone(), &held);
    super::super::split::taken_over(&stores[0], &record, (0, 3), "lake-0", Some(&held));
    let two = stores_of(2);
    let twos = super::super::split::Held::default();
    super::super::split::wired(&two[0], open.clone(), &twos);
    super::super::split::taken_over(&two[0], &record, (2, 3), "lake-2", Some(&twos));
    let mover = Mover::new(
        stores,
        Groups::new(0, 3).unwrap(),
        Settings::default(),
        Arc::new(SystemClock),
    )
    .through_record(open, seat)
    .waiting_for_rollout("this".into(), Duration::from_secs(60));
    (mover, zero, dataset)
}

/// A move by hand within the first database, the second silent: the record
/// names the first, so the second's silence is no answer about where the
/// range stands, and the move is made. Before, it was refused until the
/// second answered.
#[test]
fn a_move_by_hand_within_one_database_is_made_beside_a_silent_one() {
    let lake = Lake::new();
    let (mover, _zero, dataset) = beside(&lake, "byhand");
    let _admin = lake.silent(1);
    let ended = mover.run(&dataset, 2, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let row = super::super::moves::range_row(&lake.urls[0], &dataset);
    assert_eq!((row.0, row.3.as_str()), (2, "open"));
}

/// The count's move alike: the sweep makes it beside the silent database.
/// Before, the range was left until that database answered.
#[test]
fn the_counts_move_within_one_database_is_made_beside_a_silent_one() {
    let lake = Lake::new();
    let (mover, _zero, dataset) = beside(&lake, "bycount");
    let _admin = lake.silent(1);
    let ended = mover.sweep();
    assert!(matches!(ended[..], [Ended::Moved(_)]), "{ended:?}");
    let row = super::super::moves::range_row(&lake.urls[0], &dataset);
    assert_eq!((row.0, row.3.as_str()), (2, "open"));
}

/// A split dataset's ranges the count would move are left beside a silent
/// database, which may hold the lineage that says an admin placed them by
/// hand, and it is asked once; they are moved once it answers.
#[test]
fn the_counts_moves_of_a_split_datasets_ranges_wait_for_a_silent_database() {
    let lake = Lake::new();
    let (mover, zero, dataset) = beside(&lake, "splitcount");
    zero.split_partition(&dataset, "tests", "a test", 1_500)
        .unwrap();
    let mut admin = lake.silent(1);
    let asked = now_ns();
    let ended = mover.sweep();
    let took = Duration::from_nanos((now_ns() - asked) as u64);
    assert!(ended.is_empty(), "{ended:?}");
    assert!(took < Duration::from_secs(2), "asked again: {took:?}");
    admin.batch_execute("ROLLBACK").unwrap();
    let ended = mover.sweep();
    assert!(
        matches!(ended[..], [Ended::Moved(_), Ended::Moved(_)]),
        "{ended:?}"
    );
}

/// A move by hand that stops at its first look, the database the record
/// names silent, frees its dataset: asked again, it is made. Before, every
/// later move of the dataset, by hand or by the count, was refused as beside
/// one under way until the mover started again.
#[test]
fn a_move_stopped_at_its_first_look_leaves_its_dataset_free_to_move() {
    let lake = Lake::new();
    let (mover, _zero, dataset) = beside(&lake, "freed");
    assert!(mover.begin(&dataset));
    let mut admin = lake.silent(0);
    let stopped = mover.run(&dataset, 2, &Asked::default());
    assert!(
        matches!(stopped, Err(StoreError::Unavailable(_))),
        "{stopped:?}"
    );
    admin.batch_execute("ROLLBACK").unwrap();
    assert!(mover.begin(&dataset), "still under way: {stopped:?}");
    let ended = mover.run(&dataset, 2, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
}

/// Database `d` taking no session until [`Refusing::ends`]: a pool's
/// connection is waited for until the pool gives up, half a minute.
struct Refusing(postgres::Client, String);

impl Refusing {
    fn sessions_of(lake: &Lake, d: usize) -> Refusing {
        let name: String = postgres::Client::connect(&lake.urls[d], postgres::NoTls)
            .unwrap()
            .query_one("SELECT current_database()::text", &[])
            .unwrap()
            .get(0);
        let mut admin = postgres::Client::connect(&test_database(), postgres::NoTls).unwrap();
        admin
            .batch_execute(&format!(
                "ALTER DATABASE \"{name}\" WITH ALLOW_CONNECTIONS false"
            ))
            .unwrap();
        admin
            .execute(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname = $1",
                &[&name],
            )
            .unwrap();
        Refusing(admin, name)
    }

    fn ends(mut self) {
        let allowed = format!("ALTER DATABASE \"{}\" WITH ALLOW_CONNECTIONS true", self.1);
        self.0.batch_execute(&allowed).unwrap();
    }
}

/// The sweep beside a database that takes no session at all: one wait for a
/// connection of its pool, whatever the datasets beside it. Before, each
/// dataset's lineage waited one more out, at home already or not, under the
/// lock every move takes.
#[test]
fn a_sweep_waits_for_one_connection_of_a_database_that_refuses_them_all() {
    let lake = Lake::new();
    let datasets: Vec<String> = (0..3)
        .map(|n| lake.standing_in(0, &format!("refused{n}")).0)
        .collect();
    let named: Vec<&str> = datasets.iter().map(String::as_str).collect();
    let record = super::super::split::seeded("lake_refused_sweep", 2, &named);
    let (stores, _member) = lake.fresh();
    let mover = Mover::new(
        stores,
        Groups::new(0, 2).unwrap(),
        Settings::default(),
        Arc::new(SystemClock),
    )
    .through_record(
        super::super::moves::opener(&record),
        super::super::moves::mover_of(&record),
    );
    let refusing = Refusing::sessions_of(&lake, 1);
    let asked = now_ns();
    let ended = mover.sweep();
    let took = Duration::from_nanos((now_ns() - asked) as u64);
    refusing.ends();
    assert_eq!(ended.len(), 0, "nothing to move");
    assert!(took >= Duration::from_secs(5), "not refused: {took:?}");
    assert!(took < Duration::from_secs(45), "asked again: {took:?}");
}

/// The ownership record silent from a sweep's middle: the ranges the count
/// would move wait for one session of it, not one each.
#[test]
fn a_record_that_goes_silent_in_a_sweep_is_asked_once_more_and_no_more() {
    let lake = Lake::new();
    let datasets: Vec<String> = (0..4)
        .map(|n| lake.standing_in(1, &format!("unrecorded{n}")).0)
        .collect();
    let named: Vec<&str> = datasets.iter().map(String::as_str).collect();
    let record = super::super::split::seeded("lake_record_silent", 2, &named);
    let (stores, _member) = lake.fresh();
    let opened = super::super::moves::opener(&record);
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = asked.clone();
    let mover = Mover::new(
        stores,
        Groups::new(0, 2).unwrap(),
        Settings::default(),
        Arc::new(SystemClock),
    )
    .through_record(
        Arc::new(move || {
            // The sweep's list is answered, and nothing after it.
            match counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => opened(),
                _ => Err("no session within its bound".to_string()),
            }
        }),
        super::super::moves::mover_of(&record),
    );
    let ended = mover.sweep();
    assert!(ended.is_empty(), "{ended:?}");
    let asked = asked.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(asked, 2, "sessions of the record asked for");
}
