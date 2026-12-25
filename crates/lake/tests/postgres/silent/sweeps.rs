//! The mover's sweep beside a silent database (M2 6.2; DL 2026-12-25 02:12,
//! 4): asked once, whatever the number of datasets the others hold.

use super::*;
use meridian_changes::now_ns;
use meridian_lake::partition_moves::{Mover, Settings};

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
