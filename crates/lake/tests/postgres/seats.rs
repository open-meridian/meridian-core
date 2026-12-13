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
