//! Which database a partition is in, by the one the record names for it and
//! no database's heads (M2 2.2, "per-item database"; 6.2).

use super::*;

/// Group 1's partition the record places in database 2, neither group's
/// home, is found there by group 0's member with its owner's home silent;
/// one the record places nowhere is its owner's home's. No database is asked
/// for either, so neither is waited on.
#[test]
fn a_partition_is_in_the_database_the_record_names_with_its_owners_home_silent() {
    let placed = [(partition_of(1, 0), 2)];
    let silence = Arc::new(Silence::before(&url()));
    let h = databases_reached(3, None, &placed, &|d, url| match d {
        1 => silence.through(url),
        _ => url.to_string(),
    });
    silence.falls();
    let nowhere = (8..)
        .map(meridian_bor::store::partition_named)
        .find(|partition| meridian_changes::groups::owner(partition, 2) == 1)
        .unwrap();
    let (asked, named) = std::sync::mpsc::channel();
    for (partition, database) in [(placed[0].0.clone(), 2), (nowhere, 1)] {
        let (spread, asked) = (Arc::clone(&h.zero.1), asked.clone());
        let of = partition.clone();
        std::thread::spawn(move || asked.send(spread.of(&of)));
        let found = named.recv_timeout(Duration::from_secs(1));
        assert_eq!(found, Ok(database), "{partition}");
    }
    // Its connections to the silent database are left to end by themselves.
    std::mem::forget(h);
}
