//! The book's change log read by a member whose map is behind a partition's
//! move between databases (M2 section 5, rules 3 and 4).

use super::*;

/// A member of group 0's that heard nothing of the move sends the read to
/// the database the partition left, whose head is let go. A follower that
/// applied what was written since was answered a head below its own, took it
/// for a change the record lost, and dropped the partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_change_log_read_by_a_member_behind_a_move_is_the_partitions_own() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-LOG-MOVED", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let behind = blocking(|| {
        let urls: Vec<&str> = h.urls.iter().map(|url| &**url).collect();
        let stores = moved_in::members_stores(&urls, &h.record, 0);
        let groups = stores[0].groups();
        meridian_bor::spread::Spread::new(stores, groups)
    });
    let read = |after| Store::read_changes(&behind, &partition, after, meridian_changes::PAGE_MOST);
    let before = blocking(|| read(0)).expect("read before the move").head;
    let (ended, _) = blocking(|| moved_in::moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &account, 2).await.unwrap();
    let written = blocking(|| Store::read_changes(h.one.1.as_ref(), &partition, before, 1 << 20))
        .expect("read by its writer");
    assert!(written.head > before && !written.changes.is_empty());

    assert_eq!(behind.of(&partition), 0, "its map is behind");
    let answered = blocking(|| read(written.head)).expect("read where the partition is");
    blocking(move || drop((behind, h)));
    assert_eq!(answered.head, written.head, "never below what was applied");
}
