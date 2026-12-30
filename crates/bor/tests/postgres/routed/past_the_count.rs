//! What the book answers of a partition whose row in the record names a
//! writer group the store no longer has (M5 5.3; the owner map's rule,
//! migration 0051).

use super::*;

/// A partition whose row names a writer group past the count, lowered since:
/// "not the owner" names the group the count places it in, with no token,
/// since the row's is not that group's; at that group's member too, asked by
/// a token it does not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_past_the_count_is_answered_as_the_group_that_writes_it() {
    let h = blocking(two_databases);
    let partition = partition_of(1, 0);
    let account = accounts_in("ACC-PAST", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        let past = "UPDATE ownership_assignment SET writer_group = 2
                     WHERE store = 'bor' AND item = $1";
        assert_eq!(record.execute(past, &[&partition]).unwrap(), 1);
        for (owner, book) in [("g0", &h.zero.1), ("g1", &h.one.1)] {
            let item = (partition.as_str(), account.as_str());
            let above = Token::new(1, 1 << 40);
            let facts = facts_of(&asked_of(book, owner, item, above).unwrap_err());
            assert_eq!(facts.owner_segment, "g1", "at {owner}");
            assert_eq!((facts.owner_generation, facts.owner_epoch), (0, 0));
        }
        let named = Store::owner_named(h.zero.1.as_ref(), &partition, 1);
        assert_eq!(named.owner_segment, "g1");
    });
    blocking(move || drop(h));
}
