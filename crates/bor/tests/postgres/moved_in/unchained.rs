//! A partition moved into another writer group's database is opened by
//! that group's writer without its chain taken again from the start (M2 4.2
//! step 5; section 6.8, "the hold is bounded, and nothing is refused inside
//! it"): the mover compared it under the hold, and the open goes by the
//! copy's last commit.

use super::*;

/// How many times `partition`'s whole chain is taken while `act` runs.
async fn whole_chains_during<F: std::future::Future>(partition: &str, act: F) -> (F::Output, u64) {
    let taken = Arc::new(AtomicU64::new(0));
    {
        let taken = Arc::clone(&taken);
        points::arm(
            "book.chain.whole",
            partition,
            Arc::new(move |_| {
                taken.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
    }
    let answered = act.await;
    points::disarm("book.chain.whole", partition);
    (answered, taken.load(Ordering::SeqCst))
}

/// The first write to a partition moved into another group's database is
/// answered with no chain taken from the start at its open: that chain
/// grows with the partition, and was taken inside the write's hold (PR CI
/// 52089942902: 11,445 entries chained past the hold, the write refused).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_first_write_after_a_move_into_another_group_takes_no_whole_chain_at_its_open() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 3);
    let accounts = accounts_in("ACC-UNCH-A", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, opens) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    assert_eq!(opens, 0, "the mover opened group 1's partition");
    assert!(
        blocking(|| heads_of(&h.urls, &partition))[1].let_go,
        "not opened yet"
    );
    let (written, chains) =
        whole_chains_during(&partition, write_once(&h.one.0, &accounts[0], 2)).await;
    written.unwrap();
    assert_eq!(chains, 0, "whole chains taken at the open");
    blocking(|| {
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened: {tips:?}");
        assert!(tips[1].head > tips[0].head, "written on there: {tips:?}");
    });
    blocking(move || drop(h));
}

/// What the open gives up, and what is so after: an entry of one account
/// altered in the middle of the target after the switch does not keep the
/// partition from opening, and another account's write is answered; the
/// altered account's own write is refused by its entry's digest; moved
/// back to the database that holds the true entries, those are served.
/// The scrub of the target's database names the altered entry and holds
/// nothing. That database keeps the altered row, so a later move into it
/// ends DigestDiffers until it is put right (by reading).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_entry_altered_in_the_target_after_the_switch_is_refused_at_its_accounts_next_write() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 3);
    let accounts = accounts_in("ACC-UNCH-B", &partition, 2, &h.zero.0, h.zero.1.as_ref()).await;
    for n in 1..=3 {
        write_once(&h.zero.0, &accounts[1], n).await.unwrap();
    }
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    let altered = blocking(|| {
        let mut client = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        client
            .batch_execute("SET session_replication_role = replica")
            .unwrap();
        client
            .query(
                "UPDATE book_entry SET body = body || '\\x00'::bytea
                  WHERE partition = $1 AND first_sequence =
                        (SELECT first_sequence FROM book_entry
                          WHERE partition = $1 AND account_id = $2
                          ORDER BY first_sequence OFFSET 1 LIMIT 1)
                 RETURNING first_sequence, last_sequence",
                &[&partition, &accounts[1]],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get::<_, i64>(0) as u64, row.get::<_, i64>(1) as u64))
            .collect::<Vec<_>>()
    });
    assert_eq!(altered.len(), 1, "one entry in the middle altered");
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    assert!(
        !blocking(|| heads_of(&h.urls, &partition))[1].let_go,
        "opened"
    );
    let found = blocking(|| PostgresStore::connect(&h.urls[1], 1).unwrap().scrub())
        .unwrap()
        .findings;
    let named: Vec<_> = found.iter().filter(|f| f.partition == partition).collect();
    assert_eq!(named.len(), 1, "the scrub's findings: {found:?}");
    assert!(
        (altered[0].0..=altered[0].1).contains(&named[0].sequence),
        "{named:?}, altered at {altered:?}"
    );
    let refused = write_once(&h.one.0, &accounts[1], 4).await.unwrap_err();
    assert!(refused.contains("does not match its digest"), "{refused}");
    let (back, _) = blocking(|| moved_counting_opens(&h, &partition, 0));
    assert!(matches!(back, Ended::Moved(..)), "{back:?}");
    write_once(&h.zero.0, &accounts[1], 5).await.unwrap();
    blocking(move || drop(h));
}
