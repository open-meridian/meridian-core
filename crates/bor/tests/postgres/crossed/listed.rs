//! A listing of every account over pages, of a book of several databases:
//! its later pages are held to the record as its first page read it (M2
//! section 5, rule 4; the review of PR 1b's reads, finding 2).

use super::*;
use meridian_bor::store::{AttributesRead, Scope, StoreError};

/// A page of one account's attributes: the account, and the next cursor.
fn page(h: &TwoDatabases, cursor: &str) -> Result<(Vec<String>, String), StoreError> {
    let read = AttributesRead {
        scope: Scope::Everything,
        account_id: String::new(),
        since: None,
        limit: 1,
        cursor: cursor.to_string(),
    };
    let page = blocking(|| h.zero.1.attributes(&read))?;
    let accounts = page.records.into_iter().map(|row| row.account_id);
    Ok((accounts.collect(), page.next_cursor))
}

/// Every page from the first on.
fn listed(h: &TwoDatabases) -> Vec<String> {
    let (mut accounts, mut cursor) = page(h, "").unwrap();
    while !cursor.is_empty() {
        let next = page(h, &cursor).unwrap();
        accounts.extend(next.0);
        cursor = next.1;
    }
    accounts
}

/// A book of two databases, an account in each: the first's, the second's
/// and the second's partition.
async fn one_in_each() -> (TwoDatabases, String, String, String) {
    let h = blocking(two_databases_handing_opens);
    let away = partition_of(1, 3);
    let mut accounts = Vec::new();
    for (partition, (bus, spread)) in [(&partition_of(0, 3), &h.zero), (&away, &h.one)] {
        let account = accounts_in("ACC-LISTED", partition, 1, bus, spread.as_ref())
            .await
            .remove(0);
        write_once(bus, &account, 1).await.unwrap();
        accounts.push(account);
    }
    blocking(|| {
        let own: Vec<_> = (0..2).map(|d| h.zero.1.database(d).clone()).collect();
        PostgresStore::read_owners_from(&own).unwrap();
    });
    let second = accounts.remove(1);
    (h, accounts.remove(0), second, away)
}

/// A partition moved to a database already paged, between two pages: the
/// next page is refused, and the listing asked for again gives each account
/// once. Before, its account was in no page and nothing said so.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_page_after_a_partition_moved_to_a_database_already_paged_is_refused() {
    let (h, first, second, away) = one_in_each().await;
    let (given, cursor) = page(&h, "").unwrap();
    assert_eq!(given, std::slice::from_ref(&first));
    blocking(|| {
        h.mover.begin(&away);
        let moved = h.mover.run(&away, 0, &Asked::default());
        assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
        h.zero.1.database(0).open_from_record(&away).unwrap();
    });
    let refused = page(&h, &cursor);
    assert!(
        matches!(&refused, Err(StoreError::Invalid(why)) if why.contains("from the first page")),
        "{refused:?}"
    );
    let mut again = listed(&h);
    again.sort();
    let mut both = vec![first, second];
    both.sort();
    assert_eq!(again, both, "asked again from the first page");
    blocking(move || drop(h));
}

/// The record not answering: a first page is answered, and a later one
/// refused to be asked again, naming the control database. It is answered
/// once the record is, an account opened meanwhile having moved nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_later_page_is_refused_by_name_while_the_record_does_not_answer() {
    let (h, first, second, _) = one_in_each().await;
    let renamed = |from: &str, to: &str| {
        blocking(|| {
            let mut admin = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
            let rename = format!("ALTER FUNCTION {from}(bigint, integer) RENAME TO {to}");
            admin.batch_execute(&rename).unwrap();
        });
    };
    renamed("ownership_changes_after", "changes_after_away");
    let (given, cursor) = page(&h, "").unwrap();
    let refused = page(&h, &cursor);
    renamed("changes_after_away", "ownership_changes_after");
    assert_eq!(given, [first]);
    assert!(
        matches!(&refused, Err(StoreError::Unavailable(why)) if why.contains("control database")),
        "{refused:?}"
    );
    let (bus, spread) = &h.zero;
    accounts_in(
        "ACC-LISTED-SINCE",
        &partition_of(0, 3),
        1,
        bus,
        spread.as_ref(),
    )
    .await;
    assert_eq!(page(&h, &cursor).unwrap().0, [second]);
    blocking(move || drop(h));
}

/// Every database keeps a `control` row, and the first's alone is the
/// record's. The second's, raised to a later token first, is no head of
/// `control`: not of the heads merged, a listing's mark or one account's.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn control_is_marked_at_the_first_databases_head_alone() {
    use meridian_bor::store::{InstructionsRead, CONTROL_PARTITION};
    use meridian_bus::read_after::Head;
    let (h, _, second, _) = one_in_each().await;
    let at = |epoch, sequence| Head {
        generation: 1,
        epoch,
        sequence,
    };
    let row = "UPDATE book_partition_head SET generation = 1, epoch = $1, sequence = $2 \
               WHERE partition = 'control'";
    blocking(|| {
        for (url, head) in h.urls.iter().zip([at(6, 500), at(7, 0)]) {
            let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let (epoch, sequence) = (head.epoch as i64, head.sequence as i64);
            assert_eq!(admin.execute(row, &[&epoch, &sequence]).unwrap(), 1);
        }
    });
    let spread = &h.zero.1;
    let heads = blocking(|| spread.heads()).unwrap();
    assert_eq!(heads[CONTROL_PARTITION], at(6, 500), "the heads merged");
    let read = InstructionsRead {
        since: None,
        limit: 100,
        cursor: String::new(),
    };
    let listed = blocking(|| spread.instructions(&read)).unwrap().as_of;
    assert_eq!(listed[CONTROL_PARTITION], at(6, 500), "a listing's");
    let read = AttributesRead {
        scope: Scope::Everything,
        account_id: second,
        since: None,
        limit: 1,
        cursor: String::new(),
    };
    let one = blocking(|| spread.attributes(&read)).unwrap().as_of;
    assert_eq!(one.get(CONTROL_PARTITION), None, "the second database's");
    blocking(move || drop(h));
}
