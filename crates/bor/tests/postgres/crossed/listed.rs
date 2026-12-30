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
    let h = blocking(two_databases);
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
        matches!(&refused, Err(StoreError::RecordUnread(why)) if why.contains("control database")),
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
        ..Head::default()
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

/// Every page of a listing of the trading instructions says `control`'s head,
/// in its watermark and as `control_sequence`, though the first database has
/// given all of its own by then: a caller that keeps the last page's took it
/// for 0, and never let a lifted instruction go.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_page_of_the_instructions_says_controls_head() {
    use meridian_bor::order_service::{LIST_TRADING_INSTRUCTIONS, SET_TRADING_INSTRUCTION};
    use meridian_bor::store::CONTROL_PARTITION;
    let (h, _, second, _) = one_in_each().await;
    let by_instance = TradingInstructionTarget {
        instance_id: unique("plugin"),
        ..Default::default()
    };
    let by_account = TradingInstructionTarget {
        account_id: second,
        ..Default::default()
    };
    for ((bus, _), target) in [(&h.zero, by_instance), (&h.one, by_account)] {
        let set = SetTradingInstructionRequest {
            target: Some(target),
            value: TradingInstructionValue::Pause as i32,
            reason: "pause".into(),
            setter_level: SetterLevel::DeploymentAdmin as i32,
            idempotency_key: String::new(),
        };
        send_order(bus, SET_TRADING_INSTRUCTION, &set, Some(PERSON), None)
            .await
            .unwrap();
    }
    let control = [CONTROL_PARTITION.to_string()];
    let head = blocking(|| h.zero.1.database(0).heads_of(&control)).unwrap()[CONTROL_PARTITION];
    assert!(head.sequence > 0 && head.epoch > 0, "{head}");
    let (mut pages, mut cursor) = (Vec::new(), String::new());
    loop {
        let read = ListTradingInstructionsRequest {
            page_size: 1,
            cursor,
            ..Default::default()
        };
        let given = send_order(&h.zero.0, LIST_TRADING_INSTRUCTIONS, &read, None, None).await;
        let page = ListTradingInstructionsReply::decode(&given.unwrap()[..]).unwrap();
        let mark = page.watermark.unwrap_or_default().partitions;
        let marked = mark.iter().find(|at| at.partition == CONTROL_PARTITION);
        pages.push((
            page.control_sequence,
            marked.map(|at| (at.epoch, at.sequence)),
        ));
        cursor = page.next_cursor;
        if cursor.is_empty() {
            break;
        }
    }
    assert!(pages.len() > 1, "{pages:?}");
    let every = (head.sequence, Some((head.epoch, head.sequence)));
    assert!(pages.iter().all(|page| *page == every), "{head}: {pages:?}");
    blocking(move || drop(h));
}

/// The second's partition as the first database holds it: let go, past where
/// its owner stands since a failover lost its tail. No page that stops
/// before the owner's database marks it there, nor do the heads merged. With
/// its owner's row let go too, from a move's close to its open, it is still
/// named: where the record places it, under the token it was closed under.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_is_marked_at_its_owners_head_though_a_let_go_row_is_past_it() {
    use meridian_bus::read_after::Head;
    let (h, _, _, away) = one_in_each().await;
    let its = blocking(|| h.zero.1.database(1).heads()).unwrap()[&away];
    assert!(its.epoch > 0 && its.sequence > 0, "{its}");
    let set = |database: usize, set: &str| {
        blocking(|| {
            let mut admin = postgres::Client::connect(&h.urls[database], postgres::NoTls).unwrap();
            let row = format!("UPDATE book_partition_head SET {set} WHERE partition = $1");
            assert_eq!(admin.execute(&row, &[&away]).unwrap(), 1);
        })
    };
    let past = its.sequence + 5;
    set(
        0,
        &format!("state = 'let-go', epoch = 0, sequence = {past}"),
    );
    let read = AttributesRead {
        scope: Scope::Everything,
        account_id: String::new(),
        since: None,
        limit: 1,
        cursor: String::new(),
    };
    let marked = || {
        let page = blocking(|| h.zero.1.attributes(&read)).unwrap();
        assert!(page.next_cursor.starts_with("1@"), "{}", page.next_cursor);
        page.as_of[&away]
    };
    assert_eq!(marked(), its, "a page of the first database alone");
    assert_eq!(blocking(|| h.zero.1.heads()).unwrap()[&away], its);

    set(1, "state = 'let-go'");
    let closed = Head {
        let_go: true,
        ..its
    };
    assert_eq!(marked(), closed, "a page of the first database alone");
    assert_eq!(blocking(|| h.zero.1.heads()).unwrap()[&away], closed);
    blocking(move || drop(h));
}
