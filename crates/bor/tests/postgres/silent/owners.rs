//! Whose an ID is, asked of several databases (`Spread::owner`; DL
//! 2026-12-24 00:14, B): the first that names an owner is taken, so an ID
//! may never name two accounts, a copy a move let go included.

use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_bor::store::Record;
use std::collections::{BTreeMap, BTreeSet};

/// Each record an act may name by its ID alone, and its table.
const NAMED: [(&str, &str); 7] = [
    ("book_order", "order_id"),
    ("book_placement", "placement_id"),
    ("book_change_request", "change_request_id"),
    ("book_locate", "locate_record_id"),
    ("book_execution", "execution_id"),
    ("book_booking", "booking_id"),
    ("book_alert", "alert_id"),
];

/// Each ID the databases at `urls` hold, with each account a database
/// names for it and how many databases hold it.
fn named_in(urls: &[Scratch]) -> BTreeMap<(String, String), (BTreeSet<String>, usize)> {
    let mut named = BTreeMap::<_, (BTreeSet<String>, usize)>::new();
    for url in urls {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        for (table, id) in NAMED {
            for row in client
                .query(&format!("SELECT {id}, account_id FROM {table}"), &[])
                .unwrap()
            {
                let held = named.entry((table.to_string(), row.get(0))).or_default();
                held.0.insert(row.get(1));
                held.1 += 1;
            }
        }
    }
    named
}

/// An order and its placement, of an account of each group's. Group 0's
/// partition then moves to database 1, its copy in database 0 let go and
/// not forgotten: each ID names one account wherever it is held. With
/// database 1 then silent, the moved account's are still named within the
/// bound, by either member, from that copy.
#[test]
fn an_id_never_names_two_accounts_and_a_let_go_copy_names_its_owner() {
    run(owned_across_databases());
}

async fn owned_across_databases() -> Result<(), String> {
    let (moving, staying) = (partition_of(0, 0), partition_of(1, 0));
    let silence = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &[], &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let mut orders = Vec::new();
    for (member, partition, tag) in [
        (&h.zero, &moving, "ACC-OWNER-M"),
        (&h.one, &staying, "ACC-OWNER-S"),
    ] {
        resolving_the_call(&member.0);
        let account = accounts_in(tag, partition, 1, &member.0, member.1.as_ref())
            .await
            .remove(0);
        write_within(&member.0, &account, "before", SERVED_WITHIN).await?;
        let order = call_released(&member.0, &account, SERVED_WITHIN).await?;
        let placement = call_placed(&member.0, &order, SERVED_WITHIN).await?;
        orders.push((account, order.order_id, placement.placement_id));
    }
    let moved = blocking(|| {
        meridian_bor::partition_moves::serve_opens(
            &h.one.0,
            (0..2).map(|d| h.one.1.database(d).clone()).collect(),
        );
        h.mover.begin(&moving);
        h.mover.run(&moving, 1, &Asked::default())
    });
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    let named = blocking(|| named_in(&h.urls));
    let two: Vec<_> = named.iter().filter(|(_, (by, _))| by.len() > 1).collect();
    assert!(two.is_empty(), "named for two accounts: {two:?}");
    let copied = named.values().filter(|(_, databases)| *databases > 1);
    assert!(copied.count() > 0, "no let-go copy is among {named:?}");

    silence.falls();
    let (account, order, placement) = &orders[0];
    let mut late = Vec::new();
    for (who, member) in [("group 0's", &h.zero), ("group 1's", &h.one)] {
        for (record, id) in [(Record::Order, order), (Record::Placement, placement)] {
            let (spread, id) = (Arc::clone(&member.1), id.clone());
            let began = Instant::now();
            let owner = tokio::time::timeout(
                SERVED_WITHIN * 2,
                tokio::task::spawn_blocking(move || spread.owner(record, &id)),
            )
            .await;
            let took = began.elapsed();
            if !matches!(&owner, Ok(Ok(Ok(Some(named)))) if named == account)
                || took >= SERVED_WITHIN
            {
                late.push(format!(
                    "{who} {record:?} of {account}: {took:?}: {owner:?}"
                ));
            }
        }
    }
    if late.is_empty() {
        Ok(())
    } else {
        Err(late.join("; "))
    }
}

/// An order and its placement of group 1's account, held by database 1
/// alone, are named within the bound with database 0 silent, by either
/// member; one no database that answers holds is refused, never "no such".
#[test]
fn an_id_only_a_later_database_holds_is_named_while_the_first_is_silent() {
    run(owned_past_the_first());
}

async fn owned_past_the_first() -> Result<(), String> {
    let silence = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &[], &|d, url| match d {
                0 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    resolving_the_call(&h.one.0);
    let account = accounts_in(
        "ACC-OWNER-1",
        &partition_of(1, 0),
        1,
        &h.one.0,
        h.one.1.as_ref(),
    )
    .await
    .remove(0);
    write_within(&h.one.0, &account, "before", SERVED_WITHIN).await?;
    let order = call_released(&h.one.0, &account, SERVED_WITHIN).await?;
    let placement = call_placed(&h.one.0, &order, SERVED_WITHIN).await?;

    silence.falls();
    let mut wrong = Vec::new();
    for (who, member) in [("group 0's", &h.zero), ("group 1's", &h.one)] {
        for (record, id, held) in [
            (Record::Order, &order.order_id, true),
            (Record::Placement, &placement.placement_id, true),
            (Record::Order, &"ORD-NOWHERE".to_string(), false),
        ] {
            let (spread, id) = (Arc::clone(&member.1), id.clone());
            let began = Instant::now();
            let owner = tokio::time::timeout(
                SERVED_WITHIN * 2,
                tokio::task::spawn_blocking(move || spread.owner(record, &id)),
            )
            .await;
            let took = began.elapsed();
            let right = match &owner {
                Ok(Ok(Ok(Some(named)))) => held && *named == account,
                Ok(Ok(Err(meridian_bor::store::StoreError::Unavailable(_)))) => !held,
                _ => false,
            };
            if !right || took >= Duration::from_millis(1_500) {
                wrong.push(format!("{who} {record:?}: {took:?}: {owner:?}"));
            }
        }
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(wrong.join("; "))
    }
}
