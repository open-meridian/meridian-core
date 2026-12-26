//! A venue's fact that is not its placement's to report is kept in the book
//! of no account, whose partition may be another writer group's than the
//! account's (F4 of part 4's asks; M5 5.4).

use super::*;
use meridian_bor::order_service::REPORT_PLACEMENT;
use meridian_bor::store::{FIRST_PARTITION, NO_ACCOUNT};

/// A message of plugin `sender`'s.
fn by(sender: &str) -> meridian_bus::MessageMeta {
    meridian_bus::MessageMeta {
        publisher_instance_id: sender.to_string(),
        ..Default::default()
    }
}

/// A placement of an account of group 0's, by group 0's member's plugin.
async fn placed(h: &TwoDatabases, tag: &str) -> (String, String) {
    resolving_the_call(&h.zero.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let (book, home) = (&h.zero.0, partition_of(0, 0));
    let within = std::time::Duration::from_secs(20);
    let account = accounts_in(tag, &home, 1, book, h.zero.1.as_ref())
        .await
        .remove(0);
    write_within(book, &account, "no compliance here", within)
        .await
        .unwrap();
    let order = call_released(book, &account, within).await.unwrap();
    let placement = call_placed(book, &order, within).await.unwrap();
    (account, placement.placement_id)
}

/// A placement's report and a charge by another plugin than the one the
/// placement names, the placement's account in group 0's partition and the
/// book of no account in group 1's: each kept there once in one re-route,
/// whichever member is asked first, and sent again answered as it was kept.
/// The placement's own plugin's are its account's, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_fact_kept_unplaced_in_another_groups_partition_is_kept_in_one_re_route() {
    assert_eq!(meridian_changes::groups::owner(FIRST_PARTITION, 2), 1);
    let h = blocking(two_databases);
    let members = blocking(|| [Member::new(&h.zero), Member::new(&h.one)]);
    let (account, on) = placed(&h, "ACC-UNPLACED").await;
    let mut wrong = Vec::new();
    for first in ["g0", "g1"] {
        let report = ReportPlacementRequest {
            placement_id: on.clone(),
            event: PlacementEvent::Acknowledged as i32,
            venue_order_id: unique("venue-order"),
            idempotency_key: unique("report"),
            ..Default::default()
        };
        let charge = ReportChargeRequest {
            placement_id: on.clone(),
            fee: Some(Fee {
                kind: FeeKind::Commission as i32,
                amount: usd("1.00"),
                ..Default::default()
            }),
            trade_date: "2026-10-13".into(),
            settlement_date: "2026-10-14".into(),
            idempotency_key: unique("charge"),
            ..Default::default()
        };
        let own = members[0].sender.as_str();
        for sender in ["another-venue-1", own] {
            let (of, owner) = match sender == own {
                true => (account.as_str(), "g0"),
                false => (NO_ACCOUNT, "g1"),
            };
            let reported = || sent_as(by(sender), &members, REPORT_PLACEMENT, &report, first);
            let charged = || sent_as(by(sender), &members, REPORT_CHARGE, &charge, first);
            let asks: [(&str, &dyn Fn() -> Answered); 2] =
                [("report", &reported), ("charge", &charged)];
            for (what, ask) in asks {
                for (sending, adds) in [("first", 1), ("again", 0)] {
                    let held = |at: &str| blocking(|| kinds(&h, at)).concat().len();
                    let before = (held(of), held(&account) + held(NO_ACCOUNT));
                    let (owners, answered) = blocking(ask);
                    let after = (held(of), held(&account) + held(NO_ACCOUNT));
                    let added = (after.0 - before.0, after.1 - before.1);
                    let reached = owners.last().map(String::as_str) == Some(owner);
                    if answered.is_err() || added != (adds, adds) || !reached || owners.len() > 2 {
                        wrong.push(format!(
                            "{what} of {sender}'s sent {sending}, {first} asked first: {owners:?} \
                             {added:?} {answered:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    blocking(move || drop((members, h)));
}

/// A report the account's book holds, sent again once its sender's scope no
/// longer has the account, to the book of no account's member first: its
/// owner's to answer, as it was recorded, and never kept beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_report_recorded_and_sent_again_out_of_scope_is_not_kept_unplaced_too() {
    let h = blocking(two_databases);
    let members = blocking(|| [Member::new(&h.zero), Member::new(&h.one)]);
    let (account, on) = placed(&h, "ACC-UNPLACED-AGAIN").await;
    let report = ReportPlacementRequest {
        placement_id: on,
        event: PlacementEvent::Acknowledged as i32,
        venue_order_id: unique("venue-order"),
        idempotency_key: unique("report"),
        ..Default::default()
    };
    let send = |narrowed: bool, first: &str| {
        let from = meridian_bus::MessageMeta {
            account_scope_applies: narrowed,
            ..by(&members[0].sender)
        };
        blocking(|| sent_as(from, &members, REPORT_PLACEMENT, &report, first))
    };
    let held = || {
        let of = |at: &str| blocking(|| kinds(&h, at)).concat().len();
        (of(&account), of(NO_ACCOUNT))
    };
    let (_, recorded) = send(false, "g0");
    recorded.expect("recorded in its account");
    let before = held();
    let (owners, again) = send(true, "g1");
    assert_eq!(owners, ["g1", "g0"], "{again:?}");
    again.expect("answered as it was recorded");
    assert_eq!(held(), before, "nothing more is kept");
    blocking(move || drop((members, h)));
}
