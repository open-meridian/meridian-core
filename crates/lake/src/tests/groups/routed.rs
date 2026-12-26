//! A write addressed to a writer group's owner value (M5 5.3): answered by
//! the member it was delivered to, by the tokens it holds, never split
//! between the groups and never handed on.

use meridian_bus::routing::asked::{self, Asked};

use super::*;

/// `prices` written of the member of group `to` as a request addressed its
/// owner value: what the member answers.
async fn addressed(
    g: &Groups2,
    to: usize,
    prices: Vec<Price>,
    want_id: &str,
) -> Result<RecordObservationsReply, String> {
    addressed_until(g, to, prices, want_id, None).await
}

/// [`addressed`], its caller waiting until `deadline`.
pub(super) async fn addressed_until(
    g: &Groups2,
    to: usize,
    prices: Vec<Price>,
    want_id: &str,
    deadline: Option<std::time::Instant>,
) -> Result<RecordObservationsReply, String> {
    let handler = Arc::clone(
        &g.broker
            .offered
            .lock()
            .unwrap()
            .get(service::RECORD_PRICES)
            .unwrap()[to],
    );
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            topic: service::RECORD_PRICES.into(),
            publisher_instance_id: "coinbase-1".into(),
            message_id: format!("routed-{to}"),
            published_at_ns: NOW,
            ..Default::default()
        }),
        payload_type: "meridian.v1.RecordPricesRequest".into(),
        payload: RecordPricesRequest {
            prices,
            want_id: want_id.into(),
        }
        .encode_to_vec(),
    };
    tokio::task::spawn_blocking(move || {
        meridian_bus::read_after::within_deadline(deadline, || {
            asked::within(Asked::new(&format!("g{to}"), &[]), || handler(envelope))
        })
    })
    .await
    .unwrap()
    .map(|(_, reply)| RecordObservationsReply::decode(&reply[..]).unwrap())
}

/// A write addressed to group 0 naming a dataset of group 1's is "not the
/// owner" whole: no part of it is handed to group 1, and none recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_addressed_to_an_owner_value_is_never_split_nor_handed_on() {
    let g = two_groups();
    answers_for(&g, 0);
    let refused = addressed(
        &g,
        0,
        vec![
            price("coinbase-1:daily", "k", "100"),
            price("coinbase-1:hourly", "k", "101"),
        ],
        "",
    )
    .await;
    assert!(
        g.broker.handed.lock().unwrap().is_empty(),
        "handed on: {:?}",
        g.broker.handed.lock().unwrap()
    );
    let refused = refused.unwrap_err();
    assert!(
        meridian_bus::routing::is_ownership_refusal(&refused),
        "{refused}"
    );
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:daily"), None);
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:hourly"), None);
}

/// "Not the owner" of every range but those `mine` names, by the group its
/// dataset's constant gives it.
fn answers_for(g: &Groups2, mine: u32) {
    g.store.answer_as_routed(move |range, _| {
        let group = owner(crate::range::dataset_of(range), 2);
        if group == mine {
            return Ok(());
        }
        Err(crate::store::StoreError::NotOwned {
            partition: range.to_string(),
            group,
        })
    });
}

/// Its own group's rows are recorded and counted by it, and a write naming
/// a want is no longer group 0's to pass on.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_addressed_to_its_owner_is_recorded_by_it() {
    let g = two_groups();
    answers_for(&g, 1);
    for (key, want_id) in [("k", ""), ("w", "want-1")] {
        let reply = addressed(&g, 1, vec![price("coinbase-1:hourly", key, "7")], want_id)
            .await
            .unwrap();
        assert_eq!(reply.recorded, 1);
        assert_eq!(named(&reply), ["coinbase-1:hourly"]);
    }
    assert!(g.broker.handed.lock().unwrap().is_empty());
}

/// A range let go is held; where the switch gives it to the other group
/// under the hold, the write is "not the owner", never written here.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_is_held_and_refused_once_its_range_is_the_other_groups() {
    let g = two_groups();
    let looked = Arc::new(AtomicUsize::new(0));
    let looks = Arc::clone(&looked);
    g.store.answer_as_routed(move |range, tried| {
        let look = looks.fetch_add(1, Ordering::SeqCst);
        assert_eq!(tried, (look > 0).then_some(0), "look {look}");
        // The record's switch, seen at the third look.
        if look < 2 {
            return Ok(());
        }
        Err(crate::store::StoreError::NotOwned {
            partition: range.to_string(),
            group: 1,
        })
    });
    g.store
        .hold_for("coinbase-1:daily", Duration::from_secs(30));
    let refused = addressed(&g, 0, vec![price("coinbase-1:daily", "k", "7")], "")
        .await
        .unwrap_err();
    assert!(refused.contains("not the owner"), "{refused}");
    assert_eq!(looked.load(Ordering::SeqCst), 3);
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:daily"), None);
}

/// A range the record names here, whose row still names its source: held
/// until its head opens, then written.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_ahead_of_its_ranges_open_is_held_then_written() {
    let g = two_groups();
    g.store.answer_as_routed(|_, _| Ok(()));
    g.store.say_moved_once("coinbase-1:daily", 1);
    let reply = addressed(&g, 0, vec![price("coinbase-1:daily", "k", "7")], "")
        .await
        .unwrap();
    assert_eq!(reply.recorded, 1);
    assert!(g.broker.handed.lock().unwrap().is_empty());
}

/// A request whose owner is the control partition's, addressed to a writer
/// that no longer holds it, is refused before any work.
#[tokio::test(flavor = "multi_thread")]
async fn a_control_request_addressed_to_an_owner_value_is_checked_too() {
    let g = two_groups();
    let looked = Arc::new(Mutex::new(Vec::new()));
    let looks = Arc::clone(&looked);
    g.store.answer_as_routed(move |range, _| {
        looks.lock().unwrap().push(range.to_string());
        Err(crate::store::StoreError::NotThisWriters {
            partition: range.to_string(),
            group: 0,
        })
    });
    let handler =
        Arc::clone(&g.broker.offered.lock().unwrap()[meridian_bus::owners::RECORD_LIVENESS][0]);
    let envelope = Envelope {
        payload_type: "meridian.v1.RecordLivenessRequest".into(),
        ..Default::default()
    };
    let refused = tokio::task::spawn_blocking(move || {
        asked::within(Asked::new("g0", &[]), || handler(envelope))
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(refused.contains("not the owner"), "{refused}");
    assert_eq!(*looked.lock().unwrap(), ["control"]);
}

/// Review b2-part2b F13: a range held where a routed write is first looked
/// at -- between two of its group's databases -- is held within the write's
/// hold, as one held at a try of it is, never answered at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_whose_range_is_held_at_its_first_look_is_held_then_written() {
    let g = two_groups();
    let looked = Arc::new(AtomicUsize::new(0));
    let looks = Arc::clone(&looked);
    g.store.answer_as_routed(move |range, _| {
        if looks.fetch_add(1, Ordering::SeqCst) < 2 {
            return Err(crate::store::StoreError::Held(format!(
                "range {range} is moving between databases"
            )));
        }
        Ok(())
    });
    let reply = addressed(&g, 0, vec![price("coinbase-1:daily", "k", "7")], "")
        .await
        .expect("held, then written");
    assert_eq!(reply.recorded, 1);
    assert_eq!(looked.load(Ordering::SeqCst), 3);
}

/// The same of a later look: a range held where its write is tried again is
/// held on, never answered while its hold lasts.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_whose_range_is_held_at_a_later_look_is_held_on_then_written() {
    let g = two_groups();
    let looked = Arc::new(AtomicUsize::new(0));
    let looks = Arc::clone(&looked);
    g.store.answer_as_routed(move |range, _| {
        if looks.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(crate::store::StoreError::Held(format!(
                "range {range} is moving between databases"
            )));
        }
        Ok(())
    });
    g.store.say_moved_once("coinbase-1:daily", 1);
    let reply = addressed(&g, 0, vec![price("coinbase-1:daily", "k", "7")], "")
        .await
        .expect("held on, then written");
    assert_eq!(reply.recorded, 1);
}

/// M5 5.5, "the hold ends first": a routed write held past its hold is
/// UNAVAILABLE, to be asked again in a second. One refused for load is
/// OVERLOADED, routed or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_held_past_its_hold_is_unavailable_and_one_for_load_overloaded() {
    let g = two_groups();
    g.store.answer_as_routed(|_, _| Ok(()));
    g.store
        .hold_for("coinbase-1:daily", Duration::from_secs(30));
    let held = addressed(&g, 0, vec![price("coinbase-1:daily", "k", "7")], "")
        .await
        .unwrap_err();
    assert!(held.contains("unavailable retry=1]"), "{held}");
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:daily"), None);
    let load = || crate::store::StoreError::Overloaded("its counts".into()).on_the_bus();
    let routed = asked::within(Asked::new("g0", &[]), load);
    assert_eq!(routed, load());
    assert_eq!(
        meridian_bus::read_refusal(&routed).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::Overloaded as i32),
        "{routed}"
    );
}

/// Three datasets' rows, `coinbase-1:hourly`'s second.
pub(super) fn of_three_datasets() -> Vec<meridian_domain::v1::Price> {
    ["daily", "hourly", "weekly"]
        .map(|series| price(&format!("coinbase-1:{series}"), "k", "7"))
        .to_vec()
}

/// A write whose rows of `coinbase-1:hourly` alone were not taken: refused
/// naming them, the others kept, and nothing in the answer an asker would
/// send the whole write again by.
fn asks_again_for_hourly_alone(g: &Groups2, refused: &str) {
    let (status, fields, words) = meridian_bus::read_refusal_status(refused).expect("a status");
    assert_eq!(status, meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(fields, ["prices[1].meta.source.dataset"], "{refused}");
    assert!(words.contains("dataset coinbase-1:hourly"), "{words}");
    assert!(words.contains("2 other rows are recorded"), "{words}");
    assert_eq!(meridian_bus::refusal_retry_after(refused), None);
    assert!(!meridian_bus::routing::is_ownership_refusal(refused));
    let heads = g.store.heads().unwrap();
    assert!(heads.contains_key("coinbase-1:daily"));
    assert!(!heads.contains_key("coinbase-1:hourly"));
    assert!(heads.contains_key("coinbase-1:weekly"));
}

/// N4: a routed write of several datasets, one's hold ended: that one's rows
/// alone are to be asked for again, and the same write again finds the
/// others unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_one_of_whose_datasets_is_held_out_asks_again_for_its_rows_alone() {
    let g = two_groups();
    g.store.answer_as_routed(|_, _| Ok(()));
    g.store
        .hold_for("coinbase-1:hourly", Duration::from_secs(60));
    let refused = addressed(&g, 0, of_three_datasets(), "").await.unwrap_err();
    asks_again_for_hourly_alone(&g, &refused);

    g.store.hold_for("coinbase-1:hourly", Duration::ZERO);
    let reply = addressed(&g, 0, of_three_datasets(), "").await.unwrap();
    assert_eq!((reply.recorded, reply.unchanged), (1, 2));
}

/// One's range gone to the other group once another was recorded: never
/// "not the owner", by which the asker sends the whole write there.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_recorded_in_part_is_never_not_the_owner() {
    let g = two_groups();
    g.store.answer_as_routed(|range, tried| {
        match tried.is_some() && range.starts_with("coinbase-1:hourly") {
            false => Ok(()),
            true => Err(crate::store::StoreError::NotOwned {
                partition: range.to_string(),
                group: 1,
            }),
        }
    });
    g.store
        .hold_for("coinbase-1:hourly", Duration::from_secs(60));
    let refused = addressed(&g, 0, of_three_datasets(), "").await.unwrap_err();
    asks_again_for_hourly_alone(&g, &refused);
}

/// With nothing recorded before it, the hold that ended refuses the write
/// whole, marked to be sent again.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_held_out_before_any_row_is_recorded_is_marked_to_be_asked_again() {
    let g = two_groups();
    g.store.answer_as_routed(|_, _| Ok(()));
    g.store
        .hold_for("coinbase-1:daily", Duration::from_secs(60));
    let refused = addressed(&g, 0, of_three_datasets(), "").await.unwrap_err();
    assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));
    let (_, fields, _) = meridian_bus::read_refusal_status(&refused).unwrap();
    assert!(fields.is_empty(), "{refused}");
    assert_eq!(g.store.heads().unwrap().get("coinbase-1:weekly"), None);
}

/// A row's range not read, the write addressed to an owner value: nothing
/// is recorded, and it is marked to be asked again. Any other hears the
/// words alone, as before.
#[test]
fn a_routed_write_whose_ranges_are_not_read_is_marked_to_be_asked_again() {
    let silent = crate::store::StoreError::Unavailable("silent".into());
    let unread =
        || crate::store::StoreError::range_unread("coinbase-1:daily", &silent).on_the_bus();
    let routed = asked::within(Asked::new("g0", &[]), unread);
    assert_eq!(meridian_bus::refusal_retry_after(&routed), Some(1));
    let alone = unread();
    assert_eq!(meridian_bus::refusal_retry_after(&alone), None);
    let words = |said: &str| {
        meridian_bus::read_refusal_status(said)
            .unwrap()
            .2
            .to_string()
    };
    assert_eq!(words(&routed), words(&alone));
}
