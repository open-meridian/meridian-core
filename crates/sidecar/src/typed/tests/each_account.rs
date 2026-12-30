//! A call that is one book act per account, asked as one request for each
//! (M5 11.3, P-d; T31's sender), against a stand-in for the book's members
//! that takes one account a request and records an account's events once for
//! a key, as the book does.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, MemoryBackend, RefusalStatus};
use meridian_domain::v1::{
    LifecycleEvent, LifecycleEventKind, PluginConfiguration, ProposeLifecycleEventsReply,
    ProposeLifecycleEventsRequest,
};
use meridian_pb::plugin::v1::plugin_operations_server::PluginOperations;
use meridian_pb::plugin::v1::ProposeLifecycleEventsParams;
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{RefusalReason, RegisterRequest};
use prost::Message;
use tonic::{Code, Request, Status};

use super::super::each_account::AT_ONCE;
use crate::service::{Identity, Sidecar};

pub(super) const PROPOSE: &str = "platform.book.command.propose-lifecycle-events";

/// What a member does with a request of one account's: its refusal, or, once
/// the account's events are recorded, its silence or these bytes at once.
#[derive(Clone)]
pub(super) enum Ends {
    Refused(String),
    RecordedAndGone,
    RecordedAndAnswers(Vec<u8>),
}

#[derive(Default)]
pub(super) struct Book {
    /// Each request: its account, its events' instruments and its key.
    asked: Vec<(String, Vec<String>, String)>,
    recorded: BTreeMap<(String, String), Vec<LifecycleEvent>>,
    pub(super) ends: BTreeMap<String, Ends>,
    now: usize,
    most: usize,
}

/// A servicing plugin's sidecar writing `scope`, its bus waiting `wait` for
/// an answer, and the book its proposals reach.
pub(super) async fn served(scope: &[String], wait: Duration) -> (Sidecar, Arc<Mutex<Book>>) {
    let bus = Bus::single(
        "servicing-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    let bus = Arc::new(bus.with_default_timeout(wait));
    let scope = scope.to_vec();
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, move |_| {
        let reply = PluginConfiguration {
            plugin_instance_id: "servicing-1".into(),
            write_account_ids: scope.clone(),
            ..Default::default()
        };
        let named = "meridian.v1.PluginConfiguration";
        Ok((named.into(), reply.encode_to_vec()))
    });
    let book: Arc<Mutex<Book>> = Arc::default();
    let member = Arc::clone(&book);
    bus.serve(PROPOSE, move |envelope| {
        let request = ProposeLifecycleEventsRequest::decode(&envelope.payload[..]).unwrap();
        let account = request.events[0].account_id.clone();
        let ends = {
            let mut book = member.lock().unwrap();
            let named = request.events.iter().map(|e| e.instrument_id.clone());
            let key = request.idempotency_key.clone();
            book.asked.push((account.clone(), named.collect(), key));
            if request.events.iter().any(|e| e.account_id != account) {
                return Err("one account a request".into());
            }
            book.now += 1;
            book.most = book.most.max(book.now);
            book.ends.get(&account).cloned()
        };
        // Long enough that the requests asked at once overlap.
        if !matches!(ends, Some(Ends::RecordedAndAnswers(_))) {
            meridian_clock::wait_on_own_thread(Duration::from_millis(5));
        }
        let mut book = member.lock().unwrap();
        book.now -= 1;
        if let Some(Ends::Refused(detail)) = ends {
            return Err(detail);
        }
        let kept = (account, request.idempotency_key);
        let events = book.recorded.entry(kept).or_insert(request.events).clone();
        drop(book);
        let named = "meridian.v1.ProposeLifecycleEventsReply";
        match ends {
            Some(Ends::RecordedAndAnswers(reply)) => return Ok((named.into(), reply)),
            Some(_) => meridian_clock::wait_on_own_thread(wait + Duration::from_millis(300)),
            None => {}
        }
        let reply = ProposeLifecycleEventsReply { events };
        Ok((named.into(), reply.encode_to_vec()))
    });
    let identity = Identity::new("servicing-1", vec!["servicing".into()]);
    let sidecar = Sidecar::new(bus, "DEP-test", identity);
    let registering = RegisterRequest {
        schema_version: "v31".into(),
        ..Default::default()
    };
    let reply = sidecar.register(Request::new(registering)).await.unwrap();
    let reply = reply.into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    (sidecar, book)
}

/// The plugin's call, an event for each `(account, instrument)`, and the
/// answer's, or its refusal.
pub(super) async fn propose(
    sidecar: &Sidecar,
    events: &[(&str, &str)],
) -> Result<Vec<(String, String)>, Status> {
    propose_keyed(sidecar, events, "propose-1").await
}

/// [`propose`] with an idempotency key of its own, or the empty one.
pub(super) async fn propose_keyed(
    sidecar: &Sidecar,
    events: &[(&str, &str)],
    key: &str,
) -> Result<Vec<(String, String)>, Status> {
    let call = ProposeLifecycleEventsRequest {
        events: events
            .iter()
            .map(|(account, instrument)| LifecycleEvent {
                account_id: account.to_string(),
                instrument_id: instrument.to_string(),
                kind: LifecycleEventKind::Expiry as i32,
                event_date: "2026-09-09".into(),
                ..Default::default()
            })
            .collect(),
        idempotency_key: key.into(),
    };
    let params = ProposeLifecycleEventsParams::decode(&call.encode_to_vec()[..]).unwrap();
    let reply = sidecar
        .propose_lifecycle_events(Request::new(params))
        .await?;
    let reply = reply.into_inner().encode_to_vec();
    let events = ProposeLifecycleEventsReply::decode(&reply[..])
        .unwrap()
        .events;
    let named = |e: LifecycleEvent| (e.account_id, e.instrument_id);
    Ok(events.into_iter().map(named).collect())
}

pub(super) fn owned(events: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = |(a, i): &(&str, &str)| (a.to_string(), i.to_string());
    events.iter().map(owned).collect()
}

/// Every account's events the book holds, once each.
pub(super) fn recorded(book: &Mutex<Book>) -> Vec<(String, String)> {
    let book = book.lock().unwrap();
    let events = book.recorded.values().flatten();
    let named = |e: &LifecycleEvent| (e.account_id.clone(), e.instrument_id.clone());
    events.map(named).collect()
}

pub(super) fn scope(accounts: &[&str]) -> Vec<String> {
    accounts.iter().map(|a| a.to_string()).collect()
}

/// How long the plugin is told to wait before it asks again: none where the
/// answer carries no refusal's facts.
pub(super) fn retry_after(said: &Status) -> u32 {
    let carried = said.metadata().get_bin(super::super::REFUSAL_METADATA);
    carried.map_or(0, |bytes| {
        let refusal = meridian_pb::v1::Refusal::decode(bytes.to_bytes().unwrap());
        refusal.unwrap().retry_after_seconds
    })
}

pub(super) const FIVE_S: Duration = Duration::from_secs(5);
/// Two accounts' events, one's between the other's.
pub(super) const CALL: [(&str, &str); 3] = [("B", "i-0"), ("A", "i-1"), ("B", "i-2")];

#[tokio::test(flavor = "multi_thread")]
async fn a_call_naming_two_accounts_is_a_request_for_each_and_answered_in_its_order() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    assert_eq!(propose(&sidecar, &CALL).await.unwrap(), owned(&CALL));
    let mut asked = std::mem::take(&mut book.lock().unwrap().asked);
    asked.sort();
    let key = || "propose-1".to_string();
    assert_eq!(
        asked,
        vec![
            ("A".into(), scope(&["i-1"]), key()),
            ("B".into(), scope(&["i-0", "i-2"]), key()),
        ]
    );
    // One account is one request, its events as they were sent.
    let one = [("A", "i-1")];
    assert_eq!(propose(&sidecar, &one).await.unwrap(), owned(&one));
    assert_eq!(book.lock().unwrap().asked.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_account_outside_the_scope_refuses_the_call_before_any_part_is_sent() {
    let (sidecar, book) = served(&scope(&["B"]), FIVE_S).await;
    let refused = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused}");
    assert!(refused.message().contains("account A,"), "{refused}");
    assert!(book.lock().unwrap().asked.is_empty());
}

/// A call the book refuses whole is asked whole: split, it would be recorded
/// for some of its accounts.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_naming_no_account_or_one_past_the_bound_is_asked_whole() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let unnamed = [("A", "i-0"), ("B", "i-1"), ("", "i-2")];
    let past = [[("A", "i-0")].repeat(250), [("B", "i-1")].repeat(251)].concat();
    for call in [&unnamed[..], &past[..]] {
        let refused = propose(&sidecar, call).await.unwrap_err();
        let asked = std::mem::take(&mut book.lock().unwrap().asked);
        assert_eq!(asked.len(), 1, "{refused}");
        assert_eq!(asked[0].1.len(), call.len());
    }
    assert_eq!(recorded(&book), vec![]);
}

/// T31's refusal: the second part's answers the call, naming the event by
/// its place in the call, and the same key again records the rest, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_refused_answers_the_call_and_the_same_key_completes_it() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let detail = meridian_bus::refusal_with_status(
        RefusalStatus::InvalidArgument,
        &["events[0].quantity".into()],
        "events[0].quantity: more than is held",
    );
    let ends = Ends::Refused(detail);
    book.lock().unwrap().ends.insert("A".into(), ends);
    let refused = propose(&sidecar, &CALL).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    assert_eq!(refused.message(), "events[1].quantity: more than is held");
    let said = refused.metadata().get_bin(super::super::REFUSAL_METADATA);
    let said = said.unwrap().to_bytes().unwrap();
    let said = meridian_pb::v1::Refusal::decode(said).unwrap();
    assert_eq!(said.fields, vec!["events[1].quantity".to_string()]);
    assert_eq!(recorded(&book), owned(&[("B", "i-0"), ("B", "i-2")]));

    book.lock().unwrap().ends.clear();
    assert_eq!(propose(&sidecar, &CALL).await.unwrap(), owned(&CALL));
    let once = owned(&[("A", "i-1"), ("B", "i-0"), ("B", "i-2")]);
    assert_eq!(recorded(&book), once);
}

/// T31's crash: a member gone once it has recorded its part makes the call
/// not known, at the wait one request has, and a part refused beside it
/// doesn't say otherwise. The same key again is answered as recorded, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_not_answered_makes_the_call_not_known_and_the_same_key_completes_it() {
    let wait = Duration::from_millis(700);
    let (sidecar, book) = served(&scope(&["A", "B"]), wait).await;
    let full = meridian_bus::refusal(RefusalReason::OrderState as i32, "refused");
    for ends in [None, Some(Ends::Refused(full))] {
        {
            let mut book = book.lock().unwrap();
            book.recorded.clear();
            book.ends.insert("A".into(), Ends::RecordedAndGone);
            book.ends.extend(ends.map(|ends| ("B".into(), ends)));
        }
        let started = meridian_clock::moment();
        let ended = propose(&sidecar, &CALL).await.unwrap_err();
        let took = started.elapsed();
        assert_eq!(ended.code(), Code::DeadlineExceeded, "{ended}");
        assert!(
            took < wait * 3 / 2,
            "{took:?}: a part had a wait of its own"
        );

        book.lock().unwrap().ends.clear();
        assert_eq!(propose(&sidecar, &CALL).await.unwrap(), owned(&CALL));
        let once = owned(&[("A", "i-1"), ("B", "i-0"), ("B", "i-2")]);
        assert_eq!(recorded(&book), once);
    }
}

/// A part recorded whose reply can't be read, or has fewer events than were
/// sent, makes the call not known, once the other part's answer is in. The
/// same key again is answered as recorded, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_reply_not_read_or_short_makes_the_call_not_known_and_the_same_key_completes_it() {
    let (sidecar, book) = served(&scope(&["A", "B"]), FIVE_S).await;
    let short = ProposeLifecycleEventsReply::default().encode_to_vec();
    for reply in [vec![0xff], short] {
        {
            let mut book = book.lock().unwrap();
            book.recorded.clear();
            book.ends
                .insert("A".into(), Ends::RecordedAndAnswers(reply));
        }
        let ended = propose(&sidecar, &CALL).await.unwrap_err();
        let once = owned(&[("A", "i-1"), ("B", "i-0"), ("B", "i-2")]);
        assert_eq!(recorded(&book), once, "the other part waited for: {ended}");
        assert_eq!(ended.code(), Code::Unknown, "{ended}");
        let said = ended.metadata().get_bin(super::super::REFUSAL_METADATA);
        let said = said.unwrap().to_bytes().unwrap();
        let said = meridian_pb::v1::Refusal::decode(said).unwrap();
        assert_eq!(said.reason(), RefusalReason::OutcomeNotKnown);

        book.lock().unwrap().ends.clear();
        assert_eq!(propose(&sidecar, &CALL).await.unwrap(), owned(&CALL));
        assert_eq!(recorded(&book), once);
    }
}

/// The most accounts a call names, each a request, [`AT_ONCE`] of them at
/// once: half of what a process answers at once.
#[tokio::test(flavor = "multi_thread")]
async fn five_hundred_accounts_are_asked_a_stated_number_at_once_inside_one_wait() {
    assert_eq!(AT_ONCE, meridian_budget::HANDLERS_AT_ONCE / 2);
    let accounts: Vec<String> = (0..500).map(|n| format!("ACC-{n:03}")).collect();
    let (sidecar, book) = served(&accounts, FIVE_S).await;
    let call: Vec<(&str, &str)> = accounts.iter().rev().map(|a| (&a[..], "i-0")).collect();
    let started = meridian_clock::moment();
    assert_eq!(propose(&sidecar, &call).await.unwrap(), owned(&call));
    println!("500 accounts took {:?}", started.elapsed());
    let book = book.lock().unwrap();
    assert_eq!((book.asked.len(), book.recorded.len()), (500, 500));
    assert_eq!(book.most, AT_ONCE);
}
