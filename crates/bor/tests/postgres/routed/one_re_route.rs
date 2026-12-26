//! Commands whose request names no item to route by, so each is delivered on
//! `any`: with no member handing on, each reaches its owner in one re-route,
//! by the facts of the first member's refusal, and is recorded once (M5 5.4).

#[path = "children_elsewhere.rs"]
mod children_elsewhere;
#[path = "every_keyless_command.rs"]
mod every_keyless_command;
#[path = "unplaced_elsewhere.rs"]
mod unplaced_elsewhere;

use super::on_any::on_any;
use super::*;
use crate::silent::{
    call_filled, call_placed, call_released, order_within, resolving_the_call, unmatched_in,
    venue_fill,
};
use meridian_bor::booking_service::{BOOK_ORDER, SET_AGENT_ORDERS_DEMO_ONLY};
use meridian_bor::order_service::{ACCEPT_EXECUTION, REPORT_CHARGE, REPORT_EXECUTION};
use meridian_domain::v1::accept_execution_request::MatchedOrder;
use meridian_domain::v1::*;

/// The handlers a member offers on `any`, as the broker holds them.
#[derive(Default)]
struct Offered {
    inner: MemoryBackend,
    any: std::sync::Mutex<std::collections::BTreeMap<String, meridian_bus::Handler>>,
}

impl meridian_bus::Backend for Offered {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, meridian_bus::BusError> {
        self.inner.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
        self.inner.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> meridian_bus::Subscription {
        self.inner.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.inner.dropped()
    }

    fn serve(&self, topic: &str, _: &str, handler: meridian_bus::Handler) {
        self.any.lock().unwrap().insert(topic.to_string(), handler);
    }
}

/// A writer group's member that hands on nothing.
struct Member {
    offered: Arc<Offered>,
    /// The connectivity plugin that sends, the placement's own.
    sender: String,
    _bus: Arc<Bus>,
}

impl Member {
    fn new((sender, book): &(Arc<Bus>, Arc<Spread>)) -> Self {
        let offered = Arc::new(Offered::default());
        let bus = Arc::new(Bus::single(
            "operations-test-1",
            offered.clone(),
            Arc::new(meridian_clock::SystemClock),
        ));
        serve(bus.clone(), book.clone(), bus.clock());
        resolving_the_call(&bus);
        Self {
            offered,
            sender: sender.instance_id().to_string(),
            _bus: bus,
        }
    }
}

/// `request` sent once on `any`, first to `first`: the members asked, and
/// the answer.
fn sent<M: Message>(
    members: &[Member; 2],
    topic: &str,
    request: &M,
    person: &str,
    first: &str,
) -> (Vec<String>, Result<Vec<u8>, String>) {
    let from = meridian_bus::MessageMeta {
        publisher_instance_id: members[1].sender.clone(),
        acting_for_subject: person.into(),
        ..Default::default()
    };
    sent_as(from, members, topic, request, first)
}

/// [`sent`], its sender and that sender's scope as `from` says.
fn sent_as<M: Message>(
    from: meridian_bus::MessageMeta,
    members: &[Member; 2],
    topic: &str,
    request: &M,
    first: &str,
) -> (Vec<String>, Result<Vec<u8>, String>) {
    let name = std::any::type_name::<M>().rsplit("::").next().unwrap();
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            message_id: unique("on-any"),
            connectivity_allowed: true,
            ..from
        }),
        payload_type: format!("meridian.v1.{name}"),
        payload: request.encode_to_vec(),
    };
    on_any(topic, ("", false), first, |owner| {
        let member = &members[usize::from(owner == "g1")];
        let handler = member.offered.any.lock().unwrap()[topic].clone();
        handler(envelope.clone()).map(|(_, reply)| reply)
    })
}

/// The entries each database's journal holds of `account`, by kind.
fn kinds(h: &TwoDatabases, account: &str) -> Vec<Vec<String>> {
    let of = |url: &Scratch| {
        let store = PostgresStore::connect(url, 1).unwrap();
        let journal = store.journal(account).unwrap();
        journal.into_iter().map(|entry| entry.meta.kind).collect()
    };
    h.urls.iter().map(of).collect()
}

/// A plugin's facts, a desk's acceptance, a booking, a charge and one of the
/// dashboard's settings, each first delivered to the member that does not
/// own it: recorded by its owner in one re-route, in its database alone,
/// once. Then each first delivered to its owner: no re-route.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_that_names_no_item_reaches_its_owner_in_one_re_route() {
    let h = blocking(two_databases);
    let home = partition_of(1, 0);
    resolving_the_call(&h.one.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let members = blocking(|| [Member::new(&h.zero), Member::new(&h.one)]);
    let within = std::time::Duration::from_secs(20);
    for first in ["g0", "g1"] {
        // An account each, so neither pass is judged by the other's orders.
        let account = accounts_in("ACC-ANY-NONE", &home, 1, &h.one.0, h.one.1.as_ref())
            .await
            .remove(0);
        // It waits for no compliance plugin's check.
        write_within(&h.one.0, &account, "no compliance here", within)
            .await
            .unwrap();
        let order = call_released(&h.one.0, &account, within).await.unwrap();
        let placement = call_placed(&h.one.0, &order, within).await.unwrap();
        let on = placement.placement_id;
        let filled = ReportExecutionRequest {
            placement_id: on.clone(),
            account_id: account.clone(),
            ..venue_fill()
        };
        let fill = call_filled(&h.one.0, filled).await.unwrap();
        let unmatched = call_filled(&h.one.0, unmatched_in(&account)).await.unwrap();
        let mut wrong = Vec::new();
        let mut check = |topic: &str, at: &str, owner: &str, ask: &dyn Fn() -> Answered| {
            blocking(|| {
                let before = kinds(&h, at);
                let (owners, answered) = ask();
                let after = kinds(&h, at);
                let added: Vec<&[String]> = after
                    .iter()
                    .zip(&before)
                    .map(|(after, before)| &after[before.len()..])
                    .collect();
                let mut route = vec![first.to_string()];
                if first != owner {
                    route.push(owner.to_string());
                }
                let d = usize::from(owner == "g1");
                let once = added[d].len() == 1 && added[1 - d].is_empty();
                if owners != route || answered.is_err() || !once {
                    wrong.push(format!("{topic}: {owners:?} {added:?} {answered:?}"));
                }
            })
        };
        check(REPORT_EXECUTION, &account, "g1", &|| {
            sent(
                &members,
                REPORT_EXECUTION,
                &unmatched_in(&account),
                "",
                first,
            )
        });
        check(ACCEPT_EXECUTION, &account, "g1", &|| {
            let request = AcceptExecutionRequest {
                execution_ids: vec![unmatched.clone()],
                matched_order: Some(MatchedOrder::NewOrder(Default::default())),
                ..Default::default()
            };
            sent(&members, ACCEPT_EXECUTION, &request, PERSON, first)
        });
        check(BOOK_ORDER, &account, "g1", &|| {
            let request = BookOrderRequest {
                order_id: order.order_id.clone(),
                execution_ids: vec![fill.clone()],
                allocations: vec![Allocation {
                    account_id: account.clone(),
                    quantity: d("1"),
                    average_price: usd("2.50"),
                    gross_amount: usd("250"),
                    net_amount: usd("250"),
                    ..Default::default()
                }],
                ..Default::default()
            };
            sent(&members, BOOK_ORDER, &request, PERSON, first)
        });
        check(REPORT_CHARGE, &account, "g1", &|| {
            let request = ReportChargeRequest {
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
            sent(&members, REPORT_CHARGE, &request, "", first)
        });
        let control = meridian_bor::store::CONTROL_ACCOUNT;
        check(SET_AGENT_ORDERS_DEMO_ONLY, control, "g0", &|| {
            let request = SetAgentOrdersDemoOnlyRequest {
                agent_orders_demo_only: true,
                reason: "held to demo accounts".into(),
                idempotency_key: unique("demo-only"),
            };
            sent(
                &members,
                SET_AGENT_ORDERS_DEMO_ONLY,
                &request,
                PERSON,
                first,
            )
        });
        assert!(wrong.is_empty(), "first at {first}: {wrong:#?}");
    }
    blocking(move || drop((members, h)));
}

type Answered = (Vec<String>, Result<Vec<u8>, String>);
