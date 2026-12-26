//! The asker in front of a writer group's member (M5 5.4): a request a test
//! sends to a member's bus reaches it on `any`, as the broker may deliver
//! it, and is routed as every asker's bus routes it. Told "not the owner",
//! it is asked once more of the owner the answer names; told a second time,
//! or to ask again, it waits the answer's retry-after and is asked again,
//! inside the deadline its test gave it. An act of two hops, an account
//! closed by one group's writer and written by the next, needs no more.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use meridian_bor::writer::{is_command, INTERNAL_COMMAND};
use meridian_bus::routing::{self, items_of, OwnerMap};
use meridian_bus::{Answer, Backend, Bus, BusError, Envelope, Handler, Stamp, Subscription};

use super::{GroupsBroker, Ordering, HANDED_IN_ORDER};

/// One member's place at the [`GroupsBroker`]: the broker's, but for what
/// the member answers on `any`, kept here so that a test says which member
/// a request reaches first.
struct Front {
    broker: Arc<GroupsBroker>,
    any: Mutex<BTreeMap<String, Handler>>,
}

impl Backend for Front {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
        self.broker.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> Subscription {
        self.broker.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
        self.broker.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.broker.dropped()
    }

    fn serve(&self, topic: &str, _: &str, handler: Handler) {
        self.any.lock().unwrap().insert(topic.to_string(), handler);
    }

    fn serve_group(&self, topic: &str, queue: &str, group: u32, handler: Handler) {
        self.broker.serve_group(topic, queue, group, handler);
    }

    fn serve_owner(&self, topic: &str, queue: &str, owner: &str, handler: Handler) {
        self.broker.serve_owner(topic, queue, owner, handler);
    }

    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        self.broker.request_to(topic, owner, envelope, timeout)
    }

    fn request_to_group<'a>(
        &'a self,
        topic: &'a str,
        envelope: Envelope,
        timeout: Duration,
        group: u32,
    ) -> Answer<'a> {
        self.broker
            .request_to_group(topic, envelope, timeout, group)
    }
}

/// The broker as an asker reaches it: `any` is the member in front, and an
/// owner value its group's member, counted with the hand-ons as a request
/// that went on from the member it reached first.
struct Asking(Arc<Front>);

impl Backend for Asking {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
        self.0.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> Subscription {
        self.0.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
        self.0.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.0.dropped()
    }

    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        let broker = &self.0.broker;
        let handler = match owner.strip_prefix('g').and_then(|n| n.parse().ok()) {
            Some(group) => {
                let message = envelope.meta.as_ref().map(|meta| meta.message_id.clone());
                broker.handed.fetch_add(1, Ordering::SeqCst);
                HANDED_IN_ORDER.lock().unwrap().push((
                    topic.to_string(),
                    message.unwrap_or_default(),
                    group,
                ));
                let groups = broker.groups.lock().unwrap();
                groups.get(&(topic.to_string(), group)).cloned()
            }
            None => self.0.any.lock().unwrap().get(topic).cloned(),
        };
        Box::pin(async move {
            let handler = handler.ok_or_else(|| BusError::NoHandler(topic.to_string()))?;
            let deadline = Instant::now() + timeout;
            let asked = tokio::task::spawn_blocking(move || {
                meridian_bus::read_after::within_deadline(Some(deadline), || handler(envelope))
            });
            let Ok(answered) = tokio::time::timeout(timeout, asked).await else {
                return Err(BusError::Timeout {
                    topic: topic.to_string(),
                    timeout_ms: timeout.as_millis() as u64,
                });
            };
            match answered.unwrap() {
                Ok((payload_type, payload)) => Ok(Envelope {
                    meta: None,
                    payload_type,
                    payload,
                }),
                Err(detail) => Err(BusError::HandlerFailed {
                    topic: topic.to_string(),
                    detail,
                }),
            }
        })
    }
}

/// Each member's bus, by its address while it lives, and its front.
type Fronts = BTreeMap<usize, (Weak<Bus>, Arc<Front>)>;

/// The members a test's requests are asked in front of, by their bus.
static FRONTS: Mutex<Fronts> = Mutex::new(BTreeMap::new());

/// The bus of a member of writer group `group` through `broker`, an asker
/// in front of it: what a test sends to it is [`ask`]ed.
pub(super) fn member_bus(name: &str, broker: &Arc<GroupsBroker>, group: u32) -> Arc<Bus> {
    let front = Arc::new(Front {
        broker: Arc::clone(broker),
        any: Mutex::default(),
    });
    let bus = Arc::new(Bus::single(
        name,
        Arc::clone(&front) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.hand_writes_on(INTERNAL_COMMAND, group, is_command);
    bus.serve_as_writer_of(group).unwrap();
    let held = (Arc::downgrade(&bus), front);
    let at = Arc::as_ptr(&bus) as usize;
    FRONTS.lock().unwrap().insert(at, held);
    bus
}

/// `bus`, a client's, routing what it asks by a map that begins empty, as
/// a sidecar's does.
pub(super) fn routed(bus: &Bus) {
    let map = Arc::new(OwnerMap::new());
    bus.route_by(map, Arc::new(items_of)).unwrap();
}

tokio::task_local! {
    /// Set where a test's member stops: [`once`].
    static ONCE: ();
    /// Set where a test asks the member itself: [`of_the_member`].
    static OF_THE_MEMBER: ();
}

/// `asking`, of the member itself, with no asker in front of it.
pub(super) async fn of_the_member<R>(asking: impl std::future::Future<Output = R>) -> R {
    OF_THE_MEMBER.scope((), asking).await
}

/// `asking`, by a caller who asks no more than the one re-route: what a
/// test uses to leave an act where its member stopped, which an asker that
/// asked again would finish.
pub(super) async fn once<R>(asking: impl std::future::Future<Output = R>) -> R {
    ONCE.scope((), asking).await
}

/// A request sent to `bus`: by the asker in front of it where it is a
/// writer group's member, else of the bus itself.
pub(super) async fn ask(
    bus: &Bus,
    topic: &str,
    payload_type: &str,
    payload: Vec<u8>,
    timeout: Option<Duration>,
    stamp: &Stamp,
) -> Result<(String, Vec<u8>), BusError> {
    let at = std::ptr::from_ref(bus) as usize;
    let held = FRONTS.lock().unwrap().get(&at).cloned();
    let Some((_, front)) =
        held.filter(|(bus, _)| bus.strong_count() > 0 && OF_THE_MEMBER.try_with(|_| ()).is_err())
    else {
        return bus
            .call_stamped(topic, payload_type, payload, None, timeout, stamp)
            .await;
    };
    let asker = Bus::single("bor-asker-test", Arc::new(Asking(front)), bus.clock());
    routed(&asker);
    let unsaid = Duration::from_nanos(bus.deadline_from(0) as u64);
    let until = Instant::now() + timeout.unwrap_or(unsaid);
    loop {
        let left = until.saturating_duration_since(Instant::now());
        let answered = asker
            .call_stamped(
                topic,
                payload_type,
                payload.clone(),
                None,
                Some(left),
                stamp,
            )
            .await;
        let Err(BusError::HandlerFailed { detail, .. }) = &answered else {
            return answered;
        };
        let after = match meridian_bus::refusal_retry_after(detail) {
            Some(seconds) => seconds,
            None if routing::is_ownership_refusal(detail) => 1,
            None => return answered,
        };
        let after = Duration::from_secs(after.into());
        let left = until.saturating_duration_since(Instant::now());
        if ONCE.try_with(|_| ()).is_ok() || after >= routing::hold_budget(left) {
            return answered;
        }
        tokio::time::sleep(after).await;
    }
}
