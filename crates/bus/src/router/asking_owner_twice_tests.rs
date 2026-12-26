//! An ask that reaches the wrong writer group while the right one changes
//! its writer twice (M5 5.3, 5.4): the order PR 264's cluster run left
//! unanswered, whose member handed it to its owner once and waited.

use super::*;
use crate::backend::{Handler, HandlerReply};

/// A broker of members: each owner value answered by the first that offers
/// it, and by nobody once it is left.
#[derive(Default)]
struct Members {
    serving: Mutex<HashMap<String, Vec<Handler>>>,
    heard: Mutex<Vec<String>>,
}

impl Members {
    fn offers(&self, owner: &str, handler: Handler) {
        let mut serving = self.serving.lock().unwrap();
        serving.entry(owner.into()).or_default().push(handler);
    }
}

impl Backend for Members {
    fn publish(&self, _: &str, _: Envelope) -> Result<u64, BusError> {
        Ok(0)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        crate::MemoryBackend::new().subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, _: &str) -> Subscription {
        self.subscribe(pattern)
    }
    fn request<'a>(&'a self, topic: &'a str, envelope: Envelope, timeout: Duration) -> Answer<'a> {
        self.request_to(topic, ANY, envelope, timeout)
    }
    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        _: Duration,
    ) -> Answer<'a> {
        self.heard.lock().unwrap().push(owner.to_string());
        let serving = self.serving.lock().unwrap();
        let member = serving.get(owner).and_then(|all| all.first()).cloned();
        Box::pin(async move {
            let Some(member) = member else {
                return Err(BusError::NoHandler(topic.to_string()));
            };
            match member(envelope) {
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
    fn serve(&self, _: &str, _: &str, handler: Handler) {
        self.offers(ANY, handler);
    }
    fn serve_owner(&self, _: &str, _: &str, owner: &str, handler: Handler) {
        self.offers(owner, handler);
    }
    fn leave_owner(&self, owner: &str) {
        self.serving.lock().unwrap().remove(owner);
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// Group `group`'s writer, a member's bus on `broker`, answering orders
/// with `answer`.
fn writer(
    broker: &Arc<Members>,
    group: u32,
    answer: impl Fn(Envelope) -> HandlerReply + Send + Sync + 'static,
) -> Bus {
    let backend = Arc::clone(broker) as Arc<dyn Backend>;
    let bus = Bus::single("bor", backend, Arc::new(ManualClock::at(1)));
    bus.serve(ORDER, answer);
    bus.serve_as_writer_of(group).unwrap();
    bus
}

/// How long group 1's first writer serves before it stops, and how long
/// nobody does after it.
const FIRST_SERVES: Duration = Duration::from_millis(200);
const THEN_NOBODY: Duration = Duration::from_millis(700);

/// An order for an account of group 1's, its asker's map naming `stale` its
/// owner, or nobody: the owner values asked, and which of group 1's writers
/// recorded it. Group 1 has no writer until `first_at`, then one for
/// [`FIRST_SERVES`], then none, then another.
async fn ordered(stale: Option<&str>, first_at: Duration) -> (Vec<String>, Vec<&'static str>) {
    let broker = Arc::new(Members::default());
    let _zero = writer(&broker, 0, |_| {
        match not_the_owner_of("P4", "g1", 5).unwrap_err() {
            BusError::HandlerFailed { detail, .. } => Err(detail),
            other => panic!("{other:?}"),
        }
    });
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let one = |name: &'static str| {
        let recorded = Arc::clone(&recorded);
        writer(&broker, 1, move |_| {
            recorded.lock().unwrap().push(name);
            Ok(("ok".to_string(), Vec::new()))
        })
    };
    let map = Arc::new(OwnerMap::new());
    if let Some(owner) = stale {
        seed_placed(&map, "bor", "ACC-1", "P4", owner, 4);
    }
    let asker = Bus::single(
        "sidecar-a",
        Arc::clone(&broker) as Arc<dyn Backend>,
        Arc::new(ManualClock::at(1)),
    );
    asker.route_by(map, items(&["ACC-1"])).unwrap();
    let changes = async {
        meridian_clock::wait(first_at).await;
        let first = one("first");
        meridian_clock::wait(FIRST_SERVES).await;
        first.leave_owners();
        meridian_clock::wait(THEN_NOBODY).await;
        one("second")
    };
    let within = Some(Duration::from_millis(4800));
    let asked = asker.call(ORDER, "t", Vec::new(), None, within);
    let (answered, _second) = tokio::join!(asked, changes);
    let hops = broker.heard.lock().unwrap().clone();
    answered.unwrap_or_else(|refused| panic!("{stale:?}, {first_at:?}: {refused:?}, {hops:?}"));
    let recorded = recorded.lock().unwrap().clone();
    (hops, recorded)
}

/// Asked on `any`, and of a `g0` its asker's map holds from before: told
/// "not the owner" and that `g1` is, then held for `g1` while its writer
/// changes twice, answered inside the caller's deadline and recorded once,
/// whether an ask meets the first writer or falls beside it.
#[tokio::test(start_paused = true)]
async fn an_ask_of_the_wrong_group_is_answered_once_though_its_owners_writer_changes_twice() {
    for (stale, wrong) in [(None, ANY), (Some("g0"), "g0")] {
        let mut by = Vec::new();
        for first_at in (100..=350).step_by(50).map(Duration::from_millis) {
            let (hops, recorded) = ordered(stale, first_at).await;
            assert_eq!(hops[0], wrong, "{hops:?}");
            assert!(hops.len() > 2, "g1 was asked again: {hops:?}");
            assert!(hops[1..].iter().all(|to| to == "g1"), "{hops:?}");
            assert_eq!(recorded.len(), 1, "once: {recorded:?}, {hops:?}");
            by.extend(recorded);
        }
        assert!(by.contains(&"first"), "an ask met the first: {by:?}");
        assert!(by.contains(&"second"), "one fell beside it: {by:?}");
    }
}
