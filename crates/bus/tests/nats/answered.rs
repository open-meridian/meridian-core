//! What a writer letting its seat go waits for (M5 5.5): every request
//! delivered to it before its leaving reached the broker, answered.

use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

/// How long a wait that is to run out is given.
const SHORT: Duration = Duration::from_millis(300);

/// `bus` serves `topic`, each request held until `go`, or 10 s: a failed
/// test ends.
fn serves_held(bus: &Bus, topic: &str, go: &Arc<AtomicBool>) {
    let go = Arc::clone(go);
    bus.serve(topic, move |_| {
        for _ in 0..2000 {
            if go.load(Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(("answered".to_string(), vec![]))
    });
}

async fn asked(topic: String, to: &'static str) -> Result<Envelope, BusError> {
    let asker = backend().await;
    asker
        .request_to(&topic, to, request_of(&topic, to), Duration::from_secs(10))
        .await
}

/// A request in its handler as its owner value is left is counted until its
/// answer is with the broker, and its caller has it; one sent to `any`,
/// still served, while the wait stands is not waited for.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_that_left_is_answered_for_once_each_request_delivered_has_its_answer() {
    let (topic, later) = (topic("query.held"), topic("query.later"));
    let owner = bus("answered-owner").await;
    let (go, never) = (Arc::default(), Arc::default());
    serves_held(&owner, &topic, &go);
    serves_held(&owner, &later, &never);
    owner.serve_owner("g1", |_| true).unwrap();
    settle().await;
    let caller = tokio::spawn(asked(topic.clone(), "g1"));
    settle().await;

    owner.leave_owners();
    assert_eq!(
        owner.answered(SHORT).await,
        1,
        "its handler has not returned"
    );
    let waiting = tokio::spawn({
        let owner = Arc::new(owner);
        async move { (owner.answered(Duration::from_secs(5)).await, owner) }
    });
    settle().await;
    let after = tokio::spawn(asked(later, "any"));
    settle().await;
    go.store(true, Ordering::SeqCst);
    let (unanswered, owner) = waiting.await.unwrap();
    assert_eq!(unanswered, 0, "the later one is not waited for");
    let answer = caller.await.unwrap().expect("its caller is answered");
    assert_eq!(answer.payload_type, "answered");
    assert_eq!(owner.answered(SHORT).await, 1, "the later one, unanswered");
    never.store(true, Ordering::SeqCst);
    after.await.unwrap().expect("answered in its turn");
}

/// `any`, left as an owner value is: asked after it, nobody serves it here.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_told_to_leaves_any_as_it_leaves_an_owner_value() {
    let topic = topic("query.any-left");
    let owner = bus("any-left").await;
    owner.serve(&topic, |_| Ok(("answered".to_string(), vec![])));
    settle().await;
    asked(topic.clone(), "any").await.expect("`any` is served");
    owner.leave_owner(meridian_bus::routing::ANY);
    assert_eq!(owner.answered(Duration::from_secs(5)).await, 0);
    let refused = asked(topic, "any").await.expect_err("`any` was left");
    assert!(matches!(refused, BusError::NoHandler(_)), "{refused:?}");
}
