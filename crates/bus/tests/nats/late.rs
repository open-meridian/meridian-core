//! A request that reaches its server late (M3 4.3; 4.5, check 1): its time is
//! counted from its sending, by the two times its sender put on it.

use super::*;

const SECOND: i64 = 1_000_000_000;

/// `bus` serves `topic`, answering how long its caller still waits, in
/// milliseconds; the count is of the requests it was given.
fn says_what_is_left(bus: &Bus, topic: &str) -> Arc<AtomicUsize> {
    let served = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&served);
    bus.serve(topic, move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        let deadline = meridian_bus::read_after::deadline().expect("its caller's deadline");
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        Ok((left.as_millis().to_string(), vec![]))
    });
    served
}

/// A request of `topic` given 5 s, sent `ago` nanoseconds ago by its sender's
/// clock, whose header says its caller waits ten: what is left of it as its
/// handler reads it, or its refusal.
async fn sent(topic: &str, ago: i64, names_its_deadline: bool) -> Result<Duration, String> {
    let mut asked = request_of(topic, "late");
    let now = meridian_clock::Clock::now_ns(&meridian_clock::SystemClock);
    let meta = asked.meta.as_mut().unwrap();
    meta.published_at_ns = now - ago;
    if names_its_deadline {
        meta.deadline_ns = meta.published_at_ns + 5 * SECOND;
    }
    match backend()
        .await
        .request(topic, asked, Duration::from_secs(10))
        .await
    {
        Ok(answer) => Ok(Duration::from_millis(answer.payload_type.parse().unwrap())),
        Err(BusError::HandlerFailed { detail, .. }) => Err(detail),
        other => panic!("{topic}: {other:?}"),
    }
}

#[tokio::test]
async fn a_request_whose_caller_stopped_waiting_on_its_way_is_refused_and_never_served() {
    let topic = topic("command.record-late");
    let answering = bus("answering-late").await;
    let served = says_what_is_left(&answering, &topic);
    settle().await;

    let refused = sent(&topic, 6 * SECOND, true).await.unwrap_err();
    let reason = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(reason),
        "{refused}"
    );
    assert_eq!(meridian_bus::refusal_retry_after(&refused), None);
    assert_eq!(served.load(Ordering::SeqCst), 0, "never served");

    // Two seconds on its way are taken off what it was given.
    let left = sent(&topic, 2 * SECOND, true).await.unwrap();
    assert!(left <= Duration::from_secs(3), "{left:?}");
    assert_eq!(served.load(Ordering::SeqCst), 1);
}

/// Its sender's clock 40 s ahead of its server's: served, and waited for no
/// longer than the time it was given.
#[tokio::test]
async fn a_request_of_a_sender_whose_clock_is_ahead_is_given_no_more_than_its_time() {
    let topic = topic("command.record-early");
    let answering = bus("answering-early").await;
    says_what_is_left(&answering, &topic);
    settle().await;

    let left = sent(&topic, -40 * SECOND, true).await.unwrap();
    assert!(left <= Duration::from_secs(5), "{left:?}");
    assert!(left > Duration::from_secs(3), "{left:?}");
}

/// A sender before contract 31, which names no deadline: its header's ten
/// seconds are counted from the delivery, however long it was on its way.
#[tokio::test]
async fn a_late_request_that_names_no_deadline_is_served_as_before() {
    let topic = topic("command.record-older");
    let answering = bus("answering-older").await;
    says_what_is_left(&answering, &topic);
    settle().await;

    let left = sent(&topic, 60 * SECOND, false).await.unwrap();
    assert!(left > Duration::from_secs(8), "{left:?}");
}
