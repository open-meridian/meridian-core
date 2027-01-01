//! A request that reaches its server late (M3 4.3; 4.5, check 1): its time is
//! counted from its sending, by the two times its sender put on it.

use super::*;

const SECOND: i64 = 1_000_000_000;

/// What is logged while it is held.
#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `bus` serves `topic`, answering how long its caller still waits, in
/// milliseconds, and when it was sent; the count is of the requests it was
/// given.
fn says_what_is_left(bus: &Bus, topic: &str) -> Arc<AtomicUsize> {
    let served = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&served);
    bus.serve(topic, move |asked| {
        counted.fetch_add(1, Ordering::SeqCst);
        let sent = asked.meta.unwrap().published_at_ns.to_be_bytes().to_vec();
        let deadline = meridian_bus::read_after::deadline().expect("its caller's deadline");
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        Ok((left.as_millis().to_string(), sent))
    });
    served
}

/// A request of `topic` given 5 s, sent `ago` nanoseconds ago by its sender's
/// clock, whose header says its caller waits ten: what is left of it as its
/// handler reads it, or its refusal. Its handler reads when it was sent as
/// its sender said it, passed on or not.
async fn sent(topic: &str, ago: i64, names_its_deadline: bool) -> Result<Duration, String> {
    let mut asked = request_of(topic, "late");
    let now = meridian_clock::Clock::now_ns(&meridian_clock::SystemClock);
    let meta = asked.meta.as_mut().unwrap();
    let sent = now - ago;
    meta.published_at_ns = sent;
    if names_its_deadline {
        meta.deadline_ns = meta.published_at_ns + 5 * SECOND;
    }
    match backend()
        .await
        .request(topic, asked, Duration::from_secs(10))
        .await
    {
        Ok(answer) => {
            assert_eq!(answer.payload, sent.to_be_bytes(), "its sender's own time");
            Ok(Duration::from_millis(answer.payload_type.parse().unwrap()))
        }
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

    let log = Log::default();
    let refused = {
        let writer = log.clone();
        let logging = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _logging = tracing::subscriber::set_default(logging);
        sent(&topic, 6 * SECOND, true).await.unwrap_err()
    };
    let reason = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(reason),
        "{refused}"
    );
    assert_eq!(meridian_bus::refusal_retry_after(&refused), None);
    assert_eq!(served.load(Ordering::SeqCst), 0, "never served");
    // The one sign that it is the clocks, where its caller still waits: the
    // refusal and the log each say what this member counted.
    for part in [
        "by this member's clock it was sent 6.0 s ago with a wait of 5.0 s",
        "the two hosts' clocks differ",
        "this attempt was not run and recorded nothing",
    ] {
        assert!(refused.contains(part), "{part} in {refused}");
    }
    let said = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let line = said.lines().find(|line| line.contains(&topic));
    let line = line.unwrap_or_else(|| panic!("no line of it in {said}"));
    for part in [
        " WARN ",
        "case=\"past at receipt\"",
        "age_ms=60",
        "budget_ms=5000",
    ] {
        assert!(line.contains(part), "{part} in {line}");
    }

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

/// A write passed on to its owner, of an asker whose clock is 40 s ahead: the
/// owner gives it what the passing member left of its 5 s, never the whole of
/// them again (M3 4.4).
#[tokio::test]
async fn a_passed_write_is_given_no_more_than_the_passing_member_left() {
    let instance = format!("store-{}", mark("left"));
    let write = topic("command.record");
    let passed = Arc::new(AtomicUsize::new(0));
    let mut members = Vec::new();
    for group in 0..2u32 {
        let member = bus(&instance).await;
        member.hand_writes_on(group, {
            let write = write.clone();
            move |topic| topic == write
        });
        let passed = Arc::clone(&passed);
        member.route_writes_by(move |_, _| {
            if group == 0 {
                passed.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(1));
            }
            Some(1)
        });
        says_what_is_left(&member, &write);
        members.push(member);
    }
    settle().await;
    // Until group 0's member took one: either may.
    for _ in 0..40 {
        let before = passed.load(Ordering::SeqCst);
        let left = sent(&write, -40 * SECOND, true).await.unwrap();
        assert!(left <= Duration::from_secs(5), "{left:?}");
        if passed.load(Ordering::SeqCst) > before {
            assert!(left <= Duration::from_secs(4), "{left:?}");
            return;
        }
    }
    panic!("group 0's member was given none of forty");
}

/// A request sent past the backend, naming neither a deadline nor a wait: its
/// answer's payload type, or its refusal.
async fn sent_bare(topic: &str, id: &str) -> Result<String, String> {
    let asker = user_of("MERIDIAN_TEST_BROKER_URL");
    let client = raw("MERIDIAN_TEST_BROKER_URL").await;
    let reply = format!("_INBOX.{asker}.{}", mark("bare"));
    let mut answers = client.subscribe(reply.clone()).await.unwrap();
    let asked = prost::Message::encode_to_vec(&request_of(topic, id));
    client
        .publish_with_reply(request_on(topic, &asker), reply, asked.into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let next = futures_util::StreamExt::next(&mut answers);
    let answer = tokio::time::timeout(Duration::from_secs(20), next)
        .await
        .expect("answered")
        .unwrap();
    let refused = answer.headers.as_ref();
    match refused.and_then(|headers| headers.get("Meridian-Refusal")) {
        Some(refusal) => Err(refusal.to_string()),
        None => {
            let answer: Envelope = prost::Message::decode(answer.payload).unwrap();
            Ok(answer.payload_type)
        }
    }
}

/// A request that names neither is given the bus's 5 s from its delivery (M3
/// 4.4), never an unbounded wait: one still waiting for its turn past them is
/// refused, and one whose turn comes inside them is served. What each waits
/// on is the look at whose write it is, which its handler's turn comes after.
#[tokio::test]
async fn a_request_that_names_no_wait_is_refused_once_the_bus_default_has_passed() {
    let member = bus(&format!("store-{}", mark("bare"))).await;
    let write = topic("command.record-bare");
    member.hand_writes_on(0, {
        let write = write.clone();
        move |topic| topic == write
    });
    member.route_writes_by(|_, asked| {
        let id = &asked.meta.as_ref().unwrap().message_id;
        let held = if id == "past" { 5_500 } else { 1_000 };
        std::thread::sleep(Duration::from_millis(held));
        None
    });
    let served = says_what_is_left(&member, &write);
    settle().await;

    let left: u64 = sent_bare(&write, "inside").await.unwrap().parse().unwrap();
    assert!((2_000..=4_000).contains(&left), "{left} ms");
    assert_eq!(served.load(Ordering::SeqCst), 1);

    let refused = sent_bare(&write, "past").await.unwrap_err();
    let reason = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(reason),
        "{refused}"
    );
    assert!(
        refused.contains("while it waited for its turn"),
        "{refused}"
    );
    assert!(!refused.contains("clocks differ"), "{refused}");
    assert_eq!(served.load(Ordering::SeqCst), 1, "never served");
}
