//! The bus across a process boundary, against a real broker. Decision 010.
//!
//! Two backends on one broker, because that is the property being added. The
//! memory backend already proves routing inside a process, and an in-process
//! test of this one would prove nothing about a message leaving.
//!
//! Run by `make test-broker`, which starts the broker. They fail loudly when
//! it is missing rather than skipping: a test that quietly does not run is how
//! a gate reports success without doing its job.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use meridian_bus::{Backend, Delivery, Envelope, MessageMeta, NatsBackend, Subscription};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A topic nobody else in this run is using, so tests may share a broker.
fn topic(tail: &str) -> String {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("platform.test-{now}-{}-{seq}.{tail}", std::process::id())
}

async fn backend() -> NatsBackend {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL").expect(
        "MERIDIAN_TEST_BROKER_URL is not set. These tests need a real broker; \
         run them with `make test-broker`.",
    );
    NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker")
}

fn envelope(deployment: &str) -> Envelope {
    Envelope {
        meta: Some(MessageMeta {
            message_id: deployment.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A request of `topic` sent on [`backend`]'s credential, as its asker's bus
/// stamps it: naming that credential as its publisher, and its topic, or the
/// sender check refuses it (M5 3.4, step 2).
fn request_of(topic: &str, id: &str) -> Envelope {
    let mut asked = envelope(id);
    let meta = asked.meta.as_mut().unwrap();
    meta.publisher_instance_id = user_of("MERIDIAN_TEST_BROKER_URL");
    meta.topic = topic.to_string();
    asked
}

/// Subscriptions at a broker are established asynchronously, so a publish that
/// races the subscribe is lost rather than delayed: at-most-once is the rule
/// here too.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(150)).await;
}

async fn next(subscription: &mut Subscription) -> Option<Delivery> {
    tokio::time::timeout(Duration::from_secs(5), subscription.recv())
        .await
        .ok()
        .flatten()
}

#[tokio::test]
async fn a_message_published_in_one_process_arrives_in_another() {
    // The property decision 010 exists for. Before the broker there was no
    // path at all between two processes of a deployment.
    let publisher = backend().await;
    let subscriber = backend().await;
    let topic = topic("event.something-happened");

    let mut subscription = subscriber.subscribe(&topic);
    settle().await;

    publisher
        .publish(&topic, envelope("DEP-one"))
        .expect("the publish should have been accepted");

    let delivered = next(&mut subscription).await.expect("nothing arrived");
    assert_eq!(delivered.envelope.meta.unwrap().message_id, "DEP-one");
}

#[tokio::test]
async fn a_wildcard_subscription_matches_the_way_the_grammar_says() {
    // Our `*` is one segment and `**` is a tail of one or more. The broker's
    // are `*` and `>`, and a translation that got this wrong would deliver
    // messages nobody subscribed to.
    let publisher = backend().await;
    let subscriber = backend().await;
    let root = topic("custody");

    let mut one = subscriber.subscribe(&format!("{root}.*"));
    let mut tail = subscriber.subscribe(&format!("{root}.**"));
    settle().await;

    publisher
        .publish(&format!("{root}.alpha"), envelope("one-segment"))
        .unwrap();
    publisher
        .publish(&format!("{root}.alpha.beta"), envelope("two-segments"))
        .unwrap();

    let first = next(&mut one)
        .await
        .expect("the single-segment subscriber got nothing");
    assert_eq!(first.envelope.meta.unwrap().message_id, "one-segment");
    assert!(
        next(&mut one).await.is_none(),
        "`*` matched more than one segment"
    );

    let mut seen = vec![];
    while let Some(delivery) = next(&mut tail).await {
        seen.push(delivery.envelope.meta.unwrap().message_id);
        if seen.len() == 2 {
            break;
        }
    }
    seen.sort();
    assert_eq!(seen, vec!["one-segment", "two-segments"]);
}

#[tokio::test]
async fn every_subscriber_gets_its_own_copy() {
    // Publish-subscribe, not a queue. A second subscriber must not take
    // messages from the first, which is the broker default being relied on and
    // worth pinning rather than assuming.
    let publisher = backend().await;
    let first = backend().await;
    let second = backend().await;
    let topic = topic("event.fanned-out");

    let mut one = first.subscribe(&topic);
    let mut two = second.subscribe(&topic);
    settle().await;

    publisher.publish(&topic, envelope("DEP-fan")).unwrap();

    assert!(
        next(&mut one).await.is_some(),
        "the first subscriber got nothing"
    );
    assert!(
        next(&mut two).await.is_some(),
        "the second subscriber got nothing"
    );
}

#[tokio::test]
async fn publishing_to_a_topic_nobody_hears_is_not_a_failure() {
    let publisher = backend().await;
    let subscriber = backend().await;
    let topic = topic("event.gone");

    let subscription = subscriber.subscribe(&topic);
    settle().await;
    drop(subscription);
    settle().await;

    publisher
        .publish(&topic, envelope("DEP-nobody"))
        .expect("publishing to nobody is not a failure");
}

#[tokio::test]
async fn a_pattern_cannot_be_published_to() {
    let publisher = backend().await;
    let refused = publisher
        .publish("platform.custody.*", envelope("DEP-bad"))
        .expect_err("a pattern is not a topic");
    assert!(refused.to_string().contains("not publishable"), "{refused}");
}

// ── Request-reply across processes ──────────────────────────────────────────
//
// A call was answered only by a handler registered in the caller's own
// process, so a plugin asking the street store a question had no path at all once
// they were separate. These run two buses on one broker, which is the
// arrangement the split produces.

use std::sync::Arc;

use meridian_bus::{Bus, BusError};

async fn bus(instance: &str) -> Bus {
    Bus::single(
        instance,
        Arc::new(backend().await),
        Arc::new(meridian_clock::SystemClock),
    )
}

/// A bus that asks, under the name its credential holds: a request naming
/// another is refused (M5 3.4, step 2). An answerer's name is its own.
async fn asker() -> Bus {
    bus(&user_of("MERIDIAN_TEST_BROKER_URL")).await
}

#[tokio::test]
async fn a_call_is_answered_by_a_handler_in_another_process() {
    let asking = asker().await;
    let answering = bus("answering").await;
    let topic = topic("query.how-many");

    answering.serve(&topic, |envelope| {
        Ok((
            "meridian.test.Answer".to_string(),
            [b"seen: ".to_vec(), envelope.payload].concat(),
        ))
    });
    settle().await;

    let (payload_type, payload) = asking
        .call(&topic, "meridian.test.Question", b"42".to_vec(), None, None)
        .await
        .expect("the call should have been answered");

    assert_eq!(payload_type, "meridian.test.Answer");
    assert_eq!(payload, b"seen: 42".to_vec());
}

#[tokio::test]
async fn nothing_serving_is_distinct_from_nobody_answering() {
    // The caller's whole diagnosis. One is a deployment missing a component,
    // the other is a component that is too slow or gone, and a transport that
    // reported them alike would send somebody to read the wrong logs.
    let asking = asker().await;
    let unserved = topic("query.nobody-serves-this");

    let refused = asking
        .call(&unserved, "meridian.test.Question", vec![], None, None)
        .await
        .expect_err("nothing serves this topic");
    assert!(
        matches!(refused, BusError::NoHandler(_)),
        "expected NoHandler, got {refused:?}"
    );

    let slow_topic = topic("query.slow");
    let answering = bus("answering-slowly").await;
    answering.serve(&slow_topic, |_| {
        std::thread::sleep(Duration::from_millis(800));
        Ok((String::new(), vec![]))
    });
    settle().await;

    let timed_out = asking
        .call(
            &slow_topic,
            "meridian.test.Question",
            vec![],
            None,
            // Longer than an answer's way back, or it is refused unserved.
            Some(Duration::from_millis(300)),
        )
        .await
        .expect_err("the handler is slower than the timeout");
    assert!(
        matches!(timed_out, BusError::Timeout { .. }),
        "expected Timeout, got {timed_out:?}"
    );
}

#[tokio::test]
async fn a_caller_waits_as_long_as_it_asked_to_and_no_less() {
    // The client library has a request timeout of its own, ten seconds unless
    // told otherwise, and its expiry was reported as the caller's: a wizard
    // that allowed Apply two minutes was told "did not answer within 120s"
    // ten seconds in, while the first-run Job carried on and finished. Found
    // on the first fresh cluster, where starting the database the wizard
    // chose takes longer than ten seconds; a warm one had always been quicker.
    let asking = asker().await;
    let answering = bus("answering-in-eleven").await;
    let topic = topic("query.slower-than-ten-seconds");
    answering.serve(&topic, |_| {
        std::thread::sleep(Duration::from_secs(11));
        Ok(("meridian.test.Answer".to_string(), b"late".to_vec()))
    });
    settle().await;

    let (_, payload) = asking
        .call(
            &topic,
            "meridian.test.Question",
            vec![],
            None,
            Some(Duration::from_secs(20)),
        )
        .await
        .expect("answered within the twenty seconds the caller allowed");
    assert_eq!(payload, b"late".to_vec());
}

#[tokio::test]
async fn a_refusal_crosses_with_its_reason() {
    let asking = asker().await;
    let answering = bus("answering-refused").await;
    let topic = topic("query.refused");

    answering.serve(&topic, |_| Err("that instrument is not yours".to_string()));
    settle().await;

    let refused = asking
        .call(&topic, "meridian.test.Question", vec![], None, None)
        .await
        .expect_err("the handler refused");

    match refused {
        BusError::HandlerFailed { detail, .. } => {
            assert!(detail.contains("not yours"), "{detail}")
        }
        other => panic!("expected HandlerFailed, got {other:?}"),
    }
}

/// A refusal's facts cross a real broker intact, as the dashboard's refusal
/// of an agent token carries `connect_url` to the sidecar (contract 31; v32
/// item 19): the reason, the facts and the words, read back as sent.
#[tokio::test]
async fn a_refusal_crosses_with_its_facts() {
    use meridian_pb::v1::{refusal_facts::Kind, DelegationRequiredFacts, RefusalFacts};

    let asking = asker().await;
    let answering = bus("answering-facts").await;
    let topic = topic("command.refused-facts");
    let facts = RefusalFacts {
        kind: Some(Kind::DelegationRequired(DelegationRequiredFacts {
            connect_url: "/oauth/authorize?client_id=mdc_agent.desk-1".into(),
        })),
    };
    let sent = facts.clone();
    answering.serve(&topic, move |_| {
        Err(meridian_bus::refusal_with_facts(
            meridian_pb::v1::RefusalReason::DelegationRequired as i32,
            &sent,
            "local|ada holds no live delegation to desk-1's agent",
        ))
    });
    settle().await;

    let refused = asking
        .call(&topic, "meridian.test.Question", vec![], None, None)
        .await
        .expect_err("the handler refused");
    match refused {
        BusError::HandlerFailed { detail, .. } => {
            assert_eq!(
                meridian_bus::refusal_facts(&detail),
                Some(facts),
                "{detail}"
            );
            assert_eq!(
                meridian_bus::read_refusal(&detail),
                Some((
                    meridian_pb::v1::RefusalReason::DelegationRequired as i32,
                    "local|ada holds no live delegation to desk-1's agent"
                )),
                "{detail}"
            );
        }
        other => panic!("expected HandlerFailed, got {other:?}"),
    }
}

/// A refusal whose words span lines, as a database's error does with its
/// DETAIL line, is answered at once, on one line: a header holds no line
/// break, and the answer was never sent (step 3d; CI 43621875619, a
/// writer's refusal its caller waited 19.7 s for).
#[tokio::test]
async fn a_refusal_of_several_lines_crosses_on_one() {
    let asking = asker().await;
    let answering = bus("answering-lines").await;
    let topic = topic("query.refused-lines");

    answering.serve(&topic, |_| {
        Err(
            "db error: ERROR: duplicate key value\nDETAIL: Key (message_id) already exists.\r\n"
                .to_string(),
        )
    });
    settle().await;

    let started = std::time::Instant::now();
    let refused = asking
        .call(
            &topic,
            "meridian.test.Question",
            vec![],
            None,
            Some(Duration::from_secs(5)),
        )
        .await
        .expect_err("the handler refused");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "answered at once, not waited out ({:?})",
        started.elapsed()
    );
    match refused {
        BusError::HandlerFailed { detail, .. } => {
            // Every word, in full: each line break a space, nothing cut
            // (the header's trailing space trimmed by the broker).
            assert!(
                detail.contains(
                    "db error: ERROR: duplicate key value DETAIL: Key (message_id) already exists."
                ),
                "{detail:?}"
            );
            assert!(!detail.contains(['\r', '\n']), "{detail:?}");
        }
        other => panic!("expected HandlerFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn a_local_handler_answers_without_the_broker() {
    // A deployment running everything in one process should not need a broker
    // to ask itself a question, and the in-process tests hold that contract
    // without one.
    let single = bus("single").await;
    let topic = topic("query.local");

    single.serve(&topic, |_| Ok(("local".to_string(), b"here".to_vec())));

    // No settle: nothing has to reach a broker for this to work.
    let (payload_type, _) = single
        .call(&topic, "meridian.test.Question", vec![], None, None)
        .await
        .expect("a local handler answers");
    assert_eq!(payload_type, "local");
}

// ── The broker enforces the contract's grants ───────────────────────────────
//
// The sidecar resolves grants locally so a plugin fails at startup. These are
// about the second check, which is what holds when a sidecar is not ours:
// a credential carrying the custody role, used to attempt what custody may not
// do, and refused by the broker rather than by our code.

/// Did this exact message arrive, within a window?
///
/// By identity rather than by silence, because these tests share real topic
/// names — permissions are written against the topics the contract names,
/// so they cannot be randomised — and they run concurrently. A subscriber
/// asserting that nothing at all arrives will eventually see a message another
/// test legitimately published, and fail for a reason that has nothing to do
/// with permissions. Found exactly that way.
async fn arrived(subscription: &mut Subscription, wanted: &str) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(delivery)) = tokio::time::timeout_at(deadline, subscription.recv()).await {
        if delivery.envelope.meta.unwrap().message_id == wanted {
            return true;
        }
    }
    false
}

/// A message identity nobody else in this run is using.
fn mark(tag: &str) -> String {
    format!("{tag}-{}", COUNTER.fetch_add(1, Ordering::SeqCst))
}

/// A request row's subject as `sender` asks it, unrouted (M5 4.1): the
/// grants admit a request on its six tokens alone, under its own sender.
fn request_on(topic: &str, sender: &str) -> String {
    format!("{topic}.{sender}.any")
}

/// The user the credential in `variable` connects as.
fn user_of(variable: &str) -> String {
    let url = std::env::var(variable)
        .unwrap_or_else(|_| panic!("{variable} is not set; run `make test-broker`."));
    let (_, rest) = url.split_once("://").unwrap();
    let (credential, _) = rest.rsplit_once('@').unwrap();
    credential.split(':').next().unwrap().to_string()
}

async fn as_custody() -> NatsBackend {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_CUSTODY").expect(
        "MERIDIAN_TEST_BROKER_URL_CUSTODY is not set. These tests need a broker \
         with the generated permissions; run them with `make test-broker`.",
    );
    NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as custody")
}

#[tokio::test]
async fn a_role_may_publish_what_the_grant_table_grants_it() {
    let custody = as_custody().await;
    let listening = backend().await;

    // Granted to custody in deploy/grants.example.json.
    let topic = "platform.reference.event.missing-instrument-detected";
    let mut subscription = listening.subscribe(topic);
    settle().await;

    let sent = mark("granted");
    custody.publish(topic, envelope(&sent)).unwrap();

    assert!(
        arrived(&mut subscription, &sent).await,
        "a role was refused a topic its grants allow"
    );
}

#[tokio::test]
async fn the_broker_refuses_a_topic_the_role_does_not_hold() {
    // custody may record a statement; it may not answer queries about
    // positions, which is the admin role's and the reporting role's. The
    // publish call itself is accepted by the client, because a broker reports
    // a permission violation asynchronously; what proves the refusal is that
    // nothing arrives.
    let custody = as_custody().await;
    let listening = backend().await;

    let forbidden = "platform.street.event.custodial-position-changed";
    let mut subscription = listening.subscribe(forbidden);
    settle().await;

    let sent = mark("ungranted");
    custody.publish(forbidden, envelope(&sent)).unwrap();

    assert!(
        !arrived(&mut subscription, &sent).await,
        "the broker carried a message the role's grants do not allow"
    );
}

#[tokio::test]
async fn the_broker_refuses_a_subscription_the_role_does_not_hold() {
    // The contract gives custody no subscription of its own; its credential
    // hears only what every sidecar hears, such as being told its
    // configuration changed (decisions/020). A sidecar that asked for more
    // would be told nothing, rather than quietly receiving another plugin's
    // traffic.
    let custody = as_custody().await;
    let publisher = backend().await;

    let forbidden = "platform.street.event.custodial-position-changed";
    let mut refused = custody.subscribe(forbidden);
    let granted = "platform.config.event.plugin-configuration-changed";
    let mut allowed = custody.subscribe(granted);
    settle().await;

    let withheld = mark("not-for-custody");
    let expected = mark("for-custody");
    publisher.publish(forbidden, envelope(&withheld)).unwrap();
    publisher.publish(granted, envelope(&expected)).unwrap();

    assert!(
        arrived(&mut allowed, &expected).await,
        "a granted subscription heard nothing"
    );
    assert!(
        !arrived(&mut refused, &withheld).await,
        "the broker delivered on a subscription the role's grants do not allow"
    );
}

#[tokio::test]
async fn a_plugin_holding_no_role_speaks_only_its_sidecars_own_traffic() {
    // The reference plugin: admitted, with no topics but the ones every
    // sidecar has for itself (decisions/020).
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_REFERENCE")
        .expect("MERIDIAN_TEST_BROKER_URL_REFERENCE is not set; run `make test-broker`.");
    let reference = NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as the reference plugin");
    let listening = backend().await;

    let its_sidecars = "platform.deployment.event.plugin-reported";
    let a_roles = "platform.street.command.record-holding";
    let mut allowed = listening.subscribe(its_sidecars);
    let mut refused = listening.subscribe(&format!("{a_roles}.>"));
    settle().await;

    let report = mark("reference-report");
    let holding = mark("reference-holding");
    reference.publish(its_sidecars, envelope(&report)).unwrap();
    // As itself, which is all its credential could send it as.
    reference
        .publish(&request_on(a_roles, "reference-1"), envelope(&holding))
        .unwrap();

    assert!(
        arrived(&mut allowed, &report).await,
        "a sidecar with no role was refused its own report"
    );
    assert!(
        !arrived(&mut refused, &holding).await,
        "a plugin holding no role published a role's topic"
    );
}

#[tokio::test]
async fn a_caller_with_no_credential_is_refused_the_broker_entirely() {
    // What a plugin container can reach: the address, and nothing to present.
    // The seam is the filesystem, and this is the test that tries it rather
    // than a note asking an operator to arrange it.
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL").unwrap();
    let anonymous = url
        .split_once('@')
        .map(|(_, host)| format!("nats://{host}"))
        .expect("the test URL should carry a credential");

    let refused = NatsBackend::connect(&anonymous).await;
    assert!(
        refused.is_err(),
        "the broker accepted a connection with no credential"
    );
}

/// The broker admits a launched plugin by a bcrypt hash of its password, at
/// the runtime's launched cost (bcrypt's minimum): it takes that password and
/// carries its traffic, and refuses any other.
#[tokio::test]
async fn a_password_hashed_at_the_launched_cost_is_accepted_by_the_broker() {
    const SAID: &str = "platform.test-launched-hashed.said";
    let hashed = raw("MERIDIAN_TEST_BROKER_URL_LAUNCHED_HASHED").await;
    let mut subscription = hashed.subscribe(SAID).await.unwrap();
    hashed.flush().await.unwrap();
    let said = mark("hashed");
    hashed.publish(SAID, said.clone().into()).await.unwrap();
    assert!(
        heard(&mut subscription, &said).await,
        "the hashed credential's own message did not come back"
    );

    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_LAUNCHED_HASHED").unwrap();
    let (_, host) = url.rsplit_once('@').unwrap();
    let wrong = async_nats::ConnectOptions::with_user_and_password(
        "launched-hashed".into(),
        "not-its-password".into(),
    )
    .connect(format!("nats://{host}"))
    .await;
    assert!(
        wrong.is_err(),
        "the broker took a password its hash is not of"
    );
}

/// A raw client, past the backend, with the credential a test URL carries.
async fn raw(variable: &str) -> async_nats::Client {
    let url = std::env::var(variable)
        .unwrap_or_else(|_| panic!("{variable} is not set; run `make test-broker`."));
    let (scheme, rest) = url.split_once("://").unwrap();
    let (credential, host) = rest.rsplit_once('@').unwrap();
    let (user, password) = credential.split_once(':').unwrap();
    async_nats::ConnectOptions::with_user_and_password(user.into(), password.into())
        .connect(format!("{scheme}://{host}"))
        .await
        .unwrap_or_else(|failed| panic!("could not reach the test broker as {user}: {failed}"))
}

/// Did this exact payload arrive on a raw subscription, within a window?
async fn heard(subscription: &mut async_nats::Subscriber, wanted: &str) -> bool {
    use futures_util::StreamExt;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, subscription.next()).await {
        if message.payload.as_ref() == wanted.as_bytes() {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn the_analytics_credential_reaches_its_own_stream_and_not_the_lakes() {
    // Review C (2026-11-20), X1: every credential is in one account, so a
    // grant over JetStream's whole API reached the lake's write-ahead stream
    // from the analytics component. Its credential, under the generated
    // permissions, may call on its units' stream and is refused the lake's:
    // what the broker carries for it, not what the list says. This broker
    // runs no JetStream, so nothing answers; what proves the refusal is that
    // nothing arrives.
    let analytics = raw("MERIDIAN_TEST_BROKER_URL_ANALYTICS").await;
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;

    let its_own = "$JS.API.STREAM.INFO.ANALYTICS_UNITS";
    let the_lakes = [
        "$JS.API.STREAM.INFO.LAKE_WRITE_AHEAD",
        "$JS.API.STREAM.DELETE.LAKE_WRITE_AHEAD",
        "$JS.API.STREAM.PURGE.LAKE_WRITE_AHEAD",
    ];
    let mut allowed = listening.subscribe(its_own).await.unwrap();
    let mut refused = Vec::new();
    for subject in the_lakes {
        refused.push(listening.subscribe(subject).await.unwrap());
    }
    // And it hears no other client's JetStream call: a credential that could
    // would hear the lake's, and could answer for the server.
    let mut overheard = analytics
        .subscribe("$JS.API.STREAM.INFO.LAKE_WRITE_AHEAD")
        .await
        .unwrap();
    listening.flush().await.unwrap();
    analytics.flush().await.unwrap();
    settle().await;

    let granted = mark("analytics-own-stream");
    analytics
        .publish(its_own, granted.clone().into())
        .await
        .unwrap();
    let mut withheld = Vec::new();
    for subject in the_lakes {
        let sent = mark("analytics-the-lakes-stream");
        analytics
            .publish(subject, sent.clone().into())
            .await
            .unwrap();
        withheld.push(sent);
    }
    // A second granted call after the refused ones: the connection still
    // carries what it may, so nothing arriving above is a refusal, not a
    // connection the broker closed.
    let granted_after = mark("analytics-own-stream-after");
    analytics
        .publish(its_own, granted_after.clone().into())
        .await
        .unwrap();
    let asked_by_another = mark("the-lakes-own-call");
    listening
        .publish(
            "$JS.API.STREAM.INFO.LAKE_WRITE_AHEAD",
            asked_by_another.clone().into(),
        )
        .await
        .unwrap();
    analytics.flush().await.unwrap();
    listening.flush().await.unwrap();

    assert!(
        heard(&mut allowed, &granted).await,
        "the analytics credential was refused its own stream's info"
    );
    for ((subject, subscription), sent) in the_lakes.iter().zip(&mut refused).zip(&withheld) {
        assert!(
            !heard(subscription, sent).await,
            "the broker carried {subject} from the analytics credential"
        );
    }
    assert!(
        heard(&mut allowed, &granted_after).await,
        "the analytics credential's own stream's info was not carried after the refusals"
    );
    assert!(
        !heard(&mut overheard, &asked_by_another).await,
        "the analytics credential heard another client's call on the lake's stream"
    );
}

/// Whether the broker carries each publish: the tests credential, which may
/// hear any subject, listens on each, and each is sent once with a mark of
/// its own. A refused publish is one that never arrives.
async fn carried(sends: &[(&async_nats::Client, &str)]) -> Vec<bool> {
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut subscriptions = Vec::new();
    for (_, subject) in sends {
        subscriptions.push(listening.subscribe(subject.to_string()).await.unwrap());
    }
    listening.flush().await.unwrap();
    settle().await;
    let mut marks = Vec::new();
    for (client, subject) in sends {
        let sent = mark("carried");
        client
            .publish(subject.to_string(), sent.clone().into())
            .await
            .unwrap();
        client.flush().await.unwrap();
        marks.push(sent);
    }
    let mut out = Vec::new();
    for (subscription, sent) in subscriptions.iter_mut().zip(&marks) {
        out.push(heard(subscription, sent).await);
    }
    out
}

/// Whether `listener` hears `subject` when `sender`, which may publish it,
/// does.
async fn hears(listener: &async_nats::Client, subject: &str, sender: &async_nats::Client) -> bool {
    hears_from(listener, subject, sender, subject).await
}

/// Whether `listener`, subscribed on `pattern`, hears `sender` publish on
/// `subject`, a subject `pattern` matches: a wildcard is the listener's
/// alone, since the broker checks a published subject literally against the
/// sender's grants.
async fn hears_from(
    listener: &async_nats::Client,
    pattern: &str,
    sender: &async_nats::Client,
    subject: &str,
) -> bool {
    let mut subscription = listener.subscribe(pattern.to_string()).await.unwrap();
    listener.flush().await.unwrap();
    settle().await;
    let sent = mark("hears");
    sender
        .publish(subject.to_string(), sent.clone().into())
        .await
        .unwrap();
    sender.flush().await.unwrap();
    heard(&mut subscription, &sent).await
}

#[tokio::test]
async fn the_analytics_units_topic_is_the_analytics_credentials_alone() {
    // An internal row of the contract (platform.analytics.internal.compute-unit,
    // publisher and subscriber analytics), granted from the generated broker
    // tables: another component's credential may not publish it -- the
    // instrument store's, nor the lake's, which serves analytics --
    // nor a plugin's hear it, and the analytics component's may do both.
    let topic = "platform.analytics.internal.compute-unit";
    let analytics = raw("MERIDIAN_TEST_BROKER_URL_ANALYTICS").await;
    let instrument = raw("MERIDIAN_TEST_BROKER_URL_INSTRUMENT").await;
    let lake = raw("MERIDIAN_TEST_BROKER_URL_LAKE").await;
    let custody = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;

    assert_eq!(
        carried(&[(&instrument, topic), (&lake, topic), (&analytics, topic)]).await,
        [false, false, true],
        "the instrument store's or the lake's credential published the analytics \
         units' topic, or the analytics component's was refused it"
    );
    assert!(
        !hears(&custody, topic, &analytics).await,
        "a plugin's credential heard the analytics units' topic"
    );
    assert!(
        hears(&analytics, topic, &analytics).await,
        "the analytics component's credential did not hear its own units' topic"
    );
}

#[tokio::test]
async fn the_lakes_write_ahead_subjects_take_a_data_plugins_own_publish_alone() {
    // The lake's write-ahead row (pass 1's S-2: publisher sidecar, subscriber
    // none), granted to a data plugin's credential on its own instance's
    // subjects alone: not on another's, not to a plugin without the data
    // role on its own, and not to the lake's, which reads the stream
    // through JetStream's API and holds no subscription on its subjects.
    let data = raw("MERIDIAN_TEST_BROKER_URL_DATA").await;
    let custody = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;
    let lake = raw("MERIDIAN_TEST_BROKER_URL_LAKE").await;
    let own = "platform.lake.internal.write-ahead.data-test-1.x";

    assert_eq!(
        carried(&[
            (&data, "platform.lake.internal.write-ahead.custody-test-1.x"),
            (
                &custody,
                "platform.lake.internal.write-ahead.custody-test-1.x"
            ),
            (&lake, own),
            (&data, own),
            (&lake, "$JS.API.CONSUMER.MSG.NEXT.LAKE_WRITE_AHEAD.reader"),
        ])
        .await,
        [false, false, false, true, true],
        "refused: a data plugin on another instance's subject, a plugin without \
         the data role on its own, the lake on a data plugin's; carried: the \
         data plugin on its own, and the lake's pull from the stream"
    );
    // Heard on the stream's whole subject space, the data plugin publishing
    // on its own subject: the harness's credential, which may hear anything,
    // is the control.
    let every = "platform.lake.internal.write-ahead.>";
    assert!(
        !hears_from(&lake, every, &data, own).await,
        "the lake's credential heard a data plugin's write-ahead subject"
    );
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    assert!(
        hears_from(&listening, every, &data, own).await,
        "the data plugin's write on its own subject was not carried"
    );
}

// ── One credential per instance ─────────────────────────────────────────────
//
// A role-wide credential carries the right to speak as every instance of that
// role, because the contract writes the instance segment as a wildcard. The
// launch identity decision — a plugin is told who it is and never says so —
// means nothing at the broker unless the credential says it too.

/// The variable naming `store`'s own credential at the test broker.
fn store_url(store: &str) -> String {
    format!("MERIDIAN_TEST_BROKER_URL_{}", store.to_uppercase())
}

/// The test broker as one of the four stores, on its own credential.
async fn as_a_store(store: &str) -> NatsBackend {
    let variable = store_url(store);
    let url = std::env::var(&variable)
        .unwrap_or_else(|_| panic!("{variable} is not set; run `make test-broker`."));
    NatsBackend::connect(&url)
        .await
        .unwrap_or_else(|failed| panic!("could not reach the test broker as {store}: {failed}"))
}

async fn as_custody_two() -> NatsBackend {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO")
        .expect("MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO is not set; run `make test-broker`.");
    NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as the second instance")
}

#[tokio::test]
async fn an_instance_may_publish_under_its_own_identifier() {
    let custody = as_custody().await;
    let listening = backend().await;

    let own = "platform.custody.custody-test-1.event.sync-status-reported";
    let mut subscription = listening.subscribe(own);
    settle().await;

    let sent = mark("own-identity");
    custody.publish(own, envelope(&sent)).unwrap();

    assert!(
        arrived(&mut subscription, &sent).await,
        "an instance was refused its own instance-scoped topic"
    );
}

#[tokio::test]
async fn an_instance_cannot_publish_as_another_instance_of_its_role() {
    // The property per-instance credentials exist for. Both hold the custody
    // role and identical grants; what differs is who each may claim to be.
    let custody_one = as_custody().await;
    let listening = backend().await;

    let somebody_else = "platform.custody.custody-test-2.event.sync-status-reported";
    let mut subscription = listening.subscribe(somebody_else);
    settle().await;

    let sent = mark("impersonation");
    custody_one.publish(somebody_else, envelope(&sent)).unwrap();

    assert!(
        !arrived(&mut subscription, &sent).await,
        "one instance published under another's identifier"
    );

    // And the instance it tried to impersonate can, which proves the topic
    // itself is carried and the refusal was about identity.
    let custody_two = as_custody_two().await;
    let theirs = mark("their-own");
    custody_two
        .publish(somebody_else, envelope(&theirs))
        .unwrap();
    assert!(
        arrived(&mut subscription, &theirs).await,
        "the instance was refused its own topic"
    );
}

#[tokio::test]
async fn a_store_may_only_touch_its_own_topics() {
    // Derived from the registry's publisher and subscriber columns, vendored
    // here by meridian-design. A component that may publish anything can
    // publish as a plugin, and the boundary would hold everywhere except at
    // the thing most able to ignore it.
    let street = as_a_store("street").await;
    let listening = backend().await;

    // The registry says the street publishes this one. (Not one of the
    // instrument store's, which holds its own credential from contract v20.)
    let its_own = "platform.street.event.activity-recorded";
    let mut allowed = listening.subscribe(its_own);

    // And says only custody publishes this one. A component is not a
    // connector. (Not missing-instrument-detected, which the instrument store now
    // publishes too, for its placeholders: W3.7.)
    let a_plugins = "platform.street.command.record-holding";
    let mut refused = listening.subscribe(&format!("{a_plugins}.>"));
    settle().await;

    let mine = mark("component-own");
    let theirs = mark("component-as-plugin");
    street.publish(its_own, envelope(&mine)).unwrap();
    // As the street, the component that serves it.
    street
        .publish(&request_on(a_plugins, "street"), envelope(&theirs))
        .unwrap();

    assert!(
        arrived(&mut allowed, &mine).await,
        "a component was refused a topic the registry says it publishes"
    );
    assert!(
        !arrived(&mut refused, &theirs).await,
        "a component published a topic the registry says a plugin publishes"
    );
}

// ── The request subject's tail (M5 4.1, 4.2) ────────────────────────────────
//
// v32 B2: a request goes on `<topic>.<sender>.<owner>`, its sender the
// credential's user, and an owner value is answered by the members serving it
// alone; the grants admit a request under its credential's own sender alone.

/// What the raw subscription saw next, as its subject.
async fn subject_seen(subscription: &mut async_nats::Subscriber) -> Option<String> {
    use futures_util::StreamExt;
    tokio::time::timeout(Duration::from_secs(2), subscription.next())
        .await
        .ok()
        .flatten()
        .map(|message| message.subject.to_string())
}

#[tokio::test]
async fn a_request_goes_on_its_tail_and_an_owner_is_answered_by_its_servers_alone() {
    let topic = topic("query.owned");
    let watching = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut seen = watching.subscribe(format!("{topic}.>")).await.unwrap();
    let answer =
        |by: &'static str| move |_| -> meridian_bus::HandlerReply { Ok((by.to_string(), vec![])) };
    let owner = bus("owner-a").await;
    owner.serve(&topic, answer("a"));
    owner.serve_owner("g1", |_| true).unwrap();
    let other = bus("owner-b").await;
    other.serve(&topic, answer("b"));
    settle().await;

    // Unrouted, to `any`, under the asking credential's own user.
    let asking = asker().await;
    asking
        .call(&topic, "meridian.test.Question", vec![], None, None)
        .await
        .expect("a member of the component answers `any`");
    assert_eq!(
        subject_seen(&mut seen).await.as_deref(),
        Some(format!("{topic}.tests.any").as_str())
    );

    let asker = backend().await;
    let ask = |to: &'static str| {
        let (asker, topic) = (&asker, topic.clone());
        async move {
            asker
                .request_to(&topic, to, request_of(&topic, to), Duration::from_secs(2))
                .await
        }
    };
    for _ in 0..8 {
        let answered = ask("g1").await.expect("g1 is served");
        assert_eq!(
            answered.payload_type, "a",
            "g1 answered by its holder alone"
        );
    }
    assert_eq!(
        subject_seen(&mut seen).await.as_deref(),
        Some(format!("{topic}.tests.g1").as_str())
    );
    // The watcher is a subscriber too: while it listens on `<topic>.>` the
    // broker holds every owner value served, and says "no responders" of none.
    seen.unsubscribe().await.unwrap();
    watching.flush().await.unwrap();
    settle().await;
    let unserved = ask("g2").await.expect_err("nobody serves g2");
    assert!(matches!(unserved, BusError::NoHandler(_)), "{unserved:?}");

    owner.leave_owner("g1");
    settle().await;
    let left = ask("g1").await.expect_err("g1 was left");
    assert!(matches!(left, BusError::NoHandler(_)), "{left:?}");
    ask("any").await.expect("`any` is still served");
}

/// M5 3.2: a store's credential sends a request under its own name, never
/// another store's nor the name the four once shared.
#[tokio::test]
async fn a_stores_credential_sends_a_request_as_itself_alone() {
    let row = "platform.reference.query.resolve-instrument";
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut heard_as = listening.subscribe(format!("{row}.>")).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;
    let stores = ["bor", "conductor", "lake", "street"];
    for store in stores {
        let own = raw(&store_url(store)).await;
        for sender in stores.into_iter().chain(["runtime", "instrument"]) {
            let said = format!("{store} as {sender}");
            own.publish(format!("{row}.{sender}.any"), said.into())
                .await
                .unwrap();
        }
        own.flush().await.unwrap();
        assert_eq!(
            subject_seen(&mut heard_as).await.as_deref(),
            Some(format!("{row}.{store}.any").as_str()),
            "{store} sent as another, or not as itself"
        );
        assert_eq!(subject_seen(&mut heard_as).await, None, "{store}");
    }
}

/// T24 (M5 7.5): a v31 member's request on its bare four-token topic is
/// refused by the six-token grants and reaches nobody, under a credential
/// that may send the same row on its six tokens.
#[tokio::test]
async fn a_four_token_request_is_delivered_to_nobody() {
    let row = "platform.config.query.read-plugin-catalogue";
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut bare = listening.subscribe(row).await.unwrap();
    let mut tailed = listening.subscribe(format!("{row}.>")).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;
    for variable in [
        "MERIDIAN_TEST_BROKER_URL_LAKE",
        "MERIDIAN_TEST_BROKER_URL_INSTRUMENT",
    ] {
        let asking = raw(variable).await;
        let old = mark("a-four-token-request");
        asking.publish(row, old.clone().into()).await.unwrap();
        asking.flush().await.unwrap();
        assert!(
            !heard(&mut bare, &old).await,
            "{variable}'s four-token request was delivered"
        );
    }
    // The same credential's six-token request is: the refusal is the form's.
    let lake = raw("MERIDIAN_TEST_BROKER_URL_LAKE").await;
    let new = mark("a-six-token-request");
    lake.publish(request_on(row, "lake"), new.clone().into())
        .await
        .unwrap();
    lake.flush().await.unwrap();
    assert!(
        heard(&mut tailed, &new).await,
        "the six-token request was refused"
    );
}

/// M5 4.3: a store's shard raise takes the sender, its writer group
/// addressed in the owner segment. The lake asks it on its own credential
/// on six tokens, and its five-token form, the group at the row's own
/// tail, reaches nobody; a group's member hears its own group's raises.
#[tokio::test]
async fn a_shard_raise_is_asked_of_its_group_on_six_tokens_and_never_on_five() {
    let lake = raw("MERIDIAN_TEST_BROKER_URL_LAKE").await;
    for (domain, store) in [("lake", "lake"), ("book", "bor")] {
        let member = raw(&store_url(store)).await;
        let row = format!("platform.{domain}.internal.raise-shard");
        let (five, six) = (format!("{row}.1"), format!("{row}.lake.g1"));
        assert_eq!(
            carried(&[(&lake, &five), (&lake, &six)]).await,
            [false, true],
            "{domain}: the five-token raise carried, or the six-token one refused"
        );
        assert!(
            hears_from(&member, &format!("{row}.*.g1"), &lake, &six).await,
            "{domain}: group 1's member was refused its own group's raises"
        );
    }
}

/// 4.2, 4.3: a row served to one owner alone is asked of that owner, never
/// answered by the asker's own handler of another owner, and never served
/// to `any`.
#[tokio::test]
async fn a_group_s_raise_is_answered_by_that_group_alone_never_the_askers_own() {
    let row = topic("internal.raise-shard");
    let answer =
        |by: &'static str| move |_| -> meridian_bus::HandlerReply { Ok((by.to_string(), vec![])) };
    let one = bus("raising-g1").await;
    one.serve_for(&row, "g1", answer("g1"));
    let asking = asker().await;
    asking.serve_for(&row, "g0", answer("g0"));
    settle().await;

    let ask =
        |owner: &'static str| asking.call_owner(&row, owner, "meridian.test.Took", vec![], None);
    assert_eq!(ask("g1").await.expect("g1 is served").0, "g1");
    assert_eq!(ask("g0").await.expect("g0 is served here").0, "g0");
    let unserved = ask("g2").await.expect_err("nobody serves g2");
    assert!(matches!(unserved, BusError::NoHandler(_)), "{unserved:?}");
    let any = backend()
        .await
        .request_to(&row, "any", request_of(&row, "any"), Duration::from_secs(2))
        .await
        .expect_err("a group's raise is served to `any` by nobody");
    assert!(matches!(any, BusError::NoHandler(_)), "{any:?}");
}

#[tokio::test]
async fn the_lake_asks_the_list_of_replacements_on_its_own_credential() {
    // Contract 32, row 27: the lake joins list-replacements' publishers. A
    // broker running the generated permissions admits it, on the request's
    // six tokens under the lake's sender (M5 4.1).
    let asked = "platform.reference.query.list-replacements";
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut heard_as = listening.subscribe(format!("{asked}.>")).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;

    let lake = raw("MERIDIAN_TEST_BROKER_URL_LAKE").await;
    let mine = mark("lake-asks-replacements");
    lake.publish(request_on(asked, "lake"), mine.clone().into())
        .await
        .unwrap();
    lake.flush().await.unwrap();
    assert!(
        heard(&mut heard_as, &mine).await,
        "the lake's credential was refused list-replacements"
    );
}

// ── Each credential's own inboxes ───────────────────────────────────────────
//
// v31a, item 2 (the access audit's S1): with `_INBOX.>` on every credential,
// any one of them heard every answer in the deployment and could answer in
// another's place. Each now holds `_INBOX.<user>.` alone, and its client
// makes its inboxes there.

#[tokio::test]
async fn a_credential_cannot_hear_another_credentials_inbox() {
    let one = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;
    let two = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO").await;
    let sending = raw("MERIDIAN_TEST_BROKER_URL").await;

    let theirs = "_INBOX.custody-test-2.probe";
    let mut overheard = one.subscribe(theirs).await.unwrap();
    let mut own = two.subscribe(theirs).await.unwrap();
    one.flush().await.unwrap();
    two.flush().await.unwrap();
    settle().await;

    let answer = mark("an-answer-for-custody-test-2");
    sending
        .publish(theirs, answer.clone().into())
        .await
        .unwrap();
    sending.flush().await.unwrap();

    assert!(
        heard(&mut own, &answer).await,
        "a credential did not hear its own inbox"
    );
    assert!(
        !heard(&mut overheard, &answer).await,
        "custody-test-1 heard custody-test-2's inbox"
    );
}

#[tokio::test]
async fn a_credential_cannot_publish_into_another_credentials_inbox() {
    let one = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;
    let two = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO").await;
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;

    let theirs = "_INBOX.custody-test-2.forged";
    let mut inbox = listening.subscribe(theirs).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;

    let forged = mark("custody-test-1-answers-for-another");
    one.publish(theirs, forged.clone().into()).await.unwrap();
    one.flush().await.unwrap();
    let own = mark("custody-test-2-on-its-own-inbox");
    two.publish(theirs, own.clone().into()).await.unwrap();
    two.flush().await.unwrap();

    // One window for both: whatever arrives is read once.
    use futures_util::StreamExt;
    let mut arrived = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, inbox.next()).await {
        arrived.push(String::from_utf8_lossy(&message.payload).to_string());
    }
    assert!(
        !arrived.contains(&forged),
        "custody-test-1 published into custody-test-2's inbox"
    );
    assert!(
        arrived.contains(&own),
        "custody-test-2 was refused its own inbox"
    );
}

/// Every credential this file connects as, for the inbox matrices: the
/// harness's plugins, its component instances, the own-credential
/// components, the four stores among them.
const CREDENTIALS: [(&str, &str); 11] = [
    ("custody-test-1", "MERIDIAN_TEST_BROKER_URL_CUSTODY"),
    ("custody-test-2", "MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO"),
    ("reference-1", "MERIDIAN_TEST_BROKER_URL_REFERENCE"),
    ("dashboard-1", "MERIDIAN_TEST_BROKER_URL_DASHBOARD"),
    ("launcher-1", "MERIDIAN_TEST_BROKER_URL_LAUNCHER"),
    ("instrument", "MERIDIAN_TEST_BROKER_URL_INSTRUMENT"),
    ("analytics", "MERIDIAN_TEST_BROKER_URL_ANALYTICS"),
    ("bor", "MERIDIAN_TEST_BROKER_URL_BOR"),
    ("conductor", "MERIDIAN_TEST_BROKER_URL_CONDUCTOR"),
    ("lake", "MERIDIAN_TEST_BROKER_URL_LAKE"),
    ("street", "MERIDIAN_TEST_BROKER_URL_STREET"),
];

/// Into `owner`'s inbox, a message no request carried from each of
/// `senders`: which of them the broker carried, read in one window.
async fn carried_into(
    listening: &async_nats::Client,
    owner: &str,
    senders: &[(&str, async_nats::Client)],
) -> Vec<String> {
    use futures_util::StreamExt;
    let theirs = format!("_INBOX.{owner}.unasked");
    let mut inbox = listening.subscribe(theirs.clone()).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;
    let mut sent = Vec::new();
    for (name, client) in senders {
        let said = mark(&format!("{name}-into-{owner}"));
        client
            .publish(theirs.clone(), said.clone().into())
            .await
            .unwrap();
        client.flush().await.unwrap();
        sent.push((*name, said));
    }
    let mut arrived = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, inbox.next()).await {
        arrived.push(String::from_utf8_lossy(&message.payload).to_string());
    }
    sent.into_iter()
        .filter(|(_, said)| arrived.contains(said))
        .map(|(name, _)| name.to_string())
        .collect()
}

/// v31a, item 2 as restated 2026-11-20 (the proposal on answers refused
/// across a broker reload, option A, approved by consensus), as the broker
/// carries it: into a credential's inbox, a message no request carried is
/// carried from each core credential serving a request the owner may send, by the
/// contract's request rows -- and refused from every other. So:
///
/// - custody-test-2's: the dashboard's (every sidecar files a ticket), the
///   instrument store's (custody computes a date), the analytics component's
///   (every sidecar renews its jobs) and each store's;
/// - the dashboard's: every component's it asks, each store's among them;
/// - the instrument store's: the conductor's and the lake's alone;
/// - each store's own: those of the components it asks -- the lake's shard
///   raise at the book among them, no public row -- and no other store's; and
///   not the analytics component's, which holds the lake's change log as the
///   lake does and answers no request of a store's.
#[tokio::test]
async fn a_core_credential_publishes_into_another_inbox_only_where_that_one_may_ask_it() {
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut clients = Vec::new();
    for (name, variable) in CREDENTIALS {
        clients.push((name, raw(variable).await));
    }
    let stores = ["bor", "conductor", "lake", "street"];
    let answers_both = [&["dashboard-1", "instrument", "analytics"], &stores[..]].concat();
    let answering = [
        (
            "custody-test-2",
            [&["custody-test-2"], &answers_both[..]].concat(),
        ),
        ("dashboard-1", answers_both),
        ("instrument", vec!["instrument", "conductor", "lake"]),
        ("bor", vec!["bor", "conductor", "instrument", "lake"]),
        (
            "conductor",
            vec![
                "bor",
                "conductor",
                "instrument",
                "lake",
                "launcher-1",
                "street",
            ],
        ),
        (
            "lake",
            vec!["bor", "conductor", "dashboard-1", "instrument", "lake"],
        ),
        ("street", vec!["instrument", "street"]),
    ];
    for (owner, expected) in answering {
        let carried = carried_into(&listening, owner, &clients).await;
        let mut expected: Vec<String> = expected.iter().map(|name| name.to_string()).collect();
        let order = |name: &String| CREDENTIALS.iter().position(|(n, _)| n == name);
        expected.sort_by_key(order);
        assert_eq!(carried, expected, "who published into {owner}'s inbox");
    }
}

/// v31a, item 2: no plugin credential publishes into any other's inboxes,
/// the stores' and the other components' among them: each is carried into its
/// own alone.
#[tokio::test]
async fn no_plugin_credential_publishes_into_another_credentials_inbox() {
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let mut plugins = Vec::new();
    for (name, variable) in &CREDENTIALS[..3] {
        plugins.push((*name, raw(variable).await));
    }
    for (owner, _) in CREDENTIALS {
        let carried = carried_into(&listening, owner, &plugins).await;
        let expected: Vec<String> = plugins
            .iter()
            .map(|(name, _)| name.to_string())
            .filter(|name| name == owner)
            .collect();
        assert_eq!(
            carried, expected,
            "which plugins published into {owner}'s inbox"
        );
    }
}

/// One request in flight: asked by `asking` on `topic` with a reply subject
/// in its own inbox, delivered to `answering`, and the subscription its
/// answer will arrive on.
struct InFlight {
    answering: async_nats::Client,
    request: async_nats::Message,
    answers: async_nats::Subscriber,
}

async fn in_flight(
    asking: &async_nats::Client,
    (asker, sender): (&str, &str),
    answering: async_nats::Client,
    topic: &str,
) -> InFlight {
    use futures_util::StreamExt;
    // A request row goes on its six tokens, under the sender its grant
    // names (M5 4.1); an event on its topic.
    let request = meridian_bus::routing::takes_tail(topic);
    let (sent_on, heard_on) = if request {
        (request_on(topic, sender), format!("{topic}.*.any"))
    } else {
        (topic.to_string(), topic.to_string())
    };
    let mut asked = answering.subscribe(heard_on).await.unwrap();
    answering.flush().await.unwrap();
    let reply = format!("_INBOX.{asker}.{}", mark("across-a-reload"));
    let answers = asking.subscribe(reply.clone()).await.unwrap();
    asking.flush().await.unwrap();
    settle().await;
    let question = mark("asked-before-the-reload");
    asking
        .publish_with_reply(sent_on, reply, question.clone().into())
        .await
        .unwrap();
    asking.flush().await.unwrap();
    let request = loop {
        let message = tokio::time::timeout(Duration::from_secs(5), asked.next())
            .await
            .unwrap_or_else(|_| panic!("{topic} was not delivered"))
            .unwrap();
        if message.payload.as_ref() == question.as_bytes() {
            break message;
        }
    };
    InFlight {
        answering,
        request,
        answers,
    }
}

impl InFlight {
    /// Answered now: whether the answer reached the asker.
    async fn answered(mut self) -> bool {
        let answer = mark("answered-after-the-reload");
        self.answering
            .publish(
                self.request.reply.clone().expect("a reply subject"),
                answer.clone().into(),
            )
            .await
            .unwrap();
        self.answering.flush().await.unwrap();
        heard(&mut self.answers, &answer).await
    }
}

/// v31a, item 2 as restated 2026-11-20 (the proposal on answers refused
/// across a broker reload, option A, approved by consensus): a broker
/// configuration reload -- every plugin launch, removal and entitlement
/// change makes one -- registers each client's user again with its
/// permissions, which empties the connection's reply entries, the
/// `allow_responses` rights. An answer granted by name does not need one:
///
/// - the dashboard, delivered custody-test-1's ticket before the reload
///   (every sidecar files one), answers it after;
/// - the launcher, delivered the conductor's create-plugin before the
///   reload -- the reload that launch itself makes, which the answer races
///   -- answers it after, on the conductor's inbox;
/// - each store delivered another component's request on an internal row
///   answers it after: the book the lake and analytics, the lake and the
///   street the conductor;
/// - and a plugin's answer is still refused, as documented and expected: no
///   plugin publishes into another's inboxes, so custody-test-1, delivered
///   a request of the conductor's on a subject it hears, has no right to
///   answer it once the reload has emptied its reply entries. No plugin
///   serves a request in the contract today.
///
/// Run by `make test-broker`, alone, with the reload made from outside while
/// it waits: once the requests are delivered it says `RELOAD-NOW` and
/// waits for the broker's `config_load_time` to change, then answers. The
/// configuration it reloads must change the users (a launch adds one); a
/// reload of the same file registers nobody again.
#[tokio::test]
#[ignore = "run by make test-broker's reload step, which reloads the broker while it waits"]
async fn answers_in_flight_across_a_configuration_reload() {
    let conductor = raw(&store_url("conductor")).await;
    let custody = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;
    let ticket = in_flight(
        &custody,
        ("custody-test-1", "custody-test-1"),
        raw("MERIDIAN_TEST_BROKER_URL_DASHBOARD").await,
        "platform.config.command.file-ticket",
    )
    .await;
    let launch = in_flight(
        &conductor,
        ("conductor", "conductor"),
        raw("MERIDIAN_TEST_BROKER_URL_LAUNCHER").await,
        "platform.deployment.command.create-plugin",
    )
    .await;
    let plugins = in_flight(
        &conductor,
        ("conductor", "conductor"),
        custody.clone(),
        "platform.config.event.plugin-configuration-changed",
    )
    .await;
    // The four a store is asked on an internal row: the lake's shard raise
    // and analytics' read at the book, the conductor's reads at the lake and
    // the street. No public row names any pair of them but analytics and the
    // book.
    let mut stores = Vec::new();
    for (asker, answerer, row) in [
        ("lake", "bor", "platform.book.internal.raise-shard"),
        ("analytics", "bor", "platform.book.internal.read-changes"),
        ("conductor", "lake", "platform.lake.internal.read-changes"),
        (
            "conductor",
            "street",
            "platform.street.internal.read-changes",
        ),
    ] {
        let asking = raw(&store_url(asker)).await;
        let answering = raw(&store_url(answerer)).await;
        let flying = in_flight(&asking, (asker, asker), answering, row).await;
        stores.push((format!("{answerer} to {asker}"), flying));
    }
    let loaded = |varz: &str| said_text(varz, "config_load_time");
    let before = loaded(&monitored("/varz").await).expect("config_load_time");
    println!("RELOAD-NOW");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        if loaded(&monitored("/varz").await).as_deref() != Some(before.as_str()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the broker did not reload within two minutes"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    settle().await;
    let answered = [
        ticket.answered().await,
        launch.answered().await,
        plugins.answered().await,
    ];
    assert_eq!(
        answered,
        [true, true, false],
        "after a configuration reload: the dashboard's answer to custody-test-1, the \
         launcher's create-plugin answer to the conductor, a plugin's answer to the conductor"
    );
    let mut refused = Vec::new();
    for (pair, flying) in stores {
        if !flying.answered().await {
            refused.push(pair);
        }
    }
    assert_eq!(refused, Vec::<String>::new(), "refused after the reload");
}

#[tokio::test]
async fn an_answer_reaches_its_caller_on_the_callers_own_inbox() {
    // Asked as custody-test-1 on what every sidecar asks, answered by the
    // conductor's credential: the caller's client makes its inbox under its
    // own prefix, `_INBOX.custody-test-1`, and the conductor answers on it by
    // name, its grant publishing into the inboxes of those who may ask it,
    // not through the broker's allow_responses.
    let asking = Bus::single(
        "custody-test-1",
        Arc::new(as_custody().await),
        Arc::new(meridian_clock::SystemClock),
    );
    let answering = Bus::single(
        "conductor",
        Arc::new(as_a_store("conductor").await),
        Arc::new(meridian_clock::SystemClock),
    );
    let topic = "platform.config.query.read-plugin-configuration";
    let tag = mark("inbox-answer");
    let expected = tag.clone();
    answering.serve(topic, move |envelope| {
        Ok((
            "meridian.test.Answer".to_string(),
            [expected.as_bytes(), b":", &envelope.payload].concat(),
        ))
    });
    settle().await;

    let (_, payload) = asking
        .call(
            topic,
            "meridian.test.Question",
            b"mine".to_vec(),
            None,
            None,
        )
        .await
        .expect("the call was answered on the caller's own inbox");
    assert_eq!(payload, format!("{tag}:mine").into_bytes());
}

/// M5 3.4 (steps 1 and 7): a handler knows which credential asked, by the
/// sender segment of the subject it was delivered on, which the broker
/// binds -- whatever sender the bus or the request names.
#[tokio::test]
async fn a_handler_knows_the_credential_that_asked_and_hears_no_other_name() {
    let as_named = |name: &'static str| async move {
        Bus::single(
            name,
            Arc::new(as_custody().await),
            Arc::new(meridian_clock::SystemClock),
        )
    };
    let (asking, forging) = (
        as_named("custody-test-1").await,
        as_named("custody-test-2").await,
    );
    let answering = Bus::single(
        "conductor",
        Arc::new(as_a_store("conductor").await),
        Arc::new(meridian_clock::SystemClock),
    );
    // Every sidecar asks it, and the conductor answers it; no other test
    // here serves it.
    let topic = "platform.config.query.read-plugin-access";
    answering.serve(topic, |_| {
        Ok((
            "meridian.test.Asker".to_string(),
            match meridian_bus::sender::verified() {
                meridian_bus::sender::Verified::Sender(sender) => sender.name,
                other => format!("{other:?}"),
            }
            .into_bytes(),
        ))
    });
    settle().await;

    let (_, payload) = asking
        .call(topic, "meridian.test.Question", Vec::new(), None, None)
        .await
        .expect("answered");
    assert_eq!(String::from_utf8_lossy(&payload), "custody-test-1");

    // T1 at a real broker: a bus that names itself custody-test-2 on
    // custody-test-1's credential is refused before the handler, and told
    // which field.
    let refused = forging
        .call(topic, "meridian.test.Question", Vec::new(), None, None)
        .await;
    let Err(BusError::HandlerFailed { detail, .. }) = refused else {
        panic!("another instance's name was answered: {refused:?}");
    };
    assert_eq!(
        meridian_bus::read_refusal(&detail).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::SenderMismatch as i32)
    );
    assert_eq!(
        meridian_bus::refusal_fields(&detail),
        ["publisher_instance_id"]
    );
}

/// The review of v31a-core-2, F1(c); M5 T14 and T17: the broker checks no
/// publisher's right on a reply subject, so a credential could name
/// another's inbox as its reply-to. custody-test-1 sends a take-shard naming
/// custody-test-2, to be answered on custody-test-2's inbox. Its sender is
/// read from its subject, never its inbox, and a reply subject outside the
/// sender's own prefix is dropped before any handler runs (M5 3.4, step 3):
/// it is never asked as custody-test-2, and the lake numbers nothing. The
/// same take on custody-test-1's own inbox reaches the handler, as
/// custody-test-1's, so the drop is the check's and not a take never heard.
#[tokio::test]
async fn a_take_shard_sent_on_another_credentials_inbox_is_not_asked_as_it() {
    use meridian_bus::sender::{self, Dropped, Verified};
    let forging = raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await;
    let answering = Bus::single(
        "lake",
        Arc::new(as_a_store("lake").await),
        Arc::new(meridian_clock::SystemClock),
    );
    // Every sidecar may send it, and the lake answers it; no other test here
    // serves it.
    let topic = "platform.lake.command.take-shard";
    let (told, mut asked) = tokio::sync::mpsc::unbounded_channel();
    answering.serve(topic, move |_| {
        let _ = told.send(sender::verified());
        Ok(("meridian.test.Taken".to_string(), Vec::new()))
    });
    settle().await;

    let take = Envelope {
        meta: Some(MessageMeta {
            message_id: mark("forged-take"),
            publisher_instance_id: "custody-test-1".into(),
            topic: topic.into(),
            ..Default::default()
        }),
        payload_type: "meridian.v1.TakeShardRequest".into(),
        payload: b"instance: custody-test-2".to_vec(),
    };
    let take = prost::Message::encode_to_vec(&take);

    // The control: on its own inbox, custody-test-1's take is heard, and
    // asked as custody-test-1.
    forging
        .publish_with_reply(
            request_on(topic, "custody-test-1"),
            format!("_INBOX.custody-test-1.{}", mark("own")),
            take.clone().into(),
        )
        .await
        .unwrap();
    forging.flush().await.unwrap();
    match tokio::time::timeout(Duration::from_secs(10), asked.recv()).await {
        Ok(Some(Verified::Sender(asker))) => assert_eq!(asker.name, "custody-test-1"),
        other => panic!("custody-test-1's take on its own inbox was not asked as it: {other:?}"),
    }

    let dropped = sender::dropped(Dropped::Reply);
    let dropped_from = sender::dropped_from("custody-test-1", Dropped::Reply);
    forging
        .publish_with_reply(
            request_on(topic, "custody-test-1"),
            "_INBOX.custody-test-2.y",
            take.into(),
        )
        .await
        .unwrap();
    forging.flush().await.unwrap();
    if let Ok(Some(asker)) = tokio::time::timeout(Duration::from_secs(3), asked.recv()).await {
        panic!("custody-test-1's take on custody-test-2's inbox reached the lake's handler, asked as {asker:?}");
    }
    assert_eq!(
        sender::dropped_from("custody-test-1", Dropped::Reply),
        dropped_from + 1,
        "the forged reply subject was not counted as custody-test-1's drop"
    );
    assert!(
        sender::dropped(Dropped::Reply) > dropped,
        "the forged reply subject was not counted as dropped"
    );
}

/// v31a, item 14 (decision 47), the triage on a real broker: an access
/// change sent by every credential this broker admits but the dashboard's is
/// refused; the dashboard's is carried.
#[tokio::test]
async fn only_the_dashboard_may_publish_an_access_change() {
    let listening = raw("MERIDIAN_TEST_BROKER_URL").await;
    let topic = "platform.config.command.define-user-group";
    let mut heard_on = listening.subscribe(format!("{topic}.>")).await.unwrap();
    listening.flush().await.unwrap();
    settle().await;

    let dashboards = user_of("MERIDIAN_TEST_BROKER_URL_DASHBOARD");
    let mut withheld = Vec::new();
    for credential in [
        "MERIDIAN_TEST_BROKER_URL_CUSTODY",
        "MERIDIAN_TEST_BROKER_URL_REFERENCE",
        "MERIDIAN_TEST_BROKER_URL_BOR",
        "MERIDIAN_TEST_BROKER_URL_CONDUCTOR",
        "MERIDIAN_TEST_BROKER_URL_LAKE",
        "MERIDIAN_TEST_BROKER_URL_STREET",
        "MERIDIAN_TEST_BROKER_URL_RUNTIME",
        "MERIDIAN_TEST_BROKER_URL_INSTRUMENT",
        "MERIDIAN_TEST_BROKER_URL_ANALYTICS",
    ] {
        let client = raw(credential).await;
        // Under its own sender, and under the dashboard's.
        for sender in [user_of(credential), dashboards.clone()] {
            let sent = mark(&format!("access-change-by-{credential}-as-{sender}"));
            client
                .publish(request_on(topic, &sender), sent.clone().into())
                .await
                .unwrap();
            withheld.push((credential, sent));
        }
        client.flush().await.unwrap();
    }
    let dashboard = raw("MERIDIAN_TEST_BROKER_URL_DASHBOARD").await;
    let carried = mark("access-change-by-the-dashboard");
    dashboard
        .publish(request_on(topic, &dashboards), carried.clone().into())
        .await
        .unwrap();
    dashboard.flush().await.unwrap();

    use futures_util::StreamExt;
    let mut heard = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, heard_on.next()).await {
        heard.push(String::from_utf8_lossy(&message.payload).to_string());
    }
    assert!(
        heard.contains(&carried),
        "the dashboard's access change was not carried"
    );
    for (credential, sent) in withheld {
        assert!(
            !heard.contains(&sent),
            "{credential} published an access change"
        );
    }
}

/// The configuration store's announcement that the access records may have
/// changed (contract 32 row 28), on a real broker: the dashboard hears it,
/// and every component's and plugin's credential this broker admits is
/// refused it -- the conductor's, which announces it, too. Not the tests'
/// own harness credential, which may subscribe to anything
/// (deploy/nats/dev-users.json).
#[tokio::test]
async fn only_the_dashboard_may_subscribe_to_the_access_changed_announcement() {
    let topic = "platform.config.event.access-changed";
    let mut refused = Vec::new();
    for credential in [
        "MERIDIAN_TEST_BROKER_URL_CUSTODY",
        "MERIDIAN_TEST_BROKER_URL_CUSTODY_TWO",
        "MERIDIAN_TEST_BROKER_URL_REFERENCE",
        "MERIDIAN_TEST_BROKER_URL_BOR",
        "MERIDIAN_TEST_BROKER_URL_CONDUCTOR",
        "MERIDIAN_TEST_BROKER_URL_LAKE",
        "MERIDIAN_TEST_BROKER_URL_STREET",
        "MERIDIAN_TEST_BROKER_URL_RUNTIME",
        "MERIDIAN_TEST_BROKER_URL_INSTRUMENT",
        "MERIDIAN_TEST_BROKER_URL_ANALYTICS",
        "MERIDIAN_TEST_BROKER_URL_DATA",
        "MERIDIAN_TEST_BROKER_URL_LAUNCHER",
        "MERIDIAN_TEST_BROKER_URL_LAUNCHED_HASHED",
    ] {
        let client = raw(credential).await;
        let subscription = client.subscribe(topic).await.unwrap();
        client.flush().await.unwrap();
        refused.push((credential, client, subscription));
    }
    let dashboard = raw("MERIDIAN_TEST_BROKER_URL_DASHBOARD").await;
    let mut heard_on = dashboard.subscribe(topic).await.unwrap();
    dashboard.flush().await.unwrap();
    settle().await;

    let conductor = raw("MERIDIAN_TEST_BROKER_URL_CONDUCTOR").await;
    let sent = mark("access-changed");
    conductor.publish(topic, sent.clone().into()).await.unwrap();
    conductor.flush().await.unwrap();

    assert!(
        heard(&mut heard_on, &sent).await,
        "the dashboard did not hear the announcement"
    );
    for (credential, _client, mut subscription) in refused {
        assert!(
            !heard(&mut subscription, &sent).await,
            "{credential} heard the announcement"
        );
    }
}

#[tokio::test]
async fn the_instrument_store_asks_for_the_plugin_catalogue_with_its_own_credential() {
    // Contract v20 (the product owner, 2026-10-11): the instrument store reads
    // the launch records by its own column in the contract, with a credential
    // of its own; no other store's carries its topics.
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_INSTRUMENT")
        .expect("MERIDIAN_TEST_BROKER_URL_INSTRUMENT is not set; run `make test-broker`.");
    let instrument = NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as the instrument store");
    let street_store = as_a_store("street").await;
    let listening = backend().await;

    let catalogue = "platform.config.query.read-plugin-catalogue";
    let mut asked = listening.subscribe(&format!("{catalogue}.>"));
    let applied = "platform.reference.event.instrument-applied";
    let mut heard = listening.subscribe(applied);
    // A street topic, which is not the instrument store's.
    let street = "platform.street.event.activity-recorded";
    let mut refused = listening.subscribe(street);
    settle().await;

    let ask = mark("instrument-asks-the-catalogue");
    instrument
        .publish(&request_on(catalogue, "instrument"), envelope(&ask))
        .unwrap();
    assert!(
        arrived(&mut asked, &ask).await,
        "the instrument store was refused the plugin catalogue with its own credential"
    );
    let not_instrument = mark("street-as-instrument");
    street_store
        .publish(applied, envelope(&not_instrument))
        .unwrap();
    assert!(
        !arrived(&mut heard, &not_instrument).await,
        "the street's credential published the instrument store's topic"
    );
    let not_street = mark("instrument-as-street");
    instrument.publish(street, envelope(&not_street)).unwrap();
    assert!(
        !arrived(&mut refused, &not_street).await,
        "the instrument store published a topic the registry gives the street"
    );
}

#[tokio::test]
async fn an_answer_is_announced_only_once_it_has_reached_the_broker() {
    // For a component that replies and then stops. Returning from a handler
    // says the answer was composed, not that it was sent: `publish` puts it in
    // this client's write buffer and a process that exits promptly takes the
    // buffer with it. A first run did exactly that on 2026-09-23 -- every
    // Secret written, its own rights given up, and the wizard told the job had
    // not answered in 120 seconds.
    //
    // So the signal has to come from after the send, not from the handler.
    let serving = backend().await;
    let asking = backend().await;
    let subject = topic("delivered");

    let delivered = std::sync::Arc::new(tokio::sync::Notify::new());
    let handler: meridian_bus::Handler =
        std::sync::Arc::new(|_| Ok(("meridian.v1.Answer".to_string(), b"answered".to_vec())));
    serving.serve_delivered(
        &subject,
        "delivering",
        handler,
        std::sync::Arc::clone(&delivered),
    );
    settle().await;

    // Nothing has been asked, so nothing can have been delivered.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), delivered.notified())
            .await
            .is_err(),
        "an answer was announced before anybody asked for one"
    );

    let answer = asking
        .request(
            &subject,
            request_of(&subject, "ask"),
            Duration::from_secs(5),
        )
        .await
        .expect("the handler answered");
    assert_eq!(answer.payload, b"answered");

    // And now it has, because the caller above holds it.
    tokio::time::timeout(Duration::from_secs(5), delivered.notified())
        .await
        .expect("the answer reached the broker but was never announced");
}

// ── A slow subscriber loses messages alone, and the loss is counted ─────────
//
// decisions/004: at-most-once, with a bounded queue per subscriber that drops
// and counts on overflow. The forwarding task once waited for room instead,
// so a slow subscriber backed its stream up and the count every reader of
// losses relies on stayed at zero. The memory backend behaved as documented,
// so nothing that ran without a broker noticed.

/// The backend's per-subscriber bound, which these tests overflow on purpose.
const QUEUE: usize = 1024;

/// Wait for a count to reach what it should, or give up and report it.
async fn reaches(count: impl Fn() -> u64, wanted: u64) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while count() < wanted && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    count()
}

#[tokio::test]
async fn a_full_subscriber_queue_drops_and_counts_and_a_healthy_one_hears_everything() {
    const OVER: usize = 50;
    let publisher = backend().await;
    // Both on one connection, so the slow one is in a position to stall the
    // other if it backs up rather than drops.
    let subscriber = backend().await;
    let topic = topic("event.flood");

    let slow = subscriber.subscribe(&topic);
    let mut healthy = subscriber.subscribe(&topic);
    settle().await;

    let reading = tokio::spawn(async move {
        let mut heard = 0;
        while heard < QUEUE + OVER {
            match next(&mut healthy).await {
                Some(_) => heard += 1,
                None => break,
            }
        }
        (heard, healthy)
    });

    for sent in 0..(QUEUE + OVER) {
        publisher
            .publish(&topic, envelope(&format!("flood-{sent}")))
            .unwrap();
    }

    let (heard, healthy) = reading.await.expect("the reader finished");
    assert_eq!(
        heard,
        QUEUE + OVER,
        "the healthy subscriber missed messages"
    );
    assert_eq!(
        healthy.dropped(),
        0,
        "the healthy subscriber counted a loss"
    );

    let lost = reaches(|| slow.dropped(), OVER as u64).await;
    assert_eq!(
        lost, OVER as u64,
        "the slow subscriber's overflow was not counted"
    );
    assert_eq!(
        subscriber.dropped(),
        OVER as u64,
        "the backend's total disagrees"
    );
}

#[tokio::test]
async fn bytes_that_are_not_an_envelope_are_dropped_and_counted() {
    let subscriber = backend().await;
    let topic = topic("event.not-ours");
    let mut subscription = subscriber.subscribe(&topic);
    settle().await;

    // Straight onto the broker, past the backend, which only ever sends
    // envelopes. The credential is in the URL, as the backend reads it.
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL").unwrap();
    let (scheme, rest) = url.split_once("://").unwrap();
    let (credential, host) = rest.rsplit_once('@').unwrap();
    let (user, password) = credential.split_once(':').unwrap();
    let raw = async_nats::ConnectOptions::with_user_and_password(user.into(), password.into())
        .connect(format!("{scheme}://{host}"))
        .await
        .expect("could not reach the test broker directly");
    raw.publish(topic.clone(), vec![0xff, 0xff, 0xff].into())
        .await
        .unwrap();
    raw.flush().await.unwrap();

    assert_eq!(reaches(|| subscription.dropped(), 1).await, 1);
    assert_eq!(subscriber.dropped(), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), subscription.recv())
            .await
            .is_err(),
        "something that was not an envelope was delivered"
    );
}

// ── Queue groups (contract v25; Q15; kernel/the-bus-has-no-queue-groups) ──

#[tokio::test]
async fn two_copies_of_a_component_share_its_work_and_others_still_hear_each() {
    // Two processes of one component, subscribed as one of us, see each
    // message once between them; a plain subscriber elsewhere hears every
    // one, and another component's copy too.
    let publisher = bus("publisher").await;
    let first = bus("street").await;
    let second = bus("street").await;
    let dashboard = bus("dashboard").await;
    let topic = topic("event.work");

    let mut a = first.subscribe_shared(&topic, "keeping");
    let mut b = second.subscribe_shared(&topic, "keeping");
    let mut every = dashboard.subscribe_every(&topic);
    settle().await;

    let sent = 20;
    for n in 0..sent {
        publisher
            .publish(&topic, "meridian.test.Event", vec![n], None, None)
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let drain = |subscription: &mut Subscription| {
        let mut seen = Vec::new();
        while let Some(delivery) = subscription.try_recv() {
            seen.push(delivery.envelope.payload[0]);
        }
        seen
    };
    let (mut shared, heard) = (drain(&mut a), drain(&mut every));
    shared.extend(drain(&mut b));
    shared.sort();
    assert_eq!(
        shared,
        (0..sent).collect::<Vec<u8>>(),
        "each once between the two"
    );
    assert_eq!(
        heard.len(),
        sent as usize,
        "a plain subscriber hears every one"
    );
}

#[tokio::test]
async fn a_request_is_answered_once_by_one_copy_of_the_component() {
    // Every copy serving a topic is one group: the request is handled once,
    // not once per copy with the extra answers thrown away.
    let asking = asker().await;
    let first = bus("conductor").await;
    let second = bus("conductor").await;
    let topic = topic("query.once");
    let handled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for copy in [&first, &second] {
        let counting = Arc::clone(&handled);
        copy.serve(&topic, move |_| {
            counting.fetch_add(1, Ordering::SeqCst);
            Ok(("meridian.test.Answer".to_string(), Vec::new()))
        });
    }
    settle().await;
    for _ in 0..10 {
        asking
            .call(&topic, "meridian.test.Question", Vec::new(), None, None)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        handled.load(Ordering::SeqCst),
        10,
        "each request handled once"
    );
}

// ── An answer past the broker's limit ───────────────────────────────────────

/// A catalogue past the broker's 1 MiB: many versions, each with a large
/// declaration -- tools with long descriptions and schemas, as a plugin's
/// documentation makes them.
fn a_catalogue_past_a_mebibyte() -> meridian_domain::v1::PluginCatalogue {
    use meridian_domain::v1::{PluginCatalogue, PluginMetadata, PluginVersion};
    use meridian_pb::v1::{PluginDeclaration, ToolDeclaration};
    let words = "what this tool reads and why, in the vendor's words. ".repeat(40);
    let versions = (0..240)
        .map(|n| PluginVersion {
            metadata: Some(PluginMetadata {
                name: format!("plugin-{}", n % 22),
                version: format!("0.{}.0", n / 22),
                declaration: Some(PluginDeclaration {
                    tools: (0..2)
                        .map(|t| ToolDeclaration {
                            name: format!("read_{t}"),
                            description: words.clone(),
                            input_schema: format!("{{\"description\": \"{words}\"}}"),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            image_digest: format!("sha256:{n:064x}"),
            ..Default::default()
        })
        .collect();
    PluginCatalogue {
        versions,
        ..Default::default()
    }
}

#[tokio::test]
async fn an_answer_past_the_brokers_limit_is_refused_naming_its_topic_and_size() {
    // Found on dev, 2026-10-26: the plugin catalogue grew to 1,050,251
    // bytes, the broker would not carry it, and every caller waited out ten
    // seconds for an answer that was never sent. Now the caller is told at
    // once, and why.
    use prost::Message as _;
    let asking = asker().await;
    let answering = bus("answering-too-much").await;
    let topic = topic("query.read-plugin-catalogue");
    let catalogue = a_catalogue_past_a_mebibyte().encode_to_vec();
    let size = catalogue.len();
    assert!(size > 1_048_576, "the catalogue is {size} bytes");

    answering.serve(&topic, move |_| {
        Ok(("meridian.v1.PluginCatalogue".to_string(), catalogue.clone()))
    });
    settle().await;

    let started = std::time::Instant::now();
    let refused = asking
        .call(
            &topic,
            "meridian.v1.ReadPluginCatalogueRequest",
            vec![],
            None,
            Some(Duration::from_secs(10)),
        )
        .await
        .expect_err("the answer is past the broker's limit");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "refused at once, not timed out: {:?}",
        started.elapsed()
    );
    match refused {
        BusError::HandlerFailed {
            topic: named,
            detail,
        } => {
            assert_eq!(named, topic);
            assert!(detail.contains(&format!("`{topic}`")), "{detail}");
            assert!(
                detail.contains("bytes, past the broker's limit of"),
                "{detail}"
            );
            assert!(detail.contains("1048576 bytes"), "{detail}");
        }
        other => panic!("expected the refusal, got {other:?}"),
    }

    // The answering side still answers what fits.
    let small = topic.clone() + "-small";
    answering.serve(&small, |_| {
        Ok(("meridian.v1.PluginCatalogue".to_string(), vec![]))
    });
    settle().await;
    asking
        .call(
            &small,
            "meridian.v1.ReadPluginCatalogueRequest",
            vec![],
            None,
            None,
        )
        .await
        .expect("an answer that fits is answered");
}

#[tokio::test]
async fn a_question_past_the_brokers_limit_is_refused_before_it_is_sent() {
    let asking = asker().await;
    let topic = topic("query.too-large-to-ask");
    let refused = asking
        .call(
            &topic,
            "meridian.test.Question",
            vec![0u8; 2 * 1_048_576],
            None,
            Some(Duration::from_secs(10)),
        )
        .await
        .expect_err("the question is past the broker's limit");
    assert!(
        matches!(
            refused,
            BusError::TooLarge {
                most: 1_048_576,
                ..
            }
        ),
        "expected TooLarge, got {refused:?}"
    );
    assert!(
        refused.to_string().contains(&format!("`{topic}`")),
        "{refused}"
    );
}

#[tokio::test]
async fn a_connection_lost_counts_a_loss_on_every_subscription_and_hears_again() {
    // The resilience spec's section 10a: whatever the broker held for a
    // client while its connection was down is gone, and the library's
    // resubscription says nothing of it. Counted on each subscription, a
    // sidecar puts a `Lost` in its plugin's stream and the plugin reads again.
    let publisher = backend().await;
    let subscriber = backend().await;
    let (one, two) = (topic("event.before-a-break"), topic("event.also-before"));
    let mut first = subscriber.subscribe(&one);
    let second = subscriber.subscribe(&two);
    settle().await;
    assert_eq!((first.dropped(), second.dropped()), (0, 0));

    subscriber
        .reconnect()
        .await
        .expect("the connection is made again");
    assert_eq!(
        reaches(|| first.dropped(), 1).await,
        1,
        "no loss counted on the first"
    );
    assert_eq!(
        reaches(|| second.dropped(), 1).await,
        1,
        "no loss counted on the second"
    );
    assert!(subscriber.dropped() >= 2, "the backend's total disagrees");

    // And heard again once it is back.
    let mut heard = None;
    for attempt in 0..50 {
        publisher
            .publish(&one, envelope(&format!("after-{attempt}")))
            .unwrap();
        if let Ok(Some(delivery)) =
            tokio::time::timeout(Duration::from_millis(200), first.recv()).await
        {
            heard = Some(delivery);
            break;
        }
    }
    assert!(
        heard.is_some(),
        "nothing heard after the connection came back"
    );
}

/// A number the broker said in its JSON, by its key: `"key":123`.
fn said_number(json: &str, key: &str) -> Option<u64> {
    let (_, after) = json.split_once(&format!("\"{key}\":"))?;
    let digits: String = after
        .trim_start()
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// A string the broker said in its JSON, by its key: `"key": "text"`.
fn said_text(json: &str, key: &str) -> Option<String> {
    let (_, after) = json.split_once(&format!("\"{key}\":"))?;
    let (_, text) = after.trim_start().split_once('"')?;
    text.split_once('"').map(|(said, _)| said.to_string())
}

/// One request to the test broker's monitoring endpoint, its body.
async fn monitored(path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let monitor = std::env::var("MERIDIAN_TEST_BROKER_MONITOR")
        .expect("MERIDIAN_TEST_BROKER_MONITOR is not set; run these with `make test-broker`");
    let host = monitor.trim_start_matches("http://").trim_end_matches('/');
    let mut stream = tokio::net::TcpStream::connect(host)
        .await
        .expect("the broker's monitoring endpoint answers");
    stream
        .write_all(format!("GET {path} HTTP/1.0\r\nHost: {host}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut said = String::new();
    stream.read_to_string(&mut said).await.unwrap();
    said.split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or(said)
}

/// The heartbeat against a real broker. Each is a bound on real time and runs
/// alone (.config/nextest.toml), about two minutes together; none of them is
/// answered by anything, so make test-broker runs them in its first pass and
/// not again without allow_responses.
mod heartbeat {
    use super::*;

    /// A TCP relay to the test broker that can go silent: every connection kept
    /// open, nothing carried either way -- a server cut off, or on a node that
    /// stopped, which sends no reset and no error.
    struct Relay {
        port: u16,
        silent: Arc<std::sync::atomic::AtomicBool>,
        carrying: Arc<AtomicU64>,
    }

    impl Relay {
        async fn to(broker: &str) -> Relay {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let carrying = Arc::new(AtomicU64::new(0));
            let (quiet, count, broker) = (silent.clone(), carrying.clone(), broker.to_string());
            tokio::spawn(async move {
                while let Ok((client, _)) = listener.accept().await {
                    let Ok(server) = tokio::net::TcpStream::connect(&broker).await else {
                        continue;
                    };
                    count.fetch_add(1, Ordering::SeqCst);
                    let (from_client, to_client) = client.into_split();
                    let (from_server, to_server) = server.into_split();
                    tokio::spawn(carry(from_client, to_server, quiet.clone()));
                    tokio::spawn(carry(from_server, to_client, quiet.clone()));
                }
            });
            Relay {
                port,
                silent,
                carrying,
            }
        }
    }

    /// Bytes from one side to the other, until either closes; while silent,
    /// read and dropped, as packets are.
    async fn carry(
        mut from: impl tokio::io::AsyncRead + Unpin,
        mut to: impl tokio::io::AsyncWrite + Unpin,
        quiet: Arc<std::sync::atomic::AtomicBool>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match from.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(_) if quiet.load(Ordering::SeqCst) => {}
                Ok(n) => {
                    if to.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn a_server_gone_silent_is_left_for_another_within_the_heartbeat() {
        // Step 3b: a broker server cut off, then lost, sends its clients nothing.
        // A client publishing often never pinged it (each publish puts the ping
        // off), and a writer's subscriptions on it were served by nobody until
        // the lease's own bound. The heartbeat moves the client within
        // UNANSWERED of the silence, and its subscriptions with it.
        let url =
            std::env::var("MERIDIAN_TEST_BROKER_URL").expect("MERIDIAN_TEST_BROKER_URL is not set");
        let (scheme, rest) = url.split_once("://").unwrap_or(("nats", &url));
        let (credential, hosts) = match rest.rsplit_once('@') {
            Some((credential, hosts)) => (format!("{credential}@"), hosts),
            None => (String::new(), rest),
        };
        let broker = hosts.split(',').next().unwrap().trim().to_string();
        let (a, b) = (Relay::to(&broker).await, Relay::to(&broker).await);
        let through = format!(
            "{scheme}://{credential}127.0.0.1:{},127.0.0.1:{}",
            a.port, b.port
        );
        let hearing = NatsBackend::connect(&through)
            .await
            .expect("the relays carry the broker");
        let telling = backend().await;
        let topic = topic("event.heard-after-a-silence");
        let mut subscription = hearing.subscribe(&topic);
        settle().await;

        let used = if a.carrying.load(Ordering::SeqCst) > 0 {
            &a
        } else {
            &b
        };
        used.silent.store(true, Ordering::SeqCst);
        let silenced = std::time::Instant::now();
        let mut heard = None;
        while silenced.elapsed() < Duration::from_secs(15) {
            telling
                .publish(&topic, envelope("DEP-after"))
                .expect("the publish should have been accepted");
            if let Ok(Some(delivery)) =
                tokio::time::timeout(Duration::from_millis(250), subscription.recv()).await
            {
                heard = Some((delivery, silenced.elapsed()));
                break;
            }
        }
        let (delivery, after) = heard.expect("never heard again after its server went silent");
        assert_eq!(delivery.envelope.meta.unwrap().message_id, "DEP-after");
        // The silence noticed within HEARTBEAT + UNANSWERED, the silent server
        // perhaps tried once more (its own UNANSWERED), and the other taken.
        let most = NatsBackend::HEARTBEAT + NatsBackend::UNANSWERED * 2 + Duration::from_secs(2);
        assert!(
            after < most,
            "heard again only {after:?} after the silence (at most {most:?})"
        );
    }

    #[tokio::test]
    async fn a_client_that_stops_reading_is_cut_off_alone_and_every_other_keeps_its_deliveries() {
        // The resilience spec's section 10a: the broker bounds each client's
        // pending bytes (`broker.limits.maxPending`, the broker's own 64 MB by
        // default); a client that stops reading is cut off alone, as NATS does
        // with a slow consumer, and a healthy subscriber of the same subject
        // hears every message.
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
        const EACH: usize = 256 * 1024;
        const SENT: usize = 512; // 128 MiB, twice the pending bound
        let url =
            std::env::var("MERIDIAN_TEST_BROKER_URL").expect("MERIDIAN_TEST_BROKER_URL is not set");
        let rest = url.split_once("://").map_or(url.as_str(), |(_, rest)| rest);
        let (credential, host) = rest.rsplit_once('@').expect("the test URL names its user");
        let (user, pass) = credential.split_once(':').unwrap();
        let subject = topic("event.read-by-nobody");

        // A client that subscribes and then never reads its socket again.
        let stalled = tokio::net::TcpStream::connect(host).await.unwrap();
        let (reading, mut writing) = stalled.into_split();
        let mut reading = tokio::io::BufReader::new(reading);
        let mut info = String::new();
        reading.read_line(&mut info).await.unwrap();
        let cid = said_number(&info, "client_id").expect("the server names this client");
        writing
            .write_all(
                format!(
                    "CONNECT {{\"user\":{user:?},\"pass\":{pass:?},\"verbose\":false,\"pedantic\":false}}\r\n\
                     SUB {subject} 1\r\nPING\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut pong = String::new();
        reading.read_line(&mut pong).await.unwrap();
        assert_eq!(
            pong.trim(),
            "PONG",
            "the stalled client was not admitted: {pong}"
        );
        // It goes on sending, a ping twice a second, and reads nothing: one
        // the broker hears from is not let go as stale (its ping every 2 s,
        // two unanswered), which on a slow broker came before 64 MiB was
        // held for it. What cuts it off is then what it does not read.
        let pinging = tokio::spawn(async move {
            while writing.write_all(b"PING\r\n").await.is_ok() {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        let subscriber = backend().await;
        let mut healthy = subscriber.subscribe(&subject);
        settle().await;
        let (hears, mut heard_so_far) = tokio::sync::watch::channel(0usize);
        let hearing = tokio::spawn(async move {
            let mut heard = 0;
            while heard < SENT {
                match next(&mut healthy).await {
                    Some(_) => heard += 1,
                    None => break,
                }
                hears.send_replace(heard);
            }
            (heard, healthy)
        });

        // The publisher keeps at most AHEAD messages in front of what the
        // healthy subscriber has heard, so what it holds to write is 4 MiB at
        // most, whatever the broker's pace. Queued all at once, the 128 MiB
        // had to pass within the publisher's own heartbeat's wait, and on a
        // slow broker did not: the heartbeat gave the connection up with the
        // last messages in it (CI 49053267224, 503 of 512; a known gap of
        // the client, and not what this test is of). The stalled client is
        // still sent all 128 MiB, and reads none of it.
        const AHEAD: usize = 16;
        let publisher = backend().await;
        for sent in 0..SENT {
            // Ends where the subscriber stopped hearing, too: the count
            // below says what it missed.
            let _ = heard_so_far.wait_for(|heard| heard + AHEAD > sent).await;
            let mut message = envelope(&format!("bulk-{sent}"));
            message.payload = vec![7u8; EACH];
            publisher.publish(&subject, message).unwrap();
        }
        let (heard, healthy) = hearing.await.unwrap();
        assert_eq!(heard, SENT, "the healthy subscriber missed messages");
        assert_eq!(
            healthy.dropped(),
            0,
            "the healthy subscriber counted a loss"
        );

        // The stalled one was closed by the broker as a slow consumer, not
        // dropped as stale.
        let mut reason = String::new();
        for _ in 0..50 {
            let closed = monitored(&format!("/connz?state=closed&cid={cid}")).await;
            if let Some(said) = said_text(&closed, "reason") {
                reason = said;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            reason.contains("Slow Consumer"),
            "the stalled client was not cut off as a slow consumer: {reason:?}"
        );
        // And what it was sent ends: closed, short of what was published.
        let mut left = 0usize;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match tokio::time::timeout(Duration::from_secs(5), reading.read(&mut buf)).await {
                Ok(Ok(0)) | Ok(Err(_)) => break,
                Ok(Ok(n)) => left += n,
                Err(_) => {
                    panic!("the stalled client's connection is still open after {left} bytes")
                }
            }
        }
        assert!(
            left < SENT * EACH,
            "the stalled client was sent everything: {left} bytes"
        );
        pinging.abort();
    }

    /// A way to the test broker that passes what a client sends at `rate` bytes
    /// a second and what the broker sends as it comes: a slow link, the broker
    /// at its end answering throughout, until the test says otherwise.
    struct SlowWay {
        /// Its URL, under the test credential.
        url: String,
        /// The bytes a second it passes of what a client sends.
        rate: Arc<AtomicUsize>,
        /// How many connections have been made through it.
        made: Arc<AtomicU64>,
        /// The connections, counted as made, whose server went silent: what the
        /// client sends is still read at `rate` and dropped, and nothing comes
        /// back ([`carry`]'s silence, on a slow link).
        silent: Arc<AtomicU64>,
        /// The connections whose server stopped: nothing more is read from the
        /// client and nothing comes back, the socket left open -- a node that
        /// stopped, which sends no reset and no error.
        stopped: Arc<AtomicU64>,
    }

    impl SlowWay {
        /// The server of every connection made so far goes silent, and
        /// `reading` says whether what its clients send is still read. A
        /// connection made after this is carried as before: another server.
        /// Where the server stopped, the way to the next is not slow: what a
        /// client had queued for the one that stopped reaches the next at once,
        /// so a test that counts the connections made after counts those the
        /// stopping made, and none made for a slow way.
        fn stops_answering(&self, reading: bool) {
            let so_far = self.made.load(Ordering::SeqCst);
            self.silent.store(so_far, Ordering::SeqCst);
            if !reading {
                self.stopped.store(so_far, Ordering::SeqCst);
                self.rate.store(usize::MAX, Ordering::SeqCst);
            }
        }

        /// How long until a connection past the first `had` is made through
        /// this, waited for no longer than `most`.
        async fn another_after(&self, had: u64, most: Duration) -> Option<Duration> {
            let from = std::time::Instant::now();
            while from.elapsed() < most {
                if self.made.load(Ordering::SeqCst) > had {
                    return Some(from.elapsed());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            None
        }
    }

    async fn a_slow_way_to_the_broker(rate: usize) -> SlowWay {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let url =
            std::env::var("MERIDIAN_TEST_BROKER_URL").expect("MERIDIAN_TEST_BROKER_URL is not set");
        let rest = url.split_once("://").map_or(url.as_str(), |(_, rest)| rest);
        let (credential, host) = rest.rsplit_once('@').expect("the test URL names its user");
        let (credential, host) = (credential.to_string(), host.to_string());
        // A small receive buffer, so what a client has written and the broker
        // has not yet been passed is held by the client, not by the kernel.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(64 * 1024).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(8).unwrap();
        let port = listener.local_addr().unwrap().port();
        let way = SlowWay {
            url: format!("nats://{credential}@127.0.0.1:{port}"),
            rate: Arc::new(AtomicUsize::new(rate)),
            made: Arc::new(AtomicU64::new(0)),
            silent: Arc::new(AtomicU64::new(0)),
            stopped: Arc::new(AtomicU64::new(0)),
        };
        let (made, silent, stopped) = (way.made.clone(), way.silent.clone(), way.stopped.clone());
        let rate = way.rate.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let this = made.fetch_add(1, Ordering::SeqCst) + 1;
                let Ok(broker) = tokio::net::TcpStream::connect(&host).await else {
                    continue;
                };
                let (mut from_client, mut to_client) = client.into_split();
                let (mut from_broker, mut to_broker) = broker.into_split();
                let quiet = silent.clone();
                tokio::spawn(async move {
                    let mut passing = vec![0u8; 16 * 1024];
                    loop {
                        match from_broker.read(&mut passing).await {
                            // The broker closes a client it hears nothing from;
                            // a server that stopped closes nothing, so the
                            // client's side is kept open.
                            Ok(0) | Err(_) if this <= quiet.load(Ordering::SeqCst) => {
                                std::future::pending::<()>().await;
                            }
                            Ok(0) | Err(_) => break,
                            Ok(_) if this <= quiet.load(Ordering::SeqCst) => {}
                            Ok(read) => {
                                if to_client.write_all(&passing[..read]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
                let (quiet, still, rate) = (silent.clone(), stopped.clone(), rate.clone());
                tokio::spawn(async move {
                    // Each read passed, and the next held off for as long as
                    // `rate` gives its bytes: no faster than `rate`, a timer
                    // that woke late made up for, and no more than that saved
                    // up while the client sent less.
                    const LATE: Duration = Duration::from_millis(50);
                    let mut passing = vec![0u8; 64 * 1024];
                    let mut free = tokio::time::Instant::now();
                    loop {
                        if this <= still.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        }
                        let read = match from_client.read(&mut passing).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => read,
                        };
                        if this > quiet.load(Ordering::SeqCst)
                            && to_broker.write_all(&passing[..read]).await.is_err()
                        {
                            break;
                        }
                        let now = tokio::time::Instant::now();
                        free = free.max(now.checked_sub(LATE).unwrap_or(now))
                            + Duration::from_secs_f64(
                                read as f64 / rate.load(Ordering::SeqCst) as f64,
                            );
                        tokio::time::sleep_until(free).await;
                    }
                });
            }
        });
        way
    }

    #[tokio::test]
    async fn a_publisher_still_sending_at_its_heartbeat_keeps_its_connection_and_loses_nothing() {
        // CI 48930736324: a publisher whose own writes took longer than the
        // heartbeat waits ([`NatsBackend::HEARTBEAT`] and then
        // [`NatsBackend::UNANSWERED`]) counted its server silent, though the
        // heartbeat's message was still queued behind those writes and had not
        // been sent; it gave the connection up, and the last message it was
        // sending went with it, counted by nobody. Here the way to the broker
        // takes three and three eighths seconds to pass what is published, and
        // the broker answers throughout.
        //
        // What it proves is the connection kept: before the change it failed on
        // the count of connections, (108, [], 2) against (108, [], 1), nothing
        // missed either way; what is missed, where the connection is given up
        // mid-message, is the end of what was being written (the CI run above).
        //
        // It holds only for writes that end within the heartbeat's whole wait,
        // twice UNANSWERED: a server is still left by then whatever its client
        // is sending (the tests after this), so a publisher whose writes take
        // longer still gives its connection up, and what it was writing with it,
        // as before. A bound on real time, so it runs alone
        // (.config/nextest.toml).
        const EACH: usize = 256 * 1024;
        const SENT: usize = 108; // 27 MiB
        const RATE: usize = 8 * 1024 * 1024;
        let passing = Duration::from_millis((SENT * EACH * 1000 / RATE) as u64);
        assert!(
            passing > NatsBackend::HEARTBEAT + NatsBackend::UNANSWERED
                && passing < NatsBackend::HEARTBEAT + NatsBackend::UNANSWERED * 2,
            "the publishing must outlast the wait for an answer, within the heartbeat's whole wait, \
             for this to test it"
        );
        let subject = topic("event.published-slowly");
        let subscriber = backend().await;
        let mut hearing = subscriber.subscribe(&subject);
        settle().await;

        let slowly = a_slow_way_to_the_broker(RATE).await;
        let publisher = NatsBackend::connect(&slowly.url)
            .await
            .expect("could not reach the test broker the slow way");
        for sent in 0..SENT {
            let mut message = envelope(&format!("slow-{sent}"));
            message.payload = vec![7u8; EACH];
            publisher.publish(&subject, message).unwrap();
        }
        let mut heard = Vec::new();
        while heard.len() < SENT {
            match next(&mut hearing).await {
                Some(delivery) => heard.push(delivery.envelope.meta.unwrap().message_id),
                None => break,
            }
        }
        let wanted: Vec<String> = (0..SENT).map(|sent| format!("slow-{sent}")).collect();
        let missed: Vec<&String> = wanted.iter().filter(|id| !heard.contains(id)).collect();
        assert_eq!(
            (heard.len(), missed, slowly.made.load(Ordering::SeqCst)),
            (SENT, Vec::new(), 1),
            "what was heard, what was missed, and the connections the publisher made"
        );
        assert_eq!(hearing.dropped(), 0, "the subscriber counted a loss");
    }

    #[tokio::test]
    async fn a_publisher_a_little_faster_than_its_way_to_the_broker_keeps_its_connection() {
        // The heartbeat's message counts when it comes back, though the client
        // is still writing and what it had queued never leaves it: 8 MiB at
        // once, more than the kernel holds for the client, and then a little
        // more each second than the way passes, for ten seconds, so the client
        // has always more to write, and each heartbeat's message comes back
        // about a second behind what was queued before it. A heartbeat that
        // looked for its message only once the client had written everything
        // would count this server silent; so would a client's own ping that
        // went by what was written and not by what was heard. A bound on real
        // time, so it runs alone (.config/nextest.toml).
        const EACH: usize = 256 * 1024;
        const AT_ONCE: usize = 32; // 8 MiB
        const AFTER: usize = 322; // one every 31 ms, 8.26 MiB a second, for ten seconds
        const SENT: usize = AT_ONCE + AFTER;
        const RATE: usize = 8 * 1024 * 1024;
        let subject = topic("event.published-a-little-faster");
        let subscriber = backend().await;
        let mut hearing = subscriber.subscribe(&subject);
        settle().await;

        let slowly = a_slow_way_to_the_broker(RATE).await;
        let publisher = NatsBackend::connect(&slowly.url)
            .await
            .expect("could not reach the test broker the slow way");
        let began = tokio::time::Instant::now();
        let to = subject.clone();
        let sender = tokio::spawn(async move {
            for sent in 0..SENT {
                if sent >= AT_ONCE {
                    let due = began + Duration::from_millis(31) * (sent - AT_ONCE + 1) as u32;
                    tokio::time::sleep_until(due).await;
                }
                let mut message = envelope(&format!("faster-{sent}"));
                message.payload = vec![7u8; EACH];
                publisher.publish(&to, message).unwrap();
            }
            publisher
        });
        let mut heard = Vec::new();
        while heard.len() < SENT {
            match next(&mut hearing).await {
                Some(delivery) => heard.push(delivery.envelope.meta.unwrap().message_id),
                None => break,
            }
        }
        let _publisher = sender.await.expect("the publisher ended");
        let wanted: Vec<String> = (0..SENT).map(|sent| format!("faster-{sent}")).collect();
        let missed: Vec<&String> = wanted.iter().filter(|id| !heard.contains(id)).collect();
        assert_eq!(
            (heard.len(), missed, slowly.made.load(Ordering::SeqCst)),
            (SENT, Vec::new(), 1),
            "what was heard, what was missed, and the connections the publisher made"
        );
        assert_eq!(hearing.dropped(), 0, "the subscriber counted a loss");
    }

    /// How long a publisher still sending -- messages of 256 KiB, a little
    /// faster than its way to the broker passes them, or `queued` of 8 KiB at
    /// once -- is left on a server that stopped answering, before it makes
    /// another connection (`None`: not within twenty seconds); and, where the
    /// server stopped, how many connections it had made fifteen seconds after
    /// that one.
    async fn left_while_still_sending(reading: bool, queued: usize) -> (Option<Duration>, u64) {
        const RATE: usize = 8 * 1024 * 1024;
        let subject = topic("event.published-to-a-server-that-stops");
        let slowly = a_slow_way_to_the_broker(RATE).await;
        let publisher = Arc::new(
            NatsBackend::connect(&slowly.url)
                .await
                .expect("could not reach the test broker the slow way"),
        );
        let (sending, to) = (publisher.clone(), subject.clone());
        let sender = tokio::spawn(async move {
            let mut message = envelope("to-a-server-that-stops");
            if queued > 0 {
                // More than the client library holds to be taken (2048), still,
                // when the server stops: 500 are passed by then, and the kernel
                // holds no more than as many again.
                message.payload = vec![7u8; 8 * 1024];
                for _ in 0..queued {
                    sending.publish(&to, message.clone()).unwrap();
                }
                return;
            }
            // 5 MiB at once, more than the kernel holds for the client, and
            // then 9 MiB a second through a way that passes 8: the client has
            // always more to write than has been taken.
            message.payload = vec![7u8; 256 * 1024];
            for _ in 0..20 {
                sending.publish(&to, message.clone()).unwrap();
            }
            let began = std::time::Instant::now();
            loop {
                // To a server that stopped, which takes nothing, a sixteenth
                // of it is as much more than is taken.
                if !reading && began.elapsed() > Duration::from_millis(500) {
                    message.payload.truncate(16 * 1024);
                }
                sending.publish(&to, message.clone()).unwrap();
                tokio::time::sleep(Duration::from_micros(27_700)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        slowly.stops_answering(reading);
        let left = slowly.another_after(1, Duration::from_secs(20)).await;
        sender.abort();
        if !reading && left.is_some() {
            tokio::time::sleep(Duration::from_secs(15)).await;
        }
        (left, slowly.made.load(Ordering::SeqCst))
    }

    /// What these tests give a client to have made another connection, from
    /// its server's silence: the heartbeat's whole wait
    /// ([`NatsBackend::HEARTBEAT`] and twice [`NatsBackend::UNANSWERED`]), and
    /// two seconds. The heartbeat's wait bounds the deciding, not the leaving.
    /// A server that still reads is left when the client library takes the
    /// asking, which waits its turn behind everything the client had queued
    /// before it: within this at what these tests queue, and later behind
    /// more (a known gap). A server that stopped is left by the library's own
    /// third ping, four and a half seconds after the last thing it took, or,
    /// where the library still took what it was asked at the heartbeat's
    /// verdict, by the heartbeat's asking.
    const LEFT_WITHIN: Duration = Duration::from_secs(7);

    #[tokio::test]
    async fn a_publisher_still_sending_to_a_server_gone_silent_decides_to_leave_it_within_the_heartbeat(
    ) {
        // Review 231, finding 1: the wait for what the client had queued was
        // held for as long as bytes went on leaving, so a server that still
        // read and never answered was kept for as long as its client published.
        // The asking is behind about 10 MiB here, a second and a half of this
        // way.
        assert_eq!(
            LEFT_WITHIN,
            NatsBackend::HEARTBEAT + NatsBackend::UNANSWERED * 2 + Duration::from_secs(2)
        );
        let (left, _) = left_while_still_sending(true, 0).await;
        assert!(
            left.is_some_and(|after| after < LEFT_WITHIN),
            "a publisher still sending left its silent server after {left:?} (at most {LEFT_WITHIN:?})"
        );
    }

    #[tokio::test]
    async fn a_publisher_with_more_queued_than_its_client_holds_leaves_a_server_that_stopped() {
        // Review 231, finding 2: the heartbeat's own message waited, outside
        // every bound, for room among what the client had queued, and a server
        // that stopped makes none. Nor does the client library take being asked
        // to move while it holds more than it can write: it gives the server up
        // itself, at its third ping unanswered. So the heartbeat does not ask:
        // asked, the library would take the asking on its next connection and
        // give that one up for it -- three connections, where this counts two.
        let (left, made) = left_while_still_sending(false, 4000).await;
        assert!(
            left.is_some_and(|after| after < LEFT_WITHIN),
            "a publisher with 4000 messages queued left its stopped server after {left:?} \
             (at most {LEFT_WITHIN:?})"
        );
        assert_eq!(
            made, 2,
            "the connections made fifteen seconds after it left its stopped server"
        );
    }

    #[tokio::test]
    async fn a_publisher_still_sending_to_a_server_that_stopped_leaves_it_at_its_clients_third_ping(
    ) {
        // The same without the queue: before, a server that stopped under a
        // publisher still sending was not left at all (not within twenty
        // seconds; the library's own ping would have, after three minutes).
        let (left, made) = left_while_still_sending(false, 0).await;
        assert!(
            left.is_some_and(|after| after < LEFT_WITHIN),
            "a publisher still sending left its stopped server after {left:?} (at most {LEFT_WITHIN:?})"
        );
        assert_eq!(
            made, 2,
            "the connections made fifteen seconds after it left its stopped server"
        );
    }

    /// A client of its own the slow way, its heartbeat with it, whose server
    /// then stopped with the kernel holding all it will for the client, filled
    /// with messages of `each` bytes: what the client publishes after this
    /// stays in the client library, which holds less than one of them and
    /// takes more only while it holds under 64 KiB. The client, the way, and
    /// when the server stopped.
    async fn a_client_whose_server_stopped_with_the_kernel_full(
        subject: &str,
        each: usize,
    ) -> (async_nats::Client, SlowWay, tokio::time::Instant) {
        let slowly = a_slow_way_to_the_broker(8 * 1024 * 1024).await;
        let client = NatsBackend::client(&slowly.url)
            .await
            .expect("could not reach the test broker the slow way");
        tokio::time::sleep(Duration::from_millis(500)).await;
        slowly.stops_answering(false);
        let stopped = tokio::time::Instant::now();
        the_kernel_filled(&client, subject, each).await;
        (client, slowly, stopped)
    }

    /// Messages of `each` bytes published by `client` until the kernel holds
    /// all it will for it: until one is not taken whole within a tenth of a
    /// second.
    async fn the_kernel_filled(client: &async_nats::Client, subject: &str, each: usize) {
        // The library counts a message's bytes when it takes it and again as
        // the kernel takes them: one counted once is one the kernel did not
        // take.
        let counted = client.statistics();
        for _ in 0..16 * 1024 * 1024 / each {
            let before = counted.out_bytes.load(Ordering::Relaxed);
            client
                .publish(subject.to_string(), vec![7u8; each].into())
                .await
                .expect("the client is closed");
            let within = std::time::Instant::now() + Duration::from_millis(100);
            while counted.out_bytes.load(Ordering::Relaxed) < before + 2 * each as u64 {
                if std::time::Instant::now() > within {
                    return;
                }
                tokio::task::yield_now().await;
            }
        }
        panic!("the kernel took 16 MiB for a server that takes none of it");
    }

    #[tokio::test]
    async fn a_client_filling_its_buffer_to_a_server_that_stopped_leaves_it_once() {
        // Review 231b, finding 4. The client publishes 4 KiB at a time to a
        // server that stopped, and the library takes each until it holds
        // 64 KiB: after the heartbeat that began within a second of the stop
        // had its message taken, and before that heartbeat gives its server up.
        // Asked then to move, the library takes the asking only on its next
        // connection, the one its own ping makes, and gives that one up for it:
        // three connections, and what the client was writing to the second
        // lost with it. Counted fifteen seconds after the stop.
        //
        // The heartbeat gives its server up at the end of its first wait where
        // the library says what it held has left it, which it does of a kernel
        // that took none of its last write, and at the end of its second where
        // the kernel took part of it; which, is the kernel's. So the library is
        // filled once within each: in a second and a half, and in three and a
        // half.
        for every in [Duration::from_millis(100), Duration::from_millis(220)] {
            let subject = topic("event.published-until-its-client-is-full");
            let (client, slowly, stopped) =
                a_client_whose_server_stopped_with_the_kernel_full(&subject, 4 * 1024).await;
            let sender = tokio::spawn(async move {
                loop {
                    if client
                        .publish(subject.clone(), vec![7u8; 4 * 1024].into())
                        .await
                        .is_err()
                    {
                        return;
                    }
                    tokio::time::sleep(every).await;
                }
            });
            tokio::time::sleep_until(stopped + Duration::from_secs(15)).await;
            sender.abort();
            assert_eq!(
                slowly.made.load(Ordering::SeqCst),
                2,
                "the connections a client publishing 4 KiB every {every:?} had made fifteen seconds \
                 after its server stopped"
            );
        }
    }

    #[tokio::test]
    async fn a_client_still_asking_a_server_that_stopped_leaves_it_within_the_heartbeat() {
        // Review 231b, finding 5. A request, as the bus makes them, is counted
        // by the client library as a message and not in its bytes, and each one
        // taken puts off the library's own ping. A client that only asks, five
        // times a second, of a server that stopped -- the kernel having taken
        // part of its last write, so the library does not say what it held has
        // left it -- was counted as writing nothing and left to that ping,
        // which never came: not left within twenty seconds. The library holds
        // under 64 KiB here and takes what it is asked, so the heartbeat asks
        // it to move, and it does.
        let subject = topic("event.asked-of-a-server-that-stopped");
        let (client, slowly, stopped) =
            a_client_whose_server_stopped_with_the_kernel_full(&subject, 32 * 1024).await;
        let asker = tokio::spawn(async move {
            loop {
                let (client, subject) = (client.clone(), subject.clone());
                tokio::spawn(async move {
                    let _ = client.request(subject, "asked".into()).await;
                });
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        let left = slowly
            .another_after(1, Duration::from_secs(20))
            .await
            .map(|_| stopped.elapsed());
        asker.abort();
        assert!(
            left.is_some_and(|after| after < LEFT_WITHIN),
            "a client still asking left its stopped server after {left:?} (at most {LEFT_WITHIN:?})"
        );
    }

    /// The connections a client had made fifteen seconds after its server went
    /// silent, on a way that passes 512 KiB a second and goes on reading. The
    /// kernel is filled first, so what the client publishes after waits in the
    /// client library, in its turn. Two and a half seconds after it connected
    /// the client queues `queued` messages of 16 KiB and twenty of a byte: the
    /// heartbeat's asking, about half a second later, waits behind them for as
    /// long as the way takes to pass them. From its second connection on it
    /// publishes three quarters of a second of the way's passing at once and
    /// then as much as it passes, for two seconds and a third: a connection
    /// that answers, three quarters of a second late.
    async fn made_on_a_slow_way_gone_silent(queued: usize) -> u64 {
        const RATE: usize = 512 * 1024;
        const EACH: usize = 16 * 1024;
        let subject = topic("event.published-across-a-reconnect");
        let slowly = a_slow_way_to_the_broker(RATE).await;
        let client = NatsBackend::client(&slowly.url)
            .await
            .expect("could not reach the test broker the slow way");
        let connected = tokio::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(500)).await;
        slowly.stops_answering(true);
        let silenced = tokio::time::Instant::now();
        the_kernel_filled(&client, &subject, 128 * 1024).await;
        let publish = |bytes: usize| {
            let (client, subject) = (client.clone(), subject.clone());
            async move {
                client
                    .publish(subject, vec![7u8; bytes].into())
                    .await
                    .expect("the client is closed");
            }
        };
        tokio::time::sleep_until(connected + Duration::from_millis(2500)).await;
        for _ in 0..queued {
            publish(EACH).await;
        }
        // The last the library takes before the asking, and with it: sixteen
        // at a time, and no more once it holds 64 KiB.
        for _ in 0..20 {
            publish(1).await;
        }
        slowly
            .another_after(1, Duration::from_secs(12))
            .await
            .expect("the client never left its silent server");
        let again = tokio::time::Instant::now();
        for _ in 0..RATE * 3 / 4 / EACH {
            publish(EACH).await;
        }
        let every = Duration::from_secs_f64(EACH as f64 / RATE as f64);
        while again.elapsed() < Duration::from_millis(2300) {
            publish(EACH).await;
            tokio::time::sleep(every).await;
        }
        tokio::time::sleep_until(silenced + Duration::from_secs(15)).await;
        slowly.made.load(Ordering::SeqCst)
    }

    #[tokio::test]
    async fn a_connection_made_while_the_heartbeat_waited_is_not_given_up_for_the_one_before_it() {
        // Review 231c, finding 4. The asking waits two seconds behind what the
        // client had queued, and the next heartbeat's message is queued behind
        // the asking. The library takes both together and drops the message
        // with the connection it gives up; what the heartbeat then sees is the
        // next connection writing, and no message back: handed once more, it
        // comes back three quarters of a second later, the client still
        // publishing. That connection answers, and was given up for it: three
        // connections, where this counts two. A bound on real time, so it runs
        // alone (.config/nextest.toml).
        assert_eq!(
            made_on_a_slow_way_gone_silent(80).await,
            2,
            "the connections made fifteen seconds after the server went silent, the second answering"
        );
    }
}

/// Step 3d (section 6.7): a write the request says another writer group
/// owns is passed to that group's member before it is admitted here, the
/// caller's reply address kept: the owner answers the caller itself, this
/// member's handler never runs, and it waits on nothing.
#[tokio::test]
async fn a_write_another_group_owns_is_passed_to_it_and_answered_by_it() {
    let instance = format!("store-{}", mark("pass"));
    let write = topic("command.record");
    let ran = std::sync::Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    let mut members = Vec::new();
    for group in 0..2u32 {
        let member = bus(&instance).await;
        member.hand_writes_on(group, {
            let write = write.clone();
            move |topic| topic == write
        });
        // Every write is group 1's, as its request says.
        member.route_writes_by(|_, _| Some(1));
        let counted = std::sync::Arc::clone(&ran);
        member.serve(&write, move |envelope| {
            counted[group as usize].fetch_add(1, Ordering::SeqCst);
            Ok((
                "meridian.test.Answer".to_string(),
                [format!("group {group}: ").into_bytes(), envelope.payload].concat(),
            ))
        });
        members.push(member);
    }
    settle().await;
    let asking = asker().await;
    let (before, _, _) = meridian_bus::owners::handed_on();
    for n in 0..20u32 {
        let (_, payload) = asking
            .call(
                &write,
                "meridian.test.Question",
                n.to_string().into_bytes(),
                None,
                None,
            )
            .await
            .expect("answered");
        assert_eq!(payload, format!("group 1: {n}").into_bytes());
    }
    assert_eq!(
        ran[0].load(Ordering::SeqCst),
        0,
        "group 0's handler never ran"
    );
    assert_eq!(ran[1].load(Ordering::SeqCst), 20);
    let (after, _, _) = meridian_bus::owners::handed_on();
    assert!(after > before, "the writes group 0 received were passed on");
}

/// Step 3d (section 6.7): a passed write keeps its caller's own envelope --
/// the publisher its bus stamped and the person it acts for -- so the owner
/// admits, shares and authorises it as that caller's, never the passing
/// member's; and keeps what is left of its caller's wait, so one whose wait
/// is spent by the time it reaches the owner is dropped there, never run.
#[tokio::test]
async fn a_passed_write_keeps_its_callers_identity_and_wait() {
    let instance = format!("store-{}", mark("keep"));
    let write = topic("command.record");
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let passed = std::sync::Arc::new(AtomicU64::new(0));
    let slow = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut members = Vec::new();
    for group in 0..2u32 {
        let member = bus(&instance).await;
        member.hand_writes_on(group, {
            let write = write.clone();
            move |topic| topic == write
        });
        let (passed, slow) = (std::sync::Arc::clone(&passed), std::sync::Arc::clone(&slow));
        member.route_writes_by(move |_, _| {
            if group == 0 {
                passed.fetch_add(1, Ordering::SeqCst);
                // Slow to decide: what is left of the caller's wait is spent.
                if slow.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(400));
                }
            }
            Some(1)
        });
        let seeing = std::sync::Arc::clone(&seen);
        member.serve(&write, move |envelope| {
            let meta = envelope.meta.clone().unwrap_or_default();
            seeing.lock().unwrap().push((
                group,
                meta.publisher_instance_id,
                meta.acting_for_subject,
            ));
            Ok(("meridian.test.Answer".to_string(), Vec::new()))
        });
        members.push(member);
    }
    settle().await;
    let caller = user_of("MERIDIAN_TEST_BROKER_URL");
    let asking = asker().await;
    for n in 0..20u32 {
        asking
            .call_for(
                &write,
                "meridian.test.Question",
                n.to_string().into_bytes(),
                None,
                None,
                "https://directory.example.org|8812",
            )
            .await
            .expect("answered");
    }
    assert!(
        passed.load(Ordering::SeqCst) > 0,
        "some reached group 0 and were passed"
    );
    for (group, publisher, person) in seen.lock().unwrap().drain(..) {
        assert_eq!(group, 1);
        assert_eq!(publisher, caller, "the caller's own publisher");
        assert_eq!(person, "https://directory.example.org|8812", "and person");
    }

    // A wait spent on the way: dropped at the owner, never run.
    slow.store(true, Ordering::SeqCst);
    let before = passed.load(Ordering::SeqCst);
    let mut timed_out = 0;
    for n in 0..20u32 {
        if asking
            .call(
                &write,
                "meridian.test.Question",
                n.to_string().into_bytes(),
                None,
                // Less than the member takes to decide, and longer than an
                // answer's way back, or it is refused unread.
                Some(Duration::from_millis(300)),
            )
            .await
            .is_err()
        {
            timed_out += 1;
        }
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let reached_group_0 = passed.load(Ordering::SeqCst) - before;
    let ran = seen.lock().unwrap().len() as u64;
    assert!(reached_group_0 > 0);
    assert_eq!(
        timed_out, reached_group_0,
        "each one passed late timed out for its caller"
    );
    assert_eq!(ran, 20 - reached_group_0, "and was never run at the owner");
}

/// Step 3d, stage T: a component says it serves once `subscribed` returns,
/// and from then the broker holds every topic it served. A broker's
/// subscriptions are made on tasks of their own after `serve` returns: a
/// store that said it was ready on `serve` alone was ready before the broker
/// held its topics, its rollout stopped the member that did serve them, and
/// its callers were told nothing serves (PR CI 43636763392). No settling
/// sleep here: the first call after `subscribed` is answered, each round on
/// connections of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_made_once_subscribed_returns_is_never_told_nothing_serves() {
    for round in 0..25 {
        let asking = asker().await;
        let answering = bus("answering-at-once").await;
        let topics: Vec<String> = (0..40).map(|_| topic("query.at-once")).collect();
        for topic in &topics {
            answering.serve(topic, |_| Ok((String::new(), vec![])));
        }
        answering
            .subscribed()
            .await
            .expect("the broker holds what was served");
        // Every topic, the last served first (the review's finding 12: only
        // the last was asked).
        for topic in topics.iter().rev() {
            let answered = asking
                .call(topic, "meridian.test.Question", vec![], None, None)
                .await;
            assert!(
                answered.is_ok(),
                "round {round}: {topic}, asked once subscribed returned: {answered:?}"
            );
        }
    }
}

/// Stage T's review, finding 5: a subscription the broker refused is never
/// counted as made. Its refusal is said after the fact, and the round trip
/// that follows the subscriptions still comes back; a member said it
/// served a topic the broker did not hold for it. On the connection it was
/// refused on it is never made later, so there the member never says it
/// serves (on its next: the two tests of the test cluster below).
#[tokio::test]
async fn a_member_whose_subscription_the_broker_refused_never_says_it_is_subscribed() {
    let custody = as_custody().await;
    let granted = "platform.config.event.plugin-configuration-changed";
    let _allowed = custody.subscribe(granted);
    custody
        .subscribed()
        .await
        .expect("what it may subscribe to is held");
    // The contract gives custody no subscription to another role's events.
    let forbidden = "platform.street.event.custodial-position-changed";
    let _refused = custody.subscribe(forbidden);
    let said = custody.subscribed().await;
    let Err(BusError::HandlerFailed { detail, .. }) = &said else {
        panic!("a refused subscription counted as made: {said:?}");
    };
    assert!(
        detail.contains("refused 1 of its subscriptions"),
        "{detail}"
    );
    assert!(
        custody.subscribed().await.is_err(),
        "never made later on this connection: asked again, refused again"
    );
}

/// The cluster's first server, under one of its two test users
/// (crates/bus/tests/cluster): a member's URL names where it starts, and
/// the client library learns the other servers from that one.
fn cluster_as(user: &str) -> String {
    let (a, _) = cluster();
    a.replacen("://", &format!("://{user}:{user}-dev-only@"), 1)
}

#[path = "nats/answered.rs"]
mod answered;
#[path = "nats/late.rs"]
mod late;
#[path = "nats/login_refused.rs"]
mod login_refused;
#[path = "nats/named_owner.rs"]
mod named_owner;
#[path = "nats/refused_publish.rs"]
mod refused_publish;

/// The server of the test cluster whose grants are behind the others'.
const REFUSES: &str = "core-test-nats-a";

/// `member`'s connection given up and made again, at whichever server the
/// client library picks: returned once it is made, with that server's name.
async fn made_again(member: &NatsBackend) -> String {
    let (before, _) = member.connection();
    member.reconnect().await.expect("the client is still there");
    for _ in 0..100 {
        let (made, server) = member.connection();
        if made > before {
            return server;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no connection was made again within 10 s");
}

/// PR 247's upgrade (run 50433152347; the decisions log, 2026-12-18): new
/// members started against a broker's servers of the release before, whose
/// grants refused every one of their request subscriptions; the servers
/// were replaced seconds later and no member was ever ready. A refusal is
/// a server's answer under the grants it holds, and the client sends every
/// subscription again on each connection it makes: so a member refused at
/// one server and moved to one that grants is subscribed, with no restart,
/// and every topic it serves answers a call. Here the first server of the
/// test cluster refuses `moved` what the other two grant it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_one_server_refused_is_subscribed_once_at_a_server_that_grants() {
    let (_, b) = cluster();
    let backend = Arc::new(
        NatsBackend::connect(&cluster_as("moved"))
            .await
            .expect("could not reach the test cluster as `moved`"),
    );
    assert_eq!(
        backend.connection().1,
        REFUSES,
        "it starts where it is refused"
    );
    let member = Bus::single(
        "moved",
        Arc::clone(&backend) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    );
    let topics: Vec<String> = (0..3)
        .map(|n| format!("platform.moved.query.held-{n}-{}", mark("moved")))
        .collect();
    for topic in &topics {
        member.serve(topic, |_| Ok(("meridian.test.Answer".to_string(), vec![])));
    }
    let said = member.subscribed().await;
    let Err(BusError::HandlerFailed { detail, .. }) = &said else {
        panic!("subscribed at a server that refused every subscription: {said:?}");
    };
    assert!(detail.contains("3 of its subscriptions"), "{detail}");

    // Moved: the library picks among the three, so asked until it is at one
    // of the two that grant. Back at the first, it is refused there again.
    let mut moves = 0;
    while made_again(&backend).await == REFUSES {
        moves += 1;
        assert!(
            moves < 30,
            "never moved off {REFUSES} in {moves} connections"
        );
        assert!(member.subscribed().await.is_err(), "refused there again");
    }
    // The same member, asked again as it asks every second: no restart.
    let mut asked = 0;
    while let Err(failed) = member.subscribed().await {
        asked += 1;
        assert!(
            asked < 20,
            "at {}, which grants every subscription, and still not subscribed: {failed}",
            backend.connection().1
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    // The member's connection names a credential, so it answers a request
    // only on its asker's own inbox, naming that credential (M5 3.4, steps 2
    // and 3): its caller asks under one too, the cluster's `anyone`.
    let anyone = b.replacen("://", "://anyone:anyone-dev-only@", 1);
    let caller = bus_at("anyone", &anyone).await;
    for topic in &topics {
        let answered = caller
            .call(topic, "meridian.test.Question", vec![], None, None)
            .await;
        assert!(answered.is_ok(), "{topic}, once subscribed: {answered:?}");
    }
}

/// The converse: a refusal counts on the connection it was said on, and a
/// member whose next connection is refused the same is still not
/// subscribed. `refused` is refused its subjects at all three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_refused_again_on_its_next_connection_is_still_not_subscribed() {
    let backend = Arc::new(
        NatsBackend::connect(&cluster_as("refused"))
            .await
            .expect("could not reach the test cluster as `refused`"),
    );
    let member = Bus::single(
        "refused",
        Arc::clone(&backend) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    );
    for n in 0..2 {
        let topic = format!("platform.refused.query.held-{n}-{}", mark("refused"));
        member.serve(&topic, |_| Ok((String::new(), vec![])));
    }
    // Asked until the answer is of a connection that stayed while it was
    // asked: what it says, and how many connections had been made by then.
    async fn said(member: &Bus, backend: &NatsBackend) -> (String, u64) {
        for _ in 0..20 {
            let (before, _) = backend.connection();
            let said = member.subscribed().await;
            let detail = match said {
                Err(BusError::HandlerFailed { detail, .. }) => detail,
                // Not known yet: the connection made again while it was asked.
                Err(BusError::Unsettled { .. }) => String::new(),
                _ => panic!("subscribed with its subscriptions refused: {said:?}"),
            };
            if detail.contains("of its subscriptions") && backend.connection().0 == before {
                return (detail, before);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("never said its subscriptions were refused");
    }
    let (first, made) = said(&member, &backend).await;
    assert!(first.contains("2 of its subscriptions"), "{first}");
    for _ in 0..3 {
        made_again(&backend).await;
        let (again, now) = said(&member, &backend).await;
        assert!(now > made, "asked on a connection made since");
        // Two, not four: counted on this connection, from none.
        assert!(again.contains("2 of its subscriptions"), "{again}");
    }
}

/// The re-review of C1 part 3's fixes, N9: a member the broker refused one
/// subscription is told so of that one, and not of another it holds; the
/// member as a whole is still not subscribed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_subscription_is_judged_apart_from_the_members_others() {
    let backend = Arc::new(
        NatsBackend::connect(&cluster_as("refused"))
            .await
            .expect("could not reach the test cluster as `refused`"),
    );
    let member = Bus::single(
        "refused",
        Arc::clone(&backend) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    );
    let refused = format!("platform.refused.event.judged-{}", mark("refused"));
    let held = format!("platform.config.event.judged-{}", mark("held"));
    let _refused = member.subscribe_every(&refused);
    let _held = member.subscribe_every(&held);
    // Asked until the answers are of a connection that stayed while they
    // were asked.
    for _ in 0..20 {
        let (before, _) = backend.connection();
        let whole = member.subscribed().await;
        let one = member.subscribed_to(&refused).await;
        let other = member.subscribed_to(&held).await;
        if backend.connection().0 != before {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        assert!(whole.is_err(), "subscribed with a subscription refused");
        let Err(BusError::HandlerFailed { detail, .. }) = one else {
            panic!("the refused subscription was judged held: {one:?}");
        };
        assert!(detail.contains(&refused), "{detail}");
        assert!(
            other.is_ok(),
            "a subscription the broker holds was judged by another's refusal: {other:?}"
        );
        return;
    }
    panic!("never asked on a connection that stayed");
}

/// Two servers of the test broker's three-server cluster.
fn cluster() -> (String, String) {
    let urls = std::env::var("MERIDIAN_TEST_BROKER_CLUSTER_URLS").expect(
        "MERIDIAN_TEST_BROKER_CLUSTER_URLS is not set: two servers of a three-server \
         cluster, comma-separated; run these with `make test-broker`.",
    );
    let (a, b) = urls
        .split_once(',')
        .expect("two servers of the cluster, comma-separated");
    (a.trim().to_string(), b.trim().to_string())
}

async fn bus_at(instance: &str, url: &str) -> Bus {
    Bus::single(
        instance,
        Arc::new(
            NatsBackend::connect(url)
                .await
                .expect("could not reach a server of the test cluster"),
        ),
        Arc::new(meridian_clock::SystemClock),
    )
}

/// Stage T's review, finding 5: the broker is three servers in `ha`, and a
/// member's subscriptions reach the servers it is not connected to after
/// the one it is. `subscribed` returns once every server holds them: a
/// call through another server, made at once, is never told nothing
/// serves. The member connects to one server and its caller to another,
/// each round on connections of its own, with no settling sleep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_through_another_server_once_subscribed_returns_is_never_told_nothing_serves() {
    let (a, b) = cluster();
    for round in 0..40 {
        let asking = bus_at("asking-across", &b).await;
        let answering = bus_at("answering-across", &a).await;
        let topics: Vec<String> = (0..40).map(|_| topic("query.across")).collect();
        for topic in &topics {
            answering.serve(topic, |_| Ok((String::new(), vec![])));
        }
        answering
            .subscribed()
            .await
            .expect("every server holds what was served");
        for topic in topics.iter().rev() {
            let answered = asking
                .call(topic, "meridian.test.Question", vec![], None, None)
                .await;
            assert!(
                answered.is_ok(),
                "round {round}: {topic}, asked through another server: {answered:?}"
            );
        }
    }
}

/// Stage T's review, finding 5: `subscribed` asks through each other
/// server, and is refused while one does not hold the subscriptions. A
/// server whose route to the member's is cut holds none of them: here the
/// member is at a server of its own, outside the cluster, and the probe is
/// shown to go through the cluster's servers by a member inside it being
/// answered and one outside it never claiming the cluster.
#[tokio::test]
async fn subscribed_goes_through_every_server_the_broker_advertises() {
    let (a, _) = cluster();
    let inside = NatsBackend::connect(&a).await.unwrap();
    let before = meridian_bus::servers_asked();
    let _held = inside.subscribe(&topic("event.across"));
    inside.subscribed().await.expect("held by every server");
    let asked = meridian_bus::servers_asked() - before;
    assert!(
        asked >= 2,
        "the two other servers of the three were each asked: {asked}"
    );
}

/// Stage T's review, finding 3 (ruled 2026-11-15): a store's writer told
/// to stop where no lease fences its group writes nothing more and keeps
/// the store's write topics served. Every write it receives is handed to
/// its group, where its replacement -- a member of the same group, started
/// beside it -- answers; it no longer offers its group's internal topic,
/// so a write another group hands to theirs reaches the replacement alone;
/// and the reads it leaves are the replacement's too. Before, both
/// members' handlers ran, each write by whichever member received it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_told_to_stop_hands_every_write_on_and_its_handler_never_runs() {
    let instance = format!("store-{}", mark("stop"));
    let write = topic("command.record");
    let read = topic("query.read");
    // The first group's member, the second's old writer, and its replacement.
    let ran = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)]);
    let read_by = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)]);
    let mut members = Vec::new();
    for (member, group) in [(0usize, 0u32), (1, 1), (2, 1)] {
        let bus = bus(&instance).await;
        bus.hand_writes_on(group, {
            let write = write.clone();
            move |topic| topic == write
        });
        // Every write is the second group's, as its request says.
        bus.route_writes_by(|_, _| Some(1));
        let counted = Arc::clone(&ran);
        bus.serve(&write, move |envelope| {
            counted[member].fetch_add(1, Ordering::SeqCst);
            Ok((
                "meridian.test.Answer".to_string(),
                [format!("member {member}: ").into_bytes(), envelope.payload].concat(),
            ))
        });
        let counted = Arc::clone(&read_by);
        bus.serve(&read, move |_| {
            counted[member].fetch_add(1, Ordering::SeqCst);
            Ok(("meridian.test.Answer".to_string(), vec![]))
        });
        bus.subscribed().await.expect("subscribed");
        members.push(bus);
    }
    let asking = asker().await;
    let ask = |topic: String, n: u32| {
        let asking = &asking;
        async move {
            asking
                .call(
                    &topic,
                    "meridian.test.Question",
                    n.to_string().into_bytes(),
                    None,
                    None,
                )
                .await
        }
    };
    for n in 0..30u32 {
        ask(write.clone(), n).await.expect("answered");
    }
    assert_eq!(ran[0].load(Ordering::SeqCst), 0, "never the first group's");
    assert!(
        ran[1].load(Ordering::SeqCst) > 0 && ran[2].load(Ordering::SeqCst) > 0,
        "both members of the second group wrote, side by side"
    );
    // The old writer is told to stop.
    let was = ran[1].load(Ordering::SeqCst);
    assert!(members[1].stop_writing_here({
        let read = read.clone();
        move |topic| topic == read
    }));
    let reads_before = read_by[1].load(Ordering::SeqCst);
    for n in 0..60u32 {
        let (_, payload) = ask(write.clone(), n)
            .await
            .expect("answered, by its replacement");
        assert_eq!(payload, format!("member 2: {n}").into_bytes());
    }
    assert_eq!(
        ran[1].load(Ordering::SeqCst),
        was,
        "told to stop, its handler never ran again"
    );
    // Its reads are left to the members that serve them, once the broker
    // has taken its leave of them.
    settle().await;
    let left = read_by[1].load(Ordering::SeqCst);
    for n in 0..30u32 {
        ask(read.clone(), n).await.expect("read");
    }
    assert_eq!(
        read_by[1].load(Ordering::SeqCst),
        left,
        "no read answered by it"
    );
    assert!(left - reads_before <= 1, "at most what had already arrived");
    assert!(members[1].writes_nothing_here());
    // A member with no hand-off configured hands nothing on.
    assert!(!asking.stop_writing_here(|_| true));
}

/// Item 110 (ruled 2026-11-18): a later group's writer fenced while it
/// serves on, told to stop -- the count lowered to one group, whose writer
/// took every partition over and does not serve yet -- answers each
/// request "ask again", UNAVAILABLE with a retry-after: no handler run, and
/// nothing passed on by the owners it last read, to a group whose members
/// are gone. Its caller asks again, and once the one group's writer serves
/// it is answered there. Before, the fenced writer ended at its fence and
/// nothing served the topic; and a write it passed on was never answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_fenced_while_it_serves_on_refuses_every_request_to_be_asked_again() {
    let instance = format!("store-{}", mark("fenced"));
    let write = topic("command.record");
    let read = topic("query.read");
    // The second group's old writer: every write is the first group's, by
    // the owners it last read.
    let ran = Arc::new(AtomicU64::new(0));
    let old = bus(&instance).await;
    old.hand_writes_on(1, {
        let write = write.clone();
        move |topic| topic == write
    });
    old.route_writes_by(|_, _| Some(0));
    for served in [&write, &read] {
        let counted = Arc::clone(&ran);
        old.serve(served, move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(("meridian.test.Answer".to_string(), b"old".to_vec()))
        });
    }
    old.subscribed().await.expect("subscribed");
    let asking = asker().await;
    let ask = |topic: String| {
        let asking = &asking;
        async move {
            asking
                .call(
                    &topic,
                    "meridian.test.Question",
                    Vec::new(),
                    None,
                    Some(Duration::from_millis(500)),
                )
                .await
        }
    };
    // Fenced while it serves on: it refuses from here.
    old.refuse_from_here();
    for served in [&write, &read] {
        for _ in 0..10 {
            let detail = match ask(served.clone()).await {
                Err(BusError::HandlerFailed { detail, .. }) => detail,
                other => panic!("the fenced writer serving on, {served} was answered {other:?}"),
            };
            assert_eq!(
                meridian_bus::read_refusal_status(&detail).map(|(status, _, _)| status),
                Some(meridian_bus::RefusalStatus::Unavailable),
                "{detail}"
            );
            assert_eq!(meridian_bus::refusal_retry_after(&detail), Some(1));
        }
    }
    assert_eq!(ran.load(Ordering::SeqCst), 0, "a handler of it ran");
    // The one group's writer serves: every request is answered there, or
    // refused to be asked again by the old one, and never by nobody.
    let new = bus(&instance).await;
    new.serve(&write, |_| {
        Ok(("meridian.test.Answer".to_string(), b"new".to_vec()))
    });
    new.subscribed().await.expect("subscribed");
    settle().await;
    let mut answered = 0;
    for _ in 0..40 {
        match ask(write.clone()).await {
            Ok((_, payload)) => {
                assert_eq!(payload, b"new".to_vec());
                answered += 1;
            }
            Err(BusError::HandlerFailed { detail, .. }) => {
                assert_eq!(
                    meridian_bus::refusal_retry_after(&detail),
                    Some(1),
                    "{detail}"
                );
            }
            Err(other) => panic!("neither answered nor to be asked again: {other:?}"),
        }
    }
    assert!(answered > 0, "the writer that serves answered none");
    assert_eq!(ran.load(Ordering::SeqCst), 0, "a handler of it ran");
}

/// Item 120 (ruled 2026-11-18): a later group's writer with no lease, told
/// to stop -- every write handed on, the internal topic withdrawn -- and
/// fenced while it serves on refuses to be asked again, UNAVAILABLE with
/// retry-after 1, at once, as any fenced writer does. Before, it went on
/// handing each write on by the owners it last read: one handed to a group
/// with no members (the count lowered) was refused only at its caller's
/// deadline, with no retry-after (review-c5n2 L3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_handing_every_write_on_fenced_while_it_serves_on_refuses_at_once() {
    let instance = format!("store-{}", mark("handing-fenced"));
    let write = topic("command.record");
    // The second group's old writer: the write is the second group's, by
    // the owners it last read (stale once the count is lowered).
    let old = bus(&instance).await;
    old.hand_writes_on(1, {
        let write = write.clone();
        move |topic| topic == write
    });
    old.route_writes_by(|_, _| Some(1));
    old.serve(&write, |_| {
        Ok(("meridian.test.Answer".to_string(), b"old".to_vec()))
    });
    // The one group's writer: offers the internal topic to group 0, and does
    // not serve the public topic yet.
    let new = bus(&instance).await;
    new.hand_writes_on(0, {
        let write = write.clone();
        move |topic| topic == write
    });
    old.subscribed().await.expect("subscribed");
    new.subscribed().await.expect("subscribed");
    // Told to stop with no lease, then fenced while it serves on.
    assert!(old.stop_writing_here(|_| false));
    old.refuse_from_here();
    settle().await;
    let asking = asker().await;
    for _ in 0..5 {
        let began = std::time::Instant::now();
        let answered = asking
            .call(
                &write,
                "meridian.test.Question",
                Vec::new(),
                None,
                Some(Duration::from_millis(2_000)),
            )
            .await;
        let took = began.elapsed();
        let detail = match answered {
            Err(BusError::HandlerFailed { detail, .. }) => detail,
            other => panic!("the fenced writer handing on answered {other:?}"),
        };
        assert_eq!(
            meridian_bus::read_refusal_status(&detail).map(|(status, _, _)| status),
            Some(meridian_bus::RefusalStatus::Unavailable),
            "{detail}"
        );
        assert_eq!(
            meridian_bus::refusal_retry_after(&detail),
            Some(1),
            "{detail}"
        );
        assert!(
            took < Duration::from_millis(1_000),
            "refused after {took:?}, at the caller's deadline: {detail}"
        );
    }
}

/// A write whose owner was being decided when its writer was fenced while
/// it served on is refused to be asked again -- UNAVAILABLE, retry-after 1
/// -- and never passed on by the owners it last read (ruled 2026-11-18,
/// item 120; review-c5n5 F2): the fence lands between the owner's decision
/// and the publish, which looks again. Before, a decision begun before the
/// fence was passed on all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_whose_owner_was_being_decided_at_the_fence_is_refused_not_passed_on() {
    let instance = format!("store-{}", mark("deciding-fenced"));
    let write = topic("command.record");
    // The second group's old writer, whose owners say the write is the
    // first group's: its decision held until the test lets it go.
    let (entered, mut deciding) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    let old = bus(&instance).await;
    old.hand_writes_on(1, {
        let write = write.clone();
        move |topic| topic == write
    });
    old.route_writes_by(move |_, _| {
        let _ = entered.send(());
        let _ = released
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10));
        Some(0)
    });
    old.serve(&write, |_| {
        Ok(("meridian.test.Answer".to_string(), b"old".to_vec()))
    });
    // The first group's writer: offers the internal topic to group 0.
    let new = bus(&instance).await;
    new.hand_writes_on(0, {
        let write = write.clone();
        move |topic| topic == write
    });
    old.subscribed().await.expect("subscribed");
    new.subscribed().await.expect("subscribed");
    settle().await;
    let asking = asker().await;
    let asked = {
        let write = write.clone();
        tokio::spawn(async move {
            asking
                .call(
                    &write,
                    "meridian.test.Question",
                    Vec::new(),
                    None,
                    Some(Duration::from_millis(3_000)),
                )
                .await
        })
    };
    // Its owner being decided, the writer is fenced while it serves on.
    tokio::time::timeout(Duration::from_secs(5), deciding.recv())
        .await
        .expect("the write's owner was never decided")
        .unwrap();
    old.refuse_from_here();
    release.send(()).unwrap();
    let detail = match asked.await.unwrap() {
        Err(BusError::HandlerFailed { detail, .. }) => detail,
        other => panic!("fenced while its owner was decided, the write was answered {other:?}"),
    };
    assert_eq!(
        meridian_bus::read_refusal_status(&detail).map(|(status, _, _)| status),
        Some(meridian_bus::RefusalStatus::Unavailable),
        "{detail}"
    );
    assert_eq!(
        meridian_bus::refusal_retry_after(&detail),
        Some(1),
        "{detail}"
    );
}

/// How many subscriptions to `subject` the test broker holds, over every
/// connection.
async fn held_at_the_broker(subject: &str) -> usize {
    monitored("/connz?subs=1&limit=1024")
        .await
        .matches(&format!("\"{subject}\""))
        .count()
}

#[tokio::test]
async fn a_subscription_dropped_on_a_subject_that_hears_nothing_leaves_the_broker() {
    // Found on dev, 2026-12-11: a sidecar whose plugin opened its delivery
    // stream again every few minutes kept every subscription of each stream
    // it had closed, on the subjects nothing was published to, until its
    // container was killed for memory. Dropping a subscription unsubscribes,
    // whether or not its subject ever hears again.
    const MADE: usize = 50;
    let bus = backend().await;
    let subject = topic("event.heard-by-nobody");
    let subscriptions: Vec<Subscription> = (0..MADE).map(|_| bus.subscribe(&subject)).collect();
    let mut held = 0;
    for _ in 0..50 {
        held = held_at_the_broker(&subject).await;
        if held == MADE {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(held, MADE, "the broker never held the subscriptions made");

    drop(subscriptions);
    for _ in 0..20 {
        held = held_at_the_broker(&subject).await;
        if held == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        held, 0,
        "{held} of {MADE} dropped subscriptions are still at the broker after 2 s"
    );
}
