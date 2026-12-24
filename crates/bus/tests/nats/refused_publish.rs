//! A publish a server of the broker refuses is counted on the connection
//! it was said on (the review of PR 254's merge, F3; DL 2026-12-23, "A
//! leased component's roll across a grammar change", point 4): the first
//! server of the test cluster refuses `asks` the publishes the other two
//! take (crates/bus/tests/cluster).

use super::*;

/// An ask on a subject the user may not publish at its server is counted
/// refused on that connection, each time it is asked, and the caller still
/// hears a timeout; moved to a server that takes the publish, nothing is
/// counted on the new connection, and the same ask is answered "nobody
/// serves it". Before the count a refused ask was a slow writer's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ask_the_server_refuses_is_counted_on_that_connection_and_not_after_a_reconnect() {
    let backend = Arc::new(
        NatsBackend::connect(&cluster_as("asks"))
            .await
            .expect("could not reach the test cluster as `asks`"),
    );
    assert_eq!(
        backend.connection().1,
        REFUSES,
        "it starts where it is refused"
    );
    let member = Bus::single(
        "asks",
        Arc::clone(&backend) as Arc<dyn Backend>,
        Arc::new(meridian_clock::SystemClock),
    );
    let topic = format!("platform.asks.query.unheard-{}", mark("asks"));
    let ask = || {
        member.call(
            &topic,
            "meridian.test.Question",
            Vec::new(),
            None,
            Some(Duration::from_millis(500)),
        )
    };
    assert_eq!(member.refused(&topic).publishes, 0, "nothing asked yet");
    let on = member.refused(&topic).connection;
    for asked in 1..=2 {
        assert!(ask().await.is_err(), "refused: nobody heard it");
        let now = member.refused(&topic);
        assert_eq!(
            (now.connection, now.publishes, now.subscriptions),
            (on, asked, 0),
            "each refused ask is counted on the connection it was made on"
        );
    }
    assert_eq!(
        member.refused("platform.asks.query.another").publishes,
        0,
        "another topic's publishes are not this one's"
    );
    // Moved: the library picks among the three, so asked until it is at one
    // of the two that take the publish.
    let mut moves = 0;
    while made_again(&backend).await == REFUSES {
        moves += 1;
        assert!(
            moves < 30,
            "never moved off {REFUSES} in {moves} connections"
        );
    }
    let now = member.refused(&topic);
    assert!(now.connection > on, "a connection made again");
    assert_eq!(
        now.publishes, 0,
        "the count begins again with the connection"
    );
    let said = ask().await;
    assert!(
        matches!(
            said,
            Err(BusError::NoHandler(_)) | Err(BusError::Timeout { .. })
        ),
        "taken by this server, and served by nobody: {said:?}"
    );
    assert_eq!(
        member.refused(&topic).publishes,
        0,
        "at {}, which takes the publish, nothing is counted",
        backend.connection().1
    );
}
