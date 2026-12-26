//! The book asking another of its writers for an account's open, on a broker
//! running the generated permissions (M5 3.6, row 2).

use super::*;
use meridian_bus::sender::{verified, Verified};

const MOVE: &str = "platform.book.command.move-account";

/// A bus on the runtime's credential, sending as the book.
async fn book(instance: &str) -> Bus {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_RUNTIME").expect("run `make test-broker`");
    let backend = NatsBackend::connect(&url).await.unwrap();
    let bus = Bus::single(
        instance,
        Arc::new(backend),
        Arc::new(meridian_clock::SystemClock),
    );
    bus.send_as("bor").unwrap();
    bus
}

/// The grant admits the book's own request, which reaches the group named
/// with `bor` its verified sender, the person as data and the token it was
/// routed by; and refuses a plugin's credential, as itself or as the book.
#[tokio::test(flavor = "multi_thread")]
async fn the_book_asks_a_named_writer_to_open_an_account_and_a_plugin_may_not() {
    let (runtime, custody) = (
        raw("MERIDIAN_TEST_BROKER_URL_RUNTIME").await,
        raw("MERIDIAN_TEST_BROKER_URL_CUSTODY").await,
    );
    let (as_book, as_itself) = (
        format!("{MOVE}.bor.g7"),
        format!("{MOVE}.{}.g7", user_of("MERIDIAN_TEST_BROKER_URL_CUSTODY")),
    );
    assert_eq!(
        carried(&[
            (&runtime, &as_book),
            (&custody, &as_book),
            (&custody, &as_itself)
        ])
        .await,
        [true, false, false],
        "the book, a plugin as the book, a plugin as itself"
    );

    let (asking, answering) = (book("bor-g6").await, book("bor-g7").await);
    let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&heard);
    answering.serve_for(MOVE, "g7", move |envelope| {
        let meta = envelope.meta.unwrap();
        seen.lock()
            .unwrap()
            .push((verified(), meta.acting_for_subject, meta.routed_tokens));
        Ok(("meridian.v1.MoveAccountReply".into(), vec![]))
    });
    settle().await;
    let named = meridian_pb::v1::OwnershipFacts {
        item: "P1".into(),
        owner_segment: "g7".into(),
        owner_generation: 1,
        owner_epoch: 5,
        ..Default::default()
    };
    let by = meridian_bus::Stamp {
        acting_for_subject: "person-1".into(),
        ..Default::default()
    };
    let kind = "meridian.v1.MoveAccountRequest";
    let answered = asking
        .call_named(MOVE, &named, kind, vec![], None, &by)
        .await;
    assert_eq!(
        answered.expect("answered").0,
        "meridian.v1.MoveAccountReply"
    );
    let heard = heard.lock().unwrap();
    let [(Verified::Sender(sender), person, routed)] = &heard[..] else {
        panic!("one request, its sender verified: {heard:?}");
    };
    assert_eq!((sender.name.as_str(), person.as_str()), ("bor", "person-1"));
    let routed: Vec<_> = routed
        .iter()
        .map(|to| (to.item.as_str(), to.epoch))
        .collect();
    assert_eq!(routed, [("P1", 5)]);
}
