//! What the book answers a command routed to its writer group (M5 5.3), over
//! two writer groups and a database each, the record wired.

use super::*;
use meridian_bor::store::StoreError;
use meridian_bus::routing::asked::{self, Asked, OwnershipFacts};
use meridian_bus::routing::Token;

/// `account` acted on by `book` as a command addressed `owner`, its account
/// routed by `routed`: what the bus would carry back where it was refused.
fn asked_of(
    book: &meridian_bor::spread::Spread,
    owner: &str,
    account: &str,
    routed: Token,
) -> Result<(), String> {
    asked::within(Asked::new(owner, &[routed.routed(account)]), || {
        seats::act_once(book, account)
            .map(drop)
            .map_err(|failed: StoreError| failed.on_the_bus())
    })
}

fn facts_of(refused: &str) -> OwnershipFacts {
    assert!(
        meridian_bus::routing::is_ownership_refusal(refused),
        "{refused}"
    );
    assert!(refused.contains("not the owner"), "{refused}");
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts,
        other => panic!("no ownership facts: {other:?} in {refused}"),
    }
}

/// Its writer serves a command routed at its own token and below it; the
/// other group's member answers "not the owner", naming the owner and the
/// token the record holds; and one routed above the writer's own token,
/// which the record does not name, is not served by it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_command_is_served_by_its_owner_alone() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-OWNER", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let row = moved_in::row_of(&h, &partition);
        let own = Token::new(row.token.generation, row.token.epoch);
        asked_of(&h.zero.1, "g0", &account, own).expect("served at its own token");
        asked_of(
            &h.zero.1,
            "g0",
            &account,
            Token::new(own.generation, own.epoch - 1),
        )
        .expect("served by a map behind the owner's token");

        let missed = facts_of(&asked_of(&h.one.1, "g1", &account, own).unwrap_err());
        assert_eq!(missed.owner_segment, "g0");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (own.generation, own.epoch)
        );
        assert_eq!((missed.held_generation, missed.held_epoch), (0, 0));

        let above = Token::new(own.generation, own.epoch + 100);
        let behind = facts_of(&asked_of(&h.zero.1, "g0", &account, above).unwrap_err());
        assert_eq!(behind.held_epoch, own.epoch);
    });
    blocking(move || drop(h));
}

/// A partition moved to the other group: the writer it left answers "not
/// the owner", naming the target and the switch's token.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_routed_to_the_group_its_partition_left_names_the_target() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-2B-MOVED", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = moved_in::row_of(&h, &partition).token;
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
        assert!(
            matches!(ended, meridian_bor::partition_moves::Ended::Moved(..)),
            "{ended:?}"
        );
        let after = moved_in::row_of(&h, &partition).token;
        assert!(after > before, "{after:?} {before:?}");
        let routed = Token::new(before.generation, before.epoch);
        let missed = facts_of(&asked_of(&h.zero.1, "g0", &account, routed).unwrap_err());
        assert_eq!(missed.owner_segment, "g1");
        assert_eq!(
            (missed.owner_generation, missed.owner_epoch),
            (after.generation, after.epoch)
        );
    });
    blocking(move || drop(h));
}
