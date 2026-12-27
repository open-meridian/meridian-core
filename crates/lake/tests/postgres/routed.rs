//! What the lake answers a write routed to its writer group (M5 5.3), over
//! two writer groups, the record wired.

#[path = "routed/on_any.rs"]
pub(super) mod on_any;

use super::moved_in::{mover, seated, taken_over, two_groups, written_by};
use super::moves::{now, opener, record_of};
use super::*;
use meridian_bus::routing::asked::{self, Asked, OwnershipFacts};
use meridian_bus::routing::Token;
use meridian_changes::moves::points;
use meridian_changes::seat::Seat;
use meridian_lake::partition_moves::{Asked as Move, Ended, Mover, Settings};
use meridian_lake::store::StoreError;

/// A row of `dataset` keyed `key` written by `store` as a write addressed
/// `owner`, its dataset routed by `routed`: what the bus would carry back
/// where it was refused. One held is looked at once more, as its service
/// does between its tries.
fn written_as(
    store: &dyn Store,
    owner: &str,
    dataset: &str,
    key: &str,
    routed: Token,
) -> Result<(), String> {
    asked::within(Asked::new(owner, &[routed.routed(dataset)]), || {
        store
            .answers_as_routed(dataset, None)
            .and_then(|()| store.record(dataset, vec![trade(dataset, key, "BTC-USD", 10)], 5_000))
            .map(drop)
            .map_err(|failed| {
                let mine = owner.trim_start_matches('g').parse().ok();
                let looked = match failed {
                    StoreError::Held(_) => store.answers_as_routed(dataset, mine),
                    _ => Ok(()),
                };
                let failed = looked.err().unwrap_or(failed);
                if matches!(failed, StoreError::Fenced(_)) {
                    store.says_owner(&[dataset.to_string()]);
                }
                failed.on_the_bus()
            })
    })
}

fn facts_of(refused: &str) -> OwnershipFacts {
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts,
        other => panic!("no ownership facts: {other:?} in {refused}"),
    }
}

fn missed(refused: &str) -> OwnershipFacts {
    assert!(
        meridian_bus::routing::is_ownership_refusal(refused),
        "{refused}"
    );
    facts_of(refused)
}

/// `refused` is a hold that ended first (M5 5.5): UNAVAILABLE, to be asked
/// again in a second, never "not the owner" and never OVERLOADED.
fn hold_ended(refused: &str) {
    assert!(
        !meridian_bus::routing::is_ownership_refusal(refused),
        "{refused}"
    );
    let status = meridian_bus::read_refusal_status(refused).map(|(status, _, _)| status);
    assert_eq!(
        status,
        Some(meridian_bus::RefusalStatus::Unavailable),
        "{refused}"
    );
    assert_eq!(
        meridian_bus::refusal_retry_after(refused),
        Some(1),
        "{refused}"
    );
}

/// `dataset`'s token in the record.
fn token_in(record: &Scratch, dataset: &str) -> Token {
    let held = now(record, dataset).token;
    Token::new(held.generation, held.epoch)
}

fn owner_of(facts: &OwnershipFacts) -> (&str, Token) {
    (
        facts.owner_segment.as_str(),
        Token::new(facts.owner_generation, facts.owner_epoch),
    )
}

/// T18, two groups: a dataset's writer serves a write routed at its own
/// token and below it; the other group's member answers "not the owner",
/// naming the owner and its token; and one routed above the token the
/// record holds is not its writer's to serve.
#[test]
fn a_routed_write_is_served_by_its_owner_alone() {
    let (_url, zero, one) = two_groups("lake-routed");
    let dataset = written_by(&zero, 0, "routed");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let own = token_in(&record, &dataset);
    written_as(zero.as_ref(), "g0", &dataset, "r1", own).expect("served at its own token");
    let below = Token::new(own.generation, own.epoch - 1);
    written_as(zero.as_ref(), "g0", &dataset, "r2", below).expect("served by a map behind it");

    let refused = missed(&written_as(one.as_ref(), "g1", &dataset, "r3", own).unwrap_err());
    assert_eq!(owner_of(&refused), ("g0", own));
    assert_eq!((refused.held_generation, refused.held_epoch), (0, 0));

    let above = Token::new(own.generation, own.epoch + 100);
    missed(&written_as(zero.as_ref(), "g0", &dataset, "r4", above).unwrap_err());
    // An owner value it does not serve.
    missed(&written_as(zero.as_ref(), "g1", &dataset, "r5", own).unwrap_err());
}

/// T18, one group: nothing is answered "not the owner", before the writer
/// has adopted its epoch as after.
#[test]
fn with_one_writer_group_no_routed_write_is_not_the_owner() {
    let (_url, writer) = isolated("lake-routed-one");
    let dataset = unique("coinbase-1:daily");
    for key in ["a", "b"] {
        written_as(&writer, "g0", &dataset, key, Token::default()).expect("served");
    }
}

/// M5 5.3, a move's rows: let go before the switch, the write is held; from
/// the switch the source answers "not the owner" naming the target and its
/// token, whatever its view says, and the target serves it.
#[test]
fn a_routed_write_is_held_until_its_moves_switch_and_then_the_targets() {
    let (_url, zero, one) = two_groups("lake-routed-move");
    let dataset = written_by(&zero, 0, "routedmove");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_move_record", &dataset, 2, (0, 0));
    let mine = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let before = token_in(&record, &dataset);
    let said: Arc<std::sync::Mutex<Vec<String>>> = Default::default();
    points::arm("lake.switch.let-go", &dataset, {
        let (zero, said, held) = (Arc::clone(&zero), Arc::clone(&said), dataset.clone());
        Arc::new(move |_| {
            // On a thread of its own, as a request is.
            let (zero, held) = (Arc::clone(&zero), held.clone());
            let refused = std::thread::spawn(move || {
                written_as(zero.as_ref(), "g0", &held, "m1", before).unwrap_err()
            });
            said.lock().unwrap().push(refused.join().unwrap());
            Ok(())
        })
    });
    let ended = mover(&zero, &record, mine)
        .run(&dataset, 1, &Move::default())
        .expect("the move ran");
    points::disarm("lake.switch.let-go", &dataset);
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let said = said.lock().unwrap();
    assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
    for held in said.iter() {
        hold_ended(held);
    }
    assert!(!meridian_changes::fenced_seen(), "its seat is its own");
    let after = token_in(&record, &dataset);
    assert!(after > before, "{after:?} {before:?}");
    let refused = missed(&written_as(zero.as_ref(), "g0", &dataset, "m2", before).unwrap_err());
    assert_eq!(owner_of(&refused), ("g1", after));
    // Its view of the range's owner is still the source's.
    written_as(one.as_ref(), "g1", &dataset, "m3", after).expect("the target serves it");
}

/// What `source`, group 0's writer, answers a write of `dataset` let go by
/// `moved`, its move, at the point `let_go`, before the switch, group 0's seat another member's by
/// then, and whether it was told to step down.
fn asked_deposed(
    source: &Arc<dyn Store>,
    record: &Scratch,
    dataset: &str,
    (let_go, moved): (&'static str, impl FnOnce()),
) -> (String, bool) {
    let routed = token_in(record, dataset);
    let said: Arc<std::sync::Mutex<Vec<(String, bool)>>> = Default::default();
    points::arm(let_go, dataset, {
        let (source, said) = (Arc::clone(source), Arc::clone(&said));
        let (record, held) = (record.to_string(), dataset.to_string());
        Arc::new(move |_| {
            let open =
                || postgres::Client::connect(&record, postgres::NoTls).map_err(|e| e.to_string());
            let seat = Seat {
                store: "lake".into(),
                writer_group: 0,
                writer_groups: 2,
            };
            meridian_changes::seat::take(&open, &seat, "lake-0-next", "a test's").unwrap();
            assert!(!meridian_changes::fenced_seen(), "nothing refused yet");
            // On a thread of its own, as a request is.
            let (source, held) = (Arc::clone(&source), held.clone());
            let asked = std::thread::spawn(move || {
                let refused = written_as(source.as_ref(), "g0", &held, "d1", routed);
                (refused.unwrap_err(), meridian_changes::fenced_seen())
            });
            said.lock().unwrap().push(asked.join().unwrap());
            Ok(())
        })
    });
    moved();
    points::disarm(let_go, dataset);
    let mut said = said.lock().unwrap();
    assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
    said.remove(0)
}

/// Finding 2 of the review of part 2b's merge (M5 5.3, "its seat lost"): a
/// range let go and not switched, its writer's seat another member's since,
/// is "not the owner" with the facts, and the writer steps down; never held
/// to the end of the hold.
#[test]
fn a_deposed_source_of_a_range_let_go_is_not_the_owner_at_once() {
    let (_url, zero, one) = two_groups("lake-routed-deposed");
    let dataset = written_by(&zero, 0, "routeddeposed");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_deposed_record", &dataset, 2, (0, 0));
    let mine = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let mover = mover(&zero, &record, mine);
    let source: Arc<dyn Store> = zero;
    let run = || drop(mover.run(&dataset, 1, &Move::default()));
    let moved = ("lake.switch.let-go", run);
    let (refused, stepped_down) = asked_deposed(&source, &record, &dataset, moved);
    assert_eq!(missed(&refused).item, dataset);
    assert!(stepped_down, "told to step down");
}

/// The same of a range on its way home, between two databases of its own
/// group.
#[test]
fn a_deposed_source_of_a_range_let_go_home_is_not_the_owner_at_once() {
    let urls = two_databases();
    let [(zeros, member), _ones] = members_over(&urls);
    member.adopt().unwrap();
    // Written in the second database: the first is group 0's home.
    let dataset = written_by(&zeros[1], 0, "routedhome");
    for store in &zeros {
        store.pin_owners().unwrap();
        store.read_owners().unwrap();
    }
    let record = record_of("lake_routed_home_record", &dataset, 2, (0, 1));
    let mine = taken_over(member.as_ref(), &record, 0, "lake-0");
    for store in &zeros {
        store.places_through_record(opener(&record), Arc::clone(&mine));
    }
    let mover = Mover::new(zeros.clone(), zeros[0].groups(), Settings::default(), {
        Arc::new(SystemClock)
    })
    .through_record(opener(&record), mine);
    let source: Arc<dyn Store> = member;
    let swept = || drop(mover.sweep());
    let moved = ("lake.switch.committed", swept);
    let (refused, stepped_down) = asked_deposed(&source, &record, &dataset, moved);
    assert_eq!(missed(&refused).item, dataset);
    assert!(stepped_down, "told to step down");
}

/// Review b2-part2b F11, the lake's (M5 5.5: the source serves until the
/// let-go): a range moved into group 1 and never written there, its token
/// not learnt by group 1's writer, is moved out again. Asked while that
/// move is intended and not let go, the writer learns the token from the
/// record and writes: never compared below the head the first move opened,
/// so never refused as fenced, and never told to step down. Its name is from
/// when the write was held from the intent; it is held from the let-go.
#[test]
fn a_source_that_has_not_learnt_its_token_holds_the_write_and_never_steps_down() {
    let (_url, zero, one) = two_groups("lake-routed-source");
    let dataset = written_by(&zero, 0, "routedsource");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_source_record", &dataset, 2, (0, 0));
    let mine = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let moved = |to: u32| {
        let ended = mover(&zero, &record, Arc::clone(&mine))
            .run(&dataset, to, &Move::default())
            .expect("the move ran");
        assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
        token_in(&record, &dataset)
    };
    let moved_in_at = moved(1);
    let said: Arc<std::sync::Mutex<Vec<Result<(), String>>>> = Default::default();
    points::arm("lake.move.intended", &dataset, {
        let (one, said, held) = (Arc::clone(&one), Arc::clone(&said), dataset.clone());
        Arc::new(move |_| {
            // On a thread of its own, as a request is.
            let (one, held) = (Arc::clone(&one), held.clone());
            let answered = std::thread::spawn(move || {
                written_as(one.as_ref(), "g1", &held, "s1", moved_in_at)
            });
            said.lock().unwrap().push(answered.join().unwrap());
            Ok(())
        })
    });
    let home = moved(0);
    points::disarm("lake.move.intended", &dataset);
    assert!(
        !meridian_changes::fenced_seen(),
        "group 1's writer, its seat its own, was told to step down: {said:?}"
    );
    let said = said.lock().unwrap();
    assert_eq!(said.len(), 1, "asked once, intended: {said:?}");
    said[0].as_ref().expect("served, not let go yet");
    // Switched since: a write is refused by the range's row, and the look
    // its service makes then names the target.
    written_as(one.as_ref(), "g1", &dataset, "s2", moved_in_at).expect_err("the target's");
    let refused = asked::within(Asked::new("g1", &[moved_in_at.routed(&dataset)]), || {
        Store::answers_as_routed(one.as_ref(), &dataset, Some(0))
            .map_err(|failed| failed.on_the_bus())
    });
    assert_eq!(owner_of(&missed(&refused.unwrap_err())), ("g0", home));
}

/// The functions the record is read by here: an item's row and its
/// seat.
const READS: [&str; 2] = ["ownership_item_now", "ownership_seat_now"];

/// `reads`, functions the record is read by, unanswered while `ask` runs: a
/// control database that cannot be read (M2 6.1).
fn unread<R>(record: &str, reads: &[&str], ask: impl FnOnce() -> R) -> R {
    let mut control = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let mut renamed = |from: &str, to: &str| {
        control
            .batch_execute(&format!("ALTER FUNCTION {from} RENAME TO {to}"))
            .unwrap()
    };
    for read in reads {
        renamed(read, &format!("{read}_gone"));
    }
    let asked = ask();
    for read in reads {
        renamed(&format!("{read}_gone"), read);
    }
    asked
}

/// `refused` is "not the owner" naming no owner, and answers the token held
/// (M5 5.3, "the owner where known").
fn names_no_owner(refused: &str) -> (u32, u64) {
    let facts = missed(refused);
    assert_eq!(facts.owner_segment, "", "names no owner: {refused}");
    assert_eq!((facts.owner_generation, facts.owner_epoch), (0, 0));
    assert!(!refused.contains("writer group"), "nor in words: {refused}");
    assert!(
        refused.contains("control database"),
        "names what is unread: {refused}"
    );
    (facts.held_generation, facts.held_epoch)
}

/// Review b2-part2b-2 N7, the lake's (M5 5.3; DL 2026-12-22, round 3): a
/// write of a range its member holds no token for, or one routed by a token
/// above its writer's own, the range's row unread, is "not the owner" and
/// names no owner. Before, the member named the group its view did, its own
/// among them.
#[test]
fn a_write_not_its_members_with_the_record_unread_names_no_owner() {
    let (_url, zero, one) = two_groups("lake-routed-unread");
    let dataset = written_by(&zero, 0, "routedunread");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_unread_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let own = token_in(&record, &dataset);
    let above = Token::new(own.generation, own.epoch + 100);
    for reads in [&READS[..1], &READS[..]] {
        let ask = || written_as(zero.as_ref(), "g0", &dataset, "u1", above).unwrap_err();
        let held = names_no_owner(&unread(&record, reads, ask));
        assert_eq!(held, (own.generation, own.epoch));
        assert_eq!(missed(&ask()).owner_segment, "g0", "the record answers");
        let ask = || written_as(one.as_ref(), "g1", &dataset, "u2", own).unwrap_err();
        let held = names_no_owner(&unread(&record, reads, ask));
        assert_eq!(held, (0, 0), "holds none");
    }
}

/// A range moved into group 1, its token not learnt by group 1's writer:
/// what that writer answers a write of it with `reads` unread, routed by
/// the token above its own or by its own.
fn at_a_target(tag: &str, reads: &[&str], above: bool) -> String {
    let (_url, zero, one) = two_groups(&format!("lake-routed-{tag}"));
    let dataset = written_by(&zero, 0, &format!("routed{tag}"));
    zero.pin_owners().unwrap();
    let record = record_of(&format!("lake_routed_{tag}_record"), &dataset, 2, (0, 0));
    let mine = seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let ended = mover(&zero, &record, mine)
        .run(&dataset, 1, &Move::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    // Its view of the range's owner is the head's: its own group.
    one.read_owners().unwrap();
    let opened = token_in(&record, &dataset);
    let routed = match above {
        true => opened,
        // Below the head the move opened, as its seat's token is.
        false => Token::new(opened.generation, 1),
    };
    let ask = || written_as(one.as_ref(), "g1", &dataset, "t1", routed);
    let refused = unread(&record, reads, ask).unwrap_err();
    ask().expect("served once the record answers");
    refused
}

/// Review b2-part2b-2 N7, a move's target: its row unread, no owner named.
#[test]
fn a_moves_target_with_its_row_unread_names_no_owner() {
    names_no_owner(&at_a_target("row", &["ownership_item_now"], true));
}

/// Review b2-part2b-2 N7 (M2 6.1): the range's row read and naming this
/// writer, its seat unread: to be asked again, naming the control database.
#[test]
fn a_moves_target_with_its_seat_unread_is_told_to_ask_again() {
    let refused = at_a_target("seat", &["ownership_seat_now"], true);
    hold_ended(&refused);
    assert!(refused.contains("control database"), "{refused}");
}

/// Review b2-part2b-2 N7's nearby case (DL 2026-12-22, round 3): the token
/// it was routed by not above the writer's own, the range's head above it
/// and the record unread: to be asked again, naming the control database.
#[test]
fn a_head_above_the_writers_token_with_the_record_unread_is_told_to_ask_again() {
    let refused = at_a_target("above", &["ownership_item_now"], false);
    hold_ended(&refused);
    assert!(refused.contains("control database"), "{refused}");
}

/// A routed write of a dataset not begun yet, the record unread: nothing is
/// recorded, and it is to be asked again in a second, in the words it was
/// refused with before.
#[test]
fn a_dataset_begun_with_the_record_unread_is_told_to_ask_again() {
    let (_url, zero, _one) = two_groups("lake-routed-begun");
    let first = written_by(&zero, 0, "routedbegun");
    let record = record_of("lake_routed_begun_record", &first, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    let new = super::placing::owned_by(0, "routedbegin");
    let write = || {
        let rows = vec![trade(&new, "b1", "BTC-USD", 10)];
        asked::within(Asked::new("g0", &[]), || {
            zero.record(&new, rows, 5_000)
                .map_err(StoreError::on_the_bus)
        })
    };
    for reads in [&READS[..1], &READS[1..], &READS[..]] {
        let refused = unread(&record, reads, write).unwrap_err();
        assert!(
            refused.contains(&format!("dataset {new} cannot be begun")),
            "{refused}"
        );
        hold_ended(&refused);
    }
    assert_eq!(write().unwrap().recorded, 1);
}

/// A routed write to a head below its writer's token, which the record is
/// asked of under the row's lock, the record unread: the same.
#[test]
fn a_head_below_the_writers_token_with_the_record_unread_is_told_to_ask_again() {
    let (url, zero, _one) = two_groups("lake-routed-below");
    let dataset = written_by(&zero, 0, "routedbelow");
    let record = record_of("lake_routed_below_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    // As a head its writer's raise did not reach is (M2 3.3, N1).
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.execute(
        "UPDATE lake_partition SET epoch = epoch - 1 WHERE dataset = $1",
        &[&dataset],
    )
    .unwrap();
    let write = || {
        let rows = vec![trade(&dataset, "b1", "BTC-USD", 10)];
        asked::within(Asked::new("g0", &[]), || {
            zero.record(&dataset, rows, 5_000)
                .map_err(StoreError::on_the_bus)
        })
    };
    hold_ended(&unread(&record, &READS, write).unwrap_err());
    assert_eq!(write().unwrap().recorded, 1);
}

/// The writer whose seat another took: routed at the new token, "not the
/// owner"; routed at its own, refused at the head as fenced. The facts of
/// both name its token and the owner's.
#[test]
fn a_deposed_writers_refusals_name_both_tokens() {
    let (url, zero, _one) = two_groups("lake-routed-deposed");
    let dataset = written_by(&zero, 0, "routeddeposed");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_deposed_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    let held = token_in(&record, &dataset);
    let next = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(zero.groups());
    seated(&next, &record, 0, "lake-0-next");
    let owner = token_in(&record, &dataset);
    assert!(owner > held, "{owner:?} {held:?}");

    let fenced = written_as(zero.as_ref(), "g0", &dataset, "d1", held).unwrap_err();
    assert!(fenced.contains("fenced:"), "{fenced}");
    let refused = missed(&written_as(zero.as_ref(), "g0", &dataset, "d2", owner).unwrap_err());
    for facts in [facts_of(&fenced), refused] {
        assert_eq!(owner_of(&facts), ("g0", owner));
        assert_eq!(
            Token::new(facts.held_generation, facts.held_epoch),
            held,
            "its own"
        );
    }
    written_as(&next, "g0", &dataset, "d3", owner).expect("served by its successor");
}

/// A split's child asked for by an asker whose map holds its parent alone:
/// answered by the child's row in the record, which its split wrote, and by
/// the item it was routed by.
#[test]
fn a_split_ranges_child_is_answered_to_an_asker_that_knows_its_parent() {
    let (_url, zero, one) = two_groups("lake-routed-split");
    let dataset = written_by(&zero, 0, "routedsplit");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_split_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    seated(&one, &record, 1, "lake-1");
    let own = token_in(&record, &dataset);
    let split = Store::split_partition(zero.as_ref(), &dataset, "admin", "busy", 6_000).unwrap();
    let asks = |store: &PostgresStore, owner: &str, child: &str| {
        asked::within(Asked::new(owner, &[own.routed(&dataset)]), || {
            Store::answers_as_routed(store, child, None).map_err(|failed| failed.on_the_bus())
        })
    };
    for child in [&split.children[0], &split.children[1]] {
        asks(&zero, "g0", child).expect("its writer's");
        let refused = missed(&asks(&one, "g1", child).unwrap_err());
        assert_eq!(owner_of(&refused), ("g0", own));
        assert_eq!(refused.item, dataset, "by the item its asker routed");
    }
}

/// Review b2-part2b F5 (M2 3.4; DL 2026-12-21): the writer that reads in
/// the record that its own seat is another member's answers as 5.3 says of
/// a routed token above its own, and steps down, as one refused at the head
/// does.
#[test]
fn a_writer_that_reads_its_seat_is_anothers_steps_down() {
    let (url, zero, _one) = two_groups("lake-routed-seat");
    let dataset = written_by(&zero, 0, "routedseat");
    zero.pin_owners().unwrap();
    let record = record_of("lake_routed_seat_record", &dataset, 2, (0, 0));
    seated(&zero, &record, 0, "lake-0");
    let next = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(zero.groups());
    seated(&next, &record, 0, "lake-0-next");
    assert!(!meridian_changes::fenced_seen(), "nothing refused yet");
    let owner = token_in(&record, &dataset);
    missed(&written_as(zero.as_ref(), "g0", &dataset, "s1", owner).unwrap_err());
    assert!(meridian_changes::fenced_seen(), "told to step down");
}

/// Review b2-part2b F10: the facts of a write refused as fenced are its own
/// range's, never those an earlier look of the same request said.
#[test]
fn a_fenced_writes_facts_are_its_own_never_an_earlier_looks() {
    let (_url, zero, one) = two_groups("lake-routed-facts");
    let (own, theirs) = (
        written_by(&zero, 0, "routedfacts"),
        written_by(&one, 1, "routedfacts"),
    );
    zero.pin_owners().unwrap();
    asked::within(Asked::new("g0", &[]), || {
        Store::answers_as_routed(zero.as_ref(), &theirs, None).expect_err("group 1's");
        let said = || match asked::noted().and_then(|facts| facts.kind) {
            Some(meridian_pb::v1::refusal_facts::Kind::Ownership(facts)) => facts.item,
            other => panic!("no facts said: {other:?}"),
        };
        assert_eq!(said(), theirs);
        Store::says_owner(zero.as_ref(), std::slice::from_ref(&own));
        assert_eq!(said(), own);
    });
}
