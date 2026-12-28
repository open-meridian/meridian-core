//! The bound of a seat's items ([`super::Items`]).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_clock::{Clock, ManualClock};

use super::{looking, note_head, Items, Says, Under};
use crate::held::{Bound, Seat, Shown};
use crate::token::Token;

const SECOND: i64 = 1_000_000_000;

fn at(epoch: u64) -> Token {
    Token {
        generation: 1,
        epoch,
    }
}

type Heads = Arc<Mutex<BTreeMap<String, Token>>>;

/// A seat over one database, its own head always showing the token held,
/// and its items: the tokens held of them, and their heads. A head not
/// there does not answer.
struct Held {
    clock: Arc<ManualClock>,
    tokens: Heads,
    heads: Heads,
    items: Items,
}

fn held() -> Held {
    let clock = Arc::new(ManualClock::at(1_700_000_000 * SECOND));
    let both: Heads = Arc::new(Mutex::new(
        ["A", "B"].map(|item| (item.to_string(), at(5))).into(),
    ));
    let (tokens, heads) = (
        both.clone(),
        Arc::new(Mutex::new(both.lock().unwrap().clone())),
    );
    let seat = Seat::one(Bound::new(
        clock.clone() as Arc<dyn Clock>,
        Duration::from_secs(6),
        || at(5),
        |held| Ok(Shown::of(at(5), held)),
    ));
    let items = Items::new(
        Arc::new(seat),
        {
            let tokens = tokens.clone();
            move |item, _| tokens.lock().unwrap()[item]
        },
        {
            let heads = heads.clone();
            move |item, _, held| {
                let head = heads.lock().unwrap().get(item).copied();
                head.map(|head| Shown::of(head, held))
                    .ok_or_else(|| "no answer".to_string())
            }
        },
    );
    Held {
        clock,
        tokens,
        heads,
        items,
    }
}

impl Held {
    /// A commit of this member's admitted in `item`: what its copy is held
    /// under.
    fn commits(&self, item: &str) -> Under {
        let sent = self.items.sending([item]);
        self.items.confirmed(&sent, item, &BTreeSet::new());
        self.items.under(&sent, item, &BTreeSet::new())
    }

    fn says(&self, item: &str, under: &Under) -> Says {
        self.items.answers(item, under)
    }

    fn head(&self, item: &str, token: Option<Token>) {
        let mut heads = self.heads.lock().unwrap();
        match token {
            Some(token) => heads.insert(item.to_string(), token),
            None => heads.remove(item),
        };
    }
}

/// Commits in one item confirm it alone: another's copy past a lease
/// duration asks its own head, once, and is the record's where that does
/// not answer.
#[test]
fn a_commit_in_one_item_does_not_confirm_another() {
    let held = held();
    let (a, b) = (held.commits("A"), held.commits("B"));
    held.clock.advance(4 * SECOND);
    held.commits("A");
    held.clock.advance(2 * SECOND);
    assert_eq!(held.says("A", &a), Says::Memory);
    assert_eq!(held.items.head_reads(), 0, "A's commit confirmed it");
    held.head("B", None);
    assert_eq!(held.says("B", &b), Says::Record);
    held.head("B", Some(at(5)));
    assert_eq!(held.says("B", &b), Says::Memory, "its head confirmed it");
    assert_eq!(held.says("B", &b), Says::Memory);
    assert_eq!(held.items.head_reads(), 2, "one read of its head each time");
}

/// An item moved away and back: its later token learnt and confirmed, a
/// copy from before is still the record's.
#[test]
fn a_copy_held_under_an_earlier_token_of_its_item_is_never_answered() {
    let held = held();
    let before = held.commits("A");
    held.head("A", Some(at(7)));
    held.tokens.lock().unwrap().insert("A".into(), at(7));
    let after = held.commits("A");
    assert_eq!(held.says("A", &before), Says::Record);
    assert_eq!(held.says("A", &after), Says::Memory);
}

/// A head above the token held drops the item's copies alone; a commit sent
/// after that look, admitted under the token held, ends it: a head never
/// written stands above its writer's token until its first commit.
#[test]
fn a_head_above_the_token_drops_its_item_until_a_later_commit_is_admitted() {
    let held = held();
    let (a, b) = (held.commits("A"), held.commits("B"));
    held.clock.advance(6 * SECOND);
    held.head("A", Some(at(9)));
    assert_eq!(held.says("A", &a), Says::DropItem);
    assert_eq!(held.says("B", &b), Says::Memory);
    held.clock.advance(1);
    assert_eq!(held.says("A", &a), Says::DropItem);
    let again = held.commits("A");
    assert_eq!(held.says("A", &again), Says::Memory);
}

/// The read that held the copy confirms its item where its snapshot found
/// the head open at the token held, counted from its send; not at another
/// token, nor of an item it was not sent for.
#[test]
fn the_read_that_held_the_copy_confirms_the_item_its_snapshot_looked_at() {
    let held = held();
    let none = BTreeSet::new();
    for (looked, reads) in [(Some(at(5)), 0), (Some(at(4)), 1), (None, 1)] {
        let sent = held.items.sending(["A"]);
        held.clock.advance(2 * SECOND);
        let ((), heads) = looking(|| {
            note_head("A", Some(at(9)));
            note_head("A", looked);
        });
        assert_eq!(heads.get("A").copied(), looked, "the last snapshot's");
        let before = held.items.head_reads();
        held.items.read(&sent, "A", &none, looked);
        held.clock.advance(4 * SECOND - 1);
        let under = held.items.under(&sent, "A", &none);
        assert_eq!(held.says("A", &under), Says::Memory);
        assert_eq!(held.items.head_reads() - before, reads);
        held.clock.advance(6 * SECOND);
    }
    let sent = held.items.sending(["A"]);
    let under = held.items.under(&sent, "B", &none);
    assert_eq!(held.says("B", &under), Says::Record);
}
