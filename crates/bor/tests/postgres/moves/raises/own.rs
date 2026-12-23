//! The seat taken again by this same member for another of its databases,
//! that take's answer lost, so that this database holds the take before it
//! (M2 4.1 step 4, 4.6): the record names the holder this writer is, at a
//! token it does not know. Nothing here is lowered by hand: the group's row
//! stands as this writer raised it, and only the record says it is behind.

use super::super::super::{moved_in::take_of, placing::opener, seats::act_once};
use super::*;

/// A member of group 1's at its first take, in a store of its own, and a
/// partition opened under a later take of its own that this store does not
/// hold.
pub(super) struct Behind {
    pub(super) s: Serving,
    pub(super) store: PostgresStore,
    pub(super) seated: Arc<std::sync::Mutex<assignment::Mover>>,
}

fn seat_of(by: &meridian_changes::TookOver) -> assignment::Mover {
    assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    }
}

pub(super) fn behind(tag: &str, component: &'static str, raised: bool) -> Behind {
    let s = serving(tag, component);
    let seated = Arc::new(std::sync::Mutex::new(seat_of(&s.first)));
    let store = PostgresStore::connect(&s.url, 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8)
        .retaking_as(component);
    let held = Arc::clone(&seated);
    store.places_through_record(
        opener(&s.record),
        Arc::new(move || Some(held.lock().unwrap().clone())),
    );
    if raised {
        store.take_over(&s.first).expect("raised already");
    }
    take_of(&s.record, 1, "bor-1");
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    Behind { s, store, seated }
}

impl Behind {
    /// The seat taken again through the record from here on.
    pub(super) fn retaken_through(&self, component: &'static str) {
        let (record, seated) = (self.s.record.to_string(), Arc::clone(&self.seated));
        meridian_changes::seat::retake_through(
            component,
            Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                let by = take_of(&record, 1, "bor-1");
                *seated.lock().unwrap() = seat_of(&by);
                Ok(meridian_changes::seat::Taken {
                    token: by.token.expect("a token"),
                    items: by.items,
                })
            }),
        );
    }
}

/// The same with the take it holds not raised here yet: its database was
/// silent at that take. Before, the raise was refused at every look, and
/// with it every read and act in the database.
#[test]
fn a_take_not_raised_here_is_passed_by_this_members_own_later_one() {
    let component = "bor-raise-test-own-unraised";
    let b = behind("bor_raise_own_unraised", component, false);
    b.retaken_through(component);
    let refused = b
        .store
        .take_over(&b.s.first)
        .expect_err("a partition stands open above it")
        .to_string();
    assert!(refused.contains("ask again"), "{refused}");
    assert_eq!(
        b.store.head_epoch().expect("read, taken again"),
        b.store.epoch()
    );
    assert!(b.store.epoch() > b.s.first.token.unwrap().epoch);
    act_once(&b.store, &b.s.account).expect("written");
    assert!(!meridian_changes::fenced_seen(), "its own member's take");
}

/// The same raised again by the store over every database, which holds the
/// take for it: one a later take of this member's passed is not raised.
#[test]
fn a_take_passed_by_this_members_own_later_one_is_not_raised_again() {
    let component = "bor-raise-test-own-held";
    let b = behind("bor_raise_own_held", component, false);
    b.retaken_through(component);
    b.store
        .take_over(&b.s.first)
        .expect_err("a partition stands open above it");
    assert_eq!(b.store.raise_held(&b.s.first).ok(), Some(true));
    assert!(b.store.epoch() > b.s.first.token.unwrap().epoch);
    act_once(&b.store, &b.s.account).expect("written");
}

/// M2 6.1: with the seat not taken again -- the control database silent by
/// then -- what this writer raised here is still good, and is written under
/// it; the partition above it alone waits.
#[test]
fn a_seat_not_taken_again_leaves_what_was_raised_here_served() {
    let component = "bor-raise-test-own-silent";
    let b = behind("bor_raise_own_silent", component, true);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("no answer".into())),
    );
    for _ in 0..2 {
        let refused = act_once(&b.store, &b.s.account)
            .expect_err("above its token")
            .to_string();
        assert!(refused.contains("ask again"), "{refused}");
        act_once(&b.store, &b.s.own).expect("raised here, and written");
    }
    b.retaken_through(component);
    act_once(&b.store, &b.s.account).expect_err("the look comes forward");
    act_once(&b.store, &b.s.account).expect("taken again, and written");
    act_once(&b.store, &b.s.own).expect("and so is this");
}
