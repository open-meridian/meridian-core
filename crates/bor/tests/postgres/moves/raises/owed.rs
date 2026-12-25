//! M2 4.2 step 5 beside 4.6: what a raise passes by is held before anything
//! is served under it, whatever ends the raise's session once it committed.

use super::super::super::seats::act_once;
use super::*;
use meridian_changes::moves::points;

fn session(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

fn head_of(s: &Serving) -> i64 {
    session(&s.url)
        .query_one(
            "SELECT sequence FROM book_partition_head WHERE partition = $1",
            &[&s.moved],
        )
        .unwrap()
        .get(0)
}

/// Group 1's member, and the partition moved into its group: opened, its
/// record's row then naming a close past what the head here holds.
fn short(tag: &str, component: &'static str) -> Serving {
    let s = serving(tag, component);
    act_once(s.store.as_ref(), &s.account).expect("opened, and written");
    let named = session(&s.record)
        .execute(
            "UPDATE ownership_assignment SET closed_sequence = $2
              WHERE store = 'bor' AND item = $1",
            &[&s.moved, &(head_of(&s) + 1)],
        )
        .unwrap();
    assert_eq!(named, 1);
    s
}

/// How the member raises: at a look on a new timeline, or at a take.
#[derive(Clone, Copy)]
enum By {
    Look,
    Take,
}

impl By {
    fn raised(self, component: &'static str, s: &Serving) -> Result<(), String> {
        match self {
            By::Look => {
                s.retaking(component, Arc::new(|_| {}));
                s.store.known_by("another/00000001");
                s.store.follow_timeline().map(|_| ())
            }
            By::Take => {
                let by = super::super::super::moved_in::take_of(&s.record, 1, "bor-1");
                s.store.take_over(&by).map(|_| ())
            }
        }
        .map_err(|failed| failed.to_string())
    }
}

/// The session lost between the raise's commit and its holds: the partition
/// is held by the next look, which finds the raise made.
fn held_after_a_lost_session(tag: &str, component: &'static str, by: By) {
    let s = short(tag, component);
    let head = head_of(&s);
    points::arm("book.hold.found", &s.moved, {
        let url = s.url.to_string();
        Arc::new(move |partition: &str| {
            points::disarm("book.hold.found", partition);
            session(&url)
                .execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                      WHERE datname = current_database() AND pid <> pg_backend_pid()",
                    &[],
                )
                .unwrap();
            Ok(())
        })
    });
    by.raised(component, &s)
        .expect_err("its session lost before its holds");
    let raised = raised_by(&s.url, "bor-1").0;
    let looked = s.store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Same)), "{looked:?}");
    // By the hold alone go an account's first placement, and the mover's
    // let-go of a copy elsewhere.
    let held = s.store.serves(&s.moved).expect_err("served short");
    assert!(held.contains("closed at sequence"), "{held}");
    // An act is refused by its own compare too, whatever is held (4.2 step
    // 5).
    for _ in 0..2 {
        let refused = act_once(s.store.as_ref(), &s.account)
            .expect_err("behind its close")
            .to_string();
        assert!(refused.contains("closed at sequence"), "{refused}");
    }
    assert_eq!(head_of(&s), head, "written short");
    assert_eq!(raised_by(&s.url, "bor-1").0, raised, "raised once");
    act_once(s.store.as_ref(), &s.own).expect("the rest is served");
}

#[test]
fn a_partition_short_of_its_close_is_held_after_a_look_lost_its_session() {
    held_after_a_lost_session("bor_owed_look", "bor-owed-test-look", By::Look);
}

#[test]
fn a_partition_short_of_its_close_is_held_after_a_take_lost_its_session() {
    held_after_a_lost_session("bor_owed_take", "bor-owed-test-take", By::Take);
}

/// Between the raise's commit and its holds, every connection taken looks
/// first; and one looked at already writes nothing short, by its own compare.
fn not_served_between(tag: &str, component: &'static str, by: By) {
    let s = short(tag, component);
    let head = head_of(&s);
    let identity = meridian_changes::timeline::database_identity(&mut session(&s.url)).unwrap();
    let between = Arc::new(std::sync::Mutex::new(None));
    points::arm("book.hold.found", &s.moved, {
        let (store, between) = (Arc::downgrade(&s.store), Arc::clone(&between));
        let account = s.account.clone();
        Arc::new(move |partition: &str| {
            points::disarm("book.hold.found", partition);
            let store = store.upgrade().expect("the store");
            let looked_for = store.timeline_watch().moved();
            store.timeline_watch().settled(&identity);
            let written = act_once(store.as_ref(), &account).map_err(|failed| failed.to_string());
            *between.lock().unwrap() = Some((looked_for, written));
            Ok(())
        })
    });
    by.raised(component, &s).expect("raised");
    let (looked_for, between) = between.lock().unwrap().take().expect("reached");
    between.expect_err("written short, before its hold");
    assert!(looked_for, "a connection taken meanwhile looks first");
    let refused = act_once(s.store.as_ref(), &s.account)
        .expect_err("behind its close")
        .to_string();
    assert!(refused.contains("closed at sequence"), "{refused}");
    assert_eq!(head_of(&s), head, "written short");
    act_once(s.store.as_ref(), &s.own).expect("the rest is served");
}

#[test]
fn a_partition_short_of_its_close_is_not_served_between_a_looks_raise_and_its_hold() {
    not_served_between("bor_owed_between", "bor-owed-test-between", By::Look);
}

#[test]
fn a_partition_short_of_its_close_is_not_served_between_a_takes_raise_and_its_hold() {
    not_served_between("bor_owed_betwixt", "bor-owed-test-betwixt", By::Take);
}
