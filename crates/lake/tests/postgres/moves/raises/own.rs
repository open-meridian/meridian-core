//! The seat taken again by this same member for another of its databases,
//! that take's answer lost, so that this database holds the take before it
//! (M2 4.1 step 4, 4.6): the record names the holder this writer is, at a
//! token it does not know. Nothing here is lowered by hand: the group's row
//! stands as this writer raised it, and only the record says it is behind.

use super::*;

/// Group 1's member of database 1 at its first take, and a range opened
/// there under a later take of its own that no store of it holds.
pub(super) struct Behind {
    pub(super) a: Across,
    pub(super) record: Arc<Scratch>,
    pub(super) partition: String,
    /// A dataset of the group's own, written where the first take is raised.
    pub(super) own: String,
    pub(super) store: PostgresStore,
    pub(super) first: meridian_changes::TookOver,
    pub(super) seated: Arc<std::sync::Mutex<assignment::Mover>>,
}

fn seat_of(by: &meridian_changes::TookOver) -> assignment::Mover {
    assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    }
}

pub(super) fn behind(tag: &str, component: &'static str, raised: bool) -> Behind {
    let (a, record, partition, _) = moved_across_then(tag, |_, _, _| {});
    let record = Arc::new(record);
    let first = take_items_of(&record, 1, "lake-1");
    let seated = Arc::new(std::sync::Mutex::new(seat_of(&first)));
    let store = PostgresStore::connect(&a.urls[1], 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_databases(2)
        .in_database(1)
        .retaking_as(component);
    let held = Arc::clone(&seated);
    store.places_through_record(
        opener(&record),
        Arc::new(move || Some(held.lock().unwrap().clone())),
    );
    let own = owned();
    if raised {
        store.take_over(&first).expect("raised at its start");
        written(&store, &own, "first").expect("written");
    }
    take_items_of(&record, 1, "lake-1");
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    Behind {
        a,
        record,
        partition,
        own,
        store,
        first,
        seated,
    }
}

/// A dataset of group 1's, not begun.
fn owned() -> String {
    (0..)
        .map(|n| unique(&format!("coinbase-1:own{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 1)
        .unwrap()
}

impl Behind {
    /// The seat taken again through the record from here on.
    pub(super) fn retaken_through(&self, component: &'static str) {
        let (record, seated) = (Arc::clone(&self.record), Arc::clone(&self.seated));
        meridian_changes::seat::retake_through(
            component,
            Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                let by = take_items_of(&record, 1, "lake-1");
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
/// with it every read and write in the database.
#[test]
fn a_take_not_raised_here_is_passed_by_this_members_own_later_one() {
    let component = "lake-raise-test-own-unraised";
    let b = behind("lake_raise_own_unraised", component, false);
    b.retaken_through(component);
    let refused = b
        .store
        .take_over(&b.first)
        .expect_err("a range stands open above it")
        .to_string();
    assert!(refused.contains("ask again"), "{refused}");
    assert_eq!(
        b.store.head_epoch().expect("read, taken again"),
        b.store.epoch()
    );
    assert!(b.store.epoch() > b.first.token.unwrap().epoch);
    written(&b.store, &b.partition, "after").expect("written");
    assert!(!meridian_changes::fenced_seen(), "its own member's take");
}

/// The same raised again by the store over every database, which holds the
/// take for it: one a later take of this member's passed is not raised.
#[test]
fn a_take_passed_by_this_members_own_later_one_is_not_raised_again() {
    let component = "lake-raise-test-own-held";
    let b = behind("lake_raise_own_held", component, false);
    b.retaken_through(component);
    b.store
        .take_over(&b.first)
        .expect_err("a range stands open above it");
    assert_eq!(b.store.raise_held(&b.first).ok(), Some(true));
    assert!(b.store.epoch() > b.first.token.unwrap().epoch);
    written(&b.store, &b.partition, "after").expect("written");
}

/// M2 6.1: with the seat not taken again -- the control database silent by
/// then -- what this writer raised here is still good, and is written under
/// it; the range above it alone waits.
#[test]
fn a_seat_not_taken_again_leaves_what_was_raised_here_served() {
    let component = "lake-raise-test-own-silent";
    let b = behind("lake_raise_own_silent", component, true);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("no answer".into())),
    );
    for key in ["one", "two"] {
        let refused = written(&b.store, &b.partition, key).expect_err("above its token");
        assert!(refused.contains("ask again"), "{refused}");
        written(&b.store, &b.own, key).expect("raised here, and written");
    }
    b.retaken_through(component);
    written(&b.store, &b.partition, "three").expect_err("the look comes forward");
    written(&b.store, &b.partition, "four").expect("taken again, and written");
    written(&b.store, &b.own, "four").expect("and so is this");
    assert_eq!(range_row(&b.a.urls[1], &b.partition).3, "open");
}

/// A dataset not begun is refused its row in the record under the take
/// before; the record names this same member there too. Before, refused at
/// every write, and nothing brought the look forward.
#[test]
fn a_dataset_is_begun_once_the_seat_is_taken_again() {
    let component = "lake-raise-test-own-begun";
    let b = behind("lake_raise_own_begun", component, true);
    b.retaken_through(component);
    let new = owned();
    let refused = written(&b.store, &new, "between").expect_err("not under the take before");
    assert!(refused.contains("ask again"), "{refused}");
    written(&b.store, &new, "after").expect("taken again, begun, and written");
}

/// M2 4.6: a take another of the seat's databases holds, raised again here
/// while this database's look takes the seat again: one after the other, and
/// the later take alone is raised. Before, the raise again read what this
/// store holds beside the look and raised its take between the look's own.
#[test]
fn a_take_raised_again_waits_for_the_look_at_its_database() {
    let component = "lake-raise-test-again-alone";
    let (a, record, _, store, _) = serving("lake_raise_again_alone", component);
    let record = Arc::new(record);
    let before = raised_by(&a.urls[1], "lake-1").0 .1;
    let said = Arc::new(std::sync::Mutex::new(None));
    meridian_changes::seat::retake_through(component, {
        let (weak, said, record) = (Arc::downgrade(&store), Arc::clone(&said), record.clone());
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let (again, store) = (
                take_items_of(&record, 1, "lake-1"),
                weak.upgrade().expect("the store"),
            );
            let (tell, told) = std::sync::mpsc::channel();
            let raising = std::thread::spawn(move || {
                let raised = store
                    .raise_held(&again)
                    .map_err(|failed| failed.to_string());
                let _ = tell.send(());
                raised
            });
            let beside = told.recv_timeout(std::time::Duration::from_secs(2)).is_ok();
            *said.lock().unwrap() = Some((beside, raising));
            let by = take_items_of(&record, 1, "lake-1");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    store.known_by("another/00000001");
    let looked = store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    let (beside, raising) = said.lock().unwrap().take().expect("asked again");
    assert_eq!(
        raising.join().unwrap(),
        Ok(true),
        "raised here, by the look"
    );
    assert!(!beside, "raised beside the look");
    let is = raised_by(&a.urls[1], "lake-1").0 .1;
    assert!(is > before, "{is:?} after {before:?}");
    assert_eq!(is as u64, store.epoch(), "the look's take, raised last");
}

/// Every raise's commit in `url` lost with its answer from here on, until
/// `answered`: the session ended as it commits.
fn answers_lost(url: &str) -> postgres::Client {
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "CREATE FUNCTION lose_the_answer() RETURNS trigger LANGUAGE plpgsql AS
               $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER lose_the_answer AFTER INSERT ON lake_writer_took_over
               DEFERRABLE INITIALLY DEFERRED
               FOR EACH ROW EXECUTE FUNCTION lose_the_answer()",
        )
        .unwrap();
    admin
}

fn answered(admin: &mut postgres::Client) {
    admin
        .batch_execute("DROP TRIGGER lose_the_answer ON lake_writer_took_over")
        .unwrap();
}

/// M2 4.6: a raise sent and its answer lost, and the database then on
/// another identity: whether it was raised on the one before isn't known, so
/// the seat is taken again and the same take is never raised on both. By a
/// takeover, and by a look. Before, the next look raised the same take.
#[test]
fn a_raise_whose_answer_was_lost_is_not_raised_on_another_identity() {
    let component = "lake-raise-test-lost";
    let (a, record, _, store, own) = serving("lake_raise_lost", component);
    let (url, record) = (a.urls[1].to_string(), Arc::new(record));
    let was = store.epoch() as i64;
    let lost = take_items_of(&record, 1, "lake-1");
    let takes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    meridian_changes::seat::retake_through(component, {
        let takes = Arc::clone(&takes);
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            takes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let by = take_items_of(&record, 1, "lake-1");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    let mut admin = answers_lost(&url);
    store.take_over(&lost).expect_err("its answer lost");
    store.known_by("another/00000001");
    store
        .follow_timeline()
        .expect_err("the look's raise is lost too");
    assert_eq!(
        takes.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "not the same take raised"
    );
    store.known_by("yet another/00000001");
    answered(&mut admin);
    store.follow_timeline().expect("looked at");
    written(&*store, &own, "after").expect("taken again, raised, and written");
    assert_eq!(
        takes.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "nor the look's"
    );
    assert_eq!(store.epoch(), lost.token.unwrap().epoch + 2);
    let raised: Vec<i64> = admin
        .query(
            "SELECT epoch FROM lake_writer_took_over WHERE epoch > $1",
            &[&was],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(raised, [store.epoch() as i64], "the last take alone");
}

/// The same with the identity unchanged: the take is raised, or found
/// raised already, and nothing is taken again.
#[test]
fn a_raise_whose_answer_was_lost_is_made_again_on_the_same_identity() {
    let component = "lake-raise-test-lost-same";
    let (a, record, _, store, own) = serving("lake_raise_lost_same", component);
    let (url, record) = (a.urls[1].to_string(), Arc::new(record));
    let lost = take_items_of(&record, 1, "lake-1");
    let takes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    meridian_changes::seat::retake_through(component, {
        let takes = Arc::clone(&takes);
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            takes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let by = take_items_of(&record, 1, "lake-1");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    let mut admin = answers_lost(&url);
    store.take_over(&lost).expect_err("its answer lost");
    answered(&mut admin);
    store.follow_timeline().expect("looked at");
    written(&*store, &own, "after").expect("raised, and written");
    assert_eq!(
        takes.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "nothing taken again"
    );
    assert_eq!(store.epoch(), lost.token.unwrap().epoch);
}
