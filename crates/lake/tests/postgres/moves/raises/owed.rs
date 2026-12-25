//! M2 4.2 step 5 beside 4.6: what a raise passes by is held before anything
//! is served under it, whatever ends the raise's session once it committed.

use super::*;
use meridian_changes::moves::points;

/// Group 1's member of database 1, and the range moved into its group:
/// opened there and written, then its head back one short of its move's
/// close, its raise lost with it.
fn short(tag: &str, component: &'static str) -> (Across, Scratch, String, Arc<PostgresStore>) {
    let (a, record, partition, store, _) = serving(tag, component);
    let closed = head_of(&a.urls[0], &partition);
    sweep(&a, &record);
    written(&*store, &partition, "opened").expect("opened, and written");
    back_at(&a.urls[1], &partition, closed - 1, "open");
    (a, record, partition, store)
}

/// Every other session of the database at `url` ended.
pub(crate) fn sessions_ended(url: &str) {
    session(url)
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
              WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        )
        .unwrap();
}

/// How the member raises: at a look on a new timeline, or at a take.
#[derive(Clone, Copy)]
enum By {
    Look,
    Take,
}

impl By {
    fn raised(
        self,
        component: &'static str,
        record: &Scratch,
        store: &PostgresStore,
    ) -> Result<(), String> {
        match self {
            By::Look => {
                let record = record.to_string();
                meridian_changes::seat::retake_through(
                    component,
                    Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                        let by = take_items_of(&record, 1, "lake-1");
                        Ok(meridian_changes::seat::Taken {
                            token: by.token.expect("a token"),
                            items: by.items,
                        })
                    }),
                );
                store.known_by("another/00000001");
                store.follow_timeline().map(|_| ())
            }
            By::Take => store
                .take_over(&take_items_of(record, 1, "lake-1"))
                .map(|_| ()),
        }
        .map_err(|failed| failed.to_string())
    }
}

/// The session lost between the raise's commit and its holds: the range is
/// held by the next look, which finds the raise made.
fn held_after_a_lost_session(tag: &str, component: &'static str, by: By) {
    let (a, record, partition, store) = short(tag, component);
    let head = head_of(&a.urls[1], &partition);
    points::arm("lake.hold.look", &partition, {
        let url = a.urls[1].to_string();
        Arc::new(move |partition: &str| {
            points::disarm("lake.hold.look", partition);
            sessions_ended(&url);
            Ok(())
        })
    });
    by.raised(component, &record, &store)
        .expect_err("its session lost before its holds");
    let raised = raised_by(&a.urls[1], "lake-1").0;
    let looked = store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Same)), "{looked:?}");
    // The mover's let-go of a copy elsewhere goes by the hold alone.
    let held = store.item_served(&partition).expect_err("served short");
    assert!(held.contains("closed at sequence"), "{held}");
    // A write is refused by its own compare too, whatever is held (4.2 step
    // 5).
    for key in ["short", "again"] {
        let refused = written(&*store, &partition, key).expect_err("behind its close");
        assert!(refused.contains("closed at sequence"), "{refused}");
    }
    assert_eq!(head_of(&a.urls[1], &partition), head, "written short");
    assert_eq!(raised_by(&a.urls[1], "lake-1").0, raised, "raised once");
}

#[test]
fn a_range_short_of_its_close_is_held_after_a_look_lost_its_session() {
    held_after_a_lost_session("lake_owed_look", "lake-owed-test-look", By::Look);
}

#[test]
fn a_range_short_of_its_close_is_held_after_a_take_lost_its_session() {
    held_after_a_lost_session("lake_owed_take", "lake-owed-test-take", By::Take);
}

/// Between the raise's commit and its holds, every connection taken looks
/// first; and one looked at already writes nothing short, by its own compare.
fn not_served_between(tag: &str, component: &'static str, by: By) {
    let (a, record, partition, store) = short(tag, component);
    let head = head_of(&a.urls[1], &partition);
    let identity = meridian_changes::timeline::database_identity(&mut session(&a.urls[1])).unwrap();
    let between = Arc::new(std::sync::Mutex::new(None));
    points::arm("lake.hold.look", &partition, {
        let (store, between) = (Arc::downgrade(&store), Arc::clone(&between));
        Arc::new(move |partition: &str| {
            points::disarm("lake.hold.look", partition);
            let store = store.upgrade().expect("the store");
            let looked_for = store.timeline_watch().moved();
            store.timeline_watch().settled(&identity);
            let written = written(&*store, partition, "between");
            *between.lock().unwrap() = Some((looked_for, written));
            Ok(())
        })
    });
    by.raised(component, &record, &store).expect("raised");
    let (looked_for, between) = between.lock().unwrap().take().expect("reached");
    between.expect_err("written short, before its hold");
    assert!(looked_for, "a connection taken meanwhile looks first");
    let refused = written(&*store, &partition, "after").expect_err("behind its close");
    assert!(refused.contains("closed at sequence"), "{refused}");
    assert_eq!(head_of(&a.urls[1], &partition), head, "written short");
}

#[test]
fn a_range_short_of_its_close_is_not_served_between_a_looks_raise_and_its_hold() {
    not_served_between("lake_owed_between", "lake-owed-test-between", By::Look);
}

#[test]
fn a_range_short_of_its_close_is_not_served_between_a_takes_raise_and_its_hold() {
    not_served_between("lake_owed_betwixt", "lake-owed-test-betwixt", By::Take);
}
