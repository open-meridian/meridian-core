//! An answer of the owner map waits no longer than its bound, whatever holds
//! it: a locked table, the pool, or one after the other.

use super::*;

/// Nothing in an answer waits past its bound: not the configuration a
/// plugin's scope is read from, and not the record. Each held locked, an
/// asker is told the record is silent inside its own deadline.
#[test]
fn a_locked_table_is_unavailable_inside_the_askers_deadline() {
    let (url, store, _record) = mapped("map_locked");
    feed_and_signal(&store);
    let store: Arc<dyn Store> = Arc::new(Shared::new(Arc::new(store)));
    for table in [
        "config_known_plugin",
        "ownership_shape",
        "ownership_assignment",
    ] {
        let mut holder = client(&url);
        let mut held = holder.transaction().unwrap();
        held.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
            .unwrap();
        let (tell, answer) = std::sync::mpsc::channel();
        let asker = Arc::clone(&store);
        std::thread::spawn(move || {
            let asked_at = Instant::now();
            let said = answered(
                asker.as_ref(),
                &plugin("signal-1"),
                &ReadOwnerMapRequest::default(),
                1024 * 1024,
            );
            let _ = tell.send((said, asked_at.elapsed()));
        });
        let said = answer.recv_timeout(meridian_bus::constants::REQUEST_DEADLINE_DEFAULT_SECONDS);
        drop(held);
        let (said, took) = said.unwrap_or_else(|_| panic!("{table} locked: no answer"));
        let refused = said.unwrap_err();
        assert!(refused.contains("unavailable"), "{table}: {refused}");
        // The mark the bus answers a component's own load by, in its place.
        assert!(
            !refused.contains(meridian_bus::CANCELLED_QUERY),
            "{table}: {refused}"
        );
        assert!(took < Duration::from_secs(3), "{table}: {took:?}");
    }
    let reply = answered(
        store.as_ref(),
        &plugin("signal-1"),
        &ReadOwnerMapRequest::default(),
        1024 * 1024,
    );
    assert_eq!(reply.unwrap().entries.len(), 1, "and answers after");
}

/// The slack a loaded machine is given around the bound: under an asker's
/// deadline of 5 seconds.
const SLACK: Duration = Duration::from_millis(1500);

/// `signal-1`'s listing asked of `store`: refused UNAVAILABLE, at the bound
/// and not before or long after.
fn unavailable_at_the_bound(store: &dyn Store) {
    let asked_at = Instant::now();
    let refused = answered(
        store,
        &plugin("signal-1"),
        &ReadOwnerMapRequest::default(),
        1024 * 1024,
    )
    .unwrap_err();
    let took = asked_at.elapsed();
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );
    assert!(
        !refused.contains(meridian_bus::CANCELLED_QUERY),
        "{refused}"
    );
    assert!(took >= BOUND - Duration::from_millis(100), "{took:?}");
    assert!(took < BOUND + SLACK, "{took:?}");
}

/// Every connection of the pool's held by other answers: the wait for one
/// is the answer's own bound, never the pool's, which is longer than any
/// asker waits.
#[test]
fn an_exhausted_pool_is_unavailable_at_the_bound() {
    let (url, _store, _record) = mapped("map_pool");
    let store = PostgresStore::connect(&url, 1).unwrap();
    feed_and_signal(&store);
    std::thread::scope(|scope| {
        let (taken, is_taken) = std::sync::mpsc::channel();
        // Dropped where this fails, which frees the holder too.
        let (free, freed) = std::sync::mpsc::channel::<()>();
        let store = &store;
        let holder = scope.spawn(move || {
            // Held inside an answer, which has the pool's one connection.
            store.owner_map(Default::default(), None, Duration::from_secs(60), &|_| {
                taken.send(()).unwrap();
                let _ = freed.recv();
                Err("held".into())
            })
        });
        is_taken.recv().unwrap();
        unavailable_at_the_bound(store);
        free.send(()).unwrap();
        assert_eq!(holder.join().unwrap().unwrap_err(), "held");
    });
    assert_eq!(
        answered(
            &store,
            &plugin("signal-1"),
            &Default::default(),
            1024 * 1024
        )
        .unwrap()
        .entries
        .len(),
        1,
        "and answers once one is free"
    );
}

/// The bound is one for the whole answer: two locks waited for in turn, each
/// let go inside it, the second past it, and the answer is not given a new
/// bound for each.
#[test]
fn two_waits_in_turn_share_the_one_bound() {
    let (url, store, _record) = mapped("map_shared_bound");
    feed_and_signal(&store);
    let mut holders = [client(&url), client(&url)];
    let [first, second] = &mut holders;
    let mut first = first.transaction().unwrap();
    let mut second = second.transaction().unwrap();
    first
        .batch_execute("LOCK TABLE config_known_plugin IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    second
        .batch_execute("LOCK TABLE ownership_shape IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    std::thread::scope(|scope| {
        let asker = scope.spawn(|| unavailable_at_the_bound(&store));
        std::thread::sleep(Duration::from_millis(1200));
        drop(first);
        // 1.8 s after the first: inside a bound of its own, past the one.
        std::thread::sleep(Duration::from_millis(1800));
        drop(second);
        asker.join().unwrap();
    });
    let reply = answered(
        &store,
        &plugin("signal-1"),
        &Default::default(),
        1024 * 1024,
    );
    assert_eq!(reply.unwrap().entries.len(), 1, "and answers after");
}
