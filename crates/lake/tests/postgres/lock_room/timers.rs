//! What the lake's own timers send, which no caller waits on: they take
//! their turn at the gate as a read does, so no write waits behind them.

use super::*;

/// Each round locks every month of its dataset's ranges: it waits its turn
/// before it holds a head, is refused by its time with nothing removed, and
/// the next round removes them.
#[test]
fn retention_past_the_share_waits_its_turn_and_the_next_round_removes() {
    let lake = Lake::of(2);
    let [dataset, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let its_own = 16 * MONTHS;
    let store = lake.member(4).with_waits(Duration::from_millis(300));
    let store = Arc::new(store.with_lock_budget(its_own));
    let round = || store.remove_before(dataset, 2, "a test's", 3);
    let (go, reading) = held(&store, other);
    let waits = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || store.remove_before(&dataset, 2, "a test's", 3))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(lake.begun(), 1, "the read's alone: it holds nothing");
    let said = waits.join().unwrap().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(round().unwrap(), 1, "the next round's");
    assert_eq!(store.locks_in_flight().1, 0);
}

/// No wait makes room for one past the whole budget, and what its dataset's
/// licence says is not kept is removed all the same: it goes alone.
#[test]
fn retention_past_the_whole_budget_goes_alone() {
    let lake = Lake::of(2);
    let store = lake.member(2).with_lock_budget(A_READ);
    let removed = store.remove_before(&lake.datasets[0], 2, "a test's", 3);
    assert_eq!(removed.unwrap(), 1);
}

/// Another session of the lake's server, holding `locks` in its lock table.
fn holding(lake: &Lake, locks: u64) -> postgres::Client {
    let mut other = lake.raw();
    let sql = "SELECT pg_advisory_lock(n) FROM generate_series(1, $1::bigint) n";
    other.query(sql, &[&(locks as i64)]).unwrap();
    other
}

/// A store of a member whose share is an eighth of `budget`, its waits short.
fn an_eighth_of(lake: &Lake, budget: u64) -> PostgresStore {
    let store = lake.member(2).with_waits(Duration::from_millis(400));
    store.among(16).with_lock_budget(budget)
}

/// One that fits the budget goes alone at the end of its wait where the
/// server's other sessions leave it none, as one past the budget goes at
/// once: but never where they and it would pass twice the budget.
#[test]
fn retention_its_server_has_no_room_for_goes_at_the_end_of_its_wait() {
    let lake = Lake::of(2);
    let its_own = 16 * MONTHS;
    let budget = its_own + 40;
    let store = an_eighth_of(&lake, budget);
    let round = || store.remove_before(&lake.datasets[0], 2, "a test's", 3);
    let others = holding(&lake, 2 * budget);
    let said = round().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert!(said.contains("its server's other sessions hold"), "{said}");
    drop(others);
    let _others = holding(&lake, budget - 40);
    assert_eq!(round().unwrap(), 1);
    // A read's end is its refusal, as it was.
    let read = store.read(&latest_query(&lake.datasets[1], "INS-1", true));
    let said = read.unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
}

/// The scrub never goes past the budget: its run ends at the first statement
/// its server has no room for. What it filled in before that stays, and the
/// next run fills in only what still lacks a digest. (Its name is from when a
/// scrub refused went at the end of its waits, and the commit that made it so
/// names it.)
#[test]
fn a_scrub_whose_server_has_no_room_for_it() {
    let lake = Lake::of(2);
    let every_month = 16 * 2 * MONTHS;
    let budget = 3 * every_month;
    let store = Arc::new(an_eighth_of(&lake, budget));
    let digests = || -> i64 {
        let sql = "SELECT count(digest) FROM lake_row";
        lake.raw().query_one(sql, &[]).unwrap().get(0)
    };
    // The first statement, begun with room, stops at a row held.
    let mut raw = lake.raw();
    raw.execute("UPDATE lake_row SET digest = NULL", &[])
        .unwrap();
    let mut row = raw.transaction().unwrap();
    row.execute("SELECT 1 FROM lake_row FOR UPDATE", &[])
        .unwrap();
    let scrubbing = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || store.scrub())
    };
    let in_flight = || store.locks_in_flight().1;
    assert!(soon(|| in_flight() == every_month), "{}", in_flight());
    let others = holding(&lake, budget);
    row.rollback().unwrap();
    let said = scrubbing.join().unwrap().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert_eq!(digests(), 2, "filled in before the run was cut");
    // Refused at its first statement too, with nothing changed.
    let sql = "UPDATE lake_row SET digest = NULL WHERE dataset = $1";
    raw.execute(sql, &[&lake.datasets[0]]).unwrap();
    assert!(store.scrub().is_err());
    assert_eq!(digests(), 1);
    drop(others);
    let scrubbed = store.scrub().unwrap();
    assert_eq!((scrubbed.filled, scrubbed.checked), (1, 2));
}

/// Each round refused is said at ERROR with its dataset, and that its rows
/// are still held: the next asks again, and removes them once there is room.
#[test]
fn a_round_of_retention_refused_is_said_each_time_and_the_next_asks_again() {
    // Never driven: the served lake's own timer makes no round beside these.
    let runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = { runtime }.build().unwrap();
    let _on = runtime.enter();
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0][..];
    let budget = 16 * MONTHS + 40;
    let store: Arc<dyn Store> = Arc::new(an_eighth_of(&lake, budget));
    let groups = meridian_changes::groups::Groups::new(0, 1).unwrap();
    let served = ha_lake_over(Arc::clone(&store), groups, "coinbase-1", dataset);
    let mut licensed = kept(&[dataset]);
    licensed.licences = vec![meridian_pb::v1::DatasetLicence {
        dataset: dataset.to_string(),
        kept: true,
        retention_days: 1,
        ..Default::default()
    }];
    served.configured(&licensed);
    let others = holding(&lake, 2 * budget);
    let heard = super::super::silent::Heard::default();
    let rounds = |n: usize| {
        for _ in 0..n {
            tracing::subscriber::with_default(heard.clone(), || served.apply_retention());
        }
        let heard = heard.0.lock().unwrap();
        let said = heard.iter().filter(|line| {
            line.starts_with("ERROR ")
                && line.contains(&format!("dataset=\"{dataset}\""))
                && line.contains("past their retention are still held")
        });
        said.count()
    };
    let removed = || {
        let removals = store.removals().unwrap();
        removals.iter().filter(|of| of.dataset == dataset).count()
    };
    assert_eq!(rounds(2), 2, "{:?}", heard.0.lock().unwrap());
    assert_eq!(removed(), 0);
    drop(others);
    assert_eq!(rounds(1), 2, "removed, and nothing more said");
    assert_eq!(removed(), 1);
}

/// A licence lengthened, or set to keep for ever, or its dataset taken out
/// of the configuration, as a round of retention waits its turn: no row goes
/// that is now kept.
#[test]
fn retention_keeps_what_a_licence_changed_as_it_waited_keeps() {
    // Never driven: the served lake's own timer makes no round beside these.
    let runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = { runtime }.build().unwrap();
    let _on = runtime.enter();
    let lake = Lake::of(2);
    let dataset = &lake.datasets[0][..];
    let store = lake.member(4).with_waits(Duration::from_secs(20));
    let store = Arc::new(store.with_lock_budget(16 * MONTHS));
    let served = ha_lake(&store, "coinbase-1", dataset);
    let licensed = |of: &[&str], retention_days| {
        let mut licensed = kept(of);
        licensed.licences = vec![meridian_pb::v1::DatasetLicence {
            dataset: dataset.to_string(),
            kept: true,
            retention_days,
            ..Default::default()
        }];
        served.configured(&licensed);
    };
    // Its row was recorded in 1970: a hundred years keep it.
    let named = &[dataset][..];
    for (of, days, removed) in [
        (named, 0, 0),
        (named, 36_500, 0),
        (&[], 1, 0),
        (named, 2, 1),
    ] {
        licensed(named, 1);
        let (go, reading) = held(&store, &lake.datasets[1]);
        std::thread::scope(|s| {
            let round = s.spawn(|| served.apply_retention());
            assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
            licensed(of, days);
            go.send(()).unwrap();
            round.join().unwrap();
        });
        reading.join().unwrap();
        let removals = store.removals().unwrap();
        let why = removals.iter().filter(|of| of.dataset == dataset);
        let why: Vec<_> = why.map(|of| of.why.contains(": 2 days")).collect();
        assert_eq!(why, vec![true; removed], "{of:?}: {days} days");
    }
}

/// A licence lengthened, or set to keep for ever, as the rows go takes the
/// round back; one shortened meanwhile leaves what the round took gone.
#[test]
fn retention_keeps_what_a_licence_changed_as_its_rows_went_keeps() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0][..];
    let store = lake.member(2);
    for (then, removed) in [(None, 0), (Some(1), 0), (Some(3), 1)] {
        let asked = std::cell::Cell::new(0);
        let past = || {
            let before = if asked.replace(asked.get() + 1) == 0 {
                Some(2)
            } else {
                then
            };
            before.map(|recorded_before_ns| meridian_lake::store::Past {
                recorded_before_ns,
                why: "a test's".into(),
            })
        };
        let round = store.remove_past(dataset, &past, 3);
        assert_eq!(asked.get(), 2, "{then:?}");
        let removals = store.removals().unwrap();
        let its = removals.iter().filter(|of| of.dataset == dataset);
        assert_eq!(its.count(), removed, "{then:?}: {round:?}");
        assert_eq!(round.is_ok(), removed == 1, "{then:?}: {round:?}");
    }
}

/// The scrub reads and writes every month the lake keeps, on a store of its
/// own beside its member's: it waits its turn at the member's gate, holding
/// nothing. Refused room by its time, the round ends in the words of a full
/// lock table, which are no finding, and the next does it.
#[test]
fn a_scrub_past_the_share_waits_its_turn_and_the_next_round_scrubs() {
    let lake = Lake::of(2);
    let tables = LockTables::default();
    let store = lake.member(4).sharing(&tables);
    let store = Arc::new(store.with_lock_budget(16 * 2 * MONTHS));
    let scrubs = lake.member(1).with_waits(Duration::from_millis(300));
    let scrubs = Arc::new(scrubs.sharing(&tables));
    let (go, reading) = held(&store, &lake.datasets[0]);
    let waits = {
        let scrubs = Arc::clone(&scrubs);
        std::thread::spawn(move || scrubs.scrub())
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(lake.begun(), 1, "the read's alone: it holds nothing");
    let said = waits.join().unwrap().unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    go.send(()).unwrap();
    reading.join().unwrap();
    let scrubbed = scrubs.scrub().unwrap();
    assert_eq!((scrubbed.checked, scrubbed.findings.len()), (2, 0));
    assert_eq!(store.locks_in_flight().1, 0);
}

/// A scrub's place is each statement's, given back before the next is asked
/// for: a read asked meanwhile goes between two of them, not after them all.
#[test]
fn a_scrub_gives_its_place_back_between_its_statements() {
    let lake = Lake::of(2);
    let dataset = lake.datasets[0].clone();
    let every_month_written = 16 * 2 * MONTHS;
    let tables = LockTables::default();
    let store = lake.member(4).sharing(&tables);
    let store = Arc::new(store.with_waits(Duration::from_secs(20)));
    let scrubs = lake.member(1).with_waits(Duration::from_secs(20));
    let scrubs = scrubs
        .sharing(&tables)
        .with_lock_budget(every_month_written);
    // A row with no digest, held: the scrub's first statement stops at it.
    let mut raw = lake.raw();
    raw.execute("UPDATE lake_row SET digest = NULL", &[])
        .unwrap();
    let mut row = raw.transaction().unwrap();
    row.execute("SELECT 1 FROM lake_row FOR UPDATE", &[])
        .unwrap();
    let scrubbing = std::thread::spawn(move || scrubs.scrub());
    let in_flight = || store.locks_in_flight().1;
    assert!(
        soon(|| in_flight() == every_month_written),
        "{} counted",
        in_flight()
    );
    let reading = {
        let store = Arc::clone(&store);
        std::thread::spawn(move || held(&store, &dataset))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    row.rollback().unwrap();
    let (go, reading) = reading.join().unwrap();
    // Stopped at its row: the scrub's next statement waits for it.
    assert!(soon(|| store.locks_in_flight().2 == 1), "the scrub is done");
    assert_eq!(in_flight(), A_READ);
    assert!(!scrubbing.is_finished());
    go.send(()).unwrap();
    reading.join().unwrap();
    let scrubbed = scrubbing.join().unwrap().unwrap();
    assert_eq!((scrubbed.filled, scrubbed.checked), (2, 2));
}
