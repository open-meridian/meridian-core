//! What a reader starting beside one silent database of the lake's reads of
//! the two (M2 6.2; the CTO's ruling 1225x, 1): the one that answers whole,
//! and nothing of the other until it is there, at this release's schema and
//! seeded.

use super::*;
use meridian_changes::answering::NOT_ANSWERING;
use meridian_changes::as_read::ANSWERS_WITHIN;
use meridian_changes::scratch::silence::Silence;
use meridian_lake::{hot, reader, service};
use std::time::Instant;

#[test]
fn a_database_is_read_by_a_starting_reader_once_it_answers_verified_and_seeded() {
    let lake = Lake::new();
    let near = lake.standing_in(0, "start-near").0;
    let far = lake.standing_in(1, "start-far").0;
    let writers = [0, 1].map(|d: usize| PostgresStore::connect(&lake.urls[d], 1).unwrap());
    writers[0].stamp_generation(3).unwrap();
    let silence = Silence::before(&lake.urls[1]);
    silence.falls();

    let since = Instant::now();
    let reached = [lake.urls[0].to_string(), silence.through(&lake.urls[1])];
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 2).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    // Never dropped: a session with a server that never answers waits for
    // it as it ends.
    std::mem::forget(stores.clone());
    assert!(since.elapsed() < ANSWERS_WITHIN, "it waited to be made");

    let named: BTreeMap<String, Option<u32>> =
        [(near.clone(), Some(0)), (far.clone(), Some(1))].into();
    let read = || PostgresStore::heads_to_begin(&stores, &named).unwrap();
    let left = |because: &str| {
        let answered = read();
        assert!(answered.heads.contains_key(&near), "{answered:?}");
        assert!(!answered.heads.contains_key(&far), "{answered:?}");
        assert!(!answered.silent.contains_key(&near), "{answered:?}");
        let silent = &answered.silent[&far];
        assert_eq!(silent.database, 1);
        assert!(silent.why.contains(because), "{}", silent.why);
    };
    // What a silent one costs each look and each reconcile: its first ask,
    // and each after it.
    for ask in ["first", "next"] {
        let since = Instant::now();
        left(NOT_ANSWERING);
        let took = since.elapsed();
        println!("the {ask} ask beside a silent database took {took:?}");
        assert!(took < 2 * ANSWERS_WITHIN, "{took:?}");
    }

    // There, and its migrate has not stamped it: its items may be missing
    // from the record, so it is not read as holding what it says.
    silence.ends();
    left("not seeded");
    let mut far_admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    writers[1].stamp_generation(3).unwrap();
    let mut version = |by: i64| {
        let moved = "UPDATE lake_schema_migration SET version = version + $1
                      WHERE version = (SELECT max(version) FROM lake_schema_migration)";
        far_admin.execute(moved, &[&by]).unwrap();
    };
    version(1);
    left("newer than this binary");
    // A reader already running reads it as before (M2 2.5).
    let running = PostgresStore::heads_to_reconcile(&stores, &named).unwrap();
    assert!(running.silent.is_empty(), "{running:?}");
    assert!(running.heads.contains_key(&near) && running.heads[&far].sequence > 0);
    version(-1);
    let head = "UPDATE lake_change_head SET sequence = $1 WHERE partition = 'control'";
    for (d, at) in [(0, 7i64), (1, 9)] {
        let mut admin = postgres::Client::connect(&lake.urls[d], postgres::NoTls).unwrap();
        assert_eq!(admin.execute(head, &[&at]).unwrap(), 1);
    }
    let answered = read();
    assert!(answered.silent.is_empty(), "{answered:?}");
    assert!(answered.heads[&near].sequence > 0 && answered.heads[&far].sequence > 0);
    assert_eq!(answered.control, Some(7.into()), "database 0's");
    assert!(!answered.heads.contains_key("control"), "{answered:?}");
}

/// A database not migrated to this release yet answers: it is refused, not
/// taken for one that did not answer, or a running reader that finds an item
/// new there waits, unready, for the migrate.
#[test]
fn a_database_behind_this_release_is_refused_to_a_starting_reader_not_unheard() {
    let lake = Lake::new();
    lake.standing_in(0, "behind-near");
    let far = lake.standing_in(1, "behind-far").0;
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect(&lake.urls[d], 2).unwrap();
        store.stamp_generation(3).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    let mut admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    let behind = "UPDATE lake_schema_migration SET version = -version
                   WHERE version = (SELECT max(version) FROM lake_schema_migration)";
    assert_eq!(admin.execute(behind, &[]).unwrap(), 1);

    let named = [(far.clone(), Some(1))].into();
    let start = PostgresStore::heads_to_begin(&stores, &named).unwrap();
    let why = &start.silent[&far].why;
    assert!(why.contains("this binary expects"), "{why}");
    assert!(start.unheard.is_empty(), "{start:?}");
}

/// A replica silent on one database: each read of the record's past is the
/// primary's, after what the failed ask of the replica waits.
#[test]
fn a_read_beside_a_replica_silent_on_one_database_waits_for_its_ask_and_no_more() {
    let lake = Lake::new();
    let (near, subject) = lake.standing_in(0, "replica-near");
    let silence = Silence::before(&lake.urls[1]);
    silence.falls();
    let groups = Groups::new(0, 2).unwrap();
    let reached = [lake.urls[0].to_string(), silence.through(&lake.urls[1])];
    let replicas = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 4).unwrap();
        let store = store.with_groups(groups).with_databases(2);
        Arc::new(store.in_database(d as u32))
    });
    std::mem::forget(replicas.clone());
    let primary: Arc<dyn Store> = lake.fresh().0[0].clone();
    let hot =
        meridian_lake::hot::HotStore::new(primary.clone(), meridian_lake::hot::Bounds::DEFAULT);
    let replica: Arc<dyn Store> = Arc::new(Spread::new(replicas.to_vec(), groups));
    let applied = Arc::new(BTreeMap::new);
    let reader = meridian_lake::reader::ReaderStore::new(hot, primary, Some(replica), applied);
    for read in ["first", "next", "third"] {
        let since = Instant::now();
        let asked = Query {
            as_of_ns: i64::MAX - 1,
            ..latest_query(&near, &subject, false)
        };
        reader.read(&asked).unwrap();
        let took = since.elapsed();
        println!("the {read} read beside a silent replica took {took:?}");
        assert!(took < 2 * ANSWERS_WITHIN, "{took:?}");
    }
}

/// A reader member's lake over `store`, asked over a bus as its askers do.
pub(super) struct Reading {
    pub(super) lake: OffRuntime<Arc<service::Lake>>,
    offers: Arc<super::super::routed::on_any::Offers>,
    _runtime: OffRuntime<tokio::runtime::Runtime>,
}

impl Reading {
    pub(super) fn over(store: Arc<dyn Store>) -> Reading {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let offers: Arc<super::super::routed::on_any::Offers> = Arc::default();
        let clock = Arc::new(SystemClock);
        let bus = meridian_bus::Bus::single("lake-0", offers.clone(), clock.clone());
        bus.serve_only(meridian_bus::read_after::is_read);
        let lake = runtime.block_on(async { service::serve(Arc::new(bus), store, clock) });
        Reading {
            lake: OffRuntime::new(lake),
            offers,
            _runtime: OffRuntime::new(runtime),
        }
    }

    /// `asked` of `topic` by `instance`'s plugin: the reply, or the refusal.
    pub(super) fn ask<R: prost::Message + Default>(
        &self,
        instance: &str,
        topic: &str,
        kind: &str,
        asked: impl prost::Message,
    ) -> Result<R, String> {
        let handler = self.offers.offered.lock().unwrap()[topic].clone();
        let answered = handler(meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                topic: topic.into(),
                publisher_instance_id: instance.into(),
                account_scope_applies: true,
                ..Default::default()
            }),
            payload_type: kind.into(),
            payload: asked.encode_to_vec(),
        });
        answered.map(|(_, reply)| R::decode(&reply[..]).unwrap())
    }

    /// The trades of `subject` listed to `instance`: those of the moment
    /// `at_ns` in each dataset it may read, or, naming none, the last it
    /// recorded itself.
    pub(super) fn trades(
        &self,
        instance: &str,
        subject: &str,
        at_ns: Option<i64>,
    ) -> Result<meridian_domain::v1::ListTradesReply, String> {
        let asked = meridian_domain::v1::ListTradesRequest {
            subjects: vec![SubjectRef {
                entity_id: subject.into(),
                ..Default::default()
            }],
            latest_recorded: at_ns.is_none(),
            valid_from_ns: at_ns.unwrap_or_default(),
            valid_until_ns: at_ns.map_or(0, |at| at + 1),
            ..Default::default()
        };
        let kind = "meridian.v1.ListTradesRequest";
        self.ask(instance, service::LIST_TRADES, kind, asked)
    }
}

/// What `ask` answers, asked again while it is told to: the reader's own
/// loader reads beside it, and what either could not read says so.
fn asked_again<R>(ask: impl Fn() -> Result<R, String>) -> R {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        match ask() {
            Ok(answered) => return answered,
            Err(why) => assert!(why.contains("ask again") && Instant::now() < until, "{why}"),
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A reader started with database 0 silent has read no configuration: which
/// datasets there are, what each serves and who may read it. What depends on
/// it is refused, to be asked again, never answered as of a deployment with
/// no dataset; and is answered once the database is, though nothing changes
/// the configuration and no event says it again.
#[test]
fn a_reader_started_beside_a_silent_first_database_refuses_until_it_reads_the_configuration() {
    begun_beside_a_silent_first_database(true);
}

/// The same, its row group 0's, whose home the silent database is: the row
/// is read where it stands once that database says it holds no more of it.
#[test]
fn a_reader_started_beside_its_rows_silent_home_refuses_until_it_reads_the_configuration() {
    begun_beside_a_silent_first_database(false);
}

/// A read of a range standing away from its group's home chooses by the
/// head its own look read: it asks its database for one session, never a
/// second while it holds the pool's last.
#[test]
fn a_read_of_a_range_away_from_home_takes_one_session_of_its_database() {
    let lake = Lake::new();
    let (far, subject) = lake.standing_in(1, "one-session");
    let groups = Groups::new(0, 2).unwrap();
    let stores = (0..2u32).map(|d| {
        let store = PostgresStore::connect(&lake.urls[d as usize], 1).unwrap();
        Arc::new(store.with_groups(groups).with_databases(2).in_database(d))
    });
    let member = Spread::new(stores.collect(), groups);
    let read = member.read(&first_day(&far, &subject)).unwrap();
    assert_eq!(read.len(), 1, "{read:?}");
}

/// Retention by another group's writer, of a range away from home: the head
/// it compares is its own look's, never a second session's of a pool that
/// has none left, asked for under the dataset's lock. Before, it waited the
/// pool's time out, then aged the range out as a copy of its own.
#[test]
fn retention_beside_a_range_away_from_home_takes_one_session_of_its_database() {
    let lake = Lake::new();
    let (far, _) = lake.standing_in(1, "one-session-aged");
    let groups = Groups::new(1, 2).unwrap();
    let stores = (0..2u32).map(|d| {
        let store = PostgresStore::connect(&lake.urls[d as usize], 1).unwrap();
        Arc::new(store.with_groups(groups).with_databases(2).in_database(d))
    });
    let member = Spread::new(stores.collect(), groups);
    let removed = member.remove_before(&far, 5_000, "a test", 6_000);
    assert_eq!(removed.unwrap(), 0, "group 0's to age out");
    assert_eq!(lake.rows(1, &far), 1);
}

fn begun_beside_a_silent_first_database(at_home: bool) {
    let mut lake = Lake::new();
    let (far, subject) = lake.standing_in(1, "unread-far");
    let writers = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect(&lake.urls[d], 1).unwrap();
        store.with_groups(Groups::new(0, 2).unwrap())
    });
    writers[1].adopt().unwrap();
    let at = SystemClock.now_ns();
    let row = trade(&far, "t1", &subject, at);
    writers[1].record(&far, vec![row], 2_000).unwrap();
    let listed = listed_series(&far, &subject, "s1", "2027-01-15", false);
    writers[1].record(&far, vec![listed], 2_000).unwrap();
    writers[1].stamp_generation(1).unwrap();
    if at_home {
        // Group 1's, whose home database 1 is: nothing of it is asked of database 0.
        let mut admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
        let its = "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1";
        assert_eq!(admin.execute(its, &[&far]).unwrap(), 1);
    }
    let mut first = kept(&[&far]);
    let serves = first.datasets[0].declaration.as_mut().unwrap();
    serves.data_types.push(DataType::Series.name().into());
    writers[0].keep_configuration(&first).unwrap();

    let silence = Silence::before(&lake.urls[0]);
    lake.reached[0] = silence.through(&lake.urls[0]);
    let record = super::super::moves::record_of("lake_unread", &far, 2, (1, 1));
    let begun = Arc::new(meridian_changes::not_begun::NotBegun::new("lake"));
    let primary = super::not_begun::reads(&lake, &record, &begun) as Arc<dyn Store>;
    let reading = || {
        let hot = hot::HotStore::new(primary.clone(), hot::Bounds::DEFAULT);
        let at = BTreeMap::from([(far.clone(), 3)]);
        let applied = Arc::new(move || at.clone());
        Reading::over(reader::ReaderStore::new(
            hot,
            primary.clone(),
            None,
            applied,
        ))
    };
    silence.falls();
    let (reader, told) = (reading(), reading());
    let expirations = |of: &Reading| {
        let asked = meridian_domain::v1::ListExpirationsRequest {
            underlying_id: subject.clone(),
            ..Default::default()
        };
        let kind = "meridian.v1.ListExpirationsRequest";
        let reply: Result<meridian_domain::v1::ListExpirationsReply, String> =
            of.ask("reporting-1", service::LIST_EXPIRATIONS, kind, asked);
        reply
    };
    let refused = |of: &Reading| {
        let answers = [
            ("its expirations", expirations(of).map(|r| format!("{r:?}"))),
            (
                "its trades",
                of.trades("reporting-1", &subject, Some(at))
                    .map(|r| format!("{r:?}")),
            ),
            (
                "the last recorded",
                of.trades("coinbase-1", &subject, None)
                    .map(|r| format!("{r:?}")),
            ),
        ];
        for (what, answered) in answers {
            let why = answered.expect_err(what);
            let named = why.contains("configuration") && why.contains("database 0");
            assert!(named && why.contains("ask again"), "{what}: {why}");
        }
    };
    refused(&reader);
    // Still silent as it is asked for again: nothing is read of it.
    reader.lake.read_configuration_again().unwrap_err();
    refused(&reader);

    // One that hears the configuration changed meanwhile holds what it heard.
    let mut heard = first.clone();
    heard.entitlements.clear();
    heard.changed_at_ns += 1;
    told.lake.configured(&heard);
    assert!(told.lake.config().entitlements.is_empty());

    silence.ends();
    let until = Instant::now() + Duration::from_secs(10);
    while let Err(failed) = reader.lake.read_configuration_again() {
        assert!(Instant::now() < until, "{failed}");
        std::thread::sleep(Duration::from_millis(50));
    }
    told.lake.read_configuration_again().unwrap();
    assert_eq!(told.lake.config().changed_at_ns, heard.changed_at_ns);
    assert!(
        told.lake.config().entitlements.is_empty(),
        "what is kept is older"
    );

    assert_eq!(reader.lake.config().changed_at_ns, first.changed_at_ns);
    let listed = asked_again(|| expirations(&reader));
    assert_eq!(listed.expirations.len(), 1, "{listed:?}");
    let traded = asked_again(|| reader.trades("reporting-1", &subject, Some(at)));
    assert_eq!(traded.trades.len(), 1, "{traded:?}");
    let own = asked_again(|| reader.trades("coinbase-1", &subject, None));
    assert_eq!(own.trades.len(), 1, "{own:?}");
    record.drop_now();
}
