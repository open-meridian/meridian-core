//! One of the lake's databases silent as a frozen server is: it takes each
//! session and answers none (M2 6.2; DL 2026-12-25, "CTO batch 1225c", A3).
//! What it holds is refused by its name within the bound, and what the
//! other holds is served, however many ask for the first.

use super::*;
use meridian_changes::answering::NOT_ANSWERING;
use meridian_changes::as_read::{ANSWERS_WITHIN, LISTS_WITHIN};
use meridian_changes::scratch::silence::Silence;
use std::time::Instant;

/// The handlers a member answers its bus with at once (`crates/budget`,
/// `HANDLERS_AT_ONCE`).
const HANDLERS: usize = 16;

/// How soon a request of a healthy database is answered beside a silent
/// one: the first asks of the silent one held a handler for their bound.
const BESIDE_WITHIN: Duration = Duration::from_millis(4 * ANSWERS_WITHIN.as_millis() as u64);

/// How soon one ask of the silent database is refused: at its bound, and a
/// slow machine's share.
const REFUSED_WITHIN: Duration = Duration::from_millis(2 * ANSWERS_WITHIN.as_millis() as u64);

/// How long anything here is waited for.
const AT_MOST: Duration = Duration::from_secs(20);

/// A dataset with a row in each of two databases, the second behind a
/// listener that can fall silent, and a member that has read both.
struct Frozen {
    silence: Silence,
    member: Arc<Spread>,
    near: (String, String),
    far: (String, String),
    /// Dropped as the test ends, its member's sessions never answering.
    _made: (Vec<Swept>, Swept),
}

fn frozen(tag: &str) -> Frozen {
    let mut lake = Lake::new();
    let silence = Silence::before(&lake.urls[1]);
    lake.reached[1] = silence.through(&lake.urls[1]);
    let near = lake.standing_in(0, &format!("{tag}-near"));
    let far = lake.standing_in(1, &format!("{tag}-far"));
    let (record, stores, member) = seated(&lake, &[(&near.0, 0), (&far.0, 1)], &[]);
    // Never dropped: a session with a server that never answers waits for
    // it as it ends.
    std::mem::forget(stores);
    let member = Arc::new(member);
    std::mem::forget(Arc::clone(&member));
    for (dataset, subject) in [&near, &far] {
        write(&member, dataset, subject, 2).unwrap();
        for (what, said) in reads(&member, dataset, subject) {
            assert_eq!(said, "rows", "{what} of {dataset}");
        }
    }
    Frozen {
        silence,
        member,
        near,
        far,
        _made: (lake.urls.iter().cloned().map(Swept).collect(), record),
    }
}

/// `ask` made on a thread of its own, and how long it took.
fn waited_for<T: Send + 'static>(
    what: &str,
    ask: impl FnOnce() -> T + Send + 'static,
) -> (T, Duration) {
    let began = Instant::now();
    let (said, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || said.send(ask()));
    let answer = answer.recv_timeout(AT_MOST);
    let answer = answer.unwrap_or_else(|_| panic!("{what}: held by a database that never answers"));
    (answer, began.elapsed())
}

/// Whether `why` refuses by the silent database's name.
fn by_name(why: &str) -> bool {
    why.contains("the lake's database 1") && why.contains(NOT_ANSWERING)
}

/// More reads of a dataset in the silent database than its member has
/// handlers, each holding one until it is answered: reads of another in the
/// first behind them are answered within their bound, and each of the
/// silent one's is refused by its name.
#[test]
fn reads_of_a_silent_database_hold_no_member_from_answering_for_another() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let f = frozen("handlers");
    f.silence.falls();
    let faults = runtime.block_on(async {
        let handlers = Arc::new(tokio::sync::Semaphore::new(HANDLERS));
        let mut asked = tokio::task::JoinSet::new();
        let mut asks = |silent: bool, (dataset, subject): &(String, String)| {
            let (member, handlers) = (Arc::clone(&f.member), Arc::clone(&handlers));
            let query = first_day(dataset, subject);
            asked.spawn(async move {
                let began = Instant::now();
                let handler = handlers.acquire_owned().await.unwrap();
                let answered = tokio::task::spawn_blocking(move || {
                    let _handler = handler;
                    let read = member.read(&query).map(|rows| rows.len());
                    read.map_err(|failed| failed.to_string())
                });
                (silent, answered.await.unwrap(), began.elapsed())
            });
        };
        (0..HANDLERS * 2).for_each(|_| asks(true, &f.far));
        tokio::time::sleep(Duration::from_millis(50)).await;
        (0..4).for_each(|_| asks(false, &f.near));
        let mut faults = Vec::new();
        let all = async {
            while let Some(done) = asked.join_next().await {
                match done.unwrap() {
                    (true, Err(why), took) if by_name(&why) && took < BESIDE_WITHIN => {}
                    (false, Ok(1), took) if took < BESIDE_WITHIN => {}
                    other => faults.push(format!("{other:?}")),
                }
            }
        };
        if tokio::time::timeout(AT_MOST, all).await.is_err() {
            faults.push(format!("{} reads not answered", asked.len()));
        }
        asked.detach_all();
        faults
    });
    runtime.shutdown_background();
    assert!(faults.is_empty(), "{faults:#?}");
}

/// Every read of a dataset in the silent database, and a write to it: each
/// refused by the database's name within the bound, to be asked again; and
/// served once it answers.
#[test]
fn an_act_or_a_read_of_a_silent_database_is_refused_by_its_name_and_served_once_it_answers() {
    let f = frozen("named");
    f.silence.falls();
    let (dataset, subject) = f.far.clone();
    let mut faults = Vec::new();
    for _ in 0..2 {
        let (member, d, s) = (Arc::clone(&f.member), dataset.clone(), subject.clone());
        let (said, took) = waited_for("the reads", move || reads(&member, &d, &s));
        if took >= REFUSED_WITHIN * said.len() as u32 {
            faults.push(format!("the reads took {took:?}"));
        }
        faults.extend(
            said.iter()
                .filter(|(_, said)| !by_name(said))
                .map(|not| format!("{not:?}")),
        );
        let (member, d, s) = (Arc::clone(&f.member), dataset.clone(), subject.clone());
        let (said, took) = waited_for("a write", move || write(&member, &d, &s, 3));
        match said {
            Err(StoreError::Unavailable(why)) if by_name(&why) && took < REFUSED_WITHIN => {}
            other => faults.push(format!("a write: {other:?} in {took:?}")),
        }
    }
    assert!(faults.is_empty(), "{faults:#?}");
    let (near, near_subject) = &f.near;
    write(&f.member, near, near_subject, 3).expect("the first database answers");
    f.silence.ends();
    let until = Instant::now() + AT_MOST;
    while let Err(failed) = write(&f.member, &dataset, &subject, 3) {
        assert!(Instant::now() < until, "never served again: {failed}");
        std::thread::sleep(ANSWERS_WITHIN / 10);
    }
    for (what, said) in reads(&f.member, &dataset, &subject) {
        assert_eq!(said, "rows", "{what}");
    }
}

/// The tables a mover reads where its ranges stand by, locked in the second
/// database of `lake`, reached past its listener: each read of them waits.
fn locked(lake: &Lake) -> postgres::Client {
    let mut admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "BEGIN; LOCK TABLE lake_partition, lake_writer_group, lake_write_ahead \
             IN ACCESS EXCLUSIVE MODE",
        )
        .unwrap();
    admin
}

/// Returns once `reads` sessions wait for what `admin` holds.
fn waiting(admin: &mut postgres::Client, reads: i64) {
    let until = Instant::now() + AT_MOST;
    let sql = "SELECT count(*) FROM pg_locks WHERE NOT granted AND database =
               (SELECT oid FROM pg_database WHERE datname = current_database())";
    while admin.query_one(sql, &[]).unwrap().get::<_, i64>(0) < reads {
        assert!(Instant::now() < until, "{reads} reads never waited");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A read the broker delivers of a dataset in the silent database: refused
/// UNAVAILABLE with a retry-after, for a read is safe to send again whole.
/// What asking again does not end, a relation the database does not have,
/// has none. Before, both went out in words alone.
#[test]
fn a_read_of_a_silent_database_is_told_when_to_ask_again() {
    use meridian_domain::v1::{ListPricesReply, ListPricesRequest, SourceChoice, SubjectRef};
    use meridian_lake::service::LIST_PRICES;
    use prost::Message;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let f = frozen("told");
    let (dataset, subject) = &f.far;
    let mut read = kept(&[dataset]);
    let declared = read.datasets[0].declaration.as_mut().unwrap();
    declared.data_types = vec!["meridian.v1.Price".into()];
    let offers = Arc::new(super::super::routed::on_any::Offers::default());
    let groups = Groups::new(0, 2).unwrap();
    let member = f.member.clone();
    let (_bus, served) = ha_lake_on(offers.clone(), member, groups, "coinbase-1", dataset);
    served.configured(&read);
    let handler = offers.offered.lock().unwrap()[LIST_PRICES].clone();
    let ask = || {
        let request = ListPricesRequest {
            subjects: vec![SubjectRef {
                entity_id: subject.clone(),
                ..Default::default()
            }],
            sources: Some(SourceChoice {
                named_datasets: vec![dataset.clone()],
                ..Default::default()
            }),
            business_date: "2026-10-01".into(),
            ..Default::default()
        };
        let answered = handler(meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                topic: LIST_PRICES.into(),
                publisher_instance_id: "reporting-1".into(),
                ..Default::default()
            }),
            payload_type: "meridian.v1.ListPricesRequest".into(),
            payload: request.encode_to_vec(),
        });
        answered.map(|(_, reply)| ListPricesReply::decode(&reply[..]).unwrap().prices.len())
    };
    let status = |said: &str| meridian_bus::read_refusal_status(said).map(|(status, ..)| status);
    assert_eq!(ask(), Ok(1), "it reads");
    let run = |sql: &str| {
        let mut client = postgres::Client::connect(&f._made.0[1].0, postgres::NoTls).unwrap();
        client.batch_execute(sql).unwrap();
    };
    run("ALTER TABLE lake_row RENAME TO lake_row_away");
    let missing = ask();
    run("ALTER TABLE lake_row_away RENAME TO lake_row");
    let missing = missing.unwrap_err();
    assert!(missing.contains("[sqlstate 42P01]"), "{missing}");
    assert_eq!(status(&missing), None, "{missing}");
    f.silence.falls();
    let silent = ask().unwrap_err();
    let unavailable = Some(meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(status(&silent), unavailable, "{silent}");
    let after = meridian_bus::refusal_retry_after(&silent);
    assert_eq!(after, Some(1), "{silent}");
}

/// A database that falls silent under a sweep's list of its rows, the
/// session given and its statement sent: the list is given up on as long
/// after as a listing is waited for, naming the database, and the sweep ends
/// and lets go of the lock every move takes.
#[test]
fn a_sweep_whose_database_falls_silent_under_its_list_ends_in_time_naming_it() {
    use super::super::moves::{mover_of, opener};
    use meridian_lake::partition_moves::{Mover, Settings};
    let mut lake = Lake::new();
    let silence = Silence::before(&lake.urls[1]);
    lake.reached[1] = silence.through(&lake.urls[1]);
    let (dataset, _) = lake.standing_in(0, "swept-frozen");
    let record = super::super::split::seeded("lake_frozen_sweep", 2, &[&dataset]);
    let (stores, member) = lake.fresh();
    std::mem::forget((stores.clone(), member));
    let mover = Mover::new(
        stores,
        Groups::new(0, 2).unwrap(),
        Settings::default(),
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), mover_of(&record));
    let mut admin = locked(&lake);
    let heard = Heard(Arc::default());
    let (said, answer) = std::sync::mpsc::channel();
    let listens = tracing::Dispatch::new(Heard(heard.0.clone()));
    std::thread::spawn(move || {
        let ended = tracing::dispatcher::with_default(&listens, || mover.sweep());
        let _ = said.send(ended.len());
    });
    waiting(&mut admin, 1);
    silence.falls();
    let ended = answer.recv_timeout(LISTS_WITHIN + REFUSED_WITHIN);
    assert_eq!(ended, Ok(0), "the sweep ends in time");
    let heard = heard.0.lock().unwrap();
    let named = |line: &&String| line.contains("the lake's database 1");
    assert!(heard.iter().any(|line| named(&line)), "{heard:?}");
}

/// The other reads a sweep makes of a database under that lock: each ends
/// in time where the database falls silent under it, and names it.
#[test]
fn a_movers_reads_end_in_time_where_their_database_falls_silent_under_them() {
    let mut lake = Lake::new();
    let silence = Silence::before(&lake.urls[1]);
    lake.reached[1] = silence.through(&lake.urls[1]);
    type Read = fn(&PostgresStore) -> Result<(), StoreError>;
    let reads: [(&str, Read); 3] = [
        ("a range's tip", |store| store.range_tip("d").map(drop)),
        ("its lineage", |store| {
            store.lineage_of("d/0000-7fff").map(drop)
        }),
        ("a group's raise", |store| store.group_ready(1).map(drop)),
    ];
    for (what, read) in reads {
        // The sessions held before stay held: a member of its own to each.
        let (stores, member) = lake.fresh();
        std::mem::forget((stores.clone(), member));
        let mut admin = locked(&lake);
        let store = stores[1].clone();
        let (said, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || said.send(read(&store)));
        waiting(&mut admin, 1);
        silence.falls();
        let ended = answer.recv_timeout(LISTS_WITHIN + REFUSED_WITHIN);
        let ended = ended.unwrap_or_else(|_| panic!("{what}: held by a silent database"));
        let why = ended.expect_err(what).to_string();
        assert!(why.contains("the lake's database 1"), "{what}: {why}");
        drop(admin);
        silence.ends();
    }
}

/// A reader's replica that falls silent under the heads a read of the past
/// begins with: they are given up on as a listing is, its name logged, and
/// the primary answers.
#[test]
fn a_read_of_the_past_whose_replica_falls_silent_under_its_heads_is_the_primarys_in_time() {
    use meridian_lake::hot::{Bounds, HotStore};
    use meridian_lake::reader::{self, ReaderStore};
    let (lake, mut copy) = (Lake::new(), Lake::new());
    let (dataset, subject) = lake.standing_in(0, "replica-frozen");
    let silence = Silence::before(&copy.urls[1]);
    copy.reached[1] = silence.through(&copy.urls[1]);
    let (stores, _member) = lake.fresh();
    let (replicas, member) = copy.fresh();
    std::mem::forget((replicas.clone(), member));
    let primary: Arc<dyn Store> = stores[0].clone();
    let hot = HotStore::new(primary.clone(), Bounds::DEFAULT);
    let replica: Arc<dyn Store> = replicas[1].clone();
    let served = ReaderStore::new(hot, primary, Some(replica), Arc::new(Default::default));
    let mut past = first_day(&dataset, &subject);
    past.as_of_ns = 5_000;
    let mut admin = locked(&copy);
    let heard = Heard(Arc::default());
    let listens = tracing::Dispatch::new(Heard(heard.0.clone()));
    let (said, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        reader::begin();
        let read = tracing::dispatcher::with_default(&listens, || served.read(&past));
        said.send(read.map(|rows| rows.len()))
    });
    waiting(&mut admin, 1);
    silence.falls();
    let read = answer.recv_timeout(LISTS_WITHIN + REFUSED_WITHIN);
    let read = read.expect("the read held by its silent replica");
    assert_eq!(read.expect("the primary answers"), 1);
    let heard = heard.0.lock().unwrap();
    let named = |line: &&String| line.contains("replica") && line.contains("the lake's database 1");
    assert!(heard.iter().any(|line| named(&line)), "{heard:?}");
}

/// A reader's look at every database, the second falling silent under a
/// statement of it, its session given: that one is silent as a listing is
/// given up on, and the first is begun from.
#[test]
fn a_look_at_every_database_ends_in_time_where_one_falls_silent_under_its_statement() {
    let lake = Lake::new();
    let near = lake.standing_in(0, "look-near").0;
    let far = lake.standing_in(1, "look-far").0;
    for url in &lake.urls {
        let writer = PostgresStore::connect(url, 1).unwrap();
        writer.stamp_generation(3).unwrap();
    }
    let silence = Silence::before(&lake.urls[1]);
    let reached = [lake.urls[0].to_string(), silence.through(&lake.urls[1])];
    let stores = [0, 1].map(|d: usize| {
        let store = PostgresStore::connect_without_waiting(&reached[d], 2).unwrap();
        Arc::new(store.with_databases(2).in_database(d as u32))
    });
    std::mem::forget(stores.clone());
    let named: BTreeMap<String, Option<u32>> =
        [(near.clone(), Some(0)), (far.clone(), Some(1))].into();
    let mut admin = postgres::Client::connect(&lake.urls[1], postgres::NoTls).unwrap();
    let lock = "BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE";
    admin.batch_execute(lock).unwrap();
    let (said, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || said.send(PostgresStore::heads_to_begin(&stores, &named)));
    waiting(&mut admin, 1);
    silence.falls();
    let ended = answer.recv_timeout(LISTS_WITHIN + REFUSED_WITHIN);
    let answered = ended.expect("the look held by a silent database").unwrap();
    assert!(answered.heads.contains_key(&near), "{answered:?}");
    assert_eq!(answered.silent[&far].database, 1);
}
