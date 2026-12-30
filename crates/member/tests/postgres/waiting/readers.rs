//! A reader's start beside a silent database (M2 6.2; the CTO's ruling
//! 1225x, 1), the lake's and the book's: the real binary, real databases, and
//! one of the two accepting its sessions and answering none.

use meridian_bus::{Bus, NatsBackend};
use meridian_changes::groups::Groups;
use meridian_changes::scratch::silence::Silence;
use meridian_domain::v1::{ListPricesReply, ListPricesRequest};
use meridian_lake::{service::LIST_PRICES, Store as _};
use prost::Message;

use super::*;

const SERVES: &str = "the lake is serving reads, as a reader";
const READER: (&str, &str) = ("MERIDIAN_MEMBER_MODE", "reader");

/// `lake`'s database `d` with one price of a dataset of its own, placed
/// there in the ownership record.
fn held(lake: &Unstamped, d: usize) -> (Arc<meridian_lake::PostgresStore>, String) {
    let dataset = format!("coinbase-1:beside{d}");
    let store = meridian_lake::PostgresStore::connect(&lake.urls[d], 2).unwrap();
    let store = store.with_groups(Groups::new(0, 1).unwrap());
    store.adopt().unwrap();
    let price = meridian_domain::v1::Price {
        meta: Some(meridian_domain::v1::ObservationMeta {
            row_key: "k1".into(),
            subjects: vec![subject(&dataset)],
            source: Some(meridian_domain::v1::Source {
                instance_id: "coinbase-1".into(),
                dataset: dataset.clone(),
                ..Default::default()
            }),
            business_date: "2026-10-07".into(),
            ..Default::default()
        }),
        kind: 1,
        price: Some(meridian_domain::v1::Money {
            amount: Some(meridian_pb::v1::Decimal {
                low: 7,
                ..Default::default()
            }),
            currency_code: "USD".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let row = meridian_lake::row::Observation::Price(Box::new(price));
    store.record(&dataset, vec![row], 1_000).unwrap();
    postgres::Client::connect(&lake.record_url, postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO ownership_assignment (store, item, writer_group, database, epoch)
             VALUES ('lake', $1, $2, $2, 1)
             ON CONFLICT (store, item) DO UPDATE SET writer_group = $2, database = $2",
            &[&dataset, &(d as i32)],
        )
        .unwrap();
    (Arc::new(store), dataset)
}

fn subject(dataset: &str) -> meridian_domain::v1::SubjectRef {
    meridian_domain::v1::SubjectRef {
        entity_id: format!("INS-{dataset}"),
        ..Default::default()
    }
}

/// Each of `datasets` told to the lake as the configuration store tells it.
fn configured(bus: &Bus, datasets: &[&str]) {
    let datasets = datasets.iter().map(|dataset| {
        let (instance, key) = dataset.split_once(':').unwrap();
        meridian_domain::v1::DatasetRef {
            dataset: dataset.to_string(),
            instance_id: instance.into(),
            declaration: Some(meridian_pb::v1::DatasetDeclaration {
                key: key.into(),
                data_types: vec!["meridian.v1.Price".into()],
                ..Default::default()
            }),
            ..Default::default()
        }
    });
    let event = meridian_domain::v1::EntitlementsChangedEvent {
        datasets: datasets.collect(),
        changed_at_ns: 1,
        ..Default::default()
    };
    let kind = "meridian.v1.EntitlementsChangedEvent";
    let topic = meridian_lake::service::ENTITLEMENTS_CHANGED;
    bus.publish(topic, kind, event.encode_to_vec(), None, None)
        .unwrap();
}

/// Database 0's change log, as its writer answers it.
struct Log(Arc<meridian_lake::PostgresStore>);

impl meridian_changes::ChangeLog for Log {
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most: usize,
    ) -> Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        tokio::task::block_in_place(|| self.0.read_changes(partition, after, most))
    }
}

/// How many prices the reader answers of `dataset`, or its refusal.
async fn prices(bus: &Bus, dataset: &str) -> Result<usize, String> {
    let ask = ListPricesRequest {
        subjects: vec![subject(dataset)],
        sources: Some(meridian_domain::v1::SourceChoice {
            named_datasets: vec![dataset.into()],
            ..Default::default()
        }),
        business_date: "2026-10-07".into(),
        ..Default::default()
    };
    let within = Some(Duration::from_secs(20));
    let kind = "meridian.v1.ListPricesRequest";
    let stamp = Default::default();
    let answer = bus.call_stamped(LIST_PRICES, kind, ask.encode_to_vec(), None, within, &stamp);
    let (_, reply) = answer.await.map_err(|failed| failed.to_string())?;
    let reply = ListPricesReply::decode(&reply[..]).unwrap();
    match reply.unanswered.first() {
        Some(unanswered) => Err(format!("{:?}: {unanswered:?}", unanswered.reason())),
        None => Ok(reply.prices.len()),
    }
}

/// Before, it waited for the silent one, serving nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_lake_reader_started_beside_a_silent_database_serves_the_rest_and_begins_it_later() {
    let made = tokio::task::spawn_blocking(|| {
        let lake = Unstamped::two_databases("lake");
        lake.stamp(0);
        let stores = [0, 1].map(|d| held(&lake, d));
        let mut record = postgres::Client::connect(&lake.record_url, postgres::NoTls).unwrap();
        meridian_changes::scratch::answered_here(&mut record);
        let silence = Silence::before(&lake.urls[1]);
        silence.falls();
        let broker = super::broker::started();
        let ready = std::env::temp_dir().join(format!("beside-{}", std::process::id()));
        let far = meridian_changes::databases::url_var("lake", 1);
        let environment = [
            (READER.0, READER.1.into()),
            (far.as_str(), silence.through(&lake.urls[1])),
            ("MERIDIAN_BROKER_URL", broker.clone()),
            ("MERIDIAN_READY_FILE", ready.display().to_string()),
        ];
        let mut reader = lake.started_with(0, &environment);
        reader.until_said(SERVES, Duration::from_secs(40));
        // Held by the test to its end: a store is dropped off the runtime.
        (lake, stores, silence, broker, ready, reader)
    });
    let (lake, stores, silence, broker, ready, mut reader) = made.await.unwrap();
    let (near, far) = (stores[0].1.clone(), stores[1].1.clone());
    let backend = Arc::new(NatsBackend::connect(&broker).await.unwrap());
    let bus = Arc::new(Bus::single(
        "dashboard-1",
        backend,
        Arc::new(meridian_clock::SystemClock),
    ));
    // As the dashboard's own asks are, never a plugin's in its scope.
    bus.send_as("dashboard").unwrap();

    // Never dropped: the last of a store ends off the runtime.
    std::mem::forget(stores[0].0.clone());
    // Its writer's change log, which it is ready once reconciled with.
    meridian_changes::serve(&bus, "lake", Arc::new(Log(stores[0].0.clone())));
    configured(&bus, &[&near, &far]);
    let by = Instant::now() + Duration::from_secs(10);
    while prices(&bus, &near).await != Ok(1) {
        assert!(Instant::now() < by, "not served:\n{}", reader.said());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let refused = prices(&bus, &far).await.unwrap_err();
    assert!(
        refused.contains("database 1") && refused.contains("ask again"),
        "{refused}"
    );
    let by = Instant::now() + Duration::from_secs(20);
    while !ready.exists() && Instant::now() < by {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(ready.exists(), "not ready:\n{}", reader.said());

    // There, and its migrate has not stamped it: not served as empty.
    silence.ends();
    tokio::time::sleep(Duration::from_secs(12)).await;
    let refused = prices(&bus, &far).await.unwrap_err();
    assert!(refused.contains("not seeded"), "{refused}");
    let stores = tokio::task::spawn_blocking(move || {
        stores[1].0.stamp_generation(1).unwrap();
        stores
    });
    let stores = stores.await.unwrap();
    let by = Instant::now() + Duration::from_secs(20);
    while prices(&bus, &far).await != Ok(1) {
        assert!(Instant::now() < by, "not begun:\n{}", reader.said());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(prices(&bus, &near).await, Ok(1));
    assert!(reader.running(), "it was started again:\n{}", reader.said());
    let ended = tokio::task::spawn_blocking(move || {
        reader.stopped();
        drop((lake, stores));
    });
    ended.await.unwrap();
}

/// One that answers and is not seeded is waited for as the reader starts,
/// until it is seeded or falls silent.
#[test]
fn a_starting_lake_reader_waits_for_a_database_that_answers_and_is_not_seeded() {
    let lake = Unstamped::two_databases("lake");
    lake.stamp(0);
    let mut record = postgres::Client::connect(&lake.record_url, postgres::NoTls).unwrap();
    meridian_changes::scratch::answered_here(&mut record);
    let silence = Silence::before(&lake.urls[1]);
    let far = meridian_changes::databases::url_var("lake", 1);
    let beside = [
        (READER.0, READER.1.into()),
        (far.as_str(), silence.through(&lake.urls[1])),
    ];
    let mut falls = lake.started_with(0, &beside);
    falls.until_said("not seeded", Duration::from_secs(40));
    std::thread::sleep(Duration::from_secs(5));
    assert!(!falls.said().contains(SERVES), "{}", falls.said());
    assert!(falls.running(), "it exited:\n{}", falls.said());
    silence.falls();
    falls.until_said(SERVES, Duration::from_secs(40));
    falls.stopped();
    silence.ends();
    let mut seeded = lake.started_with(0, &beside);
    seeded.until_said("not seeded", Duration::from_secs(40));
    lake.stamp(1);
    seeded.until_said(SERVES, Duration::from_secs(40));
}

/// Each start that is not that reader's: waited for, by the database's name.
/// A reader of several with no record wired does not start at all.
#[test]
fn a_writer_and_a_reader_of_one_database_wait_for_a_silent_database() {
    let lake = Unstamped::two_databases("lake");
    let silence = Silence::before(&lake.urls[1]);
    silence.falls();
    let silent = silence.through(&lake.urls[1]);
    let url = |d| meridian_changes::databases::url_var("lake", d);
    let (first, second) = (url(0), url(1));
    let count = meridian_changes::databases::count_var("lake");
    let reader = (READER.0, READER.1.to_string());
    let beside = (second.as_str(), silent.clone());
    let no_record = (meridian_member::record::URL_VAR, String::new());
    let alone = (first.as_str(), silent);
    let mut refused = lake.started_with(0, &[beside.clone(), reader.clone(), no_record]);
    refused.exited(Duration::from_secs(30));
    let said = refused.said();
    assert!(said.contains("names no ownership record"), "{said}");
    let starts = [
        ("a writer", "the lake's database 1", vec![beside]),
        (
            "one database",
            "the lake's database",
            vec![alone, reader, (count.as_str(), "1".into())],
        ),
    ];
    for (what, named, more) in starts {
        let mut started = lake.started_with(0, &more);
        started.until_said(named, Duration::from_secs(30));
        std::thread::sleep(Duration::from_secs(3));
        let said = started.said();
        assert!(
            started.running() && !said.contains("serving"),
            "{what}:\n{said}"
        );
        assert!(
            !said.contains("each of the lake's databases"),
            "{what}:\n{said}"
        );
    }
}

const BOOK_SERVES: &str = "the book is serving reads, as a reader";
const PARTITIONS: (&str, &str) = ("MERIDIAN_BOR_PARTITIONS", "8");

/// An account in the partition writer group `d` owns, which the book's
/// database `d` holds, and that partition.
fn account_of(d: u32) -> (String, String) {
    let owner = meridian_changes::groups::owner;
    let n = (0..8).find(|n| owner(&format!("P{n}"), 2) == d).unwrap();
    let mut accounts = (0..).map(|a| format!("ACC-BESIDE-{d}-{a}"));
    (
        accounts.find(|account| owner(account, 8) == n).unwrap(),
        format!("P{n}"),
    )
}

/// One attribute of `account` set, by the writer that serves `bus`.
async fn attribute_set(bus: &Bus, account: &str) {
    use meridian_domain::v1::{set_account_attribute_request::Attribute, *};
    let request = SetAccountAttributeRequest {
        account_id: account.into(),
        attribute: Some(Attribute::WaitsForCompliance(true)),
        reason: "beside".into(),
        ..Default::default()
    };
    let stamp = meridian_bus::Stamp {
        acting_for_subject: "https://directory.example.org|8812".into(),
        ..Default::default()
    };
    let topic = "platform.book.command.set-account-attribute";
    let kind = "meridian.v1.SetAccountAttributeRequest";
    let within = Some(Duration::from_secs(20));
    let set = bus.call_stamped(topic, kind, request.encode_to_vec(), None, within, &stamp);
    set.await.unwrap();
}

/// How many records of `account`'s attributes the reader answers, or its
/// refusal.
async fn attributes(bus: &Bus, account: &str) -> Result<usize, String> {
    let ask = meridian_domain::v1::ListAccountAttributesRequest {
        account_id: account.into(),
        ..Default::default()
    };
    let topic = "platform.book.query.list-account-attributes";
    let kind = "meridian.v1.ListAccountAttributesRequest";
    let (within, stamp) = (Some(Duration::from_secs(20)), Default::default());
    let answer = bus.call_stamped(topic, kind, ask.encode_to_vec(), None, within, &stamp);
    let (_, reply) = answer.await.map_err(|failed| failed.to_string())?;
    let reply = meridian_domain::v1::ListAccountAttributesReply::decode(&reply[..]).unwrap();
    Ok(reply.attributes.len())
}

/// Before, it waited for the silent one, serving nothing. Its replica of
/// that one is silent too, and is not waited for.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_reader_started_beside_a_silent_database_serves_the_rest_and_begins_it_later() {
    let [(near, first), (far, second)] = [0, 1].map(account_of);
    let (book, broker) = tokio::task::block_in_place(|| {
        let book = Unstamped::two_databases("bor");
        // The last of its databases' migrates passes the store's seed.
        let last = (meridian_member::record::SEED_CHECK_VAR, "true");
        book.stamp_with(0, &[PARTITIONS]);
        book.stamp_with(1, &[PARTITIONS, last]);
        let mut record = postgres::Client::connect(&book.record_url, postgres::NoTls).unwrap();
        meridian_changes::scratch::answered_here(&mut record);
        for (d, partition) in [(0, &first), (1, &second)] {
            let placed = "UPDATE ownership_assignment SET writer_group = $2, database = $2
                           WHERE store = 'bor' AND item = $1";
            assert_eq!(record.execute(placed, &[partition, &d]).unwrap(), 1);
        }
        (book, super::broker::started())
    });
    let backend = Arc::new(NatsBackend::connect(&broker).await.unwrap());
    let clock = Arc::new(meridian_clock::SystemClock);
    let bus = Arc::new(Bus::single("dashboard-1", backend, clock));
    bus.send_as("dashboard").unwrap();
    // The conductor's word on each account, which a first placement asks.
    let held = meridian_domain::v1::Accounts {
        accounts: [&near, &far]
            .map(|account| meridian_domain::v1::AccountRecord {
                account_id: account.clone(),
                ..Default::default()
            })
            .into(),
    };
    bus.serve("platform.config.query.list-accounts", move |_| {
        Ok(("meridian.v1.Accounts".to_string(), held.encode_to_vec()))
    });
    // Each by its owner running alone: this broker gives a request to every
    // writer, and the other's refusal could be the first answer heard.
    for (group, account) in [(0, &near), (1, &far)] {
        let writer = tokio::task::block_in_place(|| {
            let environment = [
                (PARTITIONS.0, PARTITIONS.1.into()),
                ("MERIDIAN_BROKER_URL", broker.clone()),
            ];
            let mut writer = book.started_with(group, &environment);
            writer.until_said("the book is serving", Duration::from_secs(60));
            writer
        });
        attribute_set(&bus, account).await;
        tokio::task::block_in_place(|| writer.stopped());
    }
    // Every answer from here on is the reader's.
    let (silence, mut reader) = tokio::task::block_in_place(|| {
        let silence = Silence::before(&book.urls[1]);
        silence.falls();
        let through = silence.through(&book.urls[1]);
        let far = meridian_changes::databases::url_var("bor", 1);
        let replica = [0, 1].map(|d| meridian_changes::databases::read_url_var("bor", d));
        let environment = [
            (READER.0, READER.1.into()),
            (PARTITIONS.0, PARTITIONS.1.into()),
            (far.as_str(), through.clone()),
            (replica[0].as_str(), book.urls[0].clone()),
            (replica[1].as_str(), through),
            ("MERIDIAN_BROKER_URL", broker.clone()),
        ];
        let mut reader = book.started_with(0, &environment);
        reader.until_said(BOOK_SERVES, Duration::from_secs(40));
        (silence, reader)
    });
    assert_eq!(attributes(&bus, &near).await, Ok(1), "{}", reader.said());
    let refused = attributes(&bus, &far).await.unwrap_err();
    assert!(
        refused.contains("database 1") && refused.contains("ask again"),
        "{refused}"
    );

    silence.ends();
    let by = Instant::now() + Duration::from_secs(20);
    while attributes(&bus, &far).await != Ok(1) {
        assert!(Instant::now() < by, "not begun:\n{}", reader.said());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(attributes(&bus, &near).await, Ok(1));
    assert!(reader.running(), "it was started again:\n{}", reader.said());
    tokio::task::block_in_place(|| {
        reader.stopped();
        drop(book);
    });
}

/// One that answers and is not seeded is waited for as the reader starts. A
/// writer's start waits for a silent database, by its name, as it did.
#[test]
fn a_starting_book_reader_waits_for_a_database_not_seeded_and_a_writer_for_a_silent_one() {
    let book = Unstamped::two_databases("bor");
    book.stamp(0);
    let mut record = postgres::Client::connect(&book.record_url, postgres::NoTls).unwrap();
    meridian_changes::scratch::answered_here(&mut record);
    let silence = Silence::before(&book.urls[1]);
    let far = meridian_changes::databases::url_var("bor", 1);
    let far = (far.as_str(), silence.through(&book.urls[1]));
    let reads = (READER.0, READER.1.to_string());
    let mut reader = book.started_with(0, &[far.clone(), reads]);
    reader.until_said("not seeded", Duration::from_secs(40));
    std::thread::sleep(Duration::from_secs(5));
    assert!(!reader.said().contains(BOOK_SERVES), "{}", reader.said());
    assert!(reader.running(), "it exited:\n{}", reader.said());
    book.stamp(1);
    reader.until_said(BOOK_SERVES, Duration::from_secs(40));
    reader.stopped();

    silence.falls();
    let mut writer = book.started_with(0, &[far]);
    writer.until_said("the book's database 1", Duration::from_secs(30));
    std::thread::sleep(Duration::from_secs(3));
    let said = writer.said();
    assert!(writer.running() && !said.contains("serving"), "{said}");
    assert!(!said.contains("each of the book's databases"), "{said}");
}
