//! A database that answers a reader and that the reader has not begun
//! (M2 6.2; the CTO's ruling 1225x, 1): every read that can name a range
//! there is refused by name, to be asked again, though its rows are there
//! to read.

use super::super::moved_reads::priced;
use super::super::moves::{item, opener, record_of};
use super::*;
use meridian_changes::not_begun::{Answered, NotBegun, Silent};
use meridian_lake::hot::{Bounds, HotStore};
use meridian_lake::reader::ReaderStore;
use meridian_lake::store::When;

/// A reader's two stores of `lake`, reading where its ranges are in
/// `record`, and refusing what `left` holds.
pub(super) fn reads(lake: &Lake, record: &Scratch, left: &Arc<NotBegun>) -> Arc<Spread> {
    let (stores, _) = lake.fresh();
    PostgresStore::all_through_record(&stores, Some((opener(record), Arc::new(|| None))));
    for store in &stores {
        store.refuse_not_begun(left);
        store.look_out_of_reach().unwrap();
    }
    Arc::new(Spread::new(stores, Groups::new(0, 2).unwrap()))
}

/// What is not begun, as a start beside a silent database 1 leaves it.
fn left_of(dataset: &str) -> Arc<NotBegun> {
    let left = Arc::new(NotBegun::new("lake"));
    let silent = Silent {
        database: 1,
        why: "it is not seeded in the ownership record yet".into(),
    };
    assert!(left.leave(dataset, &silent, || false));
    left
}

/// Each read a caller makes that can name `dataset`, by its name here: its
/// failure, or what it answered.
fn every_read(
    lake: &dyn Store,
    dataset: &str,
    subject: &str,
    place: &(String, u64, u32),
) -> Vec<(String, std::result::Result<String, StoreError>)> {
    fn said<T: std::fmt::Debug>(
        answered: std::result::Result<T, StoreError>,
    ) -> std::result::Result<String, StoreError> {
        answered.map(|answer| format!("{answer:?}"))
    }
    let named = [dataset.to_string()];
    let subjects = [subject.to_string()];
    let mut out = Vec::new();
    let windows = [
        ("the latest", When::Latest { at_ns: 0 }, 0),
        (
            "the latest at a time",
            When::Latest { at_ns: 0 },
            i64::MAX - 1,
        ),
    ];
    for (what, when, as_of_ns) in windows {
        for latest_only in [true, false] {
            let asked = Query {
                when: when.clone(),
                as_of_ns,
                ..latest_query(dataset, subject, latest_only)
            };
            out.push((what.to_string(), said(lake.read(&asked))));
            // What a price, a page, a chain and the outcomes choose by.
            let mut rows = Vec::new();
            let streamed = lake.read_each(&asked, &mut |row| {
                rows.push(row);
                Ok(())
            });
            out.push((
                format!("{what}, a row at a time"),
                said(streamed.map(|()| rows)),
            ));
        }
    }
    let day = ["2026-10-07".to_string()];
    let trade = DataType::Trade;
    let mut each = Vec::new();
    let streamed = lake.read_dataset_each(dataset, trade, 0, &mut |row| {
        each.push(row);
        Ok(())
    });
    out.extend([
        ("a listing".into(), said(lake.listing(&named, &subjects, 0))),
        (
            "a page's rows".into(),
            said(lake.rows_at(trade, std::slice::from_ref(place), 0)),
        ),
        ("its dates".into(), said(lake.dated_range(dataset))),
        ("its days".into(), said(lake.dated_on(dataset, &day, 0, 10))),
        (
            "its rows".into(),
            said(lake.read_dataset(dataset, trade, 0, 10)),
        ),
        ("its rows, each".into(), said(streamed.map(|()| each))),
        (
            "its versions".into(),
            said(lake.read_dataset_versions(dataset, trade)),
        ),
        ("a version".into(), said(lake.row_version(dataset, "k1", 1))),
        ("its first kept".into(), said(lake.lowest_kept(dataset))),
        ("the counts".into(), said(lake.counts())),
        ("the rows in force".into(), said(lake.rows_in_force())),
        ("the unconverted".into(), said(lake.unconverted_counts())),
        ("the closed days".into(), said(lake.closed_day_counts())),
        ("the quality".into(), said(lake.quality_counts())),
    ]);
    out
}

/// The reads of `every_read` not refused by name and retryably.
fn not_refused(
    lake: &dyn Store,
    dataset: &str,
    subject: &str,
    place: &(String, u64, u32),
) -> Vec<String> {
    let reads = every_read(lake, dataset, subject, place).into_iter();
    reads
        .filter_map(|(what, answered)| match answered {
            Err(StoreError::Unavailable(words) | StoreError::Overloaded(words))
                if words.contains(dataset)
                    && words.contains("database 1")
                    && words.contains("ask again") =>
            {
                None
            }
            other => Some(format!("{what}: {other:?}")),
        })
        .collect()
}

/// The far dataset's one row's place, as a page keeps it.
fn place_of(lake: &dyn Store, dataset: &str, subject: &str) -> (String, u64, u32) {
    let rows = lake.read(&latest_query(dataset, subject, true)).unwrap();
    let meta = rows[0].meta();
    let key = meridian_lake::range::key_hash(&meta.row_key);
    (dataset.to_string(), meta.sequence, key)
}

#[test]
fn every_read_of_a_database_that_answers_and_is_not_begun_is_refused_by_name() {
    let lake = Lake::new();
    let (near, near_subject) = lake.standing_in(0, "nb-near");
    let (far, subject) = lake.standing_in(1, "nb-far");
    for (url, dataset, subject) in [
        (&lake.urls[0], &near, &near_subject),
        (&lake.urls[1], &far, &subject),
    ] {
        let store = PostgresStore::connect(url, 1).unwrap();
        let store = store.with_groups(Groups::new(0, 2).unwrap());
        store.adopt().unwrap();
        let row = priced(dataset, "k1", subject, 5);
        store.record(dataset, vec![row], 2_000).unwrap();
        store.stamp_generation(1).unwrap();
    }
    let record = record_of("lake_nb", &far, 2, (0, 1));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    let near_item = item(&near);
    assignment::seed(&mut client, &near_item, 0, 0, 1).unwrap();

    let none = Arc::new(NotBegun::new("lake"));
    let begun = reads(&lake, &record, &none);
    let place = place_of(begun.as_ref(), &far, &subject);

    let left = left_of(&far);
    let primary = reads(&lake, &record, &left);
    let replica = reads(&lake, &record, &left);
    let hot = HotStore::new(primary.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let reader = |replica: Option<Arc<Spread>>| {
        ReaderStore::new(
            hot.clone(),
            primary.clone(),
            replica.map(|replica| replica as Arc<dyn Store>),
            Arc::new(BTreeMap::new),
        )
    };
    let (alone, beside) = (reader(None), reader(Some(replica)));
    let layers: [(&str, &dyn Store); 4] = [
        ("the store", primary.as_ref()),
        ("the hot layer", hot.as_ref()),
        ("the reader", alone.as_ref()),
        ("the reader with its replica", beside.as_ref()),
    ];
    let mut wrong = Vec::new();
    for (layer, store) in layers {
        let not = not_refused(store, &far, &subject, &place);
        wrong.extend(not.into_iter().map(|what| format!("{layer}, {what}")));
        let served = store.read(&latest_query(&near, &near_subject, true));
        assert_eq!(served.unwrap().len(), 1, "{layer}");
    }
    // The hot layer's loader, in a load as this test ends, holds the record
    // past it.
    record.drop_now();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A plugin's own last trades of a dataset its reader has not begun, which it
/// backfills a restart's gap from: refused by name, never an empty list, as
/// of a dataset never written. So is its head, whoever asks; and a read's
/// mark says which dataset it has none of. Begun, each is answered.
#[test]
fn a_dataset_not_begun_has_no_head_and_no_last_trade_until_it_is() {
    let lake = Lake::new();
    let (near, near_subject) = lake.standing_in(0, "nh-near");
    let (far, subject) = lake.standing_in(1, "nh-far");
    let now = SystemClock.now_ns();
    for (url, dataset, subject) in [
        (&lake.urls[0], &near, &near_subject),
        (&lake.urls[1], &far, &subject),
    ] {
        let store = PostgresStore::connect(url, 1).unwrap();
        let store = store.with_groups(Groups::new(0, 2).unwrap());
        store.adopt().unwrap();
        let row = trade(dataset, "t1", subject, now);
        store.record(dataset, vec![row], 2_000).unwrap();
        store.stamp_generation(1).unwrap();
    }
    let record = record_of("lake_nh", &far, 2, (0, 1));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &item(&near), 0, 0, 1).unwrap();

    let left = left_of(&far);
    let primary = reads(&lake, &record, &left);
    let applied = Arc::new(std::sync::Mutex::new(BTreeMap::from([(near.clone(), 2)])));
    let at = Arc::clone(&applied);
    let reader = ReaderStore::new(
        HotStore::new(primary.clone() as Arc<dyn Store>, Bounds::DEFAULT),
        primary.clone(),
        None,
        Arc::new(move || at.lock().unwrap().clone()),
    );
    reader.refuse_not_begun(&left);
    let reading = super::starting::Reading::over(reader.clone());
    let mut configuration = kept(&[&near, &far]);
    configuration.entitlements.retain(|e| e.dataset == near);
    reading.lake.configured(&configuration);
    let of = [near.clone(), far.clone()];
    let named = |why: &str| {
        let by_name = why.contains(&far) && why.contains("database 1");
        assert!(by_name && why.contains("ask again"), "{why}");
    };

    named(&reader.heads_of(&of).unwrap_err().to_string());
    assert!(reader.heads_of(&of[..1]).unwrap().contains_key(&near));
    for of_the_past in [false, true] {
        meridian_lake::reader::marking(of_the_past);
        let (heads, unread) = reader.heads_apart(&of);
        assert!(heads.contains_key(&near), "{heads:?}");
        assert_eq!(unread.keys().collect::<Vec<_>>(), [&far], "{unread:?}");
        named(&unread[&far]);
    }
    let own = reading.trades("coinbase-1", &subject, None);
    named(&own.expect_err("not begun"));
    // What it began is served meanwhile.
    let traded = reading.trades("reporting-1", &near_subject, Some(now));
    assert_eq!(traded.map(|reply| reply.trades.len()), Ok(1));

    let answered = Answered {
        heads: [(far.clone(), 2.into())].into(),
        ..Answered::default()
    };
    let begun = |begun: meridian_changes::not_begun::Begun| {
        let mut applied = applied.lock().unwrap();
        applied.insert(begun.item, begun.head.sequence);
    };
    assert_eq!(left.begin(&answered, begun), 0);
    assert_eq!(reader.heads_of(&of).unwrap()[&far], 2);
    let own = reading.trades("coinbase-1", &subject, None).unwrap();
    assert_eq!(own.trades.len(), 1, "{own:?}");
    record.drop_now();
}
