//! An answer from memory is marked where memory stands (the change-record
//! spec's section 5, rule 5): no mark is past a row its answer lacks.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use meridian_bus::read_after::{AllHeads, Reads};
use meridian_domain::v1::{PartitionSequence, Watermark};

use super::*;
use crate::hot::{noted, Bounds, HotStore};
use crate::store::Recorded;

const LIVE: &str = "coinbase-1:live";

/// A quote of its own time, and so of its own key.
fn quote_at(at: i64) -> Vec<Observation> {
    quote_of(BTC, at)
}

fn quote_of(subject: &str, at: i64) -> Vec<Observation> {
    let mut quote = quote(
        &format!("q{at}"),
        at,
        money("100", "USD", ""),
        money("200", "USD", ""),
    );
    quote.meta.as_mut().unwrap().subjects[0].entity_id = subject.into();
    vec![Observation::Quote(Box::new(quote))]
}

fn of_btc() -> crate::store::Query {
    crate::store::Query {
        datasets: vec![LIVE.into()],
        subjects: vec![BTC.into()],
        data_type: DataType::Quote,
        kinds: Vec::new(),
        interval_ns: 0,
        when: crate::store::When::Latest { at_ns: 0 },
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: true,
    }
}

/// A read of the latest as the lake answers one, its mark before its rows:
/// the mark, the last sequence it answered, and whether memory did.
fn marked(hot: &HotStore) -> (u64, u64, bool) {
    noted::begin();
    crate::reader::marking(false);
    let (heads, unread) = hot.heads_apart(&[LIVE.to_string()]);
    assert_eq!(unread, BTreeMap::new());
    let (last, memory) = answered(hot);
    (heads.get(LIVE).copied().unwrap_or(0), last, memory)
}

fn answered(hot: &HotStore) -> (u64, bool) {
    let rows = hot.read(&of_btc()).unwrap();
    let last = rows.iter().map(|row| row.meta().sequence).max();
    (last.unwrap_or(0), noted::take().0)
}

/// A layer over a record, `BTC`'s quotes held, `rows` of them recorded.
fn holding(rows: i64) -> (Arc<MemoryStore>, Arc<HotStore>) {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    for n in 1..=rows {
        hot.record(LIVE, quote_at(NOW + n), NOW + n).unwrap();
    }
    hot.read(&of_btc()).unwrap();
    hot.load_wanted();
    (record, hot)
}

/// A batch committed, and not yet taken into the layer's memory.
fn committed(record: &MemoryStore, n: i64) -> Recorded {
    record.record(LIVE, quote_at(NOW + n), NOW + n).unwrap()
}

#[test]
fn a_read_between_a_commit_and_its_being_taken_is_marked_below_its_row() {
    let (record, hot) = holding(1);
    let second = committed(&record, 2);
    assert_eq!(marked(&hot), (1, 1, true), "short of the row it lacks");
    hot.committed(LIVE, &[&second], &Default::default());
    assert_eq!(marked(&hot), (2, 2, true));
}

#[test]
fn two_commits_taken_in_the_other_order_move_the_mark_over_no_gap() {
    let (record, hot) = holding(1);
    let (second, third) = (committed(&record, 2), committed(&record, 3));
    hot.committed(LIVE, &[&third], &Default::default());
    assert_eq!(marked(&hot).0, 1, "the second is not taken yet");
    hot.committed(LIVE, &[&second], &Default::default());
    assert_eq!(marked(&hot), (3, 3, true));
    // Sent again, a write answers rows already recorded.
    hot.committed(LIVE, &[&second], &Default::default());
    assert_eq!(marked(&hot), (3, 3, true));
}

#[test]
fn a_commit_whose_answer_was_lost_is_read_from_the_record_again() {
    let (record, hot) = holding(1);
    record.lose_the_next_answer();
    hot.record(LIVE, quote_at(NOW + 2), NOW + 2)
        .expect_err("its answer lost");
    let (mark, last, _) = marked(&hot);
    assert!(last == 2 && mark <= 2, "marked {mark}, answered {last}");
    hot.load_wanted();
    assert_eq!(marked(&hot), (2, 2, true), "held again");
}

/// One no write's end told of: its row is answered once as many commits as a
/// member runs at once came after it, and no mark passes it before.
#[test]
fn a_gap_that_outlasts_as_many_commits_as_a_member_runs_at_once_is_loaded_again() {
    let (record, hot) = holding(1);
    committed(&record, 2);
    let bound = meridian_budget::HANDLERS_AT_ONCE as i64;
    for n in 0..bound {
        assert_eq!(marked(&hot), (1, 1, true), "after {n} more");
        let at = NOW + 3 + n;
        hot.record(LIVE, quote_of(USDC, at), at).unwrap();
    }
    let head = 2 + bound as u64;
    assert_eq!(marked(&hot).1, 2, "answered");
    hot.load_wanted();
    assert_eq!(marked(&hot), (head, 2, true), "and held again");
}

/// Never written is known, and is 0: said with no head read, so with the
/// ownership record silent too.
#[test]
fn a_dataset_never_written_is_marked_at_nothing_with_no_head_read() {
    let (record, hot) = holding(0);
    let asked = Arc::new(AtomicUsize::new(0));
    let asks = asked.clone();
    record.on_heads_read(move || {
        asks.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(marked(&hot), (0, 0, true));
    hot.record(LIVE, quote_at(NOW + 1), NOW + 1).unwrap();
    assert_eq!(marked(&hot), (1, 1, true));
    assert_eq!(asked.load(Ordering::SeqCst), 0, "no head read");
}

#[test]
fn a_read_after_a_row_not_taken_yet_is_the_records() {
    let (record, hot) = holding(1);
    let second = committed(&record, 2);
    let reads = Reads::default();
    let heads = record.clone();
    reads.keep(
        "lake",
        Arc::new(AllHeads(move || {
            heads.heads().map_err(|failed| failed.to_string())
        })),
    );
    let after = Watermark {
        partitions: vec![PartitionSequence {
            partition: LIVE.into(),
            sequence: 2,
            ..Default::default()
        }],
    };
    let read = || {
        reads
            .answer("platform.lake.read", &after, || Ok(marked(&hot)))
            .unwrap()
    };
    assert_eq!(read(), (2, 2, false), "never from the copy behind it");
    hot.committed(LIVE, &[&second], &Default::default());
    assert_eq!(read(), (2, 2, true));
}

/// Marked by the record's heads, for a dataset memory had no place of when it
/// was asked, a read is not then answered from a copy loaded behind them.
#[test]
fn a_mark_the_record_gave_is_not_answered_from_a_copy_behind_it() {
    let (record, hot) = holding(1);
    hot.forget_dataset(LIVE);
    let (layer, inner) = (Arc::downgrade(&hot), Arc::downgrade(&record));
    let asks = AtomicUsize::new(0);
    record.on_heads_read(move || {
        // As the mark's heads are asked, the key is loaded, and then the
        // second row committed.
        if asks.fetch_add(1, Ordering::SeqCst) == 0 {
            let hot = layer.upgrade().unwrap();
            hot.read(&of_btc()).unwrap();
            hot.load_wanted();
            committed(&inner.upgrade().unwrap(), 2);
        }
    });
    assert_eq!(marked(&hot), (2, 2, false), "the record's");
}

/// A commit made while the place is read is not lost to it.
#[test]
fn a_commit_while_the_head_is_read_is_taken() {
    let (record, hot) = holding(1);
    hot.forget_dataset(LIVE);
    let (weak, early) = (Arc::downgrade(&hot), std::sync::Once::new());
    let inner = Arc::downgrade(&record);
    record.on_heads_read(move || {
        early.call_once(|| {
            let done = committed(&inner.upgrade().unwrap(), 2);
            weak.upgrade()
                .unwrap()
                .committed(LIVE, &[&done], &Default::default());
        });
    });
    hot.read(&of_btc()).unwrap();
    hot.load_wanted();
    assert_eq!(marked(&hot), (2, 2, true));
}

/// First written while its first load runs, its ranges read as none: loaded
/// again, once, with its range, and then answered from memory.
#[test]
fn a_dataset_first_written_as_its_first_load_runs_is_loaded_again_once() {
    let (record, hot) = holding(0);
    hot.forget_dataset(LIVE);
    super::hot::held_to_a_bound(&hot, Arc::new(std::sync::Mutex::new(super::hot::HELD)));
    let (weak, early) = (Arc::downgrade(&hot), std::sync::Once::new());
    record.on_heads_read(move || {
        early.call_once(|| {
            let hot = weak.upgrade().unwrap();
            hot.record(LIVE, quote_at(NOW + 1), NOW + 1).unwrap();
        });
    });
    let loaded = || {
        noted::begin();
        let answer = answered(&hot);
        hot.load_wanted();
        answer
    };
    assert!(!loaded().1, "never asked for before");
    assert_eq!(loaded(), (1, false), "its range was not known");
    assert_eq!(loaded(), (1, true), "loaded again with it");
    assert_eq!(loaded(), (1, true));
}

/// Rows served and not kept move the head and are never in memory.
#[test]
fn rows_served_and_not_kept_leave_no_gap() {
    let (_, hot) = holding(1);
    hot.serve_unkept(LIVE, quote_at(NOW + 2), &[], None, NOW + 2)
        .unwrap();
    hot.record(LIVE, quote_at(NOW + 3), NOW + 3).unwrap();
    assert_eq!(marked(&hot), (3, 3, true));
}

/// A read naming no source is marked at every dataset it may choose from:
/// one memory never held is asked of the record, and only that one.
#[test]
fn only_a_dataset_memory_has_no_place_of_is_asked_of_the_record() {
    let (record, hot) = holding(1);
    committed(&record, 2);
    let other = "kraken-1:live".to_string();
    noted::begin();
    let (heads, _) = hot.heads_apart(&[LIVE.to_string(), other]);
    assert_eq!(heads[LIVE], 1, "where memory stands");
    assert_eq!(answered(&hot), (1, true));
}
