//! Quality states in the lake (contract v28, W10.4, W10.6, W10.12; rulings
//! 421 to 424 and 619): a row recorded with the edge's state; an invalid row
//! left out of a default and a side-by-side read before the latest is
//! chosen, the dataset left with nothing named source silent and asked
//! nothing; answered, with its state and reasons, to a read naming its
//! dataset with `include_quarantined`, which a default read is refused; and
//! a `signal` plugin's assessment its own record, raising the row's
//! effective state, a lower one refused.

use meridian_bus::read_refusal_status;
use meridian_domain::v1::{
    DatasetEntitlement, Price, PricesRecordedEvent, QualityAssessment, QualityReason, QualityState,
    RecordQualityAssessmentsRequest, SourceChoice, SubjectRef, UnansweredReason,
};
use prost::Message;

use super::*;
use crate::service::ReadRequest;

const SIGNAL: &str = "signal-1";

fn judged(mut price: Price, state: QualityState, reasons: &[QualityReason]) -> Price {
    let meta = price.meta.as_mut().unwrap();
    meta.quality = state as i32;
    meta.quality_reasons = reasons.iter().map(|r| *r as i32).collect();
    price
}

fn named(dataset: &str, include_quarantined: bool) -> SourceChoice {
    SourceChoice {
        named_datasets: vec![dataset.into()],
        include_quarantined,
        ..Default::default()
    }
}

fn fields_of(refusal: &str) -> Vec<String> {
    read_refusal_status(refusal)
        .map(|(_, fields, _)| fields)
        .unwrap_or_default()
}

/// The read, or its refusal.
fn try_read(
    h: &Harness,
    sources: SourceChoice,
    at_ns: i64,
    date: &str,
) -> Result<service::ReadAnswer, String> {
    tokio::task::block_in_place(|| {
        h.lake.read(
            ReadRequest {
                data_type: DataType::Price,
                subjects: vec![SubjectRef {
                    entity_id: BTC.into(),
                    ..Default::default()
                }],
                kinds: vec![],
                interval_ns: 0,
                sources: Some(sources),
                at_ns,
                business_date: date.into(),
                valid_from_ns: 0,
                valid_until_ns: 0,
                as_of_ns: 0,
                page_size: 0,
                cursor: String::new(),
                after: None,
                tenors: Vec::new(),
                published_as_of_ns: 0,
                series_keys: Vec::new(),
                all_series: false,
                dates: None,
                window: Default::default(),
                fields: Vec::new(),
            },
            &envelope("reporting-1", true, ""),
        )
    })
}

fn assess(h: &Harness, by: &str, items: Vec<QualityAssessment>) -> Result<u32, String> {
    tokio::task::block_in_place(|| {
        h.lake
            .record_quality_assessments(
                RecordQualityAssessmentsRequest { assessments: items },
                &envelope(by, true, ""),
            )
            .map(|reply| reply.recorded)
    })
}

fn assessment(row_key: &str, version: u64, state: QualityState) -> QualityAssessment {
    QualityAssessment {
        dataset: "coinbase-1:daily".into(),
        row_key: row_key.into(),
        version,
        state: state as i32,
        reasons: vec![QualityReason::PriceOutlier as i32],
        assessed_by_instance_id: SIGNAL.into(),
        ..Default::default()
    }
}

/// The harness, with a signal plugin entitled to coinbase's daily.
fn with_signal() -> Harness {
    let h = harness();
    let mut config = configuration(true, &[]);
    config.entitlements.push(DatasetEntitlement {
        dataset: "coinbase-1:daily".into(),
        instance_id: SIGNAL.into(),
        allowed: true,
        ..Default::default()
    });
    h.lake.configured(&config);
    h
}

fn quality_of(price: &Observation) -> (i32, Vec<i32>) {
    (price.meta().quality, price.meta().quality_reasons.clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_row_is_recorded_heard_with_its_state_and_left_out_of_a_default_read() {
    let h = harness();
    let mut heard = h
        .bus
        .subscribe_every("platform.lake.coinbase-1:daily.event.prices-recorded");
    record(
        &h,
        "coinbase-1",
        vec![judged(
            close("coinbase-1", "BTC:2026-10-07", BTC, "2026-10-07", "1"),
            QualityState::Invalid,
            &[QualityReason::ImplausibleTimestamp],
        )],
        "",
    )
    .unwrap();
    // Heard as recorded, flagged, not dropped (619 (3)).
    let event =
        PricesRecordedEvent::decode(&heard.recv().await.unwrap().envelope.payload[..]).unwrap();
    assert_eq!(
        event.price.unwrap().meta.unwrap().quality,
        QualityState::Invalid as i32
    );

    // A default read leaves it out: coinbase named quarantined (contract
    // v29, 619 (1)), asked nothing, kraken asked in its place.
    let default = try_read(&h, SourceChoice::default(), 0, "2026-10-07").unwrap();
    assert!(default.rows.is_empty());
    assert!(default.unanswered.iter().any(
        |u| u.dataset == "coinbase-1:daily" && u.reason == UnansweredReason::Quarantined as i32
    ));
    // Side by side, the same.
    let side = try_read(
        &h,
        SourceChoice {
            side_by_side: true,
            ..Default::default()
        },
        0,
        "2026-10-07",
    )
    .unwrap();
    assert!(side.rows.is_empty());

    // Named without include_quarantined: left out, quarantined.
    let plain = try_read(&h, named("coinbase-1:daily", false), 0, "2026-10-07").unwrap();
    assert!(plain.rows.is_empty());
    assert_eq!(
        plain.unanswered[0].reason,
        UnansweredReason::Quarantined as i32
    );
    // Named with it: answered, its state and reasons (W10.6).
    let quarantined = try_read(&h, named("coinbase-1:daily", true), 0, "2026-10-07").unwrap();
    assert_eq!(quarantined.rows.len(), 1);
    assert_eq!(
        quality_of(&quarantined.rows[0]),
        (
            QualityState::Invalid as i32,
            vec![QualityReason::ImplausibleTimestamp as i32]
        )
    );

    // include_quarantined on a default or side-by-side read: refused naming it.
    for sources in [
        SourceChoice {
            include_quarantined: true,
            ..Default::default()
        },
        SourceChoice {
            side_by_side: true,
            include_quarantined: true,
            ..Default::default()
        },
    ] {
        let refused = try_read(&h, sources, 0, "2026-10-07").unwrap_err();
        assert_eq!(fields_of(&refused), vec!["sources.include_quarantined"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_read_fails_over_past_a_quarantined_dataset_and_says_why() {
    let h = harness();
    record(
        &h,
        "coinbase-1",
        vec![judged(
            close("coinbase-1", "BTC:2026-10-07", BTC, "2026-10-07", "1"),
            QualityState::Invalid,
            &[QualityReason::CrossedQuote],
        )],
        "",
    )
    .unwrap();
    record(
        &h,
        "kraken-1",
        vec![close(
            "kraken-1",
            "BTC:2026-10-07",
            BTC,
            "2026-10-07",
            "62000",
        )],
        "",
    )
    .unwrap();
    let answer = try_read(&h, SourceChoice::default(), 0, "2026-10-07").unwrap();
    assert_eq!(answer.rows.len(), 1);
    assert_eq!(answer.rows[0].dataset(), "kraken-1:daily");
    // No read silently mixes sources: the dataset above it named.
    assert!(answer.unanswered.iter().any(
        |u| u.dataset == "coinbase-1:daily" && u.reason == UnansweredReason::Quarantined as i32
    ));
    assert!(
        h.store.want_changes().unwrap().is_empty(),
        "a quarantined dataset is asked nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suspicious_row_is_served_flagged_and_the_last_valid_row_stands_for_an_invalid_latest() {
    let h = harness();
    let mut earlier = close("coinbase-1", "BTC:1", BTC, "", "100");
    earlier.meta.as_mut().unwrap().valid_from_ns = NOW - 2 * DAY;
    let earlier = judged(
        earlier,
        QualityState::Suspicious,
        &[QualityReason::Duplicate],
    );
    let later = judged(
        close("coinbase-1", "BTC:2", BTC, "", "999999"),
        QualityState::Invalid,
        &[QualityReason::CrossedQuote],
    );
    record(&h, "coinbase-1", vec![earlier, later], "").unwrap();
    // The latest in force, the invalid row left out before it is chosen
    // (619 (4)): the earlier, suspicious row, served flagged (422).
    let answer = try_read(&h, SourceChoice::default(), 0, "").unwrap();
    assert_eq!(answer.rows.len(), 1);
    let Observation::Price(price) = &answer.rows[0] else {
        panic!()
    };
    assert_eq!(amount(price), "100");
    assert_eq!(
        quality_of(&answer.rows[0]),
        (
            QualityState::Suspicious as i32,
            vec![QualityReason::Duplicate as i32]
        )
    );
    // Named with include_quarantined, the invalid row is the one in force.
    let named = try_read(&h, named("coinbase-1:daily", true), 0, "").unwrap();
    let Observation::Price(price) = &named.rows[0] else {
        panic!()
    };
    assert_eq!(amount(price), "999999");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_not_valid_names_each_reason() {
    let h = harness();
    let refused = record(
        &h,
        "coinbase-1",
        vec![judged(
            close("coinbase-1", "k", BTC, "2026-10-07", "1"),
            QualityState::Suspicious,
            &[QualityReason::Unspecified],
        )],
        "",
    )
    .unwrap_err();
    assert_eq!(
        fields_of(&refused),
        vec!["prices[0].meta.quality_reasons[0]"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signals_assessment_is_its_own_record_raising_the_rows_effective_state() {
    let h = with_signal();
    record(
        &h,
        "coinbase-1",
        vec![close(
            "coinbase-1",
            "BTC:2026-10-07",
            BTC,
            "2026-10-07",
            "62000",
        )],
        "",
    )
    .unwrap();
    let before = h.clock.now_ns();
    h.clock.advance(1_000);
    assert_eq!(
        assess(
            &h,
            SIGNAL,
            vec![assessment("BTC:2026-10-07", 1, QualityState::Invalid)]
        )
        .unwrap(),
        1
    );
    // Never a rewrite: the row's body is as recorded; the assessment beside it.
    let kept = h.store.assessments().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        (
            kept[0].sequence,
            kept[0].by_instance.as_str(),
            kept[0].state
        ),
        (1, SIGNAL, QualityState::Invalid as i32)
    );

    // A default read leaves it out from now on.
    let default = try_read(&h, SourceChoice::default(), 0, "2026-10-07").unwrap();
    assert!(default.rows.is_empty());
    // Named with include_quarantined: its effective state and reasons.
    let quarantined = try_read(&h, named("coinbase-1:daily", true), 0, "2026-10-07").unwrap();
    assert_eq!(
        quality_of(&quarantined.rows[0]),
        (
            QualityState::Invalid as i32,
            vec![QualityReason::PriceOutlier as i32]
        )
    );
    // As of before the assessment, the row read as it was then.
    let then = tokio::task::block_in_place(|| {
        h.lake.read(
            ReadRequest {
                data_type: DataType::Price,
                subjects: vec![SubjectRef {
                    entity_id: BTC.into(),
                    ..Default::default()
                }],
                kinds: vec![],
                interval_ns: 0,
                sources: Some(SourceChoice::default()),
                at_ns: 0,
                business_date: "2026-10-07".into(),
                valid_from_ns: 0,
                valid_until_ns: 0,
                as_of_ns: before,
                page_size: 0,
                cursor: String::new(),
                after: None,
                tenors: Vec::new(),
                published_as_of_ns: 0,
                series_keys: Vec::new(),
                all_series: false,
                dates: None,
                window: Default::default(),
                fields: Vec::new(),
            },
            &envelope("reporting-1", true, ""),
        )
    })
    .unwrap();
    assert_eq!(then.rows.len(), 1);

    // States only escalate: a lower one refused naming its state.
    let lower = assess(
        &h,
        SIGNAL,
        vec![assessment("BTC:2026-10-07", 1, QualityState::Suspicious)],
    )
    .unwrap_err();
    assert_eq!(fields_of(&lower), vec!["assessments[0].state"]);
    // Within a batch too: an earlier item's state counts.
    record(
        &h,
        "coinbase-1",
        vec![close(
            "coinbase-1",
            "BTC:2026-10-06",
            BTC,
            "2026-10-06",
            "61000",
        )],
        "",
    )
    .unwrap();
    let batch = assess(
        &h,
        SIGNAL,
        vec![
            assessment("BTC:2026-10-06", 1, QualityState::Invalid),
            assessment("BTC:2026-10-06", 1, QualityState::Suspicious),
        ],
    )
    .unwrap_err();
    assert_eq!(fields_of(&batch), vec!["assessments[1].state"]);
    assert_eq!(h.store.assessments().unwrap().len(), 1, "refused whole");

    // A version the lake does not hold, and a row the plugin may not read:
    // refused naming the row key.
    let missing = assess(
        &h,
        SIGNAL,
        vec![assessment("BTC:2026-10-07", 2, QualityState::Invalid)],
    )
    .unwrap_err();
    assert_eq!(fields_of(&missing), vec!["assessments[0].row_key"]);
    let stranger = assess(
        &h,
        "reporting-2",
        vec![QualityAssessment {
            assessed_by_instance_id: "reporting-2".into(),
            ..assessment("BTC:2026-10-07", 1, QualityState::Invalid)
        }],
    )
    .unwrap_err();
    assert_eq!(fields_of(&stranger), vec!["assessments[0].row_key"]);
    // An unspecified state and no reasons: refused naming each.
    let mut unspecified = assessment("BTC:2026-10-07", 1, QualityState::Unspecified);
    let refused = assess(&h, SIGNAL, vec![unspecified.clone()]).unwrap_err();
    assert_eq!(fields_of(&refused), vec!["assessments[0].state"]);
    unspecified.state = QualityState::Invalid as i32;
    unspecified.reasons.clear();
    let refused = assess(&h, SIGNAL, vec![unspecified]).unwrap_err();
    assert_eq!(fields_of(&refused), vec!["assessments[0].reasons"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_assessment_names_the_kind_of_row_it_assesses() {
    // Contract v29 (628; W10.12): a close and its bar share a row key, so
    // an assessment names the kind it assesses; one naming a kind the key
    // holds no row of finds none, and a kind the lake holds none of is
    // refused naming data_type.
    let h = with_signal();
    record(
        &h,
        "coinbase-1",
        vec![close(
            "coinbase-1",
            "BTC:2026-10-07",
            BTC,
            "2026-10-07",
            "62000",
        )],
        "",
    )
    .unwrap();
    let of_kind = |kind: &str| QualityAssessment {
        data_type: kind.into(),
        ..assessment("BTC:2026-10-07", 1, QualityState::Suspicious)
    };
    let refused = assess(&h, SIGNAL, vec![of_kind("meridian.v1.Bar")]).unwrap_err();
    assert_eq!(fields_of(&refused), vec!["assessments[0].row_key"]);
    let refused = assess(&h, SIGNAL, vec![of_kind("meridian.v1.Nothing")]).unwrap_err();
    assert_eq!(fields_of(&refused), vec!["assessments[0].data_type"]);
    assert_eq!(
        assess(&h, SIGNAL, vec![of_kind("meridian.v1.Price")]).unwrap(),
        1
    );
    assert_eq!(h.store.assessments().unwrap().len(), 1);
}

/// The listing's quality counts of coinbase's daily (contract v29, W10.9):
/// valid, suspicious and invalid, of the rows in force.
fn quality_counts(h: &Harness) -> (u64, u64, u64) {
    let listed = tokio::task::block_in_place(|| {
        h.lake
            .list_datasets(&envelope("dashboard-1", false, ""))
            .unwrap()
    });
    let held = listed
        .datasets
        .iter()
        .find(|d| d.dataset == "coinbase-1:daily")
        .unwrap();
    (held.valid_count, held.suspicious_count, held.invalid_count)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_republish_whose_only_change_is_its_quality_state_is_a_restatement() {
    // Ruling 1006 (a): the same values sent again with another quality
    // state are the next version, a restatement, as a change in any field
    // is -- a quarantined row sent again valid replaces it -- and the same
    // state again changes nothing.
    let h = harness();
    let row = || close("coinbase-1", "BTC:2026-10-07", BTC, "2026-10-07", "62000");
    let tally = |reply: meridian_domain::v1::RecordObservationsReply| {
        (reply.recorded, reply.restated, reply.unchanged)
    };
    let quarantined = record(
        &h,
        "coinbase-1",
        vec![judged(
            row(),
            QualityState::Invalid,
            &[QualityReason::ImplausibleTimestamp],
        )],
        "",
    )
    .unwrap();
    assert_eq!(tally(quarantined), (1, 0, 0));
    assert!(
        try_read(&h, named("coinbase-1:daily", false), 0, "2026-10-07")
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(quality_counts(&h), (0, 0, 1));

    // Sent again valid, the same value: the next version, in force.
    let resent = record(&h, "coinbase-1", vec![row()], "").unwrap();
    assert_eq!(tally(resent), (0, 1, 0), "a restatement, never unchanged");
    let answer = try_read(&h, named("coinbase-1:daily", false), 0, "2026-10-07").unwrap();
    assert_eq!(answer.rows.len(), 1, "{:?}", answer.unanswered);
    assert_eq!(answer.rows[0].meta().version, 2);
    assert_eq!(
        crate::store::rank(answer.rows[0].meta().quality),
        QualityState::Valid as i32
    );
    assert_eq!(quality_counts(&h), (1, 0, 0));

    // Valid again, stated or left unspecified: unchanged.
    let mut stated = row();
    stated.meta.as_mut().unwrap().quality = QualityState::Valid as i32;
    let again = record(&h, "coinbase-1", vec![stated, row()], "").unwrap();
    assert_eq!(tally(again), (0, 0, 2));

    // Suspicious, the same value: the next version again.
    let flagged = record(
        &h,
        "coinbase-1",
        vec![judged(
            row(),
            QualityState::Suspicious,
            &[QualityReason::PriceOutlier],
        )],
        "",
    )
    .unwrap();
    assert_eq!(tally(flagged), (0, 1, 0));
    assert_eq!(quality_counts(&h), (0, 1, 0));
}

/// M5 3.4, step 6: an assessment is its sender's own, and one naming
/// another plugin is refused, its batch recorded in no part.
#[tokio::test(flavor = "multi_thread")]
async fn an_assessment_naming_another_plugin_is_refused_and_none_of_its_batch_kept() {
    let h = with_signal();
    record(
        &h,
        "coinbase-1",
        vec![close(
            "coinbase-1",
            "BTC:2026-10-07",
            BTC,
            "2026-10-07",
            "1",
        )],
        "",
    )
    .unwrap();
    let mine = assessment("BTC:2026-10-07", 1, QualityState::Suspicious);
    for named in ["signal-9", ""] {
        let forged = QualityAssessment {
            assessed_by_instance_id: named.into(),
            ..mine.clone()
        };
        let refused = assess(&h, SIGNAL, vec![mine.clone(), forged]).unwrap_err();
        assert_eq!(
            meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
            Some(meridian_pb::v1::RefusalReason::SenderMismatch as i32),
            "{refused}"
        );
        assert_eq!(
            meridian_bus::refusal_fields(&refused),
            ["assessments[1].assessed_by_instance_id"]
        );
    }
    let kept = tokio::task::block_in_place(|| h.store.assessments().unwrap());
    assert!(kept.is_empty(), "{kept:?}");
}

/// M5 3.5: a plugin's assessments are held to what it may read, whether or
/// not its envelope says a scope applies, and to the datasets it declares
/// itself, which need no entitlement.
#[tokio::test(flavor = "multi_thread")]
async fn a_plugin_assesses_what_it_may_read_and_its_own_datasets_alone() {
    use meridian_bus::sender::{class_of, within, Sender, Verified};
    let h = with_signal();
    record(
        &h,
        "coinbase-1",
        vec![close(
            "coinbase-1",
            "BTC:2026-10-07",
            BTC,
            "2026-10-07",
            "1",
        )],
        "",
    )
    .unwrap();
    let assessed = |by: &str, scoped: bool, state: QualityState| {
        let request = RecordQualityAssessmentsRequest {
            assessments: vec![QualityAssessment {
                assessed_by_instance_id: by.into(),
                ..assessment("BTC:2026-10-07", 1, state)
            }],
        };
        let asked = Verified::Sender(Sender {
            name: by.into(),
            class: class_of(by),
        });
        tokio::task::block_in_place(|| {
            within(asked, || {
                h.lake
                    .record_quality_assessments(request, &envelope(by, scoped, ""))
            })
        })
    };
    for scoped in [false, true] {
        let refused = assessed("signal-2", scoped, QualityState::Suspicious).unwrap_err();
        assert_eq!(fields_of(&refused), ["assessments[0].row_key"], "{scoped}");
        assert!(refused.contains("that this plugin may read"), "{refused}");
    }
    let kept = || tokio::task::block_in_place(|| h.store.assessments().unwrap());
    assert!(kept().is_empty(), "{:?}", kept());
    // Entitled to it; and entitled to nothing, the dataset its own.
    for by in [SIGNAL, "coinbase-1"] {
        for scoped in [false, true] {
            let reply = assessed(by, scoped, QualityState::Suspicious).unwrap();
            assert_eq!(reply.recorded, 1, "{by} {scoped}");
        }
    }
    let by: Vec<String> = kept().into_iter().map(|a| a.by_instance).collect();
    assert_eq!(by, [SIGNAL, SIGNAL, "coinbase-1", "coinbase-1"]);
}

/// A state is the row's: a read by the record that stays answers a replaced
/// record's row with its own, and never with one of the rows beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_records_row_is_answered_with_its_own_state() {
    let h = with_signal();
    let records = [("k-1", LOCAL), ("k-2", AAPL), ("k-3", BTC)];
    let rows = records.map(|(key, subject)| close("coinbase-1", key, subject, "2026-10-07", "1"));
    record(&h, "coinbase-1", rows.into(), "").unwrap();
    for step in [[LOCAL, AAPL], [AAPL, BTC]] {
        h.store.keep_alias(step[0], step[1], NOW).unwrap();
    }
    let states = |marked: &[&str]| {
        let answer = try_read(&h, named("coinbase-1:daily", true), 0, "2026-10-07").unwrap();
        let mut rows: Vec<_> = answer
            .rows
            .iter()
            .map(|row| {
                let of = (row.meta().row_key.clone(), row.subject().to_string());
                (of, quality_of(row))
            })
            .collect();
        rows.sort();
        let expected = records.map(|(key, subject)| {
            let mark = (
                QualityState::Invalid as i32,
                vec![QualityReason::PriceOutlier as i32],
            );
            let mark = if marked.contains(&key) {
                mark
            } else {
                Default::default()
            };
            ((key.to_string(), subject.to_string()), mark)
        });
        assert_eq!(rows, expected, "marked {marked:?}");
    };
    states(&[]);
    for marked in [&["k-3"][..], &["k-1", "k-3"]] {
        let mark = assessment(marked[0], 1, QualityState::Invalid);
        assert_eq!(assess(&h, SIGNAL, vec![mark]).unwrap(), 1);
        states(marked);
    }
}
