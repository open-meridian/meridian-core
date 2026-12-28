//! Two halves of a split number on from one close, so a row of each can
//! hold one sequence: neither hides the other from a closed day's re-check
//! read over two databases, nor from the assessments of one request.

use super::moved_reads::moved;
use super::*;
use meridian_domain::v1::{
    QualityAssessment, QualityReason, QualityState, RecordQualityAssessmentsReply,
    RecordQualityAssessmentsRequest,
};

/// `a`'s rows by row key, its lower half's `low` and its upper half's `high`
/// at one sequence.
fn at_one_sequence(a: &Across, record: impl Fn(&str, &str)) {
    let (_, high) = halves_of("lake-halves");
    record("low", &a.low);
    record("before", &high);
    record("high", &high);
}

fn sequence_of(rows: &[(i64, String)], key: &str) -> i64 {
    rows.iter().find(|(_, of)| of == key).unwrap().0
}

/// A re-check reads the dataset's dated rows a chunk at a time, each from
/// after the last row of the one before. Over two databases a chunk was cut
/// between two halves' rows of one sequence, and the second never read.
#[test]
fn a_chunk_over_two_databases_ends_after_every_row_of_its_last_sequence() {
    let a = across("lake-halves", true);
    let date = "2026-10-07".to_string();
    let written = |key: &str, subject: &str| {
        let mut row = trade(&a.dataset, key, subject, 20);
        row.meta_mut().business_date = date.clone();
        a.zero.record(&a.dataset, vec![row], 2_000).unwrap();
    };
    at_one_sequence(&a, written);
    moved(&a, &a.lower(), 1);
    let upper = a.rows(0, &format!("{}/8000-ffff", a.dataset));
    let lower = a.rows(1, &a.lower());
    let at = sequence_of(&lower, "low");
    assert_eq!(at, sequence_of(&upper, "high"), "{lower:?} {upper:?}");

    let (mut after, mut checked) = (0, Vec::new());
    loop {
        let rows = (a.zero)
            .dated_on(&a.dataset, std::slice::from_ref(&date), after, 2)
            .unwrap();
        let Some(last) = rows.last() else { break };
        after = last.meta().sequence;
        checked.extend(rows.iter().map(|row| row.meta().row_key.clone()));
    }
    checked.sort();
    assert_eq!(checked, ["before", "high", "low"]);
}

/// Each row's state is raised apart: the second row assessed was refused as
/// lower than the state the first, another half's, had just been given.
#[tokio::test(flavor = "multi_thread")]
async fn two_halves_rows_of_one_sequence_are_assessed_apart_in_one_request() {
    let (a, bus, lake) = tokio::task::block_in_place(|| {
        let a = across("lake-halves", true);
        at_one_sequence(&a, |key, subject| {
            let row = trade(&a.dataset, key, subject, 20);
            a.zero.record(&a.dataset, vec![row], 2_000).unwrap();
        });
        let lower = sequence_of(&a.rows(0, &a.lower()), "low");
        let upper = a.rows(0, &format!("{}/8000-ffff", a.dataset));
        assert_eq!(lower, sequence_of(&upper, "high"));
        let store = Arc::clone(&a.zeros[0]);
        let (bus, lake) = bounded::serve(store, &a.dataset, &["meridian.v1.Trade"], None);
        (a, bus, lake)
    });
    let assessed = |key: &str, state: QualityState| QualityAssessment {
        dataset: a.dataset.clone(),
        row_key: key.into(),
        version: 1,
        state: state as i32,
        reasons: vec![QualityReason::PriceOutlier as i32],
        assessed_by_instance_id: bounded::READER.into(),
        ..Default::default()
    };
    let reply: RecordQualityAssessmentsReply = bounded::ask(
        &bus,
        meridian_lake::service::RECORD_QUALITY_ASSESSMENTS,
        "meridian.v1.RecordQualityAssessmentsRequest",
        RecordQualityAssessmentsRequest {
            assessments: vec![
                assessed("low", QualityState::Invalid),
                assessed("high", QualityState::Suspicious),
            ],
        },
    )
    .await;
    assert_eq!(reply.recorded, 2);
    let kept = tokio::task::block_in_place(|| {
        let kept = a.zeros[0].assessments().unwrap();
        drop((a, bus, lake));
        kept
    });
    let states: Vec<_> = kept.iter().map(|a| (&*a.row_key, a.state)).collect();
    let (invalid, suspicious) = (QualityState::Invalid, QualityState::Suspicious);
    assert_eq!(
        states,
        [("low", invalid as i32), ("high", suspicious as i32)]
    );
}
