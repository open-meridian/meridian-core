//! A past time is the record's, never the hot layer's.

use super::*;
use meridian_domain::v1::QualityState;
use meridian_lake::hot::{Bounds, HotStore};

/// A row assessed invalid, its key loaded into memory since: a read as of
/// before the assessment answers it as the record knew it then.
#[test]
fn a_read_as_of_before_an_assessment_is_not_memorys() {
    let store = Arc::new(store());
    let dataset = unique("coinbase-1:trades");
    let subject = unique("LCL-BTC");
    let rows = vec![
        trade(&dataset, "a", &subject, 10),
        trade(&dataset, "b", &subject, 20),
    ];
    let done = store.record(&dataset, rows, 1_000).unwrap();
    let b = &done.rows[1];
    let invalid = escalation(&dataset, b, QualityState::Invalid, 2_000);
    store.assess(&[invalid]).unwrap();
    let hot = HotStore::new(store.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let latest = latest_query(&dataset, &subject, true);
    hot.read(&latest).unwrap();
    hot.load_wanted();
    let answers = |store: &dyn Store| -> Vec<(String, i32)> {
        let query = Query {
            as_of_ns: 1_500,
            ..latest.clone()
        };
        let rows = store.read(&query).unwrap();
        let said = |row: &Observation| (row.meta().row_key.clone(), row.meta().quality);
        rows.iter().map(said).collect()
    };
    let kept = answers(store.as_ref());
    assert!(kept.contains(&("b".into(), b.meta().quality)), "{kept:?}");
    assert_eq!(answers(hot.as_ref()), kept);
}
