//! A replacement heard while database 0 does not answer: nothing sends it
//! again, so it is held and kept by the sweep that runs already.

use super::*;

fn replaced(by: &str) -> Envelope {
    Envelope {
        meta: None,
        payload_type: "meridian.v1.InstrumentReplacedEvent".into(),
        payload: InstrumentReplacedEvent {
            replaced_instrument_id: LOCAL.into(),
            instrument: Some(InstrumentRecord {
                instrument_id: by.into(),
                ..Default::default()
            }),
            replaced_at_ns: NOW,
            ..Default::default()
        }
        .encode_to_vec(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_heard_in_silence_is_kept_by_the_sweep_once_the_store_answers() {
    let h = harness();
    let kept = || h.store.aliases().unwrap().get(LOCAL).cloned();
    h.store.refuse_aliases(true);
    h.lake.hear(replaced(AAPL));
    h.clock.advance(1);
    // The same record's again, by another: the first heard stands, as the
    // first kept does.
    h.lake.hear(replaced(BTC));
    h.lake.sweep_wants();
    assert_eq!(kept(), None, "the store still refuses");

    h.store.refuse_aliases(false);
    h.lake.sweep_wants();
    assert_eq!(kept().as_deref(), Some(AAPL), "kept by the sweep");
    // Kept once, dated when it was heard, and held no longer.
    let logged = || {
        let page = h.store.read_changes(meridian_changes::CONTROL, 0, 100);
        let changes = page.unwrap().changes;
        let aliases = changes
            .into_iter()
            .filter(|change| change.kind == crate::store::CONTROL_ALIAS);
        aliases.map(|change| change.body).collect::<Vec<_>>()
    };
    let once = vec![crate::store::alias_body(LOCAL, AAPL, NOW)];
    assert_eq!(logged(), once);
    h.lake.sweep_wants();
    assert_eq!(logged(), once);
}
