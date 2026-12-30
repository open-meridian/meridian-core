//! What memory keeps of a dataset whose write was refused: nothing where the
//! record may hold rows no answer said, all of it where it holds none.

use super::*;
use crate::store::StoreError;

#[test]
fn a_dataset_whose_write_may_be_recorded_is_read_from_the_record_after() {
    let held = || StoreError::Held("a move's".into());
    let lost = || StoreError::Held("a move's".into()).after_unknown("connection closed");
    let refusals: [(fn() -> StoreError, bool); 5] = [
        (
            || StoreError::Unavailable("connection closed".into()),
            false,
        ),
        (|| StoreError::RecordUnread("its owner".into()), false),
        (lost, false),
        (held, true),
        (|| StoreError::Overloaded("its sessions".into()), true),
    ];
    for (refused, stays) in refusals {
        let record = Arc::new(MemoryStore::new());
        let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
        let query = latest_quote(BTC);
        let write = |bid: &str| hot.record(LIVE, vec![quote_of(BTC, "a", NOW, bid)], NOW);
        write("100").unwrap();
        hot.read(&query).unwrap();
        hot.load_wanted();
        assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")), "held");
        record.on_write(move |_| Err(refused()));
        let failed = write("101").unwrap_err();
        assert_eq!(versions(&hot, &query).1 .0, stays, "{failed:?}");
    }
}
