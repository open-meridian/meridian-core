//! A write of no rows says nothing of the writer's seat.

use super::*;

/// A part with no rows confirms nothing: nothing of it was compared at its
/// database. The held row is read from the record past the bound of the last
/// commit of one, alone or in the stream's batch.
#[test]
fn a_part_with_no_rows_confirms_nothing() {
    for batched in [false, true] {
        let record = Arc::new(MemoryStore::new());
        let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
        let clock = Arc::new(ManualClock::at(NOW));
        hot.held_to(Arc::new(meridian_changes::held::Seat::one(
            meridian_changes::held::Bound::new(
                clock.clone() as Arc<dyn Clock>,
                std::time::Duration::from_secs(6),
                || HELD,
                |_| Err("the database does not answer".to_string()),
            ),
        )));
        let query = latest_quote(BTC);
        hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
            .unwrap();
        versions(&hot, &query);
        hot.load_wanted();
        hot.record(LIVE, vec![quote_of(BTC, "b", NOW + 1, "101")], NOW + 1)
            .unwrap();
        clock.advance(5_000_000_000);
        assert_eq!(versions(&hot, &query).1, (true, "latest"));
        match batched {
            true => {
                let done = hot.record_parts(LIVE, vec![Vec::new()], &[None], NOW + 2);
                assert!(done[0].is_ok(), "{done:?}");
            }
            false => drop(hot.record(LIVE, Vec::new(), NOW + 2).unwrap()),
        }
        clock.advance(2_000_000_000);
        assert_eq!(
            versions(&hot, &query).1,
            (false, "record"),
            "confirmed by no rows; batched: {batched}"
        );
    }
}
