//! What a writer's hot layer holds after a failover of its database that
//! lost the last commits (contract v30, stage C): nothing of them, whichever
//! call met the new timeline.

use super::change_log::isolated;
use super::*;
use meridian_changes::scratch::kept::{Kept, ANOTHER};
use meridian_changes::timeline::Timeline;
use meridian_instrument::hot::{HotStore, DEFAULT_BYTES};

/// A version of a record, and a whole record, that a failover lost, and what
/// a replaced one became: each held in memory, and answered from there until
/// it was written again, with the store no longer having it.
#[test]
fn no_record_a_failover_lost_is_answered_from_memory() {
    let (url, store) = isolated();
    store.adopt().unwrap();
    store.follow_timeline().unwrap();
    let store = Arc::new(store);
    let hot = HotStore::new(store.clone() as Arc<dyn Store>, DEFAULT_BYTES);
    let first = minted(&store, "AAA");
    let id = first.instrument_id.clone();
    let kept = Kept::of(&url);
    let second = Instrument {
        version: 2,
        description: "lost".into(),
        ..first.clone()
    };
    let written = hot.write(second, 1, entry(&id, 2, "amend")).unwrap();
    assert_eq!(written, Written::Stored);
    let lost = minted(&store, "BBB").instrument_id;
    let version = |of: &str| hot.by_id(of).unwrap().map(|held| held.version);
    assert_eq!((version(&id), version(&lost)), (Some(2), Some(1)));

    kept.failed_over("instrument_change_head");
    store.known_by(ANOTHER);
    store.timeline_watch().unsettled();
    let before = store.epoch();
    assert!(hot.by_id("LCL-NEVER").unwrap().is_none());
    assert_eq!(store.epoch(), before + 1, "raised by that read");
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    assert_eq!((version(&id), version(&lost)), (Some(1), None));
}
