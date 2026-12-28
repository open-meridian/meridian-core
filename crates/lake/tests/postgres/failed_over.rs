//! What a writer's hot layer holds after a failover of its database that
//! lost the last commits (contract v30, stage C): nothing of them, whichever
//! call met the new timeline.

use super::*;
use meridian_changes::held::{Bound, Seat, Shown};
use meridian_changes::scratch::kept::{Kept, ANOTHER};
use meridian_changes::timeline::Timeline;
use meridian_lake::hot::{Bounds, HotStore};

/// `kept` failed over to: `writer` holds a token made good on another
/// database, and its next connection looks.
pub(crate) fn failed_over(kept: Kept, writer: &PostgresStore) {
    kept.failed_over("lake_change_head");
    writer.known_by(ANOTHER);
    writer.timeline_watch().unsettled();
}

/// A writer behind its hot layer over a lake of its own, and the latest of
/// one subject of a dataset, loaded.
struct Member {
    store: Arc<PostgresStore>,
    hot: Arc<HotStore>,
    dataset: String,
    subject: String,
    url: Scratch,
}

impl Member {
    fn new(tag: &str) -> Self {
        let (url, store) = isolated(tag);
        store.adopt().unwrap();
        store.follow_timeline().unwrap();
        let store = Arc::new(store);
        let member = Self {
            hot: HotStore::new(store.clone() as Arc<dyn Store>, Bounds::DEFAULT),
            store,
            dataset: unique("coinbase-1:daily"),
            subject: unique("LCL-BTC"),
            url,
        };
        member.record("kept", 1);
        member
    }

    fn record(&self, key: &str, day: i64) {
        let date = format!("2026-10-{day:02}");
        let row = close(&self.dataset, key, &self.subject, &date, day);
        self.hot.record(&self.dataset, vec![row], day * 10).unwrap();
    }

    fn latest(&self, store: &dyn Store) -> Vec<(String, u64)> {
        let rows = store.read(&Query {
            datasets: vec![self.dataset.clone()],
            subjects: vec![self.subject.clone()],
            data_type: DataType::Price,
            kinds: Vec::new(),
            interval_ns: 0,
            when: When::Latest { at_ns: 0 },
            as_of_ns: 0,
            published_as_of_ns: 0,
            latest_only: true,
        });
        let rows = rows.unwrap();
        rows.iter()
            .map(|row| (row.meta().row_key.clone(), row.meta().sequence))
            .collect()
    }

    /// The latest, asked, loaded, and asked again: from memory.
    fn loaded(&self) -> Vec<(String, u64)> {
        self.latest(&*self.hot);
        self.hot.load_wanted();
        assert!(self.hot.held().0 .0 > 0, "held");
        self.latest(&*self.hot)
    }

    /// Where a read of the latest is marked.
    fn mark(&self) -> Option<u64> {
        let (heads, unread) = self.hot.heads_apart(std::slice::from_ref(&self.dataset));
        assert!(unread.is_empty(), "{unread:?}");
        heads.get(&self.dataset).copied()
    }
}

/// A failover that lost commits, met by a call that is not the timer's
/// look: that call raised the epoch, and the timer finds nothing moved.
/// Before, memory kept the lost rows, and a price recorded after under a
/// number memory had already was acknowledged and never answered.
#[test]
fn no_row_a_failover_lost_is_answered_and_every_one_recorded_since_is() {
    let member = Member::new("lake-failed-over");
    let kept = Kept::of(&member.url);
    member.record("lost-1", 2);
    member.record("lost-2", 3);
    assert_eq!(member.loaded(), [("lost-2".into(), 3)]);
    failed_over(kept, &member.store);
    let before = member.store.epoch();
    member.hot.head_epoch().unwrap();
    assert_eq!(member.store.epoch(), before + 1, "raised by that call");
    assert_eq!(member.hot.follow_timeline().unwrap(), Timeline::Same);

    member.record("since", 4);
    let stored = member.latest(&*member.store);
    assert_eq!(stored, [("since".into(), 2)]);
    assert_eq!(member.mark(), Some(2), "marked where the record stands");
    assert_eq!(member.latest(&*member.hot), stored);
    assert_eq!(member.loaded(), stored, "and once loaded again");
}

/// A commit the timeline was raised beside: it may be one the record lost,
/// so memory does not hold it.
#[test]
fn a_commit_answered_after_a_raise_is_read_from_the_record() {
    let member = Member::new("lake-raised-beside");
    member.loaded();
    let mut admin = postgres::Client::connect(&member.url, postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE lake_row IN SHARE MODE")
        .unwrap();
    std::thread::scope(|scope| {
        let written = scope.spawn(|| member.record("beside", 2));
        let mut look = postgres::Client::connect(&member.url, postgres::NoTls).unwrap();
        let waiting = "SELECT count(*) FROM pg_locks
                        WHERE NOT granted AND relation = 'lake_row'::regclass";
        while look.query_one(waiting, &[]).unwrap().get::<_, i64>(0) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        meridian_changes::timeline::count_raised();
        // Loaded again under the new count, before the commit is answered.
        assert_eq!(member.loaded(), [("kept".into(), 1)]);
        admin.batch_execute("COMMIT").unwrap();
        written.join().unwrap();
    });
    assert_eq!(member.hot.held().0 .0, 0, "one a raise came beside");
    assert_eq!(member.loaded(), member.latest(&*member.store));
}

/// The last check before an answer from memory: the read of the seat's head
/// that confirms the bound can be what meets the new timeline.
#[test]
fn rows_taken_from_memory_before_a_raise_are_not_answered_after_it() {
    let member = Member::new("lake-raised-at-the-look");
    let kept = Kept::of(&member.url);
    member.record("lost", 2);
    assert_eq!(member.loaded(), [("lost".into(), 2)]);
    failed_over(kept, &member.store);
    let looking = member.store.clone();
    member.hot.held_to(Arc::new(Seat::one(Bound::new(
        Arc::new(SystemClock),
        std::time::Duration::from_secs(60),
        || meridian_changes::token::Token {
            generation: 1,
            epoch: 1,
        },
        move |_| {
            looking.head_epoch().map_err(|failed| failed.to_string())?;
            Ok(Shown::Held)
        },
    ))));
    let read = member.latest(&*member.hot);
    assert_eq!(read, [("kept".into(), 1)], "the record's");
}
