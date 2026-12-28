//! When a count is read again after a read of it failed, or could not begin.

use super::*;

/// The pause after a count's failed reads in a row: the scrub's back-off's
/// shape, at a count's scale -- ten seconds, doubled each time, at most
/// [`crate::hot::COUNTS_BEHIND_AT_MOST`].
#[test]
fn a_counts_pause_after_failed_reads_doubles_to_its_bound() {
    use crate::hot::{pause_after, COUNT_PAUSE_FIRST};
    let seconds = |failed| pause_after(COUNT_PAUSE_FIRST, failed).as_secs();
    assert_eq!([1, 2, 3, 4, 5, 40].map(seconds), [10, 20, 40, 60, 60, 60]);
}

/// Review finding F6 (batch n): where no thread can be made for a count's
/// read, its asker is refused at once, saying so, with a retry-after. It
/// took its turn's mark after the failed beginning had already ended it, so
/// it waited for another read that never came: to its request's end, then
/// refused for having waited, or with no end to its wait, for ever.
#[test]
fn a_count_with_no_thread_to_read_it_on_is_refused_at_once_saying_so() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let asked = |until: Option<std::time::Duration>| {
        let hot = hot.clone();
        let (answered, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            crate::hot::NO_THREAD_FOR_A_COUNT.set(true);
            let began = std::time::Instant::now();
            let asked = hot.quality_counts_within(
                until.map(|until| began + until),
                crate::hot::COUNTS_BEHIND_AT_MOST,
            );
            answered.send((asked.map(|_| ()), began.elapsed())).unwrap();
        });
        answer.recv_timeout(std::time::Duration::from_secs(5))
    };
    for until in [Some(std::time::Duration::from_secs(2)), None] {
        let Ok((asked, waited)) = asked(until) else {
            panic!("{until:?}: the asker waits for ever on a read never begun");
        };
        let refused = asked.expect_err("nothing to answer").on_the_bus();
        assert!(
            refused.contains("no thread to read it on"),
            "{until:?}: {refused}"
        );
        assert!(
            meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
            "{refused}"
        );
        assert!(
            waited < std::time::Duration::from_millis(500),
            "{until:?}: it waited {waited:?}"
        );
    }
}

/// The counts are of the whole lake, and no commit of another writer group's
/// says so here: held, they are behind from the moment their read began, and
/// past the bound read again. This member's layer answered them, writing
/// nothing itself, for as long as it ran.
#[test]
fn counts_another_writer_group_changes_are_read_again_past_their_bound() {
    use meridian_changes::groups::Groups;
    let record = Arc::new(MemoryStore::new());
    let [zero, one] = [0, 1].map(|group| {
        let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
        hot.for_group(Groups::new(group, 2).unwrap());
        hot
    });
    let written = |n: i64| {
        let quote = quote_of(BTC, &format!("q{n}"), NOW + n, "100");
        one.record("quotes", vec![quote], NOW).unwrap();
    };
    let within = |behind| in_force(&zero.quality_counts_within(None, behind).unwrap());
    written(1);
    assert_eq!(within(crate::hot::COUNTS_BEHIND_AT_MOST), 1);
    written(2);
    let bound = std::time::Duration::from_millis(50);
    std::thread::sleep(2 * bound);
    assert_eq!(within(bound), 2, "read again past the bound");
}

/// One writer group hears of every commit: its counts, nothing committed
/// since, are answered from memory however long ago they were read.
#[test]
fn counts_only_this_writer_group_changes_are_not_read_again() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.quality_counts().unwrap();
    noted::begin();
    hot.quality_counts_within(None, std::time::Duration::ZERO)
        .unwrap();
    assert_eq!(noted::take(), (true, "catalogue"));
}
