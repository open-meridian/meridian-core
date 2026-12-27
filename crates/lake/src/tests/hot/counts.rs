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
