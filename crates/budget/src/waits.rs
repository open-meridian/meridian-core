//! What a request waits for once admitted, counted over all it waits for:
//! its time waiting, and not what it does between two waits.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use meridian_clock::Deadline;

/// The waits of one request, [`WAIT`](crate::WAIT) in all: its first ends
/// that long after it came, its turn and its room at the gate included, and
/// what that one left is all its later ones have together. Shared by every
/// thread that answers it; two waits at one time are counted once.
#[derive(Debug)]
pub struct Waits {
    first_ends: Deadline,
    count: Mutex<Count>,
}

#[derive(Debug, Default)]
struct Count {
    /// What is left for its later waits, once it had its first.
    left: Option<Duration>,
    /// How many of its threads wait now, and when all of them end.
    now: usize,
    end: Option<Deadline>,
}

/// One wait of a request under way, counted until it is dropped.
#[derive(Debug)]
pub struct Wait<'a> {
    of: &'a Waits,
    /// When it is given up on.
    pub until: Deadline,
}

impl Waits {
    /// Of a request whose first wait ends at `first_ends`.
    pub fn of_one_whose_first_ends(first_ends: std::time::Instant) -> Self {
        Self {
            first_ends: Deadline::at(first_ends),
            count: Mutex::default(),
        }
    }

    fn count(&self) -> MutexGuard<'_, Count> {
        self.count.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether its first wait is over, however short it was.
    pub fn had_its_first(&self) -> bool {
        self.count().left.is_some()
    }

    /// A wait begins.
    pub fn begin(&self) -> Wait<'_> {
        let mut count = self.count();
        let left = count.left;
        let until = *count.end.get_or_insert_with(|| match left {
            None => self.first_ends,
            Some(left) => Deadline::after(left),
        });
        count.now += 1;
        Wait { of: self, until }
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let mut count = self.of.count();
        count.now -= 1;
        if count.now == 0 {
            count.end = None;
            count.left = Some(self.until.left());
        }
    }
}

/// The same request's.
impl PartialEq for Waits {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for Waits {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const A_WHILE: Duration = Duration::from_millis(40);

    /// Of a request that came now and had its first wait.
    fn begun() -> (Waits, Duration) {
        let waits = Waits::of_one_whose_first_ends(Instant::now() + crate::WAIT);
        assert!(!waits.had_its_first());
        drop(waits.begin());
        let left = left(&waits);
        assert!(left <= crate::WAIT);
        (waits, left)
    }

    fn left(waits: &Waits) -> Duration {
        waits.count().left.expect("it had its first")
    }

    #[test]
    fn what_is_done_between_two_waits_is_not_counted() {
        let (waits, before) = begun();
        std::thread::sleep(A_WHILE);
        let asked = Instant::now();
        let until = waits.begin().until.left();
        assert!(until + asked.elapsed() >= before, "{until:?} of {before:?}");
        assert!(left(&waits) <= before);
    }

    #[test]
    fn two_waits_at_one_time_are_counted_once() {
        let (waits, before) = begun();
        let began = Instant::now();
        let (one, other) = (waits.begin(), waits.begin());
        std::thread::sleep(A_WHILE);
        drop(one);
        std::thread::sleep(A_WHILE);
        drop(other);
        let (counted, passed) = (before - left(&waits), began.elapsed());
        assert!(counted >= 2 * A_WHILE && counted <= passed, "{counted:?}");
    }

    #[test]
    fn a_first_wait_past_the_whole_time_leaves_none() {
        let waits = Waits::of_one_whose_first_ends(Instant::now());
        drop(waits.begin());
        assert_eq!(left(&waits), Duration::ZERO);
        assert_eq!(waits.begin().until.left(), Duration::ZERO);
    }
}
