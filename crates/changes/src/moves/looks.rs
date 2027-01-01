//! When a store's mover looks again at the moves the ownership record holds
//! `moving` (M2 4.2, Crashes): each minute, and sooner while one it looked
//! at still stands, and at once where a move asked by hand may ([`Wake`]).
//! The book's mover and the lake's sweep by this one loop.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::as_read::{self, OpenRecord};
use crate::assignment::{self, Item, Mover};
use crate::owning;
use crate::seat::{self, Seat};

/// How long after one sweep the next comes.
pub const LOOK_EVERY: Duration = Duration::from_secs(60);

/// How long after a sweep that left a move standing the next comes, within
/// the move's hold.
pub const LOOK_SOON: Duration = Duration::from_secs(2);

/// What one sweep of a store's moves did.
#[derive(Debug)]
pub struct Swept<E> {
    /// What each move it ran or finished ended as.
    pub ended: Vec<E>,
    /// How many moves it left standing ([`left_standing`]); none where the
    /// record's moves were not read.
    pub standing: Option<usize>,
}

/// How long until the next sweep, as of `now`, after one that left
/// `standing` moves standing, with the first sweep of those that did before
/// it, `since`; and that first sweep for the next. A sweep that did not read
/// the record's moves changes nothing of it: they stand until one is seen
/// not to.
pub fn next_look(
    standing: Option<usize>,
    since: Option<Instant>,
    now: Instant,
    hold: Duration,
) -> (Duration, Option<Instant>) {
    let since = match standing {
        Some(0) => None,
        Some(_) => since.or(Some(now)),
        None => since,
    };
    // A move this sweep left standing is looked at again in 2 s, for at most the move's hold; then each minute.
    match since {
        Some(first) if now.duration_since(first) < hold => (LOOK_SOON, since),
        _ => (LOOK_EVERY, since),
    }
}

/// Ends the loop's wait: the thread that ran a move asked by hand says so
/// where it ended in an error or left its move standing. Any number of them
/// while the loop sweeps make one sweep after it; told where no loop runs,
/// nothing comes of it.
#[derive(Clone, Default)]
pub struct Wake(Arc<Notify>);

impl Wake {
    pub fn wake(&self) {
        self.0.notify_one();
    }
}

/// `sweep` run at once and again each [`next_look`] after it ends, or as
/// `wake` is told, off the runtime's threads; it answers its
/// [`Swept::standing`]. A woken one that did not read the record's moves
/// left one standing: the one it was woken for, whose hold is its own.
pub async fn sweep_forever(
    hold: Duration,
    wake: Wake,
    sweep: impl Fn() -> Option<usize> + Send + Sync + 'static,
) {
    let (sweep, mut since, mut woken) = (Arc::new(sweep), None, false);
    loop {
        let sweeping = Arc::clone(&sweep);
        let standing = tokio::task::spawn_blocking(move || sweeping())
            .await
            .unwrap_or(None)
            .or(woken.then_some(1));
        // What it was woken for has a hold of its own, whatever stood before.
        since = since.filter(|_| !woken);
        let (wait, first) = next_look(standing, since, meridian_clock::moment(), hold);
        since = first;
        woken = tokio::select! {
            () = meridian_clock::wait(wait) => false,
            () = wake.0.notified() => true,
        };
    }
}

/// How many of `left`, the items a sweep did not finish the moves of, the
/// record still holds `moving`, for the mover `held` seated in `seat`. None
/// of them where the seat is no longer its own ([`owning::still_seated`]):
/// they are the moves of the mover that took it, which sweeps by itself.
/// Every one where the record does not answer. Asked with no move of this
/// mover's own under way; nothing is read where nothing is left.
pub fn left_standing(
    open: &Arc<OpenRecord>,
    seat: Seat,
    held: Option<Mover>,
    left: Vec<Item>,
) -> usize {
    let Some(held) = held.filter(|_| !left.is_empty()) else {
        return 0;
    };
    let (open, all) = (Arc::clone(open), left.len());
    let read = as_read::in_time(move || {
        let mut client = as_read::opened(&*open)?;
        let mut standing = 0;
        for item in &left {
            let row = assignment::now(&mut client, item)?;
            standing += usize::from(row.is_some_and(|row| row.moving_to.is_some()));
        }
        let now = seat::now(&mut client, &seat)?;
        Ok(match owning::still_seated(&held, &now) {
            true => standing,
            false => 0,
        })
    });
    read.unwrap_or_else(|failed| {
        tracing::warn!(%failed, "the moves a sweep left were not read again: taken as standing");
        all
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    const HOLD: Duration = Duration::from_secs(super::super::HOLD_SECONDS);

    /// When each sweep began, since the first, over `over`: each leaves what
    /// `standing` says of the time it begins at.
    async fn looks(
        over: Duration,
        standing: impl Fn(Duration) -> Option<usize> + Send + Sync + 'static,
    ) -> Vec<u64> {
        looks_woken(over, Wake::default(), standing).await
    }

    /// [`looks`], `wake` told from elsewhere.
    async fn looks_woken(
        over: Duration,
        wake: Wake,
        standing: impl Fn(Duration) -> Option<usize> + Send + Sync + 'static,
    ) -> Vec<u64> {
        let (began, seen) = (meridian_clock::moment(), Arc::new(Mutex::new(Vec::new())));
        let sweeps = Arc::clone(&seen);
        let forever = sweep_forever(HOLD, wake, move || {
            let at = meridian_clock::moment().duration_since(began);
            sweeps.lock().unwrap().push(at.as_secs());
            standing(at)
        });
        tokio::time::timeout(over, forever).await.unwrap_err();
        let seen = seen.lock().unwrap().clone();
        seen
    }

    /// The item is served within 5 s of its source's raise, whenever within
    /// the hold that comes: finished by the first sweep after it.
    #[tokio::test(start_paused = true)]
    async fn a_move_left_standing_is_finished_within_5_s_of_the_raise() {
        for raised in [1, 1_900, 2_100, 4_900].map(Duration::from_millis) {
            let seen = looks(Duration::from_secs(59 + 60), move |at| {
                Some(usize::from(at < raised))
            })
            .await;
            let served = (seen.iter()).find(|at| Duration::from_secs(**at) >= raised);
            let served = Duration::from_secs(*served.expect("served"));
            assert!(
                served - raised <= Duration::from_secs(5),
                "raised at {raised:?}, served at {served:?}"
            );
            // Nothing stands: a minute on.
            assert_eq!(seen.last(), Some(&(served.as_secs() + 60)), "{seen:?}");
        }
    }

    /// Past the hold with the move still standing, the next look is a
    /// minute on, and each after it.
    #[tokio::test(start_paused = true)]
    async fn past_the_hold_a_move_still_standing_is_looked_at_each_minute() {
        let seen = looks(Duration::from_secs(200), |_| Some(1)).await;
        assert_eq!(seen, [0, 2, 4, 6, 66, 126, 186]);
    }

    /// Nothing standing: one sweep a minute, as it was.
    #[tokio::test(start_paused = true)]
    async fn an_idle_deployment_is_swept_once_a_minute() {
        let seen = looks(Duration::from_secs(200), |_| Some(0)).await;
        assert_eq!(seen, [0, 60, 120, 180]);
    }

    /// A record not read says nothing of a move left standing: it is looked
    /// at again as soon, and alone it asks for no sooner look.
    #[tokio::test(start_paused = true)]
    async fn a_record_not_read_keeps_what_was_seen_to_stand() {
        let seen = looks(Duration::from_secs(59), |at| match at.as_secs() {
            0 => Some(1),
            2 => None,
            _ => Some(0),
        })
        .await;
        assert_eq!(seen, [0, 2, 4]);
        let seen = looks(Duration::from_secs(100), |_| None).await;
        assert_eq!(seen, [0, 60]);
    }

    /// Another move left standing after the first is ended has a hold of its
    /// own; and a sweep that panics ends nothing of the loop.
    #[tokio::test(start_paused = true)]
    async fn each_time_moves_stand_they_have_a_hold_of_their_own() {
        let sweeps = AtomicUsize::new(0);
        let seen = looks(Duration::from_secs(131), move |_| {
            match sweeps.fetch_add(1, Ordering::SeqCst) {
                0 | 2 => Some(1),
                3 => panic!("a sweep's"),
                _ => Some(0),
            }
        })
        .await;
        assert_eq!(seen, [0, 2, 62, 64, 66, 126]);
    }

    /// Told `wake` at 10 s, in the minute's wait: one sweep at once; and, the
    /// move it was woken for standing or not known to, one each 2 s within
    /// the hold, as after any sweep that left one standing.
    #[tokio::test(start_paused = true)]
    async fn a_wake_in_the_minutes_wait_is_a_sweep_at_once_then_soon_within_the_hold() {
        for (then, expected) in [
            (Some(1), vec![0, 10, 12, 14, 16, 76]),
            (None, vec![0, 10, 12, 14, 16, 76]),
            (Some(0), vec![0, 10, 70]),
        ] {
            let wake = Wake::default();
            let told = wake.clone();
            tokio::spawn(async move {
                meridian_clock::wait(Duration::from_secs(10)).await;
                told.wake();
            });
            let seen = looks_woken(Duration::from_secs(100), wake, move |at| {
                match at.as_secs() {
                    0 => Some(0),
                    _ => then,
                }
            })
            .await;
            assert_eq!(seen, expected, "{then:?}");
        }
    }

    /// Woken past an older move's hold, that move standing still: what it was
    /// woken for has a hold of its own, from the wake.
    #[tokio::test(start_paused = true)]
    async fn a_wake_past_an_older_moves_hold_has_a_hold_of_its_own() {
        let wake = Wake::default();
        let told = wake.clone();
        tokio::spawn(async move {
            meridian_clock::wait(Duration::from_secs(30)).await;
            told.wake();
        });
        let seen = looks_woken(Duration::from_secs(95), wake, |_| Some(1)).await;
        assert_eq!(seen, [0, 2, 4, 6, 30, 32, 34, 36]);
    }

    /// Any number of wakes while it sweeps, or before it does, make one
    /// sweep after it.
    #[tokio::test(start_paused = true)]
    async fn many_wakes_make_one_sweep() {
        let wake = Wake::default();
        let (told, sweeps) = (wake.clone(), AtomicUsize::new(0));
        let seen = looks_woken(Duration::from_secs(100), wake, move |_| {
            if sweeps.fetch_add(1, Ordering::SeqCst) == 0 {
                (0..100).for_each(|_| told.wake());
            }
            Some(0)
        })
        .await;
        assert_eq!(seen, [0, 0, 60]);
    }
}
