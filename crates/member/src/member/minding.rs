//! A read awaited within the follow loop, the member's lag said meanwhile.

use std::time::{Duration, Instant};

use super::{said, ASK_EVERY};

/// A read awaited within the follow loop, the member's readiness kept to its
/// lag meanwhile: behind since `since`, it says it is unready once that
/// passes its `bound`, and its lag each second after, not once the read ends
/// -- a read timing out held the loop, and the member said it was ready, as
/// the last tick left it, for seconds past its bound (review-c5i M2).
///
/// Where the lag is not `judged` -- a standby's, which applies nothing it
/// hears and is ready exactly when it could take its Lease (M2 2.5;
/// `asked.rs`) -- the lag is said the same and the readiness left to its
/// verdict's task, which alone says it: turned not ready here, the process
/// and its probe said one thing while its log said another (the review of
/// ebbdb1e5..c2c7e322, F1).
pub(super) async fn minding<T>(
    since: Option<Instant>,
    bound: Duration,
    judged: bool,
    read: impl std::future::Future<Output = T>,
) -> T {
    let Some(since) = since else {
        return read.await;
    };
    tokio::pin!(read);
    let mut every = tokio::time::interval_at((since + bound).into(), ASK_EVERY);
    // Once a tick from now, never every tick missed since the bound passed:
    // a gap open long is read each second, and each tick missed was said at
    // once, the readiness file written each time (review-c5m2 1).
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            done = &mut read => return done,
            _ = every.tick() => {
                #[cfg(test)]
                MINDED.with(|minded| minded.set(minded.get() + 1));
                said().set_lag_ms(since.elapsed().as_millis() as u64);
                if judged {
                    crate::mark_ready(false);
                }
            }
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How many times [`minding`] said its lag, on this thread (tests only).
    pub(super) static MINDED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
