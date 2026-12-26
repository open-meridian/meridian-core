//! M5 T27, the deadline half: the asker's deadline covers both hops of the
//! coordinators' relay, over the bus's own peers.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meridian_bus::read_after::{deadline, within_deadline};
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::ManualClock;

use super::*;

const TIMEOUT: Duration = Duration::from_secs(5);

/// The second hop is given the least of its own timeout and what is left of
/// the asker's, less what the answer's way back needs; with nothing left it
/// is not asked, and the caller hears an owner that did not answer; and with
/// no deadline known it has its own timeout, as ever.
#[tokio::test(flavor = "multi_thread")]
async fn the_askers_deadline_covers_both_hops() {
    let bus = Arc::new(Bus::single(
        crate::INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(ManualClock::at(0)),
    ));
    // What the member asked was given, each time it was asked.
    let given: Arc<Mutex<Vec<Duration>>> = Arc::default();
    let noted = Arc::clone(&given);
    bus.serve(&asked_of("c-b"), move |envelope| {
        let until = deadline().expect("a call carries its timeout");
        noted
            .lock()
            .unwrap()
            .push(until.saturating_duration_since(Instant::now()));
        Ok((envelope.payload_type, Vec::new()))
    });
    let peers = BusPeers::start(
        Arc::clone(&bus),
        tokio::runtime::Handle::current(),
        "c-a".into(),
        TIMEOUT,
    );
    let ask = |asked: Asked, left: Option<Duration>| {
        let (peers, given) = (Arc::clone(&peers), Arc::clone(&given));
        async move {
            let answered = tokio::task::spawn_blocking(move || {
                within_deadline(left.map(|left| Instant::now() + left), || {
                    peers.ask("c-b", asked, Vec::new(), "reporting-1", &None)
                })
            })
            .await
            .unwrap();
            let given = std::mem::take(&mut *given.lock().unwrap());
            (answered, given)
        }
    };
    let second = Duration::from_secs(1);
    for asked in [Asked::RunJob, Asked::RenewJobs, Asked::ReadJobAnswer] {
        let what = asked.payload_type();
        let own = if asked == Asked::RunJob {
            TIMEOUT
        } else {
            ASKED_WITHIN
        };
        // Less time left than its own: what is left, less the way back.
        let (answered, given) = ask(asked, Some(second)).await;
        answered.unwrap();
        assert_eq!(given.len(), 1, "{what}");
        assert!(given[0] <= second - ANSWERED_BACK, "{what}: {given:?}");
        assert!(given[0] > Duration::ZERO, "{what}: {given:?}");
        // More left than its own, and none known: its own.
        for left in [Some(TIMEOUT * 4), None] {
            let (answered, given) = ask(asked, left).await;
            answered.unwrap();
            assert_eq!(given.len(), 1, "{what}");
            assert!(given[0] <= own, "{what}: {given:?}");
            assert!(given[0] > own - second, "{what}: {given:?}");
        }
        // Nothing left once the way back is kept: not asked.
        let (answered, given) = ask(asked, Some(ANSWERED_BACK)).await;
        let refused = answered.unwrap_err();
        assert!(given.is_empty(), "{what}: {given:?}");
        assert_eq!(meridian_bus::read_refusal_status(&refused), None);
    }
}
