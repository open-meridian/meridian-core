//! M5 T27, the deadline half: the asker's deadline covers both hops of the
//! coordinators' relay, over the bus's own peers.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use meridian_bus::read_after::{deadline, within_deadline};
use meridian_bus::{Bus, MemoryBackend};
use meridian_clock::ManualClock;
use meridian_domain::v1::{ReadJobAnswerRequest, RenewJobsRequest, RunJobRequest};

use super::tests::{blocking, coordinator, live_stores, measure, refusal, scope, standing_job};
use super::*;
use crate::tests::{stores, NOW};

const TIMEOUT: Duration = Duration::from_secs(5);

/// The second hop is given the least of its own timeout and what is left of
/// the asker's, less what the answer's way back needs; with nothing left it
/// is not asked, and the caller hears that the asker's time ran out; and with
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
        assert_eq!(refusal(&refused).0, RefusalStatus::Unavailable, "{what}");
    }
}

/// v32 item 15: a member that refuses the hop as past its deadline is read
/// as one silent for the hop's timeout is. Where the asker's time cut the
/// hop short, that time ran out: the member may hold the job, and the caller
/// never takes it for gone and holds the job itself. Given the hop's own
/// timeout, the member did not answer, and the caller goes on without it.
/// This test held every such refusal to be the first, so one member whose
/// clock is ahead stopped each renewal before the member that held the job
/// was asked (the review of item 15, F3).
#[tokio::test(flavor = "multi_thread")]
async fn a_hop_refused_as_past_its_deadline_is_the_askers_time_run_out() {
    let bus = Arc::new(Bus::single(
        crate::INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(ManualClock::at(0)),
    ));
    bus.serve(&asked_of("c-b"), |_| {
        let reason = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
        Err(meridian_bus::refusal(reason, "refused at admission"))
    });
    let handle = tokio::runtime::Handle::current();
    let peers = BusPeers::start(bus, handle, "c-a".into(), TIMEOUT);
    for asked in [Asked::RunJob, Asked::RenewJobs, Asked::ReadJobAnswer] {
        let short = Some(Duration::from_secs(1));
        for (left, read) in [(short, Some(RefusalStatus::Unavailable)), (None, None)] {
            let peers = Arc::clone(&peers);
            let refused = blocking(move || {
                within_deadline(left.map(|left| Instant::now() + left), || {
                    peers.ask("c-b", asked, Vec::new(), "reporting-1", &None)
                })
            });
            let refused = refused.await.unwrap_err();
            let status = meridian_bus::read_refusal_status(&refused).map(|(status, ..)| status);
            assert_eq!(status, read, "{left:?}: {refused}");
        }
    }
}

/// Three coordinators: c-b's clock is ahead, so it refuses every hop as past
/// its deadline, and the last holds the job. A renewal asked of c-a asks c-b
/// first, and still reaches the holder.
#[tokio::test(flavor = "multi_thread")]
async fn a_coordinator_that_refuses_every_hop_stops_no_renewal_of_anothers_job() {
    let (stores, _live) = live_stores(stores());
    let clock = Arc::new(ManualClock::at(NOW));
    let job = standing_job(vec![measure("market_value", &[], Refresh::PerChange, 0, 0)]);
    let datasets = ["alpaca-1:daily", "coinbase-1:daily", "tradier-1:options"];
    let its_key = key(&job, &scope(), &datasets.map(String::from).into());
    // A last member the job's key falls to, by its name.
    let names = ('c'..='z')
        .map(|last| ["c-a".to_string(), "c-b".into(), format!("c-{last}")])
        .find(|names| owner(&its_key, names) == Some(&names[2]))
        .expect("a name the key falls to");
    let three = names.each_ref().map(|name| {
        let c = coordinator(&stores, &clock, Settings::default());
        let handle = tokio::runtime::Handle::current();
        let peers = BusPeers::start(Arc::clone(&stores.bus), handle, name.clone(), TIMEOUT);
        c.use_peers(Arc::clone(&peers) as Arc<dyn Peers>);
        let (held, ahead) = (Arc::clone(&c), name == "c-b");
        stores.bus.serve(&asked_of(name), move |envelope| {
            if ahead {
                let reason = meridian_pb::v1::RefusalReason::DeadlinePassed as i32;
                return Err(meridian_bus::refusal(reason, "refused at admission"));
            }
            let answer = held.handed(&envelope);
            Ok(answer.unwrap_or_else(|refused| (REFUSED_TYPE.into(), refused.into_bytes())))
        });
        (c, peers)
    });
    let heard = Instant::now() + SAID_EVERY * 5;
    while !three.iter().all(|(_, peers)| peers.live().len() == 3) {
        assert!(Instant::now() < heard, "each coordinator hears the others");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let [(asked, _), _, (holding, _)] = &three;
    let (c, job) = (Arc::clone(asked), Some(job));
    let registered = blocking(move || {
        c.run_job_for(RunJobRequest { job }, "reporting-1".into(), scope(), false)
    });
    let job_id = registered.await.unwrap().job_id;
    assert_eq!(holding.standing_held().len(), 1);
    let (c, job_ids) = (Arc::clone(asked), vec![job_id]);
    let renewed =
        blocking(move || c.renew_jobs(RenewJobsRequest { job_ids }, "reporting-1", false));
    let renewed = renewed.await.expect("c-b's refusal ends no renewal");
    assert!(renewed.unknown_job_ids.is_empty(), "{renewed:?}");
}

/// A member silent for the hop's own timeout did not answer, however much
/// time its asker has left: the caller goes on without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_hop_silent_for_its_own_timeout_is_no_refusal() {
    let bus = Arc::new(Bus::single(
        crate::INSTANCE,
        Arc::new(MemoryBackend::new()),
        Arc::new(ManualClock::at(0)),
    ));
    let own = Duration::from_millis(100);
    bus.serve(&asked_of("c-b"), move |envelope| {
        std::thread::sleep(own * 5);
        Ok((envelope.payload_type, Vec::new()))
    });
    let handle = tokio::runtime::Handle::current();
    let peers = BusPeers::start(bus, handle, "c-a".into(), own);
    for left in [Some(TIMEOUT), None] {
        let peers = Arc::clone(&peers);
        let silent = blocking(move || {
            within_deadline(left.map(|left| Instant::now() + left), || {
                peers.ask("c-b", Asked::RunJob, Vec::new(), "reporting-1", &None)
            })
        });
        let silent = silent.await.unwrap_err();
        assert_eq!(meridian_bus::read_refusal_status(&silent), None, "{silent}");
    }
}

/// Two coordinators over the bus, a standing job asked of the one its key
/// doesn't fall to. Where the asker's time runs out before the owner's
/// answer, the owner alone holds the job; a renewal or a read with no time
/// left is told so, never that the job is unknown or not held.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_owner_answers_past_the_askers_deadline_has_one_holder() {
    let (stores, _live) = live_stores(stores());
    let clock = Arc::new(ManualClock::at(NOW));
    let late = Duration::from_secs(2);
    let first = Arc::new(AtomicBool::new(true));
    let two = ["c-a", "c-b"].map(|name| {
        let c = coordinator(&stores, &clock, Settings::default());
        let handle = tokio::runtime::Handle::current();
        let peers = BusPeers::start(Arc::clone(&stores.bus), handle, name.into(), TIMEOUT);
        c.use_peers(Arc::clone(&peers) as Arc<dyn Peers>);
        let (held, first) = (Arc::clone(&c), Arc::clone(&first));
        stores.bus.serve(&asked_of(name), move |envelope| {
            let answer = held.handed(&envelope);
            if first.swap(false, Ordering::SeqCst) {
                std::thread::sleep(late);
            }
            Ok(answer.unwrap_or_else(|refused| (REFUSED_TYPE.into(), refused.into_bytes())))
        });
        (c, peers)
    });
    let heard = Instant::now() + SAID_EVERY * 5;
    while !two.iter().all(|(_, peers)| peers.live().len() == 2) {
        assert!(Instant::now() < heard, "each coordinator hears the other");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let job = standing_job(vec![measure("market_value", &[], Refresh::PerChange, 0, 0)]);
    let datasets = ["alpaca-1:daily", "coinbase-1:daily", "tradier-1:options"];
    let its_key = key(&job, &scope(), &datasets.map(String::from).into());
    let names = ["c-a", "c-b"].map(String::from);
    let [(a, _), (b, _)] = &two;
    let (holding, other) = match owner(&its_key, &names).unwrap().as_str() {
        "c-a" => (a, b),
        _ => (b, a),
    };
    let register = |left: Duration| {
        let (c, job) = (Arc::clone(other), Some(job.clone()));
        blocking(move || {
            within_deadline(Some(Instant::now() + left), || {
                c.run_job_for(RunJobRequest { job }, "reporting-1".into(), scope(), false)
            })
        })
    };
    let refused = register(late - ANSWERED_BACK).await.unwrap_err();
    assert_eq!(refusal(&refused).0, RefusalStatus::Unavailable);
    assert!(other.standing_held().is_empty(), "one holder, its owner");
    let held = holding.standing_held();
    assert_eq!(held.len(), 1);
    let job_id = held[0].0.clone();

    let renew = |left: Duration| {
        let (c, job_ids) = (Arc::clone(other), vec![job_id.clone()]);
        blocking(move || {
            within_deadline(Some(Instant::now() + left), || {
                c.renew_jobs(RenewJobsRequest { job_ids }, "reporting-1", false)
            })
        })
    };
    let refused = renew(ANSWERED_BACK).await.unwrap_err();
    assert_eq!(refusal(&refused).0, RefusalStatus::Unavailable);
    let (c, asked) = (Arc::clone(other), job_id.clone());
    let refused = blocking(move || {
        within_deadline(Some(Instant::now() + ANSWERED_BACK), || {
            let request = ReadJobAnswerRequest {
                job_id: asked,
                ..Default::default()
            };
            c.read_job_answer_for(request, "reporting-1", &scope(), false)
        })
    });
    let refused = refused.await.unwrap_err();
    assert_eq!(refusal(&refused).0, RefusalStatus::Unavailable);

    // Asked again with time enough: the same job, renewed where it is held.
    assert_eq!(register(TIMEOUT).await.unwrap().job_id, job_id);
    assert!(other.standing_held().is_empty());
    let renewed = renew(TIMEOUT).await.unwrap();
    assert!(renewed.unknown_job_ids.is_empty(), "{renewed:?}");
}
