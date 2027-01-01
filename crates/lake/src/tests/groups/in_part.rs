//! A write recorded in part: refused naming the datasets left, saying what
//! is recorded, with no retry-after, by which its caller would send the
//! whole write again.

use std::time::Instant;

use super::routed::{addressed_until, of_three_datasets};
use super::*;
use crate::store::{StoreError, WantChangeKind};

const DAILY: &str = "coinbase-1:daily";
const HOURLY: &str = "coinbase-1:hourly";
const WEEKLY: &str = "coinbase-1:weekly";

fn recorded(g: &Groups2, dataset: &str) -> bool {
    g.store.heads().unwrap().contains_key(dataset)
}

/// Daily, hourly and weekly written in one write addressed to group 0's
/// owner value, `write` run first by each: what it is refused with.
async fn refused_of_three(
    g: &Groups2,
    write: impl Fn(&str) -> crate::store::Result<()> + Send + Sync + 'static,
    deadline: Option<Instant>,
) -> String {
    g.store.answer_as_routed(|_, _| Ok(()));
    g.store.on_write(write);
    addressed_until(g, 0, of_three_datasets(), "", deadline)
        .await
        .unwrap_err()
}

/// Review b2-part3c F1: a dataset refused by a kind that is not asked again
/// as it is, after another was held out: both are named, one is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn every_dataset_a_routed_write_left_is_named_whatever_refused_it() {
    let g = two_groups();
    let silent = |dataset: &str| match dataset {
        HOURLY => Err(StoreError::Unavailable("its database is silent".into())),
        _ => Ok(()),
    };
    g.store.hold_for(WEEKLY, Duration::from_secs(60));
    let refused = refused_of_three(&g, silent, None).await;
    let (status, fields, words) = meridian_bus::read_refusal_status(&refused).expect("a status");
    assert_eq!(status, meridian_bus::RefusalStatus::Unavailable);
    assert_eq!(
        fields,
        [
            "prices[1].meta.source.dataset",
            "prices[2].meta.source.dataset"
        ],
        "{refused}"
    );
    assert!(words.contains("its database is silent"), "{words}");
    // F6: a dataset served and kept nowhere is counted too.
    assert!(
        words.contains("1 other rows are recorded, or served where nothing is kept"),
        "{words}"
    );
    assert_eq!(meridian_bus::refusal_retry_after(&refused), None);
    assert!(recorded(&g, DAILY));
}

/// F1: the sidecar stands down by a shard's fence, so its reason is kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_recorded_in_part_keeps_a_shards_fence() {
    let g = two_groups();
    let fenced = |dataset: &str| match dataset {
        DAILY => Ok(()),
        _ => Err(StoreError::ShardFenced(
            meridian_changes::shard_fence::ShardFenced {
                stamp: meridian_changes::shard_fence::ShardStamp {
                    instance: "coinbase-1".into(),
                    shard: 0,
                    epoch: 1,
                    in_stream: 0,
                    stream: 0,
                },
                held: 2,
            },
        )),
    };
    let refused = refused_of_three(&g, fenced, None).await;
    let (reason, words) = meridian_bus::read_refusal(&refused).expect("a reason");
    assert_eq!(reason, meridian_pb::v1::RefusalReason::ShardFenced as i32);
    assert!(words.contains("1 other rows are recorded"), "{words}");
    assert_eq!(meridian_bus::refusal_fields(&refused).len(), 2, "{refused}");
}

/// F1: a restatement the store refuses names its own field, and the
/// datasets after it are written.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_recorded_in_part_keeps_a_fixed_keys_field() {
    let g = two_groups();
    let fixed = |dataset: &str| match dataset {
        HOURLY => Err(StoreError::KeyFixed {
            data_type: DataType::Price,
            row_key: "k".into(),
            field: "meta.valid_from_ns",
            words: "a key's day is fixed".into(),
        }),
        _ => Ok(()),
    };
    let refused = refused_of_three(&g, fixed, None).await;
    let (status, fields, words) = meridian_bus::read_refusal_status(&refused).expect("a status");
    assert_eq!(status, meridian_bus::RefusalStatus::InvalidArgument);
    assert!(
        fields
            .iter()
            .any(|field| field.ends_with("].meta.valid_from_ns")),
        "{refused}"
    );
    assert!(fields.contains(&"prices[1].meta.source.dataset".to_string()));
    assert!(words.contains("2 other rows are recorded"), "{words}");
    assert!(recorded(&g, WEEKLY));
}

/// `refused`, a handler's answer, as the bus passes it on to its caller.
async fn passed_on(refused: String) -> String {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Bus::single("lake-1", Arc::new(MemoryBackend::new()), clock);
    bus.serve(service::RECORD_PRICES, move |_| Err(refused.clone()));
    let kind = "meridian.v1.RecordPricesRequest";
    let answer = bus.call(service::RECORD_PRICES, kind, vec![], None, None);
    match answer.await {
        Err(BusError::HandlerFailed { detail, .. }) => detail,
        other => panic!("{other:?}"),
    }
}

/// Review landing-6 F1: a dataset left since its database cancelled the
/// query, or had no room for its locks, is never read by the bus as a whole
/// write refused for load, which its caller would send again whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_recorded_in_part_is_not_passed_on_as_refused_for_load() {
    let cancelled = || format!("db error: canceling {}", meridian_bus::CANCELLED_QUERY);
    let full = || format!("db error: out of memory {}", meridian_bus::OUT_OF_LOCKS);
    let whys: [fn(String) -> StoreError; 2] = [StoreError::Unavailable, |failed| {
        StoreError::MayBeRecorded {
            failed,
            refused: Box::new(StoreError::RecordUnread("its seat".into())),
        }
    }];
    let mut said = Vec::new();
    for (why, words) in [
        (whys[0], cancelled()),
        (whys[0], full()),
        (whys[1], cancelled()),
        (whys[1], full()),
    ] {
        let g = two_groups();
        let left = move |dataset: &str| match dataset {
            HOURLY => Err(why(words.clone())),
            _ => Ok(()),
        };
        let refused = passed_on(refused_of_three(&g, left, None).await).await;
        assert!(recorded(&g, DAILY) && recorded(&g, WEEKLY));
        let status = meridian_bus::read_refusal_status(&refused);
        let (status, fields) = status.map(|(of, fields, _)| (of, fields)).unzip();
        let again = meridian_bus::refusal_retry_after(&refused);
        let named = refused.contains("db error: ");
        said.push((status, fields.unwrap_or_default(), again, named));
    }
    let unavailable = Some(meridian_bus::RefusalStatus::Unavailable);
    let its = vec!["prices[1].meta.source.dataset".to_string()];
    assert_eq!(said, vec![(unavailable, its, None, true); 4]);
}

/// F8: a write's answer still reaches its caller: past the caller's
/// deadline less the bus's `ANSWER_BACK`, a dataset is left untried.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_past_its_callers_time_leaves_the_rest_untried() {
    let g = two_groups();
    let slow = |dataset: &str| {
        if dataset == HOURLY {
            std::thread::sleep(Duration::from_millis(900));
        }
        Ok(())
    };
    let deadline = Instant::now() + Duration::from_secs(1);
    let refused = refused_of_three(&g, slow, Some(deadline)).await;
    let (_, fields, words) = meridian_bus::read_refusal_status(&refused).expect("a status");
    assert_eq!(fields, ["prices[2].meta.source.dataset"], "{refused}");
    assert!(words.contains("not tried"), "{words}");
    assert!(recorded(&g, HOURLY) && !recorded(&g, WEEKLY));
}

/// A write not addressed to an owner value, of daily and hourly, asked of
/// group 0's member: what it is refused with.
async fn refused_of_two(g: &Groups2) -> String {
    let prices = vec![price(DAILY, "k", "7"), price(HOURLY, "k", "8")];
    write(g, 0, prices, "").await.unwrap_err()
}

/// UNAVAILABLE, saying some rows are recorded and why the others are not,
/// with no retry-after.
fn says_some_are_recorded(refused: &str, why: &str) {
    let (status, _, words) = meridian_bus::read_refusal_status(refused).expect("a status");
    assert_eq!(status, meridian_bus::RefusalStatus::Unavailable);
    assert!(
        words.starts_with("some of this write's rows are recorded"),
        "{refused}"
    );
    assert!(words.contains(why), "{refused}");
    assert_eq!(meridian_bus::refusal_retry_after(refused), None);
}

/// What a writer replaced by another refuses a commit with.
fn fenced() -> StoreError {
    StoreError::Fenced(meridian_changes::Fenced::stopped(Default::default()))
}

/// Review b2-part3c F3: a member's own dataset recorded, and the other's
/// range moved to a group it hands nothing on to, no longer writing.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_recorded_in_part_by_a_member_that_no_longer_writes_says_so() {
    let g = two_groups();
    let (view, member) = (g.views[0], g.members[0].clone());
    view.assign(HOURLY, Some(0));
    g.store.on_write(move |dataset| {
        if dataset != HOURLY {
            return Ok(());
        }
        view.assign(HOURLY, Some(1));
        member.refuse_from_here();
        Err(StoreError::NotOwned {
            partition: HOURLY.into(),
            group: 1,
        })
    });
    let refused = refused_of_two(&g).await;
    assert!(recorded(&g, DAILY) && !recorded(&g, HOURLY));
    says_some_are_recorded(&refused, "a writer that no longer writes");
}

/// F3: a dataset recorded, here or by the group it was handed to, and a
/// later one fenced. With nothing recorded, the retry-after stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_fenced_after_a_dataset_is_recorded_says_so() {
    for (hourly, fences, kept) in [(0, HOURLY, DAILY), (1, DAILY, HOURLY)] {
        let g = two_groups();
        g.views[0].assign(HOURLY, Some(hourly));
        g.store.on_write(move |dataset| match dataset {
            dataset if dataset == fences => Err(fenced()),
            _ => Ok(()),
        });
        let refused = refused_of_two(&g).await;
        assert!(recorded(&g, kept) && !recorded(&g, fences));
        says_some_are_recorded(&refused, meridian_changes::STOPPED);
    }
    let g = two_groups();
    g.store.on_write(|_| Err(fenced()));
    let refused = refused_of_two(&g).await;
    assert!(!recorded(&g, DAILY) && !recorded(&g, HOURLY));
    assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));
}

/// F3: a group that took a part of what it was handed, then refused the
/// rest as a writer that recorded nothing of it: relayed, not word for word.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_taken_short_and_then_refused_says_some_are_recorded() {
    let refused = refused_after_a_part(|| fenced().on_the_bus()).await;
    says_some_are_recorded(&refused, meridian_changes::STOPPED);
}

/// Refused as past its deadline, which says that its attempt recorded
/// nothing: true of the hand-on refused, not of the write.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_taken_short_and_then_past_its_deadline_says_some_are_recorded() {
    let refused = refused_after_a_part(past_its_deadline).await;
    says_some_are_recorded(&refused, "past their caller's deadline");
    assert!(!refused.contains("recorded nothing"), "{refused}");
}

/// Two rows handed to a group that takes one, and refuses the other with
/// `then` when it is handed again: what the write is refused with.
async fn refused_after_a_part(then: fn() -> String) -> String {
    let g = two_groups();
    let asked = AtomicUsize::new(0);
    g.broker.groups.lock().unwrap().insert(
        (service::INTERNAL_RECORD.to_string(), 1),
        Arc::new(move |_| match asked.fetch_add(1, Ordering::SeqCst) {
            0 => Ok((
                "meridian.v1.RecordObservationsReply".to_string(),
                RecordObservationsReply {
                    recorded: 1,
                    ..Default::default()
                }
                .encode_to_vec(),
            )),
            _ => Err(then()),
        }),
    );
    let prices = vec![price(HOURLY, "k", "7"), price(HOURLY, "l", "8")];
    write(&g, 0, prices, "").await.unwrap_err()
}

/// The kinds of a want's changes, one of daily's prices, after a write
/// naming it, of two datasets' rows in the order they are written, was
/// recorded without the second's.
async fn want_after_a_write_of(first: &str, left: &str) -> Vec<WantChangeKind> {
    use meridian_bus::routing::asked::{within, Asked};
    let h = harness();
    let mut configured = configuration(true, &[]);
    let mut other = configured.datasets[0].clone();
    other.dataset = [first, left]
        .into_iter()
        .find(|d| *d != DAILY)
        .unwrap()
        .into();
    let series = other.dataset.rsplit(':').next().unwrap().to_string();
    other.declaration.as_mut().unwrap().key = series;
    configured.datasets.push(other);
    h.lake.configured(&configured);
    read(
        &h,
        "reporting-1",
        &[BTC],
        "2026-10-07",
        SourceChoice::default(),
        0,
    );
    let want_id = h.store.want_changes().unwrap()[0].want_id.clone();
    h.store.answer_as_routed(|_, _| Ok(()));
    let silent = left.to_string();
    h.store.on_write(move |dataset| match dataset == silent {
        true => Err(StoreError::Unavailable("its database is silent".into())),
        false => Ok(()),
    });
    let rows = [first, left].map(|dataset| price(dataset, "k", "7"));
    let refused = within(Asked::new("g0", &[]), || {
        record(&h, "coinbase-1", rows.to_vec(), &want_id)
    })
    .unwrap_err();
    assert!(refused.contains("1 other rows are recorded"), "{refused}");
    let changes = h.store.want_changes().unwrap();
    assert!(changes.iter().all(|change| change.want_id == want_id));
    changes.into_iter().map(|change| change.kind).collect()
}

/// Review b2-part3c F7: a want's own dataset recorded whole by a write that
/// left another is answered then, since the rows left are asked for alone.
/// Before, it stayed open with its rows recorded, and was asked again.
#[tokio::test(flavor = "multi_thread")]
async fn a_want_is_answered_by_a_write_that_recorded_its_dataset_and_left_another() {
    let kinds = want_after_a_write_of(DAILY, HOURLY).await;
    assert!(
        matches!(kinds[..], [WantChangeKind::Asked, WantChangeKind::Answered]),
        "{kinds:?}"
    );
}

/// One whose own dataset was left stays open, whatever else was recorded of
/// its subjects.
#[tokio::test(flavor = "multi_thread")]
async fn a_want_whose_own_dataset_a_write_left_stays_open() {
    let kinds = want_after_a_write_of("coinbase-1:close", DAILY).await;
    assert!(matches!(kinds[..], [WantChangeKind::Asked]), "{kinds:?}");
}

/// A routed write whose first try's outcome is not known, refused after it in
/// words of its own: by its range's look, and by a try that is refused for
/// load. Never by a retry-after, which says that nothing was recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_routed_write_of_unknown_outcome_is_said_so_whatever_refuses_it_after() {
    let load = || StoreError::Overloaded("overloaded: its sessions".into());
    let unread = || StoreError::RecordUnread("its owner".into());
    for by_its_look in [true, false] {
        let g = two_groups();
        let looks = AtomicUsize::new(0);
        g.store.answer_as_routed(move |_, _| {
            match by_its_look && looks.fetch_add(1, Ordering::SeqCst) > 0 {
                true => Err(unread()),
                false => Ok(()),
            }
        });
        let writes = AtomicUsize::new(0);
        g.store
            .on_write(move |_| match writes.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(()),
                _ => Err(load()),
            });
        g.store.lose_answer_then_hold(DAILY, Duration::ZERO);
        let until = Some(Instant::now() + Duration::from_millis(1_500));
        let rows = vec![price(DAILY, "k", "7")];
        let refused = addressed_until(&g, 0, rows, "", until).await.unwrap_err();
        assert!(refused.contains("the write may be recorded"), "{refused}");
        assert_eq!(meridian_bus::refusal_retry_after(&refused), None);
        assert!(recorded(&g, DAILY));
    }
}
