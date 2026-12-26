//! A write recorded in part: refused naming the datasets left, saying what
//! is recorded, with no retry-after, by which its caller would send the
//! whole write again.

use std::time::Instant;

use super::routed::{addressed_until, of_three_datasets};
use super::*;
use crate::store::StoreError;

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
