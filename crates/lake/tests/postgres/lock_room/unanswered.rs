//! A write refused at the gate as it is tried again, after a transaction of
//! it that did commit and whose answer was lost: never told that nothing of
//! it is committed.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use super::*;

/// The way to `lake`'s database, by an address that loses the answer of the
/// first commit `lost` says yes to, with its connection. It listens until the
/// test's process ends, so `lost` holds no lake itself: held there, its
/// database would never be dropped.
fn losing(lake: &Lake, lost: impl Fn() -> bool + Send + Sync + 'static) -> String {
    let (before, rest) = lake.url.split_once('@').unwrap();
    let (server, after) = rest.split_once('/').unwrap();
    let to = match server.contains(':') {
        true => server.to_string(),
        false => format!("{server}:5432"),
    };
    let here = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = here.local_addr().unwrap().port();
    let lost = Arc::new(lost);
    std::thread::spawn(move || {
        for client in here.incoming() {
            let (client, server) = (client.unwrap(), TcpStream::connect(&to).unwrap());
            let committing = Arc::new(AtomicBool::new(false));
            let (from, on) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let asked = Arc::clone(&committing);
            passed(from, on, move |said| {
                asked.store(said.windows(7).any(|w| w == b"COMMIT\0"), SeqCst);
                true
            });
            let lost = Arc::clone(&lost);
            passed(server, client, move |_| {
                !(committing.swap(false, SeqCst) && lost())
            });
        }
    });
    format!("{before}@127.0.0.1:{port}/{after}")
}

/// What comes `from` passed `on` while it `goes`, and then neither way.
fn passed(mut from: TcpStream, mut on: TcpStream, goes: impl Fn(&[u8]) -> bool + Send + 'static) {
    std::thread::spawn(move || {
        let mut said = [0; 65_536];
        while let Ok(read @ 1..) = from.read(&mut said) {
            if !goes(&said[..read]) || on.write_all(&said[..read]).is_err() {
                break;
            }
        }
        let _ = (from.shutdown(Shutdown::Both), on.shutdown(Shutdown::Both));
    });
}

/// A read held open beside `dataset`'s writes, which its member has room
/// for until the answer to the first commit that records them is lost: the
/// dataset's months grow as it is, and a write to it finds none.
struct Beside {
    lake: Arc<Lake>,
    store: Arc<PostgresStore>,
    held: (Sender<()>, JoinHandle<()>),
}

impl Beside {
    fn new() -> Self {
        let lake = Arc::new(Lake::of(2));
        let (its, was_lost) = (Arc::downgrade(&lake), AtomicBool::new(false));
        let url = losing(&lake, move || {
            let Some(its) = its.upgrade() else {
                return false;
            };
            if its.recorded() < 2 || was_lost.swap(true, SeqCst) {
                return false;
            }
            its.made(&its.datasets[0], MONTHS..4 * MONTHS);
            true
        });
        let store = PostgresStore::connect(&url, 4).unwrap();
        let store = store.among(400).with_lock_budget(100 * (A_WRITE + A_READ));
        let store = Arc::new(store.with_waits(Duration::from_secs(2)));
        let held = held(&store, &lake.datasets[1]);
        Self { lake, store, held }
    }

    fn let_go(self) -> Arc<Lake> {
        self.held.0.send(()).unwrap();
        self.held.1.join().unwrap();
        self.lake
    }
}

impl Lake {
    /// The rows of its first dataset.
    fn recorded(&self) -> i64 {
        let count = "SELECT count(*) FROM lake_row WHERE dataset = $1";
        let count = self.raw().query_one(count, &[&self.datasets[0]]);
        count.unwrap().get(0)
    }

    /// Its first dataset's ranges put in `state`, as a move does.
    fn state(&self, state: &str) {
        let puts = "UPDATE lake_partition SET state = $2 WHERE dataset = $1";
        let put = self.raw().execute(puts, &[&self.datasets[0], &state]);
        assert_eq!(put.unwrap(), 1);
    }
}

/// On the direct path, each part of a batch of unknown outcome is tried
/// alone: one there is no room for is of unknown outcome still.
#[test]
fn a_write_that_may_have_committed_is_not_said_held_where_its_retry_finds_no_room() {
    let beside = Beside::new();
    let dataset = beside.lake.datasets[0].clone();
    let part = |key: &str, at| vec![trade(&dataset, key, "INS-1", FROM_NS + at)];
    let parts = vec![part("w1", 1), part("w2", 2)];
    let answered = beside.store.record_parts(&dataset, parts, &[], 2);
    assert_eq!(beside.let_go().recorded(), 3, "both were committed");
    assert_eq!(answered.len(), 2);
    for part in answered {
        let refused = part.expect_err("its retry found no room");
        assert!(
            matches!(refused, StoreError::MayBeRecorded { .. }),
            "{refused:?}"
        );
    }
}

/// Where its range was let go by a move as it is tried again: refused in the
/// move's words, as one that may be recorded, and unchanged once it opens.
#[test]
fn a_write_that_may_have_committed_is_said_so_in_its_refusals_own_words() {
    let lake = Arc::new(Lake::of(1));
    let (its, was_lost) = (Arc::downgrade(&lake), AtomicBool::new(false));
    let url = losing(&lake, move || {
        let Some(its) = its.upgrade() else {
            return false;
        };
        if its.recorded() < 2 || was_lost.swap(true, SeqCst) {
            return false;
        }
        its.state("let-go");
        true
    });
    let store = PostgresStore::connect(&url, 4).unwrap();
    let dataset = lake.datasets[0].clone();
    let part = |key: &str, at| vec![trade(&dataset, key, "INS-1", FROM_NS + at)];
    let parts = vec![part("w1", 1), part("w2", 2)];
    for answered in store.record_parts(&dataset, parts.clone(), &[], 2) {
        let refused = answered.expect_err("its range is moving").to_string();
        assert!(refused.contains("may be recorded"), "{refused}");
        assert!(refused.contains("is moving between databases"), "{refused}");
        assert!(!refused.contains("no room"), "{refused}");
    }
    lake.state("open");
    for answered in store.record_parts(&dataset, parts, &[], 3) {
        assert_eq!(answered.unwrap().unchanged, 1, "recorded the first time");
    }
}

/// The stream's: the first of a batch of unknown outcome, tried alone and
/// refused at the gate, is told nothing where the batch did commit, and is
/// refused as held where it did not.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_ahead_batch_that_committed_is_not_said_held_where_its_retry_finds_no_room() {
    use meridian_domain::v1::RecordTradesRequest;
    use meridian_lake::write_ahead::{taken_past_a_switch, Taken, Writer};
    use prost::Message as _;
    let beside = OffRuntime::new(tokio::task::block_in_place(Beside::new));
    let dataset = beside.lake.datasets[0].clone();
    let lake = OffRuntime::new(tokio::task::block_in_place(|| {
        ha_lake(&beside.store, "lake-1", &dataset)
    }));
    let write = |n: u64| Taken {
        sequence: n,
        at_ns: n as i64,
        topic: meridian_lake::service::RECORD_TRADES.into(),
        reply_to: Some(format!("_INBOX.room.{n}")),
        after: None,
        envelope: meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                publisher_instance_id: "coinbase-1".into(),
                account_scope_applies: true,
                published_at_ns: SystemClock.now_ns(),
                message_id: format!("room-{n}"),
                ..Default::default()
            }),
            payload_type: "meridian.v1.RecordTradesRequest".into(),
            payload: RecordTradesRequest {
                trades: match trade(&dataset, &format!("w{n}"), "INS-1", FROM_NS + n as i64) {
                    Observation::Trade(trade) => vec![*trade],
                    _ => unreachable!(),
                },
                want_id: String::new(),
            }
            .encode_to_vec(),
        },
        dataset: dataset.clone(),
        timeout_ms: None,
    };
    let mut writer = OffRuntime::new(
        tokio::task::block_in_place(|| Writer::start(lake.clone(), "LAKE_WRITE_AHEAD", 0)).unwrap(),
    );
    let failed = taken_past_a_switch(&mut writer, vec![write(1), write(2)])
        .await
        .unwrap_err();
    assert!(matches!(failed, StoreError::Unavailable(_)), "{failed:?}");
    tokio::task::block_in_place(|| {
        let alone = |writer: &mut Writer, n| {
            let (took, held) = writer.take_alone(write(n), true);
            assert!(matches!(took, Err(StoreError::Held(_))), "{took:?}");
            held.len()
        };
        let said = alone(&mut writer, 1);
        assert_eq!(beside.lake.recorded(), 3, "both were committed");
        assert_eq!(said, 0, "said held of a write that committed");
        // From the place the lake holds, what is refused is not committed.
        writer.reread().unwrap();
        assert_eq!((writer.next(), alone(&mut writer, 3)), (3, 1));
    });
}
