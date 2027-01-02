//! A read of changes its database did not answer, or cancelled, as its asker
//! hears it: with a retry-after, so a follower's read-back takes it for "not
//! now" and never for a word on what it holds (CTO 1228f, F5). Run by every
//! store's tests, through the handler the store serves.

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::{Bus, BusError, MemoryBackend, RefusalStatus};
use postgres::{Client, NoTls};
use prost::Message as _;

use crate::{transaction, ChangeLog, ReadChangesReply, ReadChangesRequest, ReadError};

/// A store's own read of its changes, served as its log.
struct Log<R>(R);

impl<R> ChangeLog for Log<R>
where
    R: Fn(&str, u64, usize) -> Result<ReadChangesReply, ReadError> + Send + Sync,
{
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> Result<ReadChangesReply, ReadError> {
        (self.0)(partition, after, most_bytes)
    }
}

/// `read`, the changes of a store on the database at `url`, served and asked
/// for `partition`'s while another session holds `table`, its log: cancelled
/// by the server, it is refused OVERLOADED, and its session ended by the
/// server, UNAVAILABLE, each with a retry-after. Asked for the head alone
/// meanwhile, and for the changes once the table is let go, it answers.
pub fn a_read_not_answered_says_when_to_ask_again(
    clock: impl meridian_clock::Clock + 'static,
    url: &str,
    (table, partition): (&str, &str),
    read: impl Fn(&str, u64, usize) -> Result<ReadChangesReply, ReadError> + Send + Sync + 'static,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let bus = {
        let _within = runtime.enter();
        let bus = Bus::single(
            "conformance",
            Arc::new(MemoryBackend::new()),
            Arc::new(clock),
        );
        let bus = Arc::new(bus);
        crate::serve(&bus, "conformance", Arc::new(Log(read)));
        bus
    };
    #[expect(
        clippy::disallowed_methods,
        reason = "the suite's own ask, on a runtime that holds no connection"
    )]
    let asked = |after: u64| {
        let (bus, partition) = (Arc::clone(&bus), partition.to_string());
        runtime.spawn(async move {
            let asked = ReadChangesRequest {
                partition,
                after_sequence: after,
                page_size: 1,
            };
            let topic = crate::read_changes_topic("conformance");
            let of = "meridian.v1.ReadChangesRequest";
            let wait = Some(Duration::from_secs(20));
            bus.call(&topic, of, asked.encode_to_vec(), None, wait)
                .await
                .map(|(_, reply)| ReadChangesReply::decode(reply.as_slice()).expect("a reply"))
        })
    };
    let answer = |after| runtime.block_on(asked(after)).expect("the ask");
    let head = answer(i64::MAX as u64).expect("the head is read").head;
    let last = head.checked_sub(1).expect("the log holds a change");
    let whole = answer(last).expect("the log is read");
    assert!(!whole.changes.is_empty(), "nothing of the log is read");

    let mut holds = Client::connect(url, NoTls).expect("a session");
    let mut server = Client::connect(url, NoTls).expect("a session");
    let mut refused = |ends: &str| {
        let lock = format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE");
        let waiters = "SELECT pid FROM pg_locks
                        WHERE relation = $1::text::regclass AND NOT granted";
        let refused = transaction::write(&mut holds, std::convert::identity, |held| {
            held.batch_execute(&lock)?;
            let waits = asked(last);
            let waiter: i32 = (0..1_000)
                .find_map(|_| {
                    server.query("SELECT pg_sleep(0.01)", &[]).expect("a wait");
                    let waiter = server.query_opt(waiters, &[&table]).expect("the locks");
                    waiter.map(|row| row.get(0))
                })
                .expect("the read waits for its log");
            let alone = answer(i64::MAX as u64).expect("the head alone is read");
            assert_eq!(alone.head, head);
            let ended = format!("SELECT {ends}($1)");
            server.execute(&ended, &[&waiter]).expect("ended");
            Ok(runtime.block_on(waits).expect("the ask"))
        });
        match refused.expect("the log is held, then let go") {
            Err(BusError::HandlerFailed { detail, .. }) => detail,
            other => panic!("{ends}: refused by its handler: {other:?}"),
        }
    };
    let load = refused("pg_cancel_backend");
    // The bus's refusal for load, by its reason.
    let words = meridian_bus::read_refusal(&load).map(|(_, words)| words);
    assert!(
        words.is_some_and(|words| words.starts_with("overloaded:")),
        "cancelled: {load}"
    );
    assert!(meridian_bus::refusal_retry_after(&load).is_some(), "{load}");

    let gone = refused("pg_terminate_backend");
    let status = meridian_bus::read_refusal_status(&gone).map(|(status, _, _)| status);
    assert_eq!(
        status,
        Some(RefusalStatus::Unavailable),
        "not answered: {gone}"
    );
    assert_eq!(meridian_bus::refusal_retry_after(&gone), Some(1), "{gone}");
    assert_eq!(answer(last).expect("asked again").head, head);
}
