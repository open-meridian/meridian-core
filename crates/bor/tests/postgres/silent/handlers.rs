//! What one silent database takes of a member that answers for others (M2
//! 6.2; DL 2026-12-25 03:44, point 1; "CTO batch 1225c", A3).

use super::super::crossed::one::reads_of_one;
use super::*;
use meridian_changes::answering::NOT_ANSWERING;
use meridian_changes::as_read::ANSWERS_WITHIN;

/// The handlers a member answers its bus with at once (`crates/budget`,
/// `HANDLERS_AT_ONCE`).
const HANDLERS: usize = 16;

/// How soon a request of a healthy database is answered beside a silent
/// one: the first asks of the silent one held a handler for their bound.
const BESIDE_WITHIN: Duration = Duration::from_millis(4 * ANSWERS_WITHIN.as_millis() as u64);

/// A member of two databases, database 1 silent, and more reads of
/// accounts there than it has handlers, each holding one until it is
/// answered. Reads of an account in database 0 behind them, with and
/// without a `read_after`, are still answered within their bound; and each
/// read of the silent database is refused by its name.
#[test]
fn reads_of_a_silent_database_hold_no_member_from_answering_for_another() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let faults = runtime.block_on(async {
        let (home0, home1) = (partition_of(0, 0), partition_of(1, 1));
        let silence = Arc::new(Silence::before(&url()));
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    1 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let mut accounts = Vec::new();
        for (tag, at, by) in [
            ("ACC-HANDLERS-0", &home0, &h.zero),
            ("ACC-HANDLERS-1", &home1, &h.one),
        ] {
            let account = accounts_in(tag, at, 1, &by.0, by.1.as_ref())
                .await
                .remove(0);
            write_within(&by.0, &account, "before", SERVED_WITHIN)
                .await
                .unwrap();
            accounts.push(account);
        }
        let head = blocking(|| h.zero.1.database(0).heads()).unwrap()[&home0];
        let after = meridian_bor::store::watermark_of(&[(home0.clone(), head)].into());
        // Read once each, so where each account is held is known.
        for account in &accounts {
            let (spread, account) = (Arc::clone(&h.zero.1), account.clone());
            blocking(move || reads_of_one()[0].1(spread.as_ref(), &account)).unwrap();
        }
        silence.falls();
        let handlers = Arc::new(tokio::sync::Semaphore::new(HANDLERS));
        let mut reads = tokio::task::JoinSet::new();
        let read = |account: &str, after: Option<meridian_domain::v1::Watermark>| {
            let (bus, spread) = (Arc::clone(&h.zero.0), Arc::clone(&h.zero.1));
            let (handlers, account) = (Arc::clone(&handlers), account.to_string());
            async move {
                let began = Instant::now();
                let handler = handlers.acquire_owned().await.unwrap();
                let answered = tokio::task::spawn_blocking(move || {
                    let _handler = handler;
                    let read = || {
                        let read = reads_of_one()[0].1(spread.as_ref(), &account);
                        read.map(|_| ()).map_err(|failed| failed.to_string())
                    };
                    match after {
                        None => read(),
                        Some(after) => {
                            meridian_bus::read_after::begin_read();
                            bus.reads_after()
                                .answer(LIST_POSITIONS, &after, read)
                                .map(|_| ())
                                .map_err(|failed| format!("{failed:?}"))
                        }
                    }
                })
                .await
                .unwrap();
                (answered, began.elapsed())
            }
        };
        for _ in 0..HANDLERS * 2 {
            let one = read(&accounts[1], None);
            reads.spawn(async move { (true, one.await) });
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        for n in 0..4 {
            let one = read(&accounts[0], (n % 2 == 1).then(|| after.clone()));
            reads.spawn(async move { (false, one.await) });
        }
        let mut faults = Vec::new();
        let all = async {
            while let Some(done) = reads.join_next().await {
                match done.unwrap() {
                    (true, (Err(why), took))
                        if why.contains("database 1")
                            && why.contains(NOT_ANSWERING)
                            && took < BESIDE_WITHIN => {}
                    (false, (Ok(()), took)) if took < BESIDE_WITHIN => {}
                    (silent, other) => faults.push(format!("silent: {silent}, {other:?}")),
                }
            }
        };
        if tokio::time::timeout(SERVED_WITHIN, all).await.is_err() {
            faults.push(format!("{} reads not answered", reads.len()));
        }
        reads.detach_all();
        faults
    });
    runtime.shutdown_background();
    assert!(faults.is_empty(), "{faults:#?}");
}
