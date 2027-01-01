//! Whether a partition is opened here is looked at once for all who ask at
//! once, and none of them waits past its own hold (M5 5.5; the review of B2
//! part 4's book, finding 2). And an account's move closed and never opened,
//! opened by the sweep: only the databases the record places the close's two
//! partitions in are asked for its open (M2 4.2 step 5, 6.2; DL 2026-12-25,
//! "CTO batch 1225c", A4).

use super::super::moved_in;
use super::super::placing::moved_by_request;
use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_bor::store::StoreError;
use meridian_changes::moves::points;

/// How long each asker of these tests waits for its answer.
const DEADLINE: Duration = Duration::from_secs(3);

/// How many ask at once.
const ASKERS: usize = 20;

/// How many times at most the twenty and the one beside them are asked.
const ROUNDS: usize = 3;

type Answer = Result<usize, StoreError>;

/// How many of the asks made at once were answered before this one, when it
/// was, and what.
type Answered = (usize, Duration, Answer);

/// `asks` made at once, each by a caller that waits [`DEADLINE`]: what each
/// was answered, when, and after how many of the others; none where it was
/// not by then.
async fn at_once(asks: Vec<Box<dyn FnOnce() -> Answer + Send>>) -> Vec<Option<Answered>> {
    let began = Instant::now();
    let before = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let asked = asks.into_iter().map(|ask| {
        let before = Arc::clone(&before);
        tokio::task::spawn_blocking(move || {
            let answered = meridian_bus::read_after::within_deadline(Some(began + DEADLINE), ask);
            (
                before.fetch_add(1, Ordering::SeqCst),
                began.elapsed(),
                answered,
            )
        })
    });
    let asked: Vec<_> = asked.collect();
    let mut answers = Vec::new();
    for ask in asked {
        let until = tokio::time::Instant::from_std(began + DEADLINE);
        answers.push(
            tokio::time::timeout_at(until, ask)
                .await
                .ok()
                .map(Result::unwrap),
        );
    }
    answers
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap()
}

/// Group 1's next member, database 1 fallen silent: twenty reads at once of
/// an account there, its partition held `unserved` since the take or not
/// looked at yet, and then one of an account of the same group's in database
/// 0, which waits for none of them. Asked again, the twenty with it, until
/// it is answered before them all, [`ROUNDS`] times at most.
fn read_beside(tag: &str, unserved: bool) {
    let runtime = runtime();
    let rounds = runtime.block_on(async {
        let (away, home) = (partition_of(1, 0), partition_of(1, 1));
        let silence = Arc::new(Silence::before(&url()));
        let h = std::mem::ManuallyDrop::new(blocking({
            let placed = [(away.clone(), 0)];
            move || databases_reached(2, None, &placed, &|_, url| url.to_string())
        }));
        let _swept = Swept::after(&h);
        let mut accounts = Vec::new();
        for partition in [&home, &away] {
            accounts.extend(accounts_in(tag, partition, 1, &h.one.0, h.one.1.as_ref()).await);
        }
        let next = blocking(|| {
            let next = moved_in::next_member_reaching(&h, 1, &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            });
            next.takes().expect("the seat taken");
            silence.falls();
            if unserved {
                // As a take whose raise database 1 did not answer leaves it.
                let why = "database 1 did not answer its writer's raise";
                let why = meridian_changes::not_served(&home, why);
                for d in 0..2 {
                    let held = [(home.clone(), why.clone())].into();
                    next.spread.database(d).hold_unserved(held);
                }
            }
            next
        });
        let next = std::mem::ManuallyDrop::new(next);
        let read = |account: &String| {
            let (spread, account) = (Arc::clone(&next.spread), account.clone());
            Box::new(move || spread.book(&account).map(|book| book.entries.len()))
                as Box<dyn FnOnce() -> Answer + Send>
        };
        let mut rounds = Vec::new();
        for _ in 0..ROUNDS {
            let mut asks: Vec<_> = (0..ASKERS).map(|_| read(&accounts[0])).collect();
            asks.push(read(&accounts[1]));
            let mut answers = at_once(asks).await;
            let healthy = answers.pop().unwrap();
            let first = matches!(&healthy, Some((0, _, Ok(_))));
            rounds.push((answers, healthy));
            if first {
                break;
            }
        }
        rounds
    });
    runtime.shutdown_background();
    for (silent, healthy) in &rounds {
        let late = silent.iter().filter(|answer| answer.is_none()).count();
        assert_eq!(
            late, 0,
            "of {ASKERS} not answered by their deadline: {silent:?}"
        );
        for answer in silent.iter().flatten() {
            let refused =
                matches!(&answer.2, Err(refused) if refused.to_string().contains("database 1"));
            assert!(refused, "refused naming its database: {answer:?}");
        }
        assert!(
            matches!(healthy, Some((_, _, Ok(given))) if *given > 0),
            "{healthy:?}"
        );
    }
    let beside: Vec<_> = rounds.iter().map(|(_, healthy)| healthy).collect();
    // Asked after the twenty, and answered before any of them in one round
    // at least. What is compared is the read's time on this machine with
    // the bound the book itself waits for a database that does not answer
    // (750 ms), after which each of the twenty is given up on: a read that
    // waits for the silent database is answered after them in every round,
    // and one a slow machine alone held up is not held up three times over.
    assert!(
        beside
            .iter()
            .any(|healthy| matches!(healthy, Some((0, ..)))),
        "answered before any read of the silent database in none of {ROUNDS} rounds: {beside:?}"
    );
}

#[test]
fn reads_of_a_partition_held_unserved_in_a_silent_database_are_each_answered_by_their_own_deadline()
{
    read_beside("ACC-SILENT-OU", true);
}

#[test]
fn reads_of_a_database_silent_since_the_take_are_each_answered_by_their_own_deadline() {
    read_beside("ACC-SILENT-OS", false);
}

/// A partition switched to group 1 and not opened, the control database
/// silent: twenty acts at once on an account in it are each refused, to be
/// asked again, by their own deadline. Before, each read the record in turn.
#[test]
fn acts_on_a_partition_not_opened_with_the_record_silent_are_each_refused_by_their_deadline() {
    let runtime = runtime();
    let answers = runtime.block_on(async {
        let silence = Arc::new(Silence::before(&url()));
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    2 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let partition = partition_of(0, 0);
        let account = accounts_in("ACC-SILENT-OR", &partition, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        blocking(|| {
            h.one.1.book(&account).expect("where it is, known");
            let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
            assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
            let stores = [h.one.1.database(0).clone(), h.one.1.database(1).clone()];
            PostgresStore::read_owners_from(&stores).unwrap();
        });
        silence.falls();
        let act = |_| {
            let (spread, account) = (Arc::clone(&h.one.1), account.clone());
            Box::new(move || {
                super::super::seats::act_once(spread.as_ref(), &account).map(|()| 0usize)
            }) as Box<dyn FnOnce() -> Answer + Send>
        };
        at_once((0..ASKERS).map(act).collect()).await
    });
    runtime.shutdown_background();
    let late = answers.iter().filter(|answer| answer.is_none()).count();
    assert_eq!(
        late, 0,
        "of {ASKERS} not answered by their deadline: {answers:?}"
    );
    for answer in answers.iter().flatten() {
        assert!(
            matches!(&answer.2, Err(StoreError::RecordUnread(_))),
            "to be asked again: {answer:?}"
        );
    }
}

/// A move of `account` to `to` asked of group 0's member, stopped after its
/// switch and before its open.
async fn stopped_before_its_open(h: &TwoDatabases, account: &str, to: &str) {
    let point = "book.account.switched";
    points::arm(
        point,
        account,
        Arc::new(|_| Err("its member stopped".to_string())),
    );
    let stopped = moved_by_request(h, 0, account, to).await;
    points::disarm(point, account);
    assert!(stopped.is_err(), "stopped before its open: {stopped:?}");
}

/// One pass of the sweep over `h`'s databases, each open asked of `store`:
/// how many it opened.
fn one_pass(h: &TwoDatabases, store: &dyn Store) -> usize {
    let databases: Vec<Arc<PostgresStore>> = (0..h.urls.len() as u32)
        .map(|d| h.zero.1.database(d).clone())
        .collect();
    meridian_bor::moves::finish_opens(
        &h.zero.0,
        store,
        &databases,
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 1_000_000_000,
    )
}

/// The opens of `account` in `partition` in each of `h`'s databases.
fn opens_in_each(h: &TwoDatabases, account: &str, partition: &str) -> Vec<i64> {
    let count = |url: &Scratch| {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT count(*) FROM book_entry WHERE account_id = $1 AND partition = $2
                    AND idempotency_key LIKE 'account-open:%'",
                &[&account, &partition],
            )
            .unwrap()
            .get(0)
    };
    h.urls.iter().map(count).collect()
}

/// A close between two partitions of database 0, database 1 silent: one
/// sweep opens it. Its open is asked of database 0's store alone: what a
/// member's own store asks to answer an account's journal is not this
/// sweep's.
#[test]
fn a_close_is_opened_while_a_database_of_neither_its_partitions_is_silent() {
    run(async {
        let (from, to) = (partition_of(0, 0), partition_of(0, 1));
        let silence = Arc::new(Silence::before(&url()));
        // Never dropped: its pools would wait for their silent sessions.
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
        let account = accounts_in("ACC-OPEN-S", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        stopped_before_its_open(&h, &account, &to).await;
        silence.falls();
        let opened = blocking(|| one_pass(&h, h.zero.1.database(0).as_ref()));
        if opened != 1 || blocking(|| opens_in_each(&h, &account, &to)) != [1, 0] {
            return Err(format!("the sweep opened {opened} of the one close owed"));
        }
        Ok(())
    });
}

/// The partition a close goes to moved to database 1 before the close is
/// opened: its open is made there, where the record names the partition by
/// then, and by no later pass a second time, though database 0, which still
/// holds the close, holds no open of it.
#[test]
fn a_close_whose_target_moved_since_is_opened_once_where_the_record_names_it() {
    run(async {
        let (from, to) = (partition_of(0, 0), partition_of(0, 1));
        let h = blocking(two_databases);
        let account = accounts_in("ACC-OPEN-M", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        stopped_before_its_open(&h, &account, &to).await;
        let moved = blocking(|| h.mover.run(&to, 1, &Asked::default()));
        assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 0]);
        blocking(|| one_pass(&h, h.zero.1.as_ref()));
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 1]);
        assert_eq!(
            blocking(|| one_pass(&h, h.zero.1.as_ref())),
            0,
            "opened a second time"
        );
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 1]);
        blocking(move || drop(h));
        Ok(())
    });
}

/// Three closes owed their opens, the record silent as the sweep comes to
/// them: it is asked for the first alone, one ask's wait and not three.
#[test]
fn a_silent_record_is_asked_once_for_the_opens_owed() {
    use meridian_changes::as_read::ANSWERS_WITHIN;
    run(async {
        let (from, to) = (partition_of(0, 0), partition_of(0, 1));
        let silence = Arc::new(Silence::before(&url()));
        // Never dropped: its pools would wait for their silent sessions.
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    2 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let accounts = accounts_in("ACC-OPEN-3", &from, 3, &h.zero.0, h.zero.1.as_ref()).await;
        for account in &accounts {
            stopped_before_its_open(&h, account, &to).await;
        }
        silence.falls();
        let began = std::time::Instant::now();
        let opened = blocking(|| one_pass(&h, h.zero.1.as_ref()));
        let took = began.elapsed();
        silence.ends();
        assert_eq!(opened, 0);
        assert!(took >= ANSWERS_WITHIN, "the record was not asked: {took:?}");
        assert!(took < ANSWERS_WITHIN * 2, "{took:?}");
        assert_eq!(blocking(|| one_pass(&h, h.zero.1.as_ref())), 3);
        Ok(())
    });
}
