//! Whether a partition is opened here is looked at once for all who ask at
//! once, and none of them waits past its own hold (M5 5.5; the review of B2
//! part 4's book, finding 2).

use super::super::moved_in;
use super::*;
use meridian_bor::partition_moves::Ended;
use meridian_bor::store::StoreError;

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
