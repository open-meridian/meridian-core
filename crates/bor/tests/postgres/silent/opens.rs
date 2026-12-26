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

type Answer = Result<usize, StoreError>;

/// `asks` made at once, each by a caller that waits [`DEADLINE`]: what each
/// was answered and when, none where it was not by then.
async fn at_once(asks: Vec<Box<dyn FnOnce() -> Answer + Send>>) -> Vec<Option<(Duration, Answer)>> {
    let began = Instant::now();
    let asked = asks.into_iter().map(|ask| {
        tokio::task::spawn_blocking(move || {
            let answered = meridian_bus::read_after::within_deadline(Some(began + DEADLINE), ask);
            (began.elapsed(), answered)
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
/// looked at yet, and one of an account of the same group's in database 0.
fn read_beside(tag: &str, unserved: bool) {
    let runtime = runtime();
    let (silent, healthy) = runtime.block_on(async {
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
        let mut asks: Vec<_> = (0..ASKERS).map(|_| read(&accounts[0])).collect();
        asks.push(read(&accounts[1]));
        let mut answers = at_once(asks).await;
        let healthy = answers.pop().unwrap();
        (answers, healthy)
    });
    runtime.shutdown_background();
    let late = silent.iter().filter(|answer| answer.is_none()).count();
    assert_eq!(
        late, 0,
        "of {ASKERS} not answered by their deadline: {silent:?}"
    );
    for answer in silent.iter().flatten() {
        let refused =
            matches!(&answer.1, Err(refused) if refused.to_string().contains("database 1"));
        assert!(refused, "refused naming its database: {answer:?}");
    }
    let at_once = Duration::from_millis(500);
    assert!(
        matches!(&healthy, Some((took, Ok(given))) if *given > 0 && *took < at_once),
        "{healthy:?}"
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
            matches!(&answer.1, Err(StoreError::RecordUnread(_))),
            "to be asked again: {answer:?}"
        );
    }
}
