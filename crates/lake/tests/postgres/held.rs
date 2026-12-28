//! M2 section 5 rule 5's bound over several store databases: each held
//! latest row gated on the bound of the database it came from, whatever
//! order a takeover raises them in (verify-b2-part1-fixes V1).

mod failed_over;

use super::*;
use meridian_changes::groups::Groups;
use meridian_changes::held::{Bound, Seat, Shown};
use meridian_lake::hot::{Bounds, HotStore};
use std::sync::atomic::{AtomicU64, Ordering};

/// Writer group 1 of two over two databases, its dataset `dataset` held in
/// the first (the count raised, not yet moved home), a row of `subject`
/// recorded there while the lake had one database.
struct Away {
    one: Arc<meridian_lake::spread::Spread>,
    dataset: String,
    subject: String,
    urls: Vec<Scratch>,
}

fn away() -> Away {
    let urls = two_databases();
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:hb{n}")))
        .find(|d| meridian_changes::groups::owner(d, 2) == 1)
        .unwrap();
    let subject = unique("LCL-HB");
    {
        let member = |group: u32| {
            let store = PostgresStore::connect(&urls[0], 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap());
            store.adopt().unwrap();
            store
        };
        let (zero, one) = (member(0), member(1));
        zero.pin_owners().unwrap();
        one.record(
            &dataset,
            vec![trade(&dataset, "before", &subject, 10)],
            1_000,
        )
        .unwrap();
    }
    let one = Arc::new(spread(&urls, 1));
    one.adopt().unwrap();
    Away {
        one,
        dataset,
        subject,
        urls,
    }
}

impl Away {
    /// The token it holds in database `d`.
    fn token_in(&self, d: usize) -> meridian_changes::token::Token {
        Store::token(self.one.database(d as u32).as_ref())
    }

    /// Another member of group 1 over database `d` alone takes the seat
    /// there at `epoch`, under the generation held.
    fn raise_alone(&self, d: usize, epoch: u64) -> meridian_lake::store::Result<u64> {
        let generation = self.token_in(d).generation;
        PostgresStore::connect(&self.urls[d], 1)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_databases(2)
            .in_database(d as u32)
            .take_over(&took(generation, epoch))
    }

    /// The epoch of its group's head in database `d`.
    fn epoch_in(&self, d: usize) -> i64 {
        let mut admin = postgres::Client::connect(&self.urls[d], postgres::NoTls).unwrap();
        admin
            .query_one(
                "SELECT epoch FROM lake_writer_group WHERE writer_group = 1",
                &[],
            )
            .unwrap()
            .get(0)
    }
}

fn took(generation: u32, epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(meridian_changes::token::Token { generation, epoch }),
        ..meridian_changes::TookOver::unnamed("another holder of the seat")
    }
}

/// verify-b2-part1-fixes V1 (M2 section 5 rule 5, "The grain"): a latest
/// row read in from another database, nothing committed there, is held to
/// that database's bound, not to its own database's alone. Its own database
/// answers its head read; another raises the seat in the other database
/// alone. The next read is the record's at once, that database's head read
/// showing the raise. Before, it answered from memory with no end while its
/// own database went unraised.
#[test]
fn a_latest_row_read_from_another_database_is_held_to_that_databases_bound() {
    let away = away();
    let reads: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    let bound = |d: usize, head: Box<dyn Fn(_) -> Result<Shown, String> + Send + Sync>| {
        let store = away.one.database(d as u32).clone();
        Bound::new(
            clock.clone() as Arc<dyn meridian_clock::Clock>,
            std::time::Duration::from_secs(6),
            move || Store::token(store.as_ref()),
            head,
        )
    };
    let there = {
        let (store, reads) = (away.one.database(0).clone(), reads[0].clone());
        bound(
            0,
            Box::new(move |token| {
                reads.fetch_add(1, Ordering::SeqCst);
                Store::head_shows(store.as_ref(), token).map_err(|failed| failed.to_string())
            }),
        )
    };
    let own = {
        let reads = reads[1].clone();
        bound(
            1,
            Box::new(move |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok(Shown::Held)
            }),
        )
    };
    let seat = Arc::new(Seat::new(1, vec![there, own]));
    let hot = HotStore::new(away.one.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.for_group(Groups::new(1, 2).unwrap());
    away.one.held_to(seat.clone());
    hot.held_to(seat);
    let query = latest_query(&away.dataset, &away.subject, true);
    assert_eq!(keys_of(&hot.read(&query).unwrap()), vec!["before"]);
    hot.load_wanted();
    assert_eq!(
        hot.held().0 .0,
        1,
        "its latest row held, read from the first database"
    );
    let raised = away.token_in(0).epoch + 10;
    away.raise_alone(0, raised).unwrap();
    assert_eq!(keys_of(&hot.read(&query).unwrap()), vec!["before"]);
    assert_eq!(
        reads[0].load(Ordering::SeqCst),
        1,
        "the database it was read from was asked: its head showed the raise, and the record answered"
    );
}

/// M2 4.1 step 2: a takeover raises its databases in parallel, so one
/// refused at its own database may have raised another. It is refused all
/// the same, its own database's head as it was, and the attempt given up, its
/// stores told to forget as `seated_and_raised` tells them, none is left
/// holding a token, the one it held before included (4.1.1 (e)): nothing is
/// served under it.
/// What a deposed writer holds from the database raised is held to that
/// database's bound (the test above), whatever the order
/// (verify-b2-part1-fixes V1). A takeover above both raises both.
#[test]
fn a_takeover_refused_at_its_own_database_is_refused_whatever_it_raised_elsewhere() {
    let away = away();
    let before = away.epoch_in(0);
    let held = away.token_in(1);
    let epoch = |above: i64| u64::try_from(before + above).unwrap();
    away.raise_alone(1, epoch(100)).unwrap();
    let refused = Store::take_over(away.one.as_ref(), &took(held.generation, epoch(50)));
    assert!(refused.is_err(), "{refused:?}");
    Store::forget_taken(away.one.as_ref());
    for database in 0..2 {
        assert_eq!(
            away.token_in(database),
            Default::default(),
            "no store holds a token where the seat's own database refused it: {database}"
        );
    }
    assert_eq!(away.epoch_in(0), before + 50, "the other raised beside it");
    Store::take_over(away.one.as_ref(), &took(held.generation, epoch(150))).unwrap();
    assert_eq!(away.epoch_in(0), before + 150, "both raised");
}

/// verify-b2-part1-fixes V2: a batch the spread records in its own
/// database confirms that database's bound. Every head silent, a latest row
/// of a dataset of its own database, read after the batch, answers from
/// memory with no head read anywhere.
#[test]
fn a_batch_recorded_at_its_own_database_confirms_it() {
    let away = away();
    let reads: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    let seat = Arc::new(Seat::new(
        1,
        (0..2)
            .map(|d| {
                let (store, reads) = (away.one.database(d as u32).clone(), reads[d].clone());
                Bound::new(
                    clock.clone() as Arc<dyn meridian_clock::Clock>,
                    std::time::Duration::from_secs(6),
                    move || Store::token(store.as_ref()),
                    move |_| {
                        reads.fetch_add(1, Ordering::SeqCst);
                        Err("the database does not answer".to_string())
                    },
                )
            })
            .collect(),
    ));
    let hot = HotStore::new(away.one.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.for_group(Groups::new(1, 2).unwrap());
    away.one.held_to(seat.clone());
    hot.held_to(seat);
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:hh{n}")))
        .find(|d| meridian_changes::groups::owner(d, 2) == 1)
        .unwrap();
    hot.record(
        &dataset,
        vec![trade(&dataset, "home", &away.subject, 10)],
        1_000,
    )
    .unwrap();
    let query = latest_query(&dataset, &away.subject, true);
    assert_eq!(keys_of(&hot.read(&query).unwrap()), vec!["home"]);
    hot.load_wanted();
    assert_eq!(keys_of(&hot.read(&query).unwrap()), vec!["home"]);
    let read = |d: usize| reads[d].load(Ordering::SeqCst);
    assert_eq!(
        (read(0), read(1)),
        (0, 0),
        "the batch confirmed its own database: the row answered from memory, no head read"
    );
}
