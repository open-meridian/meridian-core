//! M2 4.1 step 2 and 4.6 beside 4.2 step 5: an item a move switched into a
//! group is opened under the token the record answers for it, which from
//! that group's next take is the take's own, before the take is raised in
//! the item's database. The raise goes by the group's own row, never by an
//! item's head.

use super::*;
use meridian_changes::timeline::Timeline;

/// What a test does between the record's answer to a re-take and the look
/// that asked holding it.
type Between = Arc<dyn Fn(&Arc<PostgresStore>) + Send + Sync>;

/// One database: group 1's member, its take raised, and a partition moved
/// into its group after that, not opened.
struct Serving {
    url: Scratch,
    record: Scratch,
    store: Arc<PostgresStore>,
    first: meridian_changes::TookOver,
    moved: String,
    account: String,
    /// An account in a partition group 1 held already.
    own: String,
}

fn serving(tag: &str, component: &'static str) -> Serving {
    let (url, stores, record) = seated_book(tag);
    let moved = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &moved, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let held = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|partition| meridian_changes::groups::owner(partition, 2) == 1)
        .expect("group 1 owns partitions");
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &item(&held), 1, 0, 1).unwrap();
    let store = Arc::new(
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8)
            .retaking_as(component),
    );
    store.places_through_record(
        super::super::placing::opener(&record),
        super::super::placing::held_now(&record, 1, 2),
    );
    let first = super::super::moved_in::take_of(&record, 1, "bor-1");
    store.take_over(&first).expect("raised at its start");
    let own = placed_in(store.as_ref(), &held, 8);
    super::super::seats::act_once(store.as_ref(), &own).expect("written");
    let ran = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&moved, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    Serving {
        url,
        record,
        store,
        first,
        moved,
        account,
        own,
    }
}

impl Serving {
    /// The seat taken again by this member for a look of its store's, and
    /// `between` done before the look holds the answer.
    fn retaking(&self, component: &'static str, between: Between) {
        let record = self.record.to_string();
        let store = Arc::downgrade(&self.store);
        meridian_changes::seat::retake_through(
            component,
            Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                let by = super::super::moved_in::take_of(&record, 1, "bor-1");
                between(&store.upgrade().expect("the store"));
                Ok(meridian_changes::seat::Taken {
                    token: by.token.expect("a token"),
                    items: by.items,
                })
            }),
        );
    }

    /// Group 1's own row back below its take, its raise lost, the
    /// database's identity the same.
    fn row_lowered(&self) {
        let lowered = postgres::Client::connect(&self.url, postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE book_writer_group SET epoch = epoch - 1 WHERE writer_group = 1",
                &[],
            )
            .unwrap();
        assert_eq!(lowered, 1);
    }

    /// `account` written between the record's answer to this member's
    /// re-take, on the same identity, and the look holding it, `opening`
    /// the partition moved in first; and written again after the look.
    fn written_between(&self, component: &'static str, account: &str, opening: bool) {
        let said = Arc::new(std::sync::Mutex::new(None));
        self.row_lowered();
        self.retaking(component, {
            let (said, account) = (Arc::clone(&said), account.to_string());
            let moved = self.moved.clone();
            Arc::new(move |store| {
                if opening {
                    let opened = store.open_from_record(&moved);
                    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
                }
                *said.lock().unwrap() =
                    Some(super::super::seats::act_once(store.as_ref(), &account));
            })
        });
        let looked = self.store.follow_timeline();
        let written = said.lock().unwrap().take().expect("asked again");
        let refused = written
            .expect_err("committed under the take before the re-take")
            .to_string();
        assert!(
            refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
            "{refused}"
        );
        assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
        super::super::seats::act_once(self.store.as_ref(), account).expect("written after");
    }
}

/// Group `group`'s own row in `url`, and how many takeover rows `member`
/// has at its token.
fn raised_by(url: &str, member: &str) -> ((i32, i64), i64) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let row = client
        .query_one(
            "SELECT generation, epoch FROM book_writer_group WHERE writer_group = 1",
            &[],
        )
        .unwrap();
    let (generation, epoch): (i32, i64) = (row.get(0), row.get(1));
    let own = client
        .query_one(
            "SELECT count(*) FROM book_writer_took_over
              WHERE generation = $1 AND epoch = $2 AND member = $3",
            &[&generation, &epoch, &member],
        )
        .unwrap()
        .get(0);
    ((generation, epoch), own)
}

fn stored(by: &meridian_changes::TookOver) -> (i32, i64) {
    let token = by.token.expect("a token");
    (token.generation as i32, token.epoch as i64)
}

/// A serving member's look takes its seat again, and an open handed on to
/// the same member lands between that take and the look's raise. Before,
/// the raise read the head it had opened as another writer's raise at its
/// own token, and was refused at that look and every one after.
#[test]
fn an_open_between_the_looks_take_and_its_raise_leaves_the_raise_sound() {
    let component = "bor-raise-test-look";
    let s = serving("bor_raise_look", component);
    s.retaking(component, {
        let moved = s.moved.clone();
        Arc::new(move |store| {
            let (store, moved) = (Arc::clone(store), moved.clone());
            let opened = std::thread::spawn(move || store.open_from_record(&moved))
                .join()
                .unwrap();
            assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
        })
    });
    s.row_lowered();
    let looked = s.store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    for account in [&s.own, &s.account] {
        super::super::seats::act_once(s.store.as_ref(), account).expect("written");
    }
}

/// The same at a start: the member's take answered, the partition opened at
/// its token by the member's own store, and only then the take raised.
#[test]
fn an_open_between_a_starts_take_and_its_raise_leaves_the_raise_sound() {
    let s = serving("bor_raise_start", "bor-raise-test-start");
    let by = super::super::moved_in::take_of(&s.record, 1, "bor-1-next");
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let (_, epoch, generation, state) = head(&s.url, &s.moved);
    assert_eq!(((generation, epoch), &*state), (stored(&by), "open"));
    s.store.take_over(&by).expect("its own take raised");
    assert_eq!(
        raised_by(&s.url, "bor-1-next"),
        (stored(&by), 1),
        "the group's row at the take, and its takeover said"
    );
    assert_eq!(head(&s.url, &s.moved).1, epoch, "left as it stood");
    s.store.take_over(&by).expect("raised already");
    assert_eq!(raised_by(&s.url, "bor-1-next").1, 1, "said once");
    for account in [&s.own, &s.account] {
        super::super::seats::act_once(s.store.as_ref(), account).expect("written");
    }
}

/// One token minted twice (review-b1-pr2 A-F1, B-3): the group's own row at
/// it under another member's takeover is that member's, whatever a
/// partition's head holds.
#[test]
fn a_token_another_member_raised_is_refused_with_a_partition_open_at_it() {
    let s = serving("bor_raise_twice", "bor-raise-test-twice");
    let by = super::super::moved_in::take_of(&s.record, 1, "bor-1-next");
    s.store.take_over(&by).expect("raised");
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let refused = s
        .store
        .take_over(&meridian_changes::TookOver {
            member: "bor-1-other".into(),
            ..by.clone()
        })
        .expect_err("another member's token")
        .to_string();
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
    assert_eq!(raised_by(&s.url, "bor-1-other"), (stored(&by), 0));
}

/// One member opens a partition at its token and does not raise; another
/// raises at the same token, and it is that one's from then on.
#[test]
fn the_first_raise_at_a_token_wins_over_an_open_at_it() {
    let s = serving("bor_raise_first", "bor-raise-test-first");
    let by = super::super::moved_in::take_of(&s.record, 1, "bor-1-next");
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    s.store
        .take_over(&meridian_changes::TookOver {
            member: "bor-1-other".into(),
            ..by.clone()
        })
        .expect("the first raise at it");
    let refused = s
        .store
        .take_over(&by)
        .expect_err("raised by another")
        .to_string();
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
    assert_eq!(raised_by(&s.url, "bor-1-next"), (stored(&by), 0));
    assert_ne!(s.first.token, by.token);
}

/// M2 4.6: a writer whose raise was lost commits nothing there from before
/// its seat is asked for again. Before, until the answer was held, a commit
/// on the partition just opened under the new take passed with the identity
/// the old one was made good on.
#[test]
fn a_partition_opened_while_the_seat_is_asked_for_again_is_not_written_before_the_raise() {
    let component = "bor-raise-test-between";
    let s = serving("bor_raise_between", component);
    s.written_between(component, &s.account, true);
}

/// And so for a partition it held before.
#[test]
fn a_partition_held_while_the_seat_is_asked_for_again_is_not_written_before_the_raise() {
    let component = "bor-raise-test-between-own";
    let s = serving("bor_raise_between_own", component);
    s.written_between(component, &s.own, false);
}

/// A seat not taken again: nothing commits, and each look after asks again,
/// never raising under the take before. Once taken, it is raised.
#[test]
fn a_seat_not_taken_again_commits_nothing_and_is_asked_for_at_the_next_look() {
    let component = "bor-raise-test-refused";
    let s = serving("bor_raise_refused", component);
    s.row_lowered();
    let was = raised_by(&s.url, "bor-1");
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("the record is silent".into())),
    );
    for _ in 0..2 {
        let looked = s.store.follow_timeline();
        assert!(matches!(looked, Ok(Timeline::NotRetaken(_))), "{looked:?}");
        super::super::seats::act_once(s.store.as_ref(), &s.own).expect_err("not taken again");
        assert_eq!(raised_by(&s.url, "bor-1"), was, "nothing raised");
    }
    s.retaking(component, Arc::new(|_| {}));
    let looked = s.store.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    super::super::seats::act_once(s.store.as_ref(), &s.own).expect("written");
}

/// M2 4.6: a re-take is a take, held by the seat's other databases as one.
/// This member takes its seat again for database 1 alone, on a new
/// timeline. In database 0, with nothing amiss there, neither a partition
/// it held nor one opened there since at the new token is written before
/// that take is raised there too. Before, database 0 kept the take before
/// it and committed both, the second at a token never raised there.
#[test]
fn a_seat_taken_again_for_one_database_is_raised_in_the_other_before_a_commit_there() {
    let component = "bor-raise-test-beside";
    let s = serving("bor_raise_beside", component);
    let (beside, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let other = Arc::new(
        PostgresStore::connect(&beside, 2)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8)
            .retaking_as(component),
    );
    other.places_through_record(
        super::super::placing::opener(&s.record),
        super::super::placing::held_now(&s.record, 1, 2),
    );
    let stores = [Arc::clone(&s.store), Arc::clone(&other)];
    for store in &stores {
        store.link_databases(&stores);
    }
    other.take_over(&s.first).expect("raised at its start");
    s.retaking(component, Arc::new(|_| {}));
    other.known_by("another/00000001");
    let looked = other.follow_timeline();
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    let again = other.epoch();
    assert!(again > s.first.token.expect("a token").epoch);
    let identity = meridian_changes::timeline::database_identity(
        &mut postgres::Client::connect(&s.url, postgres::NoTls).unwrap(),
    )
    .unwrap();
    // Its connections not looked at first: what is held to it is the
    // commit's own compare.
    s.store.timeline_watch().settled(&identity);
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    for account in [&s.own, &s.account] {
        s.store.timeline_watch().settled(&identity);
        let written = super::super::seats::act_once(s.store.as_ref(), account);
        let refused = written
            .expect_err("committed before the take was raised here")
            .to_string();
        assert!(
            refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
            "{refused}"
        );
    }
    for account in [&s.own, &s.account] {
        super::super::seats::act_once(s.store.as_ref(), account).expect("raised, and written");
    }
    let (row, own) = raised_by(&s.url, meridian_changes::member());
    assert_eq!(
        (row.1 as u64, own),
        (again, 1),
        "the same take, raised once"
    );
}

/// M2 7.1 beside 4.1 step 2: a partition switched into a group and opened
/// between that group's take in the record and its raise is learnt from the
/// record before the raise, and keeps its token. Before, its head, above
/// the take's, refused the raise as a newer writer's.
#[test]
fn a_partition_opened_above_a_take_before_its_raise_is_learnt_and_raised_past() {
    let (url, stores, record) = seated_book("bor_raise_above");
    let moved = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &moved, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let by = super::super::moved_in::take_of(&record, 1, "bor-1");
    let ran = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&moved, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let store = |held| {
        let store = PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8);
        store.places_through_record(super::super::placing::opener(&record), held);
        store
    };
    let held = super::super::placing::held_now(&record, 1, 2);
    store(Arc::clone(&held))
        .open_from_record(&moved)
        .expect("opened")
        .expect("under the switch's token");
    let store = store(held);
    store.take_over(&by).expect("its own take raised");
    assert_eq!(raised_by(&url, "bor-1"), (stored(&by), 1));
    super::super::seats::act_once(&store, &account).expect("written");
}

/// M2 4.2 step 5 beside 4.1 step 2: a partition behind its last close is
/// held unserved, and named so, by the take of its own database, and stays
/// held once the take over every database ends -- `silent` first, where its
/// database did not answer that take, and does at the next act. Before, the
/// take's last step dropped the hold.
fn short_of_its_close_stays_held(component: &'static str, silent: bool) {
    use super::super::seats::{act_once, two_book_databases_as, with_items_in};
    use meridian_bor::store::placement_of;
    let (urls, spread, _record) = two_book_databases_as(component, 2, Some(1000));
    assert!(Store::adopt(&spread).unwrap() > 0);
    let acted = || loop {
        let account = unique("ACC-short");
        if placement_of(&account, 2) == "P1" {
            break Store::place_first(&spread, &account, &account)
                .and_then(|_| act_once(&spread, &account));
        }
    };
    let head = || -> i64 {
        postgres::Client::connect(&urls[1], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT sequence FROM book_partition_head WHERE partition = 'P1'",
                &[],
            )
            .unwrap()
            .get(0)
    };
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    let was = head();
    if silent {
        admin
            .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
            .unwrap();
    }
    let mut by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    by.items[1].assigned.closed_sequence = Some(was as u64 + 1);
    Store::take_over(&spread, &by).expect("home answers");
    if silent {
        acted().expect_err("its database is silent");
        admin.batch_execute("ROLLBACK").unwrap();
    }
    for _ in 0..2 {
        let refused = acted().expect_err("behind its close").to_string();
        assert!(meridian_changes::is_not_served(&refused), "{refused}");
        assert!(refused.contains("closed at sequence"), "{refused}");
    }
    assert_eq!(head(), was, "written short");
}

#[test]
fn a_partition_short_of_its_close_stays_held_once_every_database_is_taken() {
    short_of_its_close_stays_held("bor-raise-test-short", false);
}

#[test]
fn a_partition_short_of_its_close_stays_held_once_its_silent_database_is_raised() {
    short_of_its_close_stays_held("bor-raise-test-short-silent", true);
}

/// M2 4.1 step 4, 4.6: the seat taken again by this same member for another
/// of its databases, that take not held here yet, and a partition opened at
/// its token. The act is refused to be asked again and the look comes
/// forward, which takes the seat as a raise lost here asks. Before, the head
/// was compared under the take before, and its own member stepped down.
#[test]
fn a_partition_opened_under_this_members_own_later_take_is_no_other_writers() {
    let component = "bor-raise-test-own";
    let s = serving("bor_raise_own", component);
    let seat = |by: &meridian_changes::TookOver| assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    let seated = Arc::new(std::sync::Mutex::new(seat(&s.first)));
    let store = PostgresStore::connect(&s.url, 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8)
        .retaking_as(component);
    let held = Arc::clone(&seated);
    store.places_through_record(
        super::super::placing::opener(&s.record),
        Arc::new(move || Some(held.lock().unwrap().clone())),
    );
    store.take_over(&s.first).expect("raised already");
    super::super::moved_in::take_of(&s.record, 1, "bor-1");
    let opened = s.store.open_from_record(&s.moved);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    s.row_lowered();
    meridian_changes::seat::retake_through(component, {
        let record = s.record.to_string();
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = super::super::moved_in::take_of(&record, 1, "bor-1");
            *seated.lock().unwrap() = seat(&by);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    let refused = super::super::seats::act_once(&store, &s.account)
        .expect_err("not under the take before")
        .to_string();
    assert!(refused.contains("ask again"), "{refused}");
    assert!(!meridian_changes::fenced_seen(), "its own member's take");
    super::super::seats::act_once(&store, &s.account).expect("taken again, and written");
}

/// M2 4.6: a take a silent database's look raised once it answered, lost
/// there by a failover: the next act that needs one of its items takes the
/// seat again. Before, the same token was raised a second time, on the new
/// timeline, and a follower past what was lost could not tell.
#[test]
fn a_take_a_database_raised_and_lost_is_not_raised_there_twice() {
    use super::super::seats::{act_once, epoch_in, two_book_databases_as, with_items_in};
    use meridian_bor::store::placement_of;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let component = "bor-seat-test-raised-twice";
    let (urls, spread, _record) = two_book_databases_as(component, 2, Some(1000));
    assert!(Store::adopt(&spread).unwrap() > 0);
    let mut admin = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    admin
        .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    Store::take_over(&spread, &by).expect("the answering database's items are served");
    admin.batch_execute("ROLLBACK").unwrap();
    spread
        .database(1)
        .follow_timeline()
        .expect("raised by its look");
    assert_eq!(epoch_in(&urls[1], "P1"), 45);
    let taken = Arc::new(AtomicUsize::new(0));
    meridian_changes::seat::retake_through(component, {
        let taken = Arc::clone(&taken);
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            taken.fetch_add(1, Ordering::SeqCst);
            let by = with_items_in(60, &[("P0", 0, 60), ("P1", 1, 60)]);
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    // Its failover, the raise lost.
    admin
        .batch_execute(
            "SET session_replication_role = replica;
             UPDATE book_partition_head SET epoch = 44;
             UPDATE book_writer_group SET epoch = 44;
             DELETE FROM book_writer_took_over WHERE epoch = 45;",
        )
        .unwrap();
    spread.database(1).known_by("another/00000001");
    let account = loop {
        let account = unique("ACC-twice");
        if placement_of(&account, 2) == "P1" {
            break account;
        }
    };
    Store::place_first(&spread, &account, &account)
        .and_then(|_| act_once(&spread, &account))
        .expect("taken again, and served");
    assert_eq!(taken.load(Ordering::SeqCst), 1, "the seat taken again");
    assert_eq!(epoch_in(&urls[1], "P1"), 60, "a fresh epoch");
}
