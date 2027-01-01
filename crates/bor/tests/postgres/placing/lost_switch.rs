//! M2 2.3, 4.2: an account's switch in the record whose answer was lost, as
//! the store that asked for it goes on; and one asked for late, after the
//! account moved on.

use super::*;
use meridian_bor::StoreError;
use meridian_changes::account;
use meridian_changes::scratch::unanswered;

/// A store placing through a record whose next switch of an account has its
/// answer lost, `meanwhile` done to the record before the read-back; with an
/// account placed in one of group 0's partitions, and another of them.
struct Lost<T = unanswered::Lost> {
    store: PostgresStore,
    /// What opens its record, dropped before the record is.
    opened: T,
    record: Scratch,
    account: String,
    from: String,
    to: String,
    _url: Scratch,
}

/// Whether the switch lands, and whether the account is then moved back.
fn lost(tag: &str, lands: bool, back: bool) -> Lost {
    let opens = |record: &Scratch, by: &assignment::Mover, account: &str, from: &str, to: &str| {
        let (of, from, to) = (account.to_string(), from.to_string(), to.to_string());
        let by = by.clone();
        unanswered::once(record, "ownership_move_account", move |record| {
            if lands {
                switched(record, &of, &from, &to, &by);
            }
            if back {
                switched(record, &of, &to, &from, &by);
            }
        })
    };
    placed_through(tag, opens, unanswered::Lost::open)
}

/// [`Lost`], its record opened by what `opens` makes of it, its mover, the
/// account and the two partitions.
fn placed_through<T>(
    tag: &str,
    opens: impl FnOnce(&Scratch, &assignment::Mover, &str, &str, &str) -> T,
    open: impl FnOnce(&T) -> Arc<unanswered::Open>,
) -> Lost<T> {
    let record = record_of(tag, 2);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    account::place(&mut client, &account, &from).unwrap();
    let seated = seat_of(&record, 0, 2);
    let by = seated().expect("group 0's seat taken");
    let opened = opens(&record, &by, &account, &from, &to);
    let (url, _migrated) = isolated();
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap())
        .with_partitions(8);
    store.places_through_record(open(&opened), seated);
    Lost {
        store,
        opened,
        record,
        account,
        from,
        to,
        _url: url,
    }
}

pub(super) fn switched(
    record: &mut postgres::Client,
    account: &str,
    from: &str,
    to: &str,
    by: &assignment::Mover,
) {
    let (generation, epoch) = by.seat.stored().unwrap();
    let read = account::last_change(record, account).unwrap();
    record
        .query_one(
            "SELECT ownership_move_account($1, $2, $3, $4, $5, $6, $7)",
            &[&account, &from, &to, &by.holder, &generation, &epoch, &read],
        )
        .unwrap();
}

impl<T> Lost<T> {
    /// As a request that reads the account now asks for it.
    fn switch(&self) -> Result<(), StoreError> {
        let read = Store::last_change(&self.store, &self.account)?;
        Store::switch_account(&self.store, &self.account, &self.from, &self.to, read).map(|_| ())
    }

    fn held_in(&self) -> String {
        let mut client = postgres::Client::connect(&self.record, postgres::NoTls).unwrap();
        account::now(&mut client, &self.account).unwrap().unwrap()
    }
}

/// Made: the move goes on to its open.
#[test]
fn an_accounts_switch_whose_answer_was_lost_goes_on_where_it_was_made() {
    let lost = lost("bor_lost_made", true, false);
    lost.switch().unwrap();
    assert_eq!(lost.held_in(), lost.to);
}

/// Not made: said so, and made when it is asked again.
#[test]
fn an_accounts_switch_whose_answer_was_lost_is_made_when_asked_again() {
    let lost = lost("bor_lost_not", false, false);
    match lost.switch() {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("is not switched in the record") && words.contains("ask again"),
            "{words}"
        ),
        other => panic!("not asked again: {other:?}"),
    }
    lost.switch().unwrap();
    assert_eq!(lost.held_in(), lost.to);
}

/// Not known: asked again, and never said not to have been switched.
#[test]
fn an_accounts_switch_not_known_to_have_landed_is_never_said_not_to_have() {
    let lost = lost("bor_lost_unknown", true, true);
    match lost.switch() {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("not known whether it landed")
                && words.contains("ask again")
                && !words.contains("is not switched"),
            "{words}"
        ),
        other => panic!("not asked again: {other:?}"),
    }
}

/// The record silent on the switch: given up on in time as not known, and
/// made when it is asked again.
#[test]
fn an_accounts_switch_on_a_frozen_record_is_not_known_in_time() {
    use unanswered::Frozen;
    let opens = |record: &Scratch, _: &assignment::Mover, _: &str, _: &str, _: &str| {
        Frozen::at(record, "ownership_move_account")
    };
    let lost = Arc::new(placed_through("bor_lost_frozen", opens, Frozen::open));
    let (say, said) = std::sync::mpsc::channel();
    let asked = Arc::clone(&lost);
    std::thread::spawn(move || say.send(asked.switch()));
    match said.recv_timeout(std::time::Duration::from_secs(8)) {
        Ok(Err(StoreError::Unavailable(words))) => {
            assert!(words.contains("not known whether it landed"), "{words}");
        }
        other => panic!("held, or not asked again: {other:?}"),
    }
    lost.opened.answers();
    lost.switch().unwrap();
    assert_eq!(lost.held_in(), lost.to);
}

/// Two requests make one account's move. The first closes it and is held
/// there; the second finds the close, switches and opens it, and the account
/// is moved back. The first then goes on to its switch, of a close opened
/// already: the record's row stays where the account is, and the first is
/// answered as made, by the open of its own close.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_switch_asked_for_after_its_account_moved_on_and_back_never_moves_its_row() {
    use meridian_changes::moves::points;
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let account = accounts_in("ACC-LATE-SWITCH", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (moving, there, back, made) = (h.clone(), to.clone(), from.clone(), done.clone());
    let runtime = tokio::runtime::Handle::current();
    let point = "book.account.closed";
    points::arm(
        point,
        &account,
        Arc::new(move |account: &str| {
            points::disarm(point, account);
            let moves = async {
                moved_by_request(&moving, 1, account, &there).await?;
                moved_by_request(&moving, 0, account, &back).await
            };
            std::thread::scope(|scope| scope.spawn(|| runtime.block_on(moves)).join().unwrap())?;
            made.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }),
    );
    let late = moved_by_request(&h, 1, &account, &to).await;
    points::disarm(point, &account);
    assert!(
        done.load(std::sync::atomic::Ordering::SeqCst),
        "moved there and back by another meanwhile: {late:?}"
    );
    assert_eq!(
        blocking(|| account_causes(&h, &account)),
        ["first-placement", "AccountMoved", "AccountMoved"],
        "switched there and back, and never again; the late one: {late:?}"
    );
    assert_eq!(late, Ok(()), "its own close, opened");
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(from.as_str())
    );
    blocking(move || drop(h));
}

/// Two requests make one account's move, the first held after its close
/// while the second makes it whole: one switch and one open. The first is
/// answered as made, or told to ask again, and is answered so then.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_requests_of_one_move_of_an_account_switch_and_open_it_once() {
    use meridian_changes::moves::points;
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let account = accounts_in("ACC-ONE-SWITCH", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let (moving, there) = (h.clone(), to.clone());
    let runtime = tokio::runtime::Handle::current();
    let point = "book.account.closed";
    points::arm(
        point,
        &account,
        Arc::new(move |account: &str| {
            points::disarm(point, account);
            let moves = moved_by_request(&moving, 1, account, &there);
            std::thread::scope(|scope| scope.spawn(|| runtime.block_on(moves)).join().unwrap())?;
            Ok(())
        }),
    );
    let first = moved_by_request(&h, 1, &account, &to).await;
    points::disarm(point, &account);
    if let Err(words) = first {
        assert!(words.contains("ask again"), "{words}");
        moved_by_request(&h, 1, &account, &to).await.unwrap();
    }
    assert_eq!(
        blocking(|| account_causes(&h, &account)),
        ["first-placement", "AccountMoved"]
    );
    let journal = blocking(|| h.zero.1.journal(&account)).unwrap();
    let opens = journal
        .iter()
        .filter_map(meridian_bor::journal::moved_of)
        .filter(|moved| moved.opening_sequence > 0)
        .count();
    assert_eq!(opens, 1);
    blocking(move || drop(h));
}
