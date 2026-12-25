//! M2 2.3, 4.2: an account's switch in the record whose answer was lost, as
//! the store that asked for it goes on.

use super::*;
use meridian_bor::StoreError;
use meridian_changes::account;
use meridian_changes::scratch::unanswered;

/// A store placing through a record whose next switch of an account has its
/// answer lost, `meanwhile` done to the record before the read-back; with an
/// account placed in one of group 0's partitions, and another of them.
struct Lost {
    store: PostgresStore,
    record: Scratch,
    account: String,
    from: String,
    to: String,
    _url: Scratch,
}

/// Whether the switch lands, and whether the account is then moved back.
fn lost(tag: &str, lands: bool, back: bool) -> Lost {
    let record = record_of(tag, 2);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    account::place(&mut client, &account, &from).unwrap();
    let seated = seat_of(&record, 0, 2);
    let open = unanswered::once(&record, "ownership_move_account", {
        let (of, from, to) = (account.clone(), from.clone(), to.clone());
        let by = seated().expect("group 0's seat taken");
        move |record| {
            if lands {
                switched(record, &of, &from, &to, &by);
            }
            if back {
                switched(record, &of, &to, &from, &by);
            }
        }
    });
    let (url, _migrated) = isolated();
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap())
        .with_partitions(8);
    store.places_through_record(open, seated);
    Lost {
        store,
        record,
        account,
        from,
        to,
        _url: url,
    }
}

fn switched(
    record: &mut postgres::Client,
    account: &str,
    from: &str,
    to: &str,
    by: &assignment::Mover,
) {
    let (generation, epoch) = by.seat.stored().unwrap();
    record
        .query_one(
            "SELECT ownership_move_account($1, $2, $3, $4, $5, $6)",
            &[&account, &from, &to, &by.holder, &generation, &epoch],
        )
        .unwrap();
}

impl Lost {
    fn switch(&self) -> Result<(), StoreError> {
        Store::switch_account(&self.store, &self.account, &self.from, &self.to)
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
