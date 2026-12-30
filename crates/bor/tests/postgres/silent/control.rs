//! Database 0 lost, an act on an account in another database that no
//! instruction governs is recorded with the last control sequence its member
//! read (CTO batch 1226l, point 1); one an instruction can refuse is refused.

use super::*;
use meridian_bor::order_service::expire_due;
use meridian_bor::store::{CONTROL_ACCOUNT, CONTROL_PARTITION};
use meridian_changes::held::{Bound, Seat, Shown};

/// Two groups' members, both reaching database 0 through `silence`: group 1's
/// writes in database 1.
fn first_database_through(silence: &Arc<Silence>) -> std::mem::ManuallyDrop<TwoDatabases> {
    let silence = Arc::clone(silence);
    let h = std::mem::ManuallyDrop::new(blocking(move || {
        databases_reached(2, None, &[], &|d, url| match d {
            0 => silence.through(url),
            _ => url.to_string(),
        })
    }));
    // As its member holds it, a seat of one lease duration.
    let bound = || {
        Bound::new(
            Arc::new(meridian_clock::SystemClock),
            Duration::from_secs(6),
            meridian_changes::token::Token::default,
            |_| Ok(Shown::Held),
        )
    };
    let seat = Seat::new(1, vec![bound(), bound()]);
    h.one.1.held_to(Arc::new(seat));
    h
}

#[test]
fn an_act_no_instruction_governs_is_recorded_while_the_control_database_is_silent() {
    run(recorded_beside(Silence::falls));
}

#[test]
fn an_act_no_instruction_governs_is_recorded_while_the_control_database_is_gone() {
    run(recorded_beside(Silence::breaks));
}

async fn recorded_beside(lost: fn(&Silence)) -> Result<(), String> {
    let silence = Arc::new(Silence::before(&url()));
    let h = first_database_through(&silence);
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let (bus, book) = &h.one;
    resolving_the_call(bus);
    let account = accounts_in("ACC-4FC", &partition_of(1, 0), 1, bus, book.as_ref())
        .await
        .remove(0);
    assert_eq!(book.of(&partition_of(1, 0)), 1, "in database 1");
    write_within(&h.zero.0, CONTROL_ACCOUNT, "one entry", SERVED_WITHIN).await?;
    write_within(bus, &account, "before", SERVED_WITHIN).await?;
    let due = call_released(bus, &account, SERVED_WITHIN).await?;
    let waiting = call_proposed(bus, &account, SERVED_WITHIN).await?;
    let in_force = blocking(|| book.heads()).unwrap()[CONTROL_PARTITION].sequence;
    assert!(in_force > 0);
    lost(&silence);

    // The first act finds the head unread; the next does not ask again.
    let last = |kind: &str| {
        let journal = blocking(|| book.database(1).journal(&account)).unwrap();
        let last = journal.last().unwrap().clone();
        assert_eq!(last.meta.kind, kind);
        last.meta.control_sequence
    };
    write_within(bus, &account, "during", SERVED_WITHIN).await?;
    let asked = book.database(0).heads_asked();
    write_within(bus, &account, "again", SERVED_WITHIN).await?;
    assert_eq!(last("attribute-set"), in_force);
    assert_eq!(book.database(0).heads_asked(), asked, "asked once a lease");

    // An act a pause can refuse fails closed.
    let refused = call_let_go(bus, &waiting, SERVED_WITHIN).await;
    let refused = refused.map(|order| order.order_id).unwrap_err();
    let reason = meridian_pb::v1::RefusalReason::DatabaseUnavailable as i32;
    let named = format!("[refusal-reason {reason}]");
    assert!(refused.contains(&named), "{refused}");

    // Two days on, the order past its day.
    let later =
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 2 * 86_400 * 1_000_000_000;
    let clock = Arc::new(meridian_clock::ManualClock::at(later));
    let ahead = Bus::single("bor-1", Arc::new(meridian_bus::MemoryBackend::new()), clock);
    let store: Arc<dyn Store> = book.clone();
    blocking(|| expire_due(&ahead, &store))?;
    let journal = blocking(|| book.database(1).journal(&account)).unwrap();
    let expired = journal
        .iter()
        .filter(|entry| entry.meta.kind == "order-expiring");
    let expired: Vec<u64> = expired.map(|entry| entry.meta.control_sequence).collect();
    assert_eq!(expired, [in_force], "order {} expired", due.order_id);
    drop(ahead);
    Ok(())
}

/// A member that has read no control sequence since it started has none to
/// record.
#[test]
fn a_member_that_never_read_the_control_head_refuses_while_its_database_is_gone() {
    run(async {
        let silence = Arc::new(Silence::before(&url()));
        let h = first_database_through(&silence);
        let _swept = Swept::after(&h);
        let (bus, book) = &h.one;
        // Placed by no command, which would read the head.
        let account = (0..)
            .map(|n| unique(&format!("ACC-4FC-N-{n}")))
            .find(|a| meridian_bor::store::placement_of(a, 8) == partition_of(1, 0))
            .unwrap();
        blocking(|| book.place_first(&account, &account)).unwrap();
        let written = blocking(|| book.database(1).journal(&account))
            .unwrap()
            .len();
        silence.breaks();
        let refused = write_within(bus, &account, "during", SERVED_WITHIN).await;
        assert!(refused.unwrap_err().contains("unavailable"));
        assert_eq!(
            blocking(|| book.database(1).journal(&account))
                .unwrap()
                .len(),
            written
        );
        Ok(())
    });
}
