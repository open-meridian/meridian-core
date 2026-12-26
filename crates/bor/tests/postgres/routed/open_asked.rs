//! CTO batch 1226c, Q1: the open of a routed account move, asked of its new
//! partition's writer by the source's, where that writer does not make it.

use super::*;
use std::time::{Duration, Instant};

/// The new partition's writer silent: the source's ask is not answered, and
/// the request is answered inside its caller's deadline that the open is
/// owed, UNAVAILABLE with a retry-after, the account closed toward where it
/// goes. The control group's sweep then opens it, and the request asked
/// again is answered as it opened, nothing more entered: asked twice,
/// opened once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_routed_move_whose_target_is_silent_says_its_open_is_owed_and_the_sweep_opens_it() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-3B-SILENT", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let map = mapped(&h, &account, &from);
        let asks = || asked_by(&map, &account, |owner| moved_at(&h, owner, &account, &to));
        // Group 1's member answers nothing handed to it.
        let internal = (meridian_bor::writer::INTERNAL_COMMAND.to_string(), 1);
        let serving = h.broker.groups.lock().unwrap().remove(&internal).unwrap();
        let wait = Duration::from_secs(3);
        let began = Instant::now();
        let (owners, owed) = meridian_bus::read_after::within_deadline(Some(began + wait), asks);
        assert!(began.elapsed() < wait, "inside its caller's deadline");
        let owed = owed.unwrap_err();
        assert_eq!(owners, ["g0"], "{owed}");
        hold_ended(&owed);
        assert!(owed.contains(&to), "names where it goes: {owed}");
        assert!(!placing::opened_in(&h, &account, &to));

        h.broker.groups.lock().unwrap().insert(internal, serving);
        assert!(placing::swept_until_opened(&h, &account, &to));
        acted(&h.one.1, &account).expect("written where it went");
        let held = h.one.1.journal(&account).unwrap().len();
        let (_, again) = asks();
        assert!(again.expect("answered as it opened").opening_sequence > 0);
        assert_eq!(
            h.one.1.journal(&account).unwrap().len(),
            held,
            "opened once"
        );
    });
    blocking(move || drop(h));
}
