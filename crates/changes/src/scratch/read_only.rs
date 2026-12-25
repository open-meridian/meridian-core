//! No write runs under a caller's time but one whose lost answer is ruled
//! safe to ask again (M2 6.2): such an ask is ended with its session, a
//! COMMIT's outcome lost with it. A test's build holds the code to it: what
//! is asked under a caller's time ([`crate::answering::ends`]) is given
//! sessions whose transactions are read-only, so a write there fails its
//! test by the server's own words. Two ask for a writer ([`writes`]): the
//! record's first placement of an account, and its changes
//! ([`crate::changed`]). None of this is in a build without the `scratch`
//! feature.

use crate::answering::ends;

const READ_ONLY: &str = "SET default_transaction_read_only = on";
const WRITES: &str = "SET default_transaction_read_only = off";

/// The reads that hold the rows they read (`FOR SHARE`), which no read-only
/// transaction may, and which write nothing: every one left out.
pub(crate) enum LeftOut {
    /// [`crate::assignment::now`] (`ownership_item_now`).
    ItemNow,
    /// [`crate::seat::now`] (`ownership_seat_now`).
    SeatNow,
}

/// What a pool's session is asked as it is checked out, in place of the
/// empty query, by whether the thread that takes it is given a time.
pub(crate) fn checked_out() -> &'static str {
    match ends() {
        true => READ_ONLY,
        false => WRITES,
    }
}

/// `client` read-only from here on, where its ask is given a time.
pub(crate) fn opened(client: &mut postgres::Client) {
    asked(client, READ_ONLY);
}

/// `client` a writer from here on.
pub(crate) fn writes(client: &mut postgres::Client) {
    asked(client, WRITES);
}

/// `client` able to make the one read named, until it is [`opened`] again.
pub(crate) fn left_out(client: &mut postgres::Client, read: LeftOut) {
    match read {
        LeftOut::ItemNow | LeftOut::SeatNow => asked(client, WRITES),
    }
}

/// A session that does not take it answers nothing after it either.
fn asked(client: &mut postgres::Client, set: &str) {
    if ends() {
        let _ = client.batch_execute(set);
    }
}
