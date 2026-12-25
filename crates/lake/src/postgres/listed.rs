//! What is read of a database and waited for no longer than a listing of the
//! ownership record is (M2 6.2; T12): a mover's reads under the lock every
//! move takes, and the heads, which a reader asks of its replica before a
//! read of the past.

use meridian_changes::answering::until;
use meridian_changes::as_read::LISTS_WITHIN;
use meridian_clock::Deadline;

use super::*;

impl PostgresStore {
    /// What `read` reads over one session, ended with that session where its
    /// server has not answered within [`LISTS_WITHIN`], and refused by this
    /// database's name. The session is had before that time begins: the look
    /// it is given after may raise, and no write is ended so.
    pub(super) fn listed<T>(&self, read: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
        let mut conn = self.conn()?;
        let end = Deadline::after(LISTS_WITHIN);
        until(end, || read(&mut conn)).map_err(|failed| match failed {
            StoreError::Unavailable(_) if end.left().is_zero() => {
                let why = format!("a read not answered within {} ms", LISTS_WITHIN.as_millis());
                StoreError::Unavailable(self.pool.answers().given_up_on(&why))
            }
            failed => failed,
        })
    }
}
