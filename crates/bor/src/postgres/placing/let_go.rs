//! An account this database holds no row of as its act is tried, and this
//! store's view nothing: never placed, or let go here since the act began.

use super::*;

impl PostgresStore {
    /// An act on `account_id` refused where the account is to be placed
    /// first: this store has not found it and its database holds no row
    /// of it ([`Store::placement_needed`]). The book's writer places it by
    /// its owner label before the act, so one that reaches here unplaced
    /// is refused, to be asked again, and nothing is placed here.
    ///
    /// Of several databases, no row here says nothing of an account
    /// written in another. One whose move went to another database is let
    /// go here once it is open there, this store's view of it with its
    /// row ([`Self::forget_moved_out`]), and so is one whose partition
    /// went; an act held here for that move meanwhile is tried again
    /// after it, its view gone. The record is read on that miss (M2 4.5):
    /// an account it names elsewhere -- in another group's partition, or
    /// one of this group's written in another of its databases -- is
    /// learnt, and the act goes on to be answered from where the record
    /// holds it, as one that found the account's row here before the
    /// let-go was (4.2 step 5; M5 5.3). So is one it names in a partition
    /// written here by a move not opened yet -- the account came back:
    /// the act goes on to be held for that open, as one with a view of it
    /// is. Before, each was refused as never placed, inside the hold.
    ///
    /// What the record's read refuses is returned as it is: a record that
    /// does not answer, naming the control database, never taken for no
    /// row (M2 section 5 rule 8); an account in a database this member
    /// does not reach; one the record holds no row of. Only an account
    /// the record placed first with no row made here, which its writer
    /// places, and a book with no record wired keep this refusal's words.
    pub(in crate::postgres) fn placed_for_its_act(&self, account_id: &str) -> Result<()> {
        if !self.placement_needed(account_id)? {
            return Ok(());
        }
        if !self.other_databases().is_empty() {
            if let Some(Found::Elsewhere(named) | Found::Opening(named)) =
                self.found_in_record(account_id)?
            {
                self.learn_recorded(account_id, &named);
                return Ok(());
            }
        }
        Err(StoreError::NotPlaced(format!(
            "account {account_id} is not placed in a partition yet: its owner label was not read"
        )))
    }
}
