//! The partitions of a database this member does not run, by the record: an
//! account's in one of them is refused by name, never answered as one the
//! book does not hold.

use std::collections::BTreeMap;
use std::sync::Arc;

use meridian_changes::not_begun::NotBegun;
use meridian_changes::reach::{out_of_reach, Out};
use meridian_changes::seat::silent;

use super::*;

/// `failed`, a read of the record over many items, named as its silence
/// whatever it is, its own words after that.
// INTERIM(v33): a listing of the record refused for any cause, a right the member's login lacks among them, is answered as the control database's silence, with the record's own words after it (by reading; no test); ended by the store's asks of the record failing by type, as a take of the seat does
fn named_silent(failed: String) -> String {
    match failed.contains(meridian_changes::seat::CONTROL_SILENT) {
        true => failed,
        false => silent(&failed),
    }
}

impl PostgresStore {
    /// The record followed for the partitions this member does not reach
    /// ([`meridian_changes::reach`]): as it starts and every few seconds,
    /// within the bound a listing of the record has.
    /// Nothing where no record is wired.
    pub fn look_out_of_reach(&self) -> std::result::Result<(), String> {
        let Some(placing) = self.placing.get() else {
            return Ok(());
        };
        let (reach, databases) = (Arc::clone(&placing.reach), self.databases_run());
        placing.asks.list_in_time(&placing.open, move |client| {
            reach.look(client, databases).map(|_| ())
        })
    }

    /// The database the record names for each partition, as last followed by
    /// [`Self::look_out_of_reach`]; none where it never was.
    pub fn named_in_record(&self) -> Option<BTreeMap<String, Option<u32>>> {
        self.placing.get()?.reach.named()
    }

    /// Refuse what `not_begun` holds too, by name: a reader's of several
    /// databases, handed once its record is wired and before its first read.
    pub fn refuse_not_begun(&self, not_begun: &Arc<NotBegun>) {
        if let Some(placing) = self.placing.get() {
            placing.reach.refuse_not_begun(Arc::clone(not_begun));
        }
    }

    /// The partitions in a database this member does not run, by the record
    /// as last followed; none where every one is in reach, or no record is
    /// wired.
    fn out_of_reach(&self) -> Result<Option<Arc<Out>>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let (reach, databases) = (Arc::clone(&placing.reach), self.databases_run());
        let out = match placing.reach.known() {
            Some(out) => Ok(out),
            None => placing.asked(move |client| reach.out(|| Ok(client), databases)),
        }
        .map_err(|failed| {
            StoreError::RecordUnread(meridian_changes::serving::to_ask_again(format!(
                "where the book's partitions are could not be read: {}",
                named_silent(failed)
            )))
        })?;
        Ok(Some(out).filter(|out| !out.is_empty()))
    }

    /// Refused where `account_id` is in a partition out of this member's
    /// reach: never answered as an account the book does not hold, nor from
    /// a row of it here.
    pub(crate) fn reaches(&self, account_id: &str) -> Result<()> {
        // The book's own keys have no row in the record, and are read with
        // it silent.
        if !crate::store::is_account(account_id) {
            return Ok(());
        }
        match self.out_of_reach()? {
            Some(out) => self.reached_by(&out, account_id),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for a write: by what is known, never making the
    /// first read of the record ([`Reach::known`]).
    pub(in crate::postgres) fn writes_reach(&self, account_id: &str) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        match known.filter(|out| !out.is_empty()) {
            Some(out) if crate::store::is_account(account_id) => self.reached_by(&out, account_id),
            _ => Ok(()),
        }
    }

    /// Where some partition is out of reach, an account's is the record's:
    /// a row here may be of a book an older binary began again. One the
    /// record does not answer for is its row's here, where it has one.
    // INTERIM(v33): an account moved out of the partition it starts in, then begun again in database 0 by a binary from before the record at a lowered count of databases, has two books once the count is raised: acts and reads naming it go by the record, but no sweep names the second book, and of the reads of every account the three listings name it once, while `book_health` and the pages give both books, a page of positions at a date or a watermark over replicas costing, where one page holds both, a read of the primary and a warning each time (an_account_begun_again_beside_its_book_is_listed_once_and_its_pages_give_both); one begun again in the partition the record holds it in is named with that partition, held unserved as open in two databases; ended by the sweep comparing each account's row with the record's
    fn reached_by(&self, out: &Out, account_id: &str) -> Result<()> {
        let partition = match self.recorded(account_id) {
            Ok(Some(Some(partition))) => Some(partition),
            Ok(_) => self.account_row(account_id)?,
            Err(silent) => Some(self.account_row(account_id)?.ok_or(silent)?),
        };
        match partition.and_then(|partition| out.refuses(&partition)) {
            Some(why) => Err(StoreError::Unavailable(format!(
                "account {account_id} is not reached: {why}"
            ))),
            None => Ok(()),
        }
    }

    /// Refused where `partition` is out of this member's reach.
    pub(crate) fn reaches_partition(&self, partition: &str) -> Result<()> {
        match self.out_of_reach()?.and_then(|out| out.refuses(partition)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// Refused where a read over every account would leave one out for a
    /// partition out of this member's reach (M2 section 5 rule 4: whole, or
    /// refused).
    pub(in crate::postgres) fn reaches_every_account(&self) -> Result<()> {
        match self
            .out_of_reach()?
            .and_then(|out| out.refuses_among(|_| true))
        {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// Every account with a row in this database.
    pub(in crate::postgres) fn accounts_here(&self) -> Result<Vec<String>> {
        if stamping() || sharing() {
            return self.reading(|tx| accounts_of(tx));
        }
        accounts_of(&mut *self.conn()?)
    }

    /// The accounts here that this member reaches, and how many partitions
    /// it does not. One the record places in a partition out of reach is
    /// left, though an older binary began it again here.
    pub(in crate::postgres) fn reached_accounts(&self) -> Result<crate::store::InReach> {
        let mut accounts = self.accounts_here()?;
        let Some((placing, out)) = self.placing.get().zip(self.out_of_reach()?) else {
            return Ok(crate::store::InReach { accounts, left: 0 });
        };
        let asked = accounts.clone();
        let placed = placing
            .asked(move |mut client| meridian_changes::account::among(&mut client, &asked))
            .map_err(|failed| {
                StoreError::RecordUnread(format!(
                    "where the book's accounts are could not be read: {}: ask again",
                    named_silent(failed)
                ))
            })?;
        accounts.retain(|account| {
            placed
                .get(account)
                .is_none_or(|partition| out.refuses(partition).is_none())
        });
        Ok(crate::store::InReach {
            accounts,
            left: out.len(),
        })
    }

    /// `scope` admits `account_id`, and every account the read answers for
    /// is in this member's reach: the one it names, else its scope's.
    pub(in crate::postgres) fn admits(
        &self,
        scope: &crate::store::Scope,
        account_id: &str,
    ) -> Result<()> {
        scope.admit(account_id)?;
        match scope {
            _ if !account_id.is_empty() => self.reaches(account_id),
            crate::store::Scope::Everything => self.reaches_every_account(),
            crate::store::Scope::Within(accounts) => accounts
                .iter()
                .try_for_each(|account| self.reaches(account)),
        }
    }

    /// Refused where the record's `held` places its account in a database
    /// this member does not run, read now: never placed again here.
    pub(super) fn placed_in_reach(
        &self,
        account_id: &str,
        held: &meridian_changes::account::Recorded,
    ) -> Result<()> {
        match held.database.filter(|d| *d >= self.databases_run()) {
            Some(past) => Err(StoreError::Unavailable(format!(
                "account {account_id} is not reached: {}",
                out_of_reach(BOOK, &held.partition, past)
            ))),
            None => Ok(()),
        }
    }
}
