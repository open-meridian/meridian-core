//! What a member of the lake does not reach by the ownership record, and
//! what is read of the record as a listing is: in time, no lock held
//! meanwhile (M2 6.1; T12).

use meridian_changes::not_begun::NotBegun;
use meridian_changes::reach::Out;

use super::*;

impl Placing {
    /// What `read` reads of the record, waited for as a listing of it is
    /// ([`meridian_changes::as_read::Asks::list_in_time`]).
    pub(super) fn listed<T: Send + 'static>(
        &self,
        read: impl FnOnce(&mut postgres::Client) -> std::result::Result<T, String> + Send + 'static,
    ) -> std::result::Result<T, String> {
        self.asks.list_in_time(&self.open, read)
    }
}

impl PostgresStore {
    /// The record followed for what this member does not reach
    /// ([`meridian_changes::reach`]): as it starts and every few seconds,
    /// within the bound a listing of the record has. Nothing where no record
    /// is wired.
    pub fn look_out_of_reach(&self) -> std::result::Result<(), String> {
        self.looked_out_of_reach().map(|_| ())
    }

    /// The database the record names for each range, as last followed by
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

    /// Refused where one of the ranges `of` names is in a database this
    /// member does not run, by the record as last followed: never answered
    /// without it, nor from what a move left of it here.
    pub(in crate::postgres) fn reaches(&self, of: impl Fn(&str) -> bool) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        let out = match known {
            Some(out) => Ok(Some(out)),
            None => self.looked_out_of_reach(),
        };
        let out = out.map_err(|failed| {
            StoreError::RecordUnread(meridian_changes::serving::to_ask_again(format!(
                "where the lake's ranges are could not be read: {failed}"
            )))
        })?;
        match out.and_then(|out| out.refuses_among(of)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for a write to `partition`: by what is known, never
    /// asking the record ([`Reach::known`]).
    pub(in crate::postgres) fn writes_reach(&self, partition: &str) -> Result<()> {
        let known = self.placing.get().and_then(|placing| placing.reach.known());
        match known.and_then(|out| out.refuses(partition)) {
            Some(why) => Err(StoreError::Unavailable(why)),
            None => Ok(()),
        }
    }

    /// [`Self::reaches`] for every range of `datasets`.
    pub(in crate::postgres) fn reaches_all_of(&self, datasets: &[String]) -> Result<()> {
        self.reaches(|item| {
            datasets
                .iter()
                .any(|dataset| crate::range::is_of(item, dataset))
        })
    }

    /// What this member does not reach, as the record says now; none where
    /// no record is wired.
    fn looked_out_of_reach(&self) -> std::result::Result<Option<Arc<Out>>, String> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let (reach, databases) = (Arc::clone(&placing.reach), self.databases);
        let looked = placing.listed(move |client| reach.look(client, databases));
        looked.map(Some)
    }
}
