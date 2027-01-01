//! An account's switch in the ownership record, between its move's close and
//! its open (M2 4.2's last paragraph, 4.5).

use super::*;

impl PostgresStore {
    /// The sequence of `account_id`'s newest change in the record; none
    /// where it keeps none, and where no record is wired. One that does not
    /// answer refuses, to be asked again.
    pub(crate) fn last_change_in_record(&self, account_id: &str) -> Result<Option<i64>> {
        let Some(placing) = self.placing.get() else {
            return Ok(None);
        };
        let account = account_id.to_string();
        placing
            .asked(move |mut client| meridian_changes::account::last_change(&mut client, &account))
            .map_err(|words| {
                StoreError::RecordUnread(meridian_changes::serving::to_ask_again(format!(
                    "account {account_id}'s newest change in the record cannot be read: {words}"
                )))
            })
    }

    /// `account_id`'s row moved in the record from `from` to `to`, after
    /// its close in `from` and before its open in `to` (M2 4.2's last
    /// paragraph; DL 2026-12-20, 4e option B), at this member's seat as
    /// held now: won only by the holder of the seat of the writer group
    /// `from` is in. Nothing where no record is wired. The record's row is
    /// read first (DL 2026-12-20, item 4 Q2), and is the target-side check
    /// before an open: a row in `to` is the switch made (by the
    /// source's writer, or before an answer was lost), and the open goes
    /// ahead with nothing more written; a row in `from` is switched here
    /// where this member writes `from`, and refused as not the owner's
    /// otherwise, naming the group that does -- never switched at another
    /// group's seat; a row in neither, or none, is refused, named, and nothing
    /// opened: it is left for a person. A record that does not answer
    /// refuses, naming the control database, and the move's open is not
    /// made by it.
    ///
    /// Whether this call made the switch.
    ///
    /// `read` is the account's newest change as the move read it before the
    /// account's journal ([`Self::last_change_in_record`]): refused, to be
    /// asked again, where the account was changed since.
    pub(crate) fn switched_in_record(
        &self,
        account_id: &str,
        from: &str,
        to: &str,
        read: Option<i64>,
    ) -> Result<bool> {
        let Some(placing) = self.placing.get() else {
            return Ok(false);
        };
        let not_switched = |words: String| {
            StoreError::Unavailable(format!(
                "account {account_id}'s move from {from} to {to} is not switched in the record: \
                 {words}: ask again"
            ))
        };
        match self.recorded(account_id)? {
            Some(Some(held)) if held == to => return Ok(false),
            Some(Some(held)) if held == from => {}
            held => {
                let holds = match held.flatten() {
                    Some(partition) => format!("the record holds it in {partition}"),
                    None => "the record holds no row of it".to_string(),
                };
                tracing::warn!(
                    account_id,
                    from,
                    to,
                    holds,
                    "an account's move is left for a person: the record names neither of its \
                     partitions, and it is not opened"
                );
                return Err(not_switched(format!("{holds}, neither {from} nor {to}")));
            }
        }
        if !self.groups.owns(from) {
            let group = self.groups.owner(from);
            return Err(StoreError::NotOwned {
                group,
                partition: from.to_string(),
            });
        }
        let holder = (placing.seated)().ok_or_else(|| {
            not_switched(format!(
                "this member holds no seat of {from}'s writer group in it"
            ))
        })?;
        let moved = meridian_changes::account::move_to(
            &placing.asks,
            &placing.open,
            account_id,
            from,
            to,
            &holder,
            read,
        );
        match moved {
            Ok(_) => Ok(true),
            Err(meridian_changes::assignment::NotSet::Refused(words)) => {
                match self.recorded(account_id)? {
                    Some(Some(held)) if held == to => Ok(false),
                    _ => Err(not_switched(words)),
                }
            }
            // It may have landed: asked again, the row read first says.
            Err(meridian_changes::assignment::NotSet::Failed(words)) => {
                Err(StoreError::Unavailable(format!(
                    "account {account_id}'s move from {from} to {to} is not known to be switched \
                     in the record: {words}: ask again"
                )))
            }
        }
    }
}
