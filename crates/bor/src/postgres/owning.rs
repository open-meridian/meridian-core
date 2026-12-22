//! What the book answers a command routed to its writer group (M5 5.3).

use meridian_bus::routing::asked::{self, Asked};
use meridian_bus::routing::Token;
use meridian_changes::owning::{facts, finds, Finds};

use super::PostgresStore;
use crate::store::{Result, StoreError};

/// The token the command was routed by for `partition`, which `account_id`
/// was found in: its account's in its asker's map, else its partition's. A
/// move's open is routed by the partition the account left, so its account's
/// token says nothing of the one it enters.
fn routed_by(asked: &Asked, account_id: &str, partition: &str, opens: bool) -> Option<Token> {
    let by_account = asked.routed(account_id).filter(|_| !opens);
    by_account.or_else(|| asked.routed(partition))
}

impl PostgresStore {
    /// M5 5.3's table for `partition`, which `account_id` was found in,
    /// before any work on a command addressed to an owner value: the one
    /// place the book decides it. A command that was not is answered as
    /// before.
    ///
    /// Nothing is read where this member holds the partition at or above the
    /// token the command was routed by. A routed token above its own reads
    /// the record's row once: naming this writer still (M2 4.2 step 5), it is
    /// learnt and the command served, or held until its head opens, by the
    /// head under the lock ([`Self::try_batch`]); anything else is "not the
    /// owner", with the facts said for its refusal.
    ///
    /// `opens` where the act is a move's open.
    pub(super) fn routed_here(&self, account_id: &str, partition: &str, opens: bool) -> Result<()> {
        let Some(asked) = asked::now() else {
            return Ok(());
        };
        let routed = routed_by(&asked, account_id, partition, opens);
        let held = self
            .groups
            .owns(partition)
            .then(|| self.fence.token_of(partition));
        if finds(&asked, self.groups.mine(), held, routed) == Finds::Holds {
            return Ok(());
        }
        let row = self.row_in_record(partition).unwrap_or_else(|failed| {
            tracing::debug!(partition, %failed, "the partition's owner was not read again");
            None
        });
        if let Some(row) = &row {
            self.groups.assign(partition, Some(row.writer_group));
            let known = routed.is_none_or(|routed| {
                (routed.generation, routed.epoch) <= (row.token.generation, row.token.epoch)
            });
            if known
                && asked.owner == meridian_bus::routing::writer(self.groups.mine())
                && self.mine_to_learn(partition, row)?
            {
                self.fence.learn(partition, row.token, row.database);
                return Ok(());
            }
        }
        let group = row
            .as_ref()
            .map_or_else(|| self.groups.owner(partition), |row| row.writer_group);
        let said = facts(account_id, held, row.as_ref(), Some(group));
        // This group's, in another of its databases: its book routes the
        // command there (`Spread::act_stamped`), and says nothing of it here.
        let elsewhere = row
            .as_ref()
            .and_then(|row| row.database)
            .is_some_and(|database| database != self.database_number());
        if group == self.groups.mine() && !elsewhere {
            // Its group's and not this writer's: its seat taken by another,
            // or a token it was never answered. Refused here, never as
            // `NotOwned` naming its own group, which its book would route
            // to this database again until the hold ran out.
            return Err(StoreError::RefusedWithFacts {
                reason: meridian_pb::v1::RefusalReason::NotTheOwner,
                facts: Box::new(meridian_pb::v1::RefusalFacts {
                    kind: Some(meridian_pb::v1::refusal_facts::Kind::Ownership(said)),
                }),
                words: format!(
                    "not the owner: partition {partition} is writer group {group}'s, under a \
                     token this member does not hold"
                ),
            });
        }
        if group != self.groups.mine() {
            asked::note(said);
        }
        Err(StoreError::NotOwned {
            partition: partition.to_string(),
            group,
        })
    }

    /// The facts of `failed`, a routed command's refusal about ownership,
    /// said beside it (M5 5.3): the owner read once from the record's row,
    /// where [`Self::answers_as_routed`] has not said them already.
    pub(super) fn says_owner(&self, account_id: &str, failed: &StoreError) {
        if asked::now().is_none() || asked::noted().is_some() {
            return;
        }
        let partition = match failed {
            StoreError::NotOwned { partition, .. } => partition.clone(),
            StoreError::Fenced(_) => self.placed(account_id),
            _ => return,
        };
        let held = self
            .groups
            .owns(&partition)
            .then(|| self.fence.token_of(&partition));
        let row = self.row_in_record(&partition).ok().flatten();
        let viewed = self.groups.owner(&partition);
        asked::note(facts(account_id, held, row.as_ref(), Some(viewed)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A move addressed to its account's owner opens it in another
    /// partition: the token it was routed by is the one it left's, never
    /// compared with the one it enters, whose writer would answer "not the
    /// owner" of its own partition with the account closed.
    #[test]
    fn a_moves_open_is_not_compared_with_the_token_of_the_partition_it_left() {
        let left = Token::new(1, 12);
        let asked = Asked::new("g0", &[left.routed("ACC-1")]);
        assert_eq!(routed_by(&asked, "ACC-1", "P1", false), Some(left));
        assert_eq!(routed_by(&asked, "ACC-1", "P1", true), None);
        let entered = Token::new(1, 5);
        let asked = Asked::new("g0", &[left.routed("ACC-1"), entered.routed("P1")]);
        assert_eq!(routed_by(&asked, "ACC-1", "P1", true), Some(entered));
    }
}
