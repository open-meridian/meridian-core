//! What the book answers a command routed to its writer group (M5 5.3).

use meridian_bus::routing::asked;
use meridian_changes::assignment::Assigned;
use meridian_changes::owning::{facts, finds, Finds};

use super::PostgresStore;
use crate::store::{Result, StoreError};

/// What a routed command's source answers of a partition its move has let
/// go and not switched yet (M5 5.3, 5.5).
pub(super) fn moving_away(partition: &str) -> StoreError {
    StoreError::Held(format!(
        "partition {partition} is moving to another writer: ask again in a moment"
    ))
}

/// "Not the owner" with its facts, in this store's own words.
fn not_the_owner(said: asked::OwnershipFacts, words: String) -> StoreError {
    StoreError::RefusedWithFacts {
        reason: meridian_pb::v1::RefusalReason::NotTheOwner,
        facts: Box::new(meridian_pb::v1::RefusalFacts {
            kind: Some(meridian_pb::v1::refusal_facts::Kind::Ownership(said)),
        }),
        words: format!("not the owner: {words}"),
    }
}

impl PostgresStore {
    /// M5 5.3's table for `partition`, which the command's account was
    /// found in, before any work on a command addressed to an owner value:
    /// the one place the book decides it. A command that was not is answered
    /// as before.
    ///
    /// Nothing is read where this member holds the partition at or above the
    /// token the command was routed by. A routed token above its own reads
    /// the record's row once: naming this writer still (M2 4.2 step 5), it is
    /// learnt and the command served, or held until its head opens, by the
    /// head under the lock ([`Self::try_batch`]); naming it until a move's
    /// switch, held; anything else is "not the owner", with the facts said
    /// for its refusal. A row that is not read says nothing of the owner, so
    /// "not the owner" names none, never this member's own view; the row
    /// read and the seat not, the command is to be asked again (M2 6.1).
    ///
    /// The routed token compared is `partition`'s own, never that of the
    /// partition its asker's map held the account in: tokens compare within
    /// one item (M2 2.3), and an account that moved is served where it is.
    pub(super) fn routed_here(&self, partition: &str) -> Result<()> {
        let Some(asked) = asked::now() else {
            return Ok(());
        };
        // Its epoch adopted before it says what it holds: no request is
        // refused for want of one (T18).
        if self.fence.epoch() == 0 {
            self.adopt_epoch(false)?;
        }
        let routed = asked.routed(partition);
        let held = self
            .groups
            .owns(partition)
            .then(|| self.fence.token_of(partition));
        if finds(&asked, self.groups.mine(), held, routed) == Finds::Holds {
            return Ok(());
        }
        let row = match self.row_in_record(partition) {
            Ok(row) => row,
            Err(unread) => {
                let words = format!(
                    "partition {partition} is not held here under the token asked by, and its \
                     owner is not known: {unread}"
                );
                return Err(not_the_owner(facts(partition, held, None, None), words));
            }
        };
        if let Some(row) = &row {
            self.groups.assign(partition, Some(row.writer_group));
            let known = routed.is_none_or(|routed| {
                (routed.generation, routed.epoch) <= (row.token.generation, row.token.epoch)
            });
            let addressed = asked.owner == meridian_bus::routing::writer(self.groups.mine());
            if known && addressed {
                if self.mine_to_learn(partition, row)? {
                    self.fence.learn(partition, row.token, row.database);
                    return Ok(());
                }
                if self.moving_from_here(partition, row)? {
                    return Err(moving_away(partition));
                }
            }
        }
        let group = row
            .as_ref()
            .map_or_else(|| self.groups.owner(partition), |row| row.writer_group);
        let said = facts(partition, held, row.as_ref(), Some(group));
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
            let words = format!(
                "partition {partition} is writer group {group}'s, under a token this member does \
                 not hold"
            );
            return Err(not_the_owner(said, words));
        }
        if group != self.groups.mine() {
            asked::note(said);
        }
        Err(StoreError::NotOwned {
            partition: partition.to_string(),
            group,
        })
    }

    /// Whether a command, its partition's head let go here, was routed to an
    /// owner value and `row` still names this writer until the switch: held
    /// then, whatever group the head names (M5 5.3).
    pub(super) fn holds_routed(&self, partition: &str, row: &Assigned) -> Result<bool> {
        Ok(asked::now().is_some() && self.moving_from_here(partition, row)?)
    }

    /// The facts of `failed`, a routed command's refusal about ownership,
    /// said beside it (M5 5.3): the owner of the partition it was refused
    /// for, read once from the record's row, where [`Self::routed_here`] has
    /// not said them already.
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
        asked::note(facts(&partition, held, row.as_ref(), Some(viewed)));
    }
}
