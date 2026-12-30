//! What the book answers a command routed to its writer group (M5 5.3).

use meridian_bus::routing::asked;
use meridian_changes::assignment::Assigned;
use meridian_changes::owning::{facts, finds, Finds};

use super::{again, PostgresStore, Unbatched};
use crate::group_commit::Pending;
use crate::store::{Acted, Result, StoreError};

/// What a routed command's source answers of a partition its move has let
/// go and not switched yet (M5 5.3, 5.5).
pub(super) fn moving_away(partition: &str) -> StoreError {
    StoreError::Held(format!(
        "partition {partition} is moving to another writer: ask again in a moment"
    ))
}

/// A batch refused whole at a head let go here, each of its commands
/// answered by its own route (M5 5.3): the routed ones `held`, where
/// [`PostgresStore::holds_routed`] said it, the rest that refusal.
pub(super) fn each_by_its_route(
    batch: &[Pending],
    held: Option<StoreError>,
    tried: std::result::Result<(u64, Vec<Result<Acted>>), Unbatched>,
) -> std::result::Result<(u64, Vec<Result<Acted>>), Unbatched> {
    match (tried, held) {
        // Nothing committed, so under no epoch.
        (Err(Unbatched::Whole(refused)), Some(held)) => {
            let each = batch.iter().map(|pending| match pending.command.routed {
                true => Err(again(&held)),
                false => Err(again(&refused)),
            });
            Ok((0, each.collect()))
        }
        (tried, _) => tried,
    }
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

impl StoreError {
    /// Whether this is a refusal about ownership, by its kind: the item is
    /// another's to write, its owner named or not, or this writer is fenced
    /// (M5 5.3, 5.4).
    pub(crate) fn is_about_ownership(&self) -> bool {
        use meridian_pb::v1::refusal_facts::Kind;
        match self {
            StoreError::NotOwned { .. } | StoreError::Fenced(_) => true,
            StoreError::RefusedWithFacts { facts, .. } => {
                matches!(facts.kind, Some(Kind::Ownership(_)))
            }
            _ => false,
        }
    }

    /// Whether this is an ownership refusal that names the owner: what a
    /// routed command is answered where the record was read, and not
    /// where it was not (M5 5.3, "the owner where known").
    pub(crate) fn names_an_owner(&self) -> bool {
        use meridian_pb::v1::refusal_facts::Kind;
        match self {
            StoreError::NotOwned { .. } => true,
            StoreError::RefusedWithFacts { facts, .. } => {
                matches!(&facts.kind, Some(Kind::Ownership(said)) if !said.owner_segment.is_empty())
            }
            _ => false,
        }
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
    /// head under the lock ([`Self::try_batch`]), as is one moving from here:
    /// served until its let-go and held from it to the switch (M5 5.5);
    /// anything else is "not the owner", with the facts said for its refusal. A row that is not read says nothing of the owner, so
    /// "not the owner" names none, never this member's own view; the row
    /// read and the seat not, the command is to be asked again (M2 6.1).
    ///
    /// The routed token compared is `partition`'s own, never that of the
    /// partition its asker's map held the account in: tokens compare within
    /// one item (M2 2.3), and an account that moved is served where it is.
    pub(super) fn routed_here(&self, partition: &str) -> Result<()> {
        match asked::now() {
            Some(asked) => self.answers_routed(partition, &asked, false),
            None => Ok(()),
        }
    }

    /// [`Self::routed_here`] for a move's first look, before any work, on
    /// `any` too: there it is asked as this writer, by no token, and the
    /// record unread it is to be asked again. An account's move `looks` at
    /// `partition`'s head too, and one let go while the record's row still
    /// names this writer is held (M5 5.3, "it holds the request"), so
    /// nothing is copied, gated or closed under a move's let-go.
    pub(crate) fn looked_at(&self, partition: &str, looks: bool) -> Result<()> {
        let asked = match asked::now() {
            Some(asked) => asked,
            None if asked::delivered() => {
                asked::Asked::new(&meridian_bus::routing::writer(self.groups.mine()), &[])
            }
            None => return Ok(()),
        };
        self.answers_routed(partition, &asked, looks)
    }

    fn answers_routed(&self, partition: &str, asked: &asked::Asked, looks: bool) -> Result<()> {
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
        let holds = finds(asked, self.groups.mine(), held, routed) == Finds::Holds;
        let let_go = looks
            && self.looks_up_in_record()
            && self.tip(partition)?.is_some_and(|head| head.let_go);
        if holds && !let_go {
            return Ok(());
        }
        let row = match self.row_in_record(partition) {
            // No row of it: the head decides, as before.
            Ok(None) if holds => return Ok(()),
            Ok(row) => row,
            Err(unread) if holds || asked::now().is_none() => return Err(unread),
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
                let mine = self.mine_to_learn(partition, row)?;
                if mine || self.moving_from_here(partition, row)? {
                    self.fence.learn(partition, row.token, row.database);
                    return match let_go && !mine {
                        true => Err(moving_away(partition)),
                        false => Ok(()),
                    };
                }
            }
        }
        let named = self.groups.naming(row.as_ref());
        let group = named.map_or_else(|| self.groups.owner(partition), |row| row.writer_group);
        let said = facts(partition, held, named, Some(group));
        // This group's, in another of its databases: its book routes the
        // command there (`Spread::act_stamped`), and says nothing of it here.
        let elsewhere = named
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

    /// What the commands of `batch` routed to an owner value are answered,
    /// its partition's head let go here, while `row` still names this writer
    /// until the switch: held, whatever group the head names (M5 5.3), or
    /// asked again where its seat is not read; its seat another's by now,
    /// "not the owner" with the facts, never held to the end of the hold.
    /// None where the row does not, this member knows no seat of its own, or
    /// none was routed. Refuses the batch itself where every one was.
    pub(super) fn holds_routed(
        &self,
        partition: &str,
        row: &Assigned,
        batch: &[Pending],
    ) -> std::result::Result<Option<StoreError>, Unbatched> {
        if !batch.iter().any(|pending| pending.command.routed) {
            return Ok(None);
        }
        let mine = self.groups.mine();
        let moving = row.moving_to.is_some() && row.database == Some(self.database_number());
        let held = match self.seat_still_held(partition, row) {
            Ok(true) if moving => moving_away(partition),
            Err(unread) if moving => unread,
            Ok(false) if row.writer_group == mine && self.knows_its_seat() => {
                let token = self.fence.token_of(partition);
                let words = format!(
                    "partition {partition} is writer group {mine}'s, whose seat this \
                     member no longer holds"
                );
                not_the_owner(facts(partition, Some(token), Some(row), Some(mine)), words)
            }
            _ => return Ok(None),
        };
        match batch.iter().all(|pending| pending.command.routed) {
            true => Err(Unbatched::Whole(held)),
            false => Ok(Some(held)),
        }
    }

    /// The facts of `failed`, a routed command's refusal about ownership,
    /// said beside it (M5 5.3): the owner of the partition it was refused
    /// for, read once from the record's row, where [`Self::routed_here`] has
    /// not said them already; one with no row there is the group's the rule
    /// places it with. On `any`, the record not read, none but the owner
    /// this member's view holds from the record's row, read before, of a
    /// partition the account's own row named just now: never the rule's.
    pub(super) fn says_owner(&self, account_id: &str, failed: &StoreError) {
        if !asked::delivered() || asked::noted().is_some() {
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
        let row = match self.row_in_record(&partition) {
            Err(_) if asked::now().is_none() => {
                let read_before = self.groups.assigned(&partition).is_some();
                if !(read_before && matches!(failed, StoreError::NotOwned { .. })) {
                    return;
                }
                None
            }
            read => read.ok().flatten(),
        };
        let viewed = self.groups.owner(&partition);
        let named = self.groups.naming(row.as_ref());
        asked::note(facts(&partition, held, named, Some(viewed)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Told by its kind, whether the owner is known or not; no other refusal
    /// with facts, nor one to be asked again, whatever its words.
    #[test]
    fn a_refusal_about_ownership_is_told_by_its_kind() {
        let unknown = facts("P1", None, None, None);
        assert!(unknown.owner_segment.is_empty(), "{unknown:?}");
        let refused = not_the_owner(unknown, "its owner is not known".into());
        assert!(refused.is_about_ownership() && !refused.names_an_owner());
        let not_owned = StoreError::NotOwned {
            partition: "P1".into(),
            group: 1,
        };
        assert!(not_owned.is_about_ownership());
        let other = StoreError::RefusedWithFacts {
            reason: meridian_pb::v1::RefusalReason::TradingInstruction,
            facts: Box::default(),
            words: "not the owner".into(),
        };
        assert!(!other.is_about_ownership());
        assert!(!StoreError::Held("not the owner".into()).is_about_ownership());
    }
}
