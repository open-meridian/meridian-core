//! A request addressed to this member's owner value (M5 5.2, 5.3): the
//! store says of each range it names whether this member serves it
//! ([`Store::answers_as_routed`]), before any work; a range let go is held
//! for its move's hold, and nothing is passed to another member.

use meridian_bus::routing::{self, asked};

use super::*;
use crate::store::{Result as StoreResult, ShardStamp, StoreError};

impl Lake {
    /// Record a checked batch addressed to this member's owner value into
    /// `said`: every row's range is this member's before any is written, or
    /// the whole write is refused. A range that leaves while the write is
    /// made is refused naming where it went; what was written before it
    /// stands, and is found unchanged by its key when the write is sent
    /// again.
    // INTERIM(v32): a write naming a want, addressed to another group than 0, records its rows and leaves the want open, since wants are group 0's; until the spec says who settles it
    pub(super) fn record_as_routed(
        &self,
        by_dataset: BTreeMap<String, Vec<Observation>>,
        want_id: &str,
        shard: Option<&ShardStamp>,
        now: i64,
        said: &mut Said,
    ) -> StoreResult<()> {
        let hold = Hold::begun();
        for (dataset, rows) in &by_dataset {
            self.first_look(&hold, &self.ranges(dataset, rows)?)?;
        }
        for (dataset, rows) in by_dataset {
            let done = self.held_as_routed(
                &hold,
                || self.ranges(&dataset, &rows),
                || self.write_one(&dataset, rows.clone(), want_id, shard, now),
            )?;
            self.published(&dataset, &done, said);
        }
        Ok(())
    }

    /// `act` on `range` alone, a split's: checked, and held, as a routed
    /// write is, where the request was addressed to an owner value.
    pub(super) fn of_range_as_routed<T>(
        &self,
        range: &str,
        mut act: impl FnMut() -> StoreResult<T>,
    ) -> StoreResult<T> {
        if asked::now().is_none() {
            return act();
        }
        let ranges = [range.to_string()];
        let hold = Hold::begun();
        self.first_look(&hold, &ranges)?;
        self.held_as_routed(&hold, || Ok(ranges.to_vec()), act)
    }

    /// A request about no dataset, whose owner is the control partition's,
    /// where it was addressed to an owner value. A read addressed to its
    /// group's readers is any member's that serves reads from that group's
    /// database, the writer's too (4.2): no token is asked of it.
    pub(super) fn control_as_routed(&self, topic: &str) -> Result<(), String> {
        let Some((asked, row)) = asked::now().zip(routing::row(topic)) else {
            return Ok(());
        };
        let read_here = row.answerer == routing::Answerer::Readers
            && asked.owner == routing::readers(self.groups.mine());
        if row.key != routing::Key::Control || read_here {
            return Ok(());
        }
        self.store
            .answers_as_routed(meridian_changes::CONTROL, None)
            .map_err(StoreError::on_the_bus)
    }

    /// What a reader answers a routed read that needs the writer's own acts
    /// or memory (M5 5.3): "not the owner", naming its group's writer and
    /// handing nothing on. The token named is the one the read was routed
    /// by, which its asker follows to the segment beside it (5.4: "an equal
    /// token with another segment is the reader's answer"). None for a read
    /// addressed to no owner value.
    pub(super) fn writers_to_answer(&self, topic: &str) -> Option<String> {
        let control = meridian_changes::CONTROL;
        let routed = asked::now()?.routed(control).unwrap_or_default();
        let named = meridian_changes::owning::facts(control, None, None, Some(self.groups.mine()));
        asked::note(asked::OwnershipFacts {
            owner_generation: routed.generation,
            owner_epoch: routed.epoch,
            ..named
        });
        Some(asked::not_the_owner(format!(
            "{topic} needs the lake writer's own acts, and this member serves reads alone"
        )))
    }

    /// `act` on `ranges` tried until it is done, refused, or the hold is
    /// over: where a range is held, or the store's row of it says
    /// another group's, the store says whose it is by now -- the record's
    /// word, so a range its row has not caught up with is held until its
    /// head opens.
    fn held_as_routed<T>(
        &self,
        hold: &Hold,
        ranges: impl Fn() -> StoreResult<Vec<String>>,
        mut act: impl FnMut() -> StoreResult<T>,
    ) -> StoreResult<T> {
        loop {
            let failed = match act() {
                Err(
                    failed @ (StoreError::Held(_)
                    | StoreError::Overloaded(_)
                    | StoreError::NotOwned { .. }),
                ) => failed,
                Err(fenced @ StoreError::Fenced(_)) => {
                    self.store.says_owner(&ranges().unwrap_or_default());
                    return Err(fenced);
                }
                ended => return ended,
            };
            if let Err(unread) = self.read_owners_again() {
                tracing::debug!(%unread, "the ranges' owners were not read again");
            }
            match self.answers_ranges(&ranges()?, Some(&failed)) {
                Ok(()) | Err(StoreError::Held(_)) => {}
                Err(refused) => return Err(refused),
            }
            if !hold.lasts() {
                return Err(match failed {
                    StoreError::NotOwned { partition, .. } => StoreError::Held(format!(
                        "range {partition} is moving to this writer group and not open here yet: \
                         ask again in a moment"
                    )),
                    held => held,
                });
            }
            tracing::debug!(%failed, "a routed write held: tried again");
            hold.wait();
        }
    }

    /// The ranges `rows` of `dataset` go to, each once. Refused where one is
    /// not read ([`ranges_of_rows`]).
    fn ranges(&self, dataset: &str, rows: &[Observation]) -> StoreResult<Vec<String>> {
        let ranges = ranges_of_rows(self.groups, self.store.as_ref(), dataset, rows)?;
        let once: BTreeSet<_> = ranges.into_iter().collect();
        Ok(once.into_iter().collect())
    }

    /// Each of `ranges` this member's, before any work: one held -- between
    /// two of its group's databases -- is looked at again within `hold`, as
    /// one held at a try is.
    fn first_look(&self, hold: &Hold, ranges: &[String]) -> StoreResult<()> {
        loop {
            match self.answers_ranges(ranges, None) {
                Err(StoreError::Held(words)) if hold.lasts() => {
                    tracing::debug!(%words, "a routed write held: looked at again");
                    hold.wait();
                }
                answered => return answered,
            }
        }
    }

    fn answers_ranges(&self, ranges: &[String], tried: Option<&StoreError>) -> StoreResult<()> {
        for range in ranges {
            let tried = tried.map(|failed| match failed {
                StoreError::NotOwned { partition, group } if partition == range => *group,
                _ => self.groups.mine(),
            });
            self.store.answers_as_routed(range, tried)?;
        }
        Ok(())
    }
}
