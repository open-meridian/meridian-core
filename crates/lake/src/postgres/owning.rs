//! What the lake answers a write routed to its writer group (M5 5.3).

use meridian_bus::routing::asked::{self, Asked};
use meridian_bus::routing::writer;
use meridian_changes::assignment::Assigned;
use meridian_changes::owning::{facts, finds, Finds};

use super::PostgresStore;
use crate::store::{Result, StoreError};

/// What a member answers a write of a range it was addressed, from what it
/// holds and the record's row of the range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answers {
    /// It writes it, or holds the write by its head under the lock.
    Serves,
    /// The record names this writer's group and database, under a token it
    /// does not hold yet: learnt where it still holds its seat, and served.
    /// One moving from here too, its source's until its let-go (M5 5.5),
    /// from which its head under the lock holds the write.
    Learns,
    /// Its group's, in another of the lake's databases: asked of the store
    /// there.
    In(u32),
    /// Another writer group's.
    Another(u32),
    /// Its own group's, and not this writer's to write.
    NotThisWriter,
}

/// What a range looks like to the member asked: what it finds with nothing
/// read ([`finds`]), the group its view names, the record's row where one
/// was read, and `tried`, the group a try of this write was told the range
/// is -- its own where the range was held.
struct Look<'a> {
    finds: Finds,
    viewed: u32,
    row: Option<&'a Assigned>,
    tried: Option<u32>,
    /// Whether the token the asker routed it by is one the row knows.
    known: bool,
    /// Whether it was addressed this member's own owner value.
    addressed: bool,
}

/// M5 5.3's rows for one range, the record's word before the member's view
/// and before what a try of the write met: until a move's switch the row
/// names its source, which holds the write; from it, the target, which
/// holds it until its head opens.
fn answers(look: &Look<'_>, mine: u32, here: u32) -> Answers {
    let group = look
        .row
        .map(|row| row.writer_group)
        .or(look.tried.filter(|tried| *tried != mine))
        .unwrap_or(look.viewed);
    if group != mine {
        return Answers::Another(group);
    }
    if !look.addressed {
        return Answers::NotThisWriter;
    }
    if let Some(there) = look.row.and_then(|row| row.database) {
        if there != here {
            return Answers::In(there);
        }
    }
    match (look.finds, look.row) {
        (Finds::Holds, _) => Answers::Serves,
        (_, Some(_)) if look.known => Answers::Learns,
        _ => Answers::NotThisWriter,
    }
}

/// What this member's store in one database answers of a routed write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Routed {
    Served,
    /// Its group's, in this other database: that store's to answer.
    In(u32),
}

impl PostgresStore {
    /// M5 5.3's table for `range`, before any work on a write addressed to
    /// an owner value: the one place the lake decides it. A command on
    /// `any` is asked as this writer, by no token; an act of this process's
    /// own is answered as before.
    ///
    /// Nothing is read where this member holds the range at or above the
    /// token the write was routed by. `tried` is the group a try of this
    /// write was told the range is, its own where the range was held: the
    /// record's row is read then, so a hold ends at its move's switch with
    /// the target named, and one here for a range the record gives this
    /// writer goes on until its head opens (M2 4.2 step 5) -- while this
    /// member holds its seat: read as another's, it is "not the owner" at
    /// once, and steps down. A row that is not
    /// read says nothing of the owner: a range not held here is "not the
    /// owner" naming none, or the group a try was told, never this member's
    /// own view; the row read and the seat not, the write is to be asked
    /// again (M2 6.1), as one on `any` is whose row is not read.
    pub(crate) fn routed_here(&self, range: &str, tried: Option<u32>) -> Result<Routed> {
        let asked = match asked::now() {
            Some(asked) => asked,
            None if asked::delivered() => Asked::new(&writer(self.groups.mine()), &[]),
            None => return Ok(Routed::Served),
        };
        // Its epoch adopted before it says what it holds, as its first
        // batch adopts it: no request is refused for want of one (T18).
        self.epoch_now()?;
        let mine = self.groups.mine();
        let dataset = crate::range::dataset_of(range);
        let viewed = self.groups.owner_by(range, dataset);
        let held = (viewed == mine).then(|| self.fence.token_of(range));
        // A range's token, or its dataset's where the asker's map has not
        // seen its split: a child's row is its parent's (4d L9 1.5).
        let (item, routed) = match (asked.routed(range), asked.routed(dataset)) {
            (None, Some(routed)) => (dataset, Some(routed)),
            (routed, _) => (range, routed),
        };
        let found = finds(&asked, mine, held, routed);
        // One group's range is no other's: nothing to read of a hold. So a
        // member that lost its seat holds the write at most
        // `moves.holdSeconds`, then refuses it, to be asked again.
        if found == Finds::Holds && (tried.is_none() || !self.groups.several()) {
            return Ok(Routed::Served);
        }
        // The range's row is its own, else its nearest parent's (6.1).
        let read = match self.row_in_record(range) {
            Ok(read) => read,
            Err(unread) => {
                let another = tried.is_some_and(|tried| tried != mine);
                if asked::now().is_none() && (found != Finds::Holds || another) {
                    return Err(unread);
                }
                if found != Finds::Holds && tried.is_none_or(|tried| tried == mine) {
                    asked::note(facts(item, held, None, None));
                    return Err(StoreError::OwnerUnread {
                        partition: range.to_string(),
                        unread: unread.to_string(),
                    });
                }
                tracing::debug!(range, %unread, "the range's owner was not read again");
                None
            }
        };
        let (row, seat) = read.unzip();
        // The record's word into this member's view, never a guess of it.
        if let Some(row) = &row {
            self.groups.assign(range, Some(row.writer_group));
        }
        // One naming a group past the count names no writer: the range is
        // the group's the count places it in, which this view then says,
        // whatever a try was told.
        let named = self.groups.naming(row.as_ref());
        let past = named.is_none() && row.is_some();
        let answer = answers(
            &Look {
                finds: found,
                viewed: match past {
                    true => self.groups.owner_by(range, dataset),
                    false => viewed,
                },
                row: named,
                tried: tried.filter(|_| !past),
                known: routed.is_none_or(|routed| {
                    named.is_some_and(|row| {
                        (routed.generation, routed.epoch) <= (row.token.generation, row.token.epoch)
                    })
                }),
                addressed: asked.owner == writer(mine),
            },
            mine,
            self.database,
        );
        let not_the_owner = |group: u32| {
            asked::note(facts(item, held, named, Some(group)));
            Err(StoreError::NotOwned {
                partition: range.to_string(),
                group,
            })
        };
        match (answer, row.as_ref().zip(seat)) {
            (Answers::Serves, Some((_, Ok(seat)))) if self.seat_lost(range, &seat)? => {}
            (Answers::Serves, _) => return Ok(Routed::Served),
            (Answers::In(there), _) => return Ok(Routed::In(there)),
            (Answers::Another(group), _) => return not_the_owner(group),
            (Answers::Learns, Some((row, seat))) => {
                if self.learnt(range, row, seat)? {
                    return Ok(Routed::Served);
                }
            }
            _ => {}
        }
        asked::note(facts(item, held, named, Some(mine)));
        Err(StoreError::NotThisWriters {
            partition: range.to_string(),
            group: mine,
        })
    }

    /// The facts of a routed write of `ranges` refused as fenced, said
    /// beside its refusal (M5 5.3, the same facts on "fenced"): of the range
    /// the record holds above this writer's token, else of the first. They
    /// replace what an earlier look of the same request said. On `any`, none
    /// of a range whose row was not read.
    pub(crate) fn says_owner(&self, ranges: &[String]) {
        if !asked::delivered() {
            return;
        }
        let mut first = None;
        for range in ranges {
            let viewed = self.groups.owner_by(range, crate::range::dataset_of(range));
            let held = (viewed == self.groups.mine()).then(|| self.fence.token_of(range));
            let row = self.row_in_record(range).ok().flatten().map(|(row, _)| row);
            if row.is_none() && asked::now().is_none() {
                continue;
            }
            let said = facts(range, held, self.groups.naming(row.as_ref()), Some(viewed));
            if row.is_some_and(|row| row.token > held.unwrap_or_default()) {
                return asked::note(said);
            }
            first.get_or_insert(said);
        }
        if let Some(said) = first {
            asked::note(said);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_changes::token::Token;

    fn row(writer_group: u32, database: u32, moving_to: Option<(u32, u32)>) -> Assigned {
        Assigned {
            writer_group,
            database: Some(database),
            moving_to,
            closed_sequence: None,
            item_epoch: None,
            token: Token {
                generation: 1,
                epoch: 9,
            },
        }
    }

    /// A look with nothing read, addressed this member's own value.
    fn look(finds: Finds, viewed: u32) -> Look<'static> {
        Look {
            finds,
            viewed,
            row: None,
            tried: None,
            known: true,
            addressed: true,
        }
    }

    #[test]
    fn a_range_held_is_served_and_one_of_another_groups_names_it() {
        assert_eq!(answers(&look(Finds::Holds, 0), 0, 0), Answers::Serves);
        assert_eq!(
            answers(&look(Finds::NotHeld, 1), 0, 0),
            Answers::Another(1),
            "by the view, where the record says nothing"
        );
        let theirs = row(1, 1, None);
        let read = Look {
            row: Some(&theirs),
            ..look(Finds::NotHeld, 0)
        };
        assert_eq!(answers(&read, 0, 0), Answers::Another(1));
    }

    /// The source of a move: held until the switch, then "not the owner"
    /// naming the target, whatever its own view still says.
    #[test]
    fn a_range_let_go_is_held_until_the_switch_and_the_targets_after() {
        let moving = row(0, 0, Some((1, 1)));
        let held = Look {
            row: Some(&moving),
            tried: Some(0),
            ..look(Finds::Holds, 0)
        };
        assert_eq!(answers(&held, 0, 0), Answers::Serves);
        // Under a token it does not hold: learnt, and its head under the
        // lock serves the write until the let-go and holds it from there.
        for finds in [Finds::NotHeld, Finds::RoutedAbove] {
            let not_learnt = Look { finds, ..held };
            assert_eq!(answers(&not_learnt, 0, 0), Answers::Learns);
        }
        let switched = row(1, 1, None);
        let after = Look {
            row: Some(&switched),
            ..held
        };
        assert_eq!(answers(&after, 0, 0), Answers::Another(1));
    }

    /// The target of a move whose head is not open here yet: the record
    /// names it, so it learns the range and holds the write, though its
    /// view and the range's row in the lake name the source.
    #[test]
    fn a_range_the_record_names_here_is_learnt_though_its_head_names_the_source() {
        let opening = row(1, 1, None);
        let target = Look {
            row: Some(&opening),
            tried: Some(0),
            ..look(Finds::NotHeld, 0)
        };
        assert_eq!(answers(&target, 1, 1), Answers::Learns);
        // In another of its databases: that store's to learn.
        assert_eq!(answers(&target, 1, 0), Answers::In(1));
    }

    #[test]
    fn a_token_the_record_does_not_know_and_a_strange_owner_value_are_not_served() {
        let own = row(0, 0, None);
        let above = Look {
            row: Some(&own),
            ..look(Finds::RoutedAbove, 0)
        };
        assert_eq!(answers(&above, 0, 0), Answers::Learns);
        let unknown = Look {
            known: false,
            ..above
        };
        assert_eq!(answers(&unknown, 0, 0), Answers::NotThisWriter);
        // The record holding no row: the asker knows a newer owner than this one.
        assert_eq!(
            answers(&look(Finds::RoutedAbove, 0), 0, 0),
            Answers::NotThisWriter
        );
        let strange = Look {
            row: Some(&own),
            addressed: false,
            ..look(Finds::NotHeld, 0)
        };
        assert_eq!(answers(&strange, 0, 0), Answers::NotThisWriter);
    }

    /// A dataset not begun yet: the record holds no row of it, and the try
    /// of its placing named the group the record's count makes it.
    #[test]
    fn a_new_dataset_the_records_count_gives_another_group_names_that_group() {
        let tried = Look {
            tried: Some(2),
            ..look(Finds::Holds, 0)
        };
        assert_eq!(answers(&tried, 0, 0), Answers::Another(2));
        let held = Look {
            tried: Some(0),
            ..look(Finds::Holds, 0)
        };
        assert_eq!(answers(&held, 0, 0), Answers::Serves);
        // Held by a move that has switched since, its owners read again.
        let switched = Look {
            tried: Some(0),
            ..look(Finds::NotHeld, 1)
        };
        assert_eq!(answers(&switched, 0, 0), Answers::Another(1));
    }

    /// T18, the lake's: with one writer group every range is this member's,
    /// one database or several.
    #[test]
    fn with_one_writer_group_no_range_is_another_groups() {
        for here in [0, 1] {
            for (writer_group, moving_to) in [(0, None), (0, Some((0, 1)))] {
                let own = row(writer_group, 0, moving_to);
                for row in [None, Some(&own)] {
                    for tried in [None, Some(0)] {
                        let said = answers(
                            &Look {
                                row,
                                tried,
                                ..look(Finds::Holds, 0)
                            },
                            0,
                            here,
                        );
                        assert!(
                            matches!(said, Answers::Serves | Answers::In(0)),
                            "{said:?}: {row:?} {tried:?} in {here}"
                        );
                    }
                }
            }
        }
    }
}
