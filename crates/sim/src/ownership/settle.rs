//! I8's continuation: from any state, the protocol run on with no new
//! fault, and its end.

use super::*;

/// Its step bound, and the epochs it may mint past the scope's ceiling (a
/// seat per group, a switch, a re-take after a fence).
const SETTLE_STEPS: usize = 64;
const SETTLE_EPOCHS: u8 = 8;

/// The priority a continuation takes its steps in (review finding 14): M2
/// says every move ends, so each fair order must end, not only one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Order {
    /// Switch before abort, member 0 first.
    Plain,
    /// An abort before a let-go, a copy or a switch.
    AbortFirst,
    /// Member 1's steps before member 0's.
    OtherFirst,
}

impl Order {
    pub(super) const ALL: [Order; 3] = [Order::Plain, Order::AbortFirst, Order::OtherFirst];
}

impl Ownership {
    /// I8's "once its crashes are over": the protocol run on from `w` with
    /// no new fault. Silences end, the generation is raised, read backs and
    /// feed reads answered, reconcile run, a seat no member believes it
    /// holds taken by a member at fitting counts, a stale-shape member
    /// replaced by the rollout (6.6), each held item served, the source let
    /// go, the target copied and the move switched; a move nothing else ends is aborted. Each
    /// step is the first of these that changes anything; a bounded run.
    pub(super) fn settle(&self, w: &World, order: Order) -> World {
        let free = Ownership {
            design: self.design,
            amends: self.amends,
            scope: Scope {
                epochs: self.scope.epochs + SETTLE_EPOCHS,
                part: Part::Whole,
                ..self.scope
            },
        };
        let mut w = w.clone();
        w.left.takes = u8::MAX;
        w.left.crashes = u8::MAX;
        let mut steps = vec![
            Action::CtlBack,
            Action::DbBack(0),
            Action::DbBack(1),
            Action::RaiseGeneration(Outcome::Won),
            Action::WriteFloor,
        ];
        let members: Vec<u8> = if order == Order::OtherFirst {
            (0..MEMBERS as u8).rev().collect()
        } else {
            (0..MEMBERS as u8).collect()
        };
        for &m in &members {
            steps.push(Action::ReadBack(m));
            steps.push(Action::Learn(m));
        }
        for item in 0..ITEMS as u8 {
            for db in 0..DBS as u8 {
                steps.push(Action::Reconcile(item, db));
            }
        }
        for &m in &members {
            for db in 0..DBS as u8 {
                steps.push(Action::Serve(m, db));
            }
        }
        if order == Order::AbortFirst {
            for &m in &members {
                for item in 0..ITEMS as u8 {
                    steps.push(Action::Abort(m, item, Outcome::Won));
                }
            }
        }
        for &m in &members {
            for item in 0..ITEMS as u8 {
                steps.push(Action::LetGo(m, item));
            }
        }
        for item in 0..ITEMS as u8 {
            steps.push(Action::Copy(item));
        }
        for &m in &members {
            for item in 0..ITEMS as u8 {
                steps.push(Action::Switch(m, item, Outcome::Won));
            }
        }
        for _ in 0..SETTLE_STEPS {
            let next = steps
                .iter()
                .find_map(|&a| free.next_state(&w, a))
                .or_else(|| free.replace_stale(&w, &members))
                .or_else(|| free.take_free_seat(&w, &members))
                .or_else(|| {
                    let moving =
                        (0..ITEMS as u8).find(|&i| w.record.items[i as usize].row != Row::Open)?;
                    members
                        .iter()
                        .find_map(|&m| free.next_state(&w, Action::Abort(m, moving, Outcome::Won)))
                });
            match next {
                Some(next) => w = next,
                None => break,
            }
        }
        w
    }

    /// 6.6: a member at counts neither current nor target, holding nothing,
    /// replaced by the rollout at the counts it is rolling to.
    fn replace_stale(&self, w: &World, members: &[u8]) -> Option<World> {
        let shape = w.record.shape;
        let counts = shape.target.unwrap_or(shape.current);
        members.iter().find_map(|&m| {
            let x = &w.members[m as usize];
            let stale = x.counts != shape.current && Some(x.counts) != shape.target;
            (stale && x.seats == 0 && x.pending.is_none())
                .then(|| self.next_state(w, Action::Crash(m, counts)))
                .flatten()
        })
    }

    /// A seat no member believes it holds, nor waits to read back, taken
    /// (read, then won) by the first member at counts that fit it.
    fn take_free_seat(&self, w: &World, members: &[u8]) -> Option<World> {
        (0..GROUPS as u8).find_map(|g| {
            let claimed = w
                .members
                .iter()
                .any(|x| x.seats & (1 << g) != 0 || x.pending == Some(g));
            if claimed {
                return None;
            }
            members.iter().find_map(|&m| {
                if !self.fits(w, m, g) || w.members[m as usize].pending.is_some() {
                    return None;
                }
                // An honest Lease: granted first, if free.
                let granted = self
                    .next_state(w, Action::Grant(m, g))
                    .unwrap_or_else(|| w.clone());
                let read = self
                    .next_state(&granted, Action::ReadSeat(m, g))
                    .unwrap_or(granted);
                self.next_state(&read, Action::TakeSeat(m, g, Outcome::Won))
            })
        })
    }

    /// I8's end: each item has one open head where the record names it, or
    /// (A7) reconcile holds it, named, where a record commit was lost.
    pub(super) fn ended(&self, w: &World) -> bool {
        let named_ok = self.amended(Amend::HeldNamedWhereLost) && w.ghost.lost;
        (0..ITEMS).all(|item| {
            let opens: Vec<usize> = (0..DBS)
                .filter(|&d| w.dbs[d].heads[item].state == State::Open)
                .collect();
            let a = w.record.items[item];
            (a.row == Row::Open && opens == [a.db as usize])
                || (named_ok && w.named & (1 << item) != 0)
        })
    }
}
