//! The model's actions as stateright enumerates them, and the properties
//! checked on every state (7.1; the list in the module's header).

use stateright::{Model, Property};

use super::*;

impl Model for Ownership {
    type State = World;
    type Action = Action;

    fn init_states(&self) -> Vec<World> {
        vec![self.initial()]
    }

    fn actions(&self, _w: &World, actions: &mut Vec<Action>) {
        let outcomes = [Outcome::Won, Outcome::NotKnown];
        for m in 0..MEMBERS as u8 {
            for g in 0..GROUPS as u8 {
                actions.push(Action::ReadSeat(m, g));
                for o in outcomes {
                    actions.push(Action::TakeSeat(m, g, o));
                }
            }
            actions.push(Action::ReadBack(m));
            actions.push(Action::Learn(m));
            if self.design == Design::CachedMax {
                actions.push(Action::Refresh(m));
            }
            for db in 0..DBS as u8 {
                actions.push(Action::Serve(m, db));
                actions.push(Action::NewTimeline(m, db));
            }
            for item in 0..ITEMS as u8 {
                actions.push(Action::Commit(m, item, Reads::Group));
                actions.push(Action::Commit(m, item, Reads::Item));
                actions.push(Action::LetGo(m, item));
                if m == 0 {
                    actions.push(Action::Copy(item));
                }
                for o in outcomes {
                    actions.push(Action::Intent(m, item, o, !self.scope.within_db));
                    actions.push(Action::Switch(m, item, o));
                    actions.push(Action::Abort(m, item, o));
                }
            }
            for counts in 1..=2 {
                actions.push(Action::Crash(m, counts));
            }
            if self.scope.honest_lease {
                for g in 0..GROUPS as u8 {
                    actions.push(Action::Grant(m, g));
                }
            }
        }
        for db in 0..DBS as u8 {
            actions.push(Action::DbSilent(db));
            actions.push(Action::DbBack(db));
        }
        actions.extend([
            Action::CtlSilent,
            Action::CtlBack,
            Action::CtlFailover,
            Action::RaiseGeneration(Outcome::Won),
            Action::RaiseGeneration(Outcome::NotKnown),
            Action::WriteFloor,
            Action::TakeBackup(None),
            Action::TakeBackup(Some(0)),
            Action::TakeBackup(Some(1)),
            Action::Restore,
            Action::HandOver,
        ]);
        for item in 0..ITEMS as u8 {
            for db in 0..DBS as u8 {
                actions.push(Action::Reconcile(item, db));
            }
        }
        for count in 1..=2 {
            actions.push(Action::SetTarget(count));
        }
        if self.scope.honest_lease {
            for g in 0..GROUPS as u8 {
                actions.push(Action::Lapse(g));
            }
        }
    }

    fn next_state(&self, w: &World, action: Action) -> Option<World> {
        let mut next = w.clone();
        (self.act(&mut next, action) && next != *w).then_some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        fn bit(w: &World, v: u16) -> bool {
            w.ghost.violations & v == 0
        }
        vec![
            // At each head, a token's run is one holder's.
            Property::always("I1 one writer a token", |_, w| bit(w, V_I1)),
            // The record's token for an item at or above every token any of
            // its heads has admitted.
            Property::always("I1 record above heads", |model: &Self, w: &World| {
                (w.new_timeline && model.amended(Amend::I1I2BeforeRaise))
                    || (0..ITEMS).all(|i| {
                        let t = w.record.token(i);
                        (0..DBS).all(|d| w.dbs[d].heads[i].token <= t)
                    })
            }),
            Property::always("I2 no stale write", |_, w| bit(w, V_I2)),
            Property::always("I3 no token twice", |_, w| bit(w, V_I3)),
            Property::always("I5a shape number", |_, w| bit(w, V_I5)),
            // As written: "no member at counts that are neither current nor
            // target owns anything", the seat holder of every item's group.
            // A2: no member at stale counts takes anything.
            Property::always("I5b stale counts", |model: &Self, w: &World| {
                let shape = w.record.shape;
                if model.amended(Amend::StaleCountsTakeNothing) {
                    return bit(w, V_STALE_TAKE);
                }
                w.record.items.iter().all(|a| {
                    let s = w.record.seats[a.group as usize];
                    s.holder.is_none()
                        || s.counts == shape.current
                        || Some(s.counts) == shape.target
                })
            }),
            Property::always("I5c raises are change rows", |_, w| bit(w, V_RAISE)),
            // As written: at most one takeover per group plus one per moved
            // item, in any order of Lease takes. A4: every takeover follows
            // a Lease grant to its taker, none twice under one grant (with a
            // lying Lease each take is its own grant).
            Property::always("I5d takeover bound", |model: &Self, w: &World| {
                let g = &w.ghost;
                if model.amended(Amend::TakeoversPerGrant) {
                    return !model.scope.honest_lease || g.takeovers <= g.grants;
                }
                let shape = w.record.shape;
                let groups = shape.current.max(shape.target.unwrap_or(0));
                g.takeovers <= groups + g.moved
            }),
            // F7's witness: a restore can leave the record and the heads
            // disagreeing, and reconcile names the item.
            Property::sometimes(
                "witness: reconcile names after a restore",
                |_, w: &World| w.ghost.restored && w.named != 0,
            ),
            // The fence both ways (batch 1219b, item 1) reaches each case.
            Property::sometimes(
                "witness: the fence finds the other head let go",
                |_, w: &World| w.ghost.fenced & FENCED_LET_GO != 0,
            ),
            Property::sometimes(
                "witness: the fence finds the other head open",
                |_, w: &World| w.ghost.fenced & FENCED_OPEN != 0,
            ),
            // (A): a source reopens from its own let-go head while another
            // database's let-go copy carries a higher token.
            Property::sometimes(
                "witness: a source reopens below a copy's token",
                |_, w: &World| w.ghost.reopened_below_a_copy,
            ),
            Property::sometimes(
                "witness: a member seated after an abort reopens the let-go source",
                |_, w: &World| w.ghost.late_seat_reopened,
            ),
            Property::always("I7 nothing acknowledged lost", |_, w: &World| {
                (0..ITEMS).all(|i| {
                    let a = w.record.items[i];
                    let head = w.dbs[a.db as usize].heads[i];
                    a.row != Row::Open
                        || head.state != State::Open
                        || w.ghost.acked[i] & !head.chain == 0
                })
            }),
            Property::always("I8 every move ends", |model: &Self, w: &World| {
                // Two open heads: never, but (A7) where a record commit was
                // lost and the item is held unserved at this generation, not
                // yet passed by reconcile or named (a restore from parts taken
                // apart can leave two).
                let held = |i: usize| {
                    model.amended(Amend::HeldNamedWhereLost)
                        && w.ghost.lost
                        && (w.unreconciled | w.named) & (1 << i) != 0
                        && w.members.iter().all(|x| {
                            x.held[i].is_none_or(|h| {
                                !h.served || h.token.generation < w.record.generation
                            })
                        })
                };
                let two = (0..ITEMS)
                    .any(|i| !held(i) && (0..DBS).all(|d| w.dbs[d].heads[i].state == State::Open));
                // Every order of the continuation ends, not only one (review
                // finding 14).
                !two && (model.ended(w)
                    || settle::Order::ALL
                        .iter()
                        .all(|&o| model.ended(&model.settle(w, o))))
            }),
            Property::always("I9 the generation", |_, w| bit(w, V_I9)),
            // Over the members' holdings on every state, apart from the guard
            // in `serve` (review finding 12): no item held served under a
            // generation its row has not passed reconcile at.
            Property::always("I10 reconcile", |_, w: &World| {
                w.members.iter().all(|x| {
                    (0..ITEMS).all(|i| {
                        x.held[i].is_none_or(|h| {
                            !h.served || h.token.generation <= w.ghost.reconciled[i]
                        })
                    })
                })
            }),
            Property::always("E2 no stale fold", |_, w| bit(w, V_E2)),
            Property::always("3.3 never folded forward", |_, w| bit(w, V_AHEAD)),
            Property::always("4.6 re-taken before a commit", |_, w| bit(w, V_RETAKE)),
            Property::always("no head made beside another", |_, w| bit(w, V_MADE_BESIDE)),
        ]
    }

    fn within_boundary(&self, w: &World) -> bool {
        w.record.sequence <= self.scope.epochs
    }
}
