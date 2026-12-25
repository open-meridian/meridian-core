//! A search too long for its limit is split by an act a path makes once
//! (reports/2026-12-25-cto-pr258-sim2.md): the item its one move takes, or
//! the member that makes its first seat take. Every path of the whole is
//! then a path of a part (one without the act is a path of each), so the
//! parts reach every state the whole reaches, and each property is asked of
//! a state. What that rests on is run here, at budgets small enough for the
//! lib tier.

use std::collections::HashSet;

use super::*;

/// The scopes split by the item moved, each without its takes: every other
/// act of its budget stays, the restore and the failover among them.
fn by_item() -> Vec<Scope> {
    [
        lost_move(),
        shared(lost_move()),
        restore(),
        shared(restore()),
    ]
    .map(|s| Scope {
        budget: Budget {
            takes: 0,
            ..s.budget
        },
        ..s
    })
    .to_vec()
}

/// The scope split by the first taker, with one restore of its two.
fn by_first_taker() -> Vec<Scope> {
    let s = one_group(restore_twice());
    vec![Scope {
        budget: Budget {
            restores: 1,
            ..s.budget
        },
        ..s
    }]
}

/// Every state `scope` reaches, by a walk of its own: `edge` is shown each
/// step. Once no take is left a seat is not read again: the read could only
/// be refused, and multiplies the states by what each member last read.
fn reached(scope: Scope, mut edge: impl FnMut(&World, Action, &World)) -> HashSet<World> {
    let start = Instant::now();
    let model = Ownership {
        design: Design::Record,
        scope,
        amends: Amend::all(),
    };
    let mut seen: HashSet<World> = model.init_states().into_iter().collect();
    let mut next: Vec<World> = seen.iter().cloned().collect();
    while let Some(w) = next.pop() {
        let mut actions = Vec::new();
        model.actions(&w, &mut actions);
        for action in actions {
            if w.left.takes == 0 && matches!(action, Action::ReadSeat(..)) {
                continue;
            }
            let Some(to) = model.next_state(&w, action) else {
                continue;
            };
            edge(&w, action, &to);
            if model.within_boundary(&to) && seen.insert(to.clone()) {
                next.push(to);
            }
        }
    }
    eprintln!(
        "{}: {} states walked in {:.1?}",
        scope.name,
        seen.len(),
        start.elapsed()
    );
    seen
}

/// What a split rests on, on every step of each scope split: an intent
/// alone spends a move, and a seat taken alone spends a take, whichever the
/// outcome; nothing gives either back, a restore and a failover among them.
/// So a path of a scope with one move starts one at most, and no seat has
/// been taken while no take is spent.
#[test]
fn an_act_spends_its_budget_and_nothing_gives_it_back() {
    let scopes = [by_item(), by_first_taker()].concat();
    for scope in scopes {
        let (mut moves, mut takes, mut restores, mut failovers) = (0, 0, 0, 0);
        reached(scope, |w, action, to| {
            let intent = matches!(action, Action::Intent(..));
            let taken = matches!(action, Action::TakeSeat(..)) && w.record.seats != to.record.seats;
            assert_eq!(
                (w.left.moves, w.left.takes),
                (
                    to.left.moves + u8::from(intent),
                    to.left.takes + u8::from(taken)
                ),
                "{action:?} in {}",
                scope.name
            );
            let spent = w.left.moves < scope.budget.moves || w.left.takes < scope.budget.takes;
            moves += usize::from(intent);
            takes += usize::from(taken);
            restores += usize::from(spent && action == Action::Restore);
            failovers += usize::from(spent && action == Action::CtlFailover);
        });
        let budget = scope.budget;
        assert_eq!(
            (moves > 0, takes > 0, restores > 0, failovers > 0),
            (
                budget.moves > 0,
                budget.takes > 0,
                budget.restores > 0,
                budget.ctl_failovers > 0
            ),
            "{}: every act of its budget made, the last two after the act it is split by",
            scope.name
        );
    }
}
