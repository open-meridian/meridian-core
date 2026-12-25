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
/// step. A seat is read only where its reader could take it: any other read
/// is refused at most, and multiplies the states by what each member read.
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
            if matches!(action, Action::ReadSeat(m, g) if w.left.takes == 0 || !model.fits(&w, m, g))
            {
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

/// `s` split by the item its move takes.
pub(super) fn item(i: u8, s: Scope) -> Scope {
    assert!(s.budget.moves <= 1, "{}: a path moves twice", s.name);
    Scope {
        name: Box::leak(format!("{}, item {i} moved", s.name).into_boxed_str()),
        part: Part::Moves(i),
        ..s
    }
}

/// `s` split by the member that takes a seat first.
pub(super) fn first_take(m: u8, s: Scope) -> Scope {
    Scope {
        name: Box::leak(format!("{}, member {m} takes first", s.name).into_boxed_str()),
        part: Part::FirstTake(m),
        ..s
    }
}

/// The parts of a scope: one an item, or one a member.
type Parts = fn(Scope) -> Vec<Scope>;

fn items(s: Scope) -> Vec<Scope> {
    (0..ITEMS as u8).map(|i| item(i, s)).collect()
}

fn first_takers(s: Scope) -> Vec<Scope> {
    (0..MEMBERS as u8).map(|m| first_take(m, s)).collect()
}

/// The parts reach every state the whole reaches and no other, and none of
/// them all of it.
#[test]
fn the_parts_reach_what_the_whole_reaches() {
    let split = |scopes: Vec<Scope>, parts: Parts| scopes.into_iter().map(move |s| (s, parts(s)));
    for (scope, parts) in split(by_item(), items).chain(split(by_first_taker(), first_takers)) {
        let whole = reached(scope, |_, _, _| ());
        let mut union = HashSet::new();
        for part in parts {
            let part_reached = reached(part, |_, _, _| ());
            assert!(
                part_reached.len() < whole.len(),
                "{} is the whole",
                part.name
            );
            union.extend(part_reached);
        }
        let missed = whole.difference(&union).count();
        let added = union.difference(&whole).count();
        assert_eq!((missed, added), (0, 0), "{}: missed, added", scope.name);
    }
}

/// A fault planted in the whole is found in each part, by a path making that
/// part's own act: a switch before the source lets go, whichever item moves;
/// and a restore's generation from the restored record alone, whichever
/// member takes a seat first.
#[test]
fn each_part_finds_a_planted_fault_by_its_own_act() {
    let red = |design, scope: Scope, invariant| {
        let checker = run(design, scope, Amend::all(), Some(invariant));
        let path = checker
            .discovery(invariant)
            .unwrap_or_else(|| panic!("{design:?} not red on {invariant} in {}", scope.name));
        path.into_actions()
    };
    let eight = "I8 every move ends";
    red(Design::TargetFirst, moving(), eight);
    for i in 0..ITEMS as u8 {
        let actions = red(Design::TargetFirst, item(i, moving()), eight);
        let moved = |a: &Action| matches!(a, Action::Intent(_, moved, ..) if *moved == i);
        assert!(actions.iter().any(moved), "item {i}: {}", trace(&actions));
    }
    let three = "I3 no token twice";
    let scope = one_group(restore_twice());
    red(Design::FloorIgnored, scope, three);
    for m in 0..MEMBERS as u8 {
        let actions = red(Design::FloorIgnored, first_take(m, scope), three);
        let first = actions.iter().find(|a| matches!(a, Action::TakeSeat(..)));
        assert!(
            matches!(first, Some(Action::TakeSeat(taker, ..)) if *taker == m),
            "member {m}: {}",
            trace(&actions)
        );
    }
}
