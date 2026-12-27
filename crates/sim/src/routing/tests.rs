//! The routing model's tests: the fast tier, each planted variant red on
//! its own check, scenario 0 and the sweep.

use super::hosts::run;
use super::*;

/// M5 as written: every path these name is taken in the fast tier.
const PATHS: [&str; 21] = [
    "answered",
    "held answers",
    "held answers after the raise, no rule-5 signal yet: cut off",
    "settled requests",
    "not the owner",
    "fenced",
    "a routed token above its own",
    "learnt from the record",
    "no responders",
    "woken on a stale view",
    "window commits",
    "dropped on a refused commit",
    "dropped on the Lease",
    "dropped on the feed",
    "dropped on a routed token above",
    "head read past the bound",
    "dropped on the seat's head",
    "a lower token named",
    "map gaps",
    "lagging map reads",
    "sender refused",
];

#[test]
fn fast_tier() {
    let record = Tally::of(world::fast(), |seed| run(Design::Record, seed));
    eprintln!("{}", record.say("routing Record"));
    assert!(record.red.is_empty(), "{}", record.say("routing Record"));
    for path in PATHS {
        let n = record.counts.get(path).copied().unwrap_or(0);
        assert!(n > 0, "{path}: 0\n{}", record.say("routing Record"));
    }
}

/// A member woken from a freeze, its seat taken and raised, before its
/// first Lease or feed read. Every freeze drawn outlasts the bound, so it
/// reads its seat's head and answers nothing from memory. None of the fast
/// tier's 32 seeds takes the route (43 of the first 500 do), so one
/// directed seed holds it: seed 32, the first that does. A change to the
/// freeze or the waking order that loses the route turns this red.
const WOKEN_SEED: u64 = 32;

/// The first seed whose writer, cut off to the end, is read past
/// the bound: 9 of the first 1,000 are.
const CUT_OFF_SEED: u64 = 356;

#[test]
fn woken_route() {
    let outcome = run(Design::Record, WOKEN_SEED);
    assert!(outcome.broken.is_empty(), "{:?}", outcome.broken);
    let count = |path: &str| outcome.counts.get(path).copied().unwrap_or(0);
    let path = "dropped on the seat's head, woken";
    assert!(count(path) > 0, "{path}: 0 at seed {WOKEN_SEED}");
    let path = "held answers after the raise, no rule-5 signal yet: woken";
    assert_eq!(count(path), 0, "{path} at seed {WOKEN_SEED}");
}

/// A planted variant that the fast tier's seeds do not reach: red on
/// `kind` for `by` at each directed seed.
fn planted_at(design: Design, seeds: &[u64], kind: &str, by: &str) {
    let prefix = format!("{kind}:");
    for seed in seeds {
        let broken = run(design, *seed).broken;
        let first = broken
            .iter()
            .find(|b| b.starts_with(&prefix) && b.contains(by))
            .unwrap_or_else(|| panic!("{design:?}: {kind} never broke at seed {seed}"));
        eprintln!("routing {design:?}: red at seed {seed}: {first}");
    }
}

/// A planted variant, seed by seed until it breaks `kind` (and `count`,
/// where its reason needs one, is above 0); that seed run again gives the
/// same history.
fn planted(design: Design, kind: &str, count: Option<&str>) {
    planted_by(design, kind, "", count);
}

/// As `planted`, the break bound to its reason: its words include `by`.
fn planted_by(design: Design, kind: &str, by: &str, count: Option<&str>) {
    let mut seen = 0;
    let mut found = None;
    for seed in world::fast() {
        let outcome = run(design, seed);
        seen += count
            .and_then(|c| outcome.counts.get(c).copied())
            .unwrap_or(0);
        if found.is_none() {
            let prefix = format!("{kind}:");
            found = outcome
                .broken
                .iter()
                .find(|b| b.starts_with(&prefix) && b.contains(by))
                .map(|b| (seed, b.clone(), outcome.digest));
        }
        if found.is_some() && (count.is_none() || seen > 0) {
            break;
        }
    }
    let (seed, first, digest) = found.unwrap_or_else(|| panic!("{design:?}: {kind} never broke"));
    assert!(count.is_none() || seen > 0, "{design:?}: {count:?} is 0");
    assert_eq!(run(design, seed).digest, digest, "{design:?}, seed {seed}");
    eprintln!("routing {design:?}: red at seed {seed}: {first}");
}

/// Bound to a deposed member: the target serving before its view has the
/// move (the instant move's artefact) is not the planted defect.
#[test]
fn unchecked_own() {
    planted_by(
        Design::UncheckedOwn,
        "non-owner-answered",
        "not the record's owner there",
        None,
    );
}

#[test]
fn borrowed_token() {
    planted(Design::BorrowedToken, "token-not-answered", None);
}

#[test]
fn no_routed_compare() {
    planted(Design::NoRoutedCompare, "non-owner-answered", None);
}

#[test]
fn forward() {
    planted(Design::Forward, "passed-on", None);
}

#[test]
fn sender_epoch() {
    planted(
        Design::SenderEpoch,
        "passed-on",
        Some("stale sender epoch refused"),
    );
}

#[test]
fn envelope_sender() {
    planted(Design::EnvelopeSender, "forged-sender", None);
}

#[test]
fn reply_sender() {
    planted(Design::ReplySender, "forged-sender", None);
}

#[test]
fn always_refuse() {
    planted(Design::AlwaysRefuse, "settled-unanswered", None);
}

#[test]
fn downward_map() {
    planted(Design::DownwardMap, "map-downward", None);
}

#[test]
fn inflated_facts() {
    planted(Design::InflatedFacts, "facts-above-record", None);
}

#[test]
fn two_reroutes() {
    planted(Design::TwoReroutes, "rerouted-twice", None);
}

#[test]
fn held_ahead() {
    planted(Design::HeldAhead, "behind-read-after", None);
}

#[test]
fn keeps_held_copy() {
    planted_by(
        Design::KeepsHeldCopy,
        "held-after-drop",
        "dropped on a refused commit",
        None,
    );
}

#[test]
fn keeps_copy_on_lease() {
    // The bound cuts most of these off first: 8 of the first 500 seeds
    // still answer inside it, seed 76 the first.
    planted_at(
        Design::KeepsCopyOnLease,
        &[76],
        "held-after-drop",
        "dropped on the Lease",
    );
}

/// The routed token is the asker's word: only the record's row is learnt.
#[test]
fn learns_routed() {
    planted(Design::LearnsRouted, "token-not-answered", None);
}

#[test]
fn keeps_copy_routed_above() {
    planted_by(
        Design::KeepsCopyRoutedAbove,
        "held-after-drop",
        "dropped on a routed token above",
        None,
    );
}

#[test]
fn stale_fold() {
    planted(Design::StaleFold, "fold-missing-commit", None);
}

#[test]
fn past_bound() {
    for (seed, route) in [(WOKEN_SEED, "a0, woken"), (CUT_OFF_SEED, "a0, cut off")] {
        planted_at(Design::PastBound, &[seed], "held-past-bound", route);
    }
}

#[test]
fn the_same_seed_is_the_same_run() {
    for seed in world::fast().step_by(4) {
        let (one, two) = (run(Design::Record, seed), run(Design::Record, seed));
        assert_eq!(one.digest, two.digest, "seed {seed}");
    }
}

#[test]
#[ignore = "the sweep: SIM_SEEDS=<n> cargo test -p meridian-sim -- --ignored"]
fn sweep() {
    for design in DESIGNS {
        let tally = Tally::of(world::sweep(), |seed| run(design, seed));
        eprintln!("{}", tally.say(&format!("routing {design:?}")));
    }
}
