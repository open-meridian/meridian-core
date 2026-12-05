//! What a seed decides, and the rule that keeps it so.
//!
//! turmoil seeds its network and its hosts' order each tick from the
//! world's seed (`world::sim`). It does **not** seed tokio's own random
//! number generator unless the build sets `--cfg tokio_unstable`
//! (turmoil 0.7.2, `src/rt.rs:235-248`), and core's builds do not. Two
//! things in tokio draw from that generator on a current-thread runtime:
//! an unbiased `select!`, which starts its poll at a random branch, and a
//! `watch` channel, which parks each waiter in one of eight lists chosen at
//! random and so wakes them in an unseeded order. Either one on a model's
//! path makes the same seed a different run.
//!
//! The rule, held by a test below: a model's `select!` is `biased;`, and no
//! model uses `tokio::sync::watch`. A model that wants a random choice among
//! ready events draws it from its own [`Draw`](crate::world::Draw), which
//! the seed decides. This module holds the probes, so it is the one file
//! the rule's test does not read.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

use crate::world;

const PICKS: usize = 32;
const RUNS: usize = 8;

/// One run of seed `seed`: `PICKS` picks between two branches that are
/// always ready, by a `select!` biased or not.
fn picks(seed: u64, biased: bool) -> Vec<u8> {
    let picked: Rc<RefCell<Vec<u8>>> = Rc::default();
    let mut sim = world::sim(seed, 5);
    let kept = Rc::clone(&picked);
    sim.client("probe", async move {
        for _ in 0..PICKS {
            let pick = if biased {
                tokio::select! {
                    biased;
                    _ = async {} => 0,
                    _ = async {} => 1,
                }
            } else {
                tokio::select! {
                    _ = async {} => 0,
                    _ = async {} => 1,
                }
            };
            kept.borrow_mut().push(pick);
        }
        Ok(())
    });
    sim.run().expect("the probe runs");
    let picked = picked.borrow().clone();
    picked
}

/// The distinct pick sequences of `RUNS` runs of the same seed.
fn sequences(seed: u64, biased: bool) -> BTreeSet<Vec<u8>> {
    (0..RUNS).map(|_| picks(seed, biased)).collect()
}

#[test]
fn a_biased_select_gives_the_same_picks_for_the_same_seed() {
    let seen = sequences(7, true);
    assert_eq!(seen.len(), 1, "{seen:?}");
}

/// The probe of the 2026-11-29 spike, kept to be run by hand: without
/// `--cfg tokio_unstable` the same seed gives a different pick sequence
/// almost every run; with it, one.
#[test]
#[ignore = "a probe: cargo test -p meridian-sim -- --ignored --nocapture unbiased"]
fn an_unbiased_select_is_seeded_only_under_tokio_unstable() {
    let seen = sequences(7, false);
    eprintln!(
        "unbiased select!, seed 7, {RUNS} runs: {} distinct pick sequences (tokio_unstable: {})",
        seen.len(),
        cfg!(tokio_unstable)
    );
    if cfg!(tokio_unstable) {
        assert_eq!(seen.len(), 1, "{seen:?}");
    }
}

/// What breaks the rule in one source file: each unbiased `select!` and
/// each use of `tokio::sync::watch`, by line.
fn unseeded(name: &str, text: &str) -> Vec<String> {
    let select = concat!("select", "!");
    let watch = ["sync::", "watch"].concat();
    let line = |at: usize| text[..at].matches('\n').count() + 1;
    let mut broken = Vec::new();
    for (at, _) in text.match_indices(select) {
        // The macro's first item: `biased;` before the first branch.
        let head: String = text[at + select.len()..]
            .chars()
            .take(40)
            .filter(|c| !c.is_whitespace())
            .collect();
        if !(head.starts_with("{biased;") || head.starts_with("(biased;")) {
            broken.push(format!("{name}:{}: a select! that is not biased", line(at)));
        }
    }
    for (at, _) in text.match_indices(watch.as_str()) {
        broken.push(format!(
            "{name}:{}: tokio's watch wakes its waiters in an unseeded order",
            line(at)
        ));
    }
    broken
}

/// The rule: every `select!` in the models is biased, and none uses
/// `tokio::sync::watch`. Read from the crate's sources, this file apart.
#[test]
fn every_model_select_is_biased_and_none_uses_watch() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
    let mut broken = Vec::new();
    let mut read = 0;
    for entry in std::fs::read_dir(dir).expect("the crate's sources") {
        let path = entry.expect("a source file").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if !name.ends_with(".rs") || name == "seeding.rs" {
            continue;
        }
        read += 1;
        let text = std::fs::read_to_string(&path).expect("a readable source");
        broken.extend(unseeded(&name, &text));
    }
    assert!(read >= 5, "read {read} model sources");
    assert!(broken.is_empty(), "{broken:#?}");
}

#[test]
fn the_rule_finds_a_planted_unbiased_select_and_a_watch() {
    let planted = concat!(
        "tokio::select",
        "! {\n    biased;\n    _ = a => 0,\n}\n",
        "tokio::select",
        "! {\n    _ = a => 0,\n    _ = b => 1,\n}\n",
        "let (tx, rx) = tokio::sync::",
        "watch::channel(0);\n",
    );
    let broken = unseeded("planted.rs", planted);
    assert_eq!(
        broken,
        [
            "planted.rs:5: a select! that is not biased",
            "planted.rs:9: tokio's watch wakes its waiters in an unseeded order",
        ],
        "{broken:#?}"
    );
}
