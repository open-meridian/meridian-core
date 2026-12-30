//! The launcher's binary, told to stop: heard from before its wait for its
//! lease, on one listener for as long as it runs.
//!
//! A check of the binary's source, because nothing nearer holds it: the
//! binary carries no tests of its own, and its run needs the cluster's API
//! server and a broker before it reaches the wait. What a member told to stop
//! does there -- holds nothing and ends, or lets a take finish and gives the
//! lease up -- is meridian-member's, tested there (`member/stopping_tests`).

const MAIN: &str = include_str!("main.rs");

fn squeezed(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A standby launcher told to stop takes no lease and ends (ruled
/// 2026-11-15). Unheard, it looked on through its termination grace, took
/// the lease its writer let go, and was ended holding it (CI 52657159698).
#[test]
fn a_launcher_standby_told_to_stop_takes_no_lease_and_ends() {
    let main = squeezed(MAIN);
    let (before, after) = main
        .split_once(
            "let Some(holding) = member.wait_to_write_unless(&bus, &mut told).await? else { \
             tracing::info!(\"stopping\"); return Ok(()); };",
        )
        .expect("its wait for its lease is one a stop ends, holding nothing");
    let listening = before
        .find("let mut told = meridian_member::stopping();")
        .expect("told to stop, heard before the wait");
    let bus = before.find("bus_from_env(").expect("its bus");
    assert!(listening < bus, "heard before its bus is made");
    // Each `shutdown()` is a new listener that has not heard a signal
    // already delivered: one after the take misses a stop that landed while
    // the launcher stood by.
    assert!(!main.contains("shutdown()"), "one listener, the first");
    assert!(
        !main.contains(".wait_to_write(&bus)"),
        "no wait a stop cannot end"
    );
    let (_, serving) = after
        .split_once("if ready.serving_on_unless(&bus, &mut told).await {")
        .expect("a stop heard since the take is kept while it waits to serve");
    let (waits, _) = serving
        .split_once("holding.release().await;")
        .expect("it lets its lease go");
    assert!(waits.contains("told.wait_for(|told| *told)"));
}
