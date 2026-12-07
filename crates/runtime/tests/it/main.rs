//! The runtime's integration tests, as one binary.
//!
//! Each `tests/` file used to be its own binary, and each linked the whole
//! runtime and everything under it again: five copies in the gate's target
//! cache and five more in the image its test stage runs (ruling 354, keeping
//! the tests stage at least 2 GB under its 15 GB budget on CI). One binary
//! links it once; a module here is what a file was, and a target picks its
//! module by name:
//!
//! - `wiring`, which stands up its own world in-process: Dockerfile.rust's
//!   `test` stage, `run-tests -p meridian-runtime --test it -- wiring::`;
//! - `grants`, `waiting`, `preflight`, `probe`, `serving` and `scratch`, against Postgres:
//!   `make test-store`;
//! - `end_to_end` and `outage`, against a running platform: `make demo`.
//!
//! A filter names the module with its `::`, so it matches only that module's
//! tests, and a module added here is named by a target or runs nowhere, as a
//! new `tests/` file was (tools/check_test_targets.py).

mod database_rights;
mod end_to_end;
mod grants;
mod outage;
mod preflight;
mod probe;
mod scratch;
mod serving;
mod waiting;
mod wiring;

/// The workspace's binary `name`, where cargo builds it: beside the
/// directory this test's own executable is in (target/<profile>/deps/..),
/// as the tests image keeps them too. Each binary is a crate of its own, so
/// cargo gives this package's tests no path to it; the workspace's build
/// makes them all.
fn binary(name: &str) -> String {
    let test = std::env::current_exe().expect("this test's own path");
    let built = test
        .parent()
        .and_then(|deps| deps.parent())
        .map(|profile| profile.join(name))
        .expect("a test runs from target/<profile>/deps");
    assert!(
        built.is_file(),
        "{} is not built: build the workspace's binaries first (cargo build --workspace --bins)",
        built.display()
    );
    built.to_string_lossy().into_owned()
}
