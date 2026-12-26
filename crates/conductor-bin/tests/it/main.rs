//! The conductor's integration tests that want no database, as one binary:
//!
//! - `wiring`, which stands up its own world in-process: Dockerfile.rust's
//!   `test` stage, `run-tests -p meridian-conductor-bin --test it -- wiring::`;
//! - `broker`, against a broker: `make test-broker`;
//! - `end_to_end` and `outage`, against a running platform: `make demo`.
//!
//! A filter names the module with its `::`, so it matches only that module's
//! tests, and a module added here is named by a target or runs nowhere
//! (tools/check_test_targets.py).

mod broker;
mod end_to_end;
mod outage;
mod wiring;
