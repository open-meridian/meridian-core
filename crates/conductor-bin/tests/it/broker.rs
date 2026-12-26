//! What the book's writer answers at its owner value, and where the
//! dashboard and a plugin's sidecar send what they ask of the book and of
//! the lake (M5 4.2, 5.1, 5.2, 5.5), on a real broker under the generated
//! grants. Here, not in each process's own crate, because this binary links
//! the book, the dashboard's admin part and the sidecar already, and each
//! test binary more is held twice by the gate's compile stage.
//!
//! Run by `make test-broker`, which starts the broker; no database. Each
//! runs alone (.config/nextest.toml): one's stand-in of a store would answer
//! what another asks of it.

#[path = "../../../member/tests/at_a_broker/as_the_runtime.rs"]
mod as_the_runtime;
#[path = "../../../member/tests/at_a_broker/asks_the_lake.rs"]
mod asks_the_lake;
mod book;
#[path = "../../../member/tests/at_a_broker/by_the_conductor.rs"]
mod by_the_conductor;
mod dashboard;
mod sidecar;
#[path = "../../../member/tests/at_a_broker/what_answers.rs"]
mod what_answers;
