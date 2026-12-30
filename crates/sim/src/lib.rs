//! Simulation models of the failover protocols, for the architecture review
//! after v30 (item 102; the simulation plan of 2026-11-19, layer A).
//!
//! Each model is today's design written small, as turmoil hosts against
//! fakes of the database, the stream and the bus, with the choices the
//! defects of checkpoint 5 turned on kept as named variants beside it, so a
//! checker that finds nothing on today's design is shown to find the defect
//! where the design still had it. No production code is run here and none is
//! changed: that is layer B, behind the plan's seams.
//!
//! - [`f2`]: scenario 2, the F2 window -- a fence landing between a member's
//!   `refusing` check and the publish of a write of the lake's rows it
//!   hands on, until A2 (v32.2) ends the hand-on.
//! - [`groups`]: scenario 4, a writer-group raise and lower over the lake's
//!   one write-ahead stream, each group keeping its own place in it.
//! - [`moves`]: scenario 5, a partition's move between two databases with a
//!   crash at each step; and by the record, with keyed requests in flight.
//! - [`timeline`]: scenario 6, a database timeline change during a shard's
//!   takeover: the epoch fence and the write-ahead replay.
//!
//! The wire models, of the design contract 31 publishes (M2 and M5 on
//! meridian-design main; each model names the commit it read), each green
//! with its planted variants red, on a fake of M2's record ([`record`]):
//!
//! - [`token`]: the ownership token -- a stale holder's write is refused
//!   once a newer generation or epoch exists.
//! - [`noreplay`]: the publisher incarnation and its sequence -- within
//!   one incarnation no act recorded twice or out of order, and no write of
//!   an older incarnation recorded after a newer one's take.
//! - [`routing`]: "not the owner" -- a request is served only by its
//!   item's owner, with one re-route.
//!
//! The exhaustive `ownership` model (M2 7.3; roadmap v32 item 1), checked
//! by stateright over every interleaving within each scope's bounds, M2 as
//! written green but for its named readings, and each of M2 7.2's planted
//! variants red:
//!
//! - [`ownership`]: one owner per item, no stale write, no token twice, the
//!   shape order, nothing acknowledged lost, every move ended, the
//!   generation, reconcile, and no decision from a stale fold.
//!
//! [`seeding`] holds what a seed decides and the rule that keeps it so:
//! every select in a model is biased, and no model uses tokio's `watch`.
//!
//! Every model runs a fast tier of 32 seeds with the unit tests, and a
//! longer sweep (`SIM_SEEDS`, ignored by default) run by hand. Scenario 0 --
//! the same seed is the same run -- is a test of each.
//!
//! Everything here is compiled for this crate's tests only.

#![cfg(test)]

mod world;

mod f2;
mod groups;
mod moves;
mod seeding;
mod timeline;

mod noreplay;
mod ownership;
mod record;
mod routing;
mod token;
