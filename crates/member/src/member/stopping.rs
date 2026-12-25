//! What a store's writer does as it stops writing here (M5 5.5: letting a
//! seat go is a drain): the owner values it answers left first, so what is
//! addressed to its writer group from then on is its replacement's; what was
//! delivered already is answered by the tokens it holds. Then its fence.
//! `any` is passed on, or refused, last.

use meridian_bus::{read_after, Bus};

/// A writer no lease fences, told to stop: it commits nothing more
/// (`stop_committing`, every database's), and every write it receives is
/// handed on ([`Bus::stop_writing_here`]).
///
/// Its fence stops before the hand-on begins: a write of `any` between the
/// two is refused as a fenced one is, to be asked again, and never commits.
pub fn stop_writing(bus: &Bus, stop_committing: impl FnOnce()) {
    bus.leave_owners();
    stop_committing();
    bus.stop_writing_here(read_after::is_read);
}

/// A writer fenced while it serves on, told to stop: `any` refused before
/// its fence stops, so a request admitted meanwhile has its commit refused,
/// answered "ask again" as a refused one is (review-c5n5 F1).
pub(super) fn stop_fenced(bus: &Bus, stop_committing: impl FnOnce()) {
    bus.leave_owners();
    bus.refuse_from_here();
    stop_committing();
}

#[cfg(test)]
#[path = "stopping_tests.rs"]
mod tests;
