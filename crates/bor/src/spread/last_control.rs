//! The last control sequence this member read, for the entries no
//! instruction governs (CTO batch 1226l, point 1). Nothing is decided on it.
//!
//! **What drops it: the generation of the seat's token.** Within one the
//! kept value is only ever raised, so a read that ends late never lowers it.
//! A control database restored to an earlier sequence is served at a later
//! generation of the ownership record, which a member's token has once it
//! has taken its seat again: what was read under an earlier one can be past
//! the sequence in force, and is not recorded.
//!
//! **What a read not answered costs.** One act its bound
//! ([`meridian_changes::as_read::ANSWERS_WITHIN`]); then no act asks again
//! for one lease duration, compared as each act is made.

use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct LastControl(Mutex<Kept>);

#[derive(Default)]
struct Kept {
    /// The generation it was read under, and the sequence.
    read: Option<(u32, u64)>,
    /// When the head was last asked for and not read, none read since.
    unread: Option<Instant>,
}

impl Kept {
    fn under(&self, generation: u32) -> Option<u64> {
        self.read
            .filter(|(held, _)| *held == generation)
            .map(|(_, sequence)| sequence)
    }
}

impl LastControl {
    /// The head read, asked for under `generation`.
    pub fn read(&self, generation: u32, sequence: u64) {
        let mut kept = self.0.lock().expect("unpoisoned");
        kept.unread = None;
        // Tokens are compared generation first, as this pair is.
        kept.read = kept.read.max(Some((generation, sequence)));
    }

    /// The head asked for and not read: the last this member read under
    /// `generation`, none where it has read none.
    pub fn unread(&self, generation: u32) -> Option<u64> {
        let mut kept = self.0.lock().expect("unpoisoned");
        kept.unread = Some(meridian_clock::steady_moment());
        kept.under(generation)
    }

    /// The last read under `generation`, where the head was not read less
    /// than `lease` ago: it is not asked for again yet.
    pub fn not_asked_again(&self, generation: u32, lease: Duration) -> Option<u64> {
        let kept = self.0.lock().expect("unpoisoned");
        kept.unread.filter(|since| since.elapsed() < lease)?;
        kept.under(generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(6);

    #[test]
    fn the_last_control_sequence_is_only_raised_and_none_is_kept_before_a_read() {
        let last = LastControl::default();
        assert_eq!(last.unread(0), None);
        assert_eq!(last.not_asked_again(0, LEASE), None, "asked again");
        last.read(0, 9);
        last.read(0, 7);
        assert_eq!(last.not_asked_again(0, LEASE), None, "read since");
        assert_eq!(last.unread(0), Some(9));
        assert_eq!(last.not_asked_again(0, LEASE), Some(9));
        assert_eq!(last.not_asked_again(0, Duration::ZERO), None, "lease over");
    }

    /// The control database restored to sequence 4, its record at the next
    /// generation: 9 is above the sequence in force and is never recorded.
    #[test]
    fn a_control_sequence_read_before_a_restore_is_not_kept_past_it() {
        let last = LastControl::default();
        last.read(0, 9);
        assert_eq!(last.unread(1), None, "none read since the restore");
        last.read(1, 4);
        // One asked for before the restore and answered after it.
        last.read(0, 9);
        assert_eq!(last.unread(1), Some(4));
    }
}
