//! The amendments of M2's text the readings were ruled to (decisions log
//! 2026-12-14), each a switch a run turns on.

/// An amendment of M2's text, as ruled for each reading (decisions log
/// 2026-12-14, "CONSENSUS ... on A1-A8"). Off by default until the design
/// text lands; on only where a run asks for it. A4 (takeovers per Lease
/// grant), A5 (reconcile by row state, epoch and group) and A6 (I1 and I2
/// excepted before a 6.4 raise) are not yet in the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Amend {
    /// A1: I9 holds after a restore writes g', and after a 6.4 raise at a
    /// head once raised under g'. (Its no-mint clause, no token answered
    /// and no compare-and-set won on a control timeline before its raise,
    /// is checked always: the record already does it.)
    I9AtRaisedHeads,
    /// A2: I5's clause is "no member at stale counts takes anything"; a
    /// cancel changes no seat and its holder serves until replaced.
    StaleCountsTakeNothing,
    /// A3: a lowering target is refused while a going group holds items.
    LoweringRefusedWhileHeld,
    /// A7: I8 accepts an item held unserved and named, only where a record
    /// commit was lost.
    HeldNamedWhereLost,
    /// A8: a member takes only its own group's seat, one seat per member
    /// (4.3 step 5), and an act reads only its own group's items.
    OwnGroupOnly,
}

impl Amend {
    pub const ALL: [Amend; 5] = [
        Amend::I9AtRaisedHeads,
        Amend::StaleCountsTakeNothing,
        Amend::LoweringRefusedWhileHeld,
        Amend::HeldNamedWhereLost,
        Amend::OwnGroupOnly,
    ];

    pub fn bit(self) -> u8 {
        1 << self as u8
    }

    /// Every amendment on.
    pub fn all() -> u8 {
        Self::ALL.iter().fold(0, |b, a| b | a.bit())
    }
}
