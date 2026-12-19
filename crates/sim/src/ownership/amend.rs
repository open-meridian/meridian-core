//! The amendments of M2's text the readings were ruled to (decisions log
//! 2026-12-14), each a switch a run turns on.

/// An amendment of M2's text, as ruled for each reading (decisions log
/// 2026-12-14, "CONSENSUS ... on A1-A8"). Off by default until the design
/// text lands; on only where a run asks for it.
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
    /// A6: I1's third clause (the record's token at or above every head's)
    /// and I2's second (no member presents a token above the record's) hold
    /// while the record answers on the timeline its generation was raised
    /// on: excepted between a control-database timeline change and its
    /// raise, given A1's no-mint clause.
    I1I2BeforeRaise,
    /// A4: I5's bound is per Lease grant: every seat takeover follows a
    /// grant to its taker, none twice under one grant. With a lying Lease
    /// each take is its own grant (I1 to I3 are what hold there); with an
    /// honest one, takeovers are at most the grants, which follow only a
    /// lapse or a crash.
    TakeoversPerGrant,
    /// AbsentHeadNamed (decisions log 2026-12-18, "CONSENSUS"): 4.7 step
    /// 5's fourth bullet, by row state. An open row whose named head is
    /// absent while another database holds one is a mismatch, named, never
    /// re-made; a moving row's source must exist; an absent target passes.
    /// After N1 the model has no red without it (the test says so).
    AbsentHeadNamed,
    /// A5: 4.7 step 5 by row state. An item passes when no head is open
    /// anywhere but where the record names it; an open head there carries
    /// the row's group, and an epoch within the old generation not above
    /// the record's; a row with no open head passes, its heads let go or
    /// unopened. As written: exactly one open head, where the record names
    /// it.
    ReconcileByRowState,
    /// (a) of the decisions log 2026-12-19, "CONSENSUS: M2's cross-database
    /// act" (4.1, A8's paragraph; E3; 6.3): an act decides from its seat's
    /// items in the database of the head it commits on. Another database's
    /// item is read under section 5: a copy that database confirmed (raised
    /// and read under the token held) under rule 5's bound, what it can miss
    /// being 6.3's limit, not E2's. Widened the same day ("CONSENSUS: M2, an
    /// act needing a moved-in item its member has not opened"): an item the
    /// act needs that its member has not served (raised, or opened after a
    /// move or an abort; re-taken, 4.6; passed by reconcile) refuses the act
    /// `UNAVAILABLE`, naming the item and why, per needed item, not per
    /// seat. As written, an act decides from every item of its seat it
    /// holds, served or not.
    DecidesInItsDatabase,
}

impl Amend {
    pub const ALL: [Amend; 10] = [
        Amend::I9AtRaisedHeads,
        Amend::StaleCountsTakeNothing,
        Amend::LoweringRefusedWhileHeld,
        Amend::HeldNamedWhereLost,
        Amend::OwnGroupOnly,
        Amend::I1I2BeforeRaise,
        Amend::TakeoversPerGrant,
        Amend::AbsentHeadNamed,
        Amend::ReconcileByRowState,
        Amend::DecidesInItsDatabase,
    ];

    pub fn bit(self) -> u16 {
        1 << self as u16
    }

    /// Every amendment on.
    pub fn all() -> u16 {
        Self::ALL.iter().fold(0, |b, a| b | a.bit())
    }
}
