//! A range a move let go, held unserved from its let-go until a row of it
//! opens (M2 4.2 step 5 and Abort; DL 2026-12-19, "an act needing a
//! moved-in item its member has not opened"): a write needing it is held
//! as through a move's switch, for the move's hold, then refused naming it.

use super::*;

impl PostgresStore {
    /// Hold `partition` unserved here as a move holds it, from its let-go
    /// until it opens ([`meridian_changes::moves::OPENED_NOT_YET`]).
    pub fn hold_moving(&self, partition: &str) {
        // For the move's moment: never the words of a range held on.
        self.fence.hold_one(
            partition,
            meridian_changes::not_served(partition, meridian_changes::moves::OPENED_NOT_YET),
        );
    }

    /// Whether this store's writer serves `item`: refused, in words naming
    /// it and why, where it holds it unserved
    /// ([`meridian_changes::Fence::serves`]).
    pub fn item_served(&self, item: &str) -> std::result::Result<(), String> {
        self.fence.serves(item)
    }

    /// What refuses a write to `range`, its row here let go by a move (M2
    /// 3.3; the review's C3): held, as through a move's switch -- in words
    /// naming it as not served, and why, where its move holds it unserved
    /// here; else as a range moving between databases.
    pub(crate) fn let_go_held(&self, range: &str) -> StoreError {
        StoreError::Held(self.fence.serves(range).err().unwrap_or_else(|| {
            format!("range {range} is moving between databases: ask again in a moment")
        }))
    }

    /// What holds a routed write of `range`, its group's in database
    /// `there` and not answered there yet (M5 5.3; M2 4.2 step 5).
    pub(crate) fn moving_between(&self, range: &str, there: u32) -> StoreError {
        StoreError::Held(format!(
            "range {range} is moving to the lake's database {there}: ask again in a moment"
        ))
    }
}
