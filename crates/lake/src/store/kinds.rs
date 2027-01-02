//! What kind of refusal a [`StoreError`] is to whoever tries its write again,
//! told by its variant and never by its words.

use super::StoreError;

impl StoreError {
    /// Whether it refuses a write for now, before it is looked up, by a
    /// retry-after that says nothing of it was recorded.
    pub(crate) fn is_for_now(&self) -> bool {
        matches!(
            self,
            StoreError::Held(_)
                | StoreError::Overloaded(_)
                | StoreError::NoneFree(_)
                | StoreError::RecordUnread(_)
                | StoreError::PastLockBudget(_)
        )
    }

    /// Whether it is refused for load, by either kind.
    pub(crate) fn is_for_load(&self) -> bool {
        matches!(self, StoreError::Overloaded(_) | StoreError::NoneFree(_))
    }

    /// `why`, of a read this refused: for want of a session still where it is
    /// ([`Self::NoneFree`]), and else of a database not read.
    pub(crate) fn said_as(&self, why: String) -> StoreError {
        match self {
            StoreError::NoneFree(_) => StoreError::NoneFree(why),
            _ => StoreError::Unavailable(why),
        }
    }

    /// Whether the write is routed again for as long as a move's hold lasts:
    /// held, refused for load but for want of a session
    /// ([`Self::NoneFree`]), or another group's.
    pub(crate) fn is_held(&self) -> bool {
        match self {
            StoreError::Held(_) | StoreError::Overloaded(_) | StoreError::NotOwned { .. } => true,
            StoreError::MayBeRecorded { refused, .. } => refused.is_held(),
            _ => false,
        }
    }
}
