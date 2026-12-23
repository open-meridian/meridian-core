//! A writer's look at the database's timeline (M2 4.6): what its tests make
//! it know its database by.

use super::*;

impl PostgresStore {
    /// What this writer knows its database by, made `identity`: what a
    /// failover leaves it holding (tests).
    #[doc(hidden)]
    pub fn known_by(&self, identity: &str) {
        let _alone = self.watch.alone();
        self.watch.settled(identity);
        self.fence.known_by(identity);
    }

    /// Hold the record's answer to a take before its raise here: nothing is
    /// held yet.
    pub fn hold_taken(&self, _by: &meridian_changes::TookOver) {}
}
