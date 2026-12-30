//! The stores a plugin's requests are routed to by an owner (M5 5.1), by
//! the roles that may send them: the same rule for the conductor, which
//! answers it that much of the owner map, and for its sidecar, which needs
//! it.

use std::collections::BTreeSet;

use crate::broker_tables::TOPICS;

/// The stores an instance of `roles` sends a routed request to: its roles'
/// own rows, and those every sidecar holds.
pub fn role_stores(roles: &[String]) -> BTreeSet<&'static str> {
    meridian_bus::routed::routed_stores(|request| {
        TOPICS.iter().any(|row| {
            row.topic == request.topic
                && row
                    .publisher
                    .iter()
                    .any(|who| *who == "sidecar" || roles.iter().any(|role| role == who))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One whose rows name the book, one whose rows don't, both at once, and
    /// none: every sidecar reads the lake.
    #[test]
    fn an_instances_stores_are_its_roles_and_every_sidecars() {
        for (roles, stores) in [
            (&["oms"][..], &["bor", "lake"][..]),
            (&["connectivity"], &["bor", "lake"]),
            (&["signal"], &["lake"]),
            (&["signal", "oms"], &["bor", "lake"]),
            (&[], &["lake"]),
        ] {
            let held: Vec<String> = roles.iter().map(|role| role.to_string()).collect();
            assert!(
                role_stores(&held).iter().eq(stores),
                "{roles:?}: {:?}",
                role_stores(&held)
            );
        }
    }
}
