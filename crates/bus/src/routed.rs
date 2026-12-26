//! The stores a sender's requests are routed to by an owner (M5 5.1): what
//! the conductor answers it of the owner map, and what its own reader needs
//! of it. One rule for both, so that neither names a store the other does
//! not.

use std::collections::BTreeSet;

use crate::bus_tables::{Request, REQUESTS};

/// The stores a request is routed to by an item of theirs, of those `sent`
/// admits.
pub fn routed_stores(sent: impl Fn(&Request) -> bool) -> BTreeSet<&'static str> {
    REQUESTS
        .iter()
        .filter(|request| request.routing_key != "none" && sent(request))
        .filter_map(|request| request.queue_group)
        .collect()
}

/// Those of the deployment's own component `name`, as the broker knows it:
/// `dashboard-1` is the dashboard's credential.
pub fn component_stores(name: &str) -> BTreeSet<&'static str> {
    let component = name
        .trim_end_matches(|c: char| c.is_ascii_digit())
        .trim_end_matches('-');
    routed_stores(|request| request.sender.contains(&component))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read off the contract's request rows, each component that asks a
    /// store by an owner and one that asks none.
    #[test]
    fn a_components_stores_are_those_its_request_rows_are_routed_to() {
        for (component, stores) in [
            ("analytics", &["lake"][..]),
            ("bor", &["bor", "lake"]),
            ("conductor", &["bor"]),
            ("dashboard", &["bor", "lake"]),
            ("dashboard-1", &["bor", "lake"]),
            ("instrument", &["lake"]),
            ("street", &[]),
        ] {
            assert!(
                component_stores(component).iter().eq(stores),
                "{component}: {:?}",
                component_stores(component)
            );
        }
        assert!(routed_stores(|_| true).iter().eq(&["bor", "lake"]));
    }
}
