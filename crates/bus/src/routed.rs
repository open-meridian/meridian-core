//! The stores a sender's requests are routed to by an owner (M5 5.1): what
//! the conductor answers it of the owner map, and what its own reader needs
//! of it. One rule for both, so that neither names a store the other does
//! not.

use std::collections::BTreeSet;

use crate::bus_tables::{Request, REQUESTS};
use crate::sender::{component_of, release};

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
/// `dashboard-1` is the dashboard's credential, and so is
/// `<release>-dashboard` in this release ([`component_of`]).
pub fn component_stores(name: &str) -> BTreeSet<&'static str> {
    stores_in(name, release())
}

fn stores_in(name: &str, release: Option<&str>) -> BTreeSet<&'static str> {
    component_of(name, release).map_or_else(BTreeSet::new, |component| {
        routed_stores(|request| request.sender.contains(&component))
    })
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

    /// Each form of name reserved to a component (M5 3.4, step 2), the
    /// release's own among them: the stores it is answered the owner map of
    /// are its component's. Another release's is a plugin's name, and none.
    #[test]
    fn a_component_named_for_its_release_asks_the_same_stores() {
        let in_ours = |name: &str| stores_in(name, Some("meridian-runtime"));
        for component in crate::bus_tables::COMPONENTS {
            let stores = component_stores(component);
            for name in [
                component.to_string(),
                format!("{component}-1"),
                format!("meridian-runtime-{component}"),
            ] {
                assert_eq!(in_ours(&name), stores, "{name}");
            }
            let others = format!("other-{component}");
            assert!(in_ours(&others).is_empty(), "{others}");
        }
    }
}
