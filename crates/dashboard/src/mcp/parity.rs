//! Parity: core's hand-kept tools against the contract's generated table
//! (G7c, pass 1 of the contract registry).
//!
//! The nine SPECS, CORE_PREPARABLE and the gates each area opens to keep
//! deciding; these tests hold each against what `core_tools` gives, at the
//! one commit where both are present.

use std::collections::BTreeSet;

use super::core_tools::{AREA_GATES, CORE_TOOLS};
use super::plugin_area::Gate;
use super::{Area, Spec};

/// Every area a tool can be in, each plugin gate its own.
const AREAS: [Area; 15] = [
    Area::Instruments,
    Area::Tickets,
    Area::Plugins(Gate::Anyone),
    Area::Plugins(Gate::Admin),
    Area::Plugins(Gate::AdminOrDeployment),
    Area::Plugins(Gate::DeploymentAdmin),
    Area::DataSources,
    Area::Prepared,
    Area::ServiceAccounts,
    Area::Accounts,
    Area::Trading,
    Area::AccountReads,
    Area::DataUse,
    Area::ProfessionalTest,
    Area::Resilience,
];

/// An area's name in the contract's tools table: its variant's, in kebab
/// case, a plugin gate after `plugins:`.
fn kebab(area: Area) -> &'static str {
    match area {
        Area::Instruments => "instruments",
        Area::Tickets => "tickets",
        Area::Plugins(Gate::Anyone) => "plugins:anyone",
        Area::Plugins(Gate::Admin) => "plugins:admin",
        Area::Plugins(Gate::AdminOrDeployment) => "plugins:admin-or-deployment",
        Area::Plugins(Gate::DeploymentAdmin) => "plugins:deployment-admin",
        Area::DataSources => "data-sources",
        Area::Prepared => "prepared",
        Area::ServiceAccounts => "service-accounts",
        Area::Accounts => "accounts",
        Area::Trading => "trading",
        Area::AccountReads => "account-reads",
        Area::DataUse => "data-use",
        Area::ProfessionalTest => "professional-test",
        Area::Resilience => "resilience",
    }
}

/// Who an area's gate opens its tools to, and at what level on a plugin:
/// the tools test's hand copy of `Area::open_to` (G5 F6).
fn gate(area: Area) -> (&'static [&'static str], Option<&'static str>) {
    const DEPLOYMENT: &[&str] = &["deployment-admin"];
    const EITHER: &[&str] = &["plugin-access", "deployment-admin"];
    match area {
        Area::Instruments
        | Area::DataSources
        | Area::Accounts
        | Area::DataUse
        | Area::Resilience
        | Area::Plugins(Gate::DeploymentAdmin) => (DEPLOYMENT, None),
        Area::Tickets
        | Area::Prepared
        | Area::ServiceAccounts
        | Area::AccountReads
        | Area::ProfessionalTest
        | Area::Plugins(Gate::Anyone) => (EITHER, Some("any")),
        Area::Trading | Area::Plugins(Gate::AdminOrDeployment) => (EITHER, Some("admin")),
        Area::Plugins(Gate::Admin) => (&["plugin-access"], Some("admin")),
    }
}

fn specs() -> impl Iterator<Item = &'static Spec> {
    super::instruments::SPECS
        .iter()
        .chain(super::tickets::SPECS)
        .chain(super::plugin_area::SPECS)
        .chain(super::data_sources::SPECS)
        .chain(super::prepared::SPECS)
        .chain(super::service_accounts::SPECS)
        .chain(super::book::SPECS)
        .chain(super::data_use::SPECS)
        .chain(super::resilience::SPECS)
}

/// A tool's table part, as compared: (name, page, area, opens_to, level,
/// read_only, preparable).
type Part = (
    &'static str,
    &'static str,
    &'static str,
    Vec<&'static str>,
    Option<&'static str>,
    bool,
    bool,
);

/// Core's tools (spec 6.2; G7's plan, section 5): each SPECS entry's name,
/// page (its area's `said()`), area (its kebab name), who its gate opens it
/// to and at what level, whether it only reads, and whether the hand
/// CORE_PREPARABLE names it, are its row of the generated CORE_TOOLS, both
/// ways.
#[test]
fn each_spec_is_its_generated_core_tool() {
    let served: BTreeSet<Part> = specs()
        .map(|spec| {
            let (opens_to, level) = gate(spec.area);
            (
                spec.name,
                spec.area.said(),
                kebab(spec.area),
                opens_to.to_vec(),
                level,
                spec.reads,
                crate::prepared::CORE_PREPARABLE
                    .contains(&format!("dashboard__{}", spec.name).as_str()),
            )
        })
        .collect();
    let generated: BTreeSet<Part> = CORE_TOOLS
        .iter()
        .map(|tool| {
            (
                tool.name,
                tool.page,
                tool.area,
                tool.opens_to.to_vec(),
                tool.level,
                tool.read_only,
                tool.preparable,
            )
        })
        .collect();
    assert_eq!(served.len(), specs().count(), "a tool served twice");
    assert_eq!(generated.len(), CORE_TOOLS.len(), "a tool generated twice");
    assert_eq!(
        served.difference(&generated).collect::<Vec<_>>(),
        Vec::<&Part>::new(),
        "served and not as CORE_TOOLS lists it"
    );
    assert_eq!(
        generated.difference(&served).collect::<Vec<_>>(),
        Vec::<&Part>::new(),
        "in CORE_TOOLS and not served so"
    );
}

/// The tools that can be prepared: the hand CORE_PREPARABLE, in contract
/// order, and the generated one, in name order, as sets. The order is the
/// one visible change when the agents page reads the generated one
/// (ruled 2026-11-30).
#[test]
fn the_hand_core_preparable_is_the_generated_one_as_a_set() {
    let hand: BTreeSet<&str> = crate::prepared::CORE_PREPARABLE.iter().copied().collect();
    let generated: BTreeSet<&str> = super::core_tools::CORE_PREPARABLE.iter().copied().collect();
    assert_eq!(
        hand.len(),
        crate::prepared::CORE_PREPARABLE.len(),
        "a hand name twice"
    );
    assert_eq!(hand, generated);
}

/// The areas' gates: each area's generated row is its page (`said()`) and
/// the gate the tools test keeps by hand, and every area has one row.
#[test]
fn each_areas_generated_gate_is_the_hand_one() {
    let hand: BTreeSet<(&str, &str, Vec<&str>, Option<&str>)> = AREAS
        .iter()
        .map(|area| {
            let (opens_to, level) = gate(*area);
            (kebab(*area), area.said(), opens_to.to_vec(), level)
        })
        .collect();
    let generated: BTreeSet<(&str, &str, Vec<&str>, Option<&str>)> = AREA_GATES
        .iter()
        .map(|row| (row.area, row.page, row.opens_to.to_vec(), row.level))
        .collect();
    assert_eq!(hand.len(), AREAS.len(), "two areas share a name");
    assert_eq!(generated.len(), AREA_GATES.len(), "an area generated twice");
    assert_eq!(hand, generated);
}
