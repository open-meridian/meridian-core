//! The parity check (W6.9, W6.20, contract v17; the plan's "The parity
//! check, core's own"): every tab core draws for a plugin at `admin`, every
//! part of its Summary, every tab of the admin portal's view of it, and every
//! route under `/plugins/{instance}`, `/admin/plugins/{instance}`,
//! `/admin/holds` and `/terminal/plugins` names a plugin-area tool reaching
//! it, or its ruled exception. A tab or an action drawn later with neither
//! fails the build: restarting and moving a version, when they are built,
//! come with theirs. And no `/mcp` code can send what changes who holds
//! access.

use meridian_access::AccessLevel;
use meridian_domain::v1::{PluginReport, PluginSettingsRecord};
use meridian_pb::v1::{SettingDeclaration, SettingType};

use crate::tools::plugin_area::{Gate, PARITY, SPECS};

/// What PARITY says of `key`, as a tool's name or an exception; a key
/// ending `-*` stands for any of its kind.
fn reached(key: &str) -> Option<&'static str> {
    PARITY.iter().find_map(|(drawn, by)| {
        let matches = match drawn.strip_suffix('*') {
            Some(prefix) => key.starts_with(prefix),
            None => *drawn == key,
        };
        matches.then_some(*by)
    })
}

/// Each name PARITY gives is a tool of this module, or the entry says why
/// none: an exception.
fn names_a_tool_or_an_exception(by: &str) -> bool {
    let tools: Vec<&str> = SPECS.iter().map(|spec| spec.name).collect();
    let (named, exception) = match by.split_once("exception:") {
        Some((named, _)) => (named, true),
        None => (by, false),
    };
    let named: Vec<&str> = named
        .split([' ', ';'])
        .filter(|word| !word.is_empty())
        .collect();
    named.iter().all(|name| tools.contains(name)) && (exception || !named.is_empty())
}

/// A plugin with a table setting, at the edge, as the area draws it.
fn drawn() -> (PluginReport, PluginSettingsRecord) {
    let table = SettingDeclaration {
        name: "plan_code_links".into(),
        r#type: SettingType::Table as i32,
        label: "Plan-code links".into(),
        ..Default::default()
    };
    let record = PluginSettingsRecord {
        plugin_instance_id: "ops-1".into(),
        declared_settings: vec![table],
        ..Default::default()
    };
    let report = PluginReport {
        plugin_instance_id: "ops-1".into(),
        registered: true,
        ..Default::default()
    };
    (report, record)
}

#[test]
fn every_tab_and_part_core_draws_at_admin_names_its_tool_or_its_exception() {
    let (report, record) = drawn();
    let tables: Vec<(String, String)> = crate::admin::settings::tables(&record, false)
        .into_iter()
        .map(|t| (crate::admin::settings::table_key(t), t.label.clone()))
        .collect();
    assert!(!tables.is_empty(), "the check draws a table setting's tab");
    let mut drawn: Vec<String> = crate::area::tabs(Some(&report), AccessLevel::Admin, &tables)
        .into_iter()
        .filter(|tab| tab.drawn)
        .map(|tab| format!("tab {}", tab.key))
        .collect();
    drawn.extend(
        crate::admin::SUMMARY_PART_KEYS
            .iter()
            .map(|(key, _)| format!("part {key}")),
    );
    drawn.extend(
        crate::admin::view::tabs(true, Some(&record), false)
            .into_iter()
            .map(|tab| format!("view {}", tab.key)),
    );
    for key in &drawn {
        let by = reached(key).unwrap_or_else(|| {
            panic!(
                "{key} is drawn for a plugin and names no tool, nor a ruled exception, in PARITY"
            )
        });
        assert!(names_a_tool_or_an_exception(by), "{key}: {by:?}");
    }
}

/// The paths a source file routes, as `.route("...")` gives each.
fn routes(source: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = source;
    while let Some(at) = rest.find(".route(") {
        rest = &rest[at + ".route(".len()..];
        let trimmed = rest.trim_start();
        if let Some(quoted) = trimmed.strip_prefix('"') {
            if let Some(end) = quoted.find('"') {
                found.push(quoted[..end].to_string());
            }
        }
    }
    found
}

#[test]
fn every_route_of_a_plugins_area_its_holds_and_its_lifecycle_names_its_tool_or_its_exception() {
    let sources = [
        include_str!("../../../../dashboard-pages/src/web.rs"),
        include_str!("../../../../dashboard-admin/src/admin.rs"),
        include_str!("../../../../dashboard-admin/src/catalogue.rs"),
        include_str!("../../../../dashboard-admin/src/archive.rs"),
        include_str!("../../../../dashboard-admin/src/area.rs"),
        include_str!("../../../../dashboard-admin/src/plugins.rs"),
        include_str!("../../../../dashboard-admin/src/documentation.rs"),
        include_str!("../../../../dashboard-admin/src/registry.rs"),
        // Contract v27's wire, built in v28 (W8.18, W8.19).
        include_str!("../../../../dashboard-admin/src/registry/packs.rs"),
    ];
    let mut checked = 0;
    for path in sources.iter().flat_map(|source| routes(source)) {
        let ours = path.starts_with("/plugins/{instance}")
            || path.starts_with("/admin/plugins/")
            || path == "/admin/holds"
            || path.starts_with("/terminal/plugins")
            || path.starts_with("/terminal/packs");
        if !ours {
            continue;
        }
        checked += 1;
        let by = reached(&path).unwrap_or_else(|| {
            panic!("{path} is routed and names no tool, nor a ruled exception, in PARITY")
        });
        assert!(names_a_tool_or_an_exception(by), "{path}: {by:?}");
    }
    assert!(checked >= 10, "the routes were not found: {checked}");
}

#[test]
fn every_tool_parity_names_is_one_and_every_tool_is_named() {
    for (key, by) in PARITY {
        assert!(names_a_tool_or_an_exception(by), "{key}: {by:?}");
    }
    for spec in SPECS {
        assert!(
            PARITY
                .iter()
                .any(|(_, by)| by.split([' ', ';']).any(|word| word == spec.name)),
            "{} reaches nothing PARITY names",
            spec.name
        );
    }
    // v17's thirteen, v20's read of the accounts an instance may link, and
    // v25's retirement of a version (W8.15), read of a version's
    // documentation (W6.20) and the registries' seven (W8.10 to W8.12,
    // W5.19); v26's two; and v27's six for starter packs, built in v28
    // (W8.18, W8.19; spec/starter-packs, requirement 32).
    assert_eq!(SPECS.len(), 31, "the thirty-one approved tools");
}

/// Starter packs (W8.18, W8.19; spec/starter-packs, requirement 32): the
/// reads at the deployment admin's level, each act with a note,
/// preparable, at may not until loosened, as installing a plugin is.
#[test]
fn the_pack_tools_read_and_act_at_the_deployment_admins_level() {
    for (name, reads) in [
        ("list_registry_packs", true),
        ("read_registry_pack", true),
        ("read_pack", true),
        ("install_pack", false),
        ("update_pack", false),
        ("remove_pack", false),
    ] {
        let spec = SPECS.iter().find(|spec| spec.name == name).expect(name);
        assert_eq!(spec.reads(), reads, "{name}");
        assert_eq!(
            spec.area(),
            crate::tools::plugin_area::Area::Plugins(Gate::DeploymentAdmin),
            "{name}"
        );
        if !reads {
            let schema = (spec.input_schema)();
            assert!(
                schema["required"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|f| f == "note"),
                "{name}"
            );
            let full = format!("dashboard__{name}");
            assert!(
                crate::prepared::CORE_PREPARABLE.contains(&full.as_str()),
                "{name}"
            );
            assert_eq!(
                crate::prepared::levels::default_for(&full),
                crate::prepared::levels::Level::MayNot,
                "{name}"
            );
        }
    }
}

/// Contract v25 (W6.20, W6.26, W8.15): retiring a version is a deployment
/// admin's act with a note, preparable, at may not for agents by default.
#[test]
fn retiring_a_version_takes_a_note_is_preparable_and_may_not_by_default() {
    let spec = SPECS
        .iter()
        .find(|spec| spec.name == "retire_plugin_version")
        .expect("retire_plugin_version");
    assert!(!spec.reads());
    let schema = (spec.input_schema)();
    let required: Vec<&str> = schema["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(required, vec!["name", "version", "note"]);
    assert!(crate::prepared::CORE_PREPARABLE.contains(&"dashboard__retire_plugin_version"));
    assert_eq!(
        crate::prepared::levels::default_for("dashboard__retire_plugin_version"),
        crate::prepared::levels::Level::MayNot
    );
}

/// Contract v25: the registries' reads at the deployment admin's level, and
/// their acts each with a note, preparable, at may not until loosened.
#[test]
fn the_registries_tools_read_at_the_deployment_admins_level_and_act_at_may_not() {
    for (name, reads, gate) in [
        ("search_registry_plugins", true, Gate::DeploymentAdmin),
        ("read_registry_plugin", true, Gate::DeploymentAdmin),
        ("read_registries", true, Gate::DeploymentAdmin),
        ("install_plugin", false, Gate::DeploymentAdmin),
        ("update_plugin", false, Gate::AdminOrDeployment),
        ("acknowledge_pull", false, Gate::DeploymentAdmin),
        ("set_reports_plugin_usage", false, Gate::DeploymentAdmin),
    ] {
        let spec = SPECS.iter().find(|spec| spec.name == name).expect(name);
        assert_eq!(spec.reads(), reads, "{name}");
        assert_eq!(
            spec.area(),
            crate::tools::plugin_area::Area::Plugins(gate),
            "{name}"
        );
        if !reads {
            let schema = (spec.input_schema)();
            assert!(
                schema["required"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|f| f == "note"),
                "{name}"
            );
            let full = format!("dashboard__{name}");
            assert!(
                crate::prepared::CORE_PREPARABLE.contains(&full.as_str()),
                "{name}"
            );
            assert_eq!(
                crate::prepared::levels::default_for(&full),
                crate::prepared::levels::Level::MayNot,
                "{name}"
            );
        }
    }
}

/// What changes who holds access: no tool's (the ruling of 2026-10-01).
const ACCESS_CHANGES: [&str; 10] = [
    "define-user-group",
    "define-account-group",
    "define-access-group",
    "grant-permission",
    "revoke-permission",
    "DefineUserGroupRequest",
    "DefineAccountGroupRequest",
    "DefineAccessGroupRequest",
    "GrantPermissionRequest",
    "RevokePermissionRequest",
];

#[test]
fn no_tool_in_any_catalogue_sends_what_changes_who_holds_access() {
    // Every module /mcp calls through: core's tools, and the transport to a
    // plugin's.
    for (file, source) in [
        (
            "mcp.rs",
            include_str!("../../../../dashboard-mcp/src/mcp.rs"),
        ),
        (
            "tools.rs",
            include_str!("../../../../dashboard-admin/src/tools.rs"),
        ),
        (
            "tools/plugin_area.rs",
            include_str!("../../../../dashboard-admin/src/tools/plugin_area.rs"),
        ),
        (
            "tools/instruments.rs",
            include_str!("../../../../dashboard-admin/src/tools/instruments.rs"),
        ),
        (
            "tools/tickets.rs",
            include_str!("../../../../dashboard-admin/src/tools/tickets.rs"),
        ),
        (
            "tools/bounds.rs",
            include_str!("../../../../dashboard-admin/src/tools/bounds.rs"),
        ),
    ] {
        for named in ACCESS_CHANGES {
            assert!(!source.contains(named), "{file} names {named}");
        }
    }
    for spec in crate::tools::instruments::SPECS
        .iter()
        .chain(crate::tools::tickets::SPECS)
        .chain(SPECS)
    {
        for word in [
            "grant",
            "withdraw_permission",
            "access_group",
            "user_group",
            "permission",
        ] {
            assert!(!spec.name.contains(word), "{} names {word}", spec.name);
        }
    }
}

#[test]
fn a_secret_is_refused_by_name_and_the_instructions_say_both_exceptions() {
    let instructions = crate::mcp::INSTRUCTIONS;
    assert!(instructions.contains("no tool reads or takes a secret setting's value"));
    assert!(instructions.contains("no tool changes who holds access"));
    for spec in SPECS {
        let said = crate::tools::plugin_area::described(spec);
        assert!(
            said.contains("never") || said.contains("No tool"),
            "{}",
            spec.name
        );
    }
}

/// Item 30 (item 70; the CLI's follow-up, 2026-11-17): a launch read
/// through a tool says what the catalogue's JSON says of it, its shards,
/// its standby pod and its own storage's copy into its shared storage,
/// null where none was copied.
#[test]
fn a_launch_read_by_a_tool_says_its_pods_and_its_storage_copy_as_the_catalogue_does() {
    let copied = meridian_domain::v1::PluginLaunch {
        instance_id: "kraken-1".into(),
        shards: 2,
        standby: true,
        storage_copied: Some(meridian_domain::v1::PluginStorageCopied {
            instance_id: "kraken-1".into(),
            from_claim: "r-storage-kraken-1".into(),
            to_claim: "r-shared-storage-kraken-1".into(),
            at_ns: 1_790_380_800_000_000_000,
            launched_by: "local|ada".into(),
        }),
        ..Default::default()
    };
    let said = crate::tools::plugin_area::launch_json(&copied);
    assert_eq!(said["shards"], 2, "{said}");
    assert_eq!(said["standby"], true, "{said}");
    assert_eq!(
        said["storage_copied"],
        serde_json::json!({
            "from_claim": "r-storage-kraken-1",
            "to_claim": "r-shared-storage-kraken-1",
            "at_ns": 1_790_380_800_000_000_000_i64,
            "launched_by": "local|ada",
        }),
        "{said}"
    );
    let one = crate::tools::plugin_area::launch_json(&meridian_domain::v1::PluginLaunch::default());
    assert_eq!(one["storage_copied"], serde_json::Value::Null, "{one}");
    assert_eq!(one["shards"], 0, "{one}");
    assert_eq!(one["standby"], false, "{one}");
}
