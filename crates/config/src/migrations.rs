//! The configuration store's migration history.
//!
//! Written from the first commit, because the argument against the conductor
//! holding a store was that nobody would write its migrations. Same shape as
//! the street store's: [`apply`](crate::PostgresStore::migrate) runs once per
//! release from `meridian-conductor migrate`, and starting only verifies.
//!
//! The history table is `config_schema_migration`, not the street store's
//! `schema_migration`, because a deployment may put both stores in one schema.

use postgres::Transaction;

use crate::store::{Result, StoreError};

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
    /// What the migration writes that needs the deployment's time
    /// (decisions/024): a gap record it owes the past (decisions/031), stamped
    /// at the moment it ran. In the same transaction as `sql`.
    pub then: Option<fn(&mut Transaction<'_>, i64) -> Result<()>>,
}

/// In order, and never reordered or edited after release: the record of what
/// ran names a version, and editing one makes that record a lie.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "config",
        sql: include_str!("../migrations/0001_config.sql"),
        then: None,
    },
    Migration {
        version: 2,
        name: "plugin_roles",
        sql: include_str!("../migrations/0002_plugin_roles.sql"),
        then: None,
    },
    Migration {
        version: 3,
        name: "plugin_catalogue",
        sql: include_str!("../migrations/0003_plugin_catalogue.sql"),
        then: None,
    },
    Migration {
        version: 4,
        name: "plugin_launch_live",
        sql: include_str!("../migrations/0004_plugin_launch_live.sql"),
        then: None,
    },
    Migration {
        version: 5,
        name: "plugin_settings",
        sql: include_str!("../migrations/0005_plugin_settings.sql"),
        then: None,
    },
    Migration {
        version: 6,
        name: "setting_declaration_whole",
        sql: include_str!("../migrations/0006_setting_declaration_whole.sql"),
        then: None,
    },
    Migration {
        version: 7,
        name: "access_is_read_or_write",
        sql: include_str!("../migrations/0007_access_is_read_or_write.sql"),
        then: None,
    },
    Migration {
        version: 8,
        name: "account_attributes",
        sql: include_str!("../migrations/0008_account_attributes.sql"),
        then: None,
    },
    Migration {
        version: 9,
        name: "a_plugin_has_admins",
        sql: include_str!("../migrations/0009_a_plugin_has_admins.sql"),
        then: None,
    },
    Migration {
        version: 10,
        name: "plugin_declaration",
        sql: include_str!("../migrations/0010_plugin_declaration.sql"),
        then: None,
    },
    Migration {
        version: 11,
        name: "each_setting_change_its_own_record",
        sql: include_str!("../migrations/0011_each_setting_change_its_own_record.sql"),
        then: Some(settings_not_known_before),
    },
    Migration {
        version: 12,
        name: "a_secret_settings_earlier_values_redacted",
        sql: include_str!("../migrations/0012_a_secret_settings_earlier_values_redacted.sql"),
        then: Some(secret_settings_redacted),
    },
    Migration {
        version: 13,
        name: "access_is_granted_per_role",
        sql: include_str!("../migrations/0013_access_is_granted_per_role.sql"),
        then: Some(access_per_role),
    },
    Migration {
        version: 14,
        name: "an_edge_plugins_older_records_move_to_the_archive",
        sql: include_str!(
            "../migrations/0014_an_edge_plugins_older_records_move_to_the_archive.sql"
        ),
        then: None,
    },
    Migration {
        version: 15,
        name: "cores_plugin_area_is_at_parity_on_the_mcp",
        sql: include_str!("../migrations/0015_cores_plugin_area_is_at_parity_on_the_mcp.sql"),
        then: Some(launches_not_known),
    },
    Migration {
        version: 16,
        name: "the_lake_prices_the_book",
        sql: include_str!("../migrations/0016_the_lake_prices_the_book.sql"),
        then: None,
    },
    Migration {
        version: 17,
        name: "an_agents_prepared_change",
        sql: include_str!("../migrations/0017_an_agents_prepared_change.sql"),
        then: Some(contract_v20),
    },
    Migration {
        version: 18,
        name: "a_connectivity_plugin_reaches_its_ems",
        sql: include_str!("../migrations/0018_a_connectivity_plugin_reaches_its_ems.sql"),
        then: Some(contract_v22),
    },
    Migration {
        version: 19,
        name: "identifier_usage_is_reported",
        sql: include_str!("../migrations/0019_identifier_usage_is_reported.sql"),
        then: None,
    },
    Migration {
        version: 20,
        name: "plugins_are_shared_and_documented",
        sql: include_str!("../migrations/0020_plugins_are_shared_and_documented.sql"),
        then: None,
    },
    Migration {
        version: 21,
        name: "the_deployments_time_zone",
        sql: include_str!("../migrations/0021_the_deployments_time_zone.sql"),
        then: None,
    },
    Migration {
        version: 22,
        name: "pulls_reach_a_bundle",
        sql: include_str!("../migrations/0022_pulls_reach_a_bundle.sql"),
        then: None,
    },
    Migration {
        version: 23,
        name: "model_routing",
        sql: include_str!("../migrations/0023_model_routing.sql"),
        then: None,
    },
    Migration {
        version: 24,
        name: "fx_pivot_currencies",
        sql: include_str!("../migrations/0024_fx_pivot_currencies.sql"),
        then: None,
    },
    Migration {
        version: 25,
        name: "deployment_settings",
        sql: include_str!("../migrations/0025_deployment_settings.sql"),
        then: None,
    },
    Migration {
        version: 26,
        name: "starter_packs",
        sql: include_str!("../migrations/0026_starter_packs.sql"),
        then: None,
    },
    Migration {
        version: 27,
        name: "pack_jobs",
        sql: include_str!("../migrations/0027_pack_jobs.sql"),
        then: None,
    },
    Migration {
        version: 28,
        name: "change_log",
        sql: include_str!("../migrations/0028_change_log.sql"),
        then: None,
    },
    Migration {
        version: 29,
        name: "writer_took_over",
        sql: include_str!("../migrations/0029_writer_took_over.sql"),
        then: None,
    },
    Migration {
        version: 30,
        name: "append_only_records",
        sql: include_str!("../migrations/0030_append_only_records.sql"),
        then: None,
    },
    Migration {
        version: 31,
        name: "launch_limits",
        sql: include_str!("../migrations/0031_launch_limits.sql"),
        then: None,
    },
    Migration {
        version: 32,
        name: "launch_shards",
        sql: include_str!("../migrations/0032_launch_shards.sql"),
        then: None,
    },
    Migration {
        version: 33,
        name: "plugin_storage_copied",
        sql: include_str!("../migrations/0033_plugin_storage_copied.sql"),
        then: None,
    },
    Migration {
        version: 34,
        name: "launch_ran_shared",
        sql: include_str!("../migrations/0034_launch_ran_shared.sql"),
        then: None,
    },
    Migration {
        version: 35,
        name: "each_group_change_its_own_record",
        sql: include_str!("../migrations/0035_each_group_change_its_own_record.sql"),
        then: Some(groups_held_when_records_began),
    },
    Migration {
        version: 36,
        name: "ownership",
        sql: include_str!("../migrations/0036_ownership.sql"),
        then: None,
    },
    Migration {
        version: 37,
        name: "plugin_install_jobs",
        sql: include_str!("../migrations/0037_plugin_install_jobs.sql"),
        then: None,
    },
    Migration {
        version: 38,
        name: "ownership_read_back",
        sql: include_str!("../migrations/0038_ownership_read_back.sql"),
        then: None,
    },
    Migration {
        version: 39,
        name: "ownership_seats",
        sql: include_str!("../migrations/0039_ownership_seats.sql"),
        then: None,
    },
    // Each takeover a token's (M2 3.1, 2.4, 6.4; review-b1-pr2 A-F1).
    Migration {
        version: 40,
        name: "takeover_token",
        sql: include_str!("../migrations/0040_takeover_token.sql"),
        then: None,
    },
    // The record's items (M2 2.2, 2.3, 2.5; v32 item 1).
    Migration {
        version: 41,
        name: "ownership_items_and_accounts",
        sql: include_str!("../migrations/0041_ownership_items_and_accounts.sql"),
        then: None,
    },
    // The seed's fixes and a take answering its group's items (M2 2.3,
    // 2.4, 2.5, 4.1 steps 1-2; v32 item 1, part 3a).
    Migration {
        version: 42,
        name: "ownership_item_tokens",
        sql: include_str!("../migrations/0042_ownership_item_tokens.sql"),
        then: None,
    },
    // A move's compare-and-sets and a new item's assignment, each the
    // mover's alone (M2 4.2 steps 1 and 4, Abort, 10.7; v32 item 1, part 4).
    Migration {
        version: 43,
        name: "ownership_moves",
        sql: include_str!("../migrations/0043_ownership_moves.sql"),
        then: None,
    },
    // The control database's identity a 6.4 raise answered, written by the
    // server (M2 6.4, 10.3; DL 2026-12-21, P1's floor read).
    Migration {
        version: 44,
        name: "ownership_answered_identity",
        sql: include_str!("../migrations/0044_ownership_answered_identity.sql"),
        then: None,
    },
    // The sequence an item's last move closed at, on its row, written by
    // the record's switch (M2 2.2, 4.2 step 4).
    Migration {
        version: 45,
        name: "ownership_closed_sequence",
        sql: include_str!("../migrations/0045_ownership_closed_sequence.sql"),
        then: None,
    },
    // An item's own epoch, answered beside its token (M2 2.3, 4.2 step 5).
    Migration {
        version: 46,
        name: "ownership_item_epoch",
        sql: include_str!("../migrations/0046_ownership_item_epoch.sql"),
        then: None,
    },
    // A range its store split, split in the record too (M2 2.2, `parent`;
    // rows PR 1b).
    Migration {
        version: 47,
        name: "ownership_split",
        sql: include_str!("../migrations/0047_ownership_split.sql"),
        then: None,
    },
    // An item's last switch, read by the item (M2 4.2 step 5), and an
    // account's move naming the newest change its request read (4.5; rows
    // PR 1c).
    Migration {
        version: 48,
        name: "ownership_last_switch",
        sql: include_str!("../migrations/0048_ownership_last_switch.sql"),
        then: None,
    },
    Migration {
        version: 49,
        name: "ownership_map",
        sql: include_str!("../migrations/0049_ownership_map.sql"),
        then: None,
    },
    Migration {
        version: 50,
        name: "entitlements_by_instance",
        sql: include_str!("../migrations/0050_entitlements_by_instance.sql"),
        then: None,
    },
    // The owner map past a lowered count of writer groups (CTO batch
    // 1226d): a row is answered its store's count too, and the seats are
    // read beside it, so the map names the group that writes the row.
    Migration {
        version: 51,
        name: "ownership_map_placed",
        sql: include_str!("../migrations/0051_ownership_map_placed.sql"),
        then: None,
    },
];

/// Migration 35 (decision 47, decisions/031): each user group and account
/// group with no record at all given one backfilled record (kind 3), the
/// group as it stood, who made it not known, at `at_ns`, the moment it ran.
/// A group with any record is left as it is. Kind 3 is this run's alone: a
/// group the release before defined or changed while the upgrade ran is
/// found by the conductor as it starts to write
/// ([`crate::PostgresStore::backfill_group_records`]), kind 4.
pub fn groups_held_when_records_began(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    use crate::groups::{
        described_account_group, described_user_group, GroupChangeKind, GroupKind,
        HELD_WHEN_RECORDS_BEGAN,
    };
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    let mut held: Vec<(GroupKind, String, String)> = tx
        .query(
            "SELECT user_group_id, name, directory_groups, logins FROM config_user_group g
              WHERE NOT EXISTS (SELECT 1 FROM config_group_change c
                                 WHERE c.group_kind = 1 AND c.group_id = g.user_group_id)
              ORDER BY user_group_id",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            let group = meridian_domain::v1::UserGroup {
                user_group_id: row.get(0),
                name: row.get(1),
                directory_groups: row.get(2),
                logins: row.get(3),
            };
            (
                GroupKind::User,
                group.user_group_id.clone(),
                described_user_group(&group),
            )
        })
        .collect();
    held.extend(
        tx.query(
            "SELECT account_group_id, name, account_ids, built_in FROM config_account_group g
              WHERE NOT EXISTS (SELECT 1 FROM config_group_change c
                                 WHERE c.group_kind = 2 AND c.group_id = g.account_group_id)
              ORDER BY account_group_id",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            let group = meridian_domain::v1::AccountGroup {
                account_group_id: row.get(0),
                name: row.get(1),
                account_ids: row.get(2),
                built_in: row.get(3),
            };
            (
                GroupKind::Account,
                group.account_group_id.clone(),
                described_account_group(&group),
            )
        }),
    );
    for (group, id, became) in held {
        tx.execute(
            "INSERT INTO config_group_change
                    (group_kind, group_id, kind, became, changed_at_ns, backfilled, note)
             VALUES ($1, $2, $3, $4, $5, true, $6)
             ON CONFLICT (group_kind, group_id) WHERE kind = 3 DO NOTHING",
            &[
                &group.code(),
                &id,
                &GroupChangeKind::HeldWhenRecordsBegan.code(),
                &became,
                &at_ns,
                &HELD_WHEN_RECORDS_BEGAN,
            ],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// Migration 18 (contract v22; W11.21, decisions/031): each instance holding
/// `connectivity` the store knows -- reported, or launched -- recorded as
/// withdrawn and unlinked at the upgrade, for no person, its record naming
/// no link before. An instance recorded already is left as it is, so it
/// runs once.
fn contract_v22(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    use prost::Message;
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    let instances = tx
        .query(
            "SELECT plugin_instance_id FROM config_known_plugin
              WHERE 'connectivity' = ANY(roles) OR 'ccm' = ANY(roles)
             UNION
             SELECT instance_id FROM config_plugin_launch
              WHERE 'connectivity' = ANY(roles) OR 'ccm' = ANY(roles)
             EXCEPT
             SELECT connectivity_instance_id FROM config_connectivity_link_change
             ORDER BY 1",
            &[],
        )
        .map_err(unavailable)?;
    for row in instances {
        let instance: String = row.get(0);
        let link = meridian_pb::v1::ConnectivityLink {
            connectivity_instance_id: instance.clone(),
            ..Default::default()
        }
        .encode_to_vec();
        tx.execute(
            "INSERT INTO config_connectivity_link (connectivity_instance_id, link)
             VALUES ($1, $2) ON CONFLICT DO NOTHING",
            &[&instance, &link],
        )
        .map_err(unavailable)?;
        tx.execute(
            "INSERT INTO config_connectivity_link_change
                    (connectivity_instance_id, to_link, changed_at_ns, note)
             VALUES ($1, $2, $3, $4)",
            &[
                &instance,
                &link,
                &at_ns,
                &crate::connectivity::AT_THE_UPGRADE,
            ],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// The note on each grant the upgrade made (W6.30, decisions/031).
pub const GRANTED_AT_THE_UPGRADE: &str = "granted at the upgrade to contract v20, for no person:      the accounts this instance's links named then, so no link standing before v20 is refused";

/// The note on each access group the role rename rewrote.
pub const RENAMED_AT_V20: &str = "the one-time rename at the upgrade to contract v20, for no      person: dgm became data, ccm connectivity and match confirmation";

/// Migration 17 (contract v20): each instance granted the accounts its links
/// name, and the three renamed roles rewritten wherever the store keeps a
/// role, each its own record, all at `at_ns`, the moment it ran.
fn contract_v20(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    grant_what_links_name(tx, at_ns)?;
    rename_roles(tx, at_ns)?;
    Ok(())
}

/// W6.30's backfill: every account a standing link names granted to the
/// link's instance, one record per instance naming the accounts. An instance
/// already granted any is left as it is, so it runs once.
fn grant_what_links_name(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    let linked = tx
        .query(
            "SELECT plugin_instance_id, array_agg(DISTINCT account_id ORDER BY account_id)
               FROM config_external_account_link
              WHERE plugin_instance_id NOT IN
                    (SELECT plugin_instance_id FROM config_linkable_accounts_change)
              GROUP BY plugin_instance_id ORDER BY plugin_instance_id",
            &[],
        )
        .map_err(unavailable)?;
    for row in linked {
        let (instance, accounts): (String, Vec<String>) = (row.get(0), row.get(1));
        for account in &accounts {
            tx.execute(
                "INSERT INTO config_linkable_account (plugin_instance_id, account_id)
                 VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&instance, account],
            )
            .map_err(unavailable)?;
        }
        tx.execute(
            "INSERT INTO config_linkable_accounts_change
                    (plugin_instance_id, granted, changed_at_ns, note)
             VALUES ($1, $2, $3, $4)",
            &[&instance, &accounts, &at_ns, &GRANTED_AT_THE_UPGRADE],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// The three roles renamed at contract v20 (the product owner, 2026-10-10:
/// plans/an-agents-prepared-change-waits-for-the-person, "Three roles
/// renamed"), each old code name and the name it became: what the one-time
/// rename below rewrites.
const RENAMED_ROLES: [(&str, &str); 3] = [
    ("ccm", "connectivity"),
    ("dgm", "data"),
    ("match", "confirmation"),
];

/// The one-time rename (contract v20): each launch, version and plugin's
/// report naming a renamed role, each access group with an entry naming one,
/// and each standing hold on one, rewritten to the new name, each its own
/// record ([`RENAMED_AT_V20`]). Only the old names are read, so it is
/// idempotent.
pub fn rename_roles(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    for (old, new) in RENAMED_ROLES {
        for (what, table, key) in [
            ("launch", "config_plugin_launch", "launch_id::text"),
            ("version", "config_plugin_version", "name || ' ' || version"),
            ("known plugin", "config_known_plugin", "plugin_instance_id"),
        ] {
            let renamed = tx
                .query(
                    &format!(
                        "UPDATE {table} SET roles = array_replace(roles, $1, $2)
                          WHERE $1 = ANY(roles) RETURNING {key}"
                    ),
                    &[&old, &new],
                )
                .map_err(unavailable)?;
            for row in renamed {
                let which: String = row.get(0);
                tx.execute(
                    "INSERT INTO config_role_rename (what, which, from_role, to_role, renamed_at_ns)
                     VALUES ($1, $2, $3, $4, $5)",
                    &[&what, &which, &old, &new, &at_ns],
                )
                .map_err(unavailable)?;
            }
        }

        // Each access group with an entry on the old name: one record, what
        // it was and what it became.
        let groups: Vec<String> = tx
            .query(
                "SELECT DISTINCT access_group_id FROM config_access_entry WHERE role = $1
                  ORDER BY access_group_id",
                &[&old],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for group in groups {
            let was = crate::postgres::read_access_group(tx, &group)?;
            tx.execute(
                "UPDATE config_access_entry SET role = $2 WHERE access_group_id = $3 AND role = $1",
                &[&old, &new, &group],
            )
            .map_err(unavailable)?;
            let became = crate::postgres::read_access_group(tx, &group)?;
            let record = crate::store::AccessChangeRecord {
                access_group_id: group.clone(),
                kind: crate::store::AccessChangeKind::Rewritten,
                was: was
                    .as_ref()
                    .map(crate::store::described_group)
                    .unwrap_or_default(),
                became: became
                    .as_ref()
                    .map(crate::store::described_group)
                    .unwrap_or_default(),
                permission_id: String::new(),
                by: String::new(),
                delegation: String::new(),
                at_ns,
                note: RENAMED_AT_V20.to_string(),
            };
            crate::postgres::insert_access_change(tx, &record)?;
            tx.execute(
                "INSERT INTO config_role_rename (what, which, from_role, to_role, renamed_at_ns)
                 VALUES ('access group', $1, $2, $3, $4)",
                &[&group, &old, &new, &at_ns],
            )
            .map_err(unavailable)?;
        }

        // A standing hold on the old name: cleared there and set on the new,
        // two records, the days and write-once as they stood.
        let standing = tx
            .query_opt(
                "SELECT days, write_once FROM config_hold_change WHERE role = $1
                  ORDER BY change_id DESC LIMIT 1",
                &[&old],
            )
            .map_err(unavailable)?;
        if let Some(row) = standing {
            let (days, write_once): (i32, bool) = (row.get(0), row.get(1));
            if days > 0 {
                for (role, days) in [(old, 0), (new, days)] {
                    tx.execute(
                        "INSERT INTO config_hold_change
                                (role, days, write_once, changed_at_ns, note)
                         VALUES ($1, $2, $3, $4, $5)",
                        &[&role, &days, &write_once, &at_ns, &RENAMED_AT_V20],
                    )
                    .map_err(unavailable)?;
                }
                tx.execute(
                    "INSERT INTO config_role_rename (what, which, from_role, to_role, renamed_at_ns)
                     VALUES ('hold', $1, $1, $2, $3)",
                    &[&old, &new, &at_ns],
                )
                .map_err(unavailable)?;
            }
        }
    }
    Ok(())
}

/// Migration 15's gap records (contract v17, decisions/031 point 4): for
/// every launch, and every stop by a person, recorded before it, the
/// delegation and client it was made through are not known, said at `at_ns`,
/// the moment the migration ran, by the deployment's clock.
pub fn launches_not_known(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    for (act, which) in [(1_i16, "true"), (2_i16, "state = 2 AND stopped_by <> ''")] {
        tx.execute(
            &format!(
                "INSERT INTO config_plugin_launch_gap
                        (launch_id, instance_id, launched_at_ns, act, noted_at_ns, note)
                 SELECT launch_id, instance_id, launched_at_ns, $1, $2, $3
                   FROM config_plugin_launch
                  WHERE {which}
                 ON CONFLICT (launch_id, act) DO NOTHING"
            ),
            &[&act, &at_ns, &crate::store::LAUNCH_THROUGH_NOT_KNOWN],
        )
        .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
    }
    Ok(())
}

/// Migration 13 (contract v15): each access group's gap record, then the
/// one-time rewrite of the entries naming no role, each group it rewrote its
/// own record, all at `at_ns`, the moment it ran.
fn access_per_role(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    access_not_known_before(tx, at_ns)?;
    rewrite_entries_to_name_their_role(tx, at_ns)?;
    Ok(())
}

/// One gap record per access group (decisions/031, point 4): its history --
/// its entries, and the permissions to it -- is not known before `at_ns`. A
/// group given one already is left as it is.
fn access_not_known_before(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO config_access_change (access_group_id, kind, changed_at_ns, note)
         SELECT access_group_id, 6, $1::bigint, $2::text
           FROM config_access_group grp
          WHERE NOT EXISTS (SELECT 1 FROM config_access_change gap
                             WHERE gap.access_group_id = grp.access_group_id AND gap.kind = 6)
          ORDER BY access_group_id",
        &[&at_ns, &crate::store::ACCESS_NOT_KNOWN_BEFORE],
    )
    .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
    Ok(())
}

/// The one-time rewrite (W6.7; the spec's requirement 27, the plan's Q3):
/// every entry naming no role whose plugin holds exactly one -- as its
/// sidecar last reported, or where none has, as its latest launch said --
/// is rewritten to name it, and each access group rewritten is recorded,
/// what it was and what it became, by no person. Only entries naming no role
/// are read, so it is idempotent: run again, it changes nothing. Returns the
/// groups it rewrote.
pub fn rewrite_entries_to_name_their_role(
    tx: &mut Transaction<'_>,
    at_ns: i64,
) -> Result<Vec<String>> {
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    let reported: std::collections::BTreeMap<String, Vec<String>> = tx
        .query(
            "SELECT plugin_instance_id, roles FROM config_known_plugin",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let launched: std::collections::BTreeMap<String, Vec<String>> = tx
        .query(
            "SELECT DISTINCT ON (instance_id) instance_id, roles FROM config_plugin_launch
              ORDER BY instance_id, launch_id DESC",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let groups: Vec<String> = tx
        .query(
            "SELECT DISTINCT access_group_id FROM config_access_entry WHERE role = ''
              ORDER BY access_group_id",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let mut rewritten = Vec::new();
    for group in groups {
        let entries: Vec<(i32, String, i16, String)> = tx
            .query(
                "SELECT position, plugin_instance_id, level, role FROM config_access_entry
                  WHERE access_group_id = $1 ORDER BY position",
                &[&group],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
            .collect();
        let name: String = tx
            .query_one(
                "SELECT name FROM config_access_group WHERE access_group_id = $1",
                &[&group],
            )
            .map_err(unavailable)?
            .get(0);
        let as_group = |entries: &[(i32, String, i16, String)]| meridian_domain::v1::AccessGroup {
            access_group_id: group.clone(),
            name: name.clone(),
            entries: entries
                .iter()
                .map(
                    |(_, plugin, level, role)| meridian_domain::v1::AccessEntry {
                        plugin_instance_id: plugin.clone(),
                        level: i32::from(*level),
                        role: role.clone(),
                    },
                )
                .collect(),
            built_in: false,
        };
        let was = as_group(&entries);
        let mut became = entries.clone();
        let mut changed = false;
        for (position, plugin, _, role) in &mut became {
            if !role.is_empty() {
                continue;
            }
            let Some(one) = crate::store::the_one_role(
                reported.get(plugin.as_str()).map(Vec::as_slice),
                launched.get(plugin.as_str()).map(Vec::as_slice),
            ) else {
                continue;
            };
            tx.execute(
                "UPDATE config_access_entry SET role = $3
                  WHERE access_group_id = $1 AND position = $2 AND role = ''",
                &[&group, &*position, &one],
            )
            .map_err(unavailable)?;
            *role = one.to_string();
            changed = true;
        }
        if !changed {
            continue;
        }
        let record = crate::store::AccessChangeRecord {
            access_group_id: group.clone(),
            kind: crate::store::AccessChangeKind::Rewritten,
            was: crate::store::described_group(&was),
            became: crate::store::described_group(&as_group(&became)),
            permission_id: String::new(),
            by: String::new(),
            delegation: String::new(),
            at_ns,
            note: crate::store::REWRITTEN_TO_NAME_ITS_ROLE.to_string(),
        };
        crate::postgres::insert_access_change(tx, &record)?;
        tracing::info!(
            access_group = group,
            was = record.was,
            became = record.became,
            "access group rewritten to name each entry's role (contract v15)"
        );
        rewritten.push(group);
    }
    Ok(rewritten)
}

/// Migration 12's redactions: each setting declared secret now, or held
/// sealed, whose earlier change records still hold a value.
fn secret_settings_redacted(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    let secret = tx
        .query(
            "SELECT plugin_instance_id, name FROM config_plugin_setting_declaration
              WHERE secret
             UNION
             SELECT plugin_instance_id, name FROM config_plugin_setting
              WHERE sealed IS NOT NULL
             ORDER BY 1, 2",
            &[],
        )
        .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
    for row in secret {
        let (plugin, name): (String, String) = (row.get(0), row.get(1));
        redact_values(
            tx,
            &plugin,
            &name,
            at_ns,
            "the setting is secret; by migration 12, no person",
        )?;
    }
    Ok(())
}

/// Blank every value one setting's change records hold, and record the
/// redaction as its own change (action 4) naming the records and `why`, by
/// no person, at `at_ns`: the product owner's one exception to a record never
/// changing (2026-10-05), and only its value. Nothing when none holds one.
pub(crate) fn redact_values(
    tx: &mut Transaction<'_>,
    plugin_instance_id: &str,
    name: &str,
    at_ns: i64,
    why: &str,
) -> Result<Vec<i64>> {
    let unavailable = |failed: postgres::Error| StoreError::Unavailable(failed.to_string());
    let mut ids: Vec<i64> = tx
        .query(
            "UPDATE config_plugin_setting_change SET value = NULL
              WHERE plugin_instance_id = $1 AND name = $2 AND value IS NOT NULL
             RETURNING change_id",
            &[&plugin_instance_id, &name],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| row.get(0))
        .collect();
    ids.sort_unstable();
    if !ids.is_empty() {
        tx.execute(
            "INSERT INTO config_plugin_setting_change
                    (plugin_instance_id, name, action, changed_by, changed_at_ns, secret, note)
             VALUES ($1, $2, 4, '', $3, true, $4)",
            &[
                &plugin_instance_id,
                &name,
                &at_ns,
                &crate::store::redaction_note(&ids, why),
            ],
        )
        .map_err(unavailable)?;
    }
    Ok(ids)
}

/// Migration 11's gap records (decisions/031, point 4): for each setting of
/// each plugin with a change recorded before it, one record saying the
/// earlier changes' values are not known before
/// `at_ns`, the moment the migration ran, by the deployment's clock. A
/// setting already given one is left as it is.
fn settings_not_known_before(tx: &mut Transaction<'_>, at_ns: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO config_plugin_setting_change
                (plugin_instance_id, name, action, changed_by, changed_at_ns, note)
         SELECT DISTINCT change.plugin_instance_id, change.name, 3, '', $1::bigint,
                'not known before: until migration 11 a settings change recorded who and when, '
                || 'never the value it set; each change since records it'
           FROM config_plugin_setting_change change
          WHERE change.action IN (1, 2)
            AND NOT EXISTS (SELECT 1 FROM config_plugin_setting_change gap
                             WHERE gap.plugin_instance_id = change.plugin_instance_id
                               AND gap.name = change.name
                               AND gap.action = 3)",
        &[&at_ns],
    )
    .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
    Ok(())
}

pub const HISTORY: &str = "\
CREATE TABLE IF NOT EXISTS config_schema_migration (
    version     bigint PRIMARY KEY,
    name        text   NOT NULL,
    applied_at_ns bigint NOT NULL
)";

/// The last version a release before the ownership record left (v31).
pub const LAST_BEFORE_THE_RECORD: i64 = 35;

pub fn latest() -> i64 {
    MIGRATIONS.last().map(|m| m.version).unwrap_or(0)
}

/// What a start does. Reads one table, takes no lock, and answers with a
/// sentence naming the fix rather than failing later on a query.
pub fn verify(applied: Option<i64>) -> Result<()> {
    let latest = latest();
    match applied {
        None => Err(StoreError::Unavailable(format!(
            "the configuration store's database has no schema; it is at no version and this binary \
             expects {latest}. Run `meridian-conductor migrate` before starting."
        ))),
        Some(at) if at < latest => Err(StoreError::Unavailable(format!(
            "the configuration store's database is at schema version {at} and this binary expects \
             {latest}. Run `meridian-conductor migrate` before starting."
        ))),
        // Ahead, which is a rollback: the database has been migrated by a newer
        // release. Refused rather than tolerated, because this binary does not
        // know what that release changed and its queries may already be wrong.
        Some(at) if at > latest => Err(StoreError::SchemaAhead(format!(
            "the configuration store's database is at schema version {at}, which is newer than this \
             binary understands ({latest}). Run the release that migrated it, or restore \
             a database at {latest}."
        ))),
        Some(_) => Ok(()),
    }
}

/// Record a migration as applied, in the same transaction that ran it.
pub fn record(tx: &mut Transaction<'_>, migration: &Migration, at_ns: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, $3)",
        &[&migration.version, &migration.name, &at_ns],
    )
    .map_err(|failed| StoreError::Unavailable(failed.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{latest, MIGRATIONS};

    /// The runner applies what is above the highest version recorded, so a
    /// lower number merged after a higher one would be skipped silently
    /// (review-d4-pr1 F1): the history is 1..=latest, each once, in order.
    #[test]
    fn the_migrations_run_one_to_the_latest_with_no_gap() {
        let versions: Vec<i64> = MIGRATIONS.iter().map(|m| m.version).collect();
        let expected: Vec<i64> = (1..=latest()).collect();
        assert_eq!(versions, expected, "a gap or a reordering in MIGRATIONS");
    }

    /// The book's and the lake's tests make the ownership record from
    /// meridian-changes' list of this store's migrations, as no store depends
    /// on another: every migration here that names the record is on it, and
    /// each listed is this store's, as written.
    #[test]
    fn a_stores_test_makes_the_ownership_record_from_every_migration_that_names_it() {
        let listed = meridian_changes::scratch::OWNERSHIP_RECORD;
        for migration in MIGRATIONS.iter().filter(|m| m.sql.contains("ownership_")) {
            assert!(
                listed.contains(&(migration.version, migration.sql)),
                "migration {} ({}) names the ownership record and is not on \
                 meridian_changes::scratch::OWNERSHIP_RECORD",
                migration.version,
                migration.name
            );
        }
        for (version, sql) in listed {
            let ours = MIGRATIONS.iter().find(|m| m.version == *version);
            assert!(
                ours.is_some_and(|m| m.sql == *sql),
                "OWNERSHIP_RECORD's {version} is not this store's migration {version}"
            );
        }
    }
}
