//! What of the configuration says what a plugin may see of the owner map,
//! read by queries of its own on the connection the map is read on, in its
//! snapshot: never from the shared configuration snapshot, which another
//! member's change reaches up to a second late, and whose read is the whole
//! configuration's. What is read is a [`Snapshot`] holding the plugin's rows
//! alone, so that the rules it is judged by are the ones every other reader
//! of the configuration uses.

use meridian_changes::owner_map::{unread, Deadline, NotRead, Position};
use meridian_changes::transaction::Tx;
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccountGroup, AccountRecord, DatasetEntitlement, ExternalAccountLink,
    Permission, PluginLaunch, PluginMetadata, PluginVersion,
};
use meridian_pb::v1::{Catalogue, ConnectivityLink, PluginDeclaration, VenueAccountMapping};
use postgres::types::Type;
use prost::Message;

use crate::store::{known_plugins, HeldMapping, KnownPlugin, Snapshot};

/// Whose answer the configuration is read for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Whose<'a> {
    /// The plugin that asks; none for one of the deployment's own
    /// components, which its request rows alone say the scope of.
    pub plugin: Option<&'a str>,
    /// The account it looks up, or empty.
    pub account: &'a str,
    /// The item it looks up, or empty.
    pub item: &'a str,
}

impl Whose<'_> {
    /// The position the map is read after: the one named, by a listing. An
    /// entry looked up alone is answered whenever it last changed, so a
    /// lookup is read after none, and is never told that nothing changed.
    pub(crate) fn listed_after(&self, named: Option<Position>) -> Option<Position> {
        named.filter(|_| self.account.is_empty() && self.item.is_empty())
    }
}

/// The plugin's roles and datasets: what each it is entitled to is declared
/// by, its own catalogue among them, as [`crate::data::datasets`] and
/// [`crate::archive::roles_of`] read them. The instance that declares a
/// dataset is its ID's text before the first colon
/// ([`meridian_domain::lake::instance_of`]): no instance's name holds one,
/// a launched one's by [`crate::plugins::is_name`], the chart's as part of
/// a Kubernetes name.
const PLUGIN: &str = "
WITH entitled AS MATERIALIZED (
    SELECT DISTINCT ON (c.dataset) c.dataset, c.entitlement
      FROM config_dataset_entitlement_change c
     WHERE c.instance = $1::text
     ORDER BY c.dataset, c.change_id DESC
), named AS MATERIALIZED (
    SELECT $1::text AS instance
     UNION
    SELECT split_part(e.dataset, ':', 1) FROM entitled e
), launched AS MATERIALIZED (
    SELECT l.instance_id, l.name, l.version, l.roles, l.state
      FROM config_plugin_launch l
     WHERE l.launch_id IN (SELECT max(m.launch_id) FROM config_plugin_launch m
                            WHERE m.instance_id IN (SELECT n.instance FROM named n)
                            GROUP BY m.instance_id)
)
SELECT 'entitlement', '', ARRAY[]::text[], 0, e.entitlement FROM entitled e
UNION ALL
SELECT 'plugin', p.plugin_instance_id, p.roles, 0, NULL
  FROM config_known_plugin p WHERE p.plugin_instance_id IN (SELECT n.instance FROM named n)
UNION ALL
SELECT 'launch', l.instance_id, ARRAY[l.name, l.version] || l.roles, l.state::integer, NULL
  FROM launched l
UNION ALL
SELECT 'version', v.name, ARRAY[v.version], 0, v.declaration
  FROM config_plugin_version v
 WHERE (v.name, v.version) IN (SELECT l.name, l.version FROM launched l)
UNION ALL
SELECT 'catalogue', c.plugin_instance_id, ARRAY[]::text[], 0, c.catalogue
  FROM config_plugin_catalogue c
 WHERE c.plugin_instance_id IN (SELECT n.instance FROM named n)";

/// What reaches the one account asked: the permissions whose access groups
/// name the plugin and whose account groups hold the account, by their list
/// or as All accounts does, answered as listing it alone; the plugin's
/// link to it, and its `ems`'s mapping of it, as
/// [`meridian_access::plugin_scope`] and [`crate::connectivity::told`] read
/// them.
const ACCOUNT: &str = "
WITH granting AS MATERIALIZED (
    SELECT e.access_group_id, e.position, e.level, e.role
      FROM config_access_entry e WHERE e.plugin_instance_id = $1::text
), holding AS MATERIALIZED (
    SELECT g.account_group_id
      FROM config_account_group g WHERE g.built_in OR $2::text = ANY (g.account_ids)
)
SELECT 'account', a.account_id, ARRAY[]::text[], a.state::integer, NULL::bytea
  FROM config_account a WHERE a.account_id = $2::text
UNION ALL
SELECT 'account-group', h.account_group_id, ARRAY[$2::text], 0, NULL FROM holding h
UNION ALL
SELECT 'entry', g.access_group_id, ARRAY[g.role], g.level::integer, NULL FROM granting g
UNION ALL
SELECT 'permission', p.permission_id, ARRAY[p.account_group_id, p.access_group_id], 0, NULL
  FROM config_permission p
 WHERE p.access_group_id IN (SELECT g.access_group_id FROM granting g)
   AND p.account_group_id IN (SELECT h.account_group_id FROM holding h)
UNION ALL
SELECT 'link', l.external_account_id, ARRAY[l.account_id], 0, NULL
  FROM config_external_account_link l
 WHERE l.plugin_instance_id = $1::text AND l.account_id = $2::text
UNION ALL
SELECT 'connectivity', c.connectivity_instance_id, ARRAY[]::text[], 0, c.link
  FROM config_connectivity_link c WHERE c.connectivity_instance_id = $1::text
UNION ALL
SELECT 'mapping', m.ems_instance_id, ARRAY[m.venue_account_code, m.account_id], 0, NULL
  FROM config_venue_account_mapping m
 WHERE m.connectivity_instance_id = $1::text AND m.account_id = $2::text";

impl Whose<'_> {
    /// The configuration's rows that say what is seen, in `tx`'s snapshot;
    /// none for a component.
    pub(crate) fn configuration(self, tx: &mut Tx<'_>, by: Deadline) -> Result<Snapshot, NotRead> {
        let mut held = Snapshot::default();
        let Some(plugin) = self.plugin else {
            return Ok(held);
        };
        by.bounds(tx)?;
        for row in tx
            .query_typed(PLUGIN, &[(&plugin, Type::TEXT)])
            .map_err(failed)?
        {
            Row::of(&row)?.kept(plugin, &mut held)?;
        }
        held.records.known_plugins = known_plugins(&held.plugins);
        if self.account.is_empty() {
            return Ok(held);
        }
        by.bounds(tx)?;
        for row in tx
            .query_typed(
                ACCOUNT,
                &[(&plugin, Type::TEXT), (&self.account, Type::TEXT)],
            )
            .map_err(failed)?
        {
            Row::of(&row)?.kept(plugin, &mut held)?;
        }
        Ok(held)
    }
}

fn failed(failed: postgres::Error) -> NotRead {
    unread("the sender's scope in the configuration", &failed)
}

/// One row of either query: what it is, what it names, its texts, its
/// number, and its message.
struct Row {
    what: String,
    name: String,
    texts: Vec<String>,
    number: i32,
    message: Option<Vec<u8>>,
}

impl Row {
    fn of(row: &postgres::Row) -> Result<Self, NotRead> {
        let read = || {
            Ok(Self {
                what: row.try_get(0)?,
                name: row.try_get(1)?,
                texts: row.try_get(2)?,
                number: row.try_get(3)?,
                message: row.try_get(4)?,
            })
        };
        read().map_err(failed)
    }

    fn text(&self, at: usize) -> String {
        self.texts.get(at).cloned().unwrap_or_default()
    }

    fn message<M: Message + Default>(&self) -> Result<M, NotRead> {
        M::decode(self.message.as_deref().unwrap_or_default()).map_err(|why| {
            NotRead::Silent(format!(
                "the {} of {} in the configuration does not decode: {why}",
                self.what, self.name
            ))
        })
    }

    /// Put where the configuration's own snapshot holds it.
    fn kept(self, plugin: &str, held: &mut Snapshot) -> Result<(), NotRead> {
        match self.what.as_str() {
            "entitlement" => held
                .entitlements
                .push(self.message::<DatasetEntitlement>()?),
            "plugin" => held.plugins.push(KnownPlugin {
                plugin_instance_id: self.name,
                roles: self.texts,
                last_reported_at_ns: 0,
            }),
            "launch" => held.catalogue.launches.push(PluginLaunch {
                name: self.text(0),
                version: self.text(1),
                roles: self.texts.get(2..).unwrap_or_default().to_vec(),
                state: self.number,
                instance_id: self.name,
                ..Default::default()
            }),
            "version" => held.catalogue.versions.push(PluginVersion {
                metadata: Some(PluginMetadata {
                    version: self.text(0),
                    declaration: match self.message {
                        Some(_) => Some(self.message::<PluginDeclaration>()?),
                        None => None,
                    },
                    name: self.name,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            "catalogue" => {
                let catalogue = self.message::<Catalogue>()?;
                held.catalogues.insert(self.name, catalogue);
            }
            "account" => held.records.accounts.push(AccountRecord {
                account_id: self.name,
                state: self.number,
                ..Default::default()
            }),
            "account-group" => held.records.account_groups.push(AccountGroup {
                account_group_id: self.name,
                account_ids: self.texts,
                ..Default::default()
            }),
            "entry" => {
                let entry = AccessEntry {
                    plugin_instance_id: plugin.to_string(),
                    level: self.number,
                    role: self.text(0),
                };
                let groups = &mut held.records.access_groups;
                match groups.iter_mut().find(|g| g.access_group_id == self.name) {
                    Some(group) => group.entries.push(entry),
                    None => groups.push(AccessGroup {
                        access_group_id: self.name,
                        entries: vec![entry],
                        ..Default::default()
                    }),
                }
            }
            "permission" => held.records.permissions.push(Permission {
                account_group_id: self.text(0),
                access_group_id: self.text(1),
                permission_id: self.name,
                ..Default::default()
            }),
            "link" => held.links.push(ExternalAccountLink {
                plugin_instance_id: plugin.to_string(),
                account_id: self.text(0),
                external_account_id: self.name,
            }),
            "connectivity" => {
                let link = self.message::<ConnectivityLink>()?;
                held.connectivity.insert(self.name, link);
            }
            "mapping" => held.venue_mappings.push(HeldMapping {
                mapping: VenueAccountMapping {
                    connectivity_instance_id: plugin.to_string(),
                    venue_account_code: self.text(0),
                    account_id: self.text(1),
                },
                ems_instance_id: self.name,
            }),
            other => {
                return Err(NotRead::Silent(format!(
                    "a row of the sender's scope is a {other}, which nothing reads"
                )))
            }
        }
        Ok(())
    }
}
