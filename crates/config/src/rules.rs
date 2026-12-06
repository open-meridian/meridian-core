//! What the configuration store refuses, checked against one snapshot.
//!
//! Each returns a sentence naming what was wrong, because the person reading
//! it is a deployment admin at a form, and "invalid request" tells them
//! nothing. Refusals are the spec's: deployment admin, All plugins (admin)
//! and All accounts are built in; an access entry names a plugin that has
//! reported, one role it holds (none on a plugin holding none) and a level,
//! `read`, `write` or `admin`, and no tag (decisions/026, 027, 033), and a
//! group names a plugin and role at `admin` and at one data level at most;
//! a permission to a built-in access group, or to one granting only `admin`,
//! names no account group, and every other names one (W6.8); a setting is one
//! its plugin declared, in a form its declared type reads.

use std::collections::BTreeSet;

use meridian_access::{is_built_in_access_group, AccessLevel, ALL_ACCOUNTS};
use meridian_domain::setting_table;
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccountGroup, AccountState, DefineAccountRequest,
    GrantPermissionRequest, LinkExternalAccountRequest, SetPluginSettingsRequest, UserGroup,
};
use meridian_pb::bounds::{
    ACCOUNT_RECORD_ACCOUNT_TYPE_LENGTH, ACCOUNT_RECORD_CUSTODIAN_LENGTH,
    ACCOUNT_RECORD_NOTE_LENGTH, ACCOUNT_RECORD_OWNER_LENGTH,
};
use meridian_pb::v1::{SettingDeclaration, SettingType};

use crate::store::{Held, Snapshot};
use crate::DEPLOYMENT_ADMIN;

pub type Verdict = Result<(), String>;

fn required(value: &str, what: &str) -> Verdict {
    if value.trim().is_empty() {
        return Err(format!("{what} is required"));
    }
    Ok(())
}

fn exists<T>(items: &[T], id: &str, key: impl Fn(&T) -> &str, what: &str) -> Verdict {
    if items.iter().any(|item| key(item) == id) {
        Ok(())
    } else {
        Err(format!("there is no {what} {id}"))
    }
}

/// Refused naming the field when longer than `most` characters. Characters,
/// not bytes, because the person counting is reading them.
fn at_most(value: &str, most: usize, what: &str) -> Verdict {
    let length = value.trim().chars().count();
    if length > most {
        return Err(format!(
            "{what} is {length} characters, and at most {most} are kept"
        ));
    }
    Ok(())
}

/// W6.3's bounds on an account's custodian, type, owner and note -- the data
/// dictionary's entries for meridian.v1.AccountRecord's -- each named as
/// `whose` field when refused.
fn account_attributes(
    whose: &str,
    custodian: &str,
    account_type: &str,
    owner: &str,
    note: &str,
) -> Verdict {
    at_most(
        custodian,
        ACCOUNT_RECORD_CUSTODIAN_LENGTH.most,
        &format!("{whose} custodian"),
    )?;
    at_most(
        account_type,
        ACCOUNT_RECORD_ACCOUNT_TYPE_LENGTH.most,
        &format!("{whose} type"),
    )?;
    at_most(
        owner,
        ACCOUNT_RECORD_OWNER_LENGTH.most,
        &format!("{whose} owner"),
    )?;
    at_most(
        note,
        ACCOUNT_RECORD_NOTE_LENGTH.most,
        &format!("{whose} note"),
    )
}

pub fn define_account(snapshot: &Snapshot, request: &DefineAccountRequest) -> Verdict {
    required(&request.name, "an account's name")?;
    account_attributes(
        "an account's",
        &request.custodian,
        &request.account_type,
        &request.owner,
        &request.note,
    )?;
    if !request.account_id.is_empty() {
        exists(
            &snapshot.records.accounts,
            &request.account_id,
            |a| &a.account_id,
            "account",
        )?;
    }
    Ok(())
}

/// What still holds an account (approved 2026-10-14): a plugin's link of
/// an external account to it, a plugin's grant of it, an `ems`'s venue
/// account mapping to it. A closure leaves none dangling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attached {
    Link {
        plugin: String,
        external_account: String,
    },
    Grant {
        plugin: String,
    },
    Mapping {
        ems: String,
        connectivity: String,
        code: String,
    },
}

impl Attached {
    pub fn plugin(&self) -> &str {
        match self {
            Attached::Link { plugin, .. } | Attached::Grant { plugin } => plugin,
            Attached::Mapping { ems, .. } => ems,
        }
    }

    pub fn words(&self) -> String {
        match self {
            Attached::Link {
                plugin,
                external_account,
            } => {
                format!("unlink {external_account} from {plugin} first")
            }
            Attached::Grant { plugin } => format!("withdraw {plugin}'s grant of it first"),
            Attached::Mapping {
                ems,
                connectivity,
                code,
            } => {
                format!("remove {ems}'s mapping of {code} at {connectivity} first")
            }
        }
    }
}

/// Everything attached to an account, links first, then grants, then
/// mappings.
pub fn attached(snapshot: &Snapshot, account_id: &str) -> Vec<Attached> {
    let mut out: Vec<Attached> = snapshot
        .links
        .iter()
        .filter(|link| link.account_id == account_id)
        .map(|link| Attached::Link {
            plugin: link.plugin_instance_id.clone(),
            external_account: link.external_account_id.clone(),
        })
        .collect();
    out.extend(
        snapshot
            .linkable
            .iter()
            .filter(|(_, linkable)| linkable.account_ids.iter().any(|id| id == account_id))
            .map(|(plugin, _)| Attached::Grant {
                plugin: plugin.clone(),
            }),
    );
    out.extend(
        snapshot
            .venue_mappings
            .iter()
            .filter(|held| held.mapping.account_id == account_id)
            .map(|held| Attached::Mapping {
                ems: held.ems_instance_id.clone(),
                connectivity: held.mapping.connectivity_instance_id.clone(),
                code: held.mapping.venue_account_code.clone(),
            }),
    );
    out
}

pub fn close_account(snapshot: &Snapshot, account_id: &str) -> Verdict {
    exists(
        &snapshot.records.accounts,
        account_id,
        |a| &a.account_id,
        "account",
    )
}

/// A link names an existing account, or a new account's name for the
/// conductor to create and link in one step, or neither to remove it; never
/// both (W6.4). A new account's custodian, type, owner and note are held to
/// W6.3's bounds; with no new account they are ignored, not refused.
pub fn link(snapshot: &Snapshot, request: &LinkExternalAccountRequest) -> Verdict {
    // Each expected refusal a refusal the plugin can read, naming the field
    // it got wrong (contract v25; found by the v24 tutorial walk): before,
    // these reached a plugin as a handler's failure with no category.
    let wrong = |field: &str, words: String| {
        meridian_bus::refusal_with_status(
            meridian_bus::RefusalStatus::InvalidArgument,
            &[field.to_string()],
            words,
        )
    };
    required(&request.plugin_instance_id, "the plugin")
        .map_err(|words| wrong("plugin_instance_id", words))?;
    required(&request.external_account_id, "the external account")
        .map_err(|words| wrong("external_account_id", words))?;
    exists(
        &snapshot.plugins,
        &request.plugin_instance_id,
        |p| &p.plugin_instance_id,
        "plugin that has reported, named",
    )
    .map_err(|words| wrong("plugin_instance_id", words))?;
    if !request.new_account_name.is_empty() {
        if !request.account_id.is_empty() {
            // Both fields named: the link names one or the other.
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &["account_id".to_string(), "new_account_name".to_string()],
                "a link names an existing account or a new account's name, not both",
            ));
        }
        required(&request.new_account_name, "a new account's name")
            .map_err(|words| wrong("new_account_name", words))?;
        return account_attributes(
            "a new account's",
            &request.new_account_custodian,
            &request.new_account_type,
            &request.new_account_owner,
            &request.new_account_note,
        )
        .map_err(|words| {
            meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &[],
                words,
            )
        });
    }
    if request.account_id.is_empty() {
        return Ok(());
    }
    let account = snapshot
        .records
        .accounts
        .iter()
        .find(|a| a.account_id == request.account_id)
        .ok_or_else(|| {
            wrong(
                "account_id",
                format!("there is no account {}", request.account_id),
            )
        })?;
    if account.state == AccountState::Closed as i32 {
        return Err(wrong(
            "account_id",
            format!(
                "account {} is closed, and nothing new is recorded against a closed account",
                request.account_id
            ),
        ));
    }
    // Only an account the deployment admin granted this instance (W6.30,
    // contract v20; the product owner, 2026-10-10). Linking it again to the
    // account it is linked to already stands.
    let granted = snapshot
        .linkable
        .get(&request.plugin_instance_id)
        .is_some_and(|linkable| linkable.account_ids.contains(&request.account_id));
    let standing = snapshot.links.iter().any(|link| {
        link.plugin_instance_id == request.plugin_instance_id
            && link.external_account_id == request.external_account_id
            && link.account_id == request.account_id
    });
    if !granted && !standing {
        return Err(meridian_bus::refusal(
            meridian_pb::v1::RefusalReason::AccountNotLinkable as i32,
            format!(
                "account {} is not one a deployment admin granted {} to link to; nothing is \
                 linked: ask a deployment admin to grant it on the plugin's Accounts tab",
                request.account_id, request.plugin_instance_id
            ),
        ));
    }
    one_external_account(snapshot, request)
}

/// The most accounts one change grants or withdraws (W6.30).
pub const MOST_LINKABLE_CHANGE: usize = 1_000;

/// W6.30: a grant or withdrawal of an instance's linkable accounts, held to
/// its rules: a plugin the deployment has heard report, never one holding
/// only `connectivity` (which reaches accounts through its one `ems`), each
/// account existing, at most 1,000 each way, and the note's bound.
pub fn linkable(
    snapshot: &Snapshot,
    request: &meridian_domain::v1::SetLinkableAccountsRequest,
    through_delegation: bool,
) -> Verdict {
    required(&request.plugin_instance_id, "the plugin")?;
    let plugin = snapshot
        .plugins
        .iter()
        .find(|p| p.plugin_instance_id == request.plugin_instance_id)
        .ok_or_else(|| {
            format!(
                "plugin_instance_id: there is no plugin that has reported, named {}",
                request.plugin_instance_id
            )
        })?;
    let roles = &plugin.roles;
    if !roles.is_empty() && roles.iter().all(|role| role == "connectivity") {
        return Err(format!(
            "plugin_instance_id: {} is a connectivity plugin, which links no accounts and takes no \
             grant: it reaches accounts only through its one ems",
            request.plugin_instance_id
        ));
    }
    for (field, ids) in [
        ("grant_account_ids", &request.grant_account_ids),
        ("withdraw_account_ids", &request.withdraw_account_ids),
    ] {
        if ids.len() > MOST_LINKABLE_CHANGE {
            return Err(format!(
                "{field}: {} accounts; at most {MOST_LINKABLE_CHANGE}",
                ids.len()
            ));
        }
    }
    // An account granted and withdrawn in one change: refused, so neither
    // it nor a repeat of it records a change that changed nothing
    // (review-f6-writes 6).
    for (j, id) in request.withdraw_account_ids.iter().enumerate() {
        if request.grant_account_ids.contains(id) {
            let field = format!("withdraw_account_ids[{j}]");
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                std::slice::from_ref(&field),
                format!(
                    "{field}: {id} is granted in the same change; a change grants an account \
                     or withdraws it, not both"
                ),
            ));
        }
    }
    for (i, id) in request.grant_account_ids.iter().enumerate() {
        if !snapshot
            .records
            .accounts
            .iter()
            .any(|a| &a.account_id == id)
        {
            return Err(format!("grant_account_ids[{i}]: there is no account {id}"));
        }
    }
    if request.note.chars().count() > 4_000 {
        return Err("note: at most 4,000 characters".into());
    }
    if through_delegation && request.note.trim().is_empty() {
        return Err("note: a change made through a client says why".into());
    }
    Ok(())
}

/// An account has one external account linked to it, through whichever
/// plugin (W2, W6.4; the product owner, 2026-10-01: "Two custodians are
/// considered two accounts ... an account is the most granular unit of
/// "book" each with its own statement"). The rule is between an external
/// account and an account alone: another external account of the same
/// connection, institution or owner links to another account ("nothing
/// preclude a fund to have two accounts at the same custodian for different
/// purpose"). Linking the same one again is the same link.
fn one_external_account(snapshot: &Snapshot, request: &LinkExternalAccountRequest) -> Verdict {
    let held = snapshot.links.iter().find(|link| {
        link.account_id == request.account_id
            && !(link.plugin_instance_id == request.plugin_instance_id
                && link.external_account_id == request.external_account_id)
    });
    match held {
        None => Ok(()),
        // ABORTED, as DESIGN25's link-external-account fixture gives it: a
        // well-formed link refused for the state of the book, which a
        // component's plain refusal is (the sidecar sends it aborted, its
        // words whole), not a malformed argument.
        Some(held) => Err(format!(
            "{} already has external account {} linked ({}); an account has one external \
             account: link {} to another account, or a new one",
            request.account_id,
            held.external_account_id,
            held.plugin_instance_id,
            request.external_account_id
        )),
    }
}

/// Accounts more than one external account is linked to: links made before
/// an account held one at most, kept and never removed, and reported for a
/// deployment admin to separate. Each account once, with its links.
pub fn accounts_linked_twice(snapshot: &Snapshot) -> Vec<(String, Vec<String>)> {
    let mut by_account: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for link in &snapshot.links {
        by_account
            .entry(link.account_id.clone())
            .or_default()
            .push(format!(
                "{} ({})",
                link.external_account_id, link.plugin_instance_id
            ));
    }
    by_account
        .into_iter()
        .filter(|(account, links)| !account.is_empty() && links.len() > 1)
        .collect()
}

pub fn user_group(snapshot: &Snapshot, group: &UserGroup) -> Verdict {
    required(&group.name, "a user group's name")?;
    if !group.user_group_id.is_empty() {
        exists(
            &snapshot.records.user_groups,
            &group.user_group_id,
            |g| &g.user_group_id,
            "user group",
        )?;
    }
    Ok(())
}

pub fn account_group(snapshot: &Snapshot, group: &AccountGroup) -> Verdict {
    let built_in = group.built_in
        || group.account_group_id == ALL_ACCOUNTS
        || snapshot
            .records
            .account_groups
            .iter()
            .any(|g| g.account_group_id == group.account_group_id && g.built_in);
    if built_in {
        return Err("All accounts is built in, holds every account, and cannot be edited".into());
    }
    required(&group.name, "an account group's name")?;
    if !group.account_group_id.is_empty() {
        exists(
            &snapshot.records.account_groups,
            &group.account_group_id,
            |g| &g.account_group_id,
            "account group",
        )?;
    }
    for account in &group.account_ids {
        exists(
            &snapshot.records.accounts,
            account,
            |a| &a.account_id,
            "account",
        )?;
    }
    Ok(())
}

pub fn access_group(snapshot: &Snapshot, group: &AccessGroup) -> Verdict {
    if group.access_group_id == DEPLOYMENT_ADMIN {
        return Err("deployment admin is built in, and cannot be edited".into());
    }
    if is_built_in_access_group(&group.access_group_id)
        || group.built_in
        || snapshot
            .records
            .access_groups
            .iter()
            .any(|g| g.access_group_id == group.access_group_id && g.built_in)
    {
        return Err("All plugins (admin) is built in, and cannot be edited".into());
    }
    required(&group.name, "an access group's name")?;
    if !group.access_group_id.is_empty() {
        exists(
            &snapshot.records.access_groups,
            &group.access_group_id,
            |g| &g.access_group_id,
            "access group",
        )?;
    }
    // What the group holds now: an entry kept exactly as it was written is
    // kept, even where it no longer matches its plugin's roles -- it holds
    // nothing and is flagged on the Access tab, never refused for being
    // there (W6.7; the plan's Q4).
    let standing: Vec<&AccessEntry> = snapshot
        .records
        .access_groups
        .iter()
        .filter(|g| g.access_group_id == group.access_group_id && !group.access_group_id.is_empty())
        .flat_map(|g| g.entries.iter())
        .collect();
    for entry in &group.entries {
        let Some(plugin) = snapshot
            .plugins
            .iter()
            .find(|p| p.plugin_instance_id == entry.plugin_instance_id)
        else {
            return Err(format!(
                "no plugin {} has reported, so the deployment does not know it",
                entry.plugin_instance_id
            ));
        };
        let known = [
            AccessLevel::Read as i32,
            AccessLevel::Write as i32,
            AccessLevel::Admin as i32,
        ];
        if !known.contains(&entry.level) {
            return Err(format!(
                "an access entry for {} names no level; it is read, write or admin",
                entry.plugin_instance_id
            ));
        }
        if !standing.contains(&entry) {
            entry_names_a_role_it_holds(entry, &plugin.roles)?;
        }
    }
    // A plugin and role at `admin` and at one data level at most: write
    // already includes read, and one level twice says nothing more (W6.7).
    for (at, entry) in group.entries.iter().enumerate() {
        for earlier in &group.entries[..at] {
            if earlier.plugin_instance_id != entry.plugin_instance_id || earlier.role != entry.role
            {
                continue;
            }
            let named = named_on(entry);
            if earlier.level == entry.level {
                return Err(format!("{named} is named twice at one level"));
            }
            let data = |level: i32| level != AccessLevel::Admin as i32;
            if data(earlier.level) && data(entry.level) {
                return Err(format!(
                    "{named} is named at both read and write; write already includes read"
                ));
            }
        }
    }
    // A group already granted without an account group -- one granting only
    // admin -- cannot gain a read or write entry, which would need one (W6.8).
    if !group.access_group_id.is_empty() && reaches_data(group) {
        if let Some(granted) =
            snapshot.records.permissions.iter().find(|p| {
                p.access_group_id == group.access_group_id && p.account_group_id.is_empty()
            })
        {
            return Err(format!(
                "permission {} grants this group with no account group, and a read or \
                 write entry needs one: withdraw it, or grant the data level in another group",
                granted.permission_id
            ));
        }
    }
    Ok(())
}

/// A plugin, and the role an entry names on it where it names one, as a
/// refusal says it.
fn named_on(entry: &AccessEntry) -> String {
    if entry.role.is_empty() {
        entry.plugin_instance_id.clone()
    } else {
        format!("{} on {}", entry.role, entry.plugin_instance_id)
    }
}

/// An entry names one role its plugin holds, as its sidecar last reported,
/// or none on a plugin holding none (W6.7; decisions/033, point 1): refused
/// naming the plugin's roles otherwise -- a role it was not launched with or
/// a component's name, no role on a plugin holding one, a role on a plugin
/// holding none.
fn entry_names_a_role_it_holds(entry: &AccessEntry, roles: &[String]) -> Verdict {
    let plugin = &entry.plugin_instance_id;
    let holds = if roles.is_empty() {
        "it holds no role".to_string()
    } else {
        format!("it holds {}", roles.join(", "))
    };
    match (entry.role.is_empty(), roles.is_empty()) {
        (true, true) => Ok(()),
        (false, true) => Err(format!(
            "an access entry for {plugin} names the role {}, and {holds}: a plugin holding no \
             role is granted as a whole, its entries naming none",
            entry.role
        )),
        (true, false) => Err(format!(
            "an access entry for {plugin} names no role, and {holds}: an entry names one of \
             its roles"
        )),
        (false, false) if roles.contains(&entry.role) => Ok(()),
        (false, false) => Err(format!(
            "an access entry for {plugin} names {}, which {plugin} was not launched with: \
             {holds}",
            entry.role
        )),
    }
}

/// Whether an access group has a `read` or `write` entry, which a permission
/// to it joins to an account group; one granting only `admin` reaches no
/// account, and a permission to it names none (W6.8).
fn reaches_data(group: &AccessGroup) -> bool {
    group
        .entries
        .iter()
        .any(|entry| entry.level != AccessLevel::Admin as i32)
}

/// An access entry names a plugin and a level, and nothing else: a plugin
/// declares no tags, and a person's access to it is `read` or `write`, the
/// same for every plugin (decisions/026).
///
/// Read from the request's bytes, because the field an entry named a tag in,
/// `AccessEntry` field 2, is reserved, and decoding drops a field it does not
/// know without a word. A sender built before the revision would otherwise
/// have its tag ignored rather than refused, and whoever wrote the entry
/// would not learn that the grant is now to the whole plugin.
pub fn names_no_tag(define_access_group: &[u8]) -> Verdict {
    const GROUP: u32 = 1; // DefineAccessGroupRequest.access_group
    const ENTRIES: u32 = 3; // AccessGroup.entries
    const RETIRED_TAG: u32 = 2; // AccessEntry, reserved "tag"
    let mut named = false;
    let read = wire::each(define_access_group, |number, group| {
        let Some(group) = group.filter(|_| number == GROUP) else {
            return Some(());
        };
        wire::each(group, |number, entry| {
            let Some(entry) = entry.filter(|_| number == ENTRIES) else {
                return Some(());
            };
            wire::each(entry, |number, _| {
                named |= number == RETIRED_TAG;
                Some(())
            })
        })
    });
    match (read, named) {
        (None, _) => Err("an access group that does not decode".into()),
        (Some(()), true) => Err(
            "an access entry names a plugin, one of its roles and a level, `read`, `write` or `admin`, and no \
             tag: a plugin declares no tags (decisions/026)"
                .into(),
        ),
        (Some(()), false) => Ok(()),
    }
}

/// Just enough of the protobuf wire format to see which fields a message
/// carries, including ones its generated type no longer has.
mod wire {
    /// Calls `field` with every field's number, and a length-delimited
    /// field's bytes; `None` when the bytes are not a message or `field` says
    /// stop.
    pub fn each(
        mut bytes: &[u8],
        mut field: impl FnMut(u32, Option<&[u8]>) -> Option<()>,
    ) -> Option<()> {
        while !bytes.is_empty() {
            let key = prost::encoding::decode_varint(&mut bytes).ok()?;
            let number = u32::try_from(key >> 3).ok()?;
            let value = match key & 7 {
                0 => {
                    prost::encoding::decode_varint(&mut bytes).ok()?;
                    None
                }
                1 => {
                    bytes = bytes.get(8..)?;
                    None
                }
                2 => {
                    let length =
                        usize::try_from(prost::encoding::decode_varint(&mut bytes).ok()?).ok()?;
                    let value = bytes.get(..length)?;
                    bytes = &bytes[length..];
                    Some(value)
                }
                5 => {
                    bytes = bytes.get(4..)?;
                    None
                }
                _ => return None,
            };
            field(number, value)?;
        }
        Some(())
    }
}

pub fn grant(snapshot: &Snapshot, request: &GrantPermissionRequest) -> Verdict {
    let records = &snapshot.records;
    exists(
        &records.user_groups,
        &request.user_group_id,
        |g| &g.user_group_id,
        "user group",
    )?;
    exists(
        &records.access_groups,
        &request.access_group_id,
        |g| &g.access_group_id,
        "access group",
    )?;

    let access_group = records
        .access_groups
        .iter()
        .find(|g| g.access_group_id == request.access_group_id)
        .expect("checked to exist above");
    let admin_only = !access_group.entries.is_empty() && !reaches_data(access_group);
    if is_built_in_access_group(&request.access_group_id) || admin_only {
        // Configuring a plugin, or the deployment, is not an act on an
        // account (decisions/027, W6.8).
        if !request.account_group_id.is_empty() {
            return Err(format!(
                "a permission to {} names no account group: it reaches no account's data",
                access_group.name
            ));
        }
    } else {
        required(&request.account_group_id, "the account group")?;
        exists(
            &records.account_groups,
            &request.account_group_id,
            |g| &g.account_group_id,
            "account group",
        )?;
    }

    let duplicate = records.permissions.iter().any(|p| {
        p.user_group_id == request.user_group_id
            && p.account_group_id == request.account_group_id
            && p.access_group_id == request.access_group_id
    });
    if duplicate {
        return Err("that permission is already granted".into());
    }
    Ok(())
}

/// One setting as checked: what the plugin declared of it, and the value to
/// hold, or `None` to clear it.
pub type CheckedSetting<'a> = (&'a SettingDeclaration, Option<String>);

/// A value as its declared type reads it, written the one way the SDK reads
/// it back: an integer in decimal, a boolean as `true` or `false`, a choice as
/// one of its options' values, and text as given. A refusal names the setting
/// and the type, or a choice's options, and never the value, which may be a
/// secret typed into the wrong field.
pub fn setting_value(declaration: &SettingDeclaration, value: &str) -> Result<String, String> {
    let name = &declaration.name;
    if value.is_empty() {
        return Err(format!("setting {name} is empty; clear it instead"));
    }
    // A table: its rows' cells as sent, every one checked against its column,
    // refused whole naming each cell that does not read (W6.11, contract
    // v14). Its stamps are the conductor's to add, never the sender's.
    if setting_table::is_table(declaration) {
        let rows = setting_table::parse(value).map_err(|why| format!("setting {name}: {why}"))?;
        if rows
            .iter()
            .any(|row| !row.changed_by.is_empty() || !row.changed_at.is_empty())
        {
            return Err(format!(
                "setting {name}: a row names who changed it or when, which the conductor stamps"
            ));
        }
        let cells: Vec<_> = rows.into_iter().map(|row| row.cells).collect();
        let kept = setting_table::checked(declaration, &cells).map_err(|problems| {
            format!(
                "setting {name} does not read: {}",
                problems
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        })?;
        return Ok(setting_table::cells_written(&kept));
    }
    if declaration.r#type == SettingType::Integer as i32 {
        return value
            .trim()
            .parse::<i64>()
            .map(|number| number.to_string())
            .map_err(|_| format!("setting {name} is a whole number"));
    }
    if declaration.r#type == SettingType::Boolean as i32 {
        return match value.trim().to_ascii_lowercase().as_str() {
            "true" | "yes" | "on" | "1" => Ok("true".into()),
            "false" | "no" | "off" | "0" => Ok("false".into()),
            _ => Err(format!("setting {name} is true or false")),
        };
    }
    if declaration.r#type == SettingType::Choice as i32 {
        let value = value.trim();
        if declaration
            .choices
            .iter()
            .any(|choice| choice.value == value)
        {
            return Ok(value.to_string());
        }
        let options: Vec<&str> = declaration
            .choices
            .iter()
            .map(|choice| choice.value.as_str())
            .collect();
        return Err(if options.is_empty() {
            format!("setting {name} is a choice, and the plugin declares no options for it")
        } else {
            format!("setting {name} is one of {}", options.join(", "))
        });
    }
    Ok(value.to_string())
}

/// Whether a value held reads under its setting's declaration as it stands
/// now, checked before it is delivered, shown, or its rows' stamps kept: a
/// secret held sealed, anything else held plain and read by its type, and a
/// table's every row stamped and every cell read by its column. A value held
/// from an earlier declaration that does not read is withheld, never used as
/// what the declaration now says it is.
pub fn held_reads(declaration: &SettingDeclaration, held: &Held) -> Result<(), String> {
    let name = &declaration.name;
    let value = match (held, declaration.secret) {
        (Held::Sealed(_), true) => return Ok(()),
        (Held::Plain(value), false) => value,
        (Held::Sealed(_), false) => {
            return Err(format!(
                "setting {name} is held sealed and is not declared secret"
            ))
        }
        (Held::Plain(_), true) => {
            return Err(format!(
                "setting {name} is declared secret and is not held sealed"
            ))
        }
    };
    if !setting_table::is_table(declaration) {
        return setting_value(declaration, value).map(|_| ());
    }
    let rows = setting_table::parse(value).map_err(|why| format!("setting {name}: {why}"))?;
    if rows
        .iter()
        .any(|row| row.changed_by.is_empty() || row.changed_at.is_empty())
    {
        return Err(format!("setting {name}: a row the conductor did not stamp"));
    }
    let cells: Vec<_> = rows.into_iter().map(|row| row.cells).collect();
    setting_table::checked(declaration, &cells)
        .map(|_| ())
        .map_err(|problems| {
            format!(
                "setting {name} does not read: {}",
                problems
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        })
}

/// W6.11. Every setting named is one the plugin declared when it last
/// registered, named once, and its value is one its type reads. Checked
/// whole before anything is written, so a refusal changes nothing.
pub fn plugin_settings<'a>(
    snapshot: &'a Snapshot,
    request: &SetPluginSettingsRequest,
) -> Result<Vec<CheckedSetting<'a>>, String> {
    let plugin = &request.plugin_instance_id;
    required(plugin, "the plugin")?;
    if !snapshot
        .plugins
        .iter()
        .any(|known| &known.plugin_instance_id == plugin)
    {
        return Err(format!(
            "no plugin {plugin} has reported, so what it needs is unknown"
        ));
    }
    let declared = snapshot
        .declared_settings
        .get(plugin)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let find = |name: &str| {
        declared
            .iter()
            .find(|declaration| declaration.name == name)
            .ok_or_else(|| format!("plugin {plugin} declares no setting named {name}"))
    };

    let mut named = BTreeSet::new();
    let mut checked = Vec::new();
    for given in &request.values {
        if !named.insert(given.name.as_str()) {
            return Err(format!("setting {} is given twice", given.name));
        }
        let declaration = find(&given.name)?;
        checked.push((declaration, Some(setting_value(declaration, &given.value)?)));
    }
    for name in &request.cleared {
        if !named.insert(name.as_str()) {
            return Err(format!(
                "setting {name} is both given and cleared, or cleared twice"
            ));
        }
        checked.push((find(name)?, None));
    }
    Ok(checked)
}
