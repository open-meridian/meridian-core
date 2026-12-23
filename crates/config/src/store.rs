//! What the configuration store holds, and what any store of it must provide.
//!
//! The records are the contract's own messages (`meridian.v1`, the conductor's
//! protos), held as they are rather than mapped into a second set of types:
//! they are core's types already, and a copy would be a second place for a
//! field to be missing.
//!
//! Most rules are checked above the store, in [`crate::rules`], against a
//! snapshot. Two are not, because a check and a write in separate steps would
//! let two requests both pass: withdrawing the last permission to deployment
//! admin, and installing the first deployment admin. Those are single store
//! operations, and each store makes them atomic.

use std::collections::BTreeMap;

use meridian_changes::owner_map::{Asked, NotRead, Page, Position};
use meridian_domain::v1::DatasetEntitlement;
use meridian_domain::v1::VenueCatalogue;
use meridian_domain::v1::{
    AccessGroup, AccessRecords, AccountGroup, AccountRecord, ExternalAccountLink, Hold,
    KnownPluginRoles, LinkableAccounts, MoveRecord, Permission, PluginArchive, PluginCatalogue,
    PluginLaunch, PluginLaunchState, PluginStorageCopied, PluginVersion, SettingLastChange,
    SignInRecord, UserGroup,
};
use meridian_pb::v1::{
    Catalogue, ConnectivityLink, DatasetLicence, MoveOutcome, SettingDeclaration, StoredSpan,
    VenueAccountMapping,
};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the configuration store is unavailable: {0}")]
    Unavailable(String),

    /// The database was migrated by a newer release than this binary. Its own
    /// variant because it is the one refusal at start that waiting never
    /// fixes: a starting conductor waits out every other one.
    #[error("{0}")]
    SchemaAhead(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// A plugin the deployment has heard report (W4.8): what it is launched as.
/// Kept so an access entry can be refused for naming a plugin the deployment
/// has never heard of, including after a restart, before the plugin reports
/// again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownPlugin {
    pub plugin_instance_id: String,
    pub roles: Vec<String>,
    /// When the report that was last kept was made. In Postgres that is its
    /// first, or the one that changed its roles: a report saying what is
    /// kept already writes nothing (item 210), so this is not its latest
    /// report's time, which the dashboard's health holds. The memory store,
    /// which keeps no change log, keeps every report's.
    pub last_reported_at_ns: i64,
}

/// A setting's value as the store holds it: as given, or sealed with the
/// deployment's settings key when the plugin declared it secret
/// ([`crate::sealing`]).
///
/// Its `Debug` says which and how long, never what: a value has no business
/// in a log line, and a secret is only ever held sealed.
#[derive(Clone, PartialEq, Eq)]
pub enum Held {
    Plain(String),
    Sealed(Vec<u8>),
}

impl std::fmt::Debug for Held {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Held::Plain(value) => write!(out, "Plain({} bytes)", value.len()),
            Held::Sealed(sealed) => write!(out, "Sealed({} bytes)", sealed.len()),
        }
    }
}

/// One setting a deployment admin gave a plugin (W6.11), and who last
/// changed it when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSetting {
    pub plugin_instance_id: String,
    pub name: String,
    pub held: Held,
    pub set_by: String,
    pub set_at_ns: i64,
}

/// A change to one setting: a value to hold, or `None` to clear it; and for
/// a secret of sixteen characters or more, its last four (`hint`, W6.11,
/// contract v20), taken before it was sealed and kept apart from it. Empty
/// otherwise.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingChange {
    pub name: String,
    pub held: Option<Held>,
    pub hint: String,
}

/// The least length of a secret whose last four characters are kept as its
/// hint (W6.11, contract v20; approved 2026-10-11).
pub const HINT_FROM: usize = 16;

/// A secret's hint: its last four characters, for one of [`HINT_FROM`] or
/// more; empty for a shorter one, which four characters would give away.
pub fn hint_of(secret: &str) -> String {
    let count = secret.chars().count();
    if count < HINT_FROM {
        return String::new();
    }
    secret.chars().skip(count - 4).collect()
}

/// Who made a change: the person the dashboard stamped, and the delegation
/// they acted through when they acted through a client, with the client's
/// name beside it (empty otherwise; the client from contract v17). Empty
/// `by` for a change no person made: a migration's, or a plugin's
/// re-declaration. A plugin sets none of its settings (W6.11, option A).
///
/// And why, where a change says (`note`, contract v17): kept with the
/// change's record, required through /mcp and optional at the page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Author {
    pub by: String,
    pub delegation: String,
    pub client: String,
    pub note: String,
    /// The prepared change the person made it from (W4.9, W6.27, contract
    /// v20), as the dashboard stamped it beside them; empty otherwise.
    pub prepared_call_id: String,
}

/// The deployment's time zone as its latest change set it (contract v26,
/// W6.35).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TimeZoneChange {
    pub zone: String,
    pub changed_at_ns: i64,
    pub changed_by: String,
}

/// A deployment setting as its latest change set it (contract v28): its
/// value, the message's bytes, and who changed it when.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeploymentSettingChange {
    pub value: Vec<u8>,
    pub changed_at_ns: i64,
    pub changed_by: String,
}

/// The series request rule's name among the settings (W6.37).
pub const SERIES_REQUEST_RULE: &str = "series_request_rule";
/// The stale-reference actions permitted, by name (W6.38).
pub const STALE_REFERENCE_ACTIONS_PERMITTED: &str = "stale_reference_actions_permitted";

/// The deployment's FX pivot currencies as their latest change set them
/// (contract v27, W6.36).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FxPivotChange {
    pub fx_pivot_currencies: Vec<String>,
    pub changed_at_ns: i64,
    pub changed_by: String,
}

/// One change to the analytics routing table (contract v26, W12.6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelRoutingChange {
    pub model_id: String,
    pub implementation: String,
    pub changed_at_ns: i64,
    pub changed_by: String,
    pub note: String,
}

/// The longest a change's note may be, as a note on an instrument record.
pub const MOST_NOTE: usize = 2_000;

/// The refusal of a change's note past its bound, naming `note`; None
/// within it.
pub fn note_refused(note: &str) -> Option<String> {
    (note.chars().count() > MOST_NOTE)
        .then(|| format!("note: a note is at most {MOST_NOTE} characters, and nothing was changed"))
}

/// Who made a settings change (W6.11).
pub type SettingsAuthor = Author;

/// What one change to an access group, or to a permission to one, left as its
/// own record (W6.7, W6.8, decisions/031; the plan's R1, contract v15): what
/// it was, what it became, who, through which delegation, and when. A gap
/// record says the group's history is not known before its time, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessChangeRecord {
    pub access_group_id: String,
    pub kind: AccessChangeKind,
    /// The group or the permission as it was; empty for one defined anew,
    /// granted, or a gap.
    pub was: String,
    /// As it became; empty for one withdrawn, or a gap.
    pub became: String,
    /// The permission granted or withdrawn; empty otherwise.
    pub permission_id: String,
    pub by: String,
    pub delegation: String,
    pub at_ns: i64,
    pub note: String,
}

/// An access group defined anew, or changed; its entries rewritten once at
/// the upgrade to contract v15; a permission to it granted or withdrawn; or a
/// gap, nothing known before the record's time (decisions/031, point 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessChangeKind {
    Defined,
    Changed,
    Rewritten,
    Granted,
    Withdrawn,
    NotKnownBefore,
}

impl AccessChangeKind {
    /// The `kind` column's number.
    pub fn code(self) -> i16 {
        match self {
            AccessChangeKind::Defined => 1,
            AccessChangeKind::Changed => 2,
            AccessChangeKind::Rewritten => 3,
            AccessChangeKind::Granted => 4,
            AccessChangeKind::Withdrawn => 5,
            AccessChangeKind::NotKnownBefore => 6,
        }
    }

    pub fn from_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(AccessChangeKind::Defined),
            2 => Some(AccessChangeKind::Changed),
            3 => Some(AccessChangeKind::Rewritten),
            4 => Some(AccessChangeKind::Granted),
            5 => Some(AccessChangeKind::Withdrawn),
            6 => Some(AccessChangeKind::NotKnownBefore),
            _ => None,
        }
    }
}

/// An access group as a change record says what it was and what it became:
/// its name, and each entry's plugin, role and level, in its order.
pub fn described_group(group: &AccessGroup) -> String {
    let entries: Vec<String> = group
        .entries
        .iter()
        .map(|entry| {
            let level = meridian_access::AccessLevel::try_from(entry.level)
                .map(meridian_access::level_name)
                .unwrap_or("no level");
            if entry.role.is_empty() {
                format!("{} {level}", entry.plugin_instance_id)
            } else {
                format!("{} {} {level}", entry.plugin_instance_id, entry.role)
            }
        })
        .collect();
    format!(
        "{:?}: {}",
        group.name,
        if entries.is_empty() {
            "no entries".to_string()
        } else {
            entries.join(", ")
        }
    )
}

/// A permission as a change record says it: the user group, and the account
/// group where it names one.
pub fn described_permission(permission: &Permission) -> String {
    if permission.account_group_id.is_empty() {
        format!("user group {}, no account group", permission.user_group_id)
    } else {
        format!(
            "user group {}, account group {}",
            permission.user_group_id, permission.account_group_id
        )
    }
}

/// The record of a change to an access group: defined when there was none
/// before, changed otherwise; None when nothing changed.
pub fn group_change(
    before: Option<&AccessGroup>,
    after: &AccessGroup,
    author: &Author,
    at_ns: i64,
) -> Option<AccessChangeRecord> {
    if before == Some(after) {
        return None;
    }
    Some(AccessChangeRecord {
        access_group_id: after.access_group_id.clone(),
        kind: if before.is_some() {
            AccessChangeKind::Changed
        } else {
            AccessChangeKind::Defined
        },
        was: before.map(described_group).unwrap_or_default(),
        became: described_group(after),
        permission_id: String::new(),
        by: author.by.clone(),
        delegation: author.delegation.clone(),
        at_ns,
        note: String::new(),
    })
}

/// The record of a permission granted or withdrawn.
pub fn permission_change(
    permission: &Permission,
    granted: bool,
    author: &Author,
    at_ns: i64,
) -> AccessChangeRecord {
    AccessChangeRecord {
        access_group_id: permission.access_group_id.clone(),
        kind: if granted {
            AccessChangeKind::Granted
        } else {
            AccessChangeKind::Withdrawn
        },
        was: if granted {
            String::new()
        } else {
            described_permission(permission)
        },
        became: if granted {
            described_permission(permission)
        } else {
            String::new()
        },
        permission_id: permission.permission_id.clone(),
        by: author.by.clone(),
        delegation: author.delegation.clone(),
        at_ns,
        note: String::new(),
    }
}

/// Why each access group's history before contract v15 is a gap.
pub const ACCESS_NOT_KNOWN_BEFORE: &str = "not known before: until contract v15 the store kept \
     each access group as it stood and when it was made, never a change to its entries or to \
     the permissions to it; each change since is its own record";

/// What the one-time rewrite's record says (W6.7; the spec's requirement 27).
pub const REWRITTEN_TO_NAME_ITS_ROLE: &str = "the one-time rewrite at the upgrade to contract \
     v15, no person: each entry naming no role on a plugin holding exactly one now names it, \
     as its sidecar last reported or its latest launch said; nobody's access moved";

/// The one role an entry naming none is rewritten to name (W6.7): the
/// plugin's, where it holds exactly one as its sidecar last reported, or --
/// where no sidecar has reported -- as its latest launch said. None where it
/// holds none or several, or nothing is known of it: the entry is left.
pub fn the_one_role<'a>(
    reported: Option<&'a [String]>,
    launched: Option<&'a [String]>,
) -> Option<&'a str> {
    match reported.or(launched) {
        Some([one]) => Some(one.as_str()),
        _ => None,
    }
}

/// What a change to one setting left as its own record (W6.11,
/// decisions/031): which setting, set or cleared, the value a setting that
/// is not secret was set to, who, through which delegation, and when.
/// A gap record names no setting's value: it says what is not known before
/// its time, and why (`note`), as a backfill does what it filled in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingChangeRecord {
    pub plugin_instance_id: String,
    pub name: String,
    pub kind: ChangeKind,
    /// Set for a setting that is not secret, set: what it was set to.
    pub value: Option<String>,
    pub secret: bool,
    pub by: String,
    pub delegation: String,
    /// The client's name beside the delegation (contract v17).
    pub client: String,
    pub at_ns: i64,
    pub backfilled: bool,
    pub note: String,
    /// The prepared change it was made from (contract v20); empty otherwise.
    pub prepared_call_id: String,
    /// A secret's hint where this change set one (contract v20).
    pub hint: String,
}

/// Set or replaced, cleared, a gap (nothing known before this record), or a
/// redaction: the values earlier records held blanked, because the setting
/// became secret (the product owner, 2026-10-05). A redaction blanks the value
/// and nothing else: no record is deleted, and none changes who or when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    Set,
    Cleared,
    NotKnownBefore,
    Redacted,
}

impl ChangeKind {
    /// The `action` column's number.
    pub fn code(self) -> i16 {
        match self {
            ChangeKind::Set => 1,
            ChangeKind::Cleared => 2,
            ChangeKind::NotKnownBefore => 3,
            ChangeKind::Redacted => 4,
        }
    }

    pub fn from_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(ChangeKind::Set),
            2 => Some(ChangeKind::Cleared),
            3 => Some(ChangeKind::NotKnownBefore),
            4 => Some(ChangeKind::Redacted),
            _ => None,
        }
    }
}

/// Everything, read at once, so rules and derivations see one state.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    /// Accounts, the three dimensions, permissions and the latest sign-in of
    /// each person: what access is evaluated from.
    pub records: AccessRecords,
    pub links: Vec<ExternalAccountLink>,
    pub plugins: Vec<KnownPlugin>,
    /// Every plugin version uploaded, and each instance's latest launch,
    /// live or ended (W8): every launch ever is read on its own
    /// ([`Store::launches`]; stage M, the store memory audit of 2026-11-09,
    /// item 8), so a snapshot does not grow with each launch and stop.
    pub catalogue: PluginCatalogue,
    /// What each plugin declared when it last registered, by instance (W4.8):
    /// what a setting is checked against, and how a secret is told.
    pub declared_settings: BTreeMap<String, Vec<SettingDeclaration>>,
    /// Every setting given to any plugin, secrets sealed (W6.11).
    pub settings: Vec<StoredSetting>,
    /// Each plugin's latest change to its settings, a clear included, from
    /// the change records: who the settings record says last changed them,
    /// and when. Empty `by` for a clear the plugin's re-declaration made.
    pub settings_changed: BTreeMap<String, LastChange>,
    /// Each setting's latest change, set or cleared, by instance, in name
    /// order (W6.11, contract v17): who, when, and the delegation and client,
    /// a secret's included and never a value.
    pub setting_changes: BTreeMap<String, Vec<SettingLastChange>>,
    /// The holds on raw records standing now (W6.25, contract v16), one per
    /// edge role or one for every role (an empty role), each as its latest
    /// record says it; a hold cleared (0 days) is not among them.
    pub holds: Vec<Hold>,
    /// Each instance's archive as its latest record says it (W8.7, contract
    /// v16), allowed or withdrawn; an instance never allowed one has none.
    pub archives: Vec<PluginArchive>,
    /// What each instance's catalogue declares (W4.1, W8.3, contract v18),
    /// as its sidecar's report or its launched version last carried it.
    pub catalogues: BTreeMap<String, Catalogue>,
    /// Each dataset's licence as its latest record says it (W10.1): the
    /// deployment's, set by a deployment admin. A dataset with none is read
    /// by its catalogue's default.
    pub licences: Vec<DatasetLicence>,
    /// Each entitlement as its latest record says it, by dataset and
    /// instance, a withdrawn one (`allowed` false) included.
    pub entitlements: Vec<DatasetEntitlement>,
    /// Each instance's linkable accounts (W6.30, contract v20), by instance:
    /// the accounts granted now, with who last changed them. An instance
    /// never granted any has none.
    pub linkable: BTreeMap<String, LinkableAccounts>,
    /// Each connectivity plugin's link as its latest record says it (W11.21,
    /// contract v22), by instance: available or not, its `ems`, its users. An
    /// instance never recorded is withdrawn and unlinked.
    pub connectivity: BTreeMap<String, ConnectivityLink>,
    /// Each venue account mapping standing (W11.22, contract v22), with the
    /// `ems` that made it, by connectivity plugin and code.
    pub venue_mappings: Vec<HeldMapping>,
}

/// One venue account mapping as the conductor keeps it (W11.22): the `ems`
/// that made it, and the code's account at one connectivity plugin.
#[derive(Debug, Clone, PartialEq)]
pub struct HeldMapping {
    pub ems_instance_id: String,
    pub mapping: VenueAccountMapping,
}

/// One change to a connectivity plugin's link, its own record
/// (ConnectivityLinkChange, W11.21, decisions/031; `kept_by: conductor`, no
/// proto): the link before -- none for the upgrade's own record -- and
/// after, who, through which delegation and client, when and why.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectivityLinkChange {
    pub connectivity_instance_id: String,
    pub from_link: Option<ConnectivityLink>,
    pub to_link: ConnectivityLink,
    pub by: String,
    pub delegation: String,
    pub client: String,
    pub at_ns: i64,
    pub note: String,
}

/// One change to an `ems`'s venue account map, its own record
/// (VenueAccountMapChange, W11.22, decisions/031; `kept_by: conductor`, no
/// proto): the `ems` that sent it, the mapping before (none where the code
/// had none) and after (none where it was removed), who it acted for and
/// when.
#[derive(Debug, Clone, PartialEq)]
pub struct VenueAccountMapChange {
    pub ems_instance_id: String,
    pub from_mapping: Option<VenueAccountMapping>,
    pub to_mapping: Option<VenueAccountMapping>,
    pub by: String,
    pub delegation: String,
    pub client: String,
    pub at_ns: i64,
    pub note: String,
}

/// One grant or withdrawal of an instance's linkable accounts, its own
/// record (`LinkableAccountsChange`, W6.30, decisions/031): the accounts
/// added and withdrawn, who, through which delegation and client, when and
/// why; the upgrade's own grant names no person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkableAccountsChange {
    pub plugin_instance_id: String,
    pub granted: Vec<String>,
    pub withdrawn: Vec<String>,
    pub by: String,
    pub delegation: String,
    pub client: String,
    pub at_ns: i64,
    pub note: String,
}

/// One move of raw records as the store keeps it (W4.13, contract v16): its
/// number, which the moves' pages count back from, the instance, and the
/// move as recorded, the delegation and client the person acted through in
/// it where they used one (contract v17).
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedMove {
    pub move_id: i64,
    pub instance_id: String,
    pub record: MoveRecord,
}

/// What a launch's or a stop's own record keeps beside the launch (W8.3,
/// W8.4, decisions/031, contract v17): the note it was made with, or for a
/// launch or stop made before v17, a gap record saying the delegation and
/// client it was made through are not known (`gap`), at the moment the
/// migration ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchNote {
    pub instance_id: String,
    pub launched_at_ns: i64,
    pub act: LaunchAct,
    pub note: String,
    pub gap: bool,
    pub at_ns: i64,
}

/// A launch, or its stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchAct {
    Launched,
    Stopped,
}

impl LaunchAct {
    /// The `act` column's number.
    pub fn code(self) -> i16 {
        match self {
            LaunchAct::Launched => 1,
            LaunchAct::Stopped => 2,
        }
    }

    pub fn from_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(LaunchAct::Launched),
            2 => Some(LaunchAct::Stopped),
            _ => None,
        }
    }
}

/// What a gap record of a launch or a stop before v17 says (decisions/031,
/// point 4).
pub const LAUNCH_THROUGH_NOT_KNOWN: &str = "not known: before contract v17 a launch or a stop \
     was made through the terminal on a delegation, and the delegation and client it was made \
     through were not recorded; each since names them";

/// Whether the archive holds a unit whose latest move this is: archived,
/// restored from it, or returned to it; not once deleted.
pub fn in_the_archive(outcome: i32) -> bool {
    [
        MoveOutcome::Archived as i32,
        MoveOutcome::Restored as i32,
        MoveOutcome::Returned as i32,
    ]
    .contains(&outcome)
}

/// What the archive holds of each kind (W6.9): the units whose latest move
/// leaves them in it, summed per kind, from the first record received to
/// the last. Given each unit's latest move, in any order.
pub fn archived_spans<'a>(
    latest: impl IntoIterator<Item = &'a meridian_pb::v1::RecordMoveRequest>,
) -> Vec<StoredSpan> {
    let mut kinds: BTreeMap<String, StoredSpan> = BTreeMap::new();
    for held in latest {
        if !in_the_archive(held.outcome) {
            continue;
        }
        let span = kinds
            .entry(held.record_kind.clone())
            .or_insert_with(|| StoredSpan {
                record_kind: held.record_kind.clone(),
                ..Default::default()
            });
        span.record_count += held.record_count;
        if span.first_received_ns == 0 || held.first_received_ns < span.first_received_ns {
            span.first_received_ns = held.first_received_ns;
        }
        span.last_received_ns = span.last_received_ns.max(held.last_received_ns);
    }
    kinds.into_values().collect()
}

/// Each known plugin's roles as the records carry them (W6.1, contract v15).
pub fn known_plugins(plugins: &[KnownPlugin]) -> Vec<KnownPluginRoles> {
    plugins
        .iter()
        .map(|plugin| KnownPluginRoles {
            plugin_instance_id: plugin.plugin_instance_id.clone(),
            roles: plugin.roles.clone(),
        })
        .collect()
}

/// Who made a plugin's latest settings change, and when.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LastChange {
    pub by: String,
    pub at_ns: i64,
}

/// Why a re-declaration clears a setting's held value: its type or whether it
/// is secret changed, or it was declared again after a declaration without
/// it, so the value held was set under a declaration no longer known.
/// `None` when the value held still stands under the new declaration.
pub fn redeclared(before: Option<&SettingDeclaration>, now: &SettingDeclaration) -> Option<String> {
    let kind = |declaration: &SettingDeclaration| -> String {
        let named = meridian_pb::v1::SettingType::try_from(declaration.r#type)
            .map(|kind| {
                kind.as_str_name()
                    .trim_start_matches("SETTING_TYPE_")
                    .to_ascii_lowercase()
            })
            .unwrap_or_else(|_| format!("type {}", declaration.r#type));
        if declaration.secret {
            format!("a secret {named}")
        } else {
            format!("{named}, not secret")
        }
    };
    match before {
        None => Some(format!(
            "cleared by the plugin's re-declaration, no person: {} was declared again, as {}, \
             after a declaration without it, and its value was set under one no longer known",
            now.name,
            kind(now)
        )),
        Some(before) if before.r#type != now.r#type || before.secret != now.secret => {
            Some(format!(
                "cleared by the plugin's re-declaration, no person: {} was {} and is now {}, \
                 and its value was set under the earlier declaration",
                now.name,
                kind(before),
                kind(now)
            ))
        }
        Some(_) => None,
    }
}

/// What a redaction record says: which records' values it blanked, and why.
pub fn redaction_note(change_ids: &[i64], why: &str) -> String {
    let ids: Vec<String> = change_ids.iter().map(ToString::to_string).collect();
    format!(
        "redacted the value of change record{} {}: {why}",
        if ids.len() == 1 { "" } else { "s" },
        ids.join(", ")
    )
}

/// Why a re-declaration redacts: the setting became secret.
pub const REDACTED_BY_REDECLARATION: &str =
    "the setting became secret; by the plugin's re-declaration, no person";

/// Why storing a sealed value redacts: the setting's value became sealed.
pub const REDACTED_BY_SEALING: &str =
    "the setting's value became sealed, a secret; by its being set so";

/// How a live launch ended: stopped by an administrator, through the
/// delegation and client they used and with their note (contract v17), or
/// failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ending {
    pub state: PluginLaunchState,
    pub by: String,
    pub delegation: String,
    pub client: String,
    pub note: String,
    pub at_ns: i64,
    pub failure: String,
    /// The prepared change the stop was made from (contract v20).
    pub prepared_call_id: String,
}

impl Ending {
    /// A launch the launcher failed, no person's.
    pub fn failed(at_ns: i64, failure: String) -> Ending {
        Ending {
            state: PluginLaunchState::Failed,
            by: String::new(),
            delegation: String::new(),
            client: String::new(),
            note: String::new(),
            at_ns,
            failure,
            prepared_call_id: String::new(),
        }
    }

    /// The launch as it reads once ended this way.
    pub fn applied_to(&self, launch: &PluginLaunch) -> PluginLaunch {
        PluginLaunch {
            state: self.state as i32,
            stopped_by: self.by.clone(),
            stopped_at_ns: self.at_ns,
            failure: self.failure.clone(),
            stopped_through_delegation: self.delegation.clone(),
            stopped_client_name: self.client.clone(),
            stopped_note: self.note.clone(),
            stopped_prepared_call_id: self.prepared_call_id.clone(),
            ..launch.clone()
        }
    }
}

/// What withdrawing a permission did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Withdrawal {
    Withdrawn,
    Unknown,
    /// Refused: it is the last permission to deployment admin, and a
    /// deployment is never left without an administrator.
    LastAdmin,
}

pub trait Store: crate::install_jobs::InstallJobs + Send + Sync {
    fn snapshot(&self) -> Result<Snapshot>;

    /// The snapshot, shared: by default a snapshot of its own; a store
    /// wrapped in [`crate::shared::Shared`] answers one per change.
    fn snapshot_shared(&self) -> Result<std::sync::Arc<Snapshot>> {
        self.snapshot().map(std::sync::Arc::new)
    }

    /// Every launch ever made, live or ended, in the order made: the
    /// catalogue's history and what names a version, read on its own, never
    /// in every snapshot (stage M; audit item 8).
    fn launches(&self) -> Result<Vec<PluginLaunch>>;

    /// Insert or replace, by identifier.
    fn put_account(&self, account: &AccountRecord) -> Result<()>;
    /// Insert or replace a user group, and record the change as its own
    /// record in the same step (decision 47, decisions/031): defined or
    /// changed, what it was and what it became, by `author` at `at_ns`.
    /// Nothing is recorded when nothing changed.
    fn put_user_group(&self, group: &UserGroup, author: &Author, at_ns: i64) -> Result<()>;
    /// As [`Store::put_user_group`], for an account group.
    fn put_account_group(&self, group: &AccountGroup, author: &Author, at_ns: i64) -> Result<()>;
    /// Every change recorded for one user group or account group, its
    /// backfilled record included, in the order recorded.
    fn group_changes(
        &self,
        group: crate::groups::GroupKind,
        group_id: &str,
    ) -> Result<Vec<crate::groups::GroupChangeRecord>>;
    /// Insert or replace an access group, and record the change as its own
    /// record, in one step (W6.7, decisions/031): defined or changed, what it
    /// was and what it became, by `author` at `at_ns`. Nothing is recorded
    /// when nothing changed.
    fn put_access_group(&self, group: &AccessGroup, author: &Author, at_ns: i64) -> Result<()>;

    /// Insert or replace one link; an empty `account_id` removes it.
    fn put_link(&self, link: &ExternalAccountLink) -> Result<()>;

    /// Atomic: a new account and the link naming it, both or neither, so a
    /// link that creates its account is never left half-done (W6.4).
    fn put_account_and_link(
        &self,
        account: &AccountRecord,
        link: &ExternalAccountLink,
    ) -> Result<()>;

    /// A permission granted, recorded as its own record in the same step
    /// (W6.8).
    fn add_permission(&self, permission: &Permission, author: &Author, at_ns: i64) -> Result<()>;

    /// Atomic: refuses the last permission to deployment admin. A
    /// withdrawal is recorded as its own record in the same step (W6.8).
    fn withdraw_permission(
        &self,
        permission_id: &str,
        author: &Author,
        at_ns: i64,
    ) -> Result<Withdrawal>;

    /// Atomic: writes the group and its permissions -- to deployment admin
    /// and to All plugins (admin) -- only if no permission to deployment
    /// admin exists, and says whether it did; each permission recorded as
    /// granted by `author`.
    fn install_first_admin(
        &self,
        group: &UserGroup,
        permissions: &[Permission],
        author: &Author,
        at_ns: i64,
    ) -> Result<bool>;

    /// Atomic, as [`Store::install_first_admin`], for a first-admin claim
    /// code: writes the group and its permissions only while no person holds
    /// deployment admin ([`meridian_access::deployment_admin_held`]), so a
    /// permission held only by a directory group nobody signed in with -- a
    /// misspelt one -- does not stop the claim (design/a-misspelt-
    /// administrators-group, ruled 2026-10-10). That group is left as it
    /// is, for the new admin to correct.
    fn install_claimed_admin(
        &self,
        group: &UserGroup,
        permissions: &[Permission],
        author: &Author,
        at_ns: i64,
    ) -> Result<bool>;

    /// The owner map from the record (M5 5.1), what changed after the
    /// position `after` or all of it, answered or refused `within` its
    /// bound: what `asks` makes of the configuration that says what
    /// `whose` asker may see, read with the map on one connection and in one
    /// snapshot, and not read where a listing's `after` is where the record
    /// stands; an entry looked up alone is read whatever it says. A store
    /// that keeps no record is silent: never an empty map.
    fn owner_map(
        &self,
        _whose: crate::owner_map::Whose<'_>,
        _after: Option<Position>,
        _within: std::time::Duration,
        asks: &dyn Fn(&Snapshot) -> std::result::Result<Asked, String>,
    ) -> std::result::Result<Page, String> {
        let snapshot = self
            .snapshot_shared()
            .map_err(|failed| crate::owner_map::unread(NotRead::Silent(failed.to_string())))?;
        asks(&snapshot)?;
        Err(crate::owner_map::unread(NotRead::Silent(
            "this store keeps no ownership record".into(),
        )))
    }

    /// Every change recorded for one access group and the permissions to it,
    /// gap and rewrite records included, in the order recorded.
    fn access_changes(&self, access_group_id: &str) -> Result<Vec<AccessChangeRecord>>;

    /// The latest sign-in stands; groups are never merged across sign-ins.
    fn record_sign_in(&self, record: &SignInRecord) -> Result<()>;

    /// Keep a plugin heard reporting. In Postgres, written when it is first
    /// heard and when its roles change, and not otherwise (item 210).
    fn record_plugin(&self, plugin: &KnownPlugin) -> Result<()>;

    /// Replace what a plugin declared it needs. Written only from the report
    /// of a registered plugin, so one that is between registrations keeps
    /// what it last declared; and only where it differs from what is kept,
    /// so a report declaring the same again writes nothing (item 210).
    ///
    /// In the same step, a value held for a setting [`redeclared`] is
    /// cleared, the clear its own change record naming the re-declaration,
    /// no person, as its cause; and a setting declared secret has every
    /// value its earlier change records hold redacted, the redaction its own
    /// record ([`ChangeKind::Redacted`]). Returns the settings cleared.
    fn record_declared_settings(
        &self,
        plugin_instance_id: &str,
        declared: &[SettingDeclaration],
        at_ns: i64,
    ) -> Result<Vec<String>>;

    /// Apply every change to one plugin's settings, and record each as its
    /// own change -- the value of one that is not secret, never a secret's --
    /// with who made it and when, all in one step. A sealed value stored
    /// redacts the values that setting's earlier records hold, as a
    /// re-declaration as secret does.
    fn put_plugin_settings(
        &self,
        plugin_instance_id: &str,
        changes: &[SettingChange],
        author: &SettingsAuthor,
        at_ns: i64,
    ) -> Result<()>;

    /// Every change recorded for one plugin's settings, gap records
    /// included, in the order recorded.
    fn plugin_setting_changes(&self, plugin_instance_id: &str) -> Result<Vec<SettingChangeRecord>>;

    /// Record an uploaded version, unless that name and version is recorded
    /// already: false then, and the recorded one stands. An uploaded version
    /// is never replaced (W8).
    fn record_plugin_version(&self, version: &PluginVersion) -> Result<bool> {
        self.record_plugin_version_documented(version, &[])
    }

    /// [`Store::record_plugin_version`], keeping the vendor's documentation
    /// with it in the same step (W8.1, contract v25), in the order given,
    /// never replaced: nothing is written when the version is recorded
    /// already.
    fn record_plugin_version_documented(
        &self,
        version: &PluginVersion,
        documentation: &[meridian_domain::v1::DocumentationText],
    ) -> Result<bool>;

    /// A version's documentation as uploaded, in the order kept; none for a
    /// version that carried none, or one not recorded.
    fn plugin_documentation(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Vec<meridian_domain::v1::DocumentationText>>;

    /// Retire a recorded version (W8.15, contract v25): its record kept,
    /// marked once with who retired it, through which delegation and client,
    /// from which prepared change, when (`at_ns`) and why (`author.note`) --
    /// the retirement its own record. The version as retired; None, and
    /// nothing written, when no such version is recorded or it is retired
    /// already. A retired version is never replaced: its name and version
    /// stay taken.
    fn retire_plugin_version(
        &self,
        name: &str,
        version: &str,
        author: &Author,
        at_ns: i64,
    ) -> Result<Option<PluginVersion>>;

    /// Who retired a version, through what: the delegation, the client and
    /// the prepared change, beside the version's own `retired_*` fields; None
    /// for one not retired.
    fn retirement(&self, name: &str, version: &str) -> Result<Option<Author>>;

    /// Record a launch as live, unless its instance has a live launch
    /// already: false then. Checked and written in one step, so two launches
    /// of one instance cannot both pass. Who launched it, through which
    /// delegation and client, are the launch's own; its note is kept with it
    /// (contract v17).
    fn begin_launch(&self, launch: &PluginLaunch, note: &str) -> Result<bool>;

    /// The claim the launcher copies into an instance's shared storage for
    /// its live launch (item 30), and from when its pods' reports count:
    /// after the launcher answered, when the earlier pods had ended.
    fn pend_storage_copy(&self, instance_id: &str, from_claim: &str, after_ns: i64) -> Result<()>;

    /// That the launcher ran an instance's live launch on its shared
    /// storage, as its reply said (PO item 91): kept on the launch.
    fn keep_ran_shared(&self, instance_id: &str) -> Result<()>;

    /// The copy of an instance's latest launch that copied recorded on that
    /// launch, `PluginStorageCopied` at `at_ns`, where none is recorded yet
    /// and a pod of the instance was heard registered at `reported_at_ns`,
    /// after the launcher answered (item 30) -- the launch may have stopped
    /// before a pod of it was heard (review c5c L6): the record, or None.
    /// None while a later launch, not failed, ran on the instance's own
    /// claim: its pods say nothing of the copy (item 89; PO item 91, review
    /// c5c89 M4).
    fn record_storage_copied(
        &self,
        instance_id: &str,
        reported_at_ns: i64,
        at_ns: i64,
    ) -> Result<Option<PluginStorageCopied>>;

    /// End an instance's live launch, returning it as ended, or None when
    /// none was live; a stop's note kept with it.
    fn end_launch(&self, instance_id: &str, ending: &Ending) -> Result<Option<PluginLaunch>>;

    /// End an instance's live launch only where it is the one begun at
    /// `launched_at_ns`: a handler ends only the launch it began, never a
    /// newer one begun meanwhile (G8 item 41). None where that launch is not
    /// live.
    fn end_launch_begun_at(
        &self,
        instance_id: &str,
        launched_at_ns: i64,
        ending: &Ending,
    ) -> Result<Option<PluginLaunch>>;

    /// Each launch's and stop's note of one instance, and the gap records of
    /// those made before v17, in the order recorded (contract v17).
    fn launch_notes(&self, instance_id: &str) -> Result<Vec<LaunchNote>>;

    /// A hold set, changed or cleared (0 days), as its own record (W6.25,
    /// decisions/031): the role, the days and write-once as set, who
    /// (`hold.updated_by`), through which delegation and client, and when
    /// (`hold.updated_at_ns`), and why (`note`). The snapshot's holds are
    /// each role's latest.
    fn set_hold(&self, hold: &Hold, note: &str) -> Result<()>;

    /// Every hold change, in the order recorded, each with its note.
    fn hold_changes(&self) -> Result<Vec<(Hold, String)>>;

    /// An instance's archive allowed, its bound changed, or withdrawn, as its
    /// own record (W8.7, decisions/031): who, through what and when are the
    /// archive's own, and why `note`.
    fn put_archive(&self, archive: &PluginArchive, note: &str) -> Result<()>;

    /// Every change to one instance's archive, in the order recorded, each
    /// with its note.
    fn archive_changes(&self, instance_id: &str) -> Result<Vec<(PluginArchive, String)>>;

    /// A move of raw records, as its own record (W4.13, decisions/031), the
    /// delegation and client the record names with it; false, and nothing
    /// recorded, when the unit's latest move is the same outcome -- a retry,
    /// answered as recorded.
    fn record_move(&self, instance_id: &str, record: &MoveRecord) -> Result<bool>;

    /// The latest move of one unit of a kind, if it ever moved.
    fn latest_move(
        &self,
        instance_id: &str,
        record_kind: &str,
        unit: &str,
    ) -> Result<Option<MoveRecord>>;

    /// One instance's moves, newest first: at most `limit`, those numbered
    /// below `before` where it is not 0.
    fn moves(&self, instance_id: &str, before: i64, limit: usize) -> Result<Vec<RecordedMove>>;

    /// What the archive holds of each of an instance's kinds
    /// ([`archived_spans`]).
    fn archived(&self, instance_id: &str) -> Result<Vec<StoredSpan>>;

    /// What an instance's catalogue declares, replaced whole (W4.1, contract
    /// v18); true when it differs from what was kept.
    fn record_catalogue(
        &self,
        instance_id: &str,
        catalogue: &Catalogue,
        at_ns: i64,
    ) -> Result<bool>;

    /// A dataset's licence as set, its own record (W10.1, decisions/031):
    /// who, through what, when and why are the licence's own.
    fn set_dataset_licence(&self, licence: &DatasetLicence) -> Result<()>;

    /// An entitlement set or withdrawn, its own record (W10.1).
    fn set_dataset_entitlement(&self, entitlement: &DatasetEntitlement) -> Result<()>;

    /// Every licence and entitlement change of one dataset, in the order
    /// recorded.
    fn dataset_changes(
        &self,
        dataset: &str,
    ) -> Result<(Vec<DatasetLicence>, Vec<DatasetEntitlement>)>;

    /// Grant an instance accounts and withdraw others, in one step, the
    /// change its own record (W6.30): nothing recorded when nothing changes.
    /// Returns the instance's linkable accounts as they now stand.
    fn set_linkable_accounts(
        &self,
        plugin_instance_id: &str,
        grant: &[String],
        withdraw: &[String],
        author: &Author,
        at_ns: i64,
    ) -> Result<LinkableAccounts>;

    /// Atomic (W6.3, contract v24, "Unlink all and close"): every grant of
    /// the account to a plugin instance withdrawn, each instance's
    /// withdrawal its own record (W6.30, decisions/031), and the account
    /// closed, in one step, so nothing is left half-done. Answers the
    /// instances whose grant was withdrawn, in order.
    fn close_account_withdrawing_grants(
        &self,
        account: &AccountRecord,
        author: &Author,
        at_ns: i64,
    ) -> Result<Vec<String>>;

    /// Every grant and withdrawal of one instance's linkable accounts, the
    /// upgrade's included, in the order recorded.
    fn linkable_accounts_changes(
        &self,
        plugin_instance_id: &str,
    ) -> Result<Vec<LinkableAccountsChange>>;

    /// A connectivity plugin's link as the change makes it, in place of the
    /// last, the change its own record (W11.21, contract v22): nothing
    /// recorded when nothing changes. Returns the link as it now stands.
    fn set_connectivity_link(
        &self,
        link: &ConnectivityLink,
        author: &Author,
        at_ns: i64,
    ) -> Result<ConnectivityLink> {
        let to = link.clone();
        self.change_connectivity_link(
            &link.connectivity_instance_id,
            &|_| Ok(to.clone()),
            author,
            at_ns,
        )?
        .map(|(_, now)| now)
        .map_err(StoreError::Unavailable)
    }

    /// As [`Store::set_connectivity_link`], the link `change` makes of the
    /// one standing, read in the same step as the write, so a change made
    /// meanwhile is never written over (review-f6-writes): `change`'s
    /// refusal is answered, and nothing is written or recorded. Returns the
    /// link standing before the change and the link as it now stands, so
    /// the plugins a stored change moves are told whatever a snapshot read
    /// before it shows (review-p31b-5b F1).
    fn change_connectivity_link(
        &self,
        instance_id: &str,
        change: &dyn Fn(ConnectivityLink) -> std::result::Result<ConnectivityLink, String>,
        author: &Author,
        at_ns: i64,
    ) -> Result<std::result::Result<(ConnectivityLink, ConnectivityLink), String>>;

    /// Every change of one connectivity plugin's link, the upgrade's
    /// included, in the order recorded.
    fn connectivity_link_changes(&self, instance_id: &str) -> Result<Vec<ConnectivityLinkChange>>;

    /// A venue account mapping made, replaced or removed (`to` none), the
    /// change its own record (W11.22, contract v22): nothing recorded when
    /// nothing changes. `from` is the mapping the caller read as standing.
    fn map_venue_account(
        &self,
        ems_instance_id: &str,
        from: Option<&VenueAccountMapping>,
        to: Option<&VenueAccountMapping>,
        author: &Author,
        at_ns: i64,
    ) -> Result<()>;

    /// Every change one `ems` made to its venue account map, in order.
    fn venue_account_map_changes(
        &self,
        ems_instance_id: &str,
    ) -> Result<Vec<VenueAccountMapChange>>;

    /// A venue's catalogue as a connectivity plugin published it, latest per
    /// plugin and code, a change its own record (W11.20, contract v22);
    /// true when it differs from what was kept.
    fn keep_venue_catalogue(&self, catalogue: &VenueCatalogue, at_ns: i64) -> Result<bool>;

    /// The latest catalogue a plugin published for a code, if any.
    fn venue_catalogue(&self, instance_id: &str, code: &str) -> Result<Option<VenueCatalogue>>;

    /// The deployment's time zone changed, its own record (contract v26,
    /// W6.35, decisions/031): the zone, who, through what, when and why.
    fn set_deployment_time_zone(&self, zone: &str, author: &Author, at_ns: i64) -> Result<()>;

    /// The latest change to the deployment's time zone, if any: none is the
    /// default, America/New_York.
    fn deployment_time_zone(&self) -> Result<Option<TimeZoneChange>>;

    /// The deployment's FX pivot currencies changed, its own record
    /// (contract v27, W6.36, decisions/031).
    fn set_fx_pivot_currencies(&self, pivots: &[String], author: &Author, at_ns: i64)
        -> Result<()>;

    /// The latest change to the pivots, if any: none is the default, USD's
    /// cash instrument and then EUR's.
    fn fx_pivot_currencies(&self) -> Result<Option<FxPivotChange>>;

    /// A model id routed, its own record (contract v26, W12.6,
    /// decisions/031): the implementation, who, through what, when and why.
    fn set_model_routing(
        &self,
        model_id: &str,
        implementation: &str,
        author: &Author,
        at_ns: i64,
    ) -> Result<()>;

    /// Every change to the routing table, oldest first.
    fn model_routing_changes(&self) -> Result<Vec<ModelRoutingChange>>;

    /// A deployment setting changed, its own record (contract v28; W6.37,
    /// W6.38, decisions/031): its name, its value, who, through what, when
    /// and why.
    fn set_setting(&self, setting: &str, value: &[u8], author: &Author, at_ns: i64) -> Result<()>;

    /// A setting's latest change, if any: none is its default.
    fn setting(&self, setting: &str) -> Result<Option<DeploymentSettingChange>>;

    /// The usage statistics' setting changed, its own record (contract v24,
    /// W3.28, decisions/031): who, through what, when and why.
    fn set_reports_usage(&self, reports_usage: bool, author: &Author, at_ns: i64) -> Result<()>;

    /// The setting in force: on until a deployment admin turns it off.
    fn reports_usage(&self) -> Result<bool>;

    /// The identifier schemes the deployment declares it is licensed for,
    /// the whole list replacing the last, its own record (contract v25,
    /// W3.28, decisions/031): who, through what, when and why.
    fn set_licensed_schemes(&self, schemes: &[String], author: &Author, at_ns: i64) -> Result<()>;

    /// The schemes declared, in order; none until a deployment admin
    /// declares one.
    fn licensed_schemes(&self) -> Result<Vec<String>>;

    /// A report sent, its own record (W3.28).
    fn record_usage_report(&self, report: &meridian_domain::v1::SentUsageReport) -> Result<()>;

    /// The reports sent, newest first, at most `limit`.
    fn usage_reports(&self, limit: usize) -> Result<Vec<meridian_domain::v1::SentUsageReport>>;

    // ── The registries (contract v25; W8.10 to W8.12, W5.19) ─────────────

    /// The conductor's latest copy of the platform's catalogue, none before
    /// its first pull.
    fn registry_catalogue(&self) -> Result<Option<HeldCatalogue>>;

    /// The catalogue as pulled, replacing the last copy whole.
    fn put_registry_catalogue(&self, held: &HeldCatalogue) -> Result<()>;

    /// A version installed from a registry, with its documentation and its
    /// listing statement kept beside it for launch (W8.10, W8.3), never
    /// replaced: nothing is written when the version is recorded already.
    /// The install is its own record (decisions/031): who, through which
    /// delegation and client, from which prepared change, and its note
    /// (`version.uploaded_note`, the same as `by.note`).
    ///
    /// From v28 (spec/starter-packs, requirement 18) the install record
    /// carries the pack whose install made it, `organisation/pack`, or
    /// empty for one listing's.
    fn record_listed_version(
        &self,
        version: &PluginVersion,
        documentation: &[meridian_domain::v1::DocumentationText],
        listing_statement: &str,
        by: &Author,
        pack: &str,
    ) -> Result<bool>;

    /// The pack a registry version's install record names (W8.18); empty
    /// for one listing's install, a local version, or one not recorded.
    fn install_pack(&self, name: &str, version: &str) -> Result<String>;

    /// A change to the deployment's record of a starter pack, its own
    /// record (W8.18, W8.19; decisions/031): `pack_installed`,
    /// `pack_updated` or `pack_removed`, never updated, never deleted.
    fn record_pack_change(&self, change: &PackChange) -> Result<()>;

    /// The changes to a pack's record, oldest first; every pack's where
    /// `pack` is empty.
    fn pack_changes(&self, pack: &str) -> Result<Vec<PackChange>>;

    /// A pack's install under way, written at its start and after each
    /// member, so a restart carries it on (616); one per pack, replaced.
    fn put_pack_job(&self, job: &PackJob) -> Result<()>;

    /// Every pack install under way, as last written.
    fn pack_jobs(&self) -> Result<Vec<PackJob>>;

    /// A pack's install finished: its `pack_installed` record is written.
    fn end_pack_job(&self, pack: &str) -> Result<()>;

    /// Who installed a registry version, through what, and why; none for a
    /// local version or one not recorded.
    fn installation(&self, name: &str, version: &str) -> Result<Option<Author>>;

    /// A version's kept listing statement; empty for a local version, or
    /// one not recorded.
    fn listing_statement(&self, name: &str, version: &str) -> Result<String>;

    /// A deployment admin keeps an instance whose version was pulled
    /// (W8.12): the acknowledgement kept on its live launch, its own
    /// record; None when no launch of it is live.
    fn acknowledge_pull(
        &self,
        instance_id: &str,
        acknowledgement: &meridian_domain::v1::PullAcknowledgement,
    ) -> Result<Option<PluginLaunch>>;

    /// The plugin usage report's setting changed (W5.19, contract v25), its
    /// own record.
    fn set_reports_plugin_usage(&self, on: bool, author: &Author, at_ns: i64) -> Result<()>;

    /// The setting in force: on until a deployment admin turns it off.
    fn reports_plugin_usage(&self) -> Result<bool>;

    /// A plugin usage report sent, its own record.
    fn record_plugin_usage_report(
        &self,
        report: &meridian_domain::v1::SentPluginUsageReport,
    ) -> Result<()>;

    /// The plugin usage reports sent, newest first, at most `limit`.
    fn plugin_usage_reports(
        &self,
        limit: usize,
    ) -> Result<Vec<meridian_domain::v1::SentPluginUsageReport>>;
}

/// What a change to a starter pack's record in this deployment was (W8.18,
/// W8.19; spec/starter-packs, requirements 18, 20 and 22).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackChangeKind {
    /// The pack's ticked members installed, each with its outcome.
    Installed,
    /// "Update all": each member's outcome.
    Updated,
    /// The deployment's pack record removed; no member touched.
    Removed,
}

impl PackChangeKind {
    /// As the record names it.
    pub fn name(self) -> &'static str {
        match self {
            PackChangeKind::Installed => "pack_installed",
            PackChangeKind::Updated => "pack_updated",
            PackChangeKind::Removed => "pack_removed",
        }
    }

    pub fn from_name(name: &str) -> Option<PackChangeKind> {
        match name {
            "pack_installed" => Some(PackChangeKind::Installed),
            "pack_updated" => Some(PackChangeKind::Updated),
            "pack_removed" => Some(PackChangeKind::Removed),
            _ => None,
        }
    }
}

/// One change to a starter pack's record (decisions/031): the pack as the
/// catalogue held it then, at the revision installed; each member's
/// outcome; who, through what, when and why.
#[derive(Debug, Clone, PartialEq)]
pub struct PackChange {
    pub kind: PackChangeKind,
    pub pack: String,
    /// The revision installed (for an install, the one ticked from).
    pub revision: u64,
    /// The pack as the catalogue held it at the change.
    pub held: meridian_domain::v1::PluginPack,
    /// Each member's outcome: for an install, the members ticked; for an
    /// update, every member; for a removal, every member as it stayed.
    pub members: Vec<meridian_domain::v1::PackMemberStatus>,
    pub by: Author,
    pub at_ns: i64,
}

/// A starter pack's install under way (616): the pack as ticked from, each
/// ticked member's state so far, and who asked through what, so a conductor
/// that restarts mid-job carries it on and still writes the one
/// `pack_installed` record.
#[derive(Debug, Clone, PartialEq)]
pub struct PackJob {
    pub pack: String,
    pub held: meridian_domain::v1::PluginPack,
    pub members: Vec<meridian_domain::v1::PackMemberStatus>,
    /// The asking envelope, for the records each member's install leaves.
    pub envelope: meridian_domain::v1::Envelope,
    pub note: String,
    pub began_at_ns: i64,
    /// The whole job's bound, one install's a member queued at its start
    /// (v32 item 20, amendment A5), kept so a restart holds the job to it;
    /// 0 for a job kept before it was (migration 37), bound by the members
    /// left.
    pub bound_ns: i64,
}

/// The conductor's latest copy of the platform's catalogue (W8.10): every
/// listing as last pulled, the sequence the next pull reads after, the
/// signing keys' status as the platform signed it (its JSON, so its
/// signature can be checked again), and when it was pulled.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HeldCatalogue {
    pub listings: Vec<meridian_domain::v1::PluginListing>,
    pub sequence: u64,
    pub key_status: String,
    pub pulled_at_ns: i64,
    /// Contract v26 (W8.14; ruling 196): the newest PluginPullStatus a
    /// bundle brought, its JSON as the platform signed it; empty for none.
    pub pull_status: String,
    /// Contract v27 (W8.17, W8.18; spec/starter-packs, requirement 14):
    /// every starter pack as last pulled, at its latest published
    /// revision, a withdrawn one kept with its withdrawal.
    pub packs: Vec<meridian_domain::v1::PluginPack>,
}

/// The shared claim an instance's own claim is copied into (item 30):
/// `<fullname>-shared-storage-<instance>` beside `<fullname>-storage-<instance>`.
pub fn shared_claim_of(from_claim: &str, instance_id: &str) -> String {
    match from_claim.strip_suffix(&format!("-storage-{instance_id}")) {
        Some(fullname) => format!("{fullname}-shared-storage-{instance_id}"),
        None => String::new(),
    }
}
