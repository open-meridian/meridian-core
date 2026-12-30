//! The plugins launched after install, as the broker learns them
//! (spec/the-local-plugin-registry, decision 3, ruled 2026-09-26).
//!
//! The launcher makes a Deployment for a plugin and nothing else
//! (decisions/019). Its sidecar needs a broker credential, and the broker has
//! to admit it with its roles' topics, without anything restarting. So the
//! broker's own process watches: it reads the Deployments the launcher
//! labelled, keeps one credential per instance in a Secret the chart made for
//! them -- adding one for a plugin that appeared, taking out one whose plugin
//! has gone -- and writes the broker a configuration admitting each, by a
//! bcrypt hash of its password, then has it reload.
//!
//! Everything here is derived from what exists: the Deployments, and the
//! credentials already in the Secret, which are reused rather than minted
//! again. A broker that restarts, or a watch that missed a launch, arrives at
//! the same answer.

use std::collections::BTreeMap;

use crate::broker::Instance;

/// The label the launcher sets on every plugin it launches, and nothing
/// else carries.
pub const LAUNCHED_SELECTOR: &str = "meridian.dev/launched=true";
/// The instance a launched plugin's Deployment is for.
pub const INSTANCE_LABEL: &str = "meridian.dev/instance";
/// Its roles, comma-separated, as the conductor approved them (W8.3).
pub const ROLES_ANNOTATION: &str = "meridian.dev/roles";
/// The datasets it is entitled to, comma-separated, as the launcher last
/// heard the data configuration (contract v18, W10.1; approved 2026-10-10).
pub const DATASETS_ANNOTATION: &str = "meridian.dev/datasets";
/// The datasets it declares and writes, the same way: scopes of the owner map
/// it hears change (bundle 32.1), and no right on the datasets' own rows.
pub const DECLARED_ANNOTATION: &str = "meridian.dev/declared-datasets";

/// A plugin the launcher launched: which instance, holding which roles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launched {
    pub instance_id: String,
    pub roles: Vec<String>,
    pub datasets: Vec<String>,
    pub declared: Vec<String>,
}

impl Launched {
    pub fn instance(&self) -> Instance {
        let roles: Vec<&str> = self.roles.iter().map(String::as_str).collect();
        Instance::plugin(&self.instance_id, &roles)
            .with_datasets(self.datasets.clone())
            .with_declared(self.declared.clone())
    }
}

/// An instance's name as a host label has it, which is all the launcher
/// makes, and all that can name a key here unambiguously.
fn is_instance(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

/// The launched plugins in a Deployment list, as the API returns one. A
/// Deployment with no instance label, or one that is not a name, is not a
/// plugin this admits.
pub fn from_deployments(list: &serde_json::Value) -> Vec<Launched> {
    let mut launched: Vec<Launched> = list["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|deployment| {
            let metadata = &deployment["metadata"];
            let instance_id = metadata["labels"][INSTANCE_LABEL].as_str()?;
            if !is_instance(instance_id) {
                return None;
            }
            let listed = |annotation: &str| {
                metadata["annotations"][annotation]
                    .as_str()
                    .unwrap_or_default()
                    .split(',')
                    .map(str::trim)
                    .filter(|named| !named.is_empty())
                    .map(String::from)
                    .collect()
            };
            Some(Launched {
                instance_id: instance_id.to_string(),
                roles: listed(ROLES_ANNOTATION),
                datasets: listed(DATASETS_ANNOTATION),
                declared: listed(DECLARED_ANNOTATION),
            })
        })
        .collect();
    launched.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));
    launched.dedup_by(|a, b| a.instance_id == b.instance_id);
    launched
}

/// The Secret's key for an instance's password, and for the connection
/// string its sidecar reads. A dot cannot be in an instance's name, so no
/// instance's key can be another's.
pub fn password_key(instance_id: &str) -> String {
    format!("{instance_id}.password")
}
pub fn url_key(instance_id: &str) -> String {
    format!("{instance_id}.url")
}

/// What the Secret should hold, against what it does.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Reconciled {
    /// Each launched instance's password, whether it was held or just made.
    pub passwords: BTreeMap<String, String>,
    /// Keys to set, and keys to remove (None), in one patch.
    pub changes: BTreeMap<String, Option<String>>,
}

/// Credentials for exactly the plugins launched: those held kept, one made
/// for each that has none, and each for a plugin that has gone taken out. One
/// launched under a `reserved` name is no plugin: nothing is minted for it,
/// and one held is taken out. `broker` is where a sidecar reaches the broker,
/// `host:port`.
pub fn reconcile(
    launched: &[Launched],
    reserved: &Reserved<'_>,
    held: &BTreeMap<String, String>,
    broker: &str,
    mut mint: impl FnMut() -> String,
) -> Reconciled {
    let mut reconciled = Reconciled::default();
    for plugin in launched {
        let instance = &plugin.instance_id;
        if reserved.holds(instance) {
            continue;
        }
        let password = match held.get(&password_key(instance)) {
            Some(password) if !password.is_empty() => password.clone(),
            _ => {
                let password = mint();
                reconciled
                    .changes
                    .insert(password_key(instance), Some(password.clone()));
                password
            }
        };
        let url = format!("nats://{instance}:{password}@{broker}");
        if held.get(&url_key(instance)) != Some(&url) {
            reconciled.changes.insert(url_key(instance), Some(url));
        }
        reconciled.passwords.insert(instance.clone(), password);
    }
    for key in held.keys() {
        let instance = key
            .strip_suffix(".password")
            .or_else(|| key.strip_suffix(".url"))
            .unwrap_or(key);
        if !reconciled.passwords.contains_key(instance) {
            reconciled.changes.insert(key.clone(), None);
        }
    }
    reconciled
}

/// The broker's configuration: the chart's instances, whose passwords it
/// reads from its environment, and each launched plugin, admitted by a hash
/// of its password. A launched plugin whose roles the contract refuses, or
/// whose instance the chart already runs, is left out and named, rather than
/// taking the rest of the broker's configuration down with it.
pub fn configuration(
    header: &str,
    contract: &meridian_grants::Contract,
    chart: &[Instance],
    reserved: &Reserved<'_>,
    launched: &[Launched],
    hashes: &BTreeMap<String, String>,
) -> Result<(String, Vec<String>), String> {
    use crate::broker::{answer_grants, instance_user, rendered, users, Password};
    let mut admitted = users(contract, chart)?;
    let mut instances = chart.to_vec();
    let mut left_out = Vec::new();
    for plugin in launched {
        let id = &plugin.instance_id;
        if reserved.holds(id) {
            left_out.push(format!(
                "{id} is a name the deployment's own components send under"
            ));
            continue;
        }
        if admitted.iter().any(|user| &user.user == id) {
            left_out.push(format!("{id} is already one of the chart's instances"));
            continue;
        }
        let Some(hash) = hashes.get(id) else {
            left_out.push(format!("{id} has no credential yet"));
            continue;
        };
        match instance_user(contract, &plugin.instance(), Password::Bcrypt(hash.clone())) {
            Ok(user) => {
                admitted.push(user);
                instances.push(plugin.instance());
            }
            Err(refusal) => left_out.push(refusal),
        }
    }
    // A launched plugin is answered on its inboxes as a chart's is: by the
    // runtime, and by each core credential serving a request it may send.
    answer_grants(contract, &instances, &mut admitted);
    Ok((rendered(header, &admitted), left_out))
}

/// The names the deployment's own components send under, so never a launched
/// plugin's (M5 3.2, T22: "the broker's configuration process mints nothing
/// for one", the broker, not the launcher, being the boundary): a component's
/// name, the runtime's and the book's, `<release>-<component>` and
/// `<component>-<n>`. The launcher refuses the same names (meridian-config's
/// `is_reserved`).
pub struct Reserved<'a> {
    contract: &'a meridian_grants::Contract,
    releases: Vec<String>,
}

impl<'a> Reserved<'a> {
    /// Under `release`, the deployment's own, where the process is told it
    /// (`meridian_bus::sender::release`), and any release the chart's
    /// component instances are named under.
    pub fn of(
        contract: &'a meridian_grants::Contract,
        chart: &[Instance],
        release: Option<&str>,
    ) -> Self {
        Self {
            contract,
            releases: releases(chart)
                .into_iter()
                .chain(release.map(String::from))
                .collect(),
        }
    }

    fn holds(&self, id: &str) -> bool {
        use meridian_grants::broker_tables as tables;
        let component =
            |name: &str| self.contract.is_component(name) || tables::OWN_CREDENTIAL.contains(&name);
        if id == tables::RUNTIME_CREDENTIAL || id == "book" || component(id) {
            return true;
        }
        if self.releases.iter().any(|release| {
            id.strip_prefix(release.as_str())
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(component)
        }) {
            return true;
        }
        id.rsplit_once('-').is_some_and(|(head, tail)| {
            !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) && component(head)
        })
    }
}

/// The releases the chart's component instances are named under:
/// `<release>-<component>`.
fn releases(chart: &[Instance]) -> Vec<String> {
    chart
        .iter()
        .filter_map(|instance| match instance {
            Instance::Component {
                instance_id,
                component,
            } => instance_id
                .strip_suffix(component.as_str())
                .and_then(|release| release.strip_suffix('-'))
                .filter(|release| !release.is_empty())
                .map(String::from),
            Instance::Plugin { .. } => None,
        })
        .collect()
}

/// The bcrypt cost a launched plugin's password is hashed at: bcrypt's
/// minimum. A minted password is about 190 bits, so no cost slows a guess at
/// it, and the broker hashes every launched credential before it starts.
///
/// That holds while the broker is the launched Secret's only writer (its Role
/// names it): `reconcile` keeps any non-empty password it finds held, minted
/// here or not.
pub const LAUNCHED_HASH_COST: u32 = 4;

/// A launched plugin's password as the broker's configuration admits it.
pub fn hash(password: &str) -> Result<String, String> {
    bcrypt::hash(password, LAUNCHED_HASH_COST).map_err(|failed| failed.to_string())
}

/// A password the broker will read as a string: a letter first, since its
/// configuration reads a leading digit as the start of a number (the chart's
/// passwords learned this), then 31 more.
pub fn mint() -> String {
    use rand::Rng;
    const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    const ALPHANUMERIC: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut random = rand::rngs::OsRng;
    let mut password = String::with_capacity(32);
    password.push(LETTERS[random.gen_range(0..LETTERS.len())] as char);
    for _ in 0..31 {
        password.push(ALPHANUMERIC[random.gen_range(0..ALPHANUMERIC.len())] as char);
    }
    password
}

#[cfg(test)]
mod tests;
