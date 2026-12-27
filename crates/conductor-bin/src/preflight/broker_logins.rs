//! The administrator's own broker (`broker.existingSecret`): whether each
//! store's key in its Secret holds that store's own login, as the store asks
//! at its start ([`meridian_member::member::login`]), asked here before
//! anything rolls. The chart's own broker isn't asked about: this hook runs
//! before the upgrade makes its new logins.

use meridian_bus::sender::RUNTIME_COMPONENTS;
use meridian_member::member::login::is_its_own;

use super::{finding, Finding, Verdict};

/// One store's key in the Secret, and what it holds: never the URL itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerLogin {
    component: &'static str,
    key: String,
    holds: Holds,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    Nothing,
    AnothersLogin,
    ItsOwn,
}

/// `MERIDIAN_PREFLIGHT_BROKER_KEYS`, `<store>=<key>` apart by spaces, and
/// each key's URL, `MERIDIAN_PREFLIGHT_BROKER_URL_<STORE>`, unset where the
/// Secret has no such key. The chart sets them only where the broker is the
/// administrator's own.
pub(super) fn read(
    var: impl Fn(&str) -> Option<String>,
    release: Option<&str>,
) -> Vec<BrokerLogin> {
    let keys = var("MERIDIAN_PREFLIGHT_BROKER_KEYS").unwrap_or_default();
    keys.split_whitespace()
        .filter_map(|each| {
            let (store, key) = each.split_once('=')?;
            let component = RUNTIME_COMPONENTS.into_iter().find(|c| *c == store)?;
            let url = var(&format!(
                "MERIDIAN_PREFLIGHT_BROKER_URL_{}",
                store.to_uppercase()
            ));
            let holds = match url {
                None => Holds::Nothing,
                Some(url) if is_its_own(component, &url, release) => Holds::ItsOwn,
                Some(_) => Holds::AnothersLogin,
            };
            Some(BrokerLogin {
                component,
                key: key.to_string(),
                holds,
            })
        })
        .collect()
}

/// Blocked where a store's key is missing or holds another's login: its new
/// member would not start. The user found is never said, since a URL written
/// wrongly may hold part of its password there.
///
/// INTERIM(v33): the words keep `runtime` and the old keys, for the members this upgrade replaces and for a rollback, and name v33 as their end
pub(super) fn judge_broker_logins(logins: &[BrokerLogin]) -> Option<Finding> {
    let faults: Vec<String> = logins
        .iter()
        .filter_map(|login| {
            let BrokerLogin { component, key, .. } = login;
            let fault = match login.holds {
                Holds::ItsOwn => return None,
                Holds::Nothing => "is missing or empty".to_string(),
                Holds::AnothersLogin => format!("does not sign in as `{component}`"),
            };
            Some(format!("`{key}` (`broker.{component}Key`) {fault}"))
        })
        .collect();
    if logins.is_empty() {
        return None;
    }
    if faults.is_empty() {
        return Some(finding(
            "broker_logins",
            Verdict::Ready,
            "each store's key in the broker's Secret holds its own login",
        ));
    }
    Some(finding(
        "broker_logins",
        Verdict::Blocked,
        format!(
            "in the Secret `broker.existingSecret` names, {}. From this release each store signs \
             in to the broker as itself, and does not start on another login. Load the four URLs \
             under new keys, and leave `runtime` and the old keys as they are until v33: the \
             comment above `broker.conductorKey` in the chart's values.yaml gives the whole \
             order, your broker's permissions first",
            faults.join("; ")
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::super::{overall, run, Inputs};
    use super::*;

    const KEYS: &str = "bor=bor conductor=conductor lake=its-lake street=street";

    /// What `run` finds of the four keys, each holding `nats://<user>:pw@h`.
    fn found(keys: &str, users: [Option<&str>; 4]) -> Option<Finding> {
        let var = |name: &str| match name.strip_prefix("MERIDIAN_PREFLIGHT_BROKER_URL_") {
            None => (name == "MERIDIAN_PREFLIGHT_BROKER_KEYS").then(|| keys.to_string()),
            Some(store) => {
                let at = RUNTIME_COMPONENTS
                    .iter()
                    .position(|c| c.to_uppercase() == store)?;
                users[at].map(|user| format!("nats://{user}:pa55@h:4222"))
            }
        };
        let findings = run(&Inputs {
            broker_logins: read(var, Some("prod")),
            ..Inputs::default()
        });
        let blocked = overall(&findings) == Verdict::Blocked;
        let found = findings.into_iter().find(|f| f.check == "broker_logins");
        assert_eq!(
            blocked,
            found
                .as_ref()
                .is_some_and(|f| f.verdict == Verdict::Blocked)
        );
        found
    }

    #[test]
    fn an_upgrade_is_blocked_while_the_four_keys_hold_the_shared_login() {
        let found = found(KEYS, [Some("runtime"); 4]).expect("judged");
        assert_eq!(found.verdict, Verdict::Blocked);
        for word in [
            "`bor` (`broker.borKey`) does not sign in as `bor`",
            "`its-lake` (`broker.lakeKey`) does not sign in as `lake`",
            "under new keys",
            "leave `runtime` and the old keys as they are until v33",
            "above `broker.conductorKey` in the chart's values.yaml",
        ] {
            assert!(found.why.contains(word), "{word} is not in: {}", found.why);
        }
    }

    #[test]
    fn a_key_missing_blocks_alone_and_no_value_is_said() {
        let users = [Some("bor"), Some("s3cret"), None, Some("prod-street")];
        let found = found(KEYS, users).expect("judged");
        assert_eq!(found.verdict, Verdict::Blocked);
        assert!(found
            .why
            .contains("`its-lake` (`broker.lakeKey`) is missing or empty"));
        assert!(!found.why.contains("borKey") && !found.why.contains("streetKey"));
        assert!(!found.why.contains("s3cret") && !found.why.contains("pa55"));
    }

    #[test]
    fn each_on_its_own_login_is_ready_and_the_charts_own_broker_is_not_judged() {
        let own = RUNTIME_COMPONENTS.map(Some);
        assert_eq!(found(KEYS, own).expect("judged").verdict, Verdict::Ready);
        assert_eq!(found("", own), None);
    }
}
