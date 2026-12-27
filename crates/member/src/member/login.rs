//! A store signs in to the broker as itself, or does not start.
//!
//! The broker's grants are by login (`crate::broker`), so a store on
//! another's would be refused only what the other isn't granted, one
//! subject at a time, after it had started.

use meridian_bus::sender::RUNTIME_COMPONENTS;
use meridian_bus::{reads_two_ways, user_in};

const URL_VAR: &str = "MERIDIAN_BROKER_URL";

/// What a store's broker URL holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Login {
    ItsOwn,
    Anothers,
    /// More than one at sign, a comma before the last: a credential on each
    /// server, or one password holding both ([`reads_two_ways`]).
    TwoWays,
}

/// What is wrong with a URL that reads two ways, and how it is written.
pub const TWO_WAYS: &str = "holds more than one `@`, with a comma before the last, so a password \
                            can't be told from a second server's credential: write the \
                            credential once, then the hosts, and no `@` in a password beside a \
                            comma";

/// Whose login `url` is, asked for `component`: its own is its name, not
/// one only reserved to it, since what it asks goes out as `component` and
/// is answered on the inboxes of its URL's user. A URL naming no user is let
/// pass: it presents no login, and a broker that wants one refuses it itself.
// INTERIM(v33): a URL naming no user passes here, so a store on a broker whose `no_auth_user` is `runtime` signs in as that login unseen, until the bus asks the broker at the start which user the connection is
pub fn held(component: &str, url: &str) -> Login {
    if reads_two_ways(url) {
        return Login::TwoWays;
    }
    match user_in(url) {
        Some(user) if user != component => Login::Anothers,
        _ => Login::ItsOwn,
    }
}

/// Refuses a start of `component`, one of the four that shared the login
/// `runtime`, on a broker login not its own.
pub(super) fn refuse_anothers(component: &str) -> Result<(), String> {
    match crate::var(URL_VAR) {
        Some(url) if RUNTIME_COMPONENTS.contains(&component) => judged(component, &url),
        _ => Ok(()),
    }
}

/// Said without the user found: a URL written wrongly may hold part of its
/// password there.
fn judged(component: &str, url: &str) -> Result<(), String> {
    match held(component, url) {
        Login::ItsOwn => Ok(()),
        Login::TwoWays => Err(format!(
            "{URL_VAR} {TWO_WAYS}. This member does not start: the URL is read from the \
             Secret `broker.existingSecret` names, at the key `broker.{component}Key` names \
             (`{component}` by default)"
        )),
        Login::Anothers => Err(format!(
            "{URL_VAR} does not sign in to the broker as `{component}`, so this member does not \
             start: each store has a broker login of its own, and none signs in as `runtime` any \
             more. The URL is read from the Secret `broker.existingSecret` names, at the key \
             `broker.{component}Key` names (`{component}` by default). Load \
             nats://{component}:<its password>@<your broker>:4222 under a new key and name that key \
             in `broker.{component}Key`: the comment above `broker.conductorKey` in the chart's \
             values.yaml gives the whole order"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_starts_on_its_own_broker_login_and_on_no_others() {
        for (url, starts) in [
            ("nats://lake:pw@h:4222", true),
            // Names reserved to the lake, and no user it signs in as: the
            // answers to a client of either would be dropped (M5 3.4, step 3).
            ("nats://lake-2:pw@h:4222", false),
            ("nats://prod-lake:pw@h:4222", false),
            ("nats://lake:pw@h1:4222,h2:4222", true),
            ("nats://127.0.0.1:4222", true),
            ("nats://runtime:pw@h:4222", false),
            ("nats://bor:pw@h:4222", false),
            ("nats://other-lake:pw@h:4222", false),
            ("nats://lake:pw@h1,nats://runtime:pw@h2", false),
            ("nats://h1,nats://lake:pw@h2", false),
        ] {
            assert_eq!(judged("lake", url).is_ok(), starts, "{url}");
        }
    }

    /// A credential on each server, or one password holding an at sign and a
    /// comma: refused by that cause, and never as another's login.
    #[test]
    fn a_url_that_reads_two_ways_is_refused_by_its_cause() {
        for url in [
            "nats://lake:pa55@h1.acme:4222,nats://lake:pa55@h2.acme:4222",
            "nats://lake:pa55@h1.acme,lake@h2.acme",
            "nats://lake:pa55@s3cret,q:r@h1.acme",
            "nats://lake:pa55@s3cret,w@h1.acme",
        ] {
            let said = judged("lake", url).expect_err(url);
            for word in ["write the credential once", "no `@` in a password"] {
                assert!(said.contains(word), "{word} is not in: {said}");
            }
            assert!(!said.contains("does not sign in"), "{said}");
            for held in ["pa55", "s3cret", "acme"] {
                assert!(!said.contains(held), "{held} is in: {said}");
            }
        }
        for url in ["nats://lake:p@s@h1:4222,h2:4222", "nats://lake:p,w@h1,h2"] {
            assert_eq!(judged("lake", url), Ok(()), "{url}");
        }
    }

    #[test]
    fn the_refusal_names_the_key_to_load_and_nothing_of_the_url() {
        let said = judged("bor", "nats://s3cret:pa55@broker.acme:4222").unwrap_err();
        for word in [
            "MERIDIAN_BROKER_URL",
            "`broker.borKey`",
            "(`bor` by default)",
            "under a new key",
            "above `broker.conductorKey` in the chart's values.yaml",
        ] {
            assert!(said.contains(word), "{word} is not in: {said}");
        }
        for held in ["s3cret", "pa55", "acme"] {
            assert!(!said.contains(held), "{held} is in: {said}");
        }
    }

    /// The four, by the call each of their mains makes before it reaches the
    /// broker; the instrument store makes it too, and is not judged here.
    #[test]
    fn a_member_of_the_four_is_not_made_on_another_login() {
        std::env::set_var(URL_VAR, "nats://runtime:pw@127.0.0.1:4222");
        let made = |component| crate::member::Member::from_env(component, None).map(|_| ());
        let refused = RUNTIME_COMPONENTS.map(|component| (component, made(component)));
        let instrument = made("instrument");
        std::env::remove_var(URL_VAR);
        for (component, refused) in refused {
            let said = refused.expect_err(component);
            assert!(said.contains(&format!("broker.{component}Key")), "{said}");
        }
        assert_eq!(instrument, Ok(()));
    }
}
