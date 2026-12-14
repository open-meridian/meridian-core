//! What the wizard named for the conductor to write once it has a store
//! (W7.5, W7.6; decisions/017): the deployment's time zone and whoever
//! administers it. Applying the configuration recorded them; the writes had
//! to wait, because they live in this store and this store's database was
//! one of the things being configured.
//!
//! Never fatal: a deployment that cannot write them is one somebody
//! recovers with a claim code, and refusing to start would take away the
//! dashboard they would redeem it in. And tried again until written: the
//! writes were once made at start and never again, so a store that refused
//! them then -- its database restarting, its writer's first commit refused
//! (debug-245-r7; PR CI 49184770063) -- left the deployment with no
//! administrator until the conductor next started.

use std::sync::Arc;

use meridian_config::Store;

/// What the wizard named.
#[derive(Clone, Debug, Default)]
pub struct Named {
    pub directory_group: String,
    pub login: String,
    pub time_zone: Option<String>,
}

impl Named {
    /// As first run told the conductor: `MERIDIAN_ADMINISTRATOR_DIRECTORY_GROUP`,
    /// `MERIDIAN_ADMINISTRATOR_LOGIN` and `MERIDIAN_DEPLOYMENT_TIME_ZONE`.
    pub fn from_env() -> Self {
        Self {
            directory_group: crate::var("MERIDIAN_ADMINISTRATOR_DIRECTORY_GROUP")
                .unwrap_or_default(),
            login: crate::var("MERIDIAN_ADMINISTRATOR_LOGIN").unwrap_or_default(),
            time_zone: crate::var("MERIDIAN_DEPLOYMENT_TIME_ZONE"),
        }
    }

    /// Write both, each once: the zone where nothing set one before, the
    /// administrator where none exists -- each write refuses itself
    /// otherwise, which is what makes this safe to call at every start, by
    /// every holder, and again. An error is the store's, which trying again
    /// may fix; a zone that is no zone is said and is not one.
    pub fn write(&self, store: &dyn Store) -> Result<(), String> {
        // W7.5, W7.6 (contract v26): the zone the wizard was told, the
        // setting's first record, naming the administrator.
        let zone = match self.time_zone.as_deref().map(str::trim) {
            Some(zone) if !zone.is_empty() && !meridian_domain::zones::is_zone(zone) => {
                tracing::warn!(
                    zone,
                    "the wizard's time zone is not an IANA time zone, and is not recorded"
                );
                Ok(())
            }
            Some(zone) => {
                let by = if self.login.is_empty() {
                    &self.directory_group
                } else {
                    &self.login
                };
                meridian_config::service::record_first_run_time_zone(
                    store,
                    zone,
                    by,
                    crate::now_ns(),
                )
                .map(|recorded| {
                    if recorded {
                        tracing::info!(
                            zone,
                            "the deployment's time zone the wizard named is recorded"
                        );
                    }
                })
                .map_err(|failed| format!("the wizard's time zone could not be recorded: {failed}"))
            }
            None => Ok(()),
        };
        let administrator = meridian_config::install_named_administrator(
            store,
            &*crate::clock(),
            &self.directory_group,
            &self.login,
        )
        .map(|written| {
            // Not written at every start after the first, and in every
            // deployment whose administrator arrived another way.
            if written {
                tracing::info!(
                    directory_group = self.directory_group,
                    login = self.login,
                    "the administrator the wizard named holds deployment admin"
                );
            }
        })
        .map_err(|failed| {
            format!("the administrator the wizard named could not be written: {failed}")
        });
        zone.and(administrator)
    }
}

/// Write what the wizard named, now, before the conductor serves; and
/// where the store refused, again in the background until it is written
/// ([`meridian_member::blocking_until_it_succeeds`], as the groups'
/// comparison is). Blocking for the first try; on the runtime, off its
/// threads.
pub fn write_at_start(store: &Arc<dyn Store>, named: Named) {
    let Err(failed) = named.write(store.as_ref()) else {
        return;
    };
    tracing::error!(
        %failed,
        "what the wizard named is not written yet, and is tried again until it is. \
         Meanwhile, issue a claim code on the platform and redeem it at first sign-in"
    );
    let store = Arc::clone(store);
    crate::background(crate::blocking_until_it_succeeds(
        "what the wizard named could not be written",
        move || named.write(store.as_ref()),
    ));
}
