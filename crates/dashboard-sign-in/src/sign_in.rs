//! What signing a person in reads of the dashboard's state: its clock and
//! bus, the access records, the sessions, delegations and the ways in (the
//! firm's directory over OpenID Connect or LDAP, or the accounts this
//! deployment holds), the first run's wizard, and what the pages above draw
//! from it. `App` holds it and the rest, and dereferences to it.

use std::sync::Arc;

use meridian_bus::Bus;

use crate::accounts::{self, Accounts};
use crate::clock::Clock;
use crate::delegation::Delegations;
use crate::directory::Directory;
use crate::oidc::Oidc;
use crate::records::RecordsCache;
use crate::session::Sessions;

/// The dashboard's state below its admin pages, MCP surface and router.
///
/// `App` dereferences to this only so its fields are reached as they were
/// while they move down; a later change may reach them as fields instead.
pub struct SignIn {
    /// Whether this deployment has been configured yet. False is the wizard;
    /// true is a directory and everything else. Read from whether a directory
    /// is configured at all, so ending first run is the configuration landing
    /// rather than a flag somebody could flip back.
    pub first_run: bool,
    pub wizard: Arc<crate::first_run::WizardSession>,
    pub records: Arc<RecordsCache>,
    pub sessions: Arc<Sessions>,
    /// Clients, the delegations people make to them, and the authorisations
    /// in flight (W6.14, W6.17, W6.18; decisions/029).
    pub delegations: Arc<Delegations>,
    /// This dashboard's own address, `MERIDIAN_DASHBOARD_URL`: the issuer
    /// its OAuth metadata names. Empty on a developer's machine, where the
    /// address a request reached it at stands in.
    pub public_url: String,
    pub clock: Arc<dyn Clock>,
    pub bus: Arc<Bus>,
    /// None when no directory is configured, which the sign-in page says.
    pub oidc: Option<Arc<Oidc>>,
    /// The firm's LDAP, bound directly rather than brokered by an identity
    /// server of ours (decisions/018). At most one of this and `oidc` is set:
    /// two ways in would mean a person's groups depending on which they used.
    pub directory: Option<Arc<Directory>>,
    /// Accounts this deployment holds, where the firm has no directory at
    /// all. None on the other two branches, which is what keeps a dashboard
    /// signing people in through a provider or through LDAP holding nothing
    /// but its sessions.
    pub accounts: Option<Arc<dyn Accounts>>,
    /// Failed password sign-ins by the name typed, for the warning before the
    /// lock (W6.16).
    pub sign_in_failures: Arc<accounts::Failures>,
    /// Whether cookies carry `Secure`: true whenever this dashboard is served
    /// over HTTPS, which is always outside a developer's machine.
    pub secure_cookies: bool,
    /// This deployment's ID, as the chart names it (`MERIDIAN_DEPLOYMENT_ID`):
    /// what keeps a session's own marker from matching across deployments.
    /// Empty where nothing said it (a test, a local stack).
    pub deployment_id: String,
    /// What custody connectors last said about their accounts and their
    /// connections, heard on the bus (W2.1, W2.8, W4.8).
    pub custody: Arc<crate::custody::Custody>,
    /// What each plugin's sidecar last said about it (W4.8, W6.10).
    pub health: Arc<crate::health::Health>,
    /// The plugin UI kit, served on every plugin host and on this one
    /// (spec/plugin-pages-share-one-kit.md, Q2). None where this process
    /// carries none, which only a build outside the image does.
    pub kit: Option<Arc<crate::kit::Kit>>,
}
