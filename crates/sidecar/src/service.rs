//! The operations W4 declares, implemented over the bus.
//!
//! One sidecar serves exactly one plugin. That is why no request carries an
//! instance id, `Register` included: there is only one plugin it could be, and
//! a field a caller fills in is a field a caller can get wrong. Identity comes
//! from the sidecar's launch configuration, which is to say from whoever
//! deployed it, and the plugin is told what it is rather than asked.

use std::pin::Pin;
use std::sync::{Arc, RwLock};

use meridian_bus::Bus;
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{
    AccountScopeDelivery, FileTicketReply, FileTicketRequest, HeartbeatReply, HeartbeatRequest,
    LeaveReply, LeaveRequest, ListFiledTicketsReply, ListFiledTicketsRequest,
    ReadPluginAccessReply, ReadPluginAccessRequest, RecordMoveReply, RecordMoveRequest,
    RegisterReply, RegisterRequest, SettingsDelivery, WatchAccountScopeRequest,
    WatchSettingsRequest,
};
use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::grants::{Contract, Grants};

/// What the sidecar knows about the plugin it serves, once admitted.
#[derive(Debug, Clone)]
pub struct Registration {
    pub instance_id: String,
    pub roles: Vec<String>,
    pub grants: Grants,
    pub healthy: bool,
    pub last_heartbeat_ns: i64,
    pub departed: bool,
    /// The loopback port the plugin serves its page on, if it declared one
    /// (decisions/014). The front door forwards there and nowhere else.
    pub interface_port: Option<u16>,
    /// The plugin's own reason when it last said it was unhealthy.
    pub health_detail: String,
    /// The contract version it registered with.
    pub contract_version: String,
    /// The settings it declared (W4.7): what WatchSettings delivers, and what
    /// makes it unhealthy while a required one has no value.
    pub settings: Vec<meridian_pb::v1::SettingDeclaration>,
    /// The interface it declared, if it serves one: its report carries it, so
    /// the dashboard learns the plugin's pages and the levels each serves
    /// (W4.8, W6.9); an older plugin's admin pages among them at `admin`
    /// ([`crate::legacy`]).
    pub interface: Option<meridian_pb::v1::InterfaceDeclaration>,
    /// The figures of its last accepted heartbeat, in its order (W4.5): what
    /// its report carries for the dashboard to draw (W4.8). None after a
    /// heartbeat that was refused.
    pub figures: Vec<meridian_pb::v1::PluginFigure>,
    /// The version's declaration it registered with (W4.1, contract v11),
    /// which its report carries (W4.8); none from a plugin before v11.
    pub declaration: Option<meridian_pb::v1::PluginDeclaration>,
    /// How often it saw each name it does not carry, as its last accepted
    /// heartbeat gave them (W4.5).
    pub not_carried_seen: Vec<meridian_pb::v1::NotCarriedSeen>,
    /// The tools it declared that this sidecar admitted (W4.1, contract
    /// v12), which its report carries and its front door holds a tool's
    /// claim to; and a sentence for each it refused ([`crate::tools`]).
    pub tools: Vec<meridian_pb::v1::ToolDeclaration>,
    pub tool_refusals: Vec<String>,
    /// What each kind of raw record holds in its storage, as its last
    /// accepted heartbeat said (W4.5, contract v16), which its report
    /// carries; none after a heartbeat that was refused.
    pub stored: Vec<meridian_pb::v1::StoredSpan>,
    /// The model tokens it used since it started, as its last accepted
    /// heartbeat said (W4.5, contract v26, item 191): counts per endpoint,
    /// subject and client, which its report carries to its Summary and
    /// nowhere else; none after a heartbeat that was refused.
    pub model_tokens: Vec<meridian_pb::v1::ModelTokenCount>,
}

/// An external account nobody has linked: rows refused for it, and when it
/// was first and last seen.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Unlinked {
    pub refused_rows: i64,
    pub first_seen_at_ns: i64,
    pub last_seen_at_ns: i64,
}

/// Who a sidecar was launched to serve.
///
/// Supplied when the sidecar is built, which is to say by whoever deployed it,
/// and never by the plugin. The instance and the roles decide the plugin's
/// topic access: a plugin that named its own roles would be choosing its own
/// privileges, and one that named its own instance could publish as a
/// sibling, because grants are written with instance wildcards so an
/// instance-scoped topic needs no grant minted per instance. A plugin has no
/// tags (decisions/026): what people may do through it is their access
/// groups', at read or write.
#[derive(Debug, Clone)]
pub struct Identity {
    pub instance_id: String,
    pub roles: Vec<String>,
}

impl Identity {
    /// A role renamed at contract v20 is read by its new name, so a launch
    /// recorded before the rename still holds its grants (decisions/020).
    pub fn new(instance_id: impl Into<String>, roles: Vec<String>) -> Self {
        Self {
            instance_id: instance_id.into(),
            roles: meridian_domain::roles_now(&roles),
        }
    }
}

pub struct Sidecar {
    pub(crate) bus: Arc<Bus>,

    /// The deployment's clock, as the bus was given it: every time this
    /// sidecar reads -- a heartbeat, an assertion's age, a report -- is the
    /// same time the messages it publishes are stamped with.
    pub(crate) clock: Arc<dyn meridian_clock::Clock>,
    deployment_id: String,
    pub(crate) identity: Identity,

    /// Decided once, at launch, from the contract compiled in: the union of
    /// the roles' grants, or why the roles were refused. Nothing loads later,
    /// so there is no moment when a plugin could register unenforced.
    grants: Result<Grants, String>,

    /// The contract the grants came from, kept to ask which of the plugin's
    /// roles hold a topic: what a command sent for a person is admitted by
    /// (W4.9, contract v15).
    pub(crate) contract: Contract,

    state: Arc<RwLock<Option<Registration>>>,

    /// The plugin's configuration -- settings, links and account scope -- as
    /// the conductor last said it (W4.7).
    pub(crate) configuration: crate::configuration::Configuration,

    /// The plugin's entitlements to the lake's datasets, as the conductor
    /// last published them (contract v18, W10.1).
    pub(crate) entitled: crate::lake::Entitled,

    /// Grants refused, and the latest reason, for the plugin report (W4.8):
    /// the sidecar sees refusals the plugin cannot report about itself.
    pub(crate) refusals: Arc<std::sync::Mutex<(i64, String)>>,
    /// External accounts the plugin sent rows for that nobody has linked,
    /// with how many rows were refused for each (W4.8). Forgotten once one
    /// is linked and a row for it recorded.
    pub(crate) unlinked: Arc<std::sync::Mutex<std::collections::BTreeMap<String, Unlinked>>>,
    /// The venue facts this plugin sent that the book kept unplaced naming
    /// no account, their venue account code mapped by no `ems` on it
    /// (contract v22, W11.13): counted on its admin view, from the book at
    /// each report, and one more at once as each is kept.
    pub(crate) unplaced: Arc<std::sync::atomic::AtomicU64>,
    /// The external accounts the plugin last said its connection reaches
    /// (W2.8): the whole list each time. A link is admitted only for one of
    /// these (W6.4). Empty until the plugin first reports, since nothing
    /// survives a restart of either.
    pub(crate) reported: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    /// Woken when registration changes, so a report goes out at once rather
    /// than at the next interval.
    pub(crate) changed: Arc<tokio::sync::Notify>,

    /// The dashboard's keys, to verify the person a command is sent for
    /// (W4.9). None where the sidecar was given none: such a command is
    /// refused, since nobody can be vouched for.
    pub(crate) verifier: Option<Arc<crate::front_door::Verifier>>,

    /// The development endpoint, on a live instance of a development
    /// deployment alone (spec/live-plugin-development). Set once, at start.
    pub(crate) live: Arc<std::sync::OnceLock<Arc<crate::live::Live>>>,

    /// The keys this instance filed a new ticket under within the hour, for
    /// its rate (W4.12, [`crate::tickets`]).
    pub(crate) filed: crate::tickets::Filed,

    /// The declaration a sidecar no launch made holds its plugin's
    /// registration to (W4.1, contract v25): a test harness's, given the
    /// declaration an upload would carry, so its plugin is held as a
    /// launched one is. Only ever a stricter check: a catalogue launch's
    /// declaration, from the conductor, wins.
    pub(crate) harnessed: Option<meridian_pb::v1::PluginDeclaration>,

    /// What it carried per UTC day, for the plugin usage report (W5.19,
    /// contract v25).
    pub(crate) daily: Arc<crate::daily::Daily>,

    /// The calls it asked lately, which the front door's timing line names
    /// (ruling 798).
    pub(crate) calls: Arc<crate::timing::Calls>,

    /// The plugin's open subscriptions and the stream they deliver on
    /// (W4.3; contract v28, amended 2026-10-30).
    pub(crate) subscriptions: Arc<crate::subscriptions::Registry>,

    /// The instance's shards, where it was launched with several or with a
    /// standby pod (step 3d; the resilience spec's section 7): which this
    /// sidecar is, and which live. None: the instance's one pod.
    pub(crate) shards: Option<Arc<crate::shards::Shards>>,

    /// A data plugin's lake write share (step 3d; section 6.9). None: no
    /// share set, and nothing held.
    pub(crate) write_share: Option<Arc<crate::share::WriteShare>>,
}

impl Sidecar {
    /// Serve the development endpoint, and record refusals for it.
    pub fn go_live(&self, live: Arc<crate::live::Live>) {
        let _ = self.live.set(live);
    }

    pub fn live(&self) -> Option<&Arc<crate::live::Live>> {
        self.live.get()
    }

    /// The deployment's clock this sidecar reads, for whatever else the
    /// process hands it to.
    pub fn clock(&self) -> Arc<dyn meridian_clock::Clock> {
        Arc::clone(&self.clock)
    }

    pub fn new(bus: Arc<Bus>, deployment_id: impl Into<String>, identity: Identity) -> Self {
        Self::under(Contract::embedded(), bus, deployment_id, identity)
    }

    /// Against a contract other than the one compiled in, for a test that
    /// wants roles the contract does not have yet.
    pub fn under(
        contract: &Contract,
        bus: Arc<Bus>,
        deployment_id: impl Into<String>,
        identity: Identity,
    ) -> Self {
        let grants = contract.grants_for(&identity.roles);
        if let Err(refusal) = &grants {
            tracing::warn!(
                instance = identity.instance_id,
                "launched with roles that are refused: {refusal}"
            );
        }
        // Its plugin's reads named by what it has seen (contract v30, stage B).
        crate::read_after::Seen::keep_on(&bus);
        let configuration = crate::configuration::Configuration::new(
            Arc::clone(&bus),
            identity.instance_id.clone(),
        );
        let entitled = crate::lake::Entitled::new(identity.instance_id.clone());
        let calls = Arc::new(crate::timing::Calls::default());
        let hearing = Arc::clone(&calls);
        bus.observe_calls(Arc::new(move |topic, at, took| {
            hearing.heard(topic, at, took)
        }));
        Self {
            entitled,
            clock: bus.clock(),
            bus,
            deployment_id: deployment_id.into(),
            identity,
            grants,
            contract: contract.clone(),
            state: Arc::new(RwLock::new(None)),
            configuration,
            refusals: Arc::default(),
            unlinked: Arc::default(),
            unplaced: Arc::default(),
            reported: Arc::default(),
            live: Arc::default(),
            changed: Arc::default(),
            verifier: None,
            filed: Arc::default(),
            harnessed: None,
            daily: Arc::default(),
            calls,
            subscriptions: Arc::default(),
            shards: None,
            write_share: None,
        }
    }

    /// As one shard of its instance: its plugin is handed its own share of
    /// what the lake wants ([`crate::shards`]).
    pub fn as_shard(mut self, shards: Arc<crate::shards::Shards>) -> Self {
        self.shards = Some(shards);
        self
    }

    /// Holding its plugin's lake writes to a share
    /// ([`crate::share::WriteShare`]).
    pub fn with_write_share(mut self, share: Arc<crate::share::WriteShare>) -> Self {
        self.write_share = Some(share);
        self
    }

    /// Hold registration to `declaration` where no launch is known
    /// ([`Sidecar::harnessed`]).
    pub fn held_to(mut self, declaration: meridian_pb::v1::PluginDeclaration) -> Self {
        self.harnessed = Some(declaration);
        self
    }

    /// Verifying the person a command is sent for with the dashboard's keys,
    /// the same ones the front door holds.
    pub fn with_verifier(mut self, verifier: Arc<crate::front_door::Verifier>) -> Self {
        self.verifier = Some(verifier);
        self
    }

    pub fn registration(&self) -> Option<Registration> {
        self.state.read().expect("state lock poisoned").clone()
    }

    // clippy would have this box the error. Every method on the service trait
    // already returns `Result<_, Status>` because tonic requires it, so boxing
    // here alone would buy nothing and cost an unbox at each of the six call
    // sites.
    #[allow(clippy::result_large_err)]
    pub(crate) fn admitted(&self) -> Result<Registration, Status> {
        match self.state.read().expect("state lock poisoned").clone() {
            Some(r) if !r.departed => Ok(r),
            Some(_) => Err(Status::failed_precondition(
                "this instance has already left",
            )),
            None => Err(Status::failed_precondition(
                "not registered: call Register before any other operation",
            )),
        }
    }
}

/// The first page declaring no level, or one outside `admin`, `write` and
/// `read`, as the refusal naming it.
fn unserved_page(interface: &meridian_pb::v1::InterfaceDeclaration) -> Option<String> {
    use meridian_pb::v1::AccessLevel;
    let served = |level: &i32| {
        matches!(
            AccessLevel::try_from(*level),
            Ok(AccessLevel::Admin | AccessLevel::Write | AccessLevel::Read)
        )
    };
    interface
        .pages
        .iter()
        .find(|page| page.levels.is_empty() || !page.levels.iter().all(served))
        .map(|page| {
            format!(
                "the page {} ({}) serves no level: each page names admin, write or read, \
                 one or several",
                page.path, page.title
            )
        })
}

type SettingsStream = Pin<Box<dyn Stream<Item = Result<SettingsDelivery, Status>> + Send>>;
type ScopeStream = Pin<Box<dyn Stream<Item = Result<AccountScopeDelivery, Status>> + Send>>;

#[tonic::async_trait]
impl SidecarService for Sidecar {
    async fn register(
        &self,
        request: Request<RegisterRequest>,
    ) -> Result<Response<RegisterReply>, Status> {
        let req = request.into_inner();

        // Fail closed. A sidecar launched with a name that is not a role is
        // refused rather than admitted with nothing, where the failure would
        // be invisible until the first refused publish.
        let grants = match &self.grants {
            Ok(grants) => grants.clone(),
            Err(refusal) => {
                return Ok(Response::new(RegisterReply {
                    admitted: false,
                    refusal_reason: format!("this sidecar was launched with {refusal}"),
                    ..Default::default()
                }));
            }
        };

        // Refused at the door rather than discovered later in a decode failure,
        // where the symptom would be a corrupt-looking message rather than a
        // version mismatch. A range, not a match: see `contract`.
        if let Err(refusal_reason) = crate::contract::admit(&req.schema_version) {
            return Ok(Response::new(RegisterReply {
                admitted: false,
                refusal_reason,
                ..Default::default()
            }));
        }

        // Held to the version (W4.1, contract v25): a plugin declaring v25 or
        // later registers what the version it was launched from was uploaded
        // with, or is refused naming the first difference, as a version out
        // of range is; a version uploaded with no declaration cannot be held
        // to it, and is refused naming that. A live instance on a development
        // deployment differs by design: the difference is a warning on its
        // Summary. A sidecar no launch made -- a test harness's -- holds
        // nothing to compare.
        let mut held_warning = None;
        if crate::contract::declared(&req.schema_version) >= 25 {
            let configuration = match self.configuration.current(self.clock.now_ns()).await {
                Ok(configuration) => configuration,
                Err(failed) => {
                    return Ok(Response::new(RegisterReply {
                        admitted: false,
                        refusal_reason: format!(
                            "the declaration its version was uploaded with could not be read \
                             ({}); register again",
                            failed.message()
                        ),
                        ..Default::default()
                    }));
                }
            };
            let difference = match (&configuration.declaration, configuration.launched) {
                // A harness's sidecar, given the declaration an upload carries.
                (_, false) => self.harnessed.as_ref().and_then(|uploaded| {
                    crate::held::difference(&req, uploaded).map(|first| {
                        format!("{first}, unlike the declaration its version was uploaded with")
                    })
                }),
                (None, true) => Some(
                    "its version was uploaded with no declaration, so a plugin declaring v25 \
                     cannot be held to it; upload the version again with a CLI that sends \
                     the declaration"
                        .to_string(),
                ),
                (Some(uploaded), true) => crate::held::difference(&req, uploaded).map(|first| {
                    format!("{first}, unlike the declaration its version was uploaded with")
                }),
            };
            if let Some(difference) = difference {
                if self.live.get().is_some() {
                    tracing::warn!(instance = self.identity.instance_id, "{difference}");
                    held_warning = Some(format!(
                        "a live instance differing from its version: {difference}"
                    ));
                } else {
                    tracing::warn!(
                        instance = self.identity.instance_id,
                        "registration refused: {difference}"
                    );
                    return Ok(Response::new(RegisterReply {
                        admitted: false,
                        refusal_reason: difference,
                        ..Default::default()
                    }));
                }
            }
        }

        // A page, if the plugin serves one, on a port that is a port. Refused
        // here rather than when the first person opens it, where the failure
        // would look like the plugin being down.
        let interface_port = match &req.interface {
            None => None,
            Some(declared) => match u16::try_from(declared.loopback_port) {
                Ok(port) if port != 0 => Some(port),
                _ => {
                    return Ok(Response::new(RegisterReply {
                        admitted: false,
                        refusal_reason: format!(
                            "the interface's loopback_port {} is not a port",
                            declared.loopback_port
                        ),
                        ..Default::default()
                    }));
                }
            },
        };

        // Each page serves one level or several, `admin`, `write` or `read`,
        // and a page naming none is refused naming it (W4.1, W4.8): its tab
        // would show under no button, and the plugin could serve it nobody.
        if let Some(refusal_reason) = req.interface.as_ref().and_then(unserved_page) {
            return Ok(Response::new(RegisterReply {
                admitted: false,
                refusal_reason,
                ..Default::default()
            }));
        }

        // And the roles each page and setting serves (contract v15,
        // [`crate::roles`]): one the plugin was not launched with refuses the
        // registration naming it, as a page naming no level does; filled
        // where it names none and may, so the report carries them.
        let built_at = crate::contract::declared(&req.schema_version);
        let launched = &self.identity.roles;
        let mut interface = req.interface.clone();
        if let Some(declared) = interface.as_mut() {
            for page in &mut declared.pages {
                match crate::roles::served(&page.roles, launched, built_at) {
                    Ok(roles) => page.roles = roles,
                    Err(why) => {
                        return Ok(Response::new(RegisterReply {
                            admitted: false,
                            refusal_reason: format!(
                                "the page {} ({}) {why}",
                                page.path, page.title
                            ),
                            ..Default::default()
                        }));
                    }
                }
            }
        }
        // A setting each person sets for themselves (contract v20, W6.31)
        // is never a secret: refused naming it.
        if let Some(both) = req
            .settings
            .iter()
            .find(|setting| setting.per_person && setting.secret)
        {
            return Ok(Response::new(RegisterReply {
                admitted: false,
                refusal_reason: format!(
                    "the setting {} is declared both per_person and secret; a secret is never \
                     a person's own",
                    both.name
                ),
                ..Default::default()
            }));
        }
        let mut settings = req.settings.clone();
        for setting in &mut settings {
            match crate::roles::served(&setting.roles, launched, built_at) {
                Ok(roles) => setting.roles = roles,
                Err(why) => {
                    return Ok(Response::new(RegisterReply {
                        admitted: false,
                        refusal_reason: format!("the setting {} {why}", setting.name),
                        ..Default::default()
                    }));
                }
            }
        }

        // A table setting's columns (contract v14, W4.8): at least one, each
        // named once and never as a stamp the conductor adds, a choice with
        // its options, and the table never secret. Refused naming it.
        if let Some(refusal_reason) = req
            .settings
            .iter()
            .find_map(meridian_domain::setting_table::declaration_refused)
        {
            return Ok(Response::new(RegisterReply {
                admitted: false,
                refusal_reason,
                ..Default::default()
            }));
        }

        // The version's declaration, where it gives one (contract v11): each
        // bound the dictionary's, a secret setting's name one it declares
        // secret, a reason for what it does not carry, and storage only at
        // the edge (decisions/028). Refused at the door, naming the field.
        if let Some(declaration) = &req.declaration {
            // And a data plugin's catalogue (contract v18, W4.1): on a version holding
            // data alone, each key once, its data types and fields the lake's,
            // its time zone one the tz database names.
            let refused =
                crate::edge::declaration_refused(declaration, &req.settings, &self.identity.roles)
                    .or_else(|| {
                        declaration.catalogue.as_ref().and_then(|catalogue| {
                            meridian_domain::lake::catalogue_refused(
                                catalogue,
                                &self.identity.roles,
                            )
                        })
                    });
            if let Some(refusal_reason) = refused {
                return Ok(Response::new(RegisterReply {
                    admitted: false,
                    refusal_reason,
                    ..Default::default()
                }));
            }
        }

        // Its tools (contract v12), each checked and refused alone: a tool
        // that fails names itself in the report and never stops the plugin
        // registering (W4.1).
        let pages: Vec<String> = req
            .interface
            .as_ref()
            .map(|interface| {
                interface
                    .pages
                    .iter()
                    .map(|page| page.path.clone())
                    .collect()
            })
            .unwrap_or_default();
        let (tools, tool_refusals) = crate::tools::checked(
            &req.tools,
            &self.identity.instance_id,
            &self.identity.roles,
            built_at,
        );
        // And what makes an act preparable (contract v20): its check tool,
        // the accounts it touches and the page it is made on, each refused
        // by name with the plugin admitted.
        let (tools, preparable_refusals) = crate::tools::preparable(tools, &pages);
        let tool_refusals: Vec<String> = held_warning
            .into_iter()
            .chain(tool_refusals)
            .chain(preparable_refusals)
            .collect();
        for refusal in &tool_refusals {
            tracing::warn!(instance = self.identity.instance_id, "{refusal}");
        }

        // Grants come from what this sidecar was launched as, never from the
        // request. The request has nothing in it that could decide them.
        //
        // A second caller on this endpoint is therefore no longer an
        // escalation: it gets the same identity and the same grants, because
        // there is only one set to get. It is still not separable from the
        // first, and separating them is what one sidecar per plugin is for.
        //
        // No grants at all is admitted: a plugin holding no role, or only
        // roles no row names yet, registers and is refused every topic
        // (decisions/020). The reference plugin is one.

        // Its entitlements to the lake's datasets, heard from now on
        // (contract v18): the conductor publishes the configuration on this
        // plugin's first registration.
        self.entitled.watch(&self.bus);

        *self.state.write().expect("state lock poisoned") = Some(Registration {
            instance_id: self.identity.instance_id.clone(),
            roles: self.identity.roles.clone(),
            grants: grants.clone(),
            healthy: true,
            last_heartbeat_ns: self.clock.now_ns(),
            departed: false,
            interface_port,
            health_detail: String::new(),
            contract_version: req.schema_version.clone(),
            settings,
            interface,
            figures: Vec::new(),
            declaration: req.declaration.clone(),
            not_carried_seen: Vec::new(),
            tools,
            tool_refusals,
            stored: Vec::new(),
            model_tokens: Vec::new(),
        });
        self.changed.notify_one();

        tracing::info!(
            instance = self.identity.instance_id,
            roles = self.identity.roles.join(","),
            "admitted"
        );

        // Grants come back so a plugin can fail at startup rather than at its
        // first refused publish, which moves the failure to where an operator
        // is already looking.
        Ok(Response::new(RegisterReply {
            admitted: true,
            deployment_id: self.deployment_id.clone(),
            refusal_reason: String::new(),
            publish_grants: grants.publish,
            subscribe_grants: grants.subscribe,
            // Returned so a plugin can log what it is and stop when that is not
            // what it expected to be. Learning it is not declaring it.
            instance_id: self.identity.instance_id.clone(),
            roles: self.identity.roles.clone(),
            // Which shard of its instance it serves and of how many, where
            // this sidecar holds a shard's Lease (item 30): the pods are
            // identical, so it learns here where its storage is its own.
            // 0 and 0 for an instance of one pod.
            shard: self.shards.as_ref().map_or(0, |shards| shards.mine()),
            shards: self.shards.as_ref().map_or(0, |shards| shards.count()),
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatReply>, Status> {
        let registration = self.admitted()?;
        let req = request.into_inner();

        // Its figures past a bound refuse the heartbeat whole, never cut
        // (W4.5). It still says the plugin is alive: reported not healthy,
        // the refusal as the reason, and no figures rather than stale ones,
        // so a malformed figure is seen on the Summary and never taken for
        // silence. What each kind holds in storage likewise (contract v16),
        // refused naming the field by its path.
        let refused: Option<(String, Vec<String>)> = crate::figures::check(&req.figures)
            .err()
            .or_else(|| crate::edge::seen_refused(&req.not_carried_seen))
            .map(|refusal| (refusal, Vec::new()))
            .or_else(|| {
                crate::edge::stored_refused(&req.stored, registration.declaration.as_ref())
                    .map(|(path, words)| (words, vec![path]))
            })
            .or_else(|| {
                crate::edge::model_tokens_refused(&req.model_tokens)
                    .map(|(path, words)| (words, vec![path]))
            });
        let (healthy, detail, figures, seen, stored, tokens) = match &refused {
            Some((refusal, _)) => (
                false,
                format!("the plugin's heartbeat was refused: {refusal}"),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
            None if req.healthy => (
                true,
                String::new(),
                req.figures,
                req.not_carried_seen,
                req.stored,
                req.model_tokens,
            ),
            None => (
                false,
                req.detail.clone(),
                req.figures,
                req.not_carried_seen,
                req.stored,
                req.model_tokens,
            ),
        };

        let mut changed = false;
        if let Some(state) = self.state.write().expect("state lock poisoned").as_mut() {
            changed = state.healthy != healthy
                || state.health_detail != detail
                || state.figures != figures
                || state.not_carried_seen != seen
                || state.stored != stored
                || state.model_tokens != tokens;
            state.healthy = healthy;
            state.last_heartbeat_ns = self.clock.now_ns();
            state.health_detail = detail;
            state.figures = figures;
            state.not_carried_seen = seen;
            state.stored = stored;
            state.model_tokens = tokens;
        }
        // What the report says moved, so it goes out now rather than at the
        // next interval; a heartbeat repeating the last says nothing new.
        if changed {
            self.changed.notify_one();
        }

        if let Some((refusal, fields)) = refused {
            tracing::warn!(refusal, "the plugin's heartbeat was refused");
            if let Some(live) = self.live.get() {
                live.refused(&format!("its heartbeat: {refusal}"));
            }
            return Err(crate::typed::refused_naming(
                tonic::Code::InvalidArgument,
                refusal,
                meridian_pb::v1::RefusalReason::Unspecified,
                fields,
            ));
        }
        if !req.healthy {
            tracing::warn!(detail = req.detail, "plugin reports itself unhealthy");
        }

        Ok(Response::new(HeartbeatReply {}))
    }

    async fn leave(&self, request: Request<LeaveRequest>) -> Result<Response<LeaveReply>, Status> {
        let registration = self.admitted()?;
        let reason = request.into_inner().reason;

        if let Some(state) = self.state.write().expect("state lock poisoned").as_mut() {
            state.departed = true;
            state.healthy = false;
        }
        self.changed.notify_one();

        tracing::info!(instance = registration.instance_id, reason, "plugin left");
        Ok(Response::new(LeaveReply {}))
    }

    type WatchSettingsStream = SettingsStream;

    /// W4.7: the settings it declared, as the deployment holds them, now and
    /// on every change.
    async fn watch_settings(
        &self,
        _request: Request<WatchSettingsRequest>,
    ) -> Result<Response<Self::WatchSettingsStream>, Status> {
        let declared = self.admitted()?.settings;
        Ok(Response::new(crate::streams::following(
            self.configuration.clone(),
            move |configuration| crate::streams::settings(&declared, configuration),
        )))
    }

    /// W4.10: who may use this plugin, asked as it.
    async fn read_plugin_access(
        &self,
        _request: Request<ReadPluginAccessRequest>,
    ) -> Result<Response<ReadPluginAccessReply>, Status> {
        self.admitted()?;
        self.access_table().await.map(Response::new)
    }

    type WatchAccountScopeStream = ScopeStream;

    /// W4.11: every account anybody may read or write through this plugin,
    /// now and on every change.
    async fn watch_account_scope(
        &self,
        _request: Request<WatchAccountScopeRequest>,
    ) -> Result<Response<Self::WatchAccountScopeStream>, Status> {
        self.admitted()?;
        Ok(Response::new(crate::streams::following(
            self.configuration.clone(),
            crate::streams::scope,
        )))
    }

    /// W4.12: a ticket filed for the person the plugin is serving, never as
    /// itself.
    async fn file_ticket(
        &self,
        request: Request<FileTicketRequest>,
    ) -> Result<Response<FileTicketReply>, Status> {
        self.file_ticket_for_person(request).await
    }

    /// W4.12: what became of the tickets this plugin filed.
    async fn list_filed_tickets(
        &self,
        request: Request<ListFiledTicketsRequest>,
    ) -> Result<Response<ListFiledTicketsReply>, Status> {
        self.filed_tickets_for_person(request).await
    }

    /// W4.13, contract v16: one unit of a kind of raw record moved, as the
    /// plugin itself for a window's move or acting for a person
    /// ([`crate::moves`]).
    async fn record_move(
        &self,
        request: Request<RecordMoveRequest>,
    ) -> Result<Response<RecordMoveReply>, Status> {
        self.record_move_reported(request).await
    }

    /// W4.14, contract v20: the prepared change a page was opened from, for
    /// the person whose page it is ([`crate::prepared`]).
    async fn read_prepared_call(
        &self,
        request: Request<meridian_pb::v1::ReadPreparedCallRequest>,
    ) -> Result<Response<meridian_pb::v1::ReadPreparedCallReply>, Status> {
        self.read_prepared_for_person(request).await
    }

    /// W6.31, contract v20: the person's own values of the settings the
    /// plugin declares `per_person`, saved for them ([`crate::prepared`]).
    async fn set_own_settings(
        &self,
        request: Request<meridian_pb::v1::SetOwnSettingsRequest>,
    ) -> Result<Response<meridian_pb::v1::SetOwnSettingsReply>, Status> {
        self.set_own_settings_for_person(request).await
    }

    /// W4.15, contract v21: one of the plugin's own acts, called as the
    /// service account its role runs as, from its autonomous work
    /// ([`crate::service_account`]).
    async fn call_as_service_account(
        &self,
        request: Request<meridian_pb::v1::CallAsServiceAccountRequest>,
    ) -> Result<Response<meridian_pb::v1::CallAsServiceAccountReply>, Status> {
        self.call_act_as_service_account(request).await
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn read_kept_state(
        &self,
        _request: Request<meridian_pb::v1::ReadKeptStateRequest>,
    ) -> Result<Response<meridian_pb::v1::ReadKeptStateReply>, Status> {
        Err(not_served("ReadKeptState"))
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn write_kept_state(
        &self,
        _request: Request<meridian_pb::v1::WriteKeptStateRequest>,
    ) -> Result<Response<meridian_pb::v1::WriteKeptStateReply>, Status> {
        Err(not_served("WriteKeptState"))
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn delete_kept_state(
        &self,
        _request: Request<meridian_pb::v1::DeleteKeptStateRequest>,
    ) -> Result<Response<meridian_pb::v1::DeleteKeptStateReply>, Status> {
        Err(not_served("DeleteKeptState"))
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn list_kept_state(
        &self,
        _request: Request<meridian_pb::v1::ListKeptStateRequest>,
    ) -> Result<Response<meridian_pb::v1::ListKeptStateReply>, Status> {
        Err(not_served("ListKeptState"))
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn now(
        &self,
        _request: Request<meridian_pb::v1::NowRequest>,
    ) -> Result<Response<meridian_pb::v1::NowReply>, Status> {
        Err(not_served("Now"))
    }

    /// Not served yet: answered `UNIMPLEMENTED`.
    async fn issue_agent_token(
        &self,
        _request: Request<meridian_pb::v1::IssueAgentTokenRequest>,
    ) -> Result<Response<meridian_pb::v1::IssueAgentTokenReply>, Status> {
        Err(not_served("IssueAgentToken"))
    }
}

/// An operation of the contract this sidecar does not serve yet.
fn not_served(operation: &str) -> Status {
    Status::unimplemented(format!("{operation} is not served by this sidecar yet"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_bus::MemoryBackend;

    mod not_served;
    use meridian_pb::plugin::v1::plugin_operations_server::PluginOperations;

    /// A contract of the shape the real one has, with a read-only role the
    /// real one has no rows for yet.
    fn contract() -> Contract {
        Contract::parse(
            "topic\tkind\tpublisher\tsubscriber\n\
             platform.street.command.record-holding\tcommand\tcustody\tstreet\n\
             platform.reference.event.instrument-missing\tevent\tcustody\tinstrument\n\
             platform.reference.query.resolve-identifier\tquery\tcustody\tinstrument\n\
             platform.custody.*.event.sync-status\tevent\tcustody\tdashboard\n\
             platform.reference.event.instrument-applied\tevent\tinstrument\tcustody\n\
             platform.street.event.*\tevent\tstreet\treporting\n",
            "name\tkind\ncustody\trole\nreporting\trole\noms\trole\nstreet\tcomponent\n",
        )
        .unwrap()
    }

    fn roles(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn sidecar() -> Sidecar {
        launched_as(Identity::new("custody-snaptrade-1", roles(&["custody"])))
    }

    /// A sidecar deployed to serve one particular plugin, its conductor
    /// answering the configuration of a sidecar no launch made.
    fn launched_as(identity: Identity) -> Sidecar {
        let bus = Arc::new(Bus::single(
            "sidecar-custody-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        crate::configuration::answer_unlaunched(&bus);
        Sidecar::under(&contract(), bus, "dep-local-1", identity)
    }

    fn statement() -> meridian_pb::plugin::v1::RecordHoldingsStatementParams {
        meridian_pb::plugin::v1::RecordHoldingsStatementParams {
            source: "snaptrade".into(),
            expected_rows: 1,
            ..Default::default()
        }
    }

    fn register_req() -> RegisterRequest {
        RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }
    }

    /// W4.1 (contract v25): a sidecar whose conductor answers the launch's
    /// configuration as given.
    fn configured(configuration: meridian_domain::v1::PluginConfiguration) -> Sidecar {
        let bus = Arc::new(Bus::single(
            "sidecar-custody-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        bus.serve(crate::configuration::PLUGIN_CONFIGURATION, move |_| {
            Ok((
                "meridian.v1.PluginConfiguration".into(),
                prost::Message::encode_to_vec(&configuration),
            ))
        });
        Sidecar::under(
            &contract(),
            bus,
            "dep-local-1",
            Identity::new("custody-snaptrade-1", roles(&["custody"])),
        )
    }

    fn uploaded() -> meridian_pb::v1::PluginDeclaration {
        meridian_pb::v1::PluginDeclaration {
            settings: vec![meridian_pb::v1::SettingDeclaration {
                name: "region".into(),
                label: "Region".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn v25(declaration: meridian_pb::v1::PluginDeclaration) -> RegisterRequest {
        RegisterRequest {
            schema_version: "v31".into(),
            settings: declaration.settings.clone(),
            declaration: Some(declaration),
            ..Default::default()
        }
    }

    async fn reply(sc: &Sidecar, request: RegisterRequest) -> RegisterReply {
        sc.register(Request::new(request))
            .await
            .unwrap()
            .into_inner()
    }

    #[tokio::test]
    async fn a_v25_registration_is_held_to_the_declaration_its_version_was_uploaded_with() {
        let launch = meridian_domain::v1::PluginConfiguration {
            plugin_instance_id: "custody-snaptrade-1".into(),
            declaration: Some(uploaded()),
            launched: true,
            ..Default::default()
        };
        // Equal: admitted.
        assert!(
            reply(&configured(launch.clone()), v25(uploaded()))
                .await
                .admitted
        );
        // A setting the version did not declare: refused naming it, with no
        // RefusalReason code, as a version out of range is.
        let mut more = uploaded();
        more.settings.push(meridian_pb::v1::SettingDeclaration {
            name: "extra".into(),
            ..Default::default()
        });
        let refused = reply(&configured(launch.clone()), v25(more.clone())).await;
        assert!(!refused.admitted);
        assert!(
            refused.refusal_reason.contains(
                "registers the setting extra, which its version did not declare, unlike the \
                 declaration its version was uploaded with"
            ),
            "{}",
            refused.refusal_reason
        );
        // The same difference on a live instance: admitted, a warning on its
        // Summary.
        let live = configured(launch);
        live.go_live(Arc::new(crate::live::Live::new(
            std::env::temp_dir(),
            live.clock.clone(),
        )));
        assert!(reply(&live, v25(more)).await.admitted);
        let warned = live.admitted().unwrap().tool_refusals;
        assert!(
            warned[0].starts_with(
                "a live instance differing from its version: it registers the setting extra"
            ),
            "{warned:?}"
        );
    }

    #[tokio::test]
    async fn a_v25_registration_of_a_version_uploaded_with_no_declaration_is_refused() {
        let launch = meridian_domain::v1::PluginConfiguration {
            plugin_instance_id: "custody-snaptrade-1".into(),
            launched: true,
            ..Default::default()
        };
        let refused = reply(&configured(launch), v25(uploaded())).await;
        assert!(!refused.admitted);
        assert!(
            refused
                .refusal_reason
                .contains("uploaded with no declaration"),
            "{}",
            refused.refusal_reason
        );
        // A sidecar no launch made, as a test harness starts one, holds
        // nothing to compare.
        let harnessed = meridian_domain::v1::PluginConfiguration {
            plugin_instance_id: "custody-snaptrade-1".into(),
            ..Default::default()
        };
        assert!(
            reply(&configured(harnessed), v25(uploaded()))
                .await
                .admitted
        );
    }

    /// A harness's sidecar (contract v25): no launch, its registration held
    /// to the declaration it was given, as a launched one's is.
    #[tokio::test]
    async fn a_harnessed_sidecar_holds_registration_to_the_declaration_it_was_given() {
        let harnessed = meridian_domain::v1::PluginConfiguration {
            plugin_instance_id: "custody-snaptrade-1".into(),
            ..Default::default()
        };
        let held = || configured(harnessed.clone()).held_to(uploaded());
        assert!(reply(&held(), v25(uploaded())).await.admitted);
        let mut more = uploaded();
        more.reads_external_accounts = true;
        let refused = reply(&held(), v25(more)).await;
        assert!(!refused.admitted);
        assert!(
            refused
                .refusal_reason
                .contains("a declaration whose reads_external_accounts differs"),
            "{}",
            refused.refusal_reason
        );
        // A catalogue launch's declaration wins over the one it was given.
        let launch = meridian_domain::v1::PluginConfiguration {
            plugin_instance_id: "custody-snaptrade-1".into(),
            declaration: Some(uploaded()),
            launched: true,
            ..Default::default()
        };
        let mut given = uploaded();
        given.secret_settings = vec!["other".into()];
        assert!(
            reply(&configured(launch).held_to(given), v25(uploaded()))
                .await
                .admitted
        );
    }

    /// Item 30 (approved 2026-11-15, numbers 2026-11-17): a plugin learns
    /// at registration which shard of its instance it serves and of how
    /// many -- the pods are identical -- and an instance of one pod is told
    /// 0 and 0; its report names the shard too.
    #[tokio::test]
    async fn a_shard_s_plugin_is_told_its_shard_and_the_count_at_registration() {
        let one = sidecar()
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(one.admitted);
        assert_eq!((one.shard, one.shards), (0, 0));
        let shard = sidecar().as_shard(Arc::new(crate::shards::Shards::new(1).of(3)));
        let told = shard
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(told.admitted);
        assert_eq!((told.shard, told.shards), (1, 3));
        assert_eq!(shard.report(0).shard, 1);
        // A standby alone is shard 0 of 1.
        let standby = sidecar().as_shard(Arc::new(crate::shards::Shards::new(0).of(1)));
        let told = standby
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!((told.shard, told.shards), (0, 1));
    }

    async fn admitted_sidecar() -> Sidecar {
        let sc = sidecar();
        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted);
        sc
    }

    #[tokio::test]
    async fn a_table_setting_is_admitted_only_with_its_columns_named_once_and_not_secret() {
        use meridian_pb::v1::{SettingColumn, SettingColumnType, SettingDeclaration, SettingType};
        let table = |columns: Vec<&str>, secret: bool| SettingDeclaration {
            name: "plan_code_links".into(),
            r#type: SettingType::Table as i32,
            secret,
            columns: columns
                .into_iter()
                .map(|name| SettingColumn {
                    name: name.into(),
                    r#type: SettingColumnType::Text as i32,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        for (declared, admitted) in [
            (table(vec!["account", "code"], false), true),
            (table(vec![], false), false),
            (table(vec!["code", "code"], false), false),
            (table(vec!["changed_by"], false), false),
            (table(vec!["code"], true), false),
        ] {
            let reply = sidecar()
                .register(Request::new(RegisterRequest {
                    settings: vec![declared],
                    ..register_req()
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(reply.admitted, admitted, "{}", reply.refusal_reason);
            if !admitted {
                assert!(reply.refusal_reason.contains("plan_code_links"));
            }
        }
    }

    #[tokio::test]
    async fn a_sidecar_reads_the_clock_its_bus_was_given() {
        // decisions/024: one clock for the deployment. A heartbeat stamped
        // from the wall clock would disagree with the messages this sidecar
        // publishes, which the bus stamps from the deployment's.
        let clock = Arc::new(meridian_clock::ManualClock::at(1_790_000_000_000_000_000));
        let bus = Arc::new(Bus::single(
            "sidecar-custody-1",
            Arc::new(MemoryBackend::new()),
            clock.clone(),
        ));
        crate::configuration::answer_unlaunched(&bus);
        let sc = Sidecar::under(
            &contract(),
            bus,
            "dep-local-1",
            Identity::new("custody-snaptrade-1", roles(&["custody"])),
        );
        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted);
        assert_eq!(
            sc.registration().unwrap().last_heartbeat_ns,
            1_790_000_000_000_000_000
        );
        clock.advance(5);
        assert_eq!(sc.clock().now_ns(), 1_790_000_000_000_000_005);
    }

    #[tokio::test]
    async fn a_sidecar_launched_with_a_name_that_is_not_a_role_admits_nobody() {
        // Refused, not admitted with nothing: a misspelt role would otherwise
        // be a plugin that registers and then fails at every publish.
        for launched in [roles(&["custdy"]), roles(&["custody", "street"])] {
            let sc = launched_as(Identity::new("mystery-1", launched.clone()));
            let reply = sc
                .register(Request::new(register_req()))
                .await
                .unwrap()
                .into_inner();
            assert!(!reply.admitted, "{launched:?} was admitted");
            assert!(reply.refusal_reason.contains("launched with"));
            assert!(sc.registration().is_none());
        }
    }

    #[tokio::test]
    async fn a_plugin_holding_no_role_is_admitted_with_no_topics() {
        // The reference plugin: registered, and refused everything it asks.
        for held in [roles(&[]), roles(&["oms"])] {
            let bus = Arc::new(Bus::single(
                "sidecar-custody-1",
                Arc::new(MemoryBackend::new()),
                Arc::new(meridian_clock::SystemClock),
            ));
            // Its statement's external account linked, so what refuses it is
            // the grant it does not hold.
            bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
                Ok((
                    "meridian.v1.PluginConfiguration".into(),
                    prost::Message::encode_to_vec(&meridian_domain::v1::PluginConfiguration {
                        links: vec![meridian_domain::v1::ExternalAccountLink {
                            plugin_instance_id: "reference-1".into(),
                            external_account_id: "ext-1".into(),
                            account_id: "ACC-1".into(),
                        }],
                        ..Default::default()
                    }),
                ))
            });
            let sc = Sidecar::under(
                &contract(),
                bus,
                "dep-local-1",
                Identity::new("reference-1", held.clone()),
            );
            let reply = sc
                .register(Request::new(register_req()))
                .await
                .unwrap()
                .into_inner();
            assert!(reply.admitted, "{held:?}: {}", reply.refusal_reason);
            assert!(reply.publish_grants.is_empty() && reply.subscribe_grants.is_empty());
            let refused = sc
                .record_holdings_statement(Request::new(
                    meridian_pb::plugin::v1::RecordHoldingsStatementParams {
                        external_account_id: "ext-1".into(),
                        ..statement()
                    },
                ))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        }
    }

    /// Contract v18, W4.1: a catalogue on a version not holding data, or one
    /// breaking the rules, refuses the registration naming it; a data plugin's
    /// catalogue within them registers.
    #[tokio::test]
    async fn a_catalogue_is_a_data_plugins_and_held_to_its_rules_at_registration() {
        use meridian_pb::v1::{Catalogue, DatasetDeclaration, PluginDeclaration};
        let catalogue = |zone: &str| PluginDeclaration {
            catalogue: Some(Catalogue {
                datasets: vec![DatasetDeclaration {
                    key: "daily".into(),
                    vendor: "Coinbase".into(),
                    data_types: vec!["meridian.v1.Price".into()],
                    modes: vec![1],
                    day_time_zone: zone.into(),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let register = |roles: &[&str], declaration: PluginDeclaration| {
            let bus = Arc::new(Bus::single(
                "sidecar-1",
                Arc::new(MemoryBackend::new()),
                Arc::new(meridian_clock::SystemClock),
            ));
            crate::configuration::answer_unlaunched(&bus);
            let sidecar = Sidecar::new(
                bus,
                "dep-local-1",
                Identity::new("plugin-1", roles.iter().map(|r| r.to_string()).collect()),
            );
            async move {
                sidecar
                    .register(Request::new(RegisterRequest {
                        schema_version: "v31".into(),
                        declaration: Some(declaration),
                        ..Default::default()
                    }))
                    .await
                    .unwrap()
                    .into_inner()
            }
        };
        let custody = register(&["custody"], catalogue("Etc/UTC")).await;
        assert!(
            !custody.admitted && custody.refusal_reason.contains("not data"),
            "{}",
            custody.refusal_reason
        );
        let zone = register(&["data"], catalogue("Mars/Base")).await;
        assert!(
            !zone.admitted && zone.refusal_reason.contains("day_time_zone"),
            "{}",
            zone.refusal_reason
        );
        let data = register(&["data"], catalogue("Etc/UTC")).await;
        assert!(data.admitted, "{}", data.refusal_reason);
    }

    /// W4.15, contract v21: the call goes to the dashboard as the plugin
    /// itself, nobody stamped, for this instance; its answer comes back as
    /// the dashboard gave it, a refusal by the same fields; a malformed call
    /// stops here.
    #[tokio::test]
    async fn an_act_called_as_the_roles_service_account_is_asked_of_the_dashboard_as_itself() {
        use meridian_pb::v1::{CallAsServiceAccountReply, CallAsServiceAccountRequest};
        use prost::Message as _;
        let bus = Arc::new(Bus::single(
            "custody-snaptrade-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
        let keeping = Arc::clone(&heard);
        bus.serve(
            crate::service_account::CALL_AS_SERVICE_ACCOUNT,
            move |envelope| {
                let asked = CallAsServiceAccountRequest::decode(&envelope.payload[..]).unwrap();
                let meta = envelope.meta.clone().unwrap_or_default();
                keeping.lock().unwrap().push((
                    asked.tool_name.clone(),
                    meta.acting_for_subject,
                    meta.publisher_instance_id,
                ));
                if asked.tool_name == "close_books" {
                    return Err(
                        "failed_precondition: [fields=tool_name] tool_name: close_books \
                                names no check tool"
                            .into(),
                    );
                }
                Ok((
                    "meridian.v1.CallAsServiceAccountReply".into(),
                    CallAsServiceAccountReply {
                        outcome: "prepared".into(),
                        prepared_call_id: "PC-01JAD3R5N8M00000000000001".into(),
                        answer_json: String::new(),
                    }
                    .encode_to_vec(),
                ))
            },
        );
        crate::configuration::answer_unlaunched(&bus);
        let sc = Sidecar::under(
            &contract(),
            Arc::clone(&bus),
            "dep-local-1",
            Identity::new("custody-snaptrade-1", roles(&["custody"])),
        );
        let reply = sc
            .register(Request::new(RegisterRequest {
                schema_version: "v31".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted, "{}", reply.refusal_reason);
        let call =
            |tool: &str, role: &str, arguments: &str, reason: &str| CallAsServiceAccountRequest {
                algorithm_id: Default::default(),
                role: role.into(),
                tool_name: tool.into(),
                arguments_json: arguments.into(),
                reason: reason.into(),
            };
        let answered = sc
            .call_act_as_service_account(Request::new(call(
                "record_note",
                "custody",
                "{}",
                "a note",
            )))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answered.outcome, "prepared");
        assert_eq!(answered.prepared_call_id, "PC-01JAD3R5N8M00000000000001");
        let refused = sc
            .call_act_as_service_account(Request::new(call(
                "close_books",
                "custody",
                "{}",
                "close",
            )))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            refused.message(),
            "tool_name: close_books names no check tool"
        );
        assert_eq!(
            *heard.lock().unwrap(),
            vec![
                (
                    "record_note".to_string(),
                    String::new(),
                    "custody-snaptrade-1".to_string()
                ),
                (
                    "close_books".to_string(),
                    String::new(),
                    "custody-snaptrade-1".to_string()
                ),
            ],
            "asked as the plugin itself, nobody stamped"
        );
        // Stopped at the sidecar, naming the field.
        for (asked, field) in [
            (call("record_note", "operations", "{}", "x"), "role"),
            (
                call("dashboard__make_prepared", "custody", "{}", "x"),
                "tool_name",
            ),
            (call("record_note", "custody", "[1]", "x"), "arguments_json"),
            (call("record_note", "custody", "{}", ""), "reason"),
        ] {
            let refused = sc
                .call_act_as_service_account(Request::new(asked))
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert!(
                refused.message().starts_with(&format!("{field}: ")),
                "{}",
                refused.message()
            );
        }
        let refused = sc
            .call_act_as_service_account(Request::new(call("record_note", "custody", "[1]", "x")))
            .await
            .unwrap_err();
        assert_eq!(
            refused.message(),
            "arguments_json: is not a JSON object: the act's typed record of inputs, an empty \
             object when it takes none"
        );
        assert_eq!(heard.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn admission_is_refused_for_a_contract_outside_the_range() {
        for declared in ["v1", "v30", "v32"] {
            let sc = sidecar();
            let mut req = register_req();
            req.schema_version = declared.into();

            let reply = sc.register(Request::new(req)).await.unwrap().into_inner();
            assert!(!reply.admitted, "{declared} was admitted");
            // Both halves: what was declared, and what would be accepted.
            assert!(reply.refusal_reason.contains(declared));
            assert!(reply.refusal_reason.contains("v31 through v31"));
            assert!(sc.registration().is_none());
        }
    }

    #[tokio::test]
    async fn a_plugin_built_on_the_current_contract_registers_with_the_version_it_gave() {
        let sc = sidecar();
        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted, "{}", reply.refusal_reason);
        let registered = sc.registration().expect("registered");
        assert_eq!(registered.contract_version, "v31");
    }

    #[tokio::test]
    async fn a_plugin_that_declares_no_contract_is_no_longer_admitted() {
        // It was, until 2026-09-21, which made omitting the version the safest
        // thing a vendor could do.
        let sc = sidecar();
        let mut req = register_req();
        req.schema_version = String::new();

        let reply = sc.register(Request::new(req)).await.unwrap().into_inner();
        assert!(!reply.admitted);
        assert!(reply
            .refusal_reason
            .contains("declared no contract version"));
    }

    #[tokio::test]
    async fn admission_returns_the_grants_so_a_plugin_can_fail_at_startup() {
        let sc = sidecar();
        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();

        assert!(reply.admitted);
        assert_eq!(reply.deployment_id, "dep-local-1");
        assert!(reply
            .publish_grants
            .contains(&"platform.street.command.record-holding".to_string()));
        assert_eq!(
            reply.subscribe_grants,
            vec!["platform.reference.event.instrument-applied".to_string()]
        );
    }

    #[tokio::test]
    async fn a_plugin_cannot_ask_to_be_a_role_it_was_not_launched_as() {
        // The hole this closed: the plugin used to supply its role, so a
        // read-only plugin could ask to be a connector and be admitted with
        // write grants. There is now nothing in the request that could ask.
        let sc = launched_as(Identity::new("reporting-1", roles(&["reporting"])));

        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();

        assert!(reply.admitted);
        assert_eq!(reply.roles, vec!["reporting".to_string()]);
        assert_eq!(reply.instance_id, "reporting-1");
        assert!(reply.publish_grants.is_empty());
        assert!(!sc
            .registration()
            .unwrap()
            .grants
            .may_publish("platform.street.command.record-holding"));
    }

    #[tokio::test]
    async fn the_reply_tells_a_plugin_what_it_was_launched_as() {
        // So a plugin can stop at startup when it is not what it expected to
        // be, rather than running as something else and finding out by refusal.
        let sc = launched_as(Identity::new(
            "custody-snaptrade-1",
            roles(&["custody", "reporting"]),
        ));

        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();

        assert!(reply.admitted);
        assert_eq!(reply.instance_id, "custody-snaptrade-1");
        assert_eq!(reply.roles, roles(&["custody", "reporting"]));
        // Both roles' grants, the union the plugin will actually be held to.
        assert!(reply
            .publish_grants
            .contains(&"platform.street.command.record-holding".to_string()));
        assert!(reply
            .subscribe_grants
            .contains(&"platform.street.event.*".to_string()));
    }

    #[tokio::test]
    async fn the_same_plugin_may_register_again_after_a_restart() {
        let sc = admitted_sidecar().await;

        // A plugin that restarted reconnects. There is nothing for it to
        // reassert, so this is idempotent by construction.
        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted);
        assert_eq!(reply.instance_id, "custody-snaptrade-1");
    }

    #[tokio::test]
    async fn a_sidecar_is_free_again_once_its_plugin_leaves() {
        let sc = admitted_sidecar().await;
        sc.leave(Request::new(LeaveRequest::default()))
            .await
            .unwrap();

        let reply = sc
            .register(Request::new(register_req()))
            .await
            .unwrap()
            .into_inner();
        assert!(
            reply.admitted,
            "refused after the first plugin left: {}",
            reply.refusal_reason
        );
    }

    #[tokio::test]
    async fn nothing_works_before_registering() {
        let sc = sidecar();
        let err = sc
            .record_holdings_statement(Request::new(statement()))
            .await
            .unwrap_err();

        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn heartbeat_records_what_the_plugin_reports() {
        let sc = admitted_sidecar().await;
        sc.heartbeat(Request::new(HeartbeatRequest {
            healthy: false,
            detail: "brokerage credentials rejected".into(),
            ..Default::default()
        }))
        .await
        .unwrap();

        let state = sc.registration().unwrap();
        assert!(!state.healthy);
        assert!(state.last_heartbeat_ns > 0);
    }

    #[tokio::test]
    async fn leaving_closes_the_instance_to_further_work() {
        let sc = admitted_sidecar().await;
        sc.leave(Request::new(LeaveRequest {
            reason: "shutting down for redeploy".into(),
        }))
        .await
        .unwrap();

        assert!(sc.registration().unwrap().departed);

        let err = sc
            .record_holdings_statement(Request::new(statement()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }
}
