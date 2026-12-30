//! The generation floor, and a member's raise of the generation when it
//! finds the control database on a new timeline (the restore orchestrator
//! 5.2-5.4; M2 6.4).
//!
//! No generation is used until a copy of it is held outside the control
//! database, where a later raise must read it (M2 10.3). That copy is a
//! ConfigMap in the release's namespace, `<release>-generation-floor`: the
//! chart makes it empty and keeps it, and the seat holders may get and
//! update that one object. A raise reads the floor and the record's row,
//! takes g' one above the greater, writes g' to the floor conditional on
//! the `resourceVersion` it read (lost the race: read again), and only then
//! calls the one raise function with g' as its floor, from the row it read:
//! one compare-and-set, so where another member's raise landed first this
//! one is refused and the timeline is raised once. Where the API server
//! does not answer, the raise waits and says so ([`WAITING`]), failing
//! closed: no seat is taken at g' until its floor is written.
//!
//! The floor's keys: `floor`, the highest generation issued; `deployment`;
//! `raises`, the newest [`RAISES_KEPT`] raises (generation, cause, at, by,
//! and for a 6.4 raise the control database's identity it answers, its
//! system identifier and timeline) as JSON; a member that finds that
//! identity answered there raises nothing. A floor that does not read as
//! one is never taken as 0.

use meridian_changes::generation::{
    Raise, Session, Unread, CONTROL_FIRST_IDENTITY, CONTROL_TIMELINE,
};
use meridian_changes::token::next_generation;

use crate::lease::{KubeLeases, Wrote};

/// What a 6.4 raise says while the API server does not answer.
pub const WAITING: &str = "generation raise waiting for the Kubernetes API";

/// What a look says where the control database has no identity: a server
/// in recovery, a standby not yet promoted (`timeline::database_identity`
/// reads `''` there). A session opened on a standby stays open through its
/// promotion, so nothing is raised or taken on it until it answers one
/// (the CTO's condition 2a, 2026-12-13).
pub const IN_RECOVERY: &str = "the control database is in recovery and has no identity yet: \
     no generation is raised and no seat taken on it until it answers one";

/// What a member told no generation floor says while the record names no
/// raise for the control database's identity (DL 2026-12-21, condition
/// 4): it raises nothing, and waits for the member that is told the floor.
// INTERIM(v32): said in the member's log alone, while `meridian status` shows ready counts, until the CLI's next release prints it for each pod that waits
pub const WAITS_FOR_THE_RAISE: &str = "the record names no raise answering it yet: this member is \
     told no generation floor and raises nothing; the member told the floor (the conductor) \
     raises for it, and no seat is taken on it until that raise lands (M2 6.4)";

/// How many raises the floor lists, newest last.
pub const RAISES_KEPT: usize = 64;

/// The generation the record is made at.
const FIRST_GENERATION: u32 = 1;

/// How many times a raise reads the floor again after losing the write to
/// another raise, before it says so and waits.
const RACES_AT_MOST: usize = 8;

/// The floor as read: its keys, and the version a write is conditional on.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Floor {
    /// The highest generation issued; 0 where none was written yet.
    pub floor: u32,
    pub deployment: String,
    pub raises: Vec<serde_json::Value>,
    pub resource_version: String,
    /// The object's metadata as read, written back with the data.
    pub metadata: serde_json::Value,
}

/// The Kubernetes API, as far as the floor needs it. The real one is
/// [`KubeFloors`]; tests stand one in memory.
pub trait Floors: Send + Sync {
    /// The floor, or `None` where the object is not there.
    fn get(&self) -> impl std::future::Future<Output = Result<Option<Floor>, String>> + Send;
    /// Replace it, conditional on `floor.resource_version`.
    fn update(
        &self,
        floor: &Floor,
    ) -> impl std::future::Future<Output = Result<Wrote, String>> + Send;
}

/// The control database's record, as a raise needs it.
pub trait ControlRecord: Send {
    /// The record's generation now.
    /// A login that may not read it is told by its type
    /// ([`Unread::NoRight`]), here and in [`Self::names`].
    fn generation(&mut self) -> impl std::future::Future<Output = Result<u32, Unread>> + Send;
    /// Call the one raise function, under `cause` (`control-timeline` or
    /// `control-first-identity`), floor g', from the generation this raise
    /// read (`expected`).
    fn raise(
        &mut self,
        cause: &'static str,
        expected: u32,
        generation: u32,
    ) -> impl std::future::Future<Output = Raise> + Send;
    /// Whether a raise to `generation` landed (M2 2.3's read-back).
    fn landed(
        &mut self,
        generation: u32,
    ) -> impl std::future::Future<Output = Result<bool, String>> + Send;
    /// Whether the record names the identity this raise answers as the one
    /// its newest 6.4 raise answered, compared by the server (DL
    /// 2026-12-21, condition 2).
    fn names(&mut self) -> impl std::future::Future<Output = Result<bool, Unread>> + Send;
}

/// The record through a blocking client, each call on a session of its own
/// made afresh, off the runtime: the raise runs on the member's runtime,
/// where a blocking client's every call (its connect and its drop too)
/// would panic (review-b1-pr1 F2). A call whose outcome is not known is so
/// read back on a new session, which first ends the session the raise was
/// sent on (F5). Raises are rare, so a session a call is cheap.
///
/// Every call is bounded by its session's own bounds (review-b1-pr1 N2): it
/// connects within a store's ([`meridian_changes::DATABASE_GIVE_UP`], with
/// its socket's user timeout and keepalives, so a peer gone mid-call is
/// noticed), and runs each statement within a serving session's
/// ([`meridian_changes::serving::STATEMENT_TIMEOUT`]). A call past a bound
/// is not known and says which statement. No timer of its own is set
/// around the blocking thread: that would be a second source of time (S12),
/// and would leave the thread and its session running behind it.
///
/// A record [`Self::answering`] an identity makes each call only on a
/// session whose control database is that identity (review-b1-pr2-r2-b
/// F2): the floor's entry names the identity the row was read and raised
/// on, never one only the take's session read.
pub struct Reconnecting {
    config: postgres::Config,
    tls: meridian_changes::tls::DatabaseTls,
    /// The session the last raise was sent on, for its read-back to end.
    sent: std::sync::Arc<std::sync::Mutex<Sent>>,
    /// The identity its calls answer, and how a session's is read.
    answering: Option<(String, std::sync::Arc<IdentityOf>)>,
}

/// Where the last raise was sent.
#[derive(Debug, Default)]
enum Sent {
    /// Nowhere yet.
    #[default]
    Nothing,
    /// On this session.
    On(Session),
}

impl Reconnecting {
    /// The record at `url`, through a store's own database configuration
    /// ([`meridian_changes::database_config`]: its connect timeout, its
    /// TLS).
    pub fn at(url: &str) -> Result<Self, String> {
        Ok(Self::with(
            meridian_changes::database_config(url)
                .map_err(|failed| format!("the record's database URL: {failed}"))?,
            meridian_changes::tls::database_tls()
                .map_err(|failed| format!("the record's database TLS: {failed}"))?,
        ))
    }

    /// The record through `config` and `tls`, as [`Self::at`] reads them.
    pub(crate) fn with(config: postgres::Config, tls: meridian_changes::tls::DatabaseTls) -> Self {
        Self {
            config,
            tls,
            sent: std::sync::Arc::default(),
            answering: None,
        }
    }

    /// The same record, each call of it made only on a session whose
    /// control database is `identity`, as `read` reads it there.
    fn answering(mut self, identity: &str, read: std::sync::Arc<IdentityOf>) -> Self {
        self.answering = Some((identity.to_string(), read));
        self
    }

    /// `op` on a new session, on a blocking thread: one on the identity
    /// this record answers, where it answers one, else nothing is run
    /// there and the call says so.
    async fn off_runtime<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut postgres::Client) -> Result<T, Unread> + Send + 'static,
    ) -> Result<T, Unread> {
        let (config, tls) = (self.config.clone(), self.tls.clone());
        let answering = self.answering.clone();
        tokio::task::spawn_blocking(move || {
            let mut client = opened(&config, tls)?;
            if let Some((identity, read)) = &answering {
                let on = read(&mut client)?;
                if on != *identity {
                    return Err(Unread::Failed(format!(
                        "the raise answers the control database's identity {identity}, and a \
                         session of its own reached {on:?}: nothing is read or raised there"
                    )));
                }
            }
            op(&mut client)
        })
        .await
        .map_err(|failed| format!("the record's call did not finish: {failed}"))?
    }
}

/// A session on the record, its statements bounded.
pub(crate) fn opened(
    config: &postgres::Config,
    tls: meridian_changes::tls::DatabaseTls,
) -> Result<postgres::Client, Unread> {
    session("the record", config, tls)
}

/// A session on `on`, its statements bounded. One not made says the
/// server's own words and its SQLSTATE where it answered
/// ([`meridian_changes::serving::described`]): the client's word for every
/// refusal is "db error", and a server shutting down, one still starting
/// and a login refused are told apart only underneath it. One refused for
/// a right its login lacks (SQLSTATE 42501: no CONNECT on the database) is
/// told by its type ([`Unread::NoRight`]).
pub(crate) fn session(
    on: &str,
    config: &postgres::Config,
    tls: meridian_changes::tls::DatabaseTls,
) -> Result<postgres::Client, Unread> {
    // Ended with its ask, where one is given up on (`answering::until`).
    let opens = meridian_changes::answering::Opens::new(config.clone(), tls, None);
    let mut client = opens.open().map_err(|failed| {
        let words = format!(
            "the connect to {on}: {}",
            meridian_changes::serving::described(&failed)
        );
        Unread::of(&failed, words)
    })?;
    client
        .batch_execute(&format!(
            "SET statement_timeout = {}",
            meridian_changes::serving::STATEMENT_TIMEOUT.as_millis()
        ))
        .map_err(|failed| {
            let words = format!(
                "the session's SET statement_timeout: {}",
                meridian_changes::serving::described(&failed)
            );
            Unread::of(&failed, words)
        })?;
    Ok(client)
}

impl ControlRecord for Reconnecting {
    async fn generation(&mut self) -> Result<u32, Unread> {
        self.off_runtime(meridian_changes::generation::generation)
            .await
    }

    async fn raise(&mut self, cause: &'static str, expected: u32, generation: u32) -> Raise {
        *self.sent.lock().unwrap_or_else(|held| held.into_inner()) = Sent::Nothing;
        let sent = std::sync::Arc::clone(&self.sent);
        let raised = self
            .off_runtime(move |client| {
                let on = meridian_changes::generation::session(client)?;
                *sent.lock().unwrap_or_else(|held| held.into_inner()) = Sent::On(on);
                Ok(meridian_changes::generation::call(
                    client, cause, None, expected, generation,
                ))
            })
            .await;
        // Not connected, or the call did not finish: not known, and read
        // back like any other, on a session of its own. Not connected for
        // a right its login lacks: nothing sent, and told by its type.
        match raised {
            Ok(raised) => raised,
            Err(Unread::NoRight(words)) => Raise::NoRight(words),
            Err(Unread::Failed(words)) => Raise::NotKnown(words),
        }
    }

    async fn landed(&mut self, generation: u32) -> Result<bool, String> {
        let lost = match &*self.sent.lock().unwrap_or_else(|held| held.into_inner()) {
            Sent::On(session) => Some(session.clone()),
            Sent::Nothing => None,
        };
        self.off_runtime(move |client| {
            meridian_changes::generation::landed(client, generation, lost.as_ref())
                .map_err(Unread::Failed)
        })
        .await
        .map_err(String::from)
    }

    async fn names(&mut self) -> Result<bool, Unread> {
        self.off_runtime(meridian_changes::generation::identity_answered)
            .await
    }
}

/// How a member's raise ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Raised {
    /// The record's generation is g' now, read back where the call's outcome
    /// was not known.
    Won(u32),
    /// The function refused it: another raise got there first (the row
    /// moved from what this one read), its words.
    Refused(String),
    /// This identity was answered already: the floor lists a raise for it,
    /// to this generation, and the record holds that generation or more.
    Answered(u32),
}

/// A member's raise of the generation on a new control timeline (M2 6.4):
/// the floor first, then the record. The floor's entry for the raise names
/// the database identity it answers -- the control database's system
/// identifier and timeline, as `meridian_changes::timeline::database_identity`
/// reads them -- and a member that finds `identity` answered there, by a
/// raise the record holds, raises nothing ([`Raised::Answered`]). The
/// timeline alone would not do: a database replaced under a new system
/// identifier numbers its timelines from 1 again (review-b1-pr2-4a F2).
/// An `Err` holds nothing and says why it waits: the API server
/// ([`WAITING`]), the record, or a raise not settled -- or, told by its
/// type ([`Unread::NoRight`], SQLSTATE 42501, never the words), that this
/// member's login lacks a right the look needs, which no wait settles.
///
/// The record names the identity it answered too, written by the server in
/// the raise's transaction (DL 2026-12-21): the floor's entry alone answers
/// nothing, and a raise the floor lists for an identity the record does not
/// name -- one made before the record kept it -- is raised again, once.
///
/// An identity never answered raises, the first one a deployment's members
/// look at too (the coordinator and the CTO, 2026-12-13: fails safe; a lost
/// and remade floor then a lost tail is the case the floor is for). Where
/// the floor lists no earlier 6.4 raise its cause is
/// [`CONTROL_FIRST_IDENTITY`], so the record says no timeline changed. An
/// empty identity -- a server in recovery, a standby not yet promoted --
/// raises nothing and answers nothing ([`IN_RECOVERY`]).
pub async fn raise_for_new_timeline(
    floors: &impl Floors,
    record: &mut impl ControlRecord,
    identity: &str,
    by: &str,
    at: &str,
) -> Result<Raised, Unread> {
    if identity.is_empty() {
        return Err(IN_RECOVERY.to_string().into());
    }
    for _ in 0..RACES_AT_MOST {
        let Some(mut floor) = floors
            .get()
            .await
            .map_err(|failed| format!("{WAITING}: {failed}"))?
        else {
            return Err(format!(
                "{WAITING}: the generation floor is not there (the chart makes it)"
            )
            .into());
        };
        let row = record.generation().await?;
        // Answered only where the floor lists the identity and the record
        // names it (DL 2026-12-21, condition 2): a record whose raise came
        // before it kept the identity names none, and its members that
        // raise nothing wait on it, so it is raised once more.
        if let Some(answered) = answered(&floor, identity, row) {
            if record.names().await? {
                return Ok(Raised::Answered(answered));
            }
        }
        // A raise the floor lists for this identity that the record does
        // not hold yet -- another member's in flight, or one that ended
        // after its floor write -- is completed, never raised past
        // (review-b1-pr2-r2-b F1): the floor holds its generation already,
        // so the function is called with it, under its cause, and nothing
        // more is listed. Where that member's own call lands first this
        // one is refused, and the next look finds the identity answered.
        let (cause, raised) = match listed_ahead(&floor, identity, row) {
            Some(listed) => listed,
            None => {
                let raised =
                    next_generation(floor.floor.max(row)).map_err(|past| past.to_string())?;
                let cause = if floor.raises.iter().any(answers_a_timeline) {
                    CONTROL_TIMELINE
                } else {
                    CONTROL_FIRST_IDENTITY
                };
                floor.floor = raised;
                floor.raises.push(serde_json::json!({
                    "generation": raised, "cause": cause, "database_identity": identity,
                    "at": at, "by": by,
                }));
                let over = floor.raises.len().saturating_sub(RAISES_KEPT);
                floor.raises.drain(..over);
                match floors
                    .update(&floor)
                    .await
                    .map_err(|failed| format!("{WAITING}: {failed}"))?
                {
                    Wrote::Conflict => continue,
                    Wrote::Done(_) => {}
                }
                (cause, raised)
            }
        };
        return landed(record, cause, row, raised).await;
    }
    Err(
        format!("the generation floor was written by another raise {RACES_AT_MOST} times running")
            .into(),
    )
}

/// The raise from `row` to `raised` called, and read back where its outcome
/// is not known.
async fn landed(
    record: &mut impl ControlRecord,
    cause: &'static str,
    row: u32,
    raised: u32,
) -> Result<Raised, Unread> {
    match record.raise(cause, row, raised).await {
        Raise::Won(written) => Ok(Raised::Won(written)),
        Raise::Refused(words) => Ok(Raised::Refused(words)),
        Raise::NoRight(words) => Err(Unread::NoRight(words)),
        Raise::NotKnown(why) => match record.landed(raised).await {
            Ok(true) => Ok(Raised::Won(raised)),
            // A floor is ahead of the row: harmless, generations may skip
            // (M2 2.3).
            Ok(false) => Err(format!("the raise to generation {raised} did not land: {why}").into()),
            Err(failed) => Err(format!(
                "the raise to generation {raised} is not known ({why}) and was not read back: {failed}"
            )
            .into()),
        },
    }
}

/// [`raise_for_new_timeline`] where the deployment keeps no floor
/// ([`crate::record::NO_FLOOR`]): an identity the record names is answered,
/// and any other raises one above the row, once, by the record's own compare.
///
/// The floor is for a generation that outlives the control database's loss
/// of it: a store in another database still holds heads at it, and a raise
/// from the row alone would issue it twice. Where one Postgres holds the
/// record and every store, the loss takes the heads with the row, so no head
/// is at a generation the row does not hold or pass. What a process still
/// running holds in memory is not covered: a database restored to an earlier
/// point is started with its members stopped.
///
/// With no floor to say whether a timeline was answered before, a record
/// still at its first generation answers its first identity, and any later
/// one a new timeline.
pub async fn raise_by_the_record(
    record: &mut impl ControlRecord,
    identity: &str,
) -> Result<Raised, Unread> {
    if identity.is_empty() {
        return Err(IN_RECOVERY.to_string().into());
    }
    let row = record.generation().await?;
    if record.names().await? {
        return Ok(Raised::Answered(row));
    }
    let raised = next_generation(row).map_err(|past| past.to_string())?;
    let cause = if row <= FIRST_GENERATION {
        CONTROL_FIRST_IDENTITY
    } else {
        CONTROL_TIMELINE
    };
    landed(record, cause, row, raised).await
}

/// The generation of a raise the floor lists for `identity` that the record
/// holds (`row` at or above it): the timeline was answered by it, and the
/// member that finds it raises nothing (M2 6.4: the first member to connect
/// raises, once). One whose call did not land, the floor ahead of the row,
/// answered nothing.
fn answered(floor: &Floor, identity: &str, row: u32) -> Option<u32> {
    floor
        .raises
        .iter()
        .filter(|raise| {
            answers_a_timeline(raise) && raise["database_identity"].as_str() == Some(identity)
        })
        .filter_map(|raise| {
            raise["generation"]
                .as_u64()
                .and_then(|g| u32::try_from(g).ok())
        })
        .filter(|generation| *generation <= row)
        .max()
}

/// The 6.4 raise the floor lists for `identity` that the record does not
/// hold yet (`row` below its generation), where it is the floor's own
/// generation: its cause and its generation, for the member that finds it
/// to complete. One the floor has since passed is not completed -- the
/// record is never raised to below its floor -- and the timeline is raised
/// anew.
fn listed_ahead(floor: &Floor, identity: &str, row: u32) -> Option<(&'static str, u32)> {
    floor
        .raises
        .iter()
        .filter(|raise| raise["database_identity"].as_str() == Some(identity))
        .find_map(|raise| {
            let cause = [CONTROL_TIMELINE, CONTROL_FIRST_IDENTITY]
                .into_iter()
                .find(|cause| raise["cause"] == *cause)?;
            let generation = u32::try_from(raise["generation"].as_u64()?).ok()?;
            (generation > row && generation == floor.floor).then_some((cause, generation))
        })
}

/// Whether a raise the floor lists is a 6.4 raise, of either cause.
fn answers_a_timeline(raise: &serde_json::Value) -> bool {
    raise["cause"] == CONTROL_TIMELINE || raise["cause"] == CONTROL_FIRST_IDENTITY
}

/// The floor in a ConfigMap's JSON. A key that is there and does not read
/// is an error, never 0.
pub fn floor_of(map: &serde_json::Value) -> Result<Floor, String> {
    let data = &map["data"];
    let floor = match data.get("floor").and_then(|v| v.as_str()) {
        None => 0,
        Some(said) => said
            .parse::<u32>()
            .map_err(|_| format!("the generation floor reads {said:?}, not a generation"))?,
    };
    let raises = match data.get("raises").and_then(|v| v.as_str()) {
        None => Vec::new(),
        Some(said) => serde_json::from_str(said)
            .map_err(|failed| format!("the generation floor's raises do not read: {failed}"))?,
    };
    let mut metadata = map["metadata"].clone();
    if let Some(kept) = metadata.as_object_mut() {
        kept.remove("managedFields");
    }
    Ok(Floor {
        floor,
        deployment: data
            .get("deployment")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        raises,
        resource_version: map["metadata"]["resourceVersion"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        metadata,
    })
}

/// The ConfigMap's JSON for a floor: its metadata as read, with the version
/// the write is conditional on. A member told no deployment ID -- one not
/// rolled since the deployment was registered -- keeps the ID the floor
/// holds (review-b1-pr2-r2-b F4; the restore orchestrator 5.2).
pub fn map_of(floor: &Floor, deployment: &str) -> serde_json::Value {
    let deployment = match deployment {
        "" => floor.deployment.as_str(),
        told => told,
    };
    let mut metadata = floor.metadata.as_object().cloned().unwrap_or_default();
    metadata.insert(
        "resourceVersion".into(),
        serde_json::json!(floor.resource_version),
    );
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata,
        "data": {
            "floor": floor.floor.to_string(),
            "deployment": deployment,
            "raises": serde_json::Value::Array(floor.raises.clone()).to_string(),
        }
    })
}

/// The floor through the API server, by the Leases' client.
pub struct KubeFloors {
    pub api: std::sync::Arc<KubeLeases>,
    /// `<release>-generation-floor`.
    pub name: String,
    /// This deployment's ID, written with the floor.
    pub deployment: String,
}

impl Floors for KubeFloors {
    async fn get(&self) -> Result<Option<Floor>, String> {
        let (status, body) = self
            .api
            .core_object(reqwest::Method::GET, "configmaps", &self.name, None)
            .await?;
        match status {
            404 => Ok(None),
            200..=299 => serde_json::from_str::<serde_json::Value>(&body)
                .map_err(|failed| format!("the generation floor: {failed}"))
                .and_then(|map| floor_of(&map).map(Some)),
            _ => Err(format!("GET the generation floor -> {status}")),
        }
    }

    async fn update(&self, floor: &Floor) -> Result<Wrote, String> {
        let body = map_of(floor, &self.deployment).to_string();
        let (status, body) = self
            .api
            .core_object(reqwest::Method::PUT, "configmaps", &self.name, Some(body))
            .await?;
        match status {
            409 => Ok(Wrote::Conflict),
            200..=299 => serde_json::from_str::<serde_json::Value>(&body)
                .map(|map| {
                    Wrote::Done(
                        map["metadata"]["resourceVersion"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string(),
                    )
                })
                .map_err(|failed| format!("the generation floor: {failed}")),
            _ => Err(format!("PUT the generation floor -> {status}")),
        }
    }
}

/// A seat holder's look at the control database's timeline (M2 6.4; the
/// coordinator and the CTO, 2026-12-13): taken on every session its seat's
/// take path opens -- the take's, and the read-back's after an answer was
/// lost -- before anything that session answers is used. It reads the
/// control database's identity there; one this member found answered
/// already passes; any other is answered through
/// [`raise_for_new_timeline`] first, and the session is used only once
/// that answered or won. A raise refused (another member's landed first) is
/// looked at again, once; refused again, or an error -- the API server not
/// answering ([`WAITING`]), the record, a raise not settled -- and the
/// session is not used: the take waits, holding nothing, and its retry
/// rides the lease's next tick. An empty identity ([`IN_RECOVERY`]) raises
/// nothing and takes nothing.
///
/// A member told no floor -- a store with no Lease (DL 2026-12-21,
/// condition 4) -- raises nothing ([`Look::waiting`]): its look passes a
/// session only where the record names the session's identity as the one
/// its newest 6.4 raise answered, compared by the server, and otherwise
/// says who raises ([`WAITS_FOR_THE_RAISE`]). It holds no API client.
pub struct Look {
    /// None: a waiter's, which raises nothing.
    raise: Option<Box<RaiseFor>>,
    /// How the take's session reads its identity.
    identity: std::sync::Arc<IdentityOf>,
    /// How the raise's own sessions read theirs.
    raised_on: std::sync::Arc<IdentityOf>,
    /// The identity this member found answered last.
    answered: std::sync::Mutex<Option<String>>,
}

/// A raise for an identity, its own sessions' identities read by the
/// second; blocking.
type RaiseFor = dyn Fn(&str, &std::sync::Arc<IdentityOf>) -> Result<Raised, Unread> + Send + Sync;

/// How a session's control-database identity is read.
type IdentityOf = dyn Fn(&mut postgres::Client) -> Result<String, Unread> + Send + Sync;

/// A session's own identity, as the server says it.
fn own_identity(client: &mut postgres::Client) -> Result<String, Unread> {
    meridian_changes::timeline::database_identity(client).map_err(|failed| {
        let words = format!(
            "the control database's identity was not read: {}",
            meridian_changes::serving::described(&failed)
        );
        Unread::of(&failed, words)
    })
}

impl std::fmt::Debug for Look {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Look").finish_non_exhaustive()
    }
}

impl Look {
    /// The look through `floors`, raising the record at `url` (a store's
    /// own database configuration, as [`Reconnecting::at`] reads it) for
    /// `by`, this member. The identity is the session's own
    /// (`meridian_changes::timeline::database_identity`), and the raise is
    /// made only on sessions that read the same one (F2).
    pub fn at<F: Floors + 'static>(url: &str, floors: F, by: String) -> Result<Self, String> {
        let config = meridian_changes::database_config(url)
            .map_err(|failed| format!("the record's database URL: {failed}"))?;
        let tls = meridian_changes::tls::database_tls()
            .map_err(|failed| format!("the record's database TLS: {failed}"))?;
        let floors = std::sync::Arc::new(floors);
        let own: std::sync::Arc<IdentityOf> = std::sync::Arc::new(own_identity);
        Ok(Self {
            raise: Some(Box::new(
                move |identity: &str, read: &std::sync::Arc<IdentityOf>| {
                    let floors = std::sync::Arc::clone(&floors);
                    let mut record = Reconnecting::with(config.clone(), tls.clone())
                        .answering(identity, std::sync::Arc::clone(read));
                    let (identity, by) = (identity.to_string(), by.clone());
                    blocking(async move {
                        let at = crate::lease::micro_time(crate::now_ns());
                        raise_for_new_timeline(&*floors, &mut record, &identity, &by, &at).await
                    })
                },
            )),
            identity: std::sync::Arc::clone(&own),
            raised_on: own,
            answered: std::sync::Mutex::default(),
        })
    }

    /// The look of the conductor where no floor is kept: raising the record at
    /// `url` by the record alone ([`raise_by_the_record`]), with no API
    /// client.
    pub fn keeping_none(url: &str) -> Result<Self, String> {
        let config = meridian_changes::database_config(url)
            .map_err(|failed| format!("the record's database URL: {failed}"))?;
        let tls = meridian_changes::tls::database_tls()
            .map_err(|failed| format!("the record's database TLS: {failed}"))?;
        Ok(Self {
            raise: Some(Box::new(
                move |identity: &str, read: &std::sync::Arc<IdentityOf>| {
                    let mut record = Reconnecting::with(config.clone(), tls.clone())
                        .answering(identity, std::sync::Arc::clone(read));
                    let identity = identity.to_string();
                    blocking(async move { raise_by_the_record(&mut record, &identity).await })
                },
            )),
            ..Self::waiting()
        })
    }

    /// The look of a member told no floor: it raises nothing, reads no
    /// floor and holds no API client, and passes a session only where the
    /// record names its identity as answered (DL 2026-12-21, condition 4).
    pub fn waiting() -> Self {
        let own: std::sync::Arc<IdentityOf> = std::sync::Arc::new(own_identity);
        Self {
            raise: None,
            identity: std::sync::Arc::clone(&own),
            raised_on: own,
            answered: std::sync::Mutex::default(),
        }
    }

    /// Whether this look raises: a member told the floor's.
    pub fn raises(&self) -> bool {
        self.raise.is_some()
    }

    /// The same look, the identity read by `identity` in place of a
    /// session's own, on the take's session and on the raise's: what a
    /// test plants a new timeline with.
    #[cfg(any(test, feature = "fakes"))]
    pub fn reading_identity<I>(mut self, identity: I) -> Self
    where
        I: Fn(&mut postgres::Client) -> Result<String, String> + Send + Sync + 'static,
    {
        self.identity = std::sync::Arc::new(move |client: &mut postgres::Client| {
            identity(client).map_err(Unread::Failed)
        });
        self.raised_on = std::sync::Arc::clone(&self.identity);
        self
    }

    /// The same look, the take's session alone reading `identity`, the
    /// raise's sessions still reading their own: what a test parts the two
    /// with.
    #[cfg(any(test, feature = "fakes"))]
    pub fn reading_take_identity<I>(mut self, identity: I) -> Self
    where
        I: Fn(&mut postgres::Client) -> Result<String, String> + Send + Sync + 'static,
    {
        self.identity = std::sync::Arc::new(move |client: &mut postgres::Client| {
            identity(client).map_err(Unread::Failed)
        });
        self
    }

    /// A look whose raise is `raise`, and whose identity `identity` reads:
    /// what a test stands in for the floor and the record with.
    #[cfg(any(test, feature = "fakes"))]
    pub fn planted<R, I>(raise: R, identity: I) -> Self
    where
        R: Fn(&str) -> Result<Raised, String> + Send + Sync + 'static,
        I: Fn(&mut postgres::Client) -> Result<String, String> + Send + Sync + 'static,
    {
        let identity: std::sync::Arc<IdentityOf> =
            std::sync::Arc::new(move |client: &mut postgres::Client| {
                identity(client).map_err(Unread::Failed)
            });
        Self {
            raise: Some(Box::new(
                move |identity: &str, _: &std::sync::Arc<IdentityOf>| {
                    raise(identity).map_err(Unread::Failed)
                },
            )),
            identity: std::sync::Arc::clone(&identity),
            raised_on: identity,
            answered: std::sync::Mutex::default(),
        }
    }

    /// Look at `client`'s control database before it is used: `Ok` only
    /// where its identity was answered, by this member or another. A
    /// look refused for a right the session's login lacks (SQLSTATE
    /// 42501) says so by its type ([`Unread::NoRight`]): the serving role
    /// standing in for a login not made is refused the waiter's read
    /// before any take is sent. Blocking.
    pub fn on(&self, client: &mut postgres::Client) -> Result<(), Unread> {
        let identity = (self.identity)(client)?;
        if self.raise.is_none() {
            return waited(client, &identity);
        }
        self.answer(&identity)
    }

    /// Answer `identity`: passed where this member found it answered, else
    /// raised for. Blocking.
    pub fn answer(&self, identity: &str) -> Result<(), Unread> {
        if identity.is_empty() {
            return Err(IN_RECOVERY.to_string().into());
        }
        let Some(raise) = &self.raise else {
            return Err(
                format!("the control database is {identity}, and {WAITS_FOR_THE_RAISE}").into(),
            );
        };
        let mut answered = self
            .answered
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        if answered.as_deref() == Some(identity) {
            return Ok(());
        }
        let mut refused = None;
        for _ in 0..2 {
            match raise(identity, &self.raised_on)? {
                Raised::Answered(generation) | Raised::Won(generation) => {
                    tracing::info!(
                        identity,
                        generation,
                        "the control database's identity is answered: its seats are taken at this generation or above"
                    );
                    *answered = Some(identity.to_string());
                    return Ok(());
                }
                // Another member's raise landed first: look again, where
                // its raise is found answered.
                Raised::Refused(words) => refused = Some(words),
            }
        }
        Err(format!(
            "the control database's identity {identity} is not answered: its generation raise was \
             refused twice ({}); no seat is taken on it",
            refused.unwrap_or_default()
        )
        .into())
    }
}

/// A waiter's look at `client` on `identity`: passed where the record names
/// it as answered, compared by the server; otherwise who raises, by name.
fn waited(client: &mut postgres::Client, identity: &str) -> Result<(), Unread> {
    if identity.is_empty() {
        return Err(IN_RECOVERY.to_string().into());
    }
    if meridian_changes::generation::identity_answered(client)? {
        return Ok(());
    }
    Err(format!("the control database is {identity}, and {WAITS_FOR_THE_RAISE}").into())
}

/// `future` to its end from a blocking caller: on the runtime the caller is
/// within (a member's take is made off its threads, `block_in_place` or a
/// blocking task), else on one of its own.
fn blocking<T>(future: impl std::future::Future<Output = Result<T, Unread>>) -> Result<T, Unread> {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => runtime.block_on(future),
        Err(_) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|failed| format!("no runtime for the generation raise: {failed}"))?
            .block_on(future),
    }
}

#[cfg(test)]
mod tests;
