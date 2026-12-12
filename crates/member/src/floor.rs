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
//! `raises`, the newest [`RAISES_KEPT`] raises (generation, cause, at, by)
//! as JSON. A floor that does not read as one is never taken as 0.

use meridian_changes::generation::{Raise, CONTROL_TIMELINE};
use meridian_changes::token::next_generation;

use crate::lease::{KubeLeases, Wrote};

/// What a 6.4 raise says while the API server does not answer.
pub const WAITING: &str = "generation raise waiting for the Kubernetes API";

/// How many raises the floor lists, newest last.
pub const RAISES_KEPT: usize = 64;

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
pub trait ControlRecord {
    /// The record's generation now.
    fn generation(&mut self) -> Result<u32, String>;
    /// Call the one raise function, cause `control-timeline`, floor g',
    /// from the generation this raise read (`expected`).
    fn raise(&mut self, expected: u32, generation: u32) -> Raise;
    /// Whether a raise to `generation` landed (M2 2.3's read-back).
    fn landed(&mut self, generation: u32) -> Result<bool, String>;
}

/// The record through a connection made afresh after any failure: a call
/// whose outcome is not known is read back on a new session.
pub struct Reconnecting<C: FnMut() -> Result<postgres::Client, String>> {
    connect: C,
    client: Option<postgres::Client>,
}

impl<C: FnMut() -> Result<postgres::Client, String>> Reconnecting<C> {
    pub fn new(connect: C) -> Self {
        Self {
            connect,
            client: None,
        }
    }

    fn with<T>(
        &mut self,
        op: impl FnOnce(&mut postgres::Client) -> Result<T, postgres::Error>,
    ) -> Result<T, String> {
        let mut client = match self.client.take() {
            Some(client) if !client.is_closed() => client,
            _ => (self.connect)()?,
        };
        let done = op(&mut client).map_err(|failed| failed.to_string());
        if done.is_ok() {
            self.client = Some(client);
        }
        done
    }
}

impl<C: FnMut() -> Result<postgres::Client, String>> ControlRecord for Reconnecting<C> {
    fn generation(&mut self) -> Result<u32, String> {
        self.with(meridian_changes::generation::generation)
    }

    fn raise(&mut self, expected: u32, generation: u32) -> Raise {
        let mut client = match self.client.take() {
            Some(client) if !client.is_closed() => client,
            _ => match (self.connect)() {
                Ok(client) => client,
                // Not sent: read back like any other, on a session of its own.
                Err(failed) => return Raise::NotKnown(format!("not sent: {failed}")),
            },
        };
        let raised = meridian_changes::generation::call(
            &mut client,
            CONTROL_TIMELINE,
            None,
            expected,
            generation,
        );
        if !matches!(raised, Raise::NotKnown(_)) {
            self.client = Some(client);
        }
        raised
    }

    fn landed(&mut self, generation: u32) -> Result<bool, String> {
        self.with(|client| meridian_changes::generation::landed(client, generation))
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
}

/// A member's raise of the generation on a new control timeline (M2 6.4):
/// the floor first, then the record. An `Err` holds nothing and says why it
/// waits: the API server ([`WAITING`]), the record, or a raise not settled.
pub async fn raise_for_new_timeline(
    floors: &impl Floors,
    record: &mut impl ControlRecord,
    by: &str,
    at: &str,
) -> Result<Raised, String> {
    for _ in 0..RACES_AT_MOST {
        let Some(mut floor) = floors
            .get()
            .await
            .map_err(|failed| format!("{WAITING}: {failed}"))?
        else {
            return Err(format!(
                "{WAITING}: the generation floor is not there (the chart makes it)"
            ));
        };
        let row = record.generation()?;
        let raised = next_generation(floor.floor.max(row)).map_err(|past| past.to_string())?;
        floor.floor = raised;
        floor.raises.push(serde_json::json!({
            "generation": raised, "cause": CONTROL_TIMELINE, "at": at, "by": by,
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
        return match record.raise(row, raised) {
            Raise::Won(written) => Ok(Raised::Won(written)),
            Raise::Refused(words) => Ok(Raised::Refused(words)),
            Raise::NotKnown(why) => match record.landed(raised) {
                Ok(true) => Ok(Raised::Won(raised)),
                // The floor is ahead of the row: harmless, generations may
                // skip (M2 2.3).
                Ok(false) => Err(format!("the raise to generation {raised} did not land: {why}")),
                Err(failed) => Err(format!(
                    "the raise to generation {raised} is not known ({why}) and was not read back: {failed}"
                )),
            },
        };
    }
    Err(format!(
        "the generation floor was written by another raise {RACES_AT_MOST} times running"
    ))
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
/// the write is conditional on.
pub fn map_of(floor: &Floor, deployment: &str) -> serde_json::Value {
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

#[cfg(test)]
mod tests;
