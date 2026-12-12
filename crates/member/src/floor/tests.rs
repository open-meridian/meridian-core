//! A member's 6.4 raise against a floor and a record held in memory: the
//! floor is written before the record is raised, by its `resourceVersion`,
//! and nothing is raised while the API server does not answer.

use std::sync::Mutex;

use super::*;

/// The API server in memory: the object, its version, and whether it
/// answers. `raced` writes a higher floor before the next update lands.
#[derive(Default)]
struct Api {
    object: Mutex<Option<Floor>>,
    version: Mutex<u64>,
    down: bool,
    raced: Mutex<Option<u32>>,
    writes: Mutex<u32>,
}

impl Api {
    fn holding(floor: u32) -> Self {
        Self {
            object: Mutex::new(Some(Floor {
                floor,
                resource_version: "1".into(),
                ..Floor::default()
            })),
            version: Mutex::new(1),
            ..Self::default()
        }
    }

    fn floor(&self) -> u32 {
        self.object.lock().unwrap().as_ref().map_or(0, |f| f.floor)
    }
}

impl Floors for Api {
    async fn get(&self) -> Result<Option<Floor>, String> {
        if self.down {
            return Err("connection refused".into());
        }
        Ok(self.object.lock().unwrap().clone())
    }

    async fn update(&self, floor: &Floor) -> Result<Wrote, String> {
        if self.down {
            return Err("connection refused".into());
        }
        if let Some(higher) = self.raced.lock().unwrap().take() {
            let mut version = self.version.lock().unwrap();
            *version += 1;
            let mut held = self.object.lock().unwrap();
            let held = held.as_mut().unwrap();
            held.floor = higher;
            held.resource_version = version.to_string();
        }
        let mut version = self.version.lock().unwrap();
        if floor.resource_version != version.to_string() {
            return Ok(Wrote::Conflict);
        }
        *version += 1;
        *self.writes.lock().unwrap() += 1;
        let mut written = floor.clone();
        written.resource_version = version.to_string();
        *self.object.lock().unwrap() = Some(written);
        Ok(Wrote::Done(version.to_string()))
    }
}

/// The record in memory. Each call sees what the floor held then.
struct Record<'a> {
    api: &'a Api,
    generation: u32,
    /// The floor at each call of the raise function.
    floor_at_call: Vec<u32>,
    /// The call's outcome is not known; `lands` says whether it landed.
    not_known: Option<bool>,
    /// The row as this member read it, where another raise moved it since.
    read_as: Option<u32>,
}

impl<'a> Record<'a> {
    fn at(api: &'a Api, generation: u32) -> Self {
        Self {
            api,
            generation,
            floor_at_call: Vec::new(),
            not_known: None,
            read_as: None,
        }
    }
}

impl ControlRecord for Record<'_> {
    async fn generation(&mut self) -> Result<u32, String> {
        Ok(self.read_as.take().unwrap_or(self.generation))
    }

    async fn raise(&mut self, expected: u32, generation: u32) -> Raise {
        self.floor_at_call.push(self.api.floor());
        if expected != self.generation {
            return Raise::Refused(format!(
                "generation raise refused: the record's generation is {} now, not the {expected} this raise read; another raise moved it",
                self.generation
            ));
        }
        if generation <= self.generation {
            return Raise::Refused(format!(
                "generation raise refused: generation {generation} is not above the record's generation {}",
                self.generation
            ));
        }
        match self.not_known {
            Some(lands) => {
                if lands {
                    self.generation = generation;
                }
                Raise::NotKnown("connection closed".into())
            }
            None => {
                self.generation = generation;
                Raise::Won(generation)
            }
        }
    }

    async fn landed(&mut self, generation: u32) -> Result<bool, String> {
        Ok(self.generation >= generation)
    }
}

async fn raised(api: &Api, record: &mut Record<'_>) -> Result<Raised, String> {
    raised_on(api, record, 2).await
}

/// The control database's identity on `timeline`, as
/// `meridian_changes::timeline::database_identity` reads it: its system
/// identifier, and the timeline as its WAL file names it.
fn identity(system: &str, timeline: u32) -> String {
    format!("{system}/{timeline:08X}")
}

async fn raised_on(api: &Api, record: &mut Record<'_>, timeline: u32) -> Result<Raised, String> {
    let identity = identity("7350000000000000001", timeline);
    raise_for_new_timeline(api, record, &identity, "bor-0", "2026-12-12T00:00:00Z").await
}

#[tokio::test]
async fn the_floor_is_written_before_the_record_is_raised() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    assert_eq!(raised(&api, &mut record).await, Ok(Raised::Won(4)));
    assert_eq!(
        record.floor_at_call,
        vec![4],
        "g' was on the floor when the function was called"
    );
    assert_eq!(api.floor(), 4);
    let raises = &api.object.lock().unwrap().clone().unwrap().raises;
    assert_eq!(raises.len(), 1);
    assert_eq!(raises[0]["cause"], "control-timeline");
    assert_eq!(raises[0]["by"], "bor-0");
}

#[tokio::test]
async fn a_floor_above_the_row_puts_the_raise_above_the_floor() {
    let api = Api::holding(9);
    let mut record = Record::at(&api, 3);
    assert_eq!(raised(&api, &mut record).await, Ok(Raised::Won(10)));
}

#[tokio::test]
async fn nothing_is_raised_while_the_api_server_does_not_answer() {
    let api = Api {
        down: true,
        ..Api::holding(0)
    };
    let mut record = Record::at(&api, 3);
    let said = raised(&api, &mut record).await.unwrap_err();
    assert!(said.starts_with(WAITING), "it says why it waits: {said}");
    assert!(
        record.floor_at_call.is_empty(),
        "the function was not called"
    );
    assert_eq!(record.generation, 3);
}

#[tokio::test]
async fn a_missing_floor_is_waited_on_never_taken_as_none() {
    let api = Api::default();
    let mut record = Record::at(&api, 3);
    let said = raised(&api, &mut record).await.unwrap_err();
    assert!(said.starts_with(WAITING), "{said}");
    assert!(record.floor_at_call.is_empty());
}

#[tokio::test]
async fn a_floor_written_first_by_another_raise_is_read_again() {
    let api = Api::holding(0);
    *api.raced.lock().unwrap() = Some(20);
    let mut record = Record::at(&api, 3);
    assert_eq!(raised(&api, &mut record).await, Ok(Raised::Won(21)));
    assert_eq!(
        *api.writes.lock().unwrap(),
        1,
        "the lost write was not forced"
    );
    // The other raise, which wrote 20 first and read the row at 3, calls
    // now: refused, the row having moved. One raise for the timeline, not
    // two (review-b1-pr1 F3).
    match record.raise(3, 20).await {
        Raise::Refused(words) => assert!(words.contains("not the 3"), "{words}"),
        other => panic!("the other raise is refused, not {other:?}"),
    }
    assert_eq!(record.generation, 21);
}

/// M2 6.4's one compare-and-set (review-b1-pr1 F3): this member read the
/// row at 3 before another member's raise to 4 landed (its floor written
/// first). Its own raise, one above the floor, is refused: the row has
/// moved from what it read. The timeline is raised once, not twice.
#[tokio::test]
async fn a_second_member_finds_the_timeline_already_raised() {
    let api = Api::holding(4);
    let mut record = Record::at(&api, 4);
    record.read_as = Some(3);
    match raised(&api, &mut record).await {
        Ok(Raised::Refused(words)) => assert!(words.contains("not the 3"), "{words}"),
        other => panic!("refused: the timeline was already raised, not {other:?}"),
    }
    assert_eq!(record.generation, 4, "raised once");
}

#[tokio::test]
async fn a_raise_not_known_is_read_back() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    record.not_known = Some(true);
    assert_eq!(raised(&api, &mut record).await, Ok(Raised::Won(4)));

    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    record.not_known = Some(false);
    let said = raised(&api, &mut record).await.unwrap_err();
    assert!(said.contains("did not land"), "{said}");
    assert_eq!(api.floor(), 4, "the floor stays ahead of the row: harmless");
}

#[tokio::test]
async fn a_refusal_is_said_with_the_functions_words() {
    let api = Api::holding(0);
    // Another raise moved the row to 7 after this one read it at 3.
    let mut record = Record::at(&api, 7);
    record.read_as = Some(3);
    match raised(&api, &mut record).await {
        Ok(Raised::Refused(words)) => assert!(words.contains("another raise moved it"), "{words}"),
        other => panic!("refused, with the function's words: {other:?}"),
    }
    assert_eq!(record.generation, 7, "the refusal changed nothing");
}

#[test]
fn a_floor_that_does_not_read_is_an_error_never_zero() {
    let map = serde_json::json!({"metadata": {"resourceVersion": "5"}, "data": {"floor": "x"}});
    assert!(floor_of(&map).is_err());
    let empty = serde_json::json!({"metadata": {"resourceVersion": "5"}});
    let read = floor_of(&empty).unwrap();
    assert_eq!((read.floor, read.resource_version.as_str()), (0, "5"));
}

#[test]
fn a_floor_written_reads_back_the_same() {
    let floor = Floor {
        floor: 12,
        raises: vec![serde_json::json!({"generation": 12})],
        resource_version: "7".into(),
        metadata: serde_json::json!({"name": "r-generation-floor", "managedFields": []}),
        ..Floor::default()
    };
    let map = map_of(&floor, "DEP-1");
    assert_eq!(map["metadata"]["resourceVersion"], "7");
    let read = floor_of(&map).unwrap();
    assert_eq!(
        (read.floor, read.deployment.as_str(), read.raises.len()),
        (12, "DEP-1", 1)
    );
}

#[tokio::test]
async fn the_floor_lists_only_the_newest_raises() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 1);
    for timeline in 0..RAISES_KEPT + 3 {
        raised_on(&api, &mut record, timeline as u32 + 2)
            .await
            .unwrap();
    }
    let floor = api.object.lock().unwrap().clone().unwrap();
    assert_eq!(floor.raises.len(), RAISES_KEPT);
    assert_eq!(floor.raises.last().unwrap()["generation"], floor.floor);
}

/// M2 6.4's first member to connect (review-b1-pr1 F3, the residual): a
/// member that finds the control database on a timeline another member's
/// raise already answered, read after that raise landed, raises nothing.
/// The detection records the timeline it answered, on the floor.
#[tokio::test]
async fn a_timeline_already_answered_is_not_raised_again() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    assert_eq!(raised_on(&api, &mut record, 7).await, Ok(Raised::Won(4)));
    let raises = api.object.lock().unwrap().clone().unwrap().raises;
    assert_eq!(
        raises[0]["database_identity"],
        identity("7350000000000000001", 7),
        "the identity it answered"
    );

    assert_eq!(
        raised_on(&api, &mut record, 7).await,
        Ok(Raised::Answered(4)),
        "the second member to see timeline 7"
    );
    assert_eq!(record.generation, 4, "raised once");
    assert_eq!(api.floor(), 4, "nothing written");

    assert_eq!(
        raised_on(&api, &mut record, 8).await,
        Ok(Raised::Won(5)),
        "a timeline after it is raised"
    );
}

/// A raise the floor lists for this timeline whose call did not land (the
/// floor ahead of the row) did not answer it: the timeline is raised.
#[tokio::test]
async fn a_timeline_whose_raise_did_not_land_is_raised() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    record.not_known = Some(false);
    assert!(raised_on(&api, &mut record, 7).await.is_err());
    record.not_known = None;
    assert_eq!(raised_on(&api, &mut record, 7).await, Ok(Raised::Won(5)));
}

/// review-b1-pr2-4a F2: a raise the floor lists for timeline 2 of one
/// database does not answer timeline 2 of another. The record's database
/// replaced under a new system identifier (a dump restored into a fresh
/// initdb, an external provider's restore to a new instance) numbers its
/// timelines from 1 again; the first member to find it on its timeline 2
/// raises, whatever the old database's timeline 2 was answered with.
#[tokio::test]
async fn a_timeline_of_another_database_is_raised() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 2);
    let old = identity("7350000000000000001", 2);
    assert_eq!(
        raise_for_new_timeline(&api, &mut record, &old, "bor-0", "2026-12-12T00:00:00Z").await,
        Ok(Raised::Won(3))
    );
    // A restore since has put the record above every generation the floor
    // lists, onto a database of its own.
    record.generation = 70_000;
    let new = identity("7350000000000000002", 2);
    assert_eq!(
        raise_for_new_timeline(&api, &mut record, &new, "bor-0", "2026-12-12T00:00:00Z").await,
        Ok(Raised::Won(70_001)),
        "the new database's timeline 2 is not the old one's"
    );
}
