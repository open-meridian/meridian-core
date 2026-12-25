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
    /// The cause of each call of the raise function.
    causes: Vec<&'static str>,
    /// Whether the record names the identity looked at as answered: set by
    /// a raise that lands, as the server writes its own (DL 2026-12-21).
    named: bool,
}

impl<'a> Record<'a> {
    fn at(api: &'a Api, generation: u32) -> Self {
        Self {
            api,
            generation,
            floor_at_call: Vec::new(),
            not_known: None,
            read_as: None,
            causes: Vec::new(),
            named: false,
        }
    }
}

impl ControlRecord for Record<'_> {
    async fn generation(&mut self) -> Result<u32, Unread> {
        Ok(self.read_as.take().unwrap_or(self.generation))
    }

    async fn raise(&mut self, cause: &'static str, expected: u32, generation: u32) -> Raise {
        self.floor_at_call.push(self.api.floor());
        self.causes.push(cause);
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
                    self.named = true;
                }
                Raise::NotKnown("connection closed".into())
            }
            None => {
                self.generation = generation;
                self.named = true;
                Raise::Won(generation)
            }
        }
    }

    async fn landed(&mut self, generation: u32) -> Result<bool, String> {
        Ok(self.generation >= generation)
    }

    async fn names(&mut self) -> Result<bool, Unread> {
        Ok(self.named)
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
    raise_for_new_timeline(api, record, &identity, "bor-0", "2026-12-12T00:00:00Z")
        .await
        .map_err(String::from)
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
    assert_eq!(
        raises[0]["cause"], CONTROL_FIRST_IDENTITY,
        "the floor listed no raise: the first identity's (2b)"
    );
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
    match record.raise(CONTROL_TIMELINE, 3, 20).await {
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
/// floor ahead of the row) did not answer it: the timeline is raised, to
/// the generation the floor lists for it.
#[tokio::test]
async fn a_timeline_whose_raise_did_not_land_is_raised() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 3);
    record.not_known = Some(false);
    assert!(raised_on(&api, &mut record, 7).await.is_err());
    record.not_known = None;
    assert_eq!(
        raised_on(&api, &mut record, 7).await,
        Ok(Raised::Won(4)),
        "the raise the floor lists is completed (F1)"
    );
    assert_eq!(api.floor(), 4, "nothing more listed");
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

/// The CTO's condition 2b (2026-12-13): the first identity a deployment's
/// members look at -- the floor lists no earlier 6.4 raise -- is raised
/// for under `control-first-identity`, in the record and in the floor's
/// entry, so neither says a timeline changed; it answers the identity as a
/// timeline's raise does, and the next new identity is `control-timeline`.
#[tokio::test]
async fn the_first_identity_is_raised_under_its_own_cause() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 1);
    assert_eq!(raised_on(&api, &mut record, 1).await, Ok(Raised::Won(2)));
    let raises = api.object.lock().unwrap().clone().unwrap().raises;
    assert_eq!(raises[0]["cause"], CONTROL_FIRST_IDENTITY);
    assert_eq!(
        raised_on(&api, &mut record, 1).await,
        Ok(Raised::Answered(2)),
        "answered by the first identity's raise"
    );
    assert_eq!(raised_on(&api, &mut record, 2).await, Ok(Raised::Won(3)));
    let raises = api.object.lock().unwrap().clone().unwrap().raises;
    assert_eq!(raises[1]["cause"], CONTROL_TIMELINE);
    assert_eq!(
        record.causes,
        vec![CONTROL_FIRST_IDENTITY, CONTROL_TIMELINE]
    );
}

/// The CTO's condition 2a (2026-12-13): an empty identity -- a server in
/// recovery -- raises nothing and answers nothing: no floor read or
/// written, no call. Before, it was raised for like any other.
#[tokio::test]
async fn an_empty_identity_raises_nothing() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 1);
    let said = raise_for_new_timeline(&api, &mut record, "", "bor-0", "2026-12-12T00:00:00Z")
        .await
        .expect_err("nothing answered");
    assert_eq!(said.words(), IN_RECOVERY);
    assert_eq!(*api.writes.lock().unwrap(), 0, "no floor entry");
    assert!(record.causes.is_empty(), "no call");
}

/// review-b1-pr2-r2-b F1: a raise the floor lists for this identity whose
/// call has not landed -- another member's, in flight, or one that died
/// after its floor write -- is completed, not raised past: the same
/// generation under the same cause, from the row as read, and no second
/// floor entry. Where the first raiser's call lands first this one is
/// refused, and the next look finds the identity answered. Before, a
/// second first start minted the next generation under `control-timeline`
/// and listed the identity twice.
#[tokio::test]
async fn a_raise_the_floor_lists_for_this_identity_is_completed_not_raised_past() {
    let api = Api::holding(0);
    // A's floor write landed; its call of the function has not.
    let mut a = Record::at(&api, 1);
    a.not_known = Some(false);
    assert!(raised_on(&api, &mut a, 1).await.is_err());
    assert_eq!(api.floor(), 2);
    // B looks at the same identity, the row still 1.
    let mut b = Record::at(&api, 1);
    assert_eq!(raised_on(&api, &mut b, 1).await, Ok(Raised::Won(2)));
    assert_eq!(
        b.causes,
        vec![CONTROL_FIRST_IDENTITY],
        "no timeline changed"
    );
    let floor = api.object.lock().unwrap().clone().unwrap();
    assert_eq!(
        (floor.floor, floor.raises.len()),
        (2, 1),
        "one entry for the identity: {:?}",
        floor.raises
    );
    // A's call, landing after: refused, the row having moved.
    assert!(matches!(
        b.raise(CONTROL_FIRST_IDENTITY, 1, 2).await,
        Raise::Refused(_)
    ));
}

/// review-b1-pr2-r2-b F4: a member told no deployment ID keeps the one the
/// floor holds; one told its ID writes it.
#[test]
fn a_member_with_no_deployment_id_keeps_the_floors() {
    let floor = Floor {
        floor: 2,
        deployment: "DEP-1".into(),
        resource_version: "7".into(),
        ..Floor::default()
    };
    assert_eq!(map_of(&floor, "")["data"]["deployment"], "DEP-1");
    assert_eq!(map_of(&floor, "DEP-2")["data"]["deployment"], "DEP-2");
    assert_eq!(map_of(&Floor::default(), "")["data"]["deployment"], "");
}

/// A look whose raise answers each call from `answers`, counting them.
fn look_answering(answers: Vec<Result<Raised, String>>) -> (Look, std::sync::Arc<Mutex<u32>>) {
    let calls = std::sync::Arc::new(Mutex::new(0));
    let counted = std::sync::Arc::clone(&calls);
    let answers = Mutex::new(answers.into_iter());
    let look = Look::planted(
        move |_| {
            *counted.lock().unwrap() += 1;
            answers
                .lock()
                .unwrap()
                .next()
                .expect("no more answers planted")
        },
        |_| Err("no session in this test".into()),
    );
    (look, calls)
}

/// The CTO's condition 3b (2026-12-13): a session is used only once its
/// identity was answered or won. A raise refused -- another member's landed
/// first -- is looked at again once; refused again, or an error, and the
/// take waits, the identity not marked answered. Won or answered, it is
/// remembered, and the next session on it raises nothing.
#[test]
fn a_look_lets_a_session_be_used_only_once_its_identity_is_answered() {
    let refused = || {
        Ok(Raised::Refused(
            "generation raise refused: another raise moved it".into(),
        ))
    };
    let (look, calls) = look_answering(vec![refused(), refused()]);
    let said = look
        .answer("7350000000000000001/00000002")
        .expect_err("refused twice");
    assert!(said.words().contains("refused twice"), "{said}");
    assert_eq!(*calls.lock().unwrap(), 2);

    let (look, calls) = look_answering(vec![refused(), Ok(Raised::Answered(3))]);
    assert_eq!(
        look.answer("7350000000000000001/00000002"),
        Ok(()),
        "found answered at the second look"
    );
    assert_eq!(look.answer("7350000000000000001/00000002"), Ok(()));
    assert_eq!(*calls.lock().unwrap(), 2, "remembered: no third raise");

    let (look, calls) = look_answering(vec![
        Err(format!("{WAITING}: connection refused")),
        Ok(Raised::Won(3)),
        Ok(Raised::Won(4)),
    ]);
    let said = look
        .answer("7350000000000000001/00000002")
        .expect_err("the API server down");
    assert!(said.words().starts_with(WAITING), "{said}");
    assert_eq!(
        look.answer("7350000000000000001/00000002"),
        Ok(()),
        "looked at again, and won"
    );
    assert_eq!(
        look.answer("7350000000000000001/00000003"),
        Ok(()),
        "a newer identity raises again"
    );
    assert_eq!(*calls.lock().unwrap(), 3);

    let (look, calls) = look_answering(vec![]);
    assert_eq!(look.answer(""), Err(IN_RECOVERY.to_string().into()));
    assert_eq!(
        *calls.lock().unwrap(),
        0,
        "an empty identity raises nothing"
    );
}

/// DL 2026-12-21, condition 2: a raise the floor lists for this identity,
/// held by the record's row, answers it only where the record names it
/// too. A record whose raise came before it kept the identity names none:
/// raised once more, under `control-timeline` (the floor lists a 6.4
/// raise), and answered after.
#[tokio::test]
async fn a_floor_listing_an_identity_the_record_does_not_name_is_raised_once() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 1);
    assert_eq!(raised_on(&api, &mut record, 3).await, Ok(Raised::Won(2)));
    record.named = false;
    assert_eq!(
        raised_on(&api, &mut record, 3).await,
        Ok(Raised::Won(3)),
        "listed by the floor, named by no record: raised"
    );
    assert_eq!(
        record.causes,
        vec![CONTROL_FIRST_IDENTITY, CONTROL_TIMELINE]
    );
    assert_eq!(
        raised_on(&api, &mut record, 3).await,
        Ok(Raised::Answered(3)),
        "named now: answered"
    );
}

/// PR CI 51298530781's ha upgrade: a migrate's session on the record met
/// its database's primary stopping, and said "the connect to the record: db
/// error" -- the client's word for every refusal, a wrong password's too.
/// A session not made says the server's own words and its SQLSTATE: what
/// tells a database restarting, which is waited for, from one that refused
/// the login, which is not.
#[test]
fn a_session_refused_by_a_database_shutting_down_says_the_servers_words_and_sqlstate() {
    let port = crate::reach::fakes::shutting_down();
    let config: postgres::Config = format!("postgres://m:m@127.0.0.1:{port}/m?sslmode=disable")
        .parse()
        .unwrap();
    let tls = meridian_changes::tls::database_tls().expect("no TLS configured in a unit test");
    let refused = match opened(&config, tls) {
        Ok(_) => panic!("a session was made on a server that refuses every one"),
        Err(refused) => String::from(refused),
    };
    assert!(
        refused.starts_with("the connect to the record: "),
        "it does not say which connect: {refused}"
    );
    assert!(
        refused.contains("the database system is shutting down"),
        "it does not say the server's words: {refused}"
    );
    assert!(
        refused.contains("[sqlstate 57P03]"),
        "it does not say the SQLSTATE: {refused}"
    );
}

/// Where no floor is kept, the record alone says whether an identity is
/// answered: a member started again raises nothing, a new timeline raises
/// once, and a raise another made first is refused.
#[tokio::test]
async fn with_no_floor_an_identity_is_raised_for_once_by_the_record() {
    let api = Api::holding(0);
    let mut record = Record::at(&api, 1);
    let first = identity("7350000000000000001", 1);
    let raise = raise_by_the_record(&mut record, &first).await;
    assert!(matches!(raise, Ok(Raised::Won(2))), "{raise:?}");
    let again = raise_by_the_record(&mut record, &first).await;
    assert!(matches!(again, Ok(Raised::Answered(2))), "{again:?}");
    // A new timeline: the record names another.
    record.named = false;
    record.read_as = Some(1);
    let next = identity("7350000000000000001", 2);
    let refused = raise_by_the_record(&mut record, &next).await;
    assert!(matches!(refused, Ok(Raised::Refused(_))), "{refused:?}");
    let raise = raise_by_the_record(&mut record, &next).await;
    assert!(matches!(raise, Ok(Raised::Won(3))), "{raise:?}");
    assert_eq!(
        record.causes,
        [
            CONTROL_FIRST_IDENTITY,
            CONTROL_FIRST_IDENTITY,
            CONTROL_TIMELINE
        ]
    );
    assert!(raise_by_the_record(&mut record, "").await.is_err());
}
