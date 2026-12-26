use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;

use meridian_clock::ManualClock;
use meridian_domain::v1::{Envelope, StoreShape};

use super::*;
use crate::backend::{refusal_status_retrying, Answer, Backend, RefusalStatus, Subscription};
use crate::routing::Corrected;

mod on_demand;

type Answered = Box<dyn FnOnce() -> Result<ReadOwnerMapReply, BusError> + Send>;

/// The conductor as a script: each request is kept, and answered by the next
/// line, or past the last at the last position told: nothing new, or to a
/// read from the first entry, a map of no entries.
#[derive(Default)]
struct Conductor {
    script: Mutex<VecDeque<Answered>>,
    asked: Mutex<Vec<(ReadOwnerMapRequest, tokio::time::Instant)>>,
    last: Mutex<ReadOwnerMapReply>,
    /// How long each answer takes.
    takes: Mutex<Duration>,
    /// The connections the asker's client has made.
    connections: Mutex<u64>,
    /// Requests being answered now, and the most there ever were.
    now: Mutex<(u32, u32)>,
}

impl Conductor {
    fn answers(
        &self,
        answer: impl FnOnce() -> Result<ReadOwnerMapReply, BusError> + Send + 'static,
    ) {
        self.script.lock().unwrap().push_back(Box::new(answer));
    }

    fn says(&self, reply: ReadOwnerMapReply) {
        self.answers(move || Ok(reply));
    }

    /// The position and generation each request named, in order, since the
    /// last look.
    fn asked(&self) -> Vec<(u64, u32)> {
        let asked = std::mem::take(&mut *self.asked.lock().unwrap());
        asked
            .iter()
            .map(|(request, _)| (request.after_map_position, request.after_generation))
            .collect()
    }

    fn answer(&self, request: ReadOwnerMapRequest) -> Result<ReadOwnerMapReply, BusError> {
        let shapes: &[_] = if request.after_map_position == 0 {
            &SHAPES
        } else {
            &[]
        };
        let next = self.script.lock().unwrap().pop_front();
        let mut last = self.last.lock().unwrap();
        let reply = match next {
            Some(answer) => answer()?,
            None => page(last.map_position, last.generation, &[], shapes),
        };
        *last = reply.clone();
        Ok(reply)
    }
}

struct Over(Arc<Conductor>);

impl Backend for Over {
    fn refused(&self, _: &str) -> crate::Refusals {
        crate::Refusals {
            connection: *self.0.connections.lock().unwrap(),
            ..Default::default()
        }
    }
    fn publish(&self, _: &str, _: Envelope) -> Result<u64, BusError> {
        Ok(0)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        crate::MemoryBackend::new().subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, _: &str) -> Subscription {
        self.subscribe(pattern)
    }
    fn request<'a>(&'a self, topic: &'a str, envelope: Envelope, _: Duration) -> Answer<'a> {
        assert_eq!(topic, READ_OWNER_MAP);
        let request = ReadOwnerMapRequest::decode(envelope.payload.as_slice()).unwrap();
        let asked = (request.clone(), meridian_clock::moment());
        self.0.asked.lock().unwrap().push(asked);
        let takes = *self.0.takes.lock().unwrap();
        Box::pin(async move {
            {
                let mut now = self.0.now.lock().unwrap();
                now.0 += 1;
                now.1 = now.1.max(now.0);
            }
            tokio::task::yield_now().await;
            if !takes.is_zero() {
                meridian_clock::wait(takes).await;
            }
            let answered = self.0.answer(request);
            self.0.now.lock().unwrap().0 -= 1;
            answered.map(|reply| Envelope {
                meta: None,
                payload_type: "meridian.v1.ReadOwnerMapReply".into(),
                payload: reply.encode_to_vec(),
            })
        })
    }
    fn dropped(&self) -> u64 {
        0
    }
}

/// An asker of the lake and the book, and the conductor it asks.
fn asker() -> (Arc<OwnerMapReader>, Arc<OwnerMap>, Arc<Conductor>) {
    asker_needing(Arc::new(Mutex::new(vec!["lake", "bor"])))
}

/// One whose stores change as `needs` does.
fn asker_needing(
    needs: Arc<Mutex<Vec<&'static str>>>,
) -> (Arc<OwnerMapReader>, Arc<OwnerMap>, Arc<Conductor>) {
    let conductor = Arc::new(Conductor::default());
    let bus = Bus::single(
        "sidecar-a",
        Arc::new(Over(Arc::clone(&conductor))),
        Arc::new(ManualClock::at(1)),
    );
    let map = Arc::new(OwnerMap::new());
    let needs = move || {
        needs
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.to_string())
            .collect()
    };
    let reader = OwnerMapReader::new(Arc::new(bus), Arc::clone(&map), Box::new(needs));
    (Arc::new(reader), map, conductor)
}

/// An entry of the lake: its item, its owner, its epoch, and the position
/// that last touched it.
type Said<'a> = (&'a str, &'a str, u64, u64);

fn page(
    sequence: u64,
    generation: u32,
    entries: &[Said],
    shapes: &[(&str, u64)],
) -> ReadOwnerMapReply {
    ReadOwnerMapReply {
        entries: entries
            .iter()
            .map(|(item, owner, epoch, at)| OwnerMapEntry {
                store: "lake".into(),
                item: item.to_string(),
                owner_segment: owner.to_string(),
                generation,
                epoch: *epoch,
                map_position: *at,
                ..Default::default()
            })
            .collect(),
        map_position: sequence,
        generation,
        shapes: shapes
            .iter()
            .map(|(store, number)| StoreShape {
                store: store.to_string(),
                shape_number: *number,
            })
            .collect(),
        ..Default::default()
    }
}

const SHAPES: [(&str, u64); 2] = [("lake", 1), ("bor", 1)];

fn at(sequence: u64, generation: u32) -> Option<ReadPosition> {
    Some(ReadPosition {
        sequence,
        generation,
    })
}

/// The map's items of the lake, each with its owner.
fn held(map: &OwnerMap) -> Vec<(String, String)> {
    let held = map.held.read().unwrap();
    let mut items: Vec<_> = held
        .items
        .iter()
        .map(|((_, item), owner)| (item.clone(), owner.segment.clone()))
        .collect();
    items.sort();
    items
}

fn owns(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(item, owner)| (item.to_string(), owner.to_string()))
        .collect()
}

fn refused(status: RefusalStatus) -> BusError {
    BusError::HandlerFailed {
        topic: READ_OWNER_MAP.into(),
        detail: refusal_status_retrying(status, 2, "not raised"),
    }
}

/// The asker having read a at g0 and b at g1, at position 5 of generation 1,
/// what it asked forgotten.
async fn having_read() -> (Arc<OwnerMapReader>, Arc<OwnerMap>, Arc<Conductor>) {
    let (reader, map, conductor) = asker();
    conductor.says(page(5, 1, &[("a", "g0", 1, 4), ("b", "g1", 1, 5)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)]);
    (reader, map, conductor)
}

#[tokio::test]
async fn a_run_reads_to_the_answer_that_holds_none_and_is_applied_whole() {
    let (reader, map, conductor) = asker();
    conductor.says(page(3, 1, &[("a", "g0", 1, 3)], &SHAPES));
    let seen = Arc::clone(&map);
    conductor.answers(move || {
        assert_eq!(held(&seen), [], "nothing applied before the end");
        assert_eq!(seen.read_position(), None);
        Ok(page(5, 1, &[("b", "g1", 1, 5)], &SHAPES))
    });
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (3, 1), (5, 1)]);
    assert_eq!(held(&map), owns(&[("a", "g0"), ("b", "g1")]));
    assert_eq!(map.read_position(), at(5, 1));
}

/// A member that asks the record itself reads by the same rules: a run to
/// the answer that holds none, applied whole, read on after; and a refusal
/// keeps the map, and says when to ask again.
#[tokio::test]
async fn a_reader_on_the_record_reads_as_one_over_the_bus_does() {
    let conductor = Arc::new(Conductor::default());
    let asked = Arc::clone(&conductor);
    let record = move |request: ReadOwnerMapRequest| {
        let now = (request.clone(), meridian_clock::moment());
        asked.asked.lock().unwrap().push(now);
        let answer = match asked.answer(request) {
            Err(BusError::HandlerFailed { detail, .. }) => Err(detail),
            other => Ok(other.unwrap()),
        };
        Box::pin(async move { answer }) as _
    };
    let map = Arc::new(OwnerMap::new());
    let needs = Box::new(|| vec!["lake".to_string()]);
    let reader = OwnerMapReader::on_the_record(Box::new(record), Arc::clone(&map), needs);
    conductor.says(page(5, 1, &[("a", "g0", 1, 5)], &SHAPES));
    conductor.says(page(6, 1, &[("b", "g1", 1, 6)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1), (6, 1)]);
    assert_eq!(held(&map), owns(&[("a", "g0"), ("b", "g1")]));

    let silent = refusal_status_retrying(RefusalStatus::Unavailable, 3, "the record is silent");
    let detail = silent.clone();
    let topic = String::new();
    conductor.answers(move || Err(BusError::HandlerFailed { topic, detail }));
    let unread = reader.read().await.unwrap_err();
    assert_eq!(unread.to_string(), silent);
    assert_eq!(unread.again(true), Duration::from_secs(3));
    assert_eq!((held(&map).len(), map.read_position()), (2, at(6, 1)));
}

#[tokio::test]
async fn an_answer_cut_inside_a_position_is_read_on_by_its_cursor() {
    let (reader, map, conductor) = having_read().await;
    conductor.says(ReadOwnerMapReply {
        next_cursor: "lake/a".into(),
        ..page(5, 1, &[("a", "g2", 2, 6)], &SHAPES)
    });
    conductor.says(page(6, 1, &[("b", "g2", 2, 6)], &SHAPES));
    reader.read().await.unwrap();
    let cursors: Vec<String> = conductor
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|(request, _)| request.cursor.clone())
        .collect();
    assert_eq!(cursors, ["", "lake/a", ""]);
    assert_eq!(conductor.asked(), [(5, 1), (5, 1), (6, 1)]);
    assert_eq!(held(&map), owns(&[("a", "g2"), ("b", "g2")]));
}

#[tokio::test]
async fn only_a_listing_moves_the_position_read_to() {
    let (reader, map, conductor) = having_read().await;
    // A refusal's facts or a tail event, and an account looked up.
    let token = Token::new(1, 9);
    let raised = map.correct("lake", "a", "g3", token, 40);
    assert_eq!(raised, Corrected::Raised);
    map.correct("bor", "P1", "g3", token, 41);
    map.seed_account("bor", "ACC-1", "P1");
    assert_eq!(map.read_position(), at(5, 1));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(5, 1)], "read on from the listing's");
}

#[tokio::test]
async fn a_listing_takes_a_higher_token_or_an_equal_one_at_a_later_position() {
    let (reader, map, conductor) = having_read().await;
    map.correct("lake", "b", "g3", Token::new(1, 9), 5);
    let entries = [
        ("a", "g0", 1, 6), // moving: its token as it was
        ("b", "g2", 8, 7), // below what a refusal said since
        ("c", "g0", 1, 8),
    ];
    conductor.says(page(8, 1, &entries, &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(held(&map), owns(&[("a", "g0"), ("b", "g3"), ("c", "g0")]));
    assert_eq!(map.item("lake", "a").unwrap().map_position, 6);
}

/// An entry's read segment is kept as listed, and given to one a refusal
/// corrected first, at the refusal's own later position.
#[tokio::test]
async fn a_listing_keeps_each_entrys_read_segment() {
    let (reader, map, conductor) = having_read().await;
    map.correct("lake", "a", "g2", Token::new(1, 9), 40);
    let mut listed = page(9, 1, &[("a", "g2", 9, 8), ("b", "g2", 9, 8)], &SHAPES);
    for entry in &mut listed.entries {
        entry.read_segment = "readers-2".into();
    }
    conductor.says(listed);
    reader.read().await.unwrap();
    for item in ["a", "b"] {
        assert_eq!(map.item("lake", item).unwrap().read_segment, "readers-2");
    }
    assert_eq!(map.item("lake", "a").unwrap().map_position, 40);
}

#[tokio::test]
async fn another_generation_replaces_the_map_whole_its_accounts_too() {
    let (reader, map, conductor) = having_read().await;
    map.seed_account("bor", "ACC-1", "P1");
    // `b` is not in the record that went back.
    conductor.says(page(2, 7, &[("a", "g2", 1, 2)], &SHAPES));
    conductor.says(page(4, 7, &[("c", "g0", 1, 4)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(5, 1), (2, 7), (4, 7)]);
    assert_eq!(held(&map), owns(&[("a", "g2"), ("c", "g0")]));
    assert!(map.account("bor", "ACC-1").is_none());
    assert_eq!(map.read_position(), at(4, 7));
}

#[tokio::test]
async fn a_generation_that_changes_during_a_run_begins_it_again() {
    let (reader, map, conductor) = asker();
    conductor.says(page(3, 1, &[("a", "g0", 1, 3), ("b", "g0", 1, 3)], &SHAPES));
    conductor.says(page(2, 7, &[("a", "g2", 1, 2)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(held(&map), owns(&[("a", "g2")]));
}

#[tokio::test]
async fn a_position_below_the_one_named_replaces_the_map_whole() {
    let (reader, map, conductor) = having_read().await;
    conductor.says(page(3, 1, &[("a", "g0", 1, 3)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(held(&map), owns(&[("a", "g0")]));
    assert_eq!(map.read_position(), at(3, 1));
}

#[tokio::test]
async fn a_lower_generation_than_the_one_held_is_never_taken() {
    let (reader, map, conductor) = asker();
    conductor.says(page(5, 7, &[("a", "g0", 1, 5)], &SHAPES));
    reader.read().await.unwrap();
    // Read on, and read from the first entry: neither is taken.
    for from_the_first in [false, true] {
        if from_the_first {
            reader.scope_changed();
        }
        conductor.says(page(9, 6, &[("a", "g9", 9, 9)], &SHAPES));
        let why = reader.read().await.unwrap_err();
        assert!(
            matches!(
                why,
                Unread::Behind {
                    held: 7,
                    answered: 6
                }
            ),
            "{why}"
        );
        for named in ["generation 6", "below 7"] {
            assert!(why.to_string().contains(named), "{why}");
        }
        assert_eq!(held(&map), owns(&[("a", "g0")]));
        assert_eq!(map.read_position(), at(5, 7));
    }
    // Nor one below an answer already read in the same run.
    conductor.says(page(3, 8, &[("a", "g1", 1, 3)], &SHAPES));
    conductor.says(page(9, 7, &[("a", "g9", 9, 9)], &SHAPES));
    reader.read().await.unwrap_err();
    assert_eq!(held(&map), owns(&[("a", "g0")]));
}

#[tokio::test]
async fn an_answer_that_says_no_generation_is_not_taken() {
    let (reader, map, conductor) = asker();
    conductor.says(page(5, 0, &[("a", "g0", 1, 5)], &SHAPES));
    let why = reader.read().await.unwrap_err();
    assert!(matches!(why, Unread::NoGeneration), "{why}");
    assert_eq!(map.read_position(), None);
}

/// The first run, and one after a change of scope, read from the first
/// entry, and what the listing no longer holds is gone from the map. An
/// account is looked up and never listed: it stays.
#[tokio::test]
async fn a_change_of_scope_reads_from_the_first_entry_and_replaces() {
    let (reader, map, conductor) = having_read().await;
    map.seed_account("bor", "ACC-1", "P1");
    reader.scope_changed();
    conductor.says(page(5, 1, &[("b", "g1", 1, 5), ("c", "g0", 1, 2)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)]);
    assert_eq!(held(&map), owns(&[("b", "g1"), ("c", "g0")]));
    assert!(map.account("bor", "ACC-1").is_some());
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(5, 1)], "and once for each change");
}

#[tokio::test]
async fn a_run_begins_again_on_a_change_of_scope_heard_while_it_runs() {
    let (reader, map, conductor) = asker();
    conductor.says(page(3, 1, &[("a", "g0", 1, 3)], &SHAPES));
    let hears = Arc::clone(&reader);
    conductor.answers(move || {
        // `c`, gained now, last changed at 2: past the answer before.
        hears.scope_changed();
        Ok(page(5, 1, &[("b", "g1", 1, 5)], &SHAPES))
    });
    let entries = [("c", "g2", 1, 2), ("a", "g0", 1, 3), ("b", "g1", 1, 5)];
    conductor.says(page(5, 1, &entries, &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (3, 1), (0, 0), (5, 1)]);
    assert_eq!(held(&map), owns(&[("a", "g0"), ("b", "g1"), ("c", "g2")]));
}

/// F4: a split commits between two answers of a run from the first entry.
/// The first holds the parent, the next its children, one of them moved
/// since; no later read says that the parent is gone.
#[tokio::test]
async fn a_split_between_two_answers_leaves_no_parent_held() {
    let (reader, map, conductor) = asker();
    conductor.says(page(
        3,
        1,
        &[("d", "g0", 1, 2), ("e/0000-7fff", "g0", 1, 3)],
        &SHAPES,
    ));
    let children = [("d/0000-7fff", "g0", 1, 5), ("d/8000-ffff", "g1", 2, 7)];
    conductor.says(page(7, 1, &children, &SHAPES));
    reader.read().await.unwrap();
    let after = owns(&[
        ("d/0000-7fff", "g0"),
        ("d/8000-ffff", "g1"),
        ("e/0000-7fff", "g0"),
    ]);
    assert_eq!(held(&map), after);
}

/// Read on after a position, the parent held from the run before goes; a
/// refusal's facts name one child alone, and the parent stays for the other
/// until a listing.
#[tokio::test]
async fn a_split_read_on_drops_the_parent_and_a_correction_does_not() {
    let (reader, map, conductor) = asker();
    conductor.says(page(3, 1, &[("d/0000-7fff", "g0", 1, 3)], &SHAPES));
    reader.read().await.unwrap();
    map.correct("lake", "d/0000-3fff", "g0", Token::new(1, 1), 5);
    assert!(map.item("lake", "d/0000-7fff").is_some());
    let children = [("d/0000-3fff", "g0", 1, 5), ("d/4000-7fff", "g0", 1, 6)];
    conductor.says(page(6, 1, &children, &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(
        held(&map),
        owns(&[("d/0000-3fff", "g0"), ("d/4000-7fff", "g0")])
    );
}

/// An answer that holds no entry and moved the position is not "nothing
/// new": its position and its shapes are taken.
#[tokio::test]
async fn nothing_new_is_told_by_position_and_generation_and_never_by_an_empty_list() {
    let (reader, map, conductor) = having_read().await;
    conductor.says(page(8, 1, &[], &[("lake", 2), ("bor", 1)]));
    reader.read().await.unwrap();
    assert_eq!(map.read_position(), at(8, 1));
    assert_eq!(map.shape("lake"), Some(2));
    // Nothing new carries no shape, and those held stay.
    conductor.says(page(8, 1, &[], &[]));
    reader.read().await.unwrap();
    assert_eq!((map.shape("lake"), map.shape("bor")), (Some(2), Some(1)));
    // Empty under another generation: the map is empty, and that is new.
    conductor.says(page(8, 2, &[], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!((held(&map), map.read_position()), (vec![], at(8, 2)));
}

/// What is logged while it is held.
#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logged {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logged {
    fn lines_naming(&self, what: &str) -> usize {
        let held = self.0.lock().unwrap();
        String::from_utf8_lossy(&held)
            .lines()
            .filter(|line| line.contains(what))
            .count()
    }
}

/// A needed store a whole listing left out is settled: the reads after it
/// are read on, until the next whole one is due or the scope changes, and it
/// is named once in the log, whatever whole ones follow.
#[tokio::test(start_paused = true)]
async fn a_needed_store_left_out_of_a_whole_listing_is_settled_until_the_next() {
    let logged = Logged::default();
    let writer = logged.clone();
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .finish(),
    );
    let (reader, map, conductor) = asker();
    let lake_only = || page(5, 1, &[("a", "g0", 1, 5)], &[("lake", 1)]);
    conductor.says(lake_only());
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)]);
    assert_eq!(map.shape("bor"), None);
    for _ in 0..3 {
        reader.read().await.unwrap();
        assert_eq!(conductor.asked(), [(5, 1)], "settled");
    }
    reader.scope_changed();
    conductor.says(lake_only());
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)], "the scope changed");
    meridian_clock::wait(WHOLE_EVERY).await;
    // Answered now, and no longer left out.
    conductor.says(page(5, 1, &[("a", "g0", 1, 5)], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)], "the next is due");
    assert_eq!(map.shape("bor"), Some(1));
    assert_eq!(logged.lines_naming("names nothing of bor"), 1);
}

/// A store newly needed, of which nothing was told, brings one whole read,
/// and one more only where the needs change again.
#[tokio::test]
async fn a_store_newly_needed_brings_one_read_from_the_first_entry() {
    let needs = Arc::new(Mutex::new(vec!["lake"]));
    let (reader, map, conductor) = asker_needing(Arc::clone(&needs));
    conductor.says(page(5, 1, &[], &[("lake", 1)]));
    reader.read().await.unwrap();
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0), (5, 1)]);
    needs.lock().unwrap().push("bor");
    conductor.says(page(5, 1, &[], &SHAPES));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(0, 0)], "never read on without it");
    assert_eq!(map.shape("bor"), Some(1));
    reader.read().await.unwrap();
    assert_eq!(conductor.asked(), [(5, 1)]);
}

/// Unavailable, any other refusal, nobody serving, no answer at all, and an
/// answer lost in the middle of a run.
#[tokio::test]
async fn a_read_that_is_not_answered_keeps_the_map_held() {
    let (reader, map, conductor) = having_read().await;
    let before = (held(&map), map.read_position(), map.shape("lake"));
    let topic = || READ_OWNER_MAP.to_string();
    let silences = [
        refused(RefusalStatus::Unavailable),
        refused(RefusalStatus::PermissionDenied),
        BusError::NoHandler(topic()),
        BusError::Timeout {
            topic: topic(),
            timeout_ms: 5000,
        },
    ];
    for silence in silences {
        for (from_the_first, answered_once) in [(false, false), (false, true), (true, true)] {
            if from_the_first {
                reader.scope_changed();
            }
            if answered_once {
                conductor.says(page(9, 1, &[("a", "g9", 9, 9)], &[("lake", 9)]));
            }
            let why = silence.to_string();
            let silent = match &silence {
                BusError::HandlerFailed { topic, detail } => BusError::HandlerFailed {
                    topic: topic.clone(),
                    detail: detail.clone(),
                },
                BusError::NoHandler(topic) => BusError::NoHandler(topic.clone()),
                _ => BusError::Timeout {
                    topic: topic(),
                    timeout_ms: 5000,
                },
            };
            conductor.answers(move || Err(silent));
            reader.read().await.unwrap_err();
            let after = (held(&map), map.read_position(), map.shape("lake"));
            assert_eq!(after, before, "{why}");
        }
    }
}

#[tokio::test]
async fn one_reader_reads_at_a_time() {
    let (reader, map, conductor) = asker();
    conductor.says(page(3, 1, &[("a", "g0", 1, 3)], &SHAPES));
    conductor.says(page(5, 1, &[("b", "g1", 1, 5)], &SHAPES));
    let (one, other) = tokio::join!(reader.read(), reader.read());
    one.unwrap();
    other.unwrap();
    assert_eq!(conductor.now.lock().unwrap().1, 1);
    // The second run began where the first ended.
    assert_eq!(conductor.asked(), [(0, 0), (3, 1), (5, 1), (5, 1)]);
    assert_eq!(held(&map), owns(&[("a", "g0"), ("b", "g1")]));
}

/// `reader` followed for `within`, and each request's time since the start.
async fn followed(
    reader: &Arc<OwnerMapReader>,
    conductor: &Conductor,
    within: Duration,
) -> Vec<(Duration, u64)> {
    let start = meridian_clock::moment();
    let _ = meridian_clock::within(within, reader.follow()).await;
    let asked = std::mem::take(&mut *conductor.asked.lock().unwrap());
    asked
        .iter()
        .map(|(request, at)| (*at - start, request.after_map_position))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_timer_is_jittered_at_10_s_and_the_first_read_within_1_s() {
    let (reader, _, conductor) = having_read().await;
    let asked = followed(&reader, &conductor, Duration::from_secs(120)).await;
    assert!(asked[0].0 <= FIRST_WITHIN, "{asked:?}");
    let waits: BTreeSet<Duration> = asked.windows(2).map(|two| two[1].0 - two[0].0).collect();
    assert!(waits.len() > 5, "drawn, each its own: {waits:?}");
    for wait in waits {
        let slack = Duration::from_millis(2);
        assert!(
            wait >= READ_EVERY * 3 / 4 && wait <= READ_EVERY + slack,
            "{wait:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_map_is_read_from_the_first_entry_every_5_minutes() {
    let (reader, map, conductor) = having_read().await;
    let asked = followed(&reader, &conductor, Duration::from_secs(1200)).await;
    let whole: Vec<Duration> = asked
        .iter()
        .filter(|(_, after)| *after == 0)
        .map(|(at, _)| *at)
        .collect();
    assert!(whole.len() >= 3, "{whole:?}");
    let most = WHOLE_EVERY + READ_EVERY + Duration::from_secs(1);
    let mut before = Duration::ZERO;
    for at in whole {
        assert!(at - before <= most, "{before:?} then {at:?}");
        assert!(at - before >= WHOLE_EVERY * 3 / 4 - Duration::from_secs(1));
        before = at;
    }
    // What left the listing with no change of the record's is gone too.
    assert_eq!(held(&map), []);
}

#[tokio::test(start_paused = true)]
async fn a_read_not_answered_is_asked_again_when_its_refusal_says() {
    let (reader, map, conductor) = asker();
    conductor.answers(|| Err(refused(RefusalStatus::Unavailable)));
    conductor.says(page(5, 1, &[("a", "g0", 1, 5)], &SHAPES));
    let asked = followed(&reader, &conductor, Duration::from_secs(5)).await;
    let wait = asked[1].0 - asked[0].0;
    let slack = Duration::from_millis(2);
    assert!(wait >= Duration::from_secs(2) && wait <= Duration::from_millis(2500) + slack);
    assert_eq!(held(&map), owns(&[("a", "g0")]));
}

/// A refusal that says no time to ask again waits for the timer, but not
/// before the first map: a plugin the conductor has not heard of yet is
/// refused so, and is known to it a moment later.
#[tokio::test(start_paused = true)]
async fn until_a_map_is_held_a_refusal_with_no_time_is_asked_again_soon() {
    let (reader, map, conductor) = asker();
    let unknown = "fred-1 is no plugin of this deployment";
    conductor.answers(move || {
        Err(BusError::HandlerFailed {
            topic: READ_OWNER_MAP.into(),
            detail: crate::refusal_with_status(RefusalStatus::PermissionDenied, &[], unknown),
        })
    });
    conductor.says(page(5, 1, &[("a", "g0", 1, 5)], &SHAPES));
    let asked = followed(&reader, &conductor, Duration::from_secs(5)).await;
    assert!(asked.len() > 1, "not asked again in 5 s");
    assert!(asked[1].0 - asked[0].0 >= ASK_AGAIN);
    assert_eq!(held(&map), owns(&[("a", "g0")]));
}

/// An entry under a generation above the one read, a change of scope and a
/// reconnect each read at once; an entry under the same one waits for the
/// timer.
#[tokio::test(start_paused = true)]
async fn a_higher_generation_seen_a_scope_or_a_reconnect_reads_at_once() {
    let (reader, map, conductor) = having_read().await;
    let following = Arc::clone(&reader);
    let following = tokio::spawn(async move { following.follow().await });
    let settle = || meridian_clock::wait(Duration::from_millis(50));
    meridian_clock::wait(FIRST_WITHIN).await;
    settle().await;
    assert_eq!(conductor.asked(), [(5, 1)]);
    map.correct("lake", "a", "g3", Token::new(1, 9), 40);
    settle().await;
    assert_eq!(conductor.asked(), []);
    conductor.says(page(2, 7, &[("a", "g4", 1, 2)], &SHAPES));
    map.correct("lake", "a", "g4", Token::new(7, 1), 40);
    settle().await;
    assert_eq!(
        conductor.asked(),
        [(5, 1), (2, 7)],
        "with the position held"
    );
    *conductor.connections.lock().unwrap() += 1;
    meridian_clock::wait(RECONNECT_SEEN_WITHIN).await;
    settle().await;
    assert_eq!(conductor.asked(), [(2, 7)], "once for the connection made");
    reader.scope_changed();
    settle().await;
    assert_eq!(conductor.asked(), [(0, 0)]);
    following.abort();
}
