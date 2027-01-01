//! M2 4.2, 3.3: every act on a head takes the head's lock and asks the
//! ownership record a second time there. One line for each act: it is
//! stopped just before that lock, the record changed, and the act goes on.
//! It is refused by what the record says, nothing it could write is
//! written, and a later pass settles the partition as the record has it.

// The stop is in no release build.
#![cfg(debug_assertions)]

use super::*;
use meridian_changes::moves::points;
use std::sync::Mutex;

/// An act set up and not begun: the partition, the stores whose answers to
/// "is it served" are watched, and the act, answering why it was refused.
struct Ready {
    moved: MovedAcross,
    watched: Vec<Arc<PostgresStore>>,
    act: Box<dyn FnOnce() -> String>,
}

struct Line {
    /// The stop, as the act names itself to `lock_as_read`.
    act: &'static str,
    ready: fn() -> Ready,
    /// The writer group whose seat it acts by.
    seat: u32,
    /// Where the seat alone changed, what its next holder finds: the
    /// partition served, or a reason the record cannot settle, named.
    next_serves: bool,
}

const fn line(act: &'static str, ready: fn() -> Ready) -> Line {
    Line {
        act,
        ready,
        seat: 0,
        next_serves: true,
    }
}

const LINES: [Line; 15] = [
    line("book.look.copy", over_a_copy_left),
    line("book.look.point-to", a_first_move),
    line("book.look.let-go", a_first_move),
    line("book.look.finish", finishing_a_copy_without_its_end),
    line("book.look.fence", finishing_at_a_later_generation),
    line("book.look.mark-source", undoing_a_move_back),
    line("book.look.reopen", let_go_under_an_open_row),
    line("book.look.forget", letting_accounts_go),
    line("book.look.forget-account", letting_accounts_go),
    Line {
        seat: 1,
        ..line("book.look.open", opening_a_copy)
    },
    Line {
        seat: 1,
        ..line("book.look.hold", opening_a_copy_not_known_whole)
    },
    Line {
        next_serves: false,
        ..line("book.look.owed", open_in_another_database)
    },
    line("book.look.copy-again", lost_after_two_moves),
    Line {
        next_serves: false,
        ..line("book.look.hold-open", open_under_another_groups_name)
    },
    line("book.look.stray", back_open_beside_its_target),
];

pub(super) fn set(url: &str, partition: &str, columns: &str) {
    let changed = losing(url)
        .execute(
            &format!("UPDATE book_partition_head SET {columns} WHERE partition = $1"),
            &[&partition],
        )
        .unwrap();
    assert_eq!(changed, 1, "{partition}: {columns}");
}

fn by_a_move(moved: MovedAcross) -> Ready {
    let (mover, partition) = (mover_by(&moved, "bor-0-first"), moved.partition.clone());
    Ready {
        watched: moved.stores.clone(),
        moved,
        act: Box::new(move || format!("{:?}", mover.run(&partition, 1, &Asked::default()))),
    }
}

fn by_a_sweep(moved: MovedAcross) -> Ready {
    let mover = mover_by(&moved, "bor-0-first");
    Ready {
        watched: moved.stores.clone(),
        moved,
        act: Box::new(move || format!("{:?}", mover.finish_or_undo())),
    }
}

fn by_the_targets_writer(moved: MovedAcross) -> Ready {
    let (store, partition) = (moved.targets_store(), moved.partition.clone());
    Ready {
        watched: vec![Arc::clone(&store)],
        moved,
        act: Box::new(move || format!("{:?}", store.open_from_record(&partition))),
    }
}

fn back_open_beside_its_target() -> Ready {
    by_a_sweep(super::strays::source_back_open("bor_look_stray").0)
}

fn a_first_move() -> Ready {
    by_a_move(written_in_the_first("bor_look_move", 2))
}

/// The target holds the whole copy of a move undone since, its accounts not
/// let go there yet.
fn over_a_copy_left() -> Ready {
    let moved = written_in_the_first("bor_look_copy", 2);
    let stops = || Arc::new(|_: &str| -> Result<(), String> { Err("stopped here".into()) });
    points::arm("book.forget.listed", &moved.partition, stops());
    let mover = mover_by(&moved, "bor-0-stops");
    stopped_at(&mover, "book.switch.copied", &moved.partition);
    points::disarm("book.forget.listed", &moved.partition);
    assert_eq!(now(&moved.record, &moved.partition).moving_to, None);
    let left = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(left.let_go && left.whole, "{left:?}");
    by_a_move(moved)
}

fn finishing_a_copy_without_its_end() -> Ready {
    let moved = written_in_the_first("bor_look_finish", 2);
    deposed_across(&moved.stores, &moved.record, &moved.partition, "bor-0-next");
    tail_lost(&moved.urls[1], &moved.partition);
    by_a_sweep(moved)
}

fn finishing_at_a_later_generation() -> Ready {
    let moved = written_in_the_first("bor_look_fence", 2);
    deposed_across(&moved.stores, &moved.record, &moved.partition, "bor-0-next");
    raised(&moved.record);
    super::super::super::moved_in::group_ones_taken(&moved.record);
    by_a_sweep(moved)
}

/// A move back stopped after its let-go, its copy not known whole.
fn undoing_a_move_back() -> Ready {
    let moved = opened_across("bor_look_mark");
    let mover = mover_by(&moved, "bor-0-stops");
    super::as_read::stopped(&mover, &moved.record, &moved.partition, 0);
    set(&moved.urls[0], &moved.partition, "copy_whole = false");
    by_a_sweep(moved)
}

fn let_go_under_an_open_row() -> Ready {
    let moved = written_in_the_first("bor_look_reopen", 2);
    set(&moved.urls[0], &moved.partition, "state = 'let-go'");
    by_a_sweep(moved)
}

/// As [`let_go_under_an_open_row`], and open in the other database.
fn open_in_another_database() -> Ready {
    let moved = written_in_the_first("bor_look_owed", 2);
    set(&moved.urls[0], &moved.partition, "state = 'let-go'");
    let open = format!("state = 'open', sequence = {}", moved.closed);
    set(&moved.urls[1], &moved.partition, &open);
    by_a_sweep(moved)
}

/// Its copy lost, and whole in two others: its last move's source, which the
/// record names, and what an earlier move left.
fn lost_after_two_moves() -> Ready {
    let moved = moved_across("bor_look_again", 3);
    moved.also_let_go_in(2);
    moved.accounts_lost();
    by_a_sweep(moved)
}

fn opening_a_copy() -> Ready {
    by_the_targets_writer(moved_across("bor_look_open", 2))
}

fn opening_a_copy_not_known_whole() -> Ready {
    let moved = moved_across("bor_look_hold", 2);
    set(&moved.urls[1], &moved.partition, "copy_whole = false");
    by_the_targets_writer(moved)
}

/// Open past its last move's close, under another group's name.
fn open_under_another_groups_name() -> Ready {
    let moved = written_in_the_first("bor_look_misnamed", 2);
    set(&moved.urls[0], &moved.partition, "writer_group = 1");
    let closed = format!("closed_sequence = {}", moved.closed - 1);
    super::back_open::in_record(&moved, &closed);
    by_a_sweep(moved)
}

fn opened_across(tag: &str) -> MovedAcross {
    let moved = moved_across(tag, 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved
}

fn letting_accounts_go() -> Ready {
    let moved = opened_across("bor_look_forget");
    let (mover, partition) = (mover_by(&moved, "bor-0-first"), moved.partition.clone());
    Ready {
        watched: moved.stores.clone(),
        moved,
        act: Box::new(move || format!("{:?}", mover.let_go_copies(&partition))),
    }
}

/// Every row of every table of the databases, and what the watched stores
/// answer. Its sessions are open and its reads written before the stop: an
/// act stopped in a transaction is ended when it stands idle.
struct Watch {
    read: Vec<(postgres::Client, String)>,
    watched: Vec<Arc<PostgresStore>>,
    partition: String,
}

impl Watch {
    fn of(ready: &Ready) -> Self {
        let read = ready.moved.urls.iter().map(|url| {
            let mut client = losing(url);
            let tables: Vec<String> = client
                .query(
                    "SELECT format('SELECT %L, string_agg(t::text, chr(10)) FROM %I t',
                                   table_name, table_name)
                       FROM information_schema.tables
                      WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                      ORDER BY table_name",
                    &[],
                )
                .unwrap()
                .iter()
                .map(|row| row.get(0))
                .collect();
            (client, tables.join(" UNION ALL "))
        });
        Self {
            read: read.collect(),
            watched: ready.watched.clone(),
            partition: ready.moved.partition.clone(),
        }
    }

    fn now(&mut self) -> Vec<(String, String)> {
        let mut found = Vec::new();
        for (d, (client, tables)) in self.read.iter_mut().enumerate() {
            for row in client.query(tables.as_str(), &[]).unwrap() {
                let rows: Option<String> = row.get(1);
                let table: &str = row.get(0);
                found.push((format!("database {d}, {table}"), rows.unwrap_or_default()));
            }
        }
        for (n, store) in self.watched.iter().enumerate() {
            let serves = format!("{:?}", store.serves(&self.partition));
            found.push((format!("store {n}, whether it serves"), serves));
        }
        found
    }
}

/// What the record says instead of what the act goes by.
#[derive(Clone, Copy, Debug)]
enum Change {
    /// The item's row: a move under way was undone, and names its source
    /// alone; an open one was moved to the other database.
    Row,
    /// The seat the act is made by: another's, the row as it was.
    Seat,
}

impl Change {
    fn make(self, record: &mut postgres::Client, url: &str, seat: u32, moved: (&str, u64)) {
        let (partition, closed) = moved;
        if let Change::Seat = self {
            let (url, seat) = (
                url.to_string(),
                Seat {
                    store: "bor".into(),
                    writer_group: seat,
                    writer_groups: 2,
                },
            );
            let open = move || {
                postgres::Client::connect(&url, postgres::NoTls)
                    .map_err(|failed| failed.to_string())
            };
            meridian_changes::seat::take(&open, &seat, "another", "a later holder").unwrap();
            return;
        }
        let changed = record
            .execute(
                "UPDATE ownership_assignment
                    SET writer_group = CASE state WHEN 'open' THEN 1 - writer_group
                                                  ELSE writer_group END,
                        database = CASE state WHEN 'open' THEN 1 - database ELSE database END,
                        epoch = CASE state WHEN 'open' THEN epoch + 1 ELSE epoch END,
                        closed_sequence = CASE state WHEN 'open' THEN $2 ELSE closed_sequence END,
                        state = 'open', target_group = NULL, target_database = NULL
                  WHERE store = 'bor' AND item = $1",
                &[&partition, &(closed as i64)],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    fn refused(self, partition: &str) -> String {
        match self {
            Change::Row => {
                format!("the ownership record's row of {partition} changed since it was read")
            }
            Change::Seat => format!("no longer holds the seat it acts on {partition} by"),
        }
    }
}

/// What this thread logs while `act` runs: a sweep says there why it left a
/// partition as it was.
pub(super) fn said_by(act: impl FnOnce() -> String) -> String {
    #[derive(Clone, Default)]
    struct Said(Arc<Mutex<String>>);
    impl tracing::field::Visit for Said {
        fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.lock().unwrap().push_str(&format!("{value:?}\n"));
        }
    }
    impl tracing::Subscriber for Said {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            event.record(&mut self.clone());
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let said = Said::default();
    let answered = tracing::subscriber::with_default(said.clone(), act);
    let logged = said.0.lock().unwrap().clone();
    logged + &answered
}

/// The databases whose head of the partition is open and written: each is
/// made with an open one that is not.
fn written_in(moved: &MovedAcross) -> Vec<usize> {
    let tips = moved.stores.iter().map(|store| store.tip(&moved.partition));
    tips.enumerate()
        .filter(|(_, tip)| {
            let tip = tip.as_ref().unwrap().as_ref();
            tip.is_some_and(|tip| !tip.let_go && tip.head > 0)
        })
        .map(|(d, _)| d)
        .collect()
}

/// The partition where the record names it and nowhere else, its accounts
/// with it, and written there; or held unserved there and named.
fn settled(moved: &MovedAcross, change: Change, serves: bool) {
    let partition = &moved.partition;
    let later = mover_by(moved, "bor-0-later");
    if let Change::Row = change {
        // Moved out of a database it is open in: let go there by that move,
        // here only now, so nothing but its look refused the act.
        let here = now(&moved.record, partition).database.unwrap() as usize;
        for d in written_in(moved).into_iter().filter(|d| *d != here) {
            set(
                &moved.urls[d],
                partition,
                "state = 'let-go', copy_whole = false",
            );
        }
    }
    // A sweep waits 750 ms for the record and for the store's other
    // databases under a head's lock, and leaves to the next sweep what it
    // was not answered for: the next sweep is run here.
    let mut swept = String::new();
    for _ in 0..40 {
        swept = said_by(|| format!("{:?}", later.finish_or_undo()));
        if !swept.contains("not answered within") {
            break;
        }
    }
    let row = now(&moved.record, partition);
    assert_eq!(row.moving_to, None, "its move is still under way");
    let here = row.database.unwrap() as usize;
    if !serves {
        let words = moved.stores[here].serves(partition).expect_err("held");
        assert!(meridian_changes::is_not_served(&words), "{words}");
        return;
    }
    let (store, opened) = moved.open_asked();
    assert!(
        matches!(opened, Ok(Some(_))),
        "{opened:?}\nthe sweep before it said: {swept}"
    );
    later.let_go_copies(partition).unwrap();
    assert_eq!(written_in(moved), [here], "open");
    let holding: Vec<usize> = (0..moved.urls.len())
        .filter(|d| moved.accounts(*d).contains(&moved.account))
        .collect();
    assert_eq!(holding, [here], "its accounts");
    super::super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
}

/// `line`'s act, `change` made at its stop.
fn runs(line: &Line, change: Change) {
    let ready = (line.ready)();
    let (partition, url) = (
        ready.moved.partition.clone(),
        ready.moved.record.to_string(),
    );
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    if let Change::Seat = change {
        // An item's token is the greater of its own and its group's seat's:
        // above the seat's, as one moved in can be, and a take leaves the
        // row as it was. Only the seat then says that another took it.
        record
            .execute(
                "UPDATE ownership_assignment SET epoch = epoch + 100
                  WHERE store = 'bor' AND item = $1 AND writer_group = $2",
                &[&partition, &(line.seat as i32)],
            )
            .unwrap();
    }
    let watch = Arc::new(Mutex::new(Watch::of(&ready)));
    let at_the_stop = Arc::new(Mutex::new(None));
    {
        let (act, seat, closed) = (line.act, line.seat, ready.moved.closed);
        let (watch, kept) = (Arc::clone(&watch), Arc::clone(&at_the_stop));
        let changes = Mutex::new(move |of: &str| {
            change.make(&mut record, &url, seat, (of, closed));
            *kept.lock().unwrap() = Some(watch.lock().unwrap().now());
        });
        points::arm(
            act,
            &partition,
            Arc::new(move |of: &str| -> Result<(), String> {
                points::disarm(act, of);
                (changes.lock().unwrap())(of);
                Ok(())
            }),
        );
    }
    let said = said_by(ready.act);
    points::disarm(line.act, &partition);
    let before = at_the_stop.lock().unwrap().take();
    let before = before.expect("the act does not reach its look");
    let after = watch.lock().unwrap().now();
    let changed: Vec<_> = before.iter().zip(&after).filter(|(a, b)| a != b).collect();
    assert!(changed.is_empty(), "not refused: {changed:#?}\n{said}");
    let words = change.refused(&partition);
    assert!(
        said.contains(&words),
        "refused, but not by its look: {said}"
    );
    settled(
        &ready.moved,
        change,
        line.next_serves || matches!(change, Change::Row),
    );
}

/// Each line run, and those that failed named together.
fn each_act_is_refused(change: Change) {
    let failed: Vec<String> = LINES
        .iter()
        .filter_map(|line| {
            let ran = std::panic::catch_unwind(|| runs(line, change));
            ran.err().map(|why| {
                let why = why
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| why.downcast_ref::<&str>().map(|why| why.to_string()));
                format!("{}: {}", line.act, why.unwrap_or_default())
            })
        })
        .collect();
    assert!(failed.is_empty(), "{change:?}\n{}", failed.join("\n\n"));
}

#[test]
fn no_act_is_made_on_a_row_the_record_has_changed_since() {
    each_act_is_refused(Change::Row);
}

#[test]
fn no_act_is_made_by_a_seat_another_has_taken_since() {
    each_act_is_refused(Change::Seat);
}

/// Every act the book's source names to `lock_as_read` has its line above,
/// and none is named twice.
#[test]
fn every_act_that_looks_again_has_a_line() {
    fn walk(at: &std::path::Path, text: &mut String) {
        for entry in std::fs::read_dir(at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, text);
            } else if path.extension().is_some_and(|it| it == "rs") {
                text.push_str(&std::fs::read_to_string(path).unwrap());
            }
        }
    }
    let mut source = String::new();
    walk(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut source,
    );
    // A function that takes the act's name hands on the one it is given.
    let takes: Vec<&str> = source
        .match_indices("act: &'static str")
        .map(|(at, _)| {
            let from = source[..at].rfind("fn ").unwrap() + 3;
            source[from..at].split(['(', '<']).next().unwrap()
        })
        .collect();
    assert!(takes.contains(&"lock_as_read"), "{takes:?}");
    let mut named = Vec::new();
    for name in takes {
        for (at, call) in source.match_indices(&format!(".{name}(")) {
            let given = source[at + call.len()..].trim_start();
            let given = given.split(',').next().unwrap();
            if given != "act" {
                named.push(given.trim_matches('"').to_string());
            }
        }
    }
    named.sort();
    let mut lines: Vec<&str> = LINES.iter().map(|line| line.act).collect();
    lines.sort();
    assert_eq!(named, lines, "the acts in the source, and the lines here");
}
