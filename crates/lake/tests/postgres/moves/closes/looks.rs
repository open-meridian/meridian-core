//! M2 4.2, 3.3: every act on a range's row made on the ownership record's
//! word looks at the record again under that row's lock (`lock_as_read`).
//! Here each is stopped just before it takes the lock, the record changed
//! there, and let go on: it is refused by that look and by nothing after
//! it, nothing in either database is written, and the next mover ends the
//! move as the record then says. An act with no line in [`LINES`] fails
//! [`every_act_that_looks_at_the_record_has_its_line`].

use super::source_token::{of_one, past_the_count};
use super::*;
use std::sync::Mutex;

/// What the record says by the time an act looks at it again.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Changed {
    /// The range's row names another place.
    Row(Elsewhere),
    /// The row as it was, and the mover's seat another's.
    Seat,
}

/// Where the record places the range since: open there, or, `moving`, its
/// target only.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Elsewhere {
    group: i32,
    database: i32,
    moving: bool,
}

const BACK: Elsewhere = Elsewhere {
    group: 0,
    database: 0,
    moving: false,
};

/// How a range stands when a mover comes to the act.
#[derive(Clone, Copy, Debug)]
enum Stands {
    /// Moved to group 1 in database 1 and not opened, its copy short of its
    /// close, in the write-ahead stream.
    Short,
    /// The same, its source's let-go lost too: open there under group 0. In
    /// no stream.
    SourceOpen,
    /// Group 1's in database 1, and asked now to move to group 0 in
    /// database 0.
    Asked,
    /// Moved to group 1 within its one database, its let-go and its open
    /// lost.
    LetGoLost,
    /// Its copy whole and not opened, and its row in database 0 open: held
    /// in both, by name. In no stream.
    OpenInBoth,
    /// Group 1's, let go in its one database, and its move undone.
    Undone,
    /// Group 1's, open in its one database, moving to group 0 within it: its
    /// mover stopped before its let-go.
    Intended,
    /// Group 1's, let go in its one database, moving to group 0 within it,
    /// and short of its last move's close: undone, and opened by nobody.
    LetGoShort,
    /// Let go in its one database toward group 1, its open owed, and the
    /// count lowered to one.
    PastTheCount,
    /// Moved to group 1 in database 1 and open there, its source open again
    /// at the close under group 0, its let-go lost. In no stream.
    Beside,
}

/// One act: how the range stands, the looks the mover makes up to its own,
/// that one last, and those it makes once this one refused it.
struct Line {
    stands: Stands,
    looks: &'static [&'static str],
    after: &'static [&'static str],
    row: Elsewhere,
    /// Where the next mover leaves it open, and naming which group: the row
    /// changed, and the seat. Each is as the record says, but for the one
    /// told at its line.
    ends: [&'static [(usize, i32)]; 2],
}

/// The looks of an open owed between two databases, in their order: the
/// range copied, and its tail again under its source's lock.
const OWED: [&str; 10] = [
    "lake.look.owed",
    "lake.look.begin-copy",
    "lake.look.copy",
    "lake.look.copy",
    "lake.look.point",
    "lake.look.let-go",
    "lake.look.fence",
    "lake.look.switch-owed",
    "lake.look.open",
    "lake.look.take-back-point",
];

/// Those of a move asked for, between two databases.
const ASKED: [&str; 5] = [
    "lake.look.begin-copy",
    "lake.look.copy",
    "lake.look.copy",
    "lake.look.point",
    "lake.look.let-go",
];

const fn owed(upto: usize) -> Line {
    Line {
        stands: Stands::Short,
        looks: OWED.split_at(upto).0,
        after: &[],
        row: BACK,
        ends: [&[(0, 0)], &[(1, 1)]],
    }
}

const LINES: [Line; 17] = [
    owed(1),
    // The same act where what it decides is a hold.
    Line {
        stands: Stands::OpenInBoth,
        ends: [&[(0, 0)], &[(0, 1)]],
        ..owed(1)
    },
    owed(2),
    owed(3),
    owed(5),
    // Refused, it asks for its pointer to name the source again.
    Line {
        stands: Stands::Asked,
        looks: &ASKED,
        after: &["lake.look.point"],
        row: Elsewhere {
            group: 1,
            database: 1,
            moving: false,
        },
        ends: [&[(1, 1)], &[(1, 1)]],
    },
    // The same of an open owed. The seat changed, the next mover finishes the
    // move: the copy whole now, and its source still open at the close.
    Line {
        stands: Stands::SourceOpen,
        after: &["lake.look.point"],
        ends: [&[(0, 0)], &[(1, 1)]],
        ..owed(6)
    },
    Line {
        stands: Stands::LetGoLost,
        looks: &["lake.look.owed", "lake.look.let-go"],
        ends: [&[(0, 0)], &[(0, 1)]],
        ..owed(6)
    },
    owed(7),
    // The open's own look would refuse what this one lets by.
    owed(8),
    owed(9),
    // Opened by now: the record moves it on, and that move is undone.
    Line {
        row: Elsewhere {
            moving: true,
            ..BACK
        },
        ends: [&[(1, 1)], &[(1, 1)]],
        ..owed(10)
    },
    Line {
        stands: Stands::Undone,
        looks: &["lake.look.owed", "lake.look.reopen"],
        ends: [&[(0, 0)], &[(0, 1)]],
        ..owed(1)
    },
    // The two of an abort with no act under its row's lock before it.
    Line {
        stands: Stands::Intended,
        looks: &["lake.look.abort"],
        row: Elsewhere { group: 1, ..BACK },
        ends: [&[(0, 1)], &[(0, 1)]],
        ..owed(1)
    },
    Line {
        stands: Stands::LetGoShort,
        looks: &["lake.look.undo"],
        ends: [&[], &[]],
        ..owed(1)
    },
    // Moved on from a group past the count: undone in the record by the next
    // mover, whose sweep after moves it on.
    Line {
        stands: Stands::PastTheCount,
        looks: &["lake.look.owed", "lake.look.raise"],
        ends: [&[(0, 0)], &[]],
        ..owed(1)
    },
    // The record moves it back by now: that move is undone by the next
    // sweep, and the source let go by the one after.
    Line {
        stands: Stands::Beside,
        looks: &["lake.look.stray"],
        row: Elsewhere {
            moving: true,
            ..BACK
        },
        ends: [&[(1, 1)], &[(1, 1)]],
        ..owed(1)
    },
];

impl Line {
    fn act(&self) -> &'static str {
        self.looks[self.looks.len() - 1]
    }
}

/// A range standing as a line says, over its databases.
struct Made {
    urls: Vec<Scratch>,
    zeros: Vec<Arc<PostgresStore>>,
    partition: String,
    record: Scratch,
}

/// `partition`'s row of `record` moving to group 0 in database 0, its last
/// move closed at `closed` where that is given.
fn moving_home(record: &str, partition: &str, closed: Option<i64>) {
    let moving = "UPDATE ownership_assignment
                     SET state = 'moving', target_group = 0, target_database = 0,
                         closed_sequence = coalesce($2, closed_sequence)
                   WHERE store = 'lake' AND item = $1";
    let changed = session(record).execute(moving, &[&partition, &closed]);
    assert_eq!(changed.unwrap(), 1, "the record says it moves");
}

impl Made {
    fn of(stands: Stands, tag: &str) -> Self {
        let between = |lost: fn(&str, &str, i64)| {
            let (a, record, partition, closed) = moved_across_then(tag, lost);
            // A later generation, so the finish has a row to fence.
            raised(&record);
            (a, record, partition, closed)
        };
        let short = |url: &str, of: &str, whole: i64| back_at(url, of, whole - 1, "let-go");
        let (a, record, partition) = match stands {
            Stands::PastTheCount => {
                let (urls, partition, record) = past_the_count(&tag.replace('-', "_"));
                return Self {
                    zeros: vec![of_one(&urls[0])],
                    urls,
                    partition,
                    record,
                };
            }
            Stands::LetGoLost | Stands::Undone | Stands::LetGoShort | Stands::Intended => {
                let (url, zero, partition, record) = let_go_lost(&tag.replace('-', "_"));
                let state = match stands {
                    Stands::Intended => "open",
                    _ => "let-go",
                };
                match stands {
                    Stands::Intended => moving_home(&record, &partition, None),
                    Stands::LetGoShort => moving_home(&record, &partition, Some(9_999)),
                    _ => {}
                }
                if !matches!(stands, Stands::LetGoLost) {
                    let epoch = super::now(&record, &partition).token.epoch as i64;
                    session(&url)
                        .execute(
                            "UPDATE lake_partition
                                SET state = $3, writer_group = 1, epoch = $2
                              WHERE dataset = $1",
                            &[&partition, &epoch, &state],
                        )
                        .unwrap();
                }
                return Self {
                    urls: vec![url],
                    zeros: vec![zero],
                    partition,
                    record,
                };
            }
            Stands::Asked => {
                let a = across_owned(tag, false, 1);
                let partition = a.dataset.clone();
                let record = record_of(&format!("{tag}_record"), &partition, 2, (1, 1));
                (a, record, partition)
            }
            Stands::Short => {
                let (a, record, partition, _) = between(short);
                (a, record, partition)
            }
            Stands::SourceOpen => {
                // Of the record's generation: no other is let go again.
                let (a, record, partition, _) = moved_across_then(tag, short);
                no_stream(&a);
                session(&a.urls[0])
                    .execute(
                        "UPDATE lake_partition
                            SET writer_group = 0, state = 'open', generation = 1
                          WHERE dataset = $1",
                        &[&partition],
                    )
                    .unwrap();
                (a, record, partition)
            }
            Stands::Beside => {
                let (a, record, partition, _) = moved_across_then(tag, |_, _, _| ());
                no_stream(&a);
                let token = super::now(&record, &partition).token;
                let open = |url: &str, group: i32, epoch: i64| {
                    session(url)
                        .execute(
                            "UPDATE lake_partition
                                SET state = 'open', writer_group = $2, epoch = $3, generation = $4
                              WHERE dataset = $1",
                            &[&partition, &group, &epoch, &(token.generation as i32)],
                        )
                        .unwrap();
                };
                open(&a.urls[0], 0, token.epoch as i64 - 1);
                open(&a.urls[1], 1, token.epoch as i64);
                (a, record, partition)
            }
            Stands::OpenInBoth => {
                let (a, record, partition, closed) = between(|_, _, _| ());
                no_stream(&a);
                back_at(&a.urls[0], &partition, closed - 1, "open");
                (a, record, partition)
            }
        };
        Self {
            urls: a.urls,
            zeros: a.zeros,
            partition,
            record,
        }
    }

    fn sweep(&self, holder: &str) {
        self.mover(holder).finish_or_undo();
    }

    fn mover(&self, holder: &str) -> Mover {
        Mover::new(
            self.zeros.clone(),
            self.zeros[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(5),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .through_record(
            opener(&self.record),
            taken_of(&self.record, holder, self.zeros[0].groups().count()),
        )
    }

    /// Where the range is open, and naming which group.
    fn opened(&self) -> Vec<(usize, i32)> {
        let rows = self.urls.iter().map(|url| range_row(url, &self.partition));
        rows.enumerate()
            .filter(|(_, row)| row.3 == "open")
            .map(|(d, row)| (d, row.0))
            .collect()
    }
}

/// Every row of what a move writes in each of `urls`, whole, with the
/// transaction that wrote it: a row written again as it was differs.
fn kept(urls: &[String]) -> Vec<String> {
    let mut rows = Vec::new();
    for url in urls {
        let mut client = session(url);
        for table in [
            "lake_partition",
            "lake_row",
            "lake_latest",
            "lake_write_ahead",
        ] {
            let read = format!("SELECT '{table} ' || t.xmin || ' ' || t::text FROM {table} t");
            let mut held: Vec<String> = client
                .query(&read, &[])
                .unwrap()
                .iter()
                .map(|row| row.get(0))
                .collect();
            held.sort();
            rows.extend(held);
        }
    }
    rows
}

fn change(record: &str, partition: &str, to: Changed) {
    let mut client = session(record);
    let changed = match to {
        Changed::Seat => client.execute(
            "UPDATE ownership_seat SET holder = 'lake-0-next', epoch = epoch + 1
              WHERE store = 'lake' AND writer_group = 0",
            &[],
        ),
        Changed::Row(to) if to.moving => client.execute(
            "UPDATE ownership_assignment
                SET state = 'moving', target_group = $2, target_database = $3
              WHERE store = 'lake' AND item = $1",
            &[&partition, &to.group, &to.database],
        ),
        Changed::Row(to) => client.execute(
            "UPDATE ownership_assignment
                SET writer_group = $2, database = $3, epoch = epoch + 1,
                    state = 'open', target_group = NULL, target_database = NULL
              WHERE store = 'lake' AND item = $1",
            &[&partition, &to.group, &to.database],
        ),
    };
    assert_eq!(changed.unwrap(), 1, "the record changed");
}

/// What a mover says as it goes, each event's fields in one line: a refusal
/// its sweep meets is told nowhere else.
#[derive(Clone, Default)]
pub(super) struct Said(pub(super) Arc<Mutex<Vec<String>>>);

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
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!("{field}={value:?} ");
            }
        }
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// [`kept`] of each of `urls` alone.
fn each_kept(urls: &[String]) -> Vec<Vec<String>> {
    urls.iter()
        .map(|url| kept(std::slice::from_ref(url)))
        .collect()
}

/// `partition`'s rows of `lake_latest` among `rows` ([`kept`]), a range
/// never split: each by its key, its dataset, data type and row key.
fn latest_of(rows: &[String], partition: &str) -> std::collections::BTreeMap<String, String> {
    rows.iter()
        .filter_map(|row| {
            let (_, tuple) = row.strip_prefix("lake_latest ")?.split_once(" (")?;
            let key: Vec<&str> = tuple.split(',').take(3).collect();
            (key[0] == partition).then(|| (key.join(","), row.clone()))
        })
        .collect()
}

/// `line`'s act stopped before its look, the record changed `to`, and let go
/// on: every way it is not as the rule has it.
fn faults(line: &Line, to: Changed, tag: &str) -> Vec<String> {
    let act = line.act();
    let made = Made::of(line.stands, tag);
    let first = made.mover("lake-0-first");
    let looked = Arc::new(Mutex::new(Vec::new()));
    let was = Arc::new(Mutex::new(None));
    let names: std::collections::BTreeSet<&str> = LINES.iter().map(Line::act).collect();
    for name in &names {
        let (name, looked, was) = (*name, Arc::clone(&looked), Arc::clone(&was));
        let urls: Vec<String> = made.urls.iter().map(|url| url.to_string()).collect();
        let record = made.record.to_string();
        points::arm(
            name,
            &made.partition,
            Arc::new(move |partition: &str| {
                looked.lock().unwrap().push(name);
                let mut was = was.lock().unwrap();
                if name == act && was.is_none() {
                    *was = Some(each_kept(&urls));
                    change(&record, partition, to);
                }
                Ok(())
            }),
        );
    }
    let said = Said::default();
    let answered = tracing::subscriber::with_default(said.clone(), || match line.stands {
        Stands::Asked => {
            assert!(first.begin(&made.partition));
            format!("{:?}", first.run(&made.partition, 0, &Asked::default()))
        }
        _ => format!("{:?}", first.finish_or_undo()),
    });
    for name in &names {
        points::disarm(name, &made.partition);
    }
    let mut faults = Vec::new();
    let mut fault = |what: String| faults.push(format!("{act}, {to:?}: {what}"));
    let looked = looked.lock().unwrap().clone();
    let Some(was) = was.lock().unwrap().take() else {
        return vec![format!("{act}, {to:?}: never reached, only {looked:?}")];
    };
    if looked != [line.looks, line.after].concat() {
        fault(format!("not refused by its own look: {looked:?}"));
    }
    let words = match to {
        Changed::Row(_) => "changed since it was read",
        Changed::Seat => "no longer holds the seat",
    };
    let said = said.0.lock().unwrap().join("\n") + &answered;
    if !said.contains(words) {
        fault(format!("{words:?} not said:\n{said}"));
    }
    let urls: Vec<String> = made.urls.iter().map(|url| url.to_string()).collect();
    let after = each_kept(&urls);
    // The database that holds the range now, by the record and its own row.
    let placed = super::now(&made.record, &made.partition);
    let home = (placed.database.filter(|_| placed.moving_to.is_none()))
        .map(|named| named as usize)
        .filter(|named| range_row(&made.urls[*named], &made.partition).3 == "open");
    let latest = |rows: &[String]| latest_of(rows, &made.partition);
    for (d, (was_here, now)) in was.iter().zip(&after).enumerate() {
        let new: Vec<_> = now.iter().filter(|row| !was_here.contains(row)).collect();
        let mut gone: Vec<_> = was_here.iter().filter(|row| !now.contains(row)).collect();
        // The range's latest versions go from a database the record does not
        // name for it, on its word asked again under that let-go's own lock,
        // whoever holds the seat (M2 4.2, step 5 and Abort): what an undone
        // move copied, or a finished one left. No act of this look's, and
        // only where the database the record names has the range open, its
        // own latest versions untouched, every key gone here among them (DL
        // 2026-12-24 22:37, 5).
        if let Some(home) = home.filter(|home| *home != d) {
            let (stood, stands) = (latest(&was[home]), latest(&after[home]));
            gone.retain(
                |gone| match latest_of(&[gone.to_string()], &made.partition) {
                    one if one.is_empty() => true,
                    one => stood != stands || !one.keys().all(|key| stands.contains_key(key)),
                },
            );
        }
        if !(new.is_empty() && gone.is_empty()) {
            fault(format!(
                "written in database {d}: {new:#?} in place of {gone:#?}"
            ));
        }
    }
    // What it holds unserved in memory is the move's hold alone, never one
    // decided on what is no longer so.
    for store in &made.zeros {
        if let Err(held) = store.item_served(&made.partition) {
            if !meridian_changes::moves::is_opened_not_yet(&held) {
                fault(format!("held on what it read before: {held}"));
            }
        }
    }
    made.sweep("lake-0-after");
    if matches!((line.stands, to), (Stands::Beside, Changed::Row(_))) {
        made.sweep("lake-0-after");
    }
    let ends = line.ends[usize::from(to == Changed::Seat)];
    let row = super::now(&made.record, &made.partition);
    if made.opened() != ends || row.moving_to.is_some() {
        fault(format!(
            "the next mover leaves it open at {:?}, not {ends:?}, the record at {row:?}",
            made.opened()
        ));
    }
    // Left open anywhere but as the record says, it is served by nobody.
    let recorded = (row.database.unwrap_or(0) as usize, row.writer_group as i32);
    let served = |store: &Arc<PostgresStore>| store.item_served(&made.partition).is_ok();
    if ends != [recorded] && made.zeros.iter().any(served) {
        fault(format!("served at {ends:?}, the record at {row:?}"));
    }
    faults
}

/// Every line, both changes, each fault of any told at once.
#[test]
fn an_act_on_a_record_changed_since_it_was_read_is_refused_by_its_own_look() {
    let mut found = Vec::new();
    for (n, line) in LINES.iter().enumerate() {
        for (which, to) in [("row", Changed::Row(line.row)), ("seat", Changed::Seat)] {
            found.extend(faults(line, to, &format!("lake-look-{which}-{n}")));
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

/// Each look in the lake's shipped source, by the name it gives its act.
fn looks_in_source() -> Vec<String> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let (mut dirs, mut looks) = (vec![root], Vec::new());
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let code: String = text
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .flat_map(|line| [line, "\n"])
                .collect();
            let at = path.display();
            // The record asked again anywhere else has its own stop.
            assert_eq!(
                code.matches(".still()").count(),
                code.matches("at_look(").count() - code.matches("fn at_look(").count(),
                "{at}: a look with no stop before it"
            );
            for (from, call) in code.match_indices(".lock_as_read(") {
                let given = code[from + call.len()..].split(',').next().unwrap().trim();
                assert!(
                    given.starts_with("\"lake.look.") || given == "act",
                    "{at}: an act not named to its look: {given}"
                );
            }
            looks.extend(
                code.split('"')
                    .filter(|word| word.starts_with("lake.look."))
                    .map(str::to_string),
            );
        }
    }
    looks.sort();
    looks
}

/// An act that looks at the record and has no line fails, and so do two
/// acts under one name.
#[test]
fn every_act_that_looks_at_the_record_has_its_line() {
    let lines: std::collections::BTreeSet<&str> = LINES.iter().map(Line::act).collect();
    let lines: Vec<&str> = lines.into_iter().collect();
    assert_eq!(looks_in_source(), lines);
}
