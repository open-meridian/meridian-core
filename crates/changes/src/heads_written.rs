//! A head of the book and a range's row of the lake are written by an act
//! that took the head's lock and asked the ownership record again there
//! (`lock_as_read`), and by the few places named here, each with why (M2
//! 4.2, 3.3). Read from the two stores' source: a statement added anywhere
//! else fails, and so does an act handed no record in shipped code.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The one function an act on the record's word reaches a head by.
const ONE_WAY: &str = "lock_as_read(";

/// A place that writes a head past [`ONE_WAY`]: its file under the store's
/// `src`, its function, how many statements or table names it has, and why.
type Named = (&'static str, &'static str, usize, &'static str);

/// A table an act on the record's word writes, and the places that write it
/// otherwise.
struct Table {
    table: &'static str,
    named: &'static [Named],
}

struct Store {
    source: &'static str,
    tables: &'static [Table],
    /// The functions whose own text puts a move's transaction, or a split's,
    /// on the synchronous standby, in a store whose sessions leave it out:
    /// the one way, and whatever else begins one.
    waits: &'static [(&'static str, &'static str)],
    /// Shipped calls that hand an act no record, by the calling function.
    recordless: &'static [Named],
}

const BOOK: Store = Store {
    source: "bor/src",
    waits: &[],
    tables: &[Table {
        table: "book_partition_head",
        named: &[
            ("postgres.rs", "stamp_generation", 1, "a restore's stamp"),
            (
                "postgres.rs",
                "make_partitions",
                1,
                "each partition's first head, empty",
            ),
            (
                "postgres.rs",
                "chain",
                1,
                "a migration's digests, before any writer",
            ),
            (
                "postgres.rs",
                "try_batch",
                2,
                "the commit, and its own raise of a head of its group's",
            ),
            (
                "postgres.rs",
                "adopt_epoch",
                1,
                "the origin of heads made before it was kept",
            ),
            ("postgres.rs", "raise", 4, "a take's raise"),
            (
                "postgres.rs",
                "switch_within",
                3,
                "a move with no record, which tests alone run",
            ),
            (
                "postgres.rs",
                "pin_owners",
                1,
                "a head naming no group, given its owner's name",
            ),
            (
                "postgres.rs",
                "BOOK_HEADS",
                1,
                "the tables a generation is compared with: read",
            ),
            (
                "postgres/look.rs",
                "keep_identity",
                1,
                "the identity of the database, no act of a move",
            ),
            (
                "postgres/look.rs",
                "take_over_on",
                1,
                "ends deposed writers' sessions: read",
            ),
            (
                "postgres/heads.rs",
                "make_absent_head",
                1,
                "asks the record first, and makes only where none is",
            ),
            (
                "postgres/whole.rs",
                "make_let_go",
                1,
                "called by a copy's first act, under its lock",
            ),
            (
                "postgres/whole.rs",
                "mark",
                1,
                "called by a copy's first act, under its lock",
            ),
        ],
    }],
    recordless: &[(
        "postgres.rs",
        "open_at",
        1,
        "the open of a move with no record, which tests alone run",
    )],
};

const LAKE: Store = Store {
    source: "lake/src",
    waits: &[
        ("postgres/heads.rs", "lock_as_read"),
        ("postgres/moves.rs", "switch_range_within"),
        ("postgres.rs", "split_partition"),
    ],
    tables: &[
        Table {
            table: "lake_partition",
            named: &[
                ("postgres.rs", "stamp_generation", 1, "a restore's stamp"),
                (
                    "postgres.rs",
                    "head",
                    2,
                    "the commit's: a range's first row, and its own raise of a row of its group's",
                ),
                ("postgres.rs", "move_head", 1, "the commit"),
                (
                    "postgres.rs",
                    "write_ahead_carried",
                    1,
                    "what the stream gave a range, no head",
                ),
                (
                    "postgres.rs",
                    "split_partition",
                    3,
                    "a split: its own lock on the range's row, the record written after its commit",
                ),
                (
                    "postgres.rs",
                    "remove_before",
                    2,
                    "retention's own raise, and its count of rows",
                ),
                (
                    "postgres.rs",
                    "LAKE_HEADS",
                    1,
                    "the tables a generation is compared with: read",
                ),
                ("postgres.rs", "raise", 4, "a take's raise"),
                (
                    "postgres.rs",
                    "take_over_once",
                    1,
                    "ends deposed writers' sessions: read",
                ),
                (
                    "postgres/moves.rs",
                    "switch_range_within",
                    2,
                    "a move within a database with no record, which tests alone run",
                ),
                (
                    "postgres/moves.rs",
                    "copy_range_from",
                    2,
                    "the copy's rows, only where none is",
                ),
                (
                    "postgres/pinned.rs",
                    "pin_owners",
                    1,
                    "a row naming no group, given its owner's name",
                ),
                (
                    "postgres/moves/latest.rs",
                    "hold_row",
                    1,
                    "the key of a range with no row here, held by a row its own transaction \
                     deletes: nobody sees it, and no head is changed",
                ),
                (
                    "postgres/moves/latest.rs",
                    "release_row",
                    1,
                    "the row `hold_row` made, deleted before its transaction ends",
                ),
            ],
        },
        Table {
            table: "lake_write_ahead",
            named: &[
                (
                    "postgres.rs",
                    "record_write_ahead_batch",
                    1,
                    "the commit's own place",
                ),
                (
                    "postgres.rs",
                    "write_ahead_carried",
                    1,
                    "a place kept under another name",
                ),
                (
                    "postgres/moves/take_back.rs",
                    "keep",
                    1,
                    "called by `let_go_row`, after its look",
                ),
                (
                    "postgres/moves/take_back.rs",
                    "take_back",
                    1,
                    "called by an open, after its look",
                ),
            ],
        },
        Table {
            table: "lake_latest",
            named: &[
                ("postgres.rs", "convert_page", 1, "a migration's page"),
                ("postgres.rs", "offer_latest", 1, "the commit"),
                ("postgres.rs", "remove_before", 2, "retention's"),
                (
                    "postgres/moves.rs",
                    "copy_range_from",
                    2,
                    "the copy's latest versions, before its row is let go here",
                ),
                (
                    "postgres/moves/latest.rs",
                    "let_latest_go",
                    1,
                    "after the lock `hold_row` takes, which holds a range with no row here too, \
                     and the record and the mover's seat asked again under it",
                ),
            ],
        },
    ],
    recordless: &[
        (
            "postgres/moves.rs",
            "open_moved_in",
            1,
            "the open of a move with no record, which tests alone run",
        ),
        (
            "postgres/moves.rs",
            "switch_range_within",
            3,
            "a move with no record, which tests alone run",
        ),
    ],
};

/// A store's shipped source by its path under `src`: no test module's file,
/// and nothing after a file's own `#[cfg(test)]` module.
fn shipped(source: &str) -> BTreeMap<String, String> {
    fn walk(at: &Path, files: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, files);
            } else if path.extension().is_some_and(|it| it == "rs") {
                files.push(path);
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(source);
    let mut files = Vec::new();
    walk(&root, &mut files);
    let under = |path: &PathBuf| path.strip_prefix(&root).unwrap().display().to_string();
    files
        .iter()
        .map(|path| (under(path), std::fs::read_to_string(path).unwrap()))
        .filter(|(name, _)| !name.contains("tests"))
        .map(|(name, text)| {
            let end = text.find("#[cfg(test)]\nmod tests {").unwrap_or(text.len());
            (name, text[..end].to_string())
        })
        .collect()
}

/// `text` with its comments blanked, its lines and lengths kept.
fn code(text: &str) -> String {
    text.split_inclusive('\n')
        .map(|line| {
            if line.trim_start().starts_with("//") {
                " ".repeat(line.len() - 1) + "\n"
            } else {
                line.to_string()
            }
        })
        .collect()
}

/// Each function of `code`, or `const`, by its name: where it starts, and
/// its text, to the start of the next.
fn items(code: &str) -> Vec<(String, usize, &str)> {
    let mut starts = Vec::new();
    let mut at = 0;
    for line in code.split_inclusive('\n') {
        let words = line.trim_start();
        let depth = line.len() - words.len();
        let named = words
            .find("fn ")
            .filter(|before| {
                words[..*before].split_whitespace().all(|word| {
                    word.starts_with("pub")
                        || ["const", "async", "in", "unsafe"].contains(&word)
                        || word.ends_with(')')
                })
            })
            .map(|before| &words[before + 3..])
            .or_else(|| words.strip_prefix("const "));
        if let Some(named) = named.filter(|_| depth <= 4) {
            let end = named
                .find(|c: char| !c.is_alphanumeric() && c != '_')
                .unwrap_or(named.len());
            starts.push((named[..end].to_string(), at));
        }
        at += line.len();
    }
    let ends = starts.iter().skip(1).map(|(_, at)| *at).chain([code.len()]);
    let ends: Vec<usize> = ends.collect();
    starts
        .iter()
        .zip(ends)
        .map(|((name, at), end)| (name.clone(), *at, &code[*at..end]))
        .collect()
}

/// Where `code` writes `table`, or hands its name on for another to: the
/// words before it, however a statement is broken into lines.
fn writes(code: &str, table: &str) -> Vec<usize> {
    const VERBS: [&[&str]; 6] = [
        &["UPDATE"],
        &["INSERT", "INTO"],
        &["DELETE", "FROM"],
        &["MERGE", "INTO"],
        &["TRUNCATE"],
        &["ONLY"],
    ];
    code.match_indices(table)
        .filter(|(at, _)| {
            let after = code[at + table.len()..].chars().next();
            if after.is_some_and(|c| c.is_alphanumeric() || c == '_') {
                return false;
            }
            if code[..*at].ends_with('"') && after == Some('"') {
                return true;
            }
            let before: Vec<String> = code[..*at]
                .trim_end_matches("public.")
                .rsplit(|c: char| c.is_whitespace() || c == '"')
                .filter(|word| !word.is_empty())
                .take(2)
                .map(str::to_uppercase)
                .collect();
            VERBS.iter().any(|verb| {
                verb.len() <= before.len() && verb.iter().rev().zip(&before).all(|(a, b)| a == b)
            })
        })
        .map(|(at, _)| at)
        .collect()
}

/// The `(` of the arguments `item`, a function named `name`, declares: past
/// its `pub(..)` and its generics. None for a `const`.
fn takes_at(item: &str, name: &str) -> Option<usize> {
    let after = item.find(&format!("fn {name}"))? + 3 + name.len();
    let (mut depth, mut last) = (0, ' ');
    for (at, c) in item[after..].char_indices() {
        match c {
            '<' => depth += 1,
            '>' if last != '-' => depth -= 1,
            '(' if depth == 0 => return Some(after + at),
            _ => {}
        }
        last = c;
    }
    None
}

/// The arguments of the call whose `(` is at `open`, split at its commas.
fn arguments(code: &str, open: usize) -> Vec<String> {
    let (mut depth, mut from, mut found) = (0, open + 1, Vec::new());
    for (at, c) in code[open..].char_indices().map(|(at, c)| (open + at, c)) {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            _ => {}
        }
        if (c == ',' && depth == 1) || depth == 0 {
            found.push(code[from..at].trim().to_string());
            from = at + 1;
        }
        if depth == 0 {
            break;
        }
    }
    found.retain(|argument| !argument.is_empty());
    found
}

/// What is wrong in `files`, a store's source as [`shipped`] reads it.
fn faults(store: &Store, files: &BTreeMap<String, String>) -> Vec<String> {
    let files: Vec<(&String, String)> = files.iter().map(|(at, text)| (at, code(text))).collect();
    let mut faults = Vec::new();
    let mut seen: Vec<BTreeMap<(&str, &str), usize>> = Vec::new();
    seen.resize_with(store.tables.len(), BTreeMap::new);
    let mut found = 0;
    let mut bare: BTreeMap<(&str, &str), usize> = BTreeMap::new();
    // Each act that goes by the record: the place of what it goes by among
    // its arguments, `self` left out.
    let mut acts = Vec::new();
    for (_, code) in &files {
        for (name, _, text) in items(code) {
            let Some(open) = takes_at(text, &name) else {
                continue;
            };
            let mut takes = arguments(text, open);
            takes.retain(|it| !it.ends_with("self"));
            if let Some(nth) = takes.iter().position(|it| it.contains("Option<&AsRead>")) {
                acts.push((name, nth));
            }
        }
    }
    for (file, code) in &files {
        for (name, start, text) in items(code) {
            let listed = |list: &'static [Named], seen: &mut BTreeMap<_, usize>| {
                list.iter()
                    .find(|(at, of, ..)| at == file && *of == name)
                    .map(|(at, of, ..)| *seen.entry((*at, *of)).or_default() += 1)
                    .is_some()
            };
            let one_way = text.find(ONE_WAY).unwrap_or(usize::MAX);
            for (Table { table, named }, seen) in store.tables.iter().zip(&mut seen) {
                for at in writes(text, table) {
                    let line = code[..start + at].lines().count();
                    if at > one_way || listed(named, seen) {
                        continue;
                    }
                    faults.push(format!(
                        "{file}:{line}: `{name}` writes {table} past the one way"
                    ));
                }
            }
            if !store.waits.is_empty() {
                let waits = store.waits.contains(&(file.as_str(), name.as_str()));
                match (waits, text.contains("synchronous_commit")) {
                    (true, true) => found += 1,
                    (true, false) => faults.push(format!(
                        "{file}: `{name}` commits without the synchronous standby"
                    )),
                    (false, true) if text.contains(ONE_WAY) => faults.push(format!(
                        "{file}: `{name}` sets what the one way's commit waits for"
                    )),
                    _ => {}
                }
            }
            for (act, nth) in &acts {
                for (at, _) in text.match_indices(&format!(".{act}(")) {
                    let given = arguments(text, at + act.len() + 1);
                    if given.get(*nth).map(String::as_str) != Some("None")
                        || listed(store.recordless, &mut bare)
                    {
                        continue;
                    }
                    let line = code[..start + at].lines().count();
                    faults.push(format!("{file}:{line}: `{name}` hands `{act}` no record"));
                }
            }
        }
    }
    if found != store.waits.len() {
        faults.push(format!(
            "{found} of the {} places that wait for the synchronous standby were found",
            store.waits.len()
        ));
    }
    let named = store.tables.iter().map(|it| it.named).zip(seen);
    for (list, seen) in named.chain([(store.recordless, bare)]) {
        for (file, name, count, why) in list {
            let found = seen.get(&(*file, *name)).copied().unwrap_or(0);
            if found != *count {
                faults.push(format!(
                    "{file}: `{name}` ({why}) is named with {count}, and has {found}"
                ));
            }
        }
    }
    faults
}

#[test]
fn a_head_is_written_by_the_one_way_and_the_places_named_alone() {
    for store in [&BOOK, &LAKE] {
        let faults = faults(store, &shipped(store.source));
        assert!(faults.is_empty(), "{}", faults.join("\n"));
    }
}

/// The check itself: each of these, added to either store's own source, is
/// found and named.
#[test]
fn a_write_added_past_the_one_way_is_found() {
    let planted = [&BOOK, &LAKE].map(|store| store.tables.iter().map(move |it| (store, it.table)));
    for (store, table) in planted.into_iter().flatten() {
        let planted = [
            (
                format!("fn astray(tx: &mut T) {{\n    tx.execute(\"UPDATE {table} SET state = 'open' WHERE item = $1\", &[]);\n}}\n"),
                "past the one way",
            ),
            (
                format!("fn astray(tx: &mut T) {{\n    tx.execute(\"DELETE\n        FROM {table}\", &[]);\n}}\n"),
                "past the one way",
            ),
            (
                format!("fn astray(tx: &mut T) {{\n    raise_all(tx, \"{table}\");\n}}\n"),
                "past the one way",
            ),
            // Written first, and only then the lock and the record.
            (
                format!("fn astray(&self) {{\n    tx.execute(\"UPDATE {table} SET epoch = 0\", &[]);\n    self.lock_as_read(act, tx, p, read, None)?;\n}}\n"),
                "past the one way",
            ),
            // Whatever its place among the arguments, the record is none.
            (
                "fn astray(&self) {\n    self.lock_as_read(None, None, None, None, None)?;\n}\n"
                    .to_string(),
                "no record",
            ),
        ];
        for (text, words) in planted {
            let mut files = shipped(store.source);
            files.insert("astray.rs".to_string(), text.clone());
            let faults = faults(store, &files);
            assert!(
                matches!(faults.as_slice(), [one] if one.contains("`astray`") && one.contains(words)),
                "{table}: {text}{faults:?}"
            );
        }
    }
}

/// An act of a move committed without the synchronous standby, in a store
/// whose sessions leave it out, is found: the one way without it, a switch
/// begun without it, and an act that takes it off again.
#[test]
fn an_act_that_does_not_wait_for_the_standby_is_found() {
    for (at, _) in LAKE.waits {
        let mut files = shipped(LAKE.source);
        let text = files.get_mut(*at).unwrap();
        *text = text.replace("synchronous_commit", "commit_delay");
        let faults = faults(&LAKE, &files);
        let words = "commits without the synchronous standby";
        assert!(
            faults
                .iter()
                .any(|it| it.contains(at) && it.contains(words)),
            "{faults:?}"
        );
    }
    let mut files = shipped(LAKE.source);
    files.insert(
        "astray.rs".to_string(),
        "fn astray(&self) {\n    self.lock_as_read(act, tx, p, read, None)?;\n    \
         tx.batch_execute(\"SET LOCAL synchronous_commit = local\");\n}\n"
            .to_string(),
    );
    let faults = faults(&LAKE, &files);
    assert!(
        matches!(faults.as_slice(), [one] if one.contains("sets what the one way's commit waits for")),
        "{faults:?}"
    );
}
