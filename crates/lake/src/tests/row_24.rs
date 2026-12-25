//! Contract 31's row 24 removes `OVERLOADED` for a hand-off taken short (M5
//! §13 item 13; the scale-out spec's 6.7, "in both profiles"), and F-P7 keeps
//! it sent until v32 item 3 deletes the hand-off. `tools/interims.tsv` is what
//! v32's deletion works from, so each site sending it carries its
//! interim marker for v32 naming row 24 (review-p31b-2 F1): every
//! `refusal_retrying` of `Overloaded` with `HELD_RETRY_SECONDS` in the lake's
//! shipping code, and every call of `write_ahead::unaccounted`, which sends
//! it. A refusal of that shape that is not row 24's is listed below with why.
//!
//! Read from the lake's own sources: shipping code alone (a file named
//! `tests.rs` or `*_tests.rs` and anything under a `tests/` directory are
//! left out).

use std::path::{Path, PathBuf};

/// The marker S4 reads, spelled in two parts so this file holds none.
const MARKER: &str = concat!("INTERIM", "(v32)");

/// The sites sending `OVERLOADED` with `HELD_RETRY_SECONDS` that are not row
/// 24's, as (file under `crates/lake/src`, the function holding it, why).
const NOT_ROW_24: &[(&str, &str, &str)] = &[
    (
        "store.rs",
        "on_the_bus",
        "a write held by a move's switch past the hold (section 6.8), and a refusal for load, not a hand-off",
    ),
    (
        "write_ahead.rs",
        "held_refusals",
        "a write held by a move's switch past the hold or its caller's wait (section 6.8), not a hand-off",
    ),
];

fn sources(dir: &Path, found: &mut Vec<PathBuf>) {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap_or_else(|failed| panic!("{} cannot be read: {failed}", dir.display()))
        .map(|entry| entry.expect("a directory entry").path())
        .collect();
    entries.sort();
    for path in entries {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if path.is_dir() {
            if name != "tests" {
                sources(&path, found);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
            found.push(path);
        }
    }
}

/// `text` with its comments and the insides of its string and brace
/// character literals blanked, newlines kept: the same length, so a byte
/// offset in one is the same place in the other, and a brace counted is
/// code's.
fn code_of(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut code = bytes.to_vec();
    let mut i = 0;
    let blank = |code: &mut Vec<u8>, from: usize, to: usize| {
        for byte in &mut code[from..to] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
    };
    while i < bytes.len() {
        if bytes[i..].starts_with(b"//") {
            let end = bytes[i..]
                .iter()
                .position(|b| *b == b'\n')
                .map_or(bytes.len(), |at| i + at);
            blank(&mut code, i, end);
            i = end;
        } else if bytes[i..].starts_with(b"/*") {
            let end = text[i + 2..]
                .find("*/")
                .map_or(bytes.len(), |at| i + 2 + at + 2);
            blank(&mut code, i, end);
            i = end;
        } else if bytes[i..].starts_with(b"'{'") || bytes[i..].starts_with(b"'}'") {
            blank(&mut code, i, i + 3);
            i += 3;
        } else if bytes[i] == b'"' {
            let mut end = i + 1;
            while end < bytes.len() && bytes[end] != b'"' {
                end += if bytes[end] == b'\\' { 2 } else { 1 };
            }
            blank(&mut code, i + 1, end.min(bytes.len()));
            i = end + 1;
        } else {
            i += 1;
        }
    }
    code
}

fn line_of(text: &str, at: usize) -> usize {
    text[..at].matches('\n').count()
}

/// The text a site's marker may be in: the comment lines directly above the
/// innermost block holding `at`, and that block's lines down to `at`'s.
fn block_words(text: &str, code: &[u8], at: usize) -> String {
    let mut depth = 0i32;
    let mut open = 0;
    for i in (0..at).rev() {
        match code[i] {
            b'}' => depth += 1,
            b'{' if depth == 0 => {
                open = i;
                break;
            }
            b'{' => depth -= 1,
            _ => {}
        }
    }
    let lines: Vec<&str> = text.lines().collect();
    let (first, last) = (line_of(text, open), line_of(text, at));
    let mut above = first;
    while above > 0 && lines[above - 1].trim_start().starts_with("//") {
        above -= 1;
    }
    lines[above..=last].join("\n")
}

/// The function holding `at`: the last `fn <name>` before it.
fn function_of(code: &[u8], at: usize) -> String {
    let before = String::from_utf8_lossy(&code[..at]);
    before
        .rmatch_indices("fn ")
        .find_map(|(i, _)| {
            let name: String = before[i + 3..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            (!name.is_empty()
                && (i == 0 || !before[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_')))
            .then_some(name)
        })
        .unwrap_or_default()
}

/// The text of the call opening at `open` (its `(`), to its closing `)`.
fn arguments(code: &[u8], open: usize) -> String {
    let mut depth = 0i32;
    for (i, byte) in code.iter().enumerate().skip(open) {
        match byte {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return String::from_utf8_lossy(&code[open..=i]).into_owned();
                }
            }
            _ => {}
        }
    }
    String::from_utf8_lossy(&code[open..]).into_owned()
}

#[test]
fn each_site_sending_row_24s_overloaded_for_a_hand_off_taken_short_carries_its_interim_v32_marker()
{
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    sources(&root, &mut files);
    let mut sites = 0;
    let mut unmarked = Vec::new();
    let mut listed_seen = Vec::new();
    for path in files {
        let text = std::fs::read_to_string(&path).expect("a lake source");
        let file = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .into_owned();
        let code = code_of(&text);
        let words = String::from_utf8_lossy(&code).into_owned();
        let mut calls: Vec<(usize, bool)> = Vec::new();
        for (at, _) in words.match_indices("refusal_retrying(") {
            let args = arguments(&code, at + "refusal_retrying".len());
            if args.contains("Overloaded") && args.contains("HELD_RETRY_SECONDS") {
                calls.push((at, true));
            }
        }
        for (at, _) in words.match_indices("unaccounted(") {
            let named = !words[..at].ends_with(|c: char| c.is_alphanumeric() || c == '_');
            let defined = words[..at].trim_end().ends_with("fn");
            if named && !defined {
                calls.push((at, false));
            }
        }
        for (at, sends) in calls {
            sites += 1;
            let function = function_of(&code, at);
            if sends {
                if let Some(listed) = NOT_ROW_24
                    .iter()
                    .find(|(f, name, _)| *f == file && *name == function)
                {
                    listed_seen.push(*listed);
                    continue;
                }
            }
            let block = block_words(&text, &code, at);
            if !(block.contains(MARKER) && block.contains("row 24")) {
                unmarked.push(format!("{file}:{} (in {function})", line_of(&text, at) + 1));
            }
        }
    }
    assert!(
        sites > 0,
        "no site sending OVERLOADED with HELD_RETRY_SECONDS was found"
    );
    for listed in NOT_ROW_24 {
        assert!(
            listed_seen.contains(listed),
            "{}'s {} is listed as not row 24's but sends no such refusal now: take it off the list",
            listed.0,
            listed.1
        );
    }
    assert!(
        unmarked.is_empty(),
        "sending row 24's OVERLOADED for a hand-off taken short with no {MARKER} marker naming row 24 in its block: {unmarked:?}"
    );
}
