//! Which of core's components outside the book name a system account -- an
//! account ID beginning `~` (`store::CONTROL_ACCOUNT`, `store::NO_ACCOUNT`)
//! -- in what they send, read from core's own code. The book refusing such
//! an account from any sender but itself would turn each one listed here
//! away, so the list is known before that refusal is written.
//!
//! Shipping code alone: a file named `tests.rs` or `*_tests.rs`, anything
//! under a `tests/` directory, and the item after a `#[cfg(test)]` are left
//! out, as are the book's own sources.

use std::path::{Path, PathBuf};

/// Each sender found, as (file under `crates/`, the system account it
/// names, what it sends it on), in file order.
const SENDERS: &[(&str, &str, &str)] = &[(
    "sidecar/src/report.rs",
    "~unplaced",
    "platform.book.query.list-orders, a read: the facts a connectivity plugin sent that name no account",
)];

fn crates_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/bor sits in crates/")
        .to_path_buf()
}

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
            if name != "tests" && name != "target" {
                sources(&path, found);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
            found.push(path);
        }
    }
}

/// `text` with its comment lines, and every item after a `#[cfg(test)]`,
/// removed: a `mod name;` line, or a block up to its closing brace.
fn shipping(text: &str) -> String {
    let mut kept = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if line.trim_start().starts_with("//") {
            continue;
        }
        if line.trim() != "#[cfg(test)]" {
            kept.push_str(line);
            kept.push('\n');
            continue;
        }
        let mut depth = 0i32;
        let mut opened = false;
        for item in lines.by_ref() {
            depth += item.matches('{').count() as i32 - item.matches('}').count() as i32;
            opened |= item.contains('{');
            if (opened && depth <= 0) || (!opened && item.trim_end().ends_with(';')) {
                break;
            }
        }
    }
    kept
}

/// Each system account a string literal in `text` begins with.
fn named(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("\"~") {
        let tail = &rest[at + 1..];
        let end = tail
            .find(|c: char| !(c == '~' || c == '/' || c == '_' || c.is_ascii_alphanumeric()))
            .unwrap_or(tail.len());
        if end > 1 {
            found.push(tail[..end].to_string());
        }
        rest = &tail[end..];
    }
    found
}

#[test]
fn the_senders_outside_the_book_that_name_a_system_account_are_listed() {
    let crates = crates_dir();
    let mut files = Vec::new();
    sources(&crates, &mut files);
    assert!(
        files.len() > 100,
        "core's sources were not found under {}: {} files",
        crates.display(),
        files.len()
    );
    let book = crates.join("bor");
    let mut found = Vec::new();
    for file in files.iter().filter(|file| !file.starts_with(&book)) {
        let text = std::fs::read_to_string(file).expect("a source file");
        let at = file
            .strip_prefix(&crates)
            .expect("under crates/")
            .to_string_lossy()
            .into_owned();
        let shipped = shipping(&text);
        for account in named(&shipped) {
            found.push((at.clone(), account));
        }
        // The book's own names for them, taken from it.
        for constant in ["CONTROL_ACCOUNT", "NO_ACCOUNT"] {
            if shipped.contains(&format!("meridian_bor::store::{constant}")) {
                found.push((at.clone(), constant.to_string()));
            }
        }
    }
    let listed: Vec<(String, String)> = SENDERS
        .iter()
        .map(|(file, account, _)| (file.to_string(), account.to_string()))
        .collect();
    assert_eq!(
        found, listed,
        "a component outside the book names a system account: list it in SENDERS, \
         with what it sends it on"
    );
}

#[test]
fn a_test_item_is_left_out_and_a_literal_is_read_to_its_end() {
    let text = "// \"~income/x\"\nconst A: &str = \"~control\";\n#[cfg(test)]\nmod t {\n    const B: &str = \"~street/x\";\n}\n#[cfg(test)]\nmod u;\nconst C: &str = \"plain ~ text\";\n";
    assert_eq!(named(&shipping(text)), vec!["~control".to_string()]);
    assert_eq!(named("\"~clearing/p1\""), vec!["~clearing/p1".to_string()]);
}
