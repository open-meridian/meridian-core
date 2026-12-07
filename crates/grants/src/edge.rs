//! The kinds of raw record a version's declaration names (contract v16,
//! W4.1), checked by the sidecar at registration and by the configuration
//! store at an upload, and the refusal's words.

// The sidecar's tonic surface returns `Result<_, Status>` everywhere; boxing
// the error here alone would buy nothing.
#![allow(clippy::result_large_err)]

use meridian_pb::bounds::{
    Length, RAW_RECORD_KIND_LABEL_LENGTH, RAW_RECORD_KIND_NAME_LENGTH,
    RAW_RECORD_KIND_WINDOW_DAYS_RANGE, STORAGE_DECLARATION_RECORD_KINDS_COUNT,
};
use meridian_pb::v1::{RawRecordKind, SettingDeclaration, SettingType};
use tonic::Status;

pub fn refuse(words: String) -> Status {
    Status::invalid_argument(words)
}

pub fn length(field: &str, text: &str, bound: Length) -> Result<(), Status> {
    let characters = text.chars().count();
    if bound.admits(characters) {
        return Ok(());
    }
    Err(refuse(if characters == 0 {
        format!(
            "{field} is empty; it is {} to {} characters",
            bound.least, bound.most
        )
    } else {
        format!("{field} is {characters} characters; at most {}", bound.most)
    }))
}
/// What may be done with a kind's records past its window (W6.11, contract
/// v16): the choices of `<kind>_past_window`, the SDK's for every edge plugin.
pub const PAST_WINDOW: [&str; 3] = ["archived", "kept", "deleted"];

/// The name of a kind's window setting, `<kind>_window_days` (W6.11).
pub fn window_setting(kind: &str) -> String {
    format!("{kind}_window_days")
}

/// The name of a kind's past-the-window setting, `<kind>_past_window`.
pub fn past_window_setting(kind: &str) -> String {
    format!("{kind}_past_window")
}

/// A kind's name: lowercase letters, digits and underscores, beginning with
/// a letter, within the dictionary's length.
fn kind_name_reads(name: &str) -> bool {
    RAW_RECORD_KIND_NAME_LENGTH.admits(name.chars().count())
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Why the kinds of raw record a version declares cannot stand, or nothing
/// (W4.1, contract v16): their count, each name once and of its form, each
/// label and window within the dictionary's bounds; and each kind's two
/// window settings, where declared, the SDK's.
pub fn kinds_refused(kinds: &[RawRecordKind], settings: &[SettingDeclaration]) -> Option<String> {
    if !STORAGE_DECLARATION_RECORD_KINDS_COUNT.admits(kinds.len()) {
        return Some(format!(
            "declaration.storage.record_kinds names {}; at most {}",
            kinds.len(),
            STORAGE_DECLARATION_RECORD_KINDS_COUNT.most
        ));
    }
    for (i, kind) in kinds.iter().enumerate() {
        let at = format!("declaration.storage.record_kinds[{i}]");
        if !kind_name_reads(&kind.name) {
            return Some(format!(
                "{at}.name is {:?}; a kind's name is 1 to {} lowercase letters, digits and \
                 underscores, beginning with a letter",
                kind.name, RAW_RECORD_KIND_NAME_LENGTH.most
            ));
        }
        if kinds[..i].iter().any(|earlier| earlier.name == kind.name) {
            return Some(format!(
                "{at}.name is {:?}, which an earlier kind names; each kind is named once",
                kind.name
            ));
        }
        if let Err(refused) = length(
            &format!("{at}.label"),
            &kind.label,
            RAW_RECORD_KIND_LABEL_LENGTH,
        ) {
            return Some(refused.message().to_string());
        }
        if !RAW_RECORD_KIND_WINDOW_DAYS_RANGE.admits(i64::from(kind.window_days)) {
            return Some(format!(
                "{at}.window_days is {}; {} to {}",
                kind.window_days,
                RAW_RECORD_KIND_WINDOW_DAYS_RANGE.least,
                RAW_RECORD_KIND_WINDOW_DAYS_RANGE.most
            ));
        }
        for setting in settings {
            if setting.name == window_setting(&kind.name) && !is_window_setting(setting) {
                return Some(format!(
                    "the setting {} takes the name of {}'s window, which is the SDK's: a whole \
                     number of days, not secret (W6.11)",
                    setting.name, kind.name
                ));
            }
            if setting.name == past_window_setting(&kind.name) && !is_past_window_setting(setting) {
                return Some(format!(
                    "the setting {} takes the name of what is done with {}'s records past \
                     their window, which is the SDK's: a choice of {}, not secret (W6.11)",
                    setting.name,
                    kind.name,
                    PAST_WINDOW.join(", ")
                ));
            }
        }
    }
    None
}

/// The SDK's window setting: a whole number of days, not secret.
fn is_window_setting(setting: &SettingDeclaration) -> bool {
    setting.r#type == SettingType::Integer as i32 && !setting.secret
}

/// The SDK's past-the-window setting: a choice of archived, kept or deleted,
/// each once, not secret.
fn is_past_window_setting(setting: &SettingDeclaration) -> bool {
    let mut offered: Vec<&str> = setting.choices.iter().map(|c| c.value.as_str()).collect();
    offered.sort_unstable();
    let mut expected = PAST_WINDOW;
    expected.sort_unstable();
    setting.r#type == SettingType::Choice as i32 && !setting.secret && offered == expected
}
