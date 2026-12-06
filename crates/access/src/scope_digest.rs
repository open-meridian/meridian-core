//! The scope digest (contract 31; the sidecar API groups spec, the scope
//! statement): a digest of a plugin instance's read set or write set of
//! accounts, which the conductor's scope statement carries and a store
//! compares with the scope a request carries. Only core computes one, so its
//! golden vectors live in the contract bundle and here.
//!
//! SHA-256 over the label `meridian/scope-digest/1`, the number of
//! identifiers, then each identifier. The label and each identifier are
//! written as a 4-byte big-endian length followed by their UTF-8 bytes; the
//! number as a 4-byte big-endian unsigned integer. Identifiers are
//! de-duplicated by byte equality and sorted by their UTF-8 bytes compared as
//! unsigned bytes, never by UTF-16 code unit or by locale, and never
//! normalised. The empty set has a digest. Carried as 32 raw bytes.

use sha2::{Digest, Sha256};

/// The label hashed first, naming this digest's form.
pub const LABEL: &str = "meridian/scope-digest/1";

/// The digest of one set of account identifiers: a read set or a write set,
/// each digested on its own.
pub fn scope_digest<'a>(account_ids: impl IntoIterator<Item = &'a str>) -> [u8; 32] {
    let mut ids: Vec<&[u8]> = account_ids.into_iter().map(str::as_bytes).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut hash = Sha256::new();
    written(&mut hash, LABEL.as_bytes());
    hash.update(length(ids.len()).to_be_bytes());
    for id in ids {
        written(&mut hash, id);
    }
    hash.finalize().into()
}

/// `bytes` as a 4-byte big-endian length followed by the bytes.
fn written(hash: &mut Sha256, bytes: &[u8]) {
    hash.update(length(bytes.len()).to_be_bytes());
    hash.update(bytes);
}

fn length(n: usize) -> u32 {
    u32::try_from(n).expect("an account identifier, and their number, under 2^32")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(digest: [u8; 32]) -> String {
        digest.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// The spec's check values (the sidecar API groups spec, the scope
    /// statement), byte for byte.
    #[test]
    fn the_scope_digest_equals_the_specs_check_values() {
        assert_eq!(
            hex(scope_digest([])),
            "b1de51a68cfa6edb253e141d6f896097c3aa2dc926edcbb4b62804504476c274"
        );
        assert_eq!(
            hex(scope_digest(["ACC-2", "ACC-1", "ACC-2"])),
            "b870af4c03fd97950fb797bd72a85f3ad7ad04000af3faf385128f365c8f4f61"
        );
    }

    /// The CTO's third case (reports/2026-11-30-cto-p31-plan), which tells
    /// UTF-8 byte order from UTF-16 code-unit order: U+FF21 sorts before
    /// U+1F600 by bytes and after it by code unit.
    #[test]
    fn non_ascii_identifiers_sort_by_their_utf8_bytes_not_by_utf16_code_unit() {
        assert_eq!(
            hex(scope_digest([
                "Ünï-1", "ACC-10", "ACC-9", "😀x", "\u{ff21}"
            ])),
            "bd552950d776b768181c12d26ce72d467365b48c605110b47e5cb831bc657ab6"
        );
        assert_eq!(
            scope_digest(["😀x", "\u{ff21}", "Ünï-1", "ACC-9", "ACC-10", "ACC-9"]),
            scope_digest(["Ünï-1", "ACC-10", "ACC-9", "😀x", "\u{ff21}"]),
            "the order given and repeats do not move it"
        );
    }

    /// Every case of the bundle's `scope-digest` vectors (M3 §12.2 row 31),
    /// as core vendors them (deploy/contract/vectors/, the schema pin's).
    #[test]
    fn every_vendored_scope_digest_vector_digests_as_the_bundle_says() {
        let family: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/contract/vectors/scope-digest.json"
        )))
        .unwrap();
        let cases = family["cases"].as_array().unwrap();
        let mut wrong = Vec::new();
        for case in cases {
            let identifiers: Vec<&str> = case["input"]["identifiers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|identifier| identifier.as_str().unwrap())
                .collect();
            let got = hex(scope_digest(identifiers));
            let expected = case["expected"].as_str().unwrap();
            if got != expected {
                wrong.push(format!(
                    "{}: expected {expected}, digested {got}",
                    case["name"]
                ));
            }
        }
        assert!(cases.len() >= 9, "{} cases", cases.len());
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
