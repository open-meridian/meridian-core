//! The lake's hash ranges (step 3d; spec/a-deployment-scales-out-and-fails-
//! over-by-configuration section 6.1): a lake partition is a range of one
//! dataset's 16-bit hash space.
//!
//! - **The space** is the first two bytes of SHA-256 over a row's first
//!   subject's UTF-8 bytes: a constant of the product, never a chart value.
//! - **A full range** keeps its dataset's ID as its partition ID, so every
//!   partition before 3d keeps its name.
//! - **A split range** is named `<dataset>/<lo>-<hi>`, lowercase hex, `hi`
//!   inclusive (`…/0000-7fff`).
//! - **A row key's range** is the one its first version was written to: its
//!   anchor, the hash of that version's first subject, is kept with every
//!   version, so a key restated under the record that replaced its subject
//!   (followed by alias, ruled 2026-11-12) stays where it began.

/// The hash space's highest value: `0000` to `ffff`.
pub use meridian_bus::constants::TOP;
pub use meridian_changes::groups::{dataset_of, parse};

/// A row's place in the hash space: the first two bytes of SHA-256 over its
/// first subject.
pub fn hash(subject: &str) -> u16 {
    let digest = meridian_changes::integrity::digest(subject.as_bytes());
    u16::from_be_bytes([digest[0], digest[1]])
}

/// A partition's ID: its dataset's for the full range, else
/// `<dataset>/<lo>-<hi>`.
pub fn id(dataset: &str, lo: u16, hi: u16) -> String {
    if lo == 0 && hi == TOP {
        dataset.to_string()
    } else {
        format!("{dataset}/{lo:04x}-{hi:04x}")
    }
}

/// Whether `partition` is one of `dataset`'s ranges, the full one among them.
pub fn is_of(partition: &str, dataset: &str) -> bool {
    dataset_of(partition) == dataset
}

/// Whether `partition` is one of `datasets`, or a range of one.
pub fn is_of_any(partition: &str, datasets: &[String]) -> bool {
    datasets.iter().any(|dataset| is_of(partition, dataset))
}

/// The datasets `partitions` are of, each once.
pub fn datasets_of<'a>(partitions: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let of = partitions.into_iter().map(|each| dataset_of(each));
    let once: std::collections::BTreeSet<&str> = of.collect();
    once.into_iter().map(str::to_string).collect()
}

/// A range's two halves at its midpoint, the lower first; none for a range
/// of one hash value, which cannot halve.
pub fn halves(lo: u16, hi: u16) -> Option<((u16, u16), (u16, u16))> {
    if lo >= hi {
        return None;
    }
    let mid = lo + (hi - lo) / 2;
    Some(((lo, mid), (mid + 1, hi)))
}

/// `partition` and every range it can have been split from, nearest first,
/// the dataset's full range last: a split halves a range, so its lineage
/// is the halvings that lead to it.
pub fn lineage(partition: &str) -> Vec<String> {
    let (dataset, lo, hi) = parse(partition);
    let mut lineage = vec![partition.to_string()];
    let mut within = (0, TOP);
    while within != (lo, hi) {
        lineage.insert(1, id(dataset, within.0, within.1));
        let Some((low, high)) = halves(within.0, within.1) else {
            break;
        };
        if hi <= low.1 {
            within = low;
        } else if lo >= high.0 {
            within = high;
        } else {
            break;
        }
    }
    lineage
}

/// A row key's 32-bit hash (FNV-1a), stable across releases: what a page
/// holding a row by its place tells it from another range's row at the same
/// sequence by.
pub fn key_hash(row_key: &str) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in row_key.bytes() {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// One open range of a dataset, as its writer places rows in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Open {
    pub partition: String,
    pub lo: u16,
    pub hi: u16,
}

impl Open {
    pub fn holds(&self, anchor: u16) -> bool {
        self.lo <= anchor && anchor <= self.hi
    }
}

/// The open range of `ranges` holding `anchor`; the dataset's full range
/// where it has none open yet (a dataset not yet written).
pub fn placed<'a>(dataset: &'a str, ranges: &'a [Open], anchor: u16) -> std::borrow::Cow<'a, str> {
    match ranges.iter().find(|range| range.holds(anchor)) {
        Some(range) => std::borrow::Cow::Borrowed(range.partition.as_str()),
        None => std::borrow::Cow::Borrowed(dataset),
    }
}

/// The open ranges among a dataset's ranges `named` (`<dataset>/<lo>-<hi>`,
/// open and closed, each with its group): those no other of them lies
/// within, as a split's children lie within their parent. In hash order.
pub fn leaves(named: &[(String, u32)]) -> Vec<(Open, u32)> {
    let parsed: Vec<(Open, u32)> = named
        .iter()
        .map(|(partition, group)| {
            let (_, lo, hi) = parse(partition);
            (
                Open {
                    partition: partition.clone(),
                    lo,
                    hi,
                },
                *group,
            )
        })
        .collect();
    let mut open: Vec<(Open, u32)> = parsed
        .iter()
        .filter(|(range, _)| {
            !parsed.iter().any(|(other, _)| {
                other.partition != range.partition && range.lo <= other.lo && other.hi <= range.hi
            })
        })
        .cloned()
        .collect();
    open.sort_by_key(|(range, _)| range.lo);
    open
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ranges_lineage_is_the_ranges_it_was_halved_from_nearest_first() {
        assert_eq!(lineage("d"), ["d"]);
        assert_eq!(lineage("d/8000-ffff"), ["d/8000-ffff", "d"]);
        assert_eq!(
            lineage("d/4000-5fff"),
            ["d/4000-5fff", "d/4000-7fff", "d/0000-7fff", "d"]
        );
        // No halving leads to it: the ranges it lies within.
        assert_eq!(lineage("d/7000-8fff"), ["d/7000-8fff", "d"]);
    }

    #[test]
    fn the_open_ranges_are_those_no_other_lies_within() {
        let named = vec![
            ("d/0000-7fff".to_string(), 0),
            ("d/0000-3fff".to_string(), 1),
            ("d/4000-7fff".to_string(), 0),
            ("d/8000-ffff".to_string(), 1),
        ];
        let open: Vec<(String, u32)> = leaves(&named)
            .into_iter()
            .map(|(range, group)| (range.partition, group))
            .collect();
        assert_eq!(
            open,
            vec![
                ("d/0000-3fff".to_string(), 1),
                ("d/4000-7fff".to_string(), 0),
                ("d/8000-ffff".to_string(), 1)
            ]
        );
    }

    #[test]
    fn a_full_range_keeps_its_datasets_id_and_a_split_one_is_named_by_its_hex_range() {
        assert_eq!(id("truefx:live", 0, TOP), "truefx:live");
        assert_eq!(id("truefx:live", 0, 0x7fff), "truefx:live/0000-7fff");
        assert_eq!(id("truefx:live", 0x8000, TOP), "truefx:live/8000-ffff");
        assert_eq!(parse("truefx:live"), ("truefx:live", 0, TOP));
        assert_eq!(parse("truefx:live/8000-ffff"), ("truefx:live", 0x8000, TOP));
        assert_eq!(parse("truefx:live/0000-3fff"), ("truefx:live", 0, 0x3fff));
        // Not a range: upper case, the wrong width, reversed, no dataset.
        assert_eq!(parse("a/0000-7FFF").0, "a/0000-7FFF");
        assert_eq!(parse("a/000-7fff").0, "a/000-7fff");
        assert_eq!(parse("a/8000-0000").0, "a/8000-0000");
        assert_eq!(parse("/0000-7fff").0, "/0000-7fff");
        assert_eq!(dataset_of("a:b/0000-7fff"), "a:b");
        assert!(is_of("a:b/0000-7fff", "a:b"));
        assert!(is_of("a:b", "a:b"));
        assert!(!is_of("a:bc", "a:b"));
    }

    #[test]
    fn a_range_halves_at_its_midpoint_and_one_value_cannot() {
        assert_eq!(halves(0, TOP), Some(((0, 0x7fff), (0x8000, TOP))));
        assert_eq!(halves(0x8000, TOP), Some(((0x8000, 0xbfff), (0xc000, TOP))));
        assert_eq!(halves(4, 5), Some(((4, 4), (5, 5))));
        assert_eq!(halves(7, 7), None);
    }

    #[test]
    fn the_hash_is_the_first_two_bytes_of_sha256_of_the_first_subject() {
        // SHA-256("abc") = ba7816bf...
        assert_eq!(hash("abc"), 0xba78);
        let ranges = vec![
            Open {
                partition: "d/0000-7fff".into(),
                lo: 0,
                hi: 0x7fff,
            },
            Open {
                partition: "d/8000-ffff".into(),
                lo: 0x8000,
                hi: TOP,
            },
        ];
        assert_eq!(placed("d", &ranges, 0xba78), "d/8000-ffff");
        assert_eq!(placed("d", &ranges, 0x0001), "d/0000-7fff");
        assert_eq!(placed("d", &[], 0x0001), "d");
    }

    /// The slot map's golden vectors (contract 31; M5 §13 item 3, the
    /// identity and routing spec's slot map): the first subject's UTF-8 as
    /// sent, non-ASCII included, with no normalisation, in a space of 65,536
    /// slots whose range bounds are inclusive lowercase hex.
    #[test]
    fn a_non_ascii_subjects_slot_is_sha256_of_its_utf8_as_sent_never_normalised() {
        assert_eq!(hash("注文-Ω-7"), 0x993e);
        assert_eq!(hash("Ünï-1"), 0x2f62);
        assert_eq!(hash("😀x"), 0x10f5);
        // U+00E9 and its decomposed form, e and U+0301: two subjects.
        assert_eq!(hash("INS-\u{e9}"), 0xc5be);
        assert_eq!(hash("INS-e\u{301}"), 0xe735);
        assert_eq!(u32::from(TOP) + 1, 65_536);
        let split = halves(0, TOP).unwrap();
        let ranges: Vec<Open> = [split.0, split.1]
            .into_iter()
            .map(|(lo, hi)| Open {
                partition: id("d", lo, hi),
                lo,
                hi,
            })
            .collect();
        assert_eq!(placed("d", &ranges, hash("注文-Ω-7")), "d/8000-ffff");
        assert_eq!(placed("d", &ranges, hash("😀x")), "d/0000-7fff");
        // Each bound is inside its range: 7fff is the first half's, 8000
        // the second's.
        assert_eq!(placed("d", &ranges, 0x7fff), "d/0000-7fff");
        assert_eq!(placed("d", &ranges, 0x8000), "d/8000-ffff");
    }

    /// Every case of the bundle's `slot` vectors (M3 §12.2 row 18), as core
    /// vendors them (deploy/contract/vectors/, the schema pin's): the slot
    /// in lowercase hex, four digits.
    #[test]
    fn every_vendored_slot_vector_is_the_slot_the_bundle_says() {
        let family: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/contract/vectors/slot.json"
        )))
        .unwrap();
        let cases = family["cases"].as_array().unwrap();
        let mut wrong = Vec::new();
        for case in cases {
            let got = format!("{:04x}", hash(case["input"]["subject"].as_str().unwrap()));
            let expected = case["expected"].as_str().unwrap();
            if got != expected {
                wrong.push(format!(
                    "{}: expected {expected}, placed {got}",
                    case["name"]
                ));
            }
        }
        assert!(cases.len() >= 8, "{} cases", cases.len());
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
