//! A partition's ID as a range of a dataset's slots: `<dataset>/<lo>-<hi>`,
//! four hexadecimal digits each (M5 4.4).

use crate::constants::TOP;

/// A partition ID read: its dataset and its range. An ID that does not end
/// in a range is a dataset's full range.
pub fn parse(partition: &str) -> (&str, u16, u16) {
    if let Some((dataset, range)) = partition.rsplit_once('/') {
        if let Some((lo, hi)) = range.split_once('-') {
            let hex = |said: &str| {
                (said.len() == 4
                    && said
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
                .then(|| u16::from_str_radix(said, 16).ok())
                .flatten()
            };
            if let (Some(lo), Some(hi)) = (hex(lo), hex(hi)) {
                if lo <= hi && !dataset.is_empty() {
                    return (dataset, lo, hi);
                }
            }
        }
    }
    (partition, 0, TOP)
}

/// The dataset a partition is a range of.
pub fn dataset_of(partition: &str) -> &str {
    parse(partition).0
}

/// Whether partition `outer`'s range strictly contains `inner`'s: the same
/// dataset, every slot of it, and more.
pub(super) fn strictly_contains(outer: &str, inner: &str) -> bool {
    let (held, held_lo, held_hi) = parse(outer);
    let (dataset, lo, hi) = parse(inner);
    held == dataset && held_lo <= lo && hi <= held_hi && (held_lo, held_hi) != (lo, hi)
}
