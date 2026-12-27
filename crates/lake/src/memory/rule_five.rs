//! What a batch may restate of the keys held.

use super::*;

/// The-lake rule 5 (step 3d; ruled 2026-11-12): a row key fixes its valid
/// time and its first subject. A part restating a key held -- or one an
/// earlier part of the batch keeps -- under another valid time, or another
/// first subject that is another record's, not one replaced by or merged
/// into the same (`same_record`, which follows the alias), is refused
/// whole, naming the field. A key's every new version keeps it, a confirmation's too (a fact
/// a later filing repeats or restates carries its own published time in
/// its source times, under the key's first valid time). `None` for a part
/// that keeps the rule; a refused part's keys are not held for the parts
/// after it.
pub(crate) fn rule_five(
    parts: &[Vec<Observation>],
    mut latest: impl FnMut(&Observation) -> Option<Observation>,
    mut same_record: impl FnMut(&str, &str) -> bool,
) -> Vec<Option<StoreError>> {
    // Each key's last row in the parts before, and in this part so far: by
    // reference, one look a row (step 3d).
    let mut kept: std::collections::HashMap<(i16, &str), &Observation> =
        std::collections::HashMap::new();
    parts
        .iter()
        .map(|rows| {
            let mut mine: std::collections::HashMap<(i16, &str), &Observation> =
                std::collections::HashMap::new();
            for row in rows {
                let key = (row.data_type().code(), row.meta().row_key.as_str());
                let fetched;
                let held = match mine.get(&key).or_else(|| kept.get(&key)) {
                    Some(held) => Some(*held),
                    None => {
                        fetched = latest(row);
                        fetched.as_ref()
                    }
                };
                if let Some(held) = held {
                    let (was, is) = (held.meta().valid_from_ns, row.meta().valid_from_ns);
                    if was != is {
                        return Some(StoreError::KeyFixed {
                            data_type: row.data_type(),
                            row_key: key.1.to_string(),
                            field: crate::store::VALID_TIME_FIELD,
                            words: format!(
                                "row key {:?} was recorded valid from {was} and is restated valid from {is}: a row key fixes its valid time; cancel the old key and record a new one",
                                row.meta().row_key
                            ),
                        });
                    }
                    let (was, is) = (held.subject(), row.subject());
                    if was != is && !same_record(was, is) {
                        return Some(StoreError::KeyFixed {
                            data_type: row.data_type(),
                            row_key: key.1.to_string(),
                            field: crate::store::FIRST_SUBJECT_FIELD,
                            words: format!(
                                "row key {:?} was recorded about {was} and is restated about {is}: a row key fixes its first subject; cancel the old key and record a new one",
                                row.meta().row_key
                            ),
                        });
                    }
                }
                mine.insert(key, row);
            }
            kept.extend(mine);
            None
        })
        .collect()
}
