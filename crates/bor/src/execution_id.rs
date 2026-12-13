//! The one derivation of a venue execution ID, for a fill whose venue states
//! none (contract 31; the book's posting rules, section 9 item 3), and the
//! fact's key (`fill:`, the finality level's number, `:`, the ID). A pure
//! function: contract 31 sends no refusal of it, and the derivation is the
//! SDK's to make; core's is the second implementation its golden vectors
//! are checked against.
//!
//! `d1:` followed by the lowercase hexadecimal SHA-256 of P, P being seven
//! fields in order, each its length in bytes (a 4-byte big-endian unsigned
//! integer) followed by its UTF-8 bytes: the label `meridian/execution-id/1`;
//! the venue's order ID exactly as stated; `sequence` or `index`; the
//! sequence as stated, or the fill index counted from 1, in base 10; the
//! trade time in nanoseconds since the epoch, base 10, `0` where the venue
//! states none; the fill's price and its own quantity, each a canonical
//! decimal. Never a cumulative quantity.

/// The label hashed first, naming this derivation's form.
pub const LABEL: &str = "meridian/execution-id/1";

/// The prefix of a derived ID: `d1` names this derivation.
pub const PREFIX: &str = "d1:";

/// Where the fill stands among the order's fills, as the venue gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place<'a> {
    /// The venue's own trade sequence or trade number for the fill, exactly
    /// as stated; never empty.
    Sequence(&'a str),
    /// The fill's place among the order's fills in the venue's own order,
    /// counted from 1; never 0.
    Index(u64),
}

/// A fill as the venue states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fill<'a> {
    /// The venue's order ID exactly as stated: never trimmed, case-changed
    /// or normalised; never empty.
    pub order_id: &'a str,
    pub place: Place<'a>,
    /// The trade time the venue states, in nanoseconds since
    /// 1970-01-01T00:00:00Z; 0 where it states none, never a local clock's.
    pub trade_time_ns: u64,
    /// The fill's price and its own quantity, as the venue's text.
    pub price: &'a str,
    pub quantity: &'a str,
}

/// Why no ID is derived: the field that cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotDerived {
    /// The venue's order ID is empty.
    OrderId,
    /// The price is not a decimal.
    Price,
    /// The quantity is not a decimal.
    Quantity,
    /// The fill's place is not stated: an empty sequence, or a fill index
    /// of 0 (fills are counted from 1).
    Place,
}

/// The venue execution ID derived for `fill`.
pub fn derived(fill: &Fill<'_>) -> Result<String, NotDerived> {
    if fill.order_id.is_empty() {
        return Err(NotDerived::OrderId);
    }
    let price = canonical_decimal(fill.price).ok_or(NotDerived::Price)?;
    let quantity = canonical_decimal(fill.quantity).ok_or(NotDerived::Quantity)?;
    let (kind, place) = match fill.place {
        Place::Sequence("") | Place::Index(0) => return Err(NotDerived::Place),
        Place::Sequence(sequence) => ("sequence", sequence.to_string()),
        Place::Index(index) => ("index", index.to_string()),
    };
    let time = fill.trade_time_ns.to_string();
    let mut p = Vec::new();
    for field in [
        LABEL,
        fill.order_id,
        kind,
        place.as_str(),
        time.as_str(),
        price.as_str(),
        quantity.as_str(),
    ] {
        let length = u32::try_from(field.len()).expect("a field under 2^32 bytes");
        p.extend_from_slice(&length.to_be_bytes());
        p.extend_from_slice(field.as_bytes());
    }
    let digest = meridian_changes::integrity::digest(&p);
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!("{PREFIX}{hex}"))
}

/// The fact's key (M3 row 48; M8 §9 items 3 and 6, DL 2026-12-05, G7d(2)
/// part A item 11): `fill:`, the fact's finality level as its
/// `FinalityLevel` number in base 10 (`0` where none is stated), `:`, then
/// the venue execution ID, stated or derived. The level goes before the ID,
/// which is arbitrary text, so a finality move gets a key of its own. A
/// composition, not a second derivation.
pub fn fact_key(finality_level: i32, venue_execution_id: &str) -> String {
    format!("fill:{finality_level}:{venue_execution_id}")
}

/// The most an exponent in a venue's decimal text may move its point: past
/// it the text is not read, rather than written out at any length.
const MOST_EXPONENT: i64 = 1_000;

/// A decimal read from the venue's text exactly, never through a binary
/// float, written canonically: `-` only below zero; the integer digits with
/// no leading zero (`0` if none); then, only if the fraction is not zero,
/// `.` and its digits with no trailing zero. No exponent, `+` or separator;
/// zero is `0`. The text read is an optional sign, digits with at most one
/// point, and an optional exponent (`e` or `E`, an optional sign, digits).
/// None where the text is not such a decimal.
pub fn canonical_decimal(text: &str) -> Option<String> {
    let (negative, rest) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (mantissa, exponent) = match rest.find(['e', 'E']) {
        Some(at) => {
            let said = &rest[at + 1..];
            let digits = said.strip_prefix(['+', '-']).unwrap_or(said);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let exponent: i64 = said.parse().ok()?;
            if exponent.abs() > MOST_EXPONENT {
                return None;
            }
            (&rest[..at], exponent)
        }
        None => (rest, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (whole.is_empty() && fraction.is_empty())
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    // Every digit, and where the point falls among them once the exponent
    // has moved it.
    let digits: Vec<u8> = whole.bytes().chain(fraction.bytes()).collect();
    let point = i64::try_from(whole.len()).ok()? + exponent;
    let digit_at = |i: i64| -> u8 {
        usize::try_from(i)
            .ok()
            .and_then(|i| digits.get(i).copied())
            .unwrap_or(b'0')
    };
    let last = i64::try_from(digits.len()).ok()?.max(point);
    let integer: String = (0..point.max(0))
        .map(|i| char::from(digit_at(i)))
        .collect::<String>()
        .trim_start_matches('0')
        .to_string();
    let fraction: String = (point..last)
        .map(|i| char::from(digit_at(i)))
        .collect::<String>()
        .trim_end_matches('0')
        .to_string();
    let integer = if integer.is_empty() {
        "0".to_string()
    } else {
        integer
    };
    let zero = integer == "0" && fraction.is_empty();
    let mut written = String::new();
    if negative && !zero {
        written.push('-');
    }
    written.push_str(&integer);
    if !fraction.is_empty() {
        written.push('.');
        written.push_str(&fraction);
    }
    Some(written)
}

/// The forms a fact's key took before the cut-over, under which the book
/// also finds a new-form key's act for one release (M8 24.1 item 3; v32.10
/// condition 2; N+1 drops them): `fill:<ID>` for `fill:<level>:<ID>`, and
/// for a bust's `fill:<level>:<fill>:busted` also `bust:<fill>`. None
/// unless the key's ID is the fact's own venue execution ID; none at a
/// level other than the unstated or final one (0, 4), the one level
/// pre-cut-over senders reported each fill at (31.0's known gap), so a
/// later move -- to failed, say -- is never an old form's act; and none for
/// an ID that itself begins `<digits>:`, whose `fill:<ID>` reads as a
/// new-form key.
// INTERIM(v33): the old key forms of a fact key are matched for one release, expand-phase code N+1 drops (M8 24.1 item 3)
pub fn old_forms(key: &str, venue_execution_id: &str) -> Vec<String> {
    let Some((level, id)) = key
        .strip_prefix("fill:")
        .and_then(|rest| rest.split_once(':'))
    else {
        return Vec::new();
    };
    if !matches!(level, "0" | "4")
        || id.is_empty()
        || id != venue_execution_id
        || reads_as_level(id)
    {
        return Vec::new();
    }
    let mut forms = vec![format!("fill:{id}")];
    if let Some(fill) = id.strip_suffix(":busted").filter(|fill| !fill.is_empty()) {
        forms.push(format!("bust:{fill}"));
    }
    forms
}

/// Whether a fact kept under an old form was kept at the level of the new
/// form it is found for (review F9): the unstated or final one, the only
/// level [`old_forms`] gives old forms for. Its request is read as a
/// reported execution; at any other level -- a fill kept matched, say -- it
/// is not the new form's act, which is decided: a finality move of it.
pub fn held_at_old_forms_level(request: &[u8]) -> bool {
    use prost::Message;
    meridian_domain::v1::ReportExecutionRequest::decode(request)
        .is_ok_and(|held| matches!(held.finality.map_or(0, |finality| finality.level), 0 | 4))
}

/// Whether an ID begins as a new-form key's level does: digits, then `:`.
fn reads_as_level(id: &str) -> bool {
    id.split_once(':')
        .is_some_and(|(head, _)| !head.is_empty() && head.bytes().all(|byte| byte.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill<'a>(
        order_id: &'a str,
        place: Place<'a>,
        trade_time_ns: u64,
        price: &'a str,
        quantity: &'a str,
    ) -> Fill<'a> {
        Fill {
            order_id,
            place,
            trade_time_ns,
            price,
            quantity,
        }
    }

    /// The spec's check values A and C (the book's posting rules, section 9
    /// item 3), byte for byte.
    #[test]
    fn the_derived_execution_id_equals_the_specs_check_values() {
        let a = fill(
            "O-1001",
            Place::Sequence("7"),
            1_764_662_400_123_000_000,
            "101.25",
            "300",
        );
        assert_eq!(
            derived(&a).unwrap(),
            "d1:8ee49334769b4545abed42f9a9f4347551d51f9f6fd84ed378c75210d961c4a3"
        );
        let c = fill(
            "注文-Ω-7",
            Place::Sequence("T42"),
            1_764_662_400_123_456_789,
            "-3.5",
            "1",
        );
        assert_eq!(
            derived(&c).unwrap(),
            "d1:8195e6958896b9f6b36f01a2330bc4d93602ff9cb776cc8ff181292bc7f26fd4"
        );
        assert_eq!(derived(&a).unwrap().len(), 67);
    }

    /// The CTO's further cases (reports/2026-11-30-cto-p31-plan, "Golden-
    /// vector inputs"): B, a fill index; D, no time stated; E, A's numbers
    /// before they are canonical; F, B's place named as a sequence.
    #[test]
    fn a_fill_index_no_time_and_unnormalised_numbers_derive_the_ctos_check_values() {
        let b = fill(
            "5f2a9c",
            Place::Index(2),
            1_764_662_400_000_000_000,
            "0.00012345",
            "1500.5",
        );
        assert_eq!(
            derived(&b).unwrap(),
            "d1:a237c97ccaf462a92c861dd1e3a2b0c128043e0989b191af0b1ddde2a7f6dd55"
        );
        let d = fill("O-1001", Place::Index(1), 0, "101.25", "300");
        assert_eq!(
            derived(&d).unwrap(),
            "d1:d90601d2ed5aa59a2a8671494bd12a8fdb73ee012d0a9af1d035f965d8b98bbd"
        );
        let e = fill(
            "O-1001",
            Place::Sequence("7"),
            1_764_662_400_123_000_000,
            "0101.2500",
            "3.00E+2",
        );
        assert_eq!(
            derived(&e).unwrap(),
            "d1:8ee49334769b4545abed42f9a9f4347551d51f9f6fd84ed378c75210d961c4a3"
        );
        let f = Fill {
            place: Place::Sequence("2"),
            ..b
        };
        assert_eq!(
            derived(&f).unwrap(),
            "d1:f5a385bd697b400eea83d9945d04418198a0516f1510361ac21a51a2c7624b82"
        );
    }

    #[test]
    fn an_empty_order_id_or_a_number_that_is_not_a_decimal_derives_nothing() {
        let a = fill("O-1001", Place::Sequence("7"), 0, "101.25", "300");
        assert_eq!(
            derived(&Fill { order_id: "", ..a }),
            Err(NotDerived::OrderId)
        );
        assert_eq!(
            derived(&Fill {
                price: "1,000",
                ..a
            }),
            Err(NotDerived::Price)
        );
        assert_eq!(
            derived(&Fill {
                quantity: "NaN",
                ..a
            }),
            Err(NotDerived::Quantity)
        );
    }

    /// DL 2026-12-05, "G7e(3)'s names, the suite case, and the decimals",
    /// item 5: an empty sequence derives nothing; and G7d(2) part A item 10
    /// (F3): nor does a fill index of 0, fills being counted from 1.
    #[test]
    fn an_empty_sequence_or_a_fill_index_of_0_derives_nothing() {
        let a = fill("O-1001", Place::Sequence("7"), 0, "101.25", "300");
        assert!(derived(&a).is_ok());
        for place in [Place::Sequence(""), Place::Index(0)] {
            assert_eq!(
                derived(&Fill { place, ..a }),
                Err(NotDerived::Place),
                "{place:?}"
            );
        }
        assert!(derived(&Fill {
            place: Place::Index(1),
            ..a
        })
        .is_ok());
    }

    #[test]
    fn a_canonical_decimal_has_no_leading_or_trailing_zero_exponent_or_plus() {
        for (text, written) in [
            ("0", "0"),
            ("-0.0", "0"),
            ("+7", "7"),
            ("007.50", "7.5"),
            (".5", "0.5"),
            ("5.", "5"),
            ("-3.5", "-3.5"),
            ("1.5e3", "1500"),
            ("1500E-3", "1.5"),
            ("12e-5", "0.00012"),
            ("0.00012345", "0.00012345"),
        ] {
            assert_eq!(canonical_decimal(text).as_deref(), Some(written), "{text}");
        }
        for text in [
            "", "-", ".", "1e", "1e+", "1.2.3", "1 000", "0x10", "1e1001",
        ] {
            assert_eq!(canonical_decimal(text), None, "{text}");
        }
    }

    /// A family of the bundle's golden vectors, as core vendors them
    /// (deploy/contract/vectors/, the schema pin's): its cases.
    fn vendored(json: &str) -> Vec<serde_json::Value> {
        let family: serde_json::Value = serde_json::from_str(json).unwrap();
        family["cases"].as_array().unwrap().clone()
    }

    /// Every case of the bundle's `execution-id` vectors (M3 §12.2 row 42;
    /// M8 §9 item 3), under its input keys; `expected: null` derives
    /// nothing. A sequence the venue states as a number with no text form
    /// is written in base 10, as the case says.
    #[test]
    fn every_vendored_execution_id_vector_derives_as_the_bundle_says() {
        let mut wrong = Vec::new();
        let cases = vendored(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/contract/vectors/execution-id.json"
        )));
        for case in &cases {
            let input = &case["input"];
            let text = |key: &str| input[key].as_str().unwrap().to_string();
            let sequence = match &input["sequence"] {
                serde_json::Value::String(text) => Some(text.clone()),
                serde_json::Value::Number(number) => Some(number.to_string()),
                _ => None,
            };
            let place = match (&sequence, input["index"].as_u64()) {
                (Some(sequence), None) => Place::Sequence(sequence),
                (None, Some(index)) => Place::Index(index),
                _ => panic!("{}: a sequence or an index", case["name"]),
            };
            let (order_id, price, quantity) =
                (text("venue_order_id"), text("price"), text("quantity"));
            let fill = Fill {
                order_id: &order_id,
                place,
                trade_time_ns: text("trade_time_ns").parse().unwrap(),
                price: &price,
                quantity: &quantity,
            };
            let got = derived(&fill).ok();
            let expected = case["expected"].as_str().map(str::to_string);
            if got != expected {
                wrong.push(format!(
                    "{}: expected {expected:?}, derived {got:?}",
                    case["name"]
                ));
            }
        }
        assert!(cases.len() >= 33, "{} cases", cases.len());
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Every case of the bundle's `fill-key` vectors (M8 §9 items 3 and 6).
    #[test]
    fn every_vendored_fill_key_vector_is_the_key_the_bundle_says() {
        let mut wrong = Vec::new();
        let cases = vendored(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/contract/vectors/fill-key.json"
        )));
        for case in &cases {
            let input = &case["input"];
            let id = input["venue_execution_id"].as_str().unwrap();
            // No level stated is 0.
            let level = input["finality_level"].as_i64().unwrap_or(0);
            let got = fact_key(i32::try_from(level).unwrap(), id);
            let expected = case["expected"].as_str().unwrap();
            if got != expected {
                wrong.push(format!(
                    "{}: expected {expected:?}, keyed {got:?}",
                    case["name"]
                ));
            }
        }
        assert!(cases.len() >= 6, "{} cases", cases.len());
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn the_facts_key_is_fill_the_finality_level_then_the_execution_id() {
        use meridian_domain::v1::FinalityLevel;
        let id = "d1:8ee49334769b4545abed42f9a9f4347551d51f9f6fd84ed378c75210d961c4a3";
        assert_eq!(
            fact_key(FinalityLevel::Final as i32, id),
            format!("fill:4:{id}")
        );
        // A finality move gets its own key; no level stated is 0.
        assert_ne!(
            fact_key(FinalityLevel::Matched as i32, id),
            fact_key(FinalityLevel::Final as i32, id)
        );
        assert_eq!(
            fact_key(FinalityLevel::Unspecified as i32, id),
            format!("fill:0:{id}")
        );
    }
}
