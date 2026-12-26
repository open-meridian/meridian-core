//! The item a request names (M5 5.2), read from its bytes by its row's key:
//! what every asker's requests are routed by.

use meridian_domain::v1::Envelope;
use prost::Message;

use super::{row, Key};

/// Every request whose row's key is a field of its own names it first. The
/// registry gives the field's name and not its number, so a test holds each
/// row's to be the first.
#[derive(Clone, PartialEq, prost::Message)]
struct First {
    #[prost(string, tag = "1")]
    item: String,
}

/// The item `envelope`, a request on `topic`, names: its account, or the
/// partition its row's key says. None where its row names none, is the
/// control partition's, or names several, which are the asker's to split;
/// and none for a kept-state row, whose range no store serves yet.
pub fn items_of(topic: &str, envelope: &Envelope) -> Vec<String> {
    match row(topic).map(|row| row.key) {
        Some(Key::Account | Key::Field(_)) => First::decode(envelope.payload.as_slice())
            .map(|first| first.item)
            .ok()
            .filter(|item| !item.is_empty())
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use meridian_domain::v1::*;

    use super::super::{Form, REQUESTS};
    use super::*;

    /// A request naming `ITEM` in its row's field and saying nothing else.
    macro_rules! naming {
        ($name:expr; $($row:literal $request:ident.$field:ident),* $(,)?) => {
            match $name {
                $($row => Some((
                    stringify!($field),
                    $request { $field: ITEM.into(), ..Default::default() }.encode_to_vec(),
                )),)*
                _ => None,
            }
        };
    }

    const ITEM: &str = "ACC-1";

    fn asked(payload: Vec<u8>) -> Envelope {
        Envelope {
            payload,
            ..Default::default()
        }
    }

    /// Every one-item row, over a real request: a row added without one here,
    /// or whose field is not its request's first, is red and never quietly
    /// asked of `any`.
    #[test]
    fn every_one_item_rows_request_names_its_item_first() {
        let mut unread = Vec::new();
        for request in REQUESTS.iter() {
            let key = row(request.topic).unwrap().key;
            let named = naming!(request.name;
                "CloseBreaksAsCleared" CloseBreaksAsClearedRequest.account_id,
                "HandleBreak" HandleBreakRequest.account_id,
                "MoveAccount" MoveAccountRequest.account_id,
                "ProposeOrder" ProposeOrderRequest.account_id,
                "RaiseAlert" RaiseAlertRequest.account_id,
                "RecordAccountFigures" RecordAccountFiguresRequest.account_id,
                "RecordBreak" RecordBreakRequest.account_id,
                "RecordEncumbrances" RecordEncumbrancesRequest.account_id,
                "RecordLocate" RecordLocateRequest.account_id,
                "RecordOpeningBalance" RecordOpeningBalanceRequest.account_id,
                "RecordOrder" RecordOrderRequest.account_id,
                "ResolveBreak" ResolveBreakRequest.account_id,
                "SetAccountAttribute" SetAccountAttributeRequest.account_id,
                "SplitPartition" SplitPartitionRequest.partition,
            );
            let read = |payload| items_of(request.topic, &asked(payload));
            match key {
                Key::Account | Key::Field(_) => {
                    let (field, payload) =
                        named.unwrap_or_else(|| panic!("{}: no request of it here", request.name));
                    let key = request.routing_key.strip_prefix("one-item:");
                    assert_eq!(key, Some(field), "{}", request.name);
                    assert_eq!(read(payload), [ITEM], "{}", request.name);
                    assert!(read(Vec::new()).is_empty(), "{}", request.name);
                }
                _ => {
                    // Its first field is no item: never taken for one.
                    let first = First { item: ITEM.into() };
                    assert!(read(first.encode_to_vec()).is_empty(), "{}", request.name);
                    if key.form() == Form::OneItem
                        && !matches!(key, Key::Control | Key::AccountElseControl)
                    {
                        unread.push(request.name);
                    }
                }
            }
        }
        // The sending instance's kept-state range: read from no field, and
        // served by no store yet.
        unread.sort_unstable();
        let kept = [
            "DeleteKeptState",
            "ListKeptState",
            "ReadKeptState",
            "WriteKeptState",
        ];
        assert_eq!(unread, kept);
    }
}
