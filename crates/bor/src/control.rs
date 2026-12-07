//! The book's control journal (step 3d; spec/a-deployment-scales-out-and-
//! fails-over-by-configuration section 6.3, option (c), ruled 2026-11-11):
//! the book's takeovers, its integrity findings and its partitions'
//! assignments to writer groups, each a `~control` entry carrying its record
//! in the shape `AccountMoved` is kept in, so the Resilience page's history
//! lists them beside every other store's.
//!
//! A takeover and a finding are written first where they happen -- a
//! takeover in its own fencing transaction, a finding by the scrub -- to
//! `book_writer_took_over` and `book_integrity_finding`; the control
//! partition's group's writer then journals each it has not, the book's own
//! act, idempotent by a key of the record's own. So every one kept before
//! 3d is backfilled the same way: the record keeps its own time, and the
//! entry is committed at the backfill's (decisions/031, honest about time).
//! An assignment is journalled where a partition's group is not the one its
//! last assignment named (none journalled: group 0), as the lake's are.

use meridian_bus::Bus;

use crate::decide::{Context, Draft};
use crate::journal::Body;
use crate::store::{Acted, Store, StoreError, CONTROL_ACCOUNT};

/// A record the control journal owes: its key, its kind, its protobuf and
/// a sentence for the entry's reason.
#[derive(Debug, Clone, PartialEq)]
pub struct Owed {
    pub key: String,
    pub kind: &'static str,
    pub body: Vec<u8>,
    pub reason: String,
}

/// A partition's assignment's kind: the lake's control kind, the same record.
pub const OWNER: &str = "meridian.v1.PartitionOwner";

/// A kind a member past the first group may owe `~control`
/// (`book_control_owed`), as the static name the journal keeps: an
/// account's move aborted there and its digest's finding. None for any
/// other.
pub fn owed_kind(kind: &str) -> Option<&'static str> {
    [
        crate::partition_moves::ABORTED,
        meridian_changes::records::FINDING,
    ]
    .into_iter()
    .find(|known| *known == kind)
}

/// What the journal says when the entry is there already.
const JOURNALLED: &str = "the record is journalled already";

/// Journal every record the store says the control journal owes, each the
/// book's own act on `~control`. Says how many it journalled.
pub fn journal_owed(bus: &Bus, store: &dyn Store) -> Result<usize, String> {
    let owed = store
        .control_records_owed()
        .map_err(|failed| failed.to_string())?;
    let mut journalled = 0;
    for record in owed {
        match journal_one(bus, store, &record) {
            Ok(true) => journalled += 1,
            Ok(false) => {}
            // The control partition another group's writer holds.
            Err(StoreError::NotOwned { .. }) => return Ok(journalled),
            Err(failed) => return Err(failed.to_string()),
        }
    }
    Ok(journalled)
}

/// One record journalled in `~control`, the book's own act: whether it was
/// journalled now (false where it was already).
pub fn journal_one(bus: &Bus, store: &dyn Store, record: &Owed) -> Result<bool, StoreError> {
    // Where another group's writer holds `control`: said so, never acted
    // on, so the request this member answers is never handed to group 0
    // in its place (step 3d).
    if !store.writes(CONTROL_ACCOUNT) {
        return Err(StoreError::NotOwned {
            partition: crate::store::CONTROL_PARTITION.to_string(),
            group: 0,
        });
    }
    let now = bus.clock().now_ns();
    let ctx = Context {
        instance_id: bus.instance_id().to_string(),
        event_time_ns: now,
        received_at_ns: now,
        committed_at_ns: now,
        ..Default::default()
    };
    let acted = store.act(
        CONTROL_ACCOUNT,
        "",
        &record.key,
        record.key.as_bytes(),
        &mut |book, head| {
            let draft = Draft {
                entry_id: ctx.mint(crate::ids::ENTRY),
                kind: record.kind,
                effective_date: ctx.today(),
                reason: record.reason.clone(),
                break_ids: Vec::new(),
                idempotency_key: record.key.clone(),
                actor: ctx.actor(),
                body: Body {
                    record: Some((record.kind.to_string(), record.body.clone())),
                    ..Default::default()
                },
            };
            let made = crate::decide::made(book, head, &ctx, draft)?;
            Ok(crate::service::decided(made, Vec::new()))
        },
    );
    match acted {
        Ok(Acted::Committed(_)) => Ok(true),
        Ok(Acted::Duplicate(_)) => Ok(false),
        Err(StoreError::Invalid(said)) if said == JOURNALLED => Ok(false),
        Err(failed) => Err(failed),
    }
}

/// The record a book change carries, where it is a `~control` entry with
/// one: its kind and its protobuf. What the conductor's history reads of
/// the book's control partition, by meridian-changes' reader of the two
/// fields it needs ([`meridian_changes::records::of_book_change`]).
pub fn record_of_change(change: &meridian_changes::Change) -> Option<(String, Vec<u8>)> {
    meridian_changes::records::of_book_change(change)
}

#[cfg(test)]
mod tests {
    use crate::journal::{Body, Entry};

    fn entry(record: Option<(String, Vec<u8>)>) -> Entry {
        Entry {
            entry_id: "ENT-1".into(),
            account_id: "~control".into(),
            partition: meridian_changes::CONTROL.into(),
            first_sequence: 1,
            last_sequence: 1,
            message_id: String::new(),
            idempotency_key: String::new(),
            meta: Default::default(),
            cause: Default::default(),
            body: Body {
                record,
                ..Default::default()
            },
            previous_digest: Vec::new(),
            digest: Vec::new(),
        }
    }

    /// The reader in meridian-changes reads the record the book's own
    /// change carries: the same kind and bytes back, and none for an entry
    /// without one.
    #[test]
    fn a_control_entrys_record_reads_back_from_its_change() {
        let record = ("meridian.v1.WriterTookOver".to_string(), vec![8, 7, 0, 255]);
        let change = entry(Some(record.clone())).to_change(3, "om-bor-0");
        assert_eq!(super::record_of_change(&change), Some(record));
        assert_eq!(
            super::record_of_change(&entry(None).to_change(3, "om-bor-0")),
            None
        );
        let unreadable = meridian_changes::Change {
            body: b"{not json".to_vec(),
            ..change
        };
        assert_eq!(super::record_of_change(&unreadable), None);
    }

    /// `change` with its carried entry's JSON changed by `edit`.
    fn carried(
        change: &meridian_changes::Change,
        edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
    ) -> meridian_changes::Change {
        let mut fields: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(&change.body).expect("a carried entry");
        edit(&mut fields);
        meridian_changes::Change {
            body: serde_json::to_vec(&fields).expect("JSON"),
            ..change.clone()
        }
    }

    /// `change` with its entry's kept body's JSON changed by `edit`.
    fn kept(
        change: &meridian_changes::Change,
        edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
    ) -> meridian_changes::Change {
        use base64::engine::general_purpose::STANDARD;
        use base64::Engine as _;
        carried(change, |fields| {
            let body = STANDARD
                .decode(fields["body"].as_str().expect("a body"))
                .expect("base64");
            let mut kept: serde_json::Map<String, serde_json::Value> =
                serde_json::from_slice(&body).expect("a kept body");
            edit(&mut kept);
            fields["body"] = STANDARD
                .encode(serde_json::to_vec(&kept).expect("JSON"))
                .into();
        })
    }

    /// A control change whose record reads but whose entry does not is
    /// none, as the entry's own reader refuses it: each way an entry fails
    /// to read, the record with it.
    #[test]
    fn a_control_change_whose_entry_does_not_read_has_no_record() {
        use base64::engine::general_purpose::STANDARD;
        use base64::Engine as _;
        let record = ("meridian.v1.WriterTookOver".to_string(), vec![8, 7, 0, 255]);
        let change = entry(Some(record.clone())).to_change(3, "om-bor-0");
        // A length past the end: no message decodes from it.
        let not_protobuf: serde_json::Value = STANDARD.encode([0x0a, 0xff]).into();
        let broken = [
            (
                "a carried field missing",
                carried(&change, |fields| {
                    fields.remove("entry_id");
                }),
            ),
            (
                "its meta not base64",
                carried(&change, |fields| {
                    fields.insert("meta".into(), "!!".into());
                }),
            ),
            (
                "its meta not protobuf",
                carried(&change, |fields| {
                    fields.insert("meta".into(), not_protobuf.clone());
                }),
            ),
            (
                "its cause not base64",
                carried(&change, |fields| {
                    fields.insert("cause".into(), "!!".into());
                }),
            ),
            (
                "its cause not protobuf",
                carried(&change, |fields| {
                    fields.insert("cause".into(), not_protobuf.clone());
                }),
            ),
            (
                "its previous digest not base64",
                carried(&change, |fields| {
                    fields.insert("previous_digest".into(), "!!".into());
                }),
            ),
            (
                "a kept line not base64",
                kept(&change, |body| {
                    body.insert("lines".into(), serde_json::json!(["!!"]));
                }),
            ),
            (
                "a kept break not protobuf",
                kept(&change, |body| {
                    body.insert("breaks".into(), serde_json::json!([not_protobuf.clone()]));
                }),
            ),
            (
                "a kept field of the wrong type",
                kept(&change, |body| {
                    body.insert("trade".into(), serde_json::json!("yes"));
                }),
            ),
        ];
        for (why, change) in broken {
            assert!(
                Entry::from_change(&change).is_err(),
                "{why}: the entry reads"
            );
            assert_eq!(super::record_of_change(&change), None, "{why}");
        }
        // And each edit's control: the same change, unbroken, reads.
        assert_eq!(
            super::record_of_change(&carried(&change, |_| {})),
            Some(record.clone())
        );
        assert_eq!(
            super::record_of_change(&kept(&change, |_| {})),
            Some(record)
        );
    }
}
