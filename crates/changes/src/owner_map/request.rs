//! The owner map's read as it is asked and answered, whoever asks it: the
//! conductor's askers over the bus, and a member with a login to the control
//! database, which asks the record itself (M5 5.1).

use meridian_bus::{refusal_status_retrying, refusal_with_status, RefusalStatus};
use meridian_domain::v1::{ReadOwnerMapReply, ReadOwnerMapRequest};

use super::{After, Alone, Asked, Deadline, Inside, NotRead, Page, Position};

/// How long an asker waits before it asks a silent record again.
const ASK_AGAIN_SECONDS: u32 = 2;

/// The refusal of a request whose `field` can't be read.
pub fn invalid(field: &str, words: &str) -> String {
    refusal_with_status(RefusalStatus::InvalidArgument, &[field.to_string()], words)
}

/// Where `request` says its asker has read to: the position and the
/// generation it was read under, and its cursor, each as the answer before
/// gave them. None where the sequence is 0 with no cursor, before any change
/// of the record's, or where the cursor is of another generation than the
/// one beside it: answered whole. A cursor of another position, or that no
/// answer gave, is refused.
pub fn named(request: &ReadOwnerMapRequest) -> Result<Option<After>, String> {
    let position = Position {
        sequence: request.after_map_position,
        generation: request.after_generation,
    };
    if request.cursor.is_empty() {
        return Ok((position.sequence > 0).then(|| position.into()));
    }
    let Some(given) = given(&request.cursor) else {
        return Err(invalid(
            "cursor",
            "not a cursor the owner map gave: start again without one",
        ));
    };
    if given.position.sequence != position.sequence {
        return Err(invalid(
            "cursor",
            "given with another position: start again without one",
        ));
    }
    Ok((given.position.generation == position.generation).then_some(given))
}

/// The cursor of an answer complete to `position` that stopped `inside` the
/// next change. Its item stands last, so no character of one ends it.
fn cursor(position: Position, inside: &Inside) -> String {
    let Position {
        sequence,
        generation,
    } = position;
    let Inside { at, store, item } = inside;
    format!("{sequence}:{generation}:{at}:{store}:{item}")
}

/// [`cursor`] read back; none where it is not one.
fn given(cursor: &str) -> Option<After> {
    let mut parts = cursor.splitn(5, ':');
    let position = Position {
        sequence: parts.next()?.parse().ok()?,
        generation: parts.next()?.parse().ok()?,
    };
    let inside = Inside {
        at: parts.next()?.parse().ok()?,
        store: parts.next()?.into(),
        item: parts.next()?.into(),
    };
    // No item of the record's holds a NUL, nor can the record be asked one.
    (inside.at > position.sequence && !cursor.contains('\0')).then_some(After {
        position,
        inside: Some(inside),
    })
}

/// The answer that `page` is.
pub fn reply(page: Page) -> ReadOwnerMapReply {
    let Page {
        entries,
        position,
        inside,
        shapes,
    } = page;
    ReadOwnerMapReply {
        entries,
        map_position: position.sequence,
        generation: position.generation,
        shapes,
        next_cursor: inside.map_or_else(String::new, |inside| cursor(position, &inside)),
    }
}

/// The refusal an asker is given where the map was not read.
pub fn refused(why: NotRead) -> String {
    match why {
        NotRead::TooLong { .. } => refusal_with_status(RefusalStatus::FailedPrecondition, &[], why),
        NotRead::Silent(_)
        | NotRead::NotRaised
        | NotRead::Behind { .. }
        | NotRead::Lost { .. }
        | NotRead::NotSeeded(_) => {
            refusal_status_retrying(RefusalStatus::Unavailable, ASK_AGAIN_SECONDS, why)
        }
    }
}

/// `request` answered on `client`, a member's own session, by `by`: every
/// item of `stores`, those its requests are routed to, since nothing of the
/// map is kept from a component of the deployment's.
pub fn answered(
    client: &mut postgres::Client,
    by: Deadline,
    stores: &[&str],
    request: &ReadOwnerMapRequest,
) -> Result<ReadOwnerMapReply, String> {
    let alone = match (request.item.as_str(), request.account_id.as_str()) {
        ("", "") => None,
        ("", account) => Some(Alone::Account(account.to_string())),
        (item, _) => Some(Alone::Item(item.to_string())),
    };
    let after = named(request)?.filter(|_| alone.is_none());
    let asked = Asked {
        stores: stores
            .iter()
            .filter(|store| request.store.is_empty() || request.store == **store)
            .map(|store| store.to_string())
            .collect(),
        alone,
        ..Default::default()
    };
    super::read_as(client, by, after, refused, |_| Ok(asked)).map(reply)
}
