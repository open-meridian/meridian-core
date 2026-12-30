//! What a member answers a request routed to it by an item's owner (M5
//! 5.3): the table every store's own check reads, before any work.
//!
//! The common case reads nothing: the member holds the item, and the routed
//! token is not above its own for it -- the item's token, never its seat's
//! ([`crate::Fence::token_of`]). Anything else is read once from the
//! record's row of the item, on the refusal's path alone, and either learnt,
//! held for by the store under its head's lock, or answered "not the owner"
//! with the facts ([`facts`]).

use meridian_bus::routing::{
    asked::{Asked, OwnershipFacts},
    writer, Token as Routed,
};

use crate::assignment::{Assigned, Mover};
use crate::seat::Now;
use crate::token::Token;

/// What a member finds of an item a request was routed to it for, with
/// nothing read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finds {
    /// It holds the item, and the asker knows no newer owner: it serves, or
    /// holds the request, by its head under the lock.
    Holds,
    /// The asker's token is above its own for the item: the record says
    /// whose it is now.
    RoutedAbove,
    /// It holds no token for the item, or was addressed by an owner value
    /// that is not its own.
    NotHeld,
}

/// M5 5.3's rows a member decides from what it holds: `held` its token for
/// the item, none where its group does not own it; `routed` the one the
/// request was routed by, none where its asker stamped none.
pub fn finds(asked: &Asked, mine: u32, held: Option<Token>, routed: Option<Routed>) -> Finds {
    let Some(held) = held.filter(|token| !token.epoch_absent()) else {
        return Finds::NotHeld;
    };
    if asked.owner != writer(mine) {
        return Finds::NotHeld;
    }
    match routed {
        Some(routed) if (routed.generation, routed.epoch) > (held.generation, held.epoch) => {
            Finds::RoutedAbove
        }
        _ => Finds::Holds,
    }
}

/// Whether the seat `held` by this member is its own still, by the record
/// as read `now`. Where another member has taken it since, this one steps
/// down ([`crate::fenced_seen`]; M2 3.4, 4.1 step 4), whatever it answers
/// the request it read it for.
pub fn still_seated(held: &Mover, now: &Now) -> bool {
    let token = Token {
        generation: now.generation,
        epoch: now.epoch,
    };
    let mine = now.holder.as_deref() == Some(held.holder.as_str());
    if now.holder.is_some() && !mine && token > held.seat {
        crate::seat_taken_seen();
    }
    mine && token == held.seat
}

/// The facts an ownership refusal of `item` carries (M5 5.3; M2 3.4): the
/// token held, and the owner as the record's row names it, its token beside
/// it; where no row was read, the group the member's view names (`viewed`),
/// without a token. Until its switch a moving item is its source's.
// INTERIM(v32): the map position and the shape number are left unsaid (0) in an ownership refusal's facts: a position is good only beside the generation it was read in, which the facts have no field for, and no read of one item answers either, until the contract gives the facts that generation (M5 5.1, 5.3)
pub fn facts(
    item: &str,
    held: Option<Token>,
    row: Option<&Assigned>,
    viewed: Option<u32>,
) -> OwnershipFacts {
    let held = held.unwrap_or_default();
    let owner = row.map(|row| row.token).unwrap_or_default();
    OwnershipFacts {
        item: item.to_string(),
        held_generation: held.generation,
        held_epoch: held.epoch,
        owner_segment: row
            .map(|row| row.writer_group)
            .or(viewed)
            .map(writer)
            .unwrap_or_default(),
        owner_generation: owner.generation,
        owner_epoch: owner.epoch,
        map_position: 0,
        shape_number: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(epoch: u64) -> Token {
        Token {
            generation: 1,
            epoch,
        }
    }

    #[test]
    fn a_member_serves_only_an_item_it_holds_at_or_above_the_routed_token() {
        let asked = Asked::new("g1", &[Routed::new(1, 5).routed("P1")]);
        let said = |held, routed| finds(&asked, 1, held, routed);
        assert_eq!(said(Some(token(5)), asked.routed("P1")), Finds::Holds);
        assert_eq!(said(Some(token(6)), asked.routed("P1")), Finds::Holds);
        assert_eq!(said(Some(token(4)), asked.routed("P1")), Finds::RoutedAbove);
        // Generation first: a later epoch of an earlier one is lower.
        let later = Some(Routed::new(2, 1));
        assert_eq!(said(Some(token(9)), later), Finds::RoutedAbove);
        assert_eq!(said(Some(token(4)), None), Finds::Holds);
        assert_eq!(said(None, None), Finds::NotHeld);
        assert_eq!(said(Some(Token::default()), None), Finds::NotHeld);
        // An owner value it does not serve, whatever it holds (4.2).
        assert_eq!(finds(&asked, 0, Some(token(9)), None), Finds::NotHeld);
    }

    #[test]
    fn the_facts_name_the_records_owner_and_its_token_else_the_views_group() {
        let row = Assigned {
            writer_group: 1,
            database: Some(1),
            moving_to: None,
            closed_sequence: None,
            item_epoch: None,
            token: token(9),
        };
        let said = facts("P1", Some(token(4)), Some(&row), Some(0));
        assert_eq!((said.held_generation, said.held_epoch), (1, 4));
        assert_eq!(said.owner_segment, "g1");
        assert_eq!((said.owner_generation, said.owner_epoch), (1, 9));
        let viewed = facts("P1", None, None, Some(2));
        assert_eq!(
            (viewed.owner_segment.as_str(), viewed.owner_epoch),
            ("g2", 0)
        );
        assert_eq!(facts("P1", None, None, None).owner_segment, "");
    }

    /// T18, the rows: with one writer group a member holding its seat finds
    /// it holds every item, whatever token up to its own it was routed by.
    #[test]
    fn with_one_writer_group_every_item_is_held() {
        let groups = crate::groups::Groups::one();
        for item in ["control", "P1", "prices/0000-7fff"] {
            assert!(groups.owns(item));
            for routed in [None, Some(Routed::new(1, 3)), Some(Routed::new(1, 4))] {
                let asked = Asked::new("g0", &[]);
                assert_eq!(
                    finds(&asked, groups.mine(), Some(token(4)), routed),
                    Finds::Holds
                );
            }
        }
    }
}
