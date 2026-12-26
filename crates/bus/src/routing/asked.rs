//! What a request addressed to an owner value says of its route, for the
//! store that answers it (M5 5.3), and the facts its answer about ownership
//! carries.
//!
//! A request delivered on `<topic>.<sender>.g<n>` is answered by the tokens
//! the member holds and never passed to another (5.3, "Never"). The store
//! reads which owner value it was addressed and the token it was routed by
//! ([`now`]), and says the facts of an ownership refusal ([`note`]) where it
//! reads them, before the refusal is put in words.
//!
//! A request the broker delivered on `any` was routed by no map: [`now`]
//! answers none of it, and [`delivered`] says it came from an asker that
//! follows the facts of a refusal (5.4). An act the process makes itself -- a
//! sweep, a child entry, a mover's own -- is neither, and is never answered
//! as a routed request is.

use std::cell::RefCell;
use std::sync::Arc;

use meridian_domain::v1::Envelope;
pub use meridian_pb::v1::OwnershipFacts;
use meridian_pb::v1::{refusal_facts::Kind, RefusalFacts, RefusalReason};

use super::Token;
use crate::backend::Handler;

/// The route of the request this thread answers.
#[derive(Debug, Clone, PartialEq)]
pub struct Asked {
    /// The owner value it was addressed: `g<n>`.
    pub owner: String,
    /// Each item's token its asker's map routed it by.
    routed: Vec<(String, Token)>,
}

impl Asked {
    pub fn new(owner: &str, routed: &[meridian_pb::v1::RoutedToken]) -> Self {
        Self {
            owner: owner.to_string(),
            routed: routed
                .iter()
                .map(|said| (said.item.clone(), Token::new(said.generation, said.epoch)))
                .collect(),
        }
    }

    /// The token `item` was routed by; none where the asker stamped none.
    pub fn routed(&self, item: &str) -> Option<Token> {
        self.routed
            .iter()
            .find(|(said, _)| said == item)
            .map(|(_, token)| *token)
            .filter(|token| !token.is_none())
    }
}

/// How the request this thread answers was delivered by the broker.
#[derive(Debug, Clone, PartialEq)]
enum Delivered {
    To(Asked),
    OnAny,
}

thread_local! {
    static DELIVERED: RefCell<Option<Delivered>> = const { RefCell::new(None) };
    static FACTS: RefCell<Option<OwnershipFacts>> = const { RefCell::new(None) };
}

/// The route of the request this thread answers, where it was addressed to
/// an owner value.
pub fn now() -> Option<Asked> {
    DELIVERED.with(|held| match &*held.borrow() {
        Some(Delivered::To(asked)) => Some(asked.clone()),
        _ => None,
    })
}

/// Whether the request this thread answers was delivered by the broker, to
/// an owner value or on `any`: its asker follows the facts of an ownership
/// refusal.
pub fn delivered() -> bool {
    DELIVERED.with(|held| held.borrow().is_some())
}

/// Run `answer` for a request routed as `asked`, given back as it was when
/// the answer ends, by a panic too.
pub fn within<R>(asked: Asked, answer: impl FnOnce() -> R) -> R {
    as_delivered(Some(Delivered::To(asked)), answer)
}

/// [`within`], for a request the broker delivered on `any`.
pub fn within_any<R>(answer: impl FnOnce() -> R) -> R {
    as_delivered(Some(Delivered::OnAny), answer)
}

/// Run `answer` as an act of this process's own, though it is made while a
/// request is answered: a booking's child entry inside its parent's, or a
/// lake write of rows on `any`, handed on where another group owns it.
pub fn within_own<R>(answer: impl FnOnce() -> R) -> R {
    as_delivered(None, answer)
}

fn as_delivered<R>(delivered: Option<Delivered>, answer: impl FnOnce() -> R) -> R {
    struct Restore(Option<Delivered>, Option<OwnershipFacts>);
    impl Drop for Restore {
        fn drop(&mut self) {
            DELIVERED.with(|held| *held.borrow_mut() = self.0.take());
            FACTS.with(|facts| *facts.borrow_mut() = self.1.take());
        }
    }
    let _before = Restore(
        DELIVERED.with(|held| held.replace(delivered)),
        FACTS.with(|held| held.take()),
    );
    answer()
}

/// `handler` as it answers the requests the broker delivers on `any`. One
/// already delivered to an owner value keeps its route.
pub(crate) fn on_any(handler: Handler) -> Handler {
    Arc::new(move |envelope: Envelope| match delivered() {
        true => handler(envelope),
        false => within_any(|| handler(envelope)),
    })
}

/// `handler` as it answers the requests addressed `owner`.
pub(crate) fn addressed(owner: &str, handler: Handler) -> Handler {
    let owner = owner.to_string();
    Arc::new(move |envelope: Envelope| {
        let routed = envelope
            .meta
            .as_ref()
            .map(|meta| meta.routed_tokens.as_slice())
            .unwrap_or_default();
        let asked = Asked::new(&owner, routed);
        within(asked, || handler(envelope))
    })
}

/// The facts of the ownership refusal this thread is about to answer, as
/// the store reads them. The last said stand.
pub fn note(facts: OwnershipFacts) {
    FACTS.with(|held| *held.borrow_mut() = Some(facts));
}

/// What an attempt of this thread's request said ([`note`]), forgotten
/// where the store tries it again: an answer carries its own facts.
pub fn forget() {
    FACTS.with(|held| *held.borrow_mut() = None);
}

/// The facts said for this thread's request ([`note`]).
pub fn noted() -> Option<RefusalFacts> {
    FACTS
        .with(|held| held.borrow().clone())
        .map(|facts| RefusalFacts {
            kind: Some(Kind::Ownership(facts)),
        })
}

/// "Not the owner" in the bus's form, with the facts said ([`note`]).
pub fn not_the_owner(words: impl std::fmt::Display) -> String {
    let reason = RefusalReason::NotTheOwner as i32;
    let words = format!("not the owner: {words}");
    match noted() {
        Some(facts) => crate::refusal_with_facts(reason, &facts, words),
        None => crate::refusal(reason, words),
    }
}
