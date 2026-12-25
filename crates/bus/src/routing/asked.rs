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
//! A request addressed `any`, or asked in this process, is none of these:
//! [`now`] answers none, and it is answered as before.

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

thread_local! {
    static ASKED: RefCell<Option<Asked>> = const { RefCell::new(None) };
    static FACTS: RefCell<Option<OwnershipFacts>> = const { RefCell::new(None) };
}

/// The route of the request this thread answers, where it was addressed to
/// an owner value.
pub fn now() -> Option<Asked> {
    ASKED.with(|asked| asked.borrow().clone())
}

/// Run `answer` for a request routed as `asked`, given back as it was when
/// the answer ends, by a panic too.
pub fn within<R>(asked: Asked, answer: impl FnOnce() -> R) -> R {
    struct Restore(Option<Asked>, Option<OwnershipFacts>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ASKED.with(|asked| *asked.borrow_mut() = self.0.take());
            FACTS.with(|facts| *facts.borrow_mut() = self.1.take());
        }
    }
    let _before = Restore(
        ASKED.with(|held| held.replace(Some(asked))),
        FACTS.with(|held| held.take()),
    );
    answer()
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
