//! Who asked the request a thread answers, given to its handler (M5 3.4,
//! step 7), and what a store reads by it: whether a component itself asked,
//! and the accounts a request is held to.

use std::cell::RefCell;

use super::{component_of, release, Class, Verified};

thread_local! {
    /// Whether the write this thread answers was handed here ([`handed_here`]).
    static HANDED_HERE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Who asked the request being answered on this thread.
    static VERIFIED: RefCell<Verified> = const { RefCell::new(Verified::Here) };
    /// How a refusal its handler makes of its sender is counted.
    static COUNTED: RefCell<Counted> = const { RefCell::new(Counted { bound: false, clock: None, elsewhere: false }) };
}

/// How the member that took a request counts a refusal of its sender
/// ([`super::count`]): whether its connection names a credential, and the
/// bus's clock, where it was given one.
#[derive(Clone, Default)]
pub(crate) struct Counted {
    pub(crate) bound: bool,
    pub(crate) clock: Option<std::sync::Arc<dyn meridian_clock::Clock>>,
    /// Another member answers the same write, and counts it.
    pub(crate) elsewhere: bool,
}

impl Counted {
    pub(crate) fn of(
        bound: bool,
        clock: Option<&std::sync::Arc<dyn meridian_clock::Clock>>,
    ) -> Counted {
        Counted {
            bound,
            clock: clock.cloned(),
            elsewhere: false,
        }
    }
}

/// [`within`], for a request a broker delivered: what its handler refuses of
/// its sender is counted as `counted` says.
pub(crate) fn answered_for<R>(asked: Verified, counted: Counted, answer: impl FnOnce() -> R) -> R {
    // One request to a blocking thread's turn, and the next sets its own.
    COUNTED.with(|held| *held.borrow_mut() = counted);
    let answered = within(asked, answer);
    COUNTED.with(|held| *held.borrow_mut() = Counted::default());
    answered
}

/// Count this thread's request as refused for `why`, its sender `named`.
pub(super) fn count_here(why: super::Dropped, named: &str, topic: &str) {
    let counted = COUNTED.with(|held| held.borrow().clone());
    if counted.elsewhere {
        return;
    }
    let now = counted.clock.map(|clock| clock.now_ns());
    super::count_of(why, named, topic, now, counted.bound);
}

/// The instance the request this thread answers is held to, given to
/// `held`: its verified sender, or, where that is this process or a lake
/// member handing it on, its envelope's publisher, as [`asked_by`] reads it;
/// the empty name is nobody's. None for a component's, which may name
/// another. And whether a broker delivered it.
pub(super) fn held_to<R>(
    meta: Option<&crate::MessageMeta>,
    held: impl FnOnce(Option<&str>, bool) -> R,
) -> R {
    let published = || {
        let name = meta.map_or("", |meta| meta.publisher_instance_id.as_str());
        (super::class_of(name) == Class::Plugin).then_some(name)
    };
    VERIFIED.with(|verified| match &*verified.borrow() {
        Verified::Here => held(published(), false),
        Verified::Sender(_) if HANDED_HERE.get() => held(published(), true),
        Verified::Sender(sender) if sender.class == Class::Component => held(None, true),
        Verified::Sender(sender) => held(Some(&sender.name), true),
        Verified::Unnamed => held(Some(""), true),
    })
}

/// Run `answer` with `asked` as the request's verified sender, given back as
/// it was when the answer ends, by a panic too.
pub fn within<R>(asked: Verified, answer: impl FnOnce() -> R) -> R {
    let _before = Restore(Some(VERIFIED.with(|held| held.replace(asked))));
    answer()
}

/// Gives the thread back the sender it held before an answer.
struct Restore(Option<Verified>);

impl Drop for Restore {
    fn drop(&mut self) {
        let before = self.0.take().unwrap_or_default();
        // As the thread ends, its own is already gone: nothing to give back.
        let _ = VERIFIED.try_with(|held| *held.borrow_mut() = before);
    }
}

/// Who asked the request this thread answers (step 7): the one accessor a
/// handler reads its sender by.
pub fn verified() -> Verified {
    VERIFIED.with(|held| held.borrow().clone())
}

/// Whether the request this thread answers was published by `claimed`'s
/// own credential: one that came by the broker, under that sender segment;
/// or one from this process. A claim of nobody, or of anybody on a subject
/// that names no sender, is not.
pub fn sent_by(claimed: &str) -> bool {
    match verified() {
        Verified::Here => true,
        Verified::Sender(sender) => !claimed.is_empty() && sender.name == claimed,
        Verified::Unnamed => false,
    }
}

/// Whether `component` itself asked the request this thread answers,
/// `meta` its envelope's: the verified sender's name is one reserved to it
/// ([`component_of`]), whatever the envelope says. A request answered in
/// the process is its own component's, and its envelope says which.
///
/// Of a write a lake member handed here the verified sender is the lake and
/// never who first asked ([`handed_on`]'s interim, until A2): there, and
/// there alone, the envelope is read, held to its sender where it first
/// arrived.
pub fn asked_by(component: &str, meta: Option<&crate::MessageMeta>) -> bool {
    asked_in(release(), component, meta)
}

fn asked_in(release: Option<&str>, component: &str, meta: Option<&crate::MessageMeta>) -> bool {
    let named = |name: &str| component_of(name, release) == Some(component);
    let published = || meta.is_some_and(|meta| named(&meta.publisher_instance_id));
    match verified() {
        Verified::Here => published(),
        Verified::Sender(_) if HANDED_HERE.get() => published(),
        Verified::Sender(sender) => named(&sender.name),
        Verified::Unnamed => false,
    }
}

/// The accounts the request this thread answers is held to, `meta` its
/// envelope's; none where it reads every account, as a component asking as
/// itself does. A plugin's that says no scope applies is held to no account
/// at all, never to every one (M5 3.5), and so is nobody's.
pub fn account_scope(meta: Option<&crate::MessageMeta>) -> Option<&[String]> {
    match meta {
        Some(meta) if meta.account_scope_applies => Some(&meta.account_scope),
        _ => match verified() {
            Verified::Here => None,
            Verified::Sender(sender) if sender.class == Class::Component => None,
            Verified::Sender(_) | Verified::Unnamed => Some(&[]),
        },
    }
}

/// Run `answer` as a write handed here by another lake member
/// ([`crate::Bus::hand_writes_on`]), its verified sender that member's lake.
pub(crate) fn handed_here<R>(answer: impl FnOnce() -> R) -> R {
    let _before = NotHanded(HANDED_HERE.replace(true));
    answer()
}

/// Gives the thread back what it was before a handed write's answer.
struct NotHanded(bool);

impl Drop for NotHanded {
    fn drop(&mut self) {
        let _ = HANDED_HERE.try_with(|held| held.set(self.0));
    }
}

#[cfg(test)]
mod tests {
    use super::super::{class_in, Sender};
    use super::*;

    /// Step 7: a handler reads its sender through the accessor, set only
    /// while it answers; this process's own requests are its component's.
    #[test]
    fn a_handler_reads_the_verified_sender_while_it_answers() {
        let asked = Verified::Sender(Sender {
            name: "custody-test-1".into(),
            class: Class::Plugin,
        });
        assert!(within(asked.clone(), || sent_by("custody-test-1")));
        assert!(!within(asked.clone(), || sent_by("custody-test-2")));
        assert!(!within(asked, || sent_by("")));
        assert!(sent_by("custody-test-1"), "this process's own");
        assert_eq!(verified(), Verified::Here);
    }

    /// An answer that panics leaves the thread's sender as it was.
    #[test]
    fn an_answer_that_panics_leaves_the_sender_as_it_was() {
        let asked = Verified::Sender(Sender {
            name: "custody-test-1".into(),
            class: Class::Plugin,
        });
        let panicked = std::panic::catch_unwind(|| within(asked, || panic!("the answer failed")));
        assert!(panicked.is_err());
        assert_eq!(verified(), Verified::Here);
    }

    /// T3: a plugin's request saying no scope applies is held to no account;
    /// a component's, to none only where it says so.
    #[test]
    fn a_plugins_unset_account_scope_is_no_account_and_never_every_one() {
        let scope = |asker: &Verified, applies: bool| {
            let meta = crate::MessageMeta {
                account_scope: vec!["ACC-1".to_string()],
                account_scope_applies: applies,
                ..Default::default()
            };
            within(asker.clone(), || {
                account_scope(Some(&meta)).map(<[String]>::to_vec)
            })
        };
        let of = |name: &str| {
            Verified::Sender(Sender {
                name: name.to_string(),
                class: class_in(name, Some("rel")),
            })
        };
        let said = Some(vec!["ACC-1".to_string()]);
        for own in [Verified::Here, of("rel-bor"), of("dashboard-1")] {
            assert_eq!(scope(&own, false), None, "{own:?}");
            assert_eq!(scope(&own, true), said, "{own:?}");
        }
        for other in [of("reporting-1"), of("sample-bor"), Verified::Unnamed] {
            assert_eq!(scope(&other, false), Some(Vec::new()), "{other:?}");
            assert_eq!(scope(&other, true), said, "{other:?}");
            let none = within(other, || account_scope(None).map(<[String]>::to_vec));
            assert_eq!(none, Some(Vec::new()), "no envelope at all");
        }
    }

    /// Q1: a store asks whether the verified sender is a component, under
    /// any name reserved to it; an envelope alone never makes it one.
    #[test]
    fn a_component_asked_where_the_verified_sender_is_reserved_to_it() {
        let of = |name: &str| {
            Verified::Sender(Sender {
                name: name.to_string(),
                class: class_in(name, Some("rel")),
            })
        };
        let analytics = |asker: Verified, publisher: &str| {
            let meta = crate::MessageMeta {
                publisher_instance_id: publisher.to_string(),
                ..Default::default()
            };
            within(asker, || asked_in(Some("rel"), "analytics", Some(&meta)))
        };
        for name in ["analytics", "analytics-2", "rel-analytics"] {
            assert!(analytics(of(name), name), "{name}");
            // In the process, the envelope is its own component's word.
            assert!(analytics(Verified::Here, name), "{name}");
        }
        for name in ["reporting-1", "sample-analytics", "rel-lake"] {
            assert!(!analytics(of(name), "analytics"), "{name}");
            assert!(!analytics(Verified::Here, name), "{name}");
        }
        assert!(!analytics(Verified::Unnamed, "analytics"));
    }
}
