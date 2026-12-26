//! The fields a sidecar stamps inside a request's own message, held to its
//! sender where the store has decoded it (M5 3.4, step 6), so no message is
//! decoded twice for it. Each row of [`crate::bus_tables::STAMPED`] a
//! request carries is held here; conductor-bin's parity test holds each to
//! its store's call.

use super::asked::{count_here, held_to};
use super::Dropped;

/// A stamped field's value, by what the sidecar stamps it with.
#[derive(Debug, Clone, Copy)]
pub enum Field<'a> {
    /// The sending instance's name (`from = instance`).
    Instance(&'a str),
    /// Nothing (`from = empty`): a field core alone says, `set` where the
    /// request says it ([`super::emptied`]).
    Empty { set: bool },
}

/// Whether a plugin's request carries `stamp` at `path` as its sidecar
/// stamps it, `meta` its envelope's; else its refusal, naming `path` and no
/// value, counted as the envelope's own are ([`super::count`]). An instance
/// left unsaid is refused too: a sidecar always says it. A component's
/// request passes: it may name another instance.
///
/// Asked before anything of the request is recorded. `path` is made only
/// for a refusal: a batch asks this of every row.
pub fn stamped(
    meta: Option<&crate::MessageMeta>,
    path: impl FnOnce() -> String,
    stamp: Field<'_>,
) -> Result<(), String> {
    held_to(meta, |held, delivered| {
        let Some(name) = held else {
            return Ok(());
        };
        let why = match stamp {
            Field::Instance(said) if !said.is_empty() && said == name => return Ok(()),
            Field::Instance(_) => Dropped::Publisher,
            Field::Empty { set: false } => return Ok(()),
            Field::Empty { set: true } => Dropped::CoreOnly,
        };
        if delivered {
            count_here(why, name, meta.map_or("", |meta| &meta.topic));
        }
        Err(why.refusal(&[&path()]).unwrap_or_default())
    })
}

#[cfg(test)]
mod tests {
    use super::super::{
        class_of, dropped_from, handed_here, within, Class, Dropped, Sender, Verified,
    };
    use super::*;

    fn by(name: &str) -> Verified {
        Verified::Sender(Sender {
            name: name.to_string(),
            class: class_of(name),
        })
    }

    fn asked(asker: Verified, publisher: &str, stamp: Field<'_>) -> Result<(), String> {
        let meta = crate::MessageMeta {
            publisher_instance_id: publisher.to_string(),
            topic: "platform.lake.command.record-prices".to_string(),
            ..Default::default()
        };
        within(asker, || {
            stamped(
                Some(&meta),
                || "prices[1].meta.source.instance_id".to_string(),
                stamp,
            )
        })
    }

    /// T4: an instance a plugin's request names is its sender's own.
    #[test]
    fn a_stamped_instance_is_the_senders_or_refused() {
        let mine = Field::Instance("stamp-test-1");
        for refused in ["stamp-test-2", "", "analytics"] {
            let before = dropped_from("stamp-test-1", Dropped::Publisher);
            let words = asked(by("stamp-test-1"), "stamp-test-1", Field::Instance(refused))
                .expect_err(refused);
            assert_eq!(
                crate::read_refusal(&words).map(|(reason, _)| reason),
                Some(meridian_pb::v1::RefusalReason::SenderMismatch as i32)
            );
            assert_eq!(
                crate::refusal_fields(&words),
                ["prices[1].meta.source.instance_id"]
            );
            assert!(!words.contains("stamp-test"), "says no value: {words}");
            assert_eq!(dropped_from("stamp-test-1", Dropped::Publisher), before + 1);
        }
        assert_eq!(asked(by("stamp-test-1"), "stamp-test-1", mine), Ok(()));
        assert!(asked(Verified::Unnamed, "", Field::Instance("")).is_err());
        // The dashboard queries the lake for an instance it names.
        assert_eq!(class_of("dashboard"), Class::Component);
        assert_eq!(asked(by("dashboard"), "dashboard", mine), Ok(()));
    }

    /// T3: a field core alone says is refused from a plugin's request that
    /// sets one, and from nobody's; a component may set it.
    #[test]
    fn a_field_core_alone_says_is_refused_where_a_plugin_sets_it() {
        let set = Field::Empty { set: true };
        let before = dropped_from("stamp-test-5", Dropped::CoreOnly);
        let words = asked(by("stamp-test-5"), "stamp-test-5", set).expect_err("set");
        assert_eq!(
            crate::read_refusal(&words).map(|(reason, _)| reason),
            Some(meridian_pb::v1::RefusalReason::CoreOnlyField as i32)
        );
        assert_eq!(
            crate::refusal_fields(&words),
            ["prices[1].meta.source.instance_id"]
        );
        assert_eq!(dropped_from("stamp-test-5", Dropped::CoreOnly), before + 1);
        assert!(asked(Verified::Unnamed, "", set).is_err());
        assert_eq!(asked(by("dashboard"), "dashboard", set), Ok(()));
        let unset = Field::Empty { set: false };
        assert_eq!(asked(by("stamp-test-5"), "stamp-test-5", unset), Ok(()));
    }

    /// In the process, and in a write a lake member handed here, the
    /// envelope's publisher stands for the sender.
    #[test]
    fn where_no_broker_says_who_sent_it_the_envelope_does() {
        let mine = Field::Instance("stamp-test-3");
        for handed in [false, true] {
            let ask = |publisher: &str| {
                if handed {
                    handed_here(|| asked(by("lake"), publisher, mine))
                } else {
                    asked(Verified::Here, publisher, mine)
                }
            };
            assert_eq!(ask("stamp-test-3"), Ok(()), "{handed}");
            assert_eq!(ask("analytics"), Ok(()), "{handed}");
            assert!(ask("stamp-test-4").is_err(), "{handed}");
        }
    }
}
