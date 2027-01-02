//! The broker's silence (spec/the-broker-restarts-within-a-bound, P-1
//! amendment 3; contract 32, row 15): its supervisor's report, heard once
//! and then no more, is `component-unheard` about the broker, in the bound
//! the conductor's own silence has.
//!
//! The conductor lets a member go ten of its report intervals after the last
//! (200 s), so the notice opens at the [`super::UNHEARD_ASKS`]th of its
//! answers in a row that name no server of the broker, three minutes after
//! that. Answers, not the first one alone: a conductor just started has
//! heard nobody yet.
//!
//! Only the broker heard by this copy of the dashboard is missed: one that
//! never reported, as while an upgrade to the first release that reports is
//! under way, is not. And only the broker as a whole: with several servers,
//! one that is down leaves the others reporting, and the cluster's count of
//! its pod's restarts says the rest when it is back. A lone server down
//! takes the conductor's answers with it, and that is the conductor's
//! silence, by the same kind.

use meridian_domain::v1::ComponentReport;

use super::{Opened, Unheard};

/// The component, as its report names it.
pub(super) const BROKER: &str = "broker";

/// What is remembered of the broker.
#[derive(Debug, Default)]
pub(super) struct Broker {
    heard: bool,
    silent: Unheard,
}

impl Broker {
    /// The conductor's answer, judged for a server of the broker in it.
    pub(super) fn judge(&mut self, members: &[ComponentReport], now_ns: i64) -> Option<Opened> {
        if members.iter().any(|member| member.component == BROKER) {
            *self = Broker {
                heard: true,
                silent: Unheard::default(),
            };
            return None;
        }
        if !self.heard || !self.silent.again(now_ns) {
            return None;
        }
        let about = format!(
            "no server of the broker has reported for {} asks in a row, since {}: meridian status shows its pods, and why one gave up",
            self.silent.asks,
            crate::custody::utc(self.silent.since_ns)
        );
        Some(self.silent.opened(BROKER, about, now_ns))
    }

    /// Its notice was kept: none again until it is heard and falls silent.
    pub(super) fn kept(&mut self) {
        self.silent.open = true;
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Judge, ASK_EVERY, UNHEARD_ASKS};
    use super::*;

    const T0: i64 = 1_793_000_000_000_000_000;
    const ASK: i64 = ASK_EVERY.as_nanos() as i64;
    const ASKS: i64 = UNHEARD_ASKS as i64;

    fn member(component: &str, n: u32) -> ComponentReport {
        ComponentReport {
            component: component.into(),
            member: format!("meridian-{component}-{n}"),
            ..Default::default()
        }
    }

    /// Heard once and then silent: nothing for eight answers without it, a
    /// notice about the broker at the ninth, offered until it is kept and
    /// then no more; heard and silent again, another.
    #[test]
    fn a_broker_heard_once_and_then_silent_is_unheard_within_the_bound() {
        let mut judge = Judge::default();
        let lake = member("lake", 0);
        let mut at = T0;
        for spell in 0..2 {
            let both = [lake.clone(), member("broker", 0)];
            assert!(judge.judge(&both, at).is_empty(), "{spell}");
            for n in 1..ASKS {
                let opened = judge.judge(std::slice::from_ref(&lake), at + n * ASK);
                assert!(opened.is_empty(), "{spell}, answer {n}: {opened:?}");
            }
            for n in [ASKS, ASKS + 1] {
                let opened = judge.judge(std::slice::from_ref(&lake), at + n * ASK);
                let [one] = &opened[..] else {
                    panic!("{spell}, answer {n}: {opened:?}");
                };
                assert_eq!(
                    (one.kind.as_str(), one.of.as_str()),
                    ("component-unheard", "broker")
                );
                assert!(!one.plugin);
                if n > ASKS {
                    judge.kept(&opened);
                }
            }
            let after = judge.judge(std::slice::from_ref(&lake), at + (ASKS + 2) * ASK);
            assert!(after.is_empty(), "{after:?}");
            at += 200 * ASK;
        }
    }

    /// A broker that never reported, as while an upgrade is under way, is
    /// not missed, however long.
    #[test]
    fn a_broker_that_never_reported_is_not_called_unheard() {
        let mut judge = Judge::default();
        for n in 0..10 * ASKS {
            let opened = judge.judge(&[member("lake", 0)], T0 + n * ASK);
            assert!(opened.is_empty(), "answer {n}: {opened:?}");
        }
    }

    /// Three servers, one of them down: the broker is heard, by the two.
    #[test]
    fn one_server_of_several_down_is_no_silence_of_the_brokers() {
        let mut judge = Judge::default();
        let servers = [0, 1, 2].map(|n| member("broker", n));
        assert!(judge.judge(&servers, T0).is_empty());
        for n in 1..4 * ASKS {
            let opened = judge.judge(&servers[..2], T0 + n * ASK);
            assert!(opened.is_empty(), "answer {n}: {opened:?}");
        }
    }

    /// The conductor's silence and the broker's are two: an ask the
    /// conductor leaves unanswered says nothing of the broker, and keeping
    /// the one's notice doesn't keep the other's.
    #[test]
    fn the_conductors_silence_is_not_the_brokers() {
        let mut judge = Judge::default();
        judge.judge(&[member("broker", 0)], T0);
        let mut last = Vec::new();
        for n in 1..=ASKS {
            last = judge.unanswered(T0 + n * ASK);
        }
        assert_eq!(last[0].of, "conductor");
        judge.kept(&last);
        for n in 1..ASKS {
            assert!(judge.judge(&[], T0 + (ASKS + n) * ASK).is_empty(), "{n}");
        }
        let opened = judge.judge(&[], T0 + 2 * ASKS * ASK);
        assert_eq!(opened.len(), 1, "{opened:?}");
        assert_eq!(opened[0].of, "broker");
    }
}
