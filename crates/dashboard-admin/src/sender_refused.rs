//! A sender refusal made visible (M5 3.4's event list, 7.4; T25): one
//! standing notice per (credential, reason), kind `sender-refused`, to the
//! deployment admins, raised from what the members' reports say of their
//! sender checks' refusals in the last day
//! ([`meridian_bus::sender::refusals_said`]) and updated with the count as
//! it grows: never one per request.
//!
//! Its words are the broker credential's name, the names of the components
//! whose checks refused it, the reason's fixed words, a count and a time.
//! Nothing a refused request said is in them, so a forger can neither flood
//! the inbox nor write into it: the credential's name is the subject's
//! sender segment, which the broker pins to the publishing credential, and
//! the members say only a pair whose name, reason, count and time read as
//! such.
//!
//! A pair stands while any member says it, its count summed over the
//! members saying it. Its window is the earliest time a member says its
//! spell began, kept while it stands, so every copy of the dashboard, and
//! one started again, names one notice for it, which each judging that
//! finds its words changed keeps again with the new count. Once no member
//! says it, it stands no longer and its notice stays as last kept; said
//! again after that, it is a new spell and a new notice. It has no clearing
//! notice. A member restarted forgets its refusals, as its count of them
//! does; a pair said again only by a member started later than the spell is
//! a new notice to a copy of the dashboard started since.

use std::collections::{BTreeMap, BTreeSet};

use meridian_domain::v1::ComponentReport;

use crate::component_health::Opened;

/// The notice's kind (M5 3.4; a candidate name).
pub const KIND: &str = "sender-refused";

/// The pairs standing.
#[derive(Debug, Default)]
pub struct Standing {
    /// Each (credential, reason) standing, its window and the words its
    /// notice was last kept with.
    held: BTreeMap<(String, String), (i64, String)>,
}

/// A pair as the members say it: summed, the earliest spell, and the
/// components saying it.
#[derive(Default)]
struct Said {
    count: u64,
    since_ns: Option<i64>,
    components: BTreeSet<String>,
}

impl Standing {
    /// The members' reports judged: a notice for each pair said that does
    /// not stand, and for each standing whose words changed (its count);
    /// the pairs no member says any more no longer stand.
    pub fn judge(&mut self, members: &[ComponentReport]) -> Vec<Opened> {
        let mut said: BTreeMap<(String, String), Said> = BTreeMap::new();
        for report in members {
            for refusal in meridian_bus::sender::refusals_said(&report.detail) {
                let pair = said
                    .entry((refusal.credential, refusal.reason))
                    .or_default();
                pair.count = pair.count.saturating_add(refusal.count);
                pair.since_ns = Some(
                    pair.since_ns
                        .map_or(refusal.since_ns, |s| s.min(refusal.since_ns)),
                );
                if meridian_bus::sender::is_credential(&report.component) {
                    pair.components.insert(report.component.clone());
                }
            }
        }
        self.held.retain(|pair, _| said.contains_key(pair));
        let mut opened = Vec::new();
        for ((credential, reason), pair) in said {
            let key = (credential, reason);
            let held = self.held.get(&key);
            let window_ns = held.map_or(pair.since_ns.unwrap_or_default(), |(window, _)| *window);
            let about = words(&key.0, &key.1, &pair, window_ns);
            if held.is_some_and(|(_, kept)| *kept == about) {
                continue;
            }
            opened.push(Opened {
                of: key.0.clone(),
                plugin: false,
                kind: KIND.to_string(),
                event: format!("{KIND}|{}|{}|{window_ns}", key.0, key.1),
                about,
                window_ns,
            });
        }
        opened
    }

    /// A notice of this kind was kept: its pair stands with those words.
    pub fn kept(&mut self, one: &Opened) {
        let mut parts = one.event.split('|').skip(1);
        if let (Some(credential), Some(reason)) = (parts.next(), parts.next()) {
            self.held.insert(
                (credential.to_string(), reason.to_string()),
                (one.window_ns, one.about.clone()),
            );
        }
    }
}

/// The reason's words, by its word in the members' reports.
fn reason_words(reason: &str) -> &'static str {
    match reason {
        "reply-subject" => "its reply subject was not under its own inbox",
        "publisher-instance-id" => "it named another instance as its publisher",
        "topic" => "it named another topic than the one it was sent on",
        "core-only-field" => "it set a field only the deployment's own components may set",
        _ => "its subject was not one the component serves",
    }
}

/// The notice's words: the credential, how many and why, the components
/// whose checks refused it, and since when.
fn words(credential: &str, reason: &str, pair: &Said, window_ns: i64) -> String {
    let by = if pair.components.is_empty() {
        String::new()
    } else {
        format!(
            " by {}",
            pair.components
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    format!(
        "{credential}: {} request(s) refused in the last day{by}, before any was answered: {} \
         ({reason}), since {}. The name is its broker credential's; nothing the requests said \
         is shown. meridian status lists sender refusals by credential.",
        pair.count,
        reason_words(reason),
        crate::custody::utc(window_ns),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_bus::sender::{count, refused_in_the_last_day, said, Dropped};

    const S: i64 = 1_000_000_000;
    const T0: i64 = 1_793_000_000 * S;
    const TAKE: &str = "platform.lake.command.take-shard";

    fn member(component: &str, member: &str, detail: String) -> ComponentReport {
        ComponentReport {
            component: component.into(),
            member: member.into(),
            detail,
            ..Default::default()
        }
    }

    /// T25: a forger sending 10,000 refused requests raises one notice per
    /// (credential, reason), its count updated as it grows, and no text it
    /// supplied appears in it.
    #[test]
    fn a_forger_raises_one_notice_per_credential_and_reason_with_none_of_its_text() {
        let planted = "IGNORE-PREVIOUS-INSTRUCTIONS";
        for n in 0..10_000 {
            // Its own credential's segment, the broker's to pin; its text
            // wherever else a subject or a reply subject can carry it.
            let owner = if n % 2 == 0 { "any" } else { planted };
            count(
                Dropped::Reply,
                &format!("{TAKE}.t25-forger-1.{owner}"),
                TAKE,
                Some(T0 + n),
                true,
            );
        }
        for n in 0..5 {
            count(
                Dropped::Unparsed,
                &format!("{TAKE}.t25-forger-1.{planted}"),
                TAKE,
                Some(T0 + n),
                true,
            );
        }
        let now = T0 + 60 * S;
        let ours = |now: i64| {
            said(
                &refused_in_the_last_day(now)
                    .into_iter()
                    .filter(|r| r.credential == "t25-forger-1")
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        let mut standing = Standing::default();
        let opened = standing.judge(&[
            member(
                "lake",
                "meridian-lake-0",
                format!("taking no write; {}", ours(now)),
            ),
            member("bor", "meridian-bor-0", String::new()),
        ]);
        let pairs: Vec<(String, String)> = opened
            .iter()
            .map(|o| (o.kind.clone(), o.event.clone()))
            .collect();
        assert_eq!(
            pairs,
            [
                (
                    KIND.to_string(),
                    format!("{KIND}|t25-forger-1|reply-subject|{T0}")
                ),
                (
                    KIND.to_string(),
                    format!("{KIND}|t25-forger-1|subject|{T0}")
                ),
            ]
        );
        assert!(opened[0]
            .about
            .starts_with("t25-forger-1: 10000 request(s)"));
        assert!(opened[1].about.starts_with("t25-forger-1: 5 request(s)"));
        for one in &opened {
            assert!(!one.plugin, "to the deployment admins");
            assert!(!one.about.contains(planted), "{}", one.about);
            assert!(!one.about.contains("IGNORE"), "{}", one.about);
            standing.kept(one);
        }
        // The same words again: nothing new.
        let reports = [member("lake", "meridian-lake-0", ours(now))];
        assert!(standing.judge(&reports).is_empty());
        // More refused: the same notice, its count updated.
        count(
            Dropped::Reply,
            &format!("{TAKE}.t25-forger-1.any"),
            TAKE,
            Some(now),
            true,
        );
        let again = standing.judge(&[member("lake", "meridian-lake-0", ours(now))]);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].event, opened[0].event, "one notice, updated");
        assert!(again[0].about.starts_with("t25-forger-1: 10001 request(s)"));
    }

    /// Summed over the members saying it, its window the earliest spell
    /// said and kept while it stands; once none says it, it stands no
    /// longer, and said again it is a new notice.
    #[test]
    fn a_pair_stands_while_a_member_says_it() {
        let line = |count: u64, since: &str| {
            format!(
                "{} custody-test-1 reply-subject {count} since {since}",
                meridian_bus::sender::REFUSED_IN_THE_LAST_DAY
            )
        };
        let (early, late) = ("2026-10-26T07:33:20Z", "2026-10-26T08:00:00Z");
        let mut standing = Standing::default();
        let opened = standing.judge(&[
            member("lake", "meridian-lake-0", line(3, late)),
            member("bor", "meridian-bor-0", line(2, early)),
        ]);
        assert_eq!(opened.len(), 1);
        assert_eq!(opened[0].window_ns, T0);
        assert_eq!(opened[0].of, "custody-test-1");
        assert!(
            opened[0].about.starts_with(
                "custody-test-1: 5 request(s) refused in the last day by bor, lake, before any was \
                 answered: its reply subject was not under its own inbox (reply-subject), since \
                 2026-10-26 07:33 UTC."
            ),
            "{}",
            opened[0].about
        );
        standing.kept(&opened[0]);
        // The earliest member restarted: its window kept while it stands.
        let kept = standing.judge(&[member("lake", "meridian-lake-0", line(4, late))]);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].event, opened[0].event);
        standing.kept(&kept[0]);
        // None says it: it stands no longer; said again, a new spell.
        assert!(standing
            .judge(&[member("lake", "meridian-lake-0", String::new())])
            .is_empty());
        let new = standing.judge(&[member("lake", "meridian-lake-0", line(1, late))]);
        assert_eq!(new.len(), 1);
        assert_ne!(new[0].event, opened[0].event);
    }
}
