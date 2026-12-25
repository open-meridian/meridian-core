//! A sender refusal's standing notice in the dashboard's table (M5 3.4):
//! one notice per (credential, reason), renewed with its count, never a
//! second; a notice of another kind under the same ID is never rewritten.

use meridian_dashboard_bin::latency::notices::{InPostgres, Notice, NoticeStore};

use super::{migrated, T0};

fn notice(id: &str, kind: &str, about: &str, at: i64) -> Notice {
    Notice {
        notice_id: id.into(),
        subject: "local|ada".into(),
        plugin_instance_id: "custody-test-1".into(),
        kind: kind.into(),
        about: about.into(),
        changed_ns: at,
    }
}

#[test]
fn a_sender_refusals_notice_is_renewed_with_its_count_and_kept_once() {
    let (url, database) = migrated("sender_refused");
    let store = InPostgres::on(database);
    let id = "01JAD3R5N8M0000000000000S1";
    store
        .renew(&[notice(
            id,
            "sender-refused",
            "custody-test-1: 3 request(s)",
            T0,
        )])
        .unwrap();
    store
        .renew(&[notice(
            id,
            "sender-refused",
            "custody-test-1: 10000 request(s)",
            T0 + 1,
        )])
        .unwrap();
    let kept = store.notices("local|ada", 10).unwrap();
    assert_eq!(kept.len(), 1, "one notice, renewed");
    assert_eq!(kept[0].about, "custody-test-1: 10000 request(s)");
    assert_eq!(kept[0].changed_ns, T0 + 1);
    // Numbered in its person's inbox as it was inserted (migration 21), once:
    // the renewal took no number.
    let numbered = postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT n.inbox_seq, h.seq FROM dashboard_notice n
               JOIN dashboard_inbox_head h ON h.subject = n.subject
              WHERE n.notice_id = $1",
            &[&id],
        )
        .unwrap();
    assert_eq!(
        (numbered.get::<_, Option<i64>>(0), numbered.get::<_, i64>(1)),
        (Some(1), 1)
    );
    // Kept once by notify: its words stand as renewed.
    store
        .notify(&[notice(
            id,
            "sender-refused",
            "custody-test-1: 1 request(s)",
            T0 + 2,
        )])
        .unwrap();
    assert_eq!(
        store.notices("local|ada", 10).unwrap()[0].about,
        "custody-test-1: 10000 request(s)"
    );
    // Another kind's notice under an ID is never rewritten by a renewal.
    let other = "01JAD3R5N8M0000000000000S2";
    store
        .notify(&[notice(other, "component-restarted", "lake restarted", T0)])
        .unwrap();
    store
        .renew(&[notice(
            other,
            "sender-refused",
            "custody-test-1: 2 request(s)",
            T0 + 3,
        )])
        .unwrap();
    let about: Vec<String> = store
        .notices("local|ada", 10)
        .unwrap()
        .into_iter()
        .filter(|n| n.notice_id == other)
        .map(|n| n.about)
        .collect();
    assert_eq!(about, ["lake restarted"]);
}
