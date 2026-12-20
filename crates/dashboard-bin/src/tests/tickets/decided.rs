//! What a read of the inbox decides, and what it holds for a later read:
//! a notice of a plugin not heard from, one cut by records stamped near
//! it, and one cut by an access built from records older than those the
//! read compares against (the third review of C1 part 3).

use crate::admin::App;
use crate::tickets::tests::{app, at_page, records, ADA, BEN, OPS};
use crate::tickets::*;

use super::{filed, filing, reader};

/// A change Ben's agent prepared on ops-1's `confirm_break`, kept in
/// `state`, and a notice of it to `subject` saying `kind`.
fn a_prepared_change_and_its_notice(
    app: &App,
    id: &str,
    preparer: &str,
    through: &str,
    state: meridian_pb::v1::PreparedCallState,
    subject: &str,
    kind: &str,
) -> crate::tickets::store::InboxNotice {
    use crate::prepared::store::{Kept, PreparedNotice, Step, StepKind};
    let kept = Kept {
        prepared_call_id: id.into(),
        tool_name: "ops-1__confirm_break".into(),
        instance: OPS.into(),
        arguments_json: "{}".into(),
        preparer_subject: preparer.into(),
        preparer_name: "Ben Ito".into(),
        through_delegation: through.into(),
        client_name: "Claude".into(),
        state: state as i32,
        prepared_at_ns: 1,
        ..Kept::default()
    };
    let step = Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: StepKind::Prepared,
        by_subject: preparer.into(),
        through_delegation: through.into(),
        client_name: "Claude".into(),
        at_ns: 1,
        note: String::new(),
    };
    app.prepared.store().insert(&kept, &step, &[]).unwrap();
    crate::tickets::store::InboxNotice::Prepared(PreparedNotice {
        notice_id: format!("01P{kind}"),
        subject: subject.into(),
        prepared_call_id: id.into(),
        kind: kind.into(),
        by_subject: preparer.into(),
        by_name: "Ben Ito".into(),
        through_delegation: through.into(),
        client_name: "Claude".into(),
        changed_ns: 1,
        read: false,
    })
}

/// The records, each plugin named known to the conductor, read `ahead` past
/// now.
fn records_knowing(app: &App, plugins: &[&str], ahead: i64) -> meridian_domain::v1::AccessRecords {
    let mut records = records();
    records.read_at_ns = app.clock.now_ns() + ahead;
    records.known_plugins = plugins
        .iter()
        .map(|instance| meridian_domain::v1::KnownPluginRoles {
            plugin_instance_id: instance.to_string(),
            roles: vec![],
        })
        .collect();
    records
}

/// The third review of C1 part 3, F1: a prepared change's notice on a
/// plugin this replica has not heard from -- removed, or not reporting
/// since the replica started -- holds the reader's place only while the
/// plugin may yet be heard. Past the grace after start, it is decided with
/// what is known, and a ticket's notice behind it is read, not left to be
/// swept unread.
#[tokio::test]
async fn a_notice_of_a_plugin_not_heard_holds_no_ticket_past_the_grace() {
    let app = app();
    let id = filed(&app, &at_page(BEN), filing("Slow page", "", OPS)).await;
    let told = app
        .tickets
        .blocking(|store| store.notices(ADA, 0, 50))
        .await
        .unwrap();
    assert_eq!(told.len(), 1, "Ada was told of the filing");
    let records = records_knowing(&app, &[OPS, "custody-1"], 120_000_000_000);
    let mut notices = vec![a_prepared_change_and_its_notice(
        &app,
        "PC-01JAD000000000000000000003",
        BEN,
        "DLG-ben",
        meridian_pb::v1::PreparedCallState::Lapsed,
        ADA,
        "lapsed",
    )];
    notices.extend(told.into_iter().map(|(_, notice)| notice));
    let visible = app.tickets.visible_by_id(&reader(ADA)).await.unwrap();
    let (inbox, decided) = inbox::shown(&app, &records, &reader(ADA), "", notices, &visible).await;
    assert_eq!(
        inbox
            .tickets
            .iter()
            .map(|(notice, _)| notice.ticket_id.as_str())
            .collect::<Vec<_>>(),
        [id.as_str()],
        "a ticket's notice was held behind a notice of a plugin not heard, past the grace"
    );
    assert_eq!(decided, 2);
}

/// F1's other two cases: within the grace after the replica began hearing,
/// a notice of a plugin the conductor knows and this replica has not heard
/// from holds the place, as it may yet report; a plugin the conductor no
/// longer knows is decided at once, as nothing will be heard from it.
#[tokio::test]
async fn a_notice_of_a_plugin_not_heard_holds_within_the_grace_and_not_once_it_is_gone() {
    use crate::tickets::tests::app_started_now;
    let app = app_started_now();
    let lapsed = |app: &App, id: &str| {
        a_prepared_change_and_its_notice(
            app,
            id,
            BEN,
            "DLG-ben",
            meridian_pb::v1::PreparedCallState::Lapsed,
            ADA,
            "lapsed",
        )
    };
    let none = std::collections::BTreeMap::new();
    let knowing = records_knowing(&app, &[OPS, "custody-1"], 120_000_000_000);
    let (inbox, decided) = inbox::shown(
        &app,
        &knowing,
        &reader(ADA),
        "",
        vec![lapsed(&app, "PC-01JAD000000000000000000004")],
        &none,
    )
    .await;
    assert_eq!(decided, 0, "a plugin that may yet report was decided");
    assert!(inbox.prepared.is_empty());
    let gone = records_knowing(&app, &["custody-1"], 120_000_000_000);
    let (inbox, decided) = inbox::shown(
        &app,
        &gone,
        &reader(ADA),
        "",
        vec![lapsed(&app, "PC-01JAD000000000000000000005")],
        &none,
    )
    .await;
    assert_eq!(
        decided, 1,
        "a plugin the conductor no longer knows was held"
    );
    assert_eq!(
        inbox.prepared.len(),
        1,
        "one told of the change was not shown it"
    );
}
