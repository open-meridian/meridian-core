//! What a read of the inbox decides, and what it holds for a later read:
//! a notice of a plugin not heard from, one cut by records stamped near
//! it, and one cut by an access built from records older than those the
//! read compares against; and a service account's change at its owner's
//! delegation (the third review of C1 part 3).

use crate::admin::App;
use crate::tickets::tests::{app, at_page, permission, records, ADA, BEN, CY, OPS};
use crate::tickets::*;
use meridian_access::person_access;

use super::{covering, filed, filing, reader, through};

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
    // Ada may see the ticket: she was told of it.
    let on = id.clone();
    let ticket = app
        .tickets
        .blocking(move |store| store.ticket(&on))
        .await
        .unwrap()
        .expect("filed");
    let visible = std::collections::BTreeMap::from([(id.clone(), ticket)]);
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

/// The third review of C1 part 3, F3: the records' stamp is the
/// conductor's answer, from a snapshot up to a second older, and the
/// notice's is the filing dashboard's clock. A notice cut by records
/// stamped just after it, from a snapshot before Cy's grant, is held, not
/// passed for good: his read once the grant is read returns it.
#[tokio::test]
async fn a_notice_cut_by_records_stamped_just_after_it_is_held_not_passed() {
    let elsewhere = app();
    let id = filed(&elsewhere, &at_page(BEN), filing("Slow page", "", OPS)).await;
    let ticket = elsewhere
        .tickets
        .blocking(move |store| store.ticket(&id))
        .await
        .unwrap()
        .expect("filed");
    let here = app();
    let now = here.clock.now_ns();
    let told = Notice {
        notice_id: "01F3CY0000000000000000000A".into(),
        subject: CY.into(),
        ticket_id: ticket.ticket_id.clone(),
        kind: "filed".into(),
        author: ticket.filed_by.clone(),
        changed_ns: now,
        read: false,
    };
    // Stamped half a second after the filing, from a snapshot before the
    // grant.
    let mut before = records();
    before.read_at_ns = now + 500_000_000;
    here.records.store(before.clone(), now);
    let kept = ticket.clone();
    here.tickets
        .blocking(move |store| store.insert(&kept, &[told]).map(|_| ()))
        .await
        .unwrap();
    let cy = |records: &meridian_domain::v1::AccessRecords| Reader {
        subject: CY.into(),
        access: person_access(records, CY, &[]),
        through_delegation: false,
    };
    assert!(read_inbox(&here, &before, &cy(&before), "")
        .await
        .unwrap()
        .tickets
        .is_empty());
    let mut granted = records();
    granted
        .permissions
        .push(permission("P-6", "UG-cy", "AcG-A", "AG-ops-read"));
    granted.read_at_ns = now + 2_000_000_000;
    here.records.store(granted.clone(), now);
    let read = read_inbox(&here, &granted, &cy(&granted), "")
        .await
        .unwrap()
        .tickets;
    assert_eq!(
        read.iter()
            .map(|(notice, _)| notice.ticket_id.as_str())
            .collect::<Vec<_>>(),
        [ticket.ticket_id.as_str()],
        "a notice cut by records stamped just after it was passed for good"
    );
}

/// The third review of C1 part 3, F4: the access a read judges by is the
/// one built from the records it compares against. Cy's access was built
/// from records read before his grant and before the notice; the replica
/// has read later ones since. The notice his access cuts is held, not
/// passed for good against the later records' stamp.
#[tokio::test]
async fn a_notice_cut_by_an_access_older_than_the_records_is_held_not_passed() {
    let elsewhere = app();
    let id = filed(&elsewhere, &at_page(BEN), filing("Slow page", "", OPS)).await;
    let ticket = elsewhere
        .tickets
        .blocking(move |store| store.ticket(&id))
        .await
        .unwrap()
        .expect("filed");
    let here = app();
    let now = here.clock.now_ns();
    let told = Notice {
        notice_id: "01F4CY0000000000000000000A".into(),
        subject: CY.into(),
        ticket_id: ticket.ticket_id.clone(),
        kind: "filed".into(),
        author: ticket.filed_by.clone(),
        changed_ns: now,
        read: false,
    };
    let mut before = records();
    before.read_at_ns = now - 100_000_000_000;
    let mut granted = records();
    granted
        .permissions
        .push(permission("P-6", "UG-cy", "AcG-A", "AG-ops-read"));
    granted.read_at_ns = now + 100_000_000_000;
    // The replica holds the later records; the reader's access is the
    // earlier.
    here.records.store(granted.clone(), now);
    let kept = ticket.clone();
    here.tickets
        .blocking(move |store| store.insert(&kept, &[told]).map(|_| ()))
        .await
        .unwrap();
    let cy = |records: &meridian_domain::v1::AccessRecords| Reader {
        subject: CY.into(),
        access: person_access(records, CY, &[]),
        through_delegation: false,
    };
    assert!(read_inbox(&here, &before, &cy(&before), "")
        .await
        .unwrap()
        .tickets
        .is_empty());
    let read = read_inbox(&here, &granted, &cy(&granted), "")
        .await
        .unwrap()
        .tickets;
    assert_eq!(
        read.iter()
            .map(|(notice, _)| notice.ticket_id.as_str())
            .collect::<Vec<_>>(),
        [ticket.ticket_id.as_str()],
        "a notice cut by an access older than the records compared was passed for good"
    );
}

/// F3's other side: a notice stamped by a filer whose clock is ahead holds
/// the reader's place only until records stamped past it by the margin are
/// read; then it is decided and passed.
#[tokio::test]
async fn a_notice_stamped_ahead_holds_only_until_records_stamped_past_it_are_read() {
    let app = app();
    let id = filed(&app, &at_page(BEN), filing("Slow page", "", OPS)).await;
    let ticket = app
        .tickets
        .blocking(move |store| store.ticket(&id))
        .await
        .unwrap()
        .expect("filed");
    let now = app.clock.now_ns();
    // Cy may not see it; the filer's clock was a minute ahead.
    let told = || {
        crate::tickets::store::InboxNotice::Ticket(Notice {
            notice_id: "01F3B00000000000000000000A".into(),
            subject: CY.into(),
            ticket_id: ticket.ticket_id.clone(),
            kind: "filed".into(),
            author: ticket.filed_by.clone(),
            changed_ns: now + 60_000_000_000,
            read: false,
        })
    };
    let none = std::collections::BTreeMap::new();
    let mut records = records();
    records.read_at_ns = now + 30_000_000_000;
    let cy = Reader {
        subject: CY.into(),
        access: person_access(&records, CY, &[]),
        through_delegation: false,
    };
    let (_, decided) = inbox::shown(&app, &records, &cy, "", vec![told()], &none).await;
    assert_eq!(decided, 0, "held while records stamped near it are read");
    records.read_at_ns = now + 60_000_000_000 + inbox::STAMPS_APART_NS + 1;
    let (read, decided) = inbox::shown(&app, &records, &cy, "", vec![told()], &none).await;
    assert_eq!(
        decided, 1,
        "still held once records stamped past it are read"
    );
    assert!(read.tickets.is_empty());
}

/// The third review of C1 part 3, F12: through a delegation, a service
/// account's prepared change is shown to its owner only where the
/// delegation's access reaches it (section 5.7). Ada owns a service account
/// that prepared a change on ops-1; her agent's delegation covers
/// custody-1 alone, and is not shown it.
#[tokio::test]
async fn a_delegation_is_not_shown_its_owners_service_accounts_change_it_does_not_reach() {
    use crate::service_accounts::store::ServiceAccount;
    let app = app();
    let account = "SA-01JAD000000000000000000F";
    app.service_accounts
        .store()
        .put(
            &ServiceAccount {
                service_account_id: account.into(),
                name: "Breaks".into(),
                owner_subject: ADA.into(),
                ..ServiceAccount::default()
            },
            &[],
            &[],
        )
        .unwrap();
    app.service_accounts.accounts().await.unwrap();
    assert_eq!(app.service_accounts.owner_of(account).as_deref(), Some(ADA));
    let records = records_knowing(&app, &[OPS, "custody-1"], 120_000_000_000);
    let notice = a_prepared_change_and_its_notice(
        &app,
        "PC-01JAD000000000000000000012",
        account,
        "",
        meridian_pb::v1::PreparedCallState::Prepared,
        ADA,
        "prepared",
    );
    let none = std::collections::BTreeMap::new();
    let ada = through(ADA, &covering("custody-1", "read", &["AcG-A"]));
    let (read, decided) = inbox::shown(
        &app,
        &records,
        &ada.reader(),
        &ada.author.delegation_id,
        vec![notice],
        &none,
    )
    .await;
    assert!(
        read.prepared.is_empty(),
        "a delegation was shown a change its access does not reach: {:?}",
        read.prepared
    );
    assert_eq!(decided, 1);
}

/// The fourth review of C1 part 3, G5: past the grace, a notice of a
/// plugin not heard is shown to one told of it only where their access as
/// it stands holds anything on the plugin, at the person's pages as through
/// a delegation (section 5.3, access as it stands; N2). Ada was told of
/// Ben's change on ops-1, and her permission on it was removed since.
#[tokio::test]
async fn a_notice_of_a_plugin_not_heard_is_not_shown_past_the_grace_to_one_holding_nothing_on_it() {
    let app = app();
    let mut records = records_knowing(&app, &[OPS, "custody-1"], 120_000_000_000);
    records
        .permissions
        .retain(|held| held.permission_id != "P-1");
    let ada = Reader {
        subject: ADA.into(),
        access: person_access(&records, ADA, &[]),
        through_delegation: false,
    };
    let notice = a_prepared_change_and_its_notice(
        &app,
        "PC-01JAD000000000000000000013",
        BEN,
        "DLG-ben",
        meridian_pb::v1::PreparedCallState::Lapsed,
        ADA,
        "lapsed",
    );
    let none = std::collections::BTreeMap::new();
    let (read, decided) = inbox::shown(&app, &records, &ada, "", vec![notice], &none).await;
    assert!(
        read.prepared.is_empty(),
        "one holding nothing on the plugin was shown its change past the grace: {:?}",
        read.prepared
    );
    assert_eq!(decided, 1);
}

/// The fourth review of C1 part 3, G1: a notice cut by the delegation's own
/// scope is passed at once, as no later records can show it there, and
/// does not hold the notices behind it for the margin. Cy's agent's
/// delegation covers custody-1 alone; ops-1's latency episode is told to
/// him at t and a change on custody-1 prepared through the delegation at
/// t + 1 s, and the records are stamped t + 5 s: the change comes back now.
#[tokio::test]
async fn a_notice_beyond_a_delegations_own_scope_holds_nothing_behind_it() {
    use crate::delegation::{Grant, Registration};
    use crate::prepared::store::{Kept, PreparedNotice, Step, StepKind};
    let app = app();
    let now = app.clock.now_ns();
    let covers = covering("custody-1", "write", &["AcG-A"]);
    let client = app
        .delegations
        .register(
            Registration {
                name: "Claude".into(),
                redirect_uris: vec!["http://127.0.0.1:53682/callback".into()],
                software_id: String::new(),
            },
            now,
        )
        .await
        .unwrap()
        .unwrap();
    let delegation = app
        .delegations
        .grant(
            Grant {
                subject: CY.into(),
                display_name: "Cy Ross".into(),
                client_id: client.client_id,
                covers: covers.clone(),
                directory_groups: vec![],
                expires_at_ns: now + 3_600_000_000_000,
            },
            now,
        )
        .await
        .unwrap();
    let episode = crate::tickets::store::InboxNotice::Episode(crate::latency::notices::Notice {
        notice_id: "01G1EPISODE000000000000000".into(),
        subject: CY.into(),
        plugin_instance_id: OPS.into(),
        kind: "latency_breached".into(),
        about: "ops-1's fills".into(),
        changed_ns: now,
    });
    let kept = Kept {
        prepared_call_id: "PC-01JAD000000000000000000014".into(),
        tool_name: "custody-1__set_instruction".into(),
        instance: "custody-1".into(),
        arguments_json: "{}".into(),
        preparer_subject: CY.into(),
        preparer_name: "Cy Ross".into(),
        through_delegation: delegation.id.clone(),
        client_name: "Claude".into(),
        state: meridian_pb::v1::PreparedCallState::Prepared as i32,
        prepared_at_ns: now + 1_000_000_000,
        ..Kept::default()
    };
    let step = Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: StepKind::Prepared,
        by_subject: CY.into(),
        through_delegation: delegation.id.clone(),
        client_name: "Claude".into(),
        at_ns: now + 1_000_000_000,
        note: String::new(),
    };
    app.prepared.store().insert(&kept, &step, &[]).unwrap();
    let prepared = crate::tickets::store::InboxNotice::Prepared(PreparedNotice {
        notice_id: "01G1PREPARED00000000000000".into(),
        subject: CY.into(),
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: "prepared".into(),
        by_subject: CY.into(),
        by_name: "Cy Ross".into(),
        through_delegation: delegation.id.clone(),
        client_name: "Claude".into(),
        changed_ns: now + 1_000_000_000,
        read: false,
    });
    let records = records_knowing(&app, &[OPS, "custody-1"], 5_000_000_000);
    let cy = through(CY, &covers);
    let none = std::collections::BTreeMap::new();
    let (read, decided) = inbox::shown(
        &app,
        &records,
        &cy.reader(),
        &delegation.id,
        vec![episode, prepared],
        &none,
    )
    .await;
    assert_eq!(
        read.prepared
            .iter()
            .map(|notice| notice.prepared_call_id.as_str())
            .collect::<Vec<_>>(),
        [kept.prepared_call_id.as_str()],
        "a notice beyond the delegation's own scope held the one behind it for the margin"
    );
    assert_eq!(decided, 2);
}
