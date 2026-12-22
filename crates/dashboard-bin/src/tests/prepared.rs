//! The prepared change's own rules, without a deployment.

use serde_json::json;

use crate::prepared::store::{Kept, PreparedStore, Step, StepKind};
use crate::prepared::*;
use meridian_pb::v1::PreparedCallState;

#[test]
fn a_prepared_calls_id_is_pc_and_a_ulid() {
    assert!(is_prepared_call_id("PC-01JAC2Q4M7K00000000000001"));
    for not in [
        "",
        "PC-",
        "TK-01JAC2Q4M7K00000000000001",
        "PC-01jac2q4m7k00000000000001",
    ] {
        assert!(!is_prepared_call_id(not), "{not:?}");
    }
    let prepared = Prepared::default();
    let one = prepared.ulid(1_791_504_000_000_000_000);
    let two = prepared.ulid(1_791_504_000_000_000_000);
    assert!(one < two, "minted in order within a millisecond");
    assert!(is_prepared_call_id(&format!("PC-{one}")));
}

#[test]
fn the_accounts_an_input_names_are_read_at_their_paths() {
    let arguments = json!({
        "account_id": "ACC-1",
        "positions": [{"account_id": "ACC-2"}, {"account_id": "ACC-1"}, {"other": 1}],
    });
    assert_eq!(
        values_at(
            &arguments,
            &["account_id".into(), "positions[].account_id".into()]
        ),
        vec!["ACC-1".to_string(), "ACC-2".to_string()]
    );
    assert!(values_at(&arguments, &["missing".into()]).is_empty());
}

#[test]
fn a_made_record_is_the_prepared_one_when_every_field_it_names_says_the_same() {
    let prepared = json!({"days": 30, "role": "custody", "positions": [{"q": "1.5"}]});
    assert!(same_record(
        &prepared,
        &json!({"days": "30", "role": "custody", "positions": [{"q": "1.5"}], "csrf": "x"})
    ));
    assert!(!same_record(
        &prepared,
        &json!({"days": 31, "role": "custody", "positions": [{"q": "1.5"}]})
    ));
    assert!(!same_record(
        &prepared,
        &json!({"days": 30, "role": "custody", "positions": []})
    ));
}

#[test]
fn a_store_settles_once_and_keeps_each_step() {
    let store = store::InMemory::default();
    let kept = Kept {
        prepared_call_id: "PC-01JAC2Q4M7K000000000000001".into(),
        tool_name: "dashboard__set_hold".into(),
        state: PreparedCallState::Prepared as i32,
        prepared_at_ns: 1,
        ..Kept::default()
    };
    let step = |kind| Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind,
        by_subject: "ada".into(),
        through_delegation: String::new(),
        client_name: String::new(),
        at_ns: 2,
        note: String::new(),
    };
    store.insert(&kept, &step(StepKind::Prepared), &[]).unwrap();
    assert!(store
        .transition(
            &kept.prepared_call_id,
            &store::PENDING,
            PreparedCallState::Made as i32,
            &step(StepKind::Made),
            &[],
            None
        )
        .unwrap());
    // The first who settles it settles it for all.
    assert!(!store
        .transition(
            &kept.prepared_call_id,
            &store::PENDING,
            PreparedCallState::Discarded as i32,
            &step(StepKind::Discarded),
            &[],
            None
        )
        .unwrap());
    let steps = store.steps(&kept.prepared_call_id).unwrap();
    assert_eq!(
        steps.iter().map(|s| s.kind).collect::<Vec<_>>(),
        vec![StepKind::Prepared, StepKind::Made]
    );
    assert_eq!(
        store
            .get(&kept.prepared_call_id)
            .unwrap()
            .unwrap()
            .settled_at_ns,
        Some(2)
    );
    assert!(store.pending().unwrap().is_empty());
    // Swept 90 days after it settles.
    assert_eq!(store.sweep(3).unwrap(), 1);
    assert!(store.get(&kept.prepared_call_id).unwrap().is_none());
}

/// Review-core-3d F5: a settle is dated when it settles, by the clock read
/// at the settle, not by the time its caller read before the act. A slow
/// act -- a plugin's, minutes long -- is not dated back past migration 17's
/// skew allowance (five minutes), which the database refuses.
#[tokio::test]
async fn a_settle_is_dated_when_it_settles_not_when_its_act_began() {
    let app = crate::tickets::tests::app();
    let kept = Kept {
        prepared_call_id: "PC-01JAC2Q4M7K000000000000001".into(),
        tool_name: "dashboard__set_hold".into(),
        preparer_subject: "local|ada".into(),
        state: PreparedCallState::Prepared as i32,
        prepared_at_ns: 1,
        ..Kept::default()
    };
    let prepared = Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: StepKind::Prepared,
        by_subject: "local|ada".into(),
        through_delegation: String::new(),
        client_name: String::new(),
        at_ns: 1,
        note: String::new(),
    };
    app.prepared.store().insert(&kept, &prepared, &[]).unwrap();
    let before = app.clock.now_ns();
    let began = before - 6 * 60 * 1_000_000_000;
    let ada = person_caller("local|ada", "Ada", &[]);
    assert!(app
        .prepared
        .settle(
            &app,
            &kept,
            PreparedCallState::Made,
            StepKind::Made,
            &ada,
            "",
            began
        )
        .await
        .unwrap());
    let settled = app
        .prepared
        .get(&kept.prepared_call_id)
        .await
        .unwrap()
        .unwrap()
        .settled_at_ns
        .unwrap();
    assert!(
        settled >= before,
        "settled at {settled}: the act began at {began}, the settle at or after {before}"
    );
    let steps = app.prepared.steps(&kept.prepared_call_id).await.unwrap();
    assert_eq!(steps.last().map(|step| step.at_ns), Some(settled));
}

/// The prepared change's pages and the Agents tab, each against the tool
/// that reaches it or its ruled exception (the plan's "parity check", grown
/// at v20): nothing lands page-only.
pub const PARITY: &[(&str, &str)] = &[
    ("/inbox/prepared", "read_inbox list_prepared read_prepared"),
    ("/prepared/{id}", "read_prepared"),
    ("/prepared/{id}/make", "make_prepared"),
    ("/prepared/{id}/discard", "discard_prepared"),
    ("/prepared/{id}/share", "share_prepared"),
    ("/prepared/{id}/withdraw", "withdraw_prepared"),
    (
        "/admin/agents",
        "list_prepared read_plugin_access; exception: a level and a gate are set at the page only (ruled 2026-10-10)",
    ),
    (
        "/admin/agents/lapse",
        "list_prepared; exception: the lapse period is set at the page only (the plan's Q18)",
    ),
];

fn routes(source: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = source;
    while let Some(at) = rest.find(".route(") {
        rest = &rest[at + ".route(".len()..];
        if let Some(quoted) = rest.trim_start().strip_prefix('"') {
            if let Some(end) = quoted.find('"') {
                found.push(quoted[..end].to_string());
            }
        }
    }
    found
}

#[test]
fn every_prepared_page_and_the_agents_tab_names_its_tool_or_its_exception() {
    let tools: Vec<&str> = crate::tools::prepared::SPECS
        .iter()
        .chain(crate::tools::plugin_area::SPECS)
        .chain(crate::tools::tickets::SPECS)
        .map(|spec| spec.name)
        .collect();
    let mut drawn = routes(include_str!(
        "../../../dashboard-admin/src/prepared/pages.rs"
    ));
    drawn.extend(
        routes(include_str!("../../../dashboard-admin/src/admin.rs"))
            .into_iter()
            .filter(|path| path.starts_with("/admin/agents")),
    );
    assert!(drawn.len() >= 8, "{drawn:?}");
    for path in drawn {
        let (_, by) = PARITY
            .iter()
            .find(|(key, _)| *key == path)
            .unwrap_or_else(|| panic!("{path} is drawn and names no tool, nor a ruled exception"));
        let named = by.split([' ', ';']).any(|word| tools.contains(&word));
        assert!(named, "{path}: {by}");
    }
    for spec in crate::tools::prepared::SPECS {
        assert!(
            PARITY
                .iter()
                .any(|(_, by)| by.split([' ', ';']).any(|w| w == spec.name))
                || spec.name == "prepare_call",
            "{} reaches no page PARITY names",
            spec.name
        );
    }
}

/// A service account sent with its kind unset (the review of v31a-core-1,
/// finding 5): named by its `SA-` ID, its owner beside it. Never a person a
/// plugin acts for, so it reads no prepared change.
#[tokio::test(flavor = "multi_thread")]
async fn a_service_account_sent_with_no_kind_reads_no_prepared_change() {
    use meridian_bus::Stamp;
    use prost::Message as _;
    let sidecar =
        crate::tickets::tests::app_as(crate::tickets::tests::OPS, std::sync::Arc::default());
    serve(std::sync::Arc::clone(&sidecar.admin));
    let asked = sidecar
        .bus
        .call_stamped(
            own::PREPARED_CALL,
            "meridian.v1.ReadPreparedCallRequest",
            meridian_pb::v1::ReadPreparedCallRequest {
                prepared_call_id: "PC-01".into(),
            }
            .encode_to_vec(),
            None,
            None,
            &Stamp {
                acting_for_subject: "SA-01JX0000000000000000000000".into(),
                owner_subject: crate::tickets::tests::ADA.into(),
                ..Stamp::default()
            },
        )
        .await;
    match asked {
        Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => {
            assert!(detail.starts_with("permission_denied"), "{detail}")
        }
        other => panic!("answered: {other:?}"),
    }
}

/// The third review of C1 part 3, F6: a change settled on a replica that
/// cannot tell who may make its act -- its plugin not heard since that
/// replica started -- is told as it settles to whoever was told of it
/// before, not to its preparer alone. Ben's agent prepared a change on
/// ops-1 and Ben shared it with Ada; it is withdrawn through a replica that
/// has not heard from ops-1, and Ada reads that it was withdrawn.
#[tokio::test]
async fn whoever_was_told_of_a_change_is_told_it_settled_where_its_act_is_unknown() {
    use crate::prepared::store::PreparedNotice;
    use crate::tickets::tests::{ADA, BEN, OPS};
    let app = crate::tickets::tests::app();
    let kept = Kept {
        prepared_call_id: "PC-01JAD000000000000000000006".into(),
        tool_name: "ops-1__confirm_break".into(),
        instance: OPS.into(),
        arguments_json: "{}".into(),
        preparer_subject: BEN.into(),
        preparer_name: "Ben Ito".into(),
        through_delegation: "DLG-ben".into(),
        client_name: "Claude".into(),
        state: PreparedCallState::Shared as i32,
        prepared_at_ns: 1,
        ..Kept::default()
    };
    let shared = Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: StepKind::Shared,
        by_subject: BEN.into(),
        through_delegation: String::new(),
        client_name: String::new(),
        at_ns: 1,
        note: String::new(),
    };
    let told: Vec<PreparedNotice> = [BEN, ADA]
        .iter()
        .map(|subject| PreparedNotice {
            notice_id: format!("01SHARED{}", subject.len()),
            subject: subject.to_string(),
            prepared_call_id: kept.prepared_call_id.clone(),
            kind: "shared".into(),
            by_subject: BEN.into(),
            by_name: "Ben Ito".into(),
            through_delegation: String::new(),
            client_name: String::new(),
            changed_ns: 1,
            read: false,
        })
        .collect();
    app.prepared.store().insert(&kept, &shared, &told).unwrap();
    let ben = person_caller(BEN, "Ben Ito", &[]);
    assert!(app
        .prepared
        .settle(
            &app,
            &kept,
            PreparedCallState::Withdrawn,
            StepKind::Withdrawn,
            &ben,
            "",
            app.clock.now_ns()
        )
        .await
        .unwrap());
    let ada: Vec<String> = app
        .prepared
        .store()
        .notices(ADA, 50)
        .unwrap()
        .into_iter()
        .map(|notice| notice.kind)
        .collect();
    assert!(
        ada.iter().any(|kind| kind == "withdrawn"),
        "one told of the sharing was not told it was withdrawn: {ada:?}"
    );
}

/// The prepared changes' store in memory where, as a change is settled,
/// another settling of it commits first: Ben's sharing of it, telling Ada
/// and Cy -- as a second replica's would, between this replica reading
/// whom to tell and its own transaction.
struct SharedMeanwhile {
    inner: store::InMemory,
    sharing: std::sync::Mutex<Option<(Step, Vec<store::PreparedNotice>)>>,
}

impl PreparedStore for SharedMeanwhile {
    fn insert(
        &self,
        kept: &Kept,
        step: &Step,
        notices: &[store::PreparedNotice],
    ) -> Result<(), String> {
        self.inner.insert(kept, step, notices)
    }
    fn get(&self, id: &str) -> Result<Option<Kept>, String> {
        self.inner.get(id)
    }
    fn pending(&self) -> Result<Vec<Kept>, String> {
        self.inner.pending()
    }
    fn by_delegation(&self, delegation: &str, limit: usize) -> Result<Vec<Kept>, String> {
        self.inner.by_delegation(delegation, limit)
    }
    fn by_preparer(&self, subject: &str, limit: usize) -> Result<Vec<Kept>, String> {
        self.inner.by_preparer(subject, limit)
    }
    fn transition(
        &self,
        id: &str,
        from: &[i32],
        to: i32,
        step: &Step,
        notices: &[store::PreparedNotice],
        told: Option<&store::Told>,
    ) -> Result<bool, String> {
        if let Some((shared, sharing)) = self.sharing.lock().unwrap().take() {
            let to_shared = PreparedCallState::Shared as i32;
            assert!(self.inner.transition(
                id,
                &store::PENDING,
                to_shared,
                &shared,
                &sharing,
                None
            )?);
        }
        self.inner.transition(id, from, to, step, notices, told)
    }
    fn note_step(&self, step: &Step) -> Result<(), String> {
        self.inner.note_step(step)
    }
    fn steps(&self, id: &str) -> Result<Vec<Step>, String> {
        self.inner.steps(id)
    }
    fn notices(&self, subject: &str, limit: usize) -> Result<Vec<store::PreparedNotice>, String> {
        self.inner.notices(subject, limit)
    }
    fn mark_notices_read(&self, subject: &str, ids: &[String]) -> Result<usize, String> {
        self.inner.mark_notices_read(subject, ids)
    }
    fn sweep(&self, before_ns: i64) -> Result<usize, String> {
        self.inner.sweep(before_ns)
    }
    fn levels(&self) -> Result<Vec<store::LevelRow>, String> {
        self.inner.levels()
    }
    fn set_level(
        &self,
        act: &str,
        scope: &str,
        row: Option<&store::LevelRow>,
        change: &store::LevelChange,
    ) -> Result<(), String> {
        self.inner.set_level(act, scope, row, change)
    }
    fn level_changes(&self, act: &str) -> Result<Vec<store::LevelChange>, String> {
        self.inner.level_changes(act)
    }
    fn setting(&self, name: &str) -> Result<Option<String>, String> {
        self.inner.setting(name)
    }
    fn set_setting(
        &self,
        name: &str,
        value: &str,
        change: &store::LevelChange,
    ) -> Result<(), String> {
        self.inner.set_setting(name, value, change)
    }
    fn own(
        &self,
        instance: &str,
        subject: &str,
    ) -> Result<std::collections::BTreeMap<String, String>, String> {
        self.inner.own(instance, subject)
    }
    fn set_own(&self, changes: &[store::OwnChange]) -> Result<(), String> {
        self.inner.set_own(changes)
    }
    fn own_changes(&self, subject: &str, instance: &str) -> Result<Vec<store::OwnChange>, String> {
        self.inner.own_changes(subject, instance)
    }
}

/// The fourth review of C1 part 3, G3: whom a change settled where its act
/// is unknown is told is read in the settling's own transaction, once it
/// wins, so a sharing committed after the settling began is not missed.
/// Ben prepared a change on ops-1 through his agent and was told of it; it
/// lapses on a replica that has not heard from ops-1 while Ben's sharing of
/// it with Ada and Cy commits first. Ada and Cy are told it lapsed.
#[tokio::test]
async fn one_told_of_a_change_as_it_settles_is_told_it_settled_where_its_act_is_unknown() {
    use crate::prepared::store::PreparedNotice;
    use crate::tickets::tests::{ADA, BEN, CY, OPS};
    let app = crate::tickets::tests::app();
    let kept = Kept {
        prepared_call_id: "PC-01JAD000000000000000000015".into(),
        tool_name: "ops-1__confirm_break".into(),
        instance: OPS.into(),
        arguments_json: "{}".into(),
        preparer_subject: BEN.into(),
        preparer_name: "Ben Ito".into(),
        through_delegation: "DLG-ben".into(),
        client_name: "Claude".into(),
        state: PreparedCallState::Prepared as i32,
        prepared_at_ns: 1,
        ..Kept::default()
    };
    let step = |kind| Step {
        prepared_call_id: kept.prepared_call_id.clone(),
        kind,
        by_subject: BEN.into(),
        through_delegation: String::new(),
        client_name: String::new(),
        at_ns: 1,
        note: String::new(),
    };
    let notice = |subject: &str, kind: &str| PreparedNotice {
        notice_id: format!("01G3{kind}{}", subject.len()),
        subject: subject.to_string(),
        prepared_call_id: kept.prepared_call_id.clone(),
        kind: kind.into(),
        by_subject: BEN.into(),
        by_name: "Ben Ito".into(),
        through_delegation: String::new(),
        client_name: String::new(),
        changed_ns: 1,
        read: false,
    };
    let store = SharedMeanwhile {
        inner: store::InMemory::default(),
        sharing: std::sync::Mutex::new(Some((
            step(StepKind::Shared),
            vec![notice(ADA, "shared"), notice(CY, "shared")],
        ))),
    };
    store
        .insert(&kept, &step(StepKind::Prepared), &[notice(BEN, "prepared")])
        .unwrap();
    let prepared = Prepared::keeping(std::sync::Arc::new(store));
    let lapser = person_caller("", "the dashboard", &[]);
    assert!(prepared
        .settle(
            &app,
            &kept,
            PreparedCallState::Lapsed,
            StepKind::Lapsed,
            &lapser,
            "past the lapse period of 7 days",
            app.clock.now_ns()
        )
        .await
        .unwrap());
    for subject in [ADA, CY] {
        let kinds: Vec<String> = prepared
            .store()
            .notices(subject, 50)
            .unwrap()
            .into_iter()
            .map(|notice| notice.kind)
            .collect();
        assert!(
            kinds.iter().any(|kind| kind == "lapsed"),
            "{subject}, told of the change as it settled, was not told it lapsed: {kinds:?}"
        );
    }
}
