//! A prepared change settling where its act is unknown tells whoever was
//! told of it, read in the settling's own step (the fourth review of C1
//! part 3, G3).

use meridian_dashboard_bin::prepared::store::{
    self, PreparedNotice, PreparedStore as _, Step, StepKind,
};
use meridian_pb::v1::PreparedCallState;

use super::{database_now_ns, migrated, prepared_notice};

/// A notice of the change, as `told` gives one.
fn lapsed(told: &[String]) -> Vec<PreparedNotice> {
    told.iter()
        .map(|subject| PreparedNotice {
            notice_id: format!("01L{subject}"),
            subject: subject.clone(),
            prepared_call_id: "PC-01".into(),
            kind: "lapsed".into(),
            by_subject: String::new(),
            by_name: "the dashboard".into(),
            through_delegation: String::new(),
            client_name: String::new(),
            changed_ns: 9,
            read: false,
        })
        .collect()
}

/// One told of the change by a sharing committed while the settle waits for
/// its row is told it settled: whoever was told is read once the row is
/// held, not before.
#[test]
fn one_told_while_a_settle_waits_for_the_row_is_told_it_settled() {
    let (url, database) = migrated("told_as_it_settles");
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    // Settled at the database's own time: it refuses one said to be long
    // before (migration 17).
    let now = database_now_ns(&mut raw);
    raw.execute(
        "INSERT INTO dashboard_prepared_call
             (prepared_call_id, tool_name, arguments_json, preparer_subject, state, prepared_at_ns)
         VALUES ('PC-01', 'dashboard__set_hold', '{}', 'local|ben', 1, 1)",
        &[],
    )
    .unwrap();
    prepared_notice(&mut raw, "01A", "local|ben", 1);
    // A sharing in flight: the row held, shared, its notice written, not
    // committed.
    let mut sharing = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut tx = sharing.transaction().unwrap();
    tx.execute(
        "UPDATE dashboard_prepared_call SET state = 2 WHERE prepared_call_id = 'PC-01'",
        &[],
    )
    .unwrap();
    let mine: i32 = tx.query_one("SELECT pg_backend_pid()", &[]).unwrap().get(0);
    tx.batch_execute("SELECT set_config('meridian.inbox_every_kind', 'on', true)")
        .unwrap();
    tx.execute(
        "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, prepared_call_id, kind,
             author_provenance, author_subject, author_person, changed_ns, read)
         VALUES ('01B', 'local|ada', NULL, 'PC-01', 'shared', 'person', 'local|ben', 'Ben', 2,
                 false)",
        &[],
    )
    .unwrap();
    let settling = std::thread::spawn(move || {
        let store = store::InPostgres::on(database);
        let step = Step {
            prepared_call_id: "PC-01".into(),
            kind: StepKind::Lapsed,
            by_subject: String::new(),
            through_delegation: String::new(),
            client_name: String::new(),
            at_ns: now,
            note: String::new(),
        };
        let told = lapsed;
        let settled = store.transition(
            "PC-01",
            &store::PENDING,
            PreparedCallState::Lapsed as i32,
            &step,
            &[],
            Some(&told),
        );
        (store, settled)
    });
    // Until the settle waits on the sharing.
    let mut watch = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while watch
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            &[&mine],
        )
        .unwrap()
        .get::<_, i64>(0)
        == 0
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the settle never waited for the sharing"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    tx.commit().unwrap();
    let (store, settled) = settling.join().unwrap();
    assert_eq!(settled, Ok(true), "the shared change settled");
    for subject in ["local|ada", "local|ben"] {
        let kinds: Vec<String> = store
            .notices(subject, 10)
            .unwrap()
            .into_iter()
            .map(|notice| notice.kind)
            .collect();
        assert!(
            kinds.iter().any(|kind| kind == "lapsed"),
            "{subject}, told of the change, was not told it lapsed: {kinds:?}"
        );
    }
}
