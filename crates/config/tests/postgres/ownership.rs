//! The ownership record's one raise function (spec M2 2.2, 3.2; the restore
//! orchestrator 5.1): `ownership_raise_generation(cause, restore_id,
//! expected, floor)`, in the conductor's database. Every raise, a restore's and a new control
//! timeline's (M2 6.4), takes this one path.

use super::*;

fn client(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// A raise from the generation the record holds now, as a caller that has
/// just read it.
fn raise(
    client: &mut postgres::Client,
    cause: &str,
    restore_id: Option<&str>,
    floor: i64,
) -> Result<i32, String> {
    let read = i64::from(generation(client).0);
    raise_from(client, cause, restore_id, read, floor)
}

/// A raise from the generation `read`, as the caller read it.
fn raise_from(
    client: &mut postgres::Client,
    cause: &str,
    restore_id: Option<&str>,
    read: i64,
    floor: i64,
) -> Result<i32, String> {
    client
        .query_one(
            "SELECT ownership_raise_generation($1, $2, $3, $4)",
            &[&cause, &restore_id, &read, &floor],
        )
        .map(|row| row.get(0))
        .map_err(|failed| {
            failed
                .as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| failed.to_string())
        })
}

/// The generation row: the value, and the newest restore's generation and ID.
fn generation(client: &mut postgres::Client) -> (i32, Option<i32>, Option<String>) {
    let row = client
        .query_one(
            "SELECT generation, last_restore_generation, last_restore_id FROM ownership_generation",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2))
}

/// Every change row, in its order: sequence, what, was, became, cause,
/// restore ID, and whether it names the login that made it.
type ChangeRow = (
    i64,
    String,
    Option<String>,
    String,
    String,
    Option<String>,
    bool,
);

fn changes(client: &mut postgres::Client) -> Vec<ChangeRow> {
    client
        .query(
            "SELECT sequence, what, was, became, cause, restore_id, who = session_user
               FROM ownership_change ORDER BY sequence",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .collect()
}

/// Seats and shards held, each with its epoch from the record's one
/// sequence, as a take writes them (M2 2.3).
fn held_everywhere(client: &mut postgres::Client) {
    client
        .batch_execute(
            "INSERT INTO ownership_seat (store, writer_group, holder, epoch, taken_at, why)
             VALUES ('book', 0, 'book-0', nextval('ownership_epoch'), now(), 'start'),
                    ('book', 1, 'book-1', nextval('ownership_epoch'), now(), 'start'),
                    ('instrument', 0, 'instrument-0', nextval('ownership_epoch'), now(), 'start');
             INSERT INTO ownership_shard (instance, shard, holder, epoch, taken_at, why)
             VALUES ('desk', 0, 'desk-0', nextval('ownership_epoch'), now(), 'start'),
                    ('desk', 1, 'desk-1', nextval('ownership_epoch'), now(), 'start');",
        )
        .unwrap();
}

fn holders(client: &mut postgres::Client) -> i64 {
    client
        .query_one(
            "SELECT (SELECT count(*) FROM ownership_seat WHERE holder IS NOT NULL)
                  + (SELECT count(*) FROM ownership_shard WHERE holder IS NOT NULL)",
            &[],
        )
        .unwrap()
        .get(0)
}

fn epochs(client: &mut postgres::Client) -> Vec<i64> {
    client
        .query(
            "SELECT epoch FROM ownership_seat UNION ALL SELECT epoch FROM ownership_shard ORDER BY 1",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}

#[test]
fn a_restores_raise_sets_the_generation_clears_every_holder_and_names_its_cause() {
    let (url, _store) = store_at("own_restore");
    let mut client = client(&url);
    assert_eq!(
        generation(&mut client),
        (1, None, None),
        "the record starts at 1"
    );
    held_everywhere(&mut client);
    let before = epochs(&mut client);
    assert_eq!(
        before,
        vec![1, 2, 3, 4, 5],
        "one sequence mints every epoch, from 1"
    );

    assert_eq!(raise(&mut client, "restore", Some("RST-1"), 4), Ok(4));

    assert_eq!(generation(&mut client), (4, Some(4), Some("RST-1".into())));
    assert_eq!(holders(&mut client), 0, "a raise leaves no holder");
    assert_eq!(
        epochs(&mut client),
        before,
        "a raise mints no epoch and keeps each row's"
    );
    assert_eq!(
        changes(&mut client),
        vec![(
            1,
            "generation".into(),
            Some("1".into()),
            "4".into(),
            "restore".into(),
            Some("RST-1".into()),
            true
        )],
        "one change row, naming the cause, the restore and the login"
    );
}

#[test]
fn a_new_timelines_raise_leaves_the_last_restore_as_it_was() {
    let (url, _store) = store_at("own_timeline");
    let mut client = client(&url);
    assert_eq!(raise(&mut client, "restore", Some("RST-1"), 2), Ok(2));
    held_everywhere(&mut client);

    assert_eq!(raise(&mut client, "control-timeline", None, 3), Ok(3));

    assert_eq!(generation(&mut client), (3, Some(2), Some("RST-1".into())));
    assert_eq!(holders(&mut client), 0, "a raise leaves no holder");
    let changes = changes(&mut client);
    assert_eq!(
        changes.iter().map(|c| c.0).collect::<Vec<_>>(),
        vec![1, 2],
        "the change rows' sequence has no gap"
    );
    assert_eq!(
        changes[1],
        (
            2,
            "generation".into(),
            Some("2".into()),
            "3".into(),
            "control-timeline".into(),
            None,
            true
        )
    );
}

#[test]
fn a_raise_not_above_the_record_is_refused_and_changes_nothing() {
    let (url, _store) = store_at("own_not_above");
    let mut client = client(&url);
    assert_eq!(raise(&mut client, "restore", Some("RST-1"), 5), Ok(5));
    held_everywhere(&mut client);

    for floor in [5, 4] {
        let refused = raise(&mut client, "control-timeline", None, floor).unwrap_err();
        assert!(
            refused.contains(&format!(
                "generation {floor} is not above the record's generation 5"
            )),
            "{refused}"
        );
    }
    let refused = raise(&mut client, "control-timeline", None, 0).unwrap_err();
    assert!(
        refused.contains("0 means absent and is never minted"),
        "{refused}"
    );
    let refused = raise(&mut client, "control-timeline", None, -1).unwrap_err();
    assert!(
        refused.contains("0 means absent and is never minted"),
        "{refused}"
    );

    assert_eq!(generation(&mut client), (5, Some(5), Some("RST-1".into())));
    assert_eq!(holders(&mut client), 5, "a refused raise clears no holder");
    assert_eq!(
        changes(&mut client).len(),
        1,
        "a refused raise writes no change row"
    );
}

/// M2 6.4's one compare-and-set (review-b1-pr1 F3): two raisers that read
/// one generation both write the floor, each one higher, and both call; the
/// first to land wins and the other is refused, because the row has moved
/// from the generation it read. One raise, one change row, holders cleared
/// once: the second reads the row again and finds it already raised.
#[test]
fn a_raise_from_a_generation_the_record_has_left_is_refused() {
    let (url, _store) = store_at("own_moved");
    let mut client = client(&url);
    held_everywhere(&mut client);

    assert_eq!(
        raise_from(&mut client, "control-timeline", None, 1, 3),
        Ok(3),
        "the first raiser, from the generation it read"
    );
    // The seats taken again at 3.
    client
        .batch_execute(
            "UPDATE ownership_seat SET holder = store || '-again', taken_at = now();
             UPDATE ownership_shard SET holder = instance || '-again', taken_at = now();",
        )
        .unwrap();
    let refused = raise_from(&mut client, "control-timeline", None, 1, 4).unwrap_err();
    assert!(
        refused.contains("the record's generation is 3 now, not the 1 this raise read"),
        "{refused}"
    );
    assert_eq!(
        generation(&mut client).0,
        3,
        "the second raise changed nothing"
    );
    assert_eq!(
        holders(&mut client),
        5,
        "nor cleared the holders taken at 3"
    );
    assert_eq!(changes(&mut client).len(), 1, "one raise, one change row");

    let refused = raise_from(&mut client, "control-timeline", None, 0, 4).unwrap_err();
    assert!(refused.contains("not the 0 this raise read"), "{refused}");
}

#[test]
fn a_raise_past_the_32_bit_ceiling_is_refused_never_wrapped() {
    let (url, _store) = store_at("own_ceiling");
    let mut client = client(&url);
    let most = i64::from(i32::MAX);

    let refused = raise(&mut client, "restore", Some("RST-1"), most + 1).unwrap_err();
    assert!(
        refused.contains("generation 2147483648 is past the ceiling 2147483647"),
        "{refused}"
    );
    assert_eq!(generation(&mut client), (1, None, None));

    assert_eq!(
        raise(&mut client, "restore", Some("RST-2"), most),
        Ok(i32::MAX)
    );
    let refused = raise(&mut client, "control-timeline", None, most + 1).unwrap_err();
    assert!(refused.contains("past the ceiling"), "{refused}");
    assert_eq!(
        generation(&mut client),
        (i32::MAX, Some(i32::MAX), Some("RST-2".into()))
    );
}

#[test]
fn a_raises_cause_and_restore_must_agree() {
    let (url, _store) = store_at("own_cause");
    let mut client = client(&url);
    for (cause, restore_id, says) in [
        ("restore", None, "a restore's raise names its restore"),
        ("restore", Some(""), "a restore's raise names its restore"),
        (
            "control-timeline",
            Some("RST-1"),
            "a raise for a new control timeline names no restore",
        ),
        ("tidy-up", None, "tidy-up is not a cause of a raise"),
    ] {
        let refused = raise(&mut client, cause, restore_id, 2).unwrap_err();
        assert!(refused.contains(says), "{cause}: {refused}");
    }
    assert_eq!(generation(&mut client), (1, None, None));
    assert!(changes(&mut client).is_empty());
}

#[test]
fn the_records_change_rows_are_append_only() {
    let (url, _store) = store_at("own_append");
    let mut client = client(&url);
    assert_eq!(raise(&mut client, "restore", Some("RST-1"), 2), Ok(2));
    for statement in [
        "UPDATE ownership_change SET cause = 'control-timeline'",
        "DELETE FROM ownership_change",
    ] {
        let refused = client.batch_execute(statement).unwrap_err();
        assert!(
            refused
                .as_db_error()
                .unwrap()
                .message()
                .contains("append-only"),
            "{statement}: {refused}"
        );
    }
}

/// The caller's side of the one call (M2 2.3, 6.4): a raise that landed is
/// won, the function's refusal is refused with its words, and nothing else
/// is taken for either.
#[test]
fn the_callers_raise_tells_won_from_refused() {
    use meridian_changes::generation::{call, Raise, CONTROL_TIMELINE, REFUSED};
    let (url, _store) = store_at("own_call");
    let mut client = client(&url);

    assert_eq!(
        call(&mut client, CONTROL_TIMELINE, None, 1, 2),
        Raise::Won(2)
    );
    match call(&mut client, CONTROL_TIMELINE, None, 2, 2) {
        Raise::Refused(words) => assert!(
            words.starts_with(REFUSED) && words.contains("not above"),
            "the function's own words: {words}"
        ),
        other => panic!("a raise not above the record is refused, not {other:?}"),
    }
    match call(&mut client, CONTROL_TIMELINE, None, 1, 3) {
        Raise::Refused(words) => assert!(
            words.starts_with(REFUSED) && words.contains("another raise moved it"),
            "the function's own words: {words}"
        ),
        other => panic!("a raise from a generation left behind is refused, not {other:?}"),
    }
    assert_eq!(generation(&mut client).0, 2, "the refusal changed nothing");
}

/// A call whose session ended under it is not known, never refused: the
/// caller reads back, and the read-back tells a raise that landed from one
/// that did not.
#[test]
fn a_raise_whose_outcome_is_not_known_is_read_back() {
    use meridian_changes::generation::{call, landed, Raise, CONTROL_TIMELINE};
    let (url, _store) = store_at("own_not_known");
    let mut client = client(&url);
    assert_eq!(
        call(&mut client, CONTROL_TIMELINE, None, 1, 3),
        Raise::Won(3)
    );
    assert!(
        landed(&mut client, 3, None).unwrap(),
        "the raise to 3 landed"
    );
    assert!(
        !landed(&mut client, 4, None).unwrap(),
        "no raise to 4 was made"
    );
    assert!(
        !landed(&mut client, 2, None).unwrap(),
        "a generation the record skipped never became"
    );

    let mut ended = self::client(&url);
    let pid: i32 = ended
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    client
        .execute("SELECT pg_terminate_backend($1)", &[&pid])
        .unwrap();
    match call(&mut ended, CONTROL_TIMELINE, None, 3, 4) {
        Raise::NotKnown(_) => {}
        other => panic!("a call on an ended session is not known, not {other:?}"),
    }
    assert!(
        !landed(&mut client, 4, None).unwrap(),
        "read back: it did not land"
    );
}

/// Polls `query` (one row, one bool) until it answers true or `done` says
/// to stop, for at most ten seconds; whether it answered true.
fn waits(
    client: &mut postgres::Client,
    query: &str,
    params: &[&(dyn postgres::types::ToSql + Sync)],
    done: impl Fn() -> bool,
) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if client.query_one(query, params).unwrap().get::<_, bool>(0) {
            return true;
        }
        if done() {
            return false;
        }
        assert!(std::time::Instant::now() < deadline, "never: {query}");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// M2 2.3: on not known the caller reads its row back and holds nothing
/// until it has; a read taken while the raise is still in flight has not
/// settled it (review-b1-pr1 F5). The read-back waits for a raise not yet
/// committed, and answers by what it became.
#[test]
fn the_read_back_waits_for_a_raise_still_in_flight() {
    use meridian_changes::generation::landed;
    let (url, _store) = store_at("own_in_flight");
    let mut watch = client(&url);
    let mut raiser = client(&url);
    let mut in_flight = raiser.transaction().unwrap();
    let raised: i32 = in_flight
        .query_one(
            "SELECT ownership_raise_generation('control-timeline', NULL, 1, 3)",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(raised, 3, "the raise, not yet committed");

    let (pid_sent, pid) = std::sync::mpsc::channel();
    let reading = {
        let url = url.clone();
        std::thread::spawn(move || {
            let mut reader = self::client(&url);
            let own: i32 = reader
                .query_one("SELECT pg_backend_pid()", &[])
                .unwrap()
                .get(0);
            pid_sent.send(own).unwrap();
            landed(&mut reader, 3, None).unwrap()
        })
    };
    let reader_pid: i32 = pid.recv().unwrap();
    let waited = waits(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE pid = $1 AND wait_event_type = 'Lock')",
        &[&reader_pid],
        || reading.is_finished(),
    );
    in_flight.commit().unwrap();
    let answered = reading.join().unwrap();
    assert!(
        waited,
        "the read-back answered ({answered}) before the raise in flight settled"
    );
    assert!(answered, "read back once settled: the raise to 3 landed");
}

/// A TCP path to the test database that can lose the answers: once cut, the
/// caller's side is closed and what the server sends is read and dropped,
/// while the server's side stays open, so a statement already sent runs on
/// and commits with nobody to hear it.
struct Path {
    port: u16,
    cut: Arc<std::sync::atomic::AtomicBool>,
    /// While set, what the caller sends is kept here, not passed on.
    held: Arc<std::sync::atomic::AtomicBool>,
    kept: Arc<std::sync::Mutex<Vec<u8>>>,
    caller: Arc<std::sync::Mutex<Option<std::net::TcpStream>>>,
    server: Arc<std::sync::Mutex<Option<std::net::TcpStream>>>,
}

impl Path {
    fn to(url: &str) -> Path {
        use std::io::{Read, Write};
        let config: postgres::Config = url.parse().unwrap();
        let host = match &config.get_hosts()[0] {
            postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            other => panic!("the test database is not on TCP: {other:?}"),
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let path = Path {
            port: listener.local_addr().unwrap().port(),
            cut: Arc::default(),
            held: Arc::default(),
            kept: Arc::default(),
            caller: Arc::default(),
            server: Arc::default(),
        };
        let (cut, caller_kept, server_kept) =
            (path.cut.clone(), path.caller.clone(), path.server.clone());
        let (held, kept) = (path.held.clone(), path.kept.clone());
        std::thread::spawn(move || {
            let (caller, _) = listener.accept().unwrap();
            let server = std::net::TcpStream::connect((host.as_str(), port)).unwrap();
            *caller_kept.lock().unwrap() = Some(caller.try_clone().unwrap());
            *server_kept.lock().unwrap() = Some(server.try_clone().unwrap());
            let (mut from_caller, mut to_server) =
                (caller.try_clone().unwrap(), server.try_clone().unwrap());
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                while let Ok(read @ 1..) = from_caller.read(&mut buf) {
                    // Held: a statement's prepare is passed on, and from
                    // its run (a Bind, which begins its own write) on,
                    // everything is kept.
                    let mut keeping = kept.lock().unwrap();
                    if held.load(Ordering::SeqCst) && (!keeping.is_empty() || buf[0] == b'B') {
                        keeping.extend_from_slice(&buf[..read]);
                        continue;
                    }
                    drop(keeping);
                    if to_server.write_all(&buf[..read]).is_err() {
                        break;
                    }
                }
            });
            let (mut from_server, mut to_caller) = (server, caller);
            let mut buf = [0u8; 8192];
            while let Ok(read @ 1..) = from_server.read(&mut buf) {
                if !cut.load(Ordering::SeqCst) {
                    let _ = to_caller.write_all(&buf[..read]);
                }
            }
        });
        path
    }

    /// `url` through this path.
    fn url(&self, url: &str) -> String {
        let config: postgres::Config = url.parse().unwrap();
        let host = match &config.get_hosts()[0] {
            postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            other => panic!("the test database is not on TCP: {other:?}"),
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let through = url.replacen(
            &format!("@{host}:{port}/"),
            &format!("@127.0.0.1:{}/", self.port),
            1,
        );
        assert_ne!(
            through, url,
            "the test database's URL names its host and port"
        );
        through
    }

    /// Keep what the caller sends from its next statement's run on: sent,
    /// and not yet run.
    fn hold(&self) {
        self.held.store(true, Ordering::SeqCst);
    }

    /// How much the caller has sent while held.
    fn kept(&self) -> usize {
        self.kept.lock().unwrap().len()
    }

    /// Pass on what was kept: it reaches the caller's session, if that
    /// session is still there.
    fn release(&self) {
        use std::io::Write;
        self.held.store(false, Ordering::SeqCst);
        let kept = std::mem::take(&mut *self.kept.lock().unwrap());
        if let Some(mut server) = self.server.lock().unwrap().as_ref() {
            let _ = server.write_all(&kept);
        }
    }

    /// Lose every answer from now on: the caller's side closed, the
    /// server's left open.
    fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
        if let Some(caller) = self.caller.lock().unwrap().as_ref() {
            let _ = caller.shutdown(std::net::Shutdown::Both);
        }
    }
}

impl Drop for Path {
    fn drop(&mut self) {
        self.cut();
        if let Some(server) = self.server.lock().unwrap().as_ref() {
            let _ = server.shutdown(std::net::Shutdown::Both);
        }
    }
}

/// The case the read-back is for (M2 2.3; review-b1-pr1 F6): a raise sent,
/// and committed, whose answer the caller never heard. The call is not
/// known, never won or refused; the read-back says it landed.
#[test]
fn a_raise_that_landed_with_its_answer_lost_is_read_back_as_landed() {
    use meridian_changes::generation::{call, landed, session, Raise, CONTROL_TIMELINE};
    let (url, _store) = store_at("own_answer_lost");
    let mut watch = client(&url);
    // The row held, so the raise, once sent, waits until the test lets it on.
    let mut holding = client(&url);
    let mut held = holding.transaction().unwrap();
    held.execute("SELECT 1 FROM ownership_generation FOR UPDATE", &[])
        .unwrap();

    let path = Path::to(&url);
    let mut caller = self::client(&path.url(&url));
    let sent_on = session(&mut caller).unwrap();
    let calling = std::thread::spawn(move || call(&mut caller, CONTROL_TIMELINE, None, 1, 2));
    waits(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE pid = $1 AND wait_event_type = 'Lock')",
        &[&sent_on.pid],
        || false,
    );
    path.cut();
    match calling.join().unwrap() {
        Raise::NotKnown(_) => {}
        other => panic!("a call whose answer was lost is not known, not {other:?}"),
    }
    // Let the raise on: it commits, its answer dropped on the way. The
    // read-back ends the session it was sent on, so it is read once that
    // raise has committed (or its session is gone), never before: a raise
    // woken and not yet holding the row again would be ended unrun
    // (review-b1-pr1 F6).
    held.rollback().unwrap();
    waits(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM ownership_change
                         WHERE what = 'generation' AND became = '2')
             OR NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
        &[&sent_on.pid],
        || false,
    );
    assert!(
        landed(&mut watch, 2, Some(&sent_on)).unwrap(),
        "read back: the raise to 2 landed"
    );
    assert_eq!(generation(&mut watch).0, 2);
    assert_eq!(changes(&mut watch).len(), 1);
}

/// review-b1-pr1 F5(b): a raise sent whose session has not yet run it, its
/// answer lost. The read-back cannot be overtaken by it: the read-back
/// ends the lost session first, so a raise not yet run never runs, and
/// what the read-back answers stays true.
#[test]
fn a_raise_sent_but_not_yet_run_cannot_land_after_its_read_back() {
    use meridian_changes::generation::{call, landed, session, Raise, CONTROL_TIMELINE};
    let (url, _store) = store_at("own_not_yet_run");
    let mut watch = client(&url);
    let path = Path::to(&url);
    let mut caller = self::client(&path.url(&url));
    let sent_on = session(&mut caller).unwrap();
    path.hold();
    let calling = std::thread::spawn(move || call(&mut caller, CONTROL_TIMELINE, None, 1, 2));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while path.kept() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the raise was never sent"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    path.cut();
    match calling.join().unwrap() {
        Raise::NotKnown(_) => {}
        other => panic!("a call whose answer was lost is not known, not {other:?}"),
    }
    let answered = landed(&mut watch, 2, Some(&sent_on)).unwrap();
    // The raise reaches its session now, if the session is still there.
    path.release();
    waits(
        &mut watch,
        "SELECT EXISTS (SELECT 1 FROM ownership_change
                         WHERE what = 'generation' AND became = '2')
             OR NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
        &[&sent_on.pid],
        || false,
    );
    let held = generation(&mut watch).0;
    assert_eq!(
        answered,
        held == 2,
        "read back as landed: {answered}; the record's generation after: {held}"
    );
    assert!(!answered, "the raise was never run before its read-back");
}

/// A login of the test's own holding EXECUTE on the schema's functions and
/// no right on any table: the restore's login (the restore orchestrator 5.1,
/// 9.5: "no table grants"), and the shape every component's login has on
/// the record. Dropped with what it was granted.
struct ExecuteOnly {
    admin: String,
    name: String,
    url: String,
}

const EXECUTE_ONLY_PASSWORD: &str = "execute-only-test";

impl ExecuteOnly {
    fn on(url: &str, schema: &str) -> Self {
        let name = format!("own_execute_{}", unique());
        let mut admin = client(url);
        admin
            .batch_execute(&format!(
                "CREATE ROLE {name} LOGIN PASSWORD '{EXECUTE_ONLY_PASSWORD}';
                 GRANT USAGE ON SCHEMA {schema} TO {name};
                 GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {schema} TO {name};"
            ))
            .unwrap();
        Self {
            admin: url.to_string(),
            name,
            url: url.to_string(),
        }
    }

    fn client(&self) -> postgres::Client {
        let mut config: postgres::Config = self.url.parse().unwrap();
        config.user(&self.name).password(EXECUTE_ONLY_PASSWORD);
        config.connect(postgres::NoTls).unwrap()
    }
}

impl Drop for ExecuteOnly {
    fn drop(&mut self) {
        let name = &self.name;
        if let Ok(mut admin) = postgres::Client::connect(&self.admin, postgres::NoTls) {
            let _ = admin.batch_execute(&format!(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE usename = '{name}';
                 DROP OWNED BY {name}; DROP ROLE {name};"
            ));
        }
    }
}

/// review-b1-pr1 N1; the restore orchestrator 5.1, 9.5: a login holding
/// EXECUTE and no table right reads the record's generation, raises it from
/// what it read, and reads the raise back; it reads no table itself.
#[test]
fn a_login_holding_execute_only_reads_raises_and_reads_back() {
    use meridian_changes::generation::{call, generation, landed, Raise};
    let (url, _store) = store_at("own_execute_only");
    let schema = url.name().to_string();
    let login = ExecuteOnly::on(&url, &schema);
    let mut caller = login.client();
    let read = generation(&mut caller).expect("the generation, read through its function");
    assert_eq!(read, 1);
    assert_eq!(
        call(&mut caller, "restore", Some("RST-1"), read, 2),
        Raise::Won(2)
    );
    assert_eq!(
        landed(&mut caller, 2, None),
        Ok(true),
        "read back through its function"
    );
    assert_eq!(landed(&mut caller, 3, None), Ok(false));
    let read = caller.query_one("SELECT generation FROM ownership_generation", &[]);
    assert_eq!(
        read.err().and_then(|failed| failed.code().cloned()),
        Some(postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
        "the login reads no table of the record"
    );
}

/// A login holding EXECUTE only ends its own lost session before it reads
/// back (review-b1-pr1 F5): `pg_terminate_backend` on a session of the same
/// login, which needs no right beyond the same-role default. The lost call
/// holds the row, uncommitted; ended, it rolls back, and the read-back
/// answers that it did not land.
#[test]
fn a_login_holding_execute_only_ends_its_own_lost_session() {
    use meridian_changes::generation::{generation, landed, session};
    let (url, _store) = store_at("own_execute_only_ends");
    let schema = url.name().to_string();
    let login = ExecuteOnly::on(&url, &schema);
    let mut lost = login.client();
    let sent_on = session(&mut lost).expect("the login reads its own session");
    lost.batch_execute("BEGIN; SELECT ownership_raise_generation('control-timeline', NULL, 1, 2)")
        .unwrap();

    let mut reader = login.client();
    assert_eq!(
        landed(&mut reader, 2, Some(&sent_on)),
        Ok(false),
        "the lost session ended, its raise rolled back"
    );
    assert!(
        lost.is_closed() || lost.batch_execute("COMMIT").is_err(),
        "the lost session is gone"
    );
    assert_eq!(generation(&mut reader).unwrap(), 1);
}

/// review-b1-pr2-4a F6: a login refused EXECUTE on the raise is refused
/// before the function runs, so nothing was written and the outcome is
/// known: answered as refused, naming the right it lacks, never "not known".
#[test]
fn a_login_without_execute_on_the_raise_is_refused_naming_the_right() {
    use meridian_changes::generation::{call, Raise, CONTROL_TIMELINE};
    let (url, _store) = store_at("own_no_execute");
    let schema = url.name().to_string();
    let login = ExecuteOnly::on(&url, &schema);
    client(&url)
        .batch_execute(&format!(
            "REVOKE EXECUTE ON FUNCTION ownership_raise_generation(text, text, bigint, bigint) FROM {}",
            login.name
        ))
        .unwrap();
    match call(&mut login.client(), CONTROL_TIMELINE, None, 1, 2) {
        Raise::Refused(words) => assert!(
            words.contains("EXECUTE"),
            "the right the login lacks: {words}"
        ),
        other => panic!("a call refused for a right is refused, not {other:?}"),
    }
    assert_eq!(generation(&mut client(&url)).0, 1, "nothing written");
}

/// review-b1-pr2-4a F10: the read-back answers for the caller's own raise.
/// A change row another login made to the same generation is not this
/// caller's raise landing.
#[test]
fn the_read_back_answers_only_for_the_callers_own_raise() {
    use meridian_changes::generation::{call, landed, Raise, CONTROL_TIMELINE};
    let (url, _store) = store_at("own_read_back_who");
    let schema = url.name().to_string();
    let login = ExecuteOnly::on(&url, &schema);
    let mut owner = client(&url);
    assert_eq!(
        call(&mut owner, CONTROL_TIMELINE, None, 1, 2),
        Raise::Won(2)
    );
    assert_eq!(
        landed(&mut login.client(), 2, None),
        Ok(false),
        "another login's raise to 2 is not this caller's"
    );
    assert_eq!(
        landed(&mut owner, 2, None),
        Ok(true),
        "the owner's own raise"
    );
}

/// review-b1-pr2-4a F11: the record without its generation row is an error
/// that says so, never a panic.
#[test]
fn a_record_without_its_generation_row_is_an_error_by_name() {
    let (url, _store) = store_at("own_no_row");
    let mut owner = client(&url);
    owner
        .batch_execute("DELETE FROM ownership_generation")
        .unwrap();
    let said = meridian_changes::generation::generation(&mut owner)
        .expect_err("no row, no generation")
        .to_string();
    assert!(said.contains("no generation row"), "{said}");
}

/// review-b1-pr2-4a F4 (b): the administrator's SQL for a seat holder's
/// login made on a database somebody else runs grants it EXECUTE on each of
/// the record's functions, run where the record is.
#[test]
fn the_administrators_sql_grants_a_login_the_records_functions() {
    let (url, _store) = store_at("own_admin_sql");
    let name = format!("own_admin_sql_{}", unique());
    let mut admin = client(&url);
    admin
        .batch_execute(&format!("CREATE ROLE {name} NOLOGIN"))
        .unwrap();
    let granted = admin.batch_execute(&meridian_changes::serving::record_grant_sql(
        std::slice::from_ref(&name),
    ));
    let holds: Result<Vec<bool>, _> = admin
        .query(
            "SELECT has_function_privilege($1::text, p.oid, 'EXECUTE')
               FROM pg_proc p
              WHERE p.pronamespace = current_schema()::regnamespace
                AND p.proname LIKE 'ownership\\_%'",
            &[&name],
        )
        .map(|rows| rows.iter().map(|row| row.get(0)).collect());
    let _ = admin.batch_execute(&format!("DROP OWNED BY {name}; DROP ROLE {name}"));
    granted.expect("the SQL runs");
    let holds = holds.unwrap();
    assert_eq!(holds.len(), 7, "the record's seven functions");
    assert!(holds.iter().all(|held| *held), "{holds:?}");
}

// Seats through the record (M2 2.2's `shape`, current count only; 2.3; 2.5;
// 4.1 step 1): the seed a store's migrate runs, the take a member runs, and
// the read a taker makes first and after a take not known.

/// `ownership_seed(store, writer_groups, writer_group, epoch)`: the seat's
/// epoch after.
fn seed(
    client: &mut postgres::Client,
    store: &str,
    writer_groups: i32,
    writer_group: i32,
    epoch: i64,
) -> Result<i64, String> {
    client
        .query_one(
            "SELECT ownership_seed($1, $2, $3, $4)",
            &[&store, &writer_groups, &writer_group, &epoch],
        )
        .map(|row| row.get(0))
        .map_err(|failed| {
            failed
                .as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| failed.to_string())
        })
}

/// The seat as a taker read it: holder and epoch.
type Read<'a> = (Option<&'a str>, i64);

/// `ownership_take_seat(..)`: the token (generation, epoch) it answers.
fn take(
    client: &mut postgres::Client,
    store: &str,
    writer_group: i32,
    writer_groups: i32,
    read: Read<'_>,
    holder: &str,
) -> Result<(i32, i64), String> {
    client
        .query_one(
            "SELECT generation, epoch FROM ownership_take_seat($1, $2, $3, $4, $5, $6, $7)",
            &[
                &store,
                &writer_group,
                &writer_groups,
                &read.0,
                &read.1,
                &holder,
                &"the writer's lease lapsed",
            ],
        )
        .map(|row| (row.get(0), row.get(1)))
        .map_err(|failed| {
            failed
                .as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| failed.to_string())
        })
}

/// `ownership_seat_now(store, writer_group)`: holder, epoch, generation,
/// and the shape's count.
fn seat_now(
    client: &mut postgres::Client,
    store: &str,
    writer_group: i32,
) -> (Option<String>, i64, i32, Option<i32>) {
    let row = client
        .query_one(
            "SELECT holder, epoch, generation, writer_groups FROM ownership_seat_now($1, $2)",
            &[&store, &writer_group],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// The change rows after `after`: what, was, became, cause.
fn changes_after(
    client: &mut postgres::Client,
    after: i64,
) -> Vec<(String, Option<String>, String, String)> {
    client
        .query(
            "SELECT what, was, became, cause FROM ownership_change WHERE sequence > $1
              ORDER BY sequence",
            &[&after],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

fn last_change(client: &mut postgres::Client) -> i64 {
    client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM ownership_change",
            &[],
        )
        .unwrap()
        .get(0)
}

/// M2 2.3, 4.1 step 1: a take is one compare-and-set against the seat as
/// the taker read it, `epoch = nextval`, with one change row; a second
/// taker that read the same row is refused and changes nothing.
#[test]
fn a_take_is_one_compare_and_set_and_mints_its_epoch_from_the_records_sequence() {
    let (url, _store) = store_at("own_take");
    let mut client = client(&url);
    assert_eq!(seed(&mut client, "bor", 2, 0, 0), Ok(0));
    assert_eq!(seed(&mut client, "bor", 2, 1, 0), Ok(0));
    assert_eq!(seat_now(&mut client, "bor", 0), (None, 0, 1, Some(2)));
    let before = last_change(&mut client);

    let (generation, epoch) =
        take(&mut client, "bor", 0, 2, (None, 0), "bor-a_1").expect("the first take wins");
    assert_eq!(generation, 1);
    assert!(epoch >= 1, "minted from the record's one sequence: {epoch}");
    assert_eq!(
        seat_now(&mut client, "bor", 0),
        (Some("bor-a_1".into()), epoch, 1, Some(2))
    );
    assert_eq!(
        changes_after(&mut client, before),
        vec![(
            "seat:bor/0".to_string(),
            Some("none@0".to_string()),
            format!("bor-a_1@{epoch}"),
            "the writer's lease lapsed".to_string()
        )],
        "one change row, in the take's transaction"
    );

    let refused = take(&mut client, "bor", 0, 2, (None, 0), "bor-b_2")
        .expect_err("a taker that read the seat before the first took it");
    assert!(
        refused.starts_with("seat take refused:") && refused.contains("another took it"),
        "{refused}"
    );
    assert_eq!(
        seat_now(&mut client, "bor", 0).0.as_deref(),
        Some("bor-a_1"),
        "nothing changed"
    );
    let (_, next) = take(
        &mut client,
        "bor",
        0,
        2,
        (Some("bor-a_1"), epoch),
        "bor-b_2",
    )
    .expect("read again, taken again");
    assert!(
        next > epoch,
        "a later take, a later epoch: {next} after {epoch}"
    );
    let (_, other) =
        take(&mut client, "bor", 1, 2, (None, 0), "bor-c_3").expect("group 1's own seat");
    assert!(
        other > next,
        "one sequence for every seat: {other} after {next}"
    );
}

/// M2 2.2 (current count only; ruled 2026-12-13, ask 1): a taker at
/// another count than the record's is refused by name, and so is a take of
/// a store the record holds no shape for, or of a group past the count.
#[test]
fn a_take_at_another_count_than_the_records_is_refused_by_name() {
    let (url, _store) = store_at("own_take_count");
    let mut client = client(&url);
    let refused =
        take(&mut client, "lake", 0, 1, (None, 0), "lake-a_1").expect_err("no shape seeded");
    assert!(
        refused.starts_with("seat take refused:") && refused.contains("no shape"),
        "{refused}"
    );
    assert_eq!(seed(&mut client, "lake", 2, 0, 0), Ok(0));
    let refused = take(&mut client, "lake", 0, 1, (None, 0), "lake-a_1")
        .expect_err("a member at the count before a raise");
    assert!(
        refused.starts_with("seat take refused:")
            && refused.contains("not the owner")
            && refused.contains("the record's count is 2"),
        "{refused}"
    );
    let refused =
        take(&mut client, "lake", 2, 2, (None, 0), "lake-a_1").expect_err("group 2 of two");
    assert!(refused.starts_with("seat take refused:"), "{refused}");
    assert_eq!(seat_now(&mut client, "lake", 0).0, None, "nothing taken");
    assert!(take(&mut client, "lake", 0, 2, (None, 0), "lake-a_1").is_ok());
}

/// M2 2.5: the seed only ever raises. It keeps a seat's holder, takes the
/// greater of the seat's epoch and the one given, moves the sequence past
/// the one given, and writes a change row only where it changed something;
/// a count seeded again at another value numbers the shape again.
#[test]
fn the_seed_only_raises_keeps_holders_and_moves_the_sequence_past_every_head() {
    let (url, _store) = store_at("own_seed");
    let mut client = client(&url);
    let before = last_change(&mut client);
    assert_eq!(seed(&mut client, "bor", 1, 0, 7), Ok(7));
    assert_eq!(
        changes_after(&mut client, before),
        vec![
            (
                "shape:bor".to_string(),
                None,
                "1@1".to_string(),
                "seed".to_string()
            ),
            (
                "seat:bor/0".to_string(),
                Some("none@0".to_string()),
                "none@7".to_string(),
                "seed".to_string()
            ),
        ]
    );
    let (_, taken) = take(&mut client, "bor", 0, 1, (None, 7), "bor-a_1").unwrap();
    assert!(taken > 7, "the sequence past the head's epoch: {taken}");

    let before = last_change(&mut client);
    assert_eq!(
        seed(&mut client, "bor", 1, 0, 5),
        Ok(taken),
        "never lowered"
    );
    assert_eq!(seed(&mut client, "bor", 1, 0, taken), Ok(taken));
    assert_eq!(
        changes_after(&mut client, before),
        vec![],
        "a seed that changed nothing writes nothing"
    );
    assert_eq!(seed(&mut client, "bor", 1, 0, 100), Ok(100));
    assert_eq!(
        seat_now(&mut client, "bor", 0).0.as_deref(),
        Some("bor-a_1"),
        "the holder kept"
    );
    let (_, after) = take(&mut client, "bor", 0, 1, (Some("bor-a_1"), 100), "bor-b_2").unwrap();
    assert!(
        after > 100,
        "a re-run seed moves the sequence again: {after}"
    );

    let before = last_change(&mut client);
    assert_eq!(seed(&mut client, "bor", 2, 1, 0), Ok(0));
    assert_eq!(seat_now(&mut client, "bor", 0).3, Some(2));
    assert_eq!(
        changes_after(&mut client, before)[0],
        (
            "shape:bor".to_string(),
            Some("1@1".to_string()),
            "2@2".to_string(),
            "seed".to_string()
        ),
        "the count changed: the shape numbered again"
    );
}

/// M2 2.5: an epoch below -1 is no epoch to seed from (-1, a pointer head
/// here, is decided across databases: the test after the ceiling's); the
/// store's migrate stops by name, and the record says so too.
#[test]
fn a_seed_from_no_epoch_is_refused_by_name() {
    let (url, _store) = store_at("own_seed_pointer");
    let mut client = client(&url);
    let refused = seed(&mut client, "bor", 1, 0, -2).expect_err("no epoch");
    assert!(refused.starts_with("seat seed refused:"), "{refused}");
    let refused = seed(&mut client, "bor", 1, 1, 0).expect_err("group 1 of one");
    assert!(refused.starts_with("seat seed refused:"), "{refused}");
    let refused = seed(&mut client, "bor", 0, 0, 0).expect_err("no writer group");
    assert!(refused.starts_with("seat seed refused:"), "{refused}");
}

/// M2 3.2's raise clears every holder; a take that read the seat before
/// the raise is refused, and the read after it takes the seat at the new
/// generation: the token is the record's answer in one statement.
#[test]
fn a_take_after_a_generation_raise_answers_the_new_generation() {
    let (url, _store) = store_at("own_take_raised");
    let mut client = client(&url);
    seed(&mut client, "street", 1, 0, 0).unwrap();
    let (_, epoch) = take(&mut client, "street", 0, 1, (None, 0), "street-a_1").unwrap();
    raise(&mut client, "control-timeline", None, 2).unwrap();
    assert!(
        take(
            &mut client,
            "street",
            0,
            1,
            (Some("street-a_1"), epoch),
            "street-a_1"
        )
        .is_err(),
        "the raise cleared its holder"
    );
    let (holder, read, generation, _) = seat_now(&mut client, "street", 0);
    assert_eq!((holder, read, generation), (None, epoch, 2));
    let (generation, taken) =
        take(&mut client, "street", 0, 1, (None, epoch), "street-a_1").unwrap();
    assert_eq!(generation, 2);
    assert!(taken > epoch);
}

fn bor(writer_group: u32) -> meridian_changes::seat::Seat {
    meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group,
        writer_groups: 2,
    }
}

/// M2 2.3, 4.1 step 1, through `meridian_changes::seat`: a take won answers
/// the record's token; a second taker's take again, the seat not its own,
/// is refused and takes nothing; and a take again by its holder (4.6) is a
/// fresh epoch.
#[test]
fn a_members_take_answers_the_records_token_and_a_take_again_is_its_holders_only() {
    use meridian_changes::seat::{now, seed, take, take_again, REFUSED};
    let (url, _store) = store_at("own_seat_take");
    let open = || -> Result<postgres::Client, String> { Ok(client(&url)) };
    seed(&mut client(&url), &bor(0), 4).expect("seeded");
    let won = take(&open, &bor(0), "bor-a_1", "the writer's lease lapsed").expect("taken");
    assert_eq!(won.generation, 1);
    assert!(won.epoch > 4, "past the seeded epoch: {won:?}");
    let refused = take_again(
        &open,
        &bor(0),
        "bor-b_2",
        "the writer's database is on a new timeline",
    )
    .expect_err("not its seat");
    assert!(refused.starts_with(REFUSED), "{refused}");
    let again = take_again(
        &open,
        &bor(0),
        "bor-a_1",
        "the writer's database is on a new timeline",
    )
    .expect("its own seat, taken again");
    assert!(again > won, "{again:?} after {won:?}");
    assert_eq!(
        now(&mut client(&url), &bor(0)).unwrap().holder.as_deref(),
        Some("bor-a_1")
    );
    let at_one = meridian_changes::seat::Seat {
        writer_groups: 1,
        ..bor(1)
    };
    let refused = take(&open, &at_one, "bor-c_3", "no member held the lease")
        .expect_err("a member at another count");
    assert!(refused.contains("not the owner"), "{refused}");
    assert_eq!(now(&mut client(&url), &bor(1)).unwrap().holder, None);
}

/// M2 2.3: a take whose answer was lost is read back. Its session ended
/// first, a take sent and not committed rolls back and is answered not
/// taken; a take that committed is answered with its token.
#[test]
fn a_take_whose_outcome_is_not_known_is_read_back() {
    use meridian_changes::generation::session;
    use meridian_changes::seat::{call, landed, now, seed, Take};
    let (url, _store) = store_at("own_seat_lost");
    seed(&mut client(&url), &bor(0), 0).unwrap();
    let mut lost = client(&url);
    let read = now(&mut lost, &bor(0)).unwrap();
    let sent_on = session(&mut lost).unwrap();
    lost.batch_execute(
        "BEGIN; SELECT * FROM ownership_take_seat('bor', 0, 2, NULL, 0, 'bor-a_1', 'lost')",
    )
    .unwrap();
    assert_eq!(
        landed(&mut client(&url), &bor(0), &read, "bor-a_1", Some(&sent_on)),
        Ok(None),
        "its session ended, the take rolled back"
    );
    assert!(lost.is_closed() || lost.batch_execute("COMMIT").is_err());

    let mut taker = client(&url);
    let read = now(&mut taker, &bor(0)).unwrap();
    let Take::Won(token) = call(&mut taker, &bor(0), &read, "bor-a_1", "landed") else {
        panic!("the take was refused");
    };
    assert_eq!(
        landed(&mut client(&url), &bor(0), &read, "bor-a_1", None),
        Ok(Some(token)),
        "a take that landed is read back with its token"
    );
    assert_eq!(
        landed(&mut client(&url), &bor(0), &read, "bor-b_2", None),
        Ok(None),
        "another member's take is not this one's"
    );
}

/// The head epochs of the configuration store's two partitions.
fn head_epochs(url: &str) -> Vec<i64> {
    client(url)
        .query(
            "SELECT epoch FROM config_change_head ORDER BY partition",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}

/// M2 2.3, 4.1 step 2: a takeover handed the record's token raises the
/// captured store's heads to its epoch and mints none; a token below a head
/// is refused as fenced and writes nothing; the same token again raises
/// nothing and records no second takeover.
#[test]
fn a_captured_takeover_raises_to_the_records_token_and_mints_none() {
    use meridian_changes::token::Token;
    let (url, writer) = store_at("own_captured_token");
    assert_eq!(writer.adopt().unwrap(), 1);
    let standby = PostgresStore::connect(&url, 1).unwrap();
    let by = |epoch| meridian_changes::TookOver {
        token: Some(Token {
            generation: 1,
            epoch,
        }),
        ..meridian_changes::TookOver::unnamed("the writer's lease lapsed")
    };
    assert_eq!(standby.take_over(&by(40)).unwrap(), 40, "the token's epoch");
    assert_eq!(head_epochs(&url), vec![40, 40]);
    let recorded = |url: &str| -> i64 {
        client(url)
            .query_one(
                "SELECT count(*) FROM config_writer_took_over WHERE epoch = 40",
                &[],
            )
            .unwrap()
            .get(0)
    };
    assert_eq!(recorded(&url), 1);
    let refused = standby
        .take_over(&by(30))
        .expect_err("a head above the token");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(head_epochs(&url), vec![40, 40], "nothing written");
    assert_eq!(standby.take_over(&by(40)).unwrap(), 40);
    assert_eq!(recorded(&url), 1, "equal: raised already, recorded once");
}

/// M2 3.3: the capture trigger's compare. A commit under an epoch below
/// the head is refused; one above it raises the head to it and passes --
/// the backstop for a head a takeover did not reach.
#[test]
fn a_captured_commit_above_its_head_raises_it_and_one_below_is_refused() {
    use meridian_changes::token::Token;
    let (url, writer) = store_at("own_captured_compare");
    assert_eq!(writer.adopt().unwrap(), 1);
    let standby = PostgresStore::connect(&url, 1).unwrap();
    let by = meridian_changes::TookOver {
        token: Some(Token {
            generation: 1,
            epoch: 40,
        }),
        ..meridian_changes::TookOver::unnamed("the writer's lease lapsed")
    };
    assert_eq!(standby.take_over(&by).unwrap(), 40);
    // The partition's head left behind the takeover (a restore's tail).
    client(&url)
        .batch_execute("UPDATE config_change_head SET epoch = 30 WHERE partition = 'config'")
        .unwrap();
    let account = |id: &str| AccountRecord {
        account_id: id.into(),
        name: id.into(),
        state: AccountState::Open as i32,
        created_at_ns: 7,
        ..AccountRecord::default()
    };
    standby
        .put_account(&account("ACC-A"))
        .expect("higher: the head raised to the writer's epoch");
    assert_eq!(head_epochs(&url), vec![40, 40]);
    let refused = writer
        .put_account(&account("ACC-B"))
        .expect_err("lower: refused");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
}

/// M2 4.6: a writer holding its seat through the record re-takes it there
/// when its database is on a new timeline, and the captured store raises
/// its heads to the re-take's epoch. A re-take refused raises nothing and
/// settles nothing: the next look tries again.
#[test]
fn a_new_timeline_re_takes_the_seat_through_the_record_before_the_raise() {
    use meridian_changes::seat::retake_through;
    use meridian_changes::timeline::{Timeline, DATABASE_TIMELINE};
    use meridian_changes::token::Token;
    let (url, store) = store_at("own_retake");
    let epoch = store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let moved = |identity: &str| {
        client(&url)
            .execute(
                "UPDATE config_change_head SET database_identity = $1 WHERE partition = 'control'",
                &[&identity],
            )
            .unwrap();
    };
    moved("another/00000001");
    retake_through(
        "conductor",
        std::sync::Arc::new(|_: &meridian_changes::TookOver| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    match store.follow_timeline().unwrap() {
        Timeline::Unretaken(why) => assert!(why.contains("another took it"), "{why}"),
        other => panic!("raised without the record: {other:?}"),
    }
    assert_eq!(
        head_epochs(&url),
        vec![epoch as i64, epoch as i64],
        "nothing raised"
    );
    // Unretaken, the store commits nothing on the new timeline (4b-ii).
    let refused = store
        .put_account(&AccountRecord {
            account_id: "ACC-UNRETAKEN".into(),
            name: "ACC-UNRETAKEN".into(),
            state: AccountState::Open as i32,
            created_at_ns: 7,
            ..AccountRecord::default()
        })
        .expect_err("a commit on a new timeline whose seat was not taken again");
    assert!(refused.to_string().contains("not taken again"), "{refused}");
    retake_through(
        "conductor",
        std::sync::Arc::new(|by: &meridian_changes::TookOver| {
            assert_eq!(by.why, DATABASE_TIMELINE);
            Ok(Token {
                generation: 1,
                epoch: 77,
            })
        }),
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(77));
    assert_eq!(head_epochs(&url), vec![77, 77]);
    let why: String = client(&url)
        .query_one(
            "SELECT why FROM config_writer_took_over WHERE epoch = 77",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(why, DATABASE_TIMELINE);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// M2 4.6 (review-b1-pr2 A-F4, B-1), for the captured stores: while one
/// connection's look re-takes the seat through the record, a write on
/// another connection waits on that look and commits only after it, under
/// the re-take's epoch; never at the old one before it. Before, only the
/// first connection after the sighting looked.
#[test]
fn a_write_while_the_seat_is_re_taken_waits_and_commits_under_the_re_take() {
    use meridian_changes::seat::retake_through;
    use meridian_changes::timeline::Timeline;
    use meridian_changes::token::Token;
    let (url, store) = store_at("own_window");
    store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    client(&url)
        .execute(
            "UPDATE config_change_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, released) = (
        std::sync::Mutex::new(entered),
        std::sync::Mutex::new(released),
    );
    retake_through(
        "conductor",
        std::sync::Arc::new(move |_: &meridian_changes::TookOver| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(Token {
                generation: 1,
                epoch: 88,
            })
        }),
    );
    store.timeline_watch().opened("another/00000002");
    std::thread::scope(|scope| {
        let first = scope.spawn(|| store.head_epoch().unwrap());
        in_retake.recv().unwrap();
        let second = scope.spawn(|| {
            store
                .put_account(&AccountRecord {
                    account_id: "ACC-WINDOW".into(),
                    name: "ACC-WINDOW".into(),
                    state: AccountState::Open as i32,
                    created_at_ns: 7,
                    ..AccountRecord::default()
                })
                .unwrap()
        });
        std::thread::sleep(std::time::Duration::from_millis(1500));
        let committed = second.is_finished();
        release.send(()).unwrap();
        assert!(
            !committed,
            "a write committed on the new timeline while the re-take was in flight"
        );
        assert_eq!(first.join().unwrap(), 88);
        second.join().unwrap();
    });
    let epoch: i64 = client(&url)
        .query_one(
            "SELECT epoch FROM config_change WHERE partition <> 'control'
              ORDER BY sequence DESC, ordinal DESC LIMIT 1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(epoch, 88, "the write committed under the re-take's epoch");
}

/// M2 3.2, 2.3 (review-b1-pr2 A-F2, B-3): a writer whose seat is held
/// through the record mints no epoch: a raise with no token -- what a look
/// reaches where its two decisions disagree -- is refused by name, nothing
/// raised. Before, it raised the heads one past the greatest.
#[test]
fn a_seated_writers_raise_with_no_token_mints_nothing() {
    let (url, store) = store_at("own_no_mint");
    let epoch = store.adopt().unwrap();
    meridian_changes::seat::retake_through(
        "conductor",
        std::sync::Arc::new(|_: &meridian_changes::TookOver| Err("not in this test".to_string())),
    );
    let refused = store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .expect_err("a seated writer's raise with no token");
    assert!(
        refused
            .to_string()
            .contains(meridian_changes::seat::MINTS_NONE),
        "{refused}"
    );
    assert_eq!(
        head_epochs(&url),
        vec![epoch as i64, epoch as i64],
        "nothing raised"
    );
}

/// M2 3.3, 6.4 (review-b1-pr2 A-F1's last point, B-3): a token equal to
/// what the heads hold is "raised already" only where this writer's own
/// takeover row at that epoch is there; another writer's token at the same
/// epoch -- the record minted it twice -- is refused as fenced, nothing
/// written. Before, it returned at once, wrote no takeover row and fenced
/// nothing: two writers under one token.
#[test]
fn an_equal_token_from_another_writer_is_refused_as_fenced() {
    use meridian_changes::token::Token;
    let (url, store) = store_at("own_equal");
    store.adopt().unwrap();
    let by = |member: &str| meridian_changes::TookOver {
        member: member.to_string(),
        token: Some(Token {
            generation: 1,
            epoch: 41,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    };
    assert_eq!(store.take_over(&by("writer-a")).unwrap(), 41);
    assert_eq!(
        store.take_over(&by("writer-a")).unwrap(),
        41,
        "its own, again: raised already"
    );
    let refused = store
        .take_over(&by("writer-b"))
        .expect_err("another writer's token at the epoch held");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    let rows: i64 = client(&url)
        .query_one(
            "SELECT count(*) FROM config_writer_took_over WHERE epoch = 41",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(rows, 1, "one takeover at 41, writer-a's");
}

/// M2 3.1 (review-b1-pr2 A-F8): a seed whose epoch would put the record's
/// sequence at or past the ceiling (2^63 - 1) is refused with a named
/// reason, the sequence and the seat untouched; one below it is seeded.
/// Before, the seed moved the sequence to the ceiling, and every take in
/// the deployment failed after.
#[test]
fn a_seed_at_the_ceiling_is_refused_by_name() {
    let (url, _store) = store_at("own_ceiling");
    let mut client = client(&url);
    let refused = seed(&mut client, "bor", 1, 0, i64::MAX).expect_err("a seed at the ceiling");
    assert!(
        refused.starts_with(meridian_changes::seat::SEED_REFUSED) && refused.contains("ceiling"),
        "{refused}"
    );
    let next: i64 = client
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0);
    assert!(next < 1_000, "the sequence untouched: {next}");
    assert_eq!(seat_now(&mut client, "bor", 0).1, 0, "the seat untouched");
    assert_eq!(seed(&mut client, "bor", 1, 0, 41), Ok(41));
}

/// M2 2.5 (review-b1-pr2 B-2): a group holding only a move's pointer in one
/// database is not refused there -- its open head can be in another of the
/// store's databases, whose migrate container runs later -- and "a pointer
/// head with no open head anywhere" is decided once every database has
/// seeded, by the store's last container (`ownership_seed_closed`). Before,
/// database 0's container refused group 1 at once, and the next upgrade
/// after a lake move across databases failed in its migrate Job.
#[test]
fn a_pointer_only_here_is_decided_across_databases_once_every_one_has_seeded() {
    let (url, _store) = store_at("own_pointer_here");
    let mut client = client(&url);
    // Database 0's container: group 0's open head, group 1's pointer.
    assert_eq!(seed(&mut client, "lake", 2, 0, 7), Ok(7));
    assert_eq!(
        seed(
            &mut client,
            "lake",
            2,
            1,
            meridian_changes::moves::POINTER_EPOCH
        ),
        Ok(0),
        "a pointer here and no open head here is not refused here"
    );
    let closed = |client: &mut postgres::Client| {
        client
            .query_one("SELECT ownership_seed_closed($1)", &[&"lake"])
            .map(|_| ())
            .map_err(|failed| failed.as_db_error().map(|db| db.message().to_string()))
    };
    let refused = closed(&mut client).expect_err("no database seeded group 1");
    assert!(
        refused.as_deref().is_some_and(|said| said
            .starts_with(meridian_changes::seat::SEED_REFUSED)
            && said.contains("no open head anywhere")),
        "{refused:?}"
    );
    // Database 1's container: group 1's open head, after the move.
    assert_eq!(seed(&mut client, "lake", 2, 1, 41), Ok(41));
    assert_eq!(
        closed(&mut client),
        Ok(()),
        "every pointer has an open head"
    );
    // A second upgrade: the pointer reported again lowers nothing.
    assert_eq!(
        seed(
            &mut client,
            "lake",
            2,
            1,
            meridian_changes::moves::POINTER_EPOCH
        ),
        Ok(41)
    );
    assert_eq!(seat_now(&mut client, "lake", 1).1, 41);
}
