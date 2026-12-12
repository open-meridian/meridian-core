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
    assert_eq!(holds.len(), 3, "the record's three functions");
    assert!(holds.iter().all(|held| *held), "{holds:?}");
}
