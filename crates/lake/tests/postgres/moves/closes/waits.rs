//! M2 4.2 step 2: what a move commits in a range's databases waits for the
//! synchronous standby, where its batches do not. Read at each commit, by a
//! trigger deferred to it.

use super::taken_back::streamed;
use super::*;
use meridian_domain::v1::MoveAbortCause;

/// Each change of a range's row or of the stream's places in `url` keeps,
/// as it commits, what its commit waits for.
fn watched(url: &str) {
    session(url)
        .batch_execute(
            "CREATE TABLE waits_seen (at bigserial, change text NOT NULL, waits text NOT NULL,
                                      op text NOT NULL, tx bigint NOT NULL, of text);
             CREATE FUNCTION waits_see() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO waits_seen (change, waits, op, tx, of)
                 VALUES (CASE WHEN TG_TABLE_NAME = 'lake_partition' AND TG_OP <> 'DELETE'
                              THEN to_jsonb(NEW) ->> 'state'
                              ELSE TG_OP || ' ' || TG_TABLE_NAME END,
                         current_setting('synchronous_commit'), TG_OP, txid_current(),
                         CASE WHEN TG_TABLE_NAME = 'lake_partition'
                              THEN coalesce(to_jsonb(NEW), to_jsonb(OLD)) ->> 'dataset' END);
                 RETURN NULL;
             END $$;
             CREATE CONSTRAINT TRIGGER waits_range AFTER INSERT OR UPDATE OR DELETE
                 ON lake_partition DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION waits_see();
             CREATE CONSTRAINT TRIGGER waits_place AFTER INSERT OR UPDATE OR DELETE
                 ON lake_write_ahead DEFERRABLE INITIALLY DEFERRED
                 FOR EACH ROW EXECUTE FUNCTION waits_see();",
        )
        .unwrap();
}

/// What was seen in `url` since the last call, each kind of change once, in
/// the bytes' order whatever the server's locale. A range's row made and
/// deleted by one transaction is no change: the lock a copy of latest
/// versions takes where the range has no row yet.
fn seen(url: &str) -> Vec<(String, String)> {
    session(url)
        .query(
            "WITH gone AS (DELETE FROM waits_seen RETURNING *),
             locks AS (SELECT made.at AS made, ended.at AS ended
                         FROM gone made JOIN gone ended USING (tx, of)
                        WHERE made.op = 'INSERT' AND ended.op = 'DELETE' AND made.at < ended.at)
             SELECT DISTINCT change COLLATE \"C\" AS change, waits FROM gone
              WHERE NOT EXISTS (SELECT 1 FROM locks WHERE gone.at IN (made, ended))
              ORDER BY change, waits",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

fn all_on(url: &str, changes: &[&str]) {
    let on = |change: &&str| (change.to_string(), "on".to_string());
    assert_eq!(seen(url), changes.iter().map(on).collect::<Vec<_>>());
}

#[test]
fn a_moves_commits_wait_for_the_standby_and_a_batchs_does_not() {
    let (a, record, partition) = streamed("lake-waits");
    group_1_seated(&a, &record);
    a.urls.iter().for_each(|url| watched(url));
    super::taken_back::moved(&a, &record, &partition);
    // The source: its let-go with the point kept beside it, and that
    // point's end. The target: the pointer, and the open with its place.
    let kept = ["DELETE lake_write_ahead", "INSERT lake_write_ahead"];
    all_on(&a.urls[0], &[kept[0], kept[1], "let-go"]);
    let taken = ["DELETE lake_partition", "UPDATE lake_write_ahead"];
    all_on(&a.urls[1], &[taken[0], taken[1], "let-go", "open"]);
    let rows = vec![trade(&partition, "after", "BTC-USD", 31)];
    a.ones[1].record(&partition, rows, 4_000).expect("written");
    let batch = seen(&a.urls[1]);
    assert_eq!(batch, [("open".to_string(), "local".to_string())]);
}

/// Within one database, and a let-go undone there: the reopen too.
#[test]
fn a_moves_commits_within_a_database_wait_for_the_standby() {
    let (url, zero, dataset, record) = seated_lake("lake-waits-within");
    watched(&url);
    let of = |holder: &str| {
        mover(&zero, Settings::default()).through_record(opener(&record), taken_by(&record, holder))
    };
    let first = of("lake-0");
    assert!(first.begin(&dataset));
    let ran = first.run(&dataset, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let settings: Vec<_> = seen(&url).into_iter().map(|(_, waits)| waits).collect();
    assert!(
        !settings.is_empty() && settings.iter().all(|it| it == "on"),
        "{settings:?}"
    );
    session(&url)
        .execute(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    seen(&url);
    of("lake-0-next").finish_or_undo();
    all_on(&url, &["open"]);
}

/// A split's too: the ownership record is written after it, and holds the
/// two halves whatever the store lost since (DL 2026-12-24 22:37, 1).
#[test]
fn a_splits_commit_waits_for_the_standby() {
    let (url, zero, dataset, _record) = seated_lake("lake-waits-split");
    watched(&url);
    zero.split_partition(&dataset, "admin-1", "two halves", 1_100)
        .expect("split");
    all_on(&url, &["open"]);
}

/// How the last transaction to lock `partition`'s row in `url` ended.
fn last_look(url: &str, partition: &str) -> String {
    session(url)
        .query_one(
            "SELECT pg_xact_status(xmax::text::xid8) FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .unwrap()
        .get(0)
}

/// A look that writes nothing waits for no standby: it is rolled back, its
/// lock on the row being enough to make a commit wait. The owed look at a
/// range held, and a fence that finds nothing to fence.
#[test]
fn a_look_that_writes_nothing_is_rolled_back() {
    let (a, record, partition) = streamed("lake-waits-look");
    let (url, store) = (&a.urls[0], &a.zeros[0]);
    let seat = mover_of(&record)().unwrap();
    let read = meridian_changes::as_read::AsRead::new(
        opener(&record),
        item(&partition),
        now(&record, &partition),
        Seat {
            store: "lake".into(),
            writer_group: 0,
            writer_groups: 2,
        },
        seat,
    );
    store
        .fence_head(&partition, 0, 0, Some(&read))
        .unwrap()
        .unwrap();
    assert_eq!(last_look(url, &partition), "aborted", "a fence");
    super::taken_back::stopped_between(&partition, || {
        super::taken_back::moved(&a, &record, &partition)
    });
    // Its rows gone at the target and the source written on since: held.
    set_row(&a.urls[1], &partition, "head = 0");
    set_row(url, &partition, "head = head + 1");
    a.mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-next"))
        .finish_or_undo();
    assert_eq!(state(&a.urls[1], &partition), "let-go", "held");
    assert_eq!(last_look(&a.urls[1], &partition), "aborted", "an owed look");
}

/// The switch's bound asked again once the target's pointer is committed,
/// which waits for the standby too: past it, nothing is let go, and the
/// pointer names the source again.
#[test]
fn a_switch_past_its_bound_at_the_pointer_lets_nothing_go() {
    let (a, record, partition) = streamed("lake-waits-bound");
    let slow = std::time::Duration::from_millis(1_200);
    points::arm(
        "lake.copy.read",
        &partition,
        Arc::new(move |_: &str| {
            std::thread::sleep(slow);
            Ok(())
        }),
    );
    super::deposed::once_at("lake.look.point", &partition, move || {
        std::thread::sleep(slow)
    });
    let settings = Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let groups = a.zeros[0].groups();
    let mover = Mover::new(a.zeros.clone(), groups, settings, Arc::new(SystemClock))
        .through_record(opener(&record), mover_of(&record));
    assert!(mover.begin(&partition));
    let ran = mover.run(&partition, 1, &Asked::default());
    points::disarm("lake.copy.read", &partition);
    let Ok(Ended::Aborted(aborted, _)) = &ran else {
        panic!("let go past its bound: {ran:?}");
    };
    assert_eq!(aborted.cause, MoveAbortCause::Timeout as i32);
    assert_eq!(state(&a.urls[0], &partition), "open");
    let pointer = range_row(&a.urls[1], &partition);
    assert_eq!((pointer.0, pointer.3.as_str()), (0, "let-go"));
}

fn state(url: &str, partition: &str) -> String {
    range_row(url, partition).3
}

fn set_row(url: &str, partition: &str, what: &str) {
    let set = format!("UPDATE lake_partition SET {what} WHERE dataset = $1");
    assert_eq!(session(url).execute(&set, &[&partition]).unwrap(), 1);
}
