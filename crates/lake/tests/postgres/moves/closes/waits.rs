//! M2 4.2 step 2: what a move commits in a range's databases waits for the
//! synchronous standby, where its batches do not. Read at each commit, by a
//! trigger deferred to it.

use super::taken_back::streamed;
use super::*;

/// Each change of a range's row or of the stream's places in `url` keeps,
/// as it commits, what its commit waits for.
fn watched(url: &str) {
    session(url)
        .batch_execute(
            "CREATE TABLE waits_seen (at bigserial, change text NOT NULL, waits text NOT NULL);
             CREATE FUNCTION waits_see() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO waits_seen (change, waits)
                 VALUES (CASE WHEN TG_TABLE_NAME = 'lake_partition' AND TG_OP <> 'DELETE'
                              THEN to_jsonb(NEW) ->> 'state'
                              ELSE TG_OP || ' ' || TG_TABLE_NAME END,
                         current_setting('synchronous_commit'));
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

/// What was seen in `url` since the last call, each kind of change once.
fn seen(url: &str) -> Vec<(String, String)> {
    session(url)
        .query(
            "WITH gone AS (DELETE FROM waits_seen RETURNING change, waits)
             SELECT DISTINCT change, waits FROM gone ORDER BY change, waits",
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
