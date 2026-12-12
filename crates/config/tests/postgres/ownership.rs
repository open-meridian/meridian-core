//! The ownership record's one raise function (spec M2 2.2, 3.2; the restore
//! orchestrator 5.1): `ownership_raise_generation(cause, restore_id, floor)`,
//! in the conductor's database. Every raise, a restore's and a new control
//! timeline's (M2 6.4), takes this one path.

use super::*;

fn client(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

fn raise(
    client: &mut postgres::Client,
    cause: &str,
    restore_id: Option<&str>,
    floor: i64,
) -> Result<i32, String> {
    client
        .query_one(
            "SELECT ownership_raise_generation($1, $2, $3)",
            &[&cause, &restore_id, &floor],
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
