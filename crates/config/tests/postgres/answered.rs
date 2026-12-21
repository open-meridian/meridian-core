//! P1's floor read (DL 2026-12-21, "CONSENSUS: P1's floor read is the
//! record's own compare"): the record names the control database's
//! identity its newest 6.4 raise answered, written by the server in the
//! raise's own transaction (condition 1), and left as it is by a
//! restore's raise (condition 3).

use super::ownership::{client, ExecuteOnly};
use super::*;

/// The identity the record names as answered, none before a 6.4 raise.
fn named(client: &mut postgres::Client) -> Option<String> {
    client
        .query_one(
            "SELECT last_answered_identity FROM ownership_generation",
            &[],
        )
        .unwrap()
        .get(0)
}

/// The record as a raise made before the identity was kept leaves it:
/// naming none (condition 2's migration case).
fn unanswered(client: &mut postgres::Client) {
    client
        .execute(
            "UPDATE ownership_generation SET last_answered_identity = NULL",
            &[],
        )
        .unwrap();
}

/// The record's generation now.
fn generation_now(client: &mut postgres::Client) -> i32 {
    client
        .query_one("SELECT generation FROM ownership_generation", &[])
        .unwrap()
        .get(0)
}

/// The server's identity, as a member reads it on its own session.
fn identity(client: &mut postgres::Client) -> String {
    meridian_changes::timeline::database_identity(client).unwrap()
}

/// `ownership_raise_generation(cause, restore_id, expected, floor)` from
/// the generation the record holds now: its words where refused.
fn raise(
    client: &mut postgres::Client,
    cause: &str,
    restore_id: Option<&str>,
    floor: i64,
) -> Result<i32, String> {
    let read = i64::from(generation_now(client));
    call(client, cause, restore_id, read, floor)
}

/// [`raise`] called by `caller`, a login holding EXECUTE only, which
/// cannot read the record's table: the generation it expects is read by
/// `admin`, as a component reads it through the record's own functions.
fn raise_as(
    admin: &mut postgres::Client,
    caller: &mut postgres::Client,
    cause: &str,
    floor: i64,
) -> Result<i32, String> {
    let read = i64::from(generation_now(admin));
    call(caller, cause, None, read, floor)
}

/// `ownership_raise_generation(cause, restore_id, expected, floor)`: its
/// words where refused.
fn call(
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

/// Red 4 (condition 1, 3): each 6.4 raise writes the identity of the
/// server it ran on, read by the server -- the caller a login holding
/// EXECUTE only, as every component's is, so the function reads it as the
/// record's owner -- and a restore's raise leaves the column as it was.
#[test]
fn a_timelines_raise_names_the_servers_identity_and_a_restores_leaves_it() {
    let (url, _store) = store_at("ans_names");
    let mut admin = client(&url);
    let server = identity(&mut admin);
    assert!(!server.is_empty(), "the test server is a primary");
    unanswered(&mut admin);
    let login = ExecuteOnly::on(&url, url.name());
    let mut caller = login.client();
    assert_eq!(
        raise_as(&mut admin, &mut caller, "control-first-identity", 2),
        Ok(2)
    );
    assert_eq!(
        named(&mut admin).as_deref(),
        Some(server.as_str()),
        "the first identity's raise names the server's identity"
    );

    admin
        .execute(
            "UPDATE ownership_generation SET last_answered_identity = 'another/00000001'",
            &[],
        )
        .unwrap();
    assert_eq!(raise(&mut admin, "restore", Some("RST-P1"), 3), Ok(3));
    assert_eq!(
        named(&mut admin).as_deref(),
        Some("another/00000001"),
        "a restore's raise leaves the identity as it was"
    );

    assert_eq!(
        raise_as(&mut admin, &mut caller, "control-timeline", 4),
        Ok(4)
    );
    assert_eq!(
        named(&mut admin).as_deref(),
        Some(server.as_str()),
        "a new timeline's raise names the server's identity again"
    );
}

/// Red 4: a raise that is refused, or whose transaction never commits (an
/// outcome not known and not landed), writes no identity.
#[test]
fn a_raise_refused_or_not_landed_names_no_identity() {
    let (url, _store) = store_at("ans_refused");
    let mut admin = client(&url);
    unanswered(&mut admin);
    let refused = admin
        .query_one(
            "SELECT ownership_raise_generation('control-timeline', NULL, 7, 8)",
            &[],
        )
        .unwrap_err();
    assert!(
        refused
            .as_db_error()
            .is_some_and(|db| db.message().contains("another raise moved it")),
        "{refused:?}"
    );
    assert_eq!(named(&mut admin), None, "a refused raise names nothing");

    admin
        .batch_execute(
            "BEGIN; SELECT ownership_raise_generation('control-timeline', NULL, 1, 2); ROLLBACK;",
        )
        .unwrap();
    assert_eq!(named(&mut admin), None, "a raise not landed names nothing");
    assert_eq!(generation_now(&mut admin), 1);
}

/// Condition 1: the identity is the server's, so a server in recovery --
/// which has none -- raises nothing for a new control timeline, refused by
/// name. Planted by the record's own identity read answering as a server
/// in recovery does.
#[test]
fn a_timelines_raise_on_a_server_in_recovery_is_refused_by_name() {
    let (url, _store) = store_at("ans_recovery");
    let mut admin = client(&url);
    unanswered(&mut admin);
    admin
        .batch_execute(
            "CREATE OR REPLACE FUNCTION ownership_database_identity() RETURNS text
             LANGUAGE sql STABLE AS $$ SELECT ''::text $$",
        )
        .unwrap();
    let said = raise(&mut admin, "control-timeline", None, 2).unwrap_err();
    assert!(said.contains("in recovery"), "{said}");
    assert_eq!(generation_now(&mut admin), 1, "nothing raised");
    assert_eq!(named(&mut admin), None);
}

/// The record naming `identity` as the one its newest 6.4 raise answered,
/// planted as a raise on another identity would leave it.
fn plant_named(client: &mut postgres::Client, identity: &str) {
    client
        .execute(
            "UPDATE ownership_generation SET last_answered_identity = $1",
            &[&identity],
        )
        .unwrap();
}

/// Red 3 (condition 1): the take compares the server's identity with the
/// one the record names, in its own transaction. Planted between a
/// member's look and its take: the record names another identity (a
/// timeline the look passed, since moved), then none (a raise made before
/// the identity was kept). Each take is refused by name and writes
/// nothing; once the record names the server's identity, it is taken.
#[test]
fn a_take_on_an_identity_the_record_does_not_name_is_refused_in_its_transaction() {
    use super::ownership::{seat_now, seed, take};
    let (url, _store) = store_at("ans_take");
    let mut admin = client(&url);
    let server = identity(&mut admin);
    assert_eq!(seed(&mut admin, "bor", 1, 0, 0), Ok(0));
    let changes = |client: &mut postgres::Client| -> i64 {
        client
            .query_one("SELECT count(*) FROM ownership_change", &[])
            .unwrap()
            .get(0)
    };
    let before = changes(&mut admin);

    plant_named(&mut admin, "another/00000001");
    let said = take(&mut admin, "bor", 0, 1, (None, 0), "bor-0_1").unwrap_err();
    assert!(
        said.starts_with("seat take refused:")
            && said.contains(&server)
            && said.contains("names another/00000001"),
        "refused naming both identities: {said}"
    );
    unanswered(&mut admin);
    let said = take(&mut admin, "bor", 0, 1, (None, 0), "bor-0_1").unwrap_err();
    assert!(
        said.starts_with("seat take refused:") && said.contains("names none"),
        "{said}"
    );
    assert_eq!(seat_now(&mut admin, "bor", 0).0, None, "nothing taken");
    assert_eq!(changes(&mut admin), before, "no change row");

    plant_named(&mut admin, &server);
    let (generation, epoch) = take(&mut admin, "bor", 0, 1, (None, 0), "bor-0_1")
        .expect("the record names the server's identity: taken");
    assert_eq!(generation, 1);
    assert_eq!(
        seat_now(&mut admin, "bor", 0).0.as_deref(),
        Some("bor-0_1"),
        "taken at epoch {epoch}"
    );
}

/// Red 3 (condition 1): a server in recovery has no identity, and the take
/// is refused by name there, nothing written. Planted by the record's own
/// identity read answering as a server in recovery does.
#[test]
fn a_take_on_a_server_in_recovery_is_refused_by_name() {
    use super::ownership::{seat_now, seed, take};
    let (url, _store) = store_at("ans_take_recovery");
    let mut admin = client(&url);
    assert_eq!(seed(&mut admin, "bor", 1, 0, 0), Ok(0));
    admin
        .batch_execute(
            "CREATE OR REPLACE FUNCTION ownership_database_identity() RETURNS text
             LANGUAGE sql STABLE AS $$ SELECT ''::text $$",
        )
        .unwrap();
    let said = take(&mut admin, "bor", 0, 1, (None, 0), "bor-0_1").unwrap_err();
    assert!(
        said.starts_with("seat take refused:") && said.contains("in recovery"),
        "{said}"
    );
    assert_eq!(seat_now(&mut admin, "bor", 0).0, None, "nothing taken");
}
