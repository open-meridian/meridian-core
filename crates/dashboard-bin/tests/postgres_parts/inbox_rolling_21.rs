//! Migration 21 while an upgrade rolls (the review of C1 part 3, R1, R4 and
//! R5): a place the release before moves by number is never held, and the
//! notices of another kind it passed are read once by this release; the
//! release before's notices take no person's head, so numbering never
//! deadlocks across the two releases; and the notices numbered by the
//! backfill are not new to a reader that had read everything.

use meridian_dashboard_bin::database::Database;
use meridian_dashboard_bin::latency::notices::NoticeStore as _;
use meridian_dashboard_bin::tickets;

use super::{episode, migrated, notice, read_ids, scratch, ticket, T0};

/// The release before's read, as it wrote it: a ticket's notices after the
/// place's number, at most 200, and the place moved to the last.
fn the_release_before_reads(
    raw: &mut postgres::Client,
    subject: &str,
    reader: &str,
) -> Vec<String> {
    let mut tx = raw.transaction().unwrap();
    tx.execute(
        "INSERT INTO dashboard_inbox_cursor (subject, reader, notice_id, seq)
         VALUES ($1, $2, '', 0) ON CONFLICT (subject, reader) DO NOTHING",
        &[&subject, &reader],
    )
    .unwrap();
    let after: i64 = tx
        .query_one(
            "SELECT seq FROM dashboard_inbox_cursor
              WHERE subject = $1 AND reader = $2 FOR UPDATE",
            &[&subject, &reader],
        )
        .unwrap()
        .get(0);
    let read: Vec<(String, i64)> = tx
        .query(
            "SELECT notice_id, inbox_seq FROM dashboard_notice
              WHERE subject = $1 AND ticket_id IS NOT NULL AND inbox_seq > $2
              ORDER BY inbox_seq LIMIT 200",
            &[&subject, &after],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    if let Some((_, last)) = read.last() {
        let highest = read.iter().map(|(id, _)| id.clone()).max().unwrap();
        tx.execute(
            "UPDATE dashboard_inbox_cursor SET seq = $3, notice_id = greatest(notice_id, $4)
              WHERE subject = $1 AND reader = $2",
            &[&subject, &reader, last, &highest],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    read.into_iter().map(|(id, _)| id).collect()
}

/// A ticket's notice as the release before keeps it: numbered by the
/// trigger as it is inserted.
fn ticket_notice(raw: &mut postgres::Client, id: &str, subject: &str) {
    raw.execute(
        "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind,
             author_provenance, changed_ns, read)
         VALUES ($1, $2, 'TKT-01', 'noted', 'rules', $3, false)",
        &[&id, &subject, &T0],
    )
    .unwrap();
}

/// R1: the release before reads a ticket's notices alone and moves the
/// place to the last it read, past a latency notice numbered between. Its
/// next read returns nothing again, and this release's read returns the
/// latency notice once and the ticket's notice after it never.
#[test]
fn a_place_the_release_before_moves_is_not_held_and_reads_nothing_twice() {
    use tickets::TicketStore as _;
    let (url, database) = migrated("inbox_r1_twice");
    let store = tickets::InPostgres::on(database.clone());
    let latency = meridian_dashboard_bin::latency::notices::InPostgres::on(database.clone());
    store
        .insert(
            &ticket("TKT-01", "r1-1", T0),
            &[notice("01N1", "local|ada", "TKT-01", T0)],
        )
        .unwrap();
    latency
        .notify(&[episode("01L2", "local|ada", T0 + 1)])
        .unwrap();
    store
        .insert(
            &ticket("TKT-03", "r1-3", T0 + 2),
            &[notice("01N3", "local|ada", "TKT-03", T0 + 2)],
        )
        .unwrap();
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    assert_eq!(
        the_release_before_reads(&mut raw, "local|ada", "DLG-OLD"),
        ["01N1", "01N3"]
    );
    assert!(
        the_release_before_reads(&mut raw, "local|ada", "DLG-OLD").is_empty(),
        "the release before read the same notices again"
    );
    let read = read_ids(&store, "local|ada", "DLG-OLD");
    assert_eq!(
        read.iter().filter(|id| *id == "01L2").count(),
        1,
        "the latency notice read once: {read:?}"
    );
    assert!(
        !read.contains(&"01N3".to_string()),
        "a ticket's notice the release before read was read again: {read:?}"
    );
    assert!(read_ids(&store, "local|ada", "DLG-OLD").is_empty());
}

/// R1, past a page: with more than 200 tickets' notices after a latency
/// notice, two reads by the release before return every one of them.
#[test]
fn the_release_before_reads_on_past_a_page_of_tickets_notices() {
    let (url, database) = migrated("inbox_r1_page");
    let latency = meridian_dashboard_bin::latency::notices::InPostgres::on(database.clone());
    let store = tickets::InPostgres::on(database.clone());
    {
        use tickets::TicketStore as _;
        store.insert(&ticket("TKT-01", "r1-page", T0), &[]).unwrap();
    }
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    ticket_notice(&mut raw, "01N0001", "local|ada");
    latency
        .notify(&[episode("01N0002L", "local|ada", T0 + 1)])
        .unwrap();
    let tickets_notices: Vec<String> = std::iter::once("01N0001".to_string())
        .chain((3..=203).map(|n| format!("01N{n:04}")))
        .collect();
    for id in &tickets_notices[1..] {
        ticket_notice(&mut raw, id, "local|ada");
    }
    let mut read = the_release_before_reads(&mut raw, "local|ada", "DLG-OLD");
    read.extend(the_release_before_reads(&mut raw, "local|ada", "DLG-OLD"));
    let missed: Vec<&String> = tickets_notices
        .iter()
        .filter(|id| !read.contains(id))
        .collect();
    assert!(
        missed.is_empty(),
        "never returned by the release before: {missed:?}"
    );
}

/// R5: a reader that had read everything before 21 -- its place at the
/// person's last number -- is not told again of the notices the backfill
/// numbered after it, which were shown before as the latest.
#[test]
fn a_place_at_the_persons_last_before_21_reads_nothing_the_backfill_numbered() {
    use tickets::TicketStore as _;
    let url = scratch("inbox_r5_head");
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    raw.batch_execute(
        "CREATE TABLE dashboard_schema_migration (
             version bigint PRIMARY KEY, name text NOT NULL, applied_at_ns bigint NOT NULL)",
    )
    .unwrap();
    for (version, name, sql) in meridian_dashboard_bin::database::migrations() {
        if version > 20 {
            continue;
        }
        raw.batch_execute(sql).unwrap();
        raw.execute(
            "INSERT INTO dashboard_schema_migration VALUES ($1, $2, 0)",
            &[&version, &name],
        )
        .unwrap();
    }
    let database = Database::connect(&url, 2).expect("connects");
    let store = tickets::InPostgres::on(database.clone());
    store.insert(&ticket("TKT-01", "r5-1", T0), &[]).unwrap();
    ticket_notice(&mut raw, "01B", "local|ada");
    raw.execute(
        "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind, author_provenance,
             plugin_instance_id, about, changed_ns, read)
         VALUES ('01E', 'local|ada', NULL, 'latency_breached', 'rules', 'ops-1', 'p99', $1, false)",
        &[&T0],
    )
    .unwrap();
    // Ada's agent had read everything: its place at her last number, as
    // the release before moves it (this release's reads the mark 21 adds).
    raw.execute(
        "INSERT INTO dashboard_inbox_cursor (subject, reader, notice_id, seq)
         VALUES ('local|ada', 'DLG-1', '01B', 1)",
        &[],
    )
    .unwrap();
    database.migrate(&meridian_clock::SystemClock).unwrap();
    assert!(
        read_ids(&store, "local|ada", "DLG-1").is_empty(),
        "a notice shown before 21 was read as new"
    );
    // A reader with no place yet reads everything.
    assert_eq!(read_ids(&store, "local|ada", "DLG-NEW"), ["01B", "01E"]);
}

/// R4: the release before files a notice of another kind than a ticket's
/// for Ben, its transaction still open; this release files one each for
/// Ada and Ben, in the people's order; the release before then files one
/// for Ada. Neither is deadlocked, and each notice is read once.
#[test]
fn the_release_befores_notices_and_this_releases_never_deadlock() {
    let (url, database) = migrated("inbox_r4_heads");
    let store = tickets::InPostgres::on(database.clone());
    let insert = |tx: &mut postgres::Transaction<'_>, id: &str, subject: &str| {
        tx.execute(
            "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind,
                 author_provenance, plugin_instance_id, about, changed_ns, read)
             VALUES ($1, $2, NULL, 'latency_breached', 'rules', 'ops-1', 'p99', $3, false)
             ON CONFLICT (notice_id) DO NOTHING",
            &[&id, &subject, &T0],
        )
    };
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut before = raw.transaction().unwrap();
    before
        .batch_execute("SET LOCAL lock_timeout = '20s'")
        .unwrap();
    insert(&mut before, "01LB", "local|ben").unwrap();
    let mine: i32 = before
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let filing = {
        let latency = meridian_dashboard_bin::latency::notices::InPostgres::on(database.clone());
        std::thread::spawn(move || {
            latency.notify(&[
                episode("01MA", "local|ada", T0 + 1),
                episode("01MB", "local|ben", T0 + 1),
            ])
        })
    };
    // Until this release's filing waits on the release before's, or is done.
    let mut watch = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let waiting: i64 = watch
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
                &[&mine],
            )
            .unwrap()
            .get(0);
        if waiting > 0 || filing.is_finished() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "this release's filing neither waited nor finished"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let said = insert(&mut before, "01LA", "local|ada");
    let committed = match said {
        Ok(_) => before.commit().map_err(|failed| failed.to_string()),
        Err(failed) => Err(failed.to_string()),
    };
    let filed = filing.join().unwrap();
    assert!(
        committed.is_ok() && filed.is_ok(),
        "deadlocked: the release before said {committed:?}, this release {filed:?}"
    );
    let ada = read_ids(&store, "local|ada", "DLG-1");
    let ben = read_ids(&store, "local|ben", "DLG-1");
    let mut ada_sorted = ada.clone();
    ada_sorted.sort();
    let mut ben_sorted = ben.clone();
    ben_sorted.sort();
    assert_eq!(ada_sorted, ["01LA", "01MA"], "Ada's, each once: {ada:?}");
    assert_eq!(ben_sorted, ["01LB", "01MB"], "Ben's, each once: {ben:?}");
    assert!(read_ids(&store, "local|ada", "DLG-1").is_empty());
}

/// A latency notice as the release before files it: saying nothing of
/// every kind, so it takes no number.
fn the_release_befores_episode(raw: &mut postgres::Client, id: &str, subject: &str) {
    raw.execute(
        "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind,
             author_provenance, plugin_instance_id, about, changed_ns, read)
         VALUES ($1, $2, NULL, 'latency_breached', 'rules', 'ops-1', 'ops-1 orders', $3, false)",
        &[&id, &subject, &T0],
    )
    .unwrap();
}

/// The re-review of C1 part 3's fixes, N4: a read by number -- notices(),
/// which the event stream's head read builds on -- numbers and returns a
/// notice the release before filed; and advance() does not move a place
/// across the notices of another kind a move by the release before passed,
/// which no read by number returns: a read of the place still returns them.
#[test]
fn a_read_by_number_reads_the_release_befores_notices_and_advance_passes_none_unread() {
    use tickets::TicketStore as _;
    let (url, database) = migrated("inbox_n4");
    let store = tickets::InPostgres::on(database);
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    the_release_befores_episode(&mut raw, "01L1", "local|ada");
    let read: Vec<String> = store
        .notices("local|ada", 0, 50)
        .unwrap()
        .iter()
        .map(|(_, notice)| notice.notice_id().to_string())
        .collect();
    assert_eq!(
        read,
        ["01L1"],
        "a notice the release before filed was not read by number"
    );
    store.insert(&ticket("TKT-01", "n4-1", T0), &[]).unwrap();
    ticket_notice(&mut raw, "01N2", "local|ada");
    assert_eq!(
        the_release_before_reads(&mut raw, "local|ada", "DLG-OLD"),
        ["01N2"]
    );
    assert!(
        store.advance("local|ada", "DLG-OLD", 3, "01N3").is_err(),
        "advance moved a place across a notice the release before passed, unread"
    );
    assert_eq!(read_ids(&store, "local|ada", "DLG-OLD"), ["01L1"]);
}

/// The re-review of C1 part 3's fixes, N6: a read that numbers the release
/// before's notices waits for the person's head a moment at most: while a
/// filing that does not end holds it, the read returns what is numbered,
/// and numbers the rest at a later read.
#[test]
fn a_read_does_not_wait_on_a_filing_to_number_the_release_befores_notices() {
    use std::time::{Duration, Instant};
    use tickets::TicketStore as _;
    let (url, database) = migrated("inbox_n6");
    let store = tickets::InPostgres::on(database);
    store
        .insert(
            &ticket("TKT-01", "n6-1", T0),
            &[notice("01N1", "local|ada", "TKT-01", T0)],
        )
        .unwrap();
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    the_release_befores_episode(&mut raw, "01L2", "local|ada");
    // A filing to Ada, holding her head and not ending.
    let mut filing = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut held = filing.transaction().unwrap();
    held.execute(
        "SELECT seq FROM dashboard_inbox_head WHERE subject = 'local|ada' FOR UPDATE",
        &[],
    )
    .unwrap();
    let started = Instant::now();
    let reading = std::thread::spawn(move || read_ids(&store, "local|ada", "DLG-1"));
    while !reading.is_finished() && started.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(50));
    }
    let waited = !reading.is_finished();
    held.rollback().unwrap();
    let read = reading.join().unwrap();
    assert!(
        !waited,
        "the read waited on a filing holding the person's head"
    );
    assert_eq!(read, ["01N1"]);
}

/// The third review of C1 part 3, F2: a filing does not only hold the
/// person's head, it moves it -- its trigger updates the head's row -- and
/// the read's insert of the head waits on that update as it would on the
/// lock. So the read waits a moment at most there too: while a filing that
/// does not end has moved the head, the read returns what is numbered.
#[test]
fn a_read_does_not_wait_on_a_filing_that_moves_the_persons_head() {
    use std::time::{Duration, Instant};
    use tickets::TicketStore as _;
    let (url, database) = migrated("inbox_f2");
    let store = tickets::InPostgres::on(database);
    store
        .insert(
            &ticket("TKT-01", "f2-1", T0),
            &[notice("01N1", "local|ada", "TKT-01", T0)],
        )
        .unwrap();
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    the_release_befores_episode(&mut raw, "01L2", "local|ada");
    // A filing to Ada, having moved her head and not ending.
    let mut filing = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut held = filing.transaction().unwrap();
    held.execute(
        "UPDATE dashboard_inbox_head SET seq = seq WHERE subject = 'local|ada'",
        &[],
    )
    .unwrap();
    let reading = std::thread::spawn(move || {
        let started = Instant::now();
        let read = tickets::store::read_new(&store, "local|ada", "DLG-1", 50).map(super::ids);
        (started.elapsed(), read)
    });
    let started = Instant::now();
    while !reading.is_finished() && started.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(50));
    }
    held.rollback().unwrap();
    let (took, read) = reading.join().unwrap();
    assert!(
        took < Duration::from_secs(3),
        "the read waited {took:?} on a filing that moved the person's head: {read:?}"
    );
    assert_eq!(read.unwrap(), ["01N1"]);
}

/// The re-review of C1 part 3's fixes, N8: migration 21 waits for a place
/// the release before is moving. A read by the release before moves a place
/// to the person's last number and has not committed when the migration
/// starts: the migration waits for it -- its lock on the places, and the
/// ALTER of the places after it, each wait -- and migrations run read
/// committed, so it finds the place at the last and moves it past the
/// notices it numbers, and that reader is shown none of them again. This
/// guards that wait; it had no red (the fourth review of C1 part 3, G2).
#[test]
fn migration_21_waits_for_a_place_the_release_before_is_moving() {
    use std::time::{Duration, Instant};
    use tickets::TicketStore as _;
    let url = scratch("inbox_n8");
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    raw.batch_execute(
        "CREATE TABLE dashboard_schema_migration (
             version bigint PRIMARY KEY, name text NOT NULL, applied_at_ns bigint NOT NULL)",
    )
    .unwrap();
    for (version, name, sql) in meridian_dashboard_bin::database::migrations() {
        if version > 20 {
            continue;
        }
        raw.batch_execute(sql).unwrap();
        raw.execute(
            "INSERT INTO dashboard_schema_migration VALUES ($1, $2, 0)",
            &[&version, &name],
        )
        .unwrap();
    }
    let database = Database::connect(&url, 2).expect("connects");
    let store = tickets::InPostgres::on(database.clone());
    store.insert(&ticket("TKT-01", "n8-1", T0), &[]).unwrap();
    // A ticket's notices, numbered 1 and 2 by migration 15, and a latency
    // notice no number reached, which the release before showed as the
    // latest.
    ticket_notice(&mut raw, "01B", "local|ada");
    ticket_notice(&mut raw, "01D", "local|ada");
    raw.execute(
        "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind, author_provenance,
             plugin_instance_id, about, changed_ns, read)
         VALUES ('01E', 'local|ada', NULL, 'latency_breached', 'rules', 'ops-1', 'p99', $1, false)",
        &[&T0],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO dashboard_inbox_cursor (subject, reader, notice_id, seq)
         VALUES ('local|ada', 'DLG-1', '01B', 1)",
        &[],
    )
    .unwrap();
    // The release before reads 01D and moves DLG-1's place to the last,
    // and has not committed.
    let mut reading = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut moving = reading.transaction().unwrap();
    moving
        .execute(
            "UPDATE dashboard_inbox_cursor SET seq = 2, notice_id = '01D'
              WHERE subject = 'local|ada' AND reader = 'DLG-1'",
            &[],
        )
        .unwrap();
    let migrating = database.clone();
    let migration = std::thread::spawn(move || migrating.migrate(&meridian_clock::SystemClock));
    let started = Instant::now();
    while !migration.is_finished() && started.elapsed() < Duration::from_secs(1) {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !migration.is_finished(),
        "migration 21 moved the places while the release before was moving one"
    );
    moving.commit().unwrap();
    migration.join().unwrap().unwrap();
    database.verify().unwrap();
    assert_eq!(
        store.cursor("local|ada", "DLG-1").unwrap(),
        3,
        "the place at the last number was moved past the notice numbered after it"
    );
    assert!(
        read_ids(&store, "local|ada", "DLG-1").is_empty(),
        "a reader that had read everything was shown the latency notice again"
    );
}
