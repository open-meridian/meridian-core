//! The change log (step 3a): a store over a schema of its own, its log, a
//! takeover's epoch, and the reads that follow it.

use super::*;

/// A store over a schema of its own: its log begins with it, and a takeover
/// raises no other test's epoch.
/// A store over a schema of its own, dropped with the URL's last clone
/// (PO 65).
pub(super) fn isolated() -> (Scratch, PostgresStore) {
    clocked();
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    let url = Scratch::schema(&url, &unique("ins_log").replace('-', "_").to_lowercase());
    let store = PostgresStore::connect(&url, 2).expect("could not reach the test database");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("could not create the schema");
    (url, store)
}

#[test]
fn a_follower_given_the_log_in_any_page_split_builds_the_stores_tables() {
    let (url, store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let reloaded = meridian_instrument::postgres::CHANGES
        .snapshot(&mut client)
        .unwrap();
    for tag in ["AAA", "BBB", "CCC", "DDD"] {
        let mut held = minted(&store, tag);
        held.version = 2;
        let id = held.instrument_id.clone();
        held.offers.push(Offer {
            field: Field::Currency,
            value: "USD".into(),
            identifier: None,
            source: "supplied".into(),
            instance_id: "custody-1".into(),
            offered_at_ns: 200,
            valid_until_ns: 0,
            provenance: Vec::new(),
            path: String::new(),
        });
        assert_eq!(
            store.write(held, 1, entry(&id, 2, "resolve")).unwrap(),
            Written::Stored
        );
    }
    let followed = meridian_instrument::postgres::CHANGES
        .check_follows(&mut client, &reloaded)
        .unwrap();
    assert!(followed >= 8, "{followed} changes");
    meridian_instrument::postgres::CHANGES
        .check_tables(&mut client, &[])
        .unwrap();
}

#[test]
fn a_deposed_writers_commit_is_refused_after_a_takeover_and_takes_no_sequence() {
    use meridian_changes::ChangeLog;
    let (url, writer) = isolated();
    assert_eq!(writer.adopt().unwrap(), 1);
    minted(&writer, "EEE");
    let standby = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(
        standby
            .take_over(&meridian_changes::TookOver::unnamed("a test"))
            .unwrap(),
        2
    );
    // The takeover is its own record, in its own transaction with the
    // epoch it raised (step 3b, `WriterTookOver`).
    let took = {
        let url = url.clone();
        let read = move || {
            let mut held = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            let row = held.query_one("SELECT why, coalesce(array_length(partitions, 1), 0) FROM instrument_writer_took_over WHERE epoch = 2", &[]).unwrap();
            (row.get::<_, String>(0), row.get::<_, i32>(1))
        };
        read()
    };
    assert_eq!(took.0, "a test");
    assert!(
        took.1 >= 2,
        "the partitions it took, control among them: {took:?}"
    );
    let id = unique("LCL");
    let symbol = unique("FFF");
    let key = IdentifierSet::new([asked("symbol", &symbol, "snaptrade")]).key();
    let refused = writer
        .mint(
            record(&id, vec![identifier("symbol", &symbol, "snaptrade", 0)]),
            &key,
            entry(&id, 1, "mint"),
        )
        .unwrap_err();
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert!(
        writer.by_id(&id).unwrap().is_none(),
        "nothing of it committed"
    );
    minted(&standby, "GGG");
    let page = standby
        .read_changes("instrument", 0, meridian_changes::PAGE_MOST)
        .unwrap();
    let numbered: Vec<(u64, u64)> = page.changes.iter().map(|c| (c.sequence, c.epoch)).collect();
    assert_eq!(
        numbered,
        vec![(1, 1), (2, 2)],
        "no hole where the refused commit was"
    );
    assert_eq!(page.epoch, 2);
    // The control partition holds the takeover's record alone, under the
    // epoch it raised (contract v30, stage D): the record the conductor
    // reads. The store's own partition is untouched by it.
    let control = standby
        .read_changes("control", 0, meridian_changes::PAGE_MOST)
        .unwrap();
    let numbered: Vec<(u64, u64)> = control
        .changes
        .iter()
        .map(|c| (c.sequence, c.epoch))
        .collect();
    assert_eq!(numbered, vec![(1, 2)]);
    assert_eq!(
        meridian_changes::integrity::digest(&control.changes[0].body),
        control.changes[0].digest
    );
    let records = meridian_changes::records::of_change(&control.changes[0]);
    let [meridian_changes::records::Record::TookOver(took)] = records.as_slice() else {
        panic!("the takeover's record: {records:?}")
    };
    assert_eq!(
        (took.component.as_str(), took.epoch, took.partitions.clone()),
        (
            "instrument",
            2,
            vec!["instrument".to_string(), "control".to_string()]
        )
    );
    // A finding kept is the store's `IntegrityFinding` there too, once
    // however often it is kept.
    let scrubbed = meridian_changes::integrity::Scrubbed {
        checked: 1,
        filled: 0,
        findings: vec![meridian_changes::integrity::Finding {
            partition: "instrument".into(),
            sequence: 1,
            committed_at_ns: 5,
            what: "a row does not match its digest: the record changed beneath the store".into(),
        }],
    };
    standby.record_scrub(&scrubbed, "test", 1, 2).unwrap();
    standby.record_scrub(&scrubbed, "test", 3, 4).unwrap();
    let control = standby
        .read_changes("control", 1, meridian_changes::PAGE_MOST)
        .unwrap();
    let records: Vec<_> = control
        .changes
        .iter()
        .flat_map(meridian_changes::records::of_change)
        .collect();
    let [meridian_changes::records::Record::Finding(found)] = records.as_slice() else {
        panic!("the finding's record, once: {records:?}")
    };
    assert_eq!(
        (
            found.component.as_str(),
            found.first_bad_sequence,
            found.found_at_ns
        ),
        ("instrument", 1, 2)
    );
    assert!(standby
        .read_changes("elsewhere", 0, meridian_changes::PAGE_MOST)
        .is_err());
}

/// The changes of the `instrument` partition after `after`: (epoch, time).
fn stamped_after(url: &str, after: i64) -> Vec<(i64, i64)> {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .query(
            "SELECT epoch, committed_at_ns FROM instrument_change
              WHERE partition = 'instrument' AND sequence > $1 ORDER BY sequence",
            &[&after],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The `instrument` partition's last sequence (0 before any).
fn last_sequence(url: &str) -> i64 {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM instrument_change WHERE partition = 'instrument'",
            &[],
        )
        .unwrap()
        .get(0)
}

/// Review A1 F1: the reference records the store keeps (templates, the
/// licence list, venues, calendars, date rules) are writes to captured
/// tables like any other: each names its writer's epoch and the
/// deployment's time in its own transaction, so a deposed writer's is
/// refused (FENCED) and the current writer's changes carry its epoch and a
/// time, never 0.
#[test]
fn every_kept_reference_record_names_its_writer_and_is_fenced_after_a_takeover() {
    use meridian_domain::v1::{
        CalendarRecord, DateRuleVersion, LicenceList, SecurityTemplate, VenueRecord,
    };
    let (url, writer) = isolated();
    assert_eq!(writer.adopt().unwrap(), 1);
    let tag = unique("kept");
    let template = |version: &str| SecurityTemplate {
        template_id: format!("TPL-{tag}"),
        template_version: version.into(),
        name: "a template".into(),
        ..Default::default()
    };
    let list = |version: i64| LicenceList {
        version,
        schemes: vec!["figi".into()],
        ..Default::default()
    };
    let venue = |version: i64| VenueRecord {
        venue_id: format!("VEN-{tag}"),
        name: "a venue".into(),
        version,
        ..Default::default()
    };
    let calendar = |version: i64| CalendarRecord {
        calendar_id: format!("CAL-{tag}"),
        name: "a calendar".into(),
        version,
        ..Default::default()
    };
    let rule = |version: i64| DateRuleVersion {
        kind: meridian_pb::v1::DateRuleKind::Settlement as i32,
        subject: tag.clone(),
        version,
        ..Default::default()
    };
    let before = last_sequence(&url);
    assert!(writer.keep_template(&template("1"), 5).unwrap());
    assert!(writer.keep_licence_list(&list(1), 5).unwrap());
    assert!(writer.keep_venue(&venue(1), 5).unwrap());
    assert!(writer.keep_calendar(&calendar(1), 5).unwrap());
    assert!(writer.keep_date_rule(&rule(1), 5).unwrap());
    let stamped = stamped_after(&url, before);
    assert_eq!(stamped.len(), 5, "one change each: {stamped:?}");
    // Each wrong thing said at once, red first: the time and the fence.
    let mut wrong = Vec::new();
    if !stamped.iter().all(|&(epoch, at)| epoch == 1 && at != 0) {
        wrong.push(format!(
            "every change the writer's epoch and a time: {stamped:?}"
        ));
    }

    let standby = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(
        standby
            .take_over(&meridian_changes::TookOver::unnamed("a test"))
            .unwrap(),
        2
    );
    // What M2 section 5 rule 5's bound reads past the bound: the head,
    // compared in its statement, holds the new writer's token, and is
    // above the deposed one's.
    let shown = (
        standby.head_shows(standby.token()).unwrap(),
        standby.head_shows(writer.token()).unwrap(),
    );
    if shown
        != (
            meridian_changes::held::Shown::Held,
            meridian_changes::held::Shown::Higher,
        )
    {
        wrong.push(format!(
            "the head showed {shown:?} to the new writer's {:?} and the deposed {:?}",
            standby.token(),
            writer.token()
        ));
    }
    let held = last_sequence(&url);
    let mut fenced =
        |what: &str, refused: Option<meridian_instrument::store::StoreError>| match refused {
            None => wrong.push(format!("{what}: a deposed writer's write was kept")),
            Some(refused) if !refused.to_string().contains(meridian_changes::FENCED) => {
                wrong.push(format!("{what}: {refused}"))
            }
            Some(_) => {}
        };
    fenced(
        "keep_template",
        writer.keep_template(&template("2"), 6).err(),
    );
    fenced(
        "keep_licence_list",
        writer.keep_licence_list(&list(2), 6).err(),
    );
    fenced("keep_venue", writer.keep_venue(&venue(2), 6).err());
    fenced("keep_calendar", writer.keep_calendar(&calendar(2), 6).err());
    fenced("keep_date_rule", writer.keep_date_rule(&rule(2), 6).err());
    let now = last_sequence(&url);
    if now != held {
        wrong.push(format!("nothing of them committed: {held} became {now}"));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_store_that_held_rows_before_its_log_sends_a_follower_from_the_start_to_reload() {
    use meridian_changes::ChangeLog;
    let (url, store) = isolated();
    minted(&store, "HHH");
    // As if the log were installed over a store already holding rows.
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "DELETE FROM instrument_change; UPDATE instrument_change_head SET kept_from = NULL;
             COMMENT ON FUNCTION instrument_capture() IS NULL",
        )
        .unwrap();
    store.migrate(&meridian_clock::SystemClock).unwrap();
    let refused = store
        .read_changes("instrument", 0, meridian_changes::PAGE_MOST)
        .unwrap_err();
    assert!(
        meridian_changes::is_behind(&refused.to_string()),
        "{refused}"
    );
    // Its sequence is not moved: the reload is at the head, and the log
    // follows from there.
    let head = store
        .read_changes("instrument", 1, meridian_changes::PAGE_MOST)
        .unwrap();
    assert_eq!(head.head, 1);
    minted(&store, "III");
    let after = store
        .read_changes("instrument", 1, meridian_changes::PAGE_MOST)
        .unwrap();
    assert_eq!(after.changes.len(), 1);
    assert_eq!(after.lowest_kept, 2);
}

/// Stage M (the store memory audit of 2026-11-09, item 3): the list of
/// records to complete reads the store a chunk at a time, counting each
/// record as it is read and keeping only those its page reaches; its heap
/// holds a chunk and a page, never every record. 10,000 records, each with a
/// long description, read for a page of ten.
#[test]
fn the_list_to_complete_holds_a_chunk_and_its_page_never_every_record() {
    use meridian_domain::v1::ListInstrumentsToCompleteRequest;
    let store = store();
    let tag = unique("LIST");
    for n in 0..10_000 {
        let id = format!("LCL-{tag}-{n:05}");
        let symbol = format!("{tag}-{n}");
        let mut held = record(&id, vec![identifier("symbol", &symbol, "snaptrade", 0)]);
        held.description = format!(
            "{tag} {n} {}",
            "a long description of the record ".repeat(40)
        );
        let key = IdentifierSet::new([asked("symbol", &symbol, "snaptrade")]).key();
        store.mint(held, &key, entry(&id, 1, "mint")).unwrap();
    }
    let request = ListInstrumentsToCompleteRequest {
        page_size: 10,
        include_complete: true,
        search: tag.to_lowercase(),
        ..Default::default()
    };
    // Once to warm the pool's connections, then measured.
    meridian_instrument::list::list_to_complete(&store, &request).unwrap();
    counted::take();
    let listed = meridian_instrument::list::list_to_complete(&store, &request).unwrap();
    let (_, peak) = counted::take();
    assert_eq!(listed.instruments.len(), 10);
    assert!(!listed.next_cursor.is_empty(), "more pages");
    let whole_mib = 10_000.0 * 1_400.0 / 1048576.0;
    println!("LIST heap_peak_mib={peak:.2} descriptions_alone_mib={whole_mib:.1}");
    assert!(
        peak * 3.0 < whole_mib,
        "the list's heap peaked at {peak:.2} MiB; the descriptions alone are {whole_mib:.1} MiB"
    );
    // The page reads on: its next page starts where this one ended.
    let next = meridian_instrument::list::list_to_complete(
        &store,
        &ListInstrumentsToCompleteRequest {
            cursor: listed.next_cursor.clone(),
            ..request.clone()
        },
    )
    .unwrap();
    let first: Vec<_> = listed
        .instruments
        .iter()
        .map(|i| i.instrument.as_ref().unwrap().instrument_id.clone())
        .collect();
    let second: Vec<_> = next
        .instruments
        .iter()
        .map(|i| i.instrument.as_ref().unwrap().instrument_id.clone())
        .collect();
    assert!(
        first.iter().all(|id| !second.contains(id)),
        "no record on both pages"
    );
    assert!(first.last() < second.first(), "in the list's order");
}

mod counted {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub struct Counting;
    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let at = unsafe { System.alloc(layout) };
            if !at.is_null() {
                let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
                PEAK.fetch_max(live, Ordering::Relaxed);
            }
            at
        }
        unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
            unsafe { System.dealloc(at, layout) };
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        }
    }

    /// The heap's peak since the last take, and now, in MiB.
    pub fn take() -> (f64, f64) {
        let live = LIVE.load(Ordering::Relaxed);
        let peak = PEAK.swap(live, Ordering::Relaxed);
        (live as f64 / 1048576.0, peak as f64 / 1048576.0)
    }
}

#[global_allocator]
static COUNTING: counted::Counting = counted::Counting;

/// A new database timeline raises the epoch (contract v30, stage C; the
/// resilience spec's section 3), in a store that captures its log: the
/// identity its token was adopted on is kept; another raises the epoch, recorded
/// with that cause, and the writer's connections are named with it.
#[test]
fn a_new_database_timeline_raises_a_captured_stores_epoch() {
    use meridian_changes::timeline::Timeline;
    let (url, store) = isolated();
    let epoch = store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    store.known_by("another/00000001");
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(epoch + 1));
    assert_eq!(store.epoch(), epoch + 1);
    assert_eq!(store.head_epoch().unwrap(), epoch + 1);
    let why: String = admin
        .query_one(
            "SELECT why FROM instrument_writer_took_over WHERE epoch = $1",
            &[&((epoch + 1) as i64)],
        )
        .unwrap()
        .get(0);
    assert_eq!(why, meridian_changes::timeline::DATABASE_TIMELINE);
}

/// PR CI 44283011761 (the lake's writer stepped down from its own raise):
/// the store's own raise on a new database timeline is its epoch from the
/// moment the raise can be read, and a raise whose commit fails leaves the
/// epoch it had. Held at the raise's commit by a deferred trigger waiting
/// on an advisory lock this test holds.
#[test]
fn a_raise_on_a_new_timeline_is_a_captured_stores_epoch_before_its_commit_can_be_read() {
    use meridian_changes::timeline::Timeline;
    let (url, store) = isolated();
    let store = Arc::new(store);
    let epoch = store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let hold: i64 = 0x6335_7234;
    admin
        .batch_execute(&format!(
            "CREATE TABLE raise_fails (fails boolean NOT NULL);
             INSERT INTO raise_fails VALUES (false);
             CREATE FUNCTION held_raise() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               PERFORM pg_advisory_xact_lock({hold});
               IF (SELECT fails FROM raise_fails) THEN
                 RAISE EXCEPTION 'the raise''s commit fails';
               END IF;
               RETURN NULL;
             END $$;
             CREATE CONSTRAINT TRIGGER held_raise AFTER UPDATE ON instrument_change_head
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
               WHEN (NEW.epoch <> OLD.epoch) EXECUTE FUNCTION held_raise();"
        ))
        .unwrap();
    store.known_by("another/00000002");
    admin
        .execute("SELECT pg_advisory_lock($1)", &[&hold])
        .unwrap();
    let following = Arc::clone(&store);
    let raise = std::thread::spawn(move || following.follow_timeline());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let waiting: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                   AND classid = 0 AND objid = $1::bigint::oid AND objsubid = 1",
                &[&hold],
            )
            .unwrap()
            .get(0);
        if waiting > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the raise never reached its commit"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(
        store.epoch(),
        epoch + 1,
        "the raise can be read the moment it commits, and the writer's epoch was not yet its own"
    );
    admin
        .execute("SELECT pg_advisory_unlock($1)", &[&hold])
        .unwrap();
    assert_eq!(raise.join().unwrap().unwrap(), Timeline::Moved(epoch + 1));
    assert_eq!(store.head_epoch().unwrap(), epoch + 1);
    // Another new timeline, its raise's commit failing: the epoch it had.
    admin
        .execute("UPDATE raise_fails SET fails = true", &[])
        .unwrap();
    store.known_by("yet another/00000003");
    assert!(
        store.follow_timeline().is_err(),
        "the raise's commit failed"
    );
    assert_eq!(store.epoch(), epoch + 1);
    assert_eq!(store.head_epoch().unwrap(), epoch + 1);
}

/// A record read on a read replica answers from one snapshot and says its
/// change log's head rows (contract v30, stage C2; the resilience spec's
/// section 5): a record's history and a match as of a time each read in one
/// repeatable-read snapshot with the heads beside, which the reader holds to
/// the read's `read_after`. Not asked, nothing is said; and the connection
/// goes back to the pool in no transaction, so the next write commits.
#[test]
fn a_record_read_answers_from_one_snapshot_and_says_its_heads() {
    use meridian_instrument::postgres::{snapshot_heads, stamp_from_snapshot};
    let store = store();
    let held = minted(&store, "STAMP");
    let symbol = held.identifiers[0].value.clone();
    stamp_from_snapshot();
    let history = store.history(&held.instrument_id).unwrap();
    let heads = snapshot_heads().expect("the snapshot's heads");
    assert_eq!(history.len(), 1);
    assert!(heads.contains_key("instrument"), "{heads:?}");
    stamp_from_snapshot();
    let found = store
        .matching("symbol", &symbol, "snaptrade", i64::MAX)
        .unwrap();
    assert_eq!(found.len(), 1);
    assert!(snapshot_heads().is_some_and(|heads| heads.contains_key("instrument")));
    // Not asked: nothing said.
    store.history(&held.instrument_id).unwrap();
    assert!(snapshot_heads().is_none());
    // Every pooled connection free of the snapshots: writes go on.
    for _ in 0..6 {
        minted(&store, "AFTER");
    }
}

/// Review-core-3b E: on a store whose log the release before installed, a
/// replay of the log from where it stood equals the captured tables once
/// this release has migrated: every row a migration writes is in the log.
/// Review-core-3c N5: the release's own files make no captured table after
/// the log's, so two of the test's own follow: one makes a captured table
/// (here instrument_licence_list, missing as the log was installed), the
/// next fills it, as the store applies its files.
#[test]
fn a_migration_on_a_logged_store_leaves_its_rows_in_the_log() {
    use meridian_instrument::postgres::{apply_schema, schema_files, CHANGES};
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    let url = Scratch::schema(&url, &unique("ins_logged").replace('-', "_").to_lowercase());
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let files = schema_files();
    for file in &files[..files.len() - 1] {
        client.batch_execute(file).unwrap();
    }
    CHANGES.install(&mut client).unwrap();
    let before = CHANGES.snapshot(&mut client).unwrap();
    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&meridian_clock::SystemClock).unwrap();
    CHANGES.check_follows(&mut client, &before).unwrap();

    // A captured table missing as the log was installed, then made by one
    // file and filled by the next.
    client
        .batch_execute("DROP TABLE instrument_licence_list")
        .unwrap();
    CHANGES.install(&mut client).unwrap();
    let before = CHANGES.snapshot(&mut client).unwrap();
    apply_schema(
        &mut client,
        &[
            "CREATE TABLE IF NOT EXISTS instrument_licence_list (
                 version    bigint PRIMARY KEY,
                 record     bytea  NOT NULL,
                 kept_at_ns bigint NOT NULL)",
            "INSERT INTO instrument_licence_list VALUES (1, '\\x00', 1)",
        ],
    )
    .unwrap();
    CHANGES.install(&mut client).unwrap();
    CHANGES.check_follows(&mut client, &before).unwrap();
}

/// Re-review R2 (decisions/031 rule 3): a migration that rewrites captured
/// rows dates each change it leaves by the deployment's clock, never 0. A
/// free-text class is rewritten to the enum's, and the record holding it
/// sourced, both by the migration.
#[test]
fn a_migrations_rewrite_of_captured_rows_is_dated() {
    let (url, store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let id = unique("INS-CLASSED");
    client
        .execute(
            "INSERT INTO instrument (instrument_id, asset_class, version, valid_from_ns, \
             record_time_ns) VALUES ($1, 'EQUITY', 1, 0, 0)",
            &[&id],
        )
        .unwrap();
    let after: i64 = client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM instrument_change WHERE partition = 'instrument'",
            &[],
        )
        .unwrap()
        .get(0);
    store.migrate(&meridian_clock::SystemClock).unwrap();
    assert_eq!(
        store.by_id(&id).unwrap().unwrap().asset_class,
        "ASSET_CLASS_EQUITY"
    );
    let made: Vec<(i64, String)> = client
        .query(
            "SELECT committed_at_ns, kind FROM instrument_change
              WHERE partition = 'instrument' AND sequence > $1 ORDER BY sequence, ordinal",
            &[&after],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert!(
        made.iter().any(|(_, kind)| kind == "instrument.update"),
        "the migration rewrote the class: {made:?}"
    );
    let undated: Vec<_> = made.iter().filter(|(at, _)| *at == 0).collect();
    assert!(
        undated.is_empty(),
        "the migration's changes are dated 0: {undated:?}"
    );
}

/// A clock a whole second later at each reading, so a transaction that
/// reads it is told apart from one that reused an earlier reading.
struct Ticking(std::sync::atomic::AtomicI64);

impl meridian_clock::Clock for Ticking {
    fn now_ns(&self) -> i64 {
        self.0.fetch_add(1_000_000_000, Ordering::SeqCst)
    }
}

/// Review A1c N6 (decisions/031 rule 3, never back-dated): each of the
/// migration's transactions is dated by the clock read in it, so every
/// change it leaves is dated between a reading taken before `migrate` and
/// one after, and a transaction that commits later is dated later. Two
/// free-text classes and two records with no history: the class rewrites
/// and the sourcing, a transaction each.
#[test]
fn each_of_a_migrations_transactions_is_dated_as_it_runs() {
    let (url, store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    for class in ["EQUITY", "BOND"] {
        client
            .execute(
                "INSERT INTO instrument (instrument_id, asset_class, version, valid_from_ns, \
                 record_time_ns) VALUES ($1, $2, 1, 0, 0)",
                &[&unique("INS-DATED"), &class],
            )
            .unwrap();
    }
    let after: i64 = client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM instrument_change WHERE partition = 'instrument'",
            &[],
        )
        .unwrap()
        .get(0);
    let clock = Ticking(std::sync::atomic::AtomicI64::new(
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock),
    ));
    let before = meridian_clock::Clock::now_ns(&clock);
    store.migrate(&clock).unwrap();
    let since = meridian_clock::Clock::now_ns(&clock);
    let made: Vec<(i64, i64, String)> = client
        .query(
            "SELECT sequence, committed_at_ns, kind FROM instrument_change
              WHERE partition = 'instrument' AND sequence > $1 ORDER BY sequence, ordinal",
            &[&after],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert!(
        made.iter().any(|(_, _, kind)| kind == "instrument.update")
            && made
                .iter()
                .any(|(_, _, kind)| kind == "instrument_version.insert"),
        "the migration rewrote the classes and sourced the records: {made:?}"
    );
    let outside: Vec<_> = made
        .iter()
        .filter(|(_, at, _)| *at < before || *at > since)
        .collect();
    assert!(
        outside.is_empty(),
        "dated outside the migration ({before} to {since}): {outside:?}"
    );
    let mut dated: Vec<(i64, i64)> = made.iter().map(|(seq, at, _)| (*seq, *at)).collect();
    dated.dedup();
    for pair in dated.windows(2) {
        assert!(
            pair[1].1 > pair[0].1,
            "a later transaction of the migration is dated no later than the one before: {dated:?}"
        );
    }
}

/// Review A1c N4: the class rewrites are a transaction per class, so no
/// one change grows with the table and the log's head is held for one
/// class's statement at a time. Two free-text classes, two changes.
#[test]
fn a_migration_rewrites_each_class_in_a_transaction_of_its_own() {
    let (url, store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    for class in ["EQUITY", "BOND"] {
        let id = unique("LCL-CLASSED");
        client
            .execute(
                "INSERT INTO instrument_placeholder (placeholder_id, identifier_key, asset_class, \
                 as_of_ns, minted_at_ns) VALUES ($1, $1, $2, 0, 0)",
                &[&id, &class],
            )
            .unwrap();
    }
    let after: i64 = client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM instrument_change WHERE partition = 'instrument'",
            &[],
        )
        .unwrap()
        .get(0);
    store.migrate(&meridian_clock::SystemClock).unwrap();
    let rewrites: Vec<i64> = client
        .query(
            "SELECT DISTINCT sequence FROM instrument_change
              WHERE partition = 'instrument' AND sequence > $1
                AND kind = 'instrument_placeholder.update' ORDER BY sequence",
            &[&after],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        rewrites.len(),
        2,
        "two classes rewritten, a change each: sequences {rewrites:?}"
    );
}

/// 4b-ii: a writer whose seat was not taken again through the record on a
/// new database timeline (M2 4.6) commits nothing there: the store refuses
/// until a look re-takes it.
#[test]
fn a_seat_not_retaken_on_a_new_timeline_commits_nothing() {
    use meridian_changes::timeline::Timeline;
    let (_url, store) = isolated();
    store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    store.known_by("another/00000009");
    meridian_changes::seat::retake_through(
        "instrument",
        std::sync::Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    assert!(matches!(
        store.follow_timeline().unwrap(),
        Timeline::NotRetaken(_)
    ));
    let refused = {
        let id = unique("LCL");
        let symbol = unique("UNRT");
        let key = IdentifierSet::new([asked("symbol", &symbol, "snaptrade")]).key();
        store
            .mint(
                record(&id, vec![identifier("symbol", &symbol, "snaptrade", 0)]),
                &key,
                entry(&id, 1, "mint"),
            )
            .expect_err("a commit on a new timeline whose seat was not taken again")
    };
    assert!(refused.to_string().contains("not taken again"), "{refused}");
}

/// A store is not connected to a database that does not answer: its pool
/// keeps no session open for nothing, so it would be built all the same,
/// and the one session a store's connecting proves is what refuses it.
/// Nothing listens on port 1: the instrument store's store is refused once the pool's own
/// wait for a session is over, no sooner, by the pool's words and the
/// attempt's.
#[test]
fn a_store_is_not_connected_to_a_database_that_refuses() {
    let asked = std::time::Instant::now();
    let refused =
        meridian_instrument::PostgresStore::connect("postgres://nobody@127.0.0.1:1/none", 8)
            .err()
            .expect("no session: no store");
    let waited = asked.elapsed().as_secs();
    assert!((25..=45).contains(&waited), "the pool's wait: {waited} s");
    let refused = refused.to_string();
    assert!(
        refused.contains("timed out waiting for connection"),
        "{refused}"
    );
    assert!(refused.contains("error connecting to server"), "{refused}");
}
