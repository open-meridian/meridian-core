use prost::Message;

use super::*;

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

#[test]
fn quantities_read_as_the_chart_and_the_broker_write_them() {
    assert_eq!(quantity("8Gi"), Some(8 * GIB));
    assert_eq!(quantity("512Mi"), Some(512 * MIB));
    assert_eq!(quantity("1MB"), Some(MIB));
    assert_eq!(quantity("1G"), Some(1_000_000_000));
    assert_eq!(quantity("1048576"), Some(MIB));
    assert_eq!(quantity("lots"), None);
    assert_eq!(quantity(""), None);
}

#[test]
fn disk_warns_at_three_quarters_and_blocks_at_nine_tenths() {
    assert_eq!(judge_disk(GIB, Some(8 * GIB), None).verdict, Verdict::Ready);
    assert_eq!(
        judge_disk(6 * GIB + MIB, Some(8 * GIB), None).verdict,
        Verdict::Warning
    );
    let blocked = judge_disk(7 * GIB + 600 * MIB, Some(8 * GIB), None);
    assert_eq!(blocked.verdict, Verdict::Blocked);
    assert!(
        blocked.why.contains("grow the volume first"),
        "{}",
        blocked.why
    );
    // A database the chart does not bring: its operator's to watch.
    assert_eq!(judge_disk(GIB, None, None).verdict, Verdict::NotChecked);
}

/// Item 211: the dev deployment's database held 23.1 GiB on a `local-path`
/// volume declared 20 GiB, with 30 GiB free on the node's disk it is a
/// directory of, and its upgrade was blocked at 116% of a size nothing
/// enforces.
#[test]
fn disk_is_judged_by_the_free_space_where_storage_does_not_hold_it_to_its_volume() {
    let declared = 20 * GIB;
    let node = |free: u64| {
        Some(Filesystem {
            total: 100 * GIB,
            free,
        })
    };
    let held = 23 * GIB + 100 * MIB;
    let ready = judge_disk(held, Some(declared), node(30 * GIB));
    assert_eq!(ready.verdict, Verdict::Ready, "{}", ready.why);
    assert!(
        ready.why.contains("30.0 GiB free")
            && ready
                .why
                .contains("does not hold it to its 20.0 GiB volume"),
        "{}",
        ready.why
    );
    // The same shares, of what it holds and what is free to it: a migration
    // that will not fit still blocks.
    let warned = judge_disk(held, Some(declared), node(16 * GIB));
    assert_eq!(warned.verdict, Verdict::Warning, "{}", warned.why);
    let blocked = judge_disk(held, Some(declared), node(11 * GIB));
    assert_eq!(blocked.verdict, Verdict::Blocked, "{}", blocked.why);
    assert!(
        blocked.why.contains("free space on that filesystem first"),
        "{}",
        blocked.why
    );
    // And a small database on a full node is blocked, whatever was declared.
    assert_eq!(
        judge_disk(GIB, Some(declared), node(50 * MIB)).verdict,
        Verdict::Blocked
    );
    // No volume of the chart's: its operator's to watch, read or not.
    assert_eq!(
        judge_disk(GIB, None, node(GIB)).verdict,
        Verdict::NotChecked
    );
}

/// Review finding 3: the kubelet evicts pods as a node's filesystem nears a
/// tenth free, so that tenth is not the database's to grow into. 23 GiB with
/// 12 GiB free of 100 was called ready at 66%; 2 GiB of it is the database's.
#[test]
fn a_tenth_of_a_nodes_filesystem_is_left_to_the_node() {
    let judged = judge_disk(
        23 * GIB,
        Some(20 * GIB),
        Some(Filesystem {
            total: 100 * GIB,
            free: 12 * GIB,
        }),
    );
    assert_eq!(judged.verdict, Verdict::Blocked, "{}", judged.why);
    assert!(
        judged.why.contains("2.0 GiB of it past the tenth"),
        "{}",
        judged.why
    );
}

/// Review finding 4: a volume holds more than the database -- its WAL,
/// another database -- so one that is the database's own and nearly full
/// blocks though the database is under half its declared size.
#[test]
fn a_volume_of_its_own_is_judged_by_the_stricter_of_its_size_and_its_free_space() {
    let declared = 20 * GIB;
    let nearly_full = Some(Filesystem {
        total: 18 * GIB + 600 * MIB,
        free: 800 * MIB,
    });
    let blocked = judge_disk(9 * GIB, Some(declared), nearly_full);
    assert_eq!(blocked.verdict, Verdict::Blocked, "{}", blocked.why);
    assert!(
        blocked
            .why
            .contains("its 20.0 GiB volume has 800.0 MiB free")
            && blocked.why.contains("grow the volume first"),
        "{}",
        blocked.why
    );
    // Where the declared size binds -- the database alone on a filesystem a
    // little over it -- today's check, word for word.
    for held in [GIB, 16 * GIB, 19 * GIB] {
        let alone = Some(Filesystem {
            total: declared + 500 * MIB,
            free: declared + 500 * MIB - held,
        });
        assert_eq!(
            judge_disk(held, Some(declared), alone),
            judge_disk(held, Some(declared), None),
            "today's check, word for word"
        );
    }
}

/// The filesystem is read where a path is mounted, and not where none is.
#[test]
fn a_filesystem_is_read_where_it_is_mounted() {
    let here = Filesystem::at("/").expect("the root filesystem reads");
    assert!(here.total > 0 && here.free <= here.total);
    assert_eq!(Filesystem::at("/no/such/mount"), None);
}

#[test]
fn memory_past_its_limit_warns_and_connections_near_the_max_warn() {
    assert_eq!(
        judge_memory(128 * MIB, 4 * MIB, 100, 64, Some(GIB)).verdict,
        Verdict::Ready
    );
    assert_eq!(
        judge_memory(512 * MIB, 16 * MIB, 100, 64, Some(GIB)).verdict,
        Verdict::Warning
    );
    assert_eq!(judge_memory(1, 1, 1, 64, None).verdict, Verdict::NotChecked);
    assert_eq!(judge_connections(10, 100).verdict, Verdict::Ready);
    assert_eq!(judge_connections(95, 100).verdict, Verdict::Warning);
}

/// The chart's own database under the default profile, 256 locks for each of
/// 107 connections: warned past 1,284 months and stopped past 2,358, and
/// what it is told to raise to is more than the least the chart takes there.
#[test]
fn the_default_profiles_database_is_warned_and_stopped_by_its_own_lock_table() {
    let judged = |months| judge_lake_months(Ok(months), 107, 256);
    // 256 x 129 = 33,024 locks in all; 192 x 107 = 20,544 past 64 a connection.
    assert_eq!(judged(1_284).verdict, Verdict::Ready);
    let tight = judged(1_285);
    assert_eq!(tight.verdict, Verdict::Warning);
    let past = judged(2_359);
    assert_eq!(judged(2_358).verdict, Verdict::Warning);
    assert_eq!(past.verdict, Verdict::Blocked);
    for (found, raise) in [(&tight, "to 257 or more"), (&past, "to 417 or more")] {
        for said in [raise, "maxLocksPerTransaction", "the ha profile"] {
            assert!(found.why.contains(said), "{said}: {}", found.why);
        }
    }
    let at_has = judge_lake_months(Ok(100_000), 303, 512);
    assert!(!at_has.why.contains("the ha profile"), "{}", at_has.why);
}

/// The migration's backfills lock every month the lake keeps, 14 locks a
/// month to read them and 16 where they write, beside the 64 each connection
/// is left (v32). Only what the server's whole table can't hold blocks.
#[test]
fn a_lake_of_more_months_than_the_lock_table_holds_is_not_migrated() {
    // 512 x 122 = 62,464 locks in all, the server's own 22 processes' too;
    // 44,800 of them are past 64 a connection.
    let judged = |months, locks| judge_lake_months(Ok(months), 100, locks);
    let says = |found: &Finding, all: &[&str]| {
        for said in all {
            assert!(found.why.contains(said), "{said}: {}", found.why);
        }
    };
    assert_eq!(judged(2_800, 512).verdict, Verdict::Ready);
    let tight = judged(2_801, 512);
    assert_eq!(tight.verdict, Verdict::Warning);
    let raise = "max_locks_per_transaction to 513";
    says(
        &tight,
        &["2801 months", "39214", "44816", "62464", "44800", raise],
    );
    assert_eq!(judged(2_801, 513).verdict, Verdict::Ready);
    assert_eq!(judged(4_461, 512).verdict, Verdict::Warning);
    let past = judged(4_462, 512);
    assert_eq!(past.verdict, Verdict::Blocked);
    let raise = "max_locks_per_transaction to 778";
    says(
        &past,
        &["4462 months", "62468", "71392", "62464", "44800", raise],
    );
    // As Postgres ships it, with ten months and with more than it holds.
    let shipped = judged(10, 64);
    assert_eq!(shipped.verdict, Verdict::Warning);
    says(&shipped, &["max_locks_per_transaction to 66"]);
    // 64 x 122 = 7,808: 557 months are read in 7,798 and 558 in 7,812.
    assert_eq!(judged(450, 64).verdict, Verdict::Warning);
    assert_eq!(judged(557, 64).verdict, Verdict::Warning);
    assert_eq!(judged(558, 64).verdict, Verdict::Blocked);
    assert_eq!(judge_lake_months(Ok(0), 100, 64).verdict, Verdict::Ready);
    let unread = judge_lake_months(Err("no answer".to_string()), 100, 512);
    assert_eq!(unread.verdict, Verdict::Warning);
    assert!(unread.why.contains("no answer"), "{}", unread.why);
}

#[test]
fn the_lakes_other_databases_are_said_not_to_be_counted() {
    assert!(lakes_not_counted(0).is_none());
    let said = lakes_not_counted(2).unwrap();
    assert_eq!(
        (said.check, said.verdict),
        ("lake_months", Verdict::Warning)
    );
    assert!(said.why.contains("2 other database(s)"), "{}", said.why);
}

/// Ruled 2026-11-08, built in contract v30's stage E: the brought ha
/// database's memory is what this judge counts at the max_connections the
/// chart derives with the lake's write-ahead writer counted, and since PO
/// items 104 and 106 the lake's and the book's members at the most writer
/// groups they allow, 2 by default -- 303, Postgres's default shared buffers
/// and work memory -- and its lock table at 512 locks a transaction, with a
/// quarter's room, rounded up to 64 MiB: 1792Mi (the chart's
/// databaseMemoryLimit). Before stage E, 1 GiB held 213 connections' count
/// at 96%.
#[test]
fn the_ha_databases_memory_is_this_judges_count_with_a_quarters_room() {
    // The lock table, 66.02 MiB, counted by the chart in whole MiB.
    let counted = 128 * MIB + 4 * MIB * 303 + 67 * MIB;
    assert_eq!(counted, 1407 * MIB);
    let limit = (counted * 5 / 4).div_ceil(64 * MIB) * 64 * MIB;
    assert_eq!(limit, 1792 * MIB, "the chart's 1792Mi");
    let judged = judge_memory(128 * MIB, 4 * MIB, 303, 512, Some(limit));
    assert_eq!(judged.verdict, Verdict::Ready);
    assert!(judged.why.contains("(78%)"), "{}", judged.why);
    let before = judge_memory(128 * MIB, 4 * MIB, 213, 64, Some(GIB));
    assert!(before.why.contains("(96%)"), "{}", before.why);
}

/// The lock table is counted, at the size Postgres 16 gave it when measured
/// at 107 and 303 connections and at 64, 512 and 1,024 locks a transaction.
/// So 1 GiB at 512 locks holds 212 connections' count, where without the
/// table it held 224.
#[test]
fn the_lock_table_counts_toward_the_databases_memory() {
    // What raising 64 to 512, and 64 to 1,024, added to shared memory.
    for (connections, locks, added) in [
        (107, 512, 22.8),
        (107, 1024, 48.8),
        (303, 512, 55.9),
        (303, 1024, 119.8),
    ] {
        let counted = (lock_table(locks, connections) - lock_table(64, connections)) as f64;
        let over = counted / MIB as f64 / added;
        assert!(
            (1.0..1.05).contains(&over),
            "{connections}, {locks}: {over}"
        );
    }
    let at = |connections| judge_memory(128 * MIB, 4 * MIB, connections, 512, Some(GIB));
    assert_eq!(at(107).verdict, Verdict::Ready);
    assert_eq!(at(212).verdict, Verdict::Ready);
    assert_eq!(at(213).verdict, Verdict::Warning);
    assert!(
        at(107).why.contains("(512 a transaction)"),
        "{}",
        at(107).why
    );
}

#[test]
fn a_bus_answer_near_the_brokers_limit_warns_and_past_it_blocks() {
    assert_eq!(judge_answer("a", 100 * 1024, MIB).verdict, Verdict::Ready);
    assert_eq!(judge_answer("a", 800 * 1024, MIB).verdict, Verdict::Warning);
    assert_eq!(
        judge_answer("a", 1000 * 1024, MIB).verdict,
        Verdict::Blocked
    );
}

#[test]
fn a_newer_database_is_a_downgrade_and_pending_migrations_warn() {
    assert_eq!(
        judge_schema("lake", Some(5), 4, &[]).verdict,
        Verdict::Blocked
    );
    let pending = judge_schema("lake", Some(3), 4, &[(4, "quality")]);
    assert_eq!(pending.verdict, Verdict::Warning);
    assert!(pending.why.contains("4 quality"), "{}", pending.why);
    assert_eq!(
        judge_schema("lake", Some(4), 4, &[]).verdict,
        Verdict::Ready
    );
    assert_eq!(judge_schema("lake", None, 4, &[]).verdict, Verdict::Ready);
}

#[test]
fn a_migration_that_drops_renames_or_deletes_is_not_additive() {
    assert_eq!(
        not_additive(
            "CREATE TABLE IF NOT EXISTS t (a int);\nALTER TABLE t ADD COLUMN IF NOT EXISTS b int;"
        ),
        None
    );
    assert_eq!(
        not_additive("-- we never DROP TABLE here\nCREATE INDEX i ON t (a);"),
        None
    );
    assert_eq!(not_additive("DROP TABLE old;"), Some("drops a table"));
    assert_eq!(
        not_additive("alter table t drop column a;"),
        Some("drops a column")
    );
    assert_eq!(
        not_additive("ALTER TABLE t RENAME TO u;"),
        Some("renames something")
    );
    assert_eq!(
        not_additive("ALTER TABLE t ALTER COLUMN a TYPE bigint;"),
        Some("changes a column's type or makes it required")
    );
    assert_eq!(
        not_additive("DELETE FROM t WHERE a = 1;"),
        Some("deletes rows")
    );
    let judged = judge_additive(&[
        ("lake".into(), 4, "quality", "CREATE TABLE x (a int);"),
        ("street store".into(), 9, "cleanup", "DROP TABLE y;"),
    ]);
    assert_eq!(judged.verdict, Verdict::Warning);
    assert!(
        judged.why.contains("street store 9 cleanup drops a table"),
        "{}",
        judged.why
    );
    assert_eq!(judge_additive(&[]).verdict, Verdict::Ready);
}

#[test]
fn pending_migrations_name_their_stores_and_the_way_back() {
    // Each additive: still ready, and it says which stores the release
    // before will not start on, and how to go back.
    let judged = judge_additive(&[
        ("dashboard".into(), 18, "a", "CREATE TABLE s (a int);"),
        ("lake".into(), 33, "b", "ALTER TABLE t ADD COLUMN b int;"),
        ("lake".into(), 34, "c", "CREATE INDEX i ON t (b);"),
    ]);
    assert_eq!(judged.verdict, Verdict::Ready);
    assert_eq!(
        judged.why,
        "3 pending migration(s), each additive, in: dashboard, lake. Once they are applied, an earlier release \
         does not start on those stores: after a rollback, upgrade again, or restore a backup taken before \
         the upgrade"
    );
    // Not additive: the warning and its backup advice stay, with the same.
    let judged = judge_additive(&[
        ("config".into(), 36, "a", "CREATE TABLE t (a int);"),
        ("bor".into(), 18, "b", "DROP TABLE old;"),
    ]);
    assert_eq!(judged.verdict, Verdict::Warning);
    assert_eq!(
        judged.why,
        "not additive: bor 18 b drops a table. Once the pending migrations are applied, an earlier release does \
         not start on: config, bor; after a rollback, upgrade again, or restore a backup taken before the \
         upgrade, so take a backup first"
    );
    assert_eq!(judge_additive(&[]).why, "no migration pending");
}

#[test]
fn every_migration_this_release_carries_is_judged() {
    // What this release itself would run against a database a release
    // behind: each named, none failing to read.
    for store in [
        "configuration store",
        "street store",
        "book of record",
        "lake",
        "dashboard",
    ] {
        let (table, migrations) = migrations_of(store).unwrap();
        assert!(table.ends_with("schema_migration"), "{store}");
        assert!(!migrations.is_empty(), "{store}");
        let versions: Vec<i64> = migrations.iter().map(|m| m.0).collect();
        let mut sorted = versions.clone();
        sorted.sort();
        assert_eq!(versions, sorted, "{store}'s migrations are in order");
    }
    assert!(migrations_of("instrument store").is_none());
}

#[test]
fn a_template_this_release_reads_differently_is_named() {
    let template = meridian_domain::v1::SecurityTemplate {
        template_id: "TPL-1".into(),
        template_version: "1".into(),
        name: "Listed option".into(),
        calculation_package: Some(meridian_domain::v1::CalculationPackage {
            model_id: "american_binomial".into(),
            model_version: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let bytes = template.encode_to_vec();
    let fine = judge_templates(&[("TPL-1".into(), "1".into(), bytes.clone())]);
    assert_eq!(fine.verdict, Verdict::Ready, "{}", fine.why);
    // A field this release does not know (number 999, a string), appended.
    let mut newer = bytes.clone();
    newer.extend_from_slice(&[0xBA, 0x3E, 0x02, b'h', b'i']);
    let judged = judge_templates(&[("TPL-1".into(), "2".into(), newer)]);
    assert_eq!(judged.verdict, Verdict::Warning);
    assert!(judged.why.contains("does not read"), "{}", judged.why);
    let unknown_model = meridian_domain::v1::SecurityTemplate {
        calculation_package: Some(meridian_domain::v1::CalculationPackage {
            model_id: "heston".into(),
            ..Default::default()
        }),
        ..template
    };
    let judged = judge_templates(&[("TPL-1".into(), "3".into(), unknown_model.encode_to_vec())]);
    assert!(
        judged.why.contains("names the model heston"),
        "{}",
        judged.why
    );
}

#[test]
fn a_backup_older_than_a_day_or_none_warns() {
    let now = 10 * 86_400 * 1_000_000_000_i64;
    assert_eq!(
        judge_backups(Some(now - 3_600 * 1_000_000_000), true, true, now).verdict,
        Verdict::Ready
    );
    assert_eq!(
        judge_backups(Some(now - 2 * 86_400 * 1_000_000_000), true, true, now).verdict,
        Verdict::Warning
    );
    assert_eq!(
        judge_backups(None, true, true, now).verdict,
        Verdict::Warning
    );
    assert!(judge_backups(None, false, false, now)
        .why
        .contains("no backup is configured"));
    // Kept on the administrator's own claim: not mounted, not judged.
    assert_eq!(
        judge_backups(None, true, false, now).verdict,
        Verdict::NotChecked
    );
}

#[test]
fn the_whole_answers_the_worst_and_a_check_not_made_never_passes_or_fails() {
    let ready = finding("a", Verdict::Ready, "");
    let not = finding("b", Verdict::NotChecked, "");
    let warn = finding("c", Verdict::Warning, "");
    let block = finding("d", Verdict::Blocked, "");
    assert_eq!(overall(&[ready.clone(), not.clone()]), Verdict::Ready);
    assert_eq!(overall(&[ready.clone(), warn.clone()]), Verdict::Warning);
    assert_eq!(overall(&[warn, block, not]), Verdict::Blocked);
    let report = report_json("0.1.0", &[ready]);
    assert_eq!(report["preflight"], "ready");
    assert_eq!(report["checks"][0]["check"], "a");
}

#[test]
fn nothing_configured_yet_is_said_and_answers_without_a_database() {
    let findings = run(&Inputs {
        max_payload: MIB,
        now_ns: 1,
        ..Default::default()
    });
    assert!(findings
        .iter()
        .any(|f| f.check == "database" && f.verdict == Verdict::NotChecked));
    assert_ne!(overall(&findings), Verdict::Blocked);
}

// A hook's pod is new at every upgrade, and its first connections can be
// refused before the cluster's network policy admits it (CI run
// 40423226625): the database is waited for, as every component waits for
// its own, and one that never answers still blocks, saying why.

#[test]
fn a_database_refused_at_first_is_waited_for() {
    let mut tries = 0;
    let answered = answering(
        "the test's database",
        Instant::now() + Duration::from_secs(5),
        Duration::from_millis(1),
        || {
            tries += 1;
            if tries < 4 {
                Err("error connecting to server: Connection refused".to_string())
            } else {
                Ok(tries)
            }
        },
    );
    assert_eq!(answered, Ok(4));
}

#[test]
fn a_database_that_never_answers_is_given_up_on_with_its_last_reason() {
    let mut tries = 0;
    let answered: Result<(), String> = answering(
        "the test's database",
        Instant::now() + Duration::from_millis(30),
        Duration::from_millis(5),
        || {
            tries += 1;
            Err(format!("refused, attempt {tries}"))
        },
    );
    let why = answered.unwrap_err();
    assert!(tries > 1, "{tries}");
    assert!(
        why.starts_with(&format!("refused, attempt {tries}")),
        "{why}"
    );
    assert!(why.contains("waited"), "{why}");
    // Past its limit it is still asked once.
    let mut once = 0;
    let late: Result<(), String> = answering(
        "the test's database",
        Instant::now(),
        Duration::from_millis(5),
        || {
            once += 1;
            Err("refused".to_string())
        },
    );
    assert_eq!((once, late), (1, Err("refused".to_string())));
}

#[test]
fn a_database_that_does_not_answer_blocks_and_says_why() {
    // A port nothing listens on: refused, as the k3d cluster refused the
    // hook's first connections.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let findings = run(&Inputs {
        stores: vec![(
            "configuration store",
            format!("postgres://nobody:nothing@127.0.0.1:{port}/none"),
        )],
        max_payload: MIB,
        now_ns: 1,
        database_waits_at_most: Duration::from_millis(50),
        ..Default::default()
    });
    let database = findings.iter().find(|f| f.check == "database").unwrap();
    assert_eq!(database.verdict, Verdict::Blocked, "{database:?}");
    assert!(
        database.why.starts_with(
            "the configuration store's database does not answer: error connecting to server: "
        ),
        "{database:?}"
    );
    // The cause, not only the kind: the client's own words stop at "error
    // connecting to server", which is all CI's first run said.
    assert!(
        database.why.to_lowercase().contains("refused"),
        "{database:?}"
    );
    assert!(
        !database.why.contains("nothing"),
        "the password is never said: {database:?}"
    );
    assert_eq!(overall(&findings), Verdict::Blocked);
}

#[test]
fn a_component_login_not_made_is_named_with_the_sql_that_makes_it_and_warns() {
    let all = judge_logins(&[], "meridian_app", false);
    assert_eq!(all.verdict, Verdict::Ready);
    // On the database this chart brings, this upgrade's migration makes them.
    let brought = judge_logins(
        &["meridian_lake".into(), "meridian_bor".into()],
        "meridian_app",
        true,
    );
    assert_eq!(brought.verdict, Verdict::Warning, "{}", brought.why);
    // The dashboard's alone, on one somebody else runs: it holds no seat.
    let dashboard = judge_logins(&["meridian_dashboard".into()], "firm_app", false);
    assert_eq!(dashboard.verdict, Verdict::Warning, "{}", dashboard.why);
    assert!(
        dashboard
            .why
            .contains("CREATE ROLE meridian_dashboard LOGIN")
            && dashboard.why.contains("IN ROLE firm_app"),
        "{}",
        dashboard.why
    );
}

/// The coordinator and the CTO, 2026-12-13 (A1): on a database somebody
/// else runs, a seat holder's login not made blocks the upgrade before
/// anything changes, named with the SQL that makes it as a member of the
/// serving role the deployment was given; before, it warned, and the
/// upgrade's migrate stopped at its seed past migrations already applied.
#[test]
fn a_seat_holders_login_not_made_on_a_database_somebody_else_runs_blocks() {
    let missing = judge_logins(
        &["meridian_lake".into(), "meridian_bor".into()],
        "firm_app",
        false,
    );
    assert_eq!(missing.verdict, Verdict::Blocked, "{}", missing.why);
    assert!(
        missing.why.contains("meridian_lake, meridian_bor")
            && missing.why.contains("CREATE ROLE meridian_bor LOGIN")
            && missing.why.contains("IN ROLE firm_app")
            && !missing.why.contains("GRANT EXECUTE"),
        "{}",
        missing.why
    );
}

/// What the chart's hook gives where it brings a database at `host` of
/// size `size`, as [`Inputs::from_env`] reads it.
fn bringing(host: &str, size: &str) -> Inputs {
    Inputs {
        brought_host: Some(host.to_string()),
        volume: quantity(size),
        ..Inputs::default()
    }
}

const BROUGHT: &str = "meridian-database.meridian.svc.cluster.local";

/// Review verify-b1-pr2-r3 N2 (a): the chart brings a database and a store
/// is on one somebody else runs. A seat holder's login missing there
/// blocks: the migrate makes no login on it, by the same rule, and would
/// stop at its seed. Before, a brought database anywhere made every
/// database brought, and it warned.
#[test]
fn a_seat_holders_login_missing_on_a_database_beside_the_brought_one_blocks() {
    let inputs = bringing(BROUGHT, "20Gi");
    let elsewhere: postgres::Config = "postgres://firm_app:secret@db.firm.example:5432/meridian"
        .parse()
        .unwrap();
    let judged = judge_logins(
        &["meridian_bor".into()],
        "firm_app",
        inputs.brings(&elsewhere),
    );
    assert_eq!(judged.verdict, Verdict::Blocked, "{}", judged.why);
    // The brought one beside it still warns: its migrate makes them.
    let ours: postgres::Config = format!("postgres://meridian_app:secret@{BROUGHT}:5432/meridian")
        .parse()
        .unwrap();
    let judged = judge_logins(
        &["meridian_bor".into()],
        "meridian_app",
        inputs.brings(&ours),
    );
    assert_eq!(judged.verdict, Verdict::Warning, "{}", judged.why);
}

/// Review verify-b1-pr2-r3 N2 (b): a brought database whose size the chart
/// gives empty or unreadable is still the brought one, by its host, short
/// or whole: a login missing there warns, since this upgrade's migrate
/// makes it. Before, no size read meant not brought, and it blocked.
#[test]
fn a_brought_database_with_no_size_read_does_not_block_on_a_login() {
    for size in ["", "twenty"] {
        let inputs = bringing(BROUGHT, size);
        assert_eq!(inputs.volume, None, "{size:?} reads as no size");
        for host in [BROUGHT, "meridian-database"] {
            let ours: postgres::Config = format!("postgres://meridian_app:secret@{host}/meridian")
                .parse()
                .unwrap();
            let judged = judge_logins(
                &["meridian_bor".into(), "meridian_lake".into()],
                "meridian_app",
                inputs.brings(&ours),
            );
            assert_eq!(judged.verdict, Verdict::Warning, "{host}: {}", judged.why);
        }
    }
    // And where the chart brings none, nothing is brought.
    let ours: postgres::Config = "postgres://a:b@meridian-database/meridian".parse().unwrap();
    assert!(!Inputs::default().brings(&ours));
}

/// The review of v31a-core-2 (review-core-2c, finding 1): a launched plugin
/// keeps the sidecar it was launched with, and one launched before
/// per-credential inboxes asks on `_INBOX.<nuid>`, which this release's
/// grants refuse. Preflight answered Ready over it. It blocks on exactly
/// those, told by the label the launcher's template stamps, whatever the
/// image: a later upgrade over a labelled plugin is not blocked.
#[test]
fn a_launched_plugin_from_before_per_credential_inboxes_blocks_the_upgrade() {
    let sidecar = |instance: &str, image: &str, inboxes: &str| Sidecar {
        instance: instance.into(),
        image: image.into(),
        inboxes: inboxes.into(),
    };
    let older = "ghcr.io/open-meridian/meridian-core:a1b2c3d";
    let launched = vec!["custody-1".to_string(), "reporting-1".to_string()];
    let sidecars = Sidecars {
        running: vec![
            sidecar("custody-1", older, ""),
            sidecar("reporting-1", older, "per-credential"),
        ],
    };
    let blocked = judge_plugins(&launched, Some(&sidecars));
    assert_eq!(blocked.verdict, Verdict::Blocked, "{}", blocked.why);
    assert!(
        blocked
            .why
            .contains(&format!("custody-1 (sidecar {older})")),
        "{}",
        blocked.why
    );
    assert!(!blocked.why.contains("reporting-1"), "{}", blocked.why);
    assert!(
        blocked
            .why
            .contains("Stop them, upgrade, launch them again"),
        "{}",
        blocked.why
    );

    // Labelled on an older image, or with no Deployment running: Ready.
    let labelled = Sidecars {
        running: vec![sidecar("reporting-1", older, "per-credential")],
    };
    assert_eq!(
        judge_plugins(&launched, Some(&labelled)).verdict,
        Verdict::Ready
    );
    // None launched.
    assert_eq!(judge_plugins(&[], Some(&sidecars)).verdict, Verdict::Ready);
    // Run by hand, nothing read of the cluster: not checked, never Ready.
    assert_eq!(judge_plugins(&launched, None).verdict, Verdict::NotChecked);
}

#[test]
fn the_sidecars_read_as_the_chart_writes_them() {
    assert_eq!(Sidecars::read(false, Some("a=b=".into())), None);
    assert_eq!(
        Sidecars::read(
            true,
            Some("custody-1=r:old=  reporting-1=r@sha256:00=per-credential nonsense".into())
        ),
        Some(Sidecars {
            running: vec![
                Sidecar {
                    instance: "custody-1".into(),
                    image: "r:old".into(),
                    inboxes: "".into(),
                },
                Sidecar {
                    instance: "reporting-1".into(),
                    image: "r@sha256:00".into(),
                    inboxes: "per-credential".into(),
                },
            ],
        })
    );
    assert_eq!(
        Sidecars::read(true, None),
        Some(Sidecars { running: vec![] })
    );
}

/// Review-within: each attempt at a store's database had its TCP connect
/// bounded and nothing after it, so a server that accepted and said nothing
/// held the preflight past its deadline, for good.
#[test]
fn a_database_that_accepts_and_says_nothing_is_given_up_on_by_the_deadline() {
    let (port, _ended) = crate::reach::fakes::silent();
    let url = format!("postgres://nobody@127.0.0.1:{port}/none?sslmode=disable");
    let (tell, told) = std::sync::mpsc::channel();
    let began = Instant::now();
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(1);
        let _ = tell.send(read_only("configuration store", &url, deadline).map(drop));
    });
    let read = told
        .recv_timeout(Duration::from_secs(8))
        .expect("the attempt was still out 7 s past the deadline: nothing bounds it");
    assert!(
        began.elapsed() >= Duration::from_secs(4),
        "{:?}",
        began.elapsed()
    );
    assert_eq!(
        read.unwrap_err(),
        "no connection within 5s: the attempt was given up on"
    );
}

/// B12: a store database holding another book's or lake's tables in another
/// schema is blocked by name; the stores a database may hold more of are
/// not looked at.
#[test]
fn b12_another_books_or_lakes_tables_in_another_schema_block_by_name() {
    assert_eq!(
        once_a_database("book of record"),
        Some("book_partition_head")
    );
    assert_eq!(once_a_database("lake"), Some("lake_change_head"));
    assert_eq!(once_a_database("street store"), None);
    assert_eq!(judge_store_schemas("lake", &[]).verdict, Verdict::Ready);
    let blocked = judge_store_schemas("book of record", &["tenant_b".into()]);
    assert_eq!(blocked.verdict, Verdict::Blocked);
    assert!(
        blocked.why.contains("schema tenant_b")
            && blocked.why.contains("One book of record to a database"),
        "{}",
        blocked.why
    );
}
