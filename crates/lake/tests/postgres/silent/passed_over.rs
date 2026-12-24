//! Rows the stream's place never moves past: one behind another database's
//! refusal, one in this writer's own other database, and one two writer
//! groups hold opposite licences for.

use super::*;

/// One write with a row in each of a dataset's ranges, written in two
/// databases: the first holds its range short of its last move's close, the
/// second doesn't answer. The batch is refused, its place not moved. Before,
/// the first's answer alone was heard, which the stream passes over, and the
/// second's row was recorded nowhere.
#[test]
fn a_silent_databases_rows_are_never_passed_over_behind_a_range_held_in_another() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (a, replaced_by, member) = one_group_in_two_databases("behind");
    // A high subject that replaced nothing: no anchor is read for it.
    let high = (0..)
        .map(|n| unique(&format!("plain-{n}")))
        .find(|subject| meridian_lake::range::hash(subject) >= 0x8000)
        .unwrap();
    assert_ne!(high, replaced_by);
    let upper = format!("{}/8000-ffff", a.dataset);
    member.database(0).hold_stated(
        &upper,
        meridian_changes::not_served(&upper, "short of its last move's close"),
    );
    let (_served, mut writer) = streaming(member, &[&a.dataset]);
    let write = two_rows(&a.dataset, [("b1", &high), ("b2", &a.low)], 1);
    let mut second = postgres::Client::connect(&a.urls[1], postgres::NoTls).unwrap();
    second
        .batch_execute("ALTER TABLE lake_latest RENAME TO lake_latest_away")
        .unwrap();
    let taken = writer.take(vec![write.clone()]).map(drop);
    second
        .batch_execute("ALTER TABLE lake_latest_away RENAME TO lake_latest")
        .unwrap();
    assert!(
        taken.is_err() && writer.next() == 1,
        "b2 passed over: {taken:?}, next {}",
        writer.next()
    );
    writer.reread().unwrap();
    assert_eq!(writer.next(), 1, "its place was committed");
    // Once the second answers, the held range's refusal is the write's.
    let refused = writer.take(vec![write]).expect("taken").remove(0).1;
    let refused = refused.expect_err("its first range is held");
    assert!(refused.contains(&upper), "{refused}");
    assert_eq!(versions(&a.urls[1], &a.dataset, "b2"), 1);
}

/// [`a_callers_write`], of two rows of `dataset`: each its key and subject.
fn two_rows(
    dataset: &str,
    rows: [(&str, &str); 2],
    sequence: u64,
) -> meridian_lake::write_ahead::Taken {
    let rows = rows.map(|(key, subject)| trade(dataset, key, subject, 7_100));
    one_write_of(dataset, rows.into(), sequence)
}

/// [`a_callers_write`] in `dataset`'s chain, of `rows`, whichever datasets
/// they are of.
fn one_write_of(
    dataset: &str,
    rows: Vec<Observation>,
    sequence: u64,
) -> meridian_lake::write_ahead::Taken {
    use prost::Message;
    let key = rows[0].meta().row_key.clone();
    let mut write = a_callers_write(dataset, &key, rows[0].subject(), sequence, 5_000);
    let trades = rows.into_iter().map(|row| match row {
        Observation::Trade(trade) => *trade,
        _ => unreachable!(),
    });
    write.envelope.payload = meridian_domain::v1::RecordTradesRequest {
        trades: trades.collect(),
        want_id: String::new(),
    }
    .encode_to_vec();
    write
}

/// `dataset` recorded on in database `d` by writer group 0, rows 1 to `n`.
fn recorded_in(lake: &Lake, d: usize, dataset: &str, subject: &str, n: i64) {
    let writer = PostgresStore::connect(&lake.urls[d], 1)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    writer.adopt().unwrap();
    for n in 1..=n {
        writer
            .record(dataset, vec![day(dataset, subject, n)], 1_000 + n)
            .unwrap();
    }
}

/// Database `d` silent from now until a transaction in database `other`,
/// open while `d` is asked, has ended: `d` answers what follows it. That
/// transaction by its session and its start, whatever it runs meanwhile.
fn silent_until_answered(lake: &Lake, d: usize, other: usize) -> std::thread::JoinHandle<()> {
    let mut silence = lake.silent(d);
    let asked: String = silence
        .query_one("SELECT current_database()::text", &[])
        .unwrap()
        .get(0);
    let mut watch = postgres::Client::connect(&lake.urls[other], postgres::NoTls).unwrap();
    std::thread::spawn(move || {
        let until = std::time::Instant::now() + Duration::from_secs(30);
        let mut seen: Option<(i32, String)> = None;
        while std::time::Instant::now() < until {
            let open: Vec<(i32, String, bool)> = watch
                .query(
                    "SELECT pid, xact_start::text,
                            state = 'idle in transaction' AND EXISTS (
                                SELECT 1 FROM pg_stat_activity asked
                                 WHERE asked.datname = $1 AND asked.wait_event_type = 'Lock')
                       FROM pg_stat_activity
                      WHERE datname = current_database() AND xact_start IS NOT NULL",
                    &[&asked],
                )
                .unwrap()
                .iter()
                .map(|row| (row.get(0), row.get(1), row.get(2)))
                .collect();
            match &seen {
                Some((pid, began)) if !open.iter().any(|(p, b, _)| (p, b) == (pid, began)) => break,
                Some(_) => {}
                None => {
                    let waits = open.into_iter().find(|(.., waits)| *waits);
                    seen = waits.map(|(pid, began, _)| (pid, began));
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(silence);
        assert!(seen.is_some(), "database {other} was never written to");
    })
}

/// A dataset the record places in this writer group's own database, an old
/// open row of it left in its other one by a failover: the first look finds
/// its own database silent and goes to the old row. "Placed elsewhere" is
/// then this same writer's to record, so the batch is refused, its place not
/// moved, and recorded at home once that answers. Before, the write was
/// passed over as another writer's.
#[test]
fn a_write_routed_to_this_writers_other_database_is_never_passed_over_as_placed_elsewhere() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "home");
    recorded_in(&lake, 0, &dataset, &subject, 2);
    // Another of this writer's stands in the second database: raised there.
    let (other, _) = lake.standing_in(1, "beside");
    let (_record, _stores, member) = seated(&lake, &[(&dataset, 0), (&other, 1)], &[]);
    let (_served, mut writer) = streaming(member, &[&dataset]);
    let write = a_callers_write(&dataset, "p1", &subject, 1, 5_000);
    let silence = silent_until_answered(&lake, 0, 1);
    let taken = writer.take(vec![write.clone()]).map(drop);
    silence.join().unwrap();
    assert!(
        taken.is_err() && writer.next() == 1,
        "p1 passed over: {taken:?}, next {}",
        writer.next()
    );
    writer.reread().unwrap();
    assert_eq!(writer.next(), 1, "its place was committed");
    writer
        .take(vec![write])
        .expect("taken")
        .remove(0)
        .1
        .unwrap();
    assert_eq!(versions(&lake.urls[0], &dataset, "p1"), 1, "at home");
    assert_eq!(versions(&lake.urls[1], &dataset, "p1"), 0, "one history");
}

/// The same, its own database having lost its row and the old one held as the
/// record had it at the raise, whose take did not answer it: held at the
/// raise, and asked of the record again before the write, it is this
/// writer's own to record still, and the batch waits for a person.
#[test]
fn a_range_held_for_this_writers_other_database_is_never_passed_over() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "held");
    let (_record, _stores, member) = seated(&lake, &[], &[(&dataset, 0)]);
    member
        .take_over(&meridian_changes::TookOver {
            token: Some(meridian_changes::token::Token {
                generation: 1,
                epoch: 99,
            }),
            ..meridian_changes::TookOver::unnamed("a take that does not answer it")
        })
        .unwrap();
    let words = member
        .database(1)
        .record(&dataset, vec![day(&dataset, &subject, 3)], 2_000)
        .expect_err("not raised");
    assert!(
        matches!(words, StoreError::Unavailable(_)) && words.to_string().contains("database 0"),
        "{words:?}"
    );
    let (_served, mut writer) = streaming(member, &[&dataset]);
    let write = a_callers_write(&dataset, "p1", &subject, 1, 5_000);
    let taken = writer.take(vec![write]).map(drop);
    assert!(
        taken.is_err() && writer.next() == 1,
        "p1 passed over: {taken:?}, next {}",
        writer.next()
    );
}

/// The versions of `key` each range of `dataset` holds in the database at
/// `url`.
fn placed(url: &str, dataset: &str, key: &str) -> Vec<(String, i64)> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT partition, count(*) FROM lake_row
              WHERE dataset = $1 AND row_key = $2 GROUP BY 1 ORDER BY 1",
            &[&dataset, &key],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Each version of `key` of `dataset` the database at `url` holds, in order:
/// its range, its version and its subject.
fn each_version(url: &str, dataset: &str, key: &str) -> Vec<(String, i64, String)> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT partition, version, subject FROM lake_row
              WHERE dataset = $1 AND row_key = $2 ORDER BY sequence",
            &[&dataset, &key],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// A new key's row under the first of `subjects` and its restatement under
/// the second, both in `range`, as [`each_version`] reads them.
fn begun_and_restated(range: &str, subjects: [&str; 2]) -> [(String, i64, String); 2] {
    [(1, subjects[0]), (2, subjects[1])]
        .map(|(version, subject)| (range.to_string(), version, subject.to_string()))
}

/// Two writer groups' members of a dataset split between them, group 1's the
/// lower half: key k1 first recorded there under a subject since replaced by
/// one of the upper half's, group 0's, and k2 the other way about.
struct Crossed {
    url: Scratch,
    /// Group 0's member and group 1's.
    members: [Arc<PostgresStore>; 2],
    dataset: String,
    /// The lower half.
    lower: String,
    /// k1's subject now, and k2's: each hashes to the other's half.
    now: [String; 2],
    /// k1's first subject, which the first of those replaced.
    was: String,
    /// Every range's head, where a reader's own watermark stands.
    read: BTreeMap<String, u64>,
}

fn crossed(tag: &str) -> Crossed {
    use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
    let (url, zero, one, dataset, lower, _, low, high) = two_groups_and_a_split(tag);
    let (low_now, high_was) = halves_of(&format!("{tag}-2"));
    let first = vec![
        trade(&dataset, "k1", &low, 7_100),
        trade(&dataset, "k2", &high_was, 7_100),
    ];
    zero.record(&dataset, first, 2_000).unwrap();
    let mover = Mover::new(
        vec![zero.clone()],
        zero.groups(),
        Settings::default(),
        Arc::new(SystemClock),
    );
    assert!(mover.begin(&lower));
    let ended = mover.run(&lower, 1, &Asked::default()).unwrap();
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    zero.keep_alias(&low, &high, 2_500).unwrap();
    zero.keep_alias(&high_was, &low_now, 2_500).unwrap();
    let members = [zero, one];
    for member in &members {
        member.adopt().unwrap();
        member.read_owners().unwrap();
    }
    Crossed {
        read: members[0].heads().unwrap(),
        url,
        members,
        dataset,
        lower,
        now: [high, low_now],
        was: low,
    }
}

impl Crossed {
    /// `writes` taken from the stream in one batch by each group's writer,
    /// with its licence ([`Self::taken_by`]).
    fn taken(
        &self,
        writes: &[meridian_lake::write_ahead::Taken],
        licences: [meridian_domain::v1::EntitlementsChangedEvent; 2],
    ) -> [(Result<(), String>, u64); 2] {
        std::array::from_fn(|group| self.taken_by(group, writes, &licences[group]))
    }

    /// `writes` taken in one batch by `group`'s writer, on from its place:
    /// the first refusal it answered, and the place it goes on from.
    fn taken_by(
        &self,
        group: usize,
        writes: &[meridian_lake::write_ahead::Taken],
        licence: &meridian_domain::v1::EntitlementsChangedEvent,
    ) -> (Result<(), String>, u64) {
        let member = &self.members[group];
        let (_bus, served) =
            ha_lake_and_bus(member.clone(), member.groups(), "coinbase-1", &self.dataset);
        served.configured(licence);
        let mut writer =
            meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
        let said = match writer.take(writes.to_vec()) {
            Ok(answers) => answers.into_iter().try_for_each(|(_, said)| said.map(drop)),
            Err(refused) => Err(refused.to_string()),
        };
        writer.reread().unwrap();
        (said, writer.next())
    }

    /// Each group's member served on one broker, with its licence, a write
    /// handed on between them.
    fn serving(
        &self,
        licences: [meridian_domain::v1::EntitlementsChangedEvent; 2],
    ) -> Vec<(Arc<meridian_bus::Bus>, Arc<meridian_lake::service::Lake>)> {
        let broker = Arc::new(crate::placing::Handing::default());
        (self.members.iter().zip(&licences))
            .map(|(member, licence)| {
                let groups = member.groups();
                let (bus, served) = ha_lake_on(
                    broker.clone(),
                    member.clone(),
                    groups,
                    "coinbase-1",
                    &self.dataset,
                );
                served.configured(licence);
                bus.hand_writes_on(
                    meridian_lake::service::INTERNAL_RECORD,
                    groups.mine(),
                    meridian_lake::service::is_record_write,
                );
                (bus, served)
            })
            .collect()
    }

    /// The upper half, group 0's.
    fn upper(&self) -> String {
        format!("{}/8000-ffff", self.dataset)
    }

    /// The versions of `key` each range holds.
    fn placed(&self, key: &str) -> Vec<(String, i64)> {
        placed(&self.url, &self.dataset, key)
    }

    /// The range each serve of a row of `subject` is found in by a reader
    /// catching up: it reads every range of the dataset on from its watermark.
    fn caught_up(&self, subject: &str) -> Vec<String> {
        let store = &self.members[0];
        let mut found = Vec::new();
        for (range, after) in &self.read {
            if !meridian_lake::range::is_of(range, &self.dataset) {
                continue;
            }
            let page = store
                .read_changes(range, *after, meridian_changes::PAGE_MOST)
                .unwrap();
            assert!(
                page.changes.last().map_or(*after, |last| last.sequence) >= page.head,
                "one page"
            );
            for change in page.changes {
                let body = String::from_utf8_lossy(&change.body);
                if change.kind == "served" && body.contains(&format!("{subject:?}")) {
                    found.push(range.clone());
                }
            }
        }
        found
    }
}

/// A dataset once kept and kept no more, a key of it restated under the
/// record that replaced its first version's: the group whose range holds its
/// anchor serves it, and a reader catching up finds it there. Before, that
/// group took it by its anchor and placed it by its new subject, in the
/// other's range, so it was refused with the place moved and served nowhere.
#[test]
fn a_restated_row_of_a_dataset_kept_no_more_is_served_by_one_take() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = crossed("kept-once");
    let [high, _] = &a.now;
    let write = two_rows(&a.dataset, [("k1", high), ("new", high)], 1);
    let said = a.taken(&[write], [not_kept(&a.dataset), not_kept(&a.dataset)]);
    assert_eq!(
        a.caught_up(high),
        [a.lower.clone(), a.upper()],
        "k1 in its anchor's range and a new key in its subject's: {said:?}"
    );
    assert!(said.iter().all(|(said, _)| said.is_ok()), "{said:?}");
}

/// The same, a key held sent under a subject no alias stays as: it goes by
/// that subject's hash, wherever its history is, and one take serves it.
#[test]
fn a_held_key_under_a_subject_that_replaced_nothing_is_served_by_one_take() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = crossed("no-alias");
    let (_, plain) = halves_of("no-alias-3");
    let write = a_callers_write(&a.dataset, "k1", &plain, 1, 5_000);
    let said = a.taken(&[write], [not_kept(&a.dataset), not_kept(&a.dataset)]);
    assert_eq!(a.caught_up(&plain), [a.upper()], "{said:?}");
    assert!(said.iter().all(|(said, _)| said.is_ok()), "{said:?}");
}

/// One write sent to a member, of two rows whose anchors and subjects are in
/// opposite groups' ranges, the two groups holding opposite licences: each is
/// recorded or served, or the write is refused. Before, the member handed one
/// over by its subject, the other group left that one and took its fellow by
/// their anchors, and one row taken for one handed was a success.
#[test]
fn two_crossed_rows_of_opposite_licences_are_each_taken_or_the_write_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = crossed("crossed");
    let [high, low] = &a.now;
    let serving = a.serving([not_kept(&a.dataset), kept(&[&a.dataset])]);
    let write = two_rows(&a.dataset, [("k1", high), ("k2", low)], 1);
    let said = runtime
        .block_on(sent_rows(&serving[0].0, write.envelope.payload))
        .map(|reply| (reply.recorded, reply.restated, reply.unchanged));
    let taken = [("k1", high), ("k2", low)]
        .map(|(key, now)| versions(&a.url, &a.dataset, key) == 2 || !a.caught_up(now).is_empty());
    assert!(
        said.is_err() || taken == [true, true],
        "answered {said:?}, with k1 and k2 taken: {taken:?}"
    );
    assert!(said.is_ok(), "each group's own by one rule: {said:?}");
}

/// Two writer groups with opposite licences for a dataset, one having heard
/// the change and the other not, take a write of a key whose anchor is in
/// one's range and whose subject goes to the other's: it is recorded, or
/// served by the group whose range is its anchor's, or refused by a writer
/// whose place has not moved past it. Never left by each to the other.
#[test]
fn a_row_two_groups_hold_opposite_licences_for_is_recorded_or_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    for keeps in [0, 1] {
        let a = crossed(&format!("opposite-{keeps}"));
        let [high, _] = &a.now;
        let licences = std::array::from_fn(|group| match group == keeps {
            true => kept(&[&a.dataset]),
            false => not_kept(&a.dataset),
        });
        let mut write = a_callers_write(&a.dataset, "k1", high, 100, 5_000);
        write.sequence = 1;
        let said = a.taken(&[write], licences);
        let recorded = versions(&a.url, &a.dataset, "k1") == 2;
        let served = a.caught_up(high) == [a.lower.clone()];
        let asked_again = said.iter().any(|(said, next)| said.is_err() && *next == 1);
        assert!(
            recorded || served || asked_again,
            "left by each to the other, group {keeps} keeping it: {said:?}"
        );
    }
}

/// Two groups' halves, and k3 first recorded in the upper under the record
/// that stays: the one that replaced `was`, or, in a `chain`, one that has
/// since replaced that one.
fn first_under_what_stays(tag: &str, chain: bool) -> Crossed {
    let a = crossed(tag);
    let mut stays = a.now[0].clone();
    if chain {
        let (_, top) = halves_of(&format!("{tag}-top"));
        a.members[0].keep_alias(&stays, &top, 2_600).unwrap();
        stays = top;
    }
    let first = trade(&a.dataset, "k3", &stays, 7_100);
    a.members[0].record(&a.dataset, vec![first], 2_700).unwrap();
    a
}

/// A key first recorded under the record that stays, sent again under the
/// one it replaced: a subject an alias names on either side goes by the
/// anchor its key is held under, so its own group takes it, once, and the
/// stream goes on behind it. Before, it was routed by the replaced one's
/// hash to the other group, whose store placed it by its anchor and refused
/// the batch, each time it was taken.
#[test]
fn a_key_sent_again_under_the_subject_replaced_holds_no_write_behind_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    for chain in [false, true] {
        let a = first_under_what_stays("resent", chain);
        let writes = [
            two_rows(&a.dataset, [("k3", &a.was), ("beside", &a.was)], 1),
            a_callers_write(&a.dataset, "behind", &a.was, 2, 5_000),
        ];
        let said = a.taken(&writes, [kept(&[&a.dataset]), kept(&[&a.dataset])]);
        assert_eq!(a.placed("k3"), [(a.upper(), 2)], "{chain}: {said:?}");
        for key in ["beside", "behind"] {
            assert_eq!(a.placed(key), [(a.lower.clone(), 1)], "{key}: {said:?}");
        }
        assert_eq!(said, [(Ok(()), 3), (Ok(()), 3)], "chain {chain}");
    }
}

/// The same sent to a member itself, whichever group's: recorded in its
/// range, and answered. Before, it was refused each time it was sent.
#[test]
fn a_key_sent_again_under_the_subject_replaced_is_recorded_by_either_member() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    for (to, chain) in [(0, false), (1, false), (1, true)] {
        let a = first_under_what_stays("resent-to", chain);
        let serving = a.serving([kept(&[&a.dataset]), kept(&[&a.dataset])]);
        let write = two_rows(&a.dataset, [("k3", &a.was), ("beside", &a.was)], 1);
        let said = runtime
            .block_on(sent_rows(&serving[to].0, write.envelope.payload))
            .map(|reply| (reply.recorded, reply.restated, reply.unchanged));
        assert_eq!(a.placed("k3"), [(a.upper(), 2)], "to {to}: {said:?}");
        assert_eq!(a.placed("beside"), [(a.lower.clone(), 1)], "to {to}");
        assert_eq!(said, Ok((1, 1, 0)), "to {to}, chain {chain}");
    }
}

/// The same of a dataset kept no more: served in the range its key is held
/// in, by one take. Before, in the replaced subject's.
#[test]
fn a_key_kept_no_more_sent_under_the_subject_replaced_is_served_in_its_range() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    for chain in [false, true] {
        let a = first_under_what_stays("resent-served", chain);
        let write = a_callers_write(&a.dataset, "k3", &a.was, 1, 5_000);
        let said = a.taken(&[write], [not_kept(&a.dataset), not_kept(&a.dataset)]);
        assert_eq!(a.caught_up(&a.was), [a.upper()], "{chain}: {said:?}");
        assert_eq!(said, [(Ok(()), 2), (Ok(()), 2)], "chain {chain}");
    }
}

/// The anchors are read for a write naming a subject an alias names, on
/// either side of it, once a write; for any other write, never.
#[test]
fn no_anchor_is_read_for_a_subject_no_alias_names() {
    let a = crossed("reads");
    let mut db = postgres::Client::connect(&a.url, postgres::NoTls).unwrap();
    db.batch_execute(
        "CREATE SEQUENCE anchor_reads;
         ALTER TABLE lake_latest RENAME TO lake_latest_kept;
         CREATE VIEW lake_latest AS
             SELECT * FROM lake_latest_kept WHERE (SELECT nextval('anchor_reads') > 0);",
    )
    .unwrap();
    let (low, high) = halves_of("reads-plain");
    let mut reads = |subjects: &[&str]| -> i64 {
        let rows: Vec<Observation> = (subjects.iter().enumerate())
            .map(|(n, subject)| trade(&a.dataset, &format!("r{n}"), subject, 7_100))
            .collect();
        let count = "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM anchor_reads";
        let before: i64 = db.query_one(count, &[]).unwrap().get(0);
        let member = &a.members[0];
        meridian_lake::service::owners_of_rows(member.groups(), &**member, &a.dataset, &rows)
            .unwrap();
        db.query_one(count, &[]).unwrap().get::<_, i64>(0) - before
    };
    assert_eq!(reads(&[&low, &high]), 0, "no alias names them");
    assert_eq!(reads(&[&low, &a.now[0], &high]), 1, "one that stays");
    assert_eq!(reads(&[&low, &a.was, &high]), 1, "one replaced");
}

/// A key the lake holds no version of, twice in one write under a record
/// and the one that replaced it, in either order: both rows go by the first,
/// as the store places them, so one take is asked for the write. It serves
/// both; kept, it records both, the key begun and then restated. Before, each
/// row went by its own subject, and two groups began the key; then the store
/// read no alias for a key it held no version of, and refused the write.
#[test]
fn a_new_key_twice_in_one_write_under_two_subjects_is_begun_in_one_range() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    for keeps in [true, false] {
        let a = crossed("twice");
        let [high, _] = &a.now;
        let (replaced, stays) = (
            [("n1", &*a.was), ("n1", high)],
            [("n2", &**high), ("n2", &a.was)],
        );
        let writes = [
            two_rows(&a.dataset, replaced, 1),
            two_rows(&a.dataset, stays, 2),
        ];
        let licence = || match keeps {
            true => kept(&[&a.dataset]),
            false => not_kept(&a.dataset),
        };
        let said = a.taken(&writes, [licence(), licence()]);
        assert_eq!(said.each_ref().map(|(_, next)| *next), [3, 3], "{said:?}");
        if keeps {
            for (rows, range) in [(replaced, a.lower.clone()), (stays, a.upper())] {
                assert_eq!(
                    each_version(&a.url, &a.dataset, rows[0].0),
                    begun_and_restated(&range, rows.map(|(_, subject)| subject)),
                    "{said:?}"
                );
            }
            assert!(said.iter().all(|(said, _)| said.is_ok()), "{said:?}");
        } else {
            let both = [a.lower.clone(), a.upper()];
            assert_eq!(a.caught_up(&a.was), both, "{said:?}");
            assert_eq!(a.caught_up(high), both, "{said:?}");
            assert!(said.iter().all(|(said, _)| said.is_ok()), "{said:?}");
        }
    }
}

/// The same of one writer group's two databases. Before, each began the key.
#[test]
fn a_new_key_twice_in_one_write_under_two_subjects_is_begun_in_one_database() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (a, high, member) = one_group_in_two_databases("twice-apart");
    let (lower, upper) = (a.lower(), format!("{}/8000-ffff", a.dataset));
    for (key, subjects, begun, range) in [
        ("n1", [&*a.low, &*high], 1, &lower),
        ("n2", [&*high, &*a.low], 0, &upper),
    ] {
        let rows = subjects.map(|subject| trade(&a.dataset, key, subject, 7_100));
        let said = member.record(&a.dataset, rows.into(), 3_000).map(drop);
        let held = [0, 1].map(|d| each_version(&a.urls[d], &a.dataset, key));
        assert_eq!(
            held[begun],
            begun_and_restated(range, subjects),
            "{key}: {said:?}"
        );
        assert_eq!(held[1 - begun], [], "{key}: {said:?}");
        assert!(said.is_ok(), "{key}: {said:?}");
    }
}

/// The same of a dataset in one range, in one write and in two of one batch,
/// in either order: begun and restated. Before, refused as another record's.
/// Under two subjects no alias joins it still is, nothing of its write kept,
/// though an alias names one of them.
#[test]
fn a_new_key_twice_in_one_batch_is_recorded_only_where_an_alias_joins_its_subjects() {
    let store = store();
    let dataset = unique("coinbase-1:live");
    let [was, stays, other] = ["LCL-WAS", "INS-STAYS", "INS-OTHER"].map(unique);
    store.keep_alias(&was, &stays, 1_000).unwrap();
    let row = |key: &str, subject: &str| trade(&dataset, key, subject, 7_100);
    for (key, subjects) in [("n1", [&*was, &*stays]), ("n2", [&*stays, &*was])] {
        let rows = subjects.map(|subject| row(key, subject));
        let done = store.record(&dataset, rows.into(), 2_000).unwrap();
        assert_eq!((done.recorded, done.restated), (1, 1), "{key}");
        let batch = format!("{key}-two");
        let parts = subjects.map(|subject| vec![row(&batch, subject)]);
        let done = store.record_parts(&dataset, parts.into(), &[], 2_000);
        let done = done.into_iter().map(|part| part.unwrap());
        let done: Vec<_> = done.map(|part| (part.recorded, part.restated)).collect();
        assert_eq!(done, [(1, 0), (0, 1)], "{batch}");
        for key in [key, &batch] {
            assert_eq!(
                each_version(&test_database(), &dataset, key),
                begun_and_restated(&dataset, subjects)
            );
        }
    }
    let head = store.heads().unwrap()[&dataset];
    for (key, subjects) in [("n3", [&*stays, &*other]), ("n4", [&*other, &*was])] {
        let mut rows = vec![row(&format!("{key}-beside"), &stays)];
        rows.extend(subjects.map(|subject| row(key, subject)));
        match store.record(&dataset, rows, 3_000) {
            Err(StoreError::KeyFixed { field, row_key, .. }) => {
                assert_eq!((field, &*row_key), ("meta.subjects[0].entity_id", key));
            }
            said => panic!("{key}: {said:?}"),
        }
    }
    assert_eq!(store.heads().unwrap()[&dataset], head, "nothing of them");
}

/// `write` taken by `writer`, refused with `why` and passed: each of
/// `datasets` is warned of once, with its rows and why, the first refused and
/// the rest never tried behind it.
fn each_said_once(
    writer: &mut meridian_lake::write_ahead::Writer,
    write: meridian_lake::write_ahead::Taken,
    datasets: &[(&str, u32)],
    why: &str,
) {
    let next = write.sequence + 1;
    let heard = Heard::default();
    let answers =
        tracing::subscriber::with_default(heard.clone(), || writer.take(vec![write])).unwrap();
    let refused = answers[0].1.as_ref().expect_err("refused");
    assert!(refused.contains(why), "{refused}");
    assert_eq!(writer.next(), next, "passed");
    let warned = heard.0.lock().unwrap().clone();
    let said: Vec<_> = (warned.iter())
        .filter(|line| line.contains("passed over"))
        .collect();
    for (dataset, rows) in datasets {
        let named = said.iter().filter(|line| {
            line.contains(&format!("dataset=\"{dataset}\""))
                && line.contains(&format!("rows={rows} "))
                && line.contains(why)
        });
        assert_eq!(named.count(), 1, "{rows} of {dataset}: {warned:?}");
    }
    assert_eq!(said.len(), datasets.len(), "{warned:?}");
}

/// One write of two datasets, the first kept and refused as its key was
/// recorded under another subject, the second served and not kept: the
/// second is never tried, the stream's place past it, and that is said with
/// its dataset, its rows and why. Before, nothing named it.
#[test]
fn a_part_never_tried_behind_a_refused_one_is_warned_of() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (first, subject) = lake.standing_in(0, "a-refused");
    let (second, _) = lake.standing_in(0, "b-served");
    let (_record, _stores, member) = seated(&lake, &[(&first, 0), (&second, 0)], &[]);
    let (served, mut writer) = streaming(member, &[&first, &second]);
    let mut licences = kept(&[&first, &second]);
    licences.licences = not_kept(&second).licences;
    served.configured(&licences);
    let begun = two_rows(&first, [("p1", &subject), ("p2", &subject)], 1);
    let answers = writer.take(vec![begun]).expect("taken");
    assert!(answers.iter().all(|(_, said)| said.is_ok()), "{answers:?}");
    let rows = vec![
        trade(&first, "p1", &unique("LCL-ANOTHER"), 7_100),
        trade(&second, "s1", &subject, 7_100),
        trade(&second, "s2", &subject, 7_100),
    ];
    each_said_once(
        &mut writer,
        one_write_of(&first, rows, 2),
        &[(&first, 1), (&second, 2)],
        "fixes its first subject",
    );
}

/// The same of a write whose datasets are all served and not kept, the first
/// refused as another database holds it unserved: the two behind it are never
/// tried, and each is named once. Before, neither was.
#[test]
fn every_part_never_tried_behind_a_refused_serve_is_warned_of() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (first, subject) = lake.standing_in(1, "a-held");
    let (second, _) = lake.standing_in(0, "b-served");
    let (third, _) = lake.standing_in(0, "c-served");
    let (_stores, member) = lake.fresh();
    member
        .take_over(&meridian_changes::TookOver {
            token: Some(meridian_changes::token::Token {
                generation: 1,
                epoch: 2,
            }),
            items: vec![
                held_in(&first, 1, Some(9)),
                held_in(&second, 0, None),
                held_in(&third, 0, None),
            ],
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .unwrap();
    let all = [&*first, &*second, &*third];
    let (served, mut writer) = streaming(member, &all);
    let mut licences = kept(&all);
    licences.licences = all.map(|dataset| not_kept(dataset).licences).concat();
    served.configured(&licences);
    let rows = vec![
        trade(&first, "s1", &subject, 7_100),
        trade(&second, "s2", &subject, 7_100),
        trade(&second, "s3", &subject, 7_100),
        trade(&third, "s4", &subject, 7_100),
    ];
    each_said_once(
        &mut writer,
        one_write_of(&first, rows, 1),
        &[(&first, 1), (&second, 2), (&third, 1)],
        "until it is copied again",
    );
}

/// The same behind a count that comes short: a write in the chain of a
/// dataset in one range, served and not kept, which also holds a row of a
/// kept one split between groups, in the other group's range. That row is the
/// other group's to record and is not counted here, so the write is refused
/// and the serve never tried. Before, nothing named it.
#[test]
fn a_part_never_tried_behind_a_short_count_is_warned_of() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let a = crossed("short-count");
    let (low, _) = halves_of("short-count-3");
    let served = (0..)
        .map(|n| unique(&format!("coinbase-1:served{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    let member = &a.members[0];
    let (_bus, lake) = ha_lake_and_bus(member.clone(), member.groups(), "coinbase-1", &served);
    let mut licences = kept(&[&a.dataset, &served]);
    licences.licences = not_kept(&served).licences;
    lake.configured(&licences);
    let mut writer =
        meridian_lake::write_ahead::Writer::start(lake, "LAKE_WRITE_AHEAD", 0).unwrap();
    let rows = vec![
        trade(&a.dataset, "n1", &low, 7_100),
        trade(&served, "s1", &low, 7_100),
        trade(&served, "s2", &low, 7_100),
    ];
    each_said_once(
        &mut writer,
        one_write_of(&served, rows, 1),
        &[(&served, 2)],
        "0 of this write's 1 rows are accounted for",
    );
}

/// The versions of key "n" each range holds, in each of `lake`'s databases.
fn begun_in(urls: &[Scratch], dataset: &str) -> Vec<(String, i64)> {
    (urls.iter())
        .flat_map(|url| placed(url, dataset, "n"))
        .collect()
}

/// A key the lake holds no version of, in two writes of the stream under a
/// record and the one that replaced it, in either order: each is recorded,
/// and the key begun in one range. It is not where the second is routed
/// before the first is committed: two writer groups leave one of them to
/// each other, its place past it in both, and one group's two databases
/// begin the key each. The acceptance test of v32.2's A2, which takes the
/// stream off the write path.
#[test]
#[ignore = "a known gap: a new key in two writes of the stream under two subjects is routed by what is committed"]
fn a_new_key_in_two_writes_under_two_subjects_is_begun_in_one_range() {
    use meridian_lake::partition_moves::{Asked, Ended};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let mut wrong = Vec::new();
    let mut found = |what: String, held: Vec<(String, i64)>, said: String| {
        if !matches!(&held[..], [(_, 2)]) {
            wrong.push(format!("{what}: {held:?}, {said}"));
        }
    };
    let writes = |dataset: &str, replaced: &str, stays: &str, flipped: bool| {
        let subjects = if flipped {
            [stays, replaced]
        } else {
            [replaced, stays]
        };
        [(subjects[0], 1), (subjects[1], 2)].map(|(subject, sequence)| {
            let mut write = a_callers_write(dataset, "n", subject, 100, 5_000);
            write.sequence = sequence;
            write
        })
    };
    for flipped in [false, true] {
        // Two groups in one database, `ahead` taking both before the other
        // takes either: in one batch, or one after the other.
        for (ahead, size) in [(0, 2), (1, 2), (0, 1), (1, 1)] {
            let a = crossed("two-writes");
            let writes = writes(&a.dataset, &a.was, &a.now[0], flipped);
            let licence = kept(&[&a.dataset]);
            let said: Vec<_> = [ahead, 1 - ahead]
                .into_iter()
                .flat_map(|group| writes.chunks(size).map(move |batch| (group, batch)))
                .map(|(group, batch)| (group, a.taken_by(group, batch, &licence)))
                .collect();
            let held = a.placed("n");
            let what = format!("two groups, {ahead} ahead, {size} a batch, flipped {flipped}");
            found(what, held, format!("{said:?}"));
        }
        // One group's two databases.
        for size in [2, 1] {
            let (a, high, member) = one_group_in_two_databases("two-writes-one");
            let (_served, mut writer) = streaming(member, &[&a.dataset]);
            let writes = writes(&a.dataset, &a.low, &high, flipped);
            let said: Vec<_> = (writes.chunks(size))
                .map(|batch| writer.take(batch.to_vec()))
                .collect();
            let what = format!("two databases, {size} a batch, flipped {flipped}");
            found(what, begun_in(&a.urls, &a.dataset), format!("{said:?}"));
        }
        // Two groups, each in its own database.
        for ahead in [0, 1] {
            let a = across("two-writes-each", true);
            let (_, high) = halves_of("two-writes-each");
            let mover = a.mover();
            assert!(mover.begin(&a.lower()));
            let ended = mover.run(&a.lower(), 1, &Asked::default()).unwrap();
            assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
            a.zero.keep_alias(&a.low, &high, 2_500).unwrap();
            let writes = writes(&a.dataset, &a.low, &high, flipped);
            let said = [ahead, 1 - ahead].map(|group| {
                let (member, stores) = [(&a.zero, &a.zeros), (&a.one, &a.ones)][group];
                member.read_owners_again().unwrap();
                let groups = stores[0].groups();
                let served = ha_lake_over(member.clone(), groups, "coinbase-1", &a.dataset);
                served.configured(&kept(&[&a.dataset]));
                meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0)
                    .unwrap()
                    .take(writes.to_vec())
            });
            let what = format!("two groups and databases, {ahead} ahead, flipped {flipped}");
            found(what, begun_in(&a.urls, &a.dataset), format!("{said:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
