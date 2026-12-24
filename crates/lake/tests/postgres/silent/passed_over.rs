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
    use prost::Message;
    let mut write = a_callers_write(dataset, rows[0].0, rows[0].1, sequence, 5_000);
    let trades = rows.map(|(key, subject)| match trade(dataset, key, subject, 7_100) {
        Observation::Trade(trade) => *trade,
        _ => unreachable!(),
    });
    write.envelope.payload = meridian_domain::v1::RecordTradesRequest {
        trades: trades.into(),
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
    }
}

impl Crossed {
    /// `write` taken from the stream by each group's writer, with its
    /// licence: what each answered, and the place it goes on from.
    fn taken(
        &self,
        write: &meridian_lake::write_ahead::Taken,
        licences: [meridian_domain::v1::EntitlementsChangedEvent; 2],
    ) -> [(Result<(), String>, u64); 2] {
        std::array::from_fn(|group| {
            let member = &self.members[group];
            let (_bus, served) =
                ha_lake_and_bus(member.clone(), member.groups(), "coinbase-1", &self.dataset);
            served.configured(&licences[group]);
            let mut writer =
                meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
            let said = match writer.take(vec![write.clone()]) {
                Ok(mut answers) => answers.remove(0).1.map(drop),
                Err(refused) => Err(refused.to_string()),
            };
            writer.reread().unwrap();
            (said, writer.next())
        })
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
    let said = a.taken(&write, [not_kept(&a.dataset), not_kept(&a.dataset)]);
    let upper = format!("{}/8000-ffff", a.dataset);
    assert_eq!(
        a.caught_up(high),
        [a.lower.clone(), upper],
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
    let said = a.taken(&write, [not_kept(&a.dataset), not_kept(&a.dataset)]);
    assert_eq!(
        a.caught_up(&plain),
        [format!("{}/8000-ffff", a.dataset)],
        "{said:?}"
    );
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
    let broker = Arc::new(crate::placing::Handing::default());
    let licences = [not_kept(&a.dataset), kept(&[&a.dataset])];
    let serving: Vec<_> = (a.members.iter().zip(&licences))
        .map(|(member, licence)| {
            let groups = member.groups();
            let (bus, served) = ha_lake_on(
                broker.clone(),
                member.clone(),
                groups,
                "coinbase-1",
                &a.dataset,
            );
            served.configured(licence);
            bus.hand_writes_on(
                meridian_lake::service::INTERNAL_RECORD,
                groups.mine(),
                meridian_lake::service::is_record_write,
            );
            (bus, served)
        })
        .collect();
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
        let said = a.taken(&write, licences);
        let recorded = versions(&a.url, &a.dataset, "k1") == 2;
        let served = a.caught_up(high) == [a.lower.clone()];
        let asked_again = said.iter().any(|(said, next)| said.is_err() && *next == 1);
        assert!(
            recorded || served || asked_again,
            "left by each to the other, group {keeps} keeping it: {said:?}"
        );
    }
}
