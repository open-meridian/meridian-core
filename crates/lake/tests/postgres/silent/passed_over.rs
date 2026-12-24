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
/// open while `d` is asked, has ended: `d` answers what follows it.
fn silent_until_answered(lake: &Lake, d: usize, other: usize) -> std::thread::JoinHandle<()> {
    let silence = lake.silent(d);
    let mut watch = postgres::Client::connect(&lake.urls[other], postgres::NoTls).unwrap();
    std::thread::spawn(move || {
        let until = std::time::Instant::now() + Duration::from_secs(30);
        let mut seen = false;
        while std::time::Instant::now() < until {
            let open: i64 = watch
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity
                      WHERE datname = current_database() AND state = 'idle in transaction'",
                    &[],
                )
                .unwrap()
                .get(0);
            if seen && open == 0 {
                break;
            }
            seen |= open > 0;
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(silence);
        assert!(seen, "database {other} was never written to");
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

/// Two writer groups with opposite licences for a dataset, one having heard
/// the change and the other not, take a write of a key whose anchor is in
/// one's range and whose subject goes to the other's: it is recorded or
/// refused, never left by each to the other. Before, the one that keeps
/// nothing went by the subject, both places moved on and nobody said so.
#[test]
fn a_row_two_groups_hold_opposite_licences_for_is_recorded_or_refused() {
    use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (url, zero, one, dataset, lower, _, low, high) = two_groups_and_a_split("opposite");
    let first = trade(&dataset, "k1", &low, 7_001);
    zero.record(&dataset, vec![first], 2_000).unwrap();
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
    // The anchor's group keeps nothing of it; the subject's keeps it.
    let mut said = Vec::new();
    for (member, event) in [(&one, not_kept(&dataset)), (&zero, kept(&[&dataset]))] {
        member.adopt().unwrap();
        member.read_owners().unwrap();
        let (_bus, served) =
            ha_lake_and_bus(member.clone(), member.groups(), "coinbase-1", &dataset);
        served.configured(&event);
        let mut writer =
            meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
        match writer.take(vec![a_callers_write(&dataset, "k1", &high, 1, 5_000)]) {
            Ok(answers) => said.extend(answers.into_iter().map(|(_, said)| said.map(drop))),
            Err(refused) => said.push(Err(refused.to_string())),
        }
    }
    assert!(
        versions(&url, &dataset, "k1") == 2 || said.iter().any(|said| said.is_err()),
        "left by each to the other: {said:?}"
    );
}
