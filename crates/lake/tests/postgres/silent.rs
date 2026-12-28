//! One of the lake's databases silent when a member first looks for where a
//! range is written (M2 6.2; section 5 rule 8; the review of PR 257, finding
//! 7): a head not read settles nothing. The write is refused, to be sent
//! again, and served once the database answers; a read is never answered
//! empty for it.

use std::collections::BTreeMap;
use std::time::Duration;

use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::{owner, Groups};
use meridian_changes::seat::Seat;
use meridian_lake::spread::Spread;
use meridian_lake::store::StoreError;

#[path = "silent/asked.rs"]
mod asked;
#[path = "silent/frozen.rs"]
mod frozen;
#[path = "silent/heads.rs"]
mod heads;
#[path = "silent/held_ranges.rs"]
mod held_ranges;
#[path = "silent/let_go_heads.rs"]
mod let_go_heads;
#[path = "silent/not_begun.rs"]
mod not_begun;
#[path = "silent/passed_over.rs"]
mod passed_over;
#[path = "silent/record.rs"]
mod record;
#[path = "silent/starting.rs"]
mod starting;
#[path = "silent/sweeps.rs"]
mod sweeps;
#[path = "silent/taken_from.rs"]
mod taken_from;

/// Two lake databases, the second's sessions of the fresh member's giving up
/// after a second: writer group 0's home is the first.
struct Lake {
    urls: Vec<Scratch>,
    /// Where the fresh member reaches each.
    reached: Vec<String>,
}

impl Lake {
    fn new() -> Lake {
        clocked();
        let urls = databases(2);
        let reached = urls.iter().map(|url| url.to_string()).collect();
        Lake { urls, reached }
    }

    /// Writer group 0's stores of both databases, in a member that has
    /// looked for nothing yet.
    fn fresh(&self) -> (Vec<Arc<PostgresStore>>, Spread) {
        let groups = Groups::new(0, 2).unwrap();
        let stores: Vec<Arc<PostgresStore>> = (0..2)
            .map(|d| {
                let url = &self.reached[d as usize];
                let joined = if url.contains('?') { '&' } else { '?' };
                let bounded = format!("{url}{joined}options=-c%20statement_timeout%3D1000");
                Arc::new(
                    PostgresStore::connect(&bounded, 2)
                        .unwrap()
                        .with_groups(groups)
                        .with_databases(2)
                        .in_database(d),
                )
            })
            .collect();
        let member = Spread::new(stores.clone(), groups);
        (stores, member)
    }

    /// A dataset of group 0's standing in database `d`, one row in it: the
    /// database count was raised, say, and it is not moved home yet.
    fn standing_in(&self, d: usize, tag: &str) -> (String, String) {
        let dataset = (0..)
            .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
            .find(|dataset| owner(dataset, 2) == 0)
            .unwrap();
        let subject = unique("LCL-BTC");
        let writer = PostgresStore::connect(&self.urls[d], 1)
            .unwrap()
            .with_groups(Groups::new(0, 2).unwrap());
        writer.adopt().unwrap();
        writer
            .record(&dataset, vec![day(&dataset, &subject, 1)], 1_000)
            .unwrap();
        (dataset, subject)
    }

    /// Database `d` silent until the session is ended: each read of its
    /// ranges waits past its session's bound.
    fn silent(&self, d: usize) -> postgres::Client {
        let mut admin = postgres::Client::connect(&self.urls[d], postgres::NoTls).unwrap();
        admin
            .batch_execute("BEGIN; LOCK TABLE lake_partition IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        admin
    }

    /// The heads database `d` holds of `dataset`.
    fn heads(&self, d: usize, dataset: &str) -> i64 {
        postgres::Client::connect(&self.urls[d], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT count(*) FROM lake_partition WHERE dataset = $1",
                &[&dataset],
            )
            .unwrap()
            .get(0)
    }

    /// The rows database `d` holds of `dataset`.
    fn rows(&self, d: usize, dataset: &str) -> i64 {
        postgres::Client::connect(&self.urls[d], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT count(*) FROM lake_row WHERE dataset = $1",
                &[&dataset],
            )
            .unwrap()
            .get(0)
    }
}

fn day(dataset: &str, subject: &str, n: i64) -> Observation {
    close(
        dataset,
        &format!("k{n}"),
        subject,
        &format!("2026-10-{n:02}"),
        n,
    )
}

fn write(member: &Spread, dataset: &str, subject: &str, n: i64) -> Result<(), StoreError> {
    member
        .record(dataset, vec![day(dataset, subject, n)], 1_000 + n)
        .map(drop)
}

/// The prices of `dataset` on the day [`Lake::standing_in`] made one.
fn first_day(dataset: &str, subject: &str) -> Query {
    Query {
        datasets: vec![dataset.to_string()],
        subjects: vec![subject.to_string()],
        data_type: DataType::Price,
        kinds: vec![],
        interval_ns: 0,
        when: When::BusinessDate(Date::parse("2026-10-01").unwrap()),
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: false,
    }
}

/// The keys every read of `dataset` that looks for where it is written
/// answers, by the read's name; or its refusal.
fn reads(member: &Spread, dataset: &str, subject: &str) -> Vec<(&'static str, String)> {
    let said = |answer: Result<bool, String>| match answer {
        Ok(true) => "rows".to_string(),
        Ok(false) => "empty".to_string(),
        Err(refused) => format!("refused: {refused}"),
    };
    let query = first_day(dataset, subject);
    let place = (dataset.to_string(), 1, meridian_lake::range::key_hash("k1"));
    let words = |failed: StoreError| failed.to_string();
    vec![
        (
            "read",
            said(
                member
                    .read(&query)
                    .map(|rows| !rows.is_empty())
                    .map_err(words),
            ),
        ),
        (
            "rows_at",
            said(
                member
                    .rows_at(DataType::Price, &[place], 0)
                    .map(|rows| !rows.is_empty())
                    .map_err(words),
            ),
        ),
        (
            "lowest_kept",
            said(
                member
                    .lowest_kept(dataset)
                    .map(|at| at.is_some())
                    .map_err(words),
            ),
        ),
        (
            "dated_range",
            said(
                member
                    .dated_range(dataset)
                    .map(|at| at.is_some())
                    .map_err(words),
            ),
        ),
        (
            "read_changes",
            said(
                member
                    .read_changes(dataset, 0, 1 << 20)
                    .map(|page| !page.changes.is_empty())
                    .map_err(|failed| failed.to_string()),
            ),
        ),
    ]
}

/// Each read answered `rows`, or the reads that did not.
fn all_answer(reads: Vec<(&'static str, String)>) -> Result<(), String> {
    let not: Vec<_> = reads
        .into_iter()
        .filter(|(_, said)| said != "rows")
        .collect();
    if not.is_empty() {
        Ok(())
    } else {
        Err(format!("{not:?}"))
    }
}

/// The harm's write half, with no record wired: the range's first write
/// through a fresh member was committed at home, a second history beside the
/// one in the silent database.
#[test]
fn a_first_write_is_never_begun_at_home_while_the_database_holding_its_range_is_silent() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "fork");
    let (_, member) = lake.fresh();
    let silence = lake.silent(1);
    let refused = write(&member, &dataset, &subject, 2);
    drop(silence);
    assert_eq!(
        lake.rows(0, &dataset),
        0,
        "begun again at home: {refused:?}"
    );
    let refused = refused.expect_err("written while its database is silent");
    let words = refused.to_string();
    assert!(
        matches!(refused, StoreError::Unavailable(_)),
        "not to be sent again: {refused:?}"
    );
    assert!(
        words.contains(&dataset) && words.contains("lake database 1"),
        "{words}"
    );
    write(&member, &dataset, &subject, 2).expect("served once its database answers");
    assert_eq!((lake.rows(0, &dataset), lake.rows(1, &dataset)), (0, 2));
}

/// The record [`seated`] made, dropped as its test's body ends: a store that
/// still waits for a silent database keeps a clone of it, so the last one
/// never is, and the run left it behind (PO 65; `check-store-leftovers`).
struct Swept(Scratch);

impl Drop for Swept {
    fn drop(&mut self) {
        self.0.drop_now();
    }
}

/// [`Lake::fresh`] seated in an ownership record as its group's writer,
/// placing through it, with datasets assigned to its group in the database
/// named: `taken` before its take, which answers them, `since` after it.
fn seated(
    lake: &Lake,
    taken: &[(&str, u32)],
    since: &[(&str, u32)],
) -> (Swept, Vec<Arc<PostgresStore>>, Spread) {
    let record = Scratch::ownership_record(
        &test_database(),
        &unique("silent_record").replace(['-', ':'], "_"),
    );
    let open: Arc<meridian_lake::partition_moves::OpenRecord> = Arc::new({
        let record = record.clone();
        move || {
            postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
        }
    });
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let take = || meridian_changes::seat::take_items(&*open, &seat, "lake-0", "a test").unwrap();
    let assign = |placed: &[(&str, u32)], seat| {
        for (dataset, database) in placed {
            assignment::set(
                &Default::default(),
                &open,
                &assignment::Item {
                    store: "lake".into(),
                    item: dataset.to_string(),
                },
                &assignment::Change::Assign {
                    writer_group: 0,
                    database: *database,
                },
                &assignment::Mover {
                    holder: "lake-0".into(),
                    seat,
                },
            )
            .unwrap();
        }
    };
    assign(taken, take().token);
    let held = take();
    let (stores, member) = lake.fresh();
    member
        .take_over(&meridian_changes::TookOver {
            member: "lake-0".into(),
            token: Some(held.token),
            items: held.items,
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .unwrap();
    assign(since, held.token);
    for store in &stores {
        store.places_through_record(
            Arc::clone(&open),
            Arc::new(move || {
                Some(assignment::Mover {
                    holder: "lake-0".into(),
                    seat: held.token,
                })
            }),
        );
    }
    (Swept(record), stores, member)
}

/// Both halves, with the record wired, as the cluster has it: the range's
/// first look, a write, found the other database silent and settled on
/// home. The record refused the write there, and every one after, the
/// database back or not; and every read answered empty, as a dataset begun
/// nowhere.
#[test]
fn a_range_looked_for_while_its_database_is_silent_is_never_read_empty_and_is_written_once_it_answers(
) {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "look");
    let (_record, _, member) = seated(&lake, &[], &[(&dataset, 1)]);
    let silence = lake.silent(1);
    let refused = write(&member, &dataset, &subject, 2);
    let away = reads(&member, &dataset, &subject);
    drop(silence);
    let served = write(&member, &dataset, &subject, 3);
    let back = reads(&member, &dataset, &subject);
    let mut faults = Vec::new();
    if !matches!(refused, Err(StoreError::Unavailable(_))) {
        faults.push(format!("while silent, the write answered {refused:?}"));
    }
    for (read, said) in away {
        if !said.contains("could not be read") {
            faults.push(format!("while silent, {read} answered {said}"));
        }
    }
    if let Err(refused) = served {
        faults.push(format!(
            "the database back, the write was refused: {refused}"
        ));
    }
    if let Err(not) = all_answer(back) {
        faults.push(format!("the database back, reads answered {not}"));
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
    assert_eq!((lake.rows(0, &dataset), lake.rows(1, &dataset)), (0, 2));
}

/// A read is the first look: each of them alone, on a member that has
/// looked for nothing.
#[test]
fn a_read_that_looks_first_while_its_ranges_database_is_silent_is_refused_never_empty() {
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "read");
    let (_, member) = lake.fresh();
    let silence = lake.silent(1);
    let away = reads(&member, &dataset, &subject);
    drop(silence);
    let empty: Vec<_> = away
        .iter()
        .filter(|(_, said)| !said.contains("could not be read"))
        .collect();
    assert!(empty.is_empty(), "answered while silent: {empty:?}");
    all_answer(reads(&member, &dataset, &subject)).expect("the database back");
}

/// What the ownership record places at home is served beside the silent
/// database (M2 6.2): a dataset the member's take names. One no row names
/// is begun nowhere while a database is silent, since that one may hold its
/// head (DL 2026-12-22, 1(a); 2026-12-24 22:30, 2): refused, to be sent
/// again, with no head made of it and no row in the record. Sent again once
/// the database answers, it is taken once.
#[test]
fn a_dataset_the_record_places_at_home_is_written_beside_a_silent_database() {
    let lake = Lake::new();
    let (named, subject) = lake.standing_in(0, "home");
    let new = (0..)
        .map(|n| unique(&format!("coinbase-1:new{n}")))
        .find(|dataset| owner(dataset, 2) == 0)
        .unwrap();
    let (record, _, member) = seated(&lake, &[(&named, 0)], &[]);
    let silence = lake.silent(1);
    for n in 2..4 {
        write(&member, &named, &subject, n).expect("the take names it here");
    }
    // Known to be there now: the silent database is asked no more.
    let began = std::time::Instant::now();
    write(&member, &named, &subject, 4).expect("the take names it here");
    let took = began.elapsed();
    assert!(
        took < std::time::Duration::from_millis(900),
        "asked the silent database again: {took:?}"
    );
    assert_eq!(lake.rows(0, &named), 4);

    let refused = write(&member, &new, &subject, 1).expect_err("its head may be in database 1");
    let words = refused.to_string();
    assert!(
        matches!(refused, StoreError::Unavailable(_)) && words.contains("lake database 1"),
        "{words}"
    );
    drop(silence);
    let placed = || {
        let mut client = postgres::Client::connect(&record.0, postgres::NoTls).unwrap();
        let item = assignment::Item {
            store: "lake".into(),
            item: new.clone(),
        };
        let row = assignment::now(&mut client, &item).unwrap();
        row.map(|row| row.database)
    };
    let heads = || [0, 1].map(|d| lake.heads(d, &new));
    assert_eq!((heads(), placed()), ([0, 0], None), "nothing is begun");
    write(&member, &new, &subject, 1).expect("every database answers");
    assert_eq!((heads(), placed()), ([1, 0], Some(Some(0))));
    assert_eq!((lake.rows(0, &new), lake.rows(1, &new)), (1, 0));
}

/// How long a caller of the stream's writes waits here for its answer.
const CALLER_WAITS: Duration = Duration::from_secs(5);

/// `writes`, each its own, taken as the lake's writer takes them from the
/// stream (`write_forever`): in the stream's order, one refused taken again
/// from the lake's place in a moment, until all are answered or `within` is
/// up. Each answer, by its reply subject.
fn taken_in_order(
    writer: &mut meridian_lake::write_ahead::Writer,
    writes: &[meridian_lake::write_ahead::Taken],
    within: Duration,
) -> BTreeMap<String, Result<(), String>> {
    let until = std::time::Instant::now() + within;
    let mut answered = BTreeMap::new();
    loop {
        let next = writer.next();
        for write in writes.iter().filter(|write| write.sequence >= next) {
            let Ok(answers) = writer.take(vec![write.clone()]) else {
                break;
            };
            for (to, said) in answers {
                answered.insert(to.unwrap(), said.map(drop).map_err(|e| format!("{e:?}")));
            }
        }
        if answered.len() == writes.len() || std::time::Instant::now() >= until {
            return answered;
        }
        std::thread::sleep(Duration::from_millis(500));
        let _ = writer.reread();
    }
}

/// A write to a dataset wholly in the first database is acknowledged within
/// its caller's wait while the second is silent. It is not yet: a writer
/// group takes its writes from one stream, in the stream's order, so one to
/// the silent database holds every write behind it. With nothing ahead of
/// it, or no stream, it is
/// (`a_write_recorded_beside_a_silent_database_is_never_answered_a_refusal`).
///
/// Its caller hears DEADLINE_EXCEEDED or OVERLOADED with a retry-after, and
/// the write may be recorded. Ended by A2, which lands with this and the
/// cluster's own check of the lake's pause (e2e/failover/second_database.py).
#[test]
#[ignore = "a known gap: a lake write waits for a silent database that does not hold it, until v32's A2"]
fn a_write_to_the_first_database_is_acknowledged_while_the_second_is_silent() {
    // The lake's own tasks run on it.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (far, on_far) = lake.standing_in(1, "ack-far");
    let (near, on_near) = lake.standing_in(0, "ack-near");
    let (_record, stores, member) = seated(&lake, &[(&near, 0), (&far, 1)], &[]);
    let served = ha_lake_over(Arc::new(member), stores[0].groups(), "lake-0", &near);
    served.configured(&kept(&[&near, &far]));
    let mut writer =
        meridian_lake::write_ahead::Writer::start(Arc::clone(&served), "LAKE_WRITE_AHEAD", 0)
            .unwrap();
    let wait_ms = CALLER_WAITS.as_millis() as u64;
    let write = |dataset: &str, subject: &str, n: u64| {
        a_callers_write(dataset, &format!("ack-{n}"), subject, n, wait_ms)
    };
    // Both databases answering, both are.
    let both = [write(&far, &on_far, 1), write(&near, &on_near, 2)];
    let answered = taken_in_order(&mut writer, &both, CALLER_WAITS);
    assert_eq!(answered.len(), 2, "{answered:?}");
    assert!(answered.values().all(Result::is_ok), "{answered:?}");

    let silent = lake.silent(1);
    let both = [write(&far, &on_far, 3), write(&near, &on_near, 4)];
    let answered = taken_in_order(&mut writer, &both, CALLER_WAITS);
    drop(silent);
    assert_eq!(
        answered.get("_INBOX.ack-4"),
        Some(&Ok(())),
        "the first database's write waits for the silent one: {answered:?}"
    );
}

/// One trade sent to the lake over its bus, as its data plugin's sidecar
/// sends one where no stream is used: the reply, or the refusal.
async fn sent(
    bus: &meridian_bus::Bus,
    dataset: &str,
    key: &str,
    subject: &str,
) -> Result<meridian_domain::v1::RecordObservationsReply, String> {
    let write = a_callers_write(dataset, key, subject, 1, 0).envelope;
    sent_rows(bus, write.payload).await
}

/// `payload`, a request to record trades, sent to a member itself.
pub(super) async fn sent_rows(
    bus: &meridian_bus::Bus,
    payload: Vec<u8>,
) -> Result<meridian_domain::v1::RecordObservationsReply, String> {
    use prost::Message;
    bus.call_stamped(
        meridian_lake::service::RECORD_TRADES,
        "meridian.v1.RecordTradesRequest",
        payload,
        None,
        Some(Duration::from_secs(20)),
        &meridian_bus::Stamp {
            account_scope: Some(vec![]),
            ..Default::default()
        },
    )
    .await
    .map(|(_, reply)| meridian_domain::v1::RecordObservationsReply::decode(&reply[..]).unwrap())
    .map_err(|refused| refused.to_string())
}

/// Each range a reply's watermark names, with its sequence there.
fn places(reply: &meridian_domain::v1::RecordObservationsReply) -> Vec<(String, u64)> {
    let mark = reply.watermark.as_ref().expect("a watermark");
    mark.partitions
        .iter()
        .map(|at| (at.partition.clone(), at.sequence))
        .collect()
}

/// A write recorded in the database that answers is answered with what its
/// commit left there, no other database asked: sent to the lake itself, and
/// taken from the stream with nothing ahead of it. It was recorded, then
/// refused, as its answer read every database's heads.
#[test]
fn a_write_recorded_beside_a_silent_database_is_never_answered_a_refusal() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(0, "answer");
    let (_record, stores, member) = seated(&lake, &[(&dataset, 0)], &[]);
    let (bus, served) =
        ha_lake_and_bus(Arc::new(member), stores[0].groups(), "coinbase-1", &dataset);
    let first = runtime
        .block_on(sent(&bus, &dataset, "t1", &subject))
        .expect("both answer");
    assert_eq!(places(&first), [(dataset.clone(), 2)]);
    let silence = lake.silent(1);
    let direct = runtime.block_on(sent(&bus, &dataset, "t2", &subject));
    let mut writer =
        meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
    let taken = writer.take(vec![a_callers_write(&dataset, "t3", &subject, 1, 5_000)]);
    drop(silence);
    let rows = lake.rows(0, &dataset);
    assert_eq!(rows, 4, "each was recorded");
    let direct = direct.expect("recorded, then refused");
    assert_eq!((direct.recorded, places(&direct)), (1, vec![(dataset, 3)]));
    let taken = taken.expect("taken").remove(0).1;
    assert!(taken.is_ok(), "recorded, then refused: {taken:?}");
}

/// A dataset split into ranges: its writes' answers name every range of it,
/// not the one written alone, so a catch-up from one hears no range again
/// from its split and passes none by. While a database that may hold one is
/// silent the answer cannot be made: refused to be sent again, saying the
/// write is committed, and sent again it counts its row once.
#[test]
fn a_split_datasets_write_names_every_range_or_says_it_is_recorded_and_to_be_sent_again() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, _) = lake.standing_in(0, "split");
    let (stores, member) = lake.fresh();
    for store in &stores {
        store.adopt().unwrap();
    }
    member
        .split_partition(&dataset, "admin-1", "two halves", 1_100)
        .unwrap();
    let (low, _) = halves_of("split");
    let (bus, _served) =
        ha_lake_and_bus(Arc::new(member), stores[0].groups(), "coinbase-1", &dataset);
    let first = runtime
        .block_on(sent(&bus, &dataset, "t1", &low))
        .expect("both answer");
    let named: Vec<String> = places(&first).into_iter().map(|(range, _)| range).collect();
    let every = [
        dataset.clone(),
        format!("{dataset}/0000-7fff"),
        format!("{dataset}/8000-ffff"),
    ];
    assert_eq!(named, every);
    let silence = lake.silent(1);
    let refused = runtime.block_on(sent(&bus, &dataset, "t2", &low));
    drop(silence);
    let rows = lake.rows(0, &dataset);
    assert_eq!(rows, 3, "recorded: {refused:?}");
    let refused = refused.expect_err("a range's place was not read");
    assert!(
        refused.contains("refusal-status unavailable"),
        "for good: {refused}"
    );
    assert!(refused.contains("this write is committed"), "{refused}");
    let again = runtime
        .block_on(sent(&bus, &dataset, "t2", &low))
        .expect("sent again");
    assert_eq!((again.recorded, again.unchanged), (0, 1));
}

/// `table` of the database at `url` read by nobody until the session is
/// ended: one read that fails while the rest of its database answers.
fn unread(url: &str, table: &str) -> postgres::Client {
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    admin
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
        ))
        .unwrap();
    admin
}

/// `url`, each statement of a session on it given a second.
fn a_second_each(url: &str) -> String {
    const BOUND: &str = "options=-c%20statement_timeout%3D1000";
    // Beside the schema of its own the URL may name.
    if url.contains("options=") {
        return url.replace("options=", &format!("{BOUND}%20"));
    }
    let joined = if url.contains('?') { '&' } else { '?' };
    format!("{url}{joined}{BOUND}")
}

/// A key restated after a merge goes to the range it was first recorded in,
/// which the lake's aliases and the key's anchor say (step 3d; ruling 2 of
/// 2026-11-14). Either read failing is never "no alias" or "no anchor" (M2
/// section 5 rule 8; the ruling of 2026-12-23): the batch of the group
/// owning that range is refused whole, its place in the stream not moved,
/// and the row is recorded once the read answers; sent to a member itself,
/// the write is refused UNAVAILABLE, to be sent again. Before, the row was
/// taken for the other group's by its new subject, so its own group moved
/// past it and no group recorded it.
#[test]
fn a_row_restated_after_a_merge_is_never_passed_over_while_its_anchor_is_unread() {
    use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (url, zero, before, dataset, lower, _, low, high) = two_groups_and_a_split("unread");
    // First recorded under the low subject, at the times the writes below
    // restate them with.
    for n in 1..=2 {
        let first = trade(&dataset, &format!("k{n}"), &low, 7_000 + n);
        zero.record(&dataset, vec![first], 2_000 + n).unwrap();
    }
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
    drop(before);
    let one = Arc::new(
        PostgresStore::connect(&a_second_each(&url), 2)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap()),
    );
    one.adopt().unwrap();
    one.read_owners().unwrap();
    let (bus, served) = ha_lake_and_bus(one.clone(), one.groups(), "coinbase-1", &dataset);
    let mut writer =
        meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
    for (n, table) in [(1, "lake_alias"), (2, "lake_latest")] {
        let key = format!("k{n}");
        let write = a_callers_write(&dataset, &key, &high, n, 5_000);
        let silence = unread(&url, table);
        let taken = writer.take(vec![write.clone()]).map(drop);
        let direct = runtime.block_on(sent(&bus, &dataset, &key, &high));
        drop(silence);
        assert!(
            matches!(taken, Err(StoreError::Unavailable(_))),
            "{table} unread, the row passed over: {taken:?}, next {}",
            writer.next()
        );
        assert_eq!(writer.next(), n, "{table} unread, its place moved");
        let direct = direct.expect_err("its range was not read");
        assert!(
            direct.contains("refusal-status unavailable") && direct.contains(&dataset),
            "{table}: {direct}"
        );
        writer.reread().unwrap();
        writer.take(vec![write]).expect("taken once it is read");
        assert_eq!(writer.next(), n + 1);
        let versions: i64 = postgres::Client::connect(&url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT max(version) FROM lake_row WHERE partition = $1 AND row_key = $2",
                &[&lower, &key],
            )
            .unwrap()
            .get(0);
        assert_eq!(versions, 2, "{key} recorded in its range once it was read");
    }
}

/// The same, one group writing a dataset's ranges in two databases: a key
/// restated after a merge while the aliases are unread is refused, never
/// recorded in its new subject's range. Before, it was begun again there, a
/// second history of it beside its own.
#[test]
fn a_row_restated_after_a_merge_is_never_begun_again_in_another_database_while_it_is_unread() {
    use meridian_lake::partition_moves::{Asked, Ended};
    let a = across("unread-two", true);
    let (_, high) = halves_of("unread-two");
    let lower = format!("{}/0000-7fff", a.dataset);
    let first = trade(&a.dataset, "k1", &a.low, 7_001);
    a.zero.record(&a.dataset, vec![first], 2_000).unwrap();
    let mover = a.mover();
    assert!(mover.begin(&lower));
    let ended = mover.run(&lower, 1, &Asked::default()).unwrap();
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    a.zero.keep_alias(&a.low, &high, 2_500).unwrap();
    // Written on in the second database, then writer group 0's again and not
    // moved home yet.
    for store in &a.ones {
        store.read_owners().unwrap();
    }
    let on = trade(&a.dataset, "k2", &a.low, 7_002);
    a.one.record(&a.dataset, vec![on], 2_600).unwrap();
    for url in &a.urls {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE lake_partition SET writer_group = 0 WHERE dataset = $1",
                &[&lower],
            )
            .unwrap();
    }
    let groups = Groups::new(0, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = (0..2)
        .map(|d| {
            Arc::new(
                PostgresStore::connect(&a_second_each(&a.urls[d]), 2)
                    .unwrap()
                    .with_groups(groups)
                    .with_databases(2)
                    .in_database(d as u32),
            )
        })
        .collect();
    let member = Spread::new(stores.clone(), groups);
    member.adopt().unwrap();
    for store in &stores {
        store.read_owners().unwrap();
    }
    let restated = || vec![trade(&a.dataset, "k1", &high, 7_001)];
    let histories = || -> Vec<(i64, String)> {
        (0..2)
            .flat_map(|d| {
                postgres::Client::connect(&a.urls[d], postgres::NoTls)
                    .unwrap()
                    .query(
                        "SELECT DISTINCT partition FROM lake_row WHERE row_key = 'k1'",
                        &[],
                    )
                    .unwrap()
                    .iter()
                    .map(|row| (d as i64, row.get(0)))
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    let before = histories();
    let silence = unread(&a.urls[0], "lake_alias");
    let refused = member.record(&a.dataset, restated(), 3_000).map(drop);
    drop(silence);
    assert_eq!(histories(), before, "begun again: {refused:?}");
    let refused = refused.expect_err("written where its anchor was not read");
    assert!(matches!(refused, StoreError::Unavailable(_)), "{refused:?}");
    assert!(
        refused
            .on_the_bus()
            .starts_with("[refusal-status unavailable]"),
        "not to be sent again"
    );
    member
        .record(&a.dataset, restated(), 3_000)
        .expect("recorded once it is read");
    assert_eq!(histories(), before);
}

/// Writer group 0's writer of the lake's stream over `member`, which keeps
/// `datasets`.
fn streaming(
    member: Spread,
    datasets: &[&str],
) -> (
    Arc<meridian_lake::service::Lake>,
    meridian_lake::write_ahead::Writer,
) {
    let groups = Groups::new(0, 2).unwrap();
    let served = ha_lake_over(Arc::new(member), groups, "coinbase-1", datasets[0]);
    served.configured(&kept(datasets));
    let writer =
        meridian_lake::write_ahead::Writer::start(Arc::clone(&served), "LAKE_WRITE_AHEAD", 0)
            .unwrap();
    (served, writer)
}

/// The versions the database at `url` holds of `key` in `dataset`.
fn versions(url: &str, dataset: &str, key: &str) -> i64 {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM lake_row WHERE dataset = $1 AND row_key = $2",
            &[&dataset, &key],
        )
        .unwrap()
        .get(0)
}

/// `write` taken while `silence` lasts is refused with the stream's place
/// not moved, and recorded once, in the database at `url`, when it ends.
fn waits_out(
    writer: &mut meridian_lake::write_ahead::Writer,
    write: meridian_lake::write_ahead::Taken,
    silence: postgres::Client,
    (url, dataset, key): (&str, &str, &str),
) {
    let place = writer.next();
    let taken = writer.take(vec![write.clone()]).map(drop);
    drop(silence);
    assert!(
        taken.is_err() && writer.next() == place,
        "{key} passed over: {taken:?}, next {}",
        writer.next()
    );
    assert_eq!(versions(url, dataset, key), 0, "{key} recorded: {taken:?}");
    // Its place as the lake holds it, never as the writer remembers it.
    writer.reread().unwrap();
    assert_eq!(writer.next(), place, "{key}: its place was committed");
    let answers = writer.take(vec![write]).expect("taken once it answers");
    assert!(answers.iter().all(|(_, said)| said.is_ok()), "{answers:?}");
    assert_eq!(writer.next(), place + 1);
    assert_eq!(versions(url, dataset, key), 1, "{key} recorded once");
}

/// A write in the stream to a dataset another of the lake's databases holds
/// is never passed over while that database doesn't answer: its batch is
/// refused whole, the stream's place not moved, as where the member's own
/// database doesn't, and the row is recorded once when it answers (M2
/// section 5 rule 8). Before, the place moved on and no writer recorded it.
#[test]
fn a_write_in_the_stream_is_never_passed_over_while_the_database_holding_it_is_silent() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "pass");
    let (stores, member) = lake.fresh();
    for store in &stores {
        store.adopt().unwrap();
    }
    let (_served, mut writer) = streaming(member, &[&dataset]);
    let write = a_callers_write(&dataset, "p1", &subject, 1, 5_000);
    let silence = unread(&lake.urls[1], "lake_latest");
    waits_out(&mut writer, write, silence, (&lake.urls[1], &dataset, "p1"));
}

/// The same, the database silent since the writer's take: its raise there is
/// asked for again and not answered.
#[test]
fn a_write_in_the_stream_is_never_passed_over_while_its_databases_raise_is_unanswered() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (dataset, subject) = lake.standing_in(1, "raise");
    let (_stores, member) = lake.fresh();
    let silence = unread(&lake.urls[1], "lake_change_head");
    member
        .take_over(&meridian_changes::TookOver {
            token: Some(meridian_changes::token::Token {
                generation: 1,
                epoch: 2,
            }),
            items: vec![held_in(&dataset, 1, None)],
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .expect("its other database answers");
    let (_served, mut writer) = streaming(member, &[&dataset]);
    let write = a_callers_write(&dataset, "p1", &subject, 1, 5_000);
    waits_out(&mut writer, write, silence, (&lake.urls[1], &dataset, "p1"));
}

/// The warnings logged on this thread, each its fields as written.
#[derive(Clone, Default)]
pub(super) struct Heard(pub(super) Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for Heard {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        *of.level() <= tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, said: &dyn std::fmt::Debug) {
                self.0 += &format!("{field}={said:?} ");
            }
        }
        let mut line = Line(format!("{} ", event.metadata().level()));
        event.record(&mut line);
        self.0.lock().unwrap().push(line.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// `dataset` as a take's answer names it: writer group 0's in `database`,
/// its last move closed at `closed`.
fn held_in(dataset: &str, database: u32, closed: Option<u64>) -> assignment::ItemToken {
    assignment::ItemToken {
        item: dataset.to_string(),
        assigned: assignment::Assigned {
            writer_group: 0,
            database: Some(database),
            moving_to: None,
            token: meridian_changes::token::Token {
                generation: 1,
                epoch: 2,
            },
            closed_sequence: closed,
            item_epoch: None,
        },
    }
}

/// A write to a dataset another database holds unserved for what may last
/// until a person acts -- short of its last move's close here -- is refused
/// by name, and holds nothing behind it: the next write is recorded (M2 6.2;
/// the ruling of 2026-12-24). What is passed over is warned of, with its
/// dataset, its rows and why, whether or not the lake would keep it.
#[test]
fn a_write_to_a_dataset_held_unserved_elsewhere_holds_no_write_behind_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (far, on_far) = lake.standing_in(1, "short");
    let (near, on_near) = lake.standing_in(0, "behind");
    let (_stores, member) = lake.fresh();
    member
        .take_over(&meridian_changes::TookOver {
            token: Some(meridian_changes::token::Token {
                generation: 1,
                epoch: 2,
            }),
            items: vec![held_in(&far, 1, Some(9)), held_in(&near, 0, None)],
            ..meridian_changes::TookOver::unnamed("a test")
        })
        .unwrap();
    let (served, mut writer) = streaming(member, &[&near, &far]);
    let passed_over = |writer: &mut meridian_lake::write_ahead::Writer, key, sequence| {
        let heard = Heard::default();
        let refused = tracing::subscriber::with_default(heard.clone(), || {
            writer.take(vec![a_callers_write(&far, key, &on_far, sequence, 5_000)])
        })
        .expect("passed over, its caller refused");
        let refused = refused[0].1.as_ref().expect_err("held unserved").clone();
        let warned = heard.0.lock().unwrap().clone();
        assert!(
            warned.iter().any(|line| line.contains("passed over")
                && line.contains(&format!("dataset=\"{far}\""))
                && line.contains("rows=1")
                && line.contains("until it is copied again")),
            "what is passed over is said, of {key}: {warned:?}"
        );
        assert!(
            refused.contains(&far) && refused.contains("until it is copied again"),
            "{refused}"
        );
    };
    passed_over(&mut writer, "p1", 1);
    writer
        .take(vec![a_callers_write(&near, "p2", &on_near, 2, 5_000)])
        .expect("taken")
        .remove(0)
        .1
        .expect("recorded");
    assert_eq!(writer.next(), 3);
    assert_eq!(versions(&lake.urls[1], &far, "p1"), 0);
    assert_eq!(versions(&lake.urls[0], &near, "p2"), 1);
    served.configured(&not_kept(&far));
    passed_over(&mut writer, "p3", 3);
    assert_eq!(writer.next(), 4);
}

/// A dataset begun in another database since the writer looked for it: its
/// own database says so, and its write is routed again before the stream's
/// place commits, so one the other database doesn't answer is refused with
/// the place not moved. Before, the place had moved by then.
#[test]
fn a_write_routed_again_is_never_passed_over_while_its_database_is_silent() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let lake = Lake::new();
    let (stores, member) = lake.fresh();
    for store in &stores {
        store.adopt().unwrap();
    }
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:since{n}")))
        .find(|dataset| owner(dataset, 2) == 0)
        .unwrap();
    assert_eq!(member.of(&dataset).unwrap(), 0, "begun nowhere: its home");
    let subject = unique("LCL-BTC");
    let begins = PostgresStore::connect(&lake.urls[1], 1)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    begins.adopt().unwrap();
    begins
        .record(&dataset, vec![day(&dataset, &subject, 1)], 1_000)
        .unwrap();
    let (_served, mut writer) = streaming(member, &[&dataset]);
    let write = a_callers_write(&dataset, "p1", &subject, 1, 5_000);
    let silence = unread(&lake.urls[1], "lake_latest");
    waits_out(&mut writer, write, silence, (&lake.urls[1], &dataset, "p1"));
    assert_eq!(versions(&lake.urls[0], &dataset, "p1"), 0, "one history");
}

/// A dataset writer group 0 writes in two databases -- its lower half in the
/// second, not moved home yet, with key p1 of it -- its low subject replaced
/// by a high one, which is answered, and the group's member.
fn one_group_in_two_databases(tag: &str) -> (Across, String, Spread) {
    use meridian_lake::partition_moves::{Asked, Ended};
    let a = across(tag, true);
    let (_, high) = halves_of(tag);
    let lower = a.lower();
    let mover = a.mover();
    assert!(mover.begin(&lower));
    let ended = mover.run(&lower, 1, &Asked::default()).unwrap();
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    a.zero.keep_alias(&a.low, &high, 2_500).unwrap();
    // Written on in the second database, then writer group 0's again and not
    // moved home yet.
    for store in &a.ones {
        store.read_owners().unwrap();
    }
    let first = trade(&a.dataset, "p1", &a.low, 7_001);
    a.one.record(&a.dataset, vec![first], 2_600).unwrap();
    for url in &a.urls {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .batch_execute(&format!(
                "UPDATE lake_partition SET writer_group = 0 WHERE dataset = '{lower}'"
            ))
            .unwrap();
    }
    let groups = Groups::new(0, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = (0..2)
        .map(|d| {
            Arc::new(
                PostgresStore::connect(&a.urls[d], 2)
                    .unwrap()
                    .with_groups(groups)
                    .with_databases(2)
                    .in_database(d as u32),
            )
        })
        .collect();
    let member = Spread::new(stores.clone(), stores[0].groups());
    member.adopt().unwrap();
    for store in &stores {
        store.read_owners().unwrap();
    }
    (a, high, member)
}

/// Review b2-part3c F2: one dataset's rows written in two of the group's
/// databases, one of which refuses its part as a writer fenced there. The
/// rows of the other are recorded, or served, so the refusal carries no
/// retry-after, which says that nothing was. Refused by both, it does.
#[test]
fn a_dataset_recorded_in_one_database_and_refused_in_another_is_never_said_unrecorded() {
    use meridian_bus::routing::asked::{self, Asked};
    let (a, high, member) = one_group_in_two_databases("part-in-two");
    let fence = |at: usize| {
        postgres::Client::connect(&a.urls[at], postgres::NoTls)
            .unwrap()
            .batch_execute("UPDATE lake_partition SET epoch = epoch + 1")
            .unwrap()
    };
    // Key p1 is of the half in the second database, the others of the first.
    let rows = |own: &str| {
        [own, "p1"]
            .map(|key| trade(&a.dataset, key, &high, 7_001))
            .to_vec()
    };
    let refused = |answer: Result<meridian_lake::store::Recorded, StoreError>| {
        answer.expect_err("fenced in one").on_the_bus()
    };
    fence(1);
    let kept = refused(member.record(&a.dataset, rows("q1"), 5_000));
    assert_eq!(versions(&a.urls[0], &a.dataset, "q1"), 1, "{kept}");
    let served = asked::within(Asked::new("g0", &[]), || {
        refused(member.serve_unkept(&a.dataset, rows("q2"), &[], None, 5_100))
    });
    for said in [kept, served] {
        let (status, _, words) = meridian_bus::read_refusal_status(&said).expect(&said);
        assert_eq!(status, meridian_bus::RefusalStatus::Unavailable);
        assert!(words.contains("rows of its dataset are recorded"), "{said}");
        assert_eq!(meridian_bus::refusal_retry_after(&said), None, "{said}");
    }
    fence(0);
    let neither = refused(member.record(&a.dataset, rows("q3"), 5_200));
    assert_eq!(meridian_bus::refusal_retry_after(&neither), Some(1));
}

/// A write's rows in two databases, a move holding those in the first and
/// the second failing over its own, which it may have recorded: held, and
/// said to be perhaps recorded. Before, it was said held alone.
#[test]
fn a_write_held_in_one_database_says_what_another_may_have_recorded() {
    let (a, high, member) = one_group_in_two_databases("held-unknown");
    let on = |d: usize, sql: &str| {
        let mut on = postgres::Client::connect(&a.urls[d], postgres::NoTls).unwrap();
        on.batch_execute(sql).unwrap();
    };
    on(
        0,
        &format!(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset LIKE '{}/8%'",
            a.dataset
        ),
    );
    on(
        1,
        "CREATE FUNCTION fails() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'an answer that is lost'; END $$;
         CREATE TRIGGER fails BEFORE INSERT ON lake_row FOR EACH ROW EXECUTE FUNCTION fails();",
    );
    // The key the second database holds, with other terms.
    let mut restated = trade(&a.dataset, "p1", &a.low, 7_001);
    if let Observation::Trade(trade) = &mut restated {
        trade.quantity.as_mut().unwrap().low += 1;
    }
    let rows = vec![trade(&a.dataset, "u1", &high, 7_002), restated];
    let refused = member.record(&a.dataset, rows, 2_700).unwrap_err();
    assert!(
        matches!(refused, StoreError::MayBeRecorded { .. }),
        "{refused:?}"
    );
    let said = refused.to_string();
    assert!(said.contains("an answer that is lost"), "{said}");
    assert!(said.contains("is moving between databases"), "{said}");
}

/// A dataset one group writes in two databases, a key of it restated after a
/// merge: the aliases, read when the batch is split between its databases
/// and again as its rows are routed, failing at the second read alone. The
/// batch is refused, the stream's place not moved. Before, the place moved
/// past the row.
#[test]
fn a_write_whose_range_is_unread_as_it_is_routed_is_never_passed_over() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (a, high, member) = one_group_in_two_databases("unread-routed");
    let (_served, mut writer) = streaming(member, &[&a.dataset]);
    // The aliases' second read from here fails, and no other.
    postgres::Client::connect(&a.urls[0], postgres::NoTls)
        .unwrap()
        .batch_execute(
            "ALTER TABLE lake_alias RENAME TO lake_alias_kept;
             CREATE SEQUENCE alias_reads;
             CREATE FUNCTION alias_read() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
             BEGIN
                 IF nextval('alias_reads') = 2 THEN RAISE EXCEPTION 'a read that fails'; END IF;
                 RETURN true;
             END $$;
             CREATE VIEW lake_alias AS
                 SELECT * FROM lake_alias_kept WHERE (SELECT alias_read());",
        )
        .unwrap();
    let write = a_callers_write(&a.dataset, "p1", &high, 1, 5_000);
    let taken = writer.take(vec![write.clone()]).map(drop);
    assert!(
        taken.is_err() && writer.next() == 1,
        "passed over: {taken:?}, next {}",
        writer.next()
    );
    writer.reread().unwrap();
    assert_eq!(writer.next(), 1, "its place was committed");
    let answers = writer.take(vec![write]).expect("taken once it is read");
    assert!(answers.iter().all(|(_, said)| said.is_ok()), "{answers:?}");
    assert_eq!(
        (
            versions(&a.urls[0], &a.dataset, "p1"),
            versions(&a.urls[1], &a.dataset, "p1")
        ),
        (0, 2),
        "restated once, in its range"
    );
}

/// A key found in none of a dataset's ranges is asked of the databases
/// holding its open ranges alone: one that holds none of them, silent,
/// refuses no write (M2 6.2: only what a silent database holds is
/// affected). Before, every database was asked, and any silent one refused
/// each new key about a record that had replaced another.
#[test]
fn a_new_key_about_a_record_that_stays_is_written_beside_a_silent_database_holding_none_of_its_dataset(
) {
    use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    clocked();
    let urls = databases(3);
    let of_group = |group: u32| -> (Vec<Arc<PostgresStore>>, Spread) {
        let groups = Groups::new(group, 3).unwrap();
        let stores: Vec<_> = (0..3)
            .map(|d| {
                Arc::new(
                    PostgresStore::connect(&a_second_each(&urls[d]), 3)
                        .unwrap()
                        .with_groups(groups)
                        .with_databases(3)
                        .in_database(d as u32),
                )
            })
            .collect();
        let member = Spread::new(stores.clone(), groups);
        member.adopt().unwrap();
        (stores, member)
    };
    let (zeros, zero) = of_group(0);
    let (twos, two) = of_group(2);
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:three{n}")))
        .find(|dataset| owner(dataset, 3) == 0)
        .unwrap();
    let (low, high) = halves_of("three");
    zero.record(
        &dataset,
        vec![
            trade(&dataset, "l0", &low, 10),
            trade(&dataset, "h0", &high, 11),
        ],
        1_000,
    )
    .unwrap();
    zero.split_partition(&dataset, "admin-1", "two halves", 1_100)
        .unwrap();
    for store in &zeros {
        store.pin_owners().unwrap();
    }
    for store in zeros.iter().chain(&twos) {
        store.read_owners().unwrap();
    }
    let upper = format!("{dataset}/8000-ffff");
    let mover = Mover::new(
        zeros.clone(),
        zeros[0].groups(),
        Settings::default(),
        Arc::new(SystemClock),
    );
    assert!(mover.begin(&upper));
    let ended = mover.run(&upper, 2, &Asked::default()).unwrap();
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    zero.keep_alias(&high, &low, 2_500).unwrap();
    for store in zeros.iter().chain(&twos) {
        store.read_owners().unwrap();
    }
    let since = trade(&dataset, "h1", &high, 7_003);
    two.record(&dataset, vec![since], 2_600).unwrap();
    let groups = zeros[0].groups();
    let (_bus, served) = ha_lake_and_bus(Arc::new(zero), groups, "coinbase-1", &dataset);
    let mut writer =
        meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
    // The lower half known to be at home.
    let known = a_callers_write(&dataset, "l1", &low, 1, 5_000);
    writer.take(vec![known]).expect("every database answers");
    let mut silence = unread(&urls[1], "lake_partition");
    silence
        .batch_execute("LOCK TABLE lake_latest, lake_row IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let new = a_callers_write(&dataset, "l2", &low, 2, 5_000);
    let taken = writer.take(vec![new]).map(drop);
    drop(silence);
    assert!(
        taken.is_ok(),
        "refused for a database without it: {taken:?}"
    );
    assert_eq!(versions(&urls[0], &dataset, "l2"), 1);
    // One first recorded in the high half since it moved, restated about the
    // record that stays, is that half's group's: with that database silent,
    // whose it is is not known.
    let restated = a_callers_write(&dataset, "h1", &low, 3, 5_000);
    let silence = unread(&urls[2], "lake_latest");
    let taken = writer.take(vec![restated.clone()]).map(drop);
    drop(silence);
    assert!(
        matches!(taken, Err(StoreError::Unavailable(_))),
        "taken as a new key: {taken:?}"
    );
    writer.reread().unwrap();
    writer
        .take(vec![restated])
        .expect("another group's to record");
    assert_eq!(versions(&urls[0], &dataset, "h1"), 0, "begun again");
}

/// The rows of a dataset the lake serves and doesn't keep go as kept ones
/// do, since a key can hold an anchor from when it was kept, and two groups
/// can hold different licences for a moment. With the aliases unread, one
/// sent to a member is refused, UNAVAILABLE, and a batch of the stream too,
/// its place not moved; each is served once they are read. The ruling of
/// 2026-12-24 reversed e17ad295's
/// `rows_served_and_not_kept_are_served_while_the_aliases_are_unread`.
#[test]
fn rows_served_and_not_kept_are_refused_while_the_aliases_are_unread() {
    use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let (url, zero, _one, dataset, lower, _, low, high) = two_groups_and_a_split("unkept");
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
    let member = Arc::new(
        PostgresStore::connect(&a_second_each(&url), 2)
            .unwrap()
            .with_groups(zero.groups()),
    );
    member.adopt().unwrap();
    member.read_owners().unwrap();
    let (bus, served) = ha_lake_and_bus(member.clone(), member.groups(), "coinbase-1", &dataset);
    served.configured(&not_kept(&dataset));
    let mut writer =
        meridian_lake::write_ahead::Writer::start(served, "LAKE_WRITE_AHEAD", 0).unwrap();
    let silence = unread(&url, "lake_alias");
    let direct = runtime.block_on(sent(&bus, &dataset, "u1", &high));
    let write = a_callers_write(&dataset, "u2", &high, 1, 5_000);
    let held = writer.take(vec![write.clone()]).map(drop);
    drop(silence);
    assert!(
        matches!(held, Err(StoreError::Unavailable(_))) && writer.next() == 1,
        "{held:?}"
    );
    let refused = direct.expect_err("sent to a member");
    let at = refused.find("[refusal-status").expect(&refused);
    let (status, ..) = meridian_bus::read_refusal_status(&refused[at..]).expect(&refused);
    assert_eq!(status, meridian_bus::RefusalStatus::Unavailable);
    writer.reread().unwrap();
    let taken = writer.take(vec![write]);
    let direct = runtime.block_on(sent(&bus, &dataset, "u1", &high));
    assert_eq!(direct.expect("sent again").recorded, 1);
    let taken = taken.expect("taken from the stream").remove(0).1;
    assert!(taken.is_ok(), "{taken:?}");
    for key in ["u1", "u2"] {
        assert_eq!(versions(&url, &dataset, key), 0, "{key} kept");
    }
}

/// The same, one group writing the dataset's ranges in two databases:
/// `rows_served_and_not_kept_go_to_their_databases_while_the_aliases_are_unread`
/// reversed.
#[test]
fn rows_served_and_not_kept_are_refused_between_databases_while_the_aliases_are_unread() {
    let (a, high, member) = one_group_in_two_databases("unkept-two");
    let mut silence = postgres::Client::connect(&a.urls[0], postgres::NoTls).unwrap();
    let mut renamed = |from: &str, to: &str| {
        silence
            .batch_execute(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap()
    };
    let serve = || {
        let rows = vec![
            trade(&a.dataset, "u1", &a.low, 7_101),
            trade(&a.dataset, "u2", &high, 7_102),
        ];
        member.serve_unkept(&a.dataset, rows, &["reporting-1".to_string()], None, 3_000)
    };
    renamed("lake_alias", "lake_alias_away");
    let refused = serve().map(|served| served.rows.len());
    renamed("lake_alias_away", "lake_alias");
    assert!(
        matches!(refused, Err(StoreError::Unavailable(_))),
        "{refused:?}"
    );
    assert_eq!(serve().expect("the aliases read").rows.len(), 2);
}

/// `dataset` served and not kept.
fn not_kept(dataset: &str) -> meridian_domain::v1::EntitlementsChangedEvent {
    let mut event = kept(&[dataset]);
    event.licences = vec![meridian_pb::v1::DatasetLicence {
        dataset: dataset.to_string(),
        kept: false,
        ..Default::default()
    }];
    event
}
