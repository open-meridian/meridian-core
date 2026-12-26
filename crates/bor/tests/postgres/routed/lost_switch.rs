//! What a partition's source answers once the record has switched it, the
//! switch's answer lost and its read-back failed (M2 2.3; M5 5.3).

#[path = "open_asked.rs"]
mod open_asked;
#[path = "opened_when_asked.rs"]
mod opened_when_asked;

use super::*;

/// From here the record makes each switch asked and answers no row, and no
/// item is read: the switch's answer lost, and its read-back failed.
fn switches_unanswered(record: &str) {
    let mut control = postgres::Client::connect(record, postgres::NoTls).unwrap();
    control
        .batch_execute(
            "ALTER FUNCTION ownership_move_switch RENAME TO ownership_move_switch_made;
             CREATE FUNCTION ownership_move_switch(text, text, integer, integer, bigint, integer,
                                                   integer, text, text, integer, bigint, bigint)
             RETURNS TABLE (generation integer, epoch bigint) LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM ownership_move_switch_made($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                                                    $12);
             END $$;
             ALTER FUNCTION ownership_item_now RENAME TO ownership_item_now_gone",
        )
        .unwrap();
}

/// The record read again.
fn read_again(record: &str) {
    let mut control = postgres::Client::connect(record, postgres::NoTls).unwrap();
    control
        .batch_execute("ALTER FUNCTION ownership_item_now_gone RENAME TO ownership_item_now")
        .unwrap();
}

/// `partition` moved to `group` by hand: its switch made, the answer lost,
/// and no item of the record read from then on.
fn switch_lost(h: &TwoDatabases, partition: &str, group: u32) {
    use meridian_changes::moves::points;
    points::arm("book.switch.committed", partition, {
        let record = h.record.to_string();
        Arc::new(move |_| {
            switches_unanswered(&record);
            Ok(())
        })
    });
    h.mover.begin(partition);
    let failed = h
        .mover
        .run(
            partition,
            group,
            &meridian_bor::partition_moves::Asked {
                by_hand: true,
                moved_by: PERSON.into(),
                reason: "its switch's answer lost".into(),
            },
        )
        .unwrap_err()
        .to_string();
    points::disarm("book.switch.committed", partition);
    assert!(failed.contains("not known whether it landed"), "{failed}");
}

/// A command addressed to the source's group, whose member does not know
/// that the switch landed, is "not the owner" at once and names the group
/// the record holds. Before, it waited out the hold and was told to ask the
/// same group again. With the record still unread it is held as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_after_a_switch_whose_answer_was_lost_names_the_target() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-3C-LOST", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = token_of(&h, &partition);
        switch_lost(&h, &partition, 1);

        let ask = || asked_briefly(&h.zero.1, "g0", (&partition, &account), before).unwrap_err();
        hold_ended(&ask());
        read_again(&h.record);
        assert_eq!(
            moved_in::row_of(&h, &partition).writer_group,
            1,
            "it landed"
        );
        let facts = facts_of(&ask());
        assert_eq!(
            (facts.item.as_str(), facts.owner_segment.as_str()),
            (partition.as_str(), "g1")
        );
        let now = token_of(&h, &partition);
        assert_eq!(
            (facts.owner_generation, facts.owner_epoch),
            (now.generation, now.epoch)
        );
    });
    blocking(move || drop(h));
}

/// Review b2-part3c F9 (M5 5.3): a partition moved home within its group,
/// the switch landed and its answer lost, is held by its owner's member as
/// not opened yet, under the token from before. A command routed by the
/// token the record holds now is held while the record is not read, and
/// never "not the owner" naming no owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owner_not_told_of_its_partitions_move_home_holds_a_command_while_the_record_is_unread()
{
    let partition = partition_of(0, 0);
    let h = blocking({
        let placed = [(partition.clone(), 1)];
        move || databases_placing(2, None, &placed)
    });
    let account = accounts_in("ACC-3C-HOME", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = token_of(&h, &partition);
        switch_lost(&h, &partition, 0);
        read_again(&h.record);
        let row = moved_in::row_of(&h, &partition);
        assert_eq!((row.writer_group, row.database), (0, Some(0)), "it landed");
        let now = token_of(&h, &partition);
        assert!(now > before, "{now:?} above {before:?}");
        let refused = unread(&h.record, &["ownership_item_now"], || {
            asked_briefly(&h.zero.1, "g0", (&partition, &account), now).unwrap_err()
        });
        hold_ended(&refused);
    });
    blocking(move || drop(h));
}

/// Review b2-part3c F9 (section 6.8): a command held while the record is
/// slow and does not answer is refused before its caller stops waiting. The
/// hold of a caller that waits a second is half of one, and a read takes 0.6
/// seconds, so the hold is over at the first read's end. Before, the record
/// was read again, and the caller's second was over.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_held_under_a_slow_record_reads_it_no_more_once_the_hold_is_over() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-3C-SLOW", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = token_of(&h, &partition);
        switch_lost(&h, &partition, 1);
        let mut control = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        control
            .batch_execute(
                "CREATE SEQUENCE reads_begun;
                 CREATE FUNCTION ownership_item_now(text, text)
                 RETURNS integer LANGUAGE plpgsql AS $$
                 BEGIN
                     PERFORM nextval('reads_begun');
                     PERFORM pg_sleep(0.6);
                     RAISE EXCEPTION 'not read';
                 END $$",
            )
            .unwrap();
        let refused = asked_briefly(&h.zero.1, "g0", (&partition, &account), before).unwrap_err();
        hold_ended(&refused);
        let begun: i64 = control
            .query_one("SELECT last_value FROM reads_begun", &[])
            .unwrap()
            .get(0);
        assert_eq!(begun, 1, "reads begun: {refused}");
    });
    blocking(move || drop(h));
}
