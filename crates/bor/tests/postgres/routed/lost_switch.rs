//! What a partition's source answers once the record has switched it, the
//! switch's answer lost and its read-back failed (M2 2.3; M5 5.3).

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

/// A command addressed to the source's group, whose member does not know
/// that the switch landed, is "not the owner" at once and names the group
/// the record holds. Before, it waited out the hold and was told to ask the
/// same group again. With the record still unread it is held as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_after_a_switch_whose_answer_was_lost_names_the_target() {
    use meridian_changes::moves::points;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-3C-LOST", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let before = token_of(&h, &partition);
        points::arm("book.switch.committed", &partition, {
            let record = h.record.to_string();
            Arc::new(move |_| {
                switches_unanswered(&record);
                Ok(())
            })
        });
        h.mover.begin(&partition);
        let failed = h
            .mover
            .run(
                &partition,
                1,
                &meridian_bor::partition_moves::Asked {
                    by_hand: true,
                    moved_by: PERSON.into(),
                    reason: "its switch's answer lost".into(),
                },
            )
            .unwrap_err()
            .to_string();
        points::disarm("book.switch.committed", &partition);
        assert!(failed.contains("not known whether it landed"), "{failed}");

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
