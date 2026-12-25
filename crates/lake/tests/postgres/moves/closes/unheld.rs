//! M2 4.2 step 5: a range moved with nothing in it closes at 0, where a
//! database that never held it reads as one that holds it whole.

use super::*;

/// Three databases, a range with a row and nothing recorded moved from
/// database 2 to database 0 and its copy lost there: copied again from
/// database 2. Before, database 1, with no row of it, counted as whole too,
/// and it was never copied.
#[test]
fn a_range_closed_at_0_is_copied_again_past_a_database_that_never_held_it() {
    let (urls, zeros, dataset, record) = three_databases("lake-unheld");
    back_at(&urls[2], &dataset, 0, "open");
    let mover = |holder: &str| {
        Mover::new(
            zeros.clone(),
            zeros[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(5),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .through_record(opener(&record), taken_of(&record, holder, 3))
    };
    let (at, of) = (urls[0].to_string(), dataset.clone());
    points::arm(
        "lake.switch.between",
        &dataset,
        Arc::new(move |_: &str| -> Result<(), String> {
            row_gone(&at, &of);
            Err("the target's database failed over".into())
        }),
    );
    let ran = mover("lake-0").run(&dataset, 0, &Asked::default());
    points::disarm("lake.switch.between", &dataset);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    assert_eq!(now(&record, &dataset).closed_sequence, Some(0));
    assert_eq!(zeros[1].range_tip(&dataset).unwrap(), None);
    mover("lake-0-next").finish_or_undo();
    let row = zeros[0].range_tip(&dataset).unwrap();
    assert!(
        row.as_ref().is_some_and(|row| !row.let_go),
        "{row:?}: {:?}",
        zeros[0].item_served(&dataset)
    );
}
