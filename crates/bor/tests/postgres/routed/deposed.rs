//! What a partition's source answers, let go and not switched, by whose seat
//! it is (M5 5.3).

use super::*;

/// What group 1's writer answers a command routed at its partition's token,
/// let go by its move home and not switched, and whether it was told to step
/// down; `deposed`, its seat is another member's by then.
async fn asked_at_a_let_go_home(tag: &str, deposed: bool) -> (String, bool) {
    use meridian_changes::moves::points;
    let (h, partition) = blocking(moving_home);
    let account = accounts_in(tag, &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let answered = blocking(|| {
        let token = token_of(&h, &partition);
        let said: Arc<std::sync::Mutex<Vec<_>>> = Default::default();
        points::arm("book.switch.committed", &partition, {
            let (h, book, said) = (Arc::downgrade(&h), h.one.1.clone(), Arc::clone(&said));
            let (partition, account) = (partition.clone(), account.clone());
            Arc::new(move |_| {
                if deposed {
                    seat_taken(&h);
                }
                assert!(!meridian_changes::fenced_seen(), "nothing refused yet");
                let (book, partition, account) = (book.clone(), partition.clone(), account.clone());
                // On a thread of its own, as a request is.
                let asked = std::thread::spawn(move || {
                    let refused = asked_briefly(&book, "g1", (&partition, &account), token);
                    (refused.unwrap_err(), meridian_changes::fenced_seen())
                });
                said.lock().unwrap().push(asked.join().unwrap());
                Ok(())
            })
        });
        moved_in::swept(&h);
        points::disarm("book.switch.committed", &partition);
        let mut said = said.lock().unwrap();
        assert_eq!(said.len(), 1, "asked once, let go: {said:?}");
        said.remove(0)
    });
    blocking(move || drop(h));
    answered
}

/// Finding 2 of the review of part 2b's merge (M5 5.3, "its seat lost"): a
/// partition let go and not switched, its writer's seat another member's
/// since, is "not the owner" with the facts, and the writer steps down;
/// never held to the end of the hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_source_of_a_partition_let_go_is_not_the_owner_at_once() {
    let (refused, stepped_down) = asked_at_a_let_go_home("ACC-2B-DEPOSED", true).await;
    assert_eq!(facts_of(&refused).item, partition_of(1, 0));
    assert!(stepped_down, "told to step down");
}

/// The same, its seat its own: held, and never told to step down.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_seated_source_of_a_partition_let_go_holds_the_command() {
    let (refused, stepped_down) = asked_at_a_let_go_home("ACC-2B-SEATED", false).await;
    hold_ended(&refused);
    assert!(!stepped_down, "its seat is its own");
}
