//! nats.rs's own tests, kept beside it.

#[cfg(test)]
mod size_tests {
    use super::super::*;

    #[test]
    fn an_answer_past_the_limit_is_named_by_topic_and_size() {
        let most = 1_048_576;
        assert_eq!(past_the_broker("platform.x.query.y", most, most), None);
        let said = past_the_broker(
            "platform.config.query.read-plugin-catalogue",
            1_050_251,
            most,
        )
        .expect("past the limit");
        assert!(
            said.contains("`platform.config.query.read-plugin-catalogue`"),
            "{said}"
        );
        assert!(said.contains("1050251 bytes"), "{said}");
        assert!(said.contains("limit of 1048576 bytes"), "{said}");
        // A broker that states no limit is not second-guessed.
        assert_eq!(past_the_broker("platform.x.query.y", 5, 0), None);
    }
}

#[cfg(test)]
mod listening_tests {
    use super::super::*;

    #[test]
    fn subscriptions_made_and_dropped_are_not_held_for_ever() {
        let listening = Listening::default();
        let kept = DropCount::default();
        listening.hold(&kept);
        for _ in 0..10_000 {
            listening.hold(&DropCount::default());
        }
        let held = listening.0.lock().unwrap().len();
        assert!(
            held <= 8,
            "{held} held of 10,000 made and dropped and 1 live"
        );
        // And the one live still counts a connection lost.
        assert_eq!(listening.lost(), 1);
        assert_eq!(kept.get(), 1);
    }
}

#[cfg(test)]
mod bounded_tests {
    use super::super::*;
    use std::sync::atomic::AtomicUsize;

    /// A burst of requests: never more than the permits answering at once,
    /// and every one answered, admitted at the gate as the broker's are
    /// (the resilience spec's section 10a): one caller's burst within its
    /// share waits its turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_is_answered_at_most_handlers_at_once_at_a_time() {
        let now = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for n in 0..(meridian_budget::HANDLERS_AT_ONCE * 5) {
            let (now, most) = (now.clone(), most.clone());
            let handler: Handler = Arc::new(move |_| {
                let at = now.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(at, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                now.fetch_sub(1, Ordering::SeqCst);
                Ok((n.to_string(), Vec::new()))
            });
            let asked = Envelope {
                meta: None,
                payload_type: String::new(),
                payload: Vec::new(),
            };
            tasks.push(tokio::spawn(async move {
                crate::router::admitted(
                    "platform.lake.query.list-quotes",
                    asked,
                    handler,
                    crate::time_left::Wait::from_delivery(
                        std::time::Instant::now(),
                        Duration::from_secs(5),
                    ),
                    crate::sender::Verified::Here,
                    crate::sender::Counted::default(),
                )
                .await
                .0
                .unwrap()
                .unwrap()
                .0
                .parse::<usize>()
                .unwrap()
            }));
        }
        let mut answered = Vec::new();
        for task in tasks {
            answered.push(task.await.unwrap());
        }
        answered.sort_unstable();
        assert_eq!(
            answered,
            (0..meridian_budget::HANDLERS_AT_ONCE * 5).collect::<Vec<_>>()
        );
        let most = most.load(Ordering::SeqCst);
        assert!(
            most <= meridian_budget::HANDLERS_AT_ONCE,
            "{most} answered at once"
        );
        assert!(most > 1, "answered concurrently all the same: {most}");
    }
}
