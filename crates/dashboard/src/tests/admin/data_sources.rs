#[cfg(test)]
mod tests {
    use crate::admin::data_sources::*;
    use meridian_domain::lake;
    use meridian_domain::v1::{
        AccessRecords, DatasetEntitlement, DatasetGap, DatasetRef, GapCause, GapState,
        ListDatasetsReply, ListSourcePrioritiesReply, PriceKind, SourcePriority,
        SourceSwitchReason, SourceSwitched,
    };
    use meridian_pb::v1::DatasetLicence;
    use meridian_pb::v1::{DatasetDeclaration, ObservationMode};

    fn listed(personal_use: bool) -> ListDatasetsReply {
        ListDatasetsReply {
            datasets: vec![DatasetRef {
                dataset: "coinbase-1:daily".into(),
                instance_id: "coinbase-1".into(),
                vendor: "Coinbase".into(),
                declaration: Some(DatasetDeclaration {
                    key: "daily".into(),
                    vendor: "Coinbase".into(),
                    data_types: vec![lake::PRICE.into(), lake::BAR.into()],
                    modes: vec![ObservationMode::Pull as i32],
                    ..Default::default()
                }),
                unconverted_count: 2,
                miss_count: 1,
                closed_day_count: 3,
                outside_coverage_count: 1,
                ..Default::default()
            }],
            // The deployment's licence (contract v30 retired a catalogue's
            // licence_default, ruling 1032).
            licences: vec![DatasetLicence {
                dataset: "coinbase-1:daily".into(),
                kept: true,
                personal_use,
                ..Default::default()
            }],
            entitlements: vec![DatasetEntitlement {
                dataset: "coinbase-1:daily".into(),
                instance_id: crate::tests::tickets::OPS.into(),
                allowed: true,
                updated_by: "ada@example.com".into(),
                updated_at_ns: 1_791_417_600_000_000_000,
                ..Default::default()
            }],
        }
    }

    /// Two people holding read on the entitled plugin (Ada writes, Ben
    /// reads, on ops-1), and one administering it alone.
    fn two_readers() -> AccessRecords {
        crate::tests::tickets::records()
    }

    #[test]
    fn each_dataset_is_one_line_with_its_counts_and_the_default_licence() {
        let records = AccessRecords::default();
        let reply = listed(false);
        let body = page(
            &Ok(reply),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &records,
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("data-datasets=\"1\""), "{body}");
        assert!(body.contains("<td class=\"wide num\" data-unconverted>2</td>"));
        assert!(body.contains("data-closed-days"));
        assert!(body.contains(
            " data-closed-days title=\"3 (1 outside): 3 dated on a closed day of its calendar, \
             1 outside its coverage\">3 (1 outside)</td>"
        ));
        assert!(body.contains("<td class=\"wide num\" data-misses>1</td>"));
        assert!(body.contains("each use right restrictive"));
        assert!(!body.contains("not licensed:"));
        assert!(body.contains("data-entitled=\"1\""));
        assert!(body.contains("data-entitlements=\"1\""));
        assert!(body.contains("No priority is set"));
        assert!(!body.contains("data-one-person"));
        for (id, _) in TABS {
            assert!(body.contains(&format!("id=\"{id}\"")), "{id}");
        }
    }

    /// Step 3c's question 6 (ruling 1030): a dataset no deployment admin
    /// has licensed is said so, kept and read with each use right
    /// restrictive, and its licence's form opens kept with derived data not
    /// ticked.
    #[test]
    fn a_dataset_not_licensed_is_kept_and_read_each_use_right_restrictive() {
        let mut reply = listed(false);
        reply.licences.clear();
        let body = page(
            &Ok(reply),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("not licensed: kept and read, each use right restrictive"));
        assert!(body.contains("&quot;derived_use&quot;:[]"), "{body}");
        assert!(body.contains("&quot;kept&quot;:[&quot;1&quot;]"), "{body}");
    }

    /// Contract v30 (W10.1; ruling 1032): a dataset's terms and pricing, as
    /// its upload declares them, read whole in its vendor's cell's title.
    #[test]
    fn a_datasets_terms_and_pricing_are_read_in_its_vendors_title() {
        let mut reply = listed(false);
        reply.datasets[0]
            .declaration
            .as_mut()
            .unwrap()
            .terms_and_pricing = "Free; no redistribution.".into();
        let body = page(
            &Ok(reply),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(
            body.contains("; terms and pricing: Free; no redistribution.\">"),
            "{body}"
        );
    }

    /// Contract 28, amended 2026-10-31 (rulings 896, 906): the class of
    /// source beside the prices it qualifies, and whose aggregate beside the
    /// vendor, each read whole in its cell's title.
    #[test]
    fn a_dataset_shows_its_class_of_source_and_whose_aggregate() {
        let mut reply = listed(false);
        let declaration = reply.datasets[0].declaration.as_mut().unwrap();
        declaration.price_source_class = meridian_pb::v1::PriceSourceClass::Composite as i32;
        reply.licences[0].underlying_source = "Pyth's aggregate of its publishers".into();
        let body = page(
            &Ok(reply),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains(">Price (composite), Bar</td>"), "{body}");
        assert!(
            body.contains("Coinbase \u{b7} Pyth&#39;s aggregate of its publishers")
                || body.contains("Coinbase \u{b7} Pyth's aggregate of its publishers"),
            "{body}"
        );
        // Not stated, as every catalogue before the amendment.
        let body = page(
            &Ok(listed(false)),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains(">Price, Bar</td>"), "{body}");
        assert!(!body.contains("Coinbase \u{b7}"), "{body}");
    }

    /// Contract v30 (W10.6, W10.14): a line per gap not recovered, the
    /// unattributed one's dataset not yet known; and a default read standing
    /// on a backup "switched to backup source", on its priority and above
    /// the tabs, a switch back standing on nothing.
    #[test]
    fn gaps_and_a_read_standing_on_a_backup_are_shown() {
        let quote = |reason: SourceSwitchReason, at: i64| SourceSwitched {
            data_type: lake::QUOTE.into(),
            from_dataset: "kraken-1:ticker".into(),
            to_dataset: "coinbase-1:ticker".into(),
            reason: reason as i32,
            switched_at_ns: at,
            ..Default::default()
        };
        // Newest first: stalled now, after a switch back.
        let standing = standing_of(&[
            quote(SourceSwitchReason::Stalled, 3),
            quote(SourceSwitchReason::Restored, 2),
        ]);
        assert_eq!(standing.len(), 1);
        assert!(standing_of(&[
            quote(SourceSwitchReason::Restored, 4),
            quote(SourceSwitchReason::Stalled, 3)
        ])
        .is_empty());
        let gaps = vec![
            DatasetGap {
                gap_id: "GAP-02".into(),
                dataset: "drive-data:drive".into(),
                state: GapState::Unrecovered as i32,
                cause: GapCause::WriteAheadBound as i32,
                found_in_gap_id: "GAP-01".into(),
                ..Default::default()
            },
            DatasetGap {
                gap_id: "GAP-01".into(),
                state: GapState::Unrecovered as i32,
                cause: GapCause::WriteAheadBound as i32,
                valid_from_ns: 1_795_834_034_000_000_000,
                valid_until_ns: 1_795_834_099_000_000_000,
                ..Default::default()
            },
        ];
        let priorities = ListSourcePrioritiesReply {
            priorities: vec![SourcePriority {
                data_type: lake::QUOTE.into(),
                datasets: vec!["kraken-1:ticker".into(), "coinbase-1:ticker".into()],
                ..Default::default()
            }],
        };
        let body = page(
            &Ok(listed(false)),
            &Ok(priorities),
            &Ok(gaps),
            &Ok(standing),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("data-gaps=\"2\""), "{body}");
        assert!(body.contains(&format!(">{NOT_YET_KNOWN}</td>")));
        // The gap that names no dataset shows its window, both times (the
        // review of the lost stream's gap, finding 1).
        let (from, until) = (
            when(1_795_834_034_000_000_000),
            when(1_795_834_099_000_000_000),
        );
        assert_ne!(from, until);
        let window = format!("{} {} to {} {}", from.0, from.1, until.0, until.1);
        assert!(
            body.contains(&format!(">{window}</td>")),
            "{window}: {body}"
        );
        assert!(body.contains(">drive-data:drive</td>"));
        assert!(body.contains("write-ahead bound"));
        assert!(
            body.contains("data-switched title=") && body.contains(&format!(": {SWITCHED}</p>")),
            "on its priority and above the tabs"
        );
        assert!(body.contains("data-switched-line"));
        let none = page(
            &Ok(listed(false)),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(none.contains("data-gaps=\"0\"") && !none.contains(SWITCHED));
    }

    #[test]
    fn one_person_s_terms_read_by_two_people_are_flagged() {
        let records = two_readers();
        let rows_one = rows(&listed(true), &records);
        assert_eq!(
            rows_one[0].one_person_readers,
            vec![
                crate::tests::tickets::ADA.to_string(),
                crate::tests::tickets::BEN.to_string()
            ]
        );
        assert!(rows_one[0].warning(&records).unwrap().contains("2 people"));
        let body = page(
            &Ok(listed(true)),
            &Ok(ListSourcePrioritiesReply::default()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &records,
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("data-one-person"), "{body}");
        // Not one person's terms: no warning however many read.
        assert!(rows(&listed(false), &records)[0]
            .one_person_readers
            .is_empty());
    }

    #[test]
    fn a_priority_s_edit_carries_what_it_was_read_at() {
        let priorities = ListSourcePrioritiesReply {
            priorities: vec![SourcePriority {
                data_type: lake::PRICE.into(),
                kind: PriceKind::Close as i32,
                datasets: vec!["a-1:daily".into(), "b-1:daily".into()],
                updated_at_ns: 42,
                ..Default::default()
            }],
        };
        let body = page(
            &Ok(ListDatasetsReply::default()),
            &Ok(priorities),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("Price, close"));
        assert!(body.contains("a-1:daily then b-1:daily"));
        assert!(
            body.contains("against_updated_at_ns&quot;:&quot;42"),
            "{body}"
        );
        assert!(body.contains("No dataset yet"));
    }

    #[test]
    fn a_lake_not_answering_says_so_in_place_of_the_tables() {
        let body = page(
            &Err("timed out".into()),
            &Err("timed out".into()),
            &Ok(Vec::new()),
            &Ok(Vec::new()),
            &AccessRecords::default(),
            "<t>",
            "",
            &[],
            &(String::new(), String::new()),
        );
        assert!(body.contains("The lake did not answer: timed out"));
    }
}
