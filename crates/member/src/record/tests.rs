use super::*;

/// DL 2026-12-25, point 1: that no floor is kept is said, never left out,
/// and a pod told it does not start.
#[test]
fn no_floor_is_a_value_said_and_refused_in_a_pod() {
    let none = || Some("none".to_string());
    assert_eq!(Floor::told(None, false), Ok(Floor::NotTold));
    assert_eq!(Floor::told(None, true), Ok(Floor::NotTold));
    assert_eq!(Floor::told(none(), false), Ok(Floor::NotKept));
    let refused = Floor::told(none(), true).expect_err("a pod keeps the floor");
    assert!(
        refused.contains("MERIDIAN_GENERATION_FLOOR_CONFIG_MAP is \"none\" in a Kubernetes pod"),
        "{refused}"
    );
    let named = Some("dev-generation-floor".to_string());
    assert_eq!(
        Floor::told(named, true),
        Ok(Floor::Kept("dev-generation-floor".into()))
    );
}

/// Told that none is kept, the conductor alone raises: a store waits for it,
/// as one told nothing does.
#[test]
fn with_no_floor_kept_the_conductor_alone_raises() {
    assert_eq!(raises("conductor", &Floor::NotKept), Ok(true));
    for store in ["bor", "lake", "instrument", "street"] {
        assert_eq!(raises(store, &Floor::NotKept), Ok(false), "{store}");
    }
}
