//! Refusal of a request that sets `scoring` or `filter` (slice C of #311).
//! The pure decision takes `query_present`, so both refusal kinds are proved
//! here. Both refusal kinds are also reachable over HTTP since `query` became
//! optional (#494).

use super::scoring_filter_refusal;

#[test]
fn refuses_scoring_with_a_query() {
    let refusal = scoring_filter_refusal(true, true, false).unwrap();
    assert_eq!(refusal.0, "scoring_filter_with_query");
}

#[test]
fn refuses_filter_with_a_query() {
    let refusal = scoring_filter_refusal(true, false, true).unwrap();
    assert_eq!(refusal.0, "scoring_filter_with_query");
}

#[test]
fn refuses_scoring_and_filter_with_a_query() {
    let refusal = scoring_filter_refusal(true, true, true).unwrap();
    assert_eq!(refusal.0, "scoring_filter_with_query");
    assert!(refusal.1.contains("scoring and filter"), "{}", refusal.1);
}

#[test]
fn refuses_scoring_without_a_query_until_the_engine_runs_it() {
    let refusal = scoring_filter_refusal(false, true, false).unwrap();
    assert_eq!(refusal.0, "scoring_filter_not_supported");
}

#[test]
fn refuses_filter_without_a_query_until_the_engine_runs_it() {
    let refusal = scoring_filter_refusal(false, false, true).unwrap();
    assert_eq!(refusal.0, "scoring_filter_not_supported");
}

#[test]
fn accepts_a_request_with_neither() {
    assert!(scoring_filter_refusal(true, false, false).is_none());
    assert!(scoring_filter_refusal(false, false, false).is_none());
}
