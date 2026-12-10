//! Refusal of a request that sets `scoring` or `filter` together with `query`
//! (slice C of #311). The pure decision takes `query_present`. Without `query`
//! the engine runs `scoring` and `filter` (#313), so nothing is refused.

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
fn accepts_scoring_without_a_query() {
    assert!(scoring_filter_refusal(false, true, false).is_none());
}

#[test]
fn accepts_scoring_and_filter_without_a_query() {
    assert!(scoring_filter_refusal(false, true, true).is_none());
}

#[test]
fn accepts_filter_alone_since_the_engine_runs_it() {
    // faberline/lumen#495: a filter without a query is the whole query.
    assert!(scoring_filter_refusal(false, false, true).is_none());
}

#[test]
fn accepts_a_request_with_neither() {
    assert!(scoring_filter_refusal(true, false, false).is_none());
    assert!(scoring_filter_refusal(false, false, false).is_none());
}
