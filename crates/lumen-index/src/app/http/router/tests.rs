use super::*;

#[test]
fn anonymous_routes_are_exactly_the_four_probe_routes() {
    assert_eq!(
        ANONYMOUS_ROUTES,
        &["/healthz", "/readyz", "/metrics", "/version"]
    );
}

#[test]
fn is_anonymous_route_matches_exactly() {
    for path in ["/healthz", "/readyz", "/metrics", "/version"] {
        assert!(is_anonymous_route(path), "{path} must be anonymous");
    }
    for path in [
        "/debug/cluster",
        "/openapi.json",
        "/docs",
        "/healthz/",
        "/healthzx",
        "/collections",
        "/admin/backup",
        "",
    ] {
        assert!(!is_anonymous_route(path), "{path:?} must not be anonymous");
    }
}
