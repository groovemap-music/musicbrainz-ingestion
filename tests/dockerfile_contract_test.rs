#[test]
fn runtime_image_uses_repository_identity_and_safe_boundaries() {
    let dockerfile = include_str!("../Dockerfile");
    assert!(dockerfile.contains("org.opencontainers.image.title=\"musicbrainz-ingestion\""));
    assert!(dockerfile.contains("github.com/groovemap-music/musicbrainz-ingestion"));
    assert!(dockerfile.contains("org.opencontainers.image.licenses=\"MIT\""));
    assert_eq!(dockerfile.matches("cargo build --release --locked").count(), 2);
    assert!(dockerfile.contains("USER ${UID}:${GID}"));
    // The health check must follow HEALTH_PORT (default 8000), not a hard-coded port.
    let healthcheck = dockerfile.lines().find(|l| l.contains("curl") && l.contains("/health")).expect("a curl health check");
    assert!(healthcheck.contains("${HEALTH_PORT:-8000}"), "health check ignores HEALTH_PORT: {healthcheck}");
    assert!(!healthcheck.contains("localhost:8000"));
    assert!(!dockerfile.contains("CMD [\"curl\""), "exec form would not expand HEALTH_PORT");
    assert!(!dockerfile.lines().any(|line| {
        line.trim_start().starts_with("ENV ")
            && ["PASSWORD", "USERNAME", "SECRET", "TOKEN", "CREDENTIAL", "PRIVATE_KEY"].iter().any(|key| line.contains(key))
    }));
}
