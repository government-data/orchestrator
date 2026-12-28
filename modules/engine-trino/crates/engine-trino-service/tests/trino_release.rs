//! The Trino release this module ships is declared once, as the version of
//! the `trino-cluster` capability it provides (module.yaml), which
//! query-trino's workers require exactly and quality-sdk refuses to publish
//! or apply otherwise. The runners' `TRINO_VERSION` (compose.yml), which
//! picks the session properties they send, must be that release, and so
//! must the Trino the platform's image is built from (images/trino).

const MANIFEST: &str = include_str!("../../../module.yaml");
const COMPOSE: &str = include_str!("../../../compose.yml");
const IMAGE: &str = include_str!("../../../../../images/trino/Dockerfile");

/// `trino-cluster`'s version in the manifest's `provides`.
fn declared() -> u32 {
    let mut lines = MANIFEST
        .lines()
        .skip_while(|l| l.trim() != "- name: trino-cluster");
    lines.next().expect("module.yaml provides trino-cluster");
    let version = lines
        .map(str::trim)
        .find_map(|l| l.strip_prefix("version: "))
        .expect("trino-cluster has a version");
    version
        .parse()
        .expect("trino-cluster's version is a number")
}

#[test]
fn the_runners_trino_version_is_the_declared_trino_release() {
    let versions: Vec<u32> = COMPOSE
        .lines()
        .filter_map(|l| l.trim().strip_prefix("TRINO_VERSION: "))
        .map(|v| {
            v.trim_matches('"')
                .parse()
                .expect("TRINO_VERSION is a number")
        })
        .collect();
    assert!(!versions.is_empty(), "compose.yml sets TRINO_VERSION");
    for v in versions {
        assert_eq!(
            v,
            declared(),
            "TRINO_VERSION is not trino-cluster's version"
        );
    }
}

#[test]
fn the_image_is_built_from_the_declared_trino_release() {
    let from: Vec<&str> = IMAGE
        .lines()
        .filter_map(|l| l.trim().strip_prefix("FROM docker.io/trinodb/trino:"))
        .collect();
    assert_eq!(from.len(), 1, "images/trino builds from one trinodb/trino");
    let (tag, digest) = from[0]
        .split_once('@')
        .expect("trinodb/trino pinned by tag and digest");
    assert!(digest.starts_with("sha256:"), "pinned by its sha256");
    assert_eq!(
        tag.parse::<u32>()
            .expect("trinodb/trino's tag is a release"),
        declared(),
        "images/trino is not trino-cluster's release"
    );
}
