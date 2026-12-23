//! A layers bucket's catalogs (quality decision 0114, amendment of
//! 2026-12-22, layers per bucket): named from the bucket, told apart by
//! the rules, and its grants placed and checked as the platform's own.

use proptest::prelude::*;
use serde_json::{json, Value};
use trino_rules::{catalog_kind, document, layer_catalogs, platform_catalogs, CatalogKind, Grant};

const ANA: &str = "person-00000000-0000-4000-8000-00000000000a";

fn grants(v: Value) -> Vec<Grant> {
    serde_json::from_value(v).expect("grants parse")
}

/// A bucket name as the lake takes it: `[a-z0-9-]`, 3 to 63, no `-` at
/// either end.
fn bucket() -> impl Strategy<Value = String> {
    "[a-z0-9][a-z0-9-]{1,61}[a-z0-9]"
}

proptest! {
    #[test]
    fn a_bucket_s_catalogs_read_back_as_its_own(b in bucket()) {
        match layer_catalogs(&b) {
            None => prop_assert!(b.starts_with("qd-") || b == "maint" || b.starts_with("maint-")),
            Some([lake, maint, gold]) => {
                let safe = b.replace('-', "_");
                prop_assert_eq!(catalog_kind(&lake), (CatalogKind::Lake, Some(safe.as_str())));
                prop_assert_eq!(catalog_kind(&maint), (CatalogKind::Maint, Some(safe.as_str())));
                prop_assert_eq!(catalog_kind(&gold), (CatalogKind::Gold, Some(safe.as_str())));
                for c in [&lake, &maint, &gold] {
                    prop_assert!(c.len() <= 80);
                    prop_assert!(!["lake", "lake_maint", "gold"].contains(&c.as_str()));
                }
            }
        }
    }

    #[test]
    fn two_buckets_never_share_a_catalog(a in bucket(), b in bucket()) {
        prop_assume!(a != b);
        if let (Some(x), Some(y)) = (layer_catalogs(&a), layer_catalogs(&b)) {
            for c in &x {
                prop_assert!(!y.contains(c), "{} of {} and {}", c, a, b);
            }
        }
    }
}

#[test]
fn the_platform_s_catalogs_keep_their_kinds() {
    assert_eq!(
        catalog_kind("lake_qd_lake"),
        (CatalogKind::Lake, Some("qd_lake"))
    );
    assert_eq!(
        catalog_kind("lake_maint_qd_lake"),
        (CatalogKind::Maint, Some("qd_lake"))
    );
    assert_eq!(
        catalog_kind("gold_qd_lake"),
        (CatalogKind::Gold, Some("qd_lake"))
    );
    // No bucket goes unnamed: the bare names are nobody's catalogs.
    for bare in ["lake", "lake_maint", "gold"] {
        assert_eq!(catalog_kind(bare).0, CatalogKind::Other, "{bare}");
    }
    assert_eq!(
        platform_catalogs(),
        [
            "lake_qd_lake".to_string(),
            "lake_maint_qd_lake".into(),
            "gold_qd_lake".into()
        ]
    );
    assert_eq!(catalog_kind("src_crm"), (CatalogKind::Source, None));
    assert_eq!(catalog_kind("lakehouse").0, CatalogKind::Other);
    assert_eq!(catalog_kind("golden").0, CatalogKind::Other);
    assert_eq!(catalog_kind("system").0, CatalogKind::Other);
    assert!(layer_catalogs("qd-lake").is_none());
    assert!(layer_catalogs("maint").is_none() && layer_catalogs("maint-a").is_none());
    assert_eq!(
        layer_catalogs("datos-a").unwrap(),
        ["lake_datos_a", "lake_maint_datos_a", "gold_datos_a"]
    );
}

fn bucket_grants() -> Vec<Grant> {
    grants(json!([
        {"subject": "job_maint_ventas", "namespace": "lake_maint_datos_a.ventas_bronze",
         "tables": ["*"], "privileges": ["SELECT", "INSERT", "DELETE"]},
        {"subject": "job_rules_ventas", "namespace": "lake_datos_a.ventas_silver",
         "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "gold_datos_a.quality_gold", "tables": ["*"],
         "privileges": ["SELECT"], "rows": {"column": "dataset", "in": ["ventas"]}},
        {"subject": ANA, "namespace": "gold_datos_a.ventas_silver", "tables": ["*"],
         "privileges": ["SELECT"]}
    ]))
}

#[test]
fn a_bucket_s_grants_are_placed_in_its_catalogs() {
    let (doc, invalid) = document(&bucket_grants(), &[]);
    assert!(invalid.is_empty(), "{invalid:?}");
    let tables = doc["tables"].as_array().unwrap();
    let rule = |user: &str, catalog: &str, schema: &str| {
        tables
            .iter()
            .find(|r| r["user"] == user && r["catalog"] == catalog && r["schema"] == schema)
            .unwrap_or_else(|| panic!("no rule for {user} on {catalog}.{schema}"))
            .clone()
    };
    // The maintenance user owns its own bronze in its bucket's catalog.
    let m = rule("job_maint_ventas", "lake_maint_datos_a", "ventas_bronze");
    assert!(m["privileges"]
        .as_array()
        .unwrap()
        .contains(&json!("OWNERSHIP")));
    let schemas = doc["schemas"].as_array().unwrap();
    assert!(schemas.iter().any(|s| s["user"] == "job_maint_ventas"
        && s["catalog"] == "lake_maint_datos_a"
        && s["owner"] == true));
    assert_eq!(
        rule(ANA, "gold_datos_a", "quality_gold")["filter"],
        "dataset IN ('ventas')"
    );
    rule(ANA, "gold_datos_a", "ventas_silver");
    // Jobs' $refs in every warehouse; Superset lists every gold.
    let refs = tables.iter().find(|r| r["table"] == ".*[$]refs").unwrap();
    let lakes = regex_like(refs["catalog"].as_str().unwrap());
    for c in [
        "lake_qd_lake",
        "lake_maint_qd_lake",
        "lake_datos_a",
        "lake_maint_datos_a",
    ] {
        assert!(lakes(c), "{c}");
    }
    assert!(
        !lakes("lake") && !lakes("gold_qd_lake") && !lakes("gold_datos_a") && !lakes("src_crm")
    );
    let catalogs = doc["catalogs"].as_array().unwrap();
    let superset = catalogs
        .iter()
        .find(|r| r["user"] == "bi-superset")
        .unwrap();
    let golds = regex_like(superset["catalog"].as_str().unwrap());
    assert!(
        !golds("gold") && golds("gold_qd_lake") && golds("gold_datos_a") && !golds("lake_datos_a")
    );
    assert!(catalogs
        .iter()
        .any(|r| r["user"] == ANA && r["catalog"] == "gold_datos_a" && r["allow"] == "read-only"));
}

#[test]
fn a_person_never_reads_a_bucket_s_lake_nor_its_bronze() {
    for ns in [
        "lake_datos_a.quality_gold",
        "lake_maint_datos_a.ventas_silver",
        "gold_datos_a.ventas_bronze",
        "golden.quality_gold",
    ] {
        let g = grants(json!([{"subject": ANA, "namespace": ns, "tables": ["*"],
            "privileges": ["SELECT"]}]));
        let (_, invalid) = document(&g, &[]);
        assert_eq!(invalid.len(), 1, "{ns}");
    }
    // A maintenance user does not own another dataset's schema in a bucket.
    let g = grants(json!([{"subject": "job_maint_ventas",
        "namespace": "lake_maint_datos_a.otro_bronze", "tables": ["*"],
        "privileges": ["SELECT"]}]));
    let (doc, invalid) = document(&g, &[]);
    assert!(invalid.is_empty());
    let schemas = doc["schemas"].as_array().unwrap();
    assert!(!schemas
        .iter()
        .any(|s| s["user"] == "job_maint_ventas" && s["owner"] == true));
}

/// Whether a rule's catalog pattern, a plain alternation of `name` and
/// `name(_[a-z0-9_]+)?`, takes `c` whole (Trino matches the whole name).
fn regex_like(pattern: &str) -> impl Fn(&str) -> bool + '_ {
    move |c: &str| {
        pattern
            .split('|')
            .any(|alt| match alt.strip_suffix("_[a-z0-9_]+") {
                Some(base) => c
                    .strip_prefix(base)
                    .and_then(|r| r.strip_prefix('_'))
                    .is_some_and(|r| {
                        !r.is_empty()
                            && r.bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                    }),
                None => c == alt,
            })
    }
}
