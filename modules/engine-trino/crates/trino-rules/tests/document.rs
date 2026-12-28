//! The rules document from fake grants shaped as the core serves them
//! (core decisions 0089, point 3.4, and 0090, point 7.2).

use serde_json::{json, Value};
use trino_rules::{document, Grant};

const ANA: &str = "person-00000000-0000-4000-8000-00000000000a";

fn grants(v: Value) -> Vec<Grant> {
    serde_json::from_value(v).expect("grants parse")
}

fn core() -> Vec<Grant> {
    grants(json!([
        {"subject": "job_rules_loans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["INSERT", "DELETE"], "rows": {"column": "dataset", "in": ["loans"]}},
        {"subject": "job_rules_loans", "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_report_loans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["SELECT"], "rows": {"column": "dataset", "in": ["loans"]}},
        {"subject": "job_source_crm", "namespace": "src_crm.*", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_maint_loans", "namespace": "loans_bronze", "tables": ["*"],
         "privileges": ["SELECT", "INSERT", "DELETE"]},
        {"subject": ANA, "namespace": "quality_gold", "tables": ["*"], "privileges": ["SELECT"],
         "rows": {"column": "dataset", "in": ["loans", "savings"]}},
        {"subject": "person-00000000-0000-4000-8000-00000000000b", "namespace": "quality_gold",
         "tables": ["*"], "privileges": ["SELECT"], "rows": {"column": "dataset", "in": []}}
    ]))
}

fn tables(doc: &Value) -> Vec<Value> {
    doc["tables"].as_array().unwrap().clone()
}

fn position(rules: &[Value], user: &str, table: &str) -> usize {
    rules
        .iter()
        .position(|r| r["user"] == user && r["table"] == table)
        .unwrap_or_else(|| panic!("no rule for {user} on {table}"))
}

#[test]
fn the_order_is_admin_dollar_jobs_people_superset_modules_none() {
    let modules = grants(
        json!([{"subject": "job_extract_loans", "namespace": "loans_bronze",
        "tables": ["*"], "privileges": ["INSERT"]}]),
    );
    let (doc, invalid) = document(&core(), &modules);
    assert!(invalid.is_empty());
    let t = tables(&doc);
    assert_eq!(t[0]["user"], "qd-admin");
    assert_eq!(
        t[1]["table"], ".*[$].*",
        "people refused metadata tables first"
    );
    assert_eq!(
        t[2]["table"], ".*[$]refs",
        "jobs' $refs before their filtered rules"
    );
    let rules = position(&t, "job_rules_loans", ".*");
    let report_snapshots = position(&t, "job_report_loans", ".*[$]snapshots");
    let report = position(&t, "job_report_loans", ".*");
    let ana = position(&t, ANA, ".*");
    let superset = t.iter().position(|r| r["user"] == "bi-superset").unwrap();
    let module = position(&t, "job_extract_loans", ".*");
    assert!(rules < report_snapshots && report_snapshots < report && report < ana);
    assert!(ana < superset && superset < module);
    assert_eq!(t.last().unwrap(), &json!({"privileges": []}));
}

#[test]
fn grants_become_table_rules_with_row_filters() {
    let (doc, _) = document(&core(), &[]);
    let t = tables(&doc);
    let rules = &t[position(&t, "job_rules_loans", ".*")];
    assert_eq!(rules["catalog"], "lake_qd_lake");
    assert_eq!(rules["schema"], "quality_gold");
    assert_eq!(rules["privileges"], json!(["INSERT", "DELETE"]));
    assert_eq!(rules["filter"], "dataset IN ('loans')");
    assert!(rules.get("OWNERSHIP").is_none());
    let ana = &t[position(&t, ANA, ".*")];
    assert_eq!(ana["catalog"], "gold_qd_lake");
    assert_eq!(ana["filter"], "dataset IN ('loans', 'savings')");
    let nobody = &t[position(&t, "person-00000000-0000-4000-8000-00000000000b", ".*")];
    assert_eq!(nobody["filter"], "false", "no dataset: no row");
    let maint = &t[position(&t, "job_maint_loans", ".*")];
    assert_eq!(maint["catalog"], "lake_maint_qd_lake");
    let source = &t[position(&t, "job_source_crm", ".*")];
    assert_eq!(source["catalog"], "src_crm");
    assert!(source.get("schema").is_none());
    // bi-superset reads every row of which datasets have their own
    // dashboard (quality decision 0111) and no row of the rest of gold.
    let own = position(&t, "bi-superset", "(v_)?dataset_dashboards");
    assert_eq!(t[own]["catalog"], "gold_[a-z0-9_]+");
    assert_eq!(t[own]["schema"], "quality_gold");
    assert!(t[own].get("filter").is_none());
    let rest = t
        .iter()
        .position(|r| r["user"] == "bi-superset" && r.get("table").is_none())
        .unwrap();
    assert!(
        own < rest,
        "the dashboards' rule first: Trino takes the first match"
    );
    assert_eq!(t[rest]["filter"], "false");
}

#[test]
fn catalogs_queries_sessions_functions_and_procedures() {
    let (doc, _) = document(&core(), &[]);
    let catalogs = doc["catalogs"].as_array().unwrap();
    let access = |user: &str, catalog: &str| {
        catalogs
            .iter()
            .find(|r| r["user"] == user && r["catalog"] == catalog)
            .map(|r| r["allow"].clone())
    };
    assert_eq!(
        access("job_rules_loans", "lake_qd_lake"),
        Some(json!("all"))
    );
    assert_eq!(access(ANA, "gold_qd_lake"), Some(json!("read-only")));
    assert_eq!(access(ANA, "lake_qd_lake"), None);
    assert_eq!(catalogs.last().unwrap(), &json!({"allow": "none"}));
    assert_eq!(
        access("job_catalog", "src_[a-z0-9_]+"),
        Some(json!("owner"))
    );
    assert_eq!(
        doc["system_session_properties"],
        json!([{"user": "qd-admin", "allow": true}, {"allow": false}])
    );
    assert_eq!(
        doc["queries"][0]["allow"],
        json!(["execute", "view", "kill"])
    );
    assert_eq!(doc["queries"][1]["allow"], json!(["execute"]));
    assert_eq!(
        doc["functions"].as_array().unwrap().last().unwrap()["schema"],
        "builtin"
    );
    assert_eq!(doc["procedures"], json!([{"privileges": []}]));
    // The metrics scrape's fixed management user reads, never writes.
    assert_eq!(
        doc["system_information"],
        json!([
            {"user": "qd-admin", "allow": ["read", "write"]},
            {"user": "qd-metrics", "allow": ["read"]},
        ])
    );
}

/// Quality decision 0108: a source's user runs its own catalog's
/// `system.query` (the databases its login may read), by exact names; no
/// other user and no other catalog gets it.
#[test]
fn a_source_user_runs_its_own_catalogs_system_query_and_an_extract_user_its_sources() {
    let mut gs = core();
    gs.extend(grants(json!([
        {"subject": "job_source_crm__ledger", "namespace": "src_crm__ledger.*", "tables": ["*"],
         "privileges": ["SELECT"]},
        // A source's user granted another's catalog: no system.query there.
        {"subject": "job_source_hr", "namespace": "src_crm.*", "tables": ["*"],
         "privileges": ["SELECT"]},
        // A dataset's extract user runs the source's it reads, for its
        // `fingerprint` job (quality decision 0109); not another schema's.
        {"subject": "job_extract_loans", "namespace": "src_crm.*", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_extract_loans", "namespace": "lake_qd_lake.loans_bronze", "tables": ["*"],
         "privileges": ["SELECT"]}
    ])));
    let (doc, invalid) = document(&gs, &[]);
    assert!(invalid.is_empty());
    let functions = doc["functions"].as_array().unwrap();
    let query: Vec<(&str, &str)> = functions
        .iter()
        .filter(|r| r["function"] == "query")
        .map(|r| (r["user"].as_str().unwrap(), r["catalog"].as_str().unwrap()))
        .collect();
    assert_eq!(
        query,
        [
            ("job_source_crm", "src_crm"),
            ("job_source_crm__ledger", "src_crm__ledger"),
            ("job_extract_loans", "src_crm")
        ]
    );
    for r in functions.iter().filter(|r| r["function"] == "query") {
        assert_eq!(
            (&r["schema"], &r["privileges"]),
            (&json!("system"), &json!(["EXECUTE"]))
        );
    }
    assert_eq!(
        functions.last().unwrap(),
        &json!({"catalog": "system", "schema": "builtin", "privileges": ["EXECUTE", "GRANT_EXECUTE"]})
    );
}

#[test]
fn a_grant_that_could_change_a_rule_is_left_out() {
    let bad = grants(json!([
        {"subject": "job_rules_loans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["DELETE"], "rows": {"column": "dataset", "in": ["x') OR (1=1"]}},
        {"subject": "job_rules_lo.ans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["DELETE"]},
        {"subject": "jobx_rules_loans", "namespace": "a", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "loans_bronze", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "quality_gold", "tables": ["*"], "privileges": ["INSERT"]},
        {"subject": "job_rules_loans", "namespace": "quality_gold", "tables": ["t.*"],
         "privileges": ["SELECT"]},
        {"subject": "job_rules_loans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": []}
    ]));
    let (doc, invalid) = document(&bad, &[]);
    assert_eq!(invalid.len(), 7);
    let text = doc.to_string();
    assert!(!text.contains("1=1") && !text.contains("lo.ans") && !text.contains("jobx"));
}

#[test]
fn unknown_fields_are_refused() {
    let r: Result<Vec<Grant>, _> = serde_json::from_value(json!([{"subject": "job_rules_a",
        "namespace": "n", "tables": ["*"], "privileges": ["SELECT"], "mask": "x"}]));
    assert!(r.is_err());
}

#[test]
fn a_refs_table_is_granted_by_its_exact_name() {
    let g = grants(json!([
        {"subject": "job_report_loans", "namespace": "loans_silver", "tables": ["records$refs"],
         "privileges": ["SELECT"]},
        {"subject": "job_report_loans", "namespace": "loans_silver", "tables": ["records$files"],
         "privileges": ["SELECT"]},
        {"subject": "job_report_loans", "namespace": "loans_silver", "tables": ["$refs"],
         "privileges": ["SELECT"]}
    ]));
    let (doc, invalid) = document(&g, &[]);
    assert_eq!(invalid.len(), 2, "another $ table, and no base table");
    let t = tables(&doc);
    let rules: Vec<&Value> = t
        .iter()
        .filter(|r| r["user"] == "job_report_loans" && r["schema"] == "loans_silver")
        .collect();
    assert_eq!(rules.len(), 1, "no $snapshots rule on a $refs grant");
    assert_eq!(rules[0]["table"], "(records[$]refs)");
    assert_eq!(rules[0]["privileges"], json!(["SELECT"]));
}

#[test]
fn a_maintenance_user_owns_the_tables_of_its_own_bronze_and_silver() {
    let g = grants(json!([
        {"subject": "job_maint_loans", "namespace": "loans_bronze", "tables": ["*"],
         "privileges": ["SELECT", "INSERT", "DELETE"]},
        {"subject": "job_maint_loans", "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT", "INSERT", "DELETE"]},
        {"subject": "job_maint_loans", "namespace": "savings_bronze", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_maint_loans", "namespace": "lake_qd_lake.loans_bronze", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_maint_loans", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["SELECT", "DELETE"]},
        {"subject": "job_maint_gold", "namespace": "quality_gold", "tables": ["*"],
         "privileges": ["SELECT", "DELETE"]},
        {"subject": "job_extract_loans", "namespace": "loans_bronze", "tables": ["*"],
         "privileges": ["SELECT", "INSERT", "DELETE"]}
    ]));
    let (doc, invalid) = document(&g, &[]);
    assert!(invalid.is_empty());
    let t = tables(&doc);
    let privileges = |user: &str, catalog: &str, schema: &str| {
        t.iter()
            .find(|r| r["user"] == user && r["catalog"] == catalog && r["schema"] == schema)
            .map(|r| r["privileges"].clone())
            .unwrap_or_else(|| panic!("no rule for {user} on {catalog}.{schema}"))
    };
    let owner = json!(["SELECT", "INSERT", "DELETE", "OWNERSHIP"]);
    assert_eq!(
        privileges("job_maint_loans", "lake_maint_qd_lake", "loans_bronze"),
        owner
    );
    assert_eq!(
        privileges("job_maint_loans", "lake_maint_qd_lake", "loans_silver"),
        owner
    );
    let not_own = [
        ("job_maint_loans", "lake_maint_qd_lake", "savings_bronze"),
        ("job_maint_loans", "lake_qd_lake", "loans_bronze"),
        ("job_maint_loans", "lake_maint_qd_lake", "quality_gold"),
        ("job_maint_gold", "lake_maint_qd_lake", "quality_gold"),
        ("job_extract_loans", "lake_qd_lake", "loans_bronze"),
    ];
    for (user, catalog, schema) in not_own {
        let p = privileges(user, catalog, schema);
        assert!(
            !p.as_array().unwrap().contains(&json!("OWNERSHIP")),
            "{user} on {catalog}.{schema}"
        );
    }
    // Its prepare creates those two schemas, and only those.
    assert_eq!(
        doc["schemas"],
        json!([
            {"user": "qd-admin", "owner": true},
            {"user": "job_catalog", "catalog": "src_[a-z0-9_]+", "owner": true},
            {"user": "job_maint_loans", "catalog": "lake_maint_qd_lake", "schema": "loans_bronze",
             "owner": true},
            {"user": "job_maint_loans", "catalog": "lake_maint_qd_lake", "schema": "loans_silver",
             "owner": true},
            {"owner": false}
        ])
    );
}

#[test]
fn a_console_or_lookup_run_user_is_taken_only_by_its_run_name() {
    let run = "r0b9c6a1e000040008000000000000091";
    let g = grants(json!([
        {"subject": format!("job_console_{run}"), "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": format!("job_console_{run}"), "namespace": "quality_gold",
         "tables": ["run_summary"], "privileges": ["SELECT"],
         "rows": {"column": "dataset", "in": ["loans"]}},
        {"subject": format!("job_lookup_{run}"), "namespace": "quality_gold",
         "tables": ["entity_icd"], "privileges": ["SELECT"]},
        {"subject": "job_console_loans", "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": "job_lookup_r0B9C6A1E000040008000000000000091", "namespace": "quality_gold",
         "tables": ["entity_icd"], "privileges": ["SELECT"]},
        {"subject": "job_lookup_r0b9c6a1e00004000800000000000009", "namespace": "quality_gold",
         "tables": ["entity_icd"], "privileges": ["SELECT"]}
    ]));
    let (doc, invalid) = document(&g, &[]);
    assert_eq!(invalid.len(), 3, "a dataset name, upper case, 31 digits");
    let t = tables(&doc);
    let on = |user: String, schema: &str| {
        t.iter()
            .any(|r| r["user"] == user && r["catalog"] == "lake_qd_lake" && r["schema"] == schema)
    };
    assert!(on(format!("job_console_{run}"), "loans_silver"));
    assert!(on(format!("job_console_{run}"), "quality_gold"));
    assert!(on(format!("job_lookup_{run}"), "quality_gold"));
    assert!(!doc.to_string().contains("job_console_loans"));
}

/// Core decision 0089's amendment (2026-12-01): a person reads the silver
/// schemas the core grants, through the read-only `gold` catalog, and
/// never bronze, a source, another catalog or a write.
#[test]
fn a_person_reads_the_silver_the_core_grants_and_nothing_else() {
    let g = grants(json!([
        {"subject": ANA, "namespace": "quality_gold", "tables": ["v_run_summary"],
         "privileges": ["SELECT"], "rows": {"column": "dataset", "in": ["loans"]}},
        {"subject": ANA, "namespace": "loans_silver", "tables": ["*"], "privileges": ["SELECT"]}
    ]));
    let (doc, invalid) = document(&g, &[]);
    assert!(invalid.is_empty());
    let t = tables(&doc);
    let silver = t
        .iter()
        .find(|r| r["user"] == ANA && r["schema"] == "loans_silver")
        .expect("a silver rule");
    assert_eq!(
        silver,
        &json!({"user": ANA, "catalog": "gold_qd_lake", "schema": "loans_silver", "table": ".*",
            "privileges": ["SELECT"]})
    );
    let gold = t
        .iter()
        .find(|r| r["user"] == ANA && r["schema"] == "quality_gold")
        .expect("a gold rule");
    assert_eq!(gold["filter"], "dataset IN ('loans')");
    let dollar = position(&t, "person-[0-9a-f-]{36}|bi-superset", ".*[$].*");
    assert!(
        dollar < position(&t, ANA, ".*"),
        "no $ table of silver either"
    );
    let catalogs = doc["catalogs"].as_array().unwrap();
    let ana: Vec<&Value> = catalogs.iter().filter(|r| r["user"] == ANA).collect();
    assert_eq!(
        ana,
        [&json!({"user": ANA, "catalog": "gold_qd_lake", "allow": "read-only"})]
    );

    let refused = grants(json!([
        {"subject": ANA, "namespace": "loans_bronze", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "_silver", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "lake_qd_lake.loans_silver", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "lake_maint_qd_lake.loans_silver", "tables": ["*"],
         "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "src_crm.*", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "src_crm.dbo", "tables": ["*"], "privileges": ["SELECT"]},
        {"subject": ANA, "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT", "INSERT"]},
        {"subject": ANA, "namespace": "quality_scratch", "tables": ["*"],
         "privileges": ["SELECT"]}
    ]));
    let (doc, invalid) = document(&refused, &[]);
    assert_eq!(invalid.len(), 8);
    assert!(!tables(&doc).iter().any(|r| r["user"] == ANA));
    let catalogs = doc["catalogs"].as_array().unwrap();
    assert!(!catalogs.iter().any(|r| r["user"] == ANA));
}

/// Core decision 0098, ruling 8 (quality decision 0112: the owners'
/// directory, the advisors' before): the directory step's own user
/// reads its dataset's table; its grant is kept like any job user's.
#[test]
fn the_directory_steps_user_gets_its_table() {
    let g = grants(json!([
        {"subject": "job_directory_advisors", "namespace": "advisors_silver",
         "tables": ["staff"], "privileges": ["SELECT"]},
        {"subject": "job_directory_Advisors", "namespace": "advisors_silver",
         "tables": ["staff"], "privileges": ["SELECT"]}
    ]));
    let (doc, _) = document(&g, &[]);
    let t = tables(&doc);
    let r = &t[position(&t, "job_directory_advisors", "(staff)")];
    assert_eq!(r["schema"], "advisors_silver");
    assert_eq!(r["privileges"], json!(["SELECT"]));
    assert!(!t.iter().any(|r| r["user"] == "job_directory_Advisors"));
}

const CONSOLE: &str = "job_console_r0b9c6a1e000040008000000000000091";

#[test]
fn a_masked_grant_carries_column_masks_and_refuses_other_metadata() {
    let core = grants(json!([
        {"subject": CONSOLE, "namespace": "loans_silver", "tables": ["*"],
         "privileges": ["SELECT"], "masked": [
            {"column": "Documento", "type": "varchar"},
            {"column": "nombre", "type": "varchar(20)"},
            {"column": "monto", "type": "double"},
            {"column": "odd\"name", "type": "varchar"},
            {"column": "fecha"},
            {"column": "DOCUMENTO"}
         ]},
        {"subject": CONSOLE, "namespace": "savings_silver", "tables": ["*"],
         "privileges": ["SELECT"]}
    ]));
    let (doc, invalid) = document(&core, &[]);
    assert!(invalid.is_empty(), "{invalid:?}");
    let t = tables(&doc);
    let rule = t
        .iter()
        .find(|r| r["user"] == CONSOLE && r["schema"] == "loans_silver" && r["table"] == ".*")
        .unwrap();
    let cols = rule["columns"].as_array().unwrap();
    assert_eq!(cols.len(), 5, "a column named twice is kept once");
    assert_eq!(cols[0]["name"], "documento", "Trino's names are lower case");
    assert_eq!(
        cols[0]["mask"],
        "CAST(CASE WHEN \"documento\" IS NULL THEN NULL WHEN length(\"documento\") > 4 \
         THEN '••••' || substr(\"documento\", -4) ELSE '••••' END AS varchar)"
    );
    assert!(cols[1]["mask"]
        .as_str()
        .unwrap()
        .ends_with("AS varchar(20))"));
    assert_eq!(cols[2]["mask"], "NULL", "a number is hidden whole");
    assert!(cols[3]["mask"]
        .as_str()
        .unwrap()
        .contains("\"odd\"\"name\""));
    assert_eq!(cols[4]["mask"], "NULL", "an unknown type is hidden whole");
    // Its schema's metadata tables refused just before, `$refs` granted
    // to every job user earlier still.
    let refused = position(&t, CONSOLE, ".*[$].*");
    let granted = t.iter().position(|r| std::ptr::eq(r, rule)).unwrap();
    assert_eq!(refused + 1, granted);
    assert_eq!(t[refused]["schema"], "loans_silver");
    assert_eq!(t[refused]["privileges"], json!([]));
    assert!(t[refused].get("columns").is_none());
    assert!(position(&t, "job_[a-z0-9_]+", ".*[$]refs") < refused);
    // A grant with no mask has neither.
    let plain = t
        .iter()
        .filter(|r| r["schema"] == "savings_silver")
        .collect::<Vec<_>>();
    assert_eq!(plain.len(), 1);
    assert!(plain[0].get("columns").is_none());
}

#[test]
fn a_mask_that_could_change_a_rule_is_left_out() {
    let bad = [
        json!({"column": "", "type": "varchar"}),
        json!({"column": "a\nb", "type": "varchar"}),
        json!({"column": "a", "type": "varchar); DROP"}),
        json!({"column": "a", "type": "VARCHAR"}),
    ];
    for m in bad {
        let g = grants(json!([{"subject": CONSOLE, "namespace": "loans_silver",
            "tables": ["*"], "privileges": ["SELECT"], "masked": [m]}]));
        let (_, invalid) = document(&g, &[]);
        assert_eq!(invalid.len(), 1, "{m}");
    }
    // Masks go on reads only.
    let g = grants(
        json!([{"subject": "job_maint_loans", "namespace": "loans_silver",
        "tables": ["*"], "privileges": ["SELECT", "INSERT"],
        "masked": [{"column": "a", "type": "varchar"}]}]),
    );
    assert_eq!(document(&g, &[]).1.len(), 1);
}

/// A small deterministic generator (xorshift), for the property below
/// without a new dependency.
struct Gen(u64);

impl Gen {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[(self.next() % of.len() as u64) as usize]
    }
    fn name(&mut self) -> String {
        let chars = b"abcdefghijklmnopqrstuvwxyzABCZ0123456789_ \"'-.";
        let n = 1 + (self.next() % 20) as usize;
        (0..n)
            .map(|_| chars[(self.next() % chars.len() as u64) as usize] as char)
            .collect()
    }
}

#[test]
fn every_masked_column_gets_a_mask_of_its_type_and_no_other_column_does() {
    let types = [
        "varchar",
        "varchar(1)",
        "varchar(255)",
        "integer",
        "bigint",
        "double",
        "decimal(12, 2)",
        "date",
        "timestamp(6)",
        "boolean",
        "char(3)",
        "varbinary",
    ];
    let mut g = Gen(0x9e37_79b9_7f4a_7c15);
    for _ in 0..500 {
        let n = 1 + (g.next() % 8) as usize;
        let masked: Vec<Value> = (0..n)
            .map(|_| {
                let ty = g.pick(&types);
                if g.next().is_multiple_of(5) {
                    json!({"column": g.name()})
                } else {
                    json!({"column": g.name(), "type": ty})
                }
            })
            .collect();
        let core = grants(json!([
            {"subject": CONSOLE, "namespace": "loans_bronze", "tables": ["*"],
             "privileges": ["SELECT"], "masked": masked},
            {"subject": CONSOLE, "namespace": "loans_silver", "tables": ["*"],
             "privileges": ["SELECT"]}
        ]));
        let (doc, invalid) = document(&core, &[]);
        assert!(invalid.is_empty());
        let t = tables(&doc);
        let rule = t
            .iter()
            .find(|r| r["schema"] == "loans_bronze" && r["table"] == ".*")
            .unwrap();
        let cols = rule["columns"].as_array().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        let masked: Vec<&Value> = masked
            .iter()
            .filter(|m| seen.insert(m["column"].as_str().unwrap().to_lowercase()))
            .collect();
        assert_eq!(cols.len(), masked.len(), "each column once");
        for (c, m) in cols.iter().zip(&masked) {
            let name = m["column"].as_str().unwrap();
            assert_eq!(c["name"], name.to_lowercase());
            let mask = c["mask"].as_str().unwrap();
            match m["type"].as_str() {
                Some(ty) if ty.starts_with("varchar") => {
                    assert!(mask.ends_with(&format!(" AS {ty})")), "{mask}");
                    let quoted = format!("\"{}\"", name.to_lowercase().replace('"', "\"\""));
                    assert_eq!(mask.matches(&quoted).count(), 3, "{mask}");
                    // The quoted name is the only text taken from the grant.
                    let rest = mask.replace(&quoted, "C");
                    assert_eq!(
                        rest,
                        format!(
                            "CAST(CASE WHEN C IS NULL THEN NULL WHEN length(C) > 4 \
                             THEN '••••' || substr(C, -4) ELSE '••••' END AS {ty})"
                        )
                    );
                }
                _ => assert_eq!(mask, "NULL"),
            }
        }
        // The unmasked grant's rule carries none.
        let other = t
            .iter()
            .find(|r| r["schema"] == "loans_silver" && r["table"] == ".*")
            .unwrap();
        assert!(other.get("columns").is_none());
    }
}

#[test]
fn the_catalog_user_owns_the_sources_schemas_and_tables_and_reads_none() {
    let (doc, _) = document(&core(), &[]);
    let schemas = doc["schemas"].as_array().unwrap();
    assert!(schemas
        .contains(&json!({"user": "job_catalog", "catalog": "src_[a-z0-9_]+", "owner": true})));
    let t = tables(&doc);
    let rule = t
        .iter()
        .find(|r| r["user"] == "job_catalog")
        .expect("job_catalog's table rule");
    assert_eq!(rule["catalog"], "src_[a-z0-9_]+");
    assert_eq!(rule["privileges"], json!(["OWNERSHIP"]));
}
