#!/usr/bin/env bash
# The `maintain` job's statements on Trino (core decision 0090, point 6.5;
# rulings 122 to 125), as the core's job grants and trino-rules' document
# give its users on `lake_maint`:
#   - `job_maint_loans` on its bronze, partitioned by (cut, _load):
#     `optimize(file_size_threshold => '100MB') WHERE cut = …`, a count of a
#     superseded load as its own user, then that load's partition-only
#     `DELETE`; a `DELETE` of its dataset's old scratch rows (row filter on
#     `dataset`);
#   - `job_maint_gold` on gold's tables, with `SELECT` and `DELETE` only
#     (no ownership): `optimize(file_size_threshold => '100MB')`, whole and
#     `WHERE dataset = …`;
#   - the columns `optimize` answers (a bundle declares them).
# Each outcome is recorded; the run fails only on a setup step.
#
# Run alone, never during a build, from the repository's root:
#   RENDER=<target>/debug/examples/render tools/verify/trino_maintain_jobs.sh
# Containers, volumes and the network are `qs-verify-maint-*`, removed in a
# trap. Synthetic data only, no cloud account.
set -uo pipefail
P=qs-verify-maint
WAREHOUSE=qs-verify-warehouse
# shellcheck source=engine_trino_lib.sh
. "$(dirname "$0")/engine_trino_lib.sh"
: "${RENDER:?set RENDER to the render example of trino-rules}"

"$RENDER" >"$D/rules.json" 2>"$D/render.err" <<JSON || { cat "$D/render.err"; exit 1; }
{"core": [
  {"subject": "job_maint_loans", "namespace": "loans_bronze", "tables": ["*"],
   "privileges": ["SELECT", "INSERT", "DELETE"]},
  {"subject": "job_maint_loans", "namespace": "quality_scratch", "tables": ["record_icd"],
   "privileges": ["SELECT", "INSERT", "DELETE"], "rows": {"column": "dataset", "in": ["loans"]}},
  {"subject": "job_maint_gold", "namespace": "quality_gold", "tables": ["*"],
   "privileges": ["SELECT", "DELETE"]}
]}
JSON
et_pki
mkdir -p "$D/bin"
cat >"$D/bin/cols.sh" <<'SH'
#!/bin/bash
# cols.sh SQL (token in T): the first answer's columns, as JSON.
call() { curl -sS --cacert /run/qd-node/ca.crt -H "Authorization: Bearer $T" "$@"; }
r=$(call --data-binary "$1" https://localhost/v1/statement)
while :; do
  case $r in *'"columns":'*) c=${r#*'"columns":'}; echo "${c%%,\"data\"*}" | cut -c1-700; exit 0 ;; esac
  [[ $r =~ \"nextUri\":\"([^\"]+)\" ]] || { echo none; exit 0; }
  sleep 0.2; r=$(call "${BASH_REMATCH[1]}")
done
SH
chmod 755 "$D/bin/cols.sh"
et_rustfs || exit 1
et_rules "$D/rules.json"
et_core
et_coordinator || exit 1

admin=$(et_token qd-admin)
maint=$(et_token "job:00000000-0000-4000-8000-00000000000b:maint:loans")
gold=$(et_token "job:00000000-0000-4000-8000-00000000000c:maint:gold")
B=loans_bronze.loans
G=quality_gold.rule_results
S=quality_scratch.record_icd
setup() { tq_ok "setup" "$admin" "$1" | grep -q '^\[OK' || { tq "$admin" "$1"; echo "setup failed: $1"; exit 1; }; }
for q in "CREATE SCHEMA lake_qd_lake.loans_bronze" "CREATE SCHEMA lake_qd_lake.quality_gold" "CREATE SCHEMA lake_qd_lake.quality_scratch" \
  "CREATE TABLE lake_qd_lake.$B (id bigint, cut date, _load varchar) WITH (partitioning = ARRAY['cut', '_load'])" \
  "CREATE TABLE lake_qd_lake.$G (dataset varchar, cut date, run_id varchar, n bigint) WITH (partitioning = ARRAY['dataset'])" \
  "CREATE TABLE lake_qd_lake.$S (job_id varchar, dataset varchar, k varchar) WITH (partitioning = ARRAY['job_id'])"; do
  setup "$q"
done
# Several small files per partition: one INSERT each.
for i in 1 2 3; do
  setup "INSERT INTO lake_qd_lake.$B VALUES ($i, DATE '2026-10-31', 'j1')"
  setup "INSERT INTO lake_qd_lake.$B VALUES ($i, DATE '2026-10-31', 'j2')"
  setup "INSERT INTO lake_qd_lake.$G VALUES ('loans', DATE '2026-10-31', 'r1', $i)"
  setup "INSERT INTO lake_qd_lake.$G VALUES ('cards', DATE '2026-10-31', 'r1', $i)"
done
setup "INSERT INTO lake_qd_lake.$S VALUES ('old-job', 'loans', 'a'), ('old-job', 'cards', 'b')"

files() { tq "$admin" "SELECT count(*) FROM lake_qd_lake.$1 WHERE content = 0" ; }
# The answer's columns, as Trino names and types them (a bundle declares
# them): /verify/cols.sh, written before the coordinator starts.
columns() { docker exec -e T="$1" "$P-coordinator" /verify/cols.sh "$2"; }
info "bronze data files before: $(files "loans_bronze.\"loans\$files\"")"
tq_ok "maint: optimize WHERE cut (100MB)" "$maint" \
  "ALTER TABLE lake_maint_qd_lake.$B EXECUTE optimize(file_size_threshold => '100MB') WHERE cut = DATE '2026-10-31'"
info "bronze data files after: $(files "loans_bronze.\"loans\$files\"")"
info "optimize answers columns: $(columns "$maint" "ALTER TABLE lake_maint_qd_lake.$B EXECUTE optimize(file_size_threshold => '100MB') WHERE cut = DATE '2026-10-31'")"
info "a DELETE answers columns: $(columns "$admin" "DELETE FROM lake_qd_lake.$B WHERE _load = 'none'")"
expect "maint: a superseded load counted as its own user" '[[3]]' \
  "$(tq "$maint" "SELECT count(*) FROM lake_maint_qd_lake.$B WHERE cut = DATE '2026-10-31' AND _load = 'j1'")"
tq_ok "maint: the superseded load's partition-only DELETE" "$maint" \
  "DELETE FROM lake_maint_qd_lake.$B WHERE cut = DATE '2026-10-31' AND _load = 'j1'"
expect "maint: the accepted load is left" '[[3]]' \
  "$(tq "$admin" "SELECT count(*) FROM lake_qd_lake.$B WHERE _load = 'j2'")"
tq_ok "maint: its dataset's old scratch rows deleted" "$maint" \
  "DELETE FROM lake_maint_qd_lake.$S WHERE job_id = 'old-job'"
expect "maint: another dataset's scratch rows are left" '[["cards"]]' \
  "$(tq "$admin" "SELECT dataset FROM lake_qd_lake.$S")"

info "gold data files before: $(files "quality_gold.\"rule_results\$files\"")"
out=$(tq "$gold" "ALTER TABLE lake_maint_qd_lake.$G EXECUTE optimize(file_size_threshold => '100MB')") \
  && ok "gold: optimize whole: $out" || info "gold: optimize whole refused: $out"
out=$(tq "$gold" "ALTER TABLE lake_maint_qd_lake.$G EXECUTE optimize(file_size_threshold => '100MB') WHERE dataset = 'loans'") \
  && ok "gold: optimize WHERE dataset: $out" || info "gold: optimize WHERE dataset refused: $out"
info "gold data files after: $(files "quality_gold.\"rule_results\$files\"")"
expect "gold: its rows are all there" '[[6]]' "$(tq "$admin" "SELECT count(*) FROM lake_qd_lake.$G")"

[ "$FAILED" = 0 ] && echo "ALL OK" || { echo "SOME CHECKS FAILED"; exit 1; }
