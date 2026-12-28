#!/usr/bin/env bash
# A lake that stops answering (its machine gone: no reset, sockets just
# wait), against engine-trino's catalog files (iceberg.rest-catalog.*
# timeouts) and its `lake-proxy` (proxy/dynamic.yml forwardingTimeouts), in
# the production shape: the coordinator reaches the lake over its loopback
# proxy, the proxy a gate (Traefik v3.6, client certificates) before RustFS
# 1.0.5. The gate and RustFS are `docker pause`d (the kernel still accepts
# and acknowledges, nothing answers), as a lake machine that hangs or dies
# without resetting its connections looks to Trino.
#   - before: reads and writes pass, a long INSERT included;
#   - paused before a statement (the catalog's call): it fails within
#     LIMIT seconds instead of hanging;
#   - paused during a long INSERT (data files and the commit): the INSERT
#     fails within LIMIT seconds of the pause;
#   - unpaused: reads and writes pass again, counts unchanged.
#
# Run alone, never during a build, from the repository's root:
#   tools/verify/trino_lake_dead.sh
# LIMIT (default 200) is how long a statement may take once the lake is
# paused; a statement still running then counts as hung. Containers and the
# network are `qo-verify-dead-*`, removed in a trap. Synthetic data only.
set -uo pipefail
P=qo-verify-dead
LIMIT=${LIMIT:-200}
# shellcheck source=engine_trino_lib.sh
. "$(dirname "$0")/engine_trino_lib.sh"
TRAEFIK_IMAGE=${TRAEFIK_IMAGE:-traefik:v3.6}

et_pki
et_rustfs || exit 1
et_core
mkdir -p "$D/gate" "$D/proxy"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/O=qd/OU=lake/CN=$P-gate" \
  -keyout "$D/gate/tls.key" -out "$D/gate.csr" 2>/dev/null
printf 'subjectAltName=DNS:%s\n' "$P-gate" >"$D/gate.ext"
openssl x509 -req -in "$D/gate.csr" -CA "$D/node/ca.crt" -CAkey "$D/ca.key" -CAcreateserial \
  -days 1 -extfile "$D/gate.ext" -out "$D/gate/tls.crt" 2>/dev/null
cp "$D/node/ca.crt" "$D/gate/ca.crt"
cat >"$D/gate/dynamic.yml" <<YML
tls:
  certificates: [{certFile: /gate/tls.crt, keyFile: /gate/tls.key}]
  options:
    default:
      clientAuth: {caFiles: [/gate/ca.crt], clientAuthType: RequireAndVerifyClientCert}
http:
  routers:
    lake: {entryPoints: [gate], rule: "PathPrefix(\`/\`)", service: lake, tls: {}}
  services:
    lake: {loadBalancer: {servers: [{url: "http://$P-lake:9000"}]}}
YML
chmod -R a+rX "$D/gate"
docker run -d --name "$P-gate" --network "$P" -v "$D/gate:/gate:ro" "$TRAEFIK_IMAGE" \
  --entryPoints.gate.address=:9443 --providers.file.filename=/gate/dynamic.yml >/dev/null
cp "$MODULE/proxy/dynamic.yml" "$D/proxy/dynamic.yml"
chmod 755 "$D/proxy"; chmod 644 "$D/proxy/dynamic.yml"

et_coordinator TRINO_LAKE_S3_URL=http://127.0.0.1:9000 || exit 1
docker run -d --name "$P-proxy" --network "container:$P-coordinator" --user 1000:1000 \
  -e QD_LAKE_GATE="$P-gate:9443" -e QD_LAKE_NAME="$P-gate" \
  -v "$D/proxy:/etc/qd/proxy:ro" -v "$D/node:/run/qd-node:ro" "$TRAEFIK_IMAGE" \
  --entryPoints.lake.address=127.0.0.1:9000 --providers.file.filename=/etc/qd/proxy/dynamic.yml >/dev/null
sleep 3
admin=$(et_token qd-admin trino https://core.test/api 3600)
info "catalog: $(grep -h '^iceberg.rest-catalog.*timeout' "$MODULE/trino/etc/catalog/lake_qd_lake.properties" | tr '\n' ' ')"
info "proxy: $(grep -A3 'forwardingTimeouts' "$MODULE/proxy/dynamic.yml" | tail -3 | tr -s ' \n' ' ')"

LONG="INSERT INTO lake_qd_lake.qo_verify.t SELECT a * 4000000 + b * 2000 + c FROM UNNEST(sequence(1, 200)) x(a)
  CROSS JOIN UNNEST(sequence(1, 2000)) y(b) CROSS JOIN UNNEST(sequence(1, 50)) z(c)"

# timed NAME SQL: runs SQL with at most LIMIT seconds; prints "<secs> <outcome>".
timed() {
  local t0 out rc
  t0=$(date +%s)
  out=$(timeout "$LIMIT" docker exec -e T="$admin" "$P-coordinator" /verify/tq.sh "$2" 2>&1); rc=$?
  [ "$rc" = 124 ] && out="still running (hung)"
  echo "$(($(date +%s) - t0)) $(printf '%s' "$out" | tr '\n' ' ' | head -c 160)"
}
dead() { docker pause "$P-gate" "$P-lake" >/dev/null; }
alive() { docker unpause "$P-gate" "$P-lake" >/dev/null 2>&1; }

# --- before: everything passes ----------------------------------------------
tq_ok "a schema" "$admin" "CREATE SCHEMA lake_qd_lake.qo_verify"
tq_ok "a table" "$admin" "CREATE TABLE lake_qd_lake.qo_verify.t (x bigint)"
r=$(timed long "$LONG"); info "a long INSERT (20 M rows): ${r%% *} s"
expect "the long INSERT" '[[20000000]]' "${r#* }"
tq_ok "a read" "$admin" "SELECT count(*), sum(x) FROM lake_qd_lake.qo_verify.t"
before=$(tq "$admin" "SELECT count(*) FROM lake_qd_lake.qo_verify.t")

# --- the lake stops answering before a statement ------------------------------
dead; info "gate and RustFS paused"
r=$(timed read "SELECT count(*) FROM lake_qd_lake.qo_verify.t"); secs=${r%% *}
info "a read with the lake paused: $r"
if [ "$secs" -lt "$LIMIT" ] && [[ $r == *failed* ]]; then ok "the read failed in $secs s"; else ko "the read: $r"; fi
r=$(timed write "INSERT INTO lake_qd_lake.qo_verify.t VALUES 1"); secs=${r%% *}
info "a write with the lake paused: $r"
if [ "$secs" -lt "$LIMIT" ] && [[ $r == *failed* ]]; then ok "the write failed in $secs s"; else ko "the write: $r"; fi
alive; info "unpaused"
sleep 2
tq_ok "a read after the lake came back" "$admin" "SELECT count(*) FROM lake_qd_lake.qo_verify.t"

# --- the lake stops answering during a long INSERT ----------------------------
t0=$(date +%s)
docker exec -d -e T="$admin" "$P-coordinator" bash -c "/verify/tq.sh \"$LONG\" >/data/trino/long.out 2>&1; date +%s >/data/trino/long.end"
sleep "${PAUSE_AFTER:-4}"
dead; tp=$(date +%s); info "paused $((tp - t0)) s into the long INSERT"
out='' end=''
for _ in $(seq 1 "$LIMIT"); do
  end=$(docker exec "$P-coordinator" cat /data/trino/long.end 2>/dev/null) && break
  sleep 1
done
out=$(docker exec "$P-coordinator" cat /data/trino/long.out 2>/dev/null | tr '\n' ' ')
if [ -n "$end" ]; then
  info "the long INSERT ended $((end - tp)) s after the pause: $out"
  [[ $out == *failed* ]] && ok "the INSERT failed $((end - tp)) s after the pause" || ko "the INSERT: $out"
else
  ko "the long INSERT still running $LIMIT s after the pause (hung)"
fi
alive; info "unpaused"
sleep 2

# --- back: reads and writes pass, nothing half-committed ----------------------
tq_ok "a write after the lake came back" "$admin" "INSERT INTO lake_qd_lake.qo_verify.t VALUES 1"
expect "the count (the failed INSERT left nothing)" \
  "[[$(( $(printf '%s' "$before" | tr -dc '0-9') + 1 ))]]" "$(tq "$admin" "SELECT count(*) FROM lake_qd_lake.qo_verify.t")"
r=$(timed long "$LONG"); info "a long INSERT again: ${r%% *} s"
expect "the long INSERT again" '[[20000000]]' "${r#* }"

[ "$FAILED" = 0 ] && echo "ALL OK" || { echo "SOME CHECKS FAILED"; exit 1; }
