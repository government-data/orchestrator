#!/bin/bash
# Starts engine-trino's coordinator (decision 0011): bash, coreutils, curl
# and the JDK only, as the Trino image ships no sed or grep.
#
#   - the tier's settings (tiers.sh) render Trino's etc directory under
#     /data/trino/etc from this module's files (/etc/trino-module);
#   - the internal communication's shared secret and the lake user's keys
#     are read from their secret files into the environment Trino reads
#     (`${ENV:…}`), never printed;
#   - the static catalogs (qd-lake's, named after it) are copied where
#     `CREATE CATALOG` writes, and the unnamed ones of before removed;
#   - the core's public keys for audience `trino` are kept as one PEM file
#     per key id, read again every few minutes;
#   - with TRINO_TIER `auto` (the default), the installation's Trino workers
#     are counted from the core's live machines (`GET /v1/machines`, with
#     the module's machine client) and size it (tiers.sh `cluster`); every
#     minute they are counted again, and when the sizing would change (a
#     worker joined, approved or retired) Trino, this script's child, is
#     stopped and the script runs again in the same process: Trino reads
#     these settings at start only, and the container is not restarted, so
#     the lake proxy, which shares its network, keeps it. Without an answer
#     it stays as it is (none at start: tier S, one node).
set -euo pipefail
MODULE=/etc/trino-module
# What the environment gave, kept for a run again (tiers.sh exports its own).
if [ -z "${QD_ENTRY_STARTED:-}" ]; then
  export QD_ENTRY_STARTED=yes QD_ENTRY_INCLUDE=${TRINO_INCLUDE_COORDINATOR:-}
fi
# shellcheck source=tiers.sh
. "$MODULE/tiers.sh"

# The issuer is the web's address, whose certificate may be public (Let's
# Encrypt) or the installation's: curl trusts the image's public roots and
# the installation's CA together (--cacert alone would drop the public ones).
TRUST=/data/trino/trust.pem
mkdir -p /data/trino
cat /etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem >"$TRUST.tmp"
if [ -f /run/qd-node/ca.crt ]; then cat /run/qd-node/ca.crt >>"$TRUST.tmp"; fi
mv "$TRUST.tmp" "$TRUST"

# "<live> <approved>": the core's machines of role trino-worker not retired,
# and those approved; nothing printed when the core cannot be asked.
count_workers() {
  local secret token body m live=0 up=0
  [ -n "${QD_OIDC_MACHINE_CLIENT_ID:-}" ] && [ -n "${QD_CORE_URL:-}" ] &&
    [ -r /run/secrets/oidc-machine-secret ] || return 0
  IFS= read -r secret </run/secrets/oidc-machine-secret || [ -n "$secret" ] || return 0
  body=$(curl --fail --silent --max-time 10 --cacert "$TRUST" -u "$QD_OIDC_MACHINE_CLIENT_ID:$secret" \
    --data grant_type=client_credentials --data audience=core "${QD_OIDC_ISSUER%/}/oauth/token") || return 0
  [[ $body =~ \"access_token\":\"([^\"]+)\" ]] || return 0
  token=${BASH_REMATCH[1]}
  body=$(curl --fail --silent --max-time 10 --cacert /run/qd-node/ca.crt --cert /run/qd-node/machine.pem \
    -H "Authorization: Bearer $token" "${QD_CORE_URL%/}/v1/machines") || return 0
  [[ $body == *'"machines"'* ]] || return 0
  while [[ $body =~ \{([^{}]*)\} ]]; do
    m=${BASH_REMATCH[1]}
    body=${body#*"${BASH_REMATCH[0]}"}
    m=${m//[[:space:]]/}
    [[ $m == *'"role":"trino-worker"'* ]] || continue
    live=$((live + 1))
    [[ $m == *'"state":"approved"'* ]] && up=$((up + 1))
  done
  echo "$live $up"
}
# What sizes the coordinator from a count: the live workers, and whether
# one is up (then the coordinator only plans).
sizing() { echo "$1 $(($2 > 0 ? 1 : 0))"; }

if [ "${TRINO_TIER:-auto}" = auto ] && [ -z "${TRINO_WORKERS:-}" ]; then
  read -r TRINO_WORKERS TRINO_UP <<<"$(count_workers)" || true
  TRINO_WORKERS=${TRINO_WORKERS:-0} TRINO_UP=${TRINO_UP:-0}
  WATCH_WORKERS=yes
  echo "{\"level\":\"INFO\",\"message\":\"Trino workers: $TRINO_WORKERS live, $TRINO_UP approved\"}"
fi
tier

ETC=/data/trino/etc
mkdir -p "$ETC" /data/trino/catalog
chmod 700 /data/trino/catalog
cp "$MODULE"/etc/*.properties "$MODULE/etc/user-mapping.json" "$ETC/"
render "$MODULE/etc/jvm.config.in" "$ETC/jvm.config"
render "$MODULE/etc/resource-groups.json.in" "$ETC/resource-groups.json"
render "$MODULE/etc/session-property-config.json.in" "$ETC/session-property-config.json"
cat >>"$ETC/config.properties" <<PROPS

# Tier ${TRINO_TIER:-auto}, ${TRINO_WORKERS:-0} worker(s) (tiers.sh): the pool is the heap less the headroom;
# the rule jobs' cap per node and per query; spill on its own volume, at
# the image's /home/trino (compose.yml).
memory.heap-headroom-per-node=${TRINO_HEADROOM}
query.max-memory-per-node=${TRINO_NODE_CAP}
query.max-memory=${TRINO_QUERY_CAP}
spill-enabled=true
spiller-spill-path=/home/trino
spill-compression-codec=LZ4
retry-policy=${TRINO_RETRY_POLICY}
PROPS
cp "$MODULE"/etc/catalog/*.properties /data/trino/catalog/
# qd-lake's catalogs were `lake`, `lake_maint` and `gold` before they took
# its name (core decision 0112, amendment of 2026-12-23): an installation
# updated from then drops the old files, so no catalog is left unnamed. The
# tables are the same (a catalog is configuration over the lake).
rm -f /data/trino/catalog/lake.properties /data/trino/catalog/lake_maint.properties \
  /data/trino/catalog/gold.properties

secret() { # the first line of a secret file
  local line
  IFS= read -r line <"$1" || [ -n "$line" ]
  printf '%s' "$line"
}
TRINO_SHARED_SECRET=$(secret /run/secrets/trino-shared-secret)
TRINO_LAKE_ACCESS_KEY=$(secret /run/secrets/lake-query-engine-access-key)
TRINO_LAKE_SECRET_KEY=$(secret /run/secrets/lake-query-engine-secret-key)
TRINO_EVENTS_SECRET=$(secret /run/secrets/trino-events-secret)
export TRINO_SHARED_SECRET TRINO_LAKE_ACCESS_KEY TRINO_LAKE_SECRET_KEY TRINO_EVENTS_SECRET

# The core's keys: Trino 484 verifies RSA and EC keys from files; a P-256
# public key in X.509 form is a fixed 27-byte header then x and y.
P256_HEADER='\x30\x59\x30\x13\x06\x07\x2a\x86\x48\xce\x3d\x02\x01\x06\x08\x2a\x86\x48\xce\x3d\x03\x01\x07\x03\x42\x00\x04'
b64std() { # base64url without padding -> base64
  local s=${1//-/+}
  s=${s//_//}
  while ((${#s} % 4)); do s+='='; done
  printf '%s' "$s"
}
sync_jwks() {
  local jwks key kid x y dir=/data/trino/jwks
  jwks=$(curl --fail --silent --show-error --max-time 10 --cacert "$TRUST" "$TRINO_JWKS_URL") || return 0
  mkdir -p "$dir"
  while [[ $jwks =~ \{([^{}]*)\} ]]; do
    key=${BASH_REMATCH[1]}
    jwks=${jwks#*"${BASH_REMATCH[0]}"}
    key=${key//[[:space:]]/}
    [[ $key =~ \"kid\":\"([A-Za-z0-9_-]+)\" ]] || continue
    kid=${BASH_REMATCH[1]}
    if [[ $key =~ \"kty\":\"EC\" && $key =~ \"crv\":\"P-256\" &&
      $key =~ \"x\":\"([A-Za-z0-9_-]{43})\".*\"y\":\"([A-Za-z0-9_-]{43})\" ]]; then
      x=${BASH_REMATCH[1]} y=${BASH_REMATCH[2]}
      {
        echo '-----BEGIN PUBLIC KEY-----'
        { printf "$P256_HEADER"; b64std "$x" | base64 -d; b64std "$y" | base64 -d; } | base64 -w 64
        echo '-----END PUBLIC KEY-----'
      } >"$dir/$kid.pem.tmp"
      mv "$dir/$kid.pem.tmp" "$dir/$kid.pem"
    fi
  done
}
sync_jwks
(while sleep "${TRINO_JWKS_REFRESH_SECONDS:-300}"; do sync_jwks; done) &

# The memory limits just written, for the observability module's Alloy:
# Trino exports none of them (no bean of 484 carries
# query.max-memory-per-node, query.max-memory or the headroom), so one JSON
# line with `qd_trino_limits` names them in bytes, at start and every
# TRINO_LIMITS_EVERY seconds (600). Alloy turns it into gauges
# (trino_limits_*) and drops the line before Loki; repeated so a restarted
# Alloy has them again within that time. A value it cannot read is left out.
limit_bytes() { # a Trino or JVM size (5GB, 3500MB, 10G) in bytes
  [[ ${1:-} =~ ^0*([0-9]+)(B|kB|K|MB|M|GB|G|TB|T)$ ]] || return 0
  local n=${BASH_REMATCH[1]}
  case ${BASH_REMATCH[2]} in
    B) echo "$n" ;;
    kB | K) echo $((n * 1024)) ;;
    MB | M) echo $((n * 1048576)) ;;
    GB | G) echo $((n * 1073741824)) ;;
    *) echo $((n * 1099511627776)) ;;
  esac
}
limits_line() {
  local pair var value line='{"level":"info","message":"memory limits","qd_trino_limits":true'
  for pair in headroom:TRINO_HEADROOM node_cap:TRINO_NODE_CAP query_cap:TRINO_QUERY_CAP; do
    var=${pair#*:}
    value=$(limit_bytes "${!var:-}")
    [ -z "$value" ] || line+=",\"${pair%%:*}_bytes\":$value"
  done
  echo "$line}"
}
(limits_line; while sleep "${TRINO_LIMITS_EVERY:-600}"; do limits_line; done) &

# The launcher's pid file of an earlier start (the data directory is a
# volume): it names PID 1, which is this script when Trino runs as its
# child, and the launcher would refuse "already running as 1".
rm -f /data/trino/var/run/launcher.pid
if [ "${WATCH_WORKERS:-}" != yes ]; then
  exec /usr/lib/trino/bin/launcher run --etc-dir "$ETC"
fi

# Sized by the workers: Trino runs as this script's child, Docker's stop
# passed on to it. When the count would size it otherwise, Trino stops and
# this script runs again in the same process (same container, same network:
# a restarted container would leave the lake proxy, `network_mode:
# service:coordinator`, in the old one's network, refusing every lake call).
/usr/lib/trino/bin/launcher run --etc-dir "$ETC" &
trino=$!
trap 'kill -TERM "$trino" 2>/dev/null; wait "$trino"; exit 143' TERM INT
was=$(sizing "$TRINO_WORKERS" "$TRINO_UP")
while kill -0 "$trino" 2>/dev/null; do
  sleep "${TRINO_WORKERS_REFRESH_SECONDS:-60}" &
  wait $! || true
  kill -0 "$trino" 2>/dev/null || break
  read -r live up <<<"$(count_workers)" || continue
  [ -n "${live:-}" ] || continue
  [ "$(sizing "$live" "$up")" != "$was" ] || continue
  echo "{\"level\":\"WARN\",\"message\":\"Trino workers now $live live, $up approved (was $TRINO_WORKERS, $TRINO_UP): Trino stops to start again sized for them\"}"
  trap - TERM INT
  kill -TERM "$trino"
  wait "$trino" || true
  for job in $(jobs -p); do kill "$job" 2>/dev/null || true; done
  unset TRINO_WORKERS TRINO_UP WATCH_WORKERS TRINO_INCLUDE_COORDINATOR
  if [ -n "$QD_ENTRY_INCLUDE" ]; then export TRINO_INCLUDE_COORDINATOR=$QD_ENTRY_INCLUDE; fi
  exec "$0" "$@"
done
set +e
wait "$trino"
exit $?
