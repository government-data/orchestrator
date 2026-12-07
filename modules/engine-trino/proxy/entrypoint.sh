#!/bin/sh
# The lake proxy's entry point: Traefik with proxy/dynamic.yml, which
# presents the machine's certificate (/run/qd-node/machine.pem, the node
# agent's copy) to the lake's gate.
#
# Traefik reads a certificate's file when it reads the configuration that
# names it, and a renewal rewrites only the certificate: the core then
# takes the new serial alone, so a proxy still presenting the old one is
# refused by the gate (every query reading the lake fails). So the routes
# are copied into a folder of the container's own, which Traefik watches,
# and copied again whenever the agent's files change (looked at every
# QD_PROXY_CHECK_EVERY seconds): Traefik then takes the certificate
# without a restart, as the lake's gate does.
#
# The watcher is detached (a child of the container's init, `init: true`).
set -eu
SRC=${QD_PROXY_SOURCE:-/run/qd-node}
ROUTES=${QD_PROXY_ROUTES:-/etc/qd/proxy/dynamic.yml}
DYN=${QD_PROXY_DYNAMIC:-/run/qd-proxy}
EVERY=${QD_PROXY_CHECK_EVERY:-30}
WAIT=${QD_PROXY_WAIT:-300}

log() { echo "lake-proxy: $*" >&2; }
present() { [ -s "$SRC/ca.crt" ] && [ -s "$SRC/machine.pem" ]; }
# What the agent's files are now. Never printed.
fingerprint() { cat "$SRC/ca.crt" "$SRC/machine.pem" 2>/dev/null | sha256sum | cut -d' ' -f1; }

# The routes, aside then renamed.
write() {
  cp "$ROUTES" "$DYN/.dynamic.yml.new"
  mv -f "$DYN/.dynamic.yml.new" "$DYN/dynamic.yml"
}

watch() {
  current=$1
  while sleep "$EVERY"; do
    present || continue
    now=$(fingerprint)
    [ "$now" = "$current" ] && continue
    write
    current=$now
    log "the renewed certificate is read again"
  done
}

waited=0
until present; do
  if [ "$waited" -ge "$WAIT" ]; then
    log "no ca.crt and machine.pem in $SRC after ${WAIT}s: is the node agent running?"
    exit 1
  fi
  [ "$waited" = 0 ] && log "waiting for the node agent's files in $SRC"
  sleep 2
  waited=$((waited + 2))
done
mkdir -p "$DYN"
write
(watch "$(fingerprint)" &)

exec traefik --providers.file.directory="$DYN" --providers.file.watch=true "$@"
