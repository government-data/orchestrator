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
# The routes are kept at the start beside that folder (routes.yml.in,
# which Traefik does not read): a renewal is read again even when the
# mounted ./proxy cannot be read any more (a folder swapped under the
# container, as qd-node did before it moved files in place). Then a
# warning says so, and the routes are read from the mount again when they
# can be. Only when the copy itself keeps failing (QD_PROXY_FAIL_LIMIT
# rounds in a row) does the watcher stop the container (TERM to its init),
# which Docker starts again on the new files: a proxy never keeps
# presenting a renewed-away certificate in silence. A copy not done yet, or
# a watcher gone, makes the container unhealthy (`entrypoint.sh health`
# reads both; the healthcheck runs the copy kept in the tmpfs).
#
# The proxy shares Trino's network namespace (`network_mode: service:…`):
# Trino reaches it on 127.0.0.1:9000 there. When that container is
# restarted or recreated alone, the proxy stays in the old namespace, which
# keeps its loopback (so Traefik's ping still answers) but loses every
# other interface: Trino, in the new one, gets "connection refused" and
# the lake cannot be read. So the watcher also looks, every
# QD_PROXY_NETNS_EVERY seconds, whether the namespace still has an
# interface besides the loopback; twice without one, it stops the container
# (TERM to its init), and Docker starts it again inside the namespace of
# Trino's container as it is now (compose recreates it with Trino:
# `depends_on` with `restart: true`). `entrypoint.sh health` fails meanwhile.
#
# Its lines are JSON, as Traefik's (sdk decision 0027): time, level, msg.
# The watcher is detached (a child of the container's init, `init: true`).
set -eu
SRC=${QD_PROXY_SOURCE:-/run/qd-node}
ROUTES=${QD_PROXY_ROUTES:-/etc/qd/proxy/dynamic.yml}
DYN=${QD_PROXY_DYNAMIC:-/run/qd-proxy}
EVERY=${QD_PROXY_CHECK_EVERY:-30}
NETNS_EVERY=${QD_PROXY_NETNS_EVERY:-5}
NETS=${QD_PROXY_NET_DEV:-/proc/net/dev}
WAIT=${QD_PROXY_WAIT:-300}
LIMIT=${QD_PROXY_FAIL_LIMIT:-10}
KEPT=$DYN/routes.yml.in
STALE=$DYN/stale
PIDFILE=$DYN/watcher.pid
# What the watcher stops: the container's init (tests name another).
STOP=${QD_PROXY_STOP_PID:-1}

# One JSON line on stderr: LEVEL MESSAGE (quotes and backslashes made
# plain, line breaks spaces).
log() {
  level=$1
  shift
  msg=$(printf '%s' "$*" | tr '"\\\n\r\t' "''   ")
  printf '{"time":"%s","level":"%s","component":"lake-proxy","msg":"%s"}\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" "$msg" >&2
}

# Whether the network namespace still has an interface besides the
# loopback: its container (Trino's) is the one running.
attached() { tail -n +3 "$NETS" 2>/dev/null | grep -qv '^ *lo:'; }

# `entrypoint.sh health`: the namespace still Trino's, the routes copied
# for the certificate in use and the watcher alive.
if [ "${1:-}" = health ]; then
  attached || exit 1
  [ ! -e "$STALE" ] || exit 1
  [ -s "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null || exit 1
  exit 0
fi

present() { [ -s "$SRC/ca.crt" ] && [ -s "$SRC/machine.pem" ]; }
# What the agent's files are now. Never printed.
fingerprint() { cat "$SRC/ca.crt" "$SRC/machine.pem" 2>/dev/null | sha256sum | cut -d' ' -f1; }

# The routes, aside then renamed: from the mount, else the copy kept at the
# start. Prints why the mount could not be read, if it could not.
write() {
  if why=$(cp "$ROUTES" "$DYN/.dynamic.yml.new" 2>&1); then
    cp "$DYN/.dynamic.yml.new" "$KEPT.new" 2>/dev/null && mv -f "$KEPT.new" "$KEPT"
  else
    printf '%s' "$why"
    cp "$KEPT" "$DYN/.dynamic.yml.new" 2>/dev/null || return 1
  fi
  mv -f "$DYN/.dynamic.yml.new" "$DYN/dynamic.yml"
}

watch() {
  set +e
  current=$1
  failed=0
  detached=0
  since=0
  while sleep "$NETNS_EVERY"; do
    if attached; then
      detached=0
    else
      detached=$((detached + 1))
      if [ "$detached" -ge 2 ]; then
        log error "the container whose network the proxy shares is gone (restarted or recreated without the proxy): Trino cannot reach the lake on 127.0.0.1:9000. The proxy stops, Docker starts it again in the container's new network"
        kill -TERM "$STOP"
        return
      fi
    fi
    since=$((since + NETNS_EVERY))
    [ "$since" -ge "$EVERY" ] || continue
    since=0
    present || continue
    now=$(fingerprint)
    [ "$now" = "$current" ] && continue
    # (`true`, not `:`: a redirection a special builtin cannot make ends the shell.)
    { true >"$STALE"; } 2>/dev/null
    if why=$(write 2>&1); then
      [ -z "$why" ] || log warn "the routes were read from the copy kept at the start: $ROUTES: $why"
      rm -f "$STALE"
      current=$now
      failed=0
      log info "the renewed certificate is read again"
      continue
    fi
    failed=$((failed + 1))
    log warn "the renewed certificate could not be read again (try $failed of $LIMIT): $why"
    if [ "$failed" -ge "$LIMIT" ]; then
      log error "the proxy would keep presenting the old certificate: it stops, Docker starts it again"
      kill -TERM "$STOP"
      return
    fi
  done
}

waited=0
until present; do
  if [ "$waited" -ge "$WAIT" ]; then
    log error "no ca.crt and machine.pem in $SRC after ${WAIT}s: is the node agent running?"
    exit 1
  fi
  [ "$waited" = 0 ] && log info "waiting for the node agent's files in $SRC"
  sleep 2
  waited=$((waited + 2))
done
mkdir -p "$DYN"
rm -f "$STALE"
cp "$ROUTES" "$KEPT"
cp "$0" "$DYN/entrypoint.sh"
write
(watch "$(fingerprint)" &
  echo $! >"$PIDFILE")

exec traefik --providers.file.directory="$DYN" --providers.file.watch=true "$@"
