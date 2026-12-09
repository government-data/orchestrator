# The sizing tiers of core decision 0090 (point 6.1), sourced by
# entrypoint.sh: estimates until T11 to T13 measure them. XS to M are one
# node, coordinator and worker; on L the coordinator only plans and the
# workers are query-trino's (their own memory is query-trino's tier). Any
# value can be set in the environment instead (TRINO_HEAP, …).
#
# TRINO_TIER `auto` (the default) follows the installation's Trino workers
# (TRINO_WORKERS, entrypoint.sh: the core's live machines of role
# trino-worker): none, tier S on this one node; one or more, `cluster`.
# shellcheck shell=bash
tier() {
  local heap headroom cap rules bi_n bi_mem bi_share include retry=NONE
  # Extract, source and sample jobs (ruling 93), and a console's or an
  # entity key lookup's run (rulings 84 and 102): concurrency and memory
  # per query of each group; no record sizes them, so small to begin with.
  local jobs_n=1 extract_mem=1GB read_mem=256MB
  local t=${TRINO_TIER:-auto}
  if [ "$t" = auto ]; then
    if ((${TRINO_WORKERS:-0} > 0)); then
      cluster "$TRINO_WORKERS"
      return
    fi
    t=s
  fi
  case "$t" in
    xs) heap=6G headroom=1800MB cap=3GB rules=1 bi_n=2 bi_mem=600MB bi_share=29% include=true extract_mem=512MB ;;
    s) heap=10G headroom=3GB cap=5GB rules=1 bi_n=4 bi_mem=512MB bi_share=29% include=true ;;
    m) heap=26G headroom=6GB cap=7GB rules=2 bi_n=6 bi_mem=1GB bi_share=30% include=true jobs_n=2 extract_mem=2GB read_mem=512MB ;;
    l) heap=10G headroom=3GB cap=7GB rules=2 bi_n=6 bi_mem=1GB bi_share=30% include=false retry=QUERY jobs_n=2 extract_mem=2GB read_mem=512MB ;;
    *) echo "TRINO_TIER: xs, s, m or l, not ${TRINO_TIER}" >&2; return 1 ;;
  esac
  # A tier assumes its machine's memory: on a smaller one the heap shrinks
  # to TRINO_HEAP_PERCENT of it (50: the coordinator shares the master
  # with the platform) and the headroom and cap with it, or the kernel
  # kills the JVM before it reaches -Xmx. Values set in the environment
  # are kept.
  if [ -z "${TRINO_HEAP:-}" ]; then
    fit "$heap" "$headroom" "$cap"
  fi
  TRINO_HEAP=${TRINO_HEAP:-$heap}
  TRINO_HEADROOM=${TRINO_HEADROOM:-$headroom}
  # The rule jobs' cap per node and per query (one node; on L, per worker
  # times TRINO_WORKERS).
  TRINO_NODE_CAP=${TRINO_NODE_CAP:-$cap}
  TRINO_QUERY_CAP=${TRINO_QUERY_CAP:-$cap}
  RULES_CONCURRENCY=${RULES_CONCURRENCY:-$rules}
  BI_CONCURRENCY=${BI_CONCURRENCY:-$bi_n}
  BI_MEMORY=${BI_MEMORY:-$bi_mem}
  BI_SHARE=${BI_SHARE:-$bi_share}
  BI_CPU_SOFT=${BI_CPU_SOFT:-1h}
  BI_CPU_HARD=${BI_CPU_HARD:-2h}
  BI_SCAN=${BI_SCAN:-500GB}
  BI_QUEUED=${BI_QUEUED:-$(bi_queued 0)}
  # `extract` (job_extract_*), `source` (job_source_*), `sample`
  # (job_sample_*), `console` (job_console_r<run>) and `lookup`
  # (job_lookup_r<run>), apart from `rules`: their own queue and limits;
  # the last four read with READ_MEMORY.
  JOBS_CONCURRENCY=${JOBS_CONCURRENCY:-$jobs_n}
  EXTRACT_MEMORY=${EXTRACT_MEMORY:-$extract_mem}
  READ_MEMORY=${READ_MEMORY:-$read_mem}
  TRINO_INCLUDE_COORDINATOR=${TRINO_INCLUDE_COORDINATOR:-$include}
  # Tier L repeats a query a lost worker cut (BI does not: its session
  # sets NONE); one node has nothing to repeat on.
  TRINO_RETRY_POLICY=${TRINO_RETRY_POLICY:-$retry}
  export TRINO_INCLUDE_COORDINATOR
}

# The coordinator of `$1` (1 or more) Trino workers, as the load test of
# 2026-12-09 measured them (3 r6i.xlarge workers: the master at 91 % CPU
# planning, running splits and Superset; the workers at a third): it only
# plans (TRINO_UP, the workers approved, is 1 or more: else it still runs
# splits, or no query would), and the concurrency grows with the workers:
# rule statements 2 per worker (at most 8; the job runner's `rules` pool
# takes the same, trino-runner's `cluster_rules`), extract and read jobs one
# more than the workers (at most 4), BI 4 + 2 per worker (at most 16).
# A query's memory over the cluster is the workers' sum of their own cap
# per node (TRINO_WORKER_QUERY_CAP, 12GB: 55 % of a 31 GiB worker's heap,
# query-trino's tiers.sh); each worker still refuses past its own cap, so a
# smaller worker cannot be overrun. The coordinator's heap is tier S's.
cluster() {
  local w=$1 min4 min8
  min4=$((w < 4 ? w : 4))
  min8=$((w < 8 ? w : 8))
  heap=10G headroom=3GB cap=5GB
  if [ -z "${TRINO_HEAP:-}" ]; then
    fit "$heap" "$headroom" "$cap"
  fi
  TRINO_HEAP=${TRINO_HEAP:-$heap}
  TRINO_HEADROOM=${TRINO_HEADROOM:-$headroom}
  TRINO_NODE_CAP=${TRINO_NODE_CAP:-$cap}
  TRINO_QUERY_CAP=${TRINO_QUERY_CAP:-$((w * $(mb "${TRINO_WORKER_QUERY_CAP:-12GB}")))MB}
  rules=$((2 * w > 8 ? 8 : 2 * w))
  RULES_CONCURRENCY=${RULES_CONCURRENCY:-$rules}
  BI_CONCURRENCY=${BI_CONCURRENCY:-$((4 + 2 * w > 16 ? 16 : 4 + 2 * w))}
  BI_MEMORY=${BI_MEMORY:-${min8}GB}
  BI_SHARE=${BI_SHARE:-30%}
  BI_CPU_SOFT=${BI_CPU_SOFT:-1h}
  BI_CPU_HARD=${BI_CPU_HARD:-2h}
  BI_SCAN=${BI_SCAN:-500GB}
  BI_QUEUED=${BI_QUEUED:-$(bi_queued "$min8")}
  JOBS_CONCURRENCY=${JOBS_CONCURRENCY:-$((w + 1 > 4 ? 4 : w + 1))}
  EXTRACT_MEMORY=${EXTRACT_MEMORY:-$((2 * min4))GB}
  READ_MEMORY=${READ_MEMORY:-512MB}
  if ((${TRINO_UP:-$w} > 0)); then include=false; else include=true; fi
  TRINO_INCLUDE_COORDINATOR=${TRINO_INCLUDE_COORDINATOR:-$include}
  TRINO_RETRY_POLICY=${TRINO_RETRY_POLICY:-QUERY}
  export TRINO_INCLUDE_COORDINATOR
}

# The BI queries all of BI may keep waiting (`bi`'s maxQueued) beside
# `$1` workers (0: one node): past it Trino refuses a chart
# (QUERY_QUEUE_FULL, a 400 in Superset), while one waiting only takes
# longer. Superset sends at most its gunicorn processes times 8 threads at
# once (superset's image/gunicorn_conf.py: 2 to 8 processes, 64 queries),
# and a sign-in's dataset check one EXPLAIN per dataset, so twice the most
# that sends at once (128), plus 64 per worker as each runs more of them.
bi_queued() { echo $((256 + 64 * $1)); }

# A size (`26G`, `3GB`, `512MB`, `512M`) in MB.
mb() {
  local n=${1%B}
  case "$n" in
    *G) echo $((${n%G} * 1024)) ;;
    *M) echo "${n%M}" ;;
    *) echo $((n / 1048576)) ;;
  esac
}

# The memory this container may use, in MB: its cgroup's limit, else the
# machine's (TRINO_MEMINFO, /proc/meminfo).
memory_mb() {
  local limit key value _
  if [ -r "${TRINO_CGROUP_MAX:-/sys/fs/cgroup/memory.max}" ] &&
    read -r limit <"${TRINO_CGROUP_MAX:-/sys/fs/cgroup/memory.max}" && [ "$limit" != max ]; then
    echo $((limit / 1048576))
    return
  fi
  while read -r key value _; do
    if [ "$key" = MemTotal: ]; then
      echo $((value / 1024))
      return
    fi
  done <"${TRINO_MEMINFO:-/proc/meminfo}"
}

# The tier's heap, headroom and cap (`heap`, `headroom`, `cap` in the
# caller) shrunk to the machine when its heap does not fit: the heap to
# TRINO_HEAP_PERCENT of the memory, the headroom to the tier's share of
# the heap, the cap to what is left of the pool.
fit() {
  local memory most heap_mb
  memory=$(memory_mb) || return 0
  [ -n "$memory" ] || return 0
  most=$((memory * ${TRINO_HEAP_PERCENT:-50} / 100))
  heap_mb=$(mb "$1")
  ((heap_mb > most)) || return 0
  headroom=$(($(mb "$2") * most / heap_mb))MB
  cap=$(($(mb "$3") * most / heap_mb))MB
  if (($(mb "$cap") > most - $(mb "$headroom"))); then
    cap=$((most - $(mb "$headroom")))MB
  fi
  heap=${most}M
}

# `template out`: each @NAME@ replaced by that variable's value (bash only:
# the image has no sed).
render() {
  local text name
  text=$(<"$1")
  for name in TRINO_HEAP RULES_CONCURRENCY BI_CONCURRENCY BI_MEMORY BI_SHARE \
    BI_CPU_SOFT BI_CPU_HARD BI_SCAN BI_QUEUED JOBS_CONCURRENCY EXTRACT_MEMORY READ_MEMORY; do
    text=${text//@${name#TRINO_}@/${!name}}
    text=${text//@${name}@/${!name}}
  done
  printf '%s\n' "$text" >"$2"
}
