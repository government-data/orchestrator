# Trino 484 with only the plugins the platform runs (engine-trino's
# coordinator and query-trino's workers run this one image, by the same
# digest: query-trino copies engine-trino's, as it copied the mirrored
# upstream image before).
#
# Upstream's image ships ~60 plugins; every one is code an attacker could
# reach through `CREATE CATALOG … USING <connector>` and a scanner reports
# (Kafka's kafka-clients: CVE-2026-111108 and CVE-2026-111115, CRITICAL).
# Kept, and why:
#
#   iceberg                    the lake's layers (lake_*, lake_maint_*, gold_*)
#   hive                       file sources (quality decision 0114)
#   sqlserver, postgresql,     database sources (quality's source kinds,
#   mysql, oracle              `CREATE CATALOG src_<source> USING …`)
#   geospatial                 its Geometry type, without which a postgresql
#                              catalog is refused (PostGIS columns)
#   memory, tpch               the verify scripts' scratch catalogs
#   http-event-listener        query events to the rules service
#   resource-group-managers    resource-groups.configuration-manager=file
#   session-property-managers  session-property-config.configuration-manager=file
#
# File-based access control, JWT authentication, OpenMetrics and the file
# catalog store are Trino's own (not plugins). A source kind or a setting
# that needs another plugin adds it to KEEP.
#
# The image's own single-node etc (/etc/trino, which the platform never
# uses: its entrypoints render their own) loses the catalogs and the file
# cache of plugins no longer there, so the image still starts by itself.
#
# The second stage copies the trimmed tree onto nothing, so the removed
# plugins are not in a lower layer either (~0.7 GB less to pull); the
# upstream image's settings are declared again as they are there.
FROM docker.io/trinodb/trino:484@sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f AS upstream

ARG KEEP="iceberg hive sqlserver postgresql mysql oracle geospatial memory tpch http-event-listener resource-group-managers session-property-managers"
# (No sed or grep in the image: the shell's own reads.)
RUN set -eu; cd /usr/lib/trino/plugin; \
    for p in $KEEP; do [ -d "$p" ] || { echo "no plugin $p in this Trino" >&2; exit 1; }; done; \
    for p in *; do case " $KEEP " in *" $p "*) ;; *) rm -rf -- "$p" ;; esac; done; \
    set -- *; [ "$#" -eq "$(echo $KEEP | wc -w)" ]; \
    [ -z "$(find / -xdev -name 'kafka-clients*.jar')" ]; \
    cd /etc/trino; \
    for f in catalog/*.properties; do \
      while IFS='=' read -r k v; do \
        [ "$k" != connector.name ] || [ -d "/usr/lib/trino/plugin/$v" ] || rm -f -- "$f"; \
      done < "$f"; \
    done; \
    rm -f cache-manager-memory.properties; \
    while IFS= read -r l; do case "$l" in cache-manager.*) ;; *) printf '%s\n' "$l" ;; esac; done \
      < config.properties > config.new; mv config.new config.properties

FROM scratch
COPY --from=upstream / /
USER trino:trino
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/jvm/jdk-25.0.4+7/bin \
    HOME=/tmp \
    LANG=C.UTF-8 \
    JAVA_HOME=/usr/lib/jvm/jdk-25.0.4+7 \
    CATALOG_MANAGEMENT=static
WORKDIR /tmp
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s CMD /usr/lib/trino/bin/health-check
LABEL org.opencontainers.image.title="trino" \
      org.opencontainers.image.version="484" \
      org.opencontainers.image.description="Trino 484 with the government-data platform's plugins only" \
      org.opencontainers.image.source="https://github.com/government-data/orchestrator"
CMD ["/usr/lib/trino/bin/launcher", "run", "--etc-dir", "/etc/trino"]
