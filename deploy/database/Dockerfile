# The brought database's image when it runs as more than one member, or
# archives its WAL (values.yaml's database.brought; step 3b, spec/a-
# deployment-scales-out-and-fails-over-by-configuration section 4).
#
# The Postgres the chart has always brought, postgres:16-alpine -- so a data
# directory made by it is the same server's, its collation the same musl's --
# with Patroni, which runs it as a primary or a standby and fails it over with
# Kubernetes objects as its store (namespaced ConfigMaps and pod labels, no
# CRD: decisions/016), and pgBackRest, which archives its WAL off the cluster
# and restores it to a point in time, checking page checksums as it copies.
# Nothing of the runtime's.
#
# What the database does is the chart's (deploy/chart/files/database.sh), so
# a change to how it runs is a chart release, not a new image.
#
# Built from the repository's root (`docker build -f deploy/database/Dockerfile
# .`), for core's LICENSE and NOTICE and the notices script.
ARG POSTGRES=postgres:16-alpine
FROM ${POSTGRES} AS server
LABEL org.opencontainers.image.source=https://github.com/open-meridian/meridian-core \
      org.opencontainers.image.description="A Meridian deployment's brought Postgres: Postgres 16, Patroni and pgBackRest"
ARG PATRONI=4.0.6
ARG YDIFF=1.4.2
RUN apk add --no-cache python3 py3-psycopg2 py3-yaml py3-urllib3 py3-dateutil py3-psutil \
        py3-click py3-prettytable pgbackrest curl \
 && apk add --no-cache --virtual .pip py3-pip \
 && pip install --no-cache-dir --break-system-packages --no-deps "patroni==${PATRONI}" "ydiff==${YDIFF}" \
 && apk del .pip \
 && patroni --version && pgbackrest version

# The third-party notices of what the image holds (S10;
# tools/notices/alpine.sh), generated from its apk database, with
# PostgreSQL's COPYRIGHT from the source release the upstream image built
# its server from, checked against the digest that image names
# (PG_VERSION, PG_SHA256), and the licence files of the two distributions pip
# installed (Patroni, ydiff), which the apk database does not hold. Its own
# stage: the image takes the file alone, none of what was added to write it.
FROM server AS licences
COPY tools/notices/alpine.sh /usr/local/bin/alpine-notices
RUN set -eu; \
    cd /tmp; \
    wget -q -O pg.tar.bz2 "https://ftp.postgresql.org/pub/source/v$PG_VERSION/postgresql-$PG_VERSION.tar.bz2"; \
    echo "$PG_SHA256  pg.tar.bz2" | sha256sum -c -; \
    tar -xjf pg.tar.bz2 "postgresql-$PG_VERSION/COPYRIGHT"; \
    site=$(python3 -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])'); \
    set -- "/tmp/postgresql-$PG_VERSION/COPYRIGHT" "PostgreSQL $PG_VERSION: COPYRIGHT, from its source release"; \
    for dist in "$site"/patroni-*.dist-info "$site"/ydiff-*.dist-info; do \
      name=${dist##*/}; name=${name%.dist-info}; \
      set -- "$@" "$dist/licenses/LICENSE" "${name%-*} ${name##*-}, installed by pip: LICENSE, as its distribution carries it"; \
    done; \
    alpine-notices /notices/THIRD_PARTY_NOTICES "Third-party notices: the meridian-postgres image" "$@"

FROM server AS postgres
# Core's licence and notice, and the notices of what the image holds (S10;
# tools/code-structure.toml).
COPY LICENSE NOTICE /usr/share/doc/meridian/
COPY --from=licences /notices/THIRD_PARTY_NOTICES /usr/share/doc/meridian/
