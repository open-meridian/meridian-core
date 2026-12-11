# The image a deployment's scheduled backup runs in (values.yaml's
# backup.image; task kernel/a-deployment-is-backed-up-and-restored).
#
# Tools only, and none of them the runtime's: pg_dump and psql at the major
# version of the database the chart brings, so a dump is made by a client no
# older than its server, and `age`, which seals each backup to the
# administrator's recipient. Encryption stays out of the kernel (the product
# owner, 2026-10-11): no runtime crate links it, and no component but this
# Job's runs it.
#
# What the Job does is the chart's (deploy/chart/files/backup.sh), so a
# change to what a backup holds is a chart release, not a new image.
#
# Built from the repository's root (`docker build -f deploy/backup/Dockerfile
# .`), for core's LICENSE and NOTICE and the notices script.
#
# Alpine 3.24, supported until 2028-06-01 (alpinelinux.org/releases.json):
# the newest release that still packages PostgreSQL 16's client, which 3.25
# no longer does. Moving the database's major version moves this.
FROM alpine:3.24 AS tools
LABEL org.opencontainers.image.source=https://github.com/open-meridian/meridian-core \
      org.opencontainers.image.description="A Meridian deployment's backup: pg_dump and age, nothing else"
RUN apk add --no-cache postgresql16-client age tar coreutils

# The third-party notices of what the image holds (S10;
# tools/notices/alpine.sh), generated from its apk database, with
# PostgreSQL's COPYRIGHT from the source release of the client installed,
# checked against the digest PostgreSQL publishes beside it. Its own stage:
# the image takes the file alone, none of what was added to write it.
FROM tools AS licences
COPY tools/notices/alpine.sh /usr/local/bin/alpine-notices
RUN set -eu; \
    version=$(apk info -e -v postgresql16-client | sed 's/^postgresql16-client-//; s/-r[0-9]*$//'); \
    base="https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"; \
    cd /tmp; \
    wget -q -O pg.tar.bz2 "$base"; \
    wget -q -O pg.sha256 "$base.sha256"; \
    echo "$(cut -d' ' -f1 pg.sha256)  pg.tar.bz2" | sha256sum -c -; \
    tar -xjf pg.tar.bz2 "postgresql-$version/COPYRIGHT"; \
    alpine-notices /notices/THIRD_PARTY_NOTICES \
      "Third-party notices: the meridian-backup image" \
      "/tmp/postgresql-$version/COPYRIGHT" "PostgreSQL $version: COPYRIGHT, from its source release"

FROM tools AS backup
# Core's licence and notice, and the notices of what the image holds (S10;
# tools/code-structure.toml).
COPY LICENSE NOTICE /usr/share/doc/meridian/
COPY --from=licences /notices/THIRD_PARTY_NOTICES /usr/share/doc/meridian/
# No USER: the chart gives the backup's pod its user (backup.runAsUser, the
# conductor's, so it reads the key the conductor wrote, 0600, as its owner),
# and none with backup.path set, where it runs as root, this image's. The CLI's
# restore builds its own pod on this image and runs it as root.
