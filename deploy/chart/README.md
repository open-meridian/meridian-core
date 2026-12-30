# meridian-runtime

An Open Meridian deployment, for a Kubernetes
cluster. On a laptop or at a provider; the chart does not care which.

If you do not have a cluster, use the compose file in the repository root
instead. It runs the same image.

This is reference, organised by topic. To install one for the first time,
follow [INSTALL.md](../../INSTALL.md) instead: same ground, in the order you
do it.

## Before installing

Two things, both from the platform: **this deployment's identifier** and a
**one-time enrolment code**. Register the deployment through the site or with
whoever administers your organisation, and you are given both.

Nothing else is prepared by hand. There is no key to generate and no secret to
create:

- **The key is the deployment's own.** The conductor generates it inside the
  cluster and registers the public half with the enrolment code, which is then
  spent. Nobody handles either half, and no private key passes through a laptop,
  a shell history or a backup on its way in.
- **The database is the wizard's.** A fresh install serves a set-up wizard, and
  what you tell it there is written into the cluster by a Job that gives its
  rights up afterwards; a later rollback, or an upgrade that fails part-way, can
  leave them bound until the next upgrade or rollback. It tests both database roles before it writes anything
  and names the statement that fixes what it finds.

The wizard asks about the database once, for the whole deployment, and takes
one of two answers:

- **A database you already run** -- your own Postgres, one in Docker, a
  managed one from your cloud. It needs two roles: the migrating role may
  create a table and the serving role must not. Both are tested before
  anything is written. This is what anything you depend on should use.
- **One started inside this cluster.** Nothing is asked of you: the chart
  ships a Postgres at zero replicas, and choosing this starts it and makes
  the databases, the roles and the grants. For trying the product and for
  development. It keeps its data if Meridian is removed and installed again,
  it loses everything if the cluster is deleted, and nobody backs it up.

## Installing

Install it with the command line; [INSTALL.md](../../INSTALL.md) walks the
whole path:

```bash
export MERIDIAN_ENROLMENT_CODE=ENR-...
meridian up --id DEP-...
```

`meridian up` checks the machine and the cluster first (`meridian doctor`),
installs this chart, waits for the dashboard and prints the wizard's address.
`-f <file>` passes any of the values below; `--params <file>` answers the
wizard from a file, so a teardown and relaunch is scriptable.

You do not tell it where the platform is. `platform.address` is empty by
default and the chart resolves it, so nothing ordinary carries that address
around. Set it only to reach a different one -- a staging platform, while
somebody is testing a change to the platform itself.

Every published chart pins the image built from the same commit, so a chart and
the runtime it runs are one build. `meridian up --chart ./deploy/chart`
installs from a checkout instead, with `image.tag: latest`, which moves -- pin
it with `--image` in anything you care about.

The wizard asks for a first-run code, which a deployment administrator issues
on the platform, and then for the database, how people sign in, and the
addresses. Nothing is written until you apply.

## What it is configured with, and what it is not

One platform address, this deployment's identifier, its key and a database. That
is the whole list, and the omissions are deliberate: no region, no instance
list, no failover order. The platform is allowed to grow, move and be redirected
without anything here changing or restarting, which is only true while nothing
here describes its shape.

## The dashboard, and how people sign in

The dashboard is on, because a deployment with no dashboard has no way to be
set up: the wizard is what a fresh install serves. The address your staff
reach it at is one of the things the wizard asks for, so it is not a value you
set.

This deployment runs no identity server. It signs people in one
of three ways, chosen in the wizard rather than here:

- **Your OpenID Connect provider.** The dashboard federates to it, and nothing
  of ours authenticates anybody. Your provider **must return `auth_time`** --
  Entra ID sends it only if the app registration asks for it, and a provider
  that cannot is not usable. See the install guide.
- **Your LDAP.** The dashboard binds to it directly: it forwards a password
  once and stores none, and reads the person's groups from the directory.
- **Neither.** The deployment holds the accounts itself, with hashed passwords
  and a lockout, for a firm with no directory of its own.

Nothing is configured here for any of them. `dashboard.oidc` exists for an
administrator who would rather set a provider in values than in the wizard;
everything else the wizard writes into Secrets this chart names.

## Storage for plugins at the edge

A plugin holding an edge role -- `confirmation`, `connectivity`, `custody`, `data`,
`reporting`, `servicing` or `settlement` -- keeps an outside party's raw
records and its working state, and rebuilds from them after a restart
(decisions/028). Each such instance is given a volume of its own, a
PersistentVolumeClaim named `<release>-meridian-runtime-storage-<instance>`,
`pluginStorage.size` each from the default storage class or
`pluginStorage.storageClassName`, mounted in that plugin's container alone at
the path `MERIDIAN_STORAGE_DIR` names. No other plugin can mount it; where the
cluster has ValidatingAdmissionPolicy (Kubernetes 1.30 and later), a plugin's
pod asking for any storage but its own instance's is refused.

Stopping a plugin keeps its storage, and launching the same plugin as the same
instance mounts it again; launching a different plugin as that instance is
refused while it is kept. Nothing in the deployment deletes one -- not
stopping, not removing the plugin from `sidecars`, not uninstalling -- since a
firm may have to keep those records for years. Removing one is an
administrator's act, with `kubectl delete pvc`, until the dashboard has a
place for it. Encryption at rest, snapshots and backups are the storage
class's and the cluster's, as they are for the database; the claims carry
`meridian.dev/component: plugin-storage` for a backup policy to select.
`pluginStorage.enabled: false` gives no plugin storage.

## An archive for older records

Past each kind of raw record's window, a plugin at the edge may move its
older records to an archive rather than delete them, at its admin's choice
(contract v16; spec/an-edge-plugins-older-records-move-to-the-archive).
`pluginArchive` says where the deployment keeps archives, and none is the
default: nothing is archived, and records past their window are kept in
storage.

- **A local or on-premises deployment**: `pluginArchive.path`, a directory on
  the node -- a NAS export or a second disk mounted there; what `meridian up
  --archive <path>` sets -- made into a volume and a claim of their own,
  `<release>-meridian-runtime-archive`, `pluginArchive.size`; or
  `pluginArchive.existingClaim`, a claim already made on shared storage, for a
  cluster of more than one node.
- **A cloud**: `pluginArchive.bucket`, a bucket in the provider's cold class
  (`s3://...`, `gs://...` or an Azure container URL), and
  `pluginArchive.serviceAccount`, the account whose workload identity is
  scoped to it; `pluginArchive.objectLock: true` where the bucket was made
  with object lock in compliance mode. The chart and the launcher make no
  bucket: name one made for the deployment.

Setting one allows no instance an archive by itself. A deployment admin allows
each, with a bound or none, on the plugin's Manage page, and the launcher
restarts the instance with its archive beside its storage: its own directory of
the local archive, named for the instance, at the path `MERIDIAN_ARCHIVE_DIR`
names, or its own prefix of the bucket in `MERIDIAN_ARCHIVE_BUCKET`, the pod
running as the bucket's account, never holding a key; and its bound, in bytes,
in `MERIDIAN_ARCHIVE_MOST_BYTES`, unset where there is none, which the SDK
refuses to archive past. The plugin's Summary shows how much of the archive
each kind uses against the bound. Where the cluster has
ValidatingAdmissionPolicy, a plugin's pod mounting the archive as anything but
its own instance's directory is refused. Withdrawing it restarts the instance
without it, and what it holds is kept; like storage, nothing in the deployment
deletes an archive or a volume made for one, uninstalling included.

A hold that needs records that cannot be altered is accepted only where
`pluginArchive.objectLock` says the bucket enforces it; on a local archive it
is refused rather than claimed.

## The lake's memory

A read answered in pages builds its whole answer once, at its first page, and
holds it for the pages after. Building one copies its rows several times on
the way: a chain's statistics, about 25,000 rows, peak near 80 MiB while being
built. `lake.maxConcurrentAnswers` says how many the lake builds at once, 1 to
8, 2 by default; a read past them waits its turn, and the chart refuses any
other value. A built answer is held for its next pages within 64 MiB in all,
each counted at what it really holds in memory, not its encoded size: a
chain's statistics hold 34 to 37 MiB, so one is held at a time beside
another's building. Choose 1 where the lake's memory limit is under 512 MiB, or where
many readers load chains at once and the lake has restarted for its memory;
readers wait longer in a burst. Raise it only with the lake's limit raised to
match, about 80 MiB for each more. Between bursts the lake hands the memory it
freed back to the system. `lake.mallocArenaMax` (2) keeps glibc's arenas few,
for the same reason, and `lake.mallocMmapThreshold` (131072 bytes, any whole
number above 0) fixes the size from which glibc maps an allocation on its own
and unmaps it when freed. Left to glibc, that size rises to 32 MiB after the
first large free, an answer's vectors are carved from the arenas, and a burst
leaves the lake resident near its peak: 825 MB to 1 GiB on dev at startup
while holding about 250 MiB live. At 128 KiB the same burst of eight chain
readers peaked at 381 to 393 MiB resident, not 848.

## Resilience: one value for the HA configuration

`resilience.profile` is `tolerant` by default: one member of everything,
healed by Kubernetes restarting it, which is what a desktop and a small
deployment run. `ha` turns every count of the HA configuration on at once,
each still overridable by its own value:

| Value | `tolerant` | `ha` |
|---|---|---|
| `<store>.standby` (lake, bor, instrument, street, conductor, launcher) | 0 | 1 |
| `database.brought.standbys` | 0 | 2, under Patroni |
| `broker.replicas` | 1 | 3, a NATS cluster |
| `broker.jetstream.replicas` | 0 | 3, the analytics units' work queue and the lake's write-ahead stream |
| `dashboard.replicaCount` | 1 | 2 |
| `analytics.coordinator.replicaCount`, `analytics.worker.replicaCount` | 1 | 2 |

A store with no standby stops its one writer before the new one starts, at an
upgrade and at any other rollout: the store does not serve for one pod start,
and where the new pod can't become ready it does not serve until it can. With
a standby (`ha`, or `<store>.standby: 1`) the writer hands its lease to a
standby as it stops.

Reader members are a value of their own, in either profile:
`<store>.readers` (lake, bor, instrument; 0 by default) runs that many of the
store's own image in a reads-only mode, as a Deployment `<store>-reader`
beside the writer's. A reader serves the store's reads in its query queue
group, its hot layer kept current by following the writer's change log, and
is ready while its lag is under `<store>.readyLagMs`. A read naming a
watermark the reader has not reached waits up to that bound or the call's
deadline less a second, then is answered from the primary database.
`<store>.database.readExistingSecret` names a Secret holding a Postgres read
replica's URL, under the store's database key: a reader answers the record's
past (as of a time, ranges, past dates, history) from it once the replica has
reached the read's watermark, and from the primary otherwise.

`ha` needs the deployment's key in a Kubernetes Secret named by
`key.existingSecret`: the conductor's standby runs on another node, and a key
the conductor generated into a volume is mounted on one node at a time. The
chart refuses `ha` without one.

The brought database with standbys runs `database.brought.patroniImage`, the
same Postgres 16 with Patroni and pgBackRest: a primary and two standbys,
each on its own volume and node, one standby synchronous and strict, so a
primary cut off from every standby cannot acknowledge a commit alone. The
book's, the street store's, the instrument store's and the configuration's
commits wait for that standby; the lake's commit locally, its write-ahead
stream holding what a failover takes back. Patroni keeps its
state in this namespace's ConfigMaps and its members' labels, under a
namespaced Role, and the database's Service follows the primary. A database
made by this chart has page checksums from initdb on; one made before keeps
what it had. Every count the chart takes is one CI tests, and any other is
refused.

The broker's three servers keep JetStream -- the analytics units' work queue
and their own Raft state -- on a volume each (`broker.jetstream.size`, 1Gi,
and `broker.jetstream.storageClassName`), so a server restarted, one at a
time as an upgrade rolls them, rejoins with what it held. Without JetStream
the broker keeps nothing on disk. Every client checks its server answers
each second and moves to another when one has not for 2 s.

In `ha` a data plugin's lake writes go to the lake's write-ahead stream on
those three servers first, and its plugin is answered once the stream holds
the write and the lake has recorded it; the lake's writer records each batch
with its place in the stream in one transaction, and after a database
failover goes back to the place the promoted standby holds, so no
acknowledged row is lost. `lake.writeAhead.maxAge` (10m) is how long the
stream holds a write, whether or not the lake has recorded it, and
`lake.writeAhead.maxBytes` (256MB) how much it holds: full, it refuses a new
write, the plugin refused for load with a retry-after, and drops none it
holds. A write leaves the stream only at `maxAge`, so the two values together
bound what the lake takes in `ha`: `maxBytes` every `maxAge`, which is 447 KB
a second at the defaults (268,435,456 bytes every 600 seconds). Above that
rate plugins are refused until writes the stream holds reach `maxAge`; a
higher `maxBytes`, with a `broker.jetstream.size` to hold it, raises the
rate. A writer gone longer
than `maxAge` leaves a gap in each dataset whose writes the stream dropped,
recorded, asked again of the data plugin where its dataset declares
`backfill`, and marked unrecovered otherwise. Each server's JetStream store
is sized to hold `maxBytes` beside the analytics units' queue, and the chart
refuses a `broker.jetstream.size` too small for it. `maxBytes` must be at least 16
times `broker.limits.maxPayload`, the broker's largest message, and the chart
refuses less. A `maxBytes` lowered to less than the stream holds plus one
largest message is not applied: the stream keeps its bound, the lake's log
says why, and the lower bound is applied when the lake's writer next starts
with room for it.

A profile is changed on a live install by an upgrade (`meridian
upgrade-deployment --set resilience.profile=ha`, and back). A StatefulSet's
volume claims cannot change in place, so the broker's servers with
JetStream's volumes are a set of their own,
`<release>-meridian-runtime-broker-jetstream`, and the upgrade makes the one
set and removes the other; the client Service follows the current set.
Deliveries in flight across the change are caught up by sequence and
requests not answered are asked again, as for a lost server. JetStream's
volumes are kept when its set goes, and found again when it comes back. The
database turned up to standbys runs under Patroni from then on, standbys or
none.

## The WAL archive: restoring to a point in time

`backup.walArchive.enabled` (off by default) archives the brought database's
write-ahead log off the cluster with pgBackRest, so it can be restored to any
time since the oldest backup kept. It needs the backups set up first
(`backup.recipient` and `backup.path` or `backup.existingClaim`): each backup
the schedule or `meridian backup` takes adds a full base backup to the
archive, and the newest `backup.keep` of them are kept with the WAL they need.

- **Where:** `backup.walArchive.store` is `volume` (beside the sealed backups,
  under `backup.walArchive.path`), or an object store at `path` in `bucket`:
  `s3` (or one speaking its API, at `endpoint`, with `region`), `gcs` or
  `azure`. Credentials are a Secret named by `existingSecret`; on s3 and gcs
  an empty one uses the pod's own identity. A directory on one node
  (`backup.path`) is refused for a database with standbys on other nodes.
- **Encrypted:** always, AES-256-CBC, with a passphrase the chart keeps beside
  the database's passwords (or the administrator's own, `cipherSecret`); every
  backup carries it sealed, so a restore into a new cluster reads the archive.
  On s3, `kmsKeyId` names a customer-managed key the store encrypts each
  object with; on gcs and azure a customer-managed key is the bucket's or the
  storage account's own setting. The database's volume is encrypted by its
  storage class (`database.brought.storageClassName`), where the cloud's
  storage class takes a key.
- **How much can be lost:** a segment is archived as it fills, or after
  `timeoutSeconds` (60) when it does not, which bounds what a restore into a
  new cluster loses.
- **Restoring:** `meridian restore --to-time` stops every component and the
  database, makes a Job from the suspended CronJob
  `<release>-meridian-runtime-database-offline` with the act
  `restore-to-time` and the time, and starts everything again: the archive's
  newest base backup before that time restored, the WAL replayed to it, and
  the database promoted there on a timeline of its own. `meridian restore
  --to-archive-end` does the same with the act `restore-to-archive-end`, to
  the last commit the archive holds.
- **The timeline is chosen, never asked:** each restore starts a timeline,
  so a time can lie on an earlier one. The act reads the archive's timeline
  history and restores along the timeline that held the time, from the
  newest base backup on that timeline's history. A time before the oldest
  base backup ended, at or past the last commit, or while the database was
  stopped between two timelines is refused before the volume is touched,
  naming the archive's first and last times.
- **Page checksums on an older database:** the same CronJob's act
  `enable-checksums` runs `pg_checksums --enable` on the stopped volume, for
  `meridian upgrade-deployment --enable-checksums`; a database made by this
  chart has them from initdb.

The database runs `database.brought.patroniImage` while it archives, with
pgBackRest's server beside it (TLS, certificates the chart makes) through
which the backup Job takes base backups; `meridian-<store> probe` reports the
archiver's last segment and whether it is failing.

## An upgrade checked before it changes anything

Adding a database to the book (`bor.databases`) needs the right to list pods
in the namespace: the chart refuses it while any of the book's pods still runs
one partition.

Every upgrade runs a preflight first (`preflight.enabled`, on by default): a
pre-upgrade hook running `meridian-conductor preflight` from the release being
installed. It answers ready, warning or blocked, each check with its reason,
and a blocked check stops `helm upgrade` -- and `meridian upgrade-deployment`
-- before any resource changes:

- the database's size against its volume and its configured memory against
  its limit (for the database the chart brings), its connections in use;
- the largest bus answer core builds from stored records, the dashboard's
  access records, against the broker's 1 MiB `max_payload`;
- each store's schema against this release's: a database newer than the
  release is a downgrade and is blocked; pending migrations are named, each
  additive or not;
- the stored templates this release would read differently: fields it does
  not know, or a model its engine does not have;
- each launched plugin's sidecar: one launched before per-credential inboxes
  blocks the upgrade; stop that plugin, upgrade, then launch it again;
- the newest backup's age, where backups are kept on the chart's own volume.

It changes nothing: its database sessions are read-only, it holds no RBAC and
calls nothing on the bus, and its report names stores, sizes and counts, never
an account or a person. The last line of its log is the report as JSON; a
blocked run's Job is kept until the next upgrade, so why it stopped can be
read: `kubectl logs job/<release>-meridian-runtime-preflight`. Run the same
checks by hand from the release's image with `meridian-conductor preflight`.

While rolled back across this release, the configuration store's older copy
restarts naming the schema, its newer copies stay and are not ready, and nobody
holds its Lease. The dashboard can't be used, though its pod may show as ready
for a time. This is expected. Apply this release again; it returns in about a
minute.
