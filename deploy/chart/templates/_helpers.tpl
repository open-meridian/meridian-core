{{- define "meridian-runtime.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "meridian-runtime.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "meridian-runtime.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
  A pod's securityContext under Pod Security's `restricted` level (v31b
  item 7): the RuntimeDefault seccomp profile and runAsNonRoot; the
  component's numeric user where its image has none of its own (runAsUser),
  and the group its volume is made writable by (fsGroup, with
  fsGroupChangePolicy: OnRootMismatch unless the pod's writer can change
  between upgrades). Each is left out where its value is empty, as on
  OpenShift, which assigns them from the namespace's range. What
  podSecurityContext names wins, field by field, a false or 0 included:
  set field by field rather than by sprig's `merge`, which takes a false as
  unset. A user of 0 is root, asked for: the pod is not held to
  runAsNonRoot (meridian-runtime.userOf). `root` sets the pod no user and no runAsNonRoot, so its containers
  run as their images' own (root) unless a container names its user (the
  backup.path interim, in backup.yaml and database.yaml).
  Takes (dict "base" .Values.podSecurityContext "runAsUser" v "fsGroup" v
  "fsGroupChangePolicy" "Always" "root" bool), every key but base optional.
*/}}
{{- define "meridian-runtime.restrictedPod" -}}
{{- $held := dict "seccompProfile" (dict "type" "RuntimeDefault") -}}
{{- if not .root -}}
{{- if and (not (kindIs "invalid" .runAsUser)) (ne (toString .runAsUser) "") -}}
{{- $_ := set $held "runAsUser" (int64 .runAsUser) -}}
{{- end -}}
{{- if ne (include "meridian-runtime.userOf" .) "0" -}}
{{- $_ := set $held "runAsNonRoot" true -}}
{{- end -}}
{{- end -}}
{{- if ne (toString (.fsGroup | default "")) "" -}}
{{- $_ := set $held "fsGroup" (int64 .fsGroup) -}}
{{- $_ := set $held "fsGroupChangePolicy" (.fsGroupChangePolicy | default "OnRootMismatch") -}}
{{- end -}}
{{- range $field, $value := (.base | default dict) -}}
{{- $_ := set $held $field $value -}}
{{- end -}}
{{- toYaml $held -}}
{{- end -}}

{{/*
  The user a component's pods run as, as a string: podSecurityContext's
  runAsUser where it names one, else the component's own; empty where
  neither does, the image's or the cluster's then. "0" is root, which a
  component's or the deployment's value may ask for: its pods are then not
  held to runAsNonRoot, and its containers that change owners keep the
  capabilities that takes. Takes (dict "base" .Values.podSecurityContext
  "runAsUser" v).
*/}}
{{- define "meridian-runtime.userOf" -}}
{{- $user := .runAsUser -}}
{{- if hasKey (.base | default dict) "runAsUser" }}{{ $user = .base.runAsUser }}{{ end -}}
{{- if kindIs "string" $user }}{{ $user }}{{ else if not (kindIs "invalid" $user) }}{{ int64 $user }}{{ end -}}
{{- end -}}

{{/*
  The group a component's pods write their volumes as: podSecurityContext's
  fsGroup where it names one, else the component's own value. Empty where
  neither does. Takes (dict "top" . "component" "conductor").
*/}}
{{- define "meridian-runtime.fsGroup" -}}
{{- $pod := .top.Values.podSecurityContext | default dict -}}
{{- if hasKey $pod "fsGroup" -}}
{{- toString ($pod.fsGroup | default "") -}}
{{- else -}}
{{- toString ((index .top.Values .component).fsGroup | default "") -}}
{{- end -}}
{{- end -}}

{{- define "meridian-runtime.labels" -}}
{{ include "meridian-runtime.unversionedLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{/*
  The labels without the release's version, for the pod template of anything
  whose image does not move with the release: the database this chart brings,
  and the registry. A pod template is what a rollout compares, so a version
  label there restarts the pod on every upgrade, whatever else changed. The
  database restarted under the migration Job that way, the Job failed, and the
  release never came up (CI run 36631603926). Each resource's own metadata
  keeps the version, where it restarts nothing. chart-check refuses it back.
*/}}
{{- define "meridian-runtime.unversionedLabels" -}}
app.kubernetes.io/name: {{ include "meridian-runtime.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
  The deployment's components, as the contract names them
  (`meridian_bus::bus_tables::COMPONENTS`, held equal to it by a test in
  crates/bus/src/sender.rs), and whether `.name` is one of the names reserved
  to `.component`: `<component>`, `<component>-<n>`, or
  `<release>-<component>` with this release's own name, exactly (M5 3.4,
  step 2). A store reads who asked it from the broker credential's name, so a
  component under any other name would be answered as a plugin, and a plugin
  under one of these as a component.
  Takes (dict "top" . "component" "dashboard" "name" v).
*/}}
{{- define "meridian-runtime.components" -}}
analytics bor broker conductor dashboard first-run instrument lake launcher sidecar street
{{- end -}}

{{- define "meridian-runtime.namesComponent" -}}
{{- $full := include "meridian-runtime.fullname" .top -}}
{{- if or (eq .name .component) (eq .name (printf "%s-%s" $full .component)) (regexMatch (printf "^%s-[0-9]+$" .component) .name) -}}true{{- end -}}
{{- end -}}

{{- define "meridian-runtime.requireNames" -}}
{{- $top := . -}}
{{- $named := list -}}
{{- if .Values.dashboard.enabled -}}
{{- $named = append $named (list "dashboard.instanceId" "dashboard" .Values.dashboard.instanceId) -}}
{{- $named = append $named (list "dashboard.brokerKey" "dashboard" (.Values.dashboard.brokerKey | default .Values.dashboard.instanceId)) -}}
{{- $named = append $named (list "firstRun.brokerKey" "first-run" .Values.firstRun.brokerKey) -}}
{{- end -}}
{{- if and .Values.launcher.enabled .Values.registry.enabled -}}
{{- $named = append $named (list "launcher.instanceId" "launcher" .Values.launcher.instanceId) -}}
{{- end -}}
{{- range $named -}}
{{- $component := index . 1 -}}
{{- if not (include "meridian-runtime.namesComponent" (dict "top" $top "component" $component "name" (toString (index . 2)))) -}}
{{- fail (printf "%s is %q, which is not a name reserved to the %s: use %q, %q with a number, or %q. The stores read who asks them from this name." (index . 0) (toString (index . 2)) $component $component (printf "%s-1" $component) (printf "%s-%s" (include "meridian-runtime.fullname" $top) $component)) -}}
{{- end -}}
{{- end -}}
{{- range .Values.sidecars -}}
{{- $name := toString .instanceId -}}
{{- if has $name (list "runtime" "book") -}}
{{- fail (printf "a sidecar's instanceId is %q, a name the deployment's own components send under: name the plugin's instance something else." $name) -}}
{{- end -}}
{{- range $component := splitList " " (include "meridian-runtime.components" $top) -}}
{{- if include "meridian-runtime.namesComponent" (dict "top" $top "component" $component "name" $name) -}}
{{- fail (printf "a sidecar's instanceId is %q, a name reserved to the %s: name the plugin's instance something else." $name $component) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuse rather than render something that starts and cannot work.

Each of these has no default worth guessing. A replica with no deployment
identifier cannot sign; one with no key cannot either; one with no database has
nowhere to keep what it is told. Installing and then crash-looping would tell
the operator the same thing far less clearly.
*/}}
{{- define "meridian-runtime.require" -}}
{{- if not .Values.deployment.id -}}
{{- fail "deployment.id is not set. Register this replica's public key with the platform; the identifier comes back from that." -}}
{{- end -}}
{{- if and (not .Values.key.existingSecret) (not .Values.key.generate) -}}
{{- fail "key.generate is off and key.existingSecret names nothing, so this deployment has no way to get a key. Leave key.generate on to have the conductor make its own inside the cluster, or name a secret holding one." -}}
{{- end -}}
{{- /* Decisions/015, amended 2026-12-10: sessions until sign-out are a
       development deployment's alone, a second opt-in beside it. */ -}}
{{- if and .Values.dashboard.sessionsUntilSignOut (not .Values.development) -}}
{{- fail "dashboard.sessionsUntilSignOut is on and development is not: sessions that last until sign-out are for a development deployment alone. Turn dashboard.sessionsUntilSignOut off, or install the deployment for development (development: true)." -}}
{{- end -}}
{{- /* Ruling 1074: the HA profile's conductor has a standby, and a key the
       conductor generated into a volume is mounted on one node at a time. */ -}}
{{- if and (eq (include "meridian-runtime.profile" .) "ha") (not .Values.key.existingSecret) -}}
{{- fail "resilience.profile is ha and the deployment's key is generated into a volume, which one node mounts at a time, so the conductor's standby on another node could not start. Put the key in a Kubernetes Secret and name it in key.existingSecret (from Vault or cert-manager where you keep keys there), then set resilience.profile: ha." -}}
{{- end -}}
{{- /* One group on each volume: a pod gives every volume it mounts
       its one fsGroup, so two pods sharing a volume with different groups
       would each change the other's files at every start. The key's volume
       is the conductor's, the key Job's and the backup's; the backup's
       volume is the database's too when the WAL archive is kept on it. */ -}}
{{- $b := .Values.backup | default dict -}}
{{- $backup := and $b.recipient (or $b.path $b.existingClaim) -}}
{{- $conductor := include "meridian-runtime.fsGroup" (dict "top" . "component" "conductor") -}}
{{- $backupGroup := include "meridian-runtime.fsGroup" (dict "top" . "component" "backup") -}}
{{- $databaseGroup := include "meridian-runtime.fsGroup" (dict "top" . "component" "database") -}}
{{- if and $backup (include "meridian-runtime.generatedKey" .) (ne $conductor $backupGroup) -}}
{{- fail (printf "conductor.fsGroup is %q and backup.fsGroup is %q, and both pods mount the deployment's key volume, which takes one group. Set both to one number (or both empty where the cluster assigns the group)." $conductor $backupGroup) -}}
{{- end -}}
{{- if and $backup .Values.database.brought.enabled $b.walArchive.enabled (eq ($b.walArchive.store | default "volume") "volume") (ne $databaseGroup $backupGroup) -}}
{{- fail (printf "database.fsGroup is %q and backup.fsGroup is %q, and the WAL archive is kept on the backup's volume, which both mount and which takes one group. Set both to one number (or both empty where the cluster assigns the group)." $databaseGroup $backupGroup) -}}
{{- end -}}
{{- /* Plugin storage read for a backup: its storage container writes what
       it read as pluginStorage.fsGroup's user and group, 0770, into the
       pod's work volume, which the backup's own container reads through the
       pod's group. With no group the volume is made in none, and the backup
       can't read it. Root reads it anyway: backup.path, or a backup user of 0. */ -}}
{{- $pod := .Values.podSecurityContext | default dict -}}
{{- $storageGroup := toString (.Values.pluginStorage.fsGroup | default "") -}}
{{- $backupUser := include "meridian-runtime.userOf" (dict "base" $pod "runAsUser" .Values.backup.runAsUser) -}}
{{- if and $backup (not $b.path) (ne $backupUser "0") (eq $backupGroup "") (ne $storageGroup "") (not (hasKey $pod "fsGroup")) -}}
{{- fail (printf "backup.fsGroup is empty and pluginStorage.fsGroup is %q: a backup reads plugin storage as that group and hands it to its own container through a volume only the pod's group opens, so the backup could not read it. Set backup.fsGroup (the conductor's group), or podSecurityContext.fsGroup where the cluster assigns every pod its group." $storageGroup) -}}
{{- end -}}
{{- /* The database's container with the WAL archive on backup.path: the pod
       names no user, so the container names its own and is held to
       runAsNonRoot; with no user, its image's root would be refused. */ -}}
{{- if and (include "meridian-runtime.archiveOnNodePath" .) (eq (include "meridian-runtime.userOf" (dict "base" $pod "runAsUser" .Values.database.runAsUser)) "") (not (hasKey $pod "runAsNonRoot")) -}}
{{- fail "database.runAsUser is empty and the WAL archive is kept on backup.path: there the database's container names its own user and is held to runAsNonRoot, and its image's user is root, so it would not start. Set database.runAsUser (70, the image's postgres user), or keep the archive on backup.existingClaim." -}}
{{- end -}}

{{- include "meridian-runtime.requireNames" . -}}
{{- end -}}

{{/*
The resilience profile (step 3b; spec/a-deployment-scales-out-and-fails-
over-by-configuration section 11, question 23): `tolerant`, the
default, today's single-instance shape with the 30 s tolerations; `ha`,
every count the HA configuration needs turned on by one value, each still
overridable. Anything else is refused. Takes the chart.
*/}}
{{- define "meridian-runtime.profile" -}}
{{- $profile := (.Values.resilience | default dict).profile | default "tolerant" -}}
{{- if not (has $profile (list "tolerant" "ha")) -}}
{{- fail (printf "resilience.profile is %v; it takes tolerant (the default: one member each, healed by restart) or ha (a standby per writer, the brought database with two standbys, the broker at three; each count still overridable)." $profile) -}}
{{- end -}}
{{- $profile -}}
{{- end -}}

{{/*
A count by the profile: the value given where one is, 0 included, else the
profile's. Each count the profile sets is left unset in values.yaml, so
"not given" is told from 0. Takes a dict: top, value, tolerant, ha.
*/}}
{{- define "meridian-runtime.byProfile" -}}
{{- if kindIs "invalid" .value -}}
{{- if eq (include "meridian-runtime.profile" .top) "ha" -}}{{ .ha }}{{- else -}}{{ .tolerant }}{{- end -}}
{{- else -}}
{{- .value -}}
{{- end -}}
{{- end -}}

{{/*
The counts outside the stores' standbys, each by the profile (section 11):
the brought database's standbys (0 or 2), the broker's servers (1 or 3), its
JetStream replicas (0 or 3, only with three servers), the dashboard's copies
and the analytics coordinators and workers (1 or 2). A count CI does not test
is refused (requirement 1). Each takes the chart.
*/}}
{{- define "meridian-runtime.databaseStandbys" -}}
{{- $n := include "meridian-runtime.byProfile" (dict "top" . "value" (index .Values.database.brought "standbys") "tolerant" 0 "ha" 2) -}}
{{- if not (has (toString $n) (list "0" "2")) -}}
{{- fail (printf "database.brought.standbys is %v; it takes 0 (one database, restarted on its volume) or 2 (a primary and two standbys under Patroni, one synchronous), the shapes CI tests." $n) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
Who may connect to the brought database from past its own pod: pg_hba.conf
lines, as a JSON list. database.brought.pgHba where it is set;
otherwise the chart's own, by the shape it runs in and by internal TLS, as
they were before they became a value. Each item is one whole line, with no
comment, line break or continuation in it, and is judged by its fields
where pg_hba.conf has them, never by how it ends: its method is one of
pg_hba.conf's, trust only on a local line, and under internal TLS a line that
would admit a connection in the clear is refused -- every
remote line is hostssl, or its method is reject. A line the server would
not start with is refused too: its address, its mask and its options are
each checked for their shape. Under Patroni the value must hold a line
admitting the postgres role's replication, which the members copy the
primary by.
Takes (dict "top" . "patroni" bool "tls" bool).
*/}}
{{- define "meridian-runtime.databaseAccess" -}}
{{- $rules := .top.Values.database.brought.pgHba | default list -}}
{{- if not $rules -}}
{{- if and .patroni .tls -}}
{{- $rules = list "hostnossl all all 0.0.0.0/0 reject" "hostnossl all all ::/0 reject" "hostnossl replication all 0.0.0.0/0 reject" "hostssl replication postgres 0.0.0.0/0 scram-sha-256" "hostssl all all 0.0.0.0/0 scram-sha-256" "hostssl all all ::/0 scram-sha-256" -}}
{{- else if .patroni -}}
{{- $rules = list "host replication postgres 0.0.0.0/0 scram-sha-256" "host all all 0.0.0.0/0 scram-sha-256" "host all all ::/0 scram-sha-256" -}}
{{- else if .tls -}}
{{- $rules = list "hostnossl all all all reject" "hostnossl replication all all reject" "hostssl all all all scram-sha-256" -}}
{{- else -}}
{{- /* What postgres:16-alpine's entrypoint appended at initdb, unsynced,
       into the data directory, where a crash test's power loss took it. */ -}}
{{- $rules = list "host all all all scram-sha-256" -}}
{{- end -}}
{{- end -}}
{{- if not (kindIs "slice" $rules) -}}
{{- fail (printf "database.brought.pgHba is %v; it takes a list of pg_hba.conf lines, one per item" $rules) -}}
{{- end -}}
{{- $methods := list "trust" "reject" "scram-sha-256" "md5" "password" "gss" "sspi" "ident" "peer" "ldap" "radius" "cert" "pam" "bsd" -}}
{{- $anIp := "^([0-9]{1,3}(\\.[0-9]{1,3}){3}|[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*)$" -}}
{{- $aRange := "^([0-9]{1,3}(\\.[0-9]{1,3}){3}/[0-9]{1,2}|[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*/[0-9]{1,3})$" -}}
{{- $aName := "^\\.?[A-Za-z0-9_-]+(\\.[A-Za-z0-9_-]+)*$" -}}
{{- $replication := false -}}
{{- range $rules -}}
{{- if not (kindIs "string" .) -}}
{{- fail (printf "database.brought.pgHba has %v; each item is one pg_hba.conf line, a string" .) -}}
{{- end -}}
{{- if or (contains "#" .) (contains "\n" .) (contains "\r" .) (hasSuffix "\\" (trim .)) -}}
{{- fail (printf "database.brought.pgHba has %q; each item is one whole line: no #, which starts a comment that hides what follows it, no line break and no \\ at its end, which joins it to the next" .) -}}
{{- end -}}
{{- $words := splitList " " (. | trim | replace "\t" " ") | compact -}}
{{- $type := first $words | default "" -}}
{{- if not (has $type (list "local" "host" "hostssl" "hostnossl" "hostgssenc" "hostnogssenc")) -}}
{{- fail (printf "database.brought.pgHba has %q; each line starts local, host, hostssl, hostnossl, hostgssenc or hostnogssenc, as pg_hba.conf's do" .) -}}
{{- end -}}
{{- /* Where its method is: after the database and the user, and past the
       address of any line but a local one -- one word, or an IP address
       and its mask. Everything is judged there, never by the line's end. */ -}}
{{- $local := eq $type "local" -}}
{{- $at := ternary 3 4 $local -}}
{{- if and (not $local) (gt (len $words) 3) (regexMatch $anIp (index $words 3)) -}}
{{- $at = 5 -}}
{{- end -}}
{{- if le (len $words) $at -}}
{{- fail (printf "database.brought.pgHba has %q, with too few fields; a line is \"local DATABASE USER METHOD\", or \"%s DATABASE USER ADDRESS METHOD\" with the address all, samehost, samenet, a host name, a range (10.0.0.0/8) or an IP address then its mask. The server would not start with it" . (ternary "host" $type $local)) -}}
{{- end -}}
{{- $method := index $words $at -}}
{{- if not (has $method $methods) -}}
{{- fail (printf "database.brought.pgHba has %q, whose method, the field after its %s, is %q; it is one of %s" . (ternary "user" "address" $local) $method (join ", " $methods)) -}}
{{- end -}}
{{- if and (not $local) (eq $method "trust") -}}
{{- fail (printf "database.brought.pgHba has %q, which admits a connection over the network with no credential; trust is for local lines only" .) -}}
{{- end -}}
{{- if and $.tls (has $type (list "host" "hostnossl" "hostgssenc" "hostnogssenc")) (ne $method "reject") -}}
{{- fail (printf "database.brought.pgHba has %q, which admits a connection in the clear; with tls.internal.enabled every remote line is hostssl or its method is reject" .) -}}
{{- end -}}
{{- $line := . -}}
{{- range (slice $words 1 (int (add $at 1))) -}}
{{- if or (contains "\"" .) (hasPrefix "@" .) -}}
{{- fail (printf "database.brought.pgHba has %q; its database, user, address and method are written plainly here: no quoted word, and no @file, which the server's pod does not hold" $line) -}}
{{- end -}}
{{- end -}}
{{- if eq (int $at) 5 -}}
{{- if not (regexMatch $anIp (index $words 4)) -}}
{{- fail (printf "database.brought.pgHba has %q; an IP address without a range (/8) is followed by its mask, as in \"10.0.0.0 255.0.0.0\", and %q is not one. The server would not start with it" . (index $words 4)) -}}
{{- end -}}
{{- else if not $local -}}
{{- $address := index $words 3 -}}
{{- if not (or (has $address (list "all" "samehost" "samenet")) (regexMatch $aRange $address) (and (regexMatch $aName $address) (regexMatch "[A-Za-z]" $address) (not (has $address $methods)))) -}}
{{- fail (printf "database.brought.pgHba has %q, whose address, its fourth field, is %q; it is all, samehost, samenet, a host name, a range (10.0.0.0/8, ::/0) or an IP address then its mask. The server would not start with it" . $address) -}}
{{- end -}}
{{- end -}}
{{- $options := slice $words (int (add $at 1)) -}}
{{- if not (contains "\"" (join " " $options)) -}}
{{- range $options -}}
{{- if not (regexMatch "^[a-z][a-z0-9_]*=." .) -}}
{{- fail (printf "database.brought.pgHba has %q; past its method, %q, a line holds only options written name=value, and %q is not one. The server would not start with it" $line $method .) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $databases := splitList "," (index $words 1) -}}
{{- $users := splitList "," (index $words 2) -}}
{{- if and (not $local) (ne $method "reject") (has "replication" $databases) (or (has "postgres" $users) (has "all" $users)) -}}
{{- $replication = true -}}
{{- end -}}
{{- end -}}
{{- if and .patroni .top.Values.database.brought.pgHba (not $replication) -}}
{{- fail "database.brought.pgHba has no line admitting the postgres role's replication, and with standbys or read replicas (Patroni) the members copy the primary by it: without one no standby follows, and then no commit is acknowledged. Give one before the lines for every other role, for example \"host replication postgres 10.0.0.0/8 scram-sha-256\" (hostssl with tls.internal.enabled)" -}}
{{- end -}}
{{- toJson $rules -}}
{{- end -}}

{{/*
The brought database's pg_hba.conf when it runs alone: its own pod's
connections, as the image's initdb admits them, then the access rules.
Takes (dict "top" . "tls" bool).
*/}}
{{- define "meridian-runtime.databaseHbaFile" -}}
local all all trust
host all all 127.0.0.1/32 trust
host all all ::1/128 trust
local replication all trust
host replication all 127.0.0.1/32 trust
host replication all ::1/128 trust
{{- range (include "meridian-runtime.databaseAccess" (dict "top" .top "patroni" false "tls" .tls) | fromJsonArray) }}
{{ . }}
{{- end }}
{{- end -}}

{{/*
The brought database's record-read replicas (contract v30, stage C; the
resilience spec's sections 4, 5 and 11):
database.brought.readReplicas, 0 by default, or 1, the shape CI tests
(e2e-cluster-scaled). Asynchronous members under Patroni tagged nosync and
nofailover: never in the synchronous quorum, so a long record read neither
delays a commit nor is cancelled by replay, and never promoted. A store's
reader is pointed at one by the chart itself (meridian-runtime.readers),
or by its <store>.database.readExistingSecret; the
HA standbys serve no reads. Takes the chart.
*/}}
{{- define "meridian-runtime.databaseReadReplicas" -}}
{{- $n := index .Values.database.brought "readReplicas" | default 0 -}}
{{- if not (has (toString $n) (list "0" "1")) -}}
{{- fail (printf "database.brought.readReplicas is %v; it takes 0 (the record's reads from the primary) or 1 (an asynchronous replica outside the commit quorum, which a store's reader reads the record's past from by <store>.database.readExistingSecret), the shapes CI tests." $n) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{- define "meridian-runtime.brokerReplicas" -}}
{{- $n := include "meridian-runtime.byProfile" (dict "top" . "value" .Values.broker.replicas "tolerant" 1 "ha" 3) -}}
{{- if not (has (toString $n) (list "1" "3")) -}}
{{- fail (printf "broker.replicas is %v; it takes 1 or 3 (a NATS cluster keeping its majority when one server is lost), the shapes CI tests." $n) -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
The broker's own full health check, as its probes run it (step 3d): NATS's
/healthz on the pod's loopback, where its monitoring alone listens, which
answers 200 only once the server is current with its metadata leader. Bash's
own TCP, as the image carries no HTTP client.

With JetStream, also that the server is one of its metadata group's peers,
by the group as the server itself holds it (/raftz): the leader's peer set,
which never lists the server's own peer, so a member knows the size less
one others. /healthz alone does not say it: CI 43539633884 had a server
current with the leader, /healthz 200, that the leader had never added, so
the group was two and no stream at three could be placed (and, by the same
signature, CI 43955282180, for fifteen minutes). On NATS 2.14.10, `known`
is false only for the peer of a membership change not yet committed, and
the server's own listing holds members only.
A server that does not pass it within its startup probe's bound, or that
fails it past its liveness probe's once started, is started again: the same
pod name, so the same Raft peer, on the same volume, with the JetStream state
it kept, catching up from the others. A restart clears no state.
Takes the chart.
*/}}
{{- define "meridian-runtime.brokerHealthz" -}}
["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8222 && printf 'GET /healthz HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3 | grep -q ' 200 '
{{- if gt (int (include "meridian-runtime.jetstreamReplicas" .)) 0 -}}
{{- " " -}} && exec 4<>/dev/tcp/127.0.0.1/8222 && printf 'GET /raftz?group=_meta_ HTTP/1.0\\r\\n\\r\\n' >&4 && group=$(cat <&4) && size=$(sed -nE 's/^ *.size.: *([0-9]+).*/\\1/p' <<<\"$group\" | head -1) && [ -n \"$size\" ] && [ $(grep -cE 'known.: *true' <<<\"$group\") -eq $((size - 1)) ]
{{- end -}}
"]
{{- end -}}

{{- define "meridian-runtime.jetstreamReplicas" -}}
{{- $n := include "meridian-runtime.byProfile" (dict "top" . "value" (index (.Values.broker.jetstream | default dict) "replicas") "tolerant" 0 "ha" 3) -}}
{{- if not (has (toString $n) (list "0" "3")) -}}
{{- fail (printf "broker.jetstream.replicas is %v; it takes 0 (the analytics units asked again on a timeout) or 3 (their work queue kept on three servers)." $n) -}}
{{- end -}}
{{- if and (eq (toString $n) "3") (ne (include "meridian-runtime.brokerReplicas" .) "3") -}}
{{- fail "broker.jetstream.replicas is 3 and broker.replicas is not: a stream kept on three servers needs three. Set broker.replicas: 3, or broker.jetstream.replicas: 0." -}}
{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
The lake's write-ahead stream (contract v30, stage E; the resilience spec's
section 4): where JetStream runs at three -- the
`ha` profile -- a data plugin's sidecar puts its lake writes in the stream
first, and the lake's writer records them from it with the stream's
position. Nothing where it does not. Takes the chart.
*/}}
{{- define "meridian-runtime.writeAheadEnv" -}}
{{- if gt (int (include "meridian-runtime.jetstreamReplicas" .)) 0 }}
- name: MERIDIAN_LAKE_WRITE_AHEAD
  value: jetstream
{{- end }}
{{- end -}}

{{/*
The write-ahead stream's bounds, for the lake (lake.writeAhead.maxAge and
maxBytes; contract v30, stage E): where JetStream runs, each refused here
unless it is one the lake reads -- a whole number above 0 of s, m or h; of MB
or GB. Nothing where JetStream does not run. Takes the chart.
*/}}
{{- define "meridian-runtime.writeAheadBoundsEnv" -}}
{{- if gt (int (include "meridian-runtime.jetstreamReplicas" .)) 0 }}
{{- $w := .Values.lake.writeAhead | default dict }}
{{- $age := toString ($w.maxAge | default "10m") }}
{{- if not (regexMatch "^[1-9][0-9]*(s|m|h)$" $age) }}
{{- fail (printf "lake.writeAhead.maxAge is %v; a whole number above 0 of seconds, minutes or hours, as 30s, 10m or 1h: how long the lake's write-ahead stream holds a write, whether or not the lake has recorded it" $age) }}
{{- end }}
- name: MERIDIAN_LAKE_WRITE_AHEAD_MAX_AGE
  value: {{ $age | quote }}
- name: MERIDIAN_LAKE_WRITE_AHEAD_MAX_BYTES
  value: {{ printf "%dMB" (int (include "meridian-runtime.writeAheadMiB" .)) | quote }}
{{- end }}
{{- end -}}

{{/*
lake.writeAhead.maxBytes in MB, refused unless it is a whole number above 0
of MB or GB, and at least 16 times the broker's largest message
(broker.limits.maxPayload): a stream with less room than one write is at
its bound for that write, and one of a few writes is full at once. Takes the
chart.
*/}}
{{- define "meridian-runtime.writeAheadMiB" -}}
{{- $w := .Values.lake.writeAhead | default dict }}
{{- $bytes := toString ($w.maxBytes | default "256MB") }}
{{- if not (regexMatch "^[1-9][0-9]*(MB|GB)$" $bytes) }}
{{- fail (printf "lake.writeAhead.maxBytes is %v; a whole number above 0 of MB or GB, as 256MB: how much the lake's write-ahead stream holds before it refuses a write" $bytes) }}
{{- end }}
{{- $mib := int (regexFind "^[0-9]+" $bytes) }}
{{- if hasSuffix "GB" $bytes }}{{ $mib = mul $mib 1024 }}{{ end }}
{{- /* The broker's configuration refuses a maxPayload it does not read. */}}
{{- $payload := toString ((.Values.broker.limits | default dict).maxPayload | default "1MB") }}
{{- if regexMatch "^[1-9][0-9]*(KB|MB|GB)?$" $payload }}
{{- $largest := int (regexFind "^[0-9]+" $payload) }}
{{- if hasSuffix "KB" $payload }}{{ $largest = mul $largest 1024 }}{{ end }}
{{- if hasSuffix "MB" $payload }}{{ $largest = mul $largest 1048576 }}{{ end }}
{{- if hasSuffix "GB" $payload }}{{ $largest = mul $largest 1073741824 }}{{ end }}
{{- if lt (mul $mib 1048576) (mul 16 $largest) }}
{{- fail (printf "lake.writeAhead.maxBytes is %v; at least 16 times broker.limits.maxPayload (%v), the broker's largest message: the lake's write-ahead stream refuses a write it has no room for" $bytes $payload) }}
{{- end }}
{{- end }}
{{- $mib }}
{{- end -}}

{{/*
Each broker server's JetStream file store (max_file_store), where JetStream
runs: the lake's write-ahead stream at its maxBytes, the analytics units'
queue's 48 MB, and 64 MB for JetStream's own state -- at least the 256 MB it
was before the stream. broker.jetstream.size is the volume that holds it.
Takes the chart.
*/}}
{{- define "meridian-runtime.jetstreamFileStore" -}}
{{- $mb := max (add (int (include "meridian-runtime.writeAheadMiB" .)) 48 64) 256 -}}
{{- $size := toString ((.Values.broker.jetstream | default dict).size | default "1Gi") -}}
{{- if regexMatch "^[1-9][0-9]*(Mi|Gi)$" $size -}}
{{- $volume := int (regexFind "^[0-9]+" $size) -}}
{{- if hasSuffix "Gi" $size }}{{ $volume = mul $volume 1024 }}{{ end -}}
{{- if gt $mb $volume -}}
{{- fail (printf "broker.jetstream.size is %s, and JetStream's store needs %dMB of it: lake.writeAhead.maxBytes, the analytics units' 48MB and 64MB of JetStream's own. Grow broker.jetstream.size or lower lake.writeAhead.maxBytes." $size $mb) -}}
{{- end -}}
{{- end -}}
{{- printf "%dMB" $mb -}}
{{- end -}}

{{/* A stateless set's copies: 1 or 2 by the profile, at least 1. Takes a dict: top, value. */}}
{{- define "meridian-runtime.copies" -}}
{{- $n := include "meridian-runtime.byProfile" (dict "top" .top "value" .value "tolerant" 1 "ha" 2) -}}
{{- if lt (int $n) 0 -}}{{- fail (printf "%s is %v; a count is never below 0" .what $n) -}}{{- end -}}
{{- $n -}}
{{- end -}}

{{/*
One writer per ordering domain. The lake, the book, the
instrument store, the street store and the conductor's configuration store
each order their changes in one sequence per partition, taken under a lock
by the one process that writes it, and the launcher launches as one. A second
replica is a second writer over the same partitions, so a component's
replicaCount is at most 1, and above it nothing renders: a copy is added by
the value that adds one in its mode (step 3b, spec/a-deployment-scales-out-
and-fails-over-by-configuration section 1), `<component>.standby`.
*/}}
{{- define "meridian-runtime.oneWriter" -}}
{{- $count := 1 -}}
{{- if hasKey .values "replicaCount" -}}{{- $count = .values.replicaCount -}}{{- end -}}
{{- if gt (int $count) 1 -}}
{{- fail (printf "%s.replicaCount is %v; it takes 0 or 1. The %s writes as one member: a second replica is a second writer over the same partitions, which corrupts the order its change log keeps. Add a warm standby with %s.standby: 1, which takes over when the writer's lease lapses, and the old writer is fenced off." .component $count .what .component) -}}
{{- end -}}
{{- $_ := include "meridian-runtime.standbys" . -}}
{{- end -}}

{{/*
A component's standbys (step 3b; spec section 1, plan 5c): 0, the tolerant
default, or 1, a warm standby holding no lease that takes the writer's over
when it lapses. More are refused: a count CI does not test is not offered
(requirement 1). Takes a dict: component, values.
*/}}
{{- define "meridian-runtime.standbys" -}}
{{- $standby := include "meridian-runtime.byProfile" (dict "top" .top "value" (index .values "standby") "tolerant" 0 "ha" 1) -}}
{{- if not (regexMatch "^[01]$" (toString $standby)) -}}
{{- fail (printf "%s.standby is %v; it takes 0 or 1: one warm standby per writer, which CI tests (e2e-cluster-failover). Readers come with their own value." .component $standby) -}}
{{- end -}}
{{- $standby -}}
{{- end -}}

{{/*
A store's writer groups (step 3d; the resilience spec's sections 6.1, 6.3
and 6.7; `lake.writerGroups`, `bor.writerGroups`, approved by 1057): 1, the
default, one writer over every partition, as ever. Above it each group owns
a share of the store's partitions by rendezvous hashing -- the lake's
datasets, the book's partitions, `control` always group 0's -- and every
group past the first is a writer Deployment of its own,
`<release>-<store>-group-<g>`, with its own Lease and
standby (`<store>.standby` counts per group); every member serves the
store's public writes and hands each to the group owning it. With the
lake's write-ahead stream on (ha), each group's writer reads the stream
with its own position and commits its own datasets' writes (stage H). Zero
is refused, and more than 64. Takes a dict: top, component, values.
*/}}
{{/*
The book's partitions (step 3d; the resilience spec's section 6.3;
`bor.partitions`, MERIDIAN_BOR_PARTITIONS): 1, the default,
P0 alone; 1 to 64.
*/}}
{{- /* A move's bounds (step 3d; section 6.8; MERIDIAN_MOVES_HOLD_SECONDS and
MERIDIAN_MOVES_SWITCH_SECONDS): the lake's and the
book's members each told both. A switch shorter than its hold could never
drain the writes it held, so it is refused. */ -}}
{{- define "meridian-runtime.movesEnv" -}}
{{- $hold := .Values.moves.holdSeconds -}}
{{- $switch := .Values.moves.switchSeconds -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $hold)) -}}
{{- fail (printf "moves.holdSeconds is %v; a whole number of seconds from 1 (5, the default)" $hold) -}}
{{- end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $switch)) -}}
{{- fail (printf "moves.switchSeconds is %v; a whole number of seconds from 1 (30, the default)" $switch) -}}
{{- end -}}
{{- if lt (int $switch) (int $hold) -}}
{{- fail (printf "moves.switchSeconds is %v and moves.holdSeconds %v; a switch is at least as long as its hold" $switch $hold) -}}
{{- end }}
- name: MERIDIAN_MOVES_HOLD_SECONDS
  value: {{ int $hold | quote }}
- name: MERIDIAN_MOVES_SWITCH_SECONDS
  value: {{ int $switch | quote }}
{{- end -}}

{{- define "meridian-runtime.borPartitions" -}}
{{- $partitions := .Values.bor.partitions -}}
{{- if kindIs "invalid" $partitions -}}
{{- $partitions = 1 -}}
{{- end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $partitions)) -}}
{{- fail (printf "bor.partitions is %v; a whole number of partitions from 1 (P0 alone, the default)" $partitions) -}}
{{- end -}}
{{- if gt (int $partitions) 64 -}}
{{- fail (printf "bor.partitions is %v; at most 64" $partitions) -}}
{{- end -}}
{{- int $partitions -}}
{{- end -}}

{{- define "meridian-runtime.writerGroups" -}}
{{- $groups := 1 -}}
{{- if hasKey .values "writerGroups" -}}{{- $groups = index .values "writerGroups" -}}{{- end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $groups)) -}}
{{- fail (printf "%s.writerGroups is %v; a whole number of writer groups from 1, each owning a share of the %s's partitions (1, the default, for one writer over all)" .component $groups .component) -}}
{{- end -}}
{{- if gt (int $groups) 64 -}}
{{- fail (printf "%s.writerGroups is %v; at most 64" .component $groups) -}}
{{- end -}}
{{- $most := int (include "meridian-runtime.maxWriterGroups" .) -}}
{{- if gt (int $groups) $most -}}
{{- fail (printf "%s.writerGroups is %v and %s.maxWriterGroups %d; at most %d. Raise %s.maxWriterGroups to %v first: the database's connections are counted at it, so raising it restarts the database once, and a count within it never does." .component $groups .component $most $most .component $groups) -}}
{{- end -}}
{{- int $groups -}}
{{- end -}}

{{/*
The most writer groups a store allows (`lake.maxWriterGroups`,
`bor.maxWriterGroups`): 2 by default, 1 to 64. The
database's connections are counted at it (databaseConnections), so
`<store>.writerGroups` changed within it never changes max_connections nor
the database's pods and never restarts the database; raising it does, once.
A count above it is refused. Takes a dict: top, component, values.
*/}}
{{- define "meridian-runtime.maxWriterGroups" -}}
{{- $most := 2 -}}
{{- if hasKey .values "maxWriterGroups" -}}{{- $most = index .values "maxWriterGroups" -}}{{- end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $most)) -}}
{{- fail (printf "%s.maxWriterGroups is %v; a whole number of writer groups from 1, the most %s.writerGroups may be (2, the default), its database's connections counted at it" .component $most .component) -}}
{{- end -}}
{{- if gt (int $most) 64 -}}
{{- fail (printf "%s.maxWriterGroups is %v; at most 64" .component $most) -}}
{{- end -}}
{{- int $most -}}
{{- end -}}

{{/*
What a store runs at now, as JSON: its writer groups and its databases, and
whether its writer reads the lake's write-ahead stream (`streaming`) and
takes a lease (`leased`), as an ha member does. Read live from its group-0
writer Deployment (MERIDIAN_WRITER_GROUPS and MERIDIAN_<STORE>_DATABASES,
each said only above 1; MERIDIAN_LAKE_WRITE_AHEAD; MERIDIAN_LEASE_NAME), so
it holds for `meridian upgrade-deployment` and `helm upgrade` alike. One
group on one database where nothing can be read: an install, `helm
template`, a client dry run. Takes a dict: top, component.
*/}}
{{- define "meridian-runtime.runningCounts" -}}
{{- $live := lookup "apps/v1" "Deployment" .top.Release.Namespace (printf "%s-%s" (include "meridian-runtime.fullname" .top) .component) -}}
{{- $databases := printf "MERIDIAN_%s_DATABASES" (upper .component) -}}
{{- $running := dict "groups" 1 "databases" 1 "streaming" false "leased" false -}}
{{- range (dig "spec" "template" "spec" "containers" (list) (default (dict) $live)) -}}
{{- range (.env | default list) -}}
{{- if eq .name "MERIDIAN_WRITER_GROUPS" -}}{{- $_ := set $running "groups" (int .value) -}}{{- end -}}
{{- if eq .name $databases -}}{{- $_ := set $running "databases" (int .value) -}}{{- end -}}
{{- if eq .name "MERIDIAN_LAKE_WRITE_AHEAD" -}}{{- $_ := set $running "streaming" true -}}{{- end -}}
{{- if eq .name "MERIDIAN_LEASE_NAME" -}}{{- $_ := set $running "leased" true -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $running -}}
{{- end -}}

{{/*
Refuses an upgrade that lowers a count a store can't lower yet, before
anything changes, saying why. A raise and an unchanged count are never
refused.

- Its writer groups or its databases, in any profile, where it runs more
  than one database.
- Its writer groups in ha. The book's in the ha profile, or where the
  running book is ha (it takes a lease), so ha moved to tolerant and lowered
  in one upgrade is refused too (review c5s, L5). The lake's wherever its
  write-ahead stream is on before or after the upgrade: the ha profile,
  JetStream at three in tolerant, or a running writer that reads the stream.

Takes a dict: component; running (runningCounts); asked, a dict of groups
and databases; ha and streamed, of what is asked.
*/}}
{{- /* INTERIM(v32): lowering a store's writer groups or databases is refused where it runs several databases, since a writer still stopping could go on writing data another group took over; only the chart refuses it, from the running Deployment, so counts lowered by an apply that reads no cluster (helm template, GitOps), by a rollback, or by a first upgrade onto the ownership record applied so, are not refused and silently leave two writers on one item, until rows part 6 refuses a lowering while a going group holds data */}}
{{- define "meridian-runtime.countsNotLowered" -}}
{{- $store := .component -}}
{{- $called := ternary "lake" "book" (eq $store "lake") -}}
{{- $groups := int .asked.groups -}}
{{- $databases := int .asked.databases -}}
{{- $running := int .running.groups -}}
{{- $on := int .running.databases -}}
{{- if and (gt $on 1) (or (lt $groups $running) (lt $databases $on)) -}}
{{- fail (printf "%s.writerGroups is %d and %s.databases %d, but this deployment's %s runs %d writer groups on %d databases. With more than one database, this release can raise either count but can't lower them yet: a writer still stopping could go on writing data another group took over, and what a database taken away holds would not be served. Keep %s.writerGroups at %d or more and %s.databases at %d or more. Nothing was changed." $store $groups $store $databases $called $running $on $store $running $store $on) -}}
{{- end -}}
{{- if lt $groups $running -}}
{{- if eq $store "lake" -}}
{{- if or .ha .streamed .running.streaming -}}
{{- fail (printf "lake.writerGroups is %d, but this deployment's lake runs %d writer groups. In the ha profile, this release can raise the lake's writer groups but can't lower them yet: a group taken away could leave writes it had acknowledged unrecorded. Keep lake.writerGroups at %d or more. Nothing was changed." $groups $running $running) -}}
{{- end -}}
{{- else if or .ha .running.leased -}}
{{- fail (printf "bor.writerGroups is %d, but this deployment's book runs %d writer groups. In the ha profile, this release can raise the book's writer groups but can't lower them yet. Keep bor.writerGroups at %d or more. Nothing was changed." $groups $running $running) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
countsNotLowered of what a store runs now and what this render asks. Takes
a dict: top, component, values.
*/}}
{{- define "meridian-runtime.storeCountsNotLowered" -}}
{{- $running := include "meridian-runtime.runningCounts" . | fromJson -}}
{{- $asked := dict "groups" (int (include "meridian-runtime.writerGroups" .)) "databases" (int (include "meridian-runtime.storeDatabases" .)) -}}
{{- $ha := eq (include "meridian-runtime.profile" .top) "ha" -}}
{{- $streamed := gt (int (include "meridian-runtime.jetstreamReplicas" .top)) 0 -}}
{{- include "meridian-runtime.countsNotLowered" (dict "component" .component "running" $running "asked" $asked "ha" $ha "streamed" $streamed) -}}
{{- end -}}

{{/*
The book's pods that still run one partition, as a JSON list of names: its
running Deployment where it says so, and each pod of its writers, groups and
readers, one terminating included, since it writes until it exits though the
Deployment no longer counts it. A pod that says no count runs one; one that
has ended (Succeeded, Failed) writes nothing. Takes a dict: instance;
deployment and pods, each as `lookup` answers it, empty where nothing can
be read.
*/}}
{{- define "meridian-runtime.bookOnOnePartition" -}}
{{- $found := list -}}
{{- $pods := list -}}
{{- with .deployment -}}
{{- $pods = append $pods (dict "name" (printf "Deployment %s" .metadata.name) "spec" .spec.template.spec) -}}
{{- end -}}
{{- range (dig "items" (list) (.pods | default dict)) -}}
{{- $labels := .metadata.labels | default dict -}}
{{- $ours := and (eq (index $labels "app.kubernetes.io/instance" | default "") $.instance) (regexMatch "^bor(-group-[0-9]+|-reader)?$" (index $labels "meridian.dev/component" | default "")) -}}
{{- if and $ours (not (has (dig "status" "phase" "" .) (list "Succeeded" "Failed"))) -}}
{{- $pods = append $pods (dict "name" (printf "pod %s" .metadata.name) "spec" .spec) -}}
{{- end -}}
{{- end -}}
{{- range $pod := $pods -}}
{{- $partitions := 1 -}}
{{- range $pod.spec.containers -}}
{{- range (.env | default list) -}}
{{- if eq .name "MERIDIAN_BOR_PARTITIONS" -}}{{- $partitions = int .value -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- if eq $partitions 1 -}}{{- $found = append $found $pod.name -}}{{- end -}}
{{- end -}}
{{- toJson $found -}}
{{- end -}}

{{/*
Refuses a database added to the book while any of it still runs one
partition: that writer opens a new account in P0 while a member of the new
database places it by its key, and the account has two books. Refuses every
render of a book that runs one partition on several databases already, since
raising its partitions does the same. Takes a dict:
running and asked, the book's databases; instance, deployment and pods
(bookOnOnePartition).
*/}}
{{- /* INTERIM(v32): a book leaving one partition while a database is added can open one account in two partitions where the chart's refusal read no cluster, or the old writer's node was frozen; several databases on one partition are refused at every render, and a book that runs so already, of an unreleased build, is stuck: its partitions raised and its databases lowered are both refused, and only a fresh install ends it; all ended by PR 2's shape change (rows part 7) */}}
{{- define "meridian-runtime.databaseNotAddedOnOnePartition" -}}
{{- if or (gt (int .asked) (int .running)) (gt (int .running) 1) -}}
{{- with (include "meridian-runtime.bookOnOnePartition" . | fromJsonArray) -}}
{{- if gt (int $.running) 1 -}}
{{- fail (printf "This deployment's book runs one partition on %d databases (%s). Raising bor.partitions there could open one account in two partitions, and its databases can't be lowered: no upgrade of this book is taken. Install it fresh, with bor.partitions at 2 or more. Nothing was changed." (int $.running) (join ", " .)) -}}
{{- end -}}
{{- fail (printf "bor.databases is %d, but this deployment's book runs on %d and still runs one partition (%s). A database added now could open one account in two partitions. Raise bor.partitions with bor.databases at %d, wait for that roll to end and its old pods to go, then set bor.databases to %d. Nothing was changed." (int $.asked) (int $.running) (join ", " .) (int $.running) (int $.asked)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuses several databases for a book of one partition, at every render, an
install's too: the databases past the first would hold nothing, and raising
the partitions there later could open one account in two. Takes a dict:
databases, partitions.
*/}}
{{- define "meridian-runtime.databasesNeedPartitions" -}}
{{- if and (gt (int .databases) 1) (eq (int .partitions) 1) -}}
{{- fail (printf "bor.databases is %d and bor.partitions 1: with one partition, a second database would hold nothing, and raising the partitions later could open one account in two. Set bor.partitions to 2 or more; on a book that runs one partition, raise it first with bor.databases at 1, wait for that roll to end, then add the database. Nothing was changed." (int .databases)) -}}
{{- end -}}
{{- end -}}

{{/*
databaseNotAddedOnOnePartition of what this render asks and what the book
runs now, its pods listed only where a database is added, and then
databasesNeedPartitions of what it asks. Read with the login that installs,
as every lookup here. Takes the chart's top.
*/}}
{{- define "meridian-runtime.bookDatabaseNotAddedEarly" -}}
{{- $running := (include "meridian-runtime.runningCounts" (dict "top" . "component" "bor") | fromJson).databases | int -}}
{{- $asked := int (include "meridian-runtime.storeDatabases" (dict "top" . "component" "bor" "values" .Values.bor)) -}}
{{- if or (gt $asked $running) (gt $running 1) -}}
{{- $deployment := lookup "apps/v1" "Deployment" .Release.Namespace (printf "%s-bor" (include "meridian-runtime.fullname" .)) -}}
{{- $pods := dict -}}
{{- if gt $asked $running -}}{{- $pods = lookup "v1" "Pod" .Release.Namespace "" -}}{{- end -}}
{{- include "meridian-runtime.databaseNotAddedOnOnePartition" (dict "running" $running "asked" $asked "instance" .Release.Name "deployment" $deployment "pods" $pods) -}}
{{- end -}}
{{- include "meridian-runtime.databasesNeedPartitions" (dict "databases" $asked "partitions" (include "meridian-runtime.borPartitions" .)) -}}
{{- end -}}

{{/*
Each writer group past the first of a store (step 3d): group 0's writer
Deployment as `rendered`, made again as `<release>-<store>-group-<g>` --
its name, its component label (so its writer and its standby repel each
other alone), its group in MERIDIAN_WRITER_GROUP and its own Lease -- and
its PodDisruptionBudget. Nothing with one group. Takes a dict: top,
component, values, rendered.
*/}}
{{- define "meridian-runtime.writerGroupDeployments" -}}
{{- $groups := int (include "meridian-runtime.writerGroups" .) -}}
{{- $count := 1 -}}
{{- if hasKey .values "replicaCount" -}}{{- $count = .values.replicaCount -}}{{- end -}}
{{- if and (gt $groups 1) (gt (int $count) 0) }}
{{- range $group := untilStep 1 $groups 1 }}
{{- $component := printf "%s-group-%d" $.component $group -}}
{{- $out := $.rendered -}}
{{- $out = regexReplaceAll "(?m)^  name: (\\S+)$" $out (printf "  name: ${1}-group-%d" $group) -}}
{{- $out = regexReplaceAll (printf "(?m)^(\\s+)meridian.dev/component: %s$" $.component) $out (printf "${1}meridian.dev/component: %s" $component) -}}
{{- $out = regexReplaceAll "(?m)^(\\s+- name: MERIDIAN_WRITER_GROUP\\n\\s+value: )\"0\"$" $out (printf "${1}\"%d\"" $group) -}}
{{- $out = regexReplaceAll "(?m)^(\\s+- name: MERIDIAN_LEASE_NAME\\n\\s+value: )\"(\\S+)\"$" $out (printf "${1}\"${2}-group-%d\"" $group) }}
---
{{ $out }}
{{ include "meridian-runtime.memberBudget" (dict "top" $.top "component" $component "values" $.values) }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
"true" when a component runs a standby, so its members take a lease
(coordination.k8s.io/v1, in the release's namespace) to say which writes.
Takes a dict: component, values.
*/}}
{{- define "meridian-runtime.leased" -}}
{{- if eq (include "meridian-runtime.standbys" .) "1" -}}true{{- end -}}
{{- end -}}

{{/*
How many members a component runs: none where its replicaCount is 0, else
its writer and its standby. Takes a dict: component, values.
*/}}
{{- define "meridian-runtime.memberCount" -}}
{{- $count := 1 -}}
{{- if hasKey .values "replicaCount" -}}{{- $count = .values.replicaCount -}}{{- end -}}
{{- if eq (int $count) 0 -}}0{{- else -}}{{ add 1 (include "meridian-runtime.standbys" .) }}{{- end -}}
{{- end -}}

{{/*
A member set's rollout. With a standby, a new member may start beside the
writer: it waits as a standby, the writer hands its lease over as it stops,
and the epoch fences anything it began. With none, the one writer stops
before the new one starts, wherever the component takes a seat: beside it one
would take the seat, and each then step down and start again in turn
(tools/chart_no_surge.py). The launcher alone takes this only where leased.
Takes a dict: component, values.
*/}}
{{- define "meridian-runtime.memberStrategy" -}}
strategy:
  type: RollingUpdate
  rollingUpdate:
{{- if include "meridian-runtime.leased" . }}
    maxSurge: 1
    maxUnavailable: 0
{{- else }}
    maxSurge: 0
    maxUnavailable: 1
{{- end }}
{{- end -}}

{{/*
The leases' timing (contract v30, stage C; the resilience spec's section 2):
Patroni's rule, `loop_wait + 2 x retry_timeout <=
ttl`. Each renewal gives up within leases.renewSeconds, so a lease that
lasts three renewals outlives one slow answer and a retry; one shorter is
refused, naming both.
*/}}
{{- define "meridian-runtime.leaseTiming" -}}
{{- $renew := int .Values.leases.renewSeconds -}}
{{- $lasts := int .Values.leases.durationSeconds -}}
{{- if lt $renew 1 -}}
{{- fail (printf "leases.renewSeconds is %v; a whole number of seconds above 0: how often a writer renews its lease, each renewal giving up within it" .Values.leases.renewSeconds) -}}
{{- end -}}
{{- if lt $lasts (mul 3 $renew) -}}
{{- fail (printf "leases.durationSeconds is %v and leases.renewSeconds %v: a lease lasts at least three renewals (%d s here), so a writer whose renewal answered slowly once is never taken over while it still renews (Patroni's loop_wait + 2 x retry_timeout <= ttl). Raise leases.durationSeconds, or lower leases.renewSeconds." .Values.leases.durationSeconds .Values.leases.renewSeconds (mul 3 $renew)) -}}
{{- end -}}
{{- end -}}

{{/*
What a member is told of itself (step 3b): its pod's name, its zone where
the cluster labels it, and with a standby its lease, the lease's timing
(leases.renewSeconds, leases.durationSeconds) and the lag under which a
reader is ready (`<component>.readyLagMs`); a standby reports its lag and is
not judged by it. Takes a dict: top, component, values.
*/}}
{{- define "meridian-runtime.memberEnv" -}}
{{- include "meridian-runtime.leaseTiming" .top -}}
- name: MERIDIAN_POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: MERIDIAN_ZONE
  valueFrom:
    fieldRef:
      fieldPath: metadata.labels['topology.kubernetes.io/zone']
{{- /* How often its writer re-reads its record (step 3b, integrity at rest):
       `<store>.scrub.intervalDays`, 7 by default, Ceph's deep scrub; 0 for
       never. */}}
- name: MERIDIAN_SCRUB_INTERVAL_DAYS
  value: {{ dig "scrub" "intervalDays" 7 .values | toString | quote }}
{{- /* Its writer group and the store's count (step 3d; approved
       2026-11-12): said only with several groups, group 0's here, each
       other's where writerGroupDeployments makes it. */}}
{{- if has .component (list "lake" "bor") }}
{{- $groups := int (include "meridian-runtime.writerGroups" .) }}
{{- if gt $groups 1 }}
- name: MERIDIAN_WRITER_GROUP
  value: "0"
- name: MERIDIAN_WRITER_GROUPS
  value: {{ $groups | quote }}
{{- end }}
{{- end }}
{{- /* The book's count of writer groups, to the lake: its control writer asks
       each to raise a plugin shard's epoch
       before it answers a take. Said only with several. */}}
{{- if eq .component "lake" }}
{{- $bookGroups := int (include "meridian-runtime.writerGroups" (dict "top" .top "component" "bor" "values" .top.Values.bor)) }}
{{- if gt $bookGroups 1 }}
- name: MERIDIAN_BOR_WRITER_GROUPS
  value: {{ $bookGroups | quote }}
{{- end }}
{{- end }}
{{- if include "meridian-runtime.leased" . }}
- name: MERIDIAN_LEASE_NAME
  value: {{ printf "%s-%s" (include "meridian-runtime.fullname" .top) .component | quote }}
- name: MERIDIAN_LEASE_RENEW_SECONDS
  value: {{ .top.Values.leases.renewSeconds | quote }}
- name: MERIDIAN_LEASE_DURATION_SECONDS
  value: {{ .top.Values.leases.durationSeconds | quote }}
- name: MERIDIAN_READY_LAG_MS
  value: {{ index .values "readyLagMs" | default 5000 | quote }}
{{- /* A store with a lease looks at the control database's timeline
       before it takes its seat, and raises the generation through the
       floor (the restore orchestrator 5.2; M2 6.4): the floor's ConfigMap,
       by name, its account bound to the floor. Its deployment's ID is
       MERIDIAN_DEPLOYMENT_ID, said already. A store with no lease runs
       under no account of its own and is told no floor: it waits for the
       conductor's raise (DL 2026-12-21, condition 4).
       tools/check_kubernetes_rights.py holds every container to the rule
       both ways: told the floor, bound; bound, told. */}}
{{- if has .component (list "lake" "bor" "instrument" "street") }}
- name: MERIDIAN_GENERATION_FLOOR_CONFIG_MAP
  value: {{ printf "%s-generation-floor" (include "meridian-runtime.fullname" .top) | quote }}
{{- end }}
{{- end }}
{{- /* The conductor raises for every new control timeline, in every
       profile, leased or not (DL 2026-12-21, condition 5): told the floor,
       its own account always bound to it. */}}
{{- if eq .component "conductor" }}
- name: MERIDIAN_GENERATION_FLOOR_CONFIG_MAP
  value: {{ printf "%s-generation-floor" (include "meridian-runtime.fullname" .top) | quote }}
{{- end }}
{{- end -}}

{{/*
Where a member's pod may run (step 3b; spec section 2, plan 5a). Every
component tolerates a node not ready or unreachable for 30 s, not
Kubernetes' 300 (question 22), in both configurations. A member set of two
spreads over nodes (and zones, where `zones` names them), the writer and
its standby repelling each other, and runs under the members' service
account, whose one right is its Leases. Takes a dict: top, component,
values, and `account` where the component has a service account of its own
that holds the lease right too.
*/}}
{{- define "meridian-runtime.memberPlacement" -}}
{{- $leased := include "meridian-runtime.leased" . -}}
{{- if not .account }}
{{- /* Said either way (step 3b part 3, found by e2e-cluster-reconfigure):
       a pod template that once named the members' account keeps it when
       the name is merely left out -- the API server's deprecated
       serviceAccount field stays -- and a member set turned down to one
       then named an account the chart had removed, and no pod was made. */}}
serviceAccountName: {{ if $leased }}{{ include "meridian-runtime.fullname" .top }}-member{{ else }}default{{ end }}
{{- end }}
{{- with .top.Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{ include "meridian-runtime.nodeTolerations" .top }}
{{- if .top.Values.affinity }}
affinity:
  {{- toYaml .top.Values.affinity | nindent 2 }}
{{- else if or $leased .top.Values.zones }}
affinity:
  {{- if .top.Values.zones }}
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            - key: topology.kubernetes.io/zone
              operator: In
              values:
                {{- toYaml .top.Values.zones | nindent 16 }}
  {{- end }}
  {{- if $leased }}
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels:
              app.kubernetes.io/instance: {{ .top.Release.Name }}
              meridian.dev/component: {{ .component }}
  {{- end }}
{{- end }}
{{- if $leased }}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: DoNotSchedule
    labelSelector:
      matchLabels:
        app.kubernetes.io/instance: {{ .top.Release.Name }}
        meridian.dev/component: {{ .component }}
    {{- include "meridian-runtime.spreadPerRevision" . | nindent 4 }}
  {{- if .top.Values.zones }}
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: DoNotSchedule
    labelSelector:
      matchLabels:
        app.kubernetes.io/instance: {{ .top.Release.Name }}
        meridian.dev/component: {{ .component }}
    {{- include "meridian-runtime.spreadPerRevision" . | nindent 4 }}
  {{- end }}
{{- end }}
{{- end -}}

{{/*
A required spread counts its own revision's pods alone (found by CI run
44343480916, where the book's writer and standby ran on one node and one
zone). A spread is judged only as a pod is scheduled, over every pod its
selector matches, the revision being rolled away included. A rollout's
last new pod, scheduled while the old pod it replaces still counted, found
one pod on every node -- the old revision's two and the new revision's
first -- so any node passed, the new first's own among them; the old pods
then stopped and left the set's two members together. Kubernetes' answer is
`matchLabelKeys` on the Deployment's `pod-template-hash`: the spread then
holds among the pods of one revision, which are the pods left when its
rollout ends. A StatefulSet's pods carry no such label and the key is
ignored for them; they are replaced in place, never beside the old.
*/}}
{{- define "meridian-runtime.spreadPerRevision" -}}
matchLabelKeys:
  - pod-template-hash
{{- end -}}

{{/*
The node tolerations every stateless component carries (step 3b; spec
section 2, question 22): a pod on a node not ready or unreachable is moved
after 30 s, not Kubernetes' 300, in both configurations; and the chart's own
`tolerations` after them. The brought database is not stateless and keeps
Kubernetes' own: it waits for its node, never force-deleted. Takes the chart.
*/}}
{{- define "meridian-runtime.nodeTolerations" -}}
tolerations:
  - key: node.kubernetes.io/not-ready
    operator: Exists
    effect: NoExecute
    tolerationSeconds: 30
  - key: node.kubernetes.io/unreachable
    operator: Exists
    effect: NoExecute
    tolerationSeconds: 30
  {{- with .Values.tolerations }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end -}}

{{/*
A member set's PodDisruptionBudget (step 3b, plan 5a): with a standby, a
drain never takes the writer and its standby together. Takes a dict: top,
component, values.
*/}}
{{- define "meridian-runtime.memberBudget" -}}
{{- if include "meridian-runtime.leased" . }}
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: {{ include "meridian-runtime.fullname" .top }}-{{ .component }}
  labels:
    meridian.dev/component: {{ .component }}
    {{- include "meridian-runtime.labels" .top | nindent 4 }}
spec:
  minAvailable: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ include "meridian-runtime.name" .top }}
      app.kubernetes.io/instance: {{ .top.Release.Name }}
      meridian.dev/component: {{ .component }}
{{- end }}
{{- end -}}

{{/*
A set of several copies' spread (step 3b, plan 5a): over nodes, and over
zones where `zones` names them, each copy kept from the others where it can
be; for the stateless sets (the dashboard, analytics) and the broker's and
the brought database's members. Placed under a pod's spec. Takes a dict:
top, component.
*/}}
{{- define "meridian-runtime.spread" -}}
{{- if .top.Values.affinity }}
affinity:
  {{- toYaml .top.Values.affinity | nindent 2 }}
{{- else }}
affinity:
  {{- if .top.Values.zones }}
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            - key: topology.kubernetes.io/zone
              operator: In
              values:
                {{- toYaml .top.Values.zones | nindent 16 }}
  {{- end }}
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels:
              app.kubernetes.io/instance: {{ .top.Release.Name }}
              meridian.dev/component: {{ .component }}
{{- end }}
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        app.kubernetes.io/instance: {{ .top.Release.Name }}
        meridian.dev/component: {{ .component }}
  {{- if .top.Values.zones }}
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: DoNotSchedule
    labelSelector:
      matchLabels:
        app.kubernetes.io/instance: {{ .top.Release.Name }}
        meridian.dev/component: {{ .component }}
    {{- include "meridian-runtime.spreadPerRevision" . | nindent 4 }}
  {{- end }}
{{- end -}}

{{/*
A set of several copies' PodDisruptionBudget: a drain never takes more than
`unavailable` of them at once (one of two copies, one of three broker or
database members). Takes a dict: top, component, unavailable.
*/}}
{{- define "meridian-runtime.budget" -}}
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: {{ include "meridian-runtime.fullname" .top }}-{{ .component }}
  labels:
    meridian.dev/component: {{ .component }}
    {{- include "meridian-runtime.labels" .top | nindent 4 }}
spec:
  maxUnavailable: {{ .unavailable | default 1 }}
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ include "meridian-runtime.name" .top }}
      app.kubernetes.io/instance: {{ .top.Release.Name }}
      meridian.dev/component: {{ .component }}
{{- end -}}

{{/*
The Secret holding the runtime's Postgres URL.

A name the administrator gives, or one this chart makes and leaves empty for
the first-run wizard to fill. It was once required, which a fresh install
cannot satisfy: nobody has been through the wizard yet, and the wizard is what
learns the database (spec/installation-and-first-run, requirement 6).
*/}}
{{- define "meridian-runtime.migrateKey" -}}
{{- /*
  Which key in the database Secret migrates with.

  A deployment configured by its wizard holds both logins in one Secret: `url`
  is the serving role, which may not create a table, and `migrate-url` is the
  one that may. Reading `url` here migrates as the role that cannot, which is
  a permission error three layers down from the thing that chose it -- found
  on a cluster on 2026-09-22, as "permission denied for schema public".

  An administrator who named their own Secret keeps naming their own keys.
*/ -}}
{{- if .Values.migrate.key -}}
{{- .Values.migrate.key -}}
{{- else if .Values.database.existingSecret -}}
{{- .Values.database.key -}}
{{- else -}}
migrate-url
{{- end -}}
{{- end -}}

{{- define "meridian-runtime.generatedKey" -}}
{{- /*
  Whether this deployment makes its own key.

  Generating is the default, because it is how an install gets a key with
  nobody handling one. A named secret wins: an administrator who has a key
  already is not asking for a second, and the two are not a contradiction to
  refuse but a preference to honour.
*/ -}}
{{- if .Values.key.existingSecret -}}
{{- else -}}
{{- .Values.key.generate -}}
{{- end -}}
{{- end -}}

{{- define "meridian-runtime.brokerSecret" -}}
{{- /*
  Where a component reads its own broker credential.

  An administrator's own broker is named in values; otherwise this chart
  brings one and holds the credentials it made, which is what leaves an
  install with no Secret for anybody to write by hand.
*/ -}}
{{- .Values.broker.existingSecret | default (printf "%s-broker" (include "meridian-runtime.fullname" .)) -}}
{{- end -}}

{{- define "meridian-runtime.brokerStoresSecret" -}}
{{- /* Where a store or the conductor reads its own: the chart's are in a
       Secret of their own, which a rollback leaves whole (broker.yaml). */ -}}
{{- .Values.broker.existingSecret | default (printf "%s-broker-stores" (include "meridian-runtime.fullname" .)) -}}
{{- end -}}

{{- define "meridian-runtime.databaseSecret" -}}
{{- .Values.database.existingSecret | default (printf "%s-database" (include "meridian-runtime.fullname" .)) -}}
{{- end -}}

{{/*
Readiness for a component with no port: the street store, the instrument
store, the conductor and the launcher.

Each waits for what it needs -- its database, its schema, the broker --
rather than exiting, and writes this file once it serves
(meridian_member::Ready). The probe looks for it, so a rollout waits for a
component that is still waiting, where before it counted the pod ready the
moment it started and stopped the old one (task
kernel/upgrading-a-deployment-in-place). A file rather than a port, because
readiness is read from inside the pod alone, and a port for it would be a way
into the component that nothing outside the pod needs. The one port such a
component may open is the admin's choice: `/metrics`, where
observability.prometheus.port is set (telemetryEnv, below). Four pieces,
because a container's env, probe and mounts and its pod's volumes are four
places.
*/}}
{{- define "meridian-runtime.readyEnv" -}}
- name: MERIDIAN_READY_FILE
  value: /run/meridian-ready/serving
{{- end -}}

{{/*
A component's telemetry, each part off unless the deployment's admin sets it
(the observability spec). observability.otlp.endpoint pushes metrics and
logs by OTLP over HTTP; every component and job takes it (otlpEnv).
observability.prometheus.port serves GET /metrics, and nothing else, on a
port of its own, on the long-running components alone (telemetryEnv and
metricsPort): a job that exits can't be scraped. Unset, no socket is opened
and no port is rendered. It is never the dashboard's `http` port, the
sidecar's front door or its plugin address, nor a port the broker's pod
already listens on, and no Service or Ingress names it.
*/}}
{{- define "meridian-runtime.otlpEnv" -}}
{{- with (((.Values.observability | default dict).otlp | default dict).endpoint) }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{- define "meridian-runtime.metricsPortNumber" -}}
{{- $port := ((.Values.observability | default dict).prometheus | default dict).port -}}
{{- if $port -}}
{{- $n := int64 $port -}}
{{- if or (lt $n 1) (gt $n 65535) (ne (toString $n) (toString $port)) -}}
{{- fail (printf "observability.prometheus.port is %v: give a port from 1 to 65535, or leave it unset" $port) -}}
{{- end -}}
{{- $sidecarAddress := (splitList ":" ((.Values.sidecar | default dict).address | default "127.0.0.1:9191")) | last | int64 -}}
{{- $taken := dict "8080" "the dashboard's http port" (toString (int64 ((.Values.sidecar | default dict).frontDoorPort | default 9292))) "the sidecar's front door" (toString $sidecarAddress) "the sidecar's plugin address" "4222" "the broker's client port" "6222" "the broker's route port" "8222" "the broker's monitoring" -}}
{{- with (get $taken (toString $n)) -}}
{{- fail (printf "observability.prometheus.port is %v, which is %s: give /metrics a port of its own" $n .) -}}
{{- end -}}
{{- $n -}}
{{- end -}}
{{- end -}}

{{- define "meridian-runtime.telemetryEnv" -}}
{{- include "meridian-runtime.otlpEnv" . }}
{{- with (include "meridian-runtime.metricsPortNumber" .) }}
- name: MERIDIAN_METRICS_PORT
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{- define "meridian-runtime.metricsPort" -}}
{{- with (include "meridian-runtime.metricsPortNumber" .) }}
- name: metrics
  containerPort: {{ . }}
  protocol: TCP
{{- end }}
{{- end -}}

{{- define "meridian-runtime.readyProbe" -}}
readinessProbe:
  exec:
    command: ["test", "-e", "/run/meridian-ready/serving"]
  periodSeconds: 5
{{- end -}}

{{- define "meridian-runtime.readyMount" -}}
- name: ready
  mountPath: /run/meridian-ready
{{- end -}}

{{- define "meridian-runtime.readyVolume" -}}
- name: ready
  emptyDir:
    medium: Memory
    sizeLimit: 1Mi
{{- end -}}

{{/*
  The edge roles, comma-joined: the roles whose plugins keep an external
  party's raw records and alone may own storage for them (decisions/028
  and its amendment for `reporting`; meridian-design's
  matrix/boundaries/roles.yaml marks the same seven `edge: true`). The
  launcher is given this list, and the admission policy on plugin pods reads
  it, so the chart says it once.
*/}}
{{- define "meridian-runtime.edgeRoles" -}}
confirmation,connectivity,custody,data,reporting,servicing,settlement
{{- end -}}

{{/*
  "true" when a plugin holding `roles` (a list) is given its instance's
  storage: the chart gives edge plugins storage, and it holds an edge role.
  Takes a dict: top (the chart), roles.
*/}}
{{- define "meridian-runtime.storedAtTheEdge" -}}
{{- $edge := splitList "," (include "meridian-runtime.edgeRoles" .top) -}}
{{- $held := false -}}
{{- range .roles -}}
{{- if has . $edge -}}{{- $held = true -}}{{- end -}}
{{- end -}}
{{- if and .top.Values.pluginStorage.enabled $held -}}true{{- end -}}
{{- end -}}

{{/*
  An edge plugin instance's storage (decisions/028): one claim per instance,
  `<fullname>-storage-<instance>`, made by the deployment and mounted by
  that instance's pod alone. Never removed with the plugin: the chart keeps
  what it rendered (`helm.sh/resource-policy: keep`), and the launcher has no
  right to delete a claim. Removing it is an administrator's act.

  Takes a dict: top (the chart), instance, and launched with plugin (the
  plugin's name, a placeholder in the launcher's copy) for the claim the
  launcher makes, which it alone may mount again, for the same plugin.
*/}}
{{/*
  The deployment's archive (contract v16; values.yaml's pluginArchive): `path`
  for a volume made from a directory on the node or a claim already made,
  `bucket` for a cloud's, or nothing. The one place the rule is said, so the
  conductor, the launcher and the admission policy cannot disagree.
*/}}
{{- define "meridian-runtime.archiveKind" -}}
{{- $a := .Values.pluginArchive | default dict -}}
{{- if and (or $a.path $a.existingClaim) $a.bucket -}}
{{- fail "pluginArchive names a local archive (path or existingClaim) and a bucket; a deployment keeps its archives in one place" -}}
{{- end -}}
{{- if and $a.path $a.existingClaim -}}
{{- fail "pluginArchive names a path and an existing claim; name one" -}}
{{- end -}}
{{- if and $a.objectLock (not $a.bucket) -}}
{{- fail "pluginArchive.objectLock is set without a bucket; only a cloud bucket made with object lock can hold records that cannot be altered" -}}
{{- end -}}
{{- if and $a.bucket (not $a.serviceAccount) -}}
{{- fail "pluginArchive.bucket is set without a serviceAccount; an allowed instance reaches its bucket through a workload identity scoped to it, never a key" -}}
{{- end -}}
{{- if or $a.path $a.existingClaim -}}path{{- else if $a.bucket -}}bucket{{- end -}}
{{- end -}}

{{/* The claim a local archive is, by name. */}}
{{- define "meridian-runtime.archiveClaim" -}}
{{- $a := .Values.pluginArchive | default dict -}}
{{- if $a.existingClaim -}}{{ $a.existingClaim }}{{- else if $a.path -}}{{ include "meridian-runtime.fullname" . }}-archive{{- end -}}
{{- end -}}

{{/*
  What an allowed instance is given beside its storage, as the launcher
  merges it into the plugin's container (W8.3, W8.7): a local archive's
  directory of its own, mounted at MERIDIAN_ARCHIVE_DIR, or a bucket's prefix
  of its own in MERIDIAN_ARCHIVE_BUCKET and the account scoped to it. The
  instance a placeholder the launcher fills in once it has checked it.
*/}}
{{- define "meridian-runtime.archiveShape" -}}
{{- $kind := include "meridian-runtime.archiveKind" . -}}
{{- if eq $kind "path" }}
env:
  - name: MERIDIAN_ARCHIVE_DIR
    value: /var/lib/meridian/archive
volumeMounts:
  - name: archive
    mountPath: /var/lib/meridian/archive
    subPath: __INSTANCE__
volumes:
  - name: archive
    persistentVolumeClaim:
      claimName: {{ include "meridian-runtime.archiveClaim" . }}
{{- else if eq $kind "bucket" }}
env:
  - name: MERIDIAN_ARCHIVE_BUCKET
    value: {{ printf "%s/__INSTANCE__" (trimSuffix "/" .Values.pluginArchive.bucket) | quote }}
serviceAccountName: {{ .Values.pluginArchive.serviceAccount | quote }}
{{- end }}
{{- end -}}

{{- define "meridian-runtime.pluginStorage" -}}
{{- $top := .top -}}
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: {{ include "meridian-runtime.fullname" $top }}-storage-{{ .instance }}
  labels:
    meridian.dev/component: plugin-storage
    meridian.dev/instance: {{ .instance | quote }}
    {{- if .launched }}
    meridian.dev/launched: "true"
    meridian.dev/plugin: {{ .plugin | quote }}
    {{- end }}
    {{- include "meridian-runtime.labels" $top | nindent 4 }}
  {{- if not .launched }}
  annotations:
    helm.sh/resource-policy: keep
  {{- end }}
spec:
  accessModes: [ReadWriteOnce]
  {{- with $top.Values.pluginStorage.storageClassName }}
  storageClassName: {{ . | quote }}
  {{- end }}
  resources:
    requests:
      storage: {{ $top.Values.pluginStorage.size | quote }}
{{- end -}}

{{/*
  The storage an instance of several pods shares:
  `<fullname>-shared-storage-<instance>`, a folder per shard,
  mounted by every pod of the instance. ReadWriteMany in
  pluginStorage.shared.storageClassName where one is named; with none, the
  conductor admits such an instance on one node alone, where a
  ReadWriteOnce claim in pluginStorage.storageClassName reaches every pod.
  Takes a dict: top, instance, plugin (the launcher's placeholders).
*/}}
{{- define "meridian-runtime.sharedStorage" -}}
{{- $top := .top -}}
{{- $shared := $top.Values.pluginStorage.shared | default dict -}}
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: {{ include "meridian-runtime.fullname" $top }}-shared-storage-{{ .instance }}
  labels:
    meridian.dev/component: plugin-storage
    meridian.dev/instance: {{ .instance | quote }}
    meridian.dev/launched: "true"
    meridian.dev/plugin: {{ .plugin | quote }}
    {{- include "meridian-runtime.labels" $top | nindent 4 }}
spec:
  {{- with $shared.storageClassName }}
  accessModes: [ReadWriteMany]
  storageClassName: {{ . | quote }}
  {{- else }}
  accessModes: [ReadWriteOnce]
  {{- with $top.Values.pluginStorage.storageClassName }}
  storageClassName: {{ . | quote }}
  {{- end }}
  {{- end }}
  resources:
    requests:
      storage: {{ $shared.size | default "10Gi" | quote }}
{{- end -}}

{{/*
  The pod the launcher copies an instance's own storage claim into its
  shared storage's `shard-0/` with, once, before its first launch as
  several pods: the instance's own plugin
  image, which the launcher fills in, running the SDK's `meridian-storage
  copy` as the plugin's own user, the instance's own
  claim read only and its shared claim, and nothing else -- no account's
  token, no secret. It
  writes a marker once the copy is whole, which the instance's pods wait
  for before their plugin starts. The launcher's admission policy holds
  what it makes to exactly this shape. Takes the chart.
*/}}
{{- define "meridian-runtime.storageCopy" -}}
{{- $full := include "meridian-runtime.fullname" . -}}
{{- /* As the plugin's own user: its image's, or the one the
       cluster assigns, as for its pods -- no uid pinned, which OpenShift
       refuses -- so the copy reads the SDK's 0600 files as their owner and
       what it writes stays theirs to write on. */ -}}
{{- $podSecurity := merge (deepCopy (.Values.podSecurityContext | default dict)) (dict "seccompProfile" (dict "type" "RuntimeDefault")) -}}
{{- if .Values.pluginStorage.fsGroup -}}
{{- $podSecurity = merge (deepCopy $podSecurity) (dict "fsGroup" .Values.pluginStorage.fsGroup "fsGroupChangePolicy" "OnRootMismatch") -}}
{{- end -}}
apiVersion: v1
kind: Pod
metadata:
  name: {{ $full }}-storage-copy-__INSTANCE__
  labels:
    meridian.dev/component: storage-copy
    meridian.dev/instance: "__INSTANCE__"
    meridian.dev/launched: "true"
    {{- include "meridian-runtime.labels" . | nindent 4 }}
spec:
  {{- /* A copy that fails ends Failed, which the launcher makes again at
         the instance's next launch (review c5c M1); restarted in place it
         would stay Running, failing, for ever. */}}
  restartPolicy: Never
  automountServiceAccountToken: false
  {{- with $podSecurity }}
  securityContext:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  containers:
    - name: copy
      image: "__IMAGE__"
      imagePullPolicy: IfNotPresent
      command: ["meridian-storage", "copy", "{{ $full }}-storage-__INSTANCE__"]
      {{- /* Never root (review c5c86 M1, L2): the plugin image's own
             numeric user, or the cluster's, and no uid named, so restricted
             Pod Security and OpenShift's restricted-v2 both admit it. */}}
      securityContext:
        runAsNonRoot: true
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: [ALL]
      volumeMounts:
        - name: from
          mountPath: /var/lib/meridian/copy/from
          readOnly: true
        - name: to
          mountPath: /var/lib/meridian/copy/to
      resources:
        {{- toYaml .Values.resources | nindent 8 }}
  volumes:
    - name: from
      persistentVolumeClaim:
        claimName: {{ $full }}-storage-__INSTANCE__
        readOnly: true
    - name: to
      persistentVolumeClaim:
        claimName: {{ $full }}-shared-storage-__INSTANCE__
{{- end -}}

{{/*
  Whether a backup dumps the database (backup.database; task
  kernel/a-deployment-is-backed-up-and-restored): `auto`
  when empty, which the backup's script reads as the database this chart
  brings included and one somebody else runs left to its provider; `true` or
  `false` for either. A boolean and its string spelling are one answer.
*/}}
{{- define "meridian-runtime.backupDatabase" -}}
{{- $said := index (.Values.backup | default dict) "database" -}}
{{- if kindIs "bool" $said -}}{{ ternary "true" "false" $said }}
{{- else if or (kindIs "invalid" $said) (eq (toString $said) "") (eq (toString $said) "auto") -}}auto
{{- else -}}{{ toString $said }}{{- end -}}
{{- end -}}

{{/*
The connections one store's members hold on its database at most, as
databaseConnections counts them. Takes a dict of `top`, the chart, and
`component`, the store's.
*/}}
{{- define "meridian-runtime.storeConnections" -}}
{{- $component := .component -}}
{{- $values := index .top.Values $component -}}
{{- $writeAhead := gt (int (include "meridian-runtime.jetstreamReplicas" .top)) 0 -}}
{{- $members := int (include "meridian-runtime.memberCount" (dict "top" .top "component" $component "values" $values)) -}}
{{- if and (gt $members 0) (include "meridian-runtime.leased" (dict "top" .top "component" $component "values" $values)) -}}
{{- $members = add1 $members -}}
{{- end -}}
{{- /* Each writer group's members (step 3d), counted at the most groups
       the store allows, so a count changed within
       it never changes max_connections and never restarts the database. */ -}}
{{- if has $component (list "lake" "bor") -}}
{{- $members = mul $members (int (include "meridian-runtime.maxWriterGroups" (dict "top" .top "component" $component "values" $values))) -}}
{{- end -}}
{{- $each := 10 -}}
{{- if and $writeAhead (eq $component "lake") }}{{ $each = 12 }}{{ end -}}
{{- mul $members $each -}}
{{- end -}}

{{/*
The connections the deployment's own pods and jobs hold on the brought
database at most, counted from what this chart deploys:
each store member -- the instrument store, the conductor's configuration
store, the street store, the book and the lake, writer and standby, and
during a rollout the one more a standby's surge starts, the lake's and the
book's for each of the most writer groups the store allows
(<store>.maxWriterGroups, not <store>.writerGroups) -- holds its pool of
8 and 2 beside it (its change log's tail, a scrub or a probe); each
dashboard copy its pool of 4 and 1 beside it; and the jobs that may run at
once, 6 (the preflight's 1, a migration's 2, a backup's 2 and the members'
comparison's 1). A store whose database is its own (<store>.database.
existingSecret) is not counted. In ha each lake member holds 2 more for the
write-ahead stream's writer, its batch and its position (contract v30,
stage E). Kept in step with the pools the binaries open
(crates/*-bin). Takes the chart.
*/}}
{{- define "meridian-runtime.databaseConnections" -}}
{{- $held := 6 -}}
{{- range $component := list "instrument" "conductor" "street" "bor" "lake" -}}
{{- if not (dig "database" "existingSecret" "" (index $.Values $component)) -}}
{{- $held = add $held (int (include "meridian-runtime.storeConnections" (dict "top" $ "component" $component))) -}}
{{- end -}}
{{- end -}}
{{- if .Values.dashboard.enabled -}}
{{- $copies := int (include "meridian-runtime.copies" (dict "top" . "value" .Values.dashboard.replicaCount "what" "dashboard.replicaCount")) -}}
{{- $held = add $held (mul $copies 5) -}}
{{- end -}}
{{- $held -}}
{{- end -}}

{{/*
The brought database's max_connections: what the
deployment holds at most (databaseConnections), 4 kept for the superuser
(Postgres's superuser_reserved_connections, 3) and Patroni's own, and a
quarter over that, rounded up -- room for a lost node's connections the
server has not yet let go and for somebody's psql. database.brought.
maxConnections sets it instead, and one below what the deployment holds
with the 4 kept is refused here, before anything is changed, rather than
found as connections refused while the new pods start. Takes the chart.
*/}}
{{- define "meridian-runtime.databaseMaxConnections" -}}
{{- $needed := add 4 (int (include "meridian-runtime.databaseConnections" .)) -}}
{{- $set := index .Values.database.brought "maxConnections" -}}
{{- if or (kindIs "invalid" $set) (eq (toString $set) "") -}}
{{- add $needed (div (add $needed 3) 4) -}}
{{- else if lt (int $set) $needed -}}
{{- fail (printf "database.brought.maxConnections is %v, and this deployment's pods and jobs hold up to %d connections on the database at once with 4 kept for its superuser and Patroni: %d at least. Leave it empty for %d, that count with a quarter's room, or set it to %d or more." $set (sub $needed 4) $needed (add $needed (div (add $needed 3) 4)) $needed) -}}
{{- else -}}
{{- int $set -}}
{{- end -}}
{{- end -}}

{{/*
The brought database's max_locks_per_transaction by the profile, 256
tolerant and 512 ha, since a read locks each month of history it covers, and
at Postgres's own 64 one read of a long history filled the table every
session shares and failed the others' writes. Tolerant's is the smaller for
its memory's sake; ha's holds longer histories read beside writes.
database.brought.maxLocksPerTransaction raises it; one below the profile's
is refused here. Takes the chart.
*/}}
{{- define "meridian-runtime.databaseMaxLocks" -}}
{{- $least := int (include "meridian-runtime.byProfile" (dict "top" . "value" nil "tolerant" 256 "ha" 512)) -}}
{{- $set := index .Values.database.brought "maxLocksPerTransaction" -}}
{{- if or (kindIs "invalid" $set) (eq (toString $set) "") -}}
{{- $least -}}
{{- else if lt (int $set) $least -}}
{{- fail (printf "database.brought.maxLocksPerTransaction is %v, and %d is the least under the %s profile: with fewer, one read of a long history can fill the database's lock table and fail other sessions' writes. Leave it empty for %d, or set it to more." $set $least (include "meridian-runtime.profile" .) $least) -}}
{{- else -}}
{{- int $set -}}
{{- end -}}
{{- end -}}

{{/*
The brought database's memory limit: where it runs with
standbys -- the ha profile -- what the preflight's memory judge counts it
may use, shared buffers, its lock table and work memory for every connection
it allows (crates/conductor-bin/src/preflight.rs, judge_memory), with a
quarter's room as max_connections keeps, rounded up to 64 MiB;
database.brought.resources' own where that is more. Postgres's defaults,
which this chart leaves as they are: shared_buffers 128 MiB, work_mem 4 MiB.
The lock table (lock_table there): 416 bytes for each lock a transaction is
allowed, for each connection and the server's own 22 processes, in whole
MiB. Alone, its own limit, as set.
Takes the chart.
*/}}
{{- define "meridian-runtime.databaseMemoryLimit" -}}
{{- $set := toString (dig "limits" "memory" "" (.Values.database.brought.resources | default .Values.resources)) -}}
{{- /* Every member under Patroni, its record-read replicas' included, is a
       server of its own held to the same max_connections (a hot standby
       takes no fewer than its primary), so each is given the same count. */}}
{{- if gt (add (int (include "meridian-runtime.databaseStandbys" .)) (int (include "meridian-runtime.databaseReadReplicas" .))) 0 -}}
{{- $connections := int (include "meridian-runtime.databaseMaxConnections" .) -}}
{{- $locks := mul (int (include "meridian-runtime.databaseMaxLocks" .)) (add $connections 22) 416 -}}
{{- $judged := add 128 (mul 4 $connections) (div (add $locks 1048575) 1048576) -}}
{{- $roomy := div (add (mul $judged 5) 3) 4 -}}
{{- $mib := mul (div (add $roomy 63) 64) 64 -}}
{{- $setMib := 0 -}}
{{- if regexMatch "^[1-9][0-9]*(Mi|Gi)$" $set -}}
{{- $setMib = int (regexFind "^[0-9]+" $set) -}}
{{- if hasSuffix "Gi" $set }}{{ $setMib = mul $setMib 1024 }}{{ end -}}
{{- end -}}
{{- if gt $setMib $mib }}{{ $set }}{{ else }}{{ printf "%dMi" $mib }}{{ end -}}
{{- else -}}
{{- $set -}}
{{- end -}}
{{- end -}}

{{/*
The brought database's resources: database.brought.resources (or the
shared ones), its memory limit as databaseMemoryLimit says. Takes the chart.
*/}}
{{- define "meridian-runtime.databaseResources" -}}
{{- $resources := deepCopy (.Values.database.brought.resources | default .Values.resources) -}}
{{- $limit := include "meridian-runtime.databaseMemoryLimit" . -}}
{{- if $limit -}}
{{- $_ := set $resources "limits" (merge (dict "memory" $limit) (omit ($resources.limits | default dict) "memory")) -}}
{{- end -}}
{{- toYaml $resources -}}
{{- end -}}

{{/*
The brought database as this release runs it, for the migration
(MERIDIAN_BROUGHT_DATABASE and MERIDIAN_BROUGHT_DATABASE_MAX_LOCKS;
meridian_member::migrate_once_it_answers): its Service's name and the
connections this release gives it, and its max_locks_per_transaction, where
it runs. The migration waits for a server at both, so it migrates on the
server this release starts and not on one an upgrade is about to replace:
moving from ha back to tolerant, the primary is replaced only after its
standbys have gone, and a migration that reached it there was cut (step 3b
part 6); its replacement starts on the count it last ran with, and restarts
once on a lower one (files/database.sh). And a migration that reached one
whose lock setting alone is to be raised is refused for want of room in its
lock table, which is not tried again. Nothing where the database is not brought or not running (an
install, before first run chooses it): the migration's database is then
another's, or none yet.
*/}}
{{- define "meridian-runtime.broughtDatabaseEnv" -}}
{{- if .Values.database.brought.enabled }}
{{- $name := printf "%s-database" (include "meridian-runtime.fullname" .) }}
{{- $live := lookup "apps/v1" "StatefulSet" .Release.Namespace $name }}
{{- if gt (int (dig "spec" "replicas" 0 (default (dict) $live))) 0 }}
- name: MERIDIAN_BROUGHT_DATABASE
  value: {{ printf "%s=%s" $name (include "meridian-runtime.databaseMaxConnections" .) | quote }}
- name: MERIDIAN_BROUGHT_DATABASE_MAX_LOCKS
  value: {{ include "meridian-runtime.databaseMaxLocks" . | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Patroni's dynamic settings for the brought database (step 3b, section 4):
the timings set for the database tier (1048: a primary lost answered for
within 30 s -- the leader key's 20 s, Patroni's least, then a promotion),
and with standbys, one synchronous and strict (question 5), so a primary
cut off from every standby cannot acknowledge a commit on its own. With
none, neither: a database alone has nothing to wait for. Pages written
whole after a checkpoint (full_page_writes) and hint bits logged, so a
torn write is replayed and a rejoining primary rewound. And the
connections the deployment holds (databaseMaxConnections) and the locks its
lock table is sized by (databaseMaxLocks). Takes a dict: top, standbys.
*/}}
{{- define "meridian-runtime.patroniDynamic" -}}
ttl: 20
loop_wait: 2
retry_timeout: 5
maximum_lag_on_failover: 1048576
{{- /* The synchronous standbys are a quorum (contract v30, stage C; the
       resilience spec's section 4): Patroni's
       `synchronous_mode: quorum` gives synchronous_standby_names = 'ANY 1
       (...)' over the two standbys, so either acknowledges and losing one
       neither stalls nor slows a commit; strict still, so a primary cut off
       from both acknowledges nothing alone. */}}
synchronous_mode: {{ if gt (int .standbys) 0 }}quorum{{ else }}false{{ end }}
synchronous_mode_strict: {{ gt (int .standbys) 0 }}
synchronous_node_count: 1
{{- /* The API server lost (contract v30, stage C; the resilience spec's
       section 2): Patroni's failsafe_mode keeps the primary through its
       store's outage -- Kubernetes, here -- while it reaches every member
       by their REST APIs, so the record's writers write on. */}}
failsafe_mode: true
postgresql:
  use_pg_rewind: true
  use_slots: true
  parameters:
    wal_level: replica
    hot_standby: "on"
    wal_log_hints: "on"
    full_page_writes: "on"
    max_wal_senders: 10
    max_replication_slots: 10
    wal_keep_size: 128MB
    max_connections: {{ include "meridian-runtime.databaseMaxConnections" .top }}
    max_locks_per_transaction: {{ include "meridian-runtime.databaseMaxLocks" .top }}
{{- end -}}

{{/*
The brought database's WAL archive (values.yaml's backup.walArchive; step
3b, spec/a-deployment-scales-out-and-fails-over-by-configuration sections 4
and 9): "true" where it is on, once what cannot stand is refused; nothing
where it is off. Takes the chart.
*/}}
{{- define "meridian-runtime.walArchive" -}}
{{- $b := .Values.backup | default dict -}}
{{- $w := $b.walArchive | default dict -}}
{{- if $w.enabled -}}
{{- if not .Values.database.brought.enabled -}}
{{- fail "backup.walArchive is on and the database is not one this chart brings. An external database's point-in-time recovery is its provider's own (spec section 4): turn the archive on there." -}}
{{- end -}}
{{- if not (and $b.recipient (or $b.path $b.existingClaim)) -}}
{{- fail "backup.walArchive is on without backups: its base backups are taken with each backup, and the passphrase it is encrypted with travels sealed in them. Set backup.recipient and backup.path or backup.existingClaim as well." -}}
{{- end -}}
{{- $store := $w.store | default "volume" -}}
{{- if not (has $store (list "volume" "s3" "gcs" "azure")) -}}
{{- fail (printf "backup.walArchive.store is %v; it takes volume (beside the sealed backups), s3, gcs or azure." $store) -}}
{{- end -}}
{{- if not (hasPrefix "/" ($w.path | default "")) -}}
{{- fail (printf "backup.walArchive.path is %q; it is a path from the store's root, beginning with /." ($w.path | default "")) -}}
{{- end -}}
{{- if and (eq $store "volume") $b.path (gt (int (include "meridian-runtime.databaseStandbys" .)) 0) -}}
{{- fail "backup.walArchive is kept on backup.path, a directory on one node, and the database has standbys on other nodes: whichever is primary archives, so the archive would be split across nodes. Name backup.existingClaim on storage every node mounts, or an object store (backup.walArchive.store)." -}}
{{- end -}}
{{- if and (ne $store "volume") (not $w.bucket) -}}
{{- fail (printf "backup.walArchive.store is %s and backup.walArchive.bucket names none." $store) -}}
{{- end -}}
{{- if and (eq $store "s3") (not (and $w.endpoint $w.region)) -}}
{{- fail "backup.walArchive.store is s3 and its endpoint or region is not set: on AWS, s3.<region>.amazonaws.com and <region>; for a store speaking S3's API, its own." -}}
{{- end -}}
{{- if and (eq $store "azure") (not $w.existingSecret) -}}
{{- fail "backup.walArchive.store is azure and backup.walArchive.existingSecret names no Secret with the storage account's `account` and `key`." -}}
{{- end -}}
{{- if and $w.kmsKeyId (ne $store "s3") -}}
{{- fail (printf "backup.walArchive.kmsKeyId is set and the store is %s: on gcs and azure a customer-managed key is the bucket's or the storage account's own setting, made there." $store) -}}
{{- end -}}
{{- if lt (int ($w.timeoutSeconds | default 60)) 1 -}}
{{- fail "backup.walArchive.timeoutSeconds is below 1." -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/*
pgBackRest's configuration for the archive, as each of its three users
reads it: `database`, each member's server and archiver; `backup`, the
backup Job taking a base backup from the primary over TLS; `offline`, the
Job restoring or checking a stopped member's volume. The secrets are not
here: the passphrase and the store's credentials reach each as variables
(walArchiveEnv). Takes a dict: top, role.
*/}}
{{- define "meridian-runtime.pgbackrestConf" -}}
{{- $top := .top -}}
{{- $w := $top.Values.backup.walArchive -}}
{{- $store := $w.store | default "volume" -}}
{{- $full := include "meridian-runtime.fullname" $top -}}
[global]
repo1-type={{ ternary "posix" $store (eq $store "volume") }}
repo1-path={{ if eq $store "volume" }}/backups{{ end }}{{ $w.path }}
repo1-cipher-type=aes-256-cbc
repo1-retention-full-type=count
repo1-retention-full={{ $top.Values.backup.keep | default 14 }}
{{- if eq $store "s3" }}
repo1-s3-bucket={{ $w.bucket }}
repo1-s3-endpoint={{ $w.endpoint }}
repo1-s3-region={{ $w.region }}
{{- if not $w.existingSecret }}
repo1-s3-key-type=auto
{{- end }}
{{- with $w.kmsKeyId }}
repo1-s3-kms-key-id={{ . }}
{{- end }}
{{- else if eq $store "gcs" }}
repo1-gcs-bucket={{ $w.bucket }}
{{- with $w.endpoint }}
repo1-gcs-endpoint={{ . }}
{{- end }}
{{- if $w.existingSecret }}
repo1-gcs-key-type=service
repo1-gcs-key=/etc/pgbackrest-store/key
{{- else }}
repo1-gcs-key-type=auto
{{- end }}
{{- else if eq $store "azure" }}
repo1-azure-container={{ $w.bucket }}
{{- with $w.endpoint }}
repo1-azure-endpoint={{ . }}
{{- end }}
{{- end }}
start-fast=y
archive-timeout=120
log-level-console=info
log-level-stderr=off
log-level-file=off
lock-path=/tmp/pgbackrest
{{- if eq .role "database" }}
tls-server-address=0.0.0.0
tls-server-ca-file=/run/archive/tls/ca.crt
tls-server-cert-file=/run/archive/tls/tls.crt
tls-server-key-file=/run/archive/tls/tls.key
{{- /* Each database past the first a store's writer groups write to has a
       stanza of its own, by its name (step 3d; section 6.4). */}}
{{- $extras := include "meridian-runtime.extraDatabases" $top | fromJsonArray }}
{{- $stanzas := list "meridian" }}
{{- range $extras }}{{ $stanzas = append $stanzas (printf "%s-database-%d" .component (int .d)) }}{{ end }}
tls-server-auth=meridian-backup={{ join "," $stanzas }}
{{- end }}

[meridian]
pg1-path=/var/lib/postgresql/data/pgdata
pg1-socket-path=/var/run/postgresql
{{- if eq .role "backup" }}
pg1-host={{ $full }}-database
pg1-host-type=tls
pg1-host-ca-file=/run/archive/tls/ca.crt
pg1-host-cert-file=/run/archive/tls/client.crt
pg1-host-key-file=/run/archive/tls/client.key
{{- end }}
{{- range $extra := include "meridian-runtime.extraDatabases" $top | fromJsonArray }}
{{- $stanza := printf "%s-database-%d" $extra.component (int $extra.d) }}

[{{ $stanza }}]
pg1-path=/var/lib/postgresql/data/pgdata
pg1-socket-path=/var/run/postgresql
{{- if eq $.role "backup" }}
pg1-host={{ $extra.name }}
pg1-host-type=tls
pg1-host-ca-file=/run/archive/tls-{{ $stanza }}/ca.crt
pg1-host-cert-file=/run/archive/tls-{{ $stanza }}/client.crt
pg1-host-key-file=/run/archive/tls-{{ $stanza }}/client.key
{{- end }}
{{- end }}
{{- end -}}

{{/*
The archive's secrets as pgBackRest reads them, from variables: the
passphrase it is encrypted with, and the object store's credentials where
the values name them. Placed under a container's env. Takes the chart.
*/}}
{{- define "meridian-runtime.walArchiveEnv" -}}
{{- $w := .Values.backup.walArchive -}}
{{- $full := include "meridian-runtime.fullname" . -}}
- name: PGBACKREST_REPO1_CIPHER_PASS
  valueFrom:
    secretKeyRef:
      {{- if $w.cipherSecret }}
      name: {{ $w.cipherSecret | quote }}
      key: pass
      {{- else }}
      name: {{ $full }}-database-passwords
      key: archive
      {{- end }}
{{- if and (eq $w.store "s3") $w.existingSecret }}
- name: PGBACKREST_REPO1_S3_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $w.existingSecret | quote }}
      key: key
- name: PGBACKREST_REPO1_S3_KEY_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ $w.existingSecret | quote }}
      key: secret
{{- else if eq $w.store "azure" }}
- name: PGBACKREST_REPO1_AZURE_ACCOUNT
  valueFrom:
    secretKeyRef:
      name: {{ $w.existingSecret | quote }}
      key: account
- name: PGBACKREST_REPO1_AZURE_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $w.existingSecret | quote }}
      key: key
{{- end }}
{{- end -}}

{{/*
Where the archive is reached from a pod: its configuration for the role,
the volume beside the sealed backups where it is kept there, and a gcs
service account's key. Mounts under a container's volumeMounts, volumes
under the pod's. Each takes a dict: top, role.
*/}}
{{/*
  Whether the WAL archive is kept on backup.path, a directory on the node
  (backup.yaml's PersistentVolume), which takes no group. Takes the chart.
*/}}
{{- define "meridian-runtime.archiveOnNodePath" -}}
{{- $b := .Values.backup | default dict -}}
{{- if and $b.path $b.walArchive.enabled (eq ($b.walArchive.store | default "volume") "volume") (include "meridian-runtime.walArchive" .) -}}
yes
{{- end -}}
{{- end -}}

{{- define "meridian-runtime.walArchiveMounts" -}}
{{- $w := .top.Values.backup.walArchive -}}
- name: archive-config
  mountPath: /etc/pgbackrest
  readOnly: true
{{- if eq $w.store "volume" }}
- name: archive-store
  mountPath: /backups
{{- else if and (eq $w.store "gcs") $w.existingSecret }}
- name: archive-store
  mountPath: /etc/pgbackrest-store
  readOnly: true
{{- end }}
{{- end -}}

{{- define "meridian-runtime.walArchiveVolumes" -}}
{{- $w := .top.Values.backup.walArchive -}}
{{- $full := include "meridian-runtime.fullname" .top -}}
- name: archive-config
  configMap:
    name: {{ $full }}-pgbackrest
    items:
      - key: {{ .role }}.conf
        path: pgbackrest.conf
{{- if eq $w.store "volume" }}
- name: archive-store
  persistentVolumeClaim:
    claimName: {{ .top.Values.backup.existingClaim | default (printf "%s-backup" $full) }}
{{- else if and (eq $w.store "gcs") $w.existingSecret }}
- name: archive-store
  secret:
    secretName: {{ $w.existingSecret | quote }}
    items:
      - key: key
        path: key
{{- end }}
{{- end -}}

{{/*
Internal TLS (values.yaml's tls.internal; templates/internal-tls.yaml). A
client's three pieces -- the CA's certificate at
MERIDIAN_INTERNAL_TLS_CA, its mount, its volume -- each nothing with it off,
so every component that reaches the database or the broker includes all
three beside its others. A server's certificate and key are its own pods'
alone (internalTlsServerVolume, by server: database, broker, sidecars).
*/}}
{{- define "meridian-runtime.internalTlsEnv" -}}
{{- include "meridian-runtime.internalTlsClientEnv" (dict "top" . "on" .Values.tls.internal.enabled) -}}
{{- end -}}

{{- define "meridian-runtime.internalTlsMount" -}}
{{- include "meridian-runtime.internalTlsClientMount" (dict "top" . "on" .Values.tls.internal.enabled) -}}
{{- end -}}

{{- define "meridian-runtime.internalTlsVolume" -}}
{{- include "meridian-runtime.internalTlsClientVolume" (dict "top" . "on" .Values.tls.internal.enabled) -}}
{{- end -}}

{{/* The same three, on where `on` is: a dict, top and on. The preflight's
are on where the database serves TLS today (databaseServesTls), whatever
the upgrade it checks is about to make of it. */}}
{{- define "meridian-runtime.internalTlsClientEnv" -}}
{{- if .on }}
- name: MERIDIAN_INTERNAL_TLS_CA
  value: /etc/meridian-internal-tls/ca.crt
{{- end }}
{{- end -}}

{{- define "meridian-runtime.internalTlsClientMount" -}}
{{- if .on }}
- name: internal-tls-ca
  mountPath: /etc/meridian-internal-tls
  readOnly: true
{{- end }}
{{- end -}}

{{- define "meridian-runtime.internalTlsClientVolume" -}}
{{- if .on }}
- name: internal-tls-ca
  secret:
    secretName: {{ include "meridian-runtime.fullname" .top }}-internal-tls-ca
    items:
      - key: ca.crt
        path: ca.crt
{{- end }}
{{- end -}}

{{/*
Whether the database is reached over internal TLS as it serves now, before
the upgrade being rendered changes anything: "true", or nothing. The
brought database's StatefulSet, read live, serves it where its pods mount
their server certificate (templates/database.yaml), and the internal CA
that signed it is then there to mount, made with it. A database not brought,
not running, or not readable (`helm template`, a dry run) is taken to serve
as these values say. For the upgrade's preflight, which runs before
anything changes: an upgrade turning internal TLS on finds a server that
does not offer it yet, and one turning it off finds a server that refuses
anything else, so the preflight connects as the server serves today. The
upgrade's own clients -- the migration, every component -- connect as the
values say once the server serves so, and are what prove it does.
*/}}
{{- define "meridian-runtime.databaseServesTls" -}}
{{- $tls := .Values.tls.internal.enabled -}}
{{- if .Values.database.brought.enabled -}}
{{- $live := lookup "apps/v1" "StatefulSet" .Release.Namespace (printf "%s-database" (include "meridian-runtime.fullname" .)) -}}
{{- if and $live (gt (int (dig "spec" "replicas" 0 $live)) 0) -}}
{{- $tls = false -}}
{{- range (dig "spec" "template" "spec" "volumes" (list) $live) -}}
{{- if eq (.name | default "") "internal-tls-server" }}{{ $tls = true }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $tls }}true{{ end -}}
{{- end -}}

{{/* A server's own certificate, key and the CA: a dict, top and server. */}}
{{- define "meridian-runtime.internalTlsServerVolume" -}}
{{- if .top.Values.tls.internal.enabled }}
- name: internal-tls-server
  secret:
    secretName: {{ include "meridian-runtime.fullname" .top }}-internal-tls-{{ .server }}
    # Readable by the pod's group, as the dashboard's signing key is: a
    # server that runs as its own user is given the group (fsGroup).
    defaultMode: 0440
{{- end }}
{{- end -}}

{{/* libpq's own variables, for a container whose tools are psql and
pg_dump: verified by the name connected to, against an external
database's private CA where database.caSecret names one, else the internal
CA. */}}
{{- define "meridian-runtime.internalTlsLibpqEnv" -}}
{{- if .Values.database.caSecret }}
- name: PGSSLMODE
  value: verify-full
- name: PGSSLROOTCERT
  value: /etc/meridian-database-ca/ca.crt
{{- else if .Values.tls.internal.enabled }}
- name: PGSSLMODE
  value: verify-full
- name: PGSSLROOTCERT
  value: /etc/meridian-internal-tls/ca.crt
{{- end }}
{{- end -}}

{{/*
  Where a seat holder finds the ownership record (M2 2.1, 4.1 step 1; 2.5):
  the control database's serving URL, the conductor's own --
  `conductor.database`, else `database` -- as its own login. No value of
  its own. Optional: before first run there is no database, and no seat is
  taken or seeded.
*/}}
{{- define "meridian-runtime.controlDatabaseEnv" -}}
- name: MERIDIAN_CONTROL_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.conductor.database.existingSecret | default (include "meridian-runtime.databaseSecret" .) }}
      key: {{ .Values.conductor.database.key | default .Values.database.key }}
      optional: true
{{- end }}

{{/*
An external database's private CA (database.caSecret): the
Secret it names, its `ca.crt`, mounted in every pod that connects to the
database, and named to the runtime at MERIDIAN_DATABASE_CA. With it every
connection is over TLS or not at all, the server verified against that CA by
the name connected to (sslmode verify-full).
*/}}
{{- define "meridian-runtime.databaseCaEnv" -}}
{{- if .Values.database.caSecret }}
- name: MERIDIAN_DATABASE_CA
  value: /etc/meridian-database-ca/ca.crt
{{- end }}
{{- end -}}

{{- define "meridian-runtime.databaseCaMount" -}}
{{- if .Values.database.caSecret }}
- name: database-ca
  mountPath: /etc/meridian-database-ca
  readOnly: true
{{- end }}
{{- end -}}

{{- define "meridian-runtime.databaseCaVolume" -}}
{{- if .Values.database.caSecret }}
- name: database-ca
  secret:
    secretName: {{ .Values.database.caSecret | quote }}
    items:
      - key: ca.crt
        path: ca.crt
{{- end }}
{{- end -}}

{{/*
A memory quantity in whole MiB, as a container's limit names it (Ki, Mi,
Gi, Ti, K, M, G, T or plain bytes); -1 where it cannot be read.
*/}}
{{- define "meridian-runtime.mib" -}}
{{- $q := toString . -}}
{{- $units := dict "Ki" 1024.0 "Mi" 1048576.0 "Gi" 1073741824.0 "Ti" 1099511627776.0 "K" 1000.0 "M" 1000000.0 "G" 1000000000.0 "T" 1000000000000.0 "" 1.0 -}}
{{- $digits := regexFind "^[0-9]+(\\.[0-9]+)?" $q -}}
{{- $unit := trimPrefix $digits $q -}}
{{- if and $digits (hasKey $units $unit) -}}
{{- div (int64 (mulf (float64 $digits) (index $units $unit))) 1048576 -}}
{{- else -}}
-1
{{- end -}}
{{- end -}}

{{/*
A component's working memory (stage M; the resilience spec's section 10a):
its container's limit, handed down from the pod's own `limits.memory`, and
`memory.budgetPercent` and `memory.shedPercent`, with which it reserves each
request's working memory and cancels its largest above the shed line; and
glibc's arenas and mmap threshold, carried to every component as the lake
runs them (`<component>.mallocArenaMax`, 2; `<component>.mallocMmapThreshold`,
128 KiB). A configuration that leaves a component nothing to answer with --
its limit's share less its hot layer's and held answers' bounds (`heldMiB`)
-- is refused here, before it is applied. Takes a dict: top, container,
values (the component's), resources (the ones its container runs with),
heldMiB, and name (for the words).
*/}}
{{- define "meridian-runtime.memoryEnv" -}}
{{- $memory := .top.Values.memory | default dict -}}
{{- $budget := $memory.budgetPercent | default 80 -}}
{{- $shed := $memory.shedPercent | default 90 -}}
{{- if not (regexMatch "^[0-9]+$" (toString $budget)) -}}
{{- fail (printf "memory.budgetPercent is %v; a whole number from 10 to 95" $budget) -}}
{{- end -}}
{{- if or (lt (int $budget) 10) (gt (int $budget) 95) -}}
{{- fail (printf "memory.budgetPercent is %v; a whole number from 10 to 95" $budget) -}}
{{- end -}}
{{- if or (not (regexMatch "^[0-9]+$" (toString $shed))) (le (int $shed) (int $budget)) (gt (int $shed) 99) -}}
{{- fail (printf "memory.shedPercent is %v; above memory.budgetPercent (%v) and at most 99, so a component cancels its largest request before the kernel's OOM killer fires" $shed $budget) -}}
{{- end -}}
{{- $limit := dig "limits" "memory" "" (.resources | default dict) -}}
{{- if $limit -}}
{{- $mib := int64 (include "meridian-runtime.mib" $limit) -}}
{{- $held := int64 (.heldMiB | default 0) -}}
{{- $working := sub (div (mul $mib (int64 $budget)) 100) $held -}}
{{- if and (ge $mib 0) (lt $working 4) -}}
{{- fail (printf "%s: a memory limit of %s at memory.budgetPercent %v leaves %d MiB, and its hot layer and held answers take %d MiB: nothing is left to answer with; raise its limit or lower its bounds" .name $limit $budget (div (mul $mib (int64 $budget)) 100) $held) -}}
{{- end -}}
{{- end -}}
{{- $mmap := dig "mallocMmapThreshold" 131072 (.values | default dict) -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString (int64 $mmap))) -}}
{{- fail (printf "%s.mallocMmapThreshold is %v; a whole number of bytes above 0" .name $mmap) -}}
{{- end }}
- name: MERIDIAN_MEMORY_LIMIT_BYTES
  valueFrom:
    resourceFieldRef:
      containerName: {{ .container }}
      resource: limits.memory
- name: MERIDIAN_MEMORY_BUDGET_PERCENT
  value: {{ $budget | toString | quote }}
- name: MERIDIAN_MEMORY_SHED_PERCENT
  value: {{ $shed | toString | quote }}
- name: MALLOC_ARENA_MAX
  value: {{ dig "mallocArenaMax" 2 (.values | default dict) | toString | quote }}
- name: MALLOC_MMAP_THRESHOLD_
  value: {{ $mmap | int64 | toString | quote }}
{{- end -}}

{{/*
A plugin's share at its sidecar (stage M; section 10a): the chart's
`sidecar.limits`, each overridable for one plugin by its own `limits`
(sidecars[] here; a launch's override in step 3d). Takes a dict: top, limits
(the plugin's own, or none).
*/}}
{{- define "meridian-runtime.sidecarLimitsEnv" -}}
{{- $chart := .top.Values.sidecar.limits | default dict -}}
{{- $own := .limits | default dict -}}
{{- range $name, $env := dict "inFlight" "MERIDIAN_SIDECAR_IN_FLIGHT" "requestsPerSecond" "MERIDIAN_SIDECAR_REQUESTS_PER_SECOND" "answerMiB" "MERIDIAN_SIDECAR_ANSWER_MIB" "writeMiBPerSecond" "MERIDIAN_SIDECAR_WRITE_MIB_PER_SECOND" }}
{{- range $said := list (dict "where" "sidecar.limits" "from" $chart) (dict "where" "a plugin's limits" "from" $own) }}
{{- if hasKey $said.from $name }}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString (index $said.from $name))) }}
{{- fail (printf "%s.%s is %v; a whole number above 0" $said.where $name (index $said.from $name)) }}
{{- end }}
{{- end }}
{{- end }}
{{- $value := ternary (index $own $name) (index $chart $name) (hasKey $own $name) }}
{{- if $value }}
- name: {{ $env }}
  value: {{ $value | toString | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
A store's reader members (contract v30, stage B; spec/a-deployment-scales-
out-and-fails-over-by-configuration sections 1, 5 and 11): `<store>.readers`
of them, 0 by default, for the lake, the book and the instrument store. The
store's own Deployment again, rendered as `rendered`, in a reads-only mode
(MERIDIAN_MEMBER_MODE=reader): its own name and component label
(`<store>-reader`), so the writer's selector never counts it, and the same
instance, so it joins the store's query queue group; ready while its lag
behind the writer's change log is under `<store>.readyLagMs`. With
`<store>.database.readExistingSecret` set, the record's past is read from
that read replica (its URL under the store's database key); unset, with
the brought database's database.brought.readReplicas above 0, from that
replica, wired here (contract v30, stage C2): the
store's own URL on the replica member's host (MERIDIAN_READ_DATABASE_HOST);
otherwise from the primary. Takes a dict: top, component, values, readUrl,
rendered.
*/}}
{{- define "meridian-runtime.readers" -}}
{{- $readers := index .values "readers" | default 0 -}}
{{- if not (regexMatch "^[0-9]+$" (toString $readers)) -}}
{{- fail (printf "%s.readers is %v; a whole number of reader members, 0 for none" .component $readers) -}}
{{- end -}}
{{- $count := 1 -}}
{{- if hasKey .values "replicaCount" -}}{{- $count = .values.replicaCount -}}{{- end -}}
{{- $read := dig "database" "readExistingSecret" "" .values -}}
{{- if and (gt (int $readers) 0) (gt (int $count) 0) }}
{{- $out := .rendered -}}
{{- $out = regexReplaceAll "(?m)^  name: (\\S+)$" $out "  name: ${1}-reader" -}}
{{- $out = regexReplaceAll (printf "(?m)^(\\s+)meridian.dev/component: %s$" .component) $out (printf "${1}meridian.dev/component: %s-reader" .component) -}}
{{- $out = regexReplaceAll "(?m)^  replicas: .*$" $out (printf "  replicas: %d" (int $readers)) -}}
{{- $env := "${1}  - name: MERIDIAN_MEMBER_MODE\n${1}    value: reader\n" -}}
{{- if not (contains "MERIDIAN_READY_LAG_MS" $out) -}}
{{- $env = printf "%s${1}  - name: MERIDIAN_READY_LAG_MS\n${1}    value: %s\n" $env (index .values "readyLagMs" | default 5000 | toString | quote) -}}
{{- end -}}
{{- $key := dig "database" "key" "" .values | default .top.Values.database.key -}}
{{- if $read -}}
{{- $env = printf "%s${1}  - name: %s\n${1}    valueFrom:\n${1}      secretKeyRef:\n${1}        name: %s\n${1}        key: %s\n" $env .readUrl $read $key -}}
{{- else if and .top.Values.database.brought.enabled (not (dig "database" "existingSecret" "" .values)) (gt (int (include "meridian-runtime.databaseReadReplicas" .top)) 0) -}}
{{- /* The brought database's record-read replica, wired by the chart
       (contract v30, stage C2): the store's own URL,
       on the replica's host, so no Secret is edited by hand. */ -}}
{{- $member := printf "%s-database-%d" (include "meridian-runtime.fullname" .top) (add 1 (int (include "meridian-runtime.databaseStandbys" .top))) -}}
{{- $host := printf "%s.%s.svc.cluster.local" $member .top.Release.Namespace -}}
{{- $env = printf "%s${1}  - name: %s\n${1}    valueFrom:\n${1}      secretKeyRef:\n${1}        name: %s\n${1}        key: %s\n${1}  - name: MERIDIAN_READ_DATABASE_HOST\n${1}    value: %s\n" $env .readUrl (include "meridian-runtime.databaseSecret" .top) $key (quote $host) -}}
{{- end -}}
{{- $out = regexReplaceAll "(?m)^(\\s+)env:$" $out (printf "${1}env:\n%s" (trimSuffix "\n" $env)) }}
---
{{ $out }}
{{- end }}
{{- end -}}

{{/*
The chart's values the resilience profile reads, as the release states them
(contract v30, stage D; the resilience spec's section 12;
`MERIDIAN_RESILIENCE_VALUES`): each count and setting
of section 11 the profile judges, resolved as the chart resolves it -- by
the profile where unset -- by its chart path, as JSON on the conductor
alone. Never a secret, a credential, a Secret's name or an address: counts,
zones, whether backups are scheduled and archived, the scrub's interval.
Takes the chart.
*/}}
{{- define "meridian-runtime.resilienceValues" -}}
{{- $said := dict -}}
{{- range $component := list "lake" "bor" "instrument" "street" "conductor" "launcher" -}}
{{- $values := index $.Values $component | default dict -}}
{{- $one := dict "standby" (int (include "meridian-runtime.standbys" (dict "top" $ "component" $component "values" $values))) "readers" (int (index $values "readers" | default 0)) -}}
{{- if ne $component "launcher" -}}
{{- $_ := set $one "scrub" (dict "intervalDays" (float64 (dig "scrub" "intervalDays" 7 $values))) -}}
{{- end -}}
{{- if has $component (list "lake" "bor") -}}
{{- $_ := set $one "writerGroups" (int (include "meridian-runtime.writerGroups" (dict "top" $ "component" $component "values" $values))) -}}
{{- $_ := set $one "databases" (int (include "meridian-runtime.storeDatabases" (dict "top" $ "component" $component "values" $values))) -}}
{{- end -}}
{{- if eq $component "bor" -}}
{{- $_ := set $one "partitions" (int (include "meridian-runtime.borPartitions" $)) -}}
{{- end -}}
{{- $_ := set $said $component $one -}}
{{- end -}}
{{- $brought := .Values.database.brought.enabled | default false -}}
{{- $_ := set $said "database" (dict "brought" (dict "enabled" $brought "standbys" (int (include "meridian-runtime.databaseStandbys" .)) "readReplicas" (int (include "meridian-runtime.databaseReadReplicas" .)))) -}}
{{- $_ := set $said "broker" (dict "replicas" (int (include "meridian-runtime.brokerReplicas" .)) "jetstream" (dict "replicas" (int (include "meridian-runtime.jetstreamReplicas" .)))) -}}
{{- $_ := set $said "zones" (.Values.zones | default list) -}}
{{- /* Whether edge plugins keep storage, and the ReadWriteMany class an
       instance of several pods shares it on (step 3d, checkpoint 5, item
       30): the conductor refuses such a launch on several nodes where none
       is named, before the record. A class's name, never an address. */ -}}
{{- $ps := .Values.pluginStorage | default dict -}}
{{- $_ := set $said "pluginStorage" (dict "enabled" ($ps.enabled | default false) "shared" (dict "storageClassName" (dig "shared" "storageClassName" "" $ps))) -}}
{{- $b := .Values.backup | default dict -}}
{{- $_ := set $said "backup" (dict "schedule" ($b.schedule | default "") "walArchive" (dict "enabled" (dig "walArchive" "enabled" false $b))) -}}
{{- $_ := set $said "analytics" (dict "coordinator" (dict "replicaCount" (int (include "meridian-runtime.copies" (dict "top" . "value" (dig "coordinator" "replicaCount" nil .Values.analytics) "what" "analytics.coordinator.replicaCount")))) "worker" (dict "replicaCount" (int (include "meridian-runtime.copies" (dict "top" . "value" (dig "worker" "replicaCount" nil .Values.analytics) "what" "analytics.worker.replicaCount"))))) -}}
{{- $_ := set $said "dashboard" (dict "replicaCount" (int (include "meridian-runtime.copies" (dict "top" . "value" .Values.dashboard.replicaCount "what" "dashboard.replicaCount")))) -}}
{{- $said | toJson -}}
{{- end -}}

{{/*
A store's databases (step 3d; the resilience spec's section 6.4;
`lake.databases`, `bor.databases`): 1, the default, to
its writer groups' count -- writer group g writes to database g mod the
count, so one past the groups would hold nothing. With the database this
chart brings, the chart brings each past the first; with one somebody else
runs, `<store>.database.groupSecrets` names one Secret for each. Takes a
dict: top, component, values.
*/}}
{{- define "meridian-runtime.storeDatabases" -}}
{{- $count := 1 -}}
{{- if hasKey .values "databases" -}}{{- $count = index .values "databases" -}}{{- end -}}
{{- if not (regexMatch "^[1-9][0-9]*$" (toString $count)) -}}
{{- fail (printf "%s.databases is %v; a whole number of databases from 1, writer group g writing to database g mod the count (1, the default, for one database)" .component $count) -}}
{{- end -}}
{{- $groups := int (include "meridian-runtime.writerGroups" .) -}}
{{- if gt (int $count) $groups -}}
{{- fail (printf "%s.databases is %v and %s.writerGroups %d; at most one database for each writer group" .component $count .component $groups) -}}
{{- end -}}
{{- $secrets := dig "database" "groupSecrets" (list) .values -}}
{{- $own := dig "database" "existingSecret" "" .values -}}
{{- if and (gt (int $count) 1) (or (not .top.Values.database.brought.enabled) $own) (ne (len $secrets) (sub (int $count) 1)) -}}
{{- fail (printf "%s.databases is %v on a database somebody else runs; %s.database.groupSecrets names one Secret for each database past the first, %d, and names %d" .component $count .component (sub (int $count) 1) (len $secrets)) -}}
{{- end -}}
{{- if and .top.Values.database.brought.enabled (not $own) (gt (len $secrets) 0) (ne (len $secrets) (sub (int $count) 1)) -}}
{{- fail (printf "%s.database.groupSecrets names %d Secrets for %v databases; one for each past the first, or none for the databases this chart brings" .component (len $secrets) $count) -}}
{{- end -}}
{{- int $count -}}
{{- end -}}

{{/*
Whether a store's databases past the first are the ones this chart brings
(step 3d): the database is brought, and the store names no database of its
own nor any group Secrets.
*/}}
{{- define "meridian-runtime.storeBringsDatabases" -}}
{{- $secrets := dig "database" "groupSecrets" (list) .values -}}
{{- $own := dig "database" "existingSecret" "" .values -}}
{{- if and .top.Values.database.brought.enabled (not $own) (eq (len $secrets) 0) -}}true{{- end -}}
{{- end -}}

{{/*
Each database past the first the chart brings, every store's (step 3d;
section 6.4): a JSON list of {component, d, name}, the name
`<release>-<store>-database-<d>`.
*/}}
{{- define "meridian-runtime.extraDatabases" -}}
{{- $out := list -}}
{{- $full := include "meridian-runtime.fullname" . -}}
{{- range $component := list "lake" "bor" -}}
{{- $values := index $.Values $component -}}
{{- $context := dict "top" $ "component" $component "values" $values -}}
{{- $count := int (include "meridian-runtime.storeDatabases" $context) -}}
{{- if and (gt $count 1) (include "meridian-runtime.storeBringsDatabases" $context) -}}
{{- range $d := untilStep 1 $count 1 -}}
{{- $out = append $out (dict "component" $component "d" $d "name" (printf "%s-%s-database-%d" $full $component $d)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
A store member's databases past the first (step 3d; section 6.4; the
variables): MERIDIAN_<STORE>_DATABASES, and each
database d's URL as MERIDIAN_<STORE>_DATABASE_URL_<d> -- from the Secret
the chart brings with it, or the group Secret named -- and, where the chart
brings it read replicas, its replica's as MERIDIAN_<STORE>_READ_DATABASE_URL_<d>.
Nothing with one database. Takes a dict: top, component, values.
*/}}
{{- define "meridian-runtime.databasesEnv" -}}
{{- $count := int (include "meridian-runtime.storeDatabases" .) -}}
{{- if gt $count 1 -}}
{{- $full := include "meridian-runtime.fullname" .top -}}
{{- $store := upper .component -}}
{{- $brings := include "meridian-runtime.storeBringsDatabases" . -}}
{{- $secrets := dig "database" "groupSecrets" (list) .values -}}
{{- $key := dig "database" "key" "" .values | default .top.Values.database.key -}}
{{- $replicas := int (include "meridian-runtime.databaseReadReplicas" .top) }}
- name: MERIDIAN_{{ $store }}_DATABASES
  value: {{ $count | quote }}
{{- range $d := untilStep 1 $count 1 }}
- name: MERIDIAN_{{ $store }}_DATABASE_URL_{{ $d }}
  valueFrom:
    secretKeyRef:
      {{- if $brings }}
      name: {{ printf "%s-%s-database-%d" $full $.component $d }}
      key: url
      {{- else }}
      name: {{ index $secrets (sub $d 1) | quote }}
      key: {{ $key | quote }}
      {{- end }}
{{- if and $brings (gt $replicas 0) }}
- name: MERIDIAN_{{ $store }}_READ_DATABASE_URL_{{ $d }}
  valueFrom:
    secretKeyRef:
      name: {{ printf "%s-%s-database-%d" $full $.component $d }}
      key: read-url
{{- end }}
{{- end }}
{{- end -}}
{{- end -}}
