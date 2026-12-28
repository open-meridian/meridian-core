#!/bin/sh
# The brought database under Patroni (step 3b; deploy/chart/templates/
# database.yaml). Runs Patroni on the static half of its configuration, and
# once its REST API answers, holds the dynamic half -- synchronous or not,
# the timings -- to the chart's (PATRONI_DYNAMIC), which Patroni otherwise
# keeps from the day the cluster began. Every member does it; it is the same
# answer each time. Never prints a password.
set -eu
# Started as root, as the image's own entrypoint is: the data directory made
# the image's postgres user's, as that entrypoint makes it, and Patroni run
# as that user, never as root. A cluster that runs pods as its own user
# (podSecurityContext) starts here as that user instead.
# Internal TLS (tls.internal): the chart's certificate copied
# where the server's user alone reads its key, as Postgres requires of one:
# a directory of its own, 0700, on a volume of the pod's own (emptyDir),
# since the image's /run is root's and the volume's root is its group's.
if [ -d /etc/meridian-internal-tls-server ] && [ ! -e /run/meridian-tls/server/tls.key ]; then
  mkdir -p /run/meridian-tls/server
  chmod 0700 /run/meridian-tls/server
  cp /etc/meridian-internal-tls-server/ca.crt /etc/meridian-internal-tls-server/tls.crt \
    /etc/meridian-internal-tls-server/tls.key /run/meridian-tls/server/
  chmod 0600 /run/meridian-tls/server/*
  if [ "$(id -u)" = 0 ]; then
    chown -R postgres:postgres /run/meridian-tls/server
  fi
fi
if [ "$(id -u)" = 0 ]; then
  mkdir -p "$PGDATA"
  chown postgres:postgres /var/lib/postgresql/data "$PGDATA"
  chmod 0700 "$PGDATA"
  exec su-exec postgres /bin/sh "$0"
fi
# The data directory the database's user's alone at every start, whatever the
# user: a volume given a group (fsGroup) opens it to the group, and Postgres
# refuses to start on that.
if [ -d "$PGDATA" ]; then chmod 0700 "$PGDATA"; fi
umask 0077
# chart-check: the start runs as its pod's user to here (tools/chart_starts.py)
# Patroni's REST API on this member: over TLS by the member's own name,
# verified against the internal CA, where the chart serves it so (internal
# TLS); in the clear on 127.0.0.1 otherwise. Each call is given up after the
# seconds it is given first, and so is each question to this member's own
# server (`asked`): one that never answered held the loop below for good,
# and a loop held says nothing and does nothing. A read, and an act Patroni
# answers at once, has `pass`: the ten seconds the loop waits between two
# passes, since what it did not learn in one it asks at the next. A restart
# or a handover has `act`: Patroni answers those only when they are done, and
# their limit is the 600 s this script already gives Patroni to answer at
# its own start (300 tries, 2 s apart). A handover is answered within 20 s
# and a server's start within the 300 s Patroni gives it (its
# primary_start_timeout, which the chart leaves), but the stop before a
# start has no limit of Patroni's own (4.0.6, postgresql/__init__.py
# restart: a checkpoint, then stop with no timeout), so a restart can pass
# the 600 s: what is then asked again while it is under way Patroni refuses.
pass=10
act=600
api() {
  within=$1
  path=$2
  shift 2
  if [ -n "${PATRONI_RESTAPI_CERTFILE:-}" ]; then
    host=${PATRONI_RESTAPI_CONNECT_ADDRESS%:*}
    curl -fsS --max-time "$within" --cacert /run/meridian-tls/server/ca.crt --resolve "${host}:8008:127.0.0.1" "$@" \
      "https://${host}:8008/${path}"
  else
    curl -fsS --max-time "$within" "$@" "http://127.0.0.1:8008/${path}"
  fi
}
asked() {
  timeout "$pass" psql -X -At -h /var/run/postgresql -U postgres -d postgres -c "$1" 2>/dev/null
}
# This server's own control file, as pg_controldata says it: what Patroni
# starts a standby from (below).
control() {
  timeout "$pass" pg_controldata "$PGDATA" 2>/dev/null
}
# A record-read replica (contract v30, stage C): its tags -- nosync,
# nofailover -- laid over the static half, for this member alone.
# And for every member one tag of its own pod (consensus 1227x, point 1):
# the two settings read only at start as this pod's own environment gives
# them (PATRONI_DYNAMIC), and the number of members the release had this
# pod started under (the chart's `members`, read once, here). GET /cluster
# lists it of each member, and by it a leader knows the roll that lowered
# such a setting is over (below). Written in the one `tags` block of the
# config Patroni is started on, never in the mounted patroni.yml: that is
# the release's, not this pod's, and Patroni reads its file again at each
# reload, so an old pod would publish the new release's values.
made=$(python3 -c '
import json, sys
held = (json.loads(sys.argv[1]).get("postgresql") or {}).get("parameters") or {}
print("max_connections=%s max_locks_per_transaction=%s members=%s" % (
    held.get("max_connections"), held.get("max_locks_per_transaction"), "".join(sys.argv[2].split())))
' "${PATRONI_DYNAMIC}" "$(cat /etc/patroni/members 2>/dev/null || true)" 2>/dev/null || true)
config=/tmp/patroni.yml
{
  cat /etc/patroni/patroni.yml
  echo "tags:"
  if [ -f "/etc/patroni/read-replica-${POD_NAME}" ]; then
    grep -v '^tags:' "/etc/patroni/read-replica-${POD_NAME}" || true
  fi
  echo "  meridian-pod: \"${made}\""
} > /tmp/patroni.yml
patroni "$config" &
pid=$!
trap 'kill -TERM "$pid" 2>/dev/null; wait "$pid"; exit $?' TERM INT
(
  for _ in $(seq 1 300); do
    if api "$pass" liveness -o /dev/null 2>/dev/null; then
      if api "$pass" config -o /dev/null -u "patroni:${PATRONI_RESTAPI_PASSWORD}" -X PATCH \
          -H 'Content-Type: application/json' --data "${PATRONI_DYNAMIC}" 2>/dev/null; then
        echo "database.sh: Patroni's dynamic settings held to the chart's"
        # A setting Postgres reads only as it starts -- max_connections,
        # counted from what the chart deploys, which raising a count
        # (writer groups, members) raises -- changed by the PATCH leaves
        # servers running on the old one, pending a restart nothing else
        # asks for: a primary still at the old count refuses the new pods'
        # connections, and every migration waits for a server allowing the
        # new one (PR CI 43648472142, ha: 220 of 303 from the writer
        # groups' upgrade on, the roll having made the first member it
        # restarted the leader before Patroni said its restart was
        # pending). So the cluster applies it, as an upgrade's own work,
        # for as long as this member runs: a standby restarts, one at a
        # time -- every other member running, the lowest name first -- and
        # the leader last, by a switchover to a standby already restarted
        # -- only while every other member runs -- then restarts as a
        # standby itself; a leader with no standby to
        # hand over to restarts in place. Each member decides for itself
        # from the cluster's own view (`decide`), so no two act at once.
        #
        # That order applies a setting raised. One lowered goes the other
        # way round, because a standby cannot run below its primary: Patroni
        # starts it on the higher value its control file holds of the
        # primary and holds its restart pending again, so no handover
        # applies a lowering -- whichever standby is promoted still runs
        # high -- and a standby restarted before its leader restarts for
        # nothing, each time (consensus 1227v, point 2; shown over Patroni
        # 4.0.6 in the image). So, each member comparing what its own
        # server runs on with the settings the cluster holds, and reading
        # of the others why Patroni says each is pending (GET /cluster
        # gives every setting's old and new value):
        #   1. Raised only: as above.
        #   2. Lowered only -- the leader runs above the held value of some
        #      setting and below none: the leader restarts in place, first,
        #      no handover, not waiting for a standby pending only for a
        #      lowering. Only where the roll that lowered it is over: its
        #      own pod's tag (above) gives the held values, every listed
        #      member carries that same tag, member 0 -- the last a roll
        #      replaces -- is listed with it, and as many members are listed
        #      as the tag counts. And only where /cluster does not say
        #      pause, and this server's own pg_stat_replication shows in
        #      state streaming, by application_name (Patroni gives a standby
        #      its member's name), every listed member not tagged both
        #      nosync and nofailover: Patroni's list is each pod's last
        #      word, which a pod on a dead node keeps.
        #   3. A standby that differs only by running above restarts for it
        #      only where its own control file, read in that pass
        #      (pg_controldata: `max_connections setting`,
        #      `max_locks_per_xact setting`), holds no more than the held
        #      value of every setting it runs above: Patroni starts it from
        #      that file (4.0.6, postgresql/config.py 1348-1363), and the
        #      file takes the leader's lower value when the standby has
        #      replayed the restarted leader's record of it (shown over two
        #      servers in the image). Until then it waits, saying why once,
        #      whoever says pending. It is never restarted for whatever
        #      Patroni holds: where Patroni says nothing pending it is asked
        #      to look again. And it restarts only while the leader is
        #      listed running and every other standby not tagged both nosync
        #      and nofailover is listed streaming, then by the standbys'
        #      order. Still above after a restart Patroni answered, its
        #      control file at or below, it says so once and is not asked
        #      again while this member runs (`lowered`, below).
        #   4. One raised, one lowered: the raise first by 1, a standby
        #      pending only for the lowering holding up nobody, then the
        #      lowering by 2 and 3. Never the leader first while a standby
        #      is still pending anything raised.
        # A member tagged both nosync and nofailover -- a record-read replica
        # -- is in no quorum and holds back no leader, down or not: not a
        # raise's handover, not a lowering's restart in place. Every other
        # member does (consensus 1227x, 1).
        #
        # Whether a restart is pending here is asked of Postgres itself as
        # well as of Patroni (PR CI 43669650813, ha: the member the roll
        # restarted first took the PATCH while it was still starting,
        # "restarting after failure in progress", and became the leader;
        # Postgres said "max_connections cannot be changed without
        # restarting the server" at each reload from then on, and this loop
        # did nothing for the twelve minutes the run went on -- the
        # migrations gave up waiting for 303 again, so no P1 head and no
        # database 1). And a member that waits says why, once for each
        # reason, where it said nothing.
        #
        # And of what the server runs on (PR CI 52164723681, reconfigure,
        # ha -> tolerant: member 0, a new pod, ran on ha's 303 and 512 to
        # the end and was never restarted). Patroni takes a change of the
        # dynamic settings while its server is not yet "running" by keeping
        # the new values for the next start alone: it writes no
        # postgresql.conf, reloads nothing and holds no restart pending
        # (4.0.6, postgresql/config.py reload_config), and is given the same
        # settings no second time. So neither says pending, for good, of a
        # server started on the old ones a moment before. What a server
        # runs on is known to its own member alone, and no other waits for
        # it or keeps from handing over to it. So a member whose server
        # runs on another value of a setting read only at start than the
        # cluster holds now, Patroni saying nothing pending for it,
        # restarts nothing of itself: it asks its own Patroni to look again
        # (POST /reload: on a running server reload_config then compares
        # pg_settings with the settings it kept, writes them and holds the
        # restart pending), every member sees that, and the order above does
        # the rest. Compared with Patroni's dynamic settings as its API
        # gives them at each pass, never with this pod's own
        # (PATRONI_DYNAMIC), which in a roll is the old release's on every
        # member not yet replaced, long after it restarted onto the new.
        decide='
import json, sys
me = sys.argv[1]
cluster = json.load(sys.stdin)
members = cluster.get("members", [])
here = len(sys.argv) > 2 and sys.argv[2] not in ("", "0")
# What this server runs on ("name=value ...", nothing where it does not
# answer) against the dynamic settings the cluster holds now, of the same
# names (Patroni, asked for its /config; nothing where it does not answer,
# or holds no parameters).
# Which way a setting goes for a server: "lowered" where it runs above what
# it is to run on, "raised" where below, "?" where that cannot be told.
def way(runs_on, held):
    try:
        runs_on, held = int(str(runs_on)), int(str(held))
    except (TypeError, ValueError):
        return "?"
    return "lowered" if runs_on > held else "raised" if runs_on < held else "?"
# And the ways of everything Patroni says a member is pending for, by the old
# and new value it gives of each setting; "?" where it gives none.
def ways(m):
    if not m.get("pending_restart"):
        return set()
    reason = m.get("pending_restart_reason")
    if not isinstance(reason, dict) or not reason:
        return {"?"}
    return {way(v.get("old_value"), v.get("new_value")) if isinstance(v, dict) else "?" for v in reason.values()}
differs = False
runs = {}
given = {}
apart = set()
try:
    given = (json.loads(sys.argv[4]).get("postgresql") or {}).get("parameters") or {}
    runs = dict(pair.split("=", 1) for pair in sys.argv[3].split() if "=" in pair)
    apart = {way(value, given[name]) for name, value in runs.items()
             if name in given and str(given[name]) != value}
    differs = bool(apart)
except (IndexError, ValueError, AttributeError, TypeError):
    pass
mine = next((m for m in members if m.get("name") == me), None)
if not mine or not (mine.get("pending_restart") or here):
    print("reload" if mine and differs else "none"); sys.exit()
# This member differs only by running above: by its own server against the
# settings held, and by the reason Patroni gives (all there is where the
# server does not answer).
lowered = (apart | ways(mine)) == {"lowered"}
# Asked of Patroni where it says so itself; where only Postgres does, a
# restart Patroni is asked for whatever it holds pending.
restart = "restart" if mine.get("pending_restart") else "restart-whatever"
switchover = "switchover" if mine.get("pending_restart") else "switchover-whatever"
others = [m for m in members if m.get("name") != me]
leading = ("leader", "standby_leader")
def healthy(m):
    return m.get("state") in ("running", "streaming")
def named(some):
    return ", ".join("%s (%s)" % (m.get("name"), m.get("state")) for m in some)
# In no quorum, so holding back no leader: tagged both nosync and nofailover.
def aside(m):
    tags = m.get("tags") or {}
    return bool(tags.get("nosync") and tags.get("nofailover"))
# The two settings the control file holds, as this server runs above them:
# both where it does not answer.
both = ("max_connections", "max_locks_per_transaction")
above = [name for name in both if way(runs.get(name), given.get(name)) == "lowered"] or list(both)
def file_holds(name):
    try:
        return int(runs["file_" + name]) <= int(str(given[name]))
    except (KeyError, TypeError, ValueError):
        return False
leaders = [m for m in others if m.get("role") in leading]
earlier = [m for m in others if m.get("pending_restart") and m.get("role") not in leading and m.get("name", "") < me]
if mine.get("role") in leading:
    standbys = [m for m in others if m.get("role") not in leading]
    quorum = [m for m in others if not aside(m)]
    # A standby pending only for a lowering waits for this leader, not the
    # leader for it; one pending anything else, or not saying what, first.
    pending = [m for m in standbys if m.get("pending_restart") and ways(m) != {"lowered"}]
    if pending:
        print("wait: the leader, after each standby still pending its own: " + named(pending))
    elif lowered:
        once = "wait: the leader, to restart in place for a lowered setting once "
        tag = (mine.get("tags") or {}).get("meridian-pod")
        made = dict(pair.split("=", 1) for pair in str(tag or "").split() if "=" in pair)
        apart = [m for m in others if (m.get("tags") or {}).get("meridian-pod") != tag]
        shown = set(runs.get("streams", "").split(","))
        unshown = [m for m in quorum if m.get("name") not in shown]
        if not tag or any(made.get(name) != str(given.get(name)) for name in both):
            print(once + "its own pod is of the release that lowered it (its tag: %s)" % (tag,))
        elif apart:
            print(once + "every listed member\x27s pod is of the release its own is: " + named(apart))
        elif not any(m.get("name") == me.rsplit("-", 1)[0] + "-0" for m in members):
            print(once + "member 0 is listed")
        elif made.get("members") != str(len(members)):
            print(once + "as many members are listed as its pod was made for: %d of %s"
                  % (len(members), made.get("members")))
        elif cluster.get("pause"):
            print(once + "the cluster is not paused")
        elif unshown:
            print(once + "this server shows them streaming from it: " + named(unshown))
        else:
            print(restart)
    elif not any(not (m.get("tags") or {}).get("nofailover") for m in standbys):
        print(restart)
    elif all(healthy(m) for m in quorum):
        print(switchover)
    else:
        # Every other member of the quorum, not one of them: the leader
        # stepping down beside a member already down would be the second.
        print("wait: the leader, to hand over once every other member runs: "
              + named([m for m in quorum if not healthy(m)]))
elif lowered and not mine.get("pending_restart"):
    print("reload")
elif lowered and not all(file_holds(name) for name in above):
    print("wait: a standby running above what the cluster holds, until its own control file holds no more than "
          "the held value of: " + ", ".join(name for name in above if not file_holds(name)))
elif lowered and not (leaders and all(m.get("state") == "running" for m in leaders)):
    print("wait: a standby running above what the cluster holds, until the leader is listed running"
          + (": " + named(leaders) if leaders else ""))
elif lowered and not all(m.get("state") == "streaming" for m in others if m not in leaders and not aside(m)):
    print("wait: a standby running above what the cluster holds, until every other standby streams: "
          + named([m for m in others if m not in leaders and not aside(m) and m.get("state") != "streaming"]))
elif lowered:
    print("wait: a standby, after the standbys named before it" if earlier else "restart-lowered")
elif not all(healthy(m) for m in others):
    print("wait: a standby, until every other member runs: "
          + named([m for m in others if not healthy(m)]))
elif any(ways(m) != {"lowered"} for m in earlier):
    # For a raise, one named before that is pending only for a lowering is
    # not waited for: it waits itself, for its control file.
    print("wait: a standby, after the standbys named before it")
else:
    print(restart)
'
        # Where only Postgres says so, once for as long as this member
        # runs: such a restart or handover is never asked again and again.
        # Where Patroni says so itself nothing bounds a raise's; a standby's
        # restart for a lowered setting that Patroni answered and that left
        # the server above, its control file at or below, is said once and
        # not asked again while this member runs. One Patroni did not answer
        # in time is not counted: it is asked again at the next pass. And a
        # member seen back on what the cluster holds restarts for the next
        # lowering as for the first.
        # And a server still on another value after Patroni looked again,
        # or after a restart, is said once; so is one whose Postgres still
        # says pending after the one restart or handover asked for that.
        waited=""
        whatever=""
        lowered=""
        looked=""
        still=""
        while sleep 10; do
          # As this member's own server says it: the settings it holds
          # pending a restart, none where it does not answer.
          here=$(asked 'select count(*) from pg_settings where pending_restart' || echo 0)
          # And the two settings read only at start that the chart gives,
          # as this server runs on them, and the cluster's dynamic settings
          # as Patroni holds them now.
          # With the members it shows streaming from it, by the names
          # Patroni gives them (none on a standby).
          runs=$(asked "select name || '=' || setting from pg_settings where name in ('max_connections', 'max_locks_per_transaction') union all select 'streams=' || coalesce(string_agg(application_name, ','), '') from pg_stat_replication where state = 'streaming'" \
            | tr '\n' ' ' || true)
          # And the same two as this server's control file holds them
          # (`file_...`), nothing where it is not read.
          file=$(control | sed -n 's/^max_connections setting: */file_max_connections=/p; s/^max_locks_per_xact setting: */file_max_locks_per_transaction=/p' \
            | tr '\n' ' ' || true)
          held=$(api "$pass" config 2>/dev/null || true)
          said=$(api "$pass" cluster 2>/dev/null | python3 -c "$decide" "${PATRONI_NAME}" "${here:-0}" "${runs}${file}" "${held}" 2>/dev/null) || continue
          case "$said" in
          *-whatever)
            if [ -n "$whatever" ]; then
              if [ "$whatever" = asked ]; then
                echo "database.sh: this server's Postgres still says a setting read only at start is pending, after the restart or handover asked for it once; not asked again" >&2
                whatever=said
              fi
              continue
            fi
            ;;
          esac
          case "$said" in
          restart-lowered)
            if [ -n "$lowered" ]; then
              if [ "$lowered" = asked ]; then
                echo "database.sh: this standby still runs above what the cluster holds after its restart for a lowered setting, its control file at or below (${runs}${file}); not asked again while this member runs" >&2
                lowered=said
              fi
              continue
            fi
            ;;
          none)
            if [ -n "$runs" ]; then lowered=""; fi
            ;;
          esac
          case "$said" in
          reload)
            if [ -n "$looked" ] && [ -z "$still" ]; then
              echo "database.sh: this server still runs on another value of a setting read only at start than the cluster holds (${runs}), after Patroni was asked to look again or to restart; asked at each pass" >&2
              still=said
            fi
            if api "$pass" reload -o /dev/null -u "patroni:${PATRONI_RESTAPI_PASSWORD}" -X POST 2>/dev/null; then
              if [ -z "$looked" ]; then
                echo "database.sh: this server runs on another value of a setting read only at start than the cluster holds (${runs}) and no restart is pending; Patroni asked to look again"
              fi
              looked=asked
            fi
            ;;
          wait*)
            if [ "$said" != "$waited" ]; then
              echo "database.sh: a setting read only at start is pending here; ${said}"
              waited=$said
            fi
            ;;
          restart|restart-whatever|restart-lowered)
            pending='{"restart_pending": true}'
            if [ "$said" = restart-whatever ]; then pending='{}'; fi
            answered=0
            api "$act" restart -o /dev/null -u "patroni:${PATRONI_RESTAPI_PASSWORD}" -X POST \
              -H 'Content-Type: application/json' --data "$pending" 2>/dev/null || answered=$?
            if [ "$answered" = 0 ]; then
              echo "database.sh: restarted for a setting read only at start"
              looked=asked
              if [ "$said" = restart-whatever ]; then whatever=asked; fi
              if [ "$said" = restart-lowered ]; then lowered=asked; waited=""; fi
            elif [ "$answered" = 28 ] && [ "$said" = restart-lowered ]; then
              # curl's own: the time ran out. For a lowering not counted.
              echo "database.sh: a setting read only at start is pending and Patroni did not answer the restart asked of it in ${act} s; asked again at the next pass" >&2
            elif [ "$answered" = 28 ]; then
              # Taken as asked, since Patroni may be at it still.
              echo "database.sh: a setting read only at start is pending and Patroni did not answer the restart asked of it in ${act} s; taken as asked" >&2
              looked=asked
              if [ "$said" = restart-whatever ]; then whatever=asked; fi
            else
              echo "database.sh: a setting read only at start is pending and the restart was refused; asked again" >&2
            fi
            ;;
          switchover|switchover-whatever)
            answered=0
            api "$act" switchover -o /dev/null -u "patroni:${PATRONI_RESTAPI_PASSWORD}" -X POST \
              -H 'Content-Type: application/json' --data "{\"leader\": \"${PATRONI_NAME}\"}" 2>/dev/null || answered=$?
            if [ "$answered" = 0 ]; then
              echo "database.sh: handed the leader to a standby already restarted, to restart for a setting read only at start"
              if [ "$said" = switchover-whatever ]; then whatever=asked; fi
            elif [ "$answered" = 28 ]; then
              echo "database.sh: a setting read only at start is pending and Patroni did not answer the handover asked of it in ${act} s; taken as asked" >&2
              if [ "$said" = switchover-whatever ]; then whatever=asked; fi
            else
              echo "database.sh: a setting read only at start is pending and the switchover was refused; asked again" >&2
            fi
            ;;
          esac
        done
        exit 0
      fi
    fi
    sleep 2
  done
  echo "database.sh: Patroni's dynamic settings could not be set; it keeps its own" >&2
) &
wait "$pid"
