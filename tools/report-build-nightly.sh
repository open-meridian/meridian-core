#!/bin/sh
# `report-build-nightly.sh`: S8's nightly on the build host, one scheduled job
# under the build lock (decisions/038). It takes the lock, then runs
# `tools/report_build.py nightly`: the warm-up and each touched crate's runs,
# the table, the figures and their comparison under .gate/report-build/, and
# the medians appended to the private claims ledger. It stops and fails rather
# than hold the lock past REPORT_BUILD_LIMIT_MINUTES (60). It prints nothing
# to any CI surface: it runs on the build host alone.
#
#   REPORT_BUILD_LOCK      the command that takes the build lock and runs the
#                          rest under it (the host's buildlock.sh); required
#   REPORT_BUILD_BASELINE  the baselines file, outside this checkout; required
#   REPORT_BUILD_LEDGER    the claims ledger, outside this checkout; required
#   REPORT_BUILD_REF       where given, this checkout is moved to it first
#                          (detached, after a fetch), and only if it holds no
#                          change of its own
#   REPORT_BUILD_LIMIT_MINUTES  60 unless given
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
: "${REPORT_BUILD_LOCK:?the command that takes the build lock}"
: "${REPORT_BUILD_BASELINE:?the baselines file, outside this checkout}"
: "${REPORT_BUILD_LEDGER:?the claims ledger, outside this checkout}"
if [ -n "${REPORT_BUILD_REF:-}" ]; then
	if [ -n "$(git -C "$root" status --porcelain)" ]; then
		echo "report-build-nightly: $root holds changes of its own; not moved to $REPORT_BUILD_REF" >&2
		exit 1
	fi
	git -C "$root" fetch -q origin
	git -C "$root" checkout -q --detach "$REPORT_BUILD_REF"
fi
label=nightly-$(date -u +%Y-%m-%d)
exec $REPORT_BUILD_LOCK python3 "$root/tools/report_build.py" nightly --label "$label" \
	--baseline "$REPORT_BUILD_BASELINE" --ledger "$REPORT_BUILD_LEDGER" \
	--limit-minutes "${REPORT_BUILD_LIMIT_MINUTES:-60}"
