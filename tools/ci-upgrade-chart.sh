#!/bin/sh
# `ci-upgrade-chart.sh INTO CHART`: the version of CHART the upgrade runs
# start from, on standard output, for a change going into the branch INTO.
#
# The version published last, as `helm show chart` answers it, and nothing
# where it can't be read: the upgrade runs then read it themselves. Where
# tools/ci-upgrade-chart.txt is, the version it pins instead: a stage branch
# that lacks some of main can't be upgraded to from main's newest chart, whose
# databases may be ahead of it, which the preflight refuses as a downgrade.
#
# Exit 1, saying why, where the pin is on a change going into main, where it
# names no version, and where the commit its chart was built from (its
# appVersion) isn't in this checkout's history: an upgrade from a release the
# branch lacks is nobody's. A pinned chart that can't be read is a warning.
# The read's own limit is inside the one ci's step gives the script.
set -eu
here=$(dirname "$0")
into=$1
chart=$2
field() { timeout 40 helm show chart "$@" 2>/dev/null | sed -n "s/^$wanted: *//p" | tr -d '"' || true; }

if [ ! -f "$here/ci-upgrade-chart.txt" ]; then
	wanted=version
	field "$chart"
	exit 0
fi
pin=$(sed -e 's/#.*//' -e 's/[[:space:]]//g' "$here/ci-upgrade-chart.txt" | sed '/^$/d' | head -n 1)
if [ "$into" = main ]; then
	echo "::error::ci-upgrade-chart: a change going into main is upgraded to from the chart published last: delete tools/ci-upgrade-chart.txt" >&2
	exit 1
fi
if ! expr "$pin" : '[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*$' >/dev/null; then
	echo "::error::ci-upgrade-chart: tools/ci-upgrade-chart.txt pins '$pin', no chart version" >&2
	exit 1
fi
wanted=appVersion
commit=$(field "$chart" --version "$pin")
if [ -z "$commit" ]; then
	echo "::warning title=The pinned chart was not read::chart $pin (tools/ci-upgrade-chart.txt) was not read, so its commit was not checked" >&2
elif ! git -C "$here" merge-base --is-ancestor "$commit" HEAD 2>/dev/null; then
	echo "::error::ci-upgrade-chart: chart $pin was built from $commit, which this branch doesn't hold: pin the newest chart whose commit it does (tools/ci-upgrade-chart.txt)" >&2
	exit 1
else
	echo "::notice title=The upgrade runs' chart is pinned::they start from chart $pin, built from $commit, not from the one published last (tools/ci-upgrade-chart.txt)" >&2
fi
echo "$pin"
