#!/bin/sh
# `report-build-nightly.sh`: S8's nightly, as GitHub's runner runs it on a
# schedule (.github/workflows/report-build-nightly.yaml). It runs
# `tools/report_build.py nightly`: the warm-up and each touched crate's runs,
# as `make report-build`, and the figures, the medians, written to
# REPORT_BUILD_FIGURES alone, which the workflow seals to the recipient
# certificate in tools/report-build/ before anything leaves the runner. No
# baseline and no ledger are on the runner: the figures are compared with
# their baselines, and kept, where the sealed file is opened
# (`report_build.py record`). It prints no figure: that it wrote them, and
# the commit, or by name the step it could not measure. It stops and fails
# at REPORT_BUILD_LIMIT_MINUTES: the workflow gives the runner's own, 180.
#
#   REPORT_BUILD_FIGURES        the figures file, outside this checkout; required
#   REPORT_BUILD_LIMIT_MINUTES  60 unless given (the workflow gives 180)
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
: "${REPORT_BUILD_FIGURES:?the figures file, outside this checkout}"
label=nightly-$(date -u +%Y-%m-%d)
exec python3 "$root/tools/report_build.py" nightly --label "$label" --figures "$REPORT_BUILD_FIGURES" \
	--limit-minutes "${REPORT_BUILD_LIMIT_MINUTES:-60}"
