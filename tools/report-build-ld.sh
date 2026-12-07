#!/bin/sh
# ld.lld, timed, for make report-build (Dockerfile.rust's report-toolchain):
# each link's start, end, status and output, appended to /tmp/report-links.log.
out=
prev=
for a in "$@"; do
	[ "$prev" = "-o" ] && out=$a
	prev=$a
done
began=$(date +%s.%N)
/usr/local/libexec/report-build/ld.lld "$@"
status=$?
echo "$began $(date +%s.%N) $status $out" >>/tmp/report-links.log
exit $status
