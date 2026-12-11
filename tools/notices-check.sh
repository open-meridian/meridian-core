#!/usr/bin/env bash
# An image ships core's LICENSE and NOTICE and its third-party notices (S10),
# read from the built image as it runs rather than trusted to the Dockerfile:
#
#   tools/notices-check.sh <image ref> <image name>
#
# The LICENSE and NOTICE byte for byte this checkout's; THIRD_PARTY_NOTICES
# generated (its first line names the image, as tools/notices/generate.sh
# and tools/notices/alpine.sh write it) and naming at least one package.
# Needs a shell in the image: the harness, which has none, is read with
# `docker cp` where it is checked.
set -euo pipefail
[ "$#" -eq 2 ] || { echo "usage: notices-check.sh <image ref> <image name>" >&2; exit 2; }
ref=$1 name=$2
here=$(cd "$(dirname "$0")/.." && pwd)
doc=/usr/share/doc/meridian
read_file() { docker run --rm --entrypoint sh "$ref" -c "cat $doc/$1"; }
for f in LICENSE NOTICE; do
	read_file "$f" | cmp -s - "$here/$f" \
		|| { echo "notices-check: $ref's $doc/$f is not this checkout's $f" >&2; exit 1; }
done
notices=$(read_file THIRD_PARTY_NOTICES) \
	|| { echo "notices-check: $ref ships no $doc/THIRD_PARTY_NOTICES" >&2; exit 1; }
first=$(head -n 1 <<<"$notices")
[ "$first" = "Third-party notices: the $name image" ] || [ "${first#Third-party notices: the $name image}" != "$first" ] \
	|| { echo "notices-check: $ref's THIRD_PARTY_NOTICES begins '$first', not as the generator writes it for $name" >&2; exit 1; }
count=$(sed -nE 's/^(Crates|Packages) \(([0-9]+)\):$/\2/p' <<<"$notices" | head -n 1)
[ "${count:-0}" -gt 0 ] \
	|| { echo "notices-check: $ref's THIRD_PARTY_NOTICES lists no crate or package" >&2; exit 1; }
echo "notices-check: $ref ships core's LICENSE and NOTICE and its third-party notices ($count listed)"
