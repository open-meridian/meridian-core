#!/usr/bin/env bash
# Each image named carries an SPDX bill of materials for linux/amd64 and
# linux/arm64 (ruling 1102): BuildKit's SBOM attestation, read back from the
# registry as anyone reads it, rather than trusted to the build's flag.
#
#   tools/sbom-check.sh <image ref>...
#
# Publish's (.github/workflows/publish.yaml), after each push; logged in to
# the registry where the image is private.
set -euo pipefail
[ "$#" -ge 1 ] || { echo "usage: sbom-check.sh <image ref>..." >&2; exit 2; }
for ref in "$@"; do
	said=$(docker buildx imagetools inspect "$ref" --format '{{ json .SBOM }}')
	for platform in linux/amd64 linux/arm64; do
		version=$(jq -r --arg p "$platform" '.[$p].SPDX.spdxVersion // empty' <<<"$said")
		[ -n "$version" ] || { echo "sbom-check: $ref carries no SPDX bill of materials for $platform" >&2; exit 1; }
		echo "sbom-check: $ref $platform: $version, $(jq -r --arg p "$platform" '.[$p].SPDX.packages | length' <<<"$said") packages"
	done
done
