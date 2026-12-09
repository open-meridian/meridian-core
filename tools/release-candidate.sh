#!/usr/bin/env bash
# The release candidate (ruling 1071): the runtime and analytics images built
# once, by the CI run that tests the tree main will hold, and published by
# promotion, never by a second build.
#
#   release-candidate.sh version
#       the release the run builds, <series>.<ci run number>+<commit>, and
#       the tree it builds, as `version=` and `tree=` lines for
#       $GITHUB_OUTPUT. The commit is the one the branch carried: the second
#       parent of the merge CI checks out, by its first 7 characters, as
#       publish names it (tools/ci_tier.py COMMIT_ABBREV), never by git's
#       own length, which grows with a checkout's objects.
#   release-candidate.sh pushed <local image> <repository>
#       the digest the build that loaded the local image pushed it at, by
#       digest and no tag (the Makefile's CANDIDATE_REGISTRY): refused unless
#       the image there has the local image's layers, the image this run's
#       jobs test.
#   release-candidate.sh tag [--proof <file>] <tree> <repository> <digest>...
#       the digests, one per architecture, as one manifest list tagged
#       tested-<tree>: only once every required check of the run is green.
#       With --proof, the list carries the file's `key=value` lines as its
#       annotations: the run's record that every job passed on this tree
#       (tools/ci_tier.py proof), which the merge queue reads. A file with
#       no lines tags as without it, and a tag written again without a
#       proof carries none.
#   release-candidate.sh read <tree> <repository>
#       the list tested-<tree>, as one line of JSON: its annotations and the
#       version its images say. Fails where there is none, or the registry
#       does not answer.
#   release-candidate.sh withdraw <tree> <repository>
#       the list tested-<tree> tagged again from the same images with no
#       proof, and read back to carry none, a bounded number of tries: so a
#       tree a run failed a job on is not reused. Passes where there is no
#       list or it carries no proof; fails where the proof is still there.
#   release-candidate.sh promote <tree> <commit> <repository>...
#       publish's: each repository's list tested-<tree> tagged <commit> and
#       latest, with no rebuild. Every list is read first, by its digest,
#       with the version its images say, and tagged by the digest read:
#       no tag is moved unless every repository has a candidate and all
#       say one version, which names <commit>. A run of ci that tests a
#       tree again tags its candidates one repository after the other, so
#       a pair that says two versions is read again, a bounded number of
#       tries. Refused when no green run tested that tree. Prints the
#       version the images say.
#
# Only in CI, logged in to the registry.

set -euo pipefail

label='org.opencontainers.image.version'
proof='dev.open-meridian.ci.proof.'

case "${1:-}" in
  version)
    series=$(awk '/^version:/ {print $2}' deploy/chart/Chart.yaml)
    if git rev-parse -q --verify 'HEAD^2' >/dev/null; then carried=HEAD^2; else carried=HEAD; fi
    echo "version=${series%.*}.${GITHUB_RUN_NUMBER:?}+$(git rev-parse --short=7 "$carried")"
    echo "tree=$(git rev-parse 'HEAD^{tree}')"
    ;;
  pushed)
    [ $# -eq 3 ] || { echo "usage: $0 pushed <local image> <repository>" >&2; exit 2; }
    local=$2 repo=$3
    meta=".candidate-${repo##*/}.json"
    [ -s "$meta" ] || { echo "release-candidate: no $meta; was the image built with CANDIDATE_REGISTRY?" >&2; exit 1; }
    digest=$(jq -r '."containerimage.digest"' "$meta")
    [ -n "$digest" ] && [ "$digest" != null ] || { echo "release-candidate: $meta names no digest" >&2; exit 1; }
    # The layers pushed, by their uncompressed digests, against the image the
    # run's jobs test: the same, or the candidate is not what was tested.
    pushed=$(docker buildx imagetools inspect --format '{{json .Image}}' "$repo@$digest" \
      | jq -c '(if has("rootfs") then . else (to_entries | map(select(.key | test("^linux/"))) | .[0].value) end) | .rootfs.diff_ids')
    tested=$(docker image inspect --format '{{json .RootFS.Layers}}' "$local" | jq -c .)
    [ "$pushed" = "$tested" ] || { echo "release-candidate: $repo@$digest is not $local, the image tested: its layers differ" >&2; exit 1; }
    echo "release-candidate: $local is $repo@$digest, pushed untagged" >&2
    echo "$digest"
    ;;
  tag)
    shift
    annotations=()
    if [ "${1:-}" = --proof ]; then
      [ $# -ge 2 ] || { echo "usage: $0 tag [--proof <file>] <tree> <repository> <digest>..." >&2; exit 2; }
      while IFS= read -r line; do
        [ -n "$line" ] && annotations+=(--annotation "index:$line")
      done < "$2"
      shift 2
    fi
    [ $# -ge 3 ] || { echo "usage: $0 tag [--proof <file>] <tree> <repository> <digest>..." >&2; exit 2; }
    tree=$1 repo=$2
    shift 2
    sources=()
    for digest in "$@"; do sources+=("$repo@$digest"); done
    docker buildx imagetools create ${annotations[@]+"${annotations[@]}"} -t "$repo:tested-$tree" "${sources[@]}"
    echo "release-candidate: $repo:tested-$tree is $(printf '%s ' "$@")${annotations[0]:+, with the proof of its tree}"
    ;;
  read)
    [ $# -eq 3 ] || { echo "usage: $0 read <tree> <repository>" >&2; exit 2; }
    tree=$2 repo=$3
    raw=$(docker buildx imagetools inspect --raw "$repo:tested-$tree") \
      || { echo "release-candidate: $repo:tested-$tree could not be read" >&2; exit 1; }
    image=$(docker buildx imagetools inspect --format '{{json .Image}}' "$repo:tested-$tree") \
      || { echo "release-candidate: $repo:tested-$tree's image could not be read" >&2; exit 1; }
    version=$(echo "$image" \
      | jq -r --arg l "$label" '(if has("rootfs") then . else (to_entries | map(select(.key == "linux/amd64")) | .[0].value) end) | .config.Labels[$l] // ""')
    echo "$raw" | jq -c --arg v "$version" '{annotations: (.annotations // {}), version: $v}'
    ;;
  withdraw)
    [ $# -eq 3 ] || { echo "usage: $0 withdraw <tree> <repository>" >&2; exit 2; }
    tree=$2 repo=$3 tries=3
    said=$(mktemp)
    for try in $(seq 0 "$tries"); do
      [ "$try" = 0 ] || sleep "${WITHDRAW_PAUSE:-5}"
      if raw=$(docker buildx imagetools inspect --raw "$repo:tested-$tree" 2>"$said"); then
        if ! echo "$raw" | jq -e --arg p "$proof" '(.annotations // {}) | keys | any(startswith($p))' >/dev/null; then
          echo "release-candidate: $repo:tested-$tree carries no proof" >&2
          exit 0
        fi
        [ "$try" = "$tries" ] && break
        # The same images, by digest, tagged again with no annotation.
        sources=()
        for digest in $(echo "$raw" | jq -r '.manifests[].digest'); do sources+=("$repo@$digest"); done
        docker buildx imagetools create -t "$repo:tested-$tree" ${sources[@]+"${sources[@]}"} || true
      elif grep -qiE 'not found|manifest unknown' "$said"; then
        echo "release-candidate: $repo has no tested-$tree: no proof to withdraw" >&2
        exit 0
      fi
    done
    echo "release-candidate: $repo:tested-$tree still carries the proof of tree $tree: re-queue only on a new head commit" >&2
    exit 1
    ;;
  promote)
    [ $# -ge 4 ] || { echo "usage: $0 promote <tree> <commit> <repository>..." >&2; exit 2; }
    tree=$2 commit=$3 tries=3
    shift 3
    for try in $(seq 0 "$tries"); do
      [ "$try" = 0 ] || sleep "${PROMOTE_PAUSE:-5}"
      digests=() versions=() agreed=1
      for repo in "$@"; do
        # The list by its digest, and the version of that digest's images:
        # what is tagged below is what was read here, whatever the tag
        # names by then.
        digest=$(docker buildx imagetools inspect --format '{{json .Manifest}}' "$repo:tested-$tree" 2>/dev/null \
          | jq -r '.digest // ""') || digest=""
        [ -n "$digest" ] \
          || { echo "release-candidate: no run of ci tested tree $tree green, so $repo has no candidate for it: nothing is published" >&2; exit 1; }
        version=$(docker buildx imagetools inspect --format '{{json .Image}}' "$repo@$digest" \
          | jq -r --arg l "$label" '(if has("rootfs") then . else (to_entries | map(select(.key == "linux/amd64")) | .[0].value) end) | .config.Labels[$l]')
        case "$version" in
          *+"$commit") ;;
          *) echo "release-candidate: $repo:tested-$tree says version '$version', which does not name $commit: nothing is published" >&2; exit 1 ;;
        esac
        [ "$version" = "${versions[0]:-$version}" ] || agreed=0
        digests+=("$digest") versions+=("$version")
      done
      [ "$agreed" = 0 ] || break
      echo "release-candidate: the candidates of tree $tree say ${versions[*]}: read again once a run of ci has tagged them all" >&2
    done
    if [ "$agreed" = 0 ]; then
      i=0
      for repo in "$@"; do
        echo "::error::the ${repo##*/} candidate of tree $tree says ${versions[$i]}"
        i=$((i + 1))
      done >&2
      echo "release-candidate: the candidates of tree $tree do not say one version: no tag is moved" >&2
      exit 1
    fi
    i=0
    for repo in "$@"; do
      docker buildx imagetools create -t "$repo:$commit" -t "$repo:latest" "$repo@${digests[$i]}" >&2
      echo "release-candidate: $repo:$commit and latest are tested-$tree, ${digests[$i]}, ${versions[$i]}" >&2
      i=$((i + 1))
    done
    echo "${versions[0]}"
    ;;
  *)
    echo "usage: $0 version | pushed | tag | read | withdraw | promote" >&2
    exit 2
    ;;
esac
