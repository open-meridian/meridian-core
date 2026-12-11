#!/usr/bin/env bash
# The third-party notices of the Rust binaries an image ships (S10; decisions
# log 2026-12-11, Q64), generated in the image's build from Cargo.lock and the
# crates' own packages, never written by hand:
#
#   tools/notices/generate.sh <out file> <title> <binary>...
#
# Run in Dockerfile's `notices` stage, in the release build's workspace, with
# its cargo registry and the binaries built: each binary is found by its
# target's name in the workspace, and the crates it is built from are its
# package's normal dependency graph for this machine's target, the one the
# build compiled for, with no build or dev dependency (`cargo tree -e
# normal`). cargo-about (tools/notices/about.toml) reads the licences of the
# workspace's graph once, and only those crates' are kept. Into the file go
#
#   - every crate of those graphs that is not this workspace's own, with its
#     licence, and each licence text once with the crates it covers
#     (tools/notices/render.jq);
#   - each crate's own NOTICE files, as its package carries them;
#   - for a crate whose licence cargo-about could fill only from the standard
#     text, the licence files its package does carry;
#   - tools/notices/extra.tsv's rows for crates in the graphs: a file a
#     package carries where no rule above finds it, or one its upstream
#     publishes and its package omits, kept here verbatim under its crate's
#     version (S10 fails once Cargo.lock moves that crate).
#
# And beside the file, rust-std/: the Rust standard library's copyright
# notices, as the toolchain that compiled the binaries ships them, and of
# that toolchain's licence texts those the notices name
# (tools/notices/rust-std-licences.sh).
#
# Offline: nothing is fetched while it runs, so it says what the packages
# carry; a crate packaged without its licence file is given the licence's
# standard text, and said to be.
set -euo pipefail

[ "$#" -ge 3 ] || { echo "usage: generate.sh <out file> <title> <binary>..." >&2; exit 2; }
out=$1 title=$2
shift 2
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
target=$(rustc -vV | sed -n 's/^host: //p')
tool="cargo-about $(cargo-about --version | awk '{print $2}')"
# Its working files stay in the build stage, which no image ships.
work=$(mktemp -d)
mkdir "$work/about"

cargo metadata --format-version 1 --no-deps --locked --offline --manifest-path "$root/Cargo.toml" >"$work/workspace.json"
# Each binary's crates, by name and version: its package's graph as the
# build resolves it for that package alone.
for bin in "$@"; do
	package=$(jq -r --arg bin "$bin" '
		[.packages[] | select(any(.targets[]; .name == $bin and (.kind | index("bin")))) | .name]
		| if length == 1 then .[0] else error("no one package of the workspace builds \($bin)") end' "$work/workspace.json")
	cargo tree --offline --locked --manifest-path "$root/Cargo.toml" -p "$package" -e normal \
		--target "$target" --prefix none --format '{p}' \
		| awk 'NF >= 2 { sub(/^v/, "", $2); print $1 "\t" $2 }'
done | LC_ALL=C sort -u >"$work/graph.tsv"
[ -s "$work/graph.tsv" ] || { echo "generate.sh: no crate in the graphs of $*" >&2; exit 1; }
# The licences of the workspace's graph, once (cargo-about reads every
# licence file of a graph, the most of the time this takes), kept to those
# crates.
cargo-about generate --format json --fail --offline --locked --target "$target" \
	-c "$here/about.toml" -m "$root/Cargo.toml" --workspace >"$work/workspace-about.json"
jq --rawfile graph "$work/graph.tsv" '
	($graph | split("\n") | map(select(. != "")) | map({key: ., value: true}) | from_entries) as $in
	| def kept: $in["\(.name)\t\(.version)"] == true;
	  .crates |= map(select(.package | kept))
	| .licenses |= (map(.used_by |= map(select(.crate | kept))) | map(select(.used_by | length > 0)))' \
	"$work/workspace-about.json" >"$work/about/graph.json"
# Every crate of the graphs is one cargo-about read, or the notices would
# leave one out.
jq -r '.crates[].package | "\(.name)\t\(.version)"' "$work/about/graph.json" | LC_ALL=C sort -u >"$work/read.tsv"
left=$(LC_ALL=C comm -23 "$work/graph.tsv" "$work/read.tsv" | tr '\t' ' ' | paste -sd, -)
[ -z "$left" ] || { echo "generate.sh: cargo-about read no licence for $left" >&2; exit 1; }

mkdir -p "$(dirname "$out")"
jq -r -s --arg title "$title" --arg bins "$*" --arg target "$target" --arg tool "$tool" \
	-f "$here/render.jq" "$work"/about/*.json >"$out"

# Every third-party crate: name, version, its package's directory, and 1
# where a licence of it was filled from the standard text.
jq -r -s '
	(map(.licenses[] | select(.source_path == null) | .used_by[].crate.id) | unique) as $standard
	| map(.crates[].package | select(.source != null)) | unique_by(.id) | sort_by(.name, .version)[]
	| [.name, .version, (.manifest_path | sub("/Cargo.toml$"; "")),
	   (if (.id as $id | $standard | index($id)) then 1 else 0 end)] | @tsv' \
	"$work"/about/*.json >"$work/crates.tsv"

files=0
carried() {
	{
		printf '\n================================================================================\n'
		printf '%s %s: %s\n' "$1" "$2" "$3"
		printf '================================================================================\n\n'
		cat "$4"
	} >>"$out"
	files=$((files + 1))
}
printf '\n\nNotice and licence files of the crates\n' >>"$out"
while IFS=$'\t' read -r name version dir standard; do
	for f in "$dir"/NOTICE* "$dir"/notice*; do
		[ -f "$f" ] && carried "$name" "$version" "${f##*/}" "$f"
	done
	if [ "$standard" = 1 ]; then
		for f in "$dir"/LICENSE* "$dir"/LICENCE* "$dir"/COPYING* "$dir"/COPYRIGHT*; do
			[ -f "$f" ] && carried "$name" "$version" "${f##*/}" "$f"
		done
	fi
done <"$work/crates.tsv"
while IFS=$'\t' read -r name version file why; do
	case "$name" in '' | '#'*) continue ;; esac
	dir=$(awk -F'\t' -v n="$name" -v v="$version" '$1 == n && $2 == v { print $3 }' "$work/crates.tsv")
	[ -n "$dir" ] || continue
	case "$file" in
		crate:*) path="$dir/${file#crate:}" ;;
		*) path="$root/$file" ;;
	esac
	[ -f "$path" ] || { echo "generate.sh: extra.tsv names $file for $name $version, which is not there" >&2; exit 1; }
	carried "$name" "$version" "$why" "$path"
done <"$here/extra.tsv"

sysroot=$(rustc --print sysroot)
mkdir -p "$(dirname "$out")/rust-std"
cp "$sysroot/share/doc/rust/COPYRIGHT-library.html" "$(dirname "$out")/rust-std/"
mkdir -p "$(dirname "$out")/rust-std/licenses"
sh "$here/rust-std-licences.sh" "$sysroot/share/doc/rust" >"$work/rust-std-licences"
while IFS= read -r f; do
	cp "$f" "$(dirname "$out")/rust-std/licenses/"
done <"$work/rust-std-licences"

echo "generate.sh: $out: $(wc -l <"$work/crates.tsv") crates, $files files they carry, for $* on $target" >&2
