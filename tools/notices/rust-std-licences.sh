#!/bin/sh
# The licence texts of the Rust standard library, as the toolchain ships
# them: one path a line, for tools/notices/generate.sh.
#
#   tools/notices/rust-std-licences.sh <the toolchain's share/doc/rust>
#
# The toolchain's licenses/ directory holds the texts of the whole
# toolchain (the compiler's, its documentation's, its fonts'), not the
# standard library's alone. COPYRIGHT-library.html names the standard
# library's licences, by identifier, on its "License:" lines: a text of
# licenses/ is taken where its identifier is one of those, and no other
# text is. Each licence it names for the in-tree source files has to have
# its text there, or this fails; a licence it names only for an out-of-tree
# crate may not (that file shows those crates' own licence files itself).
set -eu

[ "$#" -eq 1 ] || { echo "usage: rust-std-licences.sh <share/doc/rust>" >&2; exit 2; }
doc=$1
copyright=$doc/COPYRIGHT-library.html
[ -f "$copyright" ] || { echo "rust-std-licences.sh: no $copyright" >&2; exit 1; }

# Each identifier named, a line each: "in-tree <id>" or "crates <id>".
named=$(awk '
	/The following licenses cover the in-tree source files/ { part = "in-tree"; next }
	/The following licenses cover the out-of-tree crates/ { part = "crates"; next }
	part != "" && /<b>License:<\/b>/ {
		sub(/.*<b>License:<\/b>[ \t]*/, ""); sub(/<\/p>.*/, ""); gsub(/[()]/, " ")
		n = split($0, w, /[ \t\/]+/)
		for (i = 1; i <= n; i++)
			if (w[i] != "" && w[i] != "OR" && w[i] != "AND" && w[i] != "WITH") print part, w[i]
	}' "$copyright" | LC_ALL=C sort -u)
in_tree=$(echo "$named" | awk '$1 == "in-tree" { print $2 }')
[ -n "$in_tree" ] || { echo "rust-std-licences.sh: $copyright names no licence of the in-tree source files" >&2; exit 1; }

missing=
for id in $in_tree; do
	[ -f "$doc/licenses/$id.txt" ] || missing="$missing $id"
done
[ -z "$missing" ] || { echo "rust-std-licences.sh: $copyright names${missing}, with no text in $doc/licenses/" >&2; exit 1; }
for id in $(echo "$named" | awk '{ print $2 }' | LC_ALL=C sort -u); do
	if [ -f "$doc/licenses/$id.txt" ]; then echo "$doc/licenses/$id.txt"; fi
done
