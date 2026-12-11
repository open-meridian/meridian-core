#!/bin/sh
# tools/notices/rust-std-licences.sh held to what it promises: of the
# toolchain's licence texts, only those COPYRIGHT-library.html names; a GPL
# text beside them is not carried; a licence named for the in-tree files
# with no text, or none named, fails; one named only for an out-of-tree
# crate may have none. A stand-in share/doc/rust.
#
#   sh tools/notices/test-rust-std-licences.sh tools/notices/rust-std-licences.sh
set -eu

script=${1:?usage: test-rust-std-licences.sh <tools/notices/rust-std-licences.sh>}

fail() {
	echo "notices: FAILED: $*" >&2
	exit 1
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
doc=$work/doc
mkdir -p "$doc/licenses"
for id in Apache-2.0 MIT BSD-2-Clause Unicode-3.0 LLVM-exception GPL-2.0-only GPL-3.0-or-later OFL-1.1; do
	echo "the text of $id" >"$doc/licenses/$id.txt"
done
page() {
	cat >"$doc/COPYRIGHT-library.html" <<EOF
<p>The following licenses cover the in-tree source files that were used in this release:</p>
    <p><b>License:</b> Apache-2.0 OR MIT</p>
    <p><b>License:</b> $1</p>
    <p><b>License:</b> BSD-2-Clause AND (Apache-2.0 OR MIT)</p>
<p>The following licenses cover the out-of-tree crates that were used in the
Rust Standard Library:</p>
    <p><b>License:</b> MIT/Apache-2.0</p>
    <p><b>License:</b> Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT</p>
    <p><b>License:</b> MPL-2.0</p>
    <p><b>License:</b> MIT OR Apache-2.0 OR LGPL-2.1-or-later</p>
EOF
}

# The licences named, and only those, with GPL and OFL texts beside them;
# MPL-2.0 and LGPL-2.1-or-later, named for crates only, have none.
page 'Unicode-3.0'
said=$(sh "$script" "$doc") || fail "the toolchain's licences: it failed"
want=$(printf '%s\n' Apache-2.0 BSD-2-Clause LLVM-exception MIT Unicode-3.0 | sed "s|.*|$doc/licenses/&.txt|")
[ "$said" = "$want" ] || fail "the toolchain's licences: it gave
$said
not
$want"

# A licence named for the in-tree files with no text.
page 'ISC'
if said=$(sh "$script" "$doc" 2>&1); then fail "ISC is named and has no text, and it did not fail: $said"; fi
case $said in *"names ISC, with no text"*) ;; *) fail "ISC with no text: $said" ;; esac

# No licence named for the in-tree files: not the page it reads.
echo '<p>nothing</p>' >"$doc/COPYRIGHT-library.html"
if said=$(sh "$script" "$doc" 2>&1); then fail "no licence named, and it did not fail: $said"; fi
case $said in *"names no licence"*) ;; *) fail "no licence named: $said" ;; esac

echo "notices: the Rust standard library's licence texts are those COPYRIGHT-library.html names"
