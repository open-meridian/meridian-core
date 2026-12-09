# tools

`ci_mirror_check.py` is the canonical copy from `meridian-design/tools/`. It is
duplicated rather than shared because a gate that depends on a sibling checkout
cannot run on a fresh clone. Drift between copies is a bug; the canonical
version wins.

`code_structure.py` runs the code-structure rules' checks, which are in
`structure/`, one module per rule. The SDK and the CLI each hold a
`code_structure.py` of their own; a check two copies share is kept the
same by hand.
