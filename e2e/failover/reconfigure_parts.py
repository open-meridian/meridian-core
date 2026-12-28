"""e2e-cluster-reconfigure in two parts, each on an install of its own
(tools/ci_tier.py CLUSTERS, `part`; E2E_RECONFIGURE_PART): its steps, and the
parts that take each. Without a part the run takes every step, on one install.

Each step is in exactly one part but SETUP, which both need: the install,
internal TLS and the first move to ha. A part takes its steps in the whole
run's order. Part 1 lowers the start-only setting straight after the first
move to ha; part 2 is every other step, so its later moves, its groups and its
restore stand on what the whole run's stand on, but for the lowered setting.
self_test_reconfigure_parts.py drives the whole run and each part with
stand-ins, and fails where a step is in neither or in both.
"""

PARTS = ("1", "2")
# In the order the run takes them.
STEPS = {
    "internal TLS": PARTS,
    # The base backup the restore starts from, taken in tolerant.
    "the archive": ("2",),
    "to ha": PARTS,
    "to tolerant": ("2",),
    "the group counts": ("2",),
    "back to ha": ("2",),
    "the start setting lowered": ("1",),
    "two groups, two databases": ("2",),
    "the restore": ("2",),
}
SETUP = ("internal TLS", "to ha")


def takes(part, step):
    """Whether a run of `part` takes `step`; the whole run, no part, takes
    every one. A step STEPS does not name is an error, never passed over."""
    parts = STEPS[step]
    return not part or part in parts


def refused(part, profile):
    """Why a run of `part` in `profile` cannot start, or nothing."""
    if part and profile != "reconfigure":
        return f"E2E_RECONFIGURE_PART={part} is a part of the reconfigure run, not of PROFILE={profile}"
    if part and part not in PARTS:
        return f"E2E_RECONFIGURE_PART is {' or '.join(PARTS)}, or empty for the whole run, not {part!r}"
    return ""


def said(part):
    """What a run of `part` says of itself as it starts."""
    left = [step for step in STEPS if not takes(part, step)]
    return f"part {part} of {len(PARTS)}, which leaves to the other: {', '.join(left)}" if part else "the whole run"
