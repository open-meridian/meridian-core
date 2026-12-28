# Contributing

Open Meridian is open source, and built by its team: we don't accept pull
requests from outside it. The best way to help is an issue.

- **Found a bug?** Open an issue with **Report a bug**: what you did, what you
  expected, and what happened instead.
- **Have an idea?** Open an issue with **Suggest an improvement**: the problem
  you have, and what would solve it for you.

Describe rather than paste code. We build every change ourselves, from your
description.

## Your suggestions

By opening an issue or making a suggestion, you give Societal Lab Inc. a
perpetual, irrevocable, worldwide, royalty-free licence to use it for any
purpose, with no obligation to you. That lets us act on what you tell us
without any question of who owns the result.

## Building on Open Meridian

Plugins are how you extend Open Meridian, and they live in your own
repositories, not ours: the Python SDK and the plugin contract are Apache-2.0,
so a plugin you write stays yours. Start with `meridian plugin new`; see
[open-meridian.dev](https://open-meridian.dev).

## For the team

Run `make pre-push` before you push. Each check that fails says what to fix.

`make install-hooks` makes every push run `make pre-push`, the fast gate:
lint, the build, the unit tests of the crates a branch changed and of those
depending on them, and the stages its paths select (the Makefile's
`PRE_PUSH_MAP`), in ten minutes or less on a warm cache. A change goes on a
branch and lands through one pull request per version, its summary the
change log. CI on the pull request runs everything, and the merge queue,
which tests the merged tree again, is the only authority for `main`; it
merges as a merge commit, which keeps the branch's commit SHAs that other
repositories pin. Reproduce a failing CI job with `make ci-stage
STAGE=<stage>` before pushing again; `make ci-local` runs every stage, for
when CI is down. A heavy search added to the ownership model
(`make test-sim-ownership`) joins one of the Makefile's `SIM_LEG_1` and
`SIM_LEG_2`, which CI runs side by side. A store's Postgres suite
(`make test-store`) joins none: each of CI's stores legs runs a share of
every suite.
