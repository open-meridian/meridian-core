SHELL := /bin/bash
PY     := python3

# git sets these for a hook, and from a linked worktree GIT_DIR is absolute:
# a target's own `git init` or `git commit`, a self-test's in its temporary
# directory, would then be the pushing repository's (2026-12-21). No target
# needs them: each runs in the tree, where git finds the same repository.
unexport GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE

RUST_VERSION := 1.90
COMPOSE := docker compose
# The gate's suites that start a database, use it and throw it away start it
# fast, on tmpfs and never synced (e2e/postgres-for-tests.yaml, ruling 1069,
# 447); a suite proving the database outlives a restart keeps COMPOSE.
COMPOSE_TEST := $(COMPOSE) -f docker-compose.yaml -f e2e/postgres-for-tests.yaml
DOCKER := DOCKER_BUILDKIT=1 docker

.PHONY: check-structure check-structure-selftest check-layers report-build check-interims check-pins check-licences check-size check-failing-first check-quarantine check-blocking check-transactions check-conformance check-write-paths check-hand-on check-baselines bench-book ci-tier-check migrate test-broker test-jetstream test-reference-fuzz serve-home-page test-by-hand nats-permissions check-nats-permissions help ci-local ci-local-deep pre-push pre-push-run fast-rust install-hooks ci-mirror-check licence-check-test gate-start check-leftovers check-leftovers-end \
        gate-mark-broker gate-mark-tests gate-mark-stores-1 gate-mark-stores-2 gate-mark-stores-3 ci-stage images runtime-images test-images ci-images runtime-image analytics-image harness-image interop-image version-check-image tests-image settings-binary-image backup-cli-image stage-checks stage-images stage-compile stage-stores-1 stage-stores-2 stage-stores-3 stage-broker stage-tests stage-settings-page stage-sdk stage-dashboards stage-harness stage-first-run stage-image stage-lint \
        e2e-first-run-brought e2e-first-run-oidc e2e-cluster e2e-cluster-external e2e-cluster-backup e2e-cluster-reconfigure \
        test-directory e2e-dashboard-oidc e2e-dashboard-ldap e2e-dashboard-accounts e2e-plugin-page e2e-settings-page harness-check e2e-tickets e2e-activity e2e-access-per-role e2e-archive e2e-plugin-area e2e-prepared e2e-service-account e2e-lake e2e-recorded e2e-orders e2e-one-id e2e-harness \
        build test test-store test-database store-suites check-store-leftovers check-image-version chart-check check-crate-boundaries check-one-clock check-test-targets check-local-storage \
        interop e2e-book check-reference-cases reference-cases prompt-attacks lint fmt lock contract-diff up down demo network codegen check-codegen check-contract check-breaking advisories e2e-first-run claims-check claims-ledger e2e-harness-check

help:
	@echo "  make pre-push       the fast gate the pre-push hook runs: lint, build, the changed crates' tests, the stages a path selects"
	@echo "  make ci-local       every stage, as CI runs them: optional, for when CI is down (CI and the merge queue decide)"
	@echo "  make ci-stage STAGE=<stage>  one CI stage, as its job runs it (reproduce a failing job before pushing again)"
	@echo "  make codegen        regenerate the domain bindings, the typed operations and deploy/contract/"
	@echo "  make check-codegen  fail if a generated file or deploy/contract/ is stale against the schema pin"
	@echo "  make check-contract the checker's self-test, then check-codegen"
	@echo "  make check-breaking proto/ breaks the wire only as proto/expected-breaks.txt lists"
	@echo "  make check-structure  the code-structure rules: S1, S2, S3, S4, S5, S6, S7, S10, S13"
	@echo "  make report-build   what a one-line change to each crate rebuilds and costs, and the sizes (by hand; its figures stay private)"
	@echo "  make build          compile the workspace"
	@echo "  make test           run the unit tests"
	@echo "  make test-store     run the Postgres store's tests against Postgres"
	@echo "  make bench          measure the stated capacity INSTALL.md gives (by hand)"
	@echo "  make bench-book     the book's bench for one shape, headless: BENCH_DATABASE_URL, BENCH_OUT (JSON)"
	@echo "  make chart-check    lint the Helm chart, and check that it refuses bad values"
	@echo "  make check-image-version  an image built with a version reports it from every binary"
	@echo "  make check-crate-boundaries  nothing links against another component's store"
	@echo "  make check-one-clock         every component reads the deployment's one clock, nothing reads the wall clock, and no file's time sites rise (S12)"
	@echo "  make check-test-targets      every integration test is named by a target that runs it"
	@echo "  make e2e-harness-check       the cluster harnesses' own tests, no cluster: rollouts, the dashboard's forward"
	@echo "  make licence-check-test      the suggestion-licence action decides as it should (no network)"
	@echo "  make check-local-storage     the development cluster keeps its database across a restart"
	@echo "  make e2e-settings-page  a plugin's Settings pages in a real browser: the entry grid, its most, one screen"
	@echo "  make harness-check  the plugin harness image runs three plugins, end to end"
	@echo "  make e2e-archive    an edge plugin's records archived, restored and returned, a hold refusing on the harness"
	@echo "  make e2e-plugin-area  core's plugin area worked through /mcp alone, at each role and level, on the harness"
	@echo "  make e2e-service-account  a plugin's work as its role's service account: prepared, made, bound, stopped"
	@echo "  make e2e-lake       the lake's 1a on the harness: recorded, heard, restated, read as of, entitled, wanted"
	@echo "  make e2e-recorded   the same on the recorded exchanges RECORDED names, a developer's, never committed"
	@echo "  make e2e-orders     the order path on the harness: proposed, released, placed, filled at a simulated venue, refused"
	@echo "  make e2e-one-id     one ID on the harness: matched, minted or provisional, the licence list, the escape hatch, a resolution"
	@echo "  make e2e-book       the book of record, written, read and heard through the SDK, then rebuilt"
	@echo "  make check-reference-cases  the analytics engine's pinned cases are the SDK's, byte for byte"
	@echo "  make up             bring up Postgres and the runtime"
	@echo "  make down           take them down, keeping nothing"
	@echo "  make demo           register this deployment and prove the round trip"
	@echo "  make lint           rustfmt --check and clippy with warnings denied"
	@echo "  make lock           regenerate Cargo.lock"
	@echo "  make install-hooks  point git at hooks/ so push fires pre-push"

# CI on the pull request runs every stage below, and the merge queue is the
# only authority for main (accepted 2026-11-07, superseding ruling 1075's
# full local gate). `make ci-local` runs them all here too, for when CI is
# down; the pre-push hook runs the fast gate, `make pre-push`, after them.
#
# In stages, inside a disk budget (tools/gate.py). The gates share one disk
# with the development deployment, whose kubelet evicted every pod at 14 GB
# free (2026-09-30), and a single `make ci-local` had stopped fitting on it
# (2026-10-12); a gate that needs another gigabyte for every feature is not one
# anybody can keep running. So each stage's targets run in order and then what
# the stage built for itself is freed before the next: the most the gate holds
# at once is the compile every stage shares -- the cargo caches, the runtime
# image -- and the largest single stage, not the sum of them all. Before it
# starts it refuses under GATE_DISK_START GB free on Docker's own filesystem;
# while it runs it stops itself under GATE_DISK_STOP; and a stage holding more
# than its budget fails it -- here and on CI alike, so growth cannot reach
# main by a push that skipped the hook. A budget is in GB above where the gate
# started; for every stage after the compile, above where the compile left
# the disk once freed, since what it leaves (the cargo caches, the images
# later stages start) is the compile's, charged to it alone (tools/gate.py,
# SHARED_STAGE). Warm, it leaves next to nothing; from cold caches, after a
# prune, 5.5 to 5.7 GB, which charged again to each later stage had
# settings-page fail its 7 at 8.9 to 11.4 GB holding 3.4 to 3.5 of its own
# (2026-10-27); a first run after a prune now passes or fails on what each
# stage holds.
#
# The budgets are one table, a row each for a developer's machine and for
# GitHub's runner, which pulls every image fresh where a laptop holds them
# already, and shares its disk with nobody, so its floors are low. The local
# row is the peaks of a run from cold caches with up to 2 GB of headroom
# (2026-10-12: 0.0, 2.2, 7.1, 7.5, 5.3, 5.2, 5.2, 5.1, 5.6 and 5.3 GB, in
# stage order). The tests stage's budget was raised from 10 to 13 GB on
# 2026-10-13, approved by the product owner, after a run from cold caches
# measured it at 10.8 GB. The CI row is an estimate until the runner has been
# measured: those peaks, plus every image a fresh runner has pulled by the end
# of each stage (rust 0.8, node and debian 0.3, then postgres, nats, openldap and
# Playwright's Chromium 2.9, python 0.2, postgres 17 0.3, helm 0.1 GB), plus
# 3 GB or more. The gate prints each stage's peak as it ends and the whole row
# at the end, ready to paste: a stage that outgrows its budget is a finding,
# and raising a budget, or recalibrating the CI row from a run, says why in
# its commit.
#
# settings-page's CI budget is measured (rulings 445 and 446): on the draft
# PR's CI run 39283996703 (2026-10-19) the stage peaked at 12.4 GB above the
# start, so its budget is that plus about 3, 15, the largest budget already:
# the most the gate may hold does not grow. The same run measured the tests
# stage at 10.7 of its 15.0, down from v26's 13.7, and the 15.0 line is kept.
# Locally, settings-page keeps 7 like the stages around it: it held 3.5 to
# 3.8 GB above a warm start.
#
# The order is the targets' order before the stages, but e2e-settings-page,
# which ran on its own between the plugin page and the harness, now runs
# straight after the targets that use the compile's test binaries, in a
# stage of its own, once those are freed.
GATE := $(PY) tools/gate.py
#                    stage=GB: the most each stage may hold above where the gate started
#                    (after the compile: above where the compile left the disk)
GATE_BUDGETS_LOCAL ?= checks=4 images=9  compile=9  stores-1=13 stores-2=13 stores-3=13 sim-1=4 sim-2=4 broker=13 tests=13 settings-page=7  sdk=7  dashboards=7  harness=7  first-run=7  image=7  lint=7
GATE_BUDGETS_CI    ?= checks=7 images=12 compile=12.5 stores-1=15 stores-2=15 stores-3=15 sim-1=7 sim-2=7 broker=15 tests=15 settings-page=15 sdk=13 dashboards=13 harness=13 first-run=13 image=14 lint=13
# CI's compile budget is 12.5 (the product owner, 2026-11-10): contract 30
# adds about 0.1 GB to a compile measured at 12.1 on ubuntu-24.04, past the
# 12.0 it had.
# A cold run's compile stages, in place of the row's (the product owner,
# 2026-11-07): a compile stage gets 9 GB on a warm cache and at most 11 GB
# compiling every dependency again after a prune (step 3b part 3 measured
# 10.5). A run is cold when the builder cache holds none of the gate's cargo
# caches (tools/gate.py). CI's row is above it already.
GATE_BUDGETS_COLD_LOCAL ?= images=11 compile=11
# The cargo caches kept between runs: a run starts them again once they are
# this many days old, so what cargo built for a dependency nothing uses any
# more does not stay on the disk for good.
GATE_CACHE_DAYS ?= 14
ifeq ($(GITHUB_ACTIONS),true)
GATE_BUDGETS    ?= $(GATE_BUDGETS_CI)
GATE_DISK_START ?= 4
GATE_DISK_STOP  ?= 2
else
GATE_BUDGETS    ?= $(GATE_BUDGETS_LOCAL)
GATE_BUDGETS_COLD ?= $(GATE_BUDGETS_COLD_LOCAL)
GATE_DISK_START ?= 20
GATE_DISK_STOP  ?= 16
endif

# The stages, in order. CI runs each as a job of its own (ruling 1069, 443):
# the checks and lint, which need no image, beside the images and compile
# stages, which build every image the others run, and the rest once those
# are pushed, each pulling what it runs (.github/workflows/ci.yaml); the
# harness stage's suites are the e2e-harness jobs. ci-mirror-check holds
# that to this list: every stage in exactly one CI job.
ci-local: gate-start stage-checks stage-images stage-compile stage-stores-1 stage-stores-2 stage-stores-3 stage-sim-1 stage-sim-2 stage-broker stage-tests stage-settings-page stage-sdk stage-dashboards stage-harness stage-first-run stage-image stage-lint
	@$(GATE) finish
	@echo
	@echo "ci-local: GREEN"

# A stage, or several in order (STAGE="sdk first-run image"), measured as
# ci-local measures each: what a CI job runs.
ci-stage: gate-start $(addprefix stage-,$(STAGE))
	@$(GATE) finish

# The stages after the compile run the images it and the images stage built,
# and build none again, a submake included (IMAGES, above). Only within
# ci-local: a stage run alone, or by CI, says where its images come from.
ifneq ($(filter ci-local ci-local-deep,$(MAKECMDGOALS)),)
stage-stores-1 stage-stores-2 stage-stores-3 stage-sim-1 stage-sim-2 stage-broker stage-tests stage-settings-page stage-sdk stage-dashboards stage-harness stage-first-run stage-image stage-lint: export IMAGES = built
endif

stage-checks:     gate-begin-checks check-leftovers contract-diff check-structure ci-mirror-check ci-tier-check licence-check-test check-crate-boundaries check-one-clock check-test-targets session-script check-local-storage check-contract check-breaking advisories chart-check claims-check e2e-harness-check
	@$(GATE) end checks
# The images at once (the CI images job is the run's critical path; step 3b
# part 5): the release build beside the SDK's image and the harness's, which
# share nothing with it; then the analytics and version images, from its
# build. Each says how long it took.
stage-images:     gate-begin-images
	@$(MAKE) --no-print-directory -j3 runtime-image interop-image harness-image
	@$(MAKE) --no-print-directory analytics-image version-check-image
	@$(GATE) end images
stage-compile:    gate-begin-compile test-images build
	@$(GATE) end compile
# The ownership model's heavy searches (test-sim-ownership), from the tests
# image, in two stages, SIM_LEG_1's and SIM_LEG_2's: CI's sim-1 and sim-2
# legs, side by side, each on a runner of its own. By a submake each, since
# one make runs a target once.
stage-sim-1:      gate-begin-sim-1
	@$(MAKE) --no-print-directory test-sim-ownership SIM_LEG=1
	@$(GATE) end sim-1
stage-sim-2:      gate-begin-sim-2
	@$(MAKE) --no-print-directory test-sim-ownership SIM_LEG=2
	@$(GATE) end sim-2
# The stores' Postgres suites (test-store), beside the tests stage and before
# it, so the test binaries' image they run is still there: the tests stage
# drops that image as it ends. Three stages, each a third of every suite,
# which CI runs side by side. The budget of each is the tests stage's: the
# most a stage may hold does not grow.
stage-stores-1:   gate-begin-stores-1 gate-mark-stores-1
	@$(MAKE) --no-print-directory test-store STORE_LEG=1/3
	@$(GATE) release stores-1
	@$(GATE) end stores-1
stage-stores-2:   gate-begin-stores-2 gate-mark-stores-2
	@$(MAKE) --no-print-directory test-store STORE_LEG=2/3
	@$(GATE) release stores-2
	@$(GATE) end stores-2
stage-stores-3:   gate-begin-stores-3 gate-mark-stores-3
	@$(MAKE) --no-print-directory test-store STORE_LEG=3/3
	@$(GATE) release stores-3
	@$(GATE) end stores-3
# The broker's suite, a stage of its own so CI runs it beside the tests stage
# and not after it (tools/ci_tier.py STAGE_LEGS), and before it here, for the
# tests image, as the stores' are. Its budget is the tests stage's too.
stage-broker:     gate-begin-broker gate-mark-broker test-broker
	@$(GATE) release broker
	@$(GATE) end broker
stage-tests:      gate-begin-tests gate-mark-tests test test-jetstream test-directory
	@$(GATE) release tests
	@$(GATE) end tests --drop $(GATE_DROP_tests)
stage-settings-page: gate-begin-settings-page e2e-settings-page
	@$(GATE) end settings-page --drop $(GATE_DROP_settings-page)
stage-sdk:        gate-begin-sdk check-reference-cases interop e2e-book
	@$(GATE) end sdk
stage-dashboards: gate-begin-dashboards e2e-dashboard-oidc e2e-dashboard-ldap e2e-dashboard-accounts e2e-plugin-page
	@$(GATE) end dashboards
stage-harness:    gate-begin-harness e2e-harness
	@$(GATE) end harness --drop $(GATE_DROP_harness)

# The plugin harness's suites (ruling 556). Each builds the images it needs
# and runs in its own compose project, writing .harness afresh, so none needs
# another's state and any can run alone or on another machine. ci-local runs
# them all, one after another; CI runs them as the e2e-harness jobs, a few
# suites each, beside ci-local (which it runs with E2E_HARNESS_TARGET empty),
# as e2e-cluster-k3d runs one target per job. `make e2e-harness
# E2E_HARNESS_TARGET="<suites>"` runs any of them.
HARNESS_SUITES := harness-check e2e-tickets e2e-activity e2e-access-per-role e2e-archive \
	e2e-plugin-area e2e-prepared e2e-service-account e2e-lake e2e-orders e2e-one-id
E2E_HARNESS_TARGET ?= $(HARNESS_SUITES)
e2e-harness: $(E2E_HARNESS_TARGET)
	@not="$(filter-out $(HARNESS_SUITES),$(E2E_HARNESS_TARGET))"; [ -z "$$not" ] \
		|| { echo "e2e-harness FAILED: $$not is no harness suite; they are $(HARNESS_SUITES)" >&2; exit 1; }
stage-first-run:  gate-begin-first-run e2e-first-run e2e-first-run-brought e2e-first-run-oidc
	@$(GATE) end first-run
stage-image:      gate-begin-image check-nats-permissions check-image-version check-image-notices
	@$(GATE) end image
stage-lint:       gate-begin-lint lint check-leftovers-end
	@$(GATE) end lint

# The fast gate (accepted 2026-11-07; the pre-push hook runs it): ten minutes
# or less on a warm cache, because CI on the pull request runs everything and
# the merge queue decides what reaches main. Every push runs the checks that
# need no image -- the contract diff, the mirror, the tiers and the job map, the boundaries,
# the clock, the test targets, the claims ledger -- and RustSec's advisories; the rest
# only when a path the branch changed against PRE_PUSH_BASE maps to them here:
#
#   rust      cargo fmt --check, clippy and the debug build of the workspace,
#             on the warm cargo caches, so only what a change touched and what
#             depends on it is redone; then the unit tests of the crates the
#             branch changed and of every crate depending on them
#             (Dockerfile.rust's fast). `crate` maps a path to the crate it is
#             in, or else to the crates whose sources name it; `workspace` to
#             every crate.
#   store     the Postgres suites of those crates that have one, by test-store's
#             own script and settings (tools/store-suites.sh), from the rust
#             stage's build (Dockerfile.rust's store); none where the crates
#             a change reaches include two or more stores (a crate with a
#             suite that depends on no other crate with one), which it leaves
#             to CI's test-store
#   codegen   check-contract: the generated domain bindings, transitions,
#             dictionary and typed operations, and deploy/contract/, against a
#             fresh generation at the schema pin; core's protos against the
#             bundle's digests
#   chart     chart-check: helm lint, the renders and the refusals
#   contract  the SDK stage: the reference cases, interop and e2e-book, the
#             Python SDK against this runtime (SDK, beside this checkout)
#   image     the runtime image's broker permissions and version
#
# Which ran and why is printed first (tools/pre_push.py). Whatever this does
# not run, CI does; reproduce a failing job with `make ci-stage STAGE=<x>`
# before pushing again. The whole run is measured as ci-local's stages are
# (tools/gate.py), and prints each stage's peak disk and time at the end.
PRE_PUSH_BASE ?= origin/main
PRE_PUSH_ALWAYS := checks
PRE_PUSH_ORDER := checks rust store codegen chart contract image
# store: the `postgres` suite of each crate whose unit tests the rust stage
# runs and that has one (store-suites, below); none when those crates include
# two or more stores.
PRE_PUSH_SUITES := store=postgres
PRE_PUSH_MAP := \
	crates/*=crate \
	deploy/*=crate \
	Cargo.toml=workspace,codegen \
	Cargo.lock=workspace \
	Dockerfile.rust=workspace \
	.config/*=workspace \
	tools/fresh-sources.sh=workspace \
	proto/*=codegen,contract \
	codegen/*=codegen \
	Dockerfile.codegen=codegen \
	tools/generate_transitions.py=codegen \
	crates/domain/src/v1.rs=codegen \
	crates/bor/src/transitions.rs=codegen \
	crates/dashboard-admin/src/tools/fields.json=codegen \
	crates/sidecar/src/operations.rs=codegen \
	crates/grants/src/broker_tables.rs=codegen \
	crates/sidecar/src/refusals.rs=codegen \
	crates/sidecar/src/contract.rs=codegen \
	crates/grants/src/contract.rs=codegen \
	crates/bus/src/constants.rs=codegen \
	crates/bus/src/bus_tables.rs=codegen \
	crates/dashboard-admin/src/tools/core_tools.rs=codegen \
	deploy/chart/files/database-logins.json=codegen \
	deploy/chart/files/kubernetes-roles.json=codegen \
	deploy/contract/*=codegen \
	tools/check_contract.py=codegen \
	tools/check_internal_topics.py=codegen \
	tools/test_check_internal_topics.py=codegen \
	tools/check_breaking.py=codegen \
	tools/check_breaking_findings.jsonl=codegen \
	e2e/interop/*=contract \
	e2e/book/*=contract \
	crates/analytics-engine/reference_cases/*=contract \
	deploy/chart/*=chart \
	tools/check_kubernetes_rights.py=chart \
	tools/chart_no_surge.py=chart \
	tools/chart_job_grants.py=chart \
	Dockerfile=image \
	tools/notices/*=image \
	tools/notices-check.sh=image \
	deploy/nats/*=image
# The fast gate's budgets, GB above the start as GATE_BUDGETS; the rust stage
# is charged like the compile, and the stages after it above what it left.
PRE_PUSH_BUDGETS ?= checks=4 rust=9 store=4 codegen=4 chart=4 contract=9 image=9
PRE_PUSH_BUDGETS_COLD ?= rust=11 contract=11 image=11
# The nextest filterset of the crates whose tests run; set by pre-push.
PRE_PUSH_TESTS ?=

pre-push:
	@$(PY) tools/pre_push.py --self-test >/dev/null
	@mkdir -p .gate
	@$(PY) tools/pre_push.py plan --base "$(PRE_PUSH_BASE)" --always "$(PRE_PUSH_ALWAYS)" \
		--order "$(PRE_PUSH_ORDER)" --map "$(PRE_PUSH_MAP)" --suites "$(PRE_PUSH_SUITES)" --out .gate/pre-push.plan
	@began=$$(date +%s); \
	eval "$(MAKE) --no-print-directory pre-push-run $$(cat .gate/pre-push.plan)" \
		|| { echo "pre-push: FAILED after $$(( $$(date +%s) - began ))s" >&2; exit 1; }; \
	took=$$(( $$(date +%s) - began )); \
	echo; echo "pre-push: GREEN in $$((took / 60))m$$(printf %02d $$((took % 60)))s; CI runs everything else"

# What a change rebuilds and what it costs (S8): a warm-up build, then for
# each crate in REPORT_BUILD_TOUCH a one-line change to its src/lib.rs, built
# REPORT_BUILD_RUNS times in the gate's profile over the gate's cargo caches,
# and the binaries linked again, the time compiling and the time linking, and
# the peak disk, as medians (tools/report_build.py, which also reads what a
# proto file's change would rebuild: `report_build.py protos`), and each
# binary's text, each library's rlib and each member's source lines. Its
# figures are private: run it with nothing else building, and keep them out
# of CI's output; they are written under .gate/report-build/. The nightly
# runs the same on GitHub's runner, its figures sealed before they leave it
# and compared with their baselines where opened (report-build-nightly.yaml,
# tools/report-build-nightly.sh; `report_build.py record`).
REPORT_BUILD_LABEL ?= report
REPORT_BUILD_TOUCH ?= bus domain bor lake street instrument config member sidecar dashboard-base dashboard-pages
REPORT_BUILD_RUNS ?= 3
report-build:
	@$(PY) tools/report_build.py --self-test >/dev/null
	@$(PY) tools/report_build.py build --label $(REPORT_BUILD_LABEL) --runs 1
	@for crate in $(REPORT_BUILD_TOUCH); do \
		$(PY) tools/report_build.py build --label $(REPORT_BUILD_LABEL) --touch $$crate --runs $(REPORT_BUILD_RUNS) || exit 1; \
	done
	@$(PY) tools/report_build.py summary --label $(REPORT_BUILD_LABEL)

pre-push-run: GATE_BUDGETS = $(PRE_PUSH_BUDGETS)
pre-push-run: GATE_BUDGETS_COLD = $(PRE_PUSH_BUDGETS_COLD)
pre-push-run: gate-start $(addprefix pre-push-,$(PRE_PUSH_STAGES))
	@$(GATE) finish

pre-push-checks:   gate-begin-checks contract-diff check-structure ci-mirror-check ci-tier-check licence-check-test check-crate-boundaries check-one-clock check-test-targets session-script check-local-storage claims-check e2e-harness-check advisories
	@$(GATE) end checks
pre-push-rust:     gate-begin-rust fast-rust
	@case '$(PRE_PUSH_TESTS)' in *'package(meridian-sim)'*) \
		$(MAKE) --no-print-directory test-sim-ownership SIM_FROM=fast ;; esac
	@$(GATE) end rust
pre-push-store:    gate-begin-store gate-mark-store store-suites
	@$(GATE) release store
	@$(GATE) end store
pre-push-codegen:  gate-begin-codegen check-contract check-breaking
	@$(GATE) end codegen
pre-push-chart:    gate-begin-chart chart-check
	@$(GATE) end chart
pre-push-contract: gate-begin-contract check-leftovers check-reference-cases interop e2e-book
	@$(GATE) end contract
pre-push-image:    gate-begin-image check-nats-permissions check-image-version check-image-notices
	@$(GATE) end image

fast-rust:
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target fast --build-arg FAST_TESTS="$(PRE_PUSH_TESTS)" \
		--progress=plain $(VERDICT) . >.pre-push-rust.log 2>&1 \
		|| { echo "rust FAILED. What cargo said, and the whole of it in .pre-push-rust.log:" >&2; \
		     grep -E -A12 -e 'error(\[E[0-9]+\])?:' -e 'Diff in ' -e ' FAIL \[' .pre-push-rust.log \
		       | cut -c1-400 | head -160 >&2; \
		     echo "-- the last 30 lines:" >&2; tail -n 30 .pre-push-rust.log | cut -c1-400 >&2; exit 1; }
	@echo "rust OK: formatted, clippy clean, the workspace builds$(if $(PRE_PUSH_TESTS),$(comma) and the unit tests of $(words $(filter package%,$(PRE_PUSH_TESTS))) crate(s) pass,; no crate's tests selected)"

# The fast gate's store stage (v31b item 7, stage 5b): the Postgres suites of
# the crates a change reaches, when at most one of them is a store,
# PRE_PUSH_SUITES_store (tools/pre_push.py --suites), by test-store's own
# script and settings (tools/store-suites.sh),
# on a fresh test database (test-database), from the rust stage's own build
# (Dockerfile.rust's store) rather than the tests image. What they left
# behind fails it, as it fails test-store (PO 65). STORE_BUILD passes the
# build more, e.g. --no-cache-filter store to run a tree the cache has
# already answered.
TEST_DATABASE_URL := postgres://meridian:meridian@127.0.0.1:15434/meridian
STORE_BUILD ?=
store-suites: test-database
	@[ -n "$(PRE_PUSH_SUITES_store)" ] || { echo "store-suites: no suite named (PRE_PUSH_SUITES_store)" >&2; exit 2; }
	@status=0; \
	$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target store --allow network.host \
		--build-arg TEST_DATABASE_URL="$(TEST_DATABASE_URL)" \
		--build-arg STORE_SUITES="$(PRE_PUSH_SUITES_store)" $(STORE_BUILD) \
		--progress=plain $(VERDICT) . >.pre-push-store.log 2>&1 || status=$$?; \
	sed -E 's/^#[0-9]+ [0-9.]+ //' .pre-push-store.log | grep '^store-suites: ' || true; \
	if [ $$status != 0 ]; then \
		echo "store FAILED. What failed, and the whole of it in .pre-push-store.log:" >&2; \
		grep -E -A12 -e 'error(\[E[0-9]+\])?:' -e '---- .* stdout ----' -e ' (FAIL|TIMEOUT) \[' .pre-push-store.log \
			| cut -c1-400 | head -200 >&2; \
		echo "-- the last 30 lines:" >&2; tail -n 30 .pre-push-store.log | cut -c1-400 >&2; \
	fi; \
	$(MAKE) --no-print-directory check-store-leftovers STORE_BEFORE=.test-store-before || status=1; \
	$(COMPOSE_TEST) down >/dev/null 2>&1 \
		|| { echo "store FAILED: its test database could not be taken down after the run" >&2; status=1; }; \
	[ $$status != 0 ] || echo "store OK: the Postgres suites of $(PRE_PUSH_SUITES_store) pass, one after another, as test-store runs them, and left nothing behind"; \
	exit $$status

gate-start:
	@$(GATE) start --make-pid $$PPID --floor-start $(GATE_DISK_START) --floor-stop $(GATE_DISK_STOP) \
		--budgets "$(GATE_BUDGETS)" --cold-budgets "$(GATE_BUDGETS_COLD)" --cache-days $(GATE_CACHE_DAYS) \
		--images "$(RUNTIME_IMAGE) $(HARNESS_IMAGE) $(INTEROP_IMAGE) $(TESTS_IMAGE) $(SETTINGS_BINARY_IMAGE) $(SETTINGS_PAGE_IMAGE) $(SETTINGS_BROWSER_IMAGE)"

# What a stage frees as it ends, by stage, named once: its `end` drops them;
# and where it never ends -- a target in it failed under `make -k`, as CI's
# ci-local runs (ruling 1065), so every failing stage is reported in one run
# -- the next stage's `begin` releases the containers it marked and drops
# these, so the stages after it start clean and inside their budgets. The
# local gate and the pre-push hook stay fail-fast.
GATE_DROP_tests = $(TESTS_IMAGE)
GATE_DROP_settings-page = $(SETTINGS_PAGE_IMAGE) $(SETTINGS_BROWSER_IMAGE) $(SETTINGS_BINARY_IMAGE)
GATE_DROP_harness = $(INTEROP_IMAGE) $(HARNESS_IMAGE)

gate-begin-%:
	@$(GATE) begin $* --drop $(GATE_DROP_$*)

# The tests stage runs the test binaries (compose's `tests`, 1.6 GB of debug
# test binaries in a fresh run, 2.5 before the runtime's integration tests
# were one binary and it kept only the programs a test starts, ruling 354)
# beside the services they need, and frees, as it ends, the binaries and the
# Postgres, JetStream and OpenLDAP containers it started, with their data; the
# images stay, for the stages that start them again. e2e-settings-page,
# which builds the settings page's server and pulls its browser, is a stage
# of its own after it (ruling 354): on v26's CI run it was the tests stage's
# peak, 13.7 GB of 15, after the binaries had been freed. It takes the one
# binary it serves from Dockerfile.rust's settings-binary, compiled over the
# cargo caches the gate keeps, not from the whole set.
gate-mark-broker:
	@$(GATE) mark broker postgres nats
gate-mark-tests:
	@$(GATE) mark tests postgres jetstream-a jetstream-b jetstream-c ldap ldap-tls
gate-mark-stores-1 gate-mark-stores-2 gate-mark-stores-3: gate-mark-%:
	@$(GATE) mark $* postgres
gate-mark-store:
	@$(GATE) mark store postgres

ci-local-deep: ci-local

ci-mirror-check:
	@$(PY) tools/ci_mirror_check.py --repo-root .
	@# Ruling 556: every harness suite in exactly one of CI's e2e-harness
	@# groups, so a suite added here is never one no job runs. The groups
	@# are the tier plan's (tools/ci_tier.py HARNESS_GROUPS), which ci.yaml's
	@# harness job takes its matrix from.
	@grouped="$$($(PY) tools/ci_tier.py suites | LC_ALL=C sort)"; \
	suites="$$(printf '%s\n' $(HARNESS_SUITES) | LC_ALL=C sort)"; \
	[ "$$grouped" = "$$suites" ] \
		|| { echo "ci-mirror-check FAILED: CI's e2e-harness groups run $$(echo $$grouped), and HARNESS_SUITES is $$(echo $$suites); each suite in exactly one group" >&2; exit 1; }
	@echo "ci-mirror-check OK: the $(words $(HARNESS_SUITES)) harness suites each in one of CI's e2e-harness groups"

# GitHub enforces an issue form's required box only in the browser, so the
# suggestion licence is asked for by an action (.github/actions/licence-check)
# that every public repository calls. Its decisions are tested here, with a
# fake GitHub and no network.
licence-check-test:
	@$(PY) -m unittest discover -b -s .github/actions/licence-check -p 'test_*.py'

# The code-structure rules (CLAUDE.md, "Code structure"), each red on a
# planted violation in the self-test that runs first. Settings, baselines and
# allowlists are in tools/code-structure.toml and the files it names:
#   S3  generated is generated: check-codegen and check-nats-permissions
#       regenerate and diff, check-reference-cases compares with the SDK's,
#       and check-interims regenerates its register;
#   S4  check-interims: every INTERIM(vNN): reason marker, in the register
#       tools/interims.tsv, and none due at the roadmap version;
#   S5  check-pins: Cargo, pyproject and workflow refs to another repository
#       at a release or a full SHA, or listed in tools/pins-allowlist.txt;
#   S10 check-licences: no GPL or AGPL text in, or AGPL crate under, a crate
#       of another licence, and each published image ships its licence and
#       notice files and those of what it bundles;
#   S2  check-size: per change against the base, a hand-written file over
#       1,500 lines in tools/size-baseline.tsv grows only where a line
#       `Size-Exception: <path>: <reason>` names it; a new one, or one
#       crossing the limit, is split; a file size_interim holds stays at its
#       lines;
#   S7  check-failing-first: every `Failing-First: <file>::<test name>`
#       line names a test in a file the change touches, and a `fix-` branch
#       carries one (a merge queue's run is given its pull request's branch:
#       FAILING_FIRST_BRANCH, from CI);
#   S7  check-quarantine: every test held out of the runs (an #[ignore], a
#       per-test retry override in .config/nextest.toml, a pytest skip or
#       xfail) is run by a target in ignored_run_by whose recipe selects it,
#       or has a row in tools/quarantine.tsv with its owner and its end;
#   S13 check-blocking: each store crate file's thread::sleep and
#       block_in_place, counted against tools/blocking-baseline.tsv; none
#       new, no row rises (S12's count is check-one-clock's);
#   S6  check-transactions: a transaction is opened only through the one
#       helper (crates/changes/src/transaction.rs), each file still opening
#       its own counted against tools/transactions-baseline.tsv, none new and
#       no row rising; the helper uses no bus, HTTP or timer, and no closure
#       handed to it sleeps or calls the bus;
#   S7  check-conformance: every store_crates crate's tests run the shared
#       store suite (meridian_changes::conformance::suite);
#   S11 check-write-paths: a try_send, try_reserve, try_acquire(_owned) or
#       try_lock in a write_paths module says where its loss is counted and
#       who re-sends it, and what nothing re-sends is a listed exception;
#   check-hand-on: what passed a request on to its owner stays out of shipped
#       code (M5 section 9, T5), but where the lake's write of rows uses it;
#   and check-baselines: a baseline or allowlist changed only with a
#       `Baseline-Change:` trailer, a ratchet only lowered, and an INTERIM
#       marker moved to a later version only with a trailer naming it.
# CI's checks job gives the pull request's or merge group's base as
# CONTRACT_DIFF_BASE; a push compares with PRE_PUSH_BASE.
# Core's checks are in tools/structure/, one module per rule; a check the
# SDK's or the CLI's tools/code_structure.py also holds is kept the same by hand.
check-structure: check-structure-selftest check-layers check-interims check-pins check-licences check-size check-failing-first check-quarantine check-blocking check-transactions check-conformance check-write-paths check-hand-on check-baselines

check-structure-selftest:
	@$(PY) tools/code_structure.py --self-test
	@$(PY) tools/report_build.py --self-test

check-interims:
	@$(PY) tools/code_structure.py interims

check-pins:
	@$(PY) tools/code_structure.py pins

check-licences:
	@$(PY) tools/code_structure.py licences

check-size:
	@$(PY) tools/code_structure.py size --base "$(or $(CONTRACT_DIFF_BASE),$(PRE_PUSH_BASE))"

check-failing-first:
	@$(PY) tools/code_structure.py failing-first --base "$(or $(CONTRACT_DIFF_BASE),$(PRE_PUSH_BASE))" \
		$${FAILING_FIRST_BRANCH:+--branch "$$FAILING_FIRST_BRANCH"}

check-quarantine:
	@$(PY) tools/code_structure.py quarantine

check-blocking:
	@$(PY) tools/code_structure.py blocking

check-transactions:
	@$(PY) tools/code_structure.py transactions

check-conformance:
	@$(PY) tools/code_structure.py conformance

check-write-paths:
	@$(PY) tools/code_structure.py write-paths

check-hand-on:
	@$(PY) tools/code_structure.py hand-on

check-baselines:
	@$(PY) tools/code_structure.py baselines --base "$(or $(CONTRACT_DIFF_BASE),$(PRE_PUSH_BASE))"
	@$(PY) tools/check_layers.py --base "$(or $(CONTRACT_DIFF_BASE),$(PRE_PUSH_BASE))"

# S1: each crate's edges are the ones tools/crate-layers.toml lists, in its
# layer, nothing depends on a binary crate, and the binaries that link a store
# or a dashboard part are the ones its row names. The tree's state only.
check-layers:
	@$(PY) tools/check_layers.py --self-test
	@$(PY) tools/check_layers.py --repo-root .

# Storage separation without API separation is decorative: two stores fuse into
# one the moment a second component links against either, because from then on
# the schema is the interface. Nobody argues against the bus; somebody adds a
# dependency for convenience and nothing objects. This objects.
check-crate-boundaries:
	@$(PY) tools/check_crate_boundaries.py --repo-root .

# decisions/024: time is the deployment's. Five components once defined a Clock
# each and the bus and the sidecar read the wall clock, so one journal's times
# came from as many sources as there were components and none could be
# replayed. A sixth arrives as one convenient SystemTime::now(); this refuses it.
# S12: every other time site in shipped code (Instant::now, tokio's timers,
# thread::sleep, SystemTime::, UNIX_EPOCH) is counted per file against
# tools/clock-baseline.tsv: none new, no row rises.
check-one-clock:
	@$(PY) tools/check_one_clock.py --self-test
	@$(PY) tools/check_one_clock.py --repo-root .

# A tests/ file compiles into its own binary and runs only when a target names
# it. The runtime's wiring test was named by nothing and never ran, while both
# local and CI reported green. This refuses the next one.
check-test-targets:
	@$(PY) tools/check_test_targets.py --self-test --repo-root .
	@$(PY) tools/check_test_targets.py --repo-root .

# The dashboard's own page script for the session (crates/dashboard-pages/src/
# web/session.js), run against a stand-in page by node's test runner, in the
# node image the UI kit is built with (Dockerfile's NODE_VERSION).
SESSION_SCRIPT_NODE := $(shell sed -n 's/^ARG NODE_VERSION=//p' Dockerfile)
session-script:
	@$(DOCKER) run --rm -v "$(CURDIR)/crates/dashboard-pages:/w:ro" -w /w \
		node:$(SESSION_SCRIPT_NODE)-alpine node --test --test-reporter=dot tests/session-script.test.mjs
	@echo "session-script OK: the session's page script against a stand-in page"

# H1 (ruling 586): no core stack left on the shared `meridian` network
# before the gate starts, and nothing this checkout's e2e made left after it
# ends (tools/check_leftovers.py says why; it removes nothing).
check-leftovers:
	@$(PY) tools/check_leftovers.py --when start --repo-root .

check-leftovers-end:
	@$(PY) tools/check_leftovers.py --when end --repo-root .

check-local-storage:
	@for f in deploy/local/*.yaml; do \
		grep -Eq '^[[:space:]]*emptyDir:' "$$f" \
			&& { echo "check-local-storage FAILED: $$f puts a volume on an emptyDir" >&2; \
			     echo "  an emptyDir belongs to the pod; a restart or an eviction empties it" >&2; \
			     echo "  use a PersistentVolumeClaim, as deploy/local/postgres.yaml does" >&2; exit 1; }; \
		true; \
	done
	@grep -q "kind: PersistentVolumeClaim" deploy/local/postgres.yaml \
		|| { echo "check-local-storage FAILED: the development database claims no volume" >&2; exit 1; }
	@grep -q "type: Recreate" deploy/local/postgres.yaml \
		|| { echo "check-local-storage FAILED: the development database rolls rather than recreates" >&2; \
		     echo "  a ReadWriteOnce claim is held by the old pod, so a rolling update never finishes" >&2; exit 1; }
	@echo "check-local-storage OK: the development database outlives its pod"

# ADR 005 in meridian-design. Contract-tier changes declare themselves in a
# commit trailer. Reads what changed on disk, so no tool or session root
# avoids it -- which is the whole reason it exists alongside the hook.
contract-diff:
	@$(PY) tools/check_contract_diff.py --self-test
	@$(PY) tools/check_contract_diff.py --repo-root .

DOMAIN_RS := crates/domain/src/v1.rs
# The book's transition table, generated from meridian-schema's
# boundaries/transitions.json (decisions/035): every language's copy is
# generated, and this is core's.
TRANSITIONS_RS := crates/bor/src/transitions.rs
# The data dictionary core carries (contract v26): meridian-schema's
# boundaries/fields.json, whole.
FIELDS_JSON := crates/dashboard-admin/src/tools/fields.json
SCRATCH   := .codegen-scratch
# The meridian-schema revision the workspace links, whose protos a domain
# proto may import (bus.proto takes MessageMeta from there), and whose
# contract bundle (contract/) core vendors into deploy/contract/ and
# generates the sidecar's typed operations from.
SCHEMA_REV   := $(shell sed -n 's/^meridian-pb = .*rev = "\([0-9a-f]*\)".*/\1/p' Cargo.toml)
SCHEMA_GIT   := https://github.com/open-meridian/meridian-schema.git\#$(SCHEMA_REV)
SCHEMA_PROTO := --build-context schema-proto=$(SCHEMA_GIT):proto
SCHEMA_BOUNDARIES := --build-context schema-boundaries=$(SCHEMA_GIT):boundaries
SCHEMA_CONTRACT := --build-context schema-contract=$(SCHEMA_GIT):contract
SCHEMA_CODEGEN := --build-context schema-codegen=$(SCHEMA_GIT):codegen
GENERATE = $(DOCKER) build $(SCHEMA_PROTO) $(SCHEMA_BOUNDARIES) $(SCHEMA_CONTRACT) $(SCHEMA_CODEGEN) \
	-f Dockerfile.codegen $(FETCHED) --target export --output type=local,dest=$(SCRATCH) .

# Regenerate in place: the only sanctioned way to change $(DOMAIN_RS),
# $(TRANSITIONS_RS), $(FIELDS_JSON), crates/sidecar/src/operations.rs or
# deploy/contract/.
codegen:
	@rm -rf $(SCRATCH)
	@$(GENERATE)
	@$(PY) tools/check_contract.py --schema $(SCRATCH) --write; status=$$?; rm -rf $(SCRATCH); exit $$status

# Generate into a scratch directory and compare. A generated or vendored file
# that does not match a fresh generation at the pin is a stale checkout or a
# hand-edit, and both are the same bug: the runtime building against a
# contract its pin does not give. tools/check_contract.py also holds
# deploy/contract/ to the bundle's manifest, core's protos to the digests the
# bundle was built with, and CONTRACT_CURRENT to the bundle's contract.
check-codegen:
	@rm -rf $(SCRATCH)
	@$(PY) tools/generate_transitions.py --self-test >/dev/null
	@$(GENERATE) >/dev/null 2>&1 \
		|| { rm -rf $(SCRATCH); echo "check-codegen: generation failed; run 'make codegen' to see why" >&2; exit 1; }
	@$(PY) tools/check_contract.py --schema $(SCRATCH); status=$$?; rm -rf $(SCRATCH); exit $$status

# Core's own check of the contract at its pin: the checker's planted edits
# each fail, then check-codegen; and every internal topic core's code names
# is a row of the vendored bundle (tools/check_internal_topics.py).
check-contract:
	@$(PY) tools/check_contract.py --self-test
	@$(MAKE) --no-print-directory check-codegen
	@$(PY) tools/check_internal_topics.py --self-test
	@$(PY) tools/check_internal_topics.py

# buf breaking over proto/, against the base: the merge base of HEAD and
# BREAKING_MAIN, which must be one commit. The base's descriptor set is taken
# out on the host by git show and copied into the image as a build context,
# never bind-mounted; the steps' output comes back in the build's tar on
# stdout, of which only /out is kept. tools/check_breaking.py compares it with
# proto/expected-breaks.txt. A stale origin/main can miss a break here; CI
# fetches it fresh.
BREAKING_MAIN ?= origin/main
BREAKING_SCRATCH := .breaking-scratch

check-breaking:
	@$(PY) tools/check_breaking.py --self-test
	@set -o pipefail; \
	base=$$($(PY) tools/check_breaking.py --resolve --main $(BREAKING_MAIN)) || exit 1; \
	rm -rf $(BREAKING_SCRATCH) && mkdir -p $(BREAKING_SCRATCH)/base $(BREAKING_SCRATCH)/out \
	&& git show "$$base:deploy/contract/descriptors.binpb" > $(BREAKING_SCRATCH)/base/descriptors.binpb \
	&& $(DOCKER) build $(SCHEMA_PROTO) --build-context breaking-base=$(BREAKING_SCRATCH)/base \
		-f Dockerfile.codegen --target breaking --output type=tar,dest=- . 2>$(BREAKING_SCRATCH)/build.log \
		| tar -x -C $(BREAKING_SCRATCH)/out --strip-components=1 out \
	|| { echo "check-breaking: the pinned buf's image did not build; the end of what the build said:" >&2; \
	     tail -n 20 $(BREAKING_SCRATCH)/build.log | cut -c1-300 >&2; rm -rf $(BREAKING_SCRATCH); exit 1; }; \
	$(PY) tools/check_breaking.py --base "$$base" --results $(BREAKING_SCRATCH)/out; \
	status=$$?; rm -rf $(BREAKING_SCRATCH); exit $$status

# A build whose result is a verdict, not an image: kept as build cache, which
# the gate frees, rather than left behind as an untagged image holding its
# layers -- the test stage's, the size of every test binary -- after the gate
# has dropped everything else that held them.
VERDICT := --output type=cacheonly

# Published vulnerabilities in anything the workspace links, from RustSec,
# read fresh each run, and the licences its crates carry (S10: deny.toml's
# [licenses] allow-list). Every exception is in deny.toml with its reason.
# A failure says which it is: a finding names its advisory (cargo-deny's
# error[vulnerability], [unsound], [unmaintained] or [yanked], with its
# RUSTSEC id) or the crate whose licence is not allowed (error[rejected] or
# [unlicensed]), and anything else -- a download that failed, the database
# not fetched -- is said as that, never as a vulnerability.
advisories:
	@out=$$($(DOCKER) build -f Dockerfile.rust $(FETCHED) --target advisories --progress=plain $(VERDICT) . 2>&1) \
		&& { echo "advisories OK: no published vulnerability reaches the workspace unexplained, and every crate's licence is on deny.toml's list"; exit 0; }; \
	if printf '%s\n' "$$out" | grep -qE 'error\[(rejected|unlicensed)\]'; then \
		echo "advisories FAILED: a crate's licence is not on deny.toml's [licenses] allow-list (S10); read it, then add it there with its reason:" >&2; \
		printf '%s\n' "$$out" | grep -A3 -E 'error\[(rejected|unlicensed)\]' | grep -oE 'error\[[a-z]+\]: .*|[^ /]+/Cargo.toml|license = .*' | sort -u | cut -c1-200 >&2; \
	elif printf '%s\n' "$$out" | grep -qE 'error\[(vulnerability|unsound|unmaintained|yanked|notice)\]'; then \
		echo "advisories FAILED: a published vulnerability reaches this workspace:" >&2; \
		printf '%s\n' "$$out" | grep -oE 'error\[[a-z]+\]: .*|RUSTSEC-[0-9]{4}-[0-9]{4}' | sort -u | cut -c1-200 >&2; \
	else \
		echo "advisories FAILED: the check could not run -- a download or the network, not a finding. The end of what the build said:" >&2; \
		printf '%s\n' "$$out" | grep -vE '^#[0-9]+ (DONE|CACHED|\[)' | tail -n 12 | cut -c1-300 >&2; \
	fi; \
	echo "See it with:  DOCKER_BUILDKIT=1 docker build -f Dockerfile.rust --target advisories --progress=plain ." >&2; \
	exit 1

build:
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target check $(SCCACHE_SECRETS) $(VERDICT) . >/dev/null 2>&1 \
		|| { echo "build FAILED; see it with:" >&2; \
		     echo "  DOCKER_BUILDKIT=1 docker build -f Dockerfile.rust --target check ." >&2; exit 1; }
	@echo "build OK: workspace compiles"

# Everything that needs nothing but a toolchain: the unit tests, and the
# integration tests that stand up their own world in-process -- the conductor
# binary crate's wiring module on its own run, since a filter after -- applies to every
# binary a run selects, the unit tests' too, and the store binaries' refused
# starts (tests/start.rs) -- run from the test binaries' image, which nothing
# compiles again (ruling 1068).
#
# The run's own output is kept, and on a failure the failing tests' is
# printed from it: a run on CI is not repeatable at will, and a test that
# fails once must be named by the run it failed in, not by a second one.
#
# UNIT_TESTS, the crates whose unit tests run: `all` (or empty) every crate's,
# `none` none, else those named; a pull request's CI run passes its plan's
# (tools/ci_tier.py, from the workspace graph), the merge queue's all.
UNIT_TESTS ?= all
UNIT_TESTS_SOME = $(filter-out all,$(or $(strip $(UNIT_TESTS)),all))
WIRING := run-tests -p meridian-conductor-bin --test it -- wiring::
STARTED := meridian-bor-bin meridian-lake-bin
STARTS = run-tests $(addprefix -p ,$(or $(filter $(STARTED),$(UNIT_TESTS)),$(STARTED))) --test start
UNIT_TESTS_RUN = $(if $(UNIT_TESTS_SOME),$(if $(filter none,$(UNIT_TESTS)),true,run-tests $(addprefix -p ,$(UNIT_TESTS)) --lib$(if $(filter meridian-conductor-bin,$(UNIT_TESTS)), && $(WIRING))$(if $(filter $(STARTED),$(UNIT_TESTS)), && $(STARTS))),run-tests --workspace --lib && $(WIRING) && $(STARTS))
test: tests-image
	@log=$$(mktemp); \
	mkdir -p .junit; \
	if docker run --rm -e NEXTEST_PROFILE=$(NEXTEST_PROFILE) -e MERIDIAN_JUNIT_DIR=/junit -v "$(CURDIR)/.junit:/junit" \
	    $(TESTS_IMAGE) sh -c '$(UNIT_TESTS_RUN)' >$$log 2>&1; then \
		rm -f $$log; echo "test OK: $(if $(UNIT_TESTS_SOME),the unit tests of $(UNIT_TESTS),workspace tests) pass"; \
	else \
		echo "test FAILED; the failing tests and their output:" >&2; \
		grep -E -e '---- .* stdout ----' -e 'panicked at' -e '^test .* FAILED$$' \
			-e 'test result: FAILED' -e 'run-tests:' -e 'error:' $$log | cut -c1-400 >&2; \
		echo "-- the last 120 lines:" >&2; tail -n 120 $$log | cut -c1-400 >&2; \
		rm -f $$log; exit 1; \
	fi

# The ownership model's heavy searches (crates/sim/src/ownership/tests.rs,
# each `#[ignore]` naming this target; decisions log 2026-12-19, "RULING (A):
# the ownership model's heavy PR searches get their own named target"): at
# their PR budgets each takes every thread it is given, so they run here, one
# at a time, under nextest's sim-ownership profile (.config/nextest.toml),
# within that profile's limit a test. The sim-1 and sim-2 stages run them
# from the tests image, a leg each; the fast gate's rust stage, where a
# change reaches meridian-sim, every one from its own build (SIM_FROM=fast:
# Dockerfile.rust's sim-tests). Each search's states, depth and time are in
# the log, and printed from it where all pass.
#
# `make test-sim-ownership` runs every search; SIM_LEG=1 or SIM_LEG=2, that
# leg's alone. Each search is in exactly one leg (ci-tier-check fails on one
# in neither or in both), and a leg that ran another number of tests than it
# names fails. One after another they took up to 26.1 minutes of the CI job's
# 28, and more than 28 once (run 51527790962). The legs are balanced by each
# search's time in the quiet build VM on 2026-12-25: 456 s and 470 s of 926.
# A search added joins the shorter leg; one over a minute there is split
# (crates/sim/src/ownership/tests/parts.rs), its parts in one leg: a slow
# runner has taken 2.3 times as long.
SIM_LEG_1 := \
	ownership::tests::a_lost_moving_commit_served_without_reconcile_is_red_item_0 \
	ownership::tests::a_lost_moving_commit_served_without_reconcile_is_red_item_1 \
	ownership::tests::record_control \
	ownership::tests::record_control_one_group \
	ownership::tests::record_control_twice \
	ownership::tests::record_control_twice_one_group \
	ownership::tests::record_lost_move_one_db \
	ownership::tests::record_restore_item_0 \
	ownership::tests::record_restore_item_1 \
	ownership::tests::record_restore_twice \
	ownership::tests::record_restore_twice_one_group_member_0 \
	ownership::tests::record_restore_twice_one_group_member_1
SIM_LEG_2 := \
	ownership::tests::record_lost_move_item_0 \
	ownership::tests::record_lost_move_item_1 \
	ownership::tests::review2::record_control_twice_shared \
	ownership::tests::review2::record_lost_move_one_db_shared \
	ownership::tests::review2::record_lost_move_shared_item_0 \
	ownership::tests::review2::record_lost_move_shared_item_1 \
	ownership::tests::review2::record_restore_shared_item_0 \
	ownership::tests::review2::record_restore_shared_item_1 \
	ownership::tests::review2::the_fence_finds_the_other_head_let_go_and_open_item_0 \
	ownership::tests::review2::the_fence_finds_the_other_head_let_go_and_open_item_1 \
	ownership::tests::review2::the_undo_side_fence_alone_is_red
SIM_LEG ?=
SIM_LEG_SEARCHES = $(SIM_LEG_$(SIM_LEG))
SIM_LOG = .test-sim-ownership$(SIM_LEG:%=-%).log
SIM_FROM ?= tests
SIM_TESTS_IMAGE := meridian-core-sim-tests:local
# Under --exact, `ownership::` is no test's whole name and selects none.
test-sim-ownership: $(if $(filter fast,$(SIM_FROM)),sim-tests-image,tests-image)
	@[ -z "$(SIM_LEG)" ] || [ $(words $(SIM_LEG_SEARCHES)) -gt 0 ] \
		|| { echo "test-sim-ownership FAILED: SIM_LEG=$(SIM_LEG) is no leg; they are 1 and 2, and none runs every search" >&2; exit 1; }
	@mkdir -p .junit
	@began=$$(date +%s); \
	if docker run --rm -e NEXTEST_PROFILE=sim-ownership -e MERIDIAN_JUNIT_DIR=/junit -e MERIDIAN_JUNIT_RUN=$(SIM_LEG) -v "$(CURDIR)/.junit:/junit" \
	    $(if $(filter fast,$(SIM_FROM)),$(SIM_TESTS_IMAGE),$(TESTS_IMAGE)) \
	    run-tests -p meridian-sim --lib -- --ignored ownership:: $(if $(SIM_LEG),--exact $(SIM_LEG_SEARCHES)) >$(SIM_LOG) 2>&1; then \
		echo "test-sim-ownership OK: the ownership model's heavy searches$(SIM_LEG:%=, leg %,) pass, each alone, in $$(( $$(date +%s) - began ))s"; \
		grep -E -e ' PASS \[' -e '^ *ownership .* states \(' $(SIM_LOG) | cut -c1-200; \
	else \
		echo "test-sim-ownership FAILED after $$(( $$(date +%s) - began ))s; what failed, and the whole of it in $(SIM_LOG):" >&2; \
		grep -E -A12 -e ' (FAIL|TIMEOUT) \[' -e 'panicked at' -e 'run-tests:' -e 'error:' $(SIM_LOG) \
			| cut -c1-400 | head -200 >&2; \
		echo "-- the last 30 lines:" >&2; tail -n 30 $(SIM_LOG) | cut -c1-400 >&2; exit 1; \
	fi
	@[ -z "$(SIM_LEG)" ] || grep -qE "Summary .* $(words $(SIM_LEG_SEARCHES)) tests? run: $(words $(SIM_LEG_SEARCHES)) passed" $(SIM_LOG) \
		|| { echo "test-sim-ownership FAILED: leg $(SIM_LEG) names $(words $(SIM_LEG_SEARCHES)) searches, and the run was:" >&2; grep Summary $(SIM_LOG) >&2; exit 1; }

# meridian-sim's lib test binary from the fast gate's build (Dockerfile.rust's
# sim-tests), for test-sim-ownership in the rust stage.
sim-tests-image:
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target sim-tests --progress=plain -t $(SIM_TESTS_IMAGE) . >.sim-tests-image.log 2>&1 \
		|| { echo "sim-tests-image FAILED: meridian-sim's tests did not compile. What cargo said, and the whole of it in .sim-tests-image.log:" >&2; \
		     grep -E -A12 -e 'error(\[E[0-9]+\])?:' .sim-tests-image.log | cut -c1-400 | head -160 >&2; \
		     echo "-- the last 30 lines:" >&2; tail -n 30 .sim-tests-image.log | cut -c1-400 >&2; exit 1; }

# The store's tests need a database. A build stage has none, and a lightweight
# in-process substitute is exactly what must not exist: a store that behaves
# differently in development is a store nobody has tested.
#
# What the test database held before the run is read first, so a leftover of
# an earlier run -- one killed, whose drops never ran -- is named as that and
# never blamed on this one; and a failed run is checked for leftovers too, a
# failed test's being what PO 65 is about (review c5p M2, L5).
#
# It starts from a fresh test database: one an earlier run left up holds that
# run's rows, and a suite run over them is slower for it. The compose project
# is named for the checkout's directory, so another checkout's run can share
# it; the database is taken down only when nothing else of the project is
# running, and the run refuses otherwise rather than pull it from under one
# (test-database, which the fast gate's store stage starts from too). After
# the run, passed or failed, it is taken down again, so it holds no port
# (15434) that another checkout's run would be refused.
#
# Which suites and how are tools/store-suites.sh's, the one definition the
# fast gate's store stage runs too (decisions log 2026-12-08): one after
# another, on the one test database, under the default test groups, every
# test; here every suite, from the tests image.
#
# `make test-store` runs every suite whole; STORE_LEG=<m>/<n>, share m of n of
# each, which CI's n legs run side by side: one suite can take longer than a
# leg may. ci-tier-check holds the legs to being every share of one n, so a
# test or a suite added is always in one. STORE_LEG_SUITES="<package>..." runs
# those suites alone.
STORE_LEG ?=
STORE_LEG_SUITES =
STORE_LOG = .test-store$(if $(STORE_LEG),-$(subst /,-of-,$(STORE_LEG))).log
test-store: network tests-image test-database
	@mkdir -p .junit
	@status=0; \
	$(COMPOSE_TEST) run --rm -T tests store-suites $(STORE_LEG:%=--leg %) $(STORE_LEG_SUITES) >$(STORE_LOG) 2>&1 || status=$$?; \
	grep -h '^store-suites: ' $(STORE_LOG) || true; \
	if [ $$status != 0 ]; then \
		echo "test-store FAILED. The last 40 lines, and the whole of it in $(STORE_LOG):" >&2; \
		tail -40 $(STORE_LOG) >&2; \
	fi; \
	$(MAKE) --no-print-directory check-store-leftovers STORE_BEFORE=.test-store-before || status=1; \
	$(COMPOSE_TEST) down >/dev/null 2>&1 \
		|| { echo "test-store FAILED: its test database could not be taken down after the run" >&2; status=1; }; \
	exit $$status
	@[ -z "$(STORE_LEG)" ] || echo "test-store OK, leg $(STORE_LEG): that share of $(or $(STORE_LEG_SUITES),every suite) passes against Postgres, and the tests left no schema or database behind"
	@[ -n "$(STORE_LEG)" ] || echo "test-store OK: the five stores and the dashboard's tables pass against Postgres, the migration grants the serving role what it made, a component started before its database or its migration waits for it, the upgrade preflight reads every store as ready and a newer one as blocked, a failed test's schemas and databases are dropped as it unwinds, and the tests left no schema or database behind"

# A fresh test database, and what it held before the run in
# .test-store-before: test-store's, and the fast gate's store stage's.
test-database: network
	@project="$$($(COMPOSE_TEST) config --format json | $(PY) -c 'import json, sys; print(json.load(sys.stdin)["name"])')" \
		|| { echo "test-database FAILED: compose could not name its project" >&2; exit 1; }; \
	running="$$(docker ps --filter "label=com.docker.compose.project=$$project" \
		--format '{{.Label "com.docker.compose.service"}}{{if eq (.Label "com.docker.compose.oneoff") "True"}} (a run){{end}}' \
		| grep -vx postgres | sort -u | paste -sd, -)"; \
	if [ -n "$$running" ]; then \
		echo "test-database FAILED: compose project $$project has a run in flight ($$running); a run starts from a fresh test database, so run it when that has ended" >&2; exit 1; \
	fi; \
	$(COMPOSE_TEST) down >/dev/null 2>&1 \
		|| { echo "test-database FAILED: the test database left by an earlier run could not be taken down" >&2; exit 1; }
	@$(COMPOSE_TEST) up -d --wait postgres >/dev/null 2>&1 \
		&& $(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -v ON_ERROR_STOP=1 -Atc "$(STORE_LEFTOVERS)" \
			>.test-store-before \
		|| { echo "test-database FAILED: the test database could not be read before the run" >&2; exit 1; }

# PO 65 (2026-11-17): each schema and database a store test makes beside the
# test database's own is dropped by the test that made it, a failed test's
# too. What a run left there is listed by name, its run's figures cut off,
# and fails it: left in a development database that outlives its runs, they
# filled the VM's memory (`bor_fence_*` schemas and `lake2_*` databases).
STORE_LEFTOVERS := SELECT 'database ' || datname FROM pg_database \
	WHERE datname NOT IN ('meridian', 'postgres', 'template0', 'template1') \
	UNION ALL SELECT 'schema ' || nspname FROM pg_namespace \
	WHERE nspname NOT IN ('public', 'information_schema') AND nspname !~ '^pg_' ORDER BY 1
#
# STORE_BEFORE names a listing read before the run (test-store's): what it
# holds is named as there before, and only what the run added fails it.
check-store-leftovers:
	@left=$$($(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -v ON_ERROR_STOP=1 -Atc "$(STORE_LEFTOVERS)") \
		|| { echo "check-store-leftovers: the test database could not be read" >&2; exit 1; }; \
	before=$$( [ -z "$(STORE_BEFORE)" ] || cat "$(STORE_BEFORE)"); \
	listed() { printf '%s\n' "$$1" | sed '/^$$/d' | LC_ALL=C sort -u; }; \
	named() { printf '%s\n' "$$1" | sed -E 's/[-_][0-9]+([-_][0-9]+)*$$//' | sort | uniq -c >&2; }; \
	earlier=$$(LC_ALL=C comm -12 <(listed "$$before") <(listed "$$left")); \
	added=$$(LC_ALL=C comm -13 <(listed "$$before") <(listed "$$left")); \
	if [ -n "$$earlier" ]; then \
		echo "check-store-leftovers: $$(printf '%s\n' "$$earlier" | wc -l | tr -d ' ') schemas and databases were there before this run, an earlier run's, not counted; drop them, or take the test database down:" >&2; \
		named "$$earlier"; \
	fi; \
	if [ -n "$$added" ]; then \
		echo "check-store-leftovers FAILED: the store tests left $$(printf '%s\n' "$$added" | wc -l | tr -d ' ') schemas and databases behind (PO 65), by name:" >&2; \
		named "$$added"; \
		exit 1; \
	fi

# The stated capacity (H1, ruling 586; INSTALL.md, "Capacity"): the lake's
# record and read rates and its latest read as a dataset grows, the plugin
# catalogue and the store at 2,000 versions and launches, the access
# records' bytes a person against the broker's 1 MiB, the book's proposals
# at a wealth platform's volume against the sidecar's caps and the broker's
# pending bound (stage M2), and the engine's options a second on the tree. Run by hand on the machine whose capacity is
# stated; never in the gate, which runs each one's guard at a size it can
# afford (test-store, test). Prints the CAPACITY lines INSTALL.md's table is.
BENCH_LAKE_ROWS ?= 20000,100000,400000
bench: network
	@$(COMPOSE) run --rm -T --build -e MERIDIAN_BENCH_LAKE_ROWS=$(BENCH_LAKE_ROWS) tests \
		run-tests -p meridian-lake --test postgres -p meridian-config --test postgres -p meridian-bor --test postgres \
		-- --ignored --exact --nocapture capacity_lake_as_a_dataset_grows capacity_lake_steady_hours \
		capacity_chain_page_reads capacity_relaunch_read_mix capacity_store_at_two_thousand_versions \
		capacity_book_proposals_at_wealth_scale capacity_book_partitions >.bench.log 2>&1 \
		|| { echo "bench FAILED. The last 40 lines, and the whole of it in .bench.log:" >&2; tail -40 .bench.log >&2; exit 1; }
	@$(COMPOSE) run --rm -T tests run-tests -p meridian-config --lib \
		-- --ignored --exact --nocapture plugins::catalogue::tests::capacity_catalogue_at_two_thousand_versions \
		service::capacity_tests::capacity_access_records_per_person >>.bench.log 2>&1 \
		|| { echo "bench FAILED. The last 40 lines, and the whole of it in .bench.log:" >&2; tail -40 .bench.log >&2; exit 1; }
	@# The book's replay benchmark, as its doc runs it; its figures go to
	@# .bench.log alone.
	@$(COMPOSE) run --rm -T tests run-tests -p meridian-bor --lib \
		-- --ignored --exact --nocapture tests::replay_benchmark >>.bench.log 2>&1 \
		|| { echo "bench FAILED. The last 40 lines, and the whole of it in .bench.log:" >&2; tail -40 .bench.log >&2; exit 1; }
	@# The engine optimised, as BENCHMARK.md measures it: a build of its own,
	@# in a volume of its own, never the gate's. Its benchmark and the
	@# dev-like chain's survey write to .bench.log alone, one at a time.
	@docker run --rm -v "$(CURDIR)":/w:ro -w /w -v meridian-core-bench-target:/target \
		-e CARGO_TARGET_DIR=/target rust:1.90-slim-bookworm \
		cargo test --locked --release -p meridian-analytics-engine --lib \
		-- --ignored --exact --nocapture --test-threads=1 options::tests::bench_a_t1_chain_refresh_on_the_tree \
		bench::bench dev_chain_tests::report >>.bench.log 2>&1 \
		|| { echo "bench FAILED. The last 40 lines, and the whole of it in .bench.log:" >&2; tail -40 .bench.log >&2; exit 1; }
	@grep -E '^CAPACITY |inversions' .bench.log
	@$(COMPOSE) --profile tests down --remove-orphans >/dev/null 2>&1 || true

# The tests kept for a person to run, each named exactly (CLAUDE.md, "Code
# structure"): none is the gate's.
#
# The engine against the documents the SDK's reference generated and
# answered, in the directory MERIDIAN_REFERENCE_FUZZ names: run when the
# engine changes, beside the pinned cases the gate runs.
test-reference-fuzz: network tests-image
	@[ -n "$(MERIDIAN_REFERENCE_FUZZ)" ] || { echo "test-reference-fuzz FAILED: MERIDIAN_REFERENCE_FUZZ is unset; set it to the directory of the reference's generated documents" >&2; exit 1; }
	@$(COMPOSE) run --rm -T --no-deps -v "$(abspath $(MERIDIAN_REFERENCE_FUZZ))":/fuzz:ro -e MERIDIAN_REFERENCE_FUZZ=/fuzz tests \
		run-tests -p meridian-analytics-engine --lib -- --ignored --exact \
		tests::generated_documents_are_answered_as_the_reference_answers_them >.test-reference-fuzz.log 2>&1 \
		|| { echo "test-reference-fuzz FAILED. The last 40 lines, and the whole of it in .test-reference-fuzz.log:" >&2; tail -40 .test-reference-fuzz.log >&2; exit 1; }
	@grep -q 'generated_documents_are_answered_as_the_reference_answers_them' .test-reference-fuzz.log \
		|| { echo "test-reference-fuzz FAILED: the test did not run (.test-reference-fuzz.log)" >&2; exit 1; }
	@echo "test-reference-fuzz OK: the engine answers each generated document as the reference does"

# The home page served for a browser at http://localhost:8080 until stopped
# (Ctrl-C); the sessions to present as meridian_session are printed first.
# MERIDIAN_UI_DIR, where set, is the kit's build.
serve-home-page: network tests-image
	@$(COMPOSE) run --rm -T --no-deps -p 127.0.0.1:8080:8080 \
		$(if $(MERIDIAN_UI_DIR),-v "$(abspath $(MERIDIAN_UI_DIR))":/ui:ro -e MERIDIAN_UI_DIR=/ui) tests \
		run-tests -p meridian-dashboard-bin --lib -- --ignored --exact --nocapture \
		tests::admin::home_served::serve_the_home_for_a_browser

# The two that end by themselves: the page with a plugin's twelve tabs,
# written to .by-hand/long-tab-row.html for a browser to check the row fits,
# and the probe of an unbiased select!'s picks, printed.
test-by-hand: network tests-image
	@mkdir -p .by-hand
	@$(COMPOSE) run --rm -T --no-deps -v "$(CURDIR)/.by-hand":/out -e MERIDIAN_TABS_OUT=/out/long-tab-row.html tests \
		run-tests -p meridian-dashboard-base --lib -- --ignored --exact html::tests::a_page_with_a_long_tab_row \
		>.test-by-hand.log 2>&1 \
		|| { echo "test-by-hand FAILED. The last 40 lines, and the whole of it in .test-by-hand.log:" >&2; tail -40 .test-by-hand.log >&2; exit 1; }
	@$(COMPOSE) run --rm -T --no-deps tests run-tests -p meridian-sim --lib -- --ignored --exact --nocapture \
		seeding::an_unbiased_select_is_seeded_only_under_tokio_unstable >>.test-by-hand.log 2>&1 \
		|| { echo "test-by-hand FAILED. The last 40 lines, and the whole of it in .test-by-hand.log:" >&2; tail -40 .test-by-hand.log >&2; exit 1; }
	@for t in a_page_with_a_long_tab_row an_unbiased_select_is_seeded_only_under_tokio_unstable; do \
		grep -q "$$t" .test-by-hand.log || { echo "test-by-hand FAILED: $$t did not run (.test-by-hand.log)" >&2; exit 1; }; \
	done
	@[ -s .by-hand/long-tab-row.html ] || { echo "test-by-hand FAILED: no page was written to .by-hand/long-tab-row.html" >&2; exit 1; }
	@grep -h 'distinct pick sequences' .test-by-hand.log
	@echo "test-by-hand OK: the long tab row's page is .by-hand/long-tab-row.html"

# The book's bench for one shape, headless (step 3d, checkpoint 2; the PO's
# ruling of 2026-11-13: decision-grade figures from a dedicated cloud VM):
# BENCH_PROPOSALS proposals (100,000) at BENCH_IN_FLIGHT at once (64), over
# BENCH_GROUPS writer groups and BENCH_PARTITIONS partitions, against the
# Postgres BENCH_DATABASE_URL names and the broker BENCH_BROKER_URL names,
# then a light run asked one at a time. Built and run with cargo at the
# workspace's rust-version (1.90 or newer), optimised, so a plain Linux VM
# runs it: no container. It writes JSON to BENCH_OUT -- each run's rate, p50,
# p99 and most, timeouts and retries, the shape, the commit, the host's CPU
# count and its load -- and the run's own output beside it, BENCH_OUT.log.
# It prints only `done <path>`: core is public, and so are its CI logs, so
# no figure is ever printed. Never wired into CI (stage T's write-scale is
# separate).
#
# The open-loop mode (stage T; PO 2026-11-14): BENCH_RATE, proposals a
# second -- or several rates, by commas -- adds a run at each rate after the
# two above: BENCH_PROPOSALS proposals, each due at its own time whatever
# the answers take, its latency counted from when it was due. One rate is a
# point of the shape's latency/load curve; BENCH_PROPOSALS over the rate is
# how long it runs.
BENCH_GROUPS ?= 1
BENCH_PARTITIONS ?= 1
BENCH_IN_FLIGHT ?= 64
BENCH_PROPOSALS ?= 100000
BENCH_LIGHT ?= 2000
BENCH_RATE ?=
BENCH_BROKER_URL ?= nats://127.0.0.1:4222
bench-book:
	@test -n "$(BENCH_DATABASE_URL)" \
		|| { echo "bench-book: set BENCH_DATABASE_URL=<a Postgres the bench may make schemas in>" >&2; exit 1; }
	@test -n "$(BENCH_OUT)" || { echo "bench-book: set BENCH_OUT=<path for the JSON>" >&2; exit 1; }
	@MERIDIAN_TEST_DATABASE_URL="$(BENCH_DATABASE_URL)" \
	MERIDIAN_BENCH_BROKER_URL="$(BENCH_BROKER_URL)" \
	MERIDIAN_BENCH_SHAPES="$(BENCH_GROUPS)x$(BENCH_PARTITIONS)" \
	MERIDIAN_BENCH_IN_FLIGHT="$(BENCH_IN_FLIGHT)" \
	MERIDIAN_BENCH_PROPOSALS="$(BENCH_PROPOSALS)" \
	MERIDIAN_BENCH_LIGHT="$(BENCH_LIGHT)" \
	MERIDIAN_BENCH_RATE="$(BENCH_RATE)" \
	MERIDIAN_BENCH_JSON="$(abspath $(BENCH_OUT))" \
	MERIDIAN_BENCH_COMMIT="$$(git rev-parse HEAD 2>/dev/null)" \
	MERIDIAN_BENCH_LOAD_BEFORE="$$(cat /proc/loadavg 2>/dev/null || uptime)" \
		cargo test --release --locked -p meridian-bor --test postgres \
			-- --ignored --exact capacity_book_partitions --nocapture \
		>"$(abspath $(BENCH_OUT)).log" 2>&1 \
		|| { echo "bench-book FAILED; its output is in $(abspath $(BENCH_OUT)).log" >&2; exit 1; }
	@echo "done $(abspath $(BENCH_OUT))"

# First run, without a cluster: the wizard, the Job, and stand-ins for the two
# things a deployment talks to while it is being set up.
E2E_FIRST_RUN = $(COMPOSE_TEST) --profile first-run

# The wizard's two database routes, each proven end to end. `external` points
# at a database somebody already runs; `brought` starts one and makes
# everything in it, which is what a person trying the product does.
E2E_DB_ROUTE ?= external
E2E_ROUTE_SAID = $(if $(filter brought,$(E2E_DB_ROUTE)), on a database it brought and made itself,)

# And which way people sign in: `bundled` is what this deployment does
# itself -- an account it holds -- and `oidc` is the firm's own provider.
E2E_BACKEND ?= local
E2E_BACKEND_SAID = $(if $(filter oidc,$(E2E_BACKEND)), signing people in through the firm's own directory,)

e2e-first-run: network runtime-image
	@rm -f .e2e-first-run.log
	@# The broker's development configuration, as every compose suite writes
	@# it: generated, never committed. This one read whatever an earlier
	@# stage had left, until a stage ran on a runner of its own (ruling 1069)
	@# and its broker stopped at start, finding none.
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(E2E_FIRST_RUN) --profile e2e down -v --remove-orphans >>.e2e-first-run.log 2>&1 || true
	@set -e; \
	$(E2E_FIRST_RUN) up -d postgres nats fr-pki fr-kube fr-platform fake-idp >>.e2e-first-run.log 2>&1; \
	$(E2E_FIRST_RUN) run --rm -T fr-database >>.e2e-first-run.log 2>&1; \
	$(E2E_FIRST_RUN) up -d conductor-first-run dashboard-first-run first-run >>.e2e-first-run.log 2>&1; \
	$(E2E_FIRST_RUN) run --rm -T fr-runner > .e2e-first-run.run.log 2>&1 \
		|| { echo "e2e-first-run FAILED. The run:" >&2; tail -40 .e2e-first-run.run.log >&2; \
		     $(E2E_FIRST_RUN) logs --no-color first-run dashboard-first-run conductor-first-run \
		       > .e2e-first-run.services.log 2>&1; \
		     echo "  services in .e2e-first-run.services.log" >&2; \
		     $(E2E_FIRST_RUN) --profile e2e down -v --remove-orphans >>.e2e-first-run.log 2>&1; exit 1; }
	@cat .e2e-first-run.run.log
	@if [ "$(E2E_DB_ROUTE)" = "brought" ]; then \
		$(E2E_FIRST_RUN) exec -T postgres psql -U meridian -d brought -Atc \
		  "select rolname from pg_roles where rolname in ('brought_app','brought_migrate')" \
		  | tee -a .e2e-first-run.log | grep -q brought_app \
		  || { echo "e2e-first-run FAILED: the roles it said it made are not there" >&2; exit 1; }; \
		$(E2E_FIRST_RUN) exec -T postgres psql -U meridian -d brought -Atc \
		  "select has_schema_privilege('brought_app','public','CREATE')" | grep -qx f \
		  || { echo "e2e-first-run FAILED: the serving role may create tables" >&2; exit 1; }; \
		$(E2E_FIRST_RUN) exec -T postgres psql -U meridian -d brought -Atc \
		  "select has_schema_privilege('brought_migrate','public','CREATE')" | grep -qx t \
		  || { echo "e2e-first-run FAILED: the migrating role may not create tables" >&2; exit 1; }; \
		$(E2E_FIRST_RUN) exec -T postgres psql -U meridian -d brought -Atc \
		  "select count(*) from pg_roles r where r.rolcanlogin and r.rolname in ('meridian_lake','meridian_bor','meridian_instrument','meridian_street','meridian_conductor') and pg_has_role(r.rolname, 'brought_app', 'member')" \
		  | tee -a .e2e-first-run.log | grep -qx 5 \
		  || { echo "e2e-first-run FAILED: first run did not make the five seat holders' logins as members of brought_app" >&2; exit 1; }; \
		echo "  the roles are real: brought_app may not create tables and brought_migrate may"; \
		echo "  the seat holders' logins are made: five, each a member of brought_app"; \
	fi
	@$(E2E_FIRST_RUN) --profile e2e down -v --remove-orphans >>.e2e-first-run.log 2>&1
	@echo "e2e-first-run OK: an install given nothing, made to serve$(E2E_ROUTE_SAID)$(E2E_BACKEND_SAID)"

# The same run, taking the other route. Its own target rather than a loop, so
# a failure says which route failed without anybody reading a log.
e2e-first-run-brought:
	@$(MAKE) --no-print-directory e2e-first-run E2E_DB_ROUTE=brought

# And the same run again, through the firm's own directory rather than the
# bundled one. Its own target for the same reason, and it exists at all
# because three defects sat in that route undisturbed until 2026-09-23: the
# issuer written where the chart does not read it, the groups claim collected
# and dropped, and the bundle left on. Every other test here chose the bundle.
e2e-first-run-oidc:
	@$(MAKE) --no-print-directory e2e-first-run E2E_BACKEND=oidc

# Path 1 of the five: a real cluster, a real platform, and nobody in it.
#
# Not in ci-local. It wants a Kubernetes and the platform's compose, which a
# runner does not have, and it is the only test here that stands nothing in --
# the others use a Kubernetes that records calls without performing them and a
# platform that implements three of its endpoints in Python. What it reaches
# that they cannot is the wiring from the Job's Secret, through the chart's
# environment, to the permission the conductor writes when it restarts.
E2E_CLUSTER_NAMESPACE ?= meridian-e2e
E2E_EXTERNAL_CONTAINER ?= meridian-e2e-database
E2E_EXTERNAL_PORT ?= 15440
E2E_EXTERNAL_PASSWORD ?= e2e-dev-only
# The name the cluster reaches it by, which its certificate carries.
E2E_EXTERNAL_HOST ?= host.docker.internal
E2E_EXTERNAL_CA ?=
# Its own name: E2E_DB_ROUTE is the compose run's and defaults to `external`
# there, so sharing it would have made `make e2e-cluster` quietly take the
# route nobody asked it for.
E2E_CLUSTER_ROUTE ?= brought
# Set to anything to keep the namespace after a run that passed -- to sign in
# to it from a real browser, say. One that failed is always kept.
E2E_CLUSTER_KEEP ?=
E2E_BROWSER_IMAGE ?= meridian-e2e-browser:local
# Who installs and answers the wizard: this runner, or `meridian up --params`
# from meridian-cli's e2e image (its `make e2e-up` sets these).
E2E_DRIVER ?= runner
E2E_CLI_IMAGE ?= meridian-cli-e2e:local
# How people sign in: `local` (an account the deployment holds) or `ldap`
# (the firm's directory, which e2e-cluster-ldap starts).
E2E_CLUSTER_SIGN_IN ?= local
E2E_LDAP_CONTAINER ?= meridian-e2e-ldap
E2E_LDAP_PORT ?= 15389
E2E_IDP_CONTAINER ?= meridian-e2e-idp
E2E_IDP_PORT ?= 18100
E2E_PLATFORM_FROM_POD ?= http://host.docker.internal:9290
# The port every long-running component serves /metrics on in this run, set
# by an upgrade after the footprint is read with everything off, each
# series then held to the closed set (e2e/cluster/run.py's scraped). The
# base run's alone: the runs below that reuse this target set it empty.
E2E_CLUSTER_METRICS_PORT ?= 9464
# 1: the chart installed first where Pod Security's restricted level is
# enforced (e2e/cluster/run.py, enforced_install). CI's plain base install
# alone sets it (tools/ci_tier.py CLUSTERS); empty, the run is as before.
E2E_CLUSTER_ENFORCED ?=
e2e-cluster: network runtime-image analytics-image
	@command -v kubectl >/dev/null && kubectl cluster-info >/dev/null 2>&1 \
		|| { echo "e2e-cluster needs a cluster; point KUBECONFIG at one" >&2; exit 1; }
	@test -f "$(PLATFORM)/docker-compose.yaml" \
		|| { echo "no platform at $(PLATFORM); set PLATFORM=<path>" >&2; exit 1; }
	@# The runtime and analytics images are its prerequisites; and the browser
	@# the password branches are signed in with, in a pod.
	@$(DOCKER) build -q -t $(E2E_BROWSER_IMAGE) -f e2e/cluster/browser.Dockerfile e2e/cluster >/dev/null
	@# A cluster on the daemon that built the images sees them already; one
	@# that is not (k3d, kind) is handed them, or its pods pull tags that exist
	@# nowhere. Empty for Rancher Desktop and Docker Desktop.
	@# Each image proved in the node, retried once, the run stopped with the
	@# reason where one never arrives (e2e/cluster/image-load.sh). The
	@# database the wizard's deployment brings is handed over too, as the
	@# backup and failover runs hand it: a node pulling it from Docker Hub
	@# itself was refused for the rate limit, 429 for six minutes, and the
	@# database never came (PR CI 43648472142, k3s v1.33.13).
	@$(if $(E2E_IMAGE_LOAD),$(E2E_IMAGE_LOAD) $(RUNTIME_IMAGE) $(ANALYTICS_IMAGE) $(E2E_BROWSER_IMAGE) $(E2E_CHART_IMAGES) $(E2E_HARNESS_IMAGES) $(if $(filter cli,$(E2E_DRIVER)),$(E2E_CLI_IMAGE)),:)
	# A pod calls the platform host.docker.internal, so the platform has to
	# admit that name and expect it as the audience a deployment signs for.
	# Django refuses an unlisted Host before any view runs, which is a 400 with
	# nothing in the application log -- the same 400 on every endpoint, which
	# is what says it is not the endpoint.
	@MERIDIAN_ALLOWED_HOSTS=localhost,127.0.0.1,site,host.docker.internal \
	 MERIDIAN_EDGE_AUDIENCE=$(E2E_PLATFORM_FROM_POD) \
	 docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" \
		up -d --build --force-recreate site >.e2e-platform.log 2>&1 \
		|| { echo "e2e-cluster: the platform did not start; the tail of .e2e-platform.log:" >&2; \
		     tail -40 .e2e-platform.log >&2; exit 1; }
	# Its schema, because a compose that starts the site does not apply one and
	# the first command to touch a table is where that shows.
	@docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" \
		run --rm -T site python -m django migrate --settings platform_site.web.settings \
		>>.e2e-platform.log 2>&1 \
		|| { echo "e2e-cluster: the platform's schema could not be applied; the tail of .e2e-platform.log:" >&2; \
		     tail -40 .e2e-platform.log >&2; exit 1; }
	@kubectl delete namespace $(E2E_CLUSTER_NAMESPACE) --ignore-not-found --wait >/dev/null 2>&1
	@E2E_NAMESPACE=$(E2E_CLUSTER_NAMESPACE) E2E_IMAGE=$(RUNTIME_IMAGE) PLATFORM=$(PLATFORM) \
	 E2E_NODE_IMAGES="$(RUNTIME_IMAGE) $(ANALYTICS_IMAGE)" E2E_IMAGE_LOAD="$(E2E_IMAGE_LOAD)" \
	 E2E_PLATFORM_FROM_POD=$(E2E_PLATFORM_FROM_POD) E2E_DB_ROUTE=$(E2E_CLUSTER_ROUTE) \
	 E2E_SIGN_IN=$(E2E_CLUSTER_SIGN_IN) E2E_LDAP_SERVER=ldap://host.docker.internal:$(E2E_LDAP_PORT) \
	 E2E_IDP_ISSUER=http://host.docker.internal:$(E2E_IDP_PORT) \
	 E2E_BROWSER_IMAGE=$(E2E_BROWSER_IMAGE) \
	 E2E_DRIVER=$(E2E_DRIVER) E2E_CLI_IMAGE=$(E2E_CLI_IMAGE) \
	 E2E_UPGRADE_FROM=$(E2E_UPGRADE_FROM) E2E_UPGRADE_VERSION=$(E2E_UPGRADE_VERSION) E2E_HOST_PATHS=$(E2E_HOST_PATHS) \
	 E2E_EXTERNAL_CONTAINER=$(E2E_EXTERNAL_CONTAINER) E2E_EXTERNAL_PORT=$(E2E_EXTERNAL_PORT) \
	 E2E_EXTERNAL_PASSWORD=$(E2E_EXTERNAL_PASSWORD) E2E_CLUSTER_HTTP_PORT=$(E2E_CLUSTER_HTTP_PORT) \
	 E2E_EXTERNAL_HOST=$(E2E_EXTERNAL_HOST) E2E_EXTERNAL_CA=$(E2E_EXTERNAL_CA) \
 E2E_METRICS_PORT=$(E2E_CLUSTER_METRICS_PORT) E2E_ENFORCED_INSTALL=$(E2E_CLUSTER_ENFORCED) \
		$(PY) e2e/cluster/run.py; \
	  held=$$?; \
	  if [ $$held -ne 0 ] || [ -n "$(E2E_CLUSTER_KEEP)" ]; then \
	    echo "e2e-cluster: the namespace is left for reading. Remove it with:" >&2; \
	    echo "  kubectl delete namespace $(E2E_CLUSTER_NAMESPACE)" >&2; \
	  else \
	    kubectl delete namespace $(E2E_CLUSTER_NAMESPACE) --wait >/dev/null 2>&1; \
	  fi; \
	  exit $$held

# Path 2: the same run, against a database somebody already runs.
#
# A container outside the cluster, which is what a firm's own Postgres, a
# managed one from a cloud and one in Docker all look like from in here: a
# host and a port with two roles already on it. The roles are made before any
# of this, by the statements a firm's database administrator would run, which
# is the half of this route the deployment never does: and beside them each
# component's own login, a member of the serving role with its password and
# the serving session's bounds, as the SQL first run and the upgrade's
# preflight print (the coordinator and the CTO, 2026-12-13). All but the
# street's: the suite expects first run to refuse that one by name, and makes
# it from the SQL first run prints. It serves TLS under a
# private CA made now and trusted by nothing, which the deployment is given
# in database.caSecret (ruled 2026-11-08) and verifies the server against,
# by the name it is reached at.
e2e-cluster-external:
	@docker rm -f $(E2E_EXTERNAL_CONTAINER) >/dev/null 2>&1 || true
	@rm -rf .e2e-external-tls && mkdir -p .e2e-external-tls
	@docker run --rm --entrypoint sh -v "$(CURDIR)/.e2e-external-tls":/ca -w /ca alpine/openssl:3.3.2 -c '\
		openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=A private CA" -keyout ca.key -out ca.crt && \
		openssl req -newkey rsa:2048 -nodes -subj "/CN=$(E2E_EXTERNAL_HOST)" -keyout server.key -out server.csr && \
		printf "subjectAltName=DNS:$(E2E_EXTERNAL_HOST)\n" > ext.cnf && \
		openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ext.cnf -out server.crt && \
		chmod 644 server.key' >/dev/null 2>&1
	@docker run -d --name $(E2E_EXTERNAL_CONTAINER) \
		-e POSTGRES_PASSWORD=$(E2E_EXTERNAL_PASSWORD) \
		-v "$(CURDIR)/.e2e-external-tls":/tls:ro --entrypoint sh \
		-p $(E2E_EXTERNAL_PORT):5432 postgres:16-alpine -c '\
		mkdir -p /run/tls && cp /tls/server.crt /tls/server.key /run/tls/ && \
		chown postgres /run/tls/server.crt /run/tls/server.key && chmod 0600 /run/tls/server.key && \
		exec docker-entrypoint.sh postgres -c ssl=on \
			-c ssl_cert_file=/run/tls/server.crt -c ssl_key_file=/run/tls/server.key' >/dev/null
	@# Over TCP, not the socket. The image initialises behind a server that
	@# listens on its socket alone, says ready there, and then restarts; a
	@# check on the socket passes during that first one, and the statements
	@# below land in the gap between the two. The real server is the only one
	@# on TCP.
	@until docker exec $(E2E_EXTERNAL_CONTAINER) pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep 1; done
	@docker exec $(E2E_EXTERNAL_CONTAINER) psql -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 \
		-c "create database meridian" \
		-c "create role meridian_app login password '$(E2E_EXTERNAL_PASSWORD)'" \
		-c "create role meridian_migrate login password '$(E2E_EXTERNAL_PASSWORD)'" \
		$(foreach c,lake bor instrument conductor dashboard,-c "create role meridian_$(c) login password '$(E2E_EXTERNAL_PASSWORD)' in role meridian_app" -c "alter role meridian_$(c) set statement_timeout = '5s'" -c "alter role meridian_$(c) set jit = off") \
		>/dev/null
	@docker exec $(E2E_EXTERNAL_CONTAINER) psql -h 127.0.0.1 -U postgres -d meridian -v ON_ERROR_STOP=1 \
		-c "grant usage on schema public to meridian_app, meridian_migrate" \
		-c "grant create on schema public to meridian_migrate" \
		-c "revoke create on schema public from meridian_app, public" >/dev/null
	@$(MAKE) --no-print-directory e2e-cluster E2E_CLUSTER_METRICS_PORT= E2E_CLUSTER_ROUTE=external \
		E2E_EXTERNAL_CA="$(CURDIR)/.e2e-external-tls/ca.crt"; \
	  held=$$?; \
	  docker rm -f $(E2E_EXTERNAL_CONTAINER) >/dev/null 2>&1 || true; \
	  exit $$held

# The same run, signing people in through the firm's LDAP.
#
# Outside the cluster, as path 2's database is, because that is where a
# firm's directory is: a host and a port the deployment was told about. The
# tree is the compose suite's, loaded the way that suite loads it, so both
# mean the same alice and bob. The database is the one the chart brings;
# which database it is and how people sign in are independent, and each has
# its own run so a failure says which it was.
e2e-cluster-ldap:
	@docker rm -f $(E2E_LDAP_CONTAINER) >/dev/null 2>&1 || true
	@docker run -d --name $(E2E_LDAP_CONTAINER) \
		-e LDAP_ROOT=dc=example,dc=org -e LDAP_ADMIN_USERNAME=admin \
		-e LDAP_ADMIN_PASSWORD=ldap-admin-dev-only -e LDAP_SKIP_DEFAULT_TREE=yes \
		-v "$(CURDIR)/e2e/dashboard/ldap":/e2e-ldap:ro \
		-p $(E2E_LDAP_PORT):1389 bitnamilegacy/openldap:2.6 >/dev/null
	@# The image sets itself up on a temporary server, stops it, and starts
	@# the real one; both doors answer during the first, and loading the
	@# overlay into it failed with "Can't contact LDAP server" two runs in
	@# five. So: the real server's own line in the log, then both doors -- the
	@# port a pod will use and the socket the overlay is loaded through.
	@for i in $$(seq 1 60); do docker logs $(E2E_LDAP_CONTAINER) 2>&1 | grep -q "slapd starting" && exit 0; sleep 1; done; \
		echo "e2e-cluster-ldap: the directory never started" >&2; docker rm -f $(E2E_LDAP_CONTAINER) >/dev/null; exit 1
	@docker exec $(E2E_LDAP_CONTAINER) sh -c 'for i in $$(seq 1 60); do ldapsearch $(LDAP_DIR) -b "" -s base >/dev/null 2>&1 && ldapsearch -Q -Y EXTERNAL -H ldapi:/// -b cn=config -s base >/dev/null 2>&1 && exit 0; sleep 1; done; exit 1' \
		|| { echo "e2e-cluster-ldap: the directory did not come up" >&2; docker rm -f $(E2E_LDAP_CONTAINER) >/dev/null; exit 1; }
	@docker exec -i $(E2E_LDAP_CONTAINER) ldapmodify -Q -Y EXTERNAL -H ldapi:/// <e2e/dashboard/ldap/01-memberof.ldif >/dev/null
	@docker exec -i $(E2E_LDAP_CONTAINER) ldapadd $(LDAP_DIR) <e2e/dashboard/ldap/02-tree.ldif >/dev/null
	@$(MAKE) --no-print-directory e2e-cluster E2E_CLUSTER_METRICS_PORT= E2E_CLUSTER_SIGN_IN=ldap; \
	  held=$$?; \
	  docker rm -f $(E2E_LDAP_CONTAINER) >/dev/null 2>&1 || true; \
	  exit $$held

# The same run, signing people in through the firm's own provider.
#
# The stand-in the compose suite uses, outside the cluster: real RS256, real
# discovery, a real token exchange from the pod. Its issuer is
# host.docker.internal, which is what the pod calls this machine; the runner
# plays the browser and reaches the same name at 127.0.0.1. Both sides
# holding one issuer string is what a real provider gives, and what the
# dashboard checks every token against.
e2e-cluster-oidc:
	@docker rm -f $(E2E_IDP_CONTAINER) >/dev/null 2>&1 || true
	@docker run -d --name $(E2E_IDP_CONTAINER) \
		-e E2E_IDP_ISSUER=http://host.docker.internal:$(E2E_IDP_PORT) -e E2E_IDP_PORT=8100 \
		-v "$(CURDIR)/e2e/dashboard":/e2e:ro \
		-p $(E2E_IDP_PORT):8100 python:3.12-alpine python -u /e2e/fake_idp.py >/dev/null
	@for i in $$(seq 1 30); do curl -sf http://127.0.0.1:$(E2E_IDP_PORT)/.well-known/openid-configuration >/dev/null && exit 0; sleep 1; done; \
		echo "e2e-cluster-oidc: the provider did not come up" >&2; docker rm -f $(E2E_IDP_CONTAINER) >/dev/null; exit 1
	@$(MAKE) --no-print-directory e2e-cluster E2E_CLUSTER_METRICS_PORT= E2E_CLUSTER_SIGN_IN=oidc; \
	  held=$$?; \
	  docker rm -f $(E2E_IDP_CONTAINER) >/dev/null 2>&1 || true; \
	  exit $$held

# The same run, as an upgrade in place (task kernel/upgrading-a-deployment-in-
# place): the chart published last, installed and set up through its wizard,
# then upgraded to this checkout's chart and image as an administrator does,
# `helm upgrade --reset-then-reuse-values --wait`. It then holds the namespace
# to what an upgrade must leave: every pod on the new image, no container
# restarted, at most three old ReplicaSets a Deployment and no finished Job
# from an earlier revision. Its own target, so a failure says it was the
# upgrade; no browser or terminal, which the install runs already prove and
# which an upgrade does not change.
#
# The proof of the volume pods' new owners (v31b item 7)
# runs in both: the key, the database, backups on a claim beside the WAL
# archive, the registry and an edge plugin's storage in the tolerant run
# (hostPath volumes, which take no group, in a run of their own, below);
# Patroni, JetStream and the archive on a claim in the ha run, after a fresh
# ha install where restricted is enforced; and in each a rollback to the
# published chart, written to, and a second upgrade. The base is the latest
# published chart, which runs each volume pod as this checkout's does: it
# stands for the chart dev runs. The host paths run starts from it too.
#
# The chart comes from where `publish` pushes it, the latest version unless
# E2E_UPGRADE_VERSION names one, and its image from the registry it names: the
# cluster pulls both. Made with the helm on the path, which CI makes Helm 4:
# its --wait is the one that failed.
#
# With PROFILE=ha, the same upgrade of the HA configuration (v31b item 7, the
# volume pods' upgrade proof), in the failover runs' harness and on their
# cluster, three agents in zones: the published chart installed in the ha
# profile with the images it was published beside, the database's members
# under Patroni, the WAL archive on a claim every member mounts and the
# broker's JetStream servers written to, then upgraded to this checkout's
# chart and images and held to what each kept (e2e/failover/run.py,
# upgraded_from_published):
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-upgrade PROFILE=ha \
#     E2E_K3D_AGENTS=3 E2E_K3D_ZONES="zone-a zone-b zone-c"
E2E_UPGRADE_FROM ?=
E2E_UPGRADE_VERSION ?=
E2E_HOST_PATHS ?=
E2E_PUBLISHED_CHART ?= oci://ghcr.io/open-meridian/charts/meridian-runtime
E2E_UPGRADE_HA = $(and $(filter e2e-cluster-upgrade,$(E2E_CLUSTER_TARGET)),$(filter ha,$(PROFILE)))
e2e-cluster-upgrade:
	@$(if $(filter ha,$(PROFILE)),$(MAKE) --no-print-directory e2e-cluster-failover FAILURE= E2E_UPGRADE_FROM=$(E2E_PUBLISHED_CHART),$(MAKE) --no-print-directory e2e-cluster E2E_CLUSTER_METRICS_PORT= E2E_UPGRADE_FROM=$(E2E_PUBLISHED_CHART))

# Storage that takes no group, a run of its own (e2e/cluster/run.py,
# on_host_paths): a deployment of the published chart with its key, its
# database's data and its backups (backup.path, the WAL archive beside
# them) on hostPath volumes, and an edge plugin on an image that names no
# user, upgraded to this checkout's chart; rolled back by `meridian
# rollback-deployment` (E2E_CLI_IMAGE, meridian-cli's `e2e` image), and
# upgraded again with root kept. It runs in e2e-cluster's harness, the
# platform beside it, and goes through first run by the wizard.
#
# Its base is the published chart the other upgrade runs start from, its
# conductor and database set to run as root: what wrote those volumes as
# root, and what the upgrade then leaves out.
# INTERIM(v33): the host paths run keeps the conductor and the database as root on storage that takes no group (conductor.runAsUser and database.runAsUser 0), until storage that takes no group is ruled, by the proposal due before v33's plan, and built in v33 items 9 and 10 (K2b known gaps, row 5)
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-host-paths
.PHONY: e2e-cluster-upgrade e2e-cluster-host-paths
e2e-cluster-host-paths:
	@$(MAKE) --no-print-directory e2e-cluster E2E_CLUSTER_METRICS_PORT= E2E_UPGRADE_FROM=$(E2E_PUBLISHED_CHART) E2E_HOST_PATHS=1

# Any of the five cluster runs, on a k3d cluster made for it and removed after:
# what CI runs, and what anybody with Docker and k3d can run to reproduce it.
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-oidc
#
# The four reach everything outside the cluster -- the platform, a database
# somebody runs, the directory, the provider -- as host.docker.internal.
# Rancher Desktop and Docker Desktop resolve that inside a pod; Linux does not.
# So the cluster is put on a network whose gateway is fixed, the name is
# pointed at that gateway in the nodes and in CoreDNS, and the host's published
# ports answer there. Nothing the runs assert changes.
#
# The run reaches the deployment through the chart's Ingress and the cluster's
# own controller, as a laptop's Rancher Desktop does (spec/live-plugin-
# development, ruling 1): so k3s keeps the Traefik it ships, the cluster's port
# 80 is this machine's, where `<namespace>.localhost` resolves, and the run
# starts once Traefik is serving. Port 80 is a runner's to give; on a laptop
# whose own cluster holds it, publish another (E2E_CLUSTER_HTTP_PORT, below).
#
# CoreDNS is restarted once it is made. k3d adds the name after CoreDNS has
# started, and CoreDNS reads that file through a mount that never updates:
# without the restart the name resolves to nothing on a runner, and to the
# desktop's own answer on a laptop, which hides the defect. With the airgap
# tarball (E2E_K3S_AIRGAP), CoreDNS's image is handed to every node first, as
# the chart's are (e2e/cluster/image-load.sh, from the host's Docker, where
# tools/ci-k3s-images.sh loaded it from the tarball): the restarted pod,
# placed on any node, pulls nothing, where before one placed on a node whose
# own import had not ended pulled it from Docker Hub.
#
# The cluster is never put in this machine's kubeconfig, and the current
# context is never switched to it (on 2026-10-28 a run left a person's
# kubectl and `meridian` pointed at the test cluster): every step here reads
# the cluster's own file, E2E_K3D_KUBECONFIG, as KUBECONFIG.
#
# Nothing uses the cluster until it is ready. `k3d cluster create --wait`
# returns once the server has started, which is before k3s has made its own
# deployments or its aggregated API answers, and on 2026-09-29 three runs
# failed there before any product code ran: CoreDNS not found by the restart,
# the API server unable to handle the request, and a pre-install hook left
# waiting five minutes. So each step below is waited for in turn, each for at
# most E2E_K3D_READY_SECONDS, with a line saying what and for how long, and on
# giving up the cluster's pods: the API server ready; the default service
# account made, which is the controllers running; k3s's own deployments there
# and available (E2E_K3D_SYSTEM: names, the database's volume, the metrics API
# helm's discovery lists, and the Ingress the run arrives through); and every
# API group discoverable, since a helm install asks for them all. A cluster
# that fails to be created at all is made once more before giving up.
K3D ?= k3d
# The Kubernetes dev and CI run (rulings 849, 935): k3s at this version,
# pinned rather than k3d's default, which moves with k3d. CI runs the base
# install on each other supported minor as well, each naming its own
# E2E_K3S_IMAGE (.github/workflows/ci.yaml).
KUBERNETES_VERSION := 1.36.5
E2E_K3S_IMAGE ?= rancher/k3s:v$(KUBERNETES_VERSION)-k3s1
# The k3s release's airgap tarball of its system images, for E2E_K3S_IMAGE's
# version and this machine's architecture, handed to every node, where k3s
# imports it before it starts a pod, so nothing in kube-system is pulled
# from Docker Hub. CI's cluster jobs set it (.github/actions/k3s-images,
# tools/ci-k3s-images.sh), with the node image loaded beside it; empty, the
# system images are pulled as k3s pulls them.
E2E_K3S_AIRGAP ?=
E2E_K3D_CLUSTER ?= meridian-e2e
E2E_K3D_NETWORK ?= meridian-k3d
E2E_K3D_SUBNET ?= 172.28.0.0/16
E2E_K3D_GATEWAY ?= 172.28.0.1
E2E_K3D_API ?= 127.0.0.1:16443
E2E_K3D_KUBECONFIG ?= $(CURDIR)/.e2e-k3d.kubeconfig
E2E_CLUSTER_TARGET ?= e2e-cluster
# Set to anything to keep the cluster afterwards, for reading.
E2E_K3D_KEEP ?=
E2E_K3D_READY_SECONDS ?= 300
# How long every node container must have run without a restart, Ready at the
# end, before the cluster counts as ready (e2e/cluster/nodes-steady.sh, v31a
# item 11): longer than the 15-20 s restart loop of queue run 45395079443's
# agent-2. Timed from the cluster's making, so a cluster that never restarted
# has it by the last wait; asked within the ready wait's own bound.
E2E_K3D_STEADY_SECONDS ?= 30
E2E_K3D_SYSTEM ?= coredns local-path-provisioner metrics-server traefik
# This machine's port the cluster's port 80 is published on, and the one
# e2e/cluster/run.py reaches the dashboard's Ingress at: 80 by default, as CI
# runs. On a laptop whose own cluster holds 80 (Rancher Desktop forwards it to
# its own ingress) every run, the Ingress ones included, is run with another:
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-oidc E2E_CLUSTER_HTTP_PORT=18085
# E2E_K3D_HTTP is its older name, still read.
E2E_CLUSTER_HTTP_PORT ?= 80
E2E_K3D_HTTP ?= $(E2E_CLUSTER_HTTP_PORT)
# The namespace the run installs into, whose pods and events go to
# .e2e-cluster.log when it fails: the backup run's own for that run. CI run
# 38188494317's backup failure logged no pod at all, read from meridian-e2e,
# which that run never makes.
E2E_K3D_NAMESPACE = $(if $(filter e2e-cluster-backup,$(E2E_CLUSTER_TARGET)),$(E2E_BACKUP_NAMESPACE),$(if $(or $(filter e2e-cluster-failover e2e-cluster-scaled e2e-cluster-reconfigure,$(E2E_CLUSTER_TARGET)),$(E2E_UPGRADE_HA)),$(E2E_FAILOVER_NAMESPACE),$(if $(filter e2e-cluster-host-paths,$(E2E_CLUSTER_TARGET)),$(E2E_CLUSTER_NAMESPACE)-hostpath,$(E2E_CLUSTER_NAMESPACE))))
# Agents beside the server, and the zones they are labelled into, one each
# in order (step 3b): the HA configuration's runs make three, in three
# zones. None by default: one node, as a desktop runs.
E2E_K3D_AGENTS ?= 0
E2E_K3D_ZONES ?=
# A directory every node mounts, for the reconfigure run (step 3b part 7)
# and the ha upgrade: the WAL archive in ha is on storage every member
# mounts (a node's own directory is refused with standbys), as NFS or a
# cloud's file store would be. A Docker volume of the cluster's own, made
# with it and removed with it, mounted on every node at this path, which
# e2e/failover/run.py's archive is a hostPath volume under.
E2E_K3D_SHARED = $(if $(or $(filter e2e-cluster-reconfigure,$(E2E_CLUSTER_TARGET)),$(filter reconfigure,$(PROFILE)),$(E2E_UPGRADE_HA)),$(E2E_K3D_CLUSTER)-shared)
E2E_K3D_SHARED_PATH = /var/lib/meridian-e2e-shared
# The broker's disk full (fault 1; FAILURE=broker-disk-full, ha only): a
# bounded filesystem this machine already mounts at this path, which
# failover-repeat loop-mounts before the cluster is made (its step "The
# broker's bounded disk"). Mounted on every node at the same path; the
# class's volumes for the JetStream servers' stores are on it, the
# databases' are not. Empty, as by default: none.
E2E_K3D_BROKER_DISK ?=
# How much of each container's log .e2e-cluster.log keeps when a run fails,
# timestamped, and e2e/failover/run.py's dump as a class fails: ten minutes
# and more of every quiet container (a database member under Patroni says
# something every two seconds), past a reconfigure's first upgrade, and
# minutes of one answering a flood, a refusal a line (stage M2).
E2E_K3D_LOG_LINES ?= 5000

# `ready <what> <command...>`: the command, every two seconds until it
# succeeds or E2E_K3D_READY_SECONDS have passed. Sooner where a kube-system
# pod's sandbox is stuck: in ContainerCreating with its sandbox not made for
# more than 60 s by this machine's clock (e2e/cluster/stuck-sandbox.sh, which
# says the pod, its node and how long, then `kubectl describe pod`,
# kube-system's events and every pod). A sandbox starts in seconds; about 1%
# of cluster jobs from 2026-11-17 had one stuck until the wait gave up at
# 300 s, and their runner then hung. $$seen, made by the recipe, keeps the
# pods each turn found so.
K3D_READY = ready() { \
	  what="$$1"; shift; start=$$(date +%s); \
	  echo "e2e-cluster-k3d: waiting for $$what, at most $(E2E_K3D_READY_SECONDS)s"; \
	  until "$$@" >/dev/null 2>&1; do \
	    if ! e2e/cluster/stuck-sandbox.sh "$$seen" "$$what" "$$start" >&2; then \
	      echo "e2e-cluster-k3d: the cluster is left; remove it with: $(K3D) cluster delete $(E2E_K3D_CLUSTER)" >&2; \
	      return 1; \
	    fi; \
	    if [ $$(($$(date +%s) - start )) -ge $(E2E_K3D_READY_SECONDS) ]; then \
	      echo "e2e-cluster-k3d: gave up on $$what after $(E2E_K3D_READY_SECONDS)s. It said:" >&2; \
	      "$$@" >&2 || true; \
	      echo "e2e-cluster-k3d: and the cluster's pods:" >&2; \
	      kubectl get pods -A -o wide >&2 || true; \
	      echo "e2e-cluster-k3d: the cluster is left; remove it with: $(K3D) cluster delete $(E2E_K3D_CLUSTER)" >&2; \
	      return 1; \
	    fi; \
	    sleep 2; \
	  done; \
	  echo "e2e-cluster-k3d:   ready after $$(( $$(date +%s) - start ))s"; \
	}

# What the host's Docker pulled while the cluster was made (k3d's own
# loadbalancer and tools images, the node image), as `docker events` heard
# it from just before `k3d cluster create` until the cluster was ready: CI
# loads each of them first (tools/ci-k3s-images.sh), and its cluster jobs
# fail a run where this line is not none, and warn where the kube-system
# one before it is not (tools/ci-watchdog.sh proof pulls). Run 45300919431 died making the
# cluster when its runner could not pull k3d's images. The listener ends
# with the cluster ready, or when making it fails.
# Where kube-system did pull, who: each Pulling event's time, node and pod,
# kube-system's pods, and what each node's k3s said of importing the airgap
# tarball and holds of the image now. The line above only names the image,
# and the cluster is gone by the time the job is read: runs 45265929792,
# 45273067565, 45300919431 and 45333826556 each pulled CoreDNS in a
# three-agent cluster that had the tarball, and kept nothing saying which
# node or why. Said to stderr; it never fails the make.
E2E_K3D_WHO_PULLED = echo "e2e-cluster-k3d: who pulled (time, node, pod, message):"; \
	kubectl get events -A --field-selector reason=Pulling -o jsonpath='{range .items[*]}{.metadata.creationTimestamp}{" "}{.source.host}{" "}{.involvedObject.namespace}{"/"}{.involvedObject.name}{" "}{.message}{"\n"}{end}'; \
	kubectl -n kube-system get pods -o wide; \
	for node in $$(docker ps --filter label=k3d.cluster=$(E2E_K3D_CLUSTER) --format '{{.Names}}' | grep -e '-server-' -e '-agent-' | sort); do \
	  echo "e2e-cluster-k3d: $$node, its k3s on importing images (the last 20 lines), and the images it holds now:"; \
	  docker logs "$$node" 2>&1 | grep -i -e import -e 'agent/images' | tail -n 20; \
	  docker exec "$$node" crictl images 2>&1 | sed 's/^/    /'; \
	done

# The images the chart takes from Docker Hub, as its values pin them: the
# brought database's, the broker's and the plugin registry's. Each cluster
# run hands them to every node (E2E_IMAGE_LOAD) with the images built here,
# so no node pulls one itself: the host pulls each once, tries again where
# Docker Hub's rate limit refuses it, and stops the run saying so where it
# still does. PR CI 46182498533's ha failover run had the database's handed
# over and not the other two: every node's pull of the broker's and the
# registry's was refused, 429, for five minutes, no broker server started,
# and the run ended in its wait for the servers to form. Held to the chart's
# values by tools/test_ci_scripts.py.
E2E_CHART_IMAGES := postgres:16-alpine nats:2.14.10-alpine registry:2.8.3

# The image e2e/cluster/run.py's own pods run from Docker Hub: the one that
# waits for the registry before an upload. Handed to every node with the
# chart's, so no node pulls it. PR CI 49206071613's k3s v1.33.13 run: the
# upload's copy of busybox:1.36 from Docker Hub, inside its pod, was refused,
# 429, on each of the Job's five tries, and the upload never happened. The
# copy now reads a mirror with no such limit (run.py's PUSHED_FROM). Held to
# run.py by tools/test_ci_scripts.py.
E2E_HARNESS_IMAGES := curlimages/curl:8.10.1

# What Docker says of every node container of a failed run, one that exited
# among them, and its k3s's first and last 200 lines
# (e2e/cluster/node-state.sh), in .e2e-k3d-nodes.log, which CI keeps with the
# run's other logs: written
# before anything asks the API server and before the cluster is removed. PR
# CI 49179482006's host paths run: its one node's k3s restarted mid-run, the
# API server answered nothing for 12 s, and the cluster was gone before
# anything read the container's exit code, its restart count or why.
E2E_K3D_PULLS_END = kill $$(cat .e2e-k3d-pulls.pid 2>/dev/null) 2>/dev/null; rm -f .e2e-k3d-pulls.pid

e2e-cluster-k3d:
	@docker network inspect $(E2E_K3D_NETWORK) >/dev/null 2>&1 \
		|| docker network create --subnet $(E2E_K3D_SUBNET) --gateway $(E2E_K3D_GATEWAY) $(E2E_K3D_NETWORK) >/dev/null
	@$(K3D) cluster delete $(E2E_K3D_CLUSTER) >/dev/null 2>&1 || true
	@$(if $(E2E_K3D_SHARED),docker volume rm -f $(E2E_K3D_SHARED) >/dev/null && docker volume create $(E2E_K3D_SHARED) >/dev/null,:)
	@echo "e2e-cluster-k3d: a cluster for $(E2E_CLUSTER_TARGET), on $(E2E_K3S_IMAGE)$(if $(E2E_K3S_AIRGAP), with its system images from $(E2E_K3S_AIRGAP))"
	@$(if $(E2E_K3S_AIRGAP),test -s "$(E2E_K3S_AIRGAP)" || { echo "e2e-cluster-k3d: E2E_K3S_AIRGAP names $(E2E_K3S_AIRGAP): it is not there" >&2; exit 1; },:)
	@rm -f .e2e-k3d-pulls.log .e2e-k3d-nodes.log; { docker events --filter type=image --filter event=pull --format '{{.Actor.ID}}' \
		>.e2e-k3d-pulls.log 2>&1 & echo $$! >.e2e-k3d-pulls.pid; }; sleep 1
	@: >.e2e-k3d.log; made=; nodes=; at=0; \
	if [ "$(E2E_K3D_AGENTS)" != 0 ]; then nodes="--agents $(E2E_K3D_AGENTS)"; fi; \
	$(if $(E2E_K3D_SHARED),nodes="$$nodes --volume $(E2E_K3D_SHARED):$(E2E_K3D_SHARED_PATH)@server:*;agent:*";) \
	$(if $(E2E_K3D_BROKER_DISK),nodes="$$nodes --volume $(E2E_K3D_BROKER_DISK):$(E2E_K3D_BROKER_DISK)@server:*;agent:*";) \
	for zone in $(E2E_K3D_ZONES); do \
	  nodes="$$nodes --k3s-node-label topology.kubernetes.io/zone=$$zone@agent:$$at"; at=$$((at + 1)); \
	done; \
	for attempt in 1 2; do \
	  if $(K3D) cluster create $(E2E_K3D_CLUSTER) --image $(E2E_K3S_IMAGE) --network $(E2E_K3D_NETWORK) $$nodes \
		--host-alias $(E2E_K3D_GATEWAY):host.docker.internal \
		$(if $(E2E_K3S_AIRGAP),--volume "$(abspath $(E2E_K3S_AIRGAP)):/var/lib/rancher/k3s/agent/images/$(notdir $(E2E_K3S_AIRGAP))@server:*;agent:*") \
		--api-port $(E2E_K3D_API) -p "$(E2E_K3D_HTTP):80@loadbalancer" \
		--kubeconfig-update-default=false --kubeconfig-switch-context=false \
		--wait --timeout $(E2E_K3D_READY_SECONDS)s >>.e2e-k3d.log 2>&1; then made=yes; break; fi; \
	  echo "e2e-cluster-k3d: making the cluster failed, attempt $$attempt of 2; the tail of .e2e-k3d.log:" >&2; \
	  tail -20 .e2e-k3d.log >&2; \
	  $(K3D) cluster delete $(E2E_K3D_CLUSTER) >/dev/null 2>&1 || true; \
	done; \
	[ -n "$$made" ] || { $(E2E_K3D_PULLS_END); echo "e2e-cluster-k3d: the cluster could not be made, twice" >&2; exit 1; }
	@$(K3D) kubeconfig get $(E2E_K3D_CLUSTER) > $(E2E_K3D_KUBECONFIG)
	@$(K3D_READY); export KUBECONFIG=$(E2E_K3D_KUBECONFIG); began=$$(date +%s); \
	seen=$$(mktemp); steady=$$(mktemp); trap 'rm -f "$$seen" "$$steady"; $(E2E_K3D_PULLS_END)' EXIT; \
	e2e/cluster/nodes-steady.sh $(E2E_K3D_CLUSTER) "$$steady" >/dev/null 2>&1; \
	ready "the API server (/readyz)" kubectl get --raw /readyz \
	&& ready "the default service account" kubectl -n default get serviceaccount default \
	&& ready "kube-system's deployments to exist: $(E2E_K3D_SYSTEM)" kubectl -n kube-system get deployment $(E2E_K3D_SYSTEM) \
	&& ready "kube-system's deployments to be available" kubectl -n kube-system wait --for=condition=Available --timeout=10s deployment $(E2E_K3D_SYSTEM) \
	&& ready "every API group to be discoverable" kubectl api-resources \
	&& $(if $(E2E_K3S_AIRGAP),coredns=$$(kubectl -n kube-system get deployment coredns -o jsonpath='{.spec.template.spec.containers[0].image}') \
		&& e2e/cluster/image-load.sh $(K3D) $(E2E_K3D_CLUSTER) "$$coredns" &&) \
	kubectl -n kube-system rollout restart deploy/coredns >/dev/null \
	&& ready "CoreDNS to come back from its restart" kubectl -n kube-system rollout status deploy/coredns --timeout=10s \
	&& ready "every node Ready, its container running and not restarting for $(E2E_K3D_STEADY_SECONDS)s" \
		env E2E_K3D_STEADY_SECONDS=$(E2E_K3D_STEADY_SECONDS) e2e/cluster/nodes-steady.sh $(E2E_K3D_CLUSTER) "$$steady" \
	&& echo "e2e-cluster-k3d: the cluster is ready, $$(( $$(date +%s) - began ))s after it was made" \
	&& pulled=$$(kubectl get events -A --field-selector reason=Pulling \
		-o jsonpath='{range .items[*]}{.message}{"; "}{end}' 2>/dev/null | sed 's/Pulling image //g'; true) \
	&& echo "e2e-cluster-k3d: images pulled while it was made: $${pulled:-none}" \
	&& { [ -z "$$pulled" ] || { $(E2E_K3D_WHO_PULLED); } >&2 || true; } \
	&& host=$$($(E2E_K3D_PULLS_END); sort -u .e2e-k3d-pulls.log 2>/dev/null | paste -sd ' ' -) \
	&& echo "e2e-cluster-k3d: images the host pulled while it was made: $${host:-none}"
	@KUBECONFIG=$(E2E_K3D_KUBECONFIG) $(MAKE) --no-print-directory $(E2E_CLUSTER_TARGET) \
		E2E_IMAGE_LOAD="e2e/cluster/image-load.sh $(K3D) $(E2E_K3D_CLUSTER)" E2E_CLUSTER_HTTP_PORT=$(E2E_K3D_HTTP); \
	  held=$$?; \
	  if [ $$held -ne 0 ]; then \
	    e2e/cluster/node-state.sh 200 $$(docker ps -a --filter label=k3d.cluster=$(E2E_K3D_CLUSTER) --format '{{.Names}}' | grep -e '-server-' -e '-agent-' | sort) > .e2e-k3d-nodes.log 2>&1; \
	    echo "e2e-cluster-k3d: what the cluster said, in .e2e-cluster.log, and Docker of its nodes, in .e2e-k3d-nodes.log" >&2; \
	    { KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl get pods -A -o wide; \
	      KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl -n $(E2E_K3D_NAMESPACE) get events --sort-by=.lastTimestamp; \
	      for pod in $$(KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl -n $(E2E_K3D_NAMESPACE) get pods -o name); do \
	        for c in $$(KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl -n $(E2E_K3D_NAMESPACE) get $$pod \
	            -o jsonpath='{.spec.initContainers[*].name} {.spec.containers[*].name}'); do \
	          echo "== $$pod, $$c"; \
	          KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl -n $(E2E_K3D_NAMESPACE) logs $$pod -c $$c --timestamps --tail=$(E2E_K3D_LOG_LINES); \
	          echo "== $$pod, $$c before, if it restarted"; \
	          KUBECONFIG=$(E2E_K3D_KUBECONFIG) kubectl -n $(E2E_K3D_NAMESPACE) logs $$pod -c $$c --previous --timestamps --tail=$(E2E_K3D_LOG_LINES); \
	        done; \
	      done; } > .e2e-cluster.log 2>&1; \
	  fi; \
	  if [ -n "$(E2E_K3D_KEEP)" ]; then \
	    echo "e2e-cluster-k3d: kept; KUBECONFIG=$(E2E_K3D_KUBECONFIG)" >&2; \
	  else \
	    $(K3D) cluster delete $(E2E_K3D_CLUSTER) >/dev/null 2>&1; \
	    $(if $(E2E_K3D_SHARED),docker volume rm -f $(E2E_K3D_SHARED) >/dev/null 2>&1;) \
	    rm -f $(E2E_K3D_KUBECONFIG); \
	  fi; \
	  exit $$held

# Backup and restore, proved (task kernel/a-deployment-is-backed-up-and-
# restored): a deployment with people, access, settings with a secret sealed,
# and a book, backed up by the chart's CronJob on its schedule and by
# `meridian backup --to`, wiped as a reset of the cluster wipes it, restored by
# `meridian restore`, and held to what it was (e2e/backup/run.py). With its WAL
# archived (step 3b): restored in place to a time between two commits and held
# to it row for row, and page checksums turned on in a database without them,
# each the offline Job's act the CLI drives, timed into .e2e-backup-claims.jsonl.
# The real
# CLI, built from meridian-cli beside this checkout; the backup image from
# deploy/backup. No platform and no Ingress.
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-backup E2E_K3D_HTTP=18080
#
# It refuses any kube context that is not a k3d or kind cluster's: it
# installs, wipes and restores, and a cluster somebody uses is never where
# that happens. E2E_BACKUP_RUNTIME names a runtime image already built (a
# published one, for a change to the chart alone) instead of building it.
CLI ?= ../meridian-cli
E2E_BACKUP_NAMESPACE ?= meridian-backup-e2e
E2E_BACKUP_IMAGE ?= meridian-backup:local
E2E_BACKUP_RUNTIME ?=
E2E_BACKUP_CLI_IMAGE ?= meridian-cli-e2e:local
e2e-cluster-backup: backup-cli-image $(if $(E2E_BACKUP_RUNTIME),,runtime-image analytics-image)
	@ctx="$$(kubectl config current-context 2>/dev/null)"; \
	case "$$ctx" in k3d-*|kind-*) ;; \
	*) echo "e2e-cluster-backup: the kube context is '$$ctx', which is not a k3d or kind cluster's. It installs, wipes and restores: run it on a cluster made for it, make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-backup" >&2; exit 1;; esac
	@echo "e2e-cluster-backup: building the backup image, and the database's with pgBackRest for its WAL archive"
	@$(DOCKER) build -q -t $(E2E_BACKUP_IMAGE) -f deploy/backup/Dockerfile . >/dev/null
	@$(DOCKER) build -q -t $(E2E_POSTGRES_IMAGE) -f deploy/database/Dockerfile . >/dev/null
	@$(if $(E2E_IMAGE_LOAD),$(E2E_IMAGE_LOAD) $(or $(E2E_BACKUP_RUNTIME),$(RUNTIME_IMAGE)) $(if $(E2E_BACKUP_RUNTIME),,$(ANALYTICS_IMAGE)) $(E2E_BACKUP_IMAGE) $(E2E_POSTGRES_IMAGE) $(E2E_CHART_IMAGES),:)
	@kubectl delete namespace $(E2E_BACKUP_NAMESPACE) --ignore-not-found --wait >/dev/null 2>&1
	@rm -f .e2e-backup-claims.jsonl .e2e-backup-figures.jsonl
	@E2E_NAMESPACE=$(E2E_BACKUP_NAMESPACE) E2E_IMAGE=$(or $(E2E_BACKUP_RUNTIME),$(RUNTIME_IMAGE)) \
	 E2E_BACKUP_IMAGE=$(E2E_BACKUP_IMAGE) E2E_CLI_IMAGE=$(E2E_BACKUP_CLI_IMAGE) E2E_WORKDIR="$(CURDIR)" \
	 E2E_POSTGRES_IMAGE=$(E2E_POSTGRES_IMAGE) \
		$(PY) e2e/backup/run.py; \
	  held=$$?; \
	  if [ $$held -ne 0 ] || [ -n "$(E2E_CLUSTER_KEEP)" ]; then \
	    echo "e2e-cluster-backup: the namespace is left for reading. Remove it with:" >&2; \
	    echo "  kubectl delete namespace $(E2E_BACKUP_NAMESPACE)" >&2; \
	  else \
	    kubectl delete namespace $(E2E_BACKUP_NAMESPACE) --wait >/dev/null 2>&1; \
	  fi; \
	  rm -rf "$(CURDIR)"/meridian-backup-e2e-*; \
	  exit $$held

# The desktop footprint's peak, judged by the median of the cluster jobs'
# peaks (step 3b, decided under A): each e2e-cluster job writes its own
# (E2E_FOOTPRINT_PEAK), and this holds their median to v29's baseline,
# printing every job's and the highest. CI's footprint-judge job runs it on
# every job's file; locally, on whatever runs were kept.
FOOTPRINT_PEAKS ?= $(wildcard .e2e-footprint-peak*.txt)
footprint-judge:
	@test -n "$(FOOTPRINT_PEAKS)" || { echo "footprint-judge: no job's peak to judge; set FOOTPRINT_PEAKS=<files>" >&2; exit 1; }
	@$(PY) tools/footprint.py judge --baseline deploy/footprint-baseline.yaml $(FOOTPRINT_PEAKS)

# The claims ledger (366; ruling 1113; spec/a-deployment-scales-out-and-
# fails-over-by-configuration section 15): each failure class CI's green
# runs measured, per profile and component, beside its bound and its RPO's,
# in deploy/claims-ledger.json (tools/claims.py). Limits are public and
# measured figures are private (PO 2026-11-15): a run's claims lines, and
# the ledger here, say the class, its bounds and whether they were held;
# the figures stay beside the run (.e2e-*-figures.jsonl), printed nowhere
# and kept by no job, and a ledger with them is written outside the
# checkout by `tools/claims.py figures` from a private run's. claims-check
# holds the ledger to its bounds in the gate; CI's claims-check job holds
# it, and every one of the run's lines, to them, and fails a class the
# ledger holds that the run did not measure. claims-ledger writes it again
# from runs' claims files -- CI keeps each as an artifact
# (failover-claims-<profile>, backup-claims) -- a reviewed change naming the
# runs:
#
#   gh run download <run> -p 'failover-claims-*' -p backup-claims -D .claims
#   make claims-ledger CLAIMS="$(find .claims -name '*.jsonl')"
CLAIMS ?= $(wildcard .e2e-*-claims.jsonl)
# CI's two tiers (the PO's ruling of 2026-11-08; tools/ci_tier.py): the
# merge queue's plan runs every stage of ci-local, every harness group and
# every cluster run, and ci.yaml takes each tiered job from the plan and
# fails a queue run where a job did not succeed, unless an earlier run of
# every job recorded its proof of the tree, and ci-local reads it again
# (`ci_tier.py reuse`). `ci_tier.py table` lists every job by event. And,
# before a push, the head commit's `Ci-Tier:` line read by git as its
# trailer (`ci_tier.py trailer`; a blank line inside the block hid four).
ci-tier-check:
	@$(PY) tools/ci_tier.py --self-test >/dev/null
	@$(PY) tools/ci_tier.py check
	@$(PY) tools/ci_tier.py trailer

# The cluster harnesses' own tests, no cluster (PR CI 44604574060): what a
# finished rollout is (e2e/cluster/rollout.py), and the failover run's waits
# after an upgrade and its client of the dashboard, whose forward ends with
# the pod it landed on (e2e/failover/self_test.py). And the cluster jobs'
# own scripts with stand-ins (tools/test_ci_scripts.py): k3s's and k3d's
# images, the pulls proof and a failed job's last line.
e2e-harness-check:
	@$(PY) e2e/cluster/rollout.py --self-test
	@said="$$($(PY) e2e/failover/self_test.py 2>&1)" \
		|| { echo "$$said" >&2; echo "e2e-harness-check FAILED" >&2; exit 1; }
	@echo "failover harness: self-test OK"
	@$(PY) e2e/first-run/self_test.py || { echo "e2e-harness-check FAILED" >&2; exit 1; }
	@echo "first run's stand-in for Kubernetes: self-test OK"
	@said="$$($(PY) tools/test_ci_scripts.py 2>&1)" \
		|| { echo "$$said" >&2; echo "e2e-harness-check FAILED: the cluster jobs' scripts" >&2; exit 1; }
	@echo "cluster jobs' scripts (tools/test_ci_scripts.py): self-test OK"

claims-check:
	@$(PY) tools/claims.py --self-test >/dev/null
	@$(PY) tools/claims.py check --ledger deploy/claims-ledger.json $(if $(CLAIMS_RUN),--every $(CLAIMS_RUN))

claims-ledger:
	@test -n "$(CLAIMS)" || { echo "claims-ledger: no runs' claims to write from; set CLAIMS=<files>" >&2; exit 1; }
	@$(PY) tools/claims.py ledger --out deploy/claims-ledger.json $(CLAIMS)

# Failure classes injected and timed (step 3b; spec/a-deployment-scales-out-
# and-fails-over-by-configuration sections 10 and 15; plan Track 7): the
# chart installed in a profile -- PROFILE=tolerant, the default, one member
# each; PROFILE=ha, a warm standby per writer over three zones -- and each
# FAILURE= class injected (comma-separated; the profile's all by default),
# its recovery measured and held to its bound (rulings 1048, 1056), a
# CLAIM line each, kept in .e2e-failover-claims.jsonl. e2e-cluster-scaled
# is the HA configuration installed and held to its shape. Each refuses a
# kube context that is not a k3d or kind cluster's; the HA ones need three
# agents labelled into zones:
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-failover PROFILE=tolerant E2E_K3D_HTTP=18081
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-failover PROFILE=ha \
#     E2E_K3D_AGENTS=3 E2E_K3D_ZONES="zone-a zone-b zone-c"
#
# No platform. E2E_FAILOVER_RUNTIME names a runtime image already built
# instead of building it.
E2E_FAILOVER_NAMESPACE ?= meridian-failover-e2e
E2E_FAILOVER_RUNTIME ?=
PROFILE ?= tolerant
FAILURE ?=
# The brought database's image under Patroni (deploy/database), which the HA
# profiles run: built here, as the backup run builds its own.
E2E_POSTGRES_IMAGE ?= meridian-postgres:local
e2e-cluster-scaled:
	@rm -f .e2e-write-scale.json
	@$(MAKE) --no-print-directory e2e-cluster-failover PROFILE=scaled FAILURE=

# A live install moved between the profiles (step 3b part 3; spec section
# 15): installed tolerant, with its key in a Secret as ha needs (1074),
# internal TLS turned on by an upgrade with its preflight, then
# `resilience.profile` set to ha and back by an upgrade, as `meridian
# upgrade-deployment --set` sets it (its Helm flags; CI on Helm 4), under
# commits through the database's Service: every upgrade's migration
# succeeded, every member in each shape and ready, each store's change log
# kept as it was, the record's properties held, and every acknowledged
# commit kept. Before the first move, backups and the WAL archive turned on
# by upgrades in tolerant and a base backup taken there; after ha, back and
# ha again, the database restored to a time in ha, under Patroni with TLS
# on, replaying ha's raise of its settings past the base backup's (step 3b
# parts 6 and 7). Three agents in zones, as the HA runs. CI runs it in two,
# E2E_RECONFIGURE_PART=1 and 2, each on an install of its own, every step in
# one of them but the setup both need (e2e/failover/reconfigure_parts.py);
# without a part, the whole run on one install:
#
#   make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-reconfigure \
#     E2E_K3D_AGENTS=3 E2E_K3D_ZONES="zone-a zone-b zone-c"
E2E_RECONFIGURE_PART ?=
e2e-cluster-reconfigure:
	@$(MAKE) --no-print-directory e2e-cluster-failover PROFILE=reconfigure FAILURE=

# The write driver runs in the SDK's interop image (e2e/failover/driver.py),
# loaded into the cluster beside the runtime's: in every profile, the scaled
# run's too from stage T (its write-scale step's load). As a numeric user
# that is not root, as the chart holds every plugin pod to runAsNonRoot
# and the interop image names no user of its own: a layer on it says one.
E2E_FAILOVER_DRIVEN = yes
E2E_DRIVER_IMAGE := meridian-e2e-driver:local
e2e-cluster-failover: $(if $(E2E_FAILOVER_RUNTIME),,runtime-image analytics-image) $(if $(E2E_FAILOVER_DRIVEN),interop-image)
	@ctx="$$(kubectl config current-context 2>/dev/null)"; \
	case "$$ctx" in k3d-*|kind-*) ;; \
	*) echo "e2e-cluster-failover: the kube context is '$$ctx', which is not a k3d or kind cluster's. It stops, pauses and cuts nodes: run it on a cluster made for it, make e2e-cluster-k3d E2E_CLUSTER_TARGET=e2e-cluster-failover" >&2; exit 1;; esac
	@$(if $(filter tolerant,$(PROFILE)),:,echo "e2e-cluster-failover: building the database's image under Patroni" && $(DOCKER) build -q -t $(E2E_POSTGRES_IMAGE) -f deploy/database/Dockerfile . >/dev/null)
	@$(if $(E2E_FAILOVER_DRIVEN),printf 'FROM %s\nUSER 10001:0\n' "$(INTEROP_IMAGE)" | $(DOCKER) build -q -t $(E2E_DRIVER_IMAGE) - >/dev/null \
		|| { echo "e2e-cluster-failover: the write driver's image did not build on $(INTEROP_IMAGE)" >&2; exit 1; },:)
	@$(if $(E2E_IMAGE_LOAD),$(E2E_IMAGE_LOAD) $(or $(E2E_FAILOVER_RUNTIME),$(RUNTIME_IMAGE)) $(if $(E2E_FAILOVER_RUNTIME),,$(ANALYTICS_IMAGE)) $(E2E_CHART_IMAGES) $(if $(filter tolerant,$(PROFILE)),,$(E2E_POSTGRES_IMAGE)) $(if $(E2E_FAILOVER_DRIVEN),$(E2E_DRIVER_IMAGE)),:)
	@kubectl delete namespace $(E2E_FAILOVER_NAMESPACE) --ignore-not-found --wait >/dev/null 2>&1
	@rm -f .e2e-failover-claims.jsonl .e2e-failover-figures.jsonl .e2e-failover-history.edn .e2e-failover-book.log .e2e-elle-*.log .e2e-said-*.log .e2e-shards-*.log
	@E2E_NAMESPACE=$(E2E_FAILOVER_NAMESPACE) E2E_INTEROP_IMAGE=$(E2E_DRIVER_IMAGE) E2E_IMAGE=$(or $(E2E_FAILOVER_RUNTIME),$(RUNTIME_IMAGE)) \
	 E2E_POSTGRES_IMAGE=$(E2E_POSTGRES_IMAGE) PROFILE=$(PROFILE) FAILURE=$(FAILURE) E2E_K3D_CLUSTER=$(E2E_K3D_CLUSTER) E2E_K3D_SUBNET=$(E2E_K3D_SUBNET) \
	 E2E_K3D_LOG_LINES=$(E2E_K3D_LOG_LINES) E2E_RECONFIGURE_PART=$(E2E_RECONFIGURE_PART) \
	 E2E_SHARED_PATH=$(if $(E2E_K3D_SHARED),$(E2E_K3D_SHARED_PATH)) E2E_BROKER_DISK=$(E2E_K3D_BROKER_DISK) \
	 E2E_UPGRADE_FROM=$(E2E_UPGRADE_FROM) E2E_UPGRADE_VERSION=$(E2E_UPGRADE_VERSION) \
	 E2E_NODE_IMAGES="$(or $(E2E_FAILOVER_RUNTIME),$(RUNTIME_IMAGE)) $(if $(E2E_FAILOVER_RUNTIME),,$(ANALYTICS_IMAGE))" \
	 E2E_IMAGE_LOAD="$(E2E_IMAGE_LOAD)" \
		$(PY) e2e/failover/run.py; \
	  held=$$?; \
	  if [ $$held -ne 0 ] || [ -n "$(E2E_CLUSTER_KEEP)" ]; then \
	    echo "e2e-cluster-failover: the namespace is left for reading. Remove it with:" >&2; \
	    echo "  kubectl delete namespace $(E2E_FAILOVER_NAMESPACE)" >&2; \
	  else \
	    kubectl delete namespace $(E2E_FAILOVER_NAMESPACE) --wait --timeout=600s >/dev/null 2>&1 || { \
	      echo "e2e-cluster-failover: the namespace was not deleted within 600 s; a shard's Lease kept past its namespace's deletion would leave it so (PO item 57). Its conditions:" >&2; \
	      kubectl get namespace $(E2E_FAILOVER_NAMESPACE) -o jsonpath='{range .status.conditions[*]}{.type}={.status}: {.message}{"\n"}{end}' >&2; \
	      held=1; }; \
	  fi; \
	  exit $$held

HELM := docker run --rm -v "$(CURDIR)":/w -w /w alpine/helm:3.16.2
# The chart declares the Kubernetes it runs on (Chart.yaml's kubeVersion,
# ruling 849: 1.35 and newer), and `helm template` holds a chart to a version
# of its own, 1.31 for this Helm: so every render here names the version dev
# and CI run, KUBERNETES_VERSION.
HELM_TEMPLATE := $(HELM) template --kube-version $(KUBERNETES_VERSION)
CHART_VALUES := --set deployment.id=DEP-check --set key.existingSecret=k --set key.generate=false --set database.existingSecret=d --set broker.existingSecret=b
PLUGIN_VALUES := --set 'sidecars[0].instanceId=check-1' --set 'sidecars[0].roles={custody}' \
	--set 'sidecars[0].plugin.image=example/plugin:1' --set 'sidecars[0].plugin.existingSecret=vendor'

# A chart that renders is half the check. The other half is that it refuses:
# a component with no deployment identifier, no key or no database installs
# happily and then crash-loops, and the operator reads a restart count instead
# of a sentence.
# The broker's permissions, from the contract. Decisions 010 and 020.
# The broker's permissions, generated by the runtime's own binary.
#
# One implementation of the policy: a bundled broker generates its own
# configuration from the same code at start, so a file here and a chart there
# cannot drift into two policies that must agree.
RUNTIME_IMAGE = meridian-runtime:local
# The analytics component's image, the same build's (Dockerfile's `analytics`
# stage), named as the chart names it beside the runtime's (contract v26).
ANALYTICS_IMAGE = $(subst meridian-runtime,meridian-analytics,$(RUNTIME_IMAGE))
# As whoever runs make, never the image's own user: it writes into this
# checkout, which is theirs, and a Linux host holds a container to that.
BROKER_CONFIG = $(DOCKER) run --rm --user "$$(id -u):$$(id -g)" -v "$(CURDIR)":/w -w /w $(RUNTIME_IMAGE) meridian-broker-config

# The gate's images, each built once (ruling 1068). A target that runs one
# names it as a prerequisite, rather than building it again in its recipe, so
# one `make` builds each image at most once however many targets run it, and
# the images below are the only places this repository's Rust is compiled
# for a run (lint's clippy and the advisories' scan are analyses of their own).
#
# IMAGES says where they come from:
#   build   the default: built here, from this checkout;
#   pulled  CI's stage jobs, given the images the images and compile jobs
#           built and pushed for the run: each target proves its image is
#           here and builds nothing, so no stage job compiles;
#   built   ci-local's stages after the compile, which built them: the same,
#           so a target run again by a submake builds nothing either.
IMAGES ?= build
# The release the runtime and analytics images' binaries report, compiled in
# (ruling 1071): CI's images jobs build the release candidate as
# <series>.<ci run number>+<commit>, which publish promotes unchanged. Empty,
# as every other build leaves it, a binary says its crate version marked
# `-dev`.
MERIDIAN_VERSION ?=
VERSION_ARG = $(if $(MERIDIAN_VERSION),--build-arg MERIDIAN_VERSION=$(MERIDIAN_VERSION))
# Where CI's images jobs push the release candidate (ruling 1071), on a
# builder that pushes: the build pushes the runtime and analytics images
# there, by digest and untagged, with their bills of materials (below), and
# says what it pushed in .candidate-<image>.json (tools/release-candidate.sh);
# the run's jobs test that image, pulled back by its digest
# (candidate_load). Pushed first because BuildKit's docker exporter, which
# loads an image, exports no attestation. Empty, as everywhere but CI, the
# build only loads.
CANDIDATE_REGISTRY ?=
comma := ,
# GitHub's cache, for sccache in Dockerfile.rust's compiles (ruling 1104;
# tools/with-sccache.sh): handed to the build as BuildKit secrets, never as
# build arguments, so the token is in no layer and no image's history, and
# only where the environment has it -- CI's compile job, from its runtime.
# Elsewhere none is given and the build compiles as it always has.
SCCACHE_SECRETS = $(if $(ACTIONS_RUNTIME_TOKEN),--secret id=gha-runtime-token$(comma)env=ACTIONS_RUNTIME_TOKEN) \
	$(if $(ACTIONS_RESULTS_URL),--secret id=gha-results-url$(comma)env=ACTIONS_RESULTS_URL) \
	$(if $(ACTIONS_CACHE_URL),--secret id=gha-cache-url$(comma)env=ACTIONS_CACHE_URL) \
	$(if $(ACTIONS_CACHE_SERVICE_V2),--secret id=gha-cache-v2$(comma)env=ACTIONS_CACHE_SERVICE_V2)
# CI's pinned tools, kept in GitHub's cache (tools/ci-tools.txt; the ci-tools
# action sets CI_TOOLS): handed to Dockerfile.rust's and Dockerfile.codegen's
# builds as their `fetched` context, which they copy each tool from before
# fetching it, checking its digest either way. Elsewhere none is given and
# each build fetches its own, as it always has.
FETCHED = $(if $(CI_TOOLS),--build-context fetched=$(CI_TOOLS))
# nextest's profile for the test runs (tools/run-tests.sh): CI sets ci, which
# retries a failed test once and names one that then passes flaky.
NEXTEST_PROFILE ?= default
# The SBOM scanner BuildKit runs for each image core publishes (ruling
# 1102), at a pinned release by its digest: the release candidate's below,
# and publish's for the images it builds, which read it from here.
SBOM_GENERATOR := docker/buildkit-syft-scanner:1.13.0@sha256:a190379321cf51fba8c284a1834555b55e7bf58d577d574db23370461defc430
candidate = $(if $(CANDIDATE_REGISTRY),\
	--output type=image$(comma)name=$(CANDIDATE_REGISTRY)/$(2)$(comma)push-by-digest=true$(comma)name-canonical=true$(comma)push=true \
	--attest type=sbom$(comma)generator=$(SBOM_GENERATOR) \
	--metadata-file .candidate-$(2).json,-t $(1))
candidate_load = $(if $(CANDIDATE_REGISTRY),pushed="$(CANDIDATE_REGISTRY)/$(2)@$$(jq -r '."containerimage.digest"' .candidate-$(2).json)" \
	&& $(DOCKER) pull -q "$$pushed" >/dev/null && $(DOCKER) tag "$$pushed" $(1) \
	|| { echo "$(2) FAILED: the release candidate pushed to $(CANDIDATE_REGISTRY) could not be pulled back to test" >&2; exit 1; },true)
ifeq ($(filter build pulled built,$(IMAGES)),)
$(error IMAGES is build, pulled or built, not "$(IMAGES)")
endif
TESTS_IMAGE := meridian-core-tests:local
SETTINGS_BINARY_IMAGE := meridian-core-settings-binary:local
INTEROP_IMAGE := meridian-python-interop
# The names compose's services run (docker-compose.yaml).
export MERIDIAN_RUNTIME_IMAGE = $(RUNTIME_IMAGE)
export MERIDIAN_TESTS_IMAGE = $(TESTS_IMAGE)

# Each image target, and the image it makes. CI's jobs move them by these
# names (tools/ci-images.sh, which reads this list from `make ci-images`).
IMAGE_TARGETS := runtime-image analytics-image harness-image interop-image version-check-image \
	tests-image settings-binary-image backup-cli-image
IMAGE_OF_runtime-image = $(RUNTIME_IMAGE)
IMAGE_OF_analytics-image = $(ANALYTICS_IMAGE)
IMAGE_OF_harness-image = $(HARNESS_IMAGE)
IMAGE_OF_interop-image = $(INTEROP_IMAGE)
IMAGE_OF_version-check-image = $(IMAGE_VERSION_TAG)
IMAGE_OF_tests-image = $(TESTS_IMAGE)
IMAGE_OF_settings-binary-image = $(SETTINGS_BINARY_IMAGE)
IMAGE_OF_backup-cli-image = $(E2E_BACKUP_CLI_IMAGE)

# What the images stage builds: the release build's images and the SDK's.
# And the compile stage: the debug build's, every test binary and the
# settings pages' server. The analytics image is the runtime's build's, so
# built in the same stage, before the gate frees that build; only the
# cluster runs start it. backup-cli-image, the CLI's, CI builds apart.
runtime-images: runtime-image analytics-image harness-image interop-image version-check-image
test-images: tests-image settings-binary-image
images: runtime-images test-images

ci-images:
	@$(foreach t,$(IMAGE_TARGETS),echo "$(t:-image=) $(IMAGE_OF_$(t))";)

ifeq ($(IMAGES),build)
# The release build's log kept (.runtime-image.log), so what sccache did --
# its hits and misses, where CI gives it GitHub's cache -- is said beside
# the time it took.
runtime-image:
	@began=$$(date +%s); $(DOCKER) build --progress=plain $(VERSION_ARG) $(FETCHED) $(SCCACHE_SECRETS) $(call candidate,$(RUNTIME_IMAGE),meridian-runtime) . >.runtime-image.log 2>&1 \
		|| { echo "runtime-image FAILED: the runtime image did not build. The last 40 lines, and the whole of it in .runtime-image.log:" >&2; \
		     tail -n 40 .runtime-image.log | cut -c1-400 >&2; exit 1; }; \
		$(call candidate_load,$(RUNTIME_IMAGE),meridian-runtime); \
		cached="$$(grep -oE 'Cache (hits|misses) +[0-9]+' .runtime-image.log | head -n 2 | tr -s ' ' | paste -sd ',' -)"; \
		echo "runtime-image: built in $$(( $$(date +%s) - began ))s$${cached:+ (sccache: $$cached)}"

analytics-image:
	@began=$$(date +%s); $(DOCKER) build -q $(VERSION_ARG) $(FETCHED) $(SCCACHE_SECRETS) --target analytics $(call candidate,$(ANALYTICS_IMAGE),meridian-analytics) . >/dev/null \
		&& { $(call candidate_load,$(ANALYTICS_IMAGE),meridian-analytics); } \
		&& echo "analytics-image: built in $$(( $$(date +%s) - began ))s"

harness-image:
	@began=$$(date +%s); $(DOCKER) build -q $(FETCHED) --target harness -t $(HARNESS_IMAGE) . >/dev/null \
		|| { echo "harness-image FAILED: the harness image did not build" >&2; exit 1; }; \
		echo "harness-image: built in $$(( $$(date +%s) - began ))s"

interop-image:
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@began=$$(date +%s); $(DOCKER) build --build-context core-proto="$(CURDIR)/proto" $(SCHEMA_PROTO) -f "$(SDK)/Dockerfile.python" --target interop -t $(INTEROP_IMAGE) "$(SDK)" >/dev/null 2>&1 \
		|| { echo "interop-image FAILED: the SDK's image did not build. See it with:" >&2; \
		     echo "  DOCKER_BUILDKIT=1 docker build --build-context core-proto=$(CURDIR)/proto $(SCHEMA_PROTO) -f $(SDK)/Dockerfile.python --target interop --progress=plain $(SDK)" >&2; exit 1; }; \
		echo "interop-image: built in $$(( $$(date +%s) - began ))s"

# The runtime image with a version compiled in, which check-image-version
# asks each binary of. Given MERIDIAN_VERSION, as CI's release candidate is,
# the runtime image is that image already. Otherwise the runtime image again,
# built with a version: after runtime-image, whose cargo caches leave it the
# member crate and the binaries alone to rebuild.
version-check-image: runtime-image
ifneq ($(MERIDIAN_VERSION),)
	@docker tag $(RUNTIME_IMAGE) $(IMAGE_VERSION_TAG)
else
	@$(DOCKER) build --target runtime --build-arg MERIDIAN_VERSION=$(IMAGE_VERSION_CHECK) \
		-t $(IMAGE_VERSION_TAG) . >.check-image-version.log 2>&1 \
		|| { echo "version-check-image FAILED: the image did not build. The last 20 lines, and the whole of it in .check-image-version.log:" >&2; \
		     tail -20 .check-image-version.log >&2; exit 1; }
endif

# Every test binary, in Dockerfile.rust's `compile`: the debug build of the
# workspace and each crate's tests, compiled once, which `test` and the
# services' suites (compose's `tests`) run. A compile error is said here.
tests-image:
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target compile --progress=plain $(SCCACHE_SECRETS) -t $(TESTS_IMAGE) . >.tests-image.log 2>&1 \
		|| { echo "tests-image FAILED: the workspace or its tests did not compile. What cargo said, and the whole of it in .tests-image.log:" >&2; \
		     grep -E -A12 -e 'error(\[E[0-9]+\])?:' .tests-image.log | cut -c1-400 | head -160 >&2; \
		     echo "-- the last 30 lines:" >&2; tail -n 30 .tests-image.log | cut -c1-400 >&2; exit 1; }

settings-binary-image:
	@$(DOCKER) build -q -f Dockerfile.rust $(FETCHED) --target settings-binary-image $(SCCACHE_SECRETS) -t $(SETTINGS_BINARY_IMAGE) . >/dev/null \
		|| { echo "settings-binary-image FAILED: the settings pages' server did not build. See it with:" >&2; \
		     echo "  DOCKER_BUILDKIT=1 docker build -f Dockerfile.rust --target settings-binary-image --progress=plain ." >&2; exit 1; }

# meridian-cli's e2e image, for the backup run's `meridian backup` and
# `meridian restore`, from the checkout beside this one.
backup-cli-image:
	@test -f "$(CLI)/Dockerfile.rust" || { echo "backup-cli-image: no meridian-cli at $(CLI); set CLI=<path>" >&2; exit 1; }
	@$(DOCKER) build -q -f "$(CLI)/Dockerfile.rust" --target e2e -t $(E2E_BACKUP_CLI_IMAGE) "$(CLI)" >/dev/null
else
$(IMAGE_TARGETS):
	@docker image inspect $(IMAGE_OF_$@) >/dev/null 2>&1 \
		|| { echo "$@ FAILED: $(IMAGE_OF_$@) is not here, and IMAGES=$(IMAGES) builds nothing: $(if $(filter pulled,$(IMAGES)),the CI job pulls it before make (tools/ci-images.sh),the gate's images and compile stages build it)" >&2; exit 1; }
endif

# The committed file is the harness's: it carries the instances this
# repository launches for its own tests. What each may do is the contract's,
# compiled into the image (decisions/020). A deployment's own broker is
# generated in its cluster from its own instances (templates/broker.yaml), and
# never from this.
nats-permissions: runtime-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--out /w/deploy/nats/permissions.conf
	@echo "nats-permissions: wrote deploy/nats/permissions.conf"

check-nats-permissions: runtime-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--out /w/.permissions.check.conf
	@diff -q deploy/nats/permissions.conf .permissions.check.conf >/dev/null \
		|| { echo "check-nats-permissions FAILED: deploy/nats/permissions.conf has drifted from the contract. Run make nats-permissions" >&2; \
		     rm -f .permissions.check.conf; exit 1; }
	@rm -f .permissions.check.conf
	@echo "nats-permissions OK: deploy/nats/permissions.conf matches the contract"

# The bus across a process boundary, against a real broker. Decision 010.
#
# Two backends on one broker is the whole point: an in-process test proves
# routing, which the memory backend already does, and proves nothing about a
# message leaving a process.
test-broker: network runtime-image tests-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(COMPOSE_TEST) up -d nats >/dev/null
	@# Restarted rather than left running: a broker holds its permissions from
	@# start, so a config generated a moment ago is not in force until it does.
	@# Skipping this meant a permissions change that had not applied, which is a
	@# gate passing on the wrong configuration.
	@$(COMPOSE_TEST) restart nats >/dev/null
	@$(COMPOSE_TEST) exec -T nats sh -c 'for i in $$(seq 1 30); do nc -z localhost 4222 && exit 0; sleep 0.5; done; exit 1' \
		|| { echo "test-broker FAILED: the broker did not come back" >&2; exit 1; }
	@# The three-server cluster the bus's tests ask across (stage T's review,
	@# finding 5), its routes made before the tests start.
	@$(COMPOSE_TEST) --profile tests up -d nats-a nats-b nats-c >/dev/null
	@$(COMPOSE_TEST) --profile tests exec -T nats-b sh -c 'for i in $$(seq 1 60); do [ "$$(wget -qO- http://localhost:8222/routez 2>/dev/null | grep remote_name | sort -u | wc -l)" -ge 2 ] && exit 0; sleep 0.5; done; exit 1' \
		|| { echo "test-broker FAILED: the test cluster's servers did not find each other" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-bus --test nats \
		>.test-broker.log 2>&1 \
		|| { echo "test-broker FAILED. The last 40 lines, and the whole of it in .test-broker.log:" >&2; \
		     tail -40 .test-broker.log >&2; exit 1; }
	@# The book's and the conductor's reads of other stores' change logs
	@# under the generated grants (review b2-part2a F1; contract 32 row 32), and
	@# where the book's process, the instrument store's and analytics' send
	@# what they ask of the lake (M5 5.1).
	@$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-member --test postgres -- broker_reads:: \
		>.test-broker-reads.log 2>&1 \
		|| { echo "test-broker FAILED: the change-log reads or the asks of the lake. The last 40 lines, and the whole of it in .test-broker-reads.log:" >&2; \
		     tail -40 .test-broker-reads.log >&2; exit 1; }
	@for ran in the_book_and_the_conductor_read_other_stores_change_logs_as_themselves \
			the_factors_are_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none \
			a_series_listing_is_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none \
			the_factors_are_asked_at_r0_once_the_conductor_has_answered_and_of_any_until_then; do \
		grep -q "$$ran" .test-broker-reads.log \
			|| { echo "test-broker FAILED: $$ran did not run (.test-broker-reads.log)" >&2; exit 1; }; \
	done
	@# What the book's process answers at its owner value, and where the
	@# dashboard and a plugin's sidecar send what they ask of a store (M5
	@# 5.1), in the one binary that links all three.
	@$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-conductor-bin --test it -- broker:: \
		>.test-broker-owners.log 2>&1 \
		|| { echo "test-broker FAILED: the store processes' owner values. The last 40 lines, and the whole of it in .test-broker-owners.log:" >&2; \
		     tail -40 .test-broker-owners.log >&2; exit 1; }
	@for ran in the_books_writer_answers_at_its_groups_owner_value_every_row_it_serves \
			an_accounts_change_is_asked_of_its_owner_and_a_listing_at_r0_and_each_of_any_until_the_conductor_answers \
			a_plugins_account_write_is_asked_of_its_owner_and_its_lake_read_at_r0_and_each_of_any_until_the_conductor_answers \
			a_write_routed_by_the_map_from_before_a_lowering_is_answered_by_the_group_left; do \
		grep -q "$$ran" .test-broker-owners.log \
			|| { echo "test-broker FAILED: $$ran did not run (.test-broker-owners.log)" >&2; exit 1; }; \
	done
	@# The broker's own component report, as the login it admits for it
	@# (contract 32, row 15; spec/the-broker-restarts-within-a-bound, T12).
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=broker-report tests \
		run-tests -p meridian-broker-config-bin --lib -- --ignored --exact \
		report::tests::a_report_carries_the_count_after_a_supervised_restart \
		report::tests::the_reporter_opens_no_subscription_and_is_refused_nothing \
		>.test-broker-report.log 2>&1 \
		|| { echo "test-broker FAILED: the broker's own report. The last 40 lines, and the whole of it in .test-broker-report.log:" >&2; \
		     tail -40 .test-broker-report.log >&2; exit 1; }
	@for ran in a_report_carries_the_count_after_a_supervised_restart \
			the_reporter_opens_no_subscription_and_is_refused_nothing; do \
		grep -q "$$ran" .test-broker-report.log \
			|| { echo "test-broker FAILED: $$ran did not run (.test-broker-report.log)" >&2; exit 1; }; \
	done
	@# The seat's one property on the three-server cluster (DL 2026-12-23,
	@# the roll across the grammar, third round): a writer one server
	@# refuses and the next holds keeps its Lease, one every server refuses
	@# gives it up once, standbys a server refuses take nothing, a
	@# connection made again is counted afresh, and a standby whose tail one
	@# server refuses takes the Lease only where it is held. Each makes
	@# members until the client library has picked the server it needs, so
	@# they take a minute or two; what each saw is printed (--nocapture).
	@# The last two go through a relay from the one-server broker: a
	@# standby with no connection takes no free Lease until it is back and
	@# heard; and members moved to the cluster, which does not know their
	@# login, take nothing there, the writer giving its Lease up.
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=broker-seat tests \
		run-tests -p meridian-member --lib -- --ignored --exact --nocapture \
		member::tests::at_a_broker::a_writer_refused_at_one_server_and_held_at_the_next_keeps_its_lease \
		member::tests::at_a_broker::a_writer_every_server_refuses_gives_its_lease_up_once \
		member::tests::at_a_broker::standbys_one_server_refuses_take_no_free_lease_and_no_ask_of_theirs_reads_as_taken \
		member::tests::at_a_broker::a_connection_made_again_has_its_number_within_the_wait_and_a_refusal_is_counted_on_it \
		member::tests::at_a_broker::a_standby_whose_tail_one_server_refuses_takes_the_lease_only_where_its_tail_is_held \
		member::tests::at_a_broker::a_standby_that_loses_its_connection_takes_no_free_lease_until_it_is_back_and_asked \
		member::tests::at_a_broker::refused_at_the_login::a_writer_whose_login_the_broker_refuses_gives_its_lease_up_and_no_standby_takes_it \
		>.test-broker-seat.log 2>&1 \
		|| { echo "test-broker FAILED: the seat at a real broker. The last 60 lines, and the whole of it in .test-broker-seat.log:" >&2; \
		     tail -60 .test-broker-seat.log >&2; exit 1; }
	@for ran in a_writer_refused_at_one_server_and_held_at_the_next_keeps_its_lease \
			a_writer_every_server_refuses_gives_its_lease_up_once \
			standbys_one_server_refuses_take_no_free_lease_and_no_ask_of_theirs_reads_as_taken \
			a_connection_made_again_has_its_number_within_the_wait_and_a_refusal_is_counted_on_it \
			a_standby_whose_tail_one_server_refuses_takes_the_lease_only_where_its_tail_is_held \
			a_standby_that_loses_its_connection_takes_no_free_lease_until_it_is_back_and_asked \
			a_writer_whose_login_the_broker_refuses_gives_its_lease_up_and_no_standby_takes_it; do \
		grep -q "$$ran" .test-broker-seat.log \
			|| { echo "test-broker FAILED: $$ran did not run (.test-broker-seat.log)" >&2; exit 1; }; \
	done
	@# Answers in flight across a configuration reload (v31a, item 2): the
	@# test, alone, puts its requests in flight and says RELOAD-NOW; the
	@# broker is then given the configuration a launch would give it -- one
	@# more custody instance, so its users change -- and reloaded while the
	@# test waits, and the test answers after. dev.conf is put back after,
	@# and reloaded again, however the step ends -- a failure or an
	@# interrupt -- and a failure to put it back fails the step; the wait
	@# for RELOAD-NOW ends when the test has (review-core-2c, finding 3).
	@sed 's|"instances": \[|"instances": [{"instance_id": "launched-test-1", "roles": ["custody"]},|' \
		deploy/nats/dev-instances.json >.test-broker-launched.json
	@grep -q launched-test-1 .test-broker-launched.json \
		|| { echo "test-broker FAILED: the launched instance was not added for the reload" >&2; exit 1; }
	@restore() { \
		$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
			--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf \
		&& $(COMPOSE_TEST) kill -s HUP nats >/dev/null \
		|| { echo "test-broker FAILED: deploy/nats/dev.conf was not put back and the broker reloaded after the reload test" >&2; return 1; }; \
	}; \
	trap 'restore || exit 1' EXIT; trap 'exit 130' INT TERM HUP; \
	$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-bus --test nats -- --ignored --exact answers_in_flight_across_a_configuration_reload --nocapture \
		>.test-broker-reload.log 2>&1 & asking=$$!; \
	for i in $$(seq 1 120); do grep -q RELOAD-NOW .test-broker-reload.log && break; kill -0 $$asking 2>/dev/null || break; sleep 1; done; \
	if grep -q RELOAD-NOW .test-broker-reload.log; then \
		$(BROKER_CONFIG) --instances /w/.test-broker-launched.json \
			--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf \
		&& $(COMPOSE_TEST) kill -s HUP nats >/dev/null; \
	fi; \
	wait $$asking; status=$$?; \
	[ $$status = 0 ] \
		|| { echo "test-broker FAILED: answers across a configuration reload. The last 40 lines, and the whole of it in .test-broker-reload.log:" >&2; \
		     tail -40 .test-broker-reload.log >&2; exit 1; }
	@grep -q 'answers_in_flight_across_a_configuration_reload' .test-broker-reload.log \
		|| { echo "test-broker FAILED: the reload's test did not run (.test-broker-reload.log)" >&2; exit 1; }
	@# No answer rides allow_responses (v31a item 2's condition; review-core-2c,
	@# finding 6): every answer is granted by name, and allow_responses is
	@# kept only as the fallback for ha's brokers reloading one after another.
	@# The suite again on dev.conf with every allow_responses removed, so an
	@# answer that needs the fallback fails here, on every run, not once by
	@# hand. dev.conf is generated again and the broker restarted after,
	@# however the step ends, and a failure to do so fails it.
	@restore() { \
		$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
			--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf \
		&& $(COMPOSE_TEST) restart nats >/dev/null \
		&& $(COMPOSE_TEST) exec -T nats sh -c 'for i in $$(seq 1 30); do nc -z localhost 4222 && exit 0; sleep 0.5; done; exit 1' \
		|| { echo "test-broker FAILED: deploy/nats/dev.conf was not put back and the broker restarted after the no-fallback run" >&2; return 1; }; \
	}; \
	trap 'restore || exit 1' EXIT; trap 'exit 130' INT TERM HUP; \
	granted=$$(grep -c 'allow_responses' deploy/nats/dev.conf); users=$$(grep -c '{ user:' deploy/nats/dev.conf); \
	sed -E 's/, allow_responses: \{[^}]*\}//g' deploy/nats/dev.conf >.test-broker-no-fallback.conf \
		&& mv -f .test-broker-no-fallback.conf deploy/nats/dev.conf || exit 1; \
	[ "$$granted" -gt 0 ] && [ "$$(grep -c 'allow_responses' deploy/nats/dev.conf)" = 0 ] \
		&& [ "$$(grep -c '{ user:' deploy/nats/dev.conf)" = "$$users" ] \
		|| { echo "test-broker FAILED: dev.conf's allow_responses ($$granted) were not all removed, its $$users users kept" >&2; exit 1; }; \
	$(COMPOSE_TEST) restart nats >/dev/null; \
	$(COMPOSE_TEST) exec -T nats sh -c 'for i in $$(seq 1 30); do nc -z localhost 4222 && exit 0; sleep 0.5; done; exit 1' \
		|| { echo "test-broker FAILED: the broker did not come back without allow_responses" >&2; exit 1; }; \
	$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-bus --test nats -- --skip heartbeat:: \
		>.test-broker-no-fallback.log 2>&1 \
		|| { echo "test-broker FAILED: an answer needs allow_responses, the fallback alone. The last 40 lines, and the whole of it in .test-broker-no-fallback.log:" >&2; \
		     tail -40 .test-broker-no-fallback.log >&2; exit 1; }; \
	grep -qE '[1-9][0-9]* tests run: [1-9][0-9]* passed' .test-broker-no-fallback.log \
		|| { echo "test-broker FAILED: the no-fallback run passed no test (.test-broker-no-fallback.log)" >&2; exit 1; }
	@echo "test-broker OK: messages cross a process boundary through the broker, answers in flight across a configuration reload reach their askers, and no answer needs allow_responses"

# The analytics units' work queue end to end on three JetStream servers, as
# `ha` runs them, under the analytics component's own credential and the
# permissions generated a moment ago (review C, X1; the review of #132, item
# 3): its stream and consumer made, every unit delivered and acknowledged,
# and the lake's write-ahead stream not answered to it. As test-broker's
# cluster: the servers made afresh on the new config, so it is the one in
# force, and their routes made before the test starts.
#
# Then on the same servers, after the queue's test has waited out their
# group's forming, the lake's writer against a real write-ahead stream (the
# second review of v31a-core-2, finding 1): a write on one instance's subject
# naming another instance's inbox is recorded and answered to nobody, and the
# write after it, naming its own, is answered. Under the tests credential,
# which may publish anywhere, so the refusal proven is the lake's own and not
# the broker's.
#
# Last, the lake's guard on a stream that has lost its quorum: a look at the
# lake's stream kept on all three servers names its leader; then two of the
# three are stopped, and the guard's looks at the one left -- answered from
# what it holds, no leader named, no write taken -- are said refused after
# the guard's bound. Last because it leaves two servers stopped; the next run
# makes all three afresh.
# A step of test-jetstream that failed: the last 40 lines of its log.
JETSTREAM_FAILED = { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
	tail -40 .test-jetstream.log >&2; exit 1; }
test-jetstream: network runtime-image tests-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(COMPOSE_TEST) --profile tests up -d --force-recreate jetstream-a jetstream-b jetstream-c >/dev/null
	@$(COMPOSE_TEST) --profile tests exec -T jetstream-b sh -c 'for i in $$(seq 1 60); do [ "$$(wget -qO- http://localhost:8222/routez 2>/dev/null | grep remote_name | sort -u | wc -l)" -ge 2 ] && exit 0; sleep 0.5; done; exit 1' \
		|| { echo "test-jetstream FAILED: the three JetStream servers did not find each other" >&2; exit 1; }
	@# Each of the three one of JetStream's metadata group's peers before a
	@# test asks for a stream kept on all three, as the chart's ha probes
	@# ask (/raftz): started at once, the group can stay at two of three,
	@# and a stream is then refused "no suitable peers for placement"
	@# (CI 46608186743; nats-server#8898). 60 s each by the clock (a read
	@# of /raftz takes seconds while the group is short, and is given 5 s
	@# at most, so one that hangs can't pass the 60 s by more than that),
	@# then its /raftz said.
	@for s in a b c; do \
		$(COMPOSE_TEST) --profile tests exec -T jetstream-$$s sh -c 'end=$$(( $$(date +%s) + 60 )); while [ "$$(date +%s)" -lt "$$end" ]; do group=$$(wget -T 5 -qO- "http://localhost:8222/raftz?group=_meta_" 2>/dev/null); size=$$(echo "$$group" | sed -nE "s/^ *.size.: *([0-9]+).*/\1/p" | head -1); [ "$$size" = 3 ] && [ "$$(echo "$$group" | grep -cE "known.: *true")" -eq 2 ] && exit 0; sleep 0.5; done; echo "$$group"; exit 1' \
			|| { echo "test-jetstream FAILED: jetstream-$$s is not one of the three peers of JetStream's metadata group after 60 s (what its /raftz said is above)" >&2; exit 1; }; \
	done
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-queue tests \
		run-tests -p meridian-analytics --lib -- --ignored --exact queue::tests::the_queue_runs_end_to_end_under_the_analytics_credential \
		>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'the_queue_runs_end_to_end_under_the_analytics_credential' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the queue's test did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-another-inbox tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_write_naming_another_instances_inbox_is_recorded_and_answered_to_nobody \
		>>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'a_write_naming_another_instances_inbox_is_recorded_and_answered_to_nobody' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the lake's write-ahead test did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-refused-write tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_write_refused_at_the_writer_is_never_recorded_once_its_dataset_is_declared_or_the_writer_starts_again \
		>>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'a_write_refused_at_the_writer_is_never_recorded_once_its_dataset_is_declared_or_the_writer_starts_again' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the lake's refused-write test did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-lost-stream tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_stream_deleted_under_a_following_writer_is_made_again_after_the_bound_and_its_loss_marked \
		>>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'a_stream_deleted_under_a_following_writer_is_made_again_after_the_bound_and_its_loss_marked' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the lake's lost-stream test did not run (.test-jetstream.log)" >&2; exit 1; }
	@# The lake's write-ahead stream on the three servers, one test at a
	@# time: the first six make the lake's own stream again under its name,
	@# so they run before the leader-named test, which leaves it standing for
	@# the lost-quorum test; the readers' three use streams of their own,
	@# the last kept on all three servers.
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-made-again tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_stream_made_again_under_its_name_is_taken_whole_from_a_real_broker \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_stream_made_again_under_its_name_is_taken_whole_from_a_real_broker' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_stream_made_again_under_its_name_is_taken_whole_from_a_real_broker did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-room-under-bound tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_stream_with_room_under_its_own_bound_is_not_said_stuck_full_by_the_charts \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_stream_with_room_under_its_own_bound_is_not_said_stuck_full_by_the_charts' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_stream_with_room_under_its_own_bound_is_not_said_stuck_full_by_the_charts did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-byte-bound-held tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_byte_bound_under_what_the_stream_holds_is_not_applied_and_the_stream_takes_writes \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_byte_bound_under_what_the_stream_holds_is_not_applied_and_the_stream_takes_writes' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_byte_bound_under_what_the_stream_holds_is_not_applied_and_the_stream_takes_writes did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-lower-age tests \
		run-tests -p meridian-lake --lib -- --ignored --exact tests::write_ahead::a_lower_age_bound_is_refused_while_another_writer_group_has_not_recorded_the_streams_oldest \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_lower_age_bound_is_refused_while_another_writer_group_has_not_recorded_the_streams_oldest' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_lower_age_bound_is_refused_while_another_writer_group_has_not_recorded_the_streams_oldest did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-owed-open tests \
		run-tests -p meridian-lake --test postgres -- --ignored --exact moves::closes::age_bound::a_lower_age_bound_drops_no_write_an_open_still_owed_takes_again \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_lower_age_bound_drops_no_write_an_open_still_owed_takes_again' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_lower_age_bound_drops_no_write_an_open_still_owed_takes_again did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-byte-bound-ages tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::guard::tests::a_stream_the_lake_recorded_whole_refuses_writes_at_its_byte_bound_until_they_age_out \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_stream_the_lake_recorded_whole_refuses_writes_at_its_byte_bound_until_they_age_out' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_stream_the_lake_recorded_whole_refuses_writes_at_its_byte_bound_until_they_age_out did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-one-server-leader tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::guard::tests::a_look_at_a_stream_on_one_server_names_its_leader \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_look_at_a_stream_on_one_server_names_its_leader' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_look_at_a_stream_on_one_server_names_its_leader did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-reader-order tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::tests::the_reader_delivers_a_real_stream_from_its_position_in_order \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'the_reader_delivers_a_real_stream_from_its_position_in_order' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the_reader_delivers_a_real_stream_from_its_position_in_order did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-reader-past-end tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::tests::a_reader_from_past_the_streams_end_is_refused_by_name \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'a_reader_from_past_the_streams_end_is_refused_by_name' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: a_reader_from_past_the_streams_end_is_refused_by_name did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-reader-placed tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::tests::the_reader_is_placed_on_the_streams_leader \
		>>.test-jetstream.log 2>&1 || $(JETSTREAM_FAILED)
	@grep -q 'the_reader_is_placed_on_the_streams_leader' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the_reader_is_placed_on_the_streams_leader did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-leader-named tests \
		run-tests -p meridian-lake --lib -- --ignored --exact write_ahead::guard::tests::a_look_at_a_stream_on_three_servers_names_its_leader \
		>>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'a_look_at_a_stream_on_three_servers_names_its_leader' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the guard's leader-named test did not run (.test-jetstream.log)" >&2; exit 1; }
	@$(COMPOSE_TEST) --profile tests stop jetstream-b jetstream-c >/dev/null 2>&1 \
		|| { echo "test-jetstream FAILED: two of the three JetStream servers were not stopped" >&2; exit 1; }
	@$(COMPOSE_TEST) run --rm -T -e MERIDIAN_JUNIT_RUN=jetstream-lost-quorum tests \
		run-tests -p meridian-lake --lib -- --ignored --exact --nocapture write_ahead::guard::tests::a_stream_whose_servers_lost_their_quorum_is_said_refused_after_the_bound \
		>>.test-jetstream.log 2>&1 \
		|| { echo "test-jetstream FAILED. The last 40 lines, and the whole of it in .test-jetstream.log:" >&2; \
		     tail -40 .test-jetstream.log >&2; exit 1; }
	@grep -q 'a_stream_whose_servers_lost_their_quorum_is_said_refused_after_the_bound' .test-jetstream.log \
		|| { echo "test-jetstream FAILED: the guard's lost-quorum test did not run (.test-jetstream.log)" >&2; exit 1; }
	@echo "test-jetstream OK: the units' queue runs on three JetStream servers under the analytics credential, the lake answers a write on its sender's inboxes alone, a write refused at the writer is never recorded later, a stream deleted under the writer is made again after its bound with its loss marked, the lake's stream and its reader hold on three servers, and a stream left on one server of three is said refused after the guard's bound"

# Signing in against a real directory. Its own target rather than part of
# `test`, for the reason `test-broker` is: it needs a server standing up, and
# a test that silently skips when one is missing is a gate reporting success
# without doing its job.
# The firm's LDAP, signed in against by the dashboard itself (decisions/018).
# Its own target, so a failure says which branch failed without anybody
# reading a log.
#
# Two phases, because what is being proven is that a change at the directory
# reaches the next sign-in: bob is removed from a group between them.
# As E2E, minus the issuer: this branch has no identity server to point at.
E2E_LDAP := MERIDIAN_DEPLOYMENT_ID=DEP-e2e MERIDIAN_PLATFORM_ADDRESS=http://fake-platform:8000 \
	MERIDIAN_CONFIG_DATABASE_URL=postgres://meridian:meridian@core-postgres:5432/meridian \
	MERIDIAN_DASHBOARD_URL=http://dashboard:8080 \
	MERIDIAN_LDAP_SERVERS=ldap://ldap:1389 \
	MERIDIAN_LDAP_BASE_DN=ou=people,dc=example,dc=org \
	MERIDIAN_LDAP_BIND_DN=cn=admin,dc=example,dc=org \
	MERIDIAN_LDAP_BIND_PASSWORD=ldap-admin-dev-only \
	E2E_CLAIM_CODE=E2E-7KQ2-MX4P \
	$(COMPOSE_TEST) --profile e2e
LDAP_DIR = -x -H ldap://localhost:1389 -D cn=admin,dc=example,dc=org -w ldap-admin-dev-only

# The directory image configures its admin against a slapd it has just
# started in the background, and on a busy machine that sometimes exits 255
# with nothing said -- twice in a pre-push on 2026-09-27, straight after the
# OIDC branch, never alone. A container that exits before "slapd starting" is
# replaced by a fresh one rather than failing the gate on the image's race.
e2e-dashboard-ldap: network runtime-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@: >.e2e-dashboard-ldap.log
	@$(E2E_LDAP) down -v --remove-orphans >>.e2e-dashboard-ldap.log 2>&1 || true
	@# H1 (586): a failed step still takes the stack down, so nothing is
	@# left on the shared network for another checkout's run to reach.
	@set -e; teardown() { $(E2E_LDAP) down -v --remove-orphans >>.e2e-dashboard-ldap.log 2>&1 || true; }; trap teardown EXIT; \
	$(E2E_LDAP) up -d postgres nats ldap fake-platform >>.e2e-dashboard-ldap.log 2>&1; \
	for i in $$(seq 1 60); do \
	  $(E2E_LDAP) logs ldap 2>&1 | grep -q "slapd starting" && break; \
	  if [ -z "$$($(E2E_LDAP) ps -q --status running ldap)" ]; then \
	    echo "the directory exited in its own setup; a fresh one" >>.e2e-dashboard-ldap.log; \
	    $(E2E_LDAP) rm -fsv ldap >>.e2e-dashboard-ldap.log 2>&1; \
	    $(E2E_LDAP) up -d ldap >>.e2e-dashboard-ldap.log 2>&1; \
	  fi; \
	  sleep 1; \
	done; \
	$(E2E_LDAP) exec -T ldap sh -c 'for i in $$(seq 1 60); do ldapsearch $(LDAP_DIR) -b "" -s base >/dev/null 2>&1 && exit 0; sleep 1; done; exit 1'; \
	$(E2E_LDAP) exec -T ldap ldapmodify -Q -Y EXTERNAL -H ldapi:/// <e2e/dashboard/ldap/01-memberof.ldif >>.e2e-dashboard-ldap.log 2>&1; \
	$(E2E_LDAP) exec -T ldap ldapadd $(LDAP_DIR) <e2e/dashboard/ldap/02-tree.ldif >>.e2e-dashboard-ldap.log 2>&1; \
	$(E2E_LDAP) run --rm -T conductor meridian-conductor migrate >>.e2e-dashboard-ldap.log 2>&1; \
	$(E2E_LDAP) up -d conductor dashboard >>.e2e-dashboard-ldap.log 2>&1; \
	$(E2E_LDAP) run --rm -T ldap-runner main; \
	printf 'dn: cn=ldap-group-b,ou=groups,dc=example,dc=org\nchangetype: modify\ndelete: member\nmember: uid=bob,ou=people,dc=example,dc=org\n' \
	  | $(E2E_LDAP) exec -T ldap ldapmodify $(LDAP_DIR) >>.e2e-dashboard-ldap.log 2>&1; \
	$(E2E_LDAP) run --rm -T ldap-runner after-removal
	@$(E2E_LDAP) down -v --remove-orphans >>.e2e-dashboard-ldap.log 2>&1
	@echo "e2e-dashboard-ldap OK: the firm's directory signs people in, and a group taken away is gone at the next sign-in"

# Branch one: the firm's own provider, stood in for. These cases borrowed the
# an identity server of ours as a provider, which was always a little false:
# this is the branch where nothing of ours signs anybody in.
E2E_OIDC := MERIDIAN_DEPLOYMENT_ID=DEP-e2e MERIDIAN_PLATFORM_ADDRESS=http://fake-platform:8000 \
	MERIDIAN_CONFIG_DATABASE_URL=postgres://meridian:meridian@core-postgres:5432/meridian \
	MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL=postgres://meridian:meridian@core-postgres:5432/meridian \
	MERIDIAN_DASHBOARD_URL=http://dashboard:8080 \
	MERIDIAN_OIDC_ISSUER=http://fake-idp:8100 \
	MERIDIAN_OIDC_CLIENT_ID=meridian-dashboard \
	MERIDIAN_OIDC_CLIENT_SECRET=idp-dev-only-secret \
	E2E_CLAIM_CODE=E2E-7KQ2-MX4P \
	$(COMPOSE_TEST) --profile e2e

e2e-dashboard-oidc: network runtime-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@: >.e2e-dashboard-oidc.log
	@$(E2E_OIDC) down -v --remove-orphans >>.e2e-dashboard-oidc.log 2>&1 || true
	@# H1 (586): a failed step still takes the stack down, so nothing is
	@# left on the shared network for another checkout's run to reach.
	@set -e; teardown() { $(E2E_OIDC) down -v --remove-orphans >>.e2e-dashboard-oidc.log 2>&1 || true; }; trap teardown EXIT; \
	$(E2E_OIDC) up -d postgres nats fake-platform fake-idp >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) run --rm -T conductor meridian-conductor migrate >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) run --rm -T dashboard meridian-dashboard migrate >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) up -d conductor dashboard >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) run --rm -T oidc-runner; \
	$(E2E_OIDC) run --rm -T oidc-runner stay-begin; \
	$(E2E_OIDC) stop dashboard >>.e2e-dashboard-oidc.log 2>&1; \
	echo "UPDATE dashboard_browser_session SET signed_in_at_ns = signed_in_at_ns - 42900000000000, sign_in_began_at_ns = sign_in_began_at_ns - 42900000000000;" \
		| $(E2E_OIDC) exec -T postgres psql -v ON_ERROR_STOP=1 -U meridian -d meridian >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) start dashboard >>.e2e-dashboard-oidc.log 2>&1; \
	$(E2E_OIDC) run --rm -T oidc-runner stay; \
	said="$$(echo "SELECT string_agg(outcome, ',' ORDER BY at_ns) FROM dashboard_session_record WHERE kind = 'extended';" \
		| $(E2E_OIDC) exec -T postgres psql -v ON_ERROR_STOP=1 -U meridian -d meridian -At)"; \
	[ "$$said" = "not_confirmed,another_person,before_sign_in,extended" ] \
		|| { echo "e2e-dashboard-oidc FAILED: each press's own record, in order: $$said" >&2; exit 1; }
	@$(E2E_OIDC) down -v --remove-orphans >>.e2e-dashboard-oidc.log 2>&1
	@echo "e2e-dashboard-oidc OK: the firm's own provider signs people in, and a stale or misdirected callback does not; Stay signed in asks it silently in a window of its own and extends only its own person's session, each press recorded"

# Branch three: a firm with no directory at all, so the deployment holds the
# account. The hash below is what first run writes -- Argon2id at this crate's
# defaults, of the password the runner types. `e2e-first-run` asserts the Job
# produces a hash of that shape; this asserts the dashboard turns one into a
# working account. The two halves meet at the format, which is the seam and is
# said out loud rather than left to be discovered.
E2E_ACCOUNT_HASH := $$argon2id$$v=19$$m=19456,t=2,p=1$$bRwFidvdsjyWKVRlZIcW/g$$iHiNbcC7a78/4w3nTa0eDCBs/ZlaVzjoGBGb+bCQi30
E2E_ACCOUNTS := MERIDIAN_DEPLOYMENT_ID=DEP-e2e MERIDIAN_PLATFORM_ADDRESS=http://fake-platform:8000 \
	MERIDIAN_CONFIG_DATABASE_URL=postgres://meridian:meridian@core-postgres:5432/meridian \
	MERIDIAN_DASHBOARD_URL=http://dashboard:8080 \
	MERIDIAN_LOCAL_ACCOUNTS=on \
	MERIDIAN_LOCAL_ACCOUNTS_DATABASE_URL=postgres://meridian:meridian@core-postgres:5432/meridian \
	MERIDIAN_LOCAL_ACCOUNT_NAME=ada \
	MERIDIAN_LOCAL_ACCOUNT_DISPLAY_NAME="Ada Park" \
	MERIDIAN_LOCAL_ACCOUNT_PASSWORD_HASH='$(E2E_ACCOUNT_HASH)' \
	E2E_CLAIM_CODE=E2E-7KQ2-MX4P \
	$(COMPOSE) --profile e2e

# The deployment's plugin registry, which a terminal pushes through the
# dashboard to: the same image the chart runs. Set only for this suite, so the
# plugin-page suite that shares E2E_ACCOUNTS keeps serving none.
E2E_ACCOUNTS_REGISTRY := MERIDIAN_REGISTRY_UPSTREAM=http://e2e-registry:5000 $(E2E_ACCOUNTS)

e2e-dashboard-accounts: network runtime-image
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@: >.e2e-dashboard-accounts.log
	@$(E2E_ACCOUNTS) down -v --remove-orphans >>.e2e-dashboard-accounts.log 2>&1 || true
	@# H1 (586): a failed step still takes the stack down, so nothing is
	@# left on the shared network for another checkout's run to reach.
	@set -e; teardown() { $(E2E_ACCOUNTS) down -v --remove-orphans >>.e2e-dashboard-accounts.log 2>&1 || true; }; trap teardown EXIT; \
	$(E2E_ACCOUNTS) up -d postgres nats fake-platform e2e-registry >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T conductor meridian-conductor migrate >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T dashboard meridian-dashboard migrate >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS_REGISTRY) up -d conductor dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner main; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner retired; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner delegate; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner tickets; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner browser; \
	$(E2E_ACCOUNTS_REGISTRY) up -d --force-recreate --no-deps dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner restarted; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner kept a dashboard restart; \
	$(E2E_ACCOUNTS) stop dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) restart postgres >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS_REGISTRY) up -d --no-deps dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner kept a database and dashboard restart; \
	$(E2E_ACCOUNTS) restart postgres >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner kept a database restart under the dashboard; \
	$(E2E_ACCOUNTS) stop dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	echo "UPDATE dashboard_browser_session SET last_seen_at_ns = last_seen_at_ns - 2700000000000, signed_in_at_ns = signed_in_at_ns - 2700000000000;" \
		| $(E2E_ACCOUNTS) exec -T postgres psql -v ON_ERROR_STOP=1 -U meridian -d meridian >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS_REGISTRY) up -d --no-deps dashboard >>.e2e-dashboard-accounts.log 2>&1; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner kept the dashboard away 45 minutes; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner out; \
	$(E2E_ACCOUNTS) run --rm -T accounts-runner locked
	@$(E2E_ACCOUNTS) down -v --remove-orphans >>.e2e-dashboard-accounts.log 2>&1
	@echo "e2e-dashboard-accounts OK: the account first run made signs somebody in, the terminal sessions from before delegations are served no more, a CLI's delegation outlives a dashboard restart, a browser's session outlives a dashboard restart, a database restart and 45 minutes with the dashboard away (its time away not counted as idle) and signs out with the form token it had, a delegation uploads a plugin and is revoked by a reused refresh token, the admin and its client, a problem reported on a page and through /mcp is worked only at its page with nothing of it reaching the platform, and enough wrong passwords stop it"

# A person reaches a plugin's page (W6.9, decisions/014 and 021), in processes
# of their own: the account branch's dashboard, holding a key made as the
# chart's Job makes it, a sidecar with its front door open, and a stand-in
# plugin in the sidecar's namespace saying what reached it. The stand-in also
# reports the accounts its connection reaches and a sync state, which the
# dashboard lists beside its link action and shows with what to do (W2.8,
# W2.1, W6.4).
#
# The stand-in heartbeats with SnapTrade's figures, which its sidecar carries
# on its report and the dashboard draws as tiles on its Summary under Manage,
# and with nine, which its sidecar refuses naming the bound, reporting it
# alive, not healthy and with no figures (W4.5, W4.8, W6.9).
#
# The stand-in declares a required secret, and a deployment admin sets it in
# the plugin's settings form: its sidecar's report turns healthy with the
# plugin never restarted (W6.11, W4.7). The secret is then looked for where it
# must not be -- every page and report, by the runner; every component's log
# and the configuration store's table, here. Not the broker's log: the
# development broker traces every payload (-DV), the configuration reply that
# carries a secret to its sidecar included, which a deployment's does not.
#
# The plugin and its sidecar start before the conductor: the sidecar holds no
# owner map yet, so it binds nothing and says what it waits for, and the
# stand-in asks on. The conductor starts only once that is in the sidecar's
# log; the sidecar then reads the map, and the stand-in registers.
E2E_SETTING_SECRET := sk-test-not-a-real-key-e2e-5c1d
E2E_PLUGIN_PAGE := MERIDIAN_PLUGIN_FRONT_DOOR='http://sidecar-{instance}:9292' \
	MERIDIAN_FRONT_DOOR_ADDRESS=0.0.0.0:9292 \
	E2E_SETTING_SECRET=$(E2E_SETTING_SECRET) \
	$(E2E_ACCOUNTS)

e2e-plugin-page: network runtime-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@: >.e2e-plugin-page.log
	@$(E2E_PLUGIN_PAGE) down -v --remove-orphans >>.e2e-plugin-page.log 2>&1 || true
	@set -e; \
	$(E2E_PLUGIN_PAGE) up -d postgres nats fake-platform >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T plugin-page-keys >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T settings-key >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T conductor meridian-conductor migrate >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T street meridian-street migrate >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T bor meridian-bor migrate >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T lake meridian-lake migrate >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) run --rm -T dashboard meridian-dashboard migrate >>.e2e-plugin-page.log 2>&1; \
	printf '%s\n' "INSERT INTO dashboard_local_account (name, display_name, password_hash, created_at_ns) VALUES ('bea', 'Bea Stone', :'hash', 0);" \
		| $(E2E_PLUGIN_PAGE) exec -T postgres psql -v ON_ERROR_STOP=1 -v 'hash=$(E2E_ACCOUNT_HASH)' -U meridian -d meridian >>.e2e-plugin-page.log 2>&1; \
	$(E2E_PLUGIN_PAGE) up -d street dashboard sidecar plugin-page >>.e2e-plugin-page.log 2>&1; \
	tries=0; until $(E2E_PLUGIN_PAGE) logs sidecar 2>&1 | grep -q "waiting for the owner map"; do \
		tries=$$((tries + 1)); \
		if [ $$tries -ge 60 ]; then $(E2E_PLUGIN_PAGE) logs sidecar plugin-page >>.e2e-plugin-page.log 2>&1; \
			echo "e2e-plugin-page FAILED: with no conductor serving, the sidecar did not say in 60s that it waits for the owner map; see .e2e-plugin-page.log" >&2; \
			$(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; fi; \
		sleep 1; done; \
	$(E2E_PLUGIN_PAGE) up -d conductor >>.e2e-plugin-page.log 2>&1; \
	status=0; tries=0; until $(E2E_PLUGIN_PAGE) logs plugin-page 2>&1 | grep -q "registered, serving a page"; do \
		tries=$$((tries + 1)); \
		if [ $$tries -ge 60 ]; then status=1; \
			echo "e2e-plugin-page FAILED: with the conductor started, the plugin was not registered in 60s" >&2; break; fi; \
		sleep 1; done; \
	if [ $$status -eq 0 ]; then \
		$(E2E_PLUGIN_PAGE) run --rm -T plugin-page-runner || status=$$?; fi; \
	if [ $$status -eq 0 ]; then \
		$(E2E_PLUGIN_PAGE) run --rm -T plugin-page-runner kept-before || status=$$?; fi; \
	if [ $$status -eq 0 ]; then \
		$(E2E_PLUGIN_PAGE) up -d --force-recreate --no-deps dashboard >>.e2e-plugin-page.log 2>&1; \
		$(E2E_PLUGIN_PAGE) run --rm -T plugin-page-runner kept-after || status=$$?; fi; \
	if [ $$status -ne 0 ]; then $(E2E_PLUGIN_PAGE) logs dashboard sidecar plugin-page >>.e2e-plugin-page.log 2>&1; \
		echo "e2e-plugin-page FAILED; the components' logs are in .e2e-plugin-page.log" >&2; \
		$(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; fi; \
	$(E2E_PLUGIN_PAGE) logs --no-color conductor dashboard sidecar plugin-page street postgres >.e2e-plugin-page.components.log 2>&1; \
	grep -q "plugin settings changed" .e2e-plugin-page.components.log \
		|| { echo "e2e-plugin-page FAILED: the conductor logged no settings change, so the grep below would prove nothing" >&2; \
		     $(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; }; \
	for level in admin write; do \
		grep -E "sent for a person.*at_level.{0,16}$$level" .e2e-plugin-page.components.log >/dev/null \
		|| { echo "e2e-plugin-page FAILED: the sidecar recorded no act sent for a person at $$level (W6.9: the level an act was done under)" >&2; \
		     $(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; }; \
	done; \
	if grep -qF "$(E2E_SETTING_SECRET)" .e2e-plugin-page.components.log; then \
		echo "e2e-plugin-page FAILED: the secret setting is in a component's log; see .e2e-plugin-page.components.log" >&2; \
		$(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; fi; \
	stored="$$($(E2E_PLUGIN_PAGE) exec -T postgres psql -U meridian -d meridian -Atc \
		"select s::text from config_plugin_setting s where name = 'api_key' and value is null and sealed is not null")"; \
	if [ -z "$$stored" ] || echo "$$stored" | grep -qF "$(E2E_SETTING_SECRET)" \
		|| echo "$$stored" | grep -qi "$$(printf %s '$(E2E_SETTING_SECRET)' | od -An -tx1 | tr -d ' \n')"; then \
		echo "e2e-plugin-page FAILED: the secret is not held sealed in the configuration store" >&2; \
		$(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; fi; \
	formed="$$($(E2E_PLUGIN_PAGE) exec -T postgres psql -U meridian -d meridian -Atc \
		"select count(*) from config_plugin_setting_change where name = 'api_key' and action = 1 and secret and value is null and changed_by <> ''")"; \
	if [ "$$formed" -lt 1 ]; then \
		echo "e2e-plugin-page FAILED: the secret set on the form left no record of its own naming who ($$formed)" >&2; \
		$(E2E_PLUGIN_PAGE) down -v --remove-orphans >/dev/null 2>&1; exit 1; fi
	@$(E2E_PLUGIN_PAGE) down -v --remove-orphans >>.e2e-plugin-page.log 2>&1
	@echo "e2e-plugin-page OK: a person opens a plugin on its own host at a level she holds -- Manage, Open or View -- and is told it by its sidecar alone, the session carrying that level and the accounts it reaches; a deployment admin is its admin through All plugins (admin) and configures it no more once that link is withdrawn; under Manage she links the accounts it reaches, to an account and a new one, while the plugin as itself, an unreported account, both names and the read under View are refused; an older plugin's admin pages are read as pages at admin; a command is sent for her only under Open; a person granted admin alone sets its settings, links to an existing account and not a new one, and sees no account's data, and All accounts reaches an account no group lists; a required secret set in its settings form makes it healthy without a restart, sealed at rest and in no page, report or log; each settings change its own record naming who, a secret's only as set, the Settings tab saying who last changed them; the figures it reports on its heartbeat are drawn as tiles on its Summary, and nine are refused naming the bound; and each act sent for a person is logged with its level; and a plugin page open across a dashboard restart reads and posts on, its session kept"

# A plugin's Settings pages in a real browser (the product owner, 2026-10-05,
# of SnapTrade's: "why does this screen force scrolling again and do we assume
# only 4 plan-code links will be needed?"). The dashboard's own pages for a
# SnapTrade-shaped instance, served by its ignored test server
# (crates/dashboard-bin/src/tests/admin/served.rs) on the runtime image, with the kit
# that image carries and a stand-in conductor checking and stamping each
# table as the real one does; headless Chromium (e2e/settings-page/browser.py)
# proves the kit's entry grid upgrades on a table's tab, adds rows past four
# and posts them, takes 200 rows and refuses 201, that the plain table still
# posts without script, and that every Settings page and tab fits one screen
# at 1440x900 and 390x844 by the kit's own check; and the Access editor per
# role (contract v15): a row per plugin role, one line each, paged by the
# kit's om-pager, an entry on a role no longer held flagged, a role's level
# posted and held, and a two-role plugin's Access tab by role, each fitting
# both sizes; then again, the fit alone, as a development deployment draws it. Its own network and no published
# port. SHOTS=<dir> keeps a screenshot of each page and size.
SETTINGS_PAGE_IMAGE := meridian-settings-page:local
SETTINGS_BROWSER_IMAGE := meridian-e2e-settings-browser:local
SETTINGS_NET := meridian-core-settings-page
SHOTS ?=

e2e-settings-page: runtime-image settings-binary-image
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target settings-page --build-arg RUNTIME_IMAGE=$(RUNTIME_IMAGE) \
		--build-arg SETTINGS_BINARY=$(SETTINGS_BINARY_IMAGE) \
		-t $(SETTINGS_PAGE_IMAGE) . >.e2e-settings-page.log 2>&1 \
		|| { echo "e2e-settings-page FAILED: the server did not build; see .e2e-settings-page.log" >&2; exit 1; }
	@$(DOCKER) build -q -f e2e/settings-page/browser.Dockerfile -t $(SETTINGS_BROWSER_IMAGE) e2e/settings-page >/dev/null
	@docker rm -f settings-page >/dev/null 2>&1 || true
	@docker network rm $(SETTINGS_NET) >/dev/null 2>&1 || true
	@docker network create $(SETTINGS_NET) >/dev/null
	@set -e; status=0; \
	for pass in all fit; do \
		development=0; [ "$$pass" = fit ] && development=1; \
		docker run -d --name settings-page --network $(SETTINGS_NET) -e MERIDIAN_SETTINGS_DEVELOPMENT=$$development \
			$(SETTINGS_PAGE_IMAGE) --ignored --exact tests::admin::served::serve_a_plugins_settings_pages_for_a_browser \
			--nocapture >/dev/null; \
		session=""; \
		for i in $$(seq 1 60); do \
			session="$$(docker logs settings-page 2>/dev/null | sed -n 's/^SESSION=//p')"; \
			[ -n "$$session" ] && docker logs settings-page 2>/dev/null | grep -q '^serving' && break; \
			session=""; sleep 1; \
		done; \
		if [ -z "$$session" ]; then echo "e2e-settings-page FAILED: the server did not start" >&2; \
			docker logs settings-page >>.e2e-settings-page.log 2>&1; status=1; \
		else \
			reader="$$(docker logs settings-page 2>/dev/null | sed -n 's/^READER_SESSION=//p')"; \
			docker run --rm --network $(SETTINGS_NET) -e E2E_SESSION="$$session" -e E2E_READER_SESSION="$$reader" -e PASS=$$pass -e OUT=/out \
				$(if $(SHOTS),-v $(abspath $(SHOTS)):/out,--tmpfs /out) \
				$(SETTINGS_BROWSER_IMAGE) >>.e2e-settings-page.log 2>&1 || status=1; \
		fi; \
		docker rm -f settings-page >/dev/null 2>&1; \
		[ $$status -eq 0 ] || break; \
	done; \
	docker network rm $(SETTINGS_NET) >/dev/null 2>&1 || true; \
	if [ $$status -ne 0 ]; then grep -E "^FAILED|Error|Traceback" -A3 .e2e-settings-page.log | tail -30 >&2; \
		echo "e2e-settings-page FAILED; the whole run is in .e2e-settings-page.log" >&2; exit 1; fi
	@echo "e2e-settings-page OK: on a table setting's own tab, beside Settings in the plugin's area and the admin portal, the kit's entry grid upgrades, adds rows past four and posts them, each stamped with who; a table takes its most, 200 rows, offers no 201st and refuses 201 posted, naming the most; without script the plain table, held rows and three blank, still posts; and Settings, each of its groups' tabs and each table's tab fit one screen at 1440x900 and 390x844 by the kit's own check, on a development deployment too; and the Access editor gives each plugin role a one-line row, paged, flags an entry on a role no longer held, holds a role's level posted, and it and a two-role plugin's Access tab fit both sizes; and an edge plugin's Summary, its parts as tabs, draws per kind what storage and the archive hold and the bytes each uses of the archive, in all against the bound, an archive withdrawn said so, the hold a window is under and its moves paged by the kit's om-pager, Allow archive and Withdraw answered back on it, and the deployment's Holds tab sets a hold, when each was set in full, every part and dialog fitting both sizes with no cell cut off; and the Accounts tab, the Books tab folded in, one line an account with its base currency and lot relief, searched, its Edit of two parts each its own form, saving to the book; and a secret's field saying who set it and when, or not set, with a Remove beside an optional one that asks first; and the Service accounts tab, one line an account, one created from its dialog prepare only, and a role's Runs as on the Access tab, each dialog within the viewport; and a connectivity plugin's ems on its Access tab, withdrawn and made available again from its dialog, its link's dialog within the viewport, an ems's connectivity plugins, linked from its own page by its admin, and its venue account map read-only, and the Instruments page's Calendars tab and a calendar's year, one line each; and the Resilience page's four tabs, the profile's advice among its lines, and the Partitions tab's Move, Split and Move account dialogs, each with a note and Cancel, at 375, 582 and 1280 px, light and dark, one screen, Move account posted back to its tab"

# The plugin harness (deploy/harness/README.md), proven as a plugin uses it:
# its own image, files only, built from this tree beside the runtime image,
# copied out, its plugins written by its own `compose` for three of core's
# stand-in plugins, and driven by its runner and its `store` as a plugin's
# e2e drives them. Its own compose project, its own network and no published
# port, so nothing here collides with the targets above; and it names no
# plugin, so nothing here waits on one. A harness that would break a
# plugin's e2e breaks this first.
#
# First, the image: the runtime image holds no harness, the harness image
# holds its five files and nothing else, and none of them -- nor the plugins
# file written from them -- holds a fixed password or hash.
#
# The run: the plugins register, one of them only once the harness has
# started it again after it failed; a deployment admin, signed in with the
# password drawn for this run, sets one plugin's settings, a secret among
# them, in the dashboard's form, and the plugin holds them; defines an
# account; links one of the two accounts the plugin reports through the
# plugin's own form under Manage, with the page's CSRF token and the digest
# of what it offered taken from the page; the plugin, woken by the link,
# records a statement for it as itself; the street store printed by `store
# street` is the expected file exactly, nothing for the account left
# unlinked; the dashboard counts that one not linked; a second plugin is
# opened at write only once the admin is granted it; and `store book` prints
# the book empty but for the upgrade's records and its writer's take of its
# seat, each once on its control partition: v24's escape hatch, v26's agents'
# guard and v29's fixed-income backfill begun and done (decisions/031).
HARNESS_IMAGE := meridian-harness:local
HARNESS_FILES := README.md activity.sql book.sql compose.yaml harness.py lake.sql moves.sql platform.py street.sql tickets.sql
HARNESS_SECRET := sk-test-harness-not-a-real-key
HARNESS := MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) \
	MERIDIAN_HARNESS_STAND_IN="$(CURDIR)/e2e/plugin-page" \
	$(COMPOSE) -p meridian-core-harness -f .harness/compose.yaml -f .harness/plugins.yaml -f e2e/harness/stand-in.yaml \
	-f e2e/harness/declared.yaml -f e2e/postgres-for-tests.yaml
HARNESS_RUN := $(HARNESS) run --rm -T runner
HARNESS_STORE := $(HARNESS) run --rm -T store

harness-check: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(PY) e2e/harness/known_passwords.py --self-test
	@# One list of edge roles (decisions/028): the harness gives storage to the
	@# plugins the chart does.
	@$(PY) -c 'import re, sys; chart = re.search(r"define \"meridian-runtime.edgeRoles\" -}}\n(.*)\n", open("deploy/chart/templates/_helpers.tpl").read()).group(1).split(","); harness = list(eval(re.search(r"^EDGE_ROLES = (\(.*\))$$", open("deploy/harness/harness.py").read(), re.M).group(1))); sys.exit(0 if chart == harness else f"harness-check FAILED: the harness gives storage to {harness}, the chart to {chart}")'
	@$(DOCKER) run --rm --entrypoint sh $(RUNTIME_IMAGE) -c 'test ! -e /usr/share/meridian/harness' \
		|| { echo "harness-check FAILED: the runtime image still carries the harness at /usr/share/meridian/harness" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null \
		&& $(DOCKER) rm "$$id" >/dev/null \
		|| { echo "harness-check FAILED: the harness image carries nothing at /harness" >&2; exit 1; }
	@held="$$(ls -A .harness | LC_ALL=C sort | tr '\n' ' ')"; [ "$$held" = "$(HARNESS_FILES) " ] \
		|| { echo "harness-check FAILED: the harness image holds $$held; it holds $(HARNESS_FILES) and nothing else" >&2; exit 1; }
	@# Contract v25 (W4.1): the scaffold's declaration as an upload carries
	@# it, printed from the SDK's image, and one differing from what it
	@# registers, for the two plugins of e2e/harness/declared.json.
	@$(DOCKER) run --rm --network none -w /w/template --entrypoint meridian-declaration meridian-python-interop \
		reference_plugin.declaration:DECLARATION >.harness/declared.json \
		|| { echo "harness-check FAILED: meridian-declaration did not print the scaffold's declaration" >&2; exit 1; }
	@$(PY) -c 'import json; d = json.load(open(".harness/declared.json")); d["reads_external_accounts"] = not d.get("reads_external_accounts", False); json.dump(d, open(".harness/mismatched.json", "w"))'
	@$(PY) -c 'import json; print(json.dumps(json.load(open("e2e/harness/plugins.json")) + json.load(open("e2e/harness/declared.json"))))' \
		| $(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose >.harness/plugins.yaml \
		|| { echo "harness-check FAILED: the harness's compose did not write the plugins from e2e/harness/plugins.json and declared.json" >&2; exit 1; }
	@grep -q '"MERIDIAN_PLUGIN_DECLARATION": "/declaration/declaration.json"' .harness/plugins.yaml \
		&& grep -q '"./declared.json:/declaration/declaration.json:ro"' .harness/plugins.yaml \
		|| { echo "harness-check FAILED: the compose file does not hold the declared plugin's sidecar to its declaration" >&2; exit 1; }
	@! printf '[{"instance": "odd", "image": "x", "roles": [], "declaration": "a b.json"}]' \
		| $(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose >/dev/null 2>&1 \
		|| { echo "harness-check FAILED: the harness's compose took a declaration path with a space" >&2; exit 1; }
	@! printf '[{"instance": "nats", "image": "x", "roles": []}]' \
		| $(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose >/dev/null 2>&1 \
		|| { echo "harness-check FAILED: the harness's compose wrote a plugin named as one of its own services" >&2; exit 1; }
	@$(PY) e2e/harness/known_passwords.py .harness/* \
		|| { echo "harness-check FAILED: a fixed password or hash is in the harness's files (above, by line)" >&2; exit 1; }
	@: >.e2e-harness.log
	@$(HARNESS) --profile runner down -v --remove-orphans >>.e2e-harness.log 2>&1 || true
	@started=$$(date +%s); \
	fail() { echo "harness-check FAILED: $$1; the components' logs are in .e2e-harness.log" >&2; \
		$(HARNESS) logs --no-color >>.e2e-harness.log 2>&1; \
		$(HARNESS) --profile runner down -v --remove-orphans >/dev/null 2>&1; exit 1; }; \
	$(HARNESS) up -d >>.e2e-harness.log 2>&1 || fail "the harness did not start"; \
	$(HARNESS_RUN) ready || fail "the plugin never registered"; \
	$(HARNESS_RUN) ready --instance declared >/dev/null \
		|| fail "the plugin declaring v25 whose sidecar holds the declaration it was uploaded with never registered (W4.1)"; \
	refused=; for i in $$(seq 1 60); do \
		$(HARNESS) logs --no-color sidecar-mismatched mismatched 2>/dev/null \
			| grep -q "unlike the declaration its version was uploaded with" && { refused=1; break; }; \
		sleep 1; \
	done; \
	[ -n "$$refused" ] || fail "the plugin registering other than the declaration it was uploaded with was not refused naming the first difference (W4.1)"; \
	$(HARNESS_RUN) settings api_key=$(HARNESS_SECRET) poll_minutes=15 || fail "its settings were not saved"; \
	$(HARNESS_RUN) page --level admin /settings --until '"missing_required": []' >/dev/null \
		|| fail "the plugin never held its settings"; \
	account="$$($(HARNESS_RUN) account 'Harness Brokerage')" || fail "the account was not defined"; \
	$(HARNESS_RUN) form --level admin --page /admin/accounts --post /admin/accounts/link --from-page offered \
		external_account_id=ext-e2e account_id="$$account" --expect "Linked ext-e2e to $$account" >/dev/null \
		|| fail "the plugin's form did not link the account, with what its page offered taken from the page"; \
	for i in $$(seq 1 60); do \
		$(HARNESS_STORE) street >.harness/street 2>>.e2e-harness.log || fail "store street did not print the street store"; \
		grep -q '^statement|Harness Brokerage|stand-in|[0-9]*|complete|' .harness/street && break; \
		sleep 1; \
	done; \
	diff -u e2e/harness/expected.street .harness/street >&2 \
		|| fail "the street store is not e2e/harness/expected.street"; \
	waiting="$$($(HARNESS_RUN) instruments --expect 3)" || fail "the Instruments page did not list the three records the book cannot use (the dollar is the master's, pulled complete)"; \
	$(HARNESS_RUN) instrument --identifier 'symbol (stand-in): HRN' asset_class=equity currency=USD \
		source='the stand-in statement' >/dev/null || fail "the admin did not complete a record at the Instruments page"; \
	$(HARNESS_RUN) instruments --expect 2 >/dev/null || fail "a completed record is still listed as one the book cannot use"; \
	$(HARNESS_RUN) mcp connect --covers deployment_admin >/dev/null || fail "an MCP client was not connected on a delegation for the /mcp resource"; \
	$(HARNESS_RUN) mcp list --expect dashboard__complete_instruments >.harness/tools 2>>.e2e-harness.log \
		|| fail "the delegation does not reach dashboard__complete_instruments"; \
	! grep -q '^custody__' .harness/tools || fail "a delegation covering the deployment admin alone lists a plugin's tools"; \
	$(HARNESS_RUN) mcp call dashboard__complete_instruments '{"completions": [{"instrument_id": "LCL-none", "against_version": 1, "values": [{"currency": "USD"}], "source": "s"}]}' \
		--set 'completions[instrument_id=LCL-none].source=a statement (a=b)' --expect-outcome refused --expect 'completions[0].note' >/dev/null || fail "a completion through /mcp without a note was not refused naming completions[0].note"; \
	completed="$$($(HARNESS_RUN) mcp complete --identifier 'symbol (stand-in): SHRT' asset_class=equity currency=USD \
		source='the stand-in statement' note='Completed by the harness agent from the statement.')" \
		|| fail "the agent did not complete a record through /mcp"; \
	through="$$(printf '%s' "$$completed" | sed -n 's/^mcp complete: \([^ ]*\) completed.*/\1/p')"; \
	$(HARNESS_RUN) instruments --expect 1 >/dev/null || fail "the record completed through /mcp is still listed as one the book cannot use"; \
	$(HARNESS_RUN) mcp call dashboard__read_instrument_history "{\"instrument_id\": \"$$through\"}" \
		--expect '"client_name": "harness agent"' --expect '"person": "local|harness"' >/dev/null \
		|| fail "the record's history does not name the person and the client it was completed through"; \
	$(HARNESS_RUN) mcp calls --expect 4 >/dev/null || fail "Connected clients does not list the agent's calls"; \
	unlinked="$$($(HARNESS_RUN) unlinked --expect 1)" || fail "the dashboard did not count the unlinked account"; \
	$(HARNESS_RUN) ready --instance operations >/dev/null || fail "the second plugin never registered"; \
	$(HARNESS_RUN) page --instance operations --level write / >/dev/null 2>&1 \
		&& fail "the admin opened the second plugin at write before being granted it"; \
	$(HARNESS_RUN) grant --instance operations --level write >/dev/null || fail "the admin was not granted write on the second plugin"; \
	$(HARNESS_RUN) page --instance operations --level write / --until '"level": 2' >/dev/null \
		|| fail "the second plugin was not opened at write once granted"; \
	$(HARNESS_RUN) ready --instance restarted >/dev/null || fail "the plugin that failed first never registered: the harness did not start it again"; \
	restarts="$$($(DOCKER) inspect -f '{{.RestartCount}}' "$$($(HARNESS) ps -q restarted)")"; \
	[ "$${restarts:-0}" -ge 1 ] || fail "the plugin that failed first registered without being restarted ($$restarts), so the check proves nothing"; \
	$(HARNESS_STORE) book >.harness/book 2>>.e2e-harness.log || fail "store book did not print the book"; \
	backfill='^entry|~control|local-record-orders-backfilled|[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}|instance bor-1$$'; \
	[ "$$(grep -c "$$backfill" .harness/book || true)" = 1 ] \
		|| fail "the book does not hold contract v24's escape-hatch record exactly once, on its control partition, written by bor (W11.36, decisions/031): $$(head -3 .harness/book)"; \
	guard='^entry|~control|agent-orders-demo-only-backfilled|[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}|instance bor-1$$'; \
	[ "$$(grep -c "$$guard" .harness/book || true)" = 1 ] \
		|| fail "the book does not hold contract v26's agents' guard record exactly once, on its control partition, written by bor (W11.38, decisions/031): $$(head -3 .harness/book)"; \
	begun='^entry|~control|fixed-income-backfill-begun|[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}|instance bor-1$$'; \
	done_='^entry|~control|fixed-income-backfill-done|[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}|instance bor-1$$'; \
	[ "$$(grep -c "$$begun" .harness/book || true)" = 1 ] && [ "$$(grep -c "$$done_" .harness/book || true)" = 1 ] \
		|| fail "the book does not hold contract v29's fixed-income backfill begun and done exactly once each, on its control partition, written by bor (W11.11, W11.27, decisions/031): $$(head -4 .harness/book)"; \
	took='^entry|~control|meridian.v1.WriterTookOver|[0-9]\{4\}-[0-9]\{2\}-[0-9]\{2\}|instance bor-1$$'; \
	[ "$$(grep -c "$$took" .harness/book || true)" = 1 ] \
		|| fail "the book does not hold its writer's one take of its seat exactly once, on its control partition: $$(head -5 .harness/book)"; \
	grep -v -e "$$backfill" -e "$$guard" -e "$$begun" -e "$$done_" -e "$$took" .harness/book >.harness/book-written || true; \
	[ ! -s .harness/book-written ] || fail "the book holds something nobody wrote: $$(head -3 .harness/book-written)"; \
	$(HARNESS_STORE) ledger >/dev/null 2>&1 && fail "store printed a store it does not have"; \
	$(HARNESS) exec -T -u 65532 custody python -c 'import os, pathlib; pathlib.Path(os.environ["MERIDIAN_STORAGE_DIR"], "kept").write_text("a raw record")' \
		|| fail "the custody plugin could not write its storage as a user that is not root"; \
	$(HARNESS) up -d --force-recreate --no-deps custody >>.e2e-harness.log 2>&1 || fail "the custody plugin's container was not made again"; \
	kept=; for i in $$(seq 1 30); do \
		kept="$$($(HARNESS) exec -T custody python -c 'import os, pathlib; print(pathlib.Path(os.environ["MERIDIAN_STORAGE_DIR"], "kept").read_text())' 2>/dev/null)" && break; \
		sleep 1; \
	done; \
	[ "$$kept" = "a raw record" ] || fail "the custody plugin's storage did not outlive its container: $$kept"; \
	for inner in operations restarted; do \
		$(HARNESS) exec -T $$inner python -c 'import os, sys; sys.exit("MERIDIAN_STORAGE_DIR" in os.environ or os.path.exists("/var/lib/meridian/storage"))' \
			|| fail "$$inner, holding no edge role, was given storage"; \
	done; \
	$(HARNESS) logs --no-color >>.e2e-harness.log 2>&1; \
	$(HARNESS) --profile runner down -v --remove-orphans >>.e2e-harness.log 2>&1; \
	echo "harness-check OK in $$(( $$(date +%s) - started ))s: the plugin harness is its own image, files only, and the runtime image carries none of it; no fixed password or hash is in its files; its compose writes five plugins, each beside its sidecar, one started again after failing first ($$restarts restart), one declaring v25 registering the declaration its sidecar holds it to and one differing refused naming the difference; its runner signs in with the password drawn for the run, sets a plugin's settings, defines an account and links it through the plugin's own form, taking what the page offered from the page; store street prints as expected, the dollar pulled from the master and the three other records it names listed as ones the book cannot use and one completed at the Instruments page, an MCP client connected on a delegation covering the deployment admin alone lists core's tools and no plugin's, is refused a completion without a note by path, completes a record through dashboard__complete_instruments whose history names the person and the client, and Connected clients lists its calls; nothing for the account left unlinked, which the dashboard counts ($$unlinked); a second plugin is opened at write once the admin is granted it, and store book prints the book empty but for the upgrade's two records, the escape hatch's and the agents' guard's; the custody plugin writes its storage as a user that is not root and finds it again in a new container, and the plugins holding no edge role have none"

# Tickets inside a deployment (contract v13), end to end on the plugin
# harness: core's stand-in as custody, operations and a plugin holding no
# role, two people beside the admin, every step a person's page, an agent's
# /mcp or the stand-in's page (e2e/tickets/run.py says each). Its own compose
# project, so it never meets harness-check's.
e2e-tickets: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/harness/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/tickets/run.py

# The custodian's activity explains a break (contract v14), end to end on the
# plugin harness: core's stand-in as custody and operations, the custody one
# reporting a reinvestment and a sync status needing sign-in, the operations
# one reading them and recording a break linked to the reinvestment, the book
# moving only when the person confirms (e2e/activity/run.py says each step).
# Its own compose project, so it never meets harness-check's or e2e-tickets'.
e2e-activity: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/harness/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/activity/run.py

# A person's access to a plugin granted per role (contract v15,
# decisions/033), end to end on the plugin harness: core's stand-in launched
# holding custody and operations, four people each holding a level on one role
# or the other, the sidecar refusing an act of a role the person does not
# write naming the role, admin per role at the link and at a setting serving
# both (e2e/access-per-role/run.py says each step). Its own compose project.
e2e-access-per-role: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/access-per-role/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/access-per-role/run.py

# An edge plugin's older records move to the archive (contract v16), end to
# end on the plugin harness: core's stand-in as two custody plugins built at
# v16, one given the harness's archive and one none, a deployment admin
# allowing the archive and setting a hold, the plugin archiving a unit past
# its window, a person restoring it and reading it back, its return, and the
# deletions and the window the hold refuses (e2e/archive/run.py says each
# step). Its own compose project.
e2e-archive: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/archive/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/archive/run.py

# Core's plugin area is at parity on the MCP (contract v17), end to end on the
# plugin harness: core's stand-in at the edge holding custody and operations,
# worked through /mcp alone by a custody admin's agent, a writer's and a
# deployment admin's -- its Summary, moves, settings and table, the secret
# refused by name and cleared, the archive, a hold, the catalogue -- each
# refused where its page refuses, no access change listed and no secret
# answered, each change its own record naming the person, the delegation,
# the client and the note (e2e/plugin-area/run.py says each step). Its own
# compose project.
e2e-plugin-area: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/plugin-area/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/plugin-area/run.py

# A prepared change waits for the person, and the admins keep a human in the
# loop (contract v20, W6.26 to W6.29), end to end on the plugin harness: an
# agent's change prepared and made by the person in the Inbox and at the
# Settings form, the levels and the second pair of eyes holding a direct
# call back (e2e/prepared/run.py says each step). Its own compose project.
e2e-prepared: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/prepared/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/prepared/run.py

# A service account runs a plugin's autonomous work (contract v21, W4.15,
# W6.32 to W6.34), end to end on the plugin harness: core's stand-in as an
# operations plugin calling its own acts as its role's service account -- a
# cleared break's close prepared for the people who may make it and its
# owner, then made in the book naming the account and its owner; the levels,
# the gate and its setting binding it; its owner disabling it
# (e2e/service-account/run.py says each step). Its own compose project.
e2e-service-account: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
		&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null
	@$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/service-account/plugins.json >.harness/plugins.yaml
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/service-account/run.py

# The lake's 1a (contract v18, W10), end to end on the plugin harness:
# core's stand-ins on the SDK, a data plugin serving three datasets from an exchange
# file and two reading plugins, one entitled and one never, worked at the
# Data sources page, through its five tools and by the runner's `licence`,
# `entitle` and `priority` -- closes and an FX rate recorded and heard, a
# restatement read as version 2 and as of before it, a reader not entitled
# refused, an invalid date refused, a want coalesced and answered and a
# standing want withdrawn, a price on a venue ID and one in USDC on its
# instrument, the stale guard on priority; from contract v19 trades heard
# every one by an ems plugin and caught up by watermark, quotes latest per
# asset, an ambiguous resolve flagged and a reassigned symbol answered by its
# date; and `store lake` (e2e/lake/run.py says each step). Its own compose project. The exchanges are the synthetic
# ones committed in e2e/lake/exchanges.
E2E_LAKE_SETUP = \
	rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
	&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null && \
	$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/lake/plugins.json >.harness/plugins.yaml

e2e-lake: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(E2E_LAKE_SETUP) || { echo "e2e-lake FAILED: the harness did not copy out" >&2; exit 1; }
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/lake/run.py

# The same run on recorded exchanges (plans/the-lake-prices-the-book, Q11):
# real responses a developer recorded under personal use into a directory
# never committed, shaped as e2e/lake/exchanges/exchange.json is, replayed by
# the same tests locally. RECORDED names it; a run naming none replays the
# synthetic exchanges, and says so. Not in ci-local: what is recorded is a
# developer's, never CI's.
RECORDED ?=

e2e-recorded: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@if [ -n "$(RECORDED)" ]; then test -f "$(RECORDED)/exchange.json" \
		|| { echo "e2e-recorded FAILED: no exchange.json in $(RECORDED)" >&2; exit 1; }; \
	else echo "e2e-recorded: RECORDED names no recorded exchanges; replaying the synthetic ones in e2e/lake/exchanges"; fi
	@$(E2E_LAKE_SETUP) || { echo "e2e-recorded FAILED: the harness did not copy out" >&2; exit 1; }
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) E2E_LAKE_NAME=e2e-recorded \
		STAND_IN_EXCHANGES="$(or $(RECORDED),e2e/lake/exchanges)" $(PY) e2e/lake/run.py

# The order path's slice A on the harness (contract v22, W11;
# plans/an-order-reaches-a-venue-through-the-book, "v22: core's make
# e2e-orders"): core's stand-ins on the SDK -- portfolio, the oms and ems
# desk, compliance -- and a simulated venue as a connectivity plugin. Nothing
# reaches a broker, a brokerage or a trading API: the venue is a file of
# this repository.
E2E_ORDERS_SETUP = \
	rm -rf .harness && id="$$($(DOCKER) create $(HARNESS_IMAGE) none)" \
	&& $(DOCKER) cp "$$id:/harness" .harness >/dev/null && $(DOCKER) rm "$$id" >/dev/null && \
	$(DOCKER) run --rm -i -v "$(CURDIR)/.harness":/harness:ro python:3.12-alpine python /harness/harness.py compose \
		<e2e/orders/plugins.json >.harness/plugins.yaml

e2e-orders: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(E2E_ORDERS_SETUP) || { echo "e2e-orders FAILED: the harness did not copy out" >&2; exit 1; }
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/orders/run.py

# One ID (contract v24; decisions/037; the one-ID spec's requirement 26) on
# e2e-orders' harness, images and stand-ins, against the harness's platform
# stand-in and its v24 routes (e2e/one-id/run.py says what it proves). No
# image of its own: the runtime, the harness and the SDK's interop image,
# the targets e2e-orders names too.
e2e-one-id: runtime-image harness-image interop-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(E2E_ORDERS_SETUP) || { echo "e2e-one-id FAILED: the harness did not copy out" >&2; exit 1; }
	@MERIDIAN_RUNTIME_IMAGE=$(RUNTIME_IMAGE) $(PY) e2e/one-id/run.py

test-directory: network tests-image
	@# Recreated, with a fresh volume, every time. The image keeps its data in
	@# an anonymous volume and treats what it finds there as set up: a
	@# container whose first start was interrupted before it set the admin
	@# password came back "Using persisted data", refused every bind, and
	@# failed this as "the directory did not come up".
	@$(COMPOSE_TEST) --profile e2e up -d --force-recreate --renew-anon-volumes ldap >/dev/null
	@# After its own setup server has stopped and the real one started: the
	@# port answers during setup too, and the overlay loaded then is lost.
	@for i in $$(seq 1 60); do $(COMPOSE_TEST) logs ldap 2>&1 | grep -q "slapd starting" && exit 0; sleep 1; done; exit 1
	@$(COMPOSE_TEST) exec -T ldap sh -c 'for i in $$(seq 1 60); do ldapsearch $(LDAP_DIR) -b "" -s base >/dev/null 2>&1 && exit 0; sleep 1; done; exit 1' \
		|| { echo "test-directory FAILED: the directory did not come up" >&2; exit 1; }
	@# memberOf is an overlay, not a stored attribute. Without it every person
	@# signs in holding no groups, which is a deployment where nobody can do
	@# anything and nothing says why.
	@$(COMPOSE_TEST) exec -T ldap ldapmodify -Q -Y EXTERNAL -H ldapi:/// \
		<e2e/dashboard/ldap/01-memberof.ldif >>.test-directory.log 2>&1 || true
	@$(COMPOSE_TEST) exec -T ldap ldapadd $(LDAP_DIR) \
		<e2e/dashboard/ldap/02-tree.ldif >>.test-directory.log 2>&1 || true
	@# And the same over ldaps://, with a certificate signed by a CA made now
	@# and trusted by nothing: an encrypted connection is made and verified.
	@rm -rf .e2e-ldap-tls && mkdir -p .e2e-ldap-tls
	@docker run --rm --entrypoint sh -v "$(CURDIR)/.e2e-ldap-tls":/ca -w /ca alpine/openssl:3.3.2 -c '\
		openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=An untrusted CA" -keyout ca.key -out ca.crt && \
		openssl req -newkey rsa:2048 -nodes -subj "/CN=ldap-tls" -keyout server.key -out server.csr && \
		printf "subjectAltName=DNS:ldap-tls\n" > ext.cnf && \
		openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ext.cnf -out server.crt && \
		chmod 644 server.key' >>.test-directory.log 2>&1
	@$(COMPOSE_TEST) --profile e2e up -d --force-recreate --renew-anon-volumes ldap-tls >/dev/null
	@for i in $$(seq 1 60); do $(COMPOSE_TEST) logs ldap-tls 2>&1 | grep -q "slapd starting" && exit 0; sleep 1; done; \
		echo "test-directory FAILED: the ldaps:// directory did not come up" >&2; exit 1
	@$(COMPOSE_TEST) run --rm -T tests \
		run-tests -p meridian-dashboard-bin --test directory \
		>.test-directory.log 2>&1 \
		|| { echo "test-directory FAILED. The last 40 lines, and the whole of it in .test-directory.log:" >&2; \
		     tail -40 .test-directory.log >&2; exit 1; }
	@echo "test-directory OK: people sign in against a real directory, and the ways that go wrong stay apart"

# Every binary in an image built with a version says that version, as publish
# builds it: the components said `0.1.0`, the crate's, whatever release they
# ran (plans/a-plugin-moves-with-its-deployment). Asked of the finished image,
# as `meridian-<binary> --version`, rather than trusting the build's own check.
# The image is version-check-image's: CI's release candidate, given
# MERIDIAN_VERSION, or one built with a version of its own. Its label says
# the same version (publish reads it).
IMAGE_VERSION_CHECK := $(or $(MERIDIAN_VERSION),0.0.0+image-version-check)
IMAGE_VERSION_TAG   := meridian-core-version-check:local
check-image-version: version-check-image
	@bins="$$(docker run --rm --entrypoint sh $(IMAGE_VERSION_TAG) -c 'ls /usr/local/bin/meridian-*')"; \
	[ -n "$$bins" ] || { echo "check-image-version FAILED: the image holds no binaries, so the check would prove nothing" >&2; docker rmi -f $(IMAGE_VERSION_TAG) >/dev/null; exit 1; }; \
	for bin in $$bins; do \
		said="$$(docker run --rm $(IMAGE_VERSION_TAG) $$bin --version)"; \
		[ "$$said" = "$(IMAGE_VERSION_CHECK)" ] \
			|| { echo "check-image-version FAILED: $$bin says '$$said', built as $(IMAGE_VERSION_CHECK)" >&2; docker rmi -f $(IMAGE_VERSION_TAG) >/dev/null; exit 1; }; \
	done; \
	label="$$(docker image inspect --format '{{ index .Config.Labels "org.opencontainers.image.version" }}' $(IMAGE_VERSION_TAG))"; \
	[ "$$label" = "$(IMAGE_VERSION_CHECK)" ] \
		|| { echo "check-image-version FAILED: the image's label says '$$label', built as $(IMAGE_VERSION_CHECK)" >&2; docker rmi -f $(IMAGE_VERSION_TAG) >/dev/null; exit 1; }; \
	docker rmi -f $(IMAGE_VERSION_TAG) >/dev/null; \
	echo "check-image-version OK: every binary in an image built as $(IMAGE_VERSION_CHECK) says so, and so does its label"

# The third-party notices the runtime and analytics images ship (S10), read
# from the built images as they run: core's LICENSE and NOTICE, the notices
# Dockerfile's `notices` stage generated for exactly the binaries each
# holds (tools/notices/generate.sh), with AWS-LC's and aws-lc-rs's NOTICE
# texts, which their packages omit (tools/notices/extra.tsv), and the Rust
# standard library's. The Alpine images' are checked where they are built
# and published (tools/notices-check.sh in publish).
check-image-notices: runtime-image analytics-image
	@tools/notices-check.sh $(RUNTIME_IMAGE) meridian-runtime
	@tools/notices-check.sh $(ANALYTICS_IMAGE) meridian-analytics
	@for image in $(RUNTIME_IMAGE) $(ANALYTICS_IMAGE); do \
		docker run --rm --entrypoint sh $$image -c '\
			grep -q "^aws-lc-rs 1\.[0-9.]*: NOTICE" /usr/share/doc/meridian/THIRD_PARTY_NOTICES \
			&& grep -q "^AWS-LC$$" /usr/share/doc/meridian/THIRD_PARTY_NOTICES \
			&& grep -q "Copyright notices for The Rust Standard Library" /usr/share/doc/meridian/rust-std/COPYRIGHT-library.html' \
			|| { echo "check-image-notices FAILED: $$image's notices lack AWS-LC's or aws-lc-rs's NOTICE, or the Rust standard library's" >&2; exit 1; }; \
	done
	@bins="$$(docker run --rm --entrypoint sh $(RUNTIME_IMAGE) -c 'cd /usr/local/bin && ls meridian-*')"; \
	line="$$(docker run --rm --entrypoint sh $(RUNTIME_IMAGE) -c 'grep -m1 "^Generated by" /usr/share/doc/meridian/THIRD_PARTY_NOTICES')"; \
	[ -n "$$bins" ] || { echo "check-image-notices FAILED: the runtime image holds no binaries, so the check would prove nothing" >&2; exit 1; }; \
	for bin in $$bins; do \
		case " $$line " in *" $$bin "*) ;; \
		*) echo "check-image-notices FAILED: the runtime's notices were not generated for $$bin, which it ships: $$line" >&2; exit 1;; esac; \
	done
	@echo "check-image-notices OK: the runtime and analytics images ship core's LICENSE and NOTICE, notices generated for every binary they ship with AWS-LC's, and the standard library's"

chart-check:
	# A key written twice is not an error to YAML or to Helm: the second wins
	# and the first vanishes. Removing the bundled identity server left two
	# `firstRun:` blocks, which dropped the Job's broker key and rendered a
	# secretKeyRef with no key -- a chart that lints, renders, and that no
	# cluster will accept. Found by the first install on a real one.
	@dup="$$(grep -E '^[A-Za-z][A-Za-z0-9]*:' deploy/chart/values.yaml | cut -d: -f1 | sort | uniq -d)"; \
	[ -z "$$dup" ] || { echo "chart-check FAILED: values.yaml says these twice, and only the second counts: $$dup" >&2; exit 1; }
	@# The Kubernetes the chart runs on, declared (rulings 935, 936): 1.33 and
	@# newer, so an install on an older cluster stops before it changes anything.
	@grep -qx 'kubeVersion: ">=1.33.0-0"' deploy/chart/Chart.yaml \
		|| { echo "chart-check FAILED: Chart.yaml does not declare kubeVersion \">=1.33.0-0\" (ruling 936)" >&2; exit 1; }
	@$(HELM) template check deploy/chart $(CHART_VALUES) --kube-version 1.33.0 >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: the chart does not render on Kubernetes 1.33.0, the oldest it declares" >&2; exit 1; }
	@$(HELM) template check deploy/chart $(CHART_VALUES) --kube-version 1.32.9 >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: the chart rendered on Kubernetes 1.32, older than it declares" >&2; exit 1; }; true
	@fresh="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart does not render as a fresh install, with only the two values the runbook gives" >&2; exit 1; }; \
	echo "$$fresh" | grep -q "first-run" \
		|| { echo "chart-check FAILED: a fresh install rendered no first run, so the check below would prove nothing" >&2; exit 1; }; \
	empty="$$(echo "$$fresh" | grep -nE '^[[:space:]]+key:[[:space:]]*("")?[[:space:]]*$$')"; \
	[ -z "$$empty" ] || { echo "chart-check FAILED: a fresh install renders a Secret reference with no key, which the API server refuses:" >&2; \
		echo "$$empty" >&2; exit 1; }; \
	written="$$(echo "$$fresh" | grep -A1 'resources: \["secrets"\]' | grep resourceNames | tr -d '[]",' | sed 's/.*resourceNames://')"; \
	[ -n "$$written" ] || { echo "chart-check FAILED: found no Secrets the first-run Job may write, so the check below would prove nothing" >&2; exit 1; }; \
	for secret in $$written; do \
		echo "$$fresh" | awk -v n="$$secret" '/^---/{s=0;m=0} /^kind: Secret$$/{s=1} $$0=="  name: "n{m=1} s&&m{f=1} END{exit !f}' \
			|| { echo "chart-check FAILED: first run may write the Secret $$secret and a fresh install does not make it." >&2; \
			     echo "  The Job holds update and never create (decisions/016), so its apply fails with a 404." >&2; exit 1; }; \
	done
	@# Every broker password the chart makes starts with a letter: the broker
	@# reads a variable's value as a value, and one that begins like a number
	@# stops it starting. Rendered three times, because the passwords are
	@# random and the old template drew a bad one in about three renders of four.
	@for i in 1 2 3; do \
		$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null \
		| awk '/^kind: Secret/{s=1} /^---/{s=0} s && /-password: /{print $$2}' \
		| while read -r encoded; do \
			first=$$(printf '%s' "$$encoded" | base64 -d | cut -c1); \
			case "$$first" in [A-Za-z]) ;; *) echo "chart-check FAILED: a broker password starts with '$$first', which the broker reads as the start of a number" >&2; exit 1;; esac; \
		done || exit 1; \
	done
	@# A component's broker credential is under a name reserved to it, and a
	@# sidecar's under none of them (M5 3.4, step 2): the stores read who asked
	@# from that name. Each refused by its value's name, and the reserved forms
	@# and a plugin named *-<component> rendered.
	@names="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for bad in dashboard.instanceId=desk dashboard.brokerKey=web-1 dashboard.instanceId=other-dashboard \
		firstRun.brokerKey=wizard launcher.instanceId=starter 'sidecars[0].instanceId=lake-2' \
		'sidecars[0].instanceId=runtime' 'sidecars[0].instanceId=check-meridian-runtime-bor'; do \
		$(HELM_TEMPLATE) check deploy/chart $$names --set "$$bad" 2>&1 >/dev/null | grep -qE "a name (reserved to|the deployment's own)|not a name reserved to" \
			|| { echo "chart-check FAILED: the chart rendered $$bad, a name the stores would read as another class of sender" >&2; exit 1; }; \
	done; \
	for good in dashboard.instanceId=dashboard dashboard.instanceId=check-meridian-runtime-dashboard launcher.instanceId=launcher-2 \
		'sidecars[0].instanceId=sample-analytics'; do \
		$(HELM_TEMPLATE) check deploy/chart $$names --set "$$good" >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: the chart refused $$good, a name it may mint" >&2; exit 1; }; \
	done
	@# One host port in the whole chart, the registry's node proxy, and on
	@# 127.0.0.1 alone: on a node's other interfaces anybody who can reach the
	@# node could pull a firm's plugins, and anything else holding a host port
	@# is a pod reachable from outside the cluster by accident.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null)"; \
	ports="$$(echo "$$rendered" | grep -c 'hostPort:')"; bound="$$(echo "$$rendered" | grep -c 'hostIP: 127.0.0.1')"; \
	[ "$$ports" = 1 ] && [ "$$bound" = 1 ] \
		|| { echo "chart-check FAILED: $$ports host ports and $$bound bound to 127.0.0.1; the registry's node proxy is the only one, on localhost only" >&2; exit 1; }; \
	echo "$$rendered" | grep -q 'REGISTRY_PROXY_REMOTEURL' \
		|| { echo "chart-check FAILED: the node's registry is not a pull-through proxy, so it would accept pushes" >&2; exit 1; }
	@# No version label on the pod template of what runs an image of its own.
	@# A rollout compares the pod template, so the release's version there
	@# restarts the pod on every upgrade: on 2026-09-29 the database restarted
	@# under the migration Job, the Job failed, and the release never came up
	@# (CI run 36631603926). The resources' own metadata keeps the label.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null)"; \
	for component in database registry registry-node; do \
		labels="$$(echo "$$rendered" | awk -v n="check-meridian-runtime-$$component" ' \
			/^---/ { doc = 0; meta = 0; tmpl = 0; lab = 0 } \
			/^metadata:/ { meta = 1; next } \
			meta && /^  name: / { doc = ($$2 == n); meta = 0 } \
			doc && /^  template:/ { tmpl = 1; next } \
			tmpl && /^  [^ ]/ { tmpl = 0 } \
			tmpl && /^      labels:/ { lab = 1; next } \
			lab && /^        [^ ]/ { print; next } \
			{ lab = 0 }')"; \
		echo "$$labels" | grep -qx "        meridian.dev/component: $$component" \
			|| { echo "chart-check FAILED: found no pod template for $$component, so the check below would prove nothing" >&2; exit 1; }; \
		echo "$$labels" | grep -q 'app.kubernetes.io/version' \
			&& { echo "chart-check FAILED: the $$component pod template carries the release's version, so every upgrade restarts it" >&2; \
			     echo "  use meridian-runtime.unversionedLabels there; its image does not move with the release" >&2; exit 1; }; \
	done; true
	@# A sidecar on the broker this chart brings: it has a credential under its
	@# instance, and the broker knows its role. Every other render here passes
	@# broker.existingSecret, so for weeks the bundled broker read a sidecar's
	@# instance and role from a key the values do not have, gave it neither,
	@# and no sidecar could have started on it.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--set 'sidecars[0].instanceId=check-1' --set 'sidecars[0].roles={custody,reporting}' 2>/dev/null)"; \
	echo "$$rendered" | grep -q '^  check-1: ' \
		|| { echo "chart-check FAILED: the bundled broker makes no credential for a sidecar's instance" >&2; exit 1; }; \
	echo "$$rendered" | grep -q '"instance_id":"check-1","roles":\["custody","reporting"\]' \
		|| { echo "chart-check FAILED: the bundled broker does not know a sidecar's instance and roles" >&2; exit 1; }
	@# Contract v26 (W12): the analytics component, its coordinator and its
	@# workers each a Deployment on its own image, the runtime's commit and
	@# repository named meridian-analytics; its own credential on the broker
	@# this chart brings.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--set image.repository=example/meridian-runtime --set image.tag=t1 2>/dev/null)"; \
	for part in coordinator worker; do \
		echo "$$rendered" | grep -q "args: \[\"meridian-analytics\", \"$$part\"\]" \
			|| { echo "chart-check FAILED: no analytics $$part Deployment" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$rendered" | grep -c 'image: "example/meridian-analytics:t1"')" = 2 ] \
		|| { echo "chart-check FAILED: the analytics Deployments do not run the analytics image of the runtime's commit" >&2; exit 1; }; \
	echo "$$rendered" | grep -q '^  analytics: ' \
		|| { echo "chart-check FAILED: the bundled broker makes no credential for the analytics component" >&2; exit 1; }
	@# decisions/028. A configured plugin holding an edge role gets a claim of
	@# its own, kept when the plugin is removed, mounted in its plugin's
	@# container alone and named in MERIDIAN_STORAGE_DIR; one holding none gets
	@# nothing; the launcher holds the edge shape and the claim it makes; off,
	@# nothing of it renders; and where the cluster has
	@# ValidatingAdmissionPolicy, every plugin pod is held to it.
	@edge="--set sidecars[0].instanceId=edge-1 --set sidecars[0].roles={custody} --set sidecars[0].plugin.image=x/edge:1 \
		--set sidecars[1].instanceId=inner-1 --set sidecars[1].roles={operations} --set sidecars[1].plugin.image=x/inner:1"; \
	rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check $$edge 2>/dev/null)"; \
	echo "$$rendered" | awk '/^---/{c=0} /^kind: PersistentVolumeClaim$$/{c=1} c&&/^  name: check-meridian-runtime-storage-edge-1$$/{n=1} c&&/helm.sh\/resource-policy: keep/{k=1} END{exit !(n&&k)}' \
		|| { echo "chart-check FAILED: a configured plugin holding an edge role has no claim of its own that the chart keeps" >&2; exit 1; }; \
	echo "$$rendered" | grep -q 'claimName: check-meridian-runtime-storage-edge-1$$' \
		|| { echo "chart-check FAILED: the edge plugin's pod does not mount its own claim" >&2; exit 1; }; \
	[ "$$(echo "$$rendered" | grep -c 'mountPath: /var/lib/meridian/storage$$')" = 1 ] \
		&& echo "$$rendered" | grep -A1 'name: MERIDIAN_STORAGE_DIR$$' | grep -q 'value: /var/lib/meridian/storage$$' \
		|| { echo "chart-check FAILED: the storage is not mounted in the plugin's container alone, at MERIDIAN_STORAGE_DIR" >&2; exit 1; }; \
	echo "$$rendered" | grep -q 'storage-inner-1' \
		&& { echo "chart-check FAILED: a plugin holding no edge role was given storage" >&2; exit 1; }; \
	echo "$$rendered" | grep -q '^  claim.json: ' && echo "$$rendered" | grep -q '^  plugin-storage.json: ' \
		|| { echo "chart-check FAILED: the launcher holds no edge shape or no claim to make" >&2; exit 1; }; \
	echo "$$rendered" | grep -A1 'name: MERIDIAN_LAUNCHER_EDGE_ROLES$$' | grep -q 'value: "confirmation,connectivity,custody,data,reporting,servicing,settlement"$$' \
		|| { echo "chart-check FAILED: the launcher is not told decisions/028's seven edge roles" >&2; exit 1; }; \
	off="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check $$edge --set pluginStorage.enabled=false 2>/dev/null)"; \
	echo "$$off" | grep -q 'storage-edge-1\|claim.json\|MERIDIAN_STORAGE_DIR\|persistentvolumeclaims' \
		&& { echo "chart-check FAILED: with pluginStorage off, storage still renders" >&2; exit 1; }; \
	held="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy --show-only templates/plugin-storage.yaml 2>/dev/null)"; \
	echo "$$held" | grep -q "'check-meridian-runtime-storage-' +" \
		&& echo "$$held" | grep -q '(confirmation|connectivity|custody|data|reporting|servicing|settlement)' \
		&& echo "$$held" | grep -q 'meridian.dev/component: sidecar' \
		|| { echo "chart-check FAILED: the admission policy on plugin pods does not render with their claim, the edge roles and its selector" >&2; exit 1; }
	@# An archive for edge plugins' older records (contract v16): none by
	@# default; a local one a volume and claim of their own, kept, the
	@# conductor told, the launcher given its shape -- the instance's own
	@# directory at MERIDIAN_ARCHIVE_DIR -- and the admission policy holding
	@# every mount of it to that directory; a bucket the conductor told whether
	@# it locks; and the values that cannot stand together refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	none="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$none" | grep -q 'MERIDIAN_ARCHIVE\|archive.json\|plugin-archive' \
		&& { echo "chart-check FAILED: with no pluginArchive, an archive still renders" >&2; exit 1; }; \
	local="$$($(HELM_TEMPLATE) check deploy/chart $$base --set pluginArchive.path=/srv/archive \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>/dev/null)"; \
	echo "$$local" | awk '/^---/{c=0} /^kind: PersistentVolumeClaim$$/{c=1} c&&/^  name: check-meridian-runtime-archive$$/{n=1} c&&/helm.sh\/resource-policy: keep/{k=1} END{exit !(n&&k)}' \
		|| { echo "chart-check FAILED: a local archive is not a claim of its own, kept on uninstall" >&2; exit 1; }; \
	echo "$$local" | grep -A1 'name: MERIDIAN_ARCHIVE$$' | grep -q 'value: "path"' \
		|| { echo "chart-check FAILED: the conductor is not told the deployment keeps a local archive" >&2; exit 1; }; \
	echo "$$local" | grep '^  archive.json: ' | grep -q 'MERIDIAN_ARCHIVE_DIR.*subPath.*__INSTANCE__.*check-meridian-runtime-archive' \
		|| { echo "chart-check FAILED: the launcher's archive shape is not the instance's own directory at MERIDIAN_ARCHIVE_DIR" >&2; exit 1; }; \
	echo "$$local" | grep -q 'm.subPath == object.metadata.labels' \
		|| { echo "chart-check FAILED: the admission policy does not hold an archive's mount to its instance's directory" >&2; exit 1; }; \
	bucket="$$($(HELM_TEMPLATE) check deploy/chart $$base --set pluginArchive.bucket=s3://firm/meridian \
		--set pluginArchive.serviceAccount=archive-writer --set pluginArchive.objectLock=true 2>/dev/null)"; \
	echo "$$bucket" | grep -A1 'name: MERIDIAN_ARCHIVE_LOCKS$$' | grep -q 'value: "true"' \
		&& echo "$$bucket" | grep '^  archive.json: ' | grep -q 'MERIDIAN_ARCHIVE_BUCKET.*s3://firm/meridian/__INSTANCE__.*archive-writer' \
		|| { echo "chart-check FAILED: a bucket archive does not render its prefix, its account and whether it locks" >&2; exit 1; }; \
	for refused in "pluginArchive.bucket=s3://x" "pluginArchive.objectLock=true" \
		"pluginArchive.path=/a,pluginArchive.existingClaim=c" "pluginArchive.path=/a,pluginArchive.bucket=s3://x,pluginArchive.serviceAccount=s"; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set "$$refused" >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: pluginArchive $$refused rendered, and cannot stand" >&2; exit 1; }; \
	done; true
	@$(HELM) lint deploy/chart $(CHART_VALUES) >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: helm lint" >&2; \
		     echo "  docker run --rm -v \"$(CURDIR)\":/w -w /w alpine/helm:3.16.2 lint deploy/chart $(CHART_VALUES)" >&2; exit 1; }
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: the chart does not render with the three required values" >&2; exit 1; }
	@$(HELM_TEMPLATE) check deploy/chart --set deployment.id=D --set key.generate=false >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: a deployment with no key and no way to make one rendered anyway" >&2; exit 1; }; true
	@# Contract v30 (W12.4): a standing job's lease under a sidecar's 20 s
	@# renewal, or no standing job at all, refused.
	@for refused in analytics.standing.leaseSeconds=10 analytics.standing.most=0; do \
		$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set $$refused >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: $$refused rendered, and cannot stand" >&2; exit 1; }; \
	done; true
	@for missing in deployment.id; do \
		if $(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set $$missing= >/dev/null 2>&1; then \
			echo "chart-check FAILED: the chart rendered with $$missing unset" >&2; exit 1; \
		fi; \
	done
	@unset="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set database.existingSecret= 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart does not render without a database secret, which is how a fresh install starts" >&2; exit 1; }; \
	echo "$$unset" | grep -q "name: check-meridian-runtime-database" \
		|| { echo "chart-check FAILED: without a database secret the chart makes none for the wizard to fill" >&2; exit 1; }; \
	echo "$$unset" | awk '/name: check-meridian-runtime-database$$/{f=1} f&&/^data:/{print "has data"} /^---/{f=0}' | grep -q . \
		&& { echo "chart-check FAILED: the database secret the chart makes is not empty" >&2; exit 1; }; true
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null)"; \
	for store in meridian-conductor meridian-street meridian-bor meridian-lake meridian-instrument meridian-dashboard; do \
		echo "$$rendered" | grep -q "\"$$store\", \"migrate\"" \
			|| { echo "chart-check FAILED: the chart renders no migration for $$store" >&2; \
			     echo "  each store verifies its schema and refuses to serve without one" >&2; exit 1; }; \
	done
	@# A uid the chart names is a value's, each emptied for a cluster that
	@# assigns its own (database, broker, registry and backup runAsUser).
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set database.runAsUser= --set broker.runAsUser= --set registry.runAsUser= --set backup.runAsUser= 2>/dev/null \
		| grep -q "runAsUser" \
		&& { echo "chart-check FAILED: the chart pins a uid that no value empties" >&2; \
		     echo "  OpenShift assigns each namespace its own range and refuses a pod asking outside it" >&2; exit 1; } \
		|| true
	@# v31b item 7, the restricted chart's first part. Every pod and container
	@# the chart renders, the launcher's templates too, held to Pod Security's
	@# `restricted` level: on the default render and on those bringing what it
	@# does not (ha with the stores' readers, a sidecars[] entry with storage and
	@# one without, shards, a backup with its WAL archive); and to OpenShift's restricted-v2 on the same with the chart's
	@# fixed users and groups unset, backup.path's there without the WAL
	@# archive, which the chart refuses with no database user (its archive
	@# runs as root, which restricted-v2 refuses anyway). tools/chart_restricted.py lists the pods that may
	@# still break a check (the registry's node proxy until v33, the rest until
	@# this chart); an unlisted violation fails, so does a listed one nothing breaks,
	@# and against the base the list only shrinks. Each check is red on a
	@# planted violation (--self-test), and the judgement on this render, and
	@# so is each volume pod's seccomp profile, planted Unconfined in that pod alone.
	@$(PY) tools/chart_restricted.py --self-test >/dev/null \
		|| { $(PY) tools/chart_restricted.py --self-test; exit 1; }
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ha="--set resilience.profile=ha --set key.existingSecret=k --set key.generate=false \
		--set lake.readers=1 --set bor.readers=1 --set instrument.readers=1"; \
	plugins="--set sidecars[0].instanceId=edge-1 --set sidecars[0].roles={custody} --set sidecars[0].plugin.image=x/edge:1 \
		--set sidecars[1].instanceId=inner-1 --set sidecars[1].roles={operations} --set sidecars[1].plugin.image=x/inner:1"; \
	sharded="--set sidecars[0].instanceId=feed-1 --set sidecars[0].roles={data} --set sidecars[0].plugin.image=example/plugin:1 \
		--set sidecars[0].shards=2 --set sidecars[0].standby=true --set pluginStorage.enabled=false"; \
	backup="--set backup.recipient=age1check --set backup.path=/b --set backup.walArchive.enabled=true"; \
	claimed="--set backup.recipient=age1check --set backup.existingClaim=c --set backup.walArchive.enabled=true"; \
	renders() { for extra in "" "$$ha" "$$plugins" "$$sharded" "$${onpath:-$$backup}" "$$claimed"; do \
		made="$$($(HELM_TEMPLATE) check deploy/chart $$base $$extra "$$@" 2>&1)" \
			|| { echo "chart-check FAILED: the restricted check's render ($$extra $$*) did not render: $$made" >&2; return 1; }; \
		printf '%s\n---\n# chart-check: a render ends\n' "$$made"; done; }; \
	all="$$(renders)" || exit 1; \
	echo "$$all" | $(PY) tools/chart_restricted.py restricted --base "$(or $(CONTRACT_DIFF_BASE),$(PRE_PUSH_BASE))" || exit 1; \
	unset="$$(onpath="--set backup.recipient=age1check --set backup.path=/b"; renders --set pluginStorage.fsGroup= --set conductor.fsGroup= --set database.fsGroup= --set backup.fsGroup= \
		--set broker.fsGroup= --set registry.fsGroup= --set database.runAsUser= --set broker.runAsUser= --set registry.runAsUser= --set backup.runAsUser=)" \
		|| exit 1; \
	echo "$$unset" | $(PY) tools/chart_restricted.py restricted-v2 || exit 1; \
	for plant in '{ sub(/runAsNonRoot: true$$/, "runAsNonRoot: false") } 1' '{ sub(/type: RuntimeDefault$$/, "type: Unconfined") } 1' \
		'/^      securityContext:$$/ { print "      hostNetwork: true" } 1'; do \
		echo "$$all" | awk "$$plant" | $(PY) tools/chart_restricted.py restricted 2>/dev/null \
			&& { echo "chart-check FAILED: the restricted check passed a render with a violation planted ($$plant), so it proves nothing" >&2; exit 1; }; \
	done; \
	echo "$$unset" | awk '1; /^      securityContext:$$/ { print "        fsGroup: 2000" }' | $(PY) tools/chart_restricted.py restricted-v2 2>/dev/null \
		&& { echo "chart-check FAILED: the restricted-v2 check passed a render with a fixed fsGroup planted, so it proves nothing" >&2; exit 1; }; \
	echo "$$all" | awk '/^# chart-check: a render ends$$/ { n++ } n < 4' | $(PY) tools/chart_restricted.py restricted 2>&1 >/dev/null \
		| grep -q 'backup: .*nothing rendered breaks it' \
		|| { echo "chart-check FAILED: the restricted check did not fail an exception nothing rendered breaks (the backup's, without its render), so it proves nothing" >&2; exit 1; }; \
	for plant in 'templates/conductor.yaml=conductor' 'templates/key-job.yaml=key' 'templates/registry.yaml=registry' \
		'templates/backup.yaml=backup' 'templates/database-offline.yaml=database-offline' 'templates/database.yaml=database' \
		'templates/broker.yaml=broker' 'templates/broker.yaml=broker-jetstream' \
		'claimName: check-meridian-runtime-storage-=sidecar-edge-1' 'plugin-storage.json: =plugin-__INSTANCE__'; do \
		echo "$$all" | awk -v m="$${plant%=*}" 'function flush() { if (index(doc, m)) gsub(/type: RuntimeDefault/, "type: Unconfined", doc); printf "%s", doc; doc = "" } \
			/^---/ { flush() } index($$0, m) { gsub(/RuntimeDefault/, "Unconfined") } { doc = doc $$0 "\n" } END { flush() }' \
			| $(PY) tools/chart_restricted.py restricted 2>&1 >/dev/null | grep -q "$${plant#*=}: seccompProfile_restricted" \
			|| { echo "chart-check FAILED: the restricted check passed $${plant#*=} with an Unconfined seccomp profile planted, so it proves nothing" >&2; exit 1; }; \
	done; \
	echo "$$all" | awk '/^# chart-check: a render ends$$/ { n++ } n == 5' \
		| awk 'function flush() { if (index(doc, "templates/backup.yaml")) sub(/runAsNonRoot: true/, "runAsNonRoot: false", doc); printf "%s", doc; doc = "" } \
			/^---/ { flush() } { doc = doc $$0 "\n" } END { flush() }' \
		| $(PY) tools/chart_restricted.py restricted 2>&1 >/dev/null | grep -q "^chart_restricted FAILED (restricted): backup: runAsNonRoot" \
		|| { echo "chart-check FAILED: the restricted check passed the backup as root on a render with backup.path unset: backup.path's interim (NODE_PATH_EXCEPTIONS) must hold only where it is set" >&2; exit 1; }
	@# One group on each volume (conductor, key Job, backup and database
	@# share theirs), refused by name where two pods sharing one differ; two
	@# shapes that can't start refused by name too: a backup with no group
	@# reading plugin storage written in pluginStorage.fsGroup's, and the
	@# database with no user where its WAL archive is on backup.path; and
	@# what podSecurityContext names wins, runAsNonRoot: false included, so an
	@# administrator keeps the old user on storage that takes no group.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for planted in "--set backup.recipient=a --set backup.existingClaim=c --set backup.fsGroup=2000=key volume" \
		"--set backup.recipient=a --set backup.existingClaim=c --set backup.walArchive.enabled=true --set key.generate=false --set key.existingSecret=k --set database.fsGroup=2000=WAL archive"; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base $${planted%=*} 2>&1)" \
			&& { echo "chart-check FAILED: the chart rendered two groups on one volume ($${planted%=*})" >&2; exit 1; }; \
		echo "$$said" | grep -q "$${planted##*=}" \
			|| { echo "chart-check FAILED: two groups on one volume ($${planted%=*}) were refused without naming the $${planted##*=}: $$said" >&2; exit 1; }; \
	done; \
	for planted in "--set backup.recipient=a --set backup.existingClaim=c --set backup.fsGroup= --set conductor.fsGroup==backup.fsGroup is empty and pluginStorage.fsGroup" \
		"--set backup.recipient=a --set backup.path=/b --set backup.walArchive.enabled=true --set database.runAsUser==database.runAsUser is empty and the WAL archive is kept on backup.path"; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base $${planted%=*} 2>&1)" \
			&& { echo "chart-check FAILED: the chart rendered a shape that can't start ($${planted%=*})" >&2; exit 1; }; \
		echo "$$said" | grep -q "$${planted##*=}" \
			|| { echo "chart-check FAILED: $${planted%=*} was refused without saying '$${planted##*=}': $$said" >&2; exit 1; }; \
	done; \
	kept="$$($(HELM_TEMPLATE) check deploy/chart $$base --set podSecurityContext.runAsNonRoot=false --set podSecurityContext.runAsUser=0 \
		--show-only templates/conductor.yaml 2>&1)" || { echo "chart-check FAILED: the conductor did not render with the old user kept: $$kept" >&2; exit 1; }; \
	echo "$$kept" | grep -q "runAsNonRoot: false" && echo "$$kept" | grep -q "runAsUser: 0" \
		|| { echo "chart-check FAILED: podSecurityContext's runAsNonRoot: false and runAsUser: 0 did not survive into the conductor's pod, so the old user can't be kept" >&2; exit 1; }
	@# With a generated key the conductor is Recreate, so its new pod
	@# mounts the key volume only once the old pod is gone, the volume's one mount
	@# on its node, and the kubelet gives it the pod's group. With the key in
	@# key.existingSecret no claim is mounted and its rollout is as before: no
	@# surge alone, one surge with a standby. (A standby, or ha, with a generated
	@# key is refused, so the Recreate conductor is always one.)
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	secret="--set key.generate=false --set key.existingSecret=k"; \
	rollout() { $(HELM_TEMPLATE) check deploy/chart $$base "$$@" --show-only templates/conductor.yaml 2>&1 \
		| awk '/^  strategy:$$/ { f = 1; next } f && !/^    / { exit } f { gsub(/^ +/, ""); printf "%s ", $$0 }'; }; \
	said="$$(rollout)"; [ "$$said" = "type: Recreate " ] \
		|| { echo "chart-check FAILED: with a generated key the conductor's rollout is '$$said', not Recreate: its new pod mounts the key volume while the old one holds it, and the kubelet sets no group" >&2; exit 1; }; \
	said="$$(rollout $$secret)"; [ "$$said" = "type: RollingUpdate rollingUpdate: maxSurge: 0 maxUnavailable: 1 " ] \
		|| { echo "chart-check FAILED: with key.existingSecret the conductor's rollout is '$$said', not the rolling update with no surge it had" >&2; exit 1; }; \
	said="$$(rollout $$secret --set resilience.profile=ha)"; [ "$$said" = "type: RollingUpdate rollingUpdate: maxSurge: 1 maxUnavailable: 0 " ] \
		|| { echo "chart-check FAILED: in ha the conductor's rollout is '$$said', not the rolling update with one surge its standby takes" >&2; exit 1; }
	@# The key volume, a few files, takes the pod's group at every mount
	@# (Always) on the conductor and the key Job, so a marker root wrote while
	@# rolled back is the conductor's group's again; the backup's pod, whose
	@# policy covers the large backup claim too, stays OnRootMismatch.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set backup.recipient=age1check --set backup.existingClaim=c"; \
	policy() { $(HELM_TEMPLATE) check deploy/chart $$base --show-only templates/$$1 2>&1 | grep -m1 'fsGroupChangePolicy:' | awk '{ print $$2 }'; }; \
	for pod in conductor.yaml=Always key-job.yaml=Always backup.yaml=OnRootMismatch; do \
		said="$$(policy $${pod%=*})"; [ "$$said" = "$${pod#*=}" ] \
			|| { echo "chart-check FAILED: $${pod%=*}'s pod changes its volumes' group '$$said', not $${pod#*=}" >&2; exit 1; }; \
	done
	@# Plugin storage is read for a backup as its plugins write it, by
	@# the pod's storage container as user and group pluginStorage.fsGroup
	@# (65532), ahead of the backup's own container, which mounts none of it and
	@# stops by name where a CLI mounts it there (files/backup.sh). As root, as
	@# the backup, on backup.path, and where backup.runAsUser is 0, as the
	@# backup is.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set backup.recipient=age1check"; \
	reader() { $(HELM_TEMPLATE) check deploy/chart $$base "$$@" --show-only templates/backup.yaml 2>&1 \
		| awk '/^            - name: storage$$/ { f = 1 } f && /^          containers:$$/ { exit } f && /^ +(runAs[A-Za-z]*|add):/ { gsub(/^ +/, ""); printf "%s ", $$0 }'; }; \
	said="$$(reader --set backup.existingClaim=c)"; [ "$$said" = "runAsUser: 65532 runAsGroup: 65532 runAsNonRoot: true " ] \
		|| { echo "chart-check FAILED: the backup's pod reads no plugin storage as user and group 65532 ('$$said')" >&2; exit 1; }; \
	said="$$(reader --set backup.path=/b)"; [ "$$said" = "add: [DAC_READ_SEARCH] " ] \
		|| { echo "chart-check FAILED: on backup.path the storage container does not read as root, as the backup does ('$$said')" >&2; exit 1; }; \
	said="$$(reader --set backup.existingClaim=c --set backup.runAsUser=0)"; [ "$$said" = "add: [DAC_READ_SEARCH] " ] \
		|| { echo "chart-check FAILED: with backup.runAsUser 0 the storage container does not read as root, as the backup does ('$$said')" >&2; exit 1; }; \
	grep -q 'Take the backup with meridian 0.1.67 or later' deploy/chart/files/backup.sh \
		|| { echo "chart-check FAILED: backup.sh does not stop, naming the CLI version needed, where storage is mounted on its container" >&2; exit 1; }
	@# The backup image names no user (meridian restore builds its own pod on
	@# it and runs it as root); the chart gives the backup's pod its user,
	@# backup.runAsUser (the conductor's), and on backup.path none at all, root
	@# by the image as before, with no pin the restricted lists would hold.
	@! grep -q '^USER' deploy/backup/Dockerfile \
		|| { echo "chart-check FAILED: the backup image names a USER, and meridian restore's pod, built on it, runs as root" >&2; exit 1; }
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set backup.recipient=age1check"; \
	pod() { $(HELM_TEMPLATE) check deploy/chart $$base "$$@" --show-only templates/backup.yaml 2>&1 \
		| awk '/^          securityContext:$$/ { f = 1; next } f && !/^            / { exit } f'; }; \
	claimed="$$(pod --set backup.existingClaim=c)"; \
	echo "$$claimed" | grep -qx '            runAsUser: 10001' \
		|| { echo "chart-check FAILED: off backup.path the backup's pod does not run as backup.runAsUser (10001): $$claimed" >&2; exit 1; }; \
	onpath="$$(pod --set backup.path=/b --set backup.walArchive.enabled=true)"; \
	[ -n "$$onpath" ] && ! echo "$$onpath" | grep -qE 'runAsUser|runAsNonRoot' \
		|| { echo "chart-check FAILED: on backup.path the backup's pod names a user, where it runs as root by its image: $$onpath" >&2; exit 1; }; \
	archived="$$($(HELM_TEMPLATE) check deploy/chart $$base --set backup.path=/b --set backup.walArchive.enabled=true \
		--show-only templates/database.yaml 2>&1)"; \
	echo "$$archived" | awk '/^      securityContext:$$/ { f = 1; next } f && !/^        / { exit } f' | grep -qE 'runAsUser|runAsNonRoot' \
		&& { echo "chart-check FAILED: with the WAL archive on backup.path the database's pod names a user, where its archive runs as root by its image" >&2; exit 1; }; \
	echo "$$archived" | grep -qx '            runAsUser: 70' \
		|| { echo "chart-check FAILED: with the WAL archive on backup.path the database's container does not name its own user (70)" >&2; exit 1; }
	@# Each database start the chart renders -- Patroni's, the lone server's
	@# under internal TLS (in postgres:16-alpine, and in the Patroni image where it
	@# archives), the WAL archive's beside either and the backup's archive step --
	@# run in its image as its pod's user (database.runAsUser, 70) with its
	@# container's capabilities, its volumes laid out as the kubelet lays them out
	@# (tools/chart_starts.py): what a start makes is on a volume its pod mounts,
	@# never in the image's /run, which is root's; and each key it copies there
	@# is in a directory of its own that no group or other user opens, never on
	@# the volume's own root, its group's (--private-keys). Red with the TLS
	@# copy's volume moved away. And root kept where asked: with a component's
	@# runAsUser 0, or podSecurityContext's, each of its pods runs as root as the
	@# published chart ran it, and its starts step down as root.
	@$(PY) tools/chart_starts.py --self-test >/dev/null || { $(PY) tools/chart_starts.py --self-test; exit 1; }
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set tls.internal.enabled=true"; \
	archive="--set backup.recipient=age1check --set backup.existingClaim=c --set backup.walArchive.enabled=true"; \
	ha="$$archive --set resilience.profile=ha --set key.existingSecret=k --set key.generate=false"; \
	path="--set backup.recipient=age1check --set backup.path=/b --set backup.walArchive.enabled=true"; \
	renders() { for extra in "$$@"; do $(HELM_TEMPLATE) check deploy/chart $$base $$extra || return 1; \
		printf -- '---\n# chart-check: a render ends\n'; done; }; \
	all="$$(renders "" "$$archive" "$$ha" "--set database.runAsUser=0" "$$archive --set database.runAsUser=0" \
		"$$ha --set database.runAsUser=0" "$$ha --set podSecurityContext.runAsUser=0" "$$path")" \
		|| { echo "chart-check FAILED: the database starts' renders did not render" >&2; exit 1; }; \
	echo "$$all" | $(PY) tools/chart_starts.py --expect database.sh --expect archive.sh --expect archive-backup.sh \
		--expect database-offline.sh --expect entrypoint --private-keys >/dev/null \
		|| { echo "chart-check FAILED: a database start stopped before its mark as its pod's user (above)" >&2; exit 1; }; \
	echo "$$all" | sed 's|mountPath: /run/meridian-tls$$|mountPath: /run/elsewhere|' | $(PY) tools/chart_starts.py >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: the starts ran to their marks with the TLS copy's volume moved away, so the check proves nothing" >&2; exit 1; }; \
	for kept in "database.runAsUser=database database-offline" "backup.runAsUser=backup" "conductor.runAsUser=conductor key" \
		"broker.runAsUser=broker" "registry.runAsUser=registry" \
		"podSecurityContext.runAsUser=database database-offline backup conductor key broker registry"; do \
		pods=""; for pod in $${kept#*=}; do pods="$$pods --root-kept $$pod"; done; \
		renders "$$archive --set $${kept%%=*}=0" | $(PY) tools/chart_starts.py $$pods >/dev/null \
			|| { echo "chart-check FAILED: with $${kept%%=*} 0 a pod did not run as root as the published chart ran it (above)" >&2; exit 1; }; \
	done; \
	renders "$$ha --set podSecurityContext.runAsUser=0" | $(PY) tools/chart_starts.py --root-kept broker-jetstream >/dev/null \
		|| { echo "chart-check FAILED: with podSecurityContext.runAsUser 0 the ha broker did not run as root as the published chart ran it (above)" >&2; exit 1; }
	@# Telemetry, off until the admin sets it (the observability spec; the PO's
	@# U-1 line, 2026-12-07). With nothing set no component or job is told an
	@# OTLP endpoint or a /metrics port and no `metrics` port is rendered: what
	@# the desktop runs. With both set every long-running component renders a
	@# `metrics` port and is told it, the sidecars too, and every job is told
	@# the endpoint and never a port (a job that exits can't be scraped). No
	@# Service or Ingress names the port in either; a port the dashboard's
	@# `http`, the sidecar's front door or plugin address, or the broker's pod
	@# already uses refuses to render. Each judgement is red on a render with
	@# its fault planted.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--set sidecars[0].instanceId=edge-1 --set sidecars[0].roles={custody} --set sidecars[0].plugin.image=x/edge:1 \
		--set ingress.enabled=true --set ingress.host=meridian.check --set ingress.plainHttp=true"; \
	on="--set observability.prometheus.port=9464 --set observability.otlp.endpoint=http://collector:4318"; \
	off="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>&1)" \
		|| { echo "chart-check FAILED: the telemetry check's render with nothing set did not render: $$off" >&2; exit 1; }; \
	set="$$($(HELM_TEMPLATE) check deploy/chart $$base $$on 2>&1)" \
		|| { echo "chart-check FAILED: the telemetry check's render with a port and an endpoint did not render: $$set" >&2; exit 1; }; \
	unset_judge='^[[:space:]]+- name: (metrics|MERIDIAN_METRICS_PORT|OTEL_EXPORTER_OTLP_ENDPOINT)$$'; \
	wired_judge='function judge() { \
			if (k !~ /^(Deployment|StatefulSet|Job|CronJob)$$/ || !ours) return; \
			if (k ~ /Job$$/ && (port || env)) { print "  " k " " n ": a job, rendering a /metrics port"; bad = 1 } \
			if (k !~ /Job$$/ && !(port && env)) { print "  " k " " n ": a long-running component with no /metrics port"; bad = 1 } \
			if (!otlp) { print "  " k " " n ": not told the OTLP endpoint"; bad = 1 } } \
		/^---/ { judge(); k = ""; n = ""; ours = port = env = otlp = 0 } \
		/^kind: / { k = $$2 } \
		/^  name: / && n == "" { n = $$2 } \
		/- name: RUST_LOG$$/ { ours = 1 } \
		/- name: metrics$$/ { port = 1 } \
		/- name: MERIDIAN_METRICS_PORT$$/ { env = 1 } \
		/- name: OTEL_EXPORTER_OTLP_ENDPOINT$$/ { otlp = 1 } \
		END { judge(); exit bad }'; \
	routed_judge='/^---/ { k = "" } /^kind: / { k = $$2 } \
		(k == "Service" || k == "Ingress") && /metrics|9464/ { print "  " k ": " $$0; bad = 1 } END { exit bad }'; \
	found="$$(echo "$$off" | grep -nE "$$unset_judge")"; \
	[ -z "$$found" ] || { echo "chart-check FAILED: with nothing set, the chart still renders telemetry:" >&2; echo "$$found" >&2; exit 1; }; \
	echo "$$set" | awk "$$wired_judge" >&2 \
		|| { echo "chart-check FAILED: with a port and an endpoint set, the chart wires them wrongly (above)" >&2; exit 1; }; \
	echo "$$set" | grep -q "^kind: Ingress$$" \
		|| { echo "chart-check FAILED: the telemetry check rendered no Ingress, so its Ingress judgement proves nothing" >&2; exit 1; }; \
	echo "$$set" | awk "$$routed_judge" >&2 \
		|| { echo "chart-check FAILED: a Service or Ingress names the /metrics port (above)" >&2; exit 1; }; \
	echo "$$off" | awk '1; /- name: RUST_LOG$$/ && !p { print "            - name: MERIDIAN_METRICS_PORT"; p = 1 }' | grep -qE "$$unset_judge" \
		|| { echo "chart-check FAILED: the unset judgement passed a render with a port planted, so it proves nothing" >&2; exit 1; }; \
	echo "$$set" | awk '/- name: metrics$$/ && !p { p = 1; getline; next } 1' | awk "$$wired_judge" >/dev/null \
		&& { echo "chart-check FAILED: the wiring judgement passed a render with a component's port taken out, so it proves nothing" >&2; exit 1; }; \
	echo "$$set" | awk '/^kind: Job$$/ { j = 1 } /^---/ { j = 0 } 1; j && /- name: RUST_LOG$$/ { print "            - name: MERIDIAN_METRICS_PORT" }' \
		| awk "$$wired_judge" >/dev/null \
		&& { echo "chart-check FAILED: the wiring judgement passed a job with a /metrics port planted, so it proves nothing" >&2; exit 1; }; \
	printf '%s\n---\nkind: Service\nspec:\n  ports:\n    - name: metrics\n      port: 9464\n' "$$set" | awk "$$routed_judge" >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: the Service judgement passed a Service naming the port, so it proves nothing" >&2; exit 1; }; \
	for taken in 8080 9292 9191 4222; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set observability.prometheus.port=$$taken >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: /metrics on port $$taken, which a component's pod already uses, rendered" >&2; exit 1; }; \
	done; true
	@$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check \
		--set key.generate=true --set database.existingSecret=d --set broker.existingSecret=b 2>/dev/null \
		| grep -q "PersistentVolumeClaim" \
		|| { echo "chart-check FAILED: key.generate renders no volume for the key" >&2; exit 1; }
	@if $(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set key.generate=true 2>/dev/null | grep -q "PersistentVolumeClaim"; then \
		echo "chart-check FAILED: a deployment that was given a key made a second one anyway" >&2; \
		echo "  generating is the default, and a named secret is what an administrator chose" >&2; exit 1; \
	fi
	@if ! $(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check \
		--set database.existingSecret=d --set broker.existingSecret=b >/dev/null 2>&1; then \
		echo "chart-check FAILED: an install that named only its deployment did not render" >&2; \
		echo "  a first install supplies what the platform gave it and nothing else" >&2; exit 1; \
	fi
	@for component in street instrument conductor; do \
		$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null \
			| grep -q "meridian-$$component\"\]" \
			|| { echo "chart-check FAILED: nothing starts meridian-$$component" >&2; exit 1; }; \
	done
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null)"; \
	for component in street instrument conductor; do \
		count="$$(echo "$$rendered" | awk '/^kind: Deployment$$/{d=1} d&&/^  name: /{print $$2; d=0}' \
			| grep -c "^check-meridian-runtime-$$component$$")"; \
		[ "$$count" = "1" ] \
			|| { echo "chart-check FAILED: $$component is not a Deployment of its own ($$count found)" >&2; \
			     echo "  one workload means none can be upgraded without the others" >&2; exit 1; }; \
	done
	@# decisions/011. The key authenticates as the whole deployment, so exactly
	@# one component may mount it. A second holder is a second thing that can
	@# speak for the customer, and the last one appeared by accident.
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null \
		| awk '/^kind: Deployment/{c=""} /meridian.dev\/component:/{c=$$2} /key.pem/{print c}' \
		| sort -u | grep -qx "conductor" \
		|| { echo "chart-check FAILED: the key is mounted by something that is not the conductor" >&2; exit 1; }
	@test "$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null \
		| awk '/^kind: Deployment/{c=""} /meridian.dev\/component:/{c=$$2} /key.pem/{print c}' \
		| sort -u | wc -l | tr -d ' ')" = "1" \
		|| { echo "chart-check FAILED: more than one component mounts the deployment key" >&2; exit 1; }
	@# Requirement 35 as amended 2026-09-28. The key secret plugin settings
	@# are sealed with opens every one of them, so the conductor, which
	@# delivers them, is the one workload that mounts it. The chart makes its
	@# Secret empty and keeps it, and a Job fills it once: a key drawn by a
	@# template would sit in the release's own record.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) $(PLUGIN_VALUES) 2>/dev/null)"; \
	holders="$$(echo "$$rendered" | awk '/^---/{n=""} /^  name: / && n==""{n=$$2} /secretName: check-meridian-runtime-settings-key$$/{print n}' | sort -u)"; \
	[ "$$holders" = "check-meridian-runtime-conductor" ] \
		|| { echo "chart-check FAILED: the settings key is mounted by: $$holders; only the conductor mounts it" >&2; exit 1; }; \
	echo "$$rendered" | awk '/^---/{f=0} /^kind: Secret$$/{s=1} /^---/{s=0} s&&/^  name: check-meridian-runtime-settings-key$$/{f=1} f&&/^data:/{print "has data"}' | grep -q . \
		&& { echo "chart-check FAILED: a fresh install renders a settings key; the Job makes it, in the cluster" >&2; exit 1; }; \
	echo "$$rendered" | grep -q '"meridian-conductor", "settings-key"' \
		|| { echo "chart-check FAILED: nothing makes the settings key" >&2; exit 1; }; \
	echo "$$rendered" | awk '/^---/{s=0;f=0} /^kind: Secret$$/{s=1} s&&/^  name: check-meridian-runtime-settings-key$$/{f=1} f&&/helm.sh\/resource-policy: keep/{print; exit}' | grep -q . \
		|| { echo "chart-check FAILED: the settings key's Secret is not kept when the release goes" >&2; exit 1; }
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) \
		--set 'sidecars[0].instanceId=check-1' --set 'sidecars[0].roles={custody}' 2>/dev/null \
		| grep -q "sidecar-check-1" \
		|| { echo "chart-check FAILED: a configured plugin gets no sidecar" >&2; exit 1; }
	@# A plugin joins its sidecar's pod, and the seam between the two
	@# containers is the boundary: the plugin gets the sidecar's address and
	@# nothing that would let it speak on the bus as itself. Each check reads
	@# only the plugin container's block, so a credential correctly held by the
	@# sidecar beside it cannot satisfy or fail it.
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) $(PLUGIN_VALUES) --show-only templates/sidecar.yaml 2>/dev/null \
		| grep -q "^        - name: plugin$$" \
		|| { echo "chart-check FAILED: a sidecar given a plugin renders no plugin container" >&2; exit 1; }
	@for forbidden in MERIDIAN_BROKER_URL MERIDIAN_PLUGIN_ROLES MERIDIAN_PLUGIN_TAGS "name: grants"; do \
		if $(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) $(PLUGIN_VALUES) --show-only templates/sidecar.yaml 2>/dev/null \
			| awk '/^        - name: plugin$$/{p=1;next} p&&/^        - name: /{p=0} p&&/^      [a-z]/{p=0} p' \
			| grep -q "$$forbidden"; then \
			echo "chart-check FAILED: the plugin container is given $$forbidden" >&2; \
			echo "  the sidecar holds that so the plugin does not; containers share a network, not a filesystem" >&2; exit 1; \
		fi; \
	done
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) $(PLUGIN_VALUES) --show-only templates/sidecar.yaml 2>/dev/null \
		| awk '/^        - name: plugin$$/{p=1;next} p&&/^        - name: /{p=0} p&&/^      [a-z]/{p=0} p' \
		| grep -q "MERIDIAN_SIDECAR_ADDRESS" \
		|| { echo "chart-check FAILED: the plugin container is not told where its sidecar is" >&2; exit 1; }
	@for secret in b k; do \
		if $(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) $(PLUGIN_VALUES) \
			--set "sidecars[0].plugin.existingSecret=$$secret" >/dev/null 2>&1; then \
			echo "chart-check FAILED: a plugin was allowed to read secret $$secret" >&2; \
			echo "  the broker's and the key's secrets must never reach a plugin through envFrom" >&2; exit 1; \
		fi; \
	done
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) \
		--set 'sidecars[0].instanceId=check-1' --set 'sidecars[0].roles={custody}' \
		--show-only templates/sidecar.yaml 2>/dev/null | grep -q "^        - name: plugin$$" \
		&& { echo "chart-check FAILED: a sidecar with no plugin rendered a plugin container" >&2; exit 1; } || true
	@bundled="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=D --set key.existingSecret=k 2>/dev/null)"; \
	echo "$$bundled" | grep -q 'meridian.dev/component: broker' \
		|| { echo "chart-check FAILED: with no broker secret the chart brings no broker, so an install still needs one written by hand" >&2; exit 1; }; \
	echo "$$bundled" | grep -q 'meridian-broker-config' \
		|| { echo "chart-check FAILED: the bundled broker does not generate its permissions from the contract" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null | grep -q 'meridian.dev/component: broker' \
		&& { echo "chart-check FAILED: a deployment with its own broker got one from the chart as well" >&2; exit 1; }; true
	@# Step 3d (decided 2026-11-14): the broker is ready only when its own full
	@# health check says so -- routes, and with JetStream its place in the
	@# metadata group -- read on its loopback by its startup and readiness
	@# probes, alone and as three; and each server's name resolves before it
	@# is ready, so no server waits on another's readiness to start. With
	@# JetStream, ready also asks that the server is one of the metadata
	@# group's peers by its own /raftz, which /healthz does not (CI
	@# 43539633884, 43955282180); without, there is no group to ask. Its
	@# liveness probe asks the same, over a long bound (CI 44556229125: a
	@# server that passed its start once then failed every check for over
	@# 30 minutes, never restarted, as no probe could restart it): a server
	@# that stays unhealthy past 300 s is started again, as itself, on its
	@# own volume.
	@for profile in tolerant ha; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=D --set key.existingSecret=k \
			--set resilience.profile=$$profile --show-only templates/broker.yaml 2>/dev/null)"; \
		live="$$(echo "$$said" | awk '$$0 == "          livenessProbe:" { on = 1; print; next } on && /^          [^ ]/ { on = 0 } on')"; \
		[ -n "$$live" ] \
			|| { echo "chart-check FAILED: the broker has no liveness probe, so a server that stays unhealthy is never started again ($$profile; CI 44556229125)" >&2; exit 1; }; \
		echo "$$live" | grep -q "GET /healthz HTTP/1.0" \
			|| { echo "chart-check FAILED: the broker's liveness probe is not its full /healthz ($$profile)" >&2; exit 1; }; \
		period=$$(echo "$$live" | sed -nE 's/^ +periodSeconds: ([0-9]+)$$/\1/p'); \
		failures=$$(echo "$$live" | sed -nE 's/^ +failureThreshold: ([0-9]+)$$/\1/p'); \
		[ -n "$$period" ] && [ -n "$$failures" ] && [ $$((period * failures)) -eq 300 ] \
			|| { echo "chart-check FAILED: the broker's liveness bound is $${period:-?} s x $${failures:-?}, not 300 s ($$profile)" >&2; exit 1; }; \
		if [ $$profile = ha ]; then echo "$$live" | grep -q 'GET /raftz?group=_meta_ HTTP/1.0.*-eq [$$][(][(]size - 1[)][)]' \
			|| { echo "chart-check FAILED: the broker's liveness probe does not ask that the server is one of the metadata group's peers (ha)" >&2; exit 1; }; fi; \
		[ "$$(echo "$$said" | grep -c "GET /healthz HTTP/1.0")" -eq 3 ] \
			|| { echo "chart-check FAILED: the broker's startup, readiness and liveness probes are not its full /healthz ($$profile)" >&2; exit 1; }; \
		echo "$$said" | grep -q 'js-enabled-only' \
			&& { echo "chart-check FAILED: the broker's probe reads only that JetStream is on ($$profile)" >&2; exit 1; }; \
		echo "$$said" | grep -q '^  publishNotReadyAddresses: true$$' \
			|| { echo "chart-check FAILED: a broker server's name does not resolve before it is ready ($$profile)" >&2; exit 1; }; \
		echo "$$said" | grep -q '^  podManagementPolicy: Parallel$$' \
			|| { echo "chart-check FAILED: the broker's servers do not start in parallel ($$profile)" >&2; exit 1; }; \
		members=$$(echo "$$said" | grep -c 'GET /raftz?group=_meta_ HTTP/1.0.*-eq [$$][(][(]size - 1[)][)]'); \
		want=0; [ $$profile = ha ] && want=3; \
		[ "$$members" -eq $$want ] \
			|| { echo "chart-check FAILED: $$members of the broker's probes ask that the server is one of JetStream's metadata group's peers, not $$want ($$profile; CI 43539633884)" >&2; exit 1; }; \
	done; true
	@# Contract v20 (the product owner, 2026-10-11): the instrument store holds
	@# a broker credential of its own, made by the bundled broker and read by
	@# its pod, not the runtime's shared one.
	@bundled="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=D --set key.existingSecret=k 2>/dev/null)"; \
	echo "$$bundled" | grep -q '^  instrument-password: ' \
		|| { echo "chart-check FAILED: the bundled broker makes no credential of the instrument store's own" >&2; exit 1; }; \
	echo "$$bundled" | grep -q '^  MERIDIAN_NATS_INSTRUMENT: ' \
		|| { echo "chart-check FAILED: the bundled broker reads no password for the instrument store" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart --set deployment.id=D --set key.existingSecret=k \
		--show-only templates/instrument.yaml 2>/dev/null | grep -A8 'name: MERIDIAN_BROKER_URL' | grep -q 'key: instrument$$' \
		|| { echo "chart-check FAILED: the instrument store reads the runtime's broker credential, not its own" >&2; exit 1; }
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url=https://meridian.example 2>/dev/null \
		| grep -q '"meridian-dashboard"' \
		|| { echo "chart-check FAILED: the dashboard does not render when enabled" >&2; exit 1; }
	@# An address is what a directory needs, and a deployment nobody has set up
	@# has neither: the wizard asks for both. A second dashboard renders from
	@# step 3b, sessions and sign-ins in flight in its tables, a browser kept
	@# to the copy it reached (the wizard's one session is that copy's).
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url= 2>/dev/null | grep -q '"meridian-dashboard"' \
		|| { echo "chart-check FAILED: a deployment with no address yet renders no dashboard, so nothing serves its wizard" >&2; exit 1; }
	@two="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url=https://meridian.example --set dashboard.replicaCount=2 2>/dev/null)" \
		|| { echo "chart-check FAILED: the dashboard did not render with dashboard.replicaCount=2" >&2; exit 1; }; \
	echo "$$two" | grep -q "sessionAffinity: ClientIP" \
		&& echo "$$two" | grep -q 'traefik.ingress.kubernetes.io/service.sticky.cookie: "true"' \
		|| { echo "chart-check FAILED: two dashboards do not keep a browser to the copy it reached" >&2; exit 1; }
	@# The client id the dashboard signs people in with is optional, and that
	@# is what makes first run possible: it does not exist until somebody has
	@# been through the wizard, and a required key would leave the dashboard
	@# unable to start and so unable to serve the wizard that fills it.
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url=https://meridian.example 2>/dev/null \
		| awk '/name: MERIDIAN_OIDC_CLIENT_ID/{f=1} f&&/optional: true/{print "optional"; exit}' | grep -q optional \
		|| { echo "chart-check FAILED: the dashboard cannot start without a client id, and the wizard that makes one is what it would be serving" >&2; exit 1; }
	@# And the firm's LDAP, on the branch where the dashboard binds it itself.
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url=https://meridian.example 2>/dev/null \
		| awk '/name: MERIDIAN_LDAP_SERVERS/{f=1} f&&/optional: true/{print "optional"; exit}' | grep -q optional \
		|| { echo "chart-check FAILED: the dashboard cannot start without a directory, and first run is what configures one" >&2; exit 1; }
	@role="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url=https://meridian.example 2>/dev/null \
		| awk '/^kind: Role$$/{r=1} r; /^---/{r=0}' \
		| sed -n '/name: check-meridian-runtime-first-run/,/^---/p')"; \
	echo "$$role" | grep -qE 'verbs:.*(create|\*)' \
		&& { echo "chart-check FAILED: first run may create a resource. RBAC cannot narrow create to a name, so a Job that may create Secrets may create any" >&2; exit 1; }; \
	echo "$$role" | grep -q 'resources: \["rolebindings"\]' \
		|| { echo "chart-check FAILED: first run cannot delete its own binding, so it never gives up its rights" >&2; exit 1; }; \
	echo "$$role" | grep -c 'resourceNames:' | grep -qv '^0$$' \
		|| { echo "chart-check FAILED: a first-run rule names no resource" >&2; exit 1; }; true
	@# The address is the wizard's to learn, so the chart renders without one
	@# and the dashboard reads what first run wrote.
	@without="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set dashboard.enabled=true \
		--set dashboard.url= 2>/dev/null)"; \
	echo "$$without" | grep -q 'key: issuer' \
		|| { echo "chart-check FAILED: the dashboard does not read the issuer first run wrote" >&2; exit 1; }; \
	echo "$$without" | grep -q 'key: dashboard-url' \
		|| { echo "chart-check FAILED: the dashboard does not read the address first run wrote" >&2; exit 1; }; true
	@# The front door (decisions/014, 021). Each sidecar's HTTP port admits the
	@# dashboard's pods and nothing else, the dashboard's private key is
	@# mounted by the dashboard alone, and the Job that makes it may create
	@# nothing and gives its rights up.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--set 'sidecars[0].instanceId=check-1' 2>/dev/null)"; \
	doc() { echo "$$rendered" | awk -v k="kind: $$1" -v n="  name: $$2" \
		'function f(){ if (a && b) printf "%s", d; d=""; a=0; b=0 } /^---/{f(); next} {d=d $$0 "\n"} $$0==k{a=1} $$0==n{b=1} END{f()}'; }; \
	policy="$$(doc NetworkPolicy check-meridian-runtime-sidecars)"; \
	[ -n "$$policy" ] || { echo "chart-check FAILED: a sidecar's front door has no NetworkPolicy, so any pod can reach it" >&2; exit 1; }; \
	[ "$$(echo "$$policy" | grep -c -- '- podSelector:')" = 1 ] && echo "$$policy" | grep -q 'meridian.dev/component: dashboard' \
		&& ! echo "$$policy" | grep -q 'namespaceSelector\|ipBlock' \
		|| { echo "chart-check FAILED: a sidecar's front door admits something besides the dashboard's pods:" >&2; echo "$$policy" >&2; exit 1; }; \
	role="$$(doc Role check-meridian-runtime-dashboard-key)"; \
	[ -n "$$role" ] || { echo "chart-check FAILED: found no Role for the dashboard's key Job, so the checks below would prove nothing" >&2; exit 1; }; \
	echo "$$role" | grep -q '"create"' \
		&& { echo "chart-check FAILED: the dashboard's key Job may create a resource; RBAC cannot narrow create to a name" >&2; exit 1; }; \
	[ "$$(echo "$$role" | grep -c 'resourceNames:')" = 4 ] \
		|| { echo "chart-check FAILED: a rule of the dashboard's key Job names no resource" >&2; exit 1; }; \
	[ "$$(echo "$$rendered" | grep -c 'secretName: check-meridian-runtime-dashboard-signing')" = 1 ] \
		|| { echo "chart-check FAILED: the dashboard's private key is mounted somewhere besides the dashboard" >&2; exit 1; }; \
	echo "$$rendered" | grep -q 'MERIDIAN_DASHBOARD_KEYS_DIR' \
		|| { echo "chart-check FAILED: a sidecar is not given the dashboard's public keys" >&2; exit 1; }; \
	broker="$$(doc Role check-meridian-runtime-broker)"; \
	[ -n "$$broker" ] && ! echo "$$broker" | grep -q '"create"\|"delete"\|"update"' \
		&& [ "$$(echo "$$broker" | grep -A1 'resources: \["secrets"\]' | grep -c 'resourceNames: \["check-meridian-runtime-broker-launched"\]')" = 1 ] \
		|| { echo "chart-check FAILED: the broker's process may do more than read Deployments and write its launched plugins' credentials:" >&2; echo "$$broker" >&2; exit 1; }; \
	launcher="$$(doc Role check-meridian-runtime-launcher)"; \
	[ -n "$$launcher" ] && [ "$$(echo "$$launcher" | grep -c 'resources:')" = 2 ] \
		&& echo "$$launcher" | grep -q 'resources: \["deployments"\]' \
		&& echo "$$launcher" | grep -A1 'resources: \["persistentvolumeclaims"\]' | grep -q 'verbs: \["create", "get", "update"\]$$' \
		|| { echo "chart-check FAILED: the launcher may touch something besides Deployments (decisions/019) and make, read and mark edge plugins' storage, never delete it (decisions/028):" >&2; echo "$$launcher" >&2; exit 1; }; \
	template="$$(doc ConfigMap check-meridian-runtime-launcher-template)"; \
	echo "$$template" | grep -q 'meridian.dev/launched' && echo "$$template" | grep -q 'check-meridian-runtime-broker-launched' \
		|| { echo "chart-check FAILED: the launcher's template does not mark its workloads, or takes their credential from anywhere but the launched plugins' Secret" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>/dev/null | grep -q '^kind: ValidatingAdmissionPolicyBinding$$' \
		|| { echo "chart-check FAILED: on a cluster with ValidatingAdmissionPolicy, nothing holds the launcher to its own Deployments" >&2; exit 1; }; \
	doc Deployment check-meridian-runtime-sidecar-check-1 | grep -q '^    type: Recreate$$' \
		|| { echo "chart-check FAILED: a plugin's Deployment rolls, so two copies of one instance would run under one name" >&2; exit 1; }; \
	echo "$$policy" | grep -q 'meridian.dev/component: sidecar' \
		|| { echo "chart-check FAILED: the plugins' NetworkPolicy does not select every sidecar by its component" >&2; exit 1; }; \
	echo "$$rendered" | grep -q '^      subdomain: check-meridian-runtime-sidecars$$' \
		|| { echo "chart-check FAILED: a sidecar pod is not named under the plugins' one Service, so the dashboard cannot reach it" >&2; exit 1; }; \
	[ "$$(echo "$$rendered" | grep -c '^kind: NetworkPolicy$$')" = "$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null | grep -c '^kind: NetworkPolicy$$')" ] \
		|| { echo "chart-check FAILED: a plugin brought its own NetworkPolicy; every plugin shares one, so the launcher never makes one" >&2; exit 1; }
	@# The one exception is the upgrade preflight (H1, ruling 586), whose
	@# purpose is to stop an upgrade: before an upgrade only, never on an
	@# install, and finishing at once where no database is configured yet.
	@$(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) 2>/dev/null \
		| awk '/^kind: Job$$/{j=1} j&&/^  name: .*-preflight$$/{j=0} j&&/helm.sh\/hook/{print} /^---/{j=0}' | grep -q 'pre-install\|pre-upgrade\|post-install' \
		&& { echo "chart-check FAILED: a Job runs as a Helm hook. A hook must finish before the dashboard exists, and on a fresh install the wizard is what configures the database it would wait for" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null \
		| awk '/^---/{p=0} /^  name: check-meridian-runtime-preflight$$/{p=1} p&&/"helm.sh\/hook":/{print}' \
		| grep -qx '    "helm.sh/hook": pre-upgrade' \
		|| { echo "chart-check FAILED: the upgrade preflight is not a pre-upgrade hook alone: it must run before every upgrade and never on an install" >&2; exit 1; }; \
	true
	@# And it reaches each database as the components do (CI run
	@# 40423226625, where a new hook pod's first connections were refused):
	@# every URL it reads is one a component's Deployment reads -- the serving
	@# credential, never the migrating one -- and its pod carries every label
	@# the database's NetworkPolicy admits from. Its waiting for a database
	@# that refuses at first is test-store's and the unit tests'.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null)"; \
	sources="$$(echo "$$rendered" | awk '/^---/{kind="";name=""} /^kind: /{kind=$$2} /^  name: /{if(name=="")name=$$2} \
		/- name: MERIDIAN_[A-Z_]*DATABASE_URL$$/{getline;getline;getline;n=$$2;getline;print kind, name, n "/" $$2}')"; \
	hook="$$(echo "$$sources" | awk '$$2=="check-meridian-runtime-preflight"{print $$3}' | sort -u)"; \
	serving="$$(echo "$$sources" | awk '$$1=="Deployment"{print $$3}' | sort -u)"; \
	{ [ -n "$$hook" ] && [ -n "$$serving" ]; } \
		|| { echo "chart-check FAILED: found no database URL the preflight or a component reads, so the check below would prove nothing" >&2; exit 1; }; \
	for source in $$hook; do echo "$$serving" | grep -qxF "$$source" \
		|| { echo "chart-check FAILED: the upgrade preflight reads $$source, which no component reads: it reaches each database on the serving credential the components use" >&2; exit 1; }; \
	done; \
	admitted="$$(echo "$$rendered" | awk '/^---/{k="";n=""} /^kind: /{k=$$2} /^  name: /{if(n=="")n=$$2} \
		k=="NetworkPolicy" && n=="check-meridian-runtime-database" && /^              [^ ].*: /')"; \
	[ -n "$$admitted" ] || { echo "chart-check FAILED: found no labels the database's NetworkPolicy admits from, so the check below would prove nothing" >&2; exit 1; }; \
	pod="$$(echo "$$rendered" | awk '/^---/{p=0} /^  name: check-meridian-runtime-preflight$$/{p=1} p && /^        [^ ].*: /')"; \
	echo "$$admitted" | while read -r label; do echo "$$pod" | sed 's/^ *//' | grep -qxF "$$label" \
		|| { echo "chart-check FAILED: the upgrade preflight's pod lacks $$label, so the database's NetworkPolicy refuses it" >&2; exit 1; }; \
	done
	@# Upgrades leave nothing behind to pile up (task kernel/upgrading-a-
	@# deployment-in-place): four upgrades of one deployment left 26 old
	@# ReplicaSets and Jobs from earlier revisions. Every Deployment keeps three
	@# old ReplicaSets rather than Kubernetes' ten. Every Job goes once it is
	@# done: a hook when it succeeds, any other by carrying its revision in its
	@# name, so the next upgrade removes it, and by a TTL, for the Jobs of an
	@# upgrade that failed, which no later one removes. Rendered with a plugin,
	@# so every Deployment and Job the chart has is in it.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check \
		--set 'sidecars[0].instanceId=check-1' 2>/dev/null)"; \
	[ "$$(echo "$$rendered" | grep -cE '^kind: (Deployment|Job)$$')" -ge 12 ] \
		|| { echo "chart-check FAILED: the render has fewer Deployments and Jobs than the chart makes, so the check below would prove little" >&2; exit 1; }; \
	left="$$(echo "$$rendered" | awk ' \
		function judge() { \
			if (kind == "Deployment" && !limit) print "  the Deployment " name " keeps ten old ReplicaSets; give it revisionHistoryLimit: 3"; \
			if (kind == "Job" && hook && !succeeded) print "  the hook Job " name " stays after it succeeds; give it hook-delete-policy hook-succeeded"; \
			if (kind == "Job" && !hook && name !~ /-1$$/) print "  the Job " name " is not named by its revision, so no upgrade removes it"; \
			if (kind == "Job" && !hook && !ttl) print "  the Job " name " has no ttlSecondsAfterFinished, so one a failed upgrade left stays for good"; \
			kind = ""; name = ""; limit = 0; hook = 0; succeeded = 0; ttl = 0 \
		} \
		/^---/ { judge(); next } \
		/^kind: / { kind = $$2 } \
		/^  name: / && name == "" { name = $$2 } \
		/^  revisionHistoryLimit: 3$$/ { limit = 1 } \
		/helm.sh\/hook"?:/ { hook = 1 } \
		/helm.sh\/hook-delete-policy"?:.*hook-succeeded/ { succeeded = 1 } \
		/^  ttlSecondsAfterFinished: / { ttl = 1 } \
		END { judge() }')"; \
	[ -z "$$left" ] || { echo "chart-check FAILED: an upgrade would leave these behind:" >&2; echo "$$left" >&2; exit 1; }
	@# A binding a Job deletes when it gives its rights up (decisions/016) is a
	@# hook, never a resource of the release: `helm upgrade --wait` waits for
	@# every resource the release names to exist, and failed on one of these
	@# being gone (task kernel/upgrading-a-deployment-in-place, fault 2). The
	@# former name (-grant) is rendered nowhere: tools/chart_job_grants.py.
	@rendered="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null)"; \
	given_up="$$(echo "$$rendered" | grep -A1 'resources: \["rolebindings"\]' | grep resourceNames | tr -d '[]",' | sed 's/.*resourceNames://' | grep -v -- '-grant$$')"; \
	[ "$$(echo $$given_up | wc -w | tr -d ' ')" -ge 3 ] \
		|| { echo "chart-check FAILED: found fewer bindings given up than the three Jobs that give theirs up, so the check below would prove little" >&2; exit 1; }; \
	for binding in $$given_up; do \
		echo "$$rendered" | awk -v n="$$binding" '/^---/{b=0;m=0} /^kind: RoleBinding$$/{b=1} $$0=="  name: "n{m=1} b&&m&&/helm.sh\/hook"?:.*pre-install,pre-upgrade/{f=1} END{exit !f}' \
			|| { echo "chart-check FAILED: the RoleBinding $$binding is deleted by its Job and is not a pre-install,pre-upgrade hook, so helm upgrade --wait fails on it being gone" >&2; exit 1; }; \
	done
	@# One conductor at a time. A rolling update that surges keeps the old one
	@# answering the bus until the new one is ready, and the new one is not
	@# ready while it waits for its schema: after the wizard's apply the
	@# dashboard read the access records from the old one's first-run store,
	@# which holds nobody, and the administrator the wizard named signed in to
	@# a home page saying nobody administers it (task
	@# kernel/upgrading-a-deployment-in-place). Recreate with a generated key
	@# (the rollouts checked above), else no surge. Server-side apply (Helm
	@# 4) refuses Recreate only over a rolling update Kubernetes filled in; every
	@# chart since 2026-09-29 states its own, which Recreate replaces.
	@$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null \
		| awk '/^---/{d=0;c=0;next} /^kind: Deployment$$/{d=1} d&&$$0=="  name: check-meridian-runtime-conductor"{c=1} c&&/^(      maxSurge: 0|    type: Recreate)$$/{f=1} END{exit !f}' \
		|| { echo "chart-check FAILED: the conductor's Deployment surges, so an old conductor answers beside the new one while it waits for its schema" >&2; exit 1; }
	@# One writer per partition of the book (W9.8): its rollout does not surge
	@# either, so an old book never journals beside the new one.
	@$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null \
		| awk '/^---/{d=0;c=0;next} /^kind: Deployment$$/{d=1} d&&$$0=="  name: check-meridian-runtime-bor"{c=1} c&&/^      maxSurge: 0$$/{f=1} END{exit !f}' \
		|| { echo "chart-check FAILED: the book's Deployment surges, so two of it would write one partition's journal" >&2; exit 1; }
	@# A seat holder with no Lease never surges (tools/chart_no_surge.py). A
	@# writer holding no Lease takes its seat at every start, and one that sees
	@# a later take exits: where its Deployment surged, an upgrade's new pod
	@# took the seat, the old pod restarted and took it back, and the new pod
	@# restarted in turn (CI run 51298530781: the instrument and street stores,
	@# once each). So each of the five seat holders' writers,
	@# each writer group's copy too, told no Lease is Recreate or maxSurge 0:
	@# on both sets of values this target starts from, in each profile, with
	@# each value that shapes a member's Deployment (a standby, writer groups,
	@# readers, the key's source) and on the restricted check's renders. Red
	@# with a surge planted in the defaults' render.
	@$(PY) tools/chart_no_surge.py --self-test >/dev/null || { $(PY) tools/chart_no_surge.py --self-test; exit 1; }
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	secret="--set key.existingSecret=k --set key.generate=false"; \
	render() { made="$$($(HELM_TEMPLATE) check deploy/chart "$$@" 2>&1)" \
		|| { echo "chart-check FAILED: the no-surge check's render ($$*) did not render: $$made" >&2; return 1; }; \
		printf '%s\n---\n# chart-check: a render ends\n' "$$made"; }; \
	plain="$$(render $$base)" || exit 1; \
	all="$$(echo "$$plain" && render $(CHART_VALUES) && render $$base $$secret --set resilience.profile=ha \
			--set lake.readers=1 --set bor.readers=1 --set instrument.readers=1 --set bor.writerGroups=2 --set lake.writerGroups=2 \
		&& render $$base --set bor.writerGroups=2 --set lake.writerGroups=2 --set lake.readers=1 --set bor.readers=1 --set instrument.readers=1 \
		&& render $$base $$secret --set street.standby=1 --set conductor.standby=1 \
		&& render $$base $$secret --set bor.standby=1 --set lake.standby=1 --set instrument.standby=1 \
		&& render $$base --set sidecars[0].instanceId=edge-1 --set sidecars[0].roles={custody} --set sidecars[0].plugin.image=x/edge:1 \
		&& render $$base --set sidecars[0].instanceId=feed-1 --set sidecars[0].roles={data} --set sidecars[0].plugin.image=example/plugin:1 \
			--set sidecars[0].shards=2 --set sidecars[0].standby=true --set pluginStorage.enabled=false \
		&& render $$base --set backup.recipient=age1check --set backup.path=/b --set backup.walArchive.enabled=true \
		&& render $$base --set backup.recipient=age1check --set backup.existingClaim=c --set backup.walArchive.enabled=true)" || exit 1; \
	echo "$$all" | $(PY) tools/chart_no_surge.py --group-copy || { echo "chart-check FAILED: a seat holder with no Lease surges" >&2; exit 1; }; \
	echo "$$plain" | sed 's/^      maxSurge: 0$$/      maxSurge: 1/' | $(PY) tools/chart_no_surge.py 2>/dev/null \
		&& { echo "chart-check FAILED: the no-surge check passed the defaults' render with a surge planted, so it proves nothing" >&2; exit 1; }; true
	@# The Ingress (spec/live-plugin-development, ruling 1): none unless asked
	@# for; asked for, two names to the dashboard's one port, the plugins' a
	@# wildcard below the host; TLS for both; the address offered to the
	@# wizard; and a host that is an address, or none, refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	[ "$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -c '^kind: Ingress$$')" = 0 ] \
		|| { echo "chart-check FAILED: an Ingress is rendered though none was asked for" >&2; exit 1; }; \
	on="$$($(HELM_TEMPLATE) check deploy/chart $$base --set ingress.enabled=true --set ingress.host=meridian.firm.example \
		--set ingress.tls.secretName=dash-tls --set ingress.tls.pluginsSecretName=plugins-tls 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart does not render with its Ingress on" >&2; exit 1; }; \
	ingress="$$(echo "$$on" | awk '/^---/{p=0} /^kind: Ingress$$/{p=1} p')"; \
	echo "$$ingress" | grep -q '^    - host: "meridian.firm.example"$$' \
		&& echo "$$ingress" | grep -q '^    - host: "\*.plugins.meridian.firm.example"$$' \
		&& [ "$$(echo "$$ingress" | grep -c 'name: check-meridian-runtime-dashboard$$')" = 3 ] \
		|| { echo "chart-check FAILED: the Ingress does not route the host and the plugins' wildcard to the dashboard:" >&2; echo "$$ingress" >&2; exit 1; }; \
	echo "$$ingress" | grep -q 'secretName: "dash-tls"' && echo "$$ingress" | grep -q 'secretName: "plugins-tls"' \
		|| { echo "chart-check FAILED: the Ingress's TLS does not cover both names" >&2; exit 1; }; \
	echo "$$ingress" | grep -q 'proxy-body-size: "0"' \
		|| { echo "chart-check FAILED: the Ingress would refuse an upload over nginx-ingress's default megabyte" >&2; exit 1; }; \
	echo "$$on" | grep -A1 'MERIDIAN_DASHBOARD_SUGGESTED_URL' | grep -q '"https://meridian.firm.example"' \
		|| { echo "chart-check FAILED: the wizard is not offered the address the Ingress serves" >&2; exit 1; }; \
	for bad in "--set ingress.host=10.0.0.7" "--set ingress.host="; do \
		! $(HELM_TEMPLATE) check deploy/chart $$base --set ingress.enabled=true --set ingress.tls.secretName=dash-tls $$bad >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: an Ingress rendered with $$bad, where plugin pages cannot have names below it" >&2; exit 1; }; \
	done
	@# HTTPS alone unless plain HTTP is turned on, for testing (task kernel/a-
	@# development-deployment-serves-https, ruling 3): no certificate and no
	@# ingress.plainHttp is refused, saying both; with a certificate, Traefik is
	@# kept to websecure; plain HTTP on is served on every entrypoint, and the
	@# wizard is offered http.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set ingress.enabled=true --set ingress.host=meridian.localhost"; \
	refused="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>&1)"; \
	[ $$? -ne 0 ] && echo "$$refused" | grep -q 'ingress.tls.secretName is empty' && echo "$$refused" | grep -q 'ingress.plainHttp=true' \
		|| { echo "chart-check FAILED: an Ingress with no certificate rendered with plain HTTP off, or was refused without saying how to fix it:" >&2; echo "$$refused" | tail -3 >&2; exit 1; }; \
	served="$$($(HELM_TEMPLATE) check deploy/chart $$base --set ingress.tls.secretName=meridian-tls 2>/dev/null | awk '/^---/{p=0} /^kind: Ingress$$/{p=1} p')"; \
	echo "$$served" | grep -q 'traefik.ingress.kubernetes.io/router.entrypoints: "websecure"' \
		|| { echo "chart-check FAILED: with plain HTTP off, Traefik would serve the Ingress on port 80 too" >&2; exit 1; }; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base --set ingress.plainHttp=true 2>/dev/null)" \
		|| { echo "chart-check FAILED: with ingress.plainHttp on, an Ingress with no certificate does not render" >&2; exit 1; }; \
	! echo "$$plain" | grep -q 'router.entrypoints' \
		|| { echo "chart-check FAILED: with ingress.plainHttp on, Traefik is still kept off port 80" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 'MERIDIAN_DASHBOARD_SUGGESTED_URL' | grep -q '"http://meridian.localhost"' \
		|| { echo "chart-check FAILED: with plain HTTP on and no certificate, the wizard is not offered the http address the Ingress serves" >&2; exit 1; }
	@# Development (spec/live-plugin-development, ruling 2): only when asked.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	! $(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q MERIDIAN_DEVELOPMENT \
		|| { echo "chart-check FAILED: a deployment nobody installed for development is told it is one" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set development=true 2>/dev/null | grep -A1 MERIDIAN_DEVELOPMENT | grep -q '"true"' \
		|| { echo "chart-check FAILED: a deployment installed for development does not tell its dashboard" >&2; exit 1; }
	@# Sessions until sign-out (decisions/015, amended 2026-12-10): off by
	@# default and with development alone; on without development, refused
	@# saying how to fix it; on with it, told to the dashboard.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	! $(HELM_TEMPLATE) check deploy/chart $$base --set development=true 2>/dev/null | grep -q MERIDIAN_SESSIONS_UNTIL_SIGN_OUT \
		|| { echo "chart-check FAILED: a development deployment keeps sessions until sign-out nobody turned on" >&2; exit 1; }; \
	refused="$$($(HELM_TEMPLATE) check deploy/chart $$base --set dashboard.sessionsUntilSignOut=true 2>&1)"; \
	[ $$? -ne 0 ] && echo "$$refused" | grep -q 'dashboard.sessionsUntilSignOut is on and development is not' \
		|| { echo "chart-check FAILED: sessions until sign-out rendered outside development, or were refused without saying how to fix it:" >&2; echo "$$refused" | tail -3 >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set development=true --set dashboard.sessionsUntilSignOut=true 2>/dev/null \
		| grep -A1 MERIDIAN_SESSIONS_UNTIL_SIGN_OUT | grep -q '"true"' \
		|| { echo "chart-check FAILED: a development deployment with sessions until sign-out does not tell its dashboard" >&2; exit 1; }
	@# The live shape (spec/live-plugin-development): the launcher's second
	@# template on a development deployment alone, with the shared folder, the
	@# shared group, the step seeding it group-writable and the dev runner; the
	@# plugin shape unchanged by it.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	! $(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q 'plugin-live.json' \
		|| { echo "chart-check FAILED: a deployment not for development renders the live shape" >&2; exit 1; }; \
	live="$$($(HELM_TEMPLATE) check deploy/chart $$base --set development=true 2>/dev/null | grep '^  plugin-live.json:')"; \
	for said in 'meridian-dev' 'fsGroup' '/plugin/live' 'MERIDIAN_LIVE_DIR' 'meridian.dev/live' 'meridian.dev/launched' 'initContainers' 'g+rwX' 'mindepth'; do \
		echo "$$live" | grep -q "$$said" \
			|| { echo "chart-check FAILED: the live shape does not carry $$said" >&2; exit 1; }; \
	done; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base --set development=true 2>/dev/null | grep '^  plugin.json:')"; \
	! echo "$$plain" | grep -q 'meridian-dev\|/plugin/live\|fsGroup\|initContainers' \
		|| { echo "chart-check FAILED: the plugin shape carries the live shape's parts" >&2; exit 1; }
	@# Backups (task kernel/a-deployment-is-backed-up-and-restored): nothing
	@# until a recipient and a place are both given; a schedule with no
	@# recipient, or nowhere to write, refused, since there is no unencrypted
	@# backup; with both, a CronJob in backup.image, suspended with no schedule,
	@# mounting the settings key and the deployment's key, and the values it
	@# keeps holding no enrolment code; backup.database read as the rule when
	@# empty, as said when true or false, and anything else refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	! $(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q 'meridian.dev/component: backup' \
		|| { echo "chart-check FAILED: a backup renders though no recipient and no place were given" >&2; exit 1; }; \
	refused="$$($(HELM_TEMPLATE) check deploy/chart $$base --set backup.schedule='0 2 * * *' --set backup.path=/b 2>&1)"; \
	[ $$? -ne 0 ] && echo "$$refused" | grep -q 'backup.recipient' \
		|| { echo "chart-check FAILED: a schedule with no recipient rendered, or was refused without naming backup.recipient" >&2; exit 1; }; \
	refused="$$($(HELM_TEMPLATE) check deploy/chart $$base --set backup.schedule='0 2 * * *' --set backup.recipient=age1check 2>&1)"; \
	[ $$? -ne 0 ] && echo "$$refused" | grep -q 'backup.path' \
		|| { echo "chart-check FAILED: a schedule with nowhere to write rendered, or was refused without naming backup.path" >&2; exit 1; }; \
	asked="$$($(HELM_TEMPLATE) check deploy/chart $$base --set backup.recipient=age1check --set backup.path=/b 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart does not render with a recipient and a path" >&2; exit 1; }; \
	job="$$(echo "$$asked" | awk '/^---/{p=0} /^kind: CronJob$$/{p=1} p')"; \
	echo "$$job" | grep -q '^  suspend: true$$' \
		|| { echo "chart-check FAILED: with no schedule the backup's CronJob is not suspended" >&2; exit 1; }; \
	echo "$$job" | grep -q 'image: "ghcr.io/open-meridian/meridian-backup:' \
		|| { echo "chart-check FAILED: the backup does not run in backup.image" >&2; exit 1; }; \
	echo "$$job" | grep -q 'mountPath: /in/secrets/check-meridian-runtime-settings-key$$' \
		&& echo "$$job" | grep -q 'claimName: check-meridian-runtime-key$$' \
		|| { echo "chart-check FAILED: the backup does not read the settings key and the deployment's key" >&2; exit 1; }; \
	echo "$$job" | grep -q 'ttlSecondsAfterFinished: ' \
		|| { echo "chart-check FAILED: the backup's Jobs have no ttlSecondsAfterFinished" >&2; exit 1; }; \
	! echo "$$asked" | awk '/^---/{p=0} /^  name: check-meridian-runtime-backup-values$$/{p=1} p' | grep -q 'ENR-check' \
		|| { echo "chart-check FAILED: the values a backup keeps hold the enrolment code" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set backup.recipient=age1check --set backup.path=/b --set backup.schedule='0 2 * * *' 2>/dev/null \
		| awk '/^---/{p=0} /^kind: CronJob$$/{p=1} p' | grep -q '^  suspend: false$$' \
		|| { echo "chart-check FAILED: with a schedule the backup's CronJob is still suspended" >&2; exit 1; }; \
	for said in "auto:" "true:--set backup.database=true" "false:--set backup.database=false"; do \
		want="$${said%%:*}"; flag="$${said#*:}"; \
		$(HELM_TEMPLATE) check deploy/chart $$base --set backup.recipient=age1check --set backup.path=/b $$flag 2>/dev/null \
			| grep -A1 'name: MERIDIAN_BACKUP_DATABASE$$' | grep -q "value: \"$$want\"" \
			|| { echo "chart-check FAILED: backup.database $${flag:-unset} does not tell the backup $$want" >&2; exit 1; }; \
	done; \
	! $(HELM_TEMPLATE) check deploy/chart $$base --set backup.recipient=age1check --set backup.path=/b --set backup.database=maybe >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: backup.database=maybe rendered; it takes true, false or nothing" >&2; exit 1; }
	@# Contract v25 (W8.10): the platform's keys reach the conductor alone,
	@# as files it verifies against; none, and the registries are not reached.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	keyed="$$($(HELM_TEMPLATE) check deploy/chart $$base --set-string 'registries.platformKeys[0]=-----BEGIN PUBLIC KEY-----' 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart does not render with a platform key" >&2; exit 1; }; \
	echo "$$keyed" | grep -q 'key-0.pem: |' \
		|| { echo "chart-check FAILED: a platform key renders no ConfigMap entry" >&2; exit 1; }; \
	[ "$$(echo "$$keyed" | grep -c 'name: MERIDIAN_PLATFORM_KEYS_DIR')" = 1 ] \
		|| { echo "chart-check FAILED: the platform's keys reach other than the conductor alone" >&2; exit 1; }; \
	! $(HELM_TEMPLATE) check deploy/chart $$base --set-json 'registries.platformKeys=[]' 2>/dev/null | grep -q 'MERIDIAN_PLATFORM_KEYS_DIR\|platform-keys' \
		|| { echo "chart-check FAILED: no platform key still renders the keys' volume or variable" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q 'MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEYM0/p11OyeOPd/Wxgpt0yNiY74kY' \
		|| { echo "chart-check FAILED: the chart's default does not carry the platform's key (v26)" >&2; exit 1; }
	@# Rulings 957, 958: lake.maxConcurrentAnswers reaches the lake, 2 by
	@# default, and a value outside 1 to 8 renders nothing.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for said in "2:" "1:--set lake.maxConcurrentAnswers=1" "8:--set lake.maxConcurrentAnswers=8"; do \
		want="$${said%%:*}"; flag="$${said#*:}"; \
		$(HELM_TEMPLATE) check deploy/chart $$base $$flag 2>/dev/null \
			| grep -A1 'name: MERIDIAN_LAKE_MAX_CONCURRENT_ANSWERS$$' | grep -q "value: \"$$want\"" \
			|| { echo "chart-check FAILED: lake.maxConcurrentAnswers $${flag:-unset} does not tell the lake $$want" >&2; exit 1; }; \
	done; \
	for refused in 0 9 2.5 two; do \
		! $(HELM_TEMPLATE) check deploy/chart $$base --set lake.maxConcurrentAnswers=$$refused >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: lake.maxConcurrentAnswers=$$refused rendered; it takes 1 to 8" >&2; exit 1; }; \
	done
	@# The write-ahead stream's bounds (contract v30, stage E): set under
	@# lake: -- where the templates read them -- each reaches the lake in ha,
	@# 10m and 256MB where unset; a value it does not read renders nothing.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set resilience.profile=ha --set key.generate=false --set key.existingSecret=k"; \
	for said in "MAX_AGE:10m:" "MAX_AGE:30s:--set lake.writeAhead.maxAge=30s" "MAX_BYTES:256MB:" "MAX_BYTES:512MB:--set lake.writeAhead.maxBytes=512MB"; do \
		name="$${said%%:*}"; rest="$${said#*:}"; want="$${rest%%:*}"; flag="$${rest#*:}"; \
		$(HELM_TEMPLATE) check deploy/chart $$base $$flag 2>/dev/null \
			| grep -A1 "name: MERIDIAN_LAKE_WRITE_AHEAD_$$name\$$" | grep -q "value: \"$$want\"" \
			|| { echo "chart-check FAILED: lake.writeAhead $${flag:-unset} does not tell the lake MERIDIAN_LAKE_WRITE_AHEAD_$$name=$$want" >&2; exit 1; }; \
	done; \
	! $(HELM_TEMPLATE) check deploy/chart $$base --set lake.writeAhead.maxAge=ten >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: lake.writeAhead.maxAge=ten rendered; it takes a whole number of s, m or h" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set lake.writeAhead.maxBytes=16MB 2>/dev/null \
		| grep -A1 'name: MERIDIAN_LAKE_WRITE_AHEAD_MAX_BYTES$$' | grep -q 'value: "16MB"' \
		|| { echo "chart-check FAILED: lake.writeAhead.maxBytes=16MB, 16 times the broker's 1MB largest message, does not reach the lake" >&2; exit 1; }; \
	for small in "--set lake.writeAhead.maxBytes=15MB" "--set lake.writeAhead.maxBytes=64MB --set broker.limits.maxPayload=8MB" "--set lake.writeAhead.maxBytes=1GB --set broker.limits.maxPayload=1GB"; do \
		! $(HELM_TEMPLATE) check deploy/chart $$base $$small >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: $$small rendered; the write-ahead stream holds at least 16 of the broker's largest message (broker.limits.maxPayload)" >&2; exit 1; }; \
	done
	@# Ruling 972: lake.mallocMmapThreshold reaches the lake as glibc's
	@# MALLOC_MMAP_THRESHOLD_, 131072 by default, and only a whole number of
	@# bytes above 0 renders.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for said in "131072:" "262144:--set lake.mallocMmapThreshold=262144"; do \
		want="$${said%%:*}"; flag="$${said#*:}"; \
		$(HELM_TEMPLATE) check deploy/chart $$base $$flag 2>/dev/null \
			| grep -A1 'name: MALLOC_MMAP_THRESHOLD_$$' | grep -q "value: \"$$want\"" \
			|| { echo "chart-check FAILED: lake.mallocMmapThreshold $${flag:-unset} does not tell the lake $$want" >&2; exit 1; }; \
	done; \
	for refused in 0 -1 1.5 big; do \
		! $(HELM_TEMPLATE) check deploy/chart $$base --set lake.mallocMmapThreshold=$$refused >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: lake.mallocMmapThreshold=$$refused rendered; it takes a whole number of bytes above 0" >&2; exit 1; }; \
	done
	@# Stage M (W6.40; approved 2026-11-10) and stage D (W6.39; ruled
	@# 2026-11-11): the conductor runs under its own account, whose Role is
	@# exactly get and list on pods and on Leases -- nothing written, no other
	@# resource, no node -- in both profiles.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for profile in "" "--set resilience.profile=ha --set key.existingSecret=k --set key.generate=false"; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile --show-only templates/conductor.yaml 2>/dev/null)"; \
		role="$$(echo "$$said" | awk '/^kind: Role$$/{on=1} on&&/^---/{exit} on')"; \
		echo "$$role" | grep -q 'name: check-meridian-runtime-conductor$$' \
			|| { echo "chart-check FAILED: the conductor has no Role of its own ($${profile:-tolerant})" >&2; exit 1; }; \
		[ "$$(echo "$$role" | grep -c 'resources:')" = 2 ] \
			&& echo "$$role" | grep -A1 'resources: \["pods"\]' | grep -q 'verbs: \["get", "list"\]$$' \
			&& echo "$$role" | grep -B1 'resources: \["leases"\]' | grep -q 'apiGroups: \["coordination.k8s.io"\]' \
			&& echo "$$role" | grep -A1 'resources: \["leases"\]' | grep -q 'verbs: \["get", "list"\]$$' \
			&& [ "$$(echo "$$role" | grep -c 'verbs:')" = 2 ] \
			|| { echo "chart-check FAILED: the conductor's Role is not exactly get and list on pods and Leases ($${profile:-tolerant})" >&2; exit 1; }; \
		echo "$$said" | grep -q 'serviceAccountName: check-meridian-runtime-conductor$$' \
			|| { echo "chart-check FAILED: the conductor does not run under its own account ($${profile:-tolerant})" >&2; exit 1; }; \
	done
	@# T-K (the registry's table L; G7 pass 1, B8): the Roles and bindings
	@# rendered at the defaults are deploy/chart/files/kubernetes-roles.json,
	@# cell for cell both ways, and the ha profile's are the file plus the ha
	@# cells table L does not carry yet, each pinned in
	@# tools/check_kubernetes_rights.py (a known gap for v32.8). F15: a
	@# rendered Role with a verb the table lacks fails -- planted here in the
	@# real render, as well as in the check's own self-test. And each seat
	@# holder is told the record; one told the generation floor is told the
	@# deployment and its account is bound to the floor, and one bound is told
	@# it; the conductor in every profile, no store holding no lease (M2 6.4;
	@# DL 2026-12-21; planted in the self-test).
	@$(PY) tools/check_kubernetes_rights.py --self-test
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>&1)" \
		|| { echo "chart-check FAILED: the defaults did not render: $$plain" >&2; exit 1; }; \
	echo "$$plain" | $(PY) tools/check_kubernetes_rights.py default || exit 1; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.existingSecret=k --set key.generate=false 2>&1)" \
		|| { echo "chart-check FAILED: the ha profile did not render: $$ha" >&2; exit 1; }; \
	echo "$$ha" | $(PY) tools/check_kubernetes_rights.py ha || exit 1; \
	for plant in 's/verbs: \["get", "list"\]$$/verbs: ["get", "list", "delete"]/' 's/verbs: \["get", "patch"\]$$/verbs: ["get"]/'; do \
		echo "$$plain" | sed "$$plant" | $(PY) tools/check_kubernetes_rights.py default 2>/dev/null \
			&& { echo "chart-check FAILED: T-K passed the defaults' render with a verb planted ($$plant), so it proves nothing" >&2; exit 1; }; \
	done; true
	@# A start-up Job's rights are there whenever its Job is
	@# (tools/chart_job_grants.py): made at an install, an upgrade and a
	@# rollback, after the preflight, carrying the release's revision, under a
	@# name chart 0.1.988's Jobs do not delete (CI run 51541545223). At the
	@# defaults and in the ha profile; red with the rollback's hook taken out of
	@# the defaults' render.
	@$(PY) tools/chart_job_grants.py --self-test >/dev/null || { $(PY) tools/chart_job_grants.py --self-test; exit 1; }
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	render() { made="$$($(HELM_TEMPLATE) check deploy/chart "$$@" 2>&1)" \
		|| { echo "chart-check FAILED: the grants check's render ($$*) did not render: $$made" >&2; return 1; }; \
		printf '%s\n---\n# chart-check: a render ends\n' "$$made"; }; \
	plain="$$(render $$base)" || exit 1; \
	ha="$$(render $$base --set resilience.profile=ha --set key.existingSecret=k --set key.generate=false)" || exit 1; \
	printf '%s\n%s\n' "$$plain" "$$ha" | $(PY) tools/chart_job_grants.py \
		|| { echo "chart-check FAILED: a start-up Job can run without its rights" >&2; exit 1; }; \
	echo "$$plain" | sed 's/,pre-rollback$$//' | $(PY) tools/chart_job_grants.py 2>/dev/null \
		&& { echo "chart-check FAILED: the grants check passed the defaults' render with no rollback hook, so it proves nothing" >&2; exit 1; }; true
	@# The generation floor (the restore orchestrator 5.2; M2 6.4): the chart
	@# makes the ConfigMap, kept, and renders no `data`, so an upgrade's
	@# merge -- or Argo CD's -- leaves a floor already written as it stands
	@# (e2e-failover's reconfigure checks it on a live install). Its Role's
	@# cells are T-K's, above.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for profile in tolerant ha; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=$$profile --set key.existingSecret=k --set key.generate=false 2>&1)" \
			|| { echo "chart-check FAILED: the $$profile profile did not render: $$said" >&2; exit 1; }; \
		floor="$$(echo "$$said" | $(PY) -c 'import re, sys; docs = [d for d in re.split(r"^---\s*$$", sys.stdin.read(), flags=re.M) if re.search(r"^kind: ConfigMap$$", d, re.M) and re.search(r"^  name: check-meridian-runtime-generation-floor$$", d, re.M)]; print(docs[0] if len(docs) == 1 else "")')"; \
		[ -n "$$floor" ] || { echo "chart-check FAILED: no one generation floor ConfigMap ($$profile)" >&2; exit 1; }; \
		echo "$$floor" | grep -q '^    helm.sh/resource-policy: keep$$' \
			|| { echo "chart-check FAILED: the generation floor is not kept ($$profile)" >&2; exit 1; }; \
		! echo "$$floor" | grep -qE '^(data|binaryData):' \
			|| { echo "chart-check FAILED: the generation floor renders data, so an upgrade would write over a floor already held ($$profile)" >&2; exit 1; }; \
	done
	@# Stage D (W6.39; approved 2026-11-11) and step 3d (item 34, approved
	@# 2026-11-15): the chart's values the resilience profile reads reach
	@# the conductor and the dashboard -- which offers shards and a standby
	@# pod only where a store runs a standby -- and nothing else, as JSON
	@# resolved by the profile, and carry no secret, credential or address.
	@# Once in each of the two, and twice in the whole render: so in no
	@# third component.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	all="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	[ "$$(echo "$$all" | grep -c 'name: MERIDIAN_RESILIENCE_VALUES$$')" = 2 ] \
		|| { echo "chart-check FAILED: MERIDIAN_RESILIENCE_VALUES is set on something besides the conductor and the dashboard, or on one of them not at all" >&2; exit 1; }; \
	for holder in conductor dashboard; do \
		[ "$$($(HELM_TEMPLATE) check deploy/chart $$base --show-only templates/$$holder.yaml 2>/dev/null \
			| grep -c 'name: MERIDIAN_RESILIENCE_VALUES$$')" = 1 ] \
			|| { echo "chart-check FAILED: the $$holder is not told the chart's values once" >&2; exit 1; }; \
	done; \
	[ "$$($(HELM_TEMPLATE) check deploy/chart $$base --show-only templates/conductor.yaml 2>/dev/null \
		| grep -A1 'name: MERIDIAN_RESILIENCE_VALUES$$' | sed -n 's/^ *value: //p')" \
	  = "$$($(HELM_TEMPLATE) check deploy/chart $$base --show-only templates/dashboard.yaml 2>/dev/null \
		| grep -A1 'name: MERIDIAN_RESILIENCE_VALUES$$' | sed -n 's/^ *value: //p')" ] \
		|| { echo "chart-check FAILED: the dashboard is told other values than the conductor" >&2; exit 1; }; \
	for profile in "" "--set resilience.profile=ha --set key.existingSecret=k --set key.generate=false"; do \
		value="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile --show-only templates/conductor.yaml 2>/dev/null \
			| grep -A1 'name: MERIDIAN_RESILIENCE_VALUES$$' | sed -n 's/^ *value: //p')"; \
		[ -n "$$value" ] || { echo "chart-check FAILED: the conductor is not told the chart's values ($${profile:-tolerant})" >&2; exit 1; }; \
		! echo "$$value" | grep -qiE 'secret|password|token|://|svc\.cluster' \
			|| { echo "chart-check FAILED: the resilience values carry a secret, a credential or an address: $$value" >&2; exit 1; }; \
		want='\\"standby\\":0'; [ -n "$$profile" ] && want='\\"standby\\":1'; \
		echo "$$value" | grep -q "$$want" && echo "$$value" | grep -q 'brought' \
			|| { echo "chart-check FAILED: the resilience values are not the profile's ($${profile:-tolerant}): $$value" >&2; exit 1; }; \
	done
	@# Step 3d, stage G (the resilience spec's sections 6.1, 6.3, 6.7 and 11;
	@# names approved 2026-11-12): lake.writerGroups and bor.writerGroups, 1
	@# by default and nothing changed; above it each group past the first a
	@# writer Deployment of its own, <release>-<store>-group-<g>, its group
	@# and the count in its environment, its own Lease, and with a standby
	@# its standby and PodDisruptionBudget; the resilience values carry the
	@# count; the lake's above 1 with the write-ahead stream on rendered
	@# from stage H, each group's writer with its own Lease; and 0 refused.
	@# Each writer group's member is told the count, and apart from them each
	@# store's migrate container, every database's, which seeds its groups'
	@# seats at it (M2 2.5).
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	one="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$one" | grep -q "MERIDIAN_WRITER_GROUP\|-group-[0-9]" \
		&& { echo "chart-check FAILED: one writer group, the default, renders a writer group's Deployment or environment (step 3d: nothing changes)" >&2; exit 1; }; \
	two="$$($(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=2 --set bor.writerGroups=2 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render at two writer groups for the lake and the book" >&2; exit 1; }; \
	for store in lake bor; do \
		echo "$$two" | grep -q "^  name: check-meridian-runtime-$$store-group-1$$" \
			|| { echo "chart-check FAILED: $$store.writerGroups=2 renders no writer Deployment check-meridian-runtime-$$store-group-1 (step 3d)" >&2; exit 1; }; \
		echo "$$two" | grep -q "^  name: check-meridian-runtime-$$store-group-2$$" \
			&& { echo "chart-check FAILED: $$store.writerGroups=2 renders a third group's Deployment" >&2; exit 1; }; \
		echo "$$two" | grep -q "meridian.dev/component: $$store-group-1$$" \
			|| { echo "chart-check FAILED: $$store's writer group 1 is not labelled $$store-group-1, apart from group 0's members" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$two" | awk '/^# Source: /{job = ($$0 ~ /templates\/migrate-job\.yaml$$/)} !job' \
		| grep -A1 'name: MERIDIAN_WRITER_GROUPS$$' | grep -c 'value: "2"')" = 4 ] \
		|| { echo "chart-check FAILED: each writer group's member of the lake and the book is not told the count, 2 (MERIDIAN_WRITER_GROUPS)" >&2; exit 1; }; \
	migrate="$$($(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=2 --set lake.databases=2 --set bor.partitions=2 --set bor.writerGroups=2 --set bor.databases=2 --show-only templates/migrate-job.yaml 2>/dev/null)" \
		|| { echo "chart-check FAILED: the migrate Job did not render at two writer groups and two databases for the lake and the book" >&2; exit 1; }; \
	for container in bor lake bor-database-1 lake-database-1; do \
		echo "$$migrate" | awk -v c="$$container" '/^        - name: /{mine = ($$3 == c)} mine && /name: MERIDIAN_WRITER_GROUPS$$/{getline; if ($$0 ~ /value: "2"$$/) told = 1} END{exit !told}' \
			|| { echo "chart-check FAILED: the migrate's $$container container is not told the count, 2 (MERIDIAN_WRITER_GROUPS), whose groups' seats it seeds" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$migrate" | awk '/^        - name: /{c = $$3} /name: MERIDIAN_SEED_CHECK$$/{print c}' | tr '\n' ' ')" = "bor-database-1 lake-database-1 " ] \
		|| { echo "chart-check FAILED: each store's last migrate container, and it alone, checks its seats' seed (MERIDIAN_SEED_CHECK; M2 2.5)" >&2; exit 1; }; \
	[ "$$(echo "$$migrate" | awk '/^        - name: /{c = $$3} /name: MERIDIAN_SEED_DATABASE$$/{getline; print c "=" $$2}' | tr '\n' ' ')" = 'bor-database-1="1" lake-database-1="1" ' ] \
		|| { echo "chart-check FAILED: each store's migrate container past its first is not told the database it applies, 1 (MERIDIAN_SEED_DATABASE; M2 2.5: an item is seeded with the database its head is found in)" >&2; exit 1; }; \
	for container in bor lake bor-database-1 lake-database-1; do \
		echo "$$migrate" | awk -v c="$$container" '/^        - name: /{mine = ($$3 == c)} mine && /name: MERIDIAN_(BOR|LAKE)_DATABASES$$/{getline; if ($$0 ~ /value: "2"$$/) told = 1} END{exit !told}' \
			|| { echo "chart-check FAILED: the migrate's $$container container is not told its store's databases, 2 (MERIDIAN_<STORE>_DATABASES), whose unwritten heads its own group's database seeds" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$two" | grep -A1 'name: MERIDIAN_WRITER_GROUP$$' | grep -c 'value: "1"')" = 2 ] \
		|| { echo "chart-check FAILED: the lake's and the book's group-1 writers are not told their group, 1 (MERIDIAN_WRITER_GROUP)" >&2; exit 1; }; \
	[ "$$(echo "$$two" | grep -A1 'name: MERIDIAN_WRITER_GROUP$$' | grep -c 'value: "0"')" = 2 ] \
		|| { echo "chart-check FAILED: the lake's and the book's group-0 writers are not told their group, 0" >&2; exit 1; }; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.existingSecret=k --set key.generate=false --set bor.writerGroups=2 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with the book at two writer groups" >&2; exit 1; }; \
	echo "$$ha" | grep -A1 "name: MERIDIAN_LEASE_NAME" | grep -q 'value: "check-meridian-runtime-bor-group-1"' \
		|| { echo "chart-check FAILED: the book's writer group 1 does not take a Lease of its own, check-meridian-runtime-bor-group-1" >&2; exit 1; }; \
	echo "$$ha" | grep -A2 "kind: PodDisruptionBudget" | grep -q "name: check-meridian-runtime-bor-group-1$$" \
		|| { echo "chart-check FAILED: the book's writer group 1 has no PodDisruptionBudget of its own" >&2; exit 1; }; \
	echo "$$ha" | awk '/^  name: check-meridian-runtime-bor-group-1$$/{f=1} f&&/^  replicas:/{print; exit}' | grep -q "replicas: 2" \
		|| { echo "chart-check FAILED: bor.standby does not count per writer group: group 1 runs no standby beside its writer" >&2; exit 1; }; \
	echo "$$ha" | grep -A1 'name: MERIDIAN_RESILIENCE_VALUES$$' | grep -q '\\"writerGroups\\":2' \
		|| { echo "chart-check FAILED: the resilience values do not carry bor.writerGroups" >&2; exit 1; }; \
	lake_ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.existingSecret=k --set key.generate=false --set lake.writerGroups=2 2>&1)" \
		|| { echo "chart-check FAILED: lake.writerGroups=2 did not render with the write-ahead stream on (stage H: each group reads the stream itself): $$lake_ha" >&2; exit 1; }; \
	echo "$$lake_ha" | grep -A1 "name: MERIDIAN_LEASE_NAME" | grep -q 'value: "check-meridian-runtime-lake-group-1"' \
		|| { echo "chart-check FAILED: the lake's writer group 1 in ha does not take a Lease of its own, check-meridian-runtime-lake-group-1" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set bor.writerGroups=0 >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: bor.writerGroups=0 rendered; a store has one writer group at least" >&2; exit 1; }; true
	@# A store's counts lowered (decided 2026-12-23): refused in ha, and with
	@# several databases in every profile (tools/chart_counts.py).
	@$(PY) tools/chart_counts.py .chart-scratch $(HELM_TEMPLATE)
	@# Each store and the conductor reads its own broker login, no pod reads
	@# the shared one, and the chart sets a password for every user the
	@# broker's configuration names (tools/chart_broker_logins.py).
	@$(PY) tools/chart_broker_logins.py $(HELM_TEMPLATE)
	@# Step 3d, stage B (section 6.3; MERIDIAN_BOR_PARTITIONS ruled
	@# 2026-11-13): bor.partitions, 1 by default, told to every bor member
	@# and the migrate Job, which makes the partitions' head rows; 0 and 65
	@# refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	one="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	[ "$$(echo "$$one" | grep -A1 'name: MERIDIAN_BOR_PARTITIONS$$' | grep -c 'value: "1"')" -ge 2 ] \
		|| { echo "chart-check FAILED: the book and its migrate Job are not told bor.partitions, 1 by default (MERIDIAN_BOR_PARTITIONS)" >&2; exit 1; }; \
	four="$$($(HELM_TEMPLATE) check deploy/chart $$base --set bor.partitions=4 --set bor.writerGroups=2 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render bor.partitions=4" >&2; exit 1; }; \
	[ "$$(echo "$$four" | grep -A1 'name: MERIDIAN_BOR_PARTITIONS$$' | grep -c 'value: "4"')" -ge 3 ] \
		|| { echo "chart-check FAILED: bor.partitions=4 is not told to each writer group's member and the migrate Job" >&2; exit 1; }; \
	for bad in 0 65; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set bor.partitions=$$bad >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: bor.partitions=$$bad rendered; 1 to 64" >&2; exit 1; }; \
	done; true
	@# Step 3d, stage D (section 6.4; lake.databases, bor.databases,
	@# <store>.database.groupSecrets and <release>-<store>-database-<d>
	@# approved 2026-11-12; the variables 2026-11-14): 1 by default and
	@# nothing changed; at 2 with the database this chart brings, each
	@# store's second database, labelled apart from the first, its URLs
	@# beside its passwords, migrated by a container of its own given its
	@# superuser, told to every member of the store and started by first
	@# run, in its own stanza of the WAL archive with its own offline act;
	@# with one somebody else runs, the Secret named, nothing brought; more
	@# databases than writer groups, and missing Secrets, refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	one="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$one" | grep -Eq "database-[1-9][0-9]*$$|_DATABASES$$|DATABASE_URL_[0-9]" \
		&& { echo "chart-check FAILED: one database, the default, renders a database past the first or its environment (step 3d: nothing changes)" >&2; exit 1; }; \
	two="$$($(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=2 --set lake.databases=2 --set bor.partitions=2 --set bor.writerGroups=2 --set bor.databases=2 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render two databases for the lake and the book" >&2; exit 1; }; \
	for store in lake bor; do \
		name="check-meridian-runtime-$$store-database-1"; \
		for kind in StatefulSet Service Secret NetworkPolicy; do \
			echo "$$two" | grep -A2 "^kind: $$kind$$" | grep -q "^  name: $$name$$" \
				|| { echo "chart-check FAILED: $$store.databases=2 renders no $$kind $$name (step 3d)" >&2; exit 1; }; \
		done; \
		echo "$$two" | grep -q "^  name: $$name-passwords$$" \
			|| { echo "chart-check FAILED: $$store's second database keeps no passwords of its own" >&2; exit 1; }; \
		echo "$$two" | grep -q "meridian.dev/component: $$store-database-1$$" \
			|| { echo "chart-check FAILED: $$store's second database is not labelled $$store-database-1, apart from the first" >&2; exit 1; }; \
		STORE=$$(echo $$store | tr a-z A-Z); \
		[ "$$(echo "$$two" | grep -A4 "name: MERIDIAN_$${STORE}_DATABASE_URL_1$$" | grep -c "name: $$name$$")" -ge 2 ] \
			|| { echo "chart-check FAILED: $$store's members are not each told its second database (MERIDIAN_$${STORE}_DATABASE_URL_1)" >&2; exit 1; }; \
		echo "$$two" | grep -q "^        - name: $$store-database-1$$" \
			|| { echo "chart-check FAILED: the migrate Job has no container $$store-database-1 (approved 2026-11-14)" >&2; exit 1; }; \
		echo "$$two" | grep -A1 "name: MERIDIAN_$${STORE}_DATABASES$$" | grep -q 'value: "2"' \
			|| { echo "chart-check FAILED: first run and the members are not told $$store.databases, 2" >&2; exit 1; }; \
	done; \
	arch="$$($(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=2 --set lake.databases=2 --set backup.recipient=age1check --set backup.path=/var/lib/check --set backup.walArchive.enabled=true 2>/dev/null)" \
		|| { echo "chart-check FAILED: two databases did not render with the WAL archive" >&2; exit 1; }; \
	echo "$$arch" | grep -q "archive_command=pgbackrest --stanza=lake-database-1 archive-push" \
		&& echo "$$arch" | grep -q "^ *\[lake-database-1\]$$" \
		&& echo "$$arch" | grep -q "^  name: check-meridian-runtime-lake-database-1-offline$$" \
		&& echo "$$arch" | grep -q "^  name: check-meridian-runtime-lake-database-1-tls$$" \
		|| { echo "chart-check FAILED: the lake's second database does not archive into its own stanza, lake-database-1, with its own certificates and offline act" >&2; exit 1; }; \
	ext="$$($(HELM_TEMPLATE) check deploy/chart $$base --set database.brought.enabled=false --set database.existingSecret=d --set lake.writerGroups=2 --set lake.databases=2 --set 'lake.database.groupSecrets[0]=lake-two' 2>/dev/null)" \
		|| { echo "chart-check FAILED: two databases somebody else runs did not render with their Secret named" >&2; exit 1; }; \
	echo "$$ext" | grep -A4 "name: MERIDIAN_LAKE_DATABASE_URL_1$$" | grep -q 'name: "lake-two"' \
		&& ! echo "$$ext" | grep -q "check-meridian-runtime-lake-database-1" \
		|| { echo "chart-check FAILED: a database somebody else runs is not read from the Secret lake.database.groupSecrets names, or one is brought" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set lake.databases=2 >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: lake.databases=2 rendered with one writer group; at most one database for each" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set database.brought.enabled=false --set database.existingSecret=d --set bor.partitions=2 --set bor.writerGroups=2 --set bor.databases=2 >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: bor.databases=2 rendered on a database somebody else runs with no group Secret named" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set bor.databases=0 >/dev/null 2>&1 \
		&& { echo "chart-check FAILED: bor.databases=0 rendered; one database at least" >&2; exit 1; }; true
	@# Step 3d, stage M (section 6.8; MERIDIAN_MOVES_HOLD_SECONDS approved
	@# 2026-11-14): the book's members told moves.holdSeconds, the hold an
	@# act waits while its account moves.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for hold in 5 8; do \
		set="$$( [ $$hold = 5 ] || echo --set moves.holdSeconds=$$hold )"; \
		$(HELM_TEMPLATE) check deploy/chart $$base $$set 2>/dev/null | grep -A1 "name: MERIDIAN_MOVES_HOLD_SECONDS$$" | grep -q "value: \"$$hold\"" \
			|| { echo "chart-check FAILED: the book's members are not told moves.holdSeconds, $$hold, as MERIDIAN_MOVES_HOLD_SECONDS (step 3d)" >&2; exit 1; }; \
	done
	@# MERIDIAN_MOVES_SWITCH_SECONDS (approved 2026-11-14): the lake's and the
	@# book's members each told moves.switchSeconds and moves.holdSeconds,
	@# and a switch shorter than its hold, or of no seconds, refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for switch in 30 45; do \
		set="$$( [ $$switch = 30 ] || echo --set moves.switchSeconds=$$switch )"; \
		told=$$($(HELM_TEMPLATE) check deploy/chart $$base $$set 2>/dev/null | grep -A1 "name: MERIDIAN_MOVES_SWITCH_SECONDS$$" | grep -c "value: \"$$switch\""); \
		[ "$$told" = 2 ] \
			|| { echo "chart-check FAILED: the lake's and the book's members are not each told moves.switchSeconds, $$switch, as MERIDIAN_MOVES_SWITCH_SECONDS (told $$told) (step 3d)" >&2; exit 1; }; \
	done; \
	told=$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -c "name: MERIDIAN_MOVES_HOLD_SECONDS$$"); \
	[ "$$told" = 2 ] \
		|| { echo "chart-check FAILED: the lake's and the book's members are not each told moves.holdSeconds (told $$told) (step 3d)" >&2; exit 1; }; \
	for bad in moves.switchSeconds=0 moves.switchSeconds=4 moves.holdSeconds=0; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set $$bad >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: $$bad rendered; a switch is at least as long as its hold, each of a second at least" >&2; exit 1; }; \
	done; true
	@# Stage M2 (section 10a, "The database"; ruled 2026-11-11): in both
	@# profiles the migration's conductor alone is given the brought
	@# database's superuser, to make each component's own login there, and
	@# only where the chart brings one.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for profile in "" "--set resilience.profile=ha --set key.existingSecret=k --set key.generate=false"; do \
		all="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile 2>/dev/null)"; \
		job="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile --show-only templates/migrate-job.yaml 2>/dev/null)"; \
		none="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile --set database.brought.enabled=false 2>/dev/null)"; \
		[ "$$(echo "$$all" | grep -c 'name: MERIDIAN_FIRST_RUN_BROUGHT_SERVING_PASSWORD$$')" = 2 ] \
			&& [ "$$(echo "$$job" | grep -c 'name: MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER_PASSWORD$$')" = 1 ] \
			&& [ "$$(echo "$$none" | grep -c 'MERIDIAN_FIRST_RUN_BROUGHT_SUPERUSER_PASSWORD$$')" = 0 ] \
			|| { echo "chart-check FAILED: the brought database's superuser reaches something besides first run and the migration's conductor, or not them ($${profile:-tolerant})" >&2; exit 1; }; \
	done
	@# Stage M (the resilience spec's section 10a): every component and every
	@# sidecar is told its container's limit, memory.budgetPercent and
	@# memory.shedPercent and glibc's settings; a percent out of range, or a
	@# limit that leaves a component nothing past its hot layer and held
	@# answers, renders nothing; a plugin's share reaches its sidecar, its own
	@# limits overriding the chart's, and a share whose answers leave the
	@# sidecar nothing of its own budget renders nothing (stage M2); and the
	@# broker's bounds reach it.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	shared="$$base --set sidecars[0].instanceId=probe --set sidecars[0].roles[0]=data --set sidecars[0].limits.inFlight=4"; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$shared 2>/dev/null)"; \
	for container in lake bor instrument street conductor dashboard launcher analytics-coordinator analytics-worker sidecar; do \
		echo "$$said" | grep -A3 'name: MERIDIAN_MEMORY_LIMIT_BYTES$$' | grep -q "containerName: $$container$$" \
			|| { echo "chart-check FAILED: the $$container container is not told its memory limit (stage M)" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$said" | grep -A1 'name: MERIDIAN_MEMORY_BUDGET_PERCENT$$' | grep -c 'value: "80"')" -ge 10 ] \
		|| { echo "chart-check FAILED: memory.budgetPercent does not reach every component as 80" >&2; exit 1; }; \
	[ "$$(echo "$$said" | grep -A1 'name: MALLOC_ARENA_MAX$$' | grep -c 'value: "2"')" -ge 10 ] \
		|| { echo "chart-check FAILED: glibc's arenas are not set on every component" >&2; exit 1; }; \
	echo "$$said" | grep -A1 'name: MERIDIAN_SIDECAR_IN_FLIGHT$$' | grep -q 'value: "4"' \
		|| { echo "chart-check FAILED: a sidecars[] entry's limits.inFlight does not override sidecar.limits.inFlight" >&2; exit 1; }; \
	echo "$$said" | grep -A1 'name: MERIDIAN_SIDECAR_REQUESTS_PER_SECOND$$' | grep -q 'value: "400"' \
		|| { echo "chart-check FAILED: sidecar.limits.requestsPerSecond does not reach a sidecar as 400" >&2; exit 1; }; \
	echo "$$said" | grep -A1 'name: MERIDIAN_SIDECAR_ANSWER_MIB$$' | grep -q 'value: "32"' \
		|| { echo "chart-check FAILED: sidecar.limits.answerMiB does not reach a sidecar as 32" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set memory.shedPercent=85 2>/dev/null | grep -A1 'name: MERIDIAN_MEMORY_SHED_PERCENT$$' | grep -q 'value: "85"' \
		|| { echo "chart-check FAILED: memory.shedPercent=85 does not reach the components" >&2; exit 1; }; \
	for refused in memory.budgetPercent=5 memory.budgetPercent=96 memory.shedPercent=80 memory.shedPercent=100 sidecar.limits.inFlight=0 resources.limits.memory=128Mi \
		sidecar.limits.answerMiB=200 sidecars[0].limits.answerMiB=200; do \
		! $(HELM_TEMPLATE) check deploy/chart $$shared --set $$refused >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: $$refused rendered; it leaves nothing, or is out of range (stage M)" >&2; exit 1; }; \
	done; \
	brought="$$($(HELM_TEMPLATE) check deploy/chart $$base --set broker.limits.maxPending=32MB --set broker.jetstream.maxMemory=48MB 2>/dev/null)"; \
	for pair in max-pending:32MB max-payload:1MB jetstream-memory:48MB; do \
		echo "$$brought" | grep -A1 -e "- --$${pair%%:*}$$" | grep -q "\"$${pair#*:}\"" \
			|| { echo "chart-check FAILED: the broker is not given --$${pair%%:*} $${pair#*:} (stage M)" >&2; exit 1; }; \
	done
	@# Step 3a: each hot layer's bound reaches its store, in MiB, by default
	@# and as set.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for said in "MERIDIAN_LAKE_HOT_LATEST_MIB:64:lake.hotLayer.latestMiB" "MERIDIAN_LAKE_HOT_LISTINGS_MIB:32:lake.hotLayer.listingsMiB" \
		"MERIDIAN_INSTRUMENT_HOT_RECORDS_MIB:32:instrument.hotLayer.recordsMiB" "MERIDIAN_BOR_HOT_BOOKS_MIB:128:bor.hotLayer.booksMiB"; do \
		name="$${said%%:*}"; rest="$${said#*:}"; want="$${rest%%:*}"; value="$${rest#*:}"; \
		$(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -A1 "name: $$name$$" | grep -q "value: \"$$want\"" \
			|| { echo "chart-check FAILED: $$value does not reach its store as $$name=$$want by default" >&2; exit 1; }; \
		$(HELM_TEMPLATE) check deploy/chart $$base --set $$value=7 2>/dev/null | grep -A1 "name: $$name$$" | grep -q 'value: "7"' \
			|| { echo "chart-check FAILED: $$value=7 does not reach its store" >&2; exit 1; }; \
	done
	@# Ruling 1058: the desktop footprint. The default profile's pods and
	@# what they request, as this chart renders them for a first install,
	@# held to v29's baseline (deploy/footprint-baseline.yaml): no new pod,
	@# memory and CPU requested at most 15% over. What it holds at its peak
	@# and on disk is e2e-cluster's to measure.
	@$(PY) tools/footprint.py --self-test >/dev/null
	@$(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check 2>/dev/null \
		| $(PY) tools/footprint.py check --baseline deploy/footprint-baseline.yaml
	@# Ruling 1060: one writer per ordering domain until step 3b's modes, so
	@# the lake, the book, the instrument store, the street store and the
	@# conductor each render at 1 and refuse 2, naming why.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	for store in lake bor instrument street conductor; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set $$store.replicaCount=1 >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: $$store.replicaCount=1 did not render" >&2; exit 1; }; \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set $$store.replicaCount=2 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: $$store.replicaCount=2 rendered; two writers over one partition corrupt its order (ruling 1060)" >&2; exit 1; }; \
		echo "$$said" | grep -q "$$store.replicaCount is 2; it takes 0 or 1.*corrupts the order its change log keeps\. Add a warm standby" \
			|| { echo "chart-check FAILED: $$store.replicaCount=2 was refused without saying why: $$said" >&2; exit 1; }; \
	done
	@# Step 3b: a warm standby is a value. With `<component>.standby: 1` a
	@# component runs two members spread over nodes under the members' lease
	@# right, a PodDisruptionBudget, a surging rollout and its lease named;
	@# 2 is refused, and the default renders no lease, no members' account
	@# and no budget -- its one Lease right the conductor's read of them
	@# (stage D, ruled 2026-11-11). Every stateless component tolerates a
	@# lost node for 30 s.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	for absent in "kind: PodDisruptionBudget" "MERIDIAN_LEASE_NAME" "name: check-meridian-runtime-member$$"; do \
		echo "$$plain" | grep -q "$$absent" \
			&& { echo "chart-check FAILED: the default profile renders $$absent; standbys are configuration (ruling 1052)" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$plain" | grep -c 'coordination.k8s.io')" = 1 ] \
		|| { echo "chart-check FAILED: the default profile renders a Lease right beyond the conductor's read of them (stage D); standbys are configuration (ruling 1052)" >&2; exit 1; }; \
	echo "$$plain" | grep -q "tolerationSeconds: 30" \
		|| { echo "chart-check FAILED: no component tolerates a lost node for 30 s (question 22)" >&2; exit 1; }; \
	for store in lake bor instrument street conductor launcher; do \
		made="$$($(HELM_TEMPLATE) check deploy/chart $$base --set $$store.standby=1 2>&1)" \
			|| { echo "chart-check FAILED: $$store.standby=1 did not render: $$made" >&2; exit 1; }; \
		echo "$$made" | grep -A1 "name: MERIDIAN_LEASE_NAME" | grep -q "check-meridian-runtime-$$store" \
			|| { echo "chart-check FAILED: $$store.standby=1 names no lease" >&2; exit 1; }; \
		echo "$$made" | grep -q "name: check-meridian-runtime-$$store$$" \
			&& echo "$$made" | grep -q "kind: PodDisruptionBudget" \
			&& echo "$$made" | grep -q "topologyKey: kubernetes.io/hostname" \
			&& echo "$$made" | grep -q "resources: \[\"leases\"\]" \
			|| { echo "chart-check FAILED: $$store.standby=1 lacks its budget, spread or lease right" >&2; exit 1; }; \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set $$store.standby=2 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: $$store.standby=2 rendered; a count CI does not test is refused (ruling 1047)" >&2; exit 1; }; \
		echo "$$said" | grep -q "$$store.standby is 2; it takes 0 or 1" \
			|| { echo "chart-check FAILED: $$store.standby=2 was refused without saying why: $$said" >&2; exit 1; }; \
	done; \
	said="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set conductor.standby=1 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: a conductor standby rendered with a generated key no second node can mount" >&2; exit 1; }; \
	echo "$$said" | grep -q "key.existingSecret for a conductor standby" \
		|| { echo "chart-check FAILED: a conductor standby with a generated key was refused without saying why: $$said" >&2; exit 1; }
	@# A required spread holds through a rollout (CI run 44343480916: the
	@# book's writer and standby on one node and in one zone, so a paused
	@# node and a stopped one took both). A spread is judged as a pod is
	@# scheduled, over every pod its selector matches, the revision being
	@# rolled away included: a rollout's last new pod, scheduled while the
	@# old pod it replaces still counted, found one pod on every node and
	@# might join the new revision's first. So every `DoNotSchedule` spread
	@# the ha profile renders, with zones and without, counts its own
	@# revision alone (matchLabelKeys: pod-template-hash); and the check is
	@# shown to find a spread without it.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k --set resilience.profile=ha"; \
	judge='function shut() { if (need && !has) bad++; need = 0; has = 0; open = 0 } { match($$0, /^ */); ind = RLENGTH } open && ind <= at && $$0 !~ /^ *$$/ { shut() } /^ *- maxSkew:/ { open = 1; at = ind } open && /whenUnsatisfiable: DoNotSchedule/ { need = 1; found++ } open && /^ *- pod-template-hash$$/ { has = 1 } END { shut(); print found + 0, bad + 0 }'; \
	for zones in "" "--set zones={zone-a,zone-b,zone-c}"; do \
		made="$$($(HELM_TEMPLATE) check deploy/chart $$base $$zones 2>&1)" \
			|| { echo "chart-check FAILED: the ha profile did not render ($$zones): $$made" >&2; exit 1; }; \
		said="$$(echo "$$made" | awk "$$judge")"; \
		[ "$${said%% *}" -ge 6 ] \
			|| { echo "chart-check FAILED: the ha profile ($$zones) renders $${said%% *} required spreads; each of the six stores has one at least" >&2; exit 1; }; \
		[ "$${said##* }" = 0 ] \
			|| { echo "chart-check FAILED: $${said##* } of the ha profile's $${said%% *} required spreads ($$zones) count the pods of a revision being rolled away (no matchLabelKeys: pod-template-hash): a rollout can leave a writer and its standby on one node" >&2; exit 1; }; \
	done; \
	said="$$(echo "$$made" | awk '/^ *- pod-template-hash$$/ && !gone { gone = 1; next } { print }' | awk "$$judge")"; \
	[ "$${said##* }" = 1 ] \
		|| { echo "chart-check FAILED: the required-spread check does not find a spread whose matchLabelKeys is taken away ($$said)" >&2; exit 1; }
	@# Step 3d (the resilience spec's section 7): a plugin instance as
	@# shards with a standby pod. The default renders no lease right and the
	@# launcher no shape for them (standbys are configuration, ruling 1052);
	@# `ha` renders the shape, under its instance's own account with its
	@# token mounted in the sidecar's container alone, rolled a shard at a
	@# time. A sidecars[] entry given shards and a standby is a pod each,
	@# told the count, under its own account (checkpoint 5, item 31): a
	@# ServiceAccount, Role and RoleBinding `<fullname>-shards-<instance>`,
	@# the Role naming its shards' Leases alone, each Lease rendered and
	@# kept, and the members' account the stores' alone -- the check shown
	@# to find each violation planted in a render as well as passing it.
	@# With storage of its own it is refused, saying why. The shapes are
	@# read, not grepped (tools/chart_shards.py; the review of 95d68904,
	@# S6): a word in a render says nothing of which container holds it.
	@# Where the cluster can, the launcher's admission policy pins the
	@# account its Deployments run under (S2) and the shape of what it
	@# makes for an instance (item 31); the launcher may make that and no
	@# more, with no escalate and no bind.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	$(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | $(PY) tools/chart_shards.py default || exit 1; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>&1)" \
		|| { echo "chart-check FAILED: the ha profile did not render: $$ha" >&2; exit 1; }; \
	echo "$$ha" | $(PY) tools/chart_shards.py ha || exit 1; \
	echo "$$ha" | $(PY) tools/chart_shards.py downward || exit 1; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set development=true 2>/dev/null | $(PY) tools/chart_shards.py downward || exit 1; \
	echo "$$ha" | grep -q 'object.spec.template.spec.serviceAccountName in' \
		&& echo "$$ha" | grep -q '\["", "default"\] ||' \
		&& echo "$$ha" | grep -q 'object.spec.template.spec.serviceAccountName == variables.own' \
		&& echo "$$ha" | grep -q "the token is mounted in the sidecar's container alone" \
		&& echo "$$ha" | grep -q "the launcher's Role grants get and update on its instance's shard Leases alone" \
		&& echo "$$ha" | grep -q "the launcher's RoleBinding binds its instance's shards Role to the same-named account alone" \
		&& echo "$$ha" | grep -q "the launcher's ServiceAccount carries no secrets" \
		|| { echo "chart-check FAILED: the launcher's admission policy does not pin the account a launched plugin runs under, its token to the sidecar, or what it makes for an instance to its shape (step 3d, S2, item 31)" >&2; exit 1; }; \
	echo "$$ha" | grep -q '"check-meridian-runtime-member"' \
		&& { echo "chart-check FAILED: a launched plugin may still run under the members' account, the stores' alone (item 31)" >&2; exit 1; }; \
	echo "$$ha" | grep -Eq '^ *verbs:.*"(escalate|bind)"' \
		&& { echo "chart-check FAILED: a Role in the ha render holds escalate or bind (item 31: the launcher holds neither)" >&2; exit 1; }; \
	sharded="--set sidecars[0].instanceId=feed-1 --set sidecars[0].roles={data} --set sidecars[0].plugin.image=example/plugin:1 --set sidecars[0].shards=2 --set sidecars[0].standby=true"; \
	made="$$($(HELM_TEMPLATE) check deploy/chart $$base $$sharded --set pluginStorage.enabled=false 2>&1)" \
		|| { echo "chart-check FAILED: a sidecars[] entry with shards and a standby did not render: $$made" >&2; exit 1; }; \
	echo "$$made" | $(PY) tools/chart_shards.py sharded feed-1 3 2 || exit 1; \
	echo "$$made" | $(PY) tools/chart_shards.py trio feed-1 2 || exit 1; \
	echo "$$made" | $(PY) tools/chart_shards.py downward || exit 1; \
	echo "$$made" | grep -q "name: check-meridian-runtime-member$$" \
		&& { echo "chart-check FAILED: a sharded sidecars[] entry alone renders the members' account, the stores' alone (item 31)" >&2; exit 1; }; \
	withstores="$$($(HELM_TEMPLATE) check deploy/chart $$base $$sharded --set pluginStorage.enabled=false --set resilience.profile=ha 2>&1)" \
		|| { echo "chart-check FAILED: a sharded sidecars[] entry under the ha profile did not render: $$withstores" >&2; exit 1; }; \
	echo "$$withstores" | $(PY) tools/chart_shards.py trio feed-1 2 || exit 1; \
	for plant in 's/verbs: \["get", "update"\]$$/verbs: ["get", "update", "create"]/' \
		's/^      - "feed-1-shard-1"$$/      - "other-1-shard-0"/' \
		's/^    name: check-meridian-runtime-shards-feed-1$$/    name: check-meridian-runtime-conductor/' \
		's/^  name: feed-1-shard-1$$/  name: feed-1-shard-x/' \
		's/serviceAccountName: check-meridian-runtime-shards-feed-1$$/serviceAccountName: check-meridian-runtime-member/'; do \
		echo "$$withstores" | sed "$$plant" | $(PY) tools/chart_shards.py trio feed-1 2 2>/dev/null \
			&& { echo "chart-check FAILED: the item 31 check passed a render with a violation planted ($$plant), so it proves nothing" >&2; exit 1; }; \
	done; \
	echo "$$ha" | grep -q 'operations: \["DELETE"\]' \
		&& echo "$$ha" | grep -q '^  name: check-meridian-runtime-shard-leases$$' \
		&& echo "$$ha" | grep -q '"system:serviceaccount:kube-system:namespace-controller",' \
		&& echo "$$ha" | grep -q '"system:serviceaccount:kube-system:generic-garbage-collector",' \
		&& echo "$$ha" | grep -q 'has(namespaceObject.metadata.deletionTimestamp)' \
		&& echo "$$ha" | grep -q 'oldObject.metadata.name.matches("^\[a-z\]' \
		&& echo "$$ha" | grep -q '(request.operation == "CREATE" ||$$' \
		&& echo "$$ha" | grep -q 'object.metadata.annotations.all(key, key in \[' \
		&& echo "$$ha" | grep -q 'variables.labelled.matches(' \
		|| { echo "chart-check FAILED: the launcher's admission policy does not refuse a shard Lease's delete with the namespace controller and garbage collector exempt while the namespace is deleted alone (PO item 57, review c5b2 M1), or does not hold an update to what the launcher made, an account's annotations or an instance label to their shape (review c5b L1-L3)" >&2; exit 1; }; \
	alone="$$($(HELM_TEMPLATE) check deploy/chart $$base $$sharded --set pluginStorage.enabled=false --set launcher.enabled=false \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>&1)" \
		|| { echo "chart-check FAILED: a sharded sidecars[] entry without the launcher did not render: $$alone" >&2; exit 1; }; \
	echo "$$alone" | grep -q '^  name: check-meridian-runtime-shard-leases$$' \
		&& echo "$$alone" | grep -q "a plugin shard's Lease is never deleted: it goes only with its namespace" \
		|| { echo "chart-check FAILED: a sharded sidecars[] entry's Leases render without their delete guard where the launcher does not (PO item 57, review c5b2 L2)" >&2; exit 1; }; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base --api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>&1)" \
		|| { echo "chart-check FAILED: the default profile with ValidatingAdmissionPolicy did not render: $$plain" >&2; exit 1; }; \
	echo "$$plain" | grep -q 'check-meridian-runtime-shard-leases' \
		&& { echo "chart-check FAILED: the shard Leases' delete guard renders where no shard Lease does" >&2; exit 1; }; \
	archive="$$(sed -n '/^# An archive for an edge plugin/,/^pluginArchive:/p' deploy/chart/values.yaml)"; \
	echo "$$archive" | grep -q '<fullname>-shards-<instance>' \
		&& echo "$$archive" | grep -q 'StringLike' \
		&& echo "$$archive" | grep -q 'system:serviceaccount:<namespace>:<fullname>-shards-\*' \
		&& echo "$$archive" | grep -qF 'svc.id.goog[<namespace>/<fullname>-shards-<instance>]' \
		&& ! echo "$$archive" | grep -q 'principal set' \
		&& echo "$$archive" | grep -q 'Azure' \
		&& echo "$$archive" | grep -q 'Pod Identity' \
		|| { echo "chart-check FAILED: values.yaml's pluginArchive does not name the <fullname>-shards-<instance> accounts a bucket's identity must trust, and each cloud's step, GKE's a binding per account (PO items 60, 63)" >&2; exit 1; }; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$sharded --set pluginStorage.enabled=true 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: a sharded instance rendered with storage of its own, which is one pod's" >&2; exit 1; }; \
	echo "$$said" | grep -q "storage is one pod's" \
		|| { echo "chart-check FAILED: a sharded instance with storage was refused without saying why: $$said" >&2; exit 1; }; \
	echo "$$ha" | $(PY) tools/chart_shards.py shared || exit 1; \
	echo "$$ha" | $(PY) tools/chart_shards.py copy-fixture crates/launcher-bin/src/launcher/tests.rs || exit 1; \
	echo "$$ha" | sed 's/runAsNonRoot\\":true/runAsNonRoot\\":false/' \
		| $(PY) tools/chart_shards.py copy-fixture crates/launcher-bin/src/launcher/tests.rs 2>/dev/null \
		&& { echo "chart-check FAILED: the copy-fixture check passed a copy pod other than the launcher tests' COPY, so it proves nothing" >&2; exit 1; }; \
	rwx="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set pluginStorage.shared.storageClassName=files \
		--api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy 2>&1)" \
		|| { echo "chart-check FAILED: the ha profile with a shared storage class did not render: $$rwx" >&2; exit 1; }; \
	echo "$$rwx" | $(PY) tools/chart_shards.py shared files || exit 1; \
	echo "$$ha" | $(PY) tools/chart_shards.py plugin-shards || exit 1; \
	echo "$$made" | $(PY) tools/chart_shards.py plugin-shards || exit 1; \
	echo "$$made" | sed '/^        - name: plugin$$/,$$ s/MERIDIAN_PLUGIN_SHARDS/MERIDIAN_PLUGIN_SHARDZ/' | $(PY) tools/chart_shards.py plugin-shards 2>/dev/null \
		&& { echo "chart-check FAILED: the PO item 73 check passed a plugin container not told its shard count, so it proves nothing" >&2; exit 1; }; \
	echo "$$ha" | $(PY) tools/chart_shards.py shared files 2>/dev/null \
		&& { echo "chart-check FAILED: the item 30 check found a ReadWriteMany claim where no class is named, so it proves nothing" >&2; exit 1; }; \
	echo "$$rwx" | $(PY) tools/chart_shards.py shared 2>/dev/null \
		&& { echo "chart-check FAILED: the item 30 check passed a ReadWriteMany claim as the one-node claim, so it proves nothing" >&2; exit 1; }; \
	echo "$$rwx" | grep -qF 'pluginStorage\":{\"enabled\":true,\"shared\":{\"storageClassName\":\"files\"}}' \
		|| { echo "chart-check FAILED: the conductor is not told the shared storage class it refuses several pods keeping storage on several nodes without (item 30)" >&2; exit 1; }
	@# Step 3b part 2: resilience.profile. `tolerant`, the default, is one of
	@# everything: one broker server as a StatefulSet, the database alone on
	@# postgres:16-alpine with page checksums at initdb, one dashboard. `ha`
	@# turns every count on in one value -- a standby per store, the database
	@# with two standbys under Patroni behind a primary-only Service, the
	@# broker at three with routes and JetStream, the dashboard and analytics
	@# at two -- each still overridable, and is refused without the key in a
	@# Secret (ruling 1074). Counts CI does not test are refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$plain" | grep -q "meridian.dev/database-manager: patroni\|--route\|MERIDIAN_ANALYTICS_UNITS" \
		&& { echo "chart-check FAILED: the tolerant default renders Patroni, broker routes or JetStream" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 "name: POSTGRES_INITDB_ARGS" | grep -q "value: --data-checksums" \
		|| { echo "chart-check FAILED: a database made by a fresh install has no page checksums" >&2; exit 1; }; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: the ha profile rendered with a generated key (ruling 1074)" >&2; exit 1; }; \
	echo "$$said" | grep -q "could not start\. Put the key in a Kubernetes Secret" \
		|| { echo "chart-check FAILED: the ha profile with a generated key was refused without saying why: $$said" >&2; exit 1; }; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=warm 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: resilience.profile=warm rendered" >&2; exit 1; }; true
	@# JetStream never syncs each write to disk (v31a item 5; PO 2026-11-20:
	@# its cost measured, the exposure until v32 accepted): neither the
	@# values nor either profile's render says sync_interval: always, or the
	@# older sync_always. The broker's configuration refuses it too
	@# (meridian-broker-config, never_syncs_always).
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	for profile in tolerant ha; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=$$profile 2>/dev/null)" \
			|| { echo "chart-check FAILED: the $$profile profile did not render" >&2; exit 1; }; \
		{ echo "$$said"; cat deploy/chart/values.yaml; } | tr -d ' "\t' | grep -qiE 'sync_interval[:=]always|sync_always[:=]true' \
			&& { echo "chart-check FAILED: the $$profile profile or the values have JetStream sync every write (sync_interval: always), which is never set (PO 2026-11-20)" >&2; exit 1; }; \
	done; true
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with the key in a Secret" >&2; exit 1; }; \
	for store in lake bor instrument street conductor launcher; do \
		echo "$$ha" | grep -A1 "name: MERIDIAN_LEASE_NAME" | grep -q "check-meridian-runtime-$$store\"" \
			|| { echo "chart-check FAILED: the ha profile gives $$store no standby" >&2; exit 1; }; \
	done; \
	for held in "meridian.dev/database-manager: patroni" "meridian.dev/database-role: primary" \
		"synchronous_mode: quorum" "synchronous_mode_strict: true" "failsafe_mode: true" "checkpoint: fast" "--route" "--jetstream" "MERIDIAN_ANALYTICS_UNITS" \
		"name: check-meridian-runtime-broker-jetstream-members" "name: check-meridian-runtime-database-members" \
		"meridian.dev/broker-set: check-meridian-runtime-broker-jetstream"; do \
		echo "$$ha" | grep -q -- "$$held" \
			|| { echo "chart-check FAILED: the ha profile renders no $$held" >&2; exit 1; }; \
	done; \
	jsset="$$(echo "$$ha" | awk '/^---/ { if (doc ~ /kind: StatefulSet/ && doc ~ /\n  name: check-meridian-runtime-broker-jetstream\n/) print doc; doc = ""; next } { doc = doc $$0 "\n" } END { if (doc ~ /kind: StatefulSet/ && doc ~ /\n  name: check-meridian-runtime-broker-jetstream\n/) print doc }')"; \
	[ -n "$$jsset" ] || { echo "chart-check FAILED: the ha profile renders no JetStream broker set" >&2; exit 1; }; \
	echo "$$jsset" | grep -A2 "^  persistentVolumeClaimRetentionPolicy:$$" | grep -q "^    whenDeleted: Delete$$" \
		&& echo "$$jsset" | grep -A2 "^  persistentVolumeClaimRetentionPolicy:$$" | grep -q "^    whenScaled: Retain$$" \
		|| { echo "chart-check FAILED: the JetStream broker set keeps its volumes when it goes: leaving ha deletes them, so a return starts JetStream afresh (item 191)" >&2; exit 1; }; \
	[ "$$(echo "$$ha" | grep -c 'persistentVolumeClaimRetentionPolicy:')" = 1 ] \
		|| { echo "chart-check FAILED: a set besides the JetStream broker set deletes its volumes when it goes (item 191 names that set alone)" >&2; exit 1; }; \
	tolerant="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)" \
		|| { echo "chart-check FAILED: the tolerant profile did not render" >&2; exit 1; }; \
	echo "$$tolerant" | grep -q "^  name: check-meridian-runtime-broker$$" \
		|| { echo "chart-check FAILED: the tolerant profile renders no broker set" >&2; exit 1; }; \
	echo "$$tolerant" | grep -q 'persistentVolumeClaimRetentionPolicy:' \
		&& { echo "chart-check FAILED: the broker set without JetStream renders a volume retention policy" >&2; exit 1; }; \
	for rendered in "$$ha" "$$tolerant"; do \
		[ "$$(echo "$$rendered" | grep -E '^ +image: "?nats:' | sort -u)" = '          image: "nats:2.14.10-alpine"' ] \
			|| { echo "chart-check FAILED: the broker's image is not pinned exactly to nats:2.14.10-alpine (item 191): $$(echo "$$rendered" | grep -E '^ +image: "?nats:' | sort -u)" >&2; exit 1; }; \
	done; \
	composed="$$(grep -hE '^ +image: "?nats:' docker-compose.yaml deploy/harness/compose.yaml | tr -d ' ' | sort -u)"; \
	[ "$$composed" = 'image:nats:2.14.10-alpine' ] \
		|| { echo "chart-check FAILED: the compose files' broker is not pinned exactly to nats:2.14.10-alpine, as the chart's is (item 191's review, finding 9): $$composed" >&2; exit 1; }; \
	[ "$$(echo "$$ha" | grep -c 'kind: PodDisruptionBudget')" = 11 ] \
		|| { echo "chart-check FAILED: the ha profile renders $$(echo "$$ha" | grep -c 'kind: PodDisruptionBudget') disruption budgets, not 11 (six stores, the database, the broker, the dashboard, two analytics sets)" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set database.runAsUser= --set broker.runAsUser= --set registry.runAsUser= --set backup.runAsUser= 2>/dev/null | grep -q "runAsUser" \
		&& { echo "chart-check FAILED: the ha profile pins a uid that no value empties" >&2; exit 1; }; \
	over="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set lake.standby=0 \
		--set broker.replicas=1 --set broker.jetstream.replicas=0 --set database.brought.standbys=0 --set dashboard.replicaCount=1 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with its counts overridden" >&2; exit 1; }; \
	echo "$$over" | grep -A1 "name: MERIDIAN_LEASE_NAME" | grep -q "check-meridian-runtime-lake\"" \
		&& { echo "chart-check FAILED: lake.standby=0 under the ha profile still gives the lake a standby" >&2; exit 1; }; \
	echo "$$over" | grep -q "\-\-route\|meridian.dev/database-manager: patroni" \
		&& { echo "chart-check FAILED: the ha profile's broker and database counts are not overridable" >&2; exit 1; }; \
	read="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.generate=false --set key.existingSecret=k --set database.brought.readReplicas=1 --set lake.readers=1 --set bor.readers=1 --set instrument.readers=1 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with a record-read replica" >&2; exit 1; }; \
	[ "$$(echo "$$read" | grep -A1 "name: MERIDIAN_READ_DATABASE_HOST" | grep -c 'value: "check-meridian-runtime-database-3\.default\.svc\.cluster\.local"')" = 3 ] \
		|| { echo "chart-check FAILED: the chart does not wire each store's reader to the record-read replica, member 3 (contract v30, stage C2)" >&2; exit 1; }; \
	echo "$$read" | grep -A16 "name: check-meridian-runtime-database-3$$" | grep -q "port: 5432" \
		|| { echo "chart-check FAILED: the record-read replica, member 3, has no Service of its own for the readers" >&2; exit 1; }; \
	echo "$$read" | grep -B5 "name: MERIDIAN_READ_DATABASE_HOST" | grep -q "name: MERIDIAN_LAKE_READ_DATABASE_URL" \
		|| { echo "chart-check FAILED: the lake's reader is not given the store's own URL beside the replica's host" >&2; exit 1; }; \
	echo "$$read" | grep -q "name: check-meridian-runtime-database-[012]$$" \
		&& { echo "chart-check FAILED: a standby is given a Service of its own without internal TLS: the HA standbys serve no reads" >&2; exit 1; }; \
	own="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.generate=false --set key.existingSecret=k --set database.brought.readReplicas=1 --set lake.readers=1 --set lake.database.readExistingSecret=lake-read 2>/dev/null)" \
		|| { echo "chart-check FAILED: a reader with a read Secret of its own did not render" >&2; exit 1; }; \
	echo "$$own" | grep -q "name: MERIDIAN_READ_DATABASE_HOST" \
		&& { echo "chart-check FAILED: a reader named a read Secret of its own is still pointed at the brought replica" >&2; exit 1; }; \
	none="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set key.generate=false --set key.existingSecret=k --set lake.readers=1 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with a reader" >&2; exit 1; }; \
	echo "$$none" | grep -q "name: MERIDIAN_READ_DATABASE_HOST\|name: MERIDIAN_LAKE_READ_DATABASE_URL" \
		&& { echo "chart-check FAILED: with no record-read replica a reader is pointed at one" >&2; exit 1; }; \
	echo "$$read" | grep -q "read-replica-check-meridian-runtime-database-3: |" \
		|| { echo "chart-check FAILED: the record-read replica, member 3, has no tags of its own" >&2; exit 1; }; \
	echo "$$read" | grep -A2 "read-replica-check-meridian-runtime-database-3: |" | grep -q "nosync: true" \
		|| { echo "chart-check FAILED: the record-read replica is not kept out of the synchronous quorum (nosync)" >&2; exit 1; }; \
	echo "$$read" | grep -q "read-replica-check-meridian-runtime-database-[012]:" \
		&& { echo "chart-check FAILED: the primary or a standby is tagged as a record-read replica" >&2; exit 1; }; \
	for refused in "database.brought.standbys=1" "broker.replicas=2" "broker.jetstream.replicas=3" "broker.jetstream.replicas=1" "database.brought.readReplicas=2"; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set "$$refused" >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: $$refused rendered; a count CI does not test is refused (ruling 1047)" >&2; exit 1; }; \
	done; \
	short="$$($(HELM_TEMPLATE) check deploy/chart $$base --set leases.renewSeconds=2 --set leases.durationSeconds=5 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: a lease of 5 s renewed every 2 s rendered; a lease lasts at least three renewals (contract v30, stage C)" >&2; exit 1; }; \
	echo "$$short" | grep -q "leases.durationSeconds is 5 and leases.renewSeconds 2" \
		|| { echo "chart-check FAILED: a lease shorter than three renewals is refused without naming both values: $$short" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set leases.renewSeconds=2 --set leases.durationSeconds=6 >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: the default lease, 6 s renewed every 2 s, did not render" >&2; exit 1; }; \
	true
	@# The brought database's max_connections, counted from what the chart
	@# deploys (ruled 2026-11-08): each store member's pool and what is
	@# beside it, the lake's and the book's for each of the 2 writer groups
	@# they allow by default (PO items 104 and 106), the lake's write-ahead
	@# writer's in ha (stage E), a rollout's surge, the dashboard's copies, the jobs, the superuser's and
	@# Patroni's reserve, and a quarter's room -- 107 tolerant, 303 ha --
	@# given to the server alone and under Patroni and to the preflight's
	@# memory judge; one set below what the pods hold is refused, saying how
	@# many they hold. Its memory in ha is the judge's count of it with a
	@# quarter's room, 1792Mi, given to the members and to the judge.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ha="--set resilience.profile=ha --set key.generate=false --set key.existingSecret=k"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$plain" | grep -q -- "- max_connections=107$$" \
		|| { echo "chart-check FAILED: the tolerant database is not given max_connections=107, the count of what the chart deploys" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 "name: MERIDIAN_PREFLIGHT_DATABASE_MAX_CONNECTIONS" | grep -q 'value: "107"' \
		|| { echo "chart-check FAILED: the preflight does not judge the tolerant database's memory by its 107 connections" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 "name: MERIDIAN_PREFLIGHT_DATABASE_MAX_LOCKS" | grep -q 'value: "256"' \
		|| { echo "chart-check FAILED: the preflight does not judge the tolerant database's memory by its 256 locks a transaction" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=2 --set lake.databases=2 --show-only templates/preflight-job.yaml 2>/dev/null \
		| grep -A1 "name: MERIDIAN_LAKE_DATABASES" | grep -q 'value: "2"' \
		|| { echo "chart-check FAILED: the preflight is not told the lake is on 2 databases, so it cannot say the second's months were not counted" >&2; exit 1; }; \
	patroni="$$($(HELM_TEMPLATE) check deploy/chart $$base $$ha 2>/dev/null)"; \
	echo "$$patroni" | grep -q "^ *max_connections: 303$$" \
		|| { echo "chart-check FAILED: the ha database is not given max_connections: 303 under Patroni" >&2; exit 1; }; \
	echo "$$patroni" | grep -q 'max_connections\\":303' \
		|| { echo "chart-check FAILED: the ha database's members do not hold Patroni's max_connections to 303" >&2; exit 1; }; \
	echo "$$patroni" | grep -A1 "name: MERIDIAN_PREFLIGHT_DATABASE_MAX_LOCKS" | grep -q 'value: "512"' \
		|| { echo "chart-check FAILED: the preflight does not judge the ha database's memory by its 512 locks a transaction" >&2; exit 1; }; \
	echo "$$patroni" | grep -A1 "name: MERIDIAN_PREFLIGHT_DATABASE_MEMORY" | grep -q 'value: "1792Mi"' \
		|| { echo "chart-check FAILED: the preflight does not judge the ha database's memory against its 1792Mi" >&2; exit 1; }; \
	echo "$$patroni" | grep -q "^ *memory: 1792Mi$$" \
		|| { echo "chart-check FAILED: the ha database is not given the 1792Mi the memory judge counts at 303 connections" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 "name: MERIDIAN_PREFLIGHT_DATABASE_MEMORY" | grep -q 'value: "1Gi"' \
		|| { echo "chart-check FAILED: the tolerant database's memory is not its own 1Gi" >&2; exit 1; }; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$ha --set database.brought.maxConnections=100 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: database.brought.maxConnections=100 rendered under ha, below what its pods hold" >&2; exit 1; }; \
	echo "$$said" | grep -q "hold up to 238 connections" \
		|| { echo "chart-check FAILED: a max_connections below what the pods hold was refused without saying how many: $$said" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set database.brought.maxConnections=300 2>/dev/null | grep -q -- "- max_connections=300$$" \
		|| { echo "chart-check FAILED: database.brought.maxConnections=300 is not what the database is given" >&2; exit 1; }
	@# Its max_locks_per_transaction by the profile: 256 given to the server
	@# alone, 512 to ha's under Patroni; raised by value, and one set below
	@# its profile's refused, naming the profile and what to do.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ha="--set resilience.profile=ha --set key.generate=false --set key.existingSecret=k"; \
	$(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q -- "- max_locks_per_transaction=256$$" \
		|| { echo "chart-check FAILED: the tolerant database is not given max_locks_per_transaction=256" >&2; exit 1; }; \
	patroni="$$($(HELM_TEMPLATE) check deploy/chart $$base $$ha 2>/dev/null)"; \
	echo "$$patroni" | grep -q "^ *max_locks_per_transaction: 512$$" \
		|| { echo "chart-check FAILED: the ha database is not given max_locks_per_transaction: 512 under Patroni" >&2; exit 1; }; \
	echo "$$patroni" | grep -q 'max_locks_per_transaction\\":512' \
		|| { echo "chart-check FAILED: the ha database's members do not hold Patroni's max_locks_per_transaction to 512" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set database.brought.maxLocksPerTransaction=1024 2>/dev/null | grep -q -- "- max_locks_per_transaction=1024$$" \
		|| { echo "chart-check FAILED: database.brought.maxLocksPerTransaction=1024 is not what the database is given" >&2; exit 1; }; \
	refused() { \
		profile=$$1; least=$$2; low=$$3; shift 3; \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base "$$@" --set database.brought.maxLocksPerTransaction=$$low 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: database.brought.maxLocksPerTransaction=$$low rendered under $$profile, below its $$least" >&2; exit 1; }; \
		echo "$$said" | grep -q "maxLocksPerTransaction is $$low, and $$least is the least under the $$profile profile" \
			&& echo "$$said" | grep -q "Leave it empty for $$least, or set it to more" \
			|| { echo "chart-check FAILED: maxLocksPerTransaction=$$low was refused under $$profile without saying what to do: $$said" >&2; exit 1; }; \
	}; \
	for low in 255 0 many; do refused tolerant 256 $$low; done; \
	for low in 511 256; do refused ha 512 $$low $$ha; done
	@# And the migration told it beside the connections, which it waits for
	@# the restarted server by. Read in the chart's text: a render has no
	@# database running, so it gives the migration neither.
	@env="$$(sed -n '/define "meridian-runtime.broughtDatabaseEnv"/,/^{{- end -}}$$/p' deploy/chart/templates/_helpers.tpl)"; \
	echo "$$env" | grep -A1 "name: MERIDIAN_BROUGHT_DATABASE_MAX_LOCKS$$" | grep -q "databaseMaxLocks" \
		|| { echo "chart-check FAILED: the migration is not told the brought database's max_locks_per_transaction (MERIDIAN_BROUGHT_DATABASE_MAX_LOCKS)" >&2; exit 1; }
	@# The lake told how many connections its members hold in all, as
	@# max_connections counts them: 20 alone, 72 under ha, twice that at
	@# twice the writer groups.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ha="--set resilience.profile=ha --set key.generate=false --set key.existingSecret=k"; \
	told() { $(HELM_TEMPLATE) check deploy/chart $$base "$$@" 2>/dev/null | grep -A1 "name: MERIDIAN_LAKE_DATABASE_CONNECTIONS" | sed -n 's/.*value: "\(.*\)"/\1/p' | sort -u; }; \
	alone="$$(told)"; under="$$(told $$ha)"; more="$$(told $$ha --set lake.maxWriterGroups=4)"; \
	[ "$$alone $$under $$more" = "20 72 144" ] \
		|| { echo "chart-check FAILED: the lake is told its members hold \"$$alone\", \"$$under\" under ha and \"$$more\" at 4 writer groups, not 20, 72 and 144" >&2; exit 1; }
	@# A writer-group count changed within its store's most (PO items 104
	@# and 106, 2026-11-18: lake.maxWriterGroups and bor.maxWriterGroups, 2
	@# by default, 1 to 64) never restarts the database: its
	@# max_connections, and the ha members' memory counted from it, are
	@# counted at the most groups each store allows, so two renders
	@# differing only in writerGroups give the same database StatefulSet,
	@# tolerant and ha, at the default most and at one raised. A count above
	@# its store's most is refused, naming the value and the one restart
	@# raising it takes; a most of 0 or above 64 is refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ha="--set resilience.profile=ha --set key.generate=false --set key.existingSecret=k"; \
	db() { awk '/^---/{if(d~/\nkind: StatefulSet\n/ && d~/\n  name: check-meridian-runtime-database\n/)printf "%s",d; d="\n"; next} {d=d $$0 "\n"} END{if(d~/\nkind: StatefulSet\n/ && d~/\n  name: check-meridian-runtime-database\n/)printf "%s",d}'; }; \
	for profile in "" "$$ha"; do \
		one="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile 2>/dev/null | db)"; \
		[ "$$(echo "$$one" | grep -c 'max_connections')" -ge 1 ] \
			|| { echo "chart-check FAILED: no database StatefulSet giving max_connections found in the $${profile:+ha }render, so the comparison below proves nothing" >&2; exit 1; }; \
		two="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile --set lake.writerGroups=2 --set bor.writerGroups=2 2>/dev/null | db)"; \
		[ "$$one" = "$$two" ] \
			|| { echo "chart-check FAILED: lake.writerGroups and bor.writerGroups raised from 1 to 2, within their most, change the $${profile:+ha }database's StatefulSet, so the change restarts the database (PO item 104):" >&2; diff <(echo "$$one") <(echo "$$two") >&2; exit 1; }; \
		most="--set lake.maxWriterGroups=4 --set bor.maxWriterGroups=4"; \
		low="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile $$most 2>/dev/null | db)"; \
		high="$$($(HELM_TEMPLATE) check deploy/chart $$base $$profile $$most --set lake.writerGroups=4 --set bor.writerGroups=3 2>/dev/null | db)"; \
		[ -n "$$low" ] && [ "$$low" = "$$high" ] \
			|| { echo "chart-check FAILED: at a most of 4, writer groups raised from 1 to 4 and 3 change the $${profile:+ha }database's StatefulSet (PO item 104)" >&2; exit 1; }; \
		[ "$$low" != "$$one" ] \
			|| { echo "chart-check FAILED: a most of 4 writer groups gives the $${profile:+ha }database the same StatefulSet as the default 2, so the most counts nothing" >&2; exit 1; }; \
	done; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set lake.writerGroups=3 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: lake.writerGroups=3 rendered above lake.maxWriterGroups, 2 by default" >&2; exit 1; }; \
	echo "$$said" | grep -q "lake.writerGroups is 3 and lake.maxWriterGroups 2" && echo "$$said" | grep -q "restarts the database once" \
		|| { echo "chart-check FAILED: a count above its store's most was refused without naming lake.maxWriterGroups and the restart raising it takes: $$said" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set bor.writerGroups=3 --set bor.maxWriterGroups=3 >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: bor.writerGroups=3 did not render at bor.maxWriterGroups=3" >&2; exit 1; }; \
	for refused in "bor.maxWriterGroups=0" "lake.maxWriterGroups=65"; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set "$$refused" >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: $$refused rendered; a store's most writer groups is 1 to 64" >&2; exit 1; }; \
	done; true
	@# Patroni's REST API over TLS whenever internal TLS is on (ruled
	@# 2026-11-08): served with the database's certificate, each member
	@# reached by its own Service's name (one per member, which the
	@# certificate carries), the members trusting the internal CA, the
	@# kubelet's probes over HTTPS; in the clear, as before, without it.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k --set resilience.profile=ha"; \
	tls="$$($(HELM_TEMPLATE) check deploy/chart $$base --set tls.internal.enabled=true 2>/dev/null)" \
		|| { echo "chart-check FAILED: the ha profile did not render with internal TLS" >&2; exit 1; }; \
	for held in "name: PATRONI_RESTAPI_CERTFILE" "name: PATRONI_RESTAPI_KEYFILE" "name: PATRONI_CTL_CACERT" \
		'value: "$$(POD_NAME).default.svc.cluster.local:8008"' "scheme: HTTPS" \
		"check-meridian-runtime-database-0.default.svc.cluster.local" "check-meridian-runtime-database-2.default.svc.cluster.local"; do \
		echo "$$tls" | grep -qF -- "$$held" \
			|| { echo "chart-check FAILED: Patroni's REST API under internal TLS renders no $$held" >&2; exit 1; }; \
	done; \
	[ "$$(echo "$$tls" | grep -c 'statefulset.kubernetes.io/pod-name: check-meridian-runtime-database-')" = 3 ] \
		|| { echo "chart-check FAILED: the members are not each named by a Service of their own under internal TLS" >&2; exit 1; }; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)"; \
	echo "$$plain" | grep -q "name: PATRONI_RESTAPI_CERTFILE\|scheme: HTTPS" \
		&& { echo "chart-check FAILED: Patroni's REST API is given TLS with internal TLS off" >&2; exit 1; }; \
	echo "$$plain" | grep -qF 'value: "$$(POD_IP):8008"' \
		|| { echo "chart-check FAILED: without internal TLS Patroni's members no longer reach each other by address" >&2; exit 1; }
	@# Who may connect to the brought database (v31a item 6): pg_hba.conf
	@# from a ConfigMap, never from the data directory, where the image's
	@# entrypoint wrote its line unsynced and a power loss took it (LazyFS
	@# run 2). database.brought.pgHba's lines after the pod's own, in order;
	@# a change restarts the server alone (checksum/access) and is in
	@# Patroni's pg_hba; a line that is not pg_hba.conf's, or one admitting a
	@# connection in the clear under internal TLS, is refused.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render by default" >&2; exit 1; }; \
	hba="$$(echo "$$plain" | awk '/^---/{c=0;p=0} /^kind: ConfigMap$$/{c=1} c&&/^  name: check-meridian-runtime-database-hba$$/{p=1} p&&/^    /{sub(/^    /,""); print}')"; \
	[ "$$(echo "$$hba" | tail -n 1)" = "host all all all scram-sha-256" ] && echo "$$hba" | grep -qx "local all all trust" \
		|| { echo "chart-check FAILED: alone, without TLS, the database's access rules are not in a ConfigMap, its own pod's then every role by password: $$hba" >&2; exit 1; }; \
	echo "$$plain" | grep -qx -- "            - hba_file=/etc/meridian-hba/pg_hba.conf" \
		|| { echo "chart-check FAILED: alone, without TLS, the database does not read its access rules from the ConfigMap (hba_file)" >&2; exit 1; }; \
	echo "$$plain" | grep -A1 -x -- "        - name: hba" | grep -q "configMap:" \
		|| { echo "chart-check FAILED: alone, without TLS or an archive, the database mounts its access rules (hba) but its pod defines no hba volume, so the API server refuses the StatefulSet" >&2; exit 1; }; \
	first="$$(echo "$$plain" | sed -n 's/^ *checksum\/access: //p')"; \
	[ -n "$$first" ] || { echo "chart-check FAILED: alone, the database's pods carry no checksum/access, so a change to its rules is never read" >&2; exit 1; }; \
	set="$$($(HELM_TEMPLATE) check deploy/chart $$base --set 'database.brought.pgHba[0]=host all e2e_hba_refused all reject' --set 'database.brought.pgHba[1]=host all all 10.0.0.0/8 scram-sha-256' 2>/dev/null)" \
		|| { echo "chart-check FAILED: database.brought.pgHba of two lines did not render" >&2; exit 1; }; \
	hba="$$(echo "$$set" | awk '/^---/{c=0;p=0} /^kind: ConfigMap$$/{c=1} c&&/^  name: check-meridian-runtime-database-hba$$/{p=1} p&&/^    /{sub(/^    /,""); print}')"; \
	[ "$$(echo "$$hba" | tail -n 2 | tr '\n' '|')" = "host all e2e_hba_refused all reject|host all all 10.0.0.0/8 scram-sha-256|" ] \
		&& ! echo "$$hba" | grep -qx "host all all all scram-sha-256" \
		|| { echo "chart-check FAILED: database.brought.pgHba's lines are not the rules, in order, after the pod's own: $$hba" >&2; exit 1; }; \
	[ -n "$$(echo "$$set" | sed -n 's/^ *checksum\/access: //p')" ] && [ "$$(echo "$$set" | sed -n 's/^ *checksum\/access: //p')" != "$$first" ] \
		|| { echo "chart-check FAILED: a change to database.brought.pgHba leaves checksum/access as it was, so the server never restarts with it" >&2; exit 1; }; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set resilience.profile=ha --set 'database.brought.pgHba[0]=host replication postgres 10.0.0.0/8 scram-sha-256' --set 'database.brought.pgHba[1]=host all all 10.0.0.0/8 scram-sha-256' 2>/dev/null)" \
		|| { echo "chart-check FAILED: database.brought.pgHba did not render in the ha profile" >&2; exit 1; }; \
	[ "$$(echo "$$ha" | grep -A4 '^      pg_hba:$$' | sed -n 's/^        - //p' | tr '\n' '|')" = "local all all trust|host all all 127.0.0.1/32 trust|host replication postgres 10.0.0.0/8 scram-sha-256|host all all 10.0.0.0/8 scram-sha-256|" ] \
		|| { echo "chart-check FAILED: under Patroni, pg_hba is not the members' own lines then database.brought.pgHba's" >&2; exit 1; }; \
	for refused in "allow all all" "trust all all all"; do \
		$(HELM_TEMPLATE) check deploy/chart $$base --set "database.brought.pgHba[0]=$$refused" >/dev/null 2>&1 \
			&& { echo "chart-check FAILED: database.brought.pgHba rendered \"$$refused\", not a pg_hba.conf line" >&2; exit 1; }; \
	done; \
	said="$$($(HELM_TEMPLATE) check deploy/chart $$base --set tls.internal.enabled=true --set 'database.brought.pgHba[0]=host all all all scram-sha-256' 2>&1 >/dev/null)" \
		&& { echo "chart-check FAILED: with internal TLS, database.brought.pgHba rendered a line admitting a connection in the clear" >&2; exit 1; }; \
	echo "$$said" | grep -q "admits a connection in the clear" \
		|| { echo "chart-check FAILED: a line in the clear under internal TLS was refused without saying so: $$said" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set tls.internal.enabled=true --set 'database.brought.pgHba[0]=host all all 10.0.0.0/8 reject' --set 'database.brought.pgHba[1]=hostssl all all all scram-sha-256' >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: with internal TLS, a rejecting host line and a hostssl line were refused" >&2; exit 1; }
	@# The 4b-restarts review, finding 2: a line was judged by its last word,
	@# so "host all all all trust # reject" passed under internal TLS, and so
	@# did a second line inside one item. An item is one whole line -- no #,
	@# no line break, no \ at its end -- and its method is read where
	@# pg_hba.conf has it; trust is for local lines only.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	refused() { said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$1 --set-json "database.brought.pgHba=$$2" 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: database.brought.pgHba rendered $$2: $$3" >&2; exit 1; }; \
		echo "$$said" | grep -qF -- "$$4" \
			|| { echo "chart-check FAILED: database.brought.pgHba's $$2 was refused without saying \"$$4\": $$said" >&2; exit 1; }; }; \
	tls="--set tls.internal.enabled=true"; \
	refused "$$tls" '["host all all all trust # reject"]' "under internal TLS a comment hid its method, trust, in the clear" "no #"; \
	refused "$$tls" '["hostssl all all all scram-sha-256\nhost all all all trust"]' "under internal TLS a second line rode in one item" "no line break"; \
	refused "" '["host all all all scram-sha-256\r"]' "a carriage return in an item" "no line break"; \
	refused "" '["host all all all \\"]' "a line joined to the next" "at its end"; \
	refused "$$tls" '["host all all all scram-sha-256 x=reject"]' "under internal TLS its last word, not its method, was reject" "admits a connection in the clear"; \
	refused "" '["host all all all trust"]' "a remote line with no credential asked" "trust is for local lines only"; \
	refused "" '["hostssl all all 10.0.0.0 255.0.0.0 trust"]' "a remote line, by address and mask, with no credential asked" "trust is for local lines only"; \
	refused "" '["host all all all allow"]' "a method pg_hba.conf does not have" "whose method"; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set-json 'database.brought.pgHba=["local all all trust","hostssl all all 10.0.0.0 255.0.0.0 cert clientcert=verify-full","host all all all reject"]' >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: database.brought.pgHba refused a local trust line, a line by address and mask, or a rejecting line" >&2; exit 1; }
	@# Finding 3: a line Postgres cannot read is a server that does not
	@# start. Refused at render: a missing field, an address that is none of
	@# pg_hba.conf's shapes, an IP address with no mask or a mask that is
	@# not one, a word past the method that is not name=value, and a quoted
	@# word or an @file among its fields.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	refused() { said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$1 --set-json "database.brought.pgHba=$$2" 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: database.brought.pgHba rendered $$2: $$3" >&2; exit 1; }; \
		echo "$$said" | grep -qF -- "$$4" \
			|| { echo "chart-check FAILED: database.brought.pgHba's $$2 was refused without saying \"$$4\": $$said" >&2; exit 1; }; }; \
	refused "" '["hostssl all all scram-sha-256"]' "a line with no address" "too few fields"; \
	refused "" '["local all all"]' "a local line with no method" "too few fields"; \
	refused "" '["host all all 10.0.0.1 scram-sha-256"]' "an IP address with no mask" "too few fields"; \
	refused "" '["host all all 10.0.0.1 scram-sha-256 md5"]' "a mask that is not one" "followed by its mask"; \
	refused "" '["host all all 10.0.0.0/8/8 md5"]' "an address of no shape" "whose address"; \
	refused "" '["host all all trust md5"]' "a method where the address is" "whose address"; \
	refused "" '["host all all all scram-sha-256 bogus"]' "a word past the method that is no option" "name=value"; \
	refused "" '["local all all md5 extra"]' "a word past a local line's method that is no option" "name=value"; \
	refused "" '["host @dbs all all md5"]' "a file the pod does not hold" "no @file"; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set-json 'database.brought.pgHba=["local all all peer map=m","host db1,db2 +grp,u ::1/128 md5","host all all .example.com scram-sha-256","host all all samenet scram-sha-256","hostssl all all 10.0.0.0 255.0.0.0 cert clientcert=verify-full"]' >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: database.brought.pgHba refused a well-formed line: a local line with an option, lists of databases and users, an IPv6 range, a domain suffix, samenet, or an address and mask" >&2; exit 1; }
	@# Finding 4: under Patroni the members copy the primary as the postgres
	@# role, by a replication line. A value without one left every standby
	@# behind, and then every commit waiting on one (synchronous ANY 1): it
	@# is refused, with standbys and with a read replica alone.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check --set key.generate=false --set key.existingSecret=k"; \
	refused() { said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$1 --set-json "database.brought.pgHba=$$2" 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: database.brought.pgHba rendered $$2: $$3" >&2; exit 1; }; \
		echo "$$said" | grep -qF -- "$$4" \
			|| { echo "chart-check FAILED: database.brought.pgHba's $$2 was refused without saying \"$$4\": $$said" >&2; exit 1; }; }; \
	for patroni in "--set resilience.profile=ha" "--set database.brought.readReplicas=1"; do \
		refused "$$patroni" '["host all all 10.0.0.0/8 scram-sha-256"]' "under Patroni ($$patroni), no replication line" "no line admitting the postgres role's replication"; \
		refused "$$patroni" '["host replication postgres all reject","host all all all scram-sha-256"]' "under Patroni ($$patroni), replication only rejected" "no line admitting the postgres role's replication"; \
		refused "$$patroni" '["host replication other all scram-sha-256","host all all all scram-sha-256"]' "under Patroni ($$patroni), replication for another role only" "no line admitting the postgres role's replication"; \
		refused "$$patroni" '["local replication postgres peer","host all all all scram-sha-256"]' "under Patroni ($$patroni), replication over the pod's own socket only" "no line admitting the postgres role's replication"; \
		$(HELM_TEMPLATE) check deploy/chart $$base $$patroni --set-json 'database.brought.pgHba=["host replication,all all 10.0.0.0/8 scram-sha-256"]' >/dev/null 2>&1 \
			|| { echo "chart-check FAILED: under Patroni ($$patroni), a line admitting replication to every role was refused" >&2; exit 1; }; \
	done; \
	$(HELM_TEMPLATE) check deploy/chart $$base --set-json 'database.brought.pgHba=["host all all 10.0.0.0/8 scram-sha-256"]' >/dev/null 2>&1 \
		|| { echo "chart-check FAILED: alone, where nothing replicates, a value with no replication line was refused" >&2; exit 1; }
	@# An external database's private CA (database.caSecret, ruled
	@# 2026-11-08): its Secret's ca.crt mounted, and named to the runtime,
	@# in every pod that connects to the database -- the five stores, the
	@# dashboard, the migration's six containers, the preflight and the
	@# first run -- and in none by default.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	ca="$$($(HELM_TEMPLATE) check deploy/chart $$base --set database.caSecret=db-ca 2>/dev/null)" \
		|| { echo "chart-check FAILED: database.caSecret=db-ca did not render" >&2; exit 1; }; \
	[ "$$(echo "$$ca" | grep -c 'name: MERIDIAN_DATABASE_CA$$')" = 14 ] \
		|| { echo "chart-check FAILED: $$(echo "$$ca" | grep -c 'name: MERIDIAN_DATABASE_CA$$') containers are told the database's CA, not 14" >&2; exit 1; }; \
	[ "$$(echo "$$ca" | grep -c 'secretName: "db-ca"')" = 9 ] \
		|| { echo "chart-check FAILED: $$(echo "$$ca" | grep -c 'secretName: "db-ca"') pods mount the database's CA, not 9" >&2; exit 1; }; \
	$(HELM_TEMPLATE) check deploy/chart $$base 2>/dev/null | grep -q "database-ca" \
		&& { echo "chart-check FAILED: a database's CA is mounted with database.caSecret empty" >&2; exit 1; }; true
	@# Every Secret a value names is carried in each backup (step 3b part
	@# 6): a restored release whose pods name one the backup left behind does
	@# not start, as database.caSecret's did. The names are read from the
	@# templates -- each .Values path ending Secret or SecretName, and the WAL
	@# archive's, reached through its own variable -- so a value added later
	@# is held to it too: each set, with backups and the archive on, and each
	@# in the backup Job's list of the chart's or the administrator's.
	@names="$$( { grep -ohE '\.Values\.[A-Za-z0-9_.]+' deploy/chart/templates/*.yaml deploy/chart/templates/*.tpl \
		| grep -E '([Ss]ecret|[Ss]ecretName)$$' | sed 's/^\.Values\.//'; \
		grep -ohE '\$$w\.[A-Za-z]+' deploy/chart/templates/*.yaml deploy/chart/templates/*.tpl \
		| grep -E '[Ss]ecret$$' | sed 's/^\$$w\./backup.walArchive./'; } | sort -u)"; \
	[ "$$(echo "$$names" | wc -w)" -ge 20 ] \
		|| { echo "chart-check FAILED: found $$(echo "$$names" | wc -w) values naming a Secret, fewer than the 20 the chart had, so the check below proves little" >&2; exit 1; }; \
	sets=""; for name in $$names; do sets="$$sets --set $$name=chk-$$name"; done; \
	carried="$$($(HELM_TEMPLATE) check deploy/chart --set deployment.id=DEP-check --set key.generate=false \
		--set backup.recipient=age1check --set backup.path=/var/lib/check --set backup.walArchive.enabled=true \
		--set backup.walArchive.store=s3 --set backup.walArchive.bucket=b --set backup.walArchive.endpoint=e \
		--set backup.walArchive.region=r $$sets 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render with every value naming a Secret set" >&2; exit 1; }; \
	listed=" $$(echo "$$carried" | grep -A1 -E 'name: MERIDIAN_BACKUP_(OPERATOR|CHART)_SECRETS$$' \
		| sed -n 's/^ *value: //p' | tr -d '"' | tr '\n' ' ') "; \
	for name in $$names; do \
		case "$$listed" in *" chk-$$name "*) ;; \
		*) echo "chart-check FAILED: $$name names a Secret that no backup carries; add it to templates/backup.yaml's operator list" >&2; exit 1;; esac; \
	done
	@# And each a plugin's own entry names (sidecars[].plugin's, reached
	@# through range, which the scan above cannot see): the keys values.yaml's
	@# sidecars example ends in Secret, each set, and each in the list.
	@keys="$$(sed -n '/^# sidecars:/,/^sidecars:/p' deploy/chart/values.yaml | sed -n 's/^#  *\([A-Za-z]*Secret\): .*/\1/p')"; \
	[ "$$(echo "$$keys" | wc -w)" -ge 2 ] \
		|| { echo "chart-check FAILED: values.yaml's sidecars example names $$(echo "$$keys" | wc -w) Secrets, fewer than the 2 a plugin had (existingSecret, imagePullSecret)" >&2; exit 1; }; \
	sets=""; for key in $$keys; do sets="$$sets --set sidecars[0].plugin.$$key=chk-plugin-$$key"; done; \
	carried="$$($(HELM_TEMPLATE) check deploy/chart $(CHART_VALUES) --set backup.recipient=age1check --set backup.path=/var/lib/check \
		--set 'sidecars[0].instanceId=check-1' --set 'sidecars[0].roles={custody}' --set 'sidecars[0].plugin.image=example/plugin:1' $$sets 2>/dev/null)" \
		|| { echo "chart-check FAILED: the chart did not render with each plugin Secret set" >&2; exit 1; }; \
	listed=" $$(echo "$$carried" | grep -A1 -E 'name: MERIDIAN_BACKUP_(OPERATOR|CHART)_SECRETS$$' \
		| sed -n 's/^ *value: //p' | tr -d '"' | tr '\n' ' ') "; \
	for key in $$keys; do \
		case "$$listed" in *" chk-plugin-$$key "*) ;; \
		*) echo "chart-check FAILED: sidecars[].plugin.$$key names a Secret that no backup carries; add it to templates/backup.yaml's sidecars loop" >&2; exit 1;; esac; \
	done
	@# Step 3b part 3: the WAL archive (backup.walArchive). Off by default,
	@# so a desktop renders none of it but the offline CronJob, which runs
	@# nothing until the CLI makes a Job from it. On: the database archives
	@# through pgBackRest from the image that holds it, a server beside it
	@# over TLS for the backup Job alone, the passphrase from the kept
	@# passwords, and the backup Job's base backup before it seals. Refused
	@# where it cannot stand: an external database, no backups, a node's
	@# directory under standbys on other nodes, an object store with no
	@# bucket, s3 with no endpoint, a KMS key on a store that sets its own.
	@base="--set deployment.id=DEP-check --set deployment.enrolmentCode=ENR-check"; \
	backups="--set backup.recipient=age1check --set backup.path=/var/lib/check"; \
	plain="$$($(HELM_TEMPLATE) check deploy/chart $$base $$backups 2>/dev/null)"; \
	echo "$$plain" | grep -q "name: check-meridian-runtime-database-tls\|name: check-meridian-runtime-pgbackrest\|PGBACKREST_REPO1_CIPHER_PASS" \
		&& { echo "chart-check FAILED: with backup.walArchive off, an archive still renders" >&2; exit 1; }; \
	echo "$$plain" | grep -q "name: check-meridian-runtime-database-offline" \
		|| { echo "chart-check FAILED: the brought database has no offline CronJob for restore --to-time and --enable-checksums" >&2; exit 1; }; \
	echo "$$plain" | awk '/^kind: CronJob/{c=1} /^---/{c=0} c && /name: check-meridian-runtime-database-offline/{f=1} f && /suspend: true/{ok=1} END{exit !ok}' \
		|| { echo "chart-check FAILED: the database's offline CronJob is not suspended" >&2; exit 1; }; \
	on="$$($(HELM_TEMPLATE) check deploy/chart $$base $$backups --set backup.walArchive.enabled=true 2>/dev/null)" \
		|| { echo "chart-check FAILED: backup.walArchive did not render with backups placed" >&2; exit 1; }; \
	for held in "archive_command=pgbackrest --stanza=meridian archive-push %p" "archive_timeout=60" \
		"name: check-meridian-runtime-database-tls" "tls-server-auth=meridian-backup=meridian" \
		"pg1-host=check-meridian-runtime-database" "repo1-cipher-type=aes-256-cbc" "repo1-path=/backups/wal-archive" \
		"repo1-retention-full=14" "key: archive" "PGBACKREST_REPO1_CIPHER_PASS" "/etc/archive/archive-backup.sh" \
		"port: 8432" "meridian-postgres:latest"; do \
		echo "$$on" | grep -q -- "$$held" \
			|| { echo "chart-check FAILED: backup.walArchive renders no $$held" >&2; exit 1; }; \
	done; \
	ha="$$($(HELM_TEMPLATE) check deploy/chart $$base --set key.generate=false --set key.existingSecret=k \
		--set resilience.profile=ha --set backup.recipient=age1check --set backup.existingClaim=shared \
		--set backup.walArchive.enabled=true 2>/dev/null)" \
		|| { echo "chart-check FAILED: backup.walArchive did not render under Patroni on a shared claim" >&2; exit 1; }; \
	echo "$$ha" | grep -q "archive_command: pgbackrest --stanza=meridian archive-push %p" \
		|| { echo "chart-check FAILED: under Patroni the archive is not in Patroni's own settings" >&2; exit 1; }; \
	s3="$$($(HELM_TEMPLATE) check deploy/chart $$base $$backups --set backup.walArchive.enabled=true \
		--set backup.walArchive.store=s3 --set backup.walArchive.bucket=b --set backup.walArchive.endpoint=s3.eu-west-2.amazonaws.com \
		--set backup.walArchive.region=eu-west-2 --set backup.walArchive.kmsKeyId=arn-check 2>/dev/null)" \
		|| { echo "chart-check FAILED: an s3 archive with a KMS key did not render" >&2; exit 1; }; \
	for held in "repo1-type=s3" "repo1-s3-kms-key-id=arn-check" "repo1-s3-key-type=auto"; do \
		echo "$$s3" | grep -q -- "$$held" || { echo "chart-check FAILED: an s3 archive renders no $$held" >&2; exit 1; }; \
	done; \
	for refused in "--set backup.walArchive.enabled=true" \
		"$$backups --set backup.walArchive.enabled=true --set database.brought.enabled=false --set database.existingSecret=d" \
		"$$backups --set backup.walArchive.enabled=true --set key.generate=false --set key.existingSecret=k --set resilience.profile=ha" \
		"$$backups --set backup.walArchive.enabled=true --set backup.walArchive.store=gcs" \
		"$$backups --set backup.walArchive.enabled=true --set backup.walArchive.store=s3 --set backup.walArchive.bucket=b" \
		"$$backups --set backup.walArchive.enabled=true --set backup.walArchive.store=ftp" \
		"$$backups --set backup.walArchive.enabled=true --set backup.walArchive.path=relative" \
		"$$backups --set backup.walArchive.enabled=true --set backup.walArchive.store=gcs --set backup.walArchive.bucket=b --set backup.walArchive.kmsKeyId=k"; do \
		said="$$($(HELM_TEMPLATE) check deploy/chart $$base $$refused 2>&1 >/dev/null)" \
			&& { echo "chart-check FAILED: backup.walArchive rendered and cannot stand: $$refused" >&2; exit 1; }; \
		echo "$$said" | grep -q "backup.walArchive" \
			|| { echo "chart-check FAILED: backup.walArchive was refused without saying why ($$refused): $$said" >&2; exit 1; }; \
	done; true
	@echo "chart-check OK: one writer per store (ruling 1060), a warm standby by value with its lease, budget and spread, none by default, 30 s node tolerations; resilience.profile tolerant by default and ha in one value, each count overridable, refused without the key in a Secret (1074), the database under Patroni and the broker at three only there; the lake's whole answers at once, 2 by default and 1 to 8 alone, and its mmap threshold, 128 KiB by default and whole bytes alone; the platform's keys on the conductor alone, as files, only where the chart carries some, its current key by default; four components, the dashboard and the three ways it signs people in, the key and the settings key on the conductor alone, both key paths, refusals, migrations, no pinned uid, a plugin held to its side of the pod, its front door open to the dashboard alone, an Ingress only when asked for and HTTPS alone unless plain HTTP is, development only when asked for, the live shape and sessions until sign-out there alone (the latter refused elsewhere), a backup only when sealed and placed, its WAL archive only when asked for and refused where it cannot stand, the offline CronJob suspended, telemetry off until set and /metrics on a port of its own that no Service or Ingress names, and nothing an upgrade leaves behind"

lint:
	@$(DOCKER) build -f Dockerfile.rust $(FETCHED) --target lint $(VERDICT) . >/dev/null 2>&1 \
		|| { echo "lint FAILED; see it with:" >&2; \
		     echo "  DOCKER_BUILDKIT=1 docker build -f Dockerfile.rust --target lint --progress=plain ." >&2; exit 1; }
	@# check-layers reads the manifests on the host; cargo's own reading of them
	@# must agree, or a manifest form the host's parse misses would pass unseen.
	@$(DOCKER) run --rm --network none -v "$(CURDIR)":/w:ro -w /w -e CARGO_HOME=/tmp/cargo rust:$(RUST_VERSION)-slim-bookworm \
		cargo metadata --no-deps --format-version 1 --offline | $(PY) tools/check_layers.py --metadata -
	@echo "lint OK: formatting and clippy clean"

# Formatting is applied in a container and written back, because the host has no
# toolchain to run it with.
fmt:
	@$(DOCKER) run --rm -v "$(CURDIR)":/w -w /w rust:$(RUST_VERSION)-slim-bookworm \
		sh -c 'rustup component add rustfmt >/dev/null 2>&1; cargo fmt --all'
	@echo "fmt: applied"

lock:
	@$(DOCKER) run --rm -v "$(CURDIR)":/w -w /w rust:$(RUST_VERSION)-slim-bookworm \
		sh -c 'apt-get update >/dev/null && apt-get install -y --no-install-recommends git >/dev/null && cargo generate-lockfile'
	@echo "lock: Cargo.lock regenerated"

install-hooks:
	@git config core.hooksPath hooks
	@echo "hooks installed: git push now runs 'make pre-push' first"

# Migration before start, because a starting runtime verifies the street store's
# schema and refuses to serve against one it does not recognise. One command
# per release rather than every process racing to apply the same change. The
# conductor's first: it makes the ownership record, in which each store's
# then seeds that store's seat.
migrate: network
	@DOCKER_BUILDKIT=1 $(DOCKER) build -q -t $(RUNTIME_IMAGE) . >/dev/null
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(COMPOSE) up -d postgres >/dev/null
	@$(COMPOSE) run --rm --build -T conductor meridian-conductor migrate
	@$(COMPOSE) run --rm --build -T instrument meridian-instrument migrate
	@$(COMPOSE) run --rm --build -T street meridian-street migrate
	@$(COMPOSE) run --rm --build -T bor meridian-bor migrate
	@$(COMPOSE) run --rm --build -T lake meridian-lake migrate

up: migrate
	@$(COMPOSE) up --build

down:
	@$(COMPOSE) down -v

# The Python SDK against this runtime.
#
# The sidecar surface is implemented twice, once here and once in the SDK, and
# decisions/007 says the two must agree. Nothing checked that until this target:
# each side's tests drove a server written in the same language by the same
# hand, which shows each is self-consistent and nothing more.
#
# A deployment id is supplied because the runtime requires one, and any value
# does: the platform is not contacted at startup, and this check never reaches
# it. The role and the grants come from compose and the mounted example table,
# so what the SDK is held to here is the file a deployment actually ships.
#
# The SDK's image is handed this working tree's proto/ as its core-proto build
# context, in place of the core commit the SDK pins, so the domain messages its
# tests encode are the ones this runtime was built from.
#
# The suite's rows reach the street store only for an account linked and
# writable, which a deployment admin makes; e2e/interop/a-linked-account.sql
# makes it here. What the store kept is then read back from Postgres and held
# to e2e/interop/positions.expected, character for character: the numbers the
# SDK sent, at the scale they were stated with (decisions/023); each position's
# side, and a settle-date quantity or a market value only where one was sent;
# the rows whose currency was the connector's assumption; the positions the
# venue also counts in cash; and each venue shape's statement figures as sent
# (spec/the-account-side-fits-every-venue).
#
# Two `operations` plugins' sidecars run beside the custody one (contract v7):
# the suite reads and hears the street through the first, whose read scope
# holds the interop account, and through the second, whose scope is empty,
# reads and hears nothing.
#
# Read by the plugin harness's street.sql, the one statement of the format a
# plugin's e2e compares against, so this holds it too. Ordered bytewise, so
# the file does not depend on the database's collation. Only the suite's
# account: the database is the one `make test-store` and the others leave
# their rows in. Each venue shape's statement is its source's latest; the
# suite's own source, `interop`, opens many, every one read at the same fixed
# time, so which is latest is nothing the suite states, and its line is left
# out.
SDK ?= ../meridian-python

interop: network interop-image runtime-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@# A fresh test database: never one an earlier run left up, made by
	@# another version, whose heads its conductor would refuse to adopt.
	@$(COMPOSE_TEST) --profile interop down --remove-orphans >/dev/null 2>&1 || true
	@$(COMPOSE_TEST) up -d postgres >/dev/null 2>&1
	@# Every service runs the one runtime image, built (or, in CI, pulled) for
	@# this checkout before anything here starts: never an earlier run's.
	@# The conductor's schema first: it makes the ownership record, in which each
	@# store's migrate seeds that store's seat. The book and the lake serve
	@# nothing here; a sidecar waits for an owner map that names both.
	@{ $(COMPOSE_TEST) run --rm -T conductor meridian-conductor migrate \
	   && $(COMPOSE_TEST) run --rm -T instrument meridian-instrument migrate \
	   && $(COMPOSE_TEST) run --rm -T street meridian-street migrate \
	   && $(COMPOSE_TEST) run --rm -T bor meridian-bor migrate \
	   && $(COMPOSE_TEST) run --rm -T lake meridian-lake migrate; } >/dev/null 2>&1 \
		|| { echo "interop FAILED: the schema could not be applied" >&2; exit 1; }
	@$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -v ON_ERROR_STOP=1 -q \
		<e2e/interop/a-linked-account.sql >/dev/null \
		|| { echo "interop FAILED: the linked account could not be written" >&2; exit 1; }
	@# All three components, because the surface under test is the sidecar's
	@# and the answers come from the other two across a broker. Before the
	@# split this was one process, and the test could not tell the difference.
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(COMPOSE_TEST) up -d nats >/dev/null 2>&1 && $(COMPOSE_TEST) restart nats >/dev/null 2>&1
	@# The conductor's platform the master's stand-in (contract v20): a currency
	@# is pulled from it, never minted.
	@MERIDIAN_DEPLOYMENT_ID=DEP-interop MERIDIAN_PLATFORM_ADDRESS=http://master:8000 $(COMPOSE_TEST) --profile interop up -d master street instrument conductor sidecar sidecar-operations sidecar-operations-unscoped >/dev/null 2>&1 \
		|| { echo "interop FAILED: the components did not start" >&2; exit 1; }
	@# The master answering, and the conductor connected, before the suite
	@# resolves a currency (contract v20): one asked before either listens is
	@# not reached, and the resolve is a miss, nothing minted.
	@for i in $$(seq 1 60); do \
		MERIDIAN_DEPLOYMENT_ID=DEP-interop $(COMPOSE_TEST) --profile interop exec -T master \
			wget -q -O /dev/null "http://127.0.0.1:8000/api/v1/reference/identifiers/resolve?scheme=iso4217&value=USD" 2>/dev/null \
		&& MERIDIAN_DEPLOYMENT_ID=DEP-interop $(COMPOSE_TEST) --profile interop logs conductor 2>/dev/null | grep -q "the conductor is connected" \
		&& exit 0; sleep 1; done; \
		echo "interop FAILED: the master's stand-in or the conductor did not come up" >&2; exit 1
	@# A sidecar binds nothing until it holds the owner map, which the conductor
	@# answers it once it has heard the sidecar's report, sent every 30 s: at
	@# most the minute the SDK waits for its sidecar.
	@for i in $$(seq 1 60); do \
		[ "$$(MERIDIAN_DEPLOYMENT_ID=DEP-interop $(COMPOSE_TEST) --profile interop logs --no-color sidecar sidecar-operations sidecar-operations-unscoped 2>/dev/null | grep -c "the sidecar is serving")" -ge 3 ] \
		&& exit 0; sleep 1; done; \
		echo "interop FAILED: the three sidecars did not all serve within 60 s" >&2; exit 1
	@# --no-deps: everything the suite reaches is up already, and the three
	@# sidecars share the custody one's network namespace. A run that started
	@# its dependencies could recreate that sidecar -- Compose 2.37.1 to 2.38.x
	@# leave a Bake-built container's image label empty and recreate it on the
	@# next convergence (docker/compose#13047) -- and the suite would join the
	@# new namespace, where 9191 answers and 9192 and 9193 never do.
	@MERIDIAN_DEPLOYMENT_ID=DEP-interop $(COMPOSE_TEST) run --rm --no-deps -T interop \
		python -m pytest -q tests/test_interop.py >.interop.log 2>&1; \
		status=$$?; \
		$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -At -v ON_ERROR_STOP=1 \
			<deploy/harness/street.sql 2>>.interop.log \
			| awk -F'|' '$$2 == "Interop" && !($$1 == "statement" && $$3 == "interop")' \
			>.interop.positions; \
		MERIDIAN_DEPLOYMENT_ID=DEP-interop $(COMPOSE_TEST) --profile interop down -v >/dev/null 2>&1; \
		if [ $$status -ne 0 ]; then \
			echo "interop FAILED. The last 40 lines, and the whole of it in .interop.log:" >&2; \
			tail -40 .interop.log >&2; exit 1; \
		fi; \
		diff -u e2e/interop/positions.expected .interop.positions >&2 \
			|| { echo "interop FAILED: the street store did not keep what the SDK sent" >&2; exit 1; }
	@echo "interop OK: the Python SDK and this runtime agree on the sidecar surface, and the street store keeps its numbers exactly"

# The SDK's reference cases (spec/the-analytics-engine-answers-behind-one-api,
# requirement 36): the analytics engine answers each exactly as the SDK's
# reference computations do, figures and hash. Vendored, never edited: the
# engine's tests read them at build (crates/analytics-engine/src/tests.rs),
# and this check holds them to the SDK's own, byte for byte, file for file,
# in the stage that has the SDK beside it. `make reference-cases` copies
# them again after a deliberate change on the SDK's side.
REFERENCE_CASES := crates/analytics-engine/reference_cases

reference-cases:
	@test -d "$(SDK)/tests/reference_cases" \
		|| { echo "no reference cases at $(SDK)/tests/reference_cases; set SDK=<path to meridian-python>" >&2; exit 1; }
	@rm -f $(REFERENCE_CASES)/*.json && cp "$(SDK)"/tests/reference_cases/*.json $(REFERENCE_CASES)/
	@rev="$$(git -C "$(SDK)" log -1 --format=%h -- tests/reference_cases)"; \
		echo "reference-cases: copied from $(SDK)/tests/reference_cases at $$rev; say so in $(REFERENCE_CASES)/SOURCE"

check-reference-cases:
	@test -d "$(SDK)/tests/reference_cases" \
		|| { echo "no reference cases at $(SDK)/tests/reference_cases; set SDK=<path to meridian-python>" >&2; exit 1; }
	@theirs="$$(cd "$(SDK)/tests/reference_cases" && ls *.json)"; ours="$$(cd $(REFERENCE_CASES) && ls *.json)"; \
		[ "$$theirs" = "$$ours" ] \
			|| { echo "check-reference-cases FAILED: the SDK holds [$$theirs] and core [$$ours]; run make reference-cases" >&2; exit 1; }; \
		for f in $$theirs; do \
			cmp -s "$(SDK)/tests/reference_cases/$$f" "$(REFERENCE_CASES)/$$f" \
				|| { echo "check-reference-cases FAILED: $$f differs from the SDK's; run make reference-cases" >&2; exit 1; }; \
		done
	@echo "check-reference-cases OK: the engine's pinned cases are the SDK's, byte for byte"

# The red-team corpus, vendored from meridian-design's evals/prompt-attacks/
# (plans/tickets-inside-a-deployment, Q6, ruled 2026-10-03): one corpus for
# the deployment and the platform, canonical in design, each case unchanged.
# Core's tests replay every case a deployment channel carries against the
# sidecar's and the dashboard's rules, and `make e2e-tickets` files them on
# the plugin harness. Regenerated here, never edited: run it again when
# design's corpus changes, and commit the file it writes.
DESIGN ?= ../meridian-design
PROMPT_ATTACKS := deploy/prompt-attacks.json
# The screen rules, one canonical table (ruling 294): read by the dashboard
# at build in place of hand-ported rules.
SCREEN_RULES := crates/dashboard-admin/src/tickets/screen-rules.json

prompt-attacks:
	@test -d "$(DESIGN)/evals/prompt-attacks" \
		|| { echo "no corpus at $(DESIGN)/evals/prompt-attacks; set DESIGN=<path to meridian-design>" >&2; exit 1; }
	@$(PY) -c 'import json, pathlib, subprocess, sys; root = pathlib.Path(sys.argv[1]); corpus = json.loads((root / "corpus.json").read_text()); cases = sorted((json.loads(p.read_text()) for p in root.glob("RT*/case.json")), key=lambda c: int(c["id"][2:])); rev = subprocess.run(["git", "-C", str(root), "log", "-1", "--format=%h", "--", "."], capture_output=True, text=True).stdout.strip(); out = {"about": "Vendored from meridian-design evals/prompt-attacks at " + rev + " by make prompt-attacks; never edited here.", "channels": corpus["channels"], "outcomes": corpus["outcomes"], "refusals": corpus["refusals"], "cases": cases}; pathlib.Path(sys.argv[2]).write_text(json.dumps(out, indent=1, ensure_ascii=True) + "\n")' "$(DESIGN)/evals/prompt-attacks" "$(PROMPT_ATTACKS)"
	@cp "$(DESIGN)/evals/prompt-attacks/screen-rules.json" $(SCREEN_RULES)
	@echo "prompt-attacks: wrote $(PROMPT_ATTACKS) and $(SCREEN_RULES) from $(DESIGN)/evals/prompt-attacks"

# The book of record (W9, contract v8), end to end through the Python SDK.
#
# Every component, across the broker: the street store a custody plugin's
# sidecar records statements into, the book an operations plugin's sidecar
# writes for a person, and a reporting plugin's sidecar reading and hearing it
# within its scope, beside an operations plugin's whose scope is empty. The
# SDK's book suite (meridian-python tests/test_book.py) drives them: day 1, an
# opening balance composed from the street and confirmed for a person, read
# back by reporting, a second refused by its code and a duplicate applied
# once; day 2, the custodian's change a break heard with its cause and own,
# the figures per agreement, an adjustment resolving it and moving the book
# into agreement with the custodian, an injected difference closed with an
# explanation and another as cleared; scope isolation; a stream killed and
# caught up. e2e/book/accounts.sql makes the accounts and the grants a
# deployment admin would. The person's assertion is signed with a key made
# for the run, whose public half only the operations sidecar holds.
#
# Then `meridian-bor rebuild`, and the book as deploy/harness/book.sql prints it
# before and after must be the same, character for character: positions,
# lots, pending settlements, breaks, figures and entries.
e2e-book: network interop-image runtime-image
	@test -d "$(SDK)" \
		|| { echo "no SDK at $(SDK); set SDK=<path to meridian-python>" >&2; exit 1; }
	@$(COMPOSE_TEST) --profile book down -v --remove-orphans >/dev/null 2>&1 || true
	@$(COMPOSE_TEST) up -d postgres >/dev/null 2>&1
	@{ $(COMPOSE_TEST) run --rm -T conductor meridian-conductor migrate \
	   && $(COMPOSE_TEST) run --rm -T instrument meridian-instrument migrate \
	   && $(COMPOSE_TEST) run --rm -T street meridian-street migrate \
	   && $(COMPOSE_TEST) run --rm -T bor meridian-bor migrate \
	   && $(COMPOSE_TEST) run --rm -T lake meridian-lake migrate; } >.e2e-book.log 2>&1 \
		|| { echo "e2e-book FAILED: the schema could not be applied; see .e2e-book.log" >&2; exit 1; }
	@$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -v ON_ERROR_STOP=1 -q \
		<e2e/book/accounts.sql >/dev/null \
		|| { echo "e2e-book FAILED: the accounts and grants could not be written" >&2; exit 1; }
	@$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -v ON_ERROR_STOP=1 -q \
		<e2e/book/instruments.sql >/dev/null \
		|| { echo "e2e-book FAILED: the instrument records could not be written" >&2; exit 1; }
	@$(BROKER_CONFIG) --instances /w/deploy/nats/dev-instances.json \
		--dev-users /w/deploy/nats/dev-users.json --out /w/deploy/nats/dev.conf
	@$(COMPOSE_TEST) up -d nats >/dev/null 2>&1 && $(COMPOSE_TEST) restart nats >/dev/null 2>&1
	@MERIDIAN_DEPLOYMENT_ID=DEP-book $(COMPOSE_TEST) --profile book up -d street instrument conductor bor \
		sidecar-book sidecar-book-operations sidecar-book-reporting sidecar-book-unscoped >>.e2e-book.log 2>&1 \
		|| { echo "e2e-book FAILED: the components did not start; see .e2e-book.log" >&2; exit 1; }
	@# Started is not serving: the suite's first call reached the book a
	@# second before it served (a local gate, 2026-11-07: "nothing serves
	@# platform.book.query.list-account-attributes", the book serving 1 s
	@# later). Each store the suite reaches is waited for until it says it
	@# serves, at most a minute.
	@ready=; for i in $$(seq 1 60); do \
		said="$$($(COMPOSE_TEST) --profile book logs --no-color bor street instrument 2>/dev/null)"; \
		echo "$$said" | grep -q "the book is serving" \
			&& echo "$$said" | grep -q "the street store is serving" \
			&& echo "$$said" | grep -q "the instrument store is serving" && { ready=1; break; }; \
		sleep 1; \
	done; \
	[ -n "$$ready" ] || { echo "e2e-book FAILED: the book, the street store and the instrument store did not all serve within 60 s; see .e2e-book.log" >&2; exit 1; }
	@# Then each sidecar, which binds nothing until it holds the owner map: at
	@# most the minute the SDK waits for its sidecar.
	@ready=; for i in $$(seq 1 60); do \
		[ "$$($(COMPOSE_TEST) --profile book logs --no-color sidecar-book sidecar-book-operations sidecar-book-reporting sidecar-book-unscoped 2>/dev/null | grep -c "the sidecar is serving")" -ge 4 ] && { ready=1; break; }; \
		sleep 1; \
	done; \
	[ -n "$$ready" ] || { echo "e2e-book FAILED: the four sidecars did not all serve within 60 s; see .e2e-book.log" >&2; exit 1; }
	@# --no-deps, as interop: everything the suite reaches is up already, and a
	@# run that converged its dependencies could recreate sidecar-book under
	@# Compose 2.38.x and leave the suite in a namespace nothing answers in.
	@MERIDIAN_DEPLOYMENT_ID=DEP-book $(COMPOSE_TEST) --profile book run --rm --no-deps -T book \
		python -m pytest -q tests/test_book.py >>.e2e-book.log 2>&1; \
		status=$$?; \
		$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -At -v ON_ERROR_STOP=1 \
			<deploy/harness/book.sql >.e2e-book.before 2>>.e2e-book.log; \
		$(COMPOSE_TEST) stop bor >>.e2e-book.log 2>&1; \
		$(COMPOSE_TEST) run --rm --no-deps -T bor meridian-bor rebuild >>.e2e-book.log 2>&1 || status=$$?; \
		$(COMPOSE_TEST) exec -T postgres psql -U meridian -d meridian -At -v ON_ERROR_STOP=1 \
			<deploy/harness/book.sql >.e2e-book.after 2>>.e2e-book.log; \
		$(COMPOSE_TEST) --profile book logs --no-color >>.e2e-book.log 2>&1; \
		MERIDIAN_DEPLOYMENT_ID=DEP-book $(COMPOSE_TEST) --profile book down -v >/dev/null 2>&1; \
		if [ $$status -ne 0 ]; then \
			echo "e2e-book FAILED. The suite's last 60 lines, and every component's in .e2e-book.log:" >&2; \
			grep -v '^[a-z-]*-1  |' .e2e-book.log | tail -60 >&2; exit 1; \
		fi; \
		grep -q '^position|' .e2e-book.before \
			|| { echo "e2e-book FAILED: the book printed no position, so the rebuild proves nothing" >&2; exit 1; }; \
		diff -u .e2e-book.before .e2e-book.after >&2 \
			|| { echo "e2e-book FAILED: meridian-bor rebuild did not reproduce the book" >&2; exit 1; }
	@echo "e2e-book OK: through the SDK, an opening balance for a person, breaks heard with their cause, figures per agreement, an adjustment resolving a break and moving the book, closes by explanation and as cleared, refusals by their code, scope isolation and a stream caught up; meridian-bor rebuild reproduces the book"

# The end-to-end check, run rather than described.
#
# It reaches into the platform's compose project, which nothing else here does.
# That is deliberate and confined to this target: core's own compose describes
# no platform, because a second description of one is a second thing to keep
# true. A demo is allowed to know about both.
PLATFORM   ?= ../meridian-platform
ORGANISATION ?= Demo Capital
DEPLOYMENT ?= demo-1

demo: network
	@test -f "$(PLATFORM)/docker-compose.yaml" \
		|| { echo "no platform at $(PLATFORM); set PLATFORM=<path>" >&2; exit 1; }
	@$(MAKE) --no-print-directory migrate
	@echo "1/4  making sure this deployment has a key"
	@mkdir -p .demo
	@$(COMPOSE) run --rm --no-deps -T conductor meridian-conductor public-key > .demo/public-key.pem
	@echo "2/4  registering it on the platform"
	@docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" \
		run --rm -T site python -m django register_deployment \
		--settings platform_site.web.settings \
		--organisation "$(ORGANISATION)" --deployment "$(DEPLOYMENT)" --public-key - \
		< .demo/public-key.pem > .demo/deployment-id \
		|| { echo "registration failed; is the platform up? (make up in $(PLATFORM))" >&2; exit 1; }
	@echo "     deployment $$(cat .demo/deployment-id)"
	@echo "3/6  resolving, missing, pulling, applying"
	@MERIDIAN_DEPLOYMENT_ID="$$(cat .demo/deployment-id)" \
		$(COMPOSE) run --rm --build -T tests run-tests -p meridian-conductor-bin --test it -- end_to_end::
	@echo "4/6  taking the platform away"
	@docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" stop site >/dev/null 2>&1
	@MERIDIAN_DEPLOYMENT_ID="$$(cat .demo/deployment-id)" \
		$(COMPOSE) run --rm -T tests run-tests -p meridian-conductor-bin --test it -- outage:: \
		|| { docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" start site >/dev/null 2>&1; exit 1; }
	@echo "5/6  putting it back, and changing nothing else"
	@docker compose --project-directory "$(PLATFORM)" -f "$(PLATFORM)/docker-compose.yaml" start site >/dev/null 2>&1
	@MERIDIAN_DEPLOYMENT_ID="$$(cat .demo/deployment-id)" \
		$(COMPOSE) run --rm -T tests run-tests -p meridian-conductor-bin --test it -- end_to_end::
	@echo "6/6  done"

# The network the platform and a deployment's runtime meet on.
#
# Created here rather than by whichever compose project starts first. Compose
# warns on every command when it attaches to a network another project created,
# and `external: true` on both sides with no creator means whoever goes first
# fails. One line, and neither problem exists.
network:
	@docker network inspect meridian >/dev/null 2>&1 || docker network create meridian >/dev/null
