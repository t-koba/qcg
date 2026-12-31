# Operations Guide

## Distribution layout

Keep `bin/qcg` next to `share/qcg/`. The bundle contains the `generator` demo,
unified provider registry, documentation, third-party notices, qcg terms-status
notice, and SBOM. qcg's own terms are not yet declared; the status notice and
product metadata in the SBOM state this without declaring a license. The
registry contains LLM `[[provider]]` rows, REST search `[[search_provider]]`
rows, and generic `[[mcp_server]]` rows. Test fixtures and frontend source are
not distributed.

Validate a bundle and start the loopback server:

```bash
./bin/qcg validate ./share/qcg/generators/generator
./bin/qcg serve --bind 127.0.0.1 --port 8080 \
  --runs-dir /var/lib/qcg/runs \
  --max-active-runs 8 \
  --run-store shared-filesystem
```

Open `/api/generators/generator/assets/ui/index.html` for the bundled SPA.

## Production topology

qcg uses the selected listener as-is. Set `API_TOKEN` when optional
instance-level bearer authentication is wanted. In production, qid may issue
user tokens while qpx terminates TLS, enforces
identity, and proxies accepted requests to the loopback qcg listener. The
three products remain independently deployed binaries.

qcg's bearer token authenticates the instance, not a user or run owner. One
deployment configures a single token per instance (`--api-token` /
`API_TOKEN`); there is no per-user or per-run token table inside qcg.
Use it behind a trusted shared boundary, or deploy separate qcg instances and runs directories
for trust domains that require isolation. See `docs/security.md` (trust
boundary) and `docs/http-server-guide.md` (bearer + CORS) for the full
boundary. Platform filesystem boundaries differ by OS: Unix uses
handle-relative `O_NOFOLLOW` traversal with directory fsync, Windows uses
canonicalize-based checks, and non-Unix targets map modes onto the read-only
flag only — see `docs/security.md` "Platform guarantees" for the normative
definition. The default `exclusive` run store
takes one directory lock. `shared-filesystem` enables active-active services
when the underlying storage provides coherent file reads and reliable shared
and exclusive advisory locks. The runs directory is QCG-managed: use QCG
commands and APIs for changes, not manual additions, edits, or removals (including
hidden coordination files). The only exceptions are the offline
[journal identity conversion](#pre-install-journal-identity-conversion) and
the offline [run-journal conversion](#pre-install-run-journal-conversion).
Stop all peers before restoring a store from backup
or upgrading from a version that does not maintain the membership generation.
Shared-mode startup fails if its coordination metadata cannot be initialized.
Run-level leases prevent duplicate execution. Abandoned work is rescanned every
5 seconds by default (`SHARED_RESCAN_SECS`, default `5`, range `1..=3600`), and
non-owner services follow the durable journal for SSE delivery (roughly the
`JOURNAL_POLL_INTERVAL_MS` cadence, 250 ms by default, rather than the rescan
interval). Each process
carries an owner id; answers, approvals, and cancel requests are journaled
durably (`user_answered`, `user_confirmed`, `user_cancel_requested`) so the
owner merges peer progress on refresh and resumes answered prompts. Cancel
from a non-owner is normally observed on the next successful shared-store
rescan (5 seconds by default), not within a hard time bound: per-run read
failures retry on later scans, while full refresh failures back off to 2,
4, up to 64 rescan intervals.

The server default is eight concurrently executing API runs. Set
`--max-active-runs` or `MAX_ACTIVE_RUNS` to change the process-local limit.
Accepted work above that limit remains queued durably. Runs waiting for user
input or side-effect confirmation release their slot until resumed. All runs in one process share the configured LLM and
search provider runtimes and provider HTTP clients, so provider quotas and
credentials are shared. MCP OAuth token managers are shared by profile, but
each run owns an independent MCP protocol session.

API runs use a UUID-based run ID with `meta/journal.jsonl`, its
`meta/journal-identity.json` sidecar, `workspace/`, and
a pinned `generator-package/` tree inside each run directory below `--runs-dir`.

Direct runs also reject a second
concurrent invocation targeting the same output directory. Direct (`qcg run`)
executions share the process execution permits with API runs, and warn when
their runs directory is owned by a live server, whose `max_active_runs`
otherwise does not apply across processes. A periodic resumer retries queued
runs that lost their engine task and runs whose pre-execution journal
observation failed. It also retries suspended runs only after pre-execution
host-cgroup or container-effect reconciliation fails; healthy suspended runs
are not periodic replay candidates. A failed reconciliation remains
nonterminal, and execution does not resume until a later attempt succeeds.
`QUEUED_RESUMER_SECS` controls the retry cadence (default 5 s, range 1..=3600).
Queue admission time and position are visible on run snapshots while queued.

Direct `qcg run` handles Ctrl-C (SIGINT), and on Unix SIGTERM, by cancelling
that run and waiting for its existing child-process cleanup and terminal
`run_canceled` journal event before exiting unsuccessfully. This applies to
ordinary and `--json` execution; JSON mode does not bypass cancellation.
Catchable signals are not crash recovery: SIGKILL and process crashes cannot
run this cleanup or guarantee a terminal journal event. A trusted-host command
or MCP stdio process may also outlive qcg; see [host-process crash-recovery
limits](host-process-crash-recovery.md).

## Pre-install journal identity conversion

Journal, summary and artifact reads and fork execution use the admission
record in `meta/journal-identity.json`, not today's generator files or
deployment settings. Forks preserve the source run's bounds for child writes,
replay and output collection. Missing or invalid records are refused, even if a
generator is available. Loading a contract for execution still requires
verification.

Before installing, **rewrite existing identity-only sidecars** as well as
creating missing ones. This offline conversion is the only permitted manual
store edit. Do not guess any value: if the original contract, policy or
identity cannot be established, stop; the run cannot be converted safely.

1. Stop every writer on every host and keep them stopped through installation.
2. For each affected run, take the first `run_queued` or `run_started` event in
   `meta/journal.jsonl` in file order. Copy its nonempty `generator_path` and
   `contract_sha256`, and `package_sha256` (use `null` if absent). For a
   direct run, resolve relative paths against the admission working directory.
   Obtain the admitted contract from the verified `generator-package` copy
   or the original direct source or backup. Verify the package digest when
   present and the contract digest before using any limits.
3. Add `read_bounds` to those three keys. Reproduce the **admission-time**
   deployment ceilings and defaults, not the current ones. The reference
   conversion is `engine::RunReadBounds::from_manifest_with_operational_limits`
   on the verified manifest with those operational limits. For forks copy the
   source admission's bounds. Include every field below; numbers are positive
   integers, sizes in bytes:
   - `journal`: `max_event_bytes`, `max_total_bytes`, `max_event_count`,
     `max_state_bytes`, `scan_window_bytes`, respectively from `[runtime]`
     `journal_event_limit_bytes`, `journal_total_limit_bytes`,
     `journal_event_count_limit`, `state_limit_bytes`, `journal_scan_window_bytes`.
     Resolve omissions using the admitting build's defaults (8 MiB, 64 MiB,
     1,000,000, 16 MiB, 1 MiB respectively in this build).
   - `audit_event_bytes`, `audit_total_bytes`, `audit_event_count`: effective
     audit limits (journal event default, `[audit].max_bytes` or 64 MiB,
     `[audit].max_events` or 1,000,000 in this build).
   - `output`: `file_bytes`, `total_bytes`, `artifact_count`, respectively
     from `[runtime]` `output_file_limit_bytes`, `output_total_limit_bytes`,
     `output_artifact_limit`. For each, reject an explicit value exceeding
     the corresponding `operational_limits` ceiling. Use the ceiling when
     omitted and explicit JSON `null` only when both were unset.
4. Write UTF-8 JSON (at most 1 MiB) to a temporary file in the same `meta/`
   directory, flush and close it, and atomically rename it over
   `journal-identity.json`. Reopen and verify the identity and all bounds
   against the admission evidence. Leave the journal unchanged.

## Pre-install run-journal conversion

The strict reader accepts only the current journal schema and explicit
`elapsed_budget_mode` on `run_queued` and `run_started`. `run_started` and
`run_resumed` also require a versioned `step_budget_baseline`. Do not let the
reader reinterpret qcg-owned schema-1/2 journals: convert them offline before
installing or starting this version. The converter records schema-1's
historical wall-clock mode explicitly; schema 2 must already contain its
pinned mode. Missing or unsupported mode values and budget histories that
cannot prove exact usage are refused unchanged.

1. Stop all writers to the store, including every service, server and direct
   engine process on every host. Keep them stopped through conversion.
2. If an affected run lacks a current `meta/journal-identity.json`, complete the
   [journal identity conversion](#pre-install-journal-identity-conversion)
   first; the command resolves that run's bounded journal limits from its
   admission sidecar.
3. For each affected run, convert its journal in place:
   ```bash
   qcg runs migrate-step-budget --runs-dir /var/lib/qcg/runs <run-id>
   ```
   The command holds the run's exclusive journal lock, upgrades supported
   identity entries to the current schema, adds only provable missing budget
   baselines, validates the complete converted journal through the typed fold,
   and publishes it with the atomic file writer. For a checkpoint fork, it
   also verifies that the conversion leaves every byte in the committed
   journal prefix unchanged; it never re-signs a fork tree.
4. The command refuses histories without exact ledger proof and leaves them
   byte-for-byte unchanged: a legacy `run-entry` interval whose
   `budget_charged` total differs from its `step_started` count, and any
   `step_retry` or `foreach_iteration` before the first present baseline.
   Conversion is atomic but never reconstructs retry or foreach charges, so
   a refused journal must be retained and handled manually outside the new
   reader; do not edit it by hand. If a checkpoint fork is refused because its
   committed prefix would change, move the entire unchanged run directory to
   an offline archive outside the configured runs directory. Do not rewrite
   its commit manifest or edit the journal. Install or start the strict reader
   only after every retained run either converts cleanly or is accounted for
   outside the reader.

## Pre-install host-cgroup binding conversion

The current host-cgroup reader accepts only schema v2. If the store contains
v1 `meta/host-cgroup.json` files, stop every qcg writer on every host and keep
them stopped through conversion. List candidate files with
`find /var/lib/qcg/runs -path '*/meta/host-cgroup.json' -type f -print`, then
invoke the command once for each corresponding run id:

```bash
qcg runs migrate-host-cgroup --runs-dir /var/lib/qcg/runs <run-id>
```

This Linux-only offline command parses the record as a typed schema, validates
its run, nonce and root identity, and atomically rewrites only a valid Bound v1
record to v2. It never cleans a cgroup. Duplicate or unknown fields, `prepared: true`,
unsupported versions and invalid identity are refused without changing the
file. Keep refused runs outside the new reader and handle them separately;
install or start the v2-only reader only after every retained record is
converted or accounted for outside the store.

## Host-process crash containment configuration

Linux cgroup-v2 crash recovery for `trusted_host` commands and host MCP stdio
is opt-in via `QCG_HOST_CGROUP_PARENT`, the already-delegated parent beneath
`/sys/fs/cgroup` (for example `/sys/fs/cgroup/qcg.slice`). Unset or blank is
the default: launches keep their existing live process-group cancellation
with no crash-cleanup claim. A present-but-invalid value fails before any
host launch. The parent must already be delegated to the qcg user with
writable `cgroup.procs`, readable occupancy, and usable per-run `cgroup.kill`;
no controllers or writable `cgroup.subtree_control` are required; qcg never creates,
chowns, or sudoes beneath a shared root at runtime. When enabled, each run
execution binds a unique `qcg-<run>-<nonce>` root recorded in
`meta/host-cgroup.json`, children self-place before payload execution, and
reconciliation under the execution lease precedes `Started` replay/refusal,
recovery, deletion, and retention GC, killing the whole root via
`cgroup.kill` and confirming `populated 0`. A changed nonempty configured parent
refuses reconciliation; unset still uses persisted identity. Trusted host execution is not a
hostile-code sandbox; use containers for untrusted code. The
`Started`-operation gate retains unresolved evidence, not a complete process
inventory. See [host-process crash-recovery limits](host-process-crash-recovery.md)
for the full boundary. Container daemon timeout settings below do not enable
host process cleanup.

## Container daemon operation policy

Container daemon budgets are deployment policy, shared by engine command
execution and container-isolated MCP sessions. Configure them only through
these startup environment variables (seconds):

| Variable | Default | Applies to |
| --- | ---: | --- |
| `CONTAINER_CREATE_TIMEOUT_SECS` | 600 | Managed instance create/init |
| `CONTAINER_START_TIMEOUT_SECS` | 120 | Managed start and readiness (each) |
| `CONTAINER_ADMIN_TIMEOUT_SECS` | 60 | Daemon discovery and configuration (each command) |
| `CONTAINER_STOP_TIMEOUT_SECS` | 30 | Cleanup stop/kill/delete/rm (each command) |
| `CONTAINER_RECLAIM_SETTLE_SECS` | 10 | Wait before the final absence re-check of an orphaned effect ([container recovery](container-crash-recovery.md)) |

Every value must be an integer in **1..=3600**; unset selects the documented
operation default. Malformed (including empty or non-Unicode), zero,
overflowing, and out-of-range values fail closed before server bind and before
CLI execution starts. The CLI resolves the bundle for `run` except `--plan`,
`eval`, `runs replay/fork`, and `serve`/`dev`. Non-executing operations such
as `qcg models`, `qcg runs invalidate`, `qcg runs delete`, and
`qcg runs export` do not validate or consume daemon policy; service construction
uses defaults. Unrelated commands such as `qcg new` are unaffected.
Startup resolves one frozen bundle and passes it through execution service,
engine command gateways, and MCP runtimes. Operations never reread these
variables; change them and restart to apply a new deployment policy.

Every provision/session captures the bundle before daemon side effects,
including partial provisions. Normal awaited teardown, synchronous teardown,
detached Drop cleanup, and inline cleanup after thread-spawn failure use that
same captured stop budget. A failed stop/kill still attempts delete/rm;
a failed cleanup retains the existing reporting/retry semantics.

If a timed-out daemon client must be killed, cleanup may spend up to an
additional **100 ms per client** on local process reaping after the daemon
operation deadline. Any direct client still unreaped is retained and reported
as outstanding by the shutdown cleanup join; the process reaping allowance
does not change the configured server shutdown wait budget. Descendants of a
daemon client are outside local reaping ownership.

These values do not belong in generator contracts, MCP profiles, per-run
requests, or workload timeouts. Docker-compatible backends keep one-shot
`run` with their existing workload timeout, not the managed create/start
budgets; the stop budget applies only to cleanup. Readiness probes retain
their 500 ms retry cadence, and the start budget also bounds a stuck probe.
Server drain/settlement budgets are independent and unchanged: raising daemon
budgets does not lengthen shutdown deadlines or guarantee cleanup finishes
before those deadlines. Inspect reported cleanup failures/outstanding work.

## Search operation

Web search is contract-level opt-in. A contract must declare a `web.search`
agent tool and may select only its `provider`, `max_results`, and `max_calls`;
the selected `[[search_provider]]` profile supplies endpoint, request/response
mapping, and authentication. The bundled REST profile is `tinyfish-api`; there
is no implicit search profile or fallback. A tool may omit `provider` only when
the registry explicitly configures `[default].search`; no default ships enabled.

The profile host must be listed in `permissions.network`. The bundled TinyFish
REST profile requires `TINYFISH_API_KEY` in the qcg process environment.
Missing profiles or credentials fail explicitly.

## MCP operation

MCP is a generic contract-level capability. A generator declares a `mcp` agent
tool with a model-visible alias plus fixed `server`, `tool`, `max_calls`, and
`side_effects` fields. The runtime resolves the server profile from
`[[mcp_server]]`, connects over Streamable HTTP or stdio, discovers the remote
input schema, and validates every call. The bundled `tinyfish` profile uses
Streamable HTTP and OAuth and does not require a TinyFish API key; it is
separate from `tinyfish-api` and must first be authorized from the loopback
Connections panel.

Streamable HTTP profiles require each `allowed_hosts` entry in the contract's
`permissions.network`. Stdio profiles require the exact `command` vector in
`permissions.commands`; their child environment is cleared and receives only
`PATH`, configured non-sensitive `env`, and explicitly mapped `env_from` values.
Each profile also carries an operator-owned `allowed_destinations` ceiling for
server-side fetch (hosts extracted from absolute HTTP(S), protocol-relative,
and schemeless hostname/IP target values; ambiguous destination slots refuse).
The ceiling is empty by default and denies every extracted host. To allow a
fetch destination, add its host to the server's row in `providers.toml` and restart
qcg; tightening the list applies retroactively to resumed calls. A row may
additionally configure a fallback-only `destination_decider` command plus
bounded `destination_decider_timeout_seconds` for a static miss the per-tool
narrowing admits; the decider takes hosts-only input, must answer strict
`{v,allow}`, denies fail-closed, and its verdict is journaled as
`mcp_destination_decision` with fresh re-invocation on resume. Denials are
`Refused` `tool_call` failures naming the offending host, and the extracted
hosts ride the `operation_started` details alongside the argument summary for
audit. A row may also list `non_network_tools` (default empty): exact remote
tool names the operator has verified never fetch URLs or hosts. Only those
tools skip destination extraction at validation and execution; all others stay
fail-closed. This is an operator trust assertion about the remote tool, not a
parser change — declare a tool only after verifying its implementation.
OAuth credentials use the OS keyring by default. Keyring entries live in the session's unlocked login collection (the Linux Secret Service default collection), not in a backable file, and do not survive container restart by themselves; WSL has no default collection. The SPA Connections panel
starts authorization on a loopback server, while the process-level token
manager is shared by profile across runs. A headless host without an unlocked provider fails closed with an actionable OS-keyring-unavailable error; either run an unlocked provider or accept `oauth_store = "memory"` plus loopback re-authorization after every restart. Each run has its own bounded MCP
connection, timeout, cancellation token, and close operation. The client
prefers the 2026-07-28 `server/discover` lifecycle and explicitly supports the
2025-11-25 lifecycle for older servers.

Operational bounds are 120 seconds per MCP operation and 4 MiB per profile
response by default, with at most 100 discovery pages and 256 KiB per
discovered schema plus structural complexity limits. MCP side effects use the same `none`, `confirm`,
`dry_run_first`, and `allowed` policy as other agent tools; confirmation pauses
the run and releases its execution slot. qcg advertises the current MCP Tasks
extension and polls accepted tasks within the profile timeout. Multi-round-trip
`input_required` responses that need user input or URL consent use the durable
generator HITL boundary when the receiver supports it. Direct elicitation resumes
the original call with its request state. To resume a task across sessions,
qcg requires an exact match to the saved endpoint and credential identity. For
stdio and OAuth, qcg has no stable recipient identity: only the live session
that received the task can resume its in-memory handle. That binding is lost
when the handle is reloaded, and resumption is not possible once the session
closes. OAuth ordinary HTTP requests still recover expired protocol sessions,
but recovery makes all handles from the expired session stale, even when the
connection stays open. An OAuth task request that finds an expired session is
not retried. If qcg cannot verify the recipient, it fails closed before sending
the saved task ID and does not replay `tools/call`; tasks started on the
replacement session receive a new binding. qcg uses `tasks/get` and sends
`tasks/update` only for the exact request shown to the user.
Deprecated MCP sampling is not exposed.

Task cancellation is cooperative and best effort. During polling qcg can
request cancellation through the live session. After a run pauses for task
input, qcg closes that session. On cancellation, including after a service
restart, qcg settles the run locally and makes at most one `tasks/cancel`
attempt (up to five seconds including connect and close) if it can verify the
private task record and open a fresh Streamable HTTP session to the same
configured endpoint with the same static identity. This works only if the
server still recognizes the task across sessions. qcg does not relaunch stdio
servers for paused cancellation, reconnect OAuth profiles without a stable
identity pin, or use unpinned handles. It never replays `tools/call` or sends
`tasks/update` to cancel. An unavailable session, a failed request, or a
service crash before the attempt does not undo local cancellation. Even a
server acknowledgement would not prove that the remote work stopped.

## Run invalidation

A run that completed successfully can later be found wrong. Use
`qcg runs invalidate <id> --reason "..." --actor-label "quality-review"`, or
`POST /api/runs/{id}/invalidation` with those JSON fields. Only durable success
qualifies; invalidation never changes `Succeeded`, appends an execution event,
or changes the journal sequence/outcome. It writes one immutable
`meta/invalidation.json` containing run id, reason, descriptive actor label,
and `invalidated_at` timestamp. Actor labels are not authenticated identities.
The HTTP authority is identical to run deletion, including disabled-auth mode.
Reason (4096 UTF-8 bytes maximum) and actor label (128 bytes maximum) must be
nonblank and control-free. Identical retries return the original record;
different values conflict. No un-invalidate is provided.

`latest_success` skips invalidated results, falling back to an older success.
A pinned `run_id` refuses with the recorded reason before other eligibility
checks. `latest_terminal` keeps selecting the newest terminal run and refuses
an invalidated selection rather than falling back. Already-persisted run-ref
material is unaffected on resume. Forking remains possible and creates an
independent run with no inherited invalidation.

Status, lists, CLI summaries, and bundle snapshots expose the structured record.
Readers bypass the execution-journal cache for this metadata. Corrupt,
unreadable, linked, or mismatched records fail closed for status and source
selection; do not remove or edit the sidecar to restore eligibility. Journals,
artifacts, and audit evidence are preserved. Invalidation does **not** change
retention budgets or expiry: these runs still count as successful terminal
runs, age out normally, and can be explicitly deleted. Export a bundle before
deletion when evidence must survive.

Invalidation, service deletion, automatic GC, and CLI deleting GC coordinate
through the stable store-level `.maintenance.lock`; service deletion and GC
acquire it before coordination leases. Preemption acquires a fixed-sharded
`.handoff-shards/` lease before canceling a victim and holds it through durable
requeue. Service deletion and GC probe admission, handoff, and execution
leases, then recheck terminal state immediately before removal; the admission
shard prevents same-ID creation from racing deletion.
A contended deletion reports a retryable conflict; service GC skips contended
candidates rather than waiting. Maintenance, admission, and handoff
coordination files live outside run directories; shard counts are fixed.
Per-run execution locks live in run metadata. Never manually unlink coordination
files while any process uses the store. Only exact-key idempotency gates have
automated registry-protected reclamation, described below.
Publication syncs a same-directory temporary file, atomically renames it to
the authoritative name without replacement under the store lease, and syncs
the directory on Unix. A crash before publication leaves only an ignored
staging file; after publication, readers see the complete record. Exact retries
can safely inspect that record and return the original metadata.

## Run retention

One retention mechanism serves every sweep path: `qcg serve`'s periodic task,
the sweep that precedes `qcg run`, and the manual `qcg runs gc`. Its budget is
resolved once from the deployment environment. `keep` (default 50) retains the
newest nonfailed terminal runs (success, canceled, or interrupted); failed
runs do not consume that budget and are governed only by the separate
`keep_failed` budget (default 10). An explicit `--keep`/`--keep-failed`
overrides the resolved count for that sweep. With defaults, a sweep may retain
up to 50 unpinned nonfailed terminal runs plus 10 unpinned failed runs, in
addition to any runs protected by idempotency or live coordination leases.

Expiry comes from the run's journal: when the contract declared a retention
window, the run recorded it when it started, and a sweep expires that run on
the recorded window — an unpinned, inactive run past its window is collected even when the count
budget would keep it, while a run inside its window is still governed by the
count budgets. Without a declared window only the count budgets apply. A
sweep never consults today's contract, because it cannot reconstruct the
policy the run originally ran under.

Destructive GC acquires store maintenance internally. Callers already holding
maintenance use that lease's store-bound sweep method, which does not reacquire
it; service background cleanup and automatic CLI cleanup retain their existing
skip-on-contention behavior. Dry-run sweeps do not require maintenance.

Idempotency associations take precedence over those run count/age budgets.
A physically present canonical `<runs-dir>/idempotency/<sha256>.json` Ready pins
its run, including after logical replay TTL, until the existing record-expiry
writer removes it. This lag does not extend replay. Unresolved
`<sha256>.pending.json` pins regardless of age; only an exact Ready match on
key, digest, run ID and generation resolves Pending, leaving Ready as the pin.
An expired unresolved Pending conflicts with a different digest; its timestamp
permits same-digest adoption but never replacement by age.
Request-triggered expiry and the resident sweep retire that exact Pending and
attempt to sync its removal before unlinking Ready; a Pending unlink or
directory-sync error keeps Ready for retry. Ambiguous Pending remains unresolved
regardless of age.
Each key pins independently. Pinned runs do not consume terminal keep slots;
GC skips them and explicit service/HTTP deletion refuses with `409`.

While holding `.maintenance.lock`, deletion reads a complete canonical ref
snapshot under `.idempotency.lock`, then releases the metadata lock before
probing run admission, handoff and execution or removing any directories.
Pending publication tries maintenance before metadata, returning retryable
`503` if maintenance is busy; existing mutation targets are revalidated there.
Replay holds run admission across the final Ready identity/TTL validation and
bounded snapshot reads; an initial keyed response takes that guard before
Ready publication. There is no persistent pin/index state. All shared-store
writers must honor this order: stop/join old peers and in-flight writers before
upgrade; mixed-version fencing and power-loss safety are not provided.

The canonical scan independently counts all top-level idempotency entries
against the configured directory scan cap and uses the existing 64 KiB
per-record read bound. It validates filename/key identity and refuses links,
malformed/unknown/unreadable associations and incomplete scans. It never recurses
into `.expiry` or `.temps`. An absent idempotency directory means no refs;
ambiguous evidence stops destructive GC and explicit deletion for the store,
not merely the suspected run. Repair/reconcile under quiescence; never age-delete
Pending to clear a retention failure.

The store scan is bounded by `MAX_DIRECTORY_SCAN_ENTRIES` (default `100000`);
a store with more entries refuses the sweep instead of scanning without
bound. The same bound applies to read paths: `runs list`, `runs costs` and
generator-root listing refuse a store or root above it. A refused sweep is a
failure, not a skip: it ends `qcg serve`'s
retention task for the rest of the process and is reported as a failure when
the server shuts down, and it fails the run that `qcg run` precedes. The
automatic sweeps — `qcg serve`'s periodic task and the sweep that precedes
`qcg run` — skip a store another holder is already maintaining, because that
holder is doing the same work; the manual destructive sweep refuses it with
`run store maintenance is busy; retry`.

`GC_KEEP`, `GC_KEEP_FAILED`, and `GC_INTERVAL_SECS` (default `86400`, minimum
`60`) retune the sweep; invalid or zero values refuse boot. The environment
refuses zero because a deployment that keeps nothing is more likely a
misconfiguration than an intent, while an explicit `--keep 0` is a direct
instruction and keeps nothing of that budget. The retention task of
`qcg serve` sweeps once when the task starts, then once per
`GC_INTERVAL_SECS`. Set `AUTO_GC=0` to disable automatic retention — the
periodic task and the sweep that precedes `qcg run` — and use:

```bash
qcg runs gc --runs-dir /var/lib/qcg/runs --keep 50
qcg runs gc --runs-dir /var/lib/qcg/runs --keep 50 --keep-failed 10 --delete
```

The service retention task resolves `GC_RETRY_ATTEMPTS` (default `3`, range
`1..=4294967295`, including the first attempt) and `GC_RETRY_DELAY_MS` (default
`200`, range `0..=4294967295` milliseconds) once at server boot into frozen
policy; invalid values refuse boot. Delay zero retries immediately. Failures
sleep only between attempts, never after the final failure; exhaustion ends the
task with an error surfaced at shutdown. Maintenance-lock contention is a
successful skip, not a retry. These settings do not change manual or pre-run
sweep selection.

GC never removes a non-terminal run. The first command is a dry run.

Retention is bounded by the count budgets and, when the contract declared
one, the recorded retention window; there is no byte or disk-usage ceiling in
mechanism. Size the `runs-dir` volume externally and export a run bundle
(`qcg runs export`) before GC when audit evidence must survive deletion:
deletion removes journals, FileValue content, and artifacts together.
Queue-position snapshots degrade rather than refuse: the disk half of the
queue scan stops at the configured directory-scan cap
(`MAX_DIRECTORY_SCAN_ENTRIES`, default 100,000) and the position is reported
as `Estimated`, never as exact. Treat sustained growth as capacity policy
owned by the orchestrator.
No aging, quota, or starvation avoidance exists: low-priority runs wait in
priority order with FIFO ties by design.

Journals include inline FileValue content and should be protected as sensitive
run data. `qcg runs show` summarizes file values by name, decoded bytes, and
SHA-256 instead of printing base64.

## Required limits for production

LLM and resource byte/count limits are explicit-only: `None` (omitted) means
no mechanistic limit. Most `[runtime]` byte/count limits are also explicit-only,
except the four collection/checkpoint bounds named below. When
`[operational_limits]` configures one of those four, its value is both the default
for an omitted `[runtime]` key and the ceiling for an explicit one: an explicit
value at or below the ceiling is used as written, a larger value is a contract
validation error, never a silent clamp. Inheritance does not change the contract
or its digest. The HTTP body limit, package entry count, and package expanded
bytes also have defaults of 16 MiB per body, 1000 entries, and 10 MiB. Defaults
favor local development; production operators must set bounds or a single
oversized input, artifact, or LLM context can exhaust memory or disk. Minimum set:

- `[runtime]` in `qcg.toml`: `file_input_limit_bytes`,
  `input_total_limit_bytes`, `command_input_limit_bytes`,
  `command_output_limit_bytes`, `http_body_limit_bytes`,
  `template_source_limit_bytes`, `template_context_limit_bytes`,
  `template_output_limit_bytes`, `state_limit_bytes`, and the journal byte/count
  limits. Do not set production defaults for the four collection/checkpoint
  bounds here. A per-generator value may supply a bound when no deployment
  default is configured or tighten a configured one; a value above a configured
  deployment ceiling is refused. Use `[operational_limits]` for deployment-wide
  defaults.
- `[operational_limits]` in `providers.toml`: set `file_count_limit`,
  `output_file_limit_bytes`, `output_total_limit_bytes`, and
  `output_artifact_limit`. Each configured value supplies the deployment-wide
  default for its omitted `[runtime]` counterpart and the maximum explicit
  `[runtime]` value the deployment accepts. These bounds cover
  collection/checkpoint work, not arbitrary writes; use filesystem quotas
  separately to bound all disk writes.
- Command stdout and stderr share a 16 MiB default capture limit;
  `command_output_limit_bytes` overrides it. Exceeding the limit fails the
  command rather than silently truncating it. The separate stdin limit remains
  explicit-only. `exec` resource `params.max_bytes` overrides the command
  default, subject to any explicit runtime command-output limit.
- LLM nodes: `max_context_bytes` / `max_context_tokens`, and
  `max_media_bytes` when `params.media` is declared.
- Resources: explicit `params` bounds (`max_bytes` for `file`, `url`,
  `openapi`, and `exec`; `max_files`, `max_bytes`, `max_depth`,
  `max_entries`, `max_selected_bytes` for `dir`, `skill`, and
  `skill_library`).
- Generator packages: `[operational_limits]` in `providers.toml` is the one
  policy source for `package_max_entries` (default 1000), `package_max_bytes`
  (default 10 MiB expanded), `package_max_metadata_bytes` (default: no cap),
  and `package_max_archive_bytes` (provisional default 16 MiB compressed).
  The same policy applies to `qcg package`, install, admission, run-package
  verification and copying, fork, and continuation. The archive cap bounds
  compressed bytes buffered for HTTP and local install archives; it is an
  independent transport-memory policy, not a replacement for the
  entry-flood/zip-bomb gates or an established production-size envelope.
  For example, `package_max_archive_bytes = 5242880` lowers only the
  compressed cap to 5 MiB.

The provisional archive default was checked against 61 locally packaged
fixtures (1,274–3,468 bytes), a 9 MiB random-payload package (9,442,106 bytes),
and a 998-input-file, long-name stress package (9,399,980 bytes). No local
archive caches were available. These samples exercise packaging and headroom
near the expanded-size/entry defaults, but are **not a production distribution**;
review the default as representative deployment evidence becomes available.

`[budget]` (`max_steps`, `max_tokens`, `max_cost_usd`,
`max_elapsed_seconds`) is the run-wide backstop and should always be set for
server-hosted generators.

## Skill resources and diagnostics

`skill` and `skill_library` resources follow the agentskills.io format.
For an explicit `skill`, names, descriptions, and unparseable frontmatter are
hard errors at contract load; unknown top-level keys (ecosystem extensions)
are ignored with a warning diagnostic, while a misspelled required field still
fails through the missing name/description check. A `skill_library` isolates
content-malformed members instead: they are skipped with a snapshot diagnostic
and a flagged catalog entry, and selecting one fails with its malformed reason.
Structural defects (I/O, non-UTF-8, symlinks, unsupported entries, bounds) still
fail the whole library. Soft violations (name length, character set, or a name
that differs from the directory name) are recorded as diagnostics on the run's
resource snapshot and logged with `tracing` instead of failing the run. Validate
a skill or a library before packaging with:

```bash
qcg skill validate path/to/skill
qcg skill validate --library path/to/skills
qcg skill validate --json path/to/skill
```

The CLI exits non-zero on hard errors and prints soft diagnostics. Skills are
always data: `allowed-tools` is informational, and loading a skill never grants
command, network, or write permissions.

## Verification

From the source tree, run:

```bash
bash scripts/check-ci-local.sh
bash scripts/check-demo-local.sh
```

The demo check generates OpenAPI and WASM bindings, validates the frontend,
builds it, and checks the distribution bundle. Browser tests against both
the Vite proxy and assets served by qcg run only in CI (`Demo end-to-end` job).

When a qpx binary is available, verify the documented deployment boundary with:

```bash
cargo build -p cli
QPXD_BIN=/path/to/qpxd bash scripts/e2e-qpx-smoke.sh
```

## Artifact delivery

External delivery is modeled as a generator command, not a server feature.
Declare the exact script invocation in `permissions.commands`, declare the
required network host, and mark the step `side_effects = "confirm"`. Operators
then review and approve the delivery at the same HITL boundary as any other
side effect.

## Receiver idempotency for external effects

qcg's `operation_id` is a run-scoped key for its external-operation journal
and same-invocation result cache. Approvals use separate run-scoped
confirmation IDs; neither local mechanism coordinates claims or approvals
across runs. For `HttpStep` side-effect methods (anything other than
`GET`/`HEAD`), one declared `params.headers` entry named
`Idempotency-Key` (case-insensitive) is sent unchanged as the receiver's
transport key and suppresses qcg's run-scoped fallback header. If absent,
`HttpStep` keeps the existing behavior and sends its local `operation_id` as
the default remote key. `GET`/`HEAD` behavior is unchanged: declared headers
are sent, but qcg adds no fallback. The explicit header remains part of the
HTTP operation/approval digest; invocation-scoped approvals are still fresh
for each call, and approvals never cross runs.

Commands have no `operation_id` environment-variable ABI. A command receiver
that needs a stable key across runs must receive it through the existing
structured `params.input` JSON on stdin and define/validate that input in its
own protocol; qcg does not invent a command parameter or inject a key.

The receiver owns deduplication, same-key/different-payload conflict handling,
and retention duration. Define these semantics at the receiver and retain
records long enough for the intended retry and fresh-run horizon. Keys are
identifiers, not authorization credentials; do not put secrets or personal
data in them. qcg does not guarantee exactly-once effects: if an external
operation has started but no completion was journaled, qcg refuses automatic
replay because the outcome is unknown. A receiver-side key can help reconcile
or deduplicate a deliberate retry, but qcg maintains no global cross-run
key store and makes no receiver claim on its behalf.

## Unattended operation

qcg ships no scheduler, timer, or webhook receiver. Mechanism (durable runs,
pre-provisioned answers, run-scoped effect guards, and receiver-key transport)
lives in qcg; scheduling policy (when to run, how often to retry, whom to
notify) lives outside in cron, systemd timers, or a workflow orchestrator. A
run whose questions and confirmations are all pre-provisioned completes
without interaction.

Prerequisites for any unattended run:

- The contract is reviewed. Pre-provisioning answers and approvals bypasses
  human review, so treat the provisioned values as part of the deployment.
- Every `ask_user` question id and every confirmation id is known in advance.
  Confirmation ids are never the 2-element `<node>:<kind>` form (mirror of
  the normative Q1 definition in `docs/contract-reference.md`). The exact
  forms are:

  | scope | confirmation id form | authorizes |
  |---|---|---|
  | `content` | `<node>:<kind>:<operation_digest>` (3 parts) | identical content until the run ends |
  | `invocation` (default) | `<node>:<kind>:<operation_digest>:<invocation_hash>` (4 parts) | one call only |

  `operation_digest` is hex SHA-256 over the target plus a `0` byte plus the
  canonical details JSON (`operation_digest(target, details)` in
  `crates/engine/src/engine/run_context.rs`). `invocation_hash` is hex
  SHA-256 over the invocation id. Single-shot steps use
  `execution:<node>:<count>` (finished-execution count, so a repair or
  regenerate is a new invocation); agent tool calls use the stable model call
  id. The operation id (`run:node:sha256(invocation)` in
  `crates/engine/src/state.rs`) is qcg's local journal/result-cache identity,
  never a confirmation id. It is the default remote HTTP key only when a
  caller-declared `HttpStep`
  `Idempotency-Key` header is absent; command receivers must use their own
  structured stdin protocol. The manifest
  `permissions.side_effects_scope` defaults to `invocation` when omitted;
  every minted `ConfirmSpec` carries an explicit `scope` and
  `operation_digest`, and a confirmation without either is corrupt and fails
  closed (never an invocation-scoped default).
- `side_effects = "confirm"` steps are pre-approved per confirmation id, or
  the generator uses `side_effects = "allowed"` / `"none"`.

Predict the id from a prior interactive run instead of guessing it: read the
`confirm_request` event or the run snapshot `confirm.id` (both carry the
full id including scope and invocation hash). The journal `side_effect` /
`dry_run` events carry only the content `operation_digest`, which predicts
3-part content-scope ids alone but never a 4-part invocation-scoped id. The
`--confirm` value must be the full 3-part or 4-part id for the run's
`permissions.side_effects_scope`, e.g. `publish:http:<64hex>` for content
scope or `publish:http:<64hex>:<64hex>` for invocation scope (the default). MCP approvals live in two namespaces that
never mix: single-shot `mcp.call` steps bind the node execution
(`execution:<node>:<count>`), while agent `mcp` tool calls bind the model
call id plus canonical redacted args
(`<node>:agentmcp:<alias>:<invocation_hash>#__mcp_pending` continuation key in
`crates/llm-steps/src/tool_events.rs` (the `#__mcp_pending` suffix marks stored continuations)), so one can never authorize the
other. Doc-to-key conformance: the `<node>:agentmcp:<alias>:<64hex>#__mcp_pending`
format is pinned by `frontend/generator/src/confirm-scope.test.ts` ("mcp
continuation key format") against a captured real key shape, since the key
constructor lives outside the docs scope.

### cron

```cron
# Daily 02:30 unattended generation. --yes disables prompting; unanswered
# questions and unapproved confirmations pause or fail the run instead.
# The confirmation id is the full 3-part (content scope) or 4-part
# (invocation scope) form, e.g. publish:http:<64hex> or
# publish:http:<64hex>:<64hex>; copy it from a prior
# confirm_request event, never the 2-element <node>:<kind> form.
# The examples below assume side_effects_scope = "content" (3-part ids);
# with the default invocation scope, use the 4-part id from the
# confirm_request event instead.
30 2 * * * /usr/local/bin/qcg run /srv/qcg/generators/report \
  --input date=$(date +\%F) \
  --answer scope=brief \
  --confirm publish:http:<64hex>=true \
  --output /srv/qcg/out --yes >>/var/log/qcg/report.log 2>&1
```

`--confirm` takes `ID=approve|deny` pairs; `--confirmations-file` accepts the
same mapping as a JSON id-to-boolean object. `ID` is the full confirmation
id from the table above. Decisions apply only to server-minted pending ids
by exact match: an unknown id (including an unknown scope) matches nothing
and is refused, so deny stays safe to offer unconditionally while approve
is disabled for unknown scopes in the UI.

### systemd timer

Compute the calendar date outside the unit file: `%Y`, `%m`, and `%d`
are systemd unit specifiers (fragment directory, machine id, credentials
directory), not strftime, so `--input date=%Y-%m-%d` would pass host
metadata instead of a date. Keep the date policy in a small wrapper and
call it from the unit, mirroring the cron example above:

```sh
# /usr/local/bin/qcg-report
#!/bin/sh
exec /usr/local/bin/qcg run /srv/qcg/generators/report \
  --input "date=$(date +%F)" \
  --answer scope=brief \
  --confirm publish:http:<64hex>=true \
  --output /srv/qcg/out --yes
```

```ini
# /etc/systemd/system/report.service
[Unit]
Description=Unattended qcg report generation
After=network-online.target

[Service]
Type=oneshot
User=qcg
Environment=API_TOKEN_FILE=/etc/qcg/api-token
ExecStart=/usr/local/bin/qcg-report
```

```ini
# /etc/systemd/system/report.timer
[Unit]
Description=Daily unattended qcg report generation

[Timer]
OnCalendar=*-*-* 02:30:00
Persistent=true

[Install]
WantedBy=timers.list
```

### Event-driven API loop

For event triggers (queue messages, file arrival, webhooks received
elsewhere), drive the server API from an external loop. Pre-provisioning
makes single-shot runs finish without follow-up calls; poll or subscribe for
runs that may still pause:

```bash
BASE=http://127.0.0.1:8080
RUN=$(curl -fsS -X POST "$BASE/api/runs" \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Idempotency-Key: report-$(date +%F)" \
  -H "Content-Type: application/json" \
  -d '{"generator_id":"report","inputs":{"date":"2026-09-06"},
       "answers":{"scope":"brief"},"confirmations":{"publish:http:<64hex>":true}}' \
  | jq -r .run_id)
curl -fsSN "$BASE/api/runs/$RUN/events" -H "Last-Event-ID: 0" \
  -H "Authorization: Bearer $API_TOKEN"
```

Event-stream client contract: history replays first, then the live tail.
If the client falls behind the live buffer it receives a `lagged` marker
carrying the last actually-delivered sequence number — never a fabricated
cursor — and the stream ends. The client must reconnect with that number
as `Last-Event-ID` to replay the next real event. A stream for an
already-settled run returns history and ends immediately. When the selected
run's terminal snapshot is ahead of the event log, the SPA gives the reader
up to 15 seconds to catch up. Selecting or restoring a settled tab starts
that same bounded read from the last real event (the beginning on first open).
Leaving the tab cancels the read; caught-up tabs need no further stream.
Only a pending `lagged` replay may reconnect during that window, once from the
last real event. If the read ends early or times out, the SPA marks the log
incomplete even when no events arrived. **Resume loading event log** starts
one more bounded read from the same cursor without restarting the run.
History updates the log and node progress without changing the settled state.
Each run tab displays up to 500 events. Once older entries roll off, **Latest
500 received** replaces the count. This display limit does not affect node
progress or the replay cursor. The separate incomplete warning means the
stream has not caught up.

## Durability guarantees

The durability model targets process termination (including SIGKILL) and
restart. Host power loss and storage-media failure are outside the guaranteed
boundary, even where synchronization calls are made.

Directory-entry durability means both file bytes and the naming directory
entry are synchronized: the file data is synced and its containing directory
is fsynced. qcg requests that for selected sidecar and replacement paths on
Unix, including `state.json`, workspace replacements/removals, and idempotency
records. Ordinary journal/replay paths sync file contents and selected
containing directories; they do not establish a whole-tree transaction.
On non-Unix, `sync_dir_entry` and `sync_parent_dir` are no-ops. These are not
host-power-loss guarantees; the table below describes the process-crash
contract covered by native tests.

Fresh **service checkpoint forks** use a separate v1 child-tree commit protocol.
Their `run_forked` event records `fork_tree_commit_version: 1`. After the child's
own durable `run_queued`, and before removing `meta/fork-admission.pending`,
`meta/fork-tree.commit.json` binds the run ID, queue sequence, exact journal
prefix length/hash, audit prefix length and deterministic SHA-256 tree digest.
The record also checksums those fields and its durability classification.
The digest covers sorted relative UTF-8 paths, file/directory types, lengths,
and regular-file content hashes (including empty directories); symlinks and
special files in the payload are refused. Journal/audit prefixes are fixed at
commit, so later legitimate appends do not change the staged identity.
The only exclusions are commit/visibility metadata (`fork-tree.commit.json`,
`fork-admission.pending`) and transient coordination under `meta/`:
`state.json` and its atomic `.state.json.part-*` staging files (disposable
journal-fold caches, never replay truth), `.journal.lock`, `execution.lock`,
`.clean_shutdown`, and the `control/` mailbox. An interrupted cache publication
before the first start does not change the committed payload identity.
`idempotency.json` and its atomically staged `idempotency.tmp-*` files are the
separate server-owned reverse association, written outside the service tree-commit
window and validated by the idempotency reader.
Package, workspace, checkpoint blobs and private trace files are included.

On supported Unix filesystems the barrier syncs every included file and then
its directories bottom-up, publishes/syncs the manifest, and syncs metadata,
the new run directory and its run-store parent. A pending recovery verifies
and repeats the barrier before clearing visibility. Missing, malformed or
mismatched commit evidence refuses adoption. If an ordinary v1 checkpoint fork
crashes after writing its own queue but before obtaining a usable manifest,
recovery records `run_interrupted` with reason code `refused` and the manifest
diagnostic. It does not register or execute the child, clear its visibility
marker, or consume its cancel mailbox. Journal, payload, and durability
verification errors still fail closed without settlement. The stable tree is
also checked under execution ownership before the child's first execution.
After its first start the workspace is mutable and ordinary replay applies;
the commit identity/checksum and original journal prefix remain checked.
Legacy forks retain their existing recovery path. Non-Unix or unsupported
directory fsync records `directory_sync_unsupported`, not `fsync`, while
preserving ordinary forks. Such a record cannot establish durable-tree
eligibility for any future continuation mechanism. This proves only the
requested filesystem fsync ordering and integrity checks, not physical-media
or power-loss behavior. It neither enables continuation/reset nor completes
the other continuation safety prerequisites.

Runtime dependency evidence is private run metadata in
`meta/.dependency-traces.jsonl`, not a public event stream or an API field.
Versioned records contain exact owner paths and read identities (not read
values), bound to each terminal node/foreach-iteration outcome by its durable
sequence and canonical JSON SHA-256. A separate checksum covers each private
record so malformed or accidentally altered trace content is rejected. The
journal lock orders both writes;
the outcome is synchronized before the trace, followed by trace file and
parent-directory sync. A crash between writes leaves incomplete evidence.

Restart and bounded historical folds validate records against the durable
outcome events, including when adopting `state.json`; the cache never stores
or supplies trusted traces. Missing/legacy, malformed, unsupported, mismatched,
overflowed, or over-limit evidence is incomplete, not an ordinary replay
failure. Trace files are owner-only: Unix creates mode `0600` and validates the
current uid and single-link regular-file identity; Windows uses a protected
DACL granting access only to the verified current owner. Symlink, reparse,
hard-linked, permissive, or differently owned files are refused. Other targets
without a verifiable owner-only access mechanism do not read or write trace
evidence. Private line/stream/count bounds reuse the configured journal limits
(and their defaults); retained validated traces additionally use the state
byte bound. Trace I/O or bound failures disable further evidence writes for
that writer without changing ordinary success/failure results. Historical
records remain bound to their outcomes until the run metadata is deleted.

`check.schema` findings identify the input location from `$`. For example,
`$.rows[0]["0"]["a.b"]` refers to the first row, then the member named `0`,
then the single member named `a.b`. Locations and messages are shortened
at 1,024 bytes each. If more than 64 findings or 32 KiB of compact JSON
would be needed, the last finding reports the truncation.

For `check.format` and `check.schema`, the trace records the normalized
portable run-workspace-relative source path and SHA-256 of the exact bytes read
through the gateway's opened handle and passed to the parser. `check.schema`
also records the requested package-schema path and SHA-256 of the exact raw
bytes read through its no-follow package handle and parsed; currentness checks
reopen that exact file under the bound package root. These file dependencies
are distinct from expression/template value reads. Evidence that cannot be
retained makes the owner's evidence incomplete without changing the result
of a safe read. An unsafe open is refused. Paths and digests stay in private
traces, not public events or `state.json`.
Private trace format/checksum v3 binds each read owner to the executing
registry entry's type ID, semantics-version token, effect safety and read
coverage. V1/v2 evidence cannot establish this proof. Attestations share the
recorder's existing byte bound; conflicting declarations invalidate the owner.
`check.format` declares read-only safety and complete coverage with semantics
version `1`. `check.schema` declares read-only safety and semantics version `2`,
but complete coverage only on Unix; it is unsupported for this diagnostic on
non-Unix targets. `llm.generate` declares settled-metered safety and complete
coverage: its fully journaled provider charge is not read-only and may be
preserved only with the complete accounting proof. No other built-in executor
currently records this file evidence.
A private, unwired engine diagnostic can compare a cleanly sealed failed
source run's captured reads with that same source's folded values and workspace
bytes. It accepts only the persisted service-run layout (`<run-id>/meta/journal.jsonl`
paired with `<run-id>/workspace`); direct and mismatched layouts fail closed. It
requires complete event-bound traces for every outcome and separate
executor declarations for read-only or settled-metered effects and complete
runtime-read coverage. A settled-metered declaration grants no preservation by
itself: the plan must also prove settled accounting and that every charged
owner's outcome is preserved. A nonmissing exact match between the captured and
current registry attestations is required. `check.format` and Unix
`check.schema` supply these with semantics tokens `1` and `2` respectively.
Executor authors must change their token when execution or read-capture semantics
change. Missing/empty tokens, unknown executors and mismatched attestations fail
closed, even with complete coverage; custom executors default to unsupported.
The bounded, redacted diagnostic classifies failed retry roots, stale successful
outcomes and unchanged successful outcomes, preserving the exact inherited budget. Unsupported history, state, budget or ambiguous I/O
refuses analysis. Workspace-file rechecks require an explicit
`runtime.file_input_limit_bytes`. Unix uses handle-relative reads. Windows
checks the normalized path of each opened handle against the expected path
under the canonical source root (workspace or bound package root) and refuses
reparse points in that walk. The same Windows check applies to new workspace
evidence capture before any bytes are read. Replay compares the existing
path-and-digest evidence; it does not attest how a historical read was opened.
Checkpoint forks optionally project private traces from the selected durable
source journal, excluding records past the cutoff. Each record must match exactly
one source event; audit-only records cannot supply evidence, even at a shared
sequence. The child record binds to the exact copied event after run, sequence,
trace and span rewriting, with both checksums recomputed. Invalid, duplicate,
ambiguous, unsupported or incomplete evidence omits the whole optional sidecar.
Publication uses an owner-only temporary file and atomic rename only after the
child journal and audit are synchronized; private write failures discard the
projection without changing ordinary fork/replay. Restart still requires an
exact latest terminal-event match, not just a matching owner.
Neither projected evidence nor the source-only diagnostic enables continuation
or reset, authorizes a child/fork, cleans effects, or establishes external-effect
or power-loss safety. No public continuation/reset endpoint or runtime route was
added.
The default-deny executor declarations on `StepExecutor` are metadata-only.

Journal synchronization mapping (`crates/engine/src/journal/writer.rs`):

| path | what is fsynced | when |
|---|---|---|
| `JournalWriter::event` fast path | `file.sync_data()` on the journal file plus parent-directory sync on Unix (`sync_parent_dir` is a non-Unix no-op) | when `event_requires_journal_sync` matches: a terminal kind, or `run_queued`, `llm_cost_unresolved`, `operation_started`, `effect_intent`, `operation_finished`, `run_yielded`, `elapsed_accounted`; or when the event writes or retires a private MCP URL (`changes_private_url`: a pending URL or private answer is written, or a pinned pending URL is retired by `mcp_input_pending`, `mcp_continuation_resumed`, or `mcp_continuation_consumed`) (see `writer.rs`) |
| `append_events_if` batch path | `file.sync_data()` on the journal file plus parent-directory sync on Unix (`sync_parent_dir` is a non-Unix no-op) | when the batch contains an event matching `event_requires_journal_sync` (`needs_sync`), or writes a private MCP answer (`user_answered` with pending entries) |
| torn-tail repair `truncate_to` / newline commit | `sync_data()` after truncate or newline commit | every repair |
| `state.json` persist | synced staged file + atomic replace; parent-directory sync on Unix only | every append (state always follows the journal) |
| private dependency trace capture | outcome journal `sync_data()`, then private trace file and parent-directory sync on Unix | terminal node/iteration outcomes with runtime read recorders; evidence failures are nonfatal |
| `.clean_shutdown` marker | plain `write` / `remove_file`, no fsync | best-effort I/O, failures propagate (a failed terminal marker fails the operation; see repair marker below) |

Cancel mailbox (`request_remote_cancel` in `crates/service/src/run_dirs.rs`):
post-publish directory-sync failure is warn-only by necessity — reporting an
error would make the caller retry under a fresh operation id and journal a
duplicate cancel for one published request. Power loss may drop the directory
entry; the next boot observes the request as absent and a retry publishes
under a fresh operation id, with deduplication by cancel-drain idempotence
(E01). Ordinary, unbound idempotency Ready commit in
`crates/server/src/server/idempotency/durable.rs` keeps directory-sync
failure warn-only (the staged file is `sync_all` durable); a power-loss entry
loss can resurrect the key as unclaimed. Duplicate execution under power loss
is accepted for that ordinary protocol (E02/Q2).

The internal prepared-fork coordinator additionally supports a private binding
`{"binding_version":1,"plan_digest":"<64 lowercase hex>"}`. It is absent for
ordinary operations and does not change the request digest. Under the key gate,
target admission lock and source execution lease, an exact owner/generation/
reserved-child CAS durably binds Pending before child content is written.
Adoption preserves the binding and child identity; generic release refuses a
bound claim. The binding travels in child fork lineage, Ready and the recovery
sidecar. Different or bound/unbound replay identities conflict; exact Ready
replay needs only the child, not the source or its prepared observations.

A prepared plan is opaque: its constructor derives the final binding from a
versioned, domain-separated encoding of the engine diagnostic digest (or typed
reset candidate) and the canonical, sorted manifest of source-relative regular files, lengths and hashes.
The diagnostic digest alone is not this final identity; no independent binding
can be attached to another manifest. The manifest must include the metadata,
referenced blobs and pinned package required by projection, not just the engine
observed-file subset. Missing required files fail projection.

A candidate-backed prepared plan retains the typed reset candidate and binds its
complete payload with that same sorted manifest. Its child writes one versioned,
private `child_reset_overlay` immediately after `run_forked`, before queue
admission. Non-empty state patches are rejected before preparing a reset-bound
child: the candidate was analyzed against the original inputs and outcomes. An
empty patch emits no event; folding and adoption reject any `state_patched` event
in the reset admission window. Ordinary fork patches remain supported. The fork
marker binds the canonical-JSON SHA-256 of the candidate, the full payload digest,
source run/checkpoint, source contract and composite
plan identity; the child-tree commit covers the journal prefix through queue
admission. Ordinary forks and digest-only prepared plans write no overlay. This
record has no public event projection or schema.

Folding refuses missing, duplicate, unsupported, out-of-window or mismatched
overlays. A valid overlay removes only retry-root/stale current outcomes, their
exact output keys and node status/reason facts. It keeps the candidate's captured
reset-predecessor gates, evaluated before dependency skips, needs and expressions;
missing targets do not count as settled. History, execution counts, file pins,
trace evidence, elapsed accounting and all budget/cost liabilities remain intact.
Replay therefore omits cleared successes without rewriting copied history.
The candidate binds executor attestations for exactly all reset and preserved
outcome owners. Child run entry rechecks these against the execution registry,
requiring matching nonempty semantics tokens, read-only or settled-metered
safety and complete read coverage before hooks, resource acquisition, output
reuse or execution. Missing
owners/executors and changed declarations refuse the child. Recovery and
peer-writer resync derive these projections, gates and attestations from journal
events, never from `state.json` authority. This point-in-time revalidation is not
TOCTOU closure or a power-loss durability guarantee. No public/CLI/runtime reset
caller is enabled.

The copy stages the exact no-follow source streams while hashing those same
bytes, then projects checkpoint history and the pinned package from that tree.
There is one fixed `.prepared-source` directory inside the reserved child, under
its admission lease and pending marker, not a global temporary tree. Staging is
removed before admission can complete; a copy failure removes it on scope exit,
and existing incomplete-child recovery wipes crash leftovers on recovery/retry.
Thus staging shares the child's lifecycle and cannot accumulate per-attempt
trees. A source mismatch retains bound Pending. This no-follow staging currently fails closed
on non-Unix platforms. The existing `fork-tree.commit.json` barrier still binds
the completed child tree. For a bound Ready, directory-sync failure is an
unresolved commit: Pending remains, no successful response is returned, and an
exact retry can sync the same Ready bytes before replay/retirement. These are
internal primitives only: no API, CLI, continuation or reset caller selects a
prepared plan, and they do not establish end-to-end continuation/reset safety.
Appends that did not request sync are not individually fsynced; they rely on the next
sync-requesting append (which may be a non-terminal such as `run_queued`,
`llm_cost_unresolved`, `operation_started`, `effect_intent`, `operation_finished`,
`run_yielded`, or `elapsed_accounted`, a private-URL/private-answer sync, or a terminal)
or clean shutdown for media durability. A crash-truncated tail
without a trailing newline is repaired on the next open under the journal
lock: complete JSON without its newline gains the newline; torn JSON or a
partial fragment is truncated so prior newline-terminated events survive and
the next append does not fuse lines.

Repair marker (tamper vs crash): a terminal event writes the
`.clean_shutdown` marker next to the journal, containing exactly
`b"clean-shutdown-v1\n"` (ASCII `clean-shutdown-v1` followed by one LF
byte, `0x0a`); any later non-terminal append
clears it (`writer.rs`: `write_clean_shutdown_marker` /
`clear_clean_shutdown_marker`). A truncated tail found WITH the magic
marker present refuses repair as possible tampering (durable history was
damaged after a clean shutdown); WITHOUT the marker the truncation is a
crash remnant and repairs as above. The marker must read as a non-symlink
regular file with the exact content; an unreadable marker fails closed and
never repairs. A terminal marker write or clear failure fails the
operation before success is reported (Q2): warn-only would leave a sealed
run without its shutdown claim, so both propagate and a continued run never
carries a stale shutdown claim. The `failed_terminal_marker_fails_the_event_operation`
native test pins this fail-closed behavior.

Admission records and run coordination locks are different mechanisms.

- Admission records are persistent: idempotency mappings under
  `<runs-dir>/idempotency/` plus the durable `run_queued` journal event. The
  default replay TTL is 24 hours from initial Ready publication
  (`IDEMPOTENCY_TTL_SECS` configures it). Shared peers need matching TTLs
  and reasonably synchronized clocks; a shorter/fast peer can expire a
  mapping before another peer's intended replay window. `IDEMPOTENCY_MAX_ENTRIES` bounds only
  the process-local cache/admission map, not durable records; Pending entries
  resist capacity eviction and can temporarily exceed the budget. A retained
  key with identical content replays the original result; same-process identical
  pending requests wait and replay, while a request encountering another
  process's pending claim may return `503 Service Unavailable`. Boot-frozen
  positive integers `IDEMPOTENCY_PENDING_LEASE_SECS` (default 60),
  `IDEMPOTENCY_PEER_WAIT_SECS` (default 30), and `IDEMPOTENCY_PEER_POLL_MS`
  (default 100) control same-digest adoption timing and cross-process polling;
  invalid, zero or non-Unicode values refuse boot. The wait timeout applies
  separately to gate acquisition and Ready waiting, with polling capped by
  the remaining wait. Shared peers should match the Pending lease for
  consistent timing; wait/poll values may differ without changing ownership.
  Expiry never bypasses the exact key gate, permits different-digest adoption,
  or authorizes age-only Pending deletion. Ready TTL and its matching-peer
  requirement are unchanged; the adoption lease does not govern temp cleanup.
  See the [idempotency timing settings](http-server-guide.md) for
  the full contract. Changed
  content for a still-bound key returns `409 Conflict`. Expiry, not cache
  eviction, makes the key eligible for new admission: a reuse may start
  another run and repeat side effects. Expiry does not delete or undo the
  original run. Clients must retain the original run ID and reconcile it
  rather than depend on an expired key. In-memory Ready caches and durable
  records expire from the same persisted creation time; loading or replaying a
  record does not renew it. There is no absolute durable record count cap.
  Physical deletion is owned by an idle resident task, not by later requests.
  It runs at startup and then after each `IDEMPOTENCY_SWEEP_INTERVAL_SECS`
  delay (default 60), retiring at most `IDEMPOTENCY_SWEEP_MAX_ENTRIES` due
  obligations per pass (default 256) under the shared idempotency lock. The
  inclusive TTL cutoff remains creation second plus TTL; a cleanup backlog
  adds pass delays but never extends replay. Downtime or errors extend physical
  cleanup lag. Publication registers byte-exact expiry work, including a new
  publication UUID, before Ready; stale work cannot delete a replacement.
  New empty stores initialize automatically. For an existing store with a
  missing or older `idempotency/.expiry-complete` marker, stop all peers and run
  `qcg runs migrate-idempotency-index --runs-dir <path> [--json]` before serving.
  Keyed requests return 503 and maintenance refuses the store until conversion.
  The command holds the metadata lock throughout. It gives older Ready records
  without a publication UUID a fresh identity, preserving their key, digest,
  binding, run, generation and creation time; current records remain byte-for-byte
  unchanged. It retires validated legacy expiry work whose Ready record is
  already absent or replaced, then indexes resulting bytes without renewing TTL and
  publishes the marker only after a successful scan. Corrupt or misplaced Ready
  records or expiry entries remain untouched: repair them and rerun; prior
  registrations are safe to repeat. JSON reports `converted: true` on
  conversion or `converted: false` for a current store. Never mix writer versions.
  The bounded radix cursor prunes due empty branches, including
  failed-publication leftovers; removal/sync failure retains retry position.
  Temps and `.execution/` key gates each have an independent bounded directory
  cursor and per-pass budget of the same size. Gate reclamation tries the stable
  `.execution-registry.lock`, then the key lock; held gates are skipped, and all
  probes close before unlink under the registry. Normal final gate drop uses
  the same reclamation protocol; crash/deferred leftovers await these passes.
  Requests never scan this directory. Legacy regular temps move to `.temps/`
  during migration.
  Exact generated legacy symlinks are unlinked in place, never through their
  targets, within the locked, trusted runs-dir boundary (also on Windows).
  Ordinary record opens remain no-follow and reject reparse points.
  Regular generated temps need verified age of at least 60 seconds, and exact
  staging symlinks are unlinked without following them. Pending is retired only
  against an exact resolving Ready: publication/convergence additionally matches
  the claim owner; due indexed expiry matches key, digest, run ID and generation
  and removes/syncs that Pending before Ready. Publication retirement is
  best-effort and never undoes committed Ready. Pending age alone never permits
  deletion; ambiguous Pending and unexpired Ready remain untouched. Errors
  are warned with retryable evidence retained; corrupt discovery/index records
  require operator repair. Shutdown requests cancellation and joins the async
  resident; cancellation is cooperative between work items, not within blocking
  filesystem calls. If shutdown grace expires, aborting the resident wrapper
  can detach an in-flight blocking pass; its completion is not then guaranteed.
  Positive-integer settings freeze at startup; unset selects the default,
  while zero, negative, malformed, overflowing, or non-Unicode values refuse
  startup. Cadence is independent of claim TTL/temp age. The pre-execution
  ownership recheck and service acceptance retain the same exact-key execution
  gate through Ready publication. Lease age alone cannot displace that holder;
  process death releases its OS lock, not ambiguous Pending evidence. Quiesce
  all peers before protocol upgrades, including from first-byte execution
  shards; mixed-version writers are unsupported. Never manually remove gate or
  registry files while peers are live. These locks do not promise power-loss
  durability. See the HTTP server guide for the gate lifecycle.
- Admission and preemption-handoff locks use separate fixed-size shard sets
  in `.admission-shards/` and `.handoff-shards/` under the runs directory.
  They are intentionally never unlinked: removing a locked file would let a
  later operation lock a fresh inode while the current holder still owns the
  old one. They hold no run state and are stateless coordination only.

Large operation results spill to a sidecar blob under the run meta dir when
they exceed 64 KiB (`OPERATION_RESULT_MAX_BYTES` in
`crates/engine/src/state.rs`); the journal carries `result_ref` (the
content-hash blob name) instead of the inline bytes, and the dir-backed guard
reloads the blob on resend. Shared per-run journal pollers serve all SSE
subscribers of one run from a single poll task
(`journal_pollers` in `crates/service/src/types.rs`). Snapshot live
`duration_ms` is quantized down to whole seconds so exact-digest ETags stay
stable within a second and conditional requests can return 304; crossing a
second boundary advances the body (and the validator) even when nothing
else changed, so an unrelated `200` there is correct, not stale
(`live_metrics` in `crates/service/src/summaries/metrics.rs`).

If a run still reaches `Waiting` or
`Confirming`, answer mechanically with
`PUT /api/runs/{id}/questions/{qid}` or
`PUT /api/runs/{id}/confirmations/{cid}`. `GET /healthz` and `GET /metrics`
cover liveness and Prometheus monitoring.

### Installed package repair

Installing an already-installed parent re-verifies its file inventory and
re-walks its dependency closure instead of returning success on the parent
alone, so an interrupted install is repaired by re-running the same command;
repair converges forward, it never rolls back the already-committed parent.
Dependencies that cannot be resolved or fetched fail the repair closed: a
partial closure is never recorded as complete. The full closure is staged
before anything commits, for registry and direct path installs alike (a
local directory or file stages its closure against the configured registries
first); siblings sharing a dependency select a single version for the whole
closure, and a missing or conflicting set refuses pre-commit with nothing
committed, so there is no partial state to repair. Destination copies,
provider validation and confirmations also finish before publication locks.
Publication holds shared process-global and file-global guards, then locks the
union of prepared and selected IDs (including all reused transitive nodes).
Distinct process shards are locked once each in ascending shard-index order;
per-ID file locks follow in deterministic ID order. All guards remain held
through closure revalidation, leaf-first commits (parent last), fsyncs and
backup cleanup. Disjoint closures on different shards can publish concurrently;
overlapping closures serialize, and shard collisions may also serialize
unrelated IDs. Uninstall remains global-exclusive and global-first across its
dependents recheck and removal. Maintenance uses the same global-process →
global-file → shard → per-ID order, with shared global locks and try-lock/skip
at every contended lock; it never acquires global locks after per-ID.

Reused packages are inventory-verified again and must retain the selected
identity, version and dependency set. If a concurrent uninstall or replacement
made the plan stale, installation refuses before publication and asks for a
retry; it never fetches or prompts under the guards. A later commit failure
can leave earlier standalone dependencies installed, but never commits the
parent after a failed dependency.

Before moving an existing target, replacement creates and flushes an external
`.install-backup-<nonce>.json` preparation record beside the planned
`.install-backup-<nonce>` directory. No recovery metadata is written inside a
package (and inventory verification has no recovery-file exemptions).
Only after the backup rename and parent sync succeed does the live commit
atomically persist ownership in that sidecar. An interruption before that
update leaves an ambiguous copy retained for inspection, not automatic recovery.
Installs attempt recovery before sweeping: a missing target is restored
only from one unambiguous, inventory-verified backup with a matching manifest
ID. Multiple candidates refuse recovery with an inspection error; never choose
the newest by timestamp. See [Install backup maintenance](#install-backup-maintenance)
for cleanup, failure handling and platform limits.

## Shutdown and restart semantics

On `SIGINT`/`SIGTERM` the server stops accepting new mutating requests (they
receive `503`); this covers start, fork, answer, confirm, and cancel alike,
including idempotent replays that would otherwise report `Ok` without new
work. Read requests (snapshots, events, artifacts) stay admissible but their
streams close as the drain proceeds, so only mutating work is ever refused:
a `GET` during drain is not rejected with `503`, but its long-lived body
(SSE, journal stream, artifacts zip) ends at shutdown instead of holding the
drain open, and the client reconnects from its last sequence number. SSE
shutdown closes with an explicit `shutdown` marker event so clients
distinguish shutdown from truncation (a terminal close carries its terminal
event, a truncation carries neither). It
closes SSE streams, stops maintenance tasks (shared-store refresh, queued
resumer, retention GC), and settles active runs under the configured outer
`SHUTDOWN_SETTLE_SECS` deadline (default 150 s, range 1..=3600); exceeding
it is reported to the embedding host instead of being logged and ignored.
`SHUTDOWN_DRAIN_SECS` (default 30 s, range 1..=3600) bounds the preceding
HTTP drain. The total bound from shutdown signal to process exit is the sum
of these configured phases: 180 s by default, at most 7200 s under the
validated ranges. `SHUTDOWN_SETTLE_SECS` must be at least
`SHUTDOWN_DRAIN_SECS`. The outer deadline starts after the HTTP drain
completes, so a wedged drain delays settlement by design but is cut at its
configured bound with a warning. `SHUTDOWN_TASK_GRACE_SECS` is the per-task
join grace for managed residents (including maintenance) and the OTLP
exporter: default 5 s, range 0..=3600, validated and frozen once at boot;
malformed or out-of-range values refuse boot. All task joins run concurrently
during settlement, not serially. A value of `0` gives no waiting grace. On
expiry the async task is aborted and joined and shutdown reports an error;
in-flight blocking work may outlive its wrapper. The outer settle deadline
still wins if shorter: task grace never adds to the drain or settle budgets.
Startup order is resolve deployment policy
once, build the service, build the router, then start recovery
(`resume_recovered_runs`) before resident tasks; shutdown order is signal,
stop accepting mutating work (shared token), HTTP drain, mark the service
shutting down, then resident-task shutdown and active-run settlement
concurrently under the outer deadline. Resident-join and run-convergence run concurrently by design
(E05): serializing them would let one consume the other's settlement
budget, so the outer deadline covers both together. Responsibility split
(E05/Q3): the configured HTTP drain ends accepting work, resident-task shutdown
stops the execution sources (shared token, GC, resumer, shared-store
refresh), active-run settlement converges the runs, and the resume exception
(tracked runs terminate; only a durable `Queued` journal never tracked by the
stopping peer resumes next boot) decides what restarts. Q3 owns the
terminate-vs-resume policy; E05 owns the drain/join/settle mechanism. The outer deadline starts after the HTTP drain completes:
in-flight requests that drain promptly do not consume the
active-run settlement budget, while a wedged drain connection is cut at the configured drain
bound so shutdown proceeds (the drain timeout is warned, never silent).

Shutdown signal platform matrix: Unix waits for Ctrl-C or SIGTERM;
Windows waits for Ctrl-C plus the console/service controls tokio exposes
(`ctrl_close`, `ctrl_break`) as the SIGTERM equivalents; other targets wait
for Ctrl-C only. A wait failure still proceeds to shutdown (fail-safe).
Settled runs are terminal:
all tracked non-terminal runs, including `Queued`, are journaled as
`run_interrupted` and are not auto-resumed by the next startup. A durable
`Queued` journal never tracked by the stopping peer (a pre-existing adopted
orphan admitted nowhere) keeps its queue and resumes on the next boot. This
tracked vs durable-queue resume exception is the single source of truth; the
`contract-reference` mirror must match it. A restart
therefore never conflates "server process restarted" with "resume every
run"; resume only applies to work that was waiting on human input or was
explicitly requeued before the shutdown began. A cancel racing the shutdown
settles as `Interrupted` once shutdown started, else `Canceled`. Single-peer
enforcement: the lease-holding peer settles its own runs; leaseless peers
never touch others' runs. In shared mode, stopping one peer settles that
peer's runs only (exactly the non-terminal runs in its own memory map);
other peers keep their own runs, and an Exclusive owner cannot start while
any shared peer holds the store (and vice versa). Fork follows the same shutdown gate as
start: it is refused with `503` during drain, never half-copied.

Unattended limits:

- MCP OAuth authorization needs a browser that can reach qcg and cannot run
  unattended. Loopback is the default; an HTTPS reverse proxy can set
  `OAUTH_PUBLIC_ORIGIN` to its exact public HTTPS origin for the callback and
  the accepted `Origin`/`Host` (no other origins are allowed). Authorize once
  from the Connections panel on a host with an unlocked OS keyring. Entries
  live in the unlocked login collection and are not file-backable, so they do
  not survive container restart or redeploy by themselves (rotation and
  re-authorization are operator policy; qcg never exports tokens). Headless or
  container renewal without an unlocked provider fails closed; either run an
  unlocked Secret Service provider or set `oauth_store = "memory"` and
  re-authorize after every restart.
- A denied confirmation ends the run as `Failed`; retries, backoff, and
  notifications are the orchestrator's job, not qcg's.
- `keep` (default 50) retains the newest nonfailed terminal runs (success,
  canceled, or interrupted); failed runs do not consume that budget and are
  governed only by the separate `keep_failed` budget (default 10). A
  retention window recorded in a run's journal expires that run independently
  of the counts: a run past its window is collected even when the count
  budget would keep it, while a run inside its window is still governed by
  the count budgets. With defaults, a sweep may retain up to 50 nonfailed
  terminal runs plus 10
  failed runs. The retention task sweeps once when it starts and then once
  per `GC_INTERVAL_SECS` (default 24 hours); size the `runs-dir` volume and
  retention for that schedule.
- `Waiting` and `Confirming` runs release their execution slot but have no
  TTL in mechanism; an unanswered run stays paused until answered, confirmed,
  or canceled. Expire it from the orchestrator with `cancel` when policy
  requires. By default `budget.max_elapsed_seconds` covers queue plus HITL dwell,
  and the wall-clock it measures starts when the run is enqueued: a run that
  waits behind a backlog can exhaust its budget before it executes a step, so
  size the budget for the queue the deployment actually produces.
  Such a run reports that the elapsed limit expired before the next step
  could start, not that a step ran out of time while running; the
  journal's `step_started` records show the steps that did run.
  `ELAPSED_BUDGET_MODE=active_execution` excludes ordinary waits (see below).

## Observability

- `GET /healthz` reports process liveness (`ok: true`), the effective
  `max_request_bytes`, and a status-only `shared_store_recovery` field:
  `disabled` (exclusive store), `starting` (no refresh completed yet),
  `healthy` (last refresh completed without skipped runs), `degraded` (a
  store-wide failure or one or more skipped runs), or `restarting` (an
  unexpectedly exited/panicked recovery worker is awaiting restart).
  No error strings, paths, or run data are included. This is not readiness:
  a bad run must not make healthy operations unavailable, so recovery
  degradation does not change `ok` or the HTTP success status. Queue depth,
  lease, and GC state are not reported there.
- Startup rehydration stays strict: unreadable run data refuses startup.
  Periodic shared-store refresh instead logs and skips individual unreadable
  entries/runs, retaining a tracked run's last in-memory state and continuing
  healthy-run adoption, journal convergence, and the normal resume pass.
  Per-run journal reads/writes remain strict; skipped data is never guessed
  or repaired by refresh. Store-wide traversal errors and configured scan/run
  caps remain global refresh failures. A clean later refresh returns health
  to `healthy`.
- Global refresh failures retry indefinitely with exponential delays of
  2, 4, 8, 16, 32, then at most 64 times the `SHARED_RESCAN_SECS` cadence, so
  the ceiling is 320 s at the default 5 s and scales with a larger configured
  cadence. Success resets the failure backoff; isolated run failures keep the
  normal cadence. Unexpected worker
  exits/panics are logged and supervised with the same bounded restart
  backoff. Shutdown interrupts retry/restart waits; the server's existing
  shutdown grace/deadline still bounds in-progress work.
- `GET /metrics` reports **this process's own activity** and never reads the
  run directory, so a scrape costs the same on an empty store and on years of
  history, and a corrupt old run cannot break it. The exact exposition bytes
  are reserved against shared `max_artifact_response_bytes` before allocation;
  an oversized scrape returns 413 and aggregate budget exhaustion returns 503.
  Sources:
  `runs_total{state}` is the in-memory tracked runs for live states (`queued`,
  `running`, `waiting`, `confirming`, `cancel_requested`) and, for terminal
  states (`success`, `failed`, `canceled`, `interrupted`), the runs this
  process settled since it started (counted at the terminal journal append).
  `runs_active`, `runs_queued`, `runs_waiting`, `runs_confirming` and
  `runs_preempted` are gauges over the tracked runs. `generators` and
  `generator_runs_total{generator}` count runs this process admitted since
  start, under a bounded selection (`METRICS_GENERATOR_LIMIT`, default 20,
  1-256; `METRICS_PINNED_GENERATORS`, optional comma-separated generator ids
  that survive truncation when present; pinned ids lead id-ascending, the
  remainder fills top by count, and the scrape never exceeds the budget).
  Before this change `runs_total` and the generator series were a census of
  every run in the store; they are now since-start values, so rates and
  `increase()` work and a restart resets them. With several processes on a
  shared store each instance reports its own activity; nothing is aggregated
  across processes, and a run resumed by another instance counts there.
  The Prometheus scrape does not include latency histograms, error rates,
  queue dwell, preemption totals, or GC deletion or failure counts. Alert
  thresholds live outside qcg.
- Set `OTLP_ENDPOINT` to enable resident OTLP traces. `qcg runs trace` builds
  hierarchical spans for a run. With `--otlp-endpoint`,
  `qcg runs trace` reads the collector's 2xx body with the resident exporter's
  bounded parser: rejected spans fail the command without a resend, warnings
  are printed, and malformed replies fail closed. Both exporters emit one
  span per event with the same status and, on error, the same `error.type`.
  For generic outcomes the resident exporter also includes status/reason
  details where applicable. `qcg runs trace` also synthesizes a run span and
  per-node step spans for offline inspection; the resident exporter does not.
  An OK event span does not mean the enclosing run or step succeeded.
- For resident OTLP delivery, transport and response-read failures are
  retried. Collector redirects are not followed; configure the final endpoint
  directly. Among HTTP 4xx and 5xx responses, only 429, 502, 503 and 504
  are retryable. Non-retryable responses, including redirects and 2xx
  responses with bodies larger than 64 KiB, cause the batch to be logged as
  discarded and counted in `otlp_export_failures_total`. For traces, discarded
  spans also count toward `otlp_rejected_spans_total`, and that run's cursor advances
  so later events can export.
- When a provider route has dispatch evidence and timing, both exporters map
  its event to a `CLIENT` inference span using the OpenTelemetry GenAI semantic
  conventions (**Development**). One span covers the route including same-route
  retries and backoff, and each observed fallback route has its own outcome.
  Successful inference leaves status unset;
  failed inference sets `ERROR`. The spans include the logical operation (`chat`
  or the qcg-specific `decision`), request model, and known input/output token
  totals plus non-zero reasoning/cache breakdowns. `gen_ai.provider.name` is the
  configured provider ID, not a canonical vendor name. Inference spans omit
  prompts, completions, credentials, citations, raw bodies and free-form event
  data. Legacy events and failures without established dispatch or usable
  timing stay generic.
  Normal audit policy still determines which observation records are available.

### Resident OTLP GenAI metrics

Set `OTLP_METRICS_ENDPOINT` to the full collector URL (for example,
`http://localhost:4318/v1/metrics`) to send OTLP/HTTP JSON `resourceMetrics`.
Metrics and traces are independently opt-in. Both endpoints require `http` or
`https` and a host. They share `OTLP_INTERVAL_MS` (default 5000, minimum 100);
setting only the interval without either endpoint is an error.

The exporter implements the OpenTelemetry GenAI client-inference
**Development** subset. `gen_ai.client.inference.duration` is a seconds
histogram, with bounds `0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
60`. The `gen_ai.client.inference.usage.input_tokens`,
`gen_ai.client.inference.usage.output_tokens`,
`gen_ai.client.inference.usage.cache_read.input_tokens`,
`gen_ai.client.inference.usage.cache_write.input_tokens`, and
`gen_ai.client.inference.usage.reasoning.output_tokens` are monotonic sums in
`{token}`. Only known positive usage contributes. Input, output, and cache
counters use `gen_ai.token.modality=unknown` because qcg has no reliable
modality breakdown; the reasoning counter has no modality dimension in the
current convention.
Metrics use the same operation, configured provider ID and request model as
the inference spans, with `error.type` on failed-route durations. Both use
known, validated token counts from failed chat attempts. For a failed
route these are in `tokens`; for a successful route the exporters add
`failed_retry_tokens` to the successful attempt's `tokens` and omit route token
usage if that sum overflows. Unknown usage is not estimated from text or read
from HTTP error bodies. This usage does not change run budgets or costs.
Metrics omit prompts, completions, credentials, citations and provider payloads.

Metrics are **not sampled** or dependent on trace delivery. They count each
eligible durable route observation once, including timed fallback routes;
same-route retries and backoff are included in the route's duration, not
counted as separate calls. Audit policy still determines which records
exist. Invalid or future journal timestamps exclude a route observation and
are included in exporter warnings.
The duration histogram excludes routes with missing or invalid timing; if
operation/provider/model and positive token usage are still known, usage
counters include those contributions. Legacy routes without operation
metadata cannot contribute either instrument. Aggregation is cumulative from
exporter start: only events
journaled at or after that start are eligible, even when the reader replays
old journals. Restart resets the start time, totals and metrics stream ID.
Delivery is best effort: retryable failures retain the exact pending snapshot
without re-counting usage. A non-retryable response discards only that snapshot,
not the cumulative observations. A partial-success response is also final for
that request, and rejected-point counts are logged. After either final
response, the next interval sends the current cumulative snapshot.

`OTLP_METRICS_SERIES_LIMIT` (positive integer, default 4096, requires the
metrics endpoint) bounds the number of instrument/attribute combinations for
the exporter's lifetime. A route that would exceed the limit contributes
nothing; existing series are not evicted. The server logs the number of
rejected route observations and warns that totals are incomplete.

**Enable only one exporter per shared run store.** An exclusive advisory
lock on the stable `.otlp-metrics.lock` file in the runs directory refuses a
second configured exporter at startup, regardless of its collector URL.
Do not remove the lock file; the filesystem must honor cross-process locks
on all participating hosts. Keep peer clocks synchronized for the journal
timestamp cutoff. The exporter aggregates eligible observations from the
whole store, including events written by peers. The metrics stream ID
identifies the exporter lifetime, not the process that made a provider call.

While the exporter holds the lease, journal writers record pending route and
terminal sequence ranges in `.otlp-metrics-pending/`. Use index-aware qcg
writers on every peer. The index contains no event payloads. The exporter
reads bounded batches of changed journals, independent of the run directory
scan limit. Each interval checks up to 32 index entries, prunes cursors for
deleted active runs and checks the store-wide `.otlp-metrics-recovery` and
`.otlp-metrics-recovery-retry` signals. A missing primary signal is initialized
via a hard link in the store and triggers one initial discovery sweep for
records left by older writers. After that, idle discovery does not probe
retained runs; peers raise a signal only when a run-local fallback needs
recovery. If the primary signal cannot be raised, the writer raises the retry
signal before creating the fallback record and holds its lock through creation.

Index failures never veto a journal append. After a marker update fails
(`otlp_metrics_marker_update_failed`), the writer tries a `.failed` record.
If that also fails (`otlp_metrics_failure_record_failed`), or the writer
cannot acquire the index guard (`otlp_metrics_acquire_failed`), it records
the first missed sequence in the run's `meta/.otlp-metrics-failed`. If raising
the primary signal (`otlp_metrics_recovery_signal_failed`) also fails, the
writer raises `.otlp-metrics-recovery-retry` under its own lock before saving
the run-local fallback. The retry token makes the fallback discoverable on
the next scheduled read without scanning the store on ordinary idle intervals.
If both signals or the fallback record cannot be written, observations may
go undiscovered despite a successful journal append; repair the store before
relying on optional metrics export.

A nonempty primary or retry signal triggers a sweep of up to 32 store entries
per interval. Under their stable locks, the exporter stamps the primary signal
and snapshots the retry generation at sweep start; it clears both only after
a complete pass finds no records and both tokens still match. A concurrent
write invalidates its signal token, and a restart or interrupted sweep leaves
the request raised. Fresh publication waits for discovery to complete. Do not
replace or remove either signal file.

Before reading, the exporter merges recovery records into the pending range,
using the last terminal checkpoint or journal start for torn records. A
per-run journal read failure leaves that run unresolved and retried; healthy
runs in the same page continue ingesting, but fresh export waits for the failed
run to recover or be deleted. A store-wide pending-index or recovery-signal
discovery failure returns before any journal is opened, so no runs are ingested
and export is skipped for that interval. Journal append durability is
independent of these optional reads, and each recovered observation is counted
exactly once.
Deleting a run reclaims its marker slots, so a stopped exporter does not
strand them. Do not alter the pending directory or its entries while the
exporter is active.

## Priority scheduling and preemption

`POST /api/runs` and `POST /api/runs/{id}/fork` accept an optional integer
`priority` (default 0, higher runs first). Queued runs start in priority
order with FIFO ties; `queue_position` in snapshots follows the same order.
When all execution slots are busy and a higher-priority run arrives, the
lowest-priority eligible running run is requested to yield. Equal priorities
never preempt each other. The victim keeps its journal: completed work replays
on resume instead of re-executing.

The server and CLI host resolve these independent **deployment** settings at
boot. `PREEMPTION_MODE`, `PREEMPTION_QUEUE_POSITION`, and
`ELAPSED_BUDGET_MODE` accept only the listed spellings: invalid, empty, or
non-Unicode values refuse startup, even when preemption is disabled. Embedded
services pass the typed fields on
`ServiceDeploymentPolicy` (or call `with_scheduling_env` before construction).
Run requests and generator contracts cannot override them.

| Environment | Accepted spellings | Default |
| --- | --- | --- |
| `PREEMPTION` | `1`/`0`, `true`/`false`, `yes`/`no`, `on`/`off` (case-insensitive) | `true` |
| `PREEMPTION_MODE` | `step_boundary`, `interrupt` | `step_boundary` |
| `PREEMPTION_QUEUE_POSITION` | `preserve`, `tail` | `preserve` |
| `ELAPSED_BUDGET_MODE` | `wall_clock`, `active_execution` | `wall_clock` |

Parallel compatibility is deployment-owned and frozen in
`ServiceDeploymentPolicy`; run requests cannot override it. Only `fail_fast`
exists and is the default: waves abort on the first observed terminal report or
join failure; parallel foreach aborts/drains on its first terminal iteration
report or join failure, without waiting for unfinished siblings. Among the
completed terminal iteration reports, foreach selects the lowest numeric
iteration index regardless of join order. This is an owner-identity tie-break,
not universal interaction-wins or failure-wins precedence. Every observed
completed report is retained canonically by iteration with its reporting child
path, typed interaction IDs and concrete continuation owner; interrupted owners
remain separately unresolved. On interaction answer/resume, completed checks
and errors are reused without invoking their steps again, while the answered
owner continues on its existing path. Saved terminal reports cannot prematurely
abort that re-entry. Accounting and verified file revisions are retained. No new
retry, continuation, or unknown-effect replay permission follows from these
facts; an unresolved foreach iteration still refuses replay, even if its parent
is declared replay-safe. The selector does not authorize replay. New run identities
record the selector and `deployment_policy` provenance; older identities without
these optional fields remain readable.

`step_boundary` requests a cooperative yield distinct from ordinary cancellation.
The current flow node (including nested execution), or a complete already-started
parallel wave, finishes and checkpoints before yielding; no next node/wave starts.
Startup/lifecycle work belongs to the current boundary. A yield is nonterminal:
it does not run failure hooks or write a canceled/failed settlement. Completion,
HITL suspension, and actual execution failures retain their normal handling.
The service acquires the handoff lease before requesting yield; after the old
task and writer exit, it acquires the execution lease and holds both through
requeue. Retention GC skips any candidate whose handoff or execution lease is
owned, so temporary interrupt terminals cannot be collected mid-requeue. There
is **no five-second timeout-to-interrupt fallback** in this mode. Urgent work waits for
the current boundary; user cancellation, shutdown, command timeouts, and elapsed
budgets remain separate and effective, and may still interrupt work.

`interrupt` retains immediate execution cancellation, with the existing
five-second bounded-stop/abort fallback. This can leave an `operation_started`
without a determinate result. Resume still **refuses to replay indeterminate
external effects**; choosing interrupt does not weaken that fail-closed guard.

`preserve` carries a scheduler-preempted victim's prior durable `queued_at`
forward as its FIFO ordering key, including through repeated preemptions and
restarts. `tail` instead rejoins the tail among equal-priority queued runs,
using the requeue event's actual timestamp as the new key. Neither choice
backdates journal event `ts`. This choice applies only to scheduler preemption:
fresh admissions, forks, and HITL answer/confirmation queue episodes establish
new current admission times. It is independent of `PREEMPTION` and
`PREEMPTION_MODE`.

A concurrent `cancel` wins over resume. Priorities and queue order persist in
the journal across restarts.

### Saved interaction projection

Suspended owners retain their own prompt and installing journal sequence. The
one-at-a-time API projects the first remaining owner in stable owner-path order;
answering or completing, failing, or skipping that owner projects a real survivor
with its recorded sequence, not a newly generated confirmation request. Merely
observing a saved prompt through the engine neither dispatches its executor nor
appends a request or resume event. Recorded answers remain intact.

Current `run_waiting` and `confirm_request` journal events require the owning
`node`; this binds a prompt to the step that can resume it. Ownerless requests
from older qcg journals are refused rather than inferred by question ID or
projected globally. Finish or abandon those runs before upgrading; start a new
run if their pending interaction cannot be resolved.

Suspension publication and its local waiting-state commit serialize with answer
and confirmation acceptance. An answer accepted during suspension wins over the
old waiting transition; a peer-accepted answer also prevents a late `run_waiting`
append. The next engine pass consumes the recorded response under the execution
lease, rather than leaving an answered run parked or granting replay permission.

Folded-state schema 6 retains these per-owner sequences. Older caches are rebuilt
from existing journal events, including the latest request generation an older
runtime actually recorded. A missing sequence is never synthesized: projecting a
prompt without one does not bypass the service's generation validation. Existing
stale-answer and replay-authorization checks still apply.

### Elapsed-budget waiting policy

`ElapsedBudgetMode::WallClock` (the default, `wall_clock`) preserves total
wall-clock age from the first durable `run_queued` or direct `run_started`:
initial queue, preempted queue, questions, confirmations, and downtime all count.
Its existing resume-time clock-skew behavior is unchanged.

`ElapsedBudgetMode::ActiveExecution` (`active_execution`) counts the elapsed
wall duration of each **engine execution episode**, not CPU time. It includes
gateway/resource/input setup and startup cleanup inside the episode, lifecycle
hooks, retries and backoff, provider/network waits, and all already-started
parallel work **once for the whole episode**, not once per node. Normal initial
queue, scheduler-preempted queue, and HITL-paused intervals are excluded. Contract
validation, input resolution and directory/journal opening are preflight, before
an execution episode. An exhausted active allowance starts no new engine work.
This setting is independent of all three preemption settings and cannot be
selected by a run request or contract.

Fresh admissions pin the resolved mode in `run_queued`; direct execution pins it
in `run_started`. Requeues repeat that mode, adopted resumes read journal truth,
and forks inherit the checkpoint's mode, accumulated consumption, and any open
interval rather than applying today's deployment mode to the source's history.
Changing deployment configuration cannot reinterpret existing runs.
`run_queued` and `run_started` must use the current journal schema and pin the
mode explicitly; the pre-install converter rewrites supported schema-1/2
identity entries before the runtime reader starts. Each `run_started` and
`run_resumed` also needs a versioned `step_budget_baseline`. Missing or
inconsistent modes or baselines block execution before provider dispatch. Old
folded-state caches are rebuilt
from the journal; caches from newer, unsupported versions are refused.

Active accounting uses one durable `elapsed_accounted` ledger: accumulated
`active_nanoseconds` plus nullable `active_started_at`. The first active-mode
identity (`run_queued`, or `run_started` for fresh direct execution) atomically
establishes a zero total with a closed anchor, so a crash immediately after that
append is recoverable without a separate initialization record. Later identities,
including fork/requeue admissions, preserve the ledger and refuse a missing one;
they never reset consumption. Opening and closing records
sync the journal in both writer paths. An open record precedes episode work;
ordinary exits close using monotonic elapsed time before terminal/yield settlement
or publishing a service waiting/confirmation state. Pending prompts emitted by a
still-open episode are provisional, not yet eligible for service answers or
decisions. Nanosecond totals preserve subsecond consumption across suspensions;
in-process hard deadlines use a precise `Duration` remainder and monotonic
`Instant`, including while hooks, retries, and parallel waves run. Scheduler
interrupt truncates only its canceled suffix, never accounting records. Operation
replay still refuses indeterminate external effects.

A process crash or task abort can leave the interval open. Recovery under the
execution lease conservatively charges from its wall anchor through current wall
time, **including downtime**, syncs the closed total exactly once, then opens the
next episode if budget remains. A prompt with an open crash anchor is recovered,
not indefinitely parked as a free HITL wait. A fork of an open checkpoint uses
the same conservative rule. A closed record never charges the intervening wait
again. This assumes a **non-regressing wall clock across recovery**: a future
open anchor, invalid/missing active ledger, illegal transition, or arithmetic
overflow refuses execution instead of clamping or resetting consumption. Clock
jumps forward can overcharge after a crash; that is the deliberate fail-closed
tradeoff, not a claim to measure CPU use or reconstruct lost monotonic time.

Direct/ephemeral scheduler queueing has no durable admission and cannot charge
its pre-engine queue delay. Direct `wall_clock` behavior is unchanged: its clock
begins at `run_started`. Direct active episodes pin/account their mode when the
engine starts, but likewise do not account that earlier queue. Snapshot and
metrics `duration_ms` continue to mean wall lifetime, not active consumption.


### Measured latency/safety tradeoff

The supplied interrupt baseline for the one-slot long-command regression was
0.48 s test time: urgent work dispatched before the 60 s command ended, but the
victim later failed with indeterminate replay refusal. That regression now
explicitly selects `interrupt` to keep exercising the safety guard.

A bounded real one-slot comparison is reproducible with
`cargo test -p service --locked --offline bounded_scheduler_comparison -- --nocapture`.
It requests preemption during a command that sleeps 0.3 s before appending an
effect, followed by a dependent node. Boundary mode checkpoints the command once,
starts urgent work before the dependent node, then resumes without duplicate
effects and succeeds. In a focused local debug run, urgent work was admitted in
397 ms with default StepBoundary versus 77 ms with Interrupt (command delay: 300 ms).
Interrupt dispatched sooner but the victim failed with indeterminate replay
refusal. The original long-command regression passed in 0.48 s test time.
Additional regressions cover cancel racing with a draining yield, complete
parallel-wave checkpoint/replay, HITL winning over yield, and a gated command
held past five seconds without an implicit abort.

Local timings are observations, not guarantees:
the default trades current-boundary latency for avoiding scheduler-created
indeterminate side effects.

## Per-run generator package snapshots

API admission copies the accepted generator tree into the fixed
`generator-package/` directory inside the run directory. The bounded, no-follow
copy must hash to the accepted `package_sha256` before the run is queued. Runtime
contracts and package-relative files are loaded from this copy, not the installed
generator. Replacing or uninstalling the installed generator therefore cannot
change queued work, a resumed run, or a fork. The snapshot is run-owned content:
do not edit it; retention/GC removes it with the rest of the run directory.

`run_queued` and `run_started` carry the same full-package SHA-256 identity,
including across requeues and forks. `generator_path` retains its original
source-path meaning; no snapshot absolute path is journaled. `contract_sha256`
still identifies the contract, not the whole package, and package timestamps
remain excluded from package identity. This is an additive schema-v2 field;
legacy/direct events may omit `package_sha256` for read-only observation.

Execution re-verifies the snapshot after queueing and before entering the
engine. Service restart recovery rehydrates non-terminal service runs only when
they carry a package identity and their pinned snapshot is present and matches;
it never reloads the current installed package to repair them. A missing
identity or snapshot, or mismatched content, can prevent service startup or
shared-store refresh until that service run is repaired or removed under the
normal store ownership rules. Forks likewise verify and copy the source run's
snapshot and refuse missing/legacy/mismatched content. A previously admitted
fork retry verifies its own snapshot instead. Copy/checkpoint failures clean
only the fresh target, never the source or a pre-existing target. Package
pinning does not relax recovery refusal for indeterminate external effects.

**Direct execution is not package-pinned by the service.** `qcg run` uses its
supplied generator root and has no durable service admission snapshot.
Recognized direct journals are not service-owned or scheduled by service
recovery; they remain visible with their recorded non-terminal status. For
continuation or discard, follow the [CLI reference](cli-reference.md). The
existing pre-engine queue-delay accounting limitation remains unchanged.

## Run families: fork links and await

`POST /api/runs/{id}/fork` records the source as `parent_run_id`, visible in
snapshots and durable across restarts. A flow can join sibling runs with an
`await` node (`runs` plus optional `timeout_secs`), which succeeds with an
id-to-state map once every listed run is terminal. Unknown runs and timeouts
fail explicitly. Typical fan-out/fan-in: start or fork children, then await
them from a collector run before proceeding.

Queued snapshots carry RFC 3339 `queued_at`, the durable FIFO ordering key
shared by journal and memory, not necessarily the latest transition time:
under `preserve`, scheduler requeues retain the previous key. Fresh admissions,
forks, and HITL acceptances stamp a new key; `tail` scheduler requeues use their
actual event time. `queue_position` follows descending priority, then ascending
`queued_at`, then id (E16). Memory state is only a fallback for journals written before
the stamp existed; the journaled instant always wins, so every process
observes identical FIFO order. Position merges live and on-disk queued runs
under one FIFO; the on-disk half stops at the configured directory-scan cap
(`MAX_DIRECTORY_SCAN_ENTRIES`, default 100,000) and the position degrades to
`Estimated` instead of failing the snapshot, so the scan stays bounded as
run count grows. The on-disk half is served from a 1 s per-service cache
shared across that service's subscribers. The TTL runs from scan start and
bounds cache reuse, not the age of a displayed estimate: a slow scan can
observe a peer early and still serve that observation after the TTL, marked
`Estimated`, which delays position display without misordering execution
(the scheduler never consults this cache). Stale or capped scans likewise
serve `Estimated` positions; the ETag remains exact for the served body
regardless of position freshness — display staleness by design, never a
mismatched validator (E12/E16).
`GET /api/runs/{id}/queue-position` exposes the same merged order as a
lightweight read (state plus display-only position, no artifacts or metrics)
for staleness polling; the scheduler never consults it. The SPA polls only
the selected visible queued run every 5 seconds (single-flight, paused while
hidden with an immediate refresh on visible) and stops on tab switch,
destruction, or dequeue.
Network errors and HTTP 408, 425, 429, 500, 502, 503 and 504 retry on the
next tick. Other HTTP errors clear the stale position and stop polling.
Correct the problem (for 401, enter a valid API token in the sidebar), then
select the run tab again to retry.

On dequeue or a terminal event, the SPA shows the new state immediately
and fetches the full snapshot for prompts and artifacts. `run_waiting` and
`confirm_request` also trigger a snapshot fetch: the SPA takes prompts only
from the authorized snapshot, not from potentially redacted events. For all
these fetches, the same transient failures trigger up to four retries after
0.5, 1, 2 and 4 seconds, even if the stream stays silent. A new such transition,
a tab switch or a fresh snapshot supersedes recovery. Other HTTP errors
or exhausted retries leave the state visible; correct any access problem
and reselect the run tab to reload the snapshot.

### Queue position quality and preemption

`queue_position_quality` is `exact` for a complete local observation,
`estimated` for shared-store/peer observations or an incomplete directory scan,
and `unavailable` when no queued position can be derived. The SPA prefixes
estimated positions with `≈`. Display caches never drive scheduling.
Priority descends first, then equal-priority runs use their durable queued time
(FIFO). Higher priorities may preempt lower ones. Finished steps replay from
the journal; interrupted external operations with indeterminate outcomes
refuse automatic replay. Preemption is therefore not a promise that every
external command or side effect can safely restart.

The observation cache shares `READ_CACHE_MAX_BYTES` bytes of conservative
retained-memory charge (64 MiB by default) between full detail views, compact
run-list projections, and in-memory ordering metadata. Full views also have a
`MAX_TRACKED_RUNS` count limit; compact projections and ordering metadata are
bounded by their byte charge instead. Journal views share an indexed LRU;
oversized views are returned without retention. The budget excludes transient
request/parser buffers and is not a total process RSS limit.

Server `GET /api/runs` paging depends on store mode. In shared-filesystem
mode, filtered pages (state, generator, or since) reuse a current complete
ordered index when one exists and fall back to the capped directory census
when it cannot supply a valid page (stale or unreadable membership
generation, a missing or replaced candidate, or an empty first
filtered page). Out-of-band same-ID replacements outside the examined rows
are detected by the background shared rescan, which stamp-validates cached
facts (stats only) and invalidates the
index when a stamp moved, so the replacement is reflected after the next successful shared rescan (default sleep 5s between successful passes; longer after failures); until that rescan a shared filtered page may
miss such a replacement (same staleness bound as shared membership between
rescans). A budget-dropped secondary (generator) order does not by
itself fall back to a census: the warm global order is scanned and filtered
in memory instead, raising key-scan work rather than directory I/O (an empty
first page in that state still falls back, above). In exclusive mode, filtered pages
use the capped census directly. Enumeration and freshness are separate
costs: a census enumerates directory entries under
`MAX_DIRECTORY_SCAN_ENTRIES`, while every run examined to fill a page
(including the lookahead row) has its journal refreshed on either path,
including its invalidation sidecar. Unchanged journals reuse revision-bound
projections; changed compact views are rebuilt from the opened journal.
Parse failures never serve stale selected results.

Unfiltered pages can likewise seek `(started_at, run_id)` in
a bounded, rebuildable ordered index, selecting only `limit + 1` keys. Every
candidate is still refreshed and its key checked. Missing or replaced candidates
invalidate the index and fall back to the capped census. In shared-filesystem
mode, QCG writers advance a durable membership generation under an exclusive
lease before changing membership. Readers reuse the index only under a shared
lease with a matching generation and hold the lease through candidate validation.
A changed or unreadable generation uses a capped census without reusing or
publishing the shared index. Readers wait for a busy lease on a blocking worker,
so a census never races an active membership mutation.
In exclusive mode, fresh API start/fork identities are inserted immediately
after their durable queue event; concurrent or incomplete membership writes
force a census until resolved. Direct-run execution disables this fast path
until restart because its writers are not
tracked admissions. Busy maintenance or insufficient cache budget also falls
back to the census. The service GC path invalidates ordering metadata; deletions
by other maintenance operations are detected when their key is selected, and
stale keys outside a page cannot change that page. No catalog is persisted:
restart learns ordering from authoritative journals. Response bodies, cursors
and body-derived ETags are unchanged.

## Install backup maintenance

Recovery records are external sibling files, not package contents. The bounded
(4096-byte), typed JSON record contains `schema: 2`, a safe single-component
`id`, the exact `backup` basename, and `phase` (`prepared`, `owned`, `restoring`,
or `cleaning`). It is created exclusively without following an existing symlink;
all bytes and the file are synced, then its parent is synced where supported,
**before** moving the old target.
After the no-replace move, the parent is synced before the live commit
atomically replaces and syncs the sidecar with `phase: "owned"` (including a
parent sync). A crash before the move can leave an orphan prepared sidecar
with no backup directory.

A prepared sidecar proves intent only. If its backup basename exists, retry,
recovery, sweep and uninstall retain the directory and record: they cannot
know whether the no-replace move succeeded or an unrelated directory arrived
first. Even a valid package with the expected ID does not resolve ownership.
This includes crashes immediately after successful rename, backup-parent-sync
failures, and interruptions before the ownership update. A missing target is
not automatically restored in this ambiguous state; inspect and validate the
copies, then explicitly move the intended package/records to resolve it. Never
promote a prepared record to owned merely because a directory exists.

Recovery, sweep, commit and uninstall share ownership parsing and ordered
cleanup. Only regular `owned` sidecars with supported schema, safe ID and
matching basename own a real backup directory. Malformed, oversized, symlinked,
unsafe or mismatched records; unmarked backups; schema-1 intent-only sidecars;
legacy in-package `.backup.json` markers; and symlinked backup paths outside a
restoring/cleaning record are unknown and retained for operator inspection,
never adopted or age-deleted. Legacy markers are not migrated.

For a missing target, recovery requires exactly one owned backup directory,
validates its SBOM/inventory-aware contract and manifest ID, then atomically
persists and syncs `phase: "restoring"` **before** renaming it back without
replacement. It syncs the parent before retiring only the restoring sidecar;
this successful live path never accesses the now-vacant backup basename.
A definite no-move target-conflict error from the rename permits the live
process to persist `owned` again. Other rename errors, sync failures and
interruptions (including just before the restore rename) retain ambiguity.

A restoring record never authorizes deletion or restoration of anything at
its backup basename. If that path exists (even as a valid matching package,
symlink or non-directory), retry, sweep and uninstall retain it and the record.
If the target is missing, retain the record for inspection even if the backup
is also absent. Only an absent backup path plus an inventory-verified current
target and successful parent sync permit retry/sweep/uninstall to retire the
sidecar alone. This prevents a directory planted after the restore rename
from being mistaken for the old recovery package. Resolve an interrupted
pre-rename restore explicitly after inspecting the original package; never
promote a restoring record merely because its backup still exists.

Owned cleanup probes pre-mutation failures first, then atomically persists and
syncs `phase: "cleaning"` **before** removing the backup. It syncs the parent,
removes the sidecar and syncs the parent again. A crash/error after removal can
therefore never leave an owned record authorizing deletion of a directory
planted at the vacant basename. A cleaning record, like a restoring record,
never authorizes deletion or restoration of an occupied basename, including
non-directories and symlinks: retry, sweep and uninstall retain both path and
record. Only an absent backup path, inventory-verified current target and
successful parent sync permit retiring the sidecar alone. If the target is
missing, retain the record even when the backup is also absent. An interruption
before backup removal (or a partial/failed removal) leaves ambiguity requiring
operator inspection; never promote a cleaning record merely because its backup
still exists. This addresses persisted-phase interruption gaps, not general
path replacement by a same-user process bypassing CLI locks.

Invalid packages or multiple candidates produce an actionable error and remain
untouched. Resolve ambiguity by inspecting and explicitly moving conflicting
records/copies out of the generator parent; do not automatically select the
newest. Unknown copies require operator validation rather than automatic repair.

An ordinary publication rename failure attempts the same no-replace, verified
restore. Restore failure retains recovery state. A successful publish rename
followed by a parent-sync failure is **not** rolled back over the possibly
published target: its backup and sidecar remain. Before a further replacement,
old owned records must be cleaned only after the current target verifies and
its parent sync succeeds; otherwise replacement refuses with cleanup pending.
This also handles orphan sidecars with no backup directory. A prepared,
restoring or cleaning record can authorize removing only that sidecar, never a
directory at its basename.
An orphan with no verified target needs operator inspection; it cannot
authorize deletion or restoration by itself.

The stale sweep has a one-hour sidecar age gate, but age alone never authorizes
removal: a verified current target and successful parent sync are required.
Cleanup durably relinquishes ownership as cleaning before removing the backup,
then syncs the parent, removes the sidecar and syncs the parent again. Failures
are reported; retry retires a cleaning sidecar only under the absence and
verification rules above. No recovery backup is owned by a delete-on-drop guard. Successful uninstall performs this cleanup
under its exclusive-global/per-ID locks **before** removing the target, so
later maintenance cannot resurrect it from owned records. Unknown data remains.
Maintenance takes global-process → global-file → shard → per-ID locks in that
order, tries rather than waits, and skips contention with active publication or
uninstall. Closure publication retains its existing full-closure locking.

Durability is platform/filesystem dependent. Unix parent-directory open/sync
failures are surfaced. On non-Unix platforms the directory-sync helper is
currently a no-op: the sidecar file is synced, but no directory-entry or
power-loss durability is promised. Linux uses `RENAME_NOREPLACE`; elsewhere
no-replace uses existence probes plus CLI locks and a plain directory rename,
so lock-bypassing filesystem changes retain a check/rename race. Parent syncs
order directory entries; they are not a claim that all package payload files
are recursively flushed or that hardware/filesystems honor flushes under power
loss. Fault-probe tests exercise protocol ordering and error retention, not
physical power-loss behavior.
