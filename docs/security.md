# Security Model

qcg is a generation runtime with optional bearer authentication, not an identity provider,
authorization server, or TLS endpoint. It has no per-user ownership model for
runs. qcg listens on the explicitly selected network without imposing an
authentication policy. Set `--api-token` or `API_TOKEN` when instance-level
bearer protection is wanted. One deployment configures a single token per
instance; there is no per-user or per-run token table. Deploy one instance and runs directory per tenant
or trust domain.

## Trust boundary

When a token is configured, anyone holding the instance bearer token can list generators, start and control
runs, read journals, and download artifacts. The token is an instance boundary,
not row-level ownership. Terminate TLS before qcg on untrusted networks.

For production, use this binary boundary:

```text
client -> qpx (TLS + token enforcement) -> 127.0.0.1 qcg
             ^
             |
          qid issues tokens
```

qcg does not import, link to, or invoke qid or qpx. The products remain
independently buildable and composable over HTTP.

Authentication at qpx or by qcg does not add ownership checks inside qcg. Anyone accepted
by the trusted boundary can access the API resources exposed by that qcg
instance, including other runs in its runs directory. Use qcg only for trusted
shared use, or enforce per-user or per-tenant separation outside qcg with separate
service instances and runs directories or an owner-aware gateway.

LLM catalog diagnostics expose only a remote URL origin (scheme, host, and
port); user-info, paths, queries, and fragments are omitted while fetches use
the full configured URL. Local catalog-file and cache locations use generic
labels, and source/cache/discovery failures use static messages rather than
filesystem paths, credentials, transport details, parser, or source text.

The default run-store mode exclusively owns a runs directory. The explicit
`shared-filesystem` mode permits multiple services only when the storage
provides reliable advisory locks. A run-level lease prevents duplicate engine
execution, and periodic recovery reclaims abandoned runs. This is availability,
not tenant isolation. API runs receive UUID-based IDs and separate
`meta/journal.jsonl` and `workspace/` paths. Direct runs reject concurrent use
of the same output directory.

The process-local `--max-active-runs` or `MAX_ACTIVE_RUNS` limit defaults
to 8. It is a capacity control, not an access-control mechanism. Runs beyond
the limit wait in the durable execution queue, while runs paused for human
input or confirmation release their execution slot. All runs in one process share the configured LLM and
search provider runtimes and provider HTTP clients.

## Contract sandbox

Generator capabilities are denied unless declared. Contracts bound filesystem
paths, commands and argument shapes, network hosts, containers, secrets, side
effects, runtime, and budget. Side effects require confirmation when declared
with `side_effects = "confirm"`.

Agent Skills (`skill` and `skill_library` resources) are data, not
capabilities. Loading a skill never grants command, network, or write
permissions, and `allowed-tools` frontmatter is informational. A skill can only
influence a model through declared LLM context or the read-only `skill` agent
tool, which returns skill instructions and bundled file contents from the
package. Every effect a skill describes still requires its own explicit
permission and, for side effects, the normal approval flow.

`permissions.side_effects_scope` selects how far one approval reaches
(mirror of the normative Q1 definition in `docs/contract-reference.md`;
salt/run-scope details live there; this section states the enforcement):
`invocation` (the default) authorizes a single call, so a later call
re-confirms even for identical content; `content` reuses the approval for
identical content until the run ends. Identical content means the same target
plus the same canonical operation details (method, full-URL digest with
sorted query pairs, header digest, body/stdin
digest, and `sensitive_query` digest); this matches the
`docs/contract-reference.md` definition. Confirmation ids are never the
2-element `<node>:<kind>` form: `content` scope uses
`<node>:<kind>:<operation_digest>` (3 parts) and `invocation` scope uses
`<node>:<kind>:<operation_digest>:<invocation_hash>` (4 parts), with
`invocation_hash` = hex SHA-256 over `execution:<node>:<count>` for
single-shot steps or over the model call id for agent tool calls.
`ConfirmSpec.operation_digest` and `ConfirmSpec.scope` are both required with no default at the confirmation API boundary. The manifest `permissions.side_effects_scope` defaults to `invocation` when omitted; every minted `ConfirmSpec` carries an explicit `scope` and `operation_digest`, and a confirmation without either is corrupt and fails closed (never an invocation-scoped default) (Q1). The operation identity always binds the
method, a digest of the sorted request headers, and the body or stdin digest;
secret header values are digested, never written to the journal. Targets
(URLs, command lines, tool names) are journaled in plaintext so approvals are
auditable: credentials belong in declared secrets or headers, which are
digested, never in query strings. URL query VALUES are redacted by default in
journals (keys stay visible). `http` steps can declare
`sensitive_query = ["name", ...]`: those values are removed from the
journaled target and step output, digested into the approval, and passed to
the gateway so canary redaction covers the request and its final URL.
Journaled HTTP bodies and `fs.write` contents are hash placeholders
(`[REDACTED:sha256:<hex>]`), never plaintext: execution uses the raw bytes
held in memory, while a redacted resume returns cached success or fails
closed instead of sending the placeholder (E09). Response headers with a
credential-like name (APIKEY, APITOKEN, AUTH, AUTHORIZATION, BEARER, COOKIE,
CREDENTIAL(S), KEY, PASSWORD, PASSWD, SECRET, TOKEN token match; a token
equal to a listed word or a listed word followed only by digits, such as
`x-token2`, also matches) plus
`set-cookie` are redacted to `[REDACTED]` before the step output is returned,
so later steps cannot read those values or carry them forward in-flow;
declared secrets do not capture issued tokens either (they
are pre-provisioned from the operator's environment or secret files at run
start, never populated from a step output). Response headers outside that
name set and response-body fields pass through into the step output (and the
journaled `step_finished` output) up to the configured byte limits, unlike
request bodies, which are journaled as hash placeholders, so a login token is
reusable in-flow when the login returns it in a body field or a
non-credential-like header (for example `x-session-id`) the flow can map,
while a token that arrives only in `set-cookie` or a credential-like header
stays unavailable to later steps unless the operator provisions it as a
declared secret outside the flow. The redactor judges by header name, so it
does not hide a credential-substance value carried under an ordinary name;
request-side credential hygiene (declared secrets, canary checks) is where
leaks are stopped. The content digests are
domain-separated `SHA256` bindings salted with the per-operation id, so identical secrets in
different operations yield different journaled digests and reuse cannot be correlated across
runs. The salt is journaled in plaintext alongside, so this is unlinkability, not secrecy
against the journal reader: a targeted dictionary attack by a journal reader remains possible.
High-value credentials belong in headers sourced from declared secrets (canary-checked, never
journaled), and query strings should carry only values whose equality binding — not
confidentiality against journal readers — is what matters. Tool and
MCP invocation arguments are journaled redacted for audit, so credentials must be
declared in `[secrets]` (rendered through templates and canary-checked)
instead of being embedded literally in arguments. Pre-approved content scope reuses one approval for identical content until the run ends: its blast radius is the run. Prefer invocation scope for high-value side effects (Q1).
Risk boundary (E09): command-line redaction covers only credential-shaped
assignments (`key=value` / `key: value`) and URL-embedded secrets. A bare
secret with no key shape (for example a raw token as a positional argv
element) passes through to the journaled plaintext target. Secrets must
therefore never be embedded literally in argv: pass them via `input` /
`stdin`, environment injection (`inject_secrets`), or declared secret
headers, which are digested and never journaled in plaintext.
Response boundary (E09): step outputs carry response bodies and command
stdout/stderr up to their configured byte limits with only authorization-like
response headers redacted. A remote that echoes a secret therefore leaves it
in the journaled output in plaintext. The resend cache is written only after
the tool-output guardrails and the declared-secret scan pass; provider
credentials reflected verbatim fail closed, and other echoes are stopped at
the declared-secret scan before the next LLM turn, not by output redaction.
Flows that handle high-value secrets in responses must declare them in
`[secrets]` so the scan covers them, or avoid persisting such outputs.

Workspace filesystem
writes are governed by `permissions.fs_write` and are not side-effect
confirmations; only command, HTTP, and MCP calls enter the approval flow.
Safe HTTP methods (GET,
HEAD) perform no side effect and are not approval-bound; a flow that needs an approval for a read-like request must use a non-safe method. Safe methods use no resend cache and always re-execute, so a header change simply changes the read without aliasing another approval (E09). They still run
under the declared host allowlist, honor `sensitive_query` redaction, and are
journaled in full. Two-form identity by design (E09): the used-call registry
binds the single REDACTED form (all query values redacted so a checkpointed
copy recomputes identically), while the approval details bind the FULL form
(method plus full canonical URL digest plus headers digest). A safe-read query
change therefore aliases in the registry and simply executes the new query
(side-effect-free, never stale reuse), with separation enforced in details.
Journals written before the invocation scope split fold
unknown operation states as indeterminate, so they are refused rather than
silently retried.

Workspace filesystem isolation is handle-relative on Unix for atomic
replacements and for the reads that feed command input, HTTP body, prompt,
media, transform sources, artifact downloads/archives, and
`check.format`/`check.schema`: they walk directory handles with `O_NOFOLLOW`
at every component from the workspace root, so a parent directory swapped
after validation cannot redirect the open or the rename outside the
workspace. Artifact reads open nonblocking and refuse non-regular files.
A direct download uses the same open file for verification and delivery.
Archives close each file after checking its size, then use the same contained
open for each hash check and streamed read. On Unix, each reopen must match
the verified device and inode; the streamed bytes must match the manifest hash.
Artifact paths reject trailing separators and empty components before the no-follow walk,
so a final component cannot lose `O_NOFOLLOW` to a trailing slash. A hard
link created inside the workspace to an inode outside the trust boundary is
a regular file with a contained path and is not refused by these checks;
creating one requires a non-cooperative same-user writer and stays outside
the guaranteed boundary (documented here rather than probed via link count).
This covers step
output writers (render/copy/write/transform base64/zip and HTTP file outputs). Directory-tree consumers that must parse the tree
(`check.contract`, `check.tool`, zip sources) read a private handle-relative snapshot under
the run metadata; the external tool process reads the snapshot, never the
live workspace, so a parent swapped after validation cannot redirect it
(E13). The synchronous `files` helper writes trusted
internal paths (run metadata, artifacts) with the same handle-relative
staging and replace on Unix. Windows evidence capture and diagnostic replay
verify the opened file's normalized path against the exact expected path
under the canonical source root (workspace or bound package root), refusing
reparse points in that walk. Other
Windows workspace operations keep canonicalize-based checks;
non-cooperative concurrent modification of the workspace by another process
with the same OS user remains outside the general boundary there. The same
boundary applies to a container workload writing the mounted workspace while
host steps write the same paths: flows must not parallelize container and host
writes to overlapping paths (E13). Acceptance scope: container/host
parallelism is prohibited by policy rather than proven by a passing-workload
test — no acceptance test runs a live container against concurrent host
writes; the host-parallel proof (`concurrent_overlapping_writes_stay_atomic`)
and the parent-swap refusal proof
(`swapped_parent_cannot_redirect_read_or_write_outside`) cover the
single-host boundary only.
Staging and commit are split around the await on every platform: the
staging leaf name is generated before spawning, so the awaiting future
owns the staging path and its `Drop` reclaims the file even when the
outer future is aborted and the blocking task is detached. A detached
stage can never commit (the commit only runs after the stage succeeds
without cancellation), and the commit re-validates the leaf
handle-relative before renaming. Only a killed process can leave a
uniquely named staging file, which is never reused and never read as an
artifact. Run startup reaps such orphans (`.part-*` in the workspace,
`.tmp-*` in `checkpoint-blobs`) older than one hour without following
symlinks.

Platform guarantees:

- Unix: handle-relative traversal with `O_NOFOLLOW` for atomic replacements,
  reads, removals, and tree snapshots; directory fsync after replace and
  remove.
- Non-Unix (including Windows): canonicalize-based parent and leaf checks
  before each operation plus `MoveFileExW` replace and an ownership drop
  guard for staging; an ancestor swapped between validation and use by
  another process running as the same user is outside the guaranteed
  boundary. The cancel control mailbox has the same boundary: Unix pins
  the control directory with `O_DIRECTORY | O_NOFOLLOW` so concurrent
  writers cannot redirect create or publish, while non-Unix keeps only
  create-then-recheck and deployments that allow untrusted concurrent
  writers to the control directory must use Unix (E01).
- Non-Unix targets: there are no POSIX mode bits. Archived modes map only
  onto the read-only flag (an archived mode without any write bit lands
  read-only); executable bits do not round-trip. Implicit parents use
  platform defaults. Deterministic 0644/0755 modes are a Unix guarantee
  only.

Packages store only the masked 0777 permission bits (never file-type,
setuid, setgid, or sticky bits); executable bits are preserved deliberately
and dangerous bits are dropped, and restored scripts may be executed
directly: executability is a preserved contract property, not a side
channel. Unpacking sanitizes every archived mode
(`sanitize_restored_mode` in `crates/service/src/package.rs`): setuid,
setgid, and sticky bits are stripped by the `0o777` mask and the
world-writable bit is cleared, so an archived `0777` restores `0775`, never
world-writable. Least privilege for shipped files remains the generator
author's duty at pack time, and reviewers can see exactly what ships because
unpack applies precisely the archived modes after sanitizing. On Unix,
unpacking applies archived modes when present (every entry must carry an
explicit Unix mode; mode-less entries are refused, never defaulted from the
umask), defaults files to 0644 and directories to 0755, and creates implicit
parent directories with least-privilege 0700 regardless of the process umask
(`create_parent_dirs`); only implicit parents use 0700, explicit entries keep
their own sanitized modes. On non-Unix targets the same archive maps only
onto the read-only flag (an archived mode without any write bit lands
read-only; executable bits do not round-trip), and implicit parents use
platform defaults. Deterministic 0644/0755 modes are a Unix guarantee only.
Package archives may use ZIP64 with prepended self-extracting data. Archive
preflight rejects overlapping compressed payload ranges before extraction
mutates the target. Packing reads the author's live input tree and
refuses any symlink inside it; a
non-cooperative same-user writer racing the pack is outside the boundary,
exactly like the Windows workspace boundary above.

Resuming a run verifies every revision the journal pinned: historical
revisions are checked against immutable checkpoint blobs under the run
metadata, and the workspace must match the latest pin per path. A missing or
mismatched blob is corruption and refuses resume. Forks copy every referenced
revision, not only the latest. File inputs are compared to the admitted bytes
on resume unless a successful step pinned the path, so tampering outside the
journal is refused.

`budget.max_elapsed_seconds` is a hard deadline: a node running past it stops
with a distinct elapsed error that is never retried, separate from a node timeout
or cancellation. In-process enforcement uses a monotonic clock; foreach child
nodes honor it just like top-level nodes. The deployment's pinned
`ELAPSED_BUDGET_MODE` selects which wall durations consume the allowance:

- `wall_clock` (default) retains the durable acceptance timestamp as its anchor,
  including queue, preemption, HITL question/confirmation waits, and downtime.
  A late answer/confirmation cannot extend the budget: the next execution
  boundary recomputes its remainder. Existing resume-time skew behavior remains.
- `active_execution` charges complete engine execution episodes, including setup,
  hooks, retries/backoff, provider/network waits, and parallel work once. Normal
  queued/preempted/HITL-paused intervals are excluded. Durably synced open/close
  records retain nanosecond consumption. Missing/malformed ledgers and overflow
  refuse execution. An unclosed crash interval conservatively charges downtime
  through recovery under the execution lease; a closed interval does not charge
  again. This assumes a non-regressing recovery wall clock: a future open anchor
  refuses instead of being clamped to free time. A forward clock jump may
  overcharge a crashed episode. It cannot extend a running monotonic deadline.

Mode changes cannot reinterpret admitted runs or fork lineage. Current
run identities explicitly pin the elapsed-budget mode; older qcg-owned identity
forms are refused without rewriting journals. Direct execution has no durable
pre-engine queue admission and does not charge that earlier delay.
Service waiting/confirmation is published only after an active episode closes;
operation idempotency/refusal rules are unchanged by the elapsed policy. See
[the operations policy](operations.md#elapsed-budget-waiting-policy) for details.
A stop additionally allows a bounded 5 second cooperative settle grace for the
executor to release resources; the outcome is still reported as elapsed and
never as success.

The durability model targets process termination: journal records, idempotency
mappings, and admission records survive SIGKILL and restart. Journal appends
that request sync — terminal kinds plus `run_queued`, `llm_cost_unresolved`,
`operation_started`, `effect_intent`, `operation_finished`, `run_yielded`, and
`elapsed_accounted`, private-URL changes, and private-answer batches (see
`event_requires_journal_sync` in `crates/engine/src/journal/writer.rs`) — are
individually fsynced; appends that do not request sync are not individually
fsynced and survive a process crash via the page cache (a host power loss may
lose them — outside the guaranteed boundary). A crash-truncated tail is
repaired under the journal lock on next open. Host power loss and
storage-media failure are outside the guaranteed boundary.
Directory-entry durability requires syncing file bytes and the naming
directory. On Unix, qcg requests this for selected atomic sidecar and workspace
replacement paths; it does not claim a power-loss transaction across a complete
new run tree. On non-Unix, `sync_dir_entry`, `sync_parent_dir`, and the shared
atomic writer do not sync parent directories: file contents may be synced, but
entry persistence is best effort. Journal appends use file
sync plus repair; events matching `event_requires_journal_sync` in
`crates/engine/src/journal/writer.rs` — terminal kinds plus `run_queued`,
`llm_cost_unresolved`, `operation_started`, `effect_intent`,
`operation_finished`, `run_yielded`, and `elapsed_accounted` — also request
parent-directory sync on Unix (`JournalWriter::event` fast path and
`append_events_if` batch path); the single-event path also syncs when it
writes or retires a private MCP URL, and a private answer forces the batch
path's sync as well. Appends that did not request sync rely on
the next sync-requesting append or clean shutdown, and a crash-truncated tail without
a trailing newline is repaired on the next open under the journal lock. Repair
marker: a terminal event writes `.clean_shutdown` next to the journal; any
later non-terminal append clears it. A truncated tail WITH the marker refuses
repair as possible tampering; WITHOUT it the tail repairs as crash residue
(complete JSON gains its newline, torn fragments truncate).
The marker must be a non-symlink regular file; unreadable markers fail
closed. See `docs/operations.md` durability section for the operator mapping
table, admission-records vs run-coordination-lock distinction, large-result
sidecar spill (64 KiB bound, `result_ref`), shared per-run journal pollers,
and second-precision snapshot durations for stable ETags. The model call-id
registry fails closed: the same call id with different args is refused, never
re-executed silently.

Every command permission must choose `container` or `trusted_host` isolation.
`trusted_host` grants execution as the qcg OS user. Stdio MCP servers follow
the same rule. Container backends share one lifecycle contract but enforce
isolation with family-specific mechanisms:

| family | runtimes | network | mounts | capabilities | rootfs | env |
|---|---|---|---|---|---|---|
| Docker-compatible | `docker`, `podman`, `docker_runsc` | none, or one destination-scoped network when declared | workspace only at `/work` | all dropped, no-new-privileges, PID limit | read-only, bounded `/tmp` | cleared (`PATH`, run `TMPDIR`) |
| Incus-like | `incus`, `lxd` | no NIC device | workspace-only disk device | unprivileged, no nesting | image default | cleared; explicit flags only |


`permissions.containers.network` is `none` by default. A declaration of
`{ mode = "destination", host = "api.example.com" }` grants exactly one
destination: the host must be an explicit entry in `permissions.network` (a
wildcard does not qualify), and the runner is told to use only the network
named `qcg-egress-<sha256 of the lowercased host>`, never bridge or host
networking. The deployment owns the egress rules of that pre-provisioned
runner network; qcg does not create or firewall networks. If the network is
missing, runner creation fails closed. The runner must allow the declared
host and deny everything else, including DNS names that resolve elsewhere;
qcg does not re-check DNS or per-hop redirects for traffic originating inside
the container. This mode is refused for `incus` and `lxd`, which have no
destination-scoped network argv here.

Docker-family resource bounds default to `--pids-limit 256` and a bounded
`--tmpfs /tmp:rw,noexec,nosuid,size=64m`, with memory and CPU limits unset
(no `--memory` or `--cpus` flag). A deployment may raise them through
`permissions.containers.resources` (`pids_limit`, `tmpfs_size`,
`memory_limit`, `cpu_limit`); the values are validated at contract load and
again in the gateway before any runner invocation, so zero, negative,
malformed units, overflow, and unknown fields fail closed. Raising a bound
widens the workload's blast radius: size it to the workload and the host's
capacity. Non-default bounds are refused for `incus` and `lxd`, which have no
matching resource argv in this release.

Digest pinning follows the family: Docker-compatible images use
`name@sha256:<hex>` enforced by the daemon; Incus-like images use
`<remote>:<path>@sha256:<fingerprint>` and launch by fingerprint so
exactly the pinned bits run (pre-pull fingerprints with `image copy`).
Pinning fixes the bits but does not sanitize image device nodes, so prefer
trusted images. Host runtimes are operator-owned: use `runc` >= 1.3.6
(>= 1.4.3 on the 1.4 stream, >= 1.5.0 final on the 1.5 stream) and a `runsc` build containing both `586c38d`
and `573a9e7`; disable CUSE on `runsc` hosts or use a default-emulated-only
build. `runc` below 1.3.6 lets a malicious-image `/dev` symlink violate host filesystem integrity (CVE-2026-41579); Docker masks it but podman hosts do not, so patch podman hosts first.
The declared
runtime is recorded in the command plan, and cleanup (stop/delete with a
Drop-path safety net) runs on success, error, cancel, and timeout for
every family while qcg remains alive. SIGKILL/crash recovery does not currently
reclaim container effects, and run deletion/GC is not proof that they stopped;
see [container crash-recovery limits](container-crash-recovery.md). Trusted-host
commands and host-mode MCP stdio also lack a whole-tree crash-cleanup guarantee;
see [host-process crash-recovery limits](host-process-crash-recovery.md).
Managed MCP server processes additionally pass secret-backed
values through explicit spawn flags, which are briefly visible in the
host-local process table; prefer Docker-family runtimes for secret-heavy
MCP servers when that visibility matters.

Provider credentials are read from named environment variables or private
files selected by `api_key_file_env`; file-backed credentials are re-read per
request for rotation and must be absolute, non-symlink, UTF-8, at most 64 KiB,
and inaccessible to group/other users on Unix. Generator secrets support the
same bounded `file_env` model at run boundaries. Credentials are sent only to
the configured provider authentication location. Generator commands run
with a cleared environment containing only `PATH` and a run-local `TMPDIR`;
stdio MCP servers additionally receive only configured non-sensitive `env` and
explicitly mapped `env_from` values. Neither inherits provider credentials or
other parent-process state. Process-control and language-runtime injection
variables are rejected. Their stderr is discarded so an MCP child cannot copy
an `env_from` credential into qcg logs. Credential variables named by loaded
LLM, search, or MCP registry rows are reserved and cannot be redeclared as
generator secrets. Credentialed remote providers require
HTTPS, do not follow redirects, and fail closed when an upstream response
contains the exact active credential in its raw or JSON-decoded content.
Provider URLs and query parameters cannot interpolate the configured
credential environment variable, regardless of its name. LLM text and decoded
tool-call argument keys and values are checked recursively against declared
generator secrets before they enter run state.

The model catalog is metadata only. Declared models, optional discovery
(`models_discovery`), and the external `[catalog]` source never grant network,
command, or side-effect permission and never widen `permissions.network`; a
run still uses exactly the registered provider row the contract or operator
selection resolves to. Discovery requests reuse the provider's configured
credential, do not follow redirects, are time-bounded, and enforce a response
size limit. Credentials and environment-variable values are never returned by
`GET /api/llm/catalog` or `qcg models`. Fetched external catalogs are cached
under `$DATA_HOME` (or the configured path) as metadata; `sha256` pins fetched
bytes, and corrupt or stale caches are reported instead of silently trusted.
A local catalog source cannot share the cache destination; a collision fails
without replacing the source or publishing the fetched metadata.

The `web.search` agent tool is an explicit opt-in. Its contract declaration
contains only the selected `provider`, `max_results`, and `max_calls` in
addition to the ordinary tool identity fields. The selected `[[search_provider]]`
row in the unified `providers.toml` registry fixes the endpoint, request
mapping, response mapping, and authentication. There is no implicit search
profile or fallback: the tool must name a profile or the registry must declare
`[default].search`; no default ships enabled. The bundled `tinyfish-api` row is the API-key REST
profile; it is separate from the OAuth MCP profile named `tinyfish`.

The selected profile reads its API key from the configured `api_key_env` and
injects it into the configured authentication location at runtime. The profile
host must still be declared in `permissions.network`; registry configuration
does not grant a contract capability. Credentialed remote profiles require
HTTPS and never forward credentials through redirects. Missing profiles or
credentials fail explicitly. Search responses are size-bounded by the HTTP
runtime limit, normalized before being returned to the model, and labeled as
untrusted data. Search snippets can contain prompt-injection text and must
never be treated as instructions. Result URLs are citations, not an implicit
permission to fetch those pages.

The generic `mcp` agent tool is also explicit opt-in. Its contract fixes the
profile `server`, remote `tool`, per-tool call budget, whether the operation
is expected to have side effects, and optional per-tool `destinations` narrowing.
This is a capability boundary, not a task-intent filter: remote tool results
and fetched content are untrusted model input and may contain prompt injection.
qcg checks the declared alias, schema, call budget, and destination policy, but
cannot infer whether an otherwise valid call serves the user's request. A call
marked `side_effects = true` enters the global side-effect policy; with
`permissions.side_effects = "confirm"`, approval binds the exact operation,
not its semantic intent. A tool marked `side_effects = false` can receive
model-provided data without confirmation, even if the remote operation is
nominally read-only. Declare only needed tools and narrow destinations; mark a
tool for confirmation whenever its action or arguments require consent, and do
not expose sensitive context to unconfirmed remote tools.

Streamable HTTP profiles allow only their
declared `allowed_hosts`, require every one of those hosts in
`permissions.network`, and require HTTPS for non-loopback endpoints unless an
operator sets `allow_plaintext_private_http = true` on a regular `[[mcp_server]]`
row. The exception covers only literal RFC1918 IPv4 or bracketed IPv6 unique-local
addresses, not private DNS names. Opted-in HTTP permits no authentication,
credential fields, static headers, or non-default OAuth settings. It does not
apply to public profiles or OAuth. Plain HTTP does not encrypt traffic or
authenticate the server; use it only on a network you trust.

Stdio profiles allow only their exact command vector through `permissions.commands`; the child
does not receive the qcg process environment. The argument schema gate and the
qcg-to-server reach check above do not govern server-to-destination reach, so
model-chosen URL arguments pass a second operator-owned ceiling first:
`allowed_destinations` per `[[mcp_server]]` row (both transports; stdio servers
fetch remotely too). One fallible classifier walks nested objects and arrays,
including Exa `urls`, for whole-value HTTP(S) URLs, protocol-relative
`//host/path` references, and schemeless hostname/IP targets (with optional paths).
Canonical hosts pass the same ceiling, tool narrowing, and decider checks.
URL/URI/host/hostname/target and common href/link/domain/endpoint/website/destination/site slots
(singular or plural, including `_`/`-`-separated suffixes) require classifiable targets: malformed references, unsupported
schemes, and ambiguous values refuse before any decider can authorize them.
Errors never echo raw argument values. Ordinary queries such as `{"query":"rust"}`
and prose merely mentioning URLs still pass without substring scanning; a
whole-value hostname is treated as a destination even in a query field. The empty
default denies every classified host while genuine host-free calls pass. A
row may declare `non_network_tools` (default empty): exact remote tool names
the operator has verified never fetch URLs or hosts skip extraction and the
ceiling/narrowing/decider checks at validation and execution. This is a trust
assertion about the remote implementation, not a classifier change; qcg cannot
detect a server-side fetch hidden in an argument, so undeclared tools stay
fail-closed and a dotted filename such as `report.md` is still classified as a
host for them. Residual: the ceiling covers only the initial whole-value host. qcg cannot check DNS resolution or redirect targets for a fetch performed by the MCP server; its resolved-IP checks apply only to qcg-originated requests. Prefer `web.search`/pure-query tools over server-side fetch, list explicit per-host destinations (avoid `"*"` on cloud/loopback-adjacent deployments), and keep fetch tools default-deny until each fetch host is fronted by an explicit row. Extracted hosts are journaled in plaintext for audit;
query values stay redacted by the existing MCP journal redaction. A contract may narrow the ceiling per `mcp` tool with `destinations` (absent inherits the ceiling; an explicit list allows only those hosts, empty means query-only). Entries are canonical hosts only, never `"*"` or URLs, and each entry must sit within the profile `allowed_destinations` at declaration validation. The narrowing is enforced alongside the ceiling at every execution with `Refused` denials; it is pinned to the run contract version while ceiling tightening applies retroactively to resumed calls, and resume recomputes the extraction and refuses on mismatch. When enumeration cannot cover the reach (search results leading to hosts nobody listed), a row may configure a fallback-only `destination_decider` command plus `destination_decider_timeout_seconds` (default 5, bounded 1..=10): on a static miss the narrowing would still admit, the execution gate hands the decision to operator policy instead of forcing a choice between refusing the fetch and allowing everything with `"*"`. The decider receives `{v,server,tool,hosts}` (hosts only, never URLs, query values, or arguments) on stdin and must answer `{v,allow}` on stdout; unset, failing, timing out, non-zero-exit, oversize, or malformed output denies. The binary must itself be allowed through `permissions.commands` (same trust boundary as other operator commands; prefer container isolation). Static hits never consult the decider, narrowing denials never defer to it, verdicts are journaled as `mcp_destination_decision` (hosts only), sync validation passes a delegable miss so the gate never suspends the scheduler (a later `Refused` at execution is the accepted cost), and resumes re-invoke the decider fresh so tightening the ceiling, the narrowing, or the decider denies retroactively — a journaled allow never grants future execution.

Network allowlists match hostnames, not IP addresses. With the default settings,
an explicit hostname in `permissions.network` or MCP `allowed_hosts` does not
prevent DNS rebinding, and `"*"` in `permissions.network` includes loopback,
link-local, and cloud metadata endpoints. Prefer explicit hosts. To check the
resolved addresses as well, set `permissions.network_deny_private_ips = true`
for the HTTP fetch gateway and `deny_private_ips = true` on each applicable
operator-configured Streamable HTTP MCP profile. Neither setting replaces a
hostname allowlist; neither implies the other.

The MCP filter checks literals directly and, on each outbound hop, checks the
full IPv4 and IPv6 answer returned by the system resolver. Failure, an empty
answer, or a non-global address anywhere in the result rejects the hop. The
connector uses only that checked set while keeping the hostname for HTTP Host
and TLS SNI. The opt-in disables proxies and connection reuse to keep resolution
on this path. It covers MCP session traffic and qcg-originated OAuth discovery,
registration, and token traffic, including permitted redirects. It does not
cover the user's browser, the inbound OAuth callback, or any server-side fetch.
It classifies destination addresses, not how the host network routes or translates
them; use egress controls if that routing or translation is untrusted.

MCP `tools/list` metadata is untrusted. qcg strips descriptive schema
annotations before putting a server schema into an LLM tool definition, then
validates each model argument against the original schema. When a server
advertises `outputSchema`, its `structuredContent` is validated before the
result enters the next LLM turn. External schema references are rejected, so
schema validation cannot initiate undeclared network or filesystem access.
Tool results remain untrusted data and are scanned
for declared secret values before they enter the next LLM turn. The boundary
is native tool-role isolation: results enter as `tool` messages, never as
instructions, and no instruction text is taken from model output. The shipped
system wording is configuration text, not enforcement. Flows that expose high-volume untrusted tools (`mcp`, web search) can opt in to a `tool_output` `regex_deny` scoped to that tool; there is deliberately no delimiter/datamark encoding on tool results: the available synthetic regex probe tripped on both a raw tool result and a resource-wrapped payload, but did not test instruction-following; no demonstrated benefit justifies adding the extra encoding.

```toml
[[flow.params.guardrails]]
name = "untrusted_output"
stage = "tool_output"
kind = "regex_deny"
tool = "mcp"
tripwire = true
on_error = "fail"
params = { pattern = "(?i)ignore\\s+previous\\s+instructions|exfiltrate|<IMPORTANT>" }
```
 The resend
cache for external operations is written only after the tool-output
guardrails and that scan pass: a rejected result is journaled as a
successful operation without a reusable result, so a resume refuses
automatic replay instead of re-executing the tool.

Streaming text is published as `llm_delta` events only after a holdback
window covering the longest registered secret clears: each arrival is scanned
jointly with the tail of already-published text, and the final suffix is
withheld until the completed response passes its scan. A rejected stream
therefore leaves no recoverable secret in the journal or event stream, while
clean streams keep incremental delivery.

MCP interactive input (`InputRequired`) passes the same credential-reflection
and size checks as completed tool results. The raw request, projected question
(including form schemas), exact validated URLs, remote request bindings, and
opaque continuation state are stored in a bounded run metadata sidecar (16 MiB
aggregate, owner-only on Unix, not encrypted at rest). Journals, SSE, and run
bundles carry only references or placeholders; the authorized run query loads
the full question. A later form remains a normal form, but exact known earlier
URLs are redacted from its display fields. If that would change a requested
validation schema, qcg refuses the form generically before delivery rather than
validating or dispatching an answer against a rewritten schema. In a mixed
round, the current URL target remains visible for its explicit consent prompt
while prior-link echoes elsewhere are redacted.
When an accepted same-round form answer contains an exact known URL, qcg
validates it against the original schema, then redacts exact matches from the
durable public answer/state projection. The original answer stays in the private
sidecar only until the engine durably takes it for resume; safe mixed-answer
fields remain available in the public projection. An answer commitment supports
exact retries without putting the URL in the answer event. This covers exact
known URLs only, not alternate encodings or unrelated secrets. Resume refuses
missing or invalid private data. A round's private payload is removed when the
engine durably takes the answer for resume; final run settlement and deletion
remove any remaining entries.

MCP validates the original remote result against the server's output schema
before redaction. While private URL context is active, response and schema
validation failures report only `MCP URL continuation failed`, without raw
values or response-derived paths. After validation, exact known URL strings
are recursively redacted from result keys and values before receipts, tool
events, model delivery, or tool and step outputs. A result whose keys collide
after redaction is rejected. This does not detect arbitrary encodings or
unrelated secrets. Older journals and their exports are not rewritten and may
contain URL-mode values. A pending URL interaction without its exact URL set
cannot be resumed.

MCP OAuth uses authorization-server discovery, PKCE, state validation, and
single-use callback state. The callback `iss` is checked against the
discovered authorization-server issuer; it is required when metadata advertises
issuer responses or when the authorization endpoint is on a different origin
from the issuer. Stored credentials are
bound to the discovered authorization-server issuer; records without an
issuer are treated as absent, and credentials from a changed issuer are not
reused. The default
`oauth_store = "keyring"` keeps access and refresh credentials in the OS
credential store; `memory` is an explicit ephemeral alternative. Tokens are
never serialized into registry files, generator packages, prompts, journals,
artifacts, or logs. OAuth discovery, authorization, token, and registration
requests are restricted to the profile's `allowed_hosts`, with bounded
response bodies and no cross-host redirects.
The bundled TinyFish MCP profile therefore does not use `TINYFISH_API_KEY`, but
it requires interactive OAuth authorization from the browser Connections panel
on a loopback qcg server.

The process-level MCP runtime shares the authorized credential/token manager by
profile, but every generator run creates an independent MCP protocol session.
Each session inherits the run cancellation token, applies the profile timeout
(120 seconds by default), caps response bodies at 4 MiB by default, and closes
when the run ends. MCP discovery is limited to 100 pages and individual input
and output schemas to 256 KiB, with additional nesting, node-count, width, and
string-size bounds before schema compilation. A contract's
`side_effects = true` binding is denied by
`permissions.side_effects = "none"`, or pauses for the normal HITL
confirmation under `confirm` / `dry_run_first`; only a reviewed `allowed`
policy executes it without confirmation. Confirmation journals summarize only
argument names and encoded size. Each MCP profile selects `initialize` or
`discover`. Known servers are pinned to their verified lifecycle, and qcg never
silently retries a different protocol lifecycle after a negotiation failure.
qcg advertises MCP Tasks and polls within the bounded profile timeout. When a
server returns a task handle, qcg persists it and the exact pending input request
in the owner-only sidecar before suspending; neither is written to the journal
or exposed in model/tool output or debug formatting. qcg publishes an input
question for a task only when its receiver binding remains stable across a new
session. OAuth and stdio task handles are session-bound: qcg keeps polling in
that session if no input or URL consent is needed. If a user question is needed,
qcg cancels the task best-effort and refuses before publishing the question;
the next run cannot safely resume the handle. For stable receivers, qcg resumes
that same task with `tasks/get` and submits an accepted
response with `tasks/update` only when the current request exactly matches what
the user saw. Opaque elicitation request state is stored in the same owner-only
sidecar, not the journal.
A changed URL, message, or form schema—even under the same request ID—is shown
as a new question; the old answer is never sent for it. Task input uses the same
durable HITL boundary as direct MCP elicitation. Missing, corrupt, expired,
unsupported, or ambiguous task continuations fail closed without automatic
replay; task failures and completed results that echo the private handle or
raw input request are withheld. Cancellation uses best-effort task cancellation.
Deprecated client sampling is not exposed.

Header authentication is preferred. When an upstream API requires query
authentication, qcg appends the secret only after checking the public endpoint
against `permissions.network`, disables redirects, removes the sensitive
parameter from returned URLs and HTTP errors, and rejects credential reflection
in the decoded response. Streaming responses apply the same decoded and
concatenated checks: raw SSE chunk matching plus per-chunk decoded JSON
inspection plus a running decoded window so split or escaped reflections
cannot bypass the single-chunk test.

`dry_run_first` records a plan confirmation, not a true simulation of
arbitrary external commands or HTTP calls. Adapters with genuine dry-run
support remain distinct; the policy name documents the plan-review boundary.

These controls reduce generator capability; they do not authenticate HTTP
callers or provide run ownership. Review a contract before approving it, keep
generator packages from trusted sources, and do not use `--yes` for unreviewed
contracts.

Secret declarations are capabilities: a contract can deliberately materialize
a declared secret with `inject_secrets`. Permission summaries therefore show
both the logical secret name and its environment-variable name. Treat any
contract requesting a sensitive variable as code requesting that credential;
deny it unless the package and intended output are trusted.

Safe relative paths are non-empty, relative, and slash-separated. They reject
absolute paths, NUL bytes, backslashes, `.` / `..` and empty components,
colons (including ADS and drive forms), control bytes (`0x00`–`0x1F` and `0x7F`),
and components ending in a dot or space. Win32-reserved characters
(`<`, `>`, `"`, `|`, `*`, `?`) and device stems are forbidden. Device stems
are matched ASCII-case-insensitively before the first dot, including extension
forms: `CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`–`COM9`,
`LPT1`–`LPT9`, `COM¹`, `COM²`, `COM³`, `LPT¹`, `LPT²`, and `LPT³`.
Safe relative glob patterns follow the same rules except that `*` and `?`
are allowed as wildcards within components; concrete paths forbid both.

Where qcg validates a set or tree of concrete paths (for example output
manifests, package assets, and archive entries), it compares whole paths using
a conservative key: NFD normalization, full Unicode case-folding, then NFD
normalization again. Two whole paths with the same key are rejected (for
example, `Maße` and `MASSE`). Tree validation additionally compares shared
components, including implicit parent directories, and rejects aliases such as
`A/x` alongside `a/y`; shared parents with identical spelling remain valid.
This rule is intentionally conservative and is not exact NTFS, APFS, or other
filesystem emulation. It detects collisions only: accepted path spelling is
preserved rather than rewritten. Qcg's relative-path checks impose no
component-name or full-path length limit; the target OS and filesystem may
still reject a path that passes these checks. Total-path support also depends
on the configured workspace root and host settings, so paths must fit the
limits of every target environment.

Directory-backed assets are canonicalized and must remain below the canonical
generator root, including through symlinks.

## Shutdown and restart semantics

Mirrors `docs/operations.md` shutdown section (normative operator text lives
there). On `SIGINT`/`SIGTERM` the server stops accepting new mutating
requests (they receive `503`); this covers start, fork, answer, confirm,
and cancel alike, including idempotent replays that would otherwise report
`Ok` without new work. Read requests (snapshots, events, artifacts)
stay admissible but their streams close as the drain proceeds, so only
mutating work is ever refused. Read-allowed-vs-stream-close means exactly
this: a `GET` during drain is not rejected with `503`, but its long-lived
body (SSE, journal stream, artifacts zip) ends at shutdown instead of holding
the drain open, and the client reconnects from its last sequence number. The
server closes SSE streams, stops maintenance tasks (shared-store refresh,
queued resumer, retention GC), then settles active runs under the configured
`SHUTDOWN_SETTLE_SECS` outer deadline (default 150 s, range 1..=3600),
returned as `Err` to the embedding host on timeout (see `docs/operations.md`
for the normative contract). Startup order is policy resolve, service build,
router build, then recovery before resident tasks; shutdown order is signal,
mutating-work gate, HTTP drain bounded by `SHUTDOWN_DRAIN_SECS` (default 30 s,
range 1..=3600), then resident-task and active-run settlement under the
outer deadline. The settle value must be at least the drain value. The total
bound from signal to exit is their configured sum: 180 s by default, at most
7200 s under validated ranges. The outer deadline starts after the HTTP drain;
a wedged drain is cut at its configured bound with a warning.

Shutdown settles a cancel race as `Interrupted` when shutdown is already in
effect, else `Canceled` (checked at settle time); settled runs journal
`run_interrupted` and are terminal and not auto-resumed by the next startup.
Resume only applies to work waiting on human input or explicitly requeued.
Explicitly-requeued work (answered HITL suspensions re-entering the durable
queue via `requeue_answered_suspension`) is distinct from preemption (a
higher-priority arrival returning the lowest-priority running run to `Queued`
keeping its journal; equal priorities never preempt; finished steps replay on
resume). Host error reporting: deadline overruns and resident-task failures
are returned to the embedding host instead of being logged and ignored. Single-peer
enforcement: the lease-holding peer settles its own runs; leaseless peers
never touch others' runs. In
shared mode, stopping one peer settles that peer's tracked runs only: a
peer's runs are exactly the non-terminal runs in its own memory map (every
record there was admitted or adopted by that peer under its `owner_id`
claim), and a cancel from a non-owner during the drain is observed through
the shared mailbox within the resumer window. The library never calls `process::exit`;
only the `qcg` CLI binary exits on fatal errors, so embedding hosts always
observe shutdown as a returned outcome, never as process death.

## Browser surface

Generator assets are first-party UI served from the qcg origin. Asset responses
receive a restrictive policy allowing only same-origin script, style, images,
API/SSE connections, and the WASM evaluation mode needed by qcg's expression
runtime. JSON responses receive `default-src 'none'`. All responses use
`X-Content-Type-Options: nosniff` and `X-Frame-Options: DENY`.

CORS is off by default. When one or more exact `--cors-origin` values are
supplied, allowed request headers are `authorization`, `content-type`,
`idempotency-key`, `x-qcg-package-sha256`, `last-event-id`, `if-none-match`,
`if-range`, and `range` (`apply_cors_layer` in
`crates/server/src/server/serve.rs`); cookies and credentialed CORS are
not supported. Availability is feature-gated: builds without the
`server-cors` cargo feature refuse configured origins at boot/router build
with an explicit error instead of silently serving without CORS
(`parse_cors_origins`). The bundled generator UI keeps a bearer token in
`sessionStorage` for the tab and sends it as an `Authorization` header on
API calls, event streams, and artifact downloads; pending run-start bodies
are also retained in session storage with their original idempotency key and
package identity for reload-safe retries. Successful starts and explicitly
closed pending operations clear these records; unresolved failures remain
only for the current browser session. The token never enters a URL, a cookie, or
`localStorage` (see `docs/http-server-guide.md`). Static
generator assets stay readable without a token so the UI shell can load;
every other JSON API route requires the credential when one is configured
(`/healthz`, `/api/openapi.json`, and the MCP OAuth callback stay
unauthenticated by design). On a
loopback listener the server additionally rejects any request whose `Host`
is not a loopback host for the bound port (`require_loopback_host` in
`crates/server/src/server/middleware.rs`, derived from the frozen
`loopback_oauth_origins` plus an optional exact `OAUTH_PUBLIC_ORIGIN` for a
TLS reverse proxy), so a DNS-rebinding page cannot drive the API through a
foreign `Host`. When `OAUTH_PUBLIC_ORIGIN` is set, that exact `Host` is also
required on a non-loopback bind; otherwise non-loopback binds pass the `Host`
through and need a reverse proxy with its own `Host` check in front.
Browser access that must be authenticated at a different boundary goes
through qpx, which injects the header after validating the caller.

## File inputs and outputs

File inputs use the inline `FileValue` JSON shape and are bounded only by an
explicit `[runtime] file_input_limit_bytes` in the generator contract.
The canonical input is recorded in the journal before it is
materialized below the run workspace. Journals therefore contain file contents
and must be protected like other run data.

Artifacts are constrained by the output manifest. To send an artifact outside
qcg, declare a command permission and execute a reviewed script as a confirmed
side effect. qcg has no implicit upload or exfiltration API.
