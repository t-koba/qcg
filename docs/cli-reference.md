# CLI Reference

Global options may precede any subcommand:

- `--verbose`: use `qcg=debug` as the default log filter.
- `--log-format text|json`: select human-readable or JSON logs.
- `--providers <PATH>`: use this authoritative unified provider registry path
  (LLM providers, REST search profiles, and MCP servers) for validation, direct
  runs, replay, and the server.
- `--help` and `--version`: print command help or version.

`RUST_LOG` overrides the default filter. Logs go to stderr; command results and
JSON event output go to stdout.

## Generator commands

- `qcg new <path> [--id ID] [--force]` creates a minimal generator skeleton.
  Mechanism only: a valid `qcg.toml` and immediate `validate`. Prompt text, schemas,
  budgets, and permissions stay author policy as follow-up edits. Fails closed
  when the target is non-empty without `--force` or when the skeleton does not
  validate.
- `qcg validate <path> [--json]` loads the contract, checks the graph, validates every
  registered step's closed `params`, and prints the contract digest.
  All rule violations are reported together instead of stopping at the first
  one; `--json` prints a machine-readable verdict.
- `qcg run <generator> [--input k=v]... [--input-file k=path]...
  [--inputs-file file.json]
  [--answer id=value]... [--confirm id=approve|deny]...
  [--confirmations-file file.json] [--output dir] [--yes] [--json] [--plan] [--diff]
  [--max-inputs-file-bytes N]` runs a package.
  `--yes` runs non-interactively: unanswered questions and unapproved
  confirmations pause or fail the run instead of prompting. For ordinary forms
  and confirmations, pre-provision them with `--answer` and `--confirm` (or
  `--confirmations-file`, a JSON id-to-boolean map); use only for a reviewed
  contract.
  Direct runs use `direct-<digest>` journal IDs derived from the output path.
  Their journals live under `<output-parent>/.data/runs`;
  they are not service-owned runs and are never scheduled by service recovery.
  To continue an ordinary paused form or confirmation, repeat the original
  command with the same generator, inputs, and exact `--output` path, adding
  `--answer` or `--confirm` with the full interaction ID reported by the run.
  For MCP URL consent, `qcg run` instead displays the full URL, host, server/tool,
  and message on the terminal. If you trust the server, open the link yourself
  and complete its external interaction; qcg never opens or fetches it. Type
  `accept`, `decline`, or `cancel` to send that choice and continue the same
  tool call. A mixed URL/form prompt also asks for the accompanying form values
  as a JSON object. If the server is still waiting on the external interaction,
  type `continue` when prompted to check again. Ctrl+C cancels the local run.
  URL consent requires terminal stdin and stderr and is unavailable with `--yes`
  or `--json`. `--answer` and saved answers cannot grant it. If the run paused
  without consent, repeat the same command from a terminal without those flags.
  Contract/resource changes or an indeterminate operation can prevent safe
  continuation; the refusal explains the cause. A paused journal can instead be
  discarded with `runs delete` unless it retains an unresolved `Started`
  external operation.
  `--plan` prints the execution steps, declared outputs, complete permission
  policy, and count of supplied confirmation IDs without running; add `--json`
  for machine-readable output. JSON plans also expose read-only `ids.questions`
  and `ids.confirmation_shapes`. A shape's
  `matching_node_kind_prefix_present` reports only whether an ID with that
  node/kind prefix was supplied; exact operation-digest coverage is a runtime
  fact and is not predicted. JSON plans list provided input field names in
  `provided_inputs`, not their values.
  `--plan --diff` additionally prints a read-only forecast per node
  (declared writes, command allowlist result, literal HTTP host check, side-effect
  flag) plus whole-plan budget estimates. No filesystem writes, processes, or
  network requests are performed. Digests are runtime facts and are never
  predicted by plan output.
  A previous package (`.pkg` ZIP, `blueprint-package.json`, or any file) is
  re-entered as an ordinary `type = "file"` input via
  `--input-file field=path`, optionally combined with extra `--input` values
  for re-editing. See `fixtures/generators/package-reinput` for the
  file-plus-command expansion pattern.
  A retention sweep runs before the run starts and may delete run directories
  from `.data/runs` that fall outside the retention budget, so it removes
  data without asking. It prints nothing on stdout (stdout carries the run's
  output) and a one-line summary on stderr when it removes something.
  `AUTO_GC=0` skips it. A store another process is already maintaining is
  skipped as well, but a sweep that fails fails the run: the store it could
  not inspect is the store the run would use. See
  [run retention](operations.md#run-retention).
- `qcg list [--generators-dir dir]` lists available packages from the installed
  directory and the bundled generator directory. Installed IDs take precedence.
- `qcg models [--json] [--refresh]` lists the selectable LLM providers, models,
  reasoning efforts, prices, limits, and per-model warnings derived from
  `providers.toml`, the optional external catalog, and per-provider discovery.
  `--refresh` re-fetches external catalog sources first; stale or failed sources
  are reported on stderr. Credentials are never printed.
  Flat price fields remain base rates (USD/1M tokens). The human
  `cost_tiers(input/read/create/output USD/1M)` column lists the ordered effective
  schedule as `>=threshold:input/cache-read/cache-creation/output`, separated by
  `;` (for example, `>=200000:6/0/3/4`). `-` means unresolved or no schedule;
  `0` is a known zero rate. `--json` uses the API model's `cost_tiers` array
  (`[]` when absent), with `threshold_tokens` and four nullable
  `*_cost_per_million_usd` rates; inherited rates are already resolved.
  The greatest threshold T with T <= whole prompt input selects one row to price
  the whole request, not just tokens above T. Input includes the disjoint
  cache-read and cache-creation subsets; output does not choose the tier.
  This catalog schedule is not a contract-specific final quote: contract rate
  pins and schedule replacements, and configured cache TTL adjustments, still
  apply (see [provider pricing](llm-provider-guide.md#model-catalog)).
- `qcg eval <generator> --suite suite.json [--output .data/evals]
  [--runs-dir .data/runs] [--baseline REPORT_JSON] [--json]` executes isolated
  cases and optional repeated seed variations. Assertions cover artifacts,
  regex, JSON Schema, manifest pointers, event counts and ordered trajectories,
  plus recorded metric ceilings. Reports include per-case pass counts across
  repetitions with flaky detection, per-case terminal metrics
  (`tokens_total`, `cost_microusd`, `duration_ms`, `llm_calls`; null when
  unavailable), and baseline p50 cost/duration deltas over recorded values
  only. For even counts p50 selects the upper middle recorded value; deltas
  are null when either side has no observations. A baseline comparison fails on
  pass-rate or case regressions. Suite schema: `{ name, min_pass_rate = 1.0,
  repetitions = 1, cases: [{ name, inputs = {}, answers = {},
  confirmations = {}, seed?, assertions: [...] }] }`. Assertion `type` values:
  `artifact_exists`, `artifact_sha256`, `artifact_contains`,
  `artifact_matches`, `artifact_json_schema`, `manifest_pointer`,
  `event_count`, `event_sequence`, `metric_max`. See
  `fixtures/generators/hello-template/suite.json` for a minimal example.
  Semantic judges are out of mechanism: use an external `command` step or
  guardrail when meaning must be judged, with explicit timeout and byte limits.
  Assertions are declared-only: uncapped events are not rejected by default,
  and workspace files outside the collected artifact manifest are not checked.
  To enforce an exact collected artifact-path inventory without pinning dynamic
  content hashes, set `output_artifact_limit` to the expected unique-path count
  in the generator contract and use these assertions in a case:

  ```toml
  [runtime]
  output_artifact_limit = 2
  ```

  ```json
  [
    {
      "type": "manifest_pointer",
      "pointer": "/artifacts/0/path",
      "equals": "report.md"
    },
    {
      "type": "manifest_pointer",
      "pointer": "/artifacts/1/path",
      "equals": "summary.json"
    }
  ]
  ```

  `outputs.json` lists unique collected artifact paths in lexicographic order.
  A third unique collected path exceeds the runtime limit and fails the run; a missing
  or substituted expected path fails its pointer assertion. This checks the
  collected `OutputManifest`, not arbitrary uncollected workspace files.
  `event_sequence` is a subsequence match: kinds listed in order pass with
  interleaved noise between them, so cap the noise kind with an explicit
  `event_count` `max` when extras must fail.
  `metric_max` reads only `run_finished` metrics, so a failed run fails the
  assertion as not recorded.
- `qcg package <dir> [-o package.pkg] [--signing-key key.pk8]` creates a
  `.pkg` ZIP from a directory, prints its SHA-256, and optionally writes
  detached Ed25519 `.sig` and `.pub` files. Archives are deterministic and
  include an SPDX 2.3 file inventory plus in-toto/SLSA provenance. Symlinks
  and output paths inside the source tree are rejected. Package limits come
  from `[operational_limits]` in `providers.toml`: `package_max_entries`
  (default 1000), `package_max_bytes` (default 10 MiB expanded), and
  `package_max_metadata_bytes` (default 8 MiB per manifest/SBOM/provenance
  file).
- `qcg install <path-or-url> [--sha256 HEX] [--signature HEX --public-key HEX]
  [--generators-dir dir] [--yes] [--force]` verifies, stages, validates,
  uses manifest values in its permission summary, and installs the package.
  Remote packages must be pinned by SHA-256 or verified by an Ed25519
  signature. Direct archive verification flags apply only to local/remote
  archive sources and are refused
  for `<id>[@version-requirement]` registry sources: registry packages use the
  index digest and configured trusted-key policy instead. Registry installs
  include `[dependencies]` recursively (see below). Package limits come
  from `[operational_limits]` in `providers.toml`: `package_max_entries`
  (default 1000), `package_max_bytes` (default 10 MiB expanded),
  `package_max_metadata_bytes` (default 8 MiB per manifest/SBOM/provenance
  file), and
  `package_max_archive_bytes` (provisional default **16 MiB**, 16777216
  bytes, for compressed bytes buffered for HTTP and local install archives).
  The archive default is provisional policy, not an established
  production-size envelope: local fixture and near-expanded-limit stress
  samples are not a production distribution. It does not replace the
  expanded-size/entry gates against zip bombs and entry floods. For example,
  `package_max_archive_bytes = 5242880` lowers the compressed cap to 5 MiB
  without changing either decompression gate.
- `qcg registry add <name> <url>`, `qcg registry remove <name>`,
  `qcg registry list`: manage registry index URLs (`file://` or `https://`)
  under `$DATA_HOME` (default `~/.data`). Everything is user-owned files; no
  privilege is required. `qcg search <query>` matches id, description, and
  registry. Index rows may carry an Ed25519 `signature` with `key_id`;
  signed rows verify against `$DATA_HOME/trusted-keys.toml` (entries with an
  `expires` timestamp stop verifying after it), while unsigned rows rely on
  index transport. In either case, install checks archive bytes against the
  row's `sha256`.
- `qcg uninstall <id> [--generators-dir dir] [--yes]` removes one installed
  generator ID after checking that the ID is a safe relative path.
- `qcg skill validate <path> [--library] [--json]` validates an Agent Skills
  directory (agentskills.io `SKILL.md` frontmatter) or, with `--library`, a
  directory of `<name>/SKILL.md` skills. Hard errors exit non-zero; soft
  violations are printed as warnings and included in `--json` output.

## Run commands

- `qcg runs list [--runs-dir dir] [--state <s>] [--generator <id>]`
  and `runs show` retain the journal's nonterminal status for direct runs.
  They also report whether a direct execution owner is active or inactive and
  show continuation/discard guidance (`direct_owner` and `recovery` in show
  JSON). Inactive ownership is an observation, not a terminal outcome: even a
  dead owner's journal can still say `running`. It is not a service queue entry.
- `qcg runs show <id> [--runs-dir dir] [--json] [--diagnose]` prints status, inputs,
  artifacts, and cost metrics (tokens in/out/cached, LLM calls, microUSD with
  a USD estimate, duration). `finished_at` is present only while the current
  run status is terminal. When external effect recovery cannot confirm that a
  terminal run stopped, `show` prints a short warning carrying the exact marker
  `qcg has not proved that the effect stopped`, and show JSON carries
  `unresolved_effect: true`; both are derived from already-folded state, not a
  second journal scan, and never change the recorded terminal outcome. `--diagnose`
  bundles journal failure signals (`step_failed`, `step_skipped`, `tool_failed`,
  `effect_unresolved`, `llm_route_failed`, `llm_validation_failed`, `step_retry`,
  `context_compacted`, guardrail and run errors) into one ordered screen plus
  read-only per-node LLM cost facts (`node_costs` folded from `llm_call` events:
  calls, tokens, microUSD); `--json --diagnose` returns
  `{summary, diagnosis}` with no threshold judgement.
- `qcg runs compare <reference-id> <candidate-id> [--allow-variant] [--runs-dir DIR] [--json]`
  reads two explicitly named terminal run journals without changing either run,
  contacting a provider, or replaying any work. Successful, failed, canceled, and
  interrupted runs qualify; an unsettled run is an error. By default, generator,
  contract, and package identities must match. Use `--allow-variant` to compare
  an explicit baseline and candidate with different generator identities.
  Only generator, contract, and package identity differences are allowed by
  this flag. Both runs still need a recorded package SHA-256, matching recorded
  inputs and resource pins, and matching supplied and recorded answers and
  confirmations. Private answers that cannot be compared and patched task state
  still make the runs incomparable.
  With `--allow-variant`, identity differences are listed separately in text
  and in the JSON `variant_reasons` field (omitted when there are none). Other
  blockers still appear in `reasons` and prevent behavioral and metrics
  comparison. The report does not show identity values, paths, or hashes.
  Step lifecycle and outcome events are aligned in journal order within each
  node path, including foreach iteration indexes, so a different interleaving
  across parallel nodes does not itself introduce a difference. The report
  shows the first differing observation (by earliest journal occurrence on
  either side), a count of later differing observations, or that observed
  step behavior matches. If only the terminal status differs, it reports that
  instead. Terminal runs with unresolved external effects remain flagged: the
  comparison never implies that an external effect stopped. It compares what
  was recorded, not unobserved execution behavior. For example, a failed
  route's `fallback_taken` contributes the selection of the next route to
  the comparison, not evidence that the provider received a request.
  Observations show only safe event metadata. For a differing observation,
  `payload_changed` is `true` in JSON only if both sides have the same event
  kind, comparable payloads, and those payloads differ; lifecycle-kind changes
  remain visible as metadata but do not claim a payload change. Text reports
  `Payload changed (values redacted)` in that case. Neither format prints
  payload fingerprints or raw
  inputs, outputs, answers, errors, or tool payloads. Timing and cost do not
  affect behavioral divergence. For comparable runs with recorded terminal
  metrics, both formats also show reference and candidate totals and deltas
  for duration (ms), executed and failed steps, LLM calls, input/output tokens,
  and cost (microusd). JSON represents each delta by direction and unsigned
  magnitude, avoiding signed overflow; `metrics` is null when the task contexts
  differ or either metrics record is unavailable. These recorded totals are
  observations, not causal or quality judgments. `cost_microusd` is qcg's
  journaled charge estimate and may understate spend when calls are unpriced;
  see `qcg runs costs` for pricing warnings. JSON includes `reference` and
  `candidate` run IDs, statuses, and `unresolved_effect` flags, `comparable`,
  `reasons`, `first_divergence` (null when none), and `later_divergences`.
- `qcg runs compare-set <reference-id> <candidate-id>... [--allow-variant] [--runs-dir DIR] [--json]`
  applies the same read-only comparison, including `--allow-variant` if set,
  independently to each candidate. Supply at least one candidate and use
  distinct IDs. Only the named runs are read;
  repeated IDs and missing, unreadable, or nonterminal runs fail the command
  without a partial report. Incomparable candidates are reported with reasons
  and do not prevent the remaining comparisons.
  Candidates are listed by ID. Each comparable candidate with a divergence
  contributes once to `patterns`, grouped by the first divergence's node path
  and the reference and candidate observation kinds and statuses (including a
  missing observation). Run-status-only divergences are grouped by the two
  terminal statuses. Groups are listed by node path and then by the two sides'
  kinds and statuses, followed by run-status groups ordered by the two statuses.
  Each group's `count` includes all candidates in that group, even singletons;
  matching and incomparable candidates contribute nothing. Observation numbers,
  payload changes, and later divergences do not split groups.
  JSON contains `reference`, `candidates` (the pairwise report fields without
  the shared `reference`), and `patterns`. Text shows the same comparisons and
  counts. Neither format includes private continuation state or recommendations.
- `qcg runs costs [--runs-dir dir] [--state <s>] [--generator <id>]
  [--by-model] [--json]` prints per-run cost totals plus a grand total.
  Directories without a regular run journal are ignored; if a run journal
  exists but cannot be summarized, the command fails rather than silently
  omitting it from the totals. Active runs use live metrics, including after
  resumption, and those values may change before completion. The grand total
  always includes failed, canceled, and interrupted runs in
  scope. Journaled charges from terminal records without aggregate metrics are
  kept, but those runs are marked unpriced because coverage cannot be
  established; unavailable usage and call fields are `n/a` in text and `null`
  in JSON. With unpriced runs, text labels the amount a `known subtotal` and
  the per-success figure as based on it; JSON uses `unpriced_runs` to qualify
  `total_cost_microusd`, `total_cost_usd`, and
  `cost_per_succeeded_run_usd` (which stays null when no run succeeded).
  Only journaled charges are summed; unknown provider charges are never
  invented. `--by-model` adds a provider/model breakdown with tokens, calls, the
  contract model's base-row unit prices (USD per 1M tokens, `n/a` when the
  base row lacks input or output pricing, or its calls resolved to different
  base rows), and the journaled charge; `--json` carries the same rows under
  `models` when the flag is set. Tier and extended-TTL calls are billed from
  other rows, so the base prices need not multiply the cost. Failed-attempt
  token charges with journaled usage are included in totals and breakdowns
  exactly once, while known usage without a journaled charge is flagged as
  unpriced rather than dropped. A possibly dispatched attempt with missing or
  invalid usage is also flagged unpriced, never treated as zero, including
  failed retries followed by a successful call. Every run is checked for
  unpriced billed or possibly billed calls and unmetered hosted-search charges,
  since its total may understate spend. The metrics endpoint also reports
  `priced: false` when terminal totals are missing, for incomplete usage or
  pricing, and when the run's pricing contract cannot be resolved; its
  `known_cost_microusd` field preserves the journaled subtotal without claiming
  it is a complete total.
- `qcg runs replay <id> [generator] [--runs-dir dir] [--output dir]
  [--reuse-seed] [--answer id=value]... [--confirm id=approve|deny]...
  [--confirmations-file file.json] [--json]` re-executes the recorded inputs
  with re-specified answers and confirmations for unattended completion. A run
  with a pinned generator package replays those bytes; the recorded source path
  is used only for legacy runs without a pinned identity. Replay refuses a source
  journal containing an unresolved fail-closed (`fail`) `Started` external
  operation. Replay refuses an output that reuses the source journal, aliases
  a direct run's output workspace, or lies inside the source run directory.
  Direct-run sources without a recorded absolute output directory are refused.
  A `repeat` `Started` source passes this gate,
  but replay still starts a distinct run rather than reconciling the source
  journal. Current
  journals require every `operation_started` event to record `on_indeterminate`
  as `fail` or `repeat`; pre-policy events without the field are refused as
  invalid, not defaulted.
- `qcg runs fork <id> (--at-seq N | --reuse) [--state-patch patch.json]
  [--answer id=value]... [--confirm id=approve|deny]...
  [--confirmations-file file.json] [--runs-dir dir] [--json]` restores
  content-addressed files and folded state
  at an exact journal sequence, applies explicit input/step patches, and resumes
  the remaining DAG as a new run. `--reuse` instead restarts from the source's
  initial state and serves the source's recorded model responses to identical
  requests (see the DAG flow guide); `--at-seq` may be combined with it.
- `qcg runs continue <id> [--runs-dir dir] [--json]` continues a terminal
  failed run as a new linked child run. The source stays byte-immutable; the
  child keeps every successful source outcome and the exact inherited budget,
  and resets only proven-stale nodes. Eligibility is checked offline against
  the sealed source journal, dependency traces, executor declarations and
  complete read-only evidence. Any ineligible or unproven source is refused
  with one fixed redacted reason and a nonzero exit; no path, value or I/O
  detail is printed. Both elapsed-budget modes are eligible when their
  evidence is exact: ActiveExecution sources need a closed active ledger,
  and WallClock sources (the product default) need a valid durable budget
  start that the child inherits so the same elapsed window is charged.
  Sources without that proof fail closed. `--json` prints
  `{"child_run_id": "..."}` on success.
- `qcg runs invalidate <id> --reason "..." --actor-label "..."
  [--runs-dir dir] [--json]` irreversibly invalidates a durably successful
  run's result without changing its execution status or journal. Both strings
  are required, nonblank, and control-free; limits are 4096 UTF-8 bytes for
  the reason and 128 for the descriptive actor label (not authenticated identity).
  Exact retries return the original record; changed values conflict. `show`,
  `list`, and JSON summaries expose invalidation; `export` includes it in the
  bundle snapshot. There is no un-invalidate. See [operations](operations.md#run-invalidation).
- `qcg runs delete <id> [--runs-dir dir] [--json]` deletes a terminal run
  directory, or discards an inactive direct run paused for input/confirmation.
  It refuses a still-active direct execution owner, including one in another
  process. Nonterminal service runs must be canceled and settled first;
  direct execution interrupted outside a settled pause must recover safely
  before deletion. Discard removes journal metadata, not the direct output
  directory, and does not clean up orphaned external processes or containers;
  see [host-process crash-recovery limits](host-process-crash-recovery.md) and
  [container crash-recovery limits](container-crash-recovery.md).
  Any `Started` external operation blocks deletion even if the run is terminal,
  regardless of its explicit `on_indeterminate` policy. Pre-policy journal
  events without that required field are refused rather than defaulted. Retain
  the journal and reconcile its external outcome. There is no
  automatic reconciliation command; see [crash-recovery limits](container-crash-recovery.md).
  Use `--runs-dir` for the journal's actual store when the output's parent is
  not the current directory. A repeated delete reports not-found.
- `qcg runs export <id> [--runs-dir dir] [--output bundle.zip]` writes a
  self-contained run bundle (snapshot, inputs, journal, outputs, verified
  artifacts).
- `qcg runs trace <id> [--runs-dir dir] [--output trace.json]
  [--otlp-endpoint URL]` builds hierarchical run/step/event spans and writes or
  exports an OTLP JSON trace. Timed, dispatched LLM routes use the same
  [GenAI inference spans](operations.md#observability) as the resident exporter (Development
  conventions; not metrics). A collector reply reporting rejected spans fails
  the command without resending; warning-only replies print to stderr and
  still succeed, and malformed replies fail closed.
- `qcg runs gc [--runs-dir dir] [--keep N] [--keep-failed N] [--delete]`

GC is a dry run without `--delete` and never removes a non-terminal run.
It also skips runs with any unresolved `Started` external operation regardless
of its explicit policy, without charging retention slots or blocking collection
of unrelated runs. The run reader refuses pre-policy events missing
`on_indeterminate` instead of treating them as `fail`.
`--keep` retains the newest nonfailed terminal runs (success, canceled, or
interrupted). Failed runs do not consume that budget and are governed only by
the separate `--keep-failed` budget. Both default to the deployment policy
(`GC_KEEP`, default `50`, and `GC_KEEP_FAILED`, default `10`); an explicit
count overrides the policy for that sweep, and a count of zero keeps nothing
of that budget, so `--keep 0` collects every nonfailed terminal run. A
retention window recorded in a run's journal expires that run independently of
the counts: a run past its window is collected even when the count budget
would keep it, while a run inside its window is still governed by the count
budgets. A sweep with `--keep 50 --keep-failed 10` may retain up to 50
nonfailed terminal runs plus 10 failed runs. A destructive sweep refuses a
store another holder is maintaining (`run store maintenance is busy; retry`);
the automatic sweeps skip such a store instead.

## Server and generated documentation

- `qcg serve [--bind 127.0.0.1] [--port 0]
  [--generators-dir dir] [--runs-dir dir] [--max-active-runs 8]
  [--run-store exclusive|shared-filesystem]
  [--cors-origin origin]... [--api-token token]
  [--max-request-bytes N] [--max-artifact-bytes N]
  [--max-artifact-response-bytes N]
  [--max-artifact-entries N] [--max-asset-bytes N]`
- `qcg dev [--bind 127.0.0.1] [--port 0] [--generators-dir dir]
  [--runs-dir dir] [--max-active-runs 8] [--providers PATH]
  [--watch-interval-ms 500] [--eval generator-id]`
- `qcg docs step-schemas`
- `qcg docs run-events`
- `qcg docs openapi`

`qcg dev` runs the same server as `qcg serve` plus a polling watcher over
`--generators-dir`: it prints one line per changed path and, with `--eval`,
re-runs the generator's `suite.json` eval after each change. Eval failures are
reported but never stop the dev loop, and `--watch-interval-ms 0` is refused.
Contracts are re-read per request, so no restart is needed.

Port `0` selects an available port. `qcg serve` exposes REST, SSE, and assets
declared by generator contracts; it does not open a browser. The selected bind
is used directly. `--api-token` optionally protects the instance but does not
create per-user run ownership. Repeat `--cors-origin`
for multiple exact frontend origins; a comma-separated `CORS_ORIGIN`
environment variable is also accepted.

`--max-active-runs` limits concurrently executing API runs to 8 by default.
`MAX_ACTIVE_RUNS` sets the same value. Additional accepted runs wait in the
durable queue. Runs paused at a human-input or confirmation boundary release
their execution slot until resumed. The limit and provider runtimes are process-local; LLM and
search provider HTTP clients and MCP OAuth token managers are shared by runs in
one service process. Each run still owns an independent MCP protocol session.

`--max-total-steps` (or `MAX_TOTAL_STEPS`) caps every run below its
contract budget; omitted means the engine default. `qcg run` reads the same
`MAX_TOTAL_STEPS` ceiling, and zero or an unparseable value refuses startup
on both paths. The enforced value and its origin are recorded per admitted
run so admission, snapshots, and the journal agree.

For OAuth MCP profiles, use the loopback server's SPA Connections panel. The
server exposes the MCP authorization endpoints documented in the
[HTTP server guide](http-server-guide.md); there is no separate CLI command for
copying OAuth tokens, and tokens are kept in the OS keyring by default.

The default `exclusive` store locks `--runs-dir`. `shared-filesystem` permits
multiple services over a filesystem with reliable advisory locks, uses a
run-level execution lease to prevent duplicate execution, polls for abandoned
runs every `SHARED_RESCAN_SECS` (5 seconds by default), and follows journals
written by another process. Each API
run has a UUID-based ID and separate `meta/journal.jsonl`,
`meta/journal-identity.json`, and `workspace/` paths. Direct `qcg run --output` invocations reject concurrent
use of the same output directory.

## ChatGPT subscription support

qcg does not provide a ChatGPT sign-in or subscription-inference command. The
documented subscription route cannot accept qcg's required per-request output
limit, and local aggregate budgets do not replace that limit. Earlier preview
auth credentials may remain in the OS keyring. For cleanup guidance, see the
[provider guide](llm-provider-guide.md#chatgpt-subscription-support).

## Environment variables

- `RUST_LOG`: tracing filter, for example `qcg=debug,engine=trace`.
- `SERVICE_NAME`: service identity. A non-empty value wins; otherwise the
  running binary's file stem is used, falling back to `server`. The value
  appears as the log `service` field, the OTLP `service.name`, the MCP
  client/server implementation name, the package builder id and the `serve`
  and `dev` status lines. Command hints always name the running binary, never
  this identity.
- `AUTO_GC=0|false|off`: disable every automatic retention sweep — `qcg
  serve`'s periodic task and the sweep that precedes `qcg run`. The manual
  `qcg runs gc` sweep is not automatic and still runs.
- `MAX_ACTIVE_RUNS`: maximum concurrently executing API runs for `qcg serve`
  (default `8`).
- `MAX_TOTAL_STEPS`: deployment ceiling for per-run steps. `qcg serve` also
  accepts `--max-total-steps`; `qcg run` reads the variable directly. Unset
  keeps the engine default; zero or a non-integer refuses startup.
- `RUN_STORE`: `exclusive` or `shared-filesystem`.
- `API_TOKEN`: optional bearer token applied to the server API when set.
- `GENERATORS_DIR`: default directory for generator list/install/uninstall
  and serve; the per-command `--generators-dir` option overrides it.
- `PROVIDERS`: default path to the unified LLM, REST search, and MCP
  provider registry; the global `--providers <PATH>` option overrides it. See
  `docs/llm-provider-guide.md`. Search and MCP are opt-in: a declared
  `web.search` tool selects an explicit `[[search_provider]]` row, while a
  declared `mcp` tool selects an explicit `[[mcp_server]]` row. The selected
  hosts or exact stdio command must still be listed in the contract's
  permissions; there is no implicit fallback.
- `RATE_LIMIT_RPS` and `RATE_LIMIT_BURST`: optional token bucket for the
  HTTP server. Unset `RATE_LIMIT_RPS` disables rate
  limiting only when no companion rate-limit setting is present;
  `RATE_LIMIT_BURST` defaults to the rps value. Buckets are keyed by the
  configured `RATE_LIMIT_IDENTITY_HEADER` value when it is set and non-blank,
  else by a verified bearer credential, else one anonymous bucket, so
  callers keyed apart never share a budget. Requests over the limit receive `429`
  with `Retry-After`; `GET /healthz` is exempt. Invalid values, zero, or any
  companion setting without an rps refuse boot.
- `RATE_LIMIT_MAX_IDENTITIES` (default `4096`, range `1..=65536`) and
  `RATE_LIMIT_OVERFLOW` (`fold` or `reject`, default `fold`): deployment
  identity budget and overflow choice. The bucket map holds at most the
  identity budget plus one shared overflow bucket; at capacity `fold`
  shares that overflow bucket without evicting an established identity,
  while `reject` denies newcomers with `429` and keeps established budgets
  independent. `reject` capacity denials have no `Retry-After`: occupied
  identity buckets persist for the process lifetime, so waiting cannot free
  a slot, while ordinary token exhaustion still carries `Retry-After`.
  Neither mode refills an exhausted bucket via rotation. Invalid values refuse boot.
- `RATE_LIMIT_IDENTITY_HEADER`: optional trusted header whose value keys the
  bucket, for deployments whose outer proxy strips or overwrites that header
  (otherwise callers can assert their own identity). `authorization` and any
  name that is not a valid HTTP header name are refused, as is setting it
  without an rps.
- `LIVE_EVENT_CHANNEL_CAPACITY` (default `512`, range `16..=65536`),
  `JOURNAL_POLL_INTERVAL_MS` (default `250`, range `50..=5000`),
  `MAX_DIRECTORY_SCAN_ENTRIES` (default `100000`, range `1000..=10000000`),
  `SHARED_RESCAN_SECS` and `QUEUED_RESUMER_SECS` (default `5`, range
  `1..=3600`), `SHUTDOWN_DRAIN_SECS` (default `30`, range `1..=3600`) and
  `SHUTDOWN_SETTLE_SECS` (default `150`, range `1..=3600`): deployment
  tuning for the live stream, shared-store cadence, directory scans (including
  `runs list`, `runs costs` and generator-root listing), queued-run
  recovery plus journal-observation and failed suspended-run reconciliation
  retry cadence, and the graceful shutdown
  phases. Settle must be at least drain; out-of-range values
  refuse boot. Total shutdown time is the sum of the configured drain and
  settle phases (180 s by default; at most 7200 s).
- `SHUTDOWN_TASK_GRACE_SECS` (default `5`, range `0..=3600`): per-task
  grace for managed resident tasks and the OTLP exporter, resolved once at
  boot. Tasks join concurrently during settlement; an expired grace aborts
  and joins the async task and reports an error (`0` gives no waiting grace).
  The outer `SHUTDOWN_SETTLE_SECS` deadline still wins if shorter; this
  setting does not extend either shutdown phase. Malformed or out-of-range
  values refuse boot.
- `CONTAINER_CREATE_TIMEOUT_SECS` (default `600`),
  `CONTAINER_START_TIMEOUT_SECS` (default `120`),
  `CONTAINER_ADMIN_TIMEOUT_SECS` (default `60`),
  `CONTAINER_STOP_TIMEOUT_SECS` (default `30`), and
  `CONTAINER_RECLAIM_SETTLE_SECS` (default `10`): host container-daemon
  operation budgets in seconds, each in `1..=3600`. Unset selects the default;
  malformed, zero, overflowing, or out-of-range values refuse server startup
  before bind and CLI execution. The CLI resolves the bundle for `run` except
  `--plan`, `eval`, `runs replay/fork/continue`, and `serve`/`dev`. `models` and
  the
  non-executing `runs invalidate`, `runs delete`, and `runs export` commands
  do not consume daemon policy; service
  construction uses defaults. Unrelated
  commands such as `new` are unaffected. All execution paths receive one
  frozen deployment bundle for engine/MCP execution and cleanup. Create covers
  managed create/init, start covers start/readiness, admin
  covers discovery/configuration, and stop covers cleanup stop/kill/delete/rm.
  Docker keeps one-shot `run` and its independent workload timeout; stop only
  bounds cleanup. These are not generator, MCP profile, or per-run settings.
  Probe cadence and server shutdown budgets are unchanged. See
  [operations](operations.md#container-daemon-operation-policy).
- `MAX_PARALLEL_STEPS`: deployment cap on parallel wave scheduling.
  Unset uses the CPU count; `0` and invalid values refuse boot.
- `READ_CACHE_MAX_BYTES` (default `67108864`): shared maximum retained memory
  charge for full run read views, compact run-list projections, and rebuildable
  run-list ordering metadata. Positive
  integers only; invalid values refuse boot. Full-view count is also bounded
  by `MAX_TRACKED_RUNS`; compact projection count is bounded by its byte charge,
  not the active-run limit. This is a rebuildable observation cache; execution
  and artifact integrity verification still read originals.
- `API_TOKEN_FILE`: path to a file containing the instance bearer token.
  `--api-token` / `API_TOKEN` wins when set; an unreadable or empty file
  refuses boot instead of starting unauthenticated.
- `GC_KEEP` (default `50`), `GC_KEEP_FAILED` (default `10`), and
  `GC_INTERVAL_SECS` (default `86400`, minimum `60`): retention counts and
  the cadence of `qcg serve`'s retention task, which sweeps once when the
  task starts and then once per interval. The counts apply to every
  sweep — the periodic task, the sweep that precedes `qcg run`, and the
  manual `qcg runs gc` (whose `--keep`/`--keep-failed` override them).
  `GC_KEEP` counts newest nonfailed terminal runs (success, canceled,
  interrupted); failed runs do not consume it and are governed only by the
  separate `GC_KEEP_FAILED` count. A retention window recorded in a run's
  journal expires that run independently of the counts: a run past its window
  is collected even when the count budget would keep it, while a run inside
  its window is still governed by the count budgets. `GC_RETRY_ATTEMPTS`
  (default `3`, range `1..=4294967295`, including the first attempt) and
  `GC_RETRY_DELAY_MS` (default `200`, range `0..=4294967295`) configure only
  the service-task retry budget and inter-attempt delay; zero delay retries
  immediately. Invalid values or zero keep/attempt counts refuse boot.
- `AUDIT_FLOOR=minimal|standard`: deployment audit floor. `standard`
  restores full observation-record persistence for every run regardless of the
  contract's `[audit]` policy; a floor can only raise persistence.
- `CORS_ORIGIN`: comma-separated exact origins allowed for cross-origin
  API requests. CORS is disabled when it is unset. Allowed request headers are
  `authorization`, `content-type`, `idempotency-key`, and
  `x-qcg-package-sha256`; builds without the
  `server-cors` cargo feature refuse configured origins with an explicit error.
- `OAUTH_PUBLIC_ORIGIN`: optional exact HTTPS origin for MCP OAuth when qcg
  sits behind a TLS reverse proxy (for example `https://qcg.example.com:8443`).
  Unset keeps the loopback-only callback and Origin/Host checks. It is used for
  the OAuth callback and is the only additional accepted `Origin`/`Host`; no
  arbitrary origins are allowed. Userinfo, a path, query, fragment, whitespace,
  and non-HTTPS schemes refuse boot.
- `MAX_INPUTS_FILE_BYTES`: explicit max for `qcg run --inputs-file`.
  Unset means no mechanistic limit.
- `MAX_REQUEST_BYTES` (default `2097152`, 2 MiB): whole-request-body limit
  for `qcg serve`. Omitted means the default, never unlimited.
- `MAX_ARTIFACT_BYTES`, `MAX_ARTIFACT_ENTRIES`: explicit maxima for the
  snapshot and dedicated artifact responses (`GET /api/runs/{id}` and idempotent
  start/fork snapshots plus `artifacts`, single `artifacts/{path}`, and
  `artifacts.zip`). Unset means the provisional shared default (16 MiB,
  1,000 entries) for those routes only, never unlimited. Larger explicit
  values are honored as per-response limits; run-view JSON and single-artifact
  responses must also fit `MAX_ARTIFACT_RESPONSE_BYTES` (full responses reserve
  the artifact size while valid ranges reserve only the selected bytes; raise
  that budget separately when needed). The run-list uses the aggregate
  response-byte budget but not the per-artifact limits; bundles, producer
  `output_*` limits, and
  direct CLI behavior are unchanged.
- `MAX_ARTIFACT_RESPONSE_BYTES` (default `67108864`, 64 MiB;
  `--max-artifact-response-bytes`): aggregate response-owned byte budget
  for buffered HTTP response bodies. See the [HTTP server guide's artifact
  and run-snapshot response bounds](http-server-guide.md#artifact-and-run-snapshot-response-bounds-provisional)
  for the authoritative covered-route list, idempotency replay behavior,
  admission timing, errors, and exclusions. Frozen at boot and required to be
  positive; the default admits four current 16 MiB bodies. This is not a
  total-RSS bound; per-artifact limits, producer output limits, bundles, and
  direct CLI behavior remain separate.
- `MAX_ASSET_BYTES` (default `16777216`, 16 MiB): maximum bytes for one served
  generator package asset. Omitted means the hard default, never unlimited.
  Served assets are buffered response bodies and must also fit
  `MAX_ARTIFACT_RESPONSE_BYTES`.
