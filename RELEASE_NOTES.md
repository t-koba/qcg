# Release notes

## Stored runs and caches use current formats

Run reads require `meta/journal-identity.json` beside `meta/journal.jsonl`
and verify the recorded contract before using its limits: pinned runs verify
their package copy, while direct runs record an absolute generator path and
verify its contract digest. Reads therefore use the admission source regardless
of the reader's working directory; missing identities or unverified contracts
refuse summary, artifact, and journal reads instead of falling back to default
limits. Before installing, follow the [offline journal identity
conversion](docs/operations.md#pre-install-journal-identity-conversion) for
pre-sidecar and relative direct-path records. Shared recovery conservatively
reserves tracking capacity for unreadable entries until their state is known.

For existing stores without `idempotency/.expiry-complete`, stop all peers and
run `qcg runs migrate-idempotency-index --runs-dir <path>` before serving.
Conversion is no longer automatic; keyed requests return 503 until it succeeds.
New empty stores initialize automatically.

Catalog warning caches use the current provider/model form; older provider-wide
entries are not migrated. Durable idempotency claims require an operation
identity; pre-identity records are refused and retained for explicit
reconciliation, never adopted automatically. `operation_started` journal
records require an explicit `on_indeterminate` policy (`fail` or `repeat`);
pre-policy records are refused instead of defaulted. MCP form continuations use
compact request/mode bindings; older object-map descriptors are not resumed.
Unversioned `run_forked` records are refused; current fork commit metadata is
required. `run_waiting` and `confirm_request` records require their owning
`node`; ownerless historical prompts are refused on resume.
Pending MCP tool offers in agent checkpoints require a session epoch; earlier
epoch-less offers are refused on resume.

`run_started` and `run_resumed` require `step_budget_baseline` version 1.
Both `used` and `charged` must match the journal. The engine rebuilds older
state caches and refuses pre-baseline or ambiguous histories before provider
execution, without estimating usage from step counts. Convert affected runs
offline with `qcg runs migrate-step-budget` before installing (see
[operations](docs/operations.md#pre-install-step-budget-baseline-conversion));
histories without exact ledger proof are refused and stay outside the reader.

## More accurate replay failures and local diagnostics

LLM memo sidecars must carry exact settled failed-attempt usage, including zero.
Older sidecars without it are not replayed: ordinary requests call the provider,
while paused continuations are refused before dispatch to avoid repeating billed
work. Measured overruns still carry exact amounts. Selected local cleanup,
recovery, file/MCP, container, and metrics warnings now include actionable
operation, cause, and affected-object context. Credential-like paths remain
redacted, and caller/model-visible outputs stay sanitized.

## Costs now include failed attempts, and estimates are marked

`runs costs` totals now include the token charges of failed model
attempts — retries and routes that failed after the provider reported
usage — priced per attempt at that route's rates, the same as
successful calls. A failed attempt whose usage is known but could not
be priced is shown as unpriced rather than free, and a charge that
cannot be represented blocks further spending on the run instead of
settling silently.

When a provider reports total input tokens but omits the cache
read/write split, the unknown share is settled at the highest
configured candidate rate, so a required budget never settles it below
its possible configured charge. Such totals are marked estimated
(`cost_estimated` in run events, the unpriced/estimated indicators in
`runs costs`): whenever the candidate prices differ — including when a
candidate price is not configured at all — the figure is an estimate,
not an exact total. Providers that report the split, or configurations
where the candidate prices are equal, settle exactly as before.

Cost per success and the other `runs costs` figures use these totals:
the numerator covers every settled attempt, successful or not. Extended
prompt-cache TTL write prices are configured per provider or model with
`prompt_cache_ttl_write_multiplier`, rather than assumed from the TTL name.
Required-pricing calls refuse an extended TTL without a multiplier; optional
pricing uses the resolved cache-write rate and marks billed creation estimated.
