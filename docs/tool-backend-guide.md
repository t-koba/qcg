# Tool Backend Guide

Logical tools describe intent. Backends describe execution environments. A
flow node should depend on the logical tool name, not on `host`, `bundled`, or
`container` directly.

```toml
[tools.qpx_validate]
kind = "validator"
input = "qpx.yaml"
command = ["qpxd", "check", "--config", "{input}"]
network = "none"
workspace = "read_only"
timeout_seconds = 30

[tools.qpx_validate.resolution]
allowed_backends = ["bundled", "container", "host"]
preferred_backends = ["bundled", "container", "host"]
fallback = "explicit"

[tools.qpx_validate.backends.bundled]
bin = "resources/bin/{{ os }}/{{ arch }}/qpxd"
sha256 = "..."

[tools.qpx_validate.backends.container]
image = "ghcr.io/t-koba/qpxd@sha256:..."
mount = "/work"

[tools.qpx_validate.backends.host]
bin = "qpxd"

# Companion declarations required for the `host` and `container` backends
# above: `validate_tool` (`crates/contract/src/manifest/assets.rs`) rejects a
# declared host backend without a matching `[[permissions.commands]]` entry,
# and a declared container backend unless `[permissions.containers]` is
# enabled with the image allowlisted. Both are checked at manifest load even
# when `bundled` is the preferred backend.
[[permissions.commands]]
bin = "qpxd"
args = ["check", "--config", "*"]
purpose = "run the qpx validator"
isolation = "trusted_host"

[permissions.containers]
enabled = true
runtime = "docker"
images = ["ghcr.io/t-koba/qpxd@sha256:..."]
```

The tool `command` keeps the `{input}` placeholder: `tool_argv` substitutes
it with the check.tool snapshot path before execution. The permission entry
instead matches that rendered argv, so its final slot is the static wildcard
`"*"` (`is_safe_wildcard_command_arg_in` in
`crates/engine/src/gateway/process.rs`). Only *absolute* values are
root-restricted: they must lie under the run workspace or metadata
directories. Safe relative values (such as `configs/qpx.yaml`) and ordinary
non-path strings also match, so the wildcard does not confine this argument
to run-private paths — and because the permission matches a command shape
(binary plus preceding args), it applies to any gateway command using this
binary that way, not only to this tool invocation. Copying `{input}` into
the permission never matches the snapshot path and is denied at runtime.

`fallback = "explicit"` means qcg must not silently switch from a safer
backend to host execution. Interactive runs can ask for confirmation. CI and
non-interactive runs fail unless a permitted fallback has already been made
explicit.

## Backend Contract

All backends share the same safety contract:

- declared filesystem scope
- declared network policy
- a cleared command environment
- timeout and output-size limits
- exact host/bundled binary or container-image identity
- fallback confirmation and journal records

The supported backend families are `host`, `bundled`, and `container`.
