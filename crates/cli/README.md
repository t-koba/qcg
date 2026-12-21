# CLI HTTP operations

Registry index fetches, remote package downloads, and `qcg runs trace`
exports use the CLI-owned client in `src/http.rs`:

- Each request has a **120-second total timeout**, including connection,
  redirects and response-body consumption (when consumed).
- At most **three redirects** are followed, never to a URL already visited.
  Same-host targets must keep the initial userinfo (username and password);
  ports may change. Same-host HTTP-to-HTTP, HTTP-to-HTTPS, and HTTPS-to-HTTPS
  redirects are allowed, including across ports. Cross-host redirects are
  allowed only to credential-free HTTPS URLs: this client sends no credentials
  or cookies, so a release URL can hand a download to a CDN. Once any hop uses
  HTTPS, no later hop may use HTTP. HTTPS downgrades, cross-origin HTTP,
  userinfo changes, non-HTTP(S) schemes, and loops fail the command with a
  fixed `CLI redirect refused` error.
- Remote registry indexes have a **16 MiB** cap, reusing
  `policy::DEFAULT_HTTP_BODY_LIMIT_BYTES`. Both advertised Content-Length and
  streamed bytes are checked before buffering beyond the cap. Local `file://`
  indexes retain their existing filesystem behavior.
- Compressed bytes buffered for HTTP and local install archives default to
  **16 MiB** via `[operational_limits].package_max_archive_bytes` in
  `providers.toml` (resolved into `service::PackageLimits.max_archive_bytes`).
  The policy value can raise or lower the cap. HTTP checks Content-Length and
  streamed bytes; local reads are also bounded. This provisional
  transport-memory policy is not an empirically established production-size
  envelope: local fixture/stress samples are not a production distribution.
  The independent **10 MiB expanded-size / 1000-entry** gates
  (`package_max_bytes` / `package_max_entries`) still defend against
  decompression bombs and entry floods; `package_max_metadata_bytes` defaults
  to no cap.
- Trace export checks the response status and does not buffer its body.

Initial endpoint support is unchanged: registry indexes use `file://` or
`https://`, direct remote packages allow `http://` and `https://`, and trace
exports use the operator-supplied endpoint. These transport defaults do not
change the run's HTTP-step policies; install archive defaults come from the
service's package-limit policy.

## Standalone subscription authentication

`src/cli/auth.rs` and its private `auth/oauth.rs` adapter own the ChatGPT
credential lifecycle. They are deliberately separate from the general CLI HTTP
client and from API-key provider routing. OAuth HTTP uses reqwest 0.13 through
openidconnect 4.0.1's HTTP interface (no library-default HTTP client), with a
30-second request timeout, no redirects, same-issuer-origin endpoints and a
256 KiB response-body bound enforced on advertised and streamed bytes.
Callback requests have an 8 KiB bound and a five-second read timeout.
`providers.toml` carries the shipped `[subscription_auth]` table. Deployments
can override its issuer, resource, scopes, registration client id and client-id
hint; an absent section or omitted key inherits the shipped table. Endpoint URLs
remain discovered under the issuer's HTTPS origin.
Callback `iss` values, when supplied, are checked against the same issuer.

See [CLI authentication](../../docs/cli-reference.md#chatgpt-subscription-credentials-standalone)
for explicit account selection, keyring persistence, callback, refresh and logout
behavior. `cargo test -p cli --bin qcg cli::auth --locked --offline` uses only
loopback protocol mocks, a memory credential store and a bounded subprocess
helper that proves the cross-process lock. No tests contact OpenAI, use real
credentials or establish subscription eligibility.
