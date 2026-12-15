mod bounded_http;
mod bounded_stdio;
mod http_egress;
#[cfg(test)]
mod log_capture;
mod mcp;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use mcp::*;
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    #[cfg(any(unix, feature = "mcp-oauth"))]
    use std::time::Duration;
    fn remote_spec() -> McpServerSpec {
        McpServerSpec {
            origin: mcp::McpSpecOrigin::Untrusted,
            id: "tinyfish".into(),
            transport: McpTransport::StreamableHttp,
            lifecycle: McpLifecycle::Initialize,
            url: Some("https://agent.tinyfish.ai/mcp".into()),
            propagate_trace_context: false,
            allow_plaintext_private_http: false,
            deny_private_ips: false,
            command: vec![],
            env: BTreeMap::new(),
            env_from: BTreeMap::new(),
            headers: BTreeMap::new(),
            auth: McpAuth::Oauth,
            credential_env: None,
            auth_header: None,
            auth_prefix: String::new(),
            oauth_scopes: vec![],
            oauth_client_id_env: None,
            oauth_client_secret_env: None,
            oauth_client_metadata_url: None,
            oauth_store: OAuthCredentialStore::Memory,
            allowed_hosts: vec!["agent.tinyfish.ai".into()],
            allowed_destinations: vec![],
            non_network_tools: Vec::new(),
            destination_decider: vec![],
            destination_decider_timeout_seconds: None,
            timeout_seconds: 30,
            max_response_bytes: 1024,
            tools_list_page_limit: default_tools_list_page_limit(),
            oauth_state_ttl_seconds: default_oauth_state_ttl_seconds(),
            task_poll_interval_ms: default_task_poll_interval_ms(),
        }
    }

    #[test]
    fn mcp_server_and_profile_debug_redact_configured_urls() {
        let client_metadata_url =
            "https://client.example.com/oauth/client.json?token=cimd-private-canary";
        let server_url = "https://agent.tinyfish.ai/mcp/private-route-canary";
        let mut spec = remote_spec();
        spec.url = Some(server_url.into());
        spec.oauth_client_metadata_url = Some(client_metadata_url.into());
        spec.validate()
            .expect("query-bearing client metadata URLs remain valid");
        assert_eq!(
            spec.oauth_client_metadata_url.as_deref(),
            Some(client_metadata_url)
        );

        let spec_debug = format!("{spec:?}");
        assert!(!spec_debug.contains("private-route-canary"), "{spec_debug}");
        assert!(!spec_debug.contains("cimd-private-canary"), "{spec_debug}");
        assert!(
            spec_debug.contains("oauth_client_metadata_url: Some(\"<configured>\")"),
            "{spec_debug}"
        );

        let profile = McpProfile {
            spec: std::sync::Arc::new(spec),
            url: Some(url::Url::parse(server_url).unwrap()),
        };
        let profile_debug = format!("{profile:?}");
        assert!(
            !profile_debug.contains("private-route-canary"),
            "{profile_debug}"
        );
        assert!(
            !profile_debug.contains("cimd-private-canary"),
            "{profile_debug}"
        );
        assert_eq!(profile.url.as_ref().map(url::Url::as_str), Some(server_url));
    }

    #[test]
    fn mcp_egress_is_operator_profile_policy() {
        let spec = r#"
            id = "test"
            url = "https://example.com/mcp"
            allowed_hosts = ["example.com"]
        "#;
        let default: McpServerSpec = toml::from_str(spec).unwrap();
        assert!(!default.deny_private_ips);
        assert!(!default.propagate_trace_context);
        let trace_opted_in: McpServerSpec =
            toml::from_str(&format!("{spec}\npropagate_trace_context = true")).unwrap();
        assert!(trace_opted_in.propagate_trace_context);
        let opted_in: McpServerSpec =
            toml::from_str(&format!("{spec}\ndeny_private_ips = true")).unwrap();
        assert!(
            McpRuntime::from_specs(vec![opted_in.clone()])
                .unwrap_err()
                .contains("operator-configured")
        );
        let runtime = McpRuntime::from_config(Some(vec![]), vec![opted_in]).unwrap();
        assert!(runtime.resolve("test").unwrap().spec.deny_private_ips);
    }

    #[cfg(unix)]
    fn daemon_runtime_and_access(
        daemon: &crate::daemon_policy_test_support::Daemon,
    ) -> (McpRuntime, McpAccess) {
        let command = vec!["mcp-server".into()];
        let mut spec = remote_spec();
        spec.id = "daemon-test".into();
        spec.transport = McpTransport::Stdio;
        spec.auth = McpAuth::None;
        spec.url = None;
        spec.command = command.clone();
        spec.allowed_hosts.clear();
        spec.timeout_seconds = 3;
        let timeouts = policy::ContainerTimeouts::from_seconds([1; 5]).unwrap();
        let runtime = McpRuntime::from_specs(vec![spec])
            .unwrap()
            .with_container_timeouts(timeouts);
        let access = McpAccess {
            network_hosts: BTreeSet::new(),
            commands: vec![McpCommandAccess {
                argv: command,
                isolation: McpCommandIsolation::Container,
                image: Some(format!("images:alpine@sha256:{}", "a".repeat(64))),
                runtime: Some(policy::ContainerRuntime::Incus),
            }],
            workspace: daemon.root.clone(),
            host_cgroup: None,
            effects: None,
        };
        (runtime, access)
    }

    #[cfg(unix)]
    async fn assert_mcp_daemon_stage_timeout(test_name: &str, mode: &str, stage: &str) {
        let Some(daemon) = crate::daemon_policy_test_support::Daemon::isolated(test_name) else {
            return;
        };
        let (runtime, access) = daemon_runtime_and_access(&daemon);
        daemon.mode(mode);
        let start = std::time::Instant::now();
        let error = runtime
            .connect(
                "daemon-test",
                &access,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .err()
            .expect("daemon stage should time out");
        assert!(error.to_string().contains(stage), "{mode}: {error}");
        assert!(start.elapsed() < Duration::from_secs(4));
        assert!(daemon.log().contains("delete -f"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_admin_discovery_timeout_is_bounded() {
        assert_mcp_daemon_stage_timeout(
            "tests::mcp_daemon_admin_discovery_timeout_is_bounded",
            "hang-admin",
            "discover-pool",
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_initialize_timeout_is_bounded() {
        assert_mcp_daemon_stage_timeout(
            "tests::mcp_daemon_initialize_timeout_is_bounded",
            "hang-init",
            "init",
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_start_timeout_is_bounded() {
        assert_mcp_daemon_stage_timeout(
            "tests::mcp_daemon_start_timeout_is_bounded",
            "hang-start",
            "start",
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_probe_timeout_is_bounded() {
        assert_mcp_daemon_stage_timeout(
            "tests::mcp_daemon_probe_timeout_is_bounded",
            "hang-probe",
            "wait-ready",
        )
        .await;
    }

    #[cfg(unix)]
    async fn assert_mcp_daemon_failed_connection_cleanup(test_name: &str, docker: bool) {
        let Some(daemon) = crate::daemon_policy_test_support::Daemon::isolated(test_name) else {
            return;
        };
        let (runtime, mut access) = daemon_runtime_and_access(&daemon);
        if docker {
            access.commands[0].runtime = Some(policy::ContainerRuntime::Docker);
            access.commands[0].image = Some(format!("alpine@sha256:{}", "a".repeat(64)));
        }
        daemon.mode("hang-stop");
        let start = std::time::Instant::now();
        assert!(
            runtime
                .connect(
                    "daemon-test",
                    &access,
                    tokio_util::sync::CancellationToken::new()
                )
                .await
                .is_err()
        );
        // The connect's own failure is bounded by stage timeouts; cleanup is
        // bounded by the join, so the two windows are measured separately.
        assert!(start.elapsed() < Duration::from_secs(4));
        assert_eq!(
            container::await_outstanding_cleanups(
                crate::daemon_policy_test_support::CLEANUP_JOIN_BOUND
            )
            .await
            .outstanding,
            0
        );
        // The fake daemon hangs for eight seconds on stop. Prompt removal
        // proves cleanup received the captured one-second stop timeout.
        let (stop, removal) = if docker {
            ("kill ", "rm -f")
        } else {
            ("stop -f", "delete -f")
        };
        let gap = daemon
            .gap_between(stop, removal)
            .unwrap_or_else(|| panic!("the failed connection never reached {removal}"));
        assert!(
            gap < crate::daemon_policy_test_support::STOP_TIMEOUT_GAP_BOUND,
            "the failed connection ignored the frozen stop timeout: {gap:?}"
        );
        let log = daemon.log();
        assert!(
            log.contains(if docker { "rm -f qcg-" } else { "delete -f" }),
            "{log}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_incus_failed_connection_cleanup_uses_frozen_policy() {
        assert_mcp_daemon_failed_connection_cleanup(
            "tests::mcp_daemon_incus_failed_connection_cleanup_uses_frozen_policy",
            false,
        )
        .await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_daemon_docker_failed_connection_cleanup_uses_frozen_policy() {
        assert_mcp_daemon_failed_connection_cleanup(
            "tests::mcp_daemon_docker_failed_connection_cleanup_uses_frozen_policy",
            true,
        )
        .await;
    }

    #[test]
    fn transport_limits_have_no_hard_ceiling() {
        let mut timeout = remote_spec();
        timeout.timeout_seconds = u64::MAX;
        timeout
            .validate()
            .expect("explicit large timeout must validate");

        let mut response = remote_spec();
        response.max_response_bytes = usize::MAX;
        response
            .validate()
            .expect("explicit large response limit must validate");
    }

    #[test]
    fn tools_list_page_limit_is_bounded() {
        for value in [1, 1_000] {
            let mut spec = remote_spec();
            spec.tools_list_page_limit = value;
            spec.validate()
                .unwrap_or_else(|error| panic!("page limit {value} must validate: {error}"));
        }
        for value in [0, 1_001] {
            let mut spec = remote_spec();
            spec.tools_list_page_limit = value;
            let error = spec
                .validate()
                .expect_err("out-of-range page limit must be rejected");
            assert!(error.contains("tools_list_page_limit"), "{error}");
            assert!(error.contains("1..=1000"), "{error}");
        }
    }

    #[test]
    fn oauth_state_ttl_seconds_is_bounded() {
        for value in [60, 3_600] {
            let mut spec = remote_spec();
            spec.oauth_state_ttl_seconds = value;
            spec.validate()
                .unwrap_or_else(|error| panic!("OAuth state TTL {value} must validate: {error}"));
        }
        for value in [59, 3_601] {
            let mut spec = remote_spec();
            spec.oauth_state_ttl_seconds = value;
            let error = spec
                .validate()
                .expect_err("out-of-range OAuth state TTL must be rejected");
            assert!(error.contains("oauth_state_ttl_seconds"), "{error}");
            assert!(error.contains("60..=3600"), "{error}");
        }
    }

    #[test]
    fn task_poll_interval_ms_is_bounded() {
        for value in [50, 5_000] {
            let mut spec = remote_spec();
            spec.task_poll_interval_ms = value;
            spec.validate().unwrap_or_else(|error| {
                panic!("task poll interval {value} must validate: {error}")
            });
        }
        for value in [49, 5_001] {
            let mut spec = remote_spec();
            spec.task_poll_interval_ms = value;
            let error = spec
                .validate()
                .expect_err("out-of-range task poll interval must be rejected");
            assert!(error.contains("task_poll_interval_ms"), "{error}");
            assert!(error.contains("50..=5000"), "{error}");
        }
    }

    #[test]
    fn shipped_public_profiles_are_anonymous_and_pinned_to_exact_hosts() {
        let runtime = McpRuntime::public_defaults();
        assert_eq!(runtime.server_ids(), ["exa-public", "parallel-public"]);
        for (id, url, host) in [
            ("exa-public", "https://mcp.exa.ai/mcp", "mcp.exa.ai"),
            (
                "parallel-public",
                "https://mcp.parallel.ai/mcp",
                "mcp.parallel.ai",
            ),
        ] {
            let profile = runtime.resolve(id).expect("public profile should resolve");
            assert_eq!(profile.spec.auth, McpAuth::None);
            assert_eq!(profile.spec.transport, McpTransport::StreamableHttp);
            assert_eq!(profile.spec.lifecycle, McpLifecycle::Initialize);
            assert_eq!(profile.spec.url.as_deref(), Some(url));
            assert_eq!(profile.spec.allowed_hosts, [host]);
            assert!(profile.spec.allowed_destinations.is_empty());
            assert!(profile.spec.credential_env.is_none());
            assert_eq!(profile.spec.oauth_store, OAuthCredentialStore::Memory);
            assert_eq!(profile.spec.timeout_seconds, 120);
            assert_eq!(profile.spec.max_response_bytes, 4_194_304);
            assert_eq!(profile.spec.tools_list_page_limit, 100);
            assert_eq!(profile.spec.oauth_state_ttl_seconds, 600);
            assert_eq!(profile.spec.task_poll_interval_ms, 250);
        }
    }

    #[test]
    fn public_reserved_namespace_tracks_shipped_registry() {
        let shipped = shipped_public_profiles();
        assert!(!shipped.is_empty());
        for profile in shipped {
            assert!(
                is_reserved_public_id(&profile.id),
                "shipped public profile id must be reserved: {}",
                profile.id
            );
        }
        assert!(!is_reserved_public_id("not-in-shipped-registry"));
    }

    #[test]
    fn public_default_ids_cannot_be_overridden_by_regular_rows() {
        let mut spec = remote_spec();
        spec.id = "exa-public".into();
        let error = McpRuntime::from_config(None, vec![spec])
            .expect_err("public profile ids must be reserved");
        assert!(error.contains("reserved"), "{error}");
    }

    #[test]
    fn public_table_can_tune_disable_and_coexist_with_regular_rows() {
        let mut tuned = shipped_public_profiles()[0].clone();
        tuned.url = Some("https://mcp.example.test/mcp".into());
        tuned.allowed_hosts = vec!["mcp.example.test".into()];
        tuned.timeout_seconds = 45;
        // The regular row only proves coexistence with a public profile; use an
        // auth-free HTTPS spec so this table-tuning test runs with or without
        // the mcp-oauth feature. OAuth's own gating has a dedicated test.
        let mut regular = remote_spec();
        regular.auth = McpAuth::None;
        let runtime = McpRuntime::from_config(Some(vec![tuned]), vec![regular])
            .expect("configured public profiles must load");
        assert_eq!(runtime.server_ids(), ["exa-public", "tinyfish"]);
        let profile = runtime
            .resolve("exa-public")
            .expect("tuned profile resolves");
        assert_eq!(
            profile.spec.url.as_deref(),
            Some("https://mcp.example.test/mcp")
        );
        assert_eq!(profile.spec.allowed_hosts, ["mcp.example.test"]);
        assert_eq!(profile.spec.timeout_seconds, 45);

        let disabled = McpRuntime::from_config(Some(Vec::new()), Vec::new())
            .expect("an empty public table must be valid");
        assert!(disabled.server_ids().is_empty());
    }

    #[test]
    fn public_table_refuses_non_public_or_duplicate_rows() {
        let mut unknown = shipped_public_profiles()[0].clone();
        unknown.id = "not-public".into();
        let error = McpRuntime::from_config(Some(vec![unknown]), Vec::new())
            .expect_err("unknown public ids must be refused");
        assert!(error.contains("not reserved"), "{error}");

        let mut credentialed = shipped_public_profiles()[0].clone();
        credentialed
            .headers
            .insert("x-api-key".into(), "secret".into());
        let error = McpRuntime::from_config(Some(vec![credentialed]), Vec::new())
            .expect_err("static headers must be refused on public profiles");
        assert!(error.contains("static headers"), "{error}");

        let duplicate = shipped_public_profiles()[0].clone();
        let error = McpRuntime::from_config(Some(vec![duplicate.clone(), duplicate]), Vec::new())
            .expect_err("duplicate public ids must be refused");
        assert!(error.contains("duplicate"), "{error}");
    }

    #[test]
    fn public_profiles_require_https_and_cannot_opt_in() {
        for host in ["mcp.parallel.ai", "127.0.0.1", "10.0.0.1"] {
            let mut spec = shipped_public_profiles()[1].clone();
            spec.url = Some(format!("http://{host}/mcp"));
            spec.allowed_hosts = vec![host.into()];
            let error = McpRuntime::from_config(Some(vec![spec]), Vec::new())
                .expect_err("non-HTTPS public endpoints must be refused");
            assert!(error.contains("HTTPS"), "{error}");
        }
        let mut spec = shipped_public_profiles()[1].clone();
        spec.allow_plaintext_private_http = true;
        let error = McpRuntime::from_config(Some(vec![spec]), Vec::new())
            .expect_err("even HTTPS public endpoints cannot opt in");
        assert_eq!(
            error,
            "public MCP profiles must not enable allow_plaintext_private_http"
        );
    }

    #[test]
    fn destination_allowlist_accepts_hosts_and_wildcard_only() {
        // Operator ceiling: hosts and "*" validate on both transports.
        for destinations in [
            Vec::new(),
            vec!["example.com".to_string()],
            vec!["*".to_string()],
            vec!["[2001:db8::1]".to_string()],
            vec!["[::1]".to_string()],
        ] {
            let mut spec = remote_spec();
            spec.allowed_destinations = destinations;
            spec.validate().expect("hosts and wildcard must validate");
            let mut stdio = stdio_spec();
            stdio.allowed_destinations = spec.allowed_destinations.clone();
            stdio
                .validate()
                .expect("stdio servers fetch remotely too, so destinations stay allowed");
        }
        // Full URLs, ports, unbracketed IPv6, and empty entries are never
        // canonical hosts.
        for bad in [
            "https://example.com",
            "example.com:443",
            "",
            "exa mple.com",
            "2001:db8::1",
            "::1",
            "[2001:db8::1]:443",
            "https://[2001:db8::1]",
            "[]",
            "[not-ipv6]",
        ] {
            let mut spec = remote_spec();
            spec.allowed_destinations = vec![bad.to_string()];
            let error = spec
                .validate()
                .expect_err("non-host destinations must be rejected");
            assert!(error.contains("allowed destination"), "{error}");
        }
    }

    #[test]
    fn non_network_tools_defaults_to_empty_when_omitted() {
        let config = serde_json::json!({
            "id": "no-fetch", "transport": "streamable_http", "lifecycle": "initialize",
            "url": "https://agent.tinyfish.ai/mcp", "auth": "none",
            "allowed_hosts": ["agent.tinyfish.ai"],
        });
        let spec: McpServerSpec =
            serde_json::from_value(config).expect("omitted field must deserialize to empty");
        assert!(spec.non_network_tools.is_empty());
        spec.validate().expect("empty default must validate");
        let runtime = McpRuntime::from_specs(vec![spec]).expect("empty default must load");
        assert!(
            runtime
                .resolve("no-fetch")
                .expect("profile resolves")
                .non_network_tools()
                .is_empty()
        );
    }

    #[test]
    fn non_network_tools_are_bounded_and_well_formed_on_both_transports() {
        let mut remote = remote_spec();
        let mut stdio = stdio_spec();
        remote.non_network_tools = vec!["local_only".into(), "echo".into()];
        stdio.non_network_tools = remote.non_network_tools.clone();
        remote
            .validate()
            .expect("declared names must validate on http");
        stdio
            .validate()
            .expect("declared names must validate on stdio");

        for (names, reason) in [
            (vec![" ".to_string()], "empty or whitespace-only"),
            (vec!["tool\nname".to_string()], "control characters"),
            (vec!["a".repeat(129)], "128 bytes"),
            (vec!["same".to_string(), "same".to_string()], "duplicate"),
            (
                (0..1_001).map(|n| format!("tool-{n}")).collect::<Vec<_>>(),
                "at most",
            ),
        ] {
            let mut remote = remote_spec();
            remote.non_network_tools = names.clone();
            let error = remote
                .validate()
                .expect_err("malformed tool declarations must be rejected");
            assert!(error.contains("non_network_tools"), "{error}");
            assert!(error.contains(reason), "expected {reason}: {error}");
            let mut stdio = stdio_spec();
            stdio.non_network_tools = names;
            let error = stdio
                .validate()
                .expect_err("stdio must reject the same malformed declarations");
            assert!(error.contains("non_network_tools"), "{error}");
        }
    }

    #[test]
    fn destination_decider_is_optional_and_bounded() {
        // Unset keeps the static ceiling exactly.
        let mut spec = remote_spec();
        spec.validate().expect("unset decider must validate");
        // A decider command with a bounded timeout validates.
        spec.destination_decider = vec!["decider".into(), "--policy".into()];
        spec.destination_decider_timeout_seconds = Some(7);
        spec.validate().expect("bounded decider must validate");
        // An empty binary never validates.
        let mut empty = remote_spec();
        empty.destination_decider = vec!["  ".into()];
        let error = empty
            .validate()
            .expect_err("empty decider command must be rejected");
        assert!(error.contains("destination_decider"), "{error}");
        // A timeout without a decider never validates.
        let mut orphan = remote_spec();
        orphan.destination_decider_timeout_seconds = Some(5);
        let error = orphan
            .validate()
            .expect_err("orphan decider timeout must be rejected");
        assert!(error.contains("destination_decider"), "{error}");
        // Out-of-range timeouts never validate.
        for timeout in [0, 11] {
            let mut spec = remote_spec();
            spec.destination_decider = vec!["decider".into()];
            spec.destination_decider_timeout_seconds = Some(timeout);
            let error = spec
                .validate()
                .expect_err("out-of-range decider timeout must be rejected");
            assert!(
                error.contains("destination_decider_timeout_seconds"),
                "{error}"
            );
        }
    }

    #[test]
    fn ipv6_endpoint_requires_bracketed_allowed_host() {
        // Endpoint host matching uses `Url::host_str`, which keeps IPv6
        // brackets, so the allow entry must use the same bracketed form.
        let mut spec = remote_spec();
        spec.url = Some("https://[2001:db8::1]/mcp".into());
        spec.allowed_hosts = vec!["[2001:db8::1]".into()];
        spec.validate()
            .expect("bracketed IPv6 endpoint host must validate");
        let mut bare = remote_spec();
        bare.url = Some("https://[2001:db8::1]/mcp".into());
        bare.allowed_hosts = vec!["2001:db8::1".into()];
        let error = bare
            .validate()
            .expect_err("unbracketed IPv6 must not cover a bracketed endpoint host");
        assert!(error.contains("allowed_hosts"), "{error}");
        let mut loopback = remote_spec();
        loopback.url = Some("http://[::1]/mcp".into());
        loopback.allowed_hosts = vec!["[::1]".into()];
        loopback
            .validate()
            .expect("loopback IPv6 over HTTP must validate");
    }

    #[test]
    fn remote_profile_requires_all_endpoint_hosts() {
        let mut spec = remote_spec();
        spec.allowed_hosts.clear();
        let error = spec.validate().expect_err("endpoint host must be allowed");
        assert!(error.contains("allowed_hosts"));
    }

    #[test]
    fn remote_profile_rejects_embedded_credentials() {
        let mut spec = remote_spec();
        spec.url = Some("https://secret@agent.tinyfish.ai/mcp".into());
        let error = spec
            .validate()
            .expect_err("embedded URL credentials must be rejected");
        assert!(error.to_string().contains("credentials"), "{error}");
    }

    fn http_row(host: &str) -> String {
        format!("id = 'private-mcp'\nurl = 'http://{host}:8080/mcp'\nallowed_hosts = ['{host}']\n")
    }

    #[test]
    fn plaintext_http_requires_opt_in_and_a_literal_private_ip() {
        for host in ["10.0.0.1", "172.16.0.1", "192.168.0.1", "[fd00::1]"] {
            let row = http_row(host);
            let spec: McpServerSpec = toml::from_str(&row).unwrap();
            assert!(!spec.allow_plaintext_private_http);
            assert!(spec.validate().unwrap_err().contains("must use HTTPS"));

            let mut spec: McpServerSpec =
                toml::from_str(&format!("{row}allow_plaintext_private_http = true")).unwrap();
            let runtime = McpRuntime::from_config(Some(vec![]), vec![spec.clone()])
                .expect("literal private HTTP endpoint must load with opt-in");
            let url = runtime
                .resolve("private-mcp")
                .unwrap()
                .url
                .as_ref()
                .unwrap();
            assert_eq!(url.scheme(), "http");
            assert_eq!(url.host_str(), Some(host));

            spec.allowed_hosts.clear();
            assert!(spec.validate().unwrap_err().contains("allowed_hosts"));
        }
        for host in [
            "mcp.internal.test",
            "93.184.215.14",
            "[2001:db8::1]",
            "169.254.1.1",
            "[fe80::1]",
            "100.64.0.1",
            "224.0.0.1",
            "[ff02::1]",
            "0.0.0.0",
            "[::]",
            "[::ffff:a00:1]",
        ] {
            let row = http_row(host);
            let spec: McpServerSpec =
                toml::from_str(&format!("{row}allow_plaintext_private_http = true")).unwrap();
            assert!(
                spec.validate().unwrap_err().contains("must use HTTPS"),
                "{host}"
            );
        }
    }

    #[test]
    fn oauth_client_metadata_url_requires_an_https_document_url() {
        let row = r#"
            id = "oauth"
            url = "https://agent.example.com/mcp"
            allowed_hosts = ["agent.example.com"]
            auth = "oauth"
        "#;
        let valid: McpServerSpec = toml::from_str(&format!(
            "{row}oauth_client_metadata_url = \"https://client.example.com/oauth/client.json\""
        ))
        .unwrap();
        valid.validate().unwrap();

        let mut non_oauth = remote_spec();
        non_oauth.auth = McpAuth::None;
        non_oauth.oauth_client_metadata_url =
            Some("https://client.example.com/oauth/client.json".into());
        assert!(
            non_oauth
                .validate()
                .unwrap_err()
                .contains("auth = \"none\" must not declare authentication fields")
        );

        for url in [
            "http://client.example.com/oauth/client.json",
            "https://client.example.com/",
            "https://user:secret@client.example.com/oauth/client.json",
            "https://client.example.com/oauth/client.json#fragment",
        ] {
            let spec: McpServerSpec =
                toml::from_str(&format!("{row}oauth_client_metadata_url = \"{url}\"")).unwrap();
            let error = spec.validate().unwrap_err();
            assert!(error.contains("oauth_client_metadata_url"), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[test]
    fn opted_in_plaintext_http_rejects_authentication_headers_and_oauth_settings() {
        let row = format!(
            "{}allow_plaintext_private_http = true\n",
            http_row("10.0.0.1")
        );
        for config in [
            "auth = 'bearer'\ncredential_env = 'MCP_TEST_TOKEN'",
            "auth = 'header'\ncredential_env = 'MCP_TEST_TOKEN'\nauth_header = 'x-test'",
            "auth = 'oauth'",
            "credential_env = 'MCP_TEST_TOKEN'",
            "auth_header = 'x-test'",
            "auth_prefix = 'Bearer '",
            "headers = { 'x-test' = 'untrusted' }",
            "headers = { 'invalid header' = 'untrusted' }",
            "oauth_client_id_env = 'MCP_TEST_CLIENT_ID'",
            "oauth_client_secret_env = 'MCP_TEST_CLIENT_SECRET'",
            "oauth_scopes = ['read']",
            "oauth_client_metadata_url = 'https://client.example.com/oauth/client.json'",
            "oauth_store = 'memory'",
            "oauth_state_ttl_seconds = 0",
        ] {
            let spec: McpServerSpec = toml::from_str(&format!("{row}{config}")).unwrap();
            assert_eq!(
                spec.validate().unwrap_err(),
                "allow_plaintext_private_http requires HTTP endpoints without authentication, static headers, or OAuth settings"
            );
        }
        let spec: McpServerSpec = toml::from_str(&format!(
            "{}auth = 'bearer'\ncredential_env = 'MCP_TEST_TOKEN'",
            row.replace("http://", "https://")
        ))
        .unwrap();
        spec.validate()
            .expect("the opt-in does not restrict HTTPS authentication");
    }

    #[test]
    fn plaintext_http_opt_in_preserves_existing_url_and_schema_checks() {
        let row = http_row("10.0.0.1");
        let mut spec: McpServerSpec =
            toml::from_str(&format!("{row}allow_plaintext_private_http = true")).unwrap();
        for url in [
            "ftp://10.0.0.1/mcp",
            "http://redact-me@10.0.0.1/mcp",
            "http://10.0.0.1/mcp?redact-me",
            "http://10.0.0.1/mcp#redact-me",
        ] {
            spec.url = Some(url.into());
            let error = spec.validate().unwrap_err();
            assert!(error.contains("must be HTTP(S) without credentials, query, or fragment"));
            assert!(!error.contains("redact-me"));
        }
        let mut stdio = stdio_spec();
        stdio.allow_plaintext_private_http = true;
        assert_eq!(
            stdio.validate().unwrap_err(),
            "allow_plaintext_private_http requires streamable_http transport"
        );

        let error = toml::from_str::<McpServerSpec>(&format!("{row}allow_private_http = true"))
            .expect_err("unknown keys must still be refused");
        assert!(error.to_string().contains("unknown field"), "{error}");

        for host in ["localhost", "127.0.0.1", "[::1]"] {
            let spec: McpServerSpec = toml::from_str(&format!(
                "{}auth = 'bearer'\ncredential_env = 'MCP_TEST_TOKEN'",
                http_row(host)
            ))
            .unwrap();
            spec.validate()
                .expect("the existing loopback exception stays unchanged");
        }
    }

    #[test]
    fn mcp_server_and_profile_debug_redact_stdio_executable_paths() {
        let command_path = "/home/user-canary/private-project/bin/mcp-server-canary";
        let decider_path = "/home/user-canary/private-project/bin/decider-canary";
        let mut spec = stdio_spec();
        spec.command = vec![command_path.into(), "--stdio".into()];
        spec.destination_decider = vec![decider_path.into(), "--allow-safe".into()];
        spec.validate()
            .expect("the stdio profile should remain valid");

        let spec_debug = format!("{spec:?}");
        for path in [command_path, decider_path] {
            assert!(!spec_debug.contains(path), "{spec_debug}");
        }
        assert!(
            spec_debug.contains(r#"command_bin: Some("<configured>")"#),
            "{spec_debug}"
        );
        assert!(
            spec_debug.contains(r#"destination_decider_bin: Some("<configured>")"#),
            "{spec_debug}"
        );
        assert!(spec_debug.contains("command_arg_count: 1"), "{spec_debug}");
        assert!(
            spec_debug.contains("destination_decider_arg_count: 1"),
            "{spec_debug}"
        );
        assert_eq!(spec.command[0], command_path);
        assert_eq!(spec.destination_decider[0], decider_path);

        let profile = McpProfile {
            spec: std::sync::Arc::new(spec),
            url: None,
        };
        let profile_debug = format!("{profile:?}");
        for path in [command_path, decider_path] {
            assert!(!profile_debug.contains(path), "{profile_debug}");
        }
    }

    #[test]
    fn profile_debug_and_static_fields_do_not_expose_credentials() {
        let mut spec = remote_spec();
        spec.auth = McpAuth::Header;
        spec.credential_env = Some("MCP_TOKEN".into());
        spec.auth_header = Some("X-Access-Token".into());
        spec.auth_prefix = "secret-prefix ".into();
        spec.oauth_store = OAuthCredentialStore::Keyring;
        let debug = format!("{spec:?}");
        assert!(!debug.contains("secret-prefix"));
        assert!(debug.contains("<redacted>"));

        let mut static_secret = remote_spec();
        static_secret.auth = McpAuth::None;
        static_secret
            .headers
            .insert("X-API-Key".into(), "secret".into());
        let error = static_secret
            .validate()
            .expect_err("credential-like static headers must be rejected");
        assert!(error.contains("must not contain credentials"));
    }

    #[test]
    fn profile_rejects_transport_headers_and_process_control_environment() {
        for name in [
            "Accept",
            "Authorization",
            "Content-Type",
            "Mcp-Session-Id",
            "Last-Event-Id",
        ] {
            let mut spec = remote_spec();
            spec.headers.insert(name.into(), "configured".into());
            let error = spec
                .validate()
                .expect_err("transport-owned headers must be rejected");
            assert!(error.contains("must not override"), "{name}: {error}");
        }

        let mut spec = remote_spec();
        spec.auth = McpAuth::None;
        spec.headers
            .insert("X-Service-Credential".into(), "configured".into());
        assert!(spec.validate().is_err());

        let mut spec = stdio_spec();
        spec.env
            .insert("NODE_OPTIONS".into(), "--require payload".into());
        assert!(spec.validate().is_err());

        let mut spec = stdio_spec();
        spec.env_from
            .insert("LD_PRELOAD".into(), "LIBRARY_PATH".into());
        assert!(spec.validate().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn operator_registry_stdio_child_starts_with_node_options() {
        use tokio_util::sync::CancellationToken;

        let mut spec = stdio_spec();
        let capture = std::env::temp_dir().join(format!(
            "qcg-mcp-node-options-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7().as_simple()
        ));
        // A capture child is deliberately not an MCP server: the handshake
        // fails, but a successfully spawned child writes the value it started
        // with. The file is the fixed check: it is absent on the old code,
        // which rejects this row before any process starts.
        let expected = "--require /opt/operator/hooks.cjs";
        spec.command = vec![
            "/bin/sh".into(),
            "-c".into(),
            "printf '%s' \"$NODE_OPTIONS\" > \"$QCG_ENV_CAPTURE\"".into(),
        ];
        spec.env.insert("NODE_OPTIONS".into(), expected.to_owned());
        spec.env.insert(
            "QCG_ENV_CAPTURE".into(),
            capture.to_string_lossy().into_owned(),
        );
        spec.timeout_seconds = 2;
        let command = spec.command.clone();
        // `from_config` is the runtime half of the providers-registry choke
        // point: rows it receives are operator configuration.
        let runtime = McpRuntime::from_config(None, vec![spec])
            .expect("operator registry rows may set process-control env");
        let access = McpAccess {
            network_hosts: BTreeSet::new(),
            commands: vec![McpCommandAccess::trusted_host(command)],
            workspace: std::env::temp_dir(),
            host_cgroup: None,
            effects: None,
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            runtime.connect("local", &access, CancellationToken::new()),
        )
        .await;
        let captured = std::fs::read_to_string(&capture)
            .expect("stdio child must start with NODE_OPTIONS in its environment");
        assert_eq!(captured, expected);
        std::fs::remove_file(&capture).ok();
    }

    #[test]
    fn untrusted_definitions_keep_the_process_control_env_refusal() {
        for name in [
            "NODE_OPTIONS",
            "PYTHONPATH",
            "PYTHONHOME",
            "LD_PRELOAD",
            "PATH",
        ] {
            let mut from_env = stdio_spec();
            from_env.env.insert(name.into(), "payload".into());
            let error = from_env
                .validate()
                .expect_err("untrusted env must stay refused");
            assert!(error.contains("process control variable"), "{error}");
            let error = McpRuntime::from_specs(vec![from_env])
                .expect_err("untrusted runtime profile must stay refused");
            assert!(error.contains("process control variable"), "{error}");

            let mut from_env_from = stdio_spec();
            from_env_from.env_from.insert(name.into(), "SOURCE".into());
            assert!(
                from_env_from.validate().is_err(),
                "untrusted env_from must stay refused for {name}"
            );
        }

        // A definition rebuilt from serialized (generator/tool) data cannot
        // claim the operator origin, whether or not the key is accepted.
        let forged = toml::from_str::<McpServerSpec>(
            "id = 'local'\ntransport = 'stdio'\ncommand = ['demo-server']\norigin = 'operator_registry'\nenv = { NODE_OPTIONS = 'payload' }\n",
        );
        match forged {
            Ok(spec) => {
                assert_eq!(spec.origin, McpSpecOrigin::Untrusted);
                assert!(spec.validate().is_err());
            }
            Err(error) => assert!(error.to_string().contains("origin"), "{error}"),
        }
    }

    #[cfg(not(feature = "mcp-oauth"))]
    #[test]
    fn oauth_specs_are_rejected_without_the_oauth_feature() {
        let error = McpRuntime::from_specs(vec![remote_spec()])
            .expect_err("OAuth profiles require the mcp-oauth feature");
        assert!(error.contains("mcp-oauth"), "{error}");
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_status_does_not_perform_network_discovery() {
        let mut spec = remote_spec();
        spec.url = Some("https://127.0.0.1:1/mcp".into());
        spec.allowed_hosts = vec!["127.0.0.1".into()];
        let runtime = McpRuntime::from_specs(vec![spec]).expect("runtime should load");
        let authorized = tokio::time::timeout(
            Duration::from_millis(100),
            runtime.is_authorized("tinyfish"),
        )
        .await
        .expect("status lookup must remain local")
        .expect("status lookup should succeed");
        assert!(!authorized);
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn oauth_redirect_requires_https_or_loopback_http() {
        use url::Url;
        validate_redirect_uri("http://127.0.0.1:43123/callback")
            .expect("loopback redirect should be valid");
        assert!(validate_redirect_uri("http://example.com/callback").is_err());
        assert!(validate_redirect_uri("https://user@example.com/callback").is_err());
        assert!(is_secure_remote_url(
            &Url::parse("https://oauth.example.test/token").expect("valid URL")
        ));
        assert!(is_secure_remote_url(
            &Url::parse("http://localhost:43123/token").expect("valid URL")
        ));
        assert!(!is_secure_remote_url(
            &Url::parse("http://oauth.example.test/token").expect("valid URL")
        ));
    }

    #[test]
    fn reflected_credentials_are_rejected_without_echoing_them() {
        let credential = "mcp-test-secret-value".to_string();
        let error = reject_credential_reflection(
            &serde_json::json!({ "content": credential }),
            &["mcp-test-secret-value".into()],
        )
        .expect_err("credential reflection must fail closed");
        let message = error.to_string();
        assert!(message.contains("reflected credential material"));
        assert!(!message.contains("mcp-test-secret-value"));
        // The structured continuation shape scans through the same guard.
        let input = McpInputRequired {
            input_requests: BTreeMap::from([(
                "q1".into(),
                serde_json::json!({
                    "method": "elicitation/create",
                    "params": { "message": "token mcp-test-secret-value" },
                }),
            )]),
            request_state: Some("state-mcp-test-secret-value".into()),
        };
        let error = reject_credential_reflection(&input, &["mcp-test-secret-value".into()])
            .expect_err("InputRequired reflection must fail closed");
        let message = error.to_string();
        assert!(message.contains("reflected credential material"));
        assert!(!message.contains("mcp-test-secret-value"));
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn keyring_phase_contexts_preserve_open_for_entry_creation() {
        // Synthetic errors only: never touches the real OS keyring.
        // Entry-creation (open) failures must stay distinct from operation
        // failures, and only operation-phase NoEntry is a clean miss.
        for context in ["open", "load", "clear", "save"] {
            let message = match keyring_store_error(context, keyring_store::Error::NoEntry) {
                rmcp::transport::auth::AuthError::CredentialStoreError(message) => message,
                other => panic!("{context} must use CredentialStoreError: {other:?}"),
            };
            assert!(message.contains(&format!("({context})")), "{message}");
            assert!(message.contains("OS keyring unavailable"), "{message}");
            assert!(message.contains("oauth_store"), "{message}");
        }
        // Open-phase NoEntry stays an error (never a clean miss).
        let open_missing = match keyring_store_error("open", keyring_store::Error::NoEntry) {
            rmcp::transport::auth::AuthError::CredentialStoreError(message) => message,
            other => panic!("open NoEntry must stay an error: {other:?}"),
        };
        assert!(open_missing.contains("(open)"), "{open_missing}");
        // Operation-phase mapping is the shipped mapping under test.
        assert!(
            decode_load_result(Err(keyring_store::Error::NoEntry))
                .expect("access-phase NoEntry must be clean")
                .is_none()
        );
        assert!(decode_clear_result(Err(keyring_store::Error::NoEntry)).is_ok());
        assert!(decode_clear_result(Ok(())).is_ok());
        let load_failed = decode_load_result(Err(keyring_store::Error::NoDefaultStore))
            .expect_err("store failure must stay an error");
        let load_message = match load_failed {
            rmcp::transport::auth::AuthError::CredentialStoreError(message) => message,
            other => panic!("load must use CredentialStoreError: {other:?}"),
        };
        assert!(load_message.contains("(load)"), "{load_message}");
        assert!(!load_message.contains("(open)"), "{load_message}");
        let clear_failed = decode_clear_result(Err(keyring_store::Error::NoDefaultStore))
            .expect_err("store failure must stay an error");
        let clear_message = match clear_failed {
            rmcp::transport::auth::AuthError::CredentialStoreError(message) => message,
            other => panic!("clear must use CredentialStoreError: {other:?}"),
        };
        assert!(clear_message.contains("(clear)"), "{clear_message}");
        assert!(!clear_message.contains("(open)"), "{clear_message}");
        // StoredCredentials JSON round-trips through the load decoder.
        let stored = rmcp::transport::auth::StoredCredentials::new(
            "phase-test-client".into(),
            None,
            Vec::new(),
            None,
        );
        let secret = serde_json::to_vec(&stored).expect("stored credentials encode");
        let decoded = decode_load_result(Ok(secret))
            .expect("valid secret must decode")
            .expect("valid secret must be present");
        assert_eq!(decoded.client_id, "phase-test-client");
    }

    #[cfg(feature = "mcp-oauth")]
    #[test]
    fn keyring_unavailable_stays_actionable_while_protocol_errors_stay_opaque() {
        // NoDefaultStore is the headless failure: no unlocked default
        // collection exists, so the store is unavailable (not a clean miss).
        let store_error = keyring_store_error("open", keyring_store::Error::NoDefaultStore);
        let message = match store_error {
            rmcp::transport::auth::AuthError::CredentialStoreError(message) => message,
            other => panic!("keyring unavailable must use CredentialStoreError: {other:?}"),
        };
        assert!(message.contains("OS keyring unavailable"), "{message}");
        assert!(message.contains("oauth_store"), "{message}");
        let surfaced = auth_error(rmcp::transport::auth::AuthError::CredentialStoreError(
            message.clone(),
        ));
        assert!(
            surfaced.to_string().contains("OS keyring unavailable"),
            "{surfaced:?}"
        );
        assert!(surfaced.to_string().contains("oauth_store"), "{surfaced:?}");
        let opaque = auth_error(rmcp::transport::auth::AuthError::InternalError(
            "token response body".into(),
        ));
        assert!(
            !opaque.to_string().contains("token response body"),
            "{opaque:?}"
        );
        assert!(
            opaque
                .to_string()
                .contains("authorization protocol operation failed"),
            "{opaque:?}"
        );
    }

    #[cfg(feature = "mcp-oauth")]
    #[tokio::test]
    async fn authorization_cannot_be_cleared_while_sessions_are_active() {
        use std::sync::atomic::Ordering;
        let runtime = McpRuntime::from_specs(vec![remote_spec()]).expect("runtime should load");
        runtime
            .active_sessions("tinyfish")
            .expect("test registry has the counter")
            .store(1, Ordering::Release);
        let error = runtime
            .clear_authorization("tinyfish")
            .await
            .expect_err("active session must block credential removal");
        assert!(error.to_string().contains("sessions are active"));
    }

    #[test]
    fn stdio_profile_requires_explicit_command_permission() {
        let spec = stdio_spec();
        spec.validate().expect("stdio profile should be valid");
        let runtime = McpRuntime::from_specs(vec![spec]).expect("runtime should load");
        let profile = runtime.resolve("local").expect("profile should resolve");
        let access = McpAccess {
            network_hosts: BTreeSet::new(),
            commands: vec![McpCommandAccess::trusted_host(vec!["other".into()])],
            workspace: std::env::temp_dir(),
            host_cgroup: None,
            effects: None,
        };
        assert!(access.validate(profile).is_err());
    }

    fn stdio_spec() -> McpServerSpec {
        McpServerSpec {
            origin: mcp::McpSpecOrigin::Untrusted,
            id: "local".into(),
            transport: McpTransport::Stdio,
            lifecycle: McpLifecycle::Initialize,
            url: None,
            propagate_trace_context: false,
            allow_plaintext_private_http: false,
            deny_private_ips: false,
            command: vec!["demo-server".into(), "--stdio".into()],
            env: BTreeMap::new(),
            env_from: BTreeMap::new(),
            headers: BTreeMap::new(),
            auth: McpAuth::None,
            credential_env: None,
            auth_header: None,
            auth_prefix: String::new(),
            oauth_scopes: vec![],
            oauth_client_id_env: None,
            oauth_client_secret_env: None,
            oauth_client_metadata_url: None,
            oauth_store: OAuthCredentialStore::Memory,
            allowed_hosts: vec![],
            allowed_destinations: vec![],
            non_network_tools: Vec::new(),
            destination_decider: vec![],
            destination_decider_timeout_seconds: None,
            timeout_seconds: 30,
            max_response_bytes: 1024,
            tools_list_page_limit: default_tools_list_page_limit(),
            oauth_state_ttl_seconds: default_oauth_state_ttl_seconds(),
            task_poll_interval_ms: default_task_poll_interval_ms(),
        }
    }
}

#[cfg(all(test, unix))]
#[allow(dead_code)]
#[path = "../../container/test_support/mod.rs"]
mod daemon_policy_test_support;
