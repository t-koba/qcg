use super::*;
use openidconnect::{
    AccessToken, Audience, EmptyAdditionalClaims, IssuerUrl, JsonWebKeyId, PrivateSigningKey,
    StandardClaims, SubjectIdentifier,
    core::{CoreEdDsaPrivateSigningKey, CoreIdToken, CoreIdTokenClaims, CoreJwsSigningAlgorithm},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, OnceLock};

// These wire values are asserted against the shipped registry below; the
// fixtures keep protocol tests independent of a deployment override.
const DEFAULT_ISSUER: &str = "https://auth.openai.com";
const DEFAULT_RESOURCE: &str = "https://api.openai.com/v1";
const REGISTRATION: &str = "dynamic_agent_client";
const HOST_ID: &str = "urn:uuid:00000000-0000-4000-8000-000000000001";

fn shipped_config() -> SubscriptionAuthConfig {
    static CONFIG: OnceLock<SubscriptionAuthConfig> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            service::subscription_auth_config(Some(
                &camino::Utf8Path::new(env!("CARGO_MANIFEST_DIR")).join("../../providers.toml"),
            ))
            .expect("shipped provider registry must resolve subscription auth")
        })
        .clone()
}

// Public, deterministic test-only seed (32 zero bytes), never an account key.
fn signing_key() -> CoreEdDsaPrivateSigningKey {
    CoreEdDsaPrivateSigningKey::from_ed25519_pem(
        "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n-----END PRIVATE KEY-----",
        Some(JsonWebKeyId::new("offline-test".into())),
    ).unwrap()
}
fn claims(issuer: &str, audience: &str, nonce: Option<&str>) -> CoreIdTokenClaims {
    CoreIdTokenClaims::new(
        IssuerUrl::new(issuer.into()).unwrap(),
        vec![Audience::new(audience.into())],
        chrono::Utc::now() + chrono::Duration::seconds(300),
        chrono::Utc::now(),
        StandardClaims::new(SubjectIdentifier::new("test-subject".into())),
        EmptyAdditionalClaims {},
    )
    .set_nonce(nonce.map(|s| Nonce::new(s.into())))
}
fn response(claims: Option<CoreIdTokenClaims>) -> Value {
    let mut response = json!({"access_token": "test-access", "refresh_token": "test-refresh", "token_type": "Bearer", "expires_in": 3600,
        // Unknown provider extensions are not interpreted as expiry or refresh policy.
        "earliest_refresh_at": u64::MAX});
    if let Some(claims) = claims {
        let token = CoreIdToken::new(
            claims,
            &signing_key(),
            CoreJwsSigningAlgorithm::EdDsa,
            Some(&AccessToken::new("test-access".into())),
            None,
        )
        .unwrap();
        response["id_token"] = json!(token.to_string());
    }
    response
}
struct Memory {
    value: Arc<Mutex<Option<Credential>>>,
    registration: Arc<Mutex<Option<Registration>>>,
    writes: Arc<Mutex<Vec<Credential>>>,
    clear_after_revoke_since: Option<(Arc<Mutex<MockState>>, usize)>,
    fail_at: usize,
}
impl Memory {
    fn new(value: Option<Credential>) -> Self {
        let registration = value.as_ref().map(|credential| Registration {
            client_id: credential.client_id.clone(),
            subject: credential.subject.clone(),
        });
        Self {
            value: Arc::new(Mutex::new(value)),
            registration: Arc::new(Mutex::new(registration)),
            writes: Arc::default(),
            clear_after_revoke_since: None,
            fail_at: usize::MAX,
        }
    }
}
impl Store for Memory {
    fn load(&self) -> Result<Option<Credential>> {
        Ok(self.value.lock().unwrap().clone())
    }
    fn save(&self, value: &Credential) -> Result<()> {
        let mut writes = self.writes.lock().unwrap();
        if writes.len() == self.fail_at {
            return Err(failure());
        }
        writes.push(value.clone());
        *self.value.lock().unwrap() = Some(value.clone());
        Ok(())
    }
    fn clear(&self) -> Result<()> {
        if let Some((state, start)) = &self.clear_after_revoke_since {
            assert!(
                state.lock().unwrap().requests[*start..]
                    .iter()
                    .any(|(path, _)| path == "/revoke")
            );
        }
        *self.value.lock().unwrap() = None;
        Ok(())
    }
    fn load_registration(&self) -> Result<Option<Registration>> {
        Ok(self.registration.lock().unwrap().clone())
    }
    fn save_registration(&self, value: &Registration) -> Result<()> {
        *self.registration.lock().unwrap() = Some(value.clone());
        Ok(())
    }
    fn forget_registration(&self) -> Result<()> {
        *self.registration.lock().unwrap() = None;
        Ok(())
    }
}
fn expired() -> Credential {
    Credential {
        client_id: "issued-client".into(),
        subject: "test-subject".into(),
        nonce: "test-nonce".into(),
        access: "test-access".into(),
        refresh: "old-refresh".into(),
        expires: 0,
        pending: false,
    }
}
struct MockState {
    metadata: Value,
    token: Value,
    token_status: u16,
    revoke_status: u16,
    requests: Vec<(String, String)>,
    raw_token: Option<String>,
}
struct Mock {
    issuer: String,
    state: Arc<Mutex<MockState>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Mock {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let metadata = json!({
            "issuer": issuer, "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token"), "jwks_uri": format!("{issuer}/jwks"),
            "revocation_endpoint": format!("{issuer}/revoke"),
            "response_types_supported": ["code"], "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["EdDSA"],
        });
        let state = Arc::new(Mutex::new(MockState {
            metadata,
            token: response(None),
            token_status: 200,
            revoke_status: 200,
            requests: Vec::new(),
            raw_token: None,
        }));
        let shared = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.ends_with(b"\r\n\r\n") {
                    bytes.push(socket.read_u8().await.unwrap());
                    assert!(bytes.len() < 8192);
                }
                let text = String::from_utf8(bytes).unwrap();
                let path = text.split_whitespace().nth(1).unwrap().to_owned();
                let length = text
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                assert!(length < 8192);
                let mut body = vec![0; length];
                socket.read_exact(&mut body).await.unwrap();
                let response = {
                    let mut state = shared.lock().unwrap();
                    state
                        .requests
                        .push((path.clone(), String::from_utf8(body).unwrap()));
                    let (status, body) = match path.as_str() {
                        "/.well-known/openid-configuration" => (200, state.metadata.clone()),
                        "/jwks" => (200, json!({"keys": [signing_key().as_verification_key()]})),
                        "/token" => (state.token_status, state.token.clone()),
                        "/revoke" => (state.revoke_status, json!({})),
                        _ => (404, json!({})),
                    };
                    if path == "/token" && state.raw_token.is_some() {
                        state.raw_token.clone().unwrap()
                    } else {
                        let body = body.to_string();
                        format!(
                            "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                };
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        Self {
            issuer,
            state,
            task,
        }
    }
    async fn provider(&self) -> Provider {
        Provider::discover(&self.issuer, &shipped_config())
            .await
            .unwrap()
    }
    fn forms(&self, path: &str) -> Vec<std::collections::BTreeMap<String, String>> {
        self.state
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(p, _)| p == path)
            .map(|(_, body)| {
                url::form_urlencoded::parse(body.as_bytes())
                    .into_owned()
                    .collect()
            })
            .collect()
    }
}
fn redacted(error: anyhow::Error) {
    let text = format!("{error:#?}");
    for secret in [
        "test-access",
        "test-refresh",
        "old-refresh",
        "private-provider-text",
        "secret-code",
        "evil.example",
    ] {
        assert!(!text.contains(secret), "error leaked fixture data");
    }
}

#[tokio::test]
async fn registration_callback_pkce_exchange_and_reauthorization() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let redirect = format!("http://{addr}{CALLBACK_PATH}");
    let auth = provider
        .authorize(REGISTRATION, HOST_ID, &redirect)
        .unwrap();
    let query: std::collections::BTreeMap<_, _> = auth.url.query_pairs().into_owned().collect();
    assert_eq!(query["client_id"], REGISTRATION);
    assert_eq!(query["resource"], DEFAULT_RESOURCE);
    assert_eq!(query["ext_agent_host_id"], HOST_ID);
    assert_eq!(query["agent_name_hint"], "qcg");
    assert_eq!(query["response_type"], "code");
    assert_eq!(query["code_challenge_method"], "S256");
    for scope in [
        "openid",
        "profile",
        "email",
        "offline_access",
        "resource.invoke",
        "chatgpt.tokens.use.direct",
    ] {
        assert!(query["scope"].split_whitespace().any(|s| s == scope));
    }
    assert_eq!(
        query["code_challenge"],
        openidconnect::PkceCodeChallenge::from_code_verifier_sha256(&auth.verifier).as_str()
    );
    let state = auth.state.secret().clone();
    let send = tokio::spawn(async move {
        for state in ["unrelated-state", &state] {
            let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
            socket.write_all(format!("GET {CALLBACK_PATH}?state={state}&code=secret-code&client_id=issued-client HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes()).await.unwrap();
            let mut response = Vec::new();
            socket.read_to_end(&mut response).await.unwrap();
            let response = String::from_utf8(response).unwrap();
            assert!(!response.contains("secret-code"));
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            assert!(headers.contains(&format!("Content-Length: {}", body.len())));
        }
    });
    let callback = tokio::time::timeout(
        Duration::from_secs(5),
        callback(&listener, auth.state.secret(), DEFAULT_ISSUER),
    )
    .await
    .unwrap()
    .unwrap();
    send.await.unwrap();
    let issued = selected_id(None, callback.client_id.as_deref(), REGISTRATION).unwrap();
    mock.state.lock().unwrap().token = response(Some(claims(
        &mock.issuer,
        issued,
        Some(auth.nonce.secret()),
    )));
    let tokens = provider
        .exchange(issued, &redirect, callback.code.unwrap(), auth.verifier)
        .await
        .unwrap();
    let saved = credential(&provider, issued, &auth.nonce, tokens).unwrap();
    assert_eq!(saved.subject, "test-subject");
    assert!(!saved.pending);
    let form = mock.forms("/token").pop().unwrap();
    assert_eq!(form["resource"], DEFAULT_RESOURCE);
    assert_eq!(form["client_id"], "issued-client");
    assert_eq!(form["grant_type"], "authorization_code");
    assert_eq!(form["code"], "secret-code");
    assert_eq!(form["redirect_uri"], redirect);
    assert!(form.contains_key("code_verifier"));
    let reauth = provider
        .authorize(&saved.client_id, HOST_ID, &redirect)
        .unwrap();
    let reauth_query: std::collections::BTreeMap<_, _> =
        reauth.url.query_pairs().into_owned().collect();
    assert_eq!(reauth_query["client_id"], "issued-client");
    assert!(!reauth_query.contains_key("agent_name_hint"));
    assert_eq!(reauth_query["ext_agent_host_id"], HOST_ID);
    for (selected, issued, expected) in [
        (Some("issued-client"), None, Some("issued-client")),
        (
            Some("issued-client"),
            Some("issued-client"),
            Some("issued-client"),
        ),
        (Some("issued-client"), Some("mismatch"), None),
        (Some(""), None, None),
        (Some(REGISTRATION), None, None),
        (Some("bad\nclient"), None, None),
        (None, Some("opaque:/id+"), Some("opaque:/id+")),
        (None, None, None),
        (None, Some(""), None),
        (None, Some(REGISTRATION), None),
        (None, Some("private-provider-text\n"), None),
    ] {
        match expected {
            Some(expected) => assert_eq!(
                selected_id(selected, issued, REGISTRATION).unwrap(),
                expected
            ),
            None => assert!(selected_id(selected, issued, REGISTRATION).is_err()),
        }
    }
}

#[test]
fn callback_rejects_state_duplicates_errors_and_unsafe_paths_without_echo() {
    for target in [
        "/auth/callback?state=wrong&code=secret-code",
        "/auth/callback?state=test&state=test&code=secret-code",
        "/auth/callback?state=test&code=one&code=secret-code",
        "/other?state=test&code=secret-code",
        "/auth/callback?state=test&code=secret-code#private-provider-text",
    ] {
        redacted(
            parse_callback(target, "test", DEFAULT_ISSUER)
                .err()
                .unwrap(),
        );
    }
    for target in [
        "/auth/callback?state=test&error=access_denied&error_description=private-provider-text",
        "/auth/callback?state=test",
    ] {
        redacted(
            parse_callback(target, "test", DEFAULT_ISSUER)
                .unwrap()
                .code
                .err()
                .unwrap(),
        );
    }
    assert!(
        parse_callback(
            "/auth/callback?state=test&code=secret-code",
            "test",
            DEFAULT_ISSUER
        )
        .is_ok()
    );
}

#[test]
fn callback_refuses_a_foreign_issuer_on_success_and_error_without_echo() {
    let target = |iss: &str, extra: &str| {
        format!("/auth/callback?state=test&iss={iss}&code=secret-code{extra}")
    };
    for extra in ["", "&error=access_denied"] {
        let error = parse_callback(
            &target("https%3A%2F%2Fevil.example", extra),
            "test",
            DEFAULT_ISSUER,
        )
        .err()
        .unwrap();
        assert_eq!(error.to_string(), "callback issuer validation failed");
        redacted(error);
    }
    let callback = parse_callback(
        &target(
            &url::form_urlencoded::byte_serialize(DEFAULT_ISSUER.as_bytes()).collect::<String>(),
            "",
        ),
        "test",
        DEFAULT_ISSUER,
    )
    .unwrap();
    assert_eq!(callback.code.unwrap(), "secret-code");
}

#[tokio::test]
async fn oidc_validates_signature_issuer_audience_nonce_expiry_and_access_binding() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    let nonce = Nonce::new("test-nonce".into());
    let good = || claims(&mock.issuer, "issued-client", Some(nonce.secret()));
    let valid: CoreTokenResponse = serde_json::from_value(response(Some(good()))).unwrap();
    assert_eq!(
        provider
            .validate("issued-client", &valid, &nonce, true)
            .unwrap()
            .unwrap(),
        "test-subject"
    );
    for claims in [
        claims(
            "https://evil.example",
            "issued-client",
            Some(nonce.secret()),
        ),
        claims(&mock.issuer, "wrong-client", Some(nonce.secret())),
        claims(&mock.issuer, "issued-client", Some("wrong-nonce")),
        claims(&mock.issuer, "issued-client", None),
        good().set_expiration(chrono::Utc::now() - chrono::Duration::seconds(10)),
    ] {
        let tokens: CoreTokenResponse = serde_json::from_value(response(Some(claims))).unwrap();
        redacted(
            provider
                .validate("issued-client", &tokens, &nonce, true)
                .err()
                .unwrap(),
        );
    }
    let mut bad_signature = response(Some(good()));
    let mut token = bad_signature["id_token"].as_str().unwrap().to_owned();
    let signature = token.rfind('.').unwrap() + 1;
    let replacement = if &token[signature..signature + 1] == "A" {
        "B"
    } else {
        "A"
    };
    token.replace_range(signature..signature + 1, replacement);
    bad_signature["id_token"] = json!(token);
    let mut bad_binding = response(Some(good()));
    bad_binding["access_token"] = json!("substituted-access");
    for value in [bad_signature, bad_binding, response(None)] {
        let tokens: CoreTokenResponse = serde_json::from_value(value).unwrap();
        redacted(
            provider
                .validate("issued-client", &tokens, &nonce, true)
                .err()
                .unwrap(),
        );
    }
    // OIDC refresh may omit the ID token or its nonce; if present it must match.
    for nonce_value in [None, Some("test-nonce")] {
        let tokens: CoreTokenResponse = serde_json::from_value(response(Some(claims(
            &mock.issuer,
            "issued-client",
            nonce_value,
        ))))
        .unwrap();
        assert!(
            provider
                .validate("issued-client", &tokens, &nonce, false)
                .is_ok()
        );
    }
}

#[test]
fn token_expiry_requires_positive_explicit_lifetime_not_provider_extension() {
    for seconds in [None, Some(0)] {
        let mut value = response(None);
        if let Some(seconds) = seconds {
            value["expires_in"] = json!(seconds);
        } else {
            value.as_object_mut().unwrap().remove("expires_in");
        }
        let token: CoreTokenResponse = serde_json::from_value(value).unwrap();
        redacted(token_expiry(&token).err().unwrap());
    }
    let token: CoreTokenResponse = serde_json::from_value(response(None)).unwrap();
    assert!(token_expiry(&token).unwrap() <= now() + 3600);
}

#[tokio::test]
async fn refresh_requires_and_persists_rotation_before_commit() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    // A missing or unchanged refresh token is not a rotation.
    for refresh_token in [Some("test-refresh"), None, Some("old-refresh")] {
        let mut tokens = response(None);
        match refresh_token {
            Some(token) => tokens["refresh_token"] = json!(token),
            None => {
                tokens.as_object_mut().unwrap().remove("refresh_token");
            }
        }
        mock.state.lock().unwrap().token = tokens;
        let store = Memory::new(Some(expired()));
        let result = refresh(&store, &provider, store.load().unwrap().unwrap()).await;
        if refresh_token == Some("test-refresh") {
            let renewed = result.unwrap();
            assert!(renewed.expires > now() + 3500);
            assert!(!renewed.pending);
            assert_eq!(renewed.refresh, "test-refresh");
            let writes = store.writes.lock().unwrap();
            assert!(writes.first().unwrap().pending);
            assert!(writes[1].pending);
            assert!(!writes.last().unwrap().pending);
        } else {
            redacted(result.err().unwrap());
            let saved = store.load().unwrap().unwrap();
            assert!(saved.pending);
            assert_eq!(saved.refresh, "old-refresh");
        }
    }
    for form in mock.forms("/token") {
        assert_eq!(form["resource"], DEFAULT_RESOURCE);
        assert_eq!(form["grant_type"], "refresh_token");
        assert_eq!(form["client_id"], "issued-client");
        assert_eq!(form["refresh_token"], "old-refresh");
    }
}

#[tokio::test]
async fn refresh_failure_and_write_failure_leave_reauth_marker_and_redact_errors() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    // Failure before request must not consume the refresh token.
    let mut store = Memory::new(Some(expired()));
    store.fail_at = 0;
    redacted(refresh(&store, &provider, expired()).await.err().unwrap());
    assert!(mock.forms("/token").is_empty());
    // Failure at final commit retains the rotated refresh token, but not a usable entry.
    let mut store = Memory::new(Some(expired()));
    store.fail_at = 2;
    redacted(refresh(&store, &provider, expired()).await.err().unwrap());
    let saved = store.load().unwrap().unwrap();
    assert!(saved.pending);
    assert_eq!(saved.refresh, "test-refresh");
    assert!(refresh(&store, &provider, saved).await.is_err());
    // Invalid refreshed identity must likewise preserve rotation and fail closed.
    mock.state.lock().unwrap().token = response(Some(claims(
        &mock.issuer,
        "wrong-client",
        Some("test-nonce"),
    )));
    let store = Memory::new(Some(expired()));
    redacted(refresh(&store, &provider, expired()).await.err().unwrap());
    assert!(store.load().unwrap().unwrap().pending);
    assert_eq!(store.load().unwrap().unwrap().refresh, "test-refresh");
    mock.state.lock().unwrap().token_status = 400;
    mock.state.lock().unwrap().token =
        json!({"error": "invalid_grant", "error_description": "private-provider-text old-refresh"});
    let store = Memory::new(Some(expired()));
    redacted(refresh(&store, &provider, expired()).await.err().unwrap());
    assert!(store.load().unwrap().unwrap().pending);
}

#[tokio::test]
async fn lock_and_reread_serialize_refresh_and_skip_unexpired_credentials() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    let store = Memory::new(Some(expired()));
    let dir = std::env::temp_dir().join(format!("qcg-auth-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&dir).unwrap();
    let update = || async {
        let _lock = lock(&dir, "account").await.unwrap();
        refresh(&store, &provider, store.load().unwrap().unwrap())
            .await
            .unwrap();
    };
    tokio::join!(update(), update());
    assert_eq!(mock.forms("/token").len(), 1);
    assert_eq!(store.load().unwrap().unwrap().refresh, "test-refresh");
    std::fs::remove_dir_all(&dir).unwrap();
}

const LOCK_CHILD_ENV: &str = "QCG_TEST_AUTH_LOCK";
const LOCK_CHILD_TIMEOUT: Duration = Duration::from_secs(30);

fn child_report(output: &std::process::Output) -> String {
    format!(
        "status: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

// Subprocess helper for cross_process_lock_excludes_child_and_is_released_on_close:
// without LOCK_CHILD_ENV it does nothing, so a normal run only exercises the parent.
#[tokio::test]
async fn lock_child_observes_parent_lock_then_acquires_after_release() {
    let Some(dir) = std::env::var_os(LOCK_CHILD_ENV).map(PathBuf::from) else {
        return;
    };
    let lock_path = dir.join(format!("{}.lock", hex::encode(Sha256::digest(b"account"))));
    let probe = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)
        .unwrap();
    assert!(matches!(
        probe.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    std::fs::write(dir.join("blocked"), b"ready").unwrap();
    drop(probe);
    let _lock = lock(&dir, "account").await.unwrap();
    std::fs::write(dir.join("acquired"), b"ready").unwrap();
}

#[tokio::test]
async fn cross_process_lock_excludes_child_and_is_released_on_close() {
    let dir = std::env::temp_dir().join(format!("qcg-auth-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&dir).unwrap();
    let held = lock(&dir, "account").await.unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cli::auth::tests::lock_child_observes_parent_lock_then_acquires_after_release",
        ])
        .env(LOCK_CHILD_ENV, &dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = tokio::time::Instant::now() + LOCK_CHILD_TIMEOUT;
    while !dir.join("blocked").exists() {
        if let Some(status) = child.try_wait().unwrap() {
            let output = child.wait_with_output().unwrap();
            panic!(
                "lock child exited with {status} before reporting a blocked lock:\n{}",
                child_report(&output)
            );
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!(
                "lock child did not report a blocked lock within {LOCK_CHILD_TIMEOUT:?}:\n{}",
                child_report(&output)
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!dir.join("acquired").exists());
    drop(held);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!(
                "lock child did not acquire the released lock within {LOCK_CHILD_TIMEOUT:?}:\n{}",
                child_report(&output)
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let output = child.wait_with_output().unwrap();
    let report = child_report(&output);
    assert!(status.success(), "lock child failed:\n{report}");
    assert!(
        report.contains("test result: ok. 1 passed; 0 failed"),
        "lock child did not run exactly the helper test:\n{report}"
    );
    assert!(dir.join("acquired").exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn logout_success_failure_and_local_only_always_clear_locally() {
    let mock = Mock::new().await;
    let config = shipped_config();
    for status in [200, 400, 500] {
        mock.state.lock().unwrap().revoke_status = status;
        let start = mock.state.lock().unwrap().requests.len();
        let mut store = Memory::new(Some(expired()));
        store.clear_after_revoke_since = Some((mock.state.clone(), start));
        let registration = store.load_registration().unwrap();
        assert_eq!(
            logout(
                &store,
                Some(&mock.issuer),
                Some(&config),
                store.load().unwrap(),
                false
            )
            .await
            .unwrap(),
            status == 200
        );
        assert!(store.load().unwrap().is_none());
        assert_eq!(
            store.load_registration().unwrap().is_some(),
            registration.is_some()
        );
    }
    // A consumed refresh token may have an unknown rotated replacement. The
    // revocation endpoint's 200 for invalid tokens cannot confirm this session.
    mock.state.lock().unwrap().revoke_status = 200;
    let start = mock.state.lock().unwrap().requests.len();
    let mut ambiguous = expired();
    ambiguous.pending = true;
    let mut store = Memory::new(Some(ambiguous));
    store.clear_after_revoke_since = Some((mock.state.clone(), start));
    assert!(
        !logout(
            &store,
            Some(&mock.issuer),
            Some(&config),
            store.load().unwrap(),
            false
        )
        .await
        .unwrap()
    );
    assert!(store.load().unwrap().is_none());

    let before = mock.state.lock().unwrap().requests.len();
    let store = Memory::new(Some(expired()));
    assert!(
        !logout(&store, None, Some(&config), store.load().unwrap(), false)
            .await
            .unwrap()
    );
    assert!(store.load().unwrap().is_none());
    assert_eq!(mock.state.lock().unwrap().requests.len(), before);
    // Missing remote revocation support must not be reported as success.
    mock.state
        .lock()
        .unwrap()
        .metadata
        .as_object_mut()
        .unwrap()
        .remove("revocation_endpoint");
    let before = mock.forms("/revoke").len();
    let store = Memory::new(Some(expired()));
    assert!(
        !logout(
            &store,
            Some(&mock.issuer),
            Some(&config),
            store.load().unwrap(),
            false
        )
        .await
        .unwrap()
    );
    assert!(store.load().unwrap().is_none());
    assert_eq!(mock.forms("/revoke").len(), before);
    // Discovery failure is also unconfirmed, never a local-clear failure.
    mock.state.lock().unwrap().metadata["issuer"] = json!("https://evil.example");
    let store = Memory::new(Some(expired()));
    assert!(
        !logout(
            &store,
            Some(&mock.issuer),
            Some(&config),
            store.load().unwrap(),
            false
        )
        .await
        .unwrap()
    );
    assert!(store.load().unwrap().is_none());
    for form in mock.forms("/revoke") {
        assert_eq!(form["token"], "old-refresh");
        assert_eq!(form["client_id"], "issued-client");
        assert_eq!(form["token_type_hint"], "refresh_token");
    }
    let store = Memory::new(Some(expired()));
    let before = store.load_registration().unwrap().unwrap();
    assert!(
        !logout(&store, None, Some(&config), store.load().unwrap(), false)
            .await
            .unwrap()
    );
    assert!(store.load().unwrap().is_none());
    assert_eq!(
        store.load_registration().unwrap().unwrap().client_id,
        before.client_id
    );
    assert!(
        !logout(&store, None, Some(&config), None, true)
            .await
            .unwrap()
    );
    assert!(store.load().unwrap().is_none());
    assert!(store.load_registration().unwrap().is_none());
}

#[tokio::test]
async fn bounded_http_refuses_oversized_streams_redirects_and_foreign_origins() {
    let mock = Mock::new().await;
    let provider = mock.provider().await;
    for raw in [
        "HTTP/1.1 200 OK\r\nContent-Length: 300000\r\nConnection: close\r\n\r\n".to_owned(),
        format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{}", "x".repeat(300000)),
        "HTTP/1.1 302 Found\r\nLocation: https://evil.example/private-provider-text\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(),
    ] {
        mock.state.lock().unwrap().raw_token = Some(raw);
        redacted(provider.refresh("issued-client", "old-refresh").await.err().unwrap());
    }
    let request = openidconnect::http::Request::builder()
        .uri("https://evil.example/test-refresh")
        .body(Vec::new())
        .unwrap();
    redacted(provider.http.send(request).await.err().unwrap().into());
}

#[test]
fn cli_requires_explicit_account_and_keeps_credentials_out_of_generation() {
    use crate::cli::args::Cli;
    use clap::Parser;
    for command in ["login", "status", "logout"] {
        assert!(Cli::try_parse_from(["qcg", "auth", command]).is_err());
        assert!(Cli::try_parse_from(["qcg", "auth", command, "--account", "work"]).is_ok());
    }
    assert!(
        Cli::try_parse_from(["qcg", "auth", "logout", "--account", "work", "--forget"]).is_ok()
    );
    assert_ne!(account_key("one").unwrap(), account_key("two").unwrap());
    assert!(account_key("").is_err());
    assert!(
        !account_key("private-label")
            .unwrap()
            .contains("private-label")
    );
}

#[tokio::test]
async fn configured_subscription_auth_values_are_used_on_the_wire() {
    let mock = Mock::new().await;
    let defaults = shipped_config();
    let config = SubscriptionAuthConfig::with_overrides(
        &defaults,
        &policy::SubscriptionAuthOverrides {
            issuer: None,
            resource: Some("https://resource.example/v9".into()),
            scopes: Some(vec!["custom.one".into(), "custom.two".into()]),
            registration_client_id: Some("custom-registration".into()),
            client_id_hint: Some("custom-agent".into()),
        },
    )
    .expect("valid subscription auth overrides");
    // The loopback mock supplies discovery and token endpoints; this test
    // exercises deployment-selected resource, scope and client parameters.
    let provider = Provider::discover(&mock.issuer, &config).await.unwrap();
    let redirect = "http://localhost:1455/auth/callback";
    let auth = provider
        .authorize(config.registration_client_id(), HOST_ID, redirect)
        .unwrap();
    let query: std::collections::BTreeMap<_, _> = auth.url.query_pairs().into_owned().collect();
    assert_eq!(query["client_id"], "custom-registration");
    assert_eq!(query["resource"], "https://resource.example/v9");
    assert_eq!(query["agent_name_hint"], "custom-agent");
    assert_eq!(query["redirect_uri"], redirect);
    let scopes: Vec<_> = query["scope"].split_whitespace().collect();
    assert!(scopes.contains(&"custom.one") && scopes.contains(&"custom.two"));
    assert!(!scopes.iter().any(|scope| scope.starts_with("chatgpt.")));
    assert!(scopes.contains(&"openid"));
    assert!(
        selected_id(
            Some("custom-registration"),
            None,
            config.registration_client_id()
        )
        .is_err()
            && selected_id(Some(REGISTRATION), None, config.registration_client_id()).is_ok()
    );

    provider
        .exchange("issued-client", redirect, "code".into(), auth.verifier)
        .await
        .unwrap();
    provider
        .refresh("issued-client", "old-refresh")
        .await
        .unwrap();
    let forms = mock.forms("/token");
    assert_eq!(forms.len(), 2);
    assert_eq!(forms[0]["grant_type"], "authorization_code");
    assert_eq!(forms[0]["redirect_uri"], redirect);
    assert_eq!(forms[1]["grant_type"], "refresh_token");
    for form in forms {
        assert_eq!(form["resource"], "https://resource.example/v9");
    }
}

#[tokio::test]
async fn discovery_refuses_changed_issuer_and_cross_origin_endpoints() {
    let mock = Mock::new().await;
    let config = shipped_config();
    mock.state.lock().unwrap().metadata["authorization_endpoint"] =
        json!("https://evil.example/authorize");
    let error = Provider::discover(&mock.issuer, &config)
        .await
        .err()
        .unwrap();
    assert!(
        format!("{error:#}").contains("authorization endpoint refused"),
        "{error:#}"
    );

    mock.state.lock().unwrap().metadata["authorization_endpoint"] =
        json!(format!("{}/authorize", mock.issuer));
    mock.state.lock().unwrap().metadata["token_endpoint"] = json!("https://evil.example/token");
    let provider = Provider::discover(&mock.issuer, &config).await.unwrap();
    redacted(
        provider
            .refresh("issued-client", "old-refresh")
            .await
            .err()
            .unwrap(),
    );

    mock.state.lock().unwrap().metadata["issuer"] = json!("https://evil.example");
    let error = Provider::discover(&mock.issuer, &config)
        .await
        .err()
        .unwrap();
    assert!(
        format!("{error:#}").contains("OIDC discovery failed"),
        "{error:#}"
    );
}

#[test]
fn shipped_subscription_auth_defaults_match_the_existing_wire_contract() {
    let config = shipped_config();
    assert_eq!(config.issuer(), DEFAULT_ISSUER);
    assert_eq!(config.resource(), DEFAULT_RESOURCE);
    assert_eq!(config.registration_client_id(), REGISTRATION);
    assert_eq!(config.client_id_hint(), "qcg");
    assert_eq!(
        config.scopes(),
        [
            "profile",
            "email",
            "offline_access",
            "resource.invoke",
            "chatgpt.tokens.use.direct",
        ]
    );
}

#[test]
fn subscription_auth_is_loaded_strictly_from_the_registry() {
    let dir = std::env::temp_dir().join(format!("qcg-auth-config-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("providers.toml");
    let utf8 = camino::Utf8Path::from_path(&path).unwrap();
    let shipped = shipped_config();
    std::fs::write(&path, "").unwrap();
    assert_eq!(
        service::subscription_auth_config(Some(utf8)).unwrap(),
        shipped
    );
    std::fs::write(
        &path,
        "[subscription_auth]\nissuer = \"https://issuer.example\"\nclient_id_hint = \"agent\"\n",
    )
    .unwrap();
    let config = service::subscription_auth_config(Some(utf8)).unwrap();
    assert_eq!(config.issuer(), "https://issuer.example");
    assert_eq!(config.client_id_hint(), "agent");
    assert_eq!(config.resource(), shipped.resource());
    assert_eq!(config.scopes(), shipped.scopes());
    assert_eq!(
        config.registration_client_id(),
        shipped.registration_client_id()
    );

    std::fs::write(&path, "[subscription_auth]\nunknown_key = 1\n").unwrap();
    assert!(service::subscription_auth_config(Some(utf8)).is_err());
    std::fs::write(
        &path,
        "[subscription_auth]\nissuer = \"http://issuer.example\"\n",
    )
    .unwrap();
    assert!(service::subscription_auth_config(Some(utf8)).is_err());

    // Logout must still clear local credentials when the registry is damaged:
    // a failed parse skips remote revocation instead of blocking deletion.
    let (issuer, config) = logout_config(Some(utf8), false);
    assert!(issuer.is_none());
    assert!(config.is_none());
    let (issuer, local_config) = logout_config(Some(utf8), true);
    assert!(issuer.is_none());
    assert!(local_config.is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn host_id_uses_documented_uuid4_uri_and_migrates_legacy_values() {
    let (created, update) = host_id_value(None).unwrap();
    assert!(update);
    let raw = created.strip_prefix("urn:uuid:").unwrap();
    assert_eq!(uuid::Uuid::parse_str(raw).unwrap().get_version_num(), 4);

    let (same, update) = host_id_value(Some(&created)).unwrap();
    assert_eq!(same, created);
    assert!(!update);

    let legacy_v4 = uuid::Uuid::new_v4().to_string();
    let (migrated_v4, update) = host_id_value(Some(&legacy_v4)).unwrap();
    assert_eq!(migrated_v4, format!("urn:uuid:{legacy_v4}"));
    assert!(update);

    let legacy_v7 = uuid::Uuid::now_v7().to_string();
    let (migrated_v7, update) = host_id_value(Some(&legacy_v7)).unwrap();
    assert!(update);
    assert_ne!(migrated_v7, format!("urn:uuid:{legacy_v7}"));
    assert_eq!(
        uuid::Uuid::parse_str(migrated_v7.strip_prefix("urn:uuid:").unwrap())
            .unwrap()
            .get_version_num(),
        4
    );
    assert!(host_id_value(Some("not-a-uuid")).is_err());
}
