use super::*;
use rmcp::transport::auth::{
    AuthorizationManager, AuthorizationRequest, AuthorizationSession, OAuthHttpClient,
    OAuthHttpClientError, OAuthHttpClientFuture, OAuthHttpRequest, OAuthState, OAuthTokenResponse,
};
use std::sync::Arc;

fn stored_credentials(issuer: Option<&str>) -> StoredCredentials {
    let token_response: OAuthTokenResponse = serde_json::from_value(serde_json::json!({
        "access_token": "old-access-token",
        "token_type": "Bearer",
        "expires_in": 3600
    }))
    .unwrap();
    StoredCredentials::new(
        "registered-client".into(),
        Some(token_response),
        vec![],
        None,
    )
    .with_issuer(issuer.map(str::to_owned))
}

struct TokenExchangeClient;

impl OAuthHttpClient for TokenExchangeClient {
    fn execute(&self, request: OAuthHttpRequest) -> OAuthHttpClientFuture<'_> {
        Box::pin(async move {
            if request.request.uri().path() != "/token" {
                return Err(Box::new(std::io::Error::other("unexpected OAuth request"))
                    as OAuthHttpClientError);
            }
            Ok(oauth2::http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(
                    br#"{"access_token":"session-access-token","token_type":"Bearer","expires_in":3600}"#.to_vec(),
                )
                .unwrap())
        })
    }
}

async fn manager_with_store<S: CredentialStore + 'static>(
    store: S,
    issuer: Option<&str>,
) -> AuthorizationManager {
    let mut manager = AuthorizationManager::new("https://resource.example.com/mcp")
        .await
        .unwrap();
    let mut metadata = serde_json::json!({
        "authorization_endpoint": "https://auth.example.com/authorize",
        "token_endpoint": "https://auth.example.com/token"
    });
    if let Some(issuer) = issuer {
        metadata["issuer"] = serde_json::json!(issuer);
    }
    manager.set_metadata(serde_json::from_value(metadata).unwrap());
    manager.set_credential_store(store);
    manager
}

#[tokio::test]
async fn issuerless_credentials_are_ignored_before_authorization() {
    let backing = InMemoryCredentialStore::new();
    backing.save(stored_credentials(None)).await.unwrap();
    let store = ProfileCredentialStore::Memory(backing.clone());
    let mut manager = manager_with_store(store, Some("https://auth.example.com")).await;

    assert!(!manager.initialize_from_store().await.unwrap());
}

#[tokio::test]
async fn token_written_after_empty_preload_is_not_accepted_without_current_issuer() {
    let backing = InMemoryCredentialStore::new();
    let session_store = AuthorizationSessionCredentialStore::with_initial_credentials(
        ProfileCredentialStore::Memory(backing.clone()),
        None,
        None,
    );
    // Simulate another runtime saving a token after this manager's empty read.
    backing
        .save(stored_credentials(Some("https://auth.example.com")))
        .await
        .unwrap();
    let mut manager = manager_with_store(session_store, None).await;

    assert!(!manager.initialize_from_store().await.unwrap());
    assert!(backing.load().await.unwrap().is_some());
}

#[tokio::test]
async fn credential_snapshot_changes_are_checked_against_current_issuer() {
    let backing = InMemoryCredentialStore::new();
    let store = AuthorizationSessionCredentialStore::with_initial_credentials(
        ProfileCredentialStore::Memory(backing.clone()),
        Some("https://auth.example.com".into()),
        None,
    );

    // The preliminary read saw no token; a concurrent runtime now stores a
    // token bound to another issuer before the next load can supply it.
    assert!(store.load().await.unwrap().is_none());
    backing
        .save(stored_credentials(Some("https://old-auth.example.com")))
        .await
        .unwrap();
    assert!(store.load().await.unwrap().is_none());
    assert_eq!(
        backing.load().await.unwrap().unwrap().issuer.as_deref(),
        Some("https://old-auth.example.com")
    );

    // A matching token saved after the same empty snapshot remains usable.
    let current = stored_credentials(Some("https://auth.example.com"));
    backing.save(current).await.unwrap();
    assert_eq!(
        store.load().await.unwrap().unwrap().issuer.as_deref(),
        Some("https://auth.example.com")
    );
}

#[tokio::test]
async fn changed_issuer_credentials_are_not_loaded_and_matching_issuer_keeps_them() {
    let changed = InMemoryCredentialStore::new();
    changed
        .save(stored_credentials(Some("https://old-auth.example.com")))
        .await
        .unwrap();
    let mut manager = manager_with_store(
        AuthorizationSessionCredentialStore::new(
            ProfileCredentialStore::Memory(changed.clone()),
            Some("https://auth.example.com".into()),
        ),
        Some("https://auth.example.com"),
    )
    .await;
    assert!(!manager.initialize_from_store().await.unwrap());
    assert_eq!(
        changed.load().await.unwrap().unwrap().issuer.as_deref(),
        Some("https://old-auth.example.com")
    );

    let matching = InMemoryCredentialStore::new();
    matching
        .save(stored_credentials(Some("https://auth.example.com")))
        .await
        .unwrap();
    let mut manager = manager_with_store(
        AuthorizationSessionCredentialStore::new(
            ProfileCredentialStore::Memory(matching.clone()),
            Some("https://auth.example.com".into()),
        ),
        Some("https://auth.example.com"),
    )
    .await;
    assert!(manager.initialize_from_store().await.unwrap());
    assert!(matching.load().await.unwrap().is_some());

    let fresh = InMemoryCredentialStore::new();
    let session_store = AuthorizationSessionCredentialStore::new(
        ProfileCredentialStore::Memory(fresh.clone()),
        Some("https://auth.example.com".into()),
    );
    session_store
        .save(stored_credentials(Some("https://auth.example.com")))
        .await
        .unwrap();
    assert!(fresh.load().await.unwrap().is_some());
}

#[tokio::test]
async fn profile_store_refuses_to_store_unbound_credentials_without_erasing_bound_data() {
    let backing = InMemoryCredentialStore::new();
    let bound = stored_credentials(Some("https://auth.example.com"));
    backing.save(bound).await.unwrap();
    let store = ProfileCredentialStore::Memory(backing.clone());

    let error = store.save(stored_credentials(None)).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("without an authorization-server issuer"),
        "{error}"
    );
    assert!(backing.load().await.unwrap().is_some());
}

#[tokio::test]
async fn missing_current_issuer_never_accepts_a_persisted_bound_token() {
    let issuerless = AuthorizationSessionCredentialStore::with_initial_credentials(
        ProfileCredentialStore::Memory(InMemoryCredentialStore::new()),
        None,
        Some(stored_credentials(None)),
    );
    assert!(issuerless.load().await.unwrap().is_none());

    let backing = InMemoryCredentialStore::new();
    backing
        .save(stored_credentials(Some("https://old-auth.example.com")))
        .await
        .unwrap();
    let persistent = ProfileCredentialStore::Memory(backing.clone());
    let session_store = AuthorizationSessionCredentialStore::new(persistent, None);
    let mut manager = manager_with_store(session_store, None).await;

    assert!(!manager.initialize_from_store().await.unwrap());
    assert!(backing.load().await.unwrap().is_some());
}

#[tokio::test]
async fn issuerless_fallback_callback_keeps_tokens_in_session_only() {
    let backing = InMemoryCredentialStore::new();
    let persistent = ProfileCredentialStore::Memory(backing.clone());
    let session_store = AuthorizationSessionCredentialStore::new(persistent.clone(), None);
    let mut manager = AuthorizationManager::new_with_oauth_http_client(
        "https://resource.example.com/mcp",
        Arc::new(TokenExchangeClient),
    )
    .await
    .unwrap();
    let metadata = serde_json::from_value(serde_json::json!({
        "authorization_endpoint": "https://auth.example.com/authorize",
        "token_endpoint": "https://auth.example.com/token"
    }))
    .unwrap();
    manager.set_metadata(metadata);
    manager.set_credential_store(session_store);

    let session = AuthorizationSession::new(
        manager,
        AuthorizationRequest::new("http://127.0.0.1/callback")
            .with_preregistered_client("test-client"),
    )
    .await
    .unwrap_or_else(|(_, error)| panic!("authorization session failed: {error}"));
    let csrf = Url::parse(&session.auth_url)
        .unwrap()
        .query_pairs()
        .find_map(|(key, value)| (key == "state").then(|| value.into_owned()))
        .unwrap();
    let mut state = OAuthState::Session(session);
    state
        .handle_callback("authorization-code", &csrf)
        .await
        .unwrap();

    let OAuthState::Authorized(manager) = state else {
        panic!("successful callback should authorize the manager");
    };
    assert_eq!(
        manager.get_access_token().await.unwrap(),
        "session-access-token"
    );
    assert!(backing.load().await.unwrap().is_none());

    drop(manager);
    let next_manager = AuthorizationSessionCredentialStore::new(persistent, None);
    assert!(next_manager.load().await.unwrap().is_none());
}

#[tokio::test]
async fn session_store_uses_volatile_fallback_when_issuer_is_unknown() {
    let backing = InMemoryCredentialStore::new();
    let persistent = ProfileCredentialStore::Memory(backing.clone());
    let bound_manager = AuthorizationSessionCredentialStore::new(
        persistent.clone(),
        Some("https://auth.example.com".into()),
    );
    assert!(bound_manager.save(stored_credentials(None)).await.is_err());
    assert!(backing.load().await.unwrap().is_none());

    let unknown_manager = AuthorizationSessionCredentialStore::new(persistent.clone(), None);
    unknown_manager
        .save(stored_credentials(Some("https://auth.example.com")))
        .await
        .unwrap();
    assert!(backing.load().await.unwrap().is_none());
    assert!(unknown_manager.load().await.unwrap().is_some());

    let next_manager = AuthorizationSessionCredentialStore::new(persistent, None);
    assert!(next_manager.load().await.unwrap().is_none());
}

#[tokio::test]
async fn session_store_refuses_to_persist_a_token_for_a_different_issuer() {
    let backing = InMemoryCredentialStore::new();
    let persistent = ProfileCredentialStore::Memory(backing.clone());
    let session_store = AuthorizationSessionCredentialStore::new(
        persistent,
        Some("https://current-auth.example.com".into()),
    );

    let error = session_store
        .save(stored_credentials(Some("https://other-auth.example.com")))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("mismatched authorization-server issuer")
    );
    assert!(backing.load().await.unwrap().is_none());
}
