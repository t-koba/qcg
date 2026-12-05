use super::*;
use rmcp::transport::auth::{AuthorizationManager, OAuthTokenResponse};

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
        Some(1),
    )
    .with_issuer(issuer.map(str::to_owned))
}

async fn manager_with_store(store: ProfileCredentialStore, issuer: &str) -> AuthorizationManager {
    let mut manager = AuthorizationManager::new("https://resource.example.com/mcp")
        .await
        .unwrap();
    manager.set_metadata(
        serde_json::from_value(serde_json::json!({
            "authorization_endpoint": "https://auth.example.com/authorize",
            "token_endpoint": "https://auth.example.com/token",
            "issuer": issuer
        }))
        .unwrap(),
    );
    manager.set_credential_store(store);
    manager
}

#[tokio::test]
async fn issuerless_credentials_are_ignored_before_authorization() {
    let backing = InMemoryCredentialStore::new();
    backing.save(stored_credentials(None)).await.unwrap();
    let store = ProfileCredentialStore::Memory(backing.clone());
    let mut manager = manager_with_store(store, "https://auth.example.com").await;

    assert!(!manager.initialize_from_store().await.unwrap());
}

#[tokio::test]
async fn changed_issuer_clears_credentials_and_matching_issuer_keeps_them() {
    let changed = InMemoryCredentialStore::new();
    changed
        .save(stored_credentials(Some("https://old-auth.example.com")))
        .await
        .unwrap();
    let mut manager = manager_with_store(
        ProfileCredentialStore::Memory(changed.clone()),
        "https://auth.example.com",
    )
    .await;
    assert!(!manager.initialize_from_store().await.unwrap());
    assert!(changed.load().await.unwrap().is_none());

    let matching = InMemoryCredentialStore::new();
    matching
        .save(stored_credentials(Some("https://auth.example.com")))
        .await
        .unwrap();
    let mut manager = manager_with_store(
        ProfileCredentialStore::Memory(matching.clone()),
        "https://auth.example.com",
    )
    .await;
    assert!(manager.initialize_from_store().await.unwrap());
    assert!(matching.load().await.unwrap().is_some());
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
