//! The platform credential store shared by CLI and MCP authentication.

use std::sync::LazyLock;

/// An error returned by a platform credential store.
pub use keyring_core::Error;

static SET_DEFAULT_STORE: LazyLock<Result<(), Error>> = LazyLock::new(set_default_store);

/// An entry in qcg's platform credential store.
pub struct Entry(keyring_core::Entry);

impl Entry {
    /// Create an entry for a service and user in the platform credential store.
    pub fn new(service: &str, user: &str) -> Result<Self, Error> {
        if SET_DEFAULT_STORE.is_err() {
            return Err(Error::NoDefaultStore);
        }
        keyring_core::Entry::new(service, user).map(Self)
    }

    /// Retrieve the entry's binary secret.
    pub fn get_secret(&self) -> Result<Vec<u8>, Error> {
        self.0.get_secret()
    }

    /// Store a binary secret in the entry.
    pub fn set_secret(&self, secret: &[u8]) -> Result<(), Error> {
        self.0.set_secret(secret)
    }

    /// Retrieve the entry's UTF-8 password.
    pub fn get_password(&self) -> Result<String, Error> {
        self.0.get_password()
    }

    /// Store a UTF-8 password in the entry.
    pub fn set_password(&self, password: &str) -> Result<(), Error> {
        self.0.set_password(password)
    }

    /// Delete the entry's credential.
    pub fn delete_credential(&self) -> Result<(), Error> {
        self.0.delete_credential()
    }
}

fn set_default_store() -> Result<(), Error> {
    #[cfg(target_os = "macos")]
    let store = apple_native_keyring_store::keychain::Store::new()?;

    #[cfg(target_os = "windows")]
    let store = windows_native_keyring_store::Store::new()?;

    #[cfg(all(
        unix,
        not(any(target_os = "macos", target_os = "ios", target_os = "android"))
    ))]
    let store = zbus_secret_service_keyring_store::Store::new()?;

    #[cfg(all(any(unix, windows), not(any(target_os = "ios", target_os = "android"))))]
    {
        keyring_core::set_default_store(store);
        Ok(())
    }

    #[cfg(not(all(any(unix, windows), not(any(target_os = "ios", target_os = "android")))))]
    {
        Err(Error::Invalid(
            "platform".to_owned(),
            "must be macOS, Windows, or a non-iOS, non-Android *nix variant".to_owned(),
        ))
    }
}
