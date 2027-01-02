//! An HTTP client that is built when it is first used.

use std::sync::{Arc, OnceLock};

/// Settings of a [`reqwest::Client`], and the client once something has asked for it. Cloning shares it.
///
/// Building one reads and parses the system's CA certificates, which takes some 5 ms and 100 KiB. Most servers never
/// send a request to an identity provider, and no organization does (its users sign in at the main app), but each of them
/// has an `AuthService` of its own: with two clients built for it, those were 40% of the time its database took to open.
#[derive(Clone)]
pub(crate) struct LazyClient(Arc<Inner>);

struct Inner {
    settings: fn() -> reqwest::ClientBuilder,
    client: OnceLock<reqwest::Client>,
}

impl LazyClient {
    pub(crate) fn new(settings: fn() -> reqwest::ClientBuilder) -> LazyClient {
        LazyClient(Arc::new(Inner { settings, client: OnceLock::new() }))
    }

    pub(crate) fn get(&self) -> &reqwest::Client {
        self.0.client.get_or_init(|| (self.0.settings)().build().expect("building the HTTP client"))
    }

    #[cfg(test)]
    fn is_built(&self) -> bool {
        self.0.client.get().is_some()
    }
}

#[cfg(test)]
mod tests {
    use crate::auth::AuthConfig;
    use crate::auth::jwt::JwtProvider;
    use crate::auth::service::AuthService;

    /// What a server and its organizations pay for: nothing without providers, and one client of each kind with them.
    #[test]
    fn clients_are_built_when_needed_and_shared_with_organizations() {
        let dir = tempfile::tempdir().unwrap();
        let open = |config: AuthConfig| {
            let main = AuthService::new(dir.path(), config.clone(), false).unwrap();
            let org = main.for_org("org", config, false).unwrap();
            (main, org)
        };
        let (main, org) = open(AuthConfig::password());
        for http in [&main.jwt.http, &main.oauth.http, &org.jwt.http, &org.oauth.http] {
            assert!(!http.is_built());
        }
        // First needed by the organization: the main app has it too.
        org.oauth.http.get();
        assert!(main.oauth.http.is_built() && !main.jwt.http.is_built());

        let mut config = AuthConfig::password();
        config.jwt = vec![JwtProvider::new("https://issuer.example").audience("app")];
        config.oauth = vec![crate::auth::config::GitHub::new("id", "secret")];
        let (main, org) = open(config);
        assert!(main.jwt.http.is_built() && main.oauth.http.is_built());
        for (main, org) in [(&main.jwt.http, &org.jwt.http), (&main.oauth.http, &org.oauth.http)] {
            assert!(std::sync::Arc::ptr_eq(&main.0, &org.0));
        }
    }
}
