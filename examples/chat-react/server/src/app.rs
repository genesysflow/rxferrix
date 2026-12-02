//! The app's configuration: what `main` serves and what each `#[rxferrix::test]` gets.

use rxferrix::RxFerrix;
use rxferrix::auth::{AuthConfig, GitHub};

use crate::{dev, typing};

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    let app_url = std::env::var("CHAT_APP_URL").unwrap_or_else(|_| "http://localhost:5180".into());
    let auth = AuthConfig::password()
        .magic_link()
        // Only when RXFERRIX_AUTH_GITHUB_CLIENT_ID / _SECRET are set (skipped with a warning otherwise).
        .oauth(GitHub::from_env())
        .redirect_url(app_url)
        // In --dev without SMTP: emails are logged and kept for `dev:last_code` (the e2e test reads codes there).
        .dev_mailer(dev::inbox());
    let mut app = RxFerrix::new().auth(auth).schedule(|s| {
        // Every hour, on the hour (UTC): sweep typing rows whose expiry job didn't delete them.
        s.mutation::<typing::prune>().named("prune-typing").hourly();
    });
    // CHAT_WEB_DIR=examples/chat-react/web/dist: serve the built app too, so app, API and dashboard share one origin
    // (instead of Vite proxying /api in development).
    if let Some(dir) = std::env::var_os("CHAT_WEB_DIR").filter(|d| !d.is_empty()) {
        app = app.static_dir(dir);
    }
    app
}
