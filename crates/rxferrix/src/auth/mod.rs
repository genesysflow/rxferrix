//! Authentication: users, sessions, tokens, email codes, OAuth and admins (docs/CONTRACT.md §1.5, docs/PROTOCOL.md).
//!
//! - [`tables`]: the system tables (`_users`, `_credentials`, `_accounts`, `_sessions`, `_used_refresh_tokens`,
//!   `_verification_codes`, `_admins`, `_mfa_factors`).
//! - [`identity`]: [`Identity`] (who is calling) and [`Auth`] (`ctx.auth` in functions).
//! - [`tokens`]: the server secret, HS256 access tokens, opaque tokens and keyed hashes.
//! - [`config`]: [`AuthConfig`] and the OAuth presets [`GitHub`], [`Google`], [`Discord`], [`Apple`], [`Oidc`]
//!   (`apple`: the client secret JWT and ID token checks of Sign in with Apple).
//! - [`service`]: [`AuthService`], the auth state of an `App` (`app.auth()`), and the operations behind the
//!   endpoints. [`http`]: the `/api/auth/*` routes. [`oauth`]: the authorization code flow with PKCE.
//! - [`email`]: [`Mailer`] (SMTP, dev log, [`MemoryMailer`] for tests).
//! - [`mfa`]: two-factor authentication with an authenticator app ([`totp`]) and recovery codes, for users and
//!   admins alike: the `/api/auth/mfa/*` endpoints' operations and the second step of a sign-in.
//! - [`users`]: [`Users`] (`ctx.users` in mutations): deleting users and ending sessions from app code.
//!
//! The functions in this module are the client-facing system functions `_system/auth:me` and
//! `_system/auth:update_profile` (hand-written references in `@rxferrix/client`, since codegen skips system functions).

pub mod email;
pub mod jwt;
pub mod mfa;
pub mod revocation;
pub mod service;
pub mod tables;
pub mod totp;
pub mod users;

// Internal (`#[doc(hidden)]`, outside the semver contract); what apps use is re-exported below.
#[doc(hidden)]
pub mod config;
#[doc(hidden)]
pub mod http;
#[doc(hidden)]
pub mod identity;
#[doc(hidden)]
pub mod oauth;
#[doc(hidden)]
#[allow(rustdoc::private_intra_doc_links)] // internal docs: they link the private items they describe
pub mod rate_limit;
#[doc(hidden)]
pub mod tokens;

pub(crate) mod apple;
pub(crate) mod client;
pub(crate) mod effective;
pub(crate) mod external_cache;
pub(crate) mod hashing;
pub(crate) mod keyfile;
pub(crate) mod password;
pub(crate) mod secretbox;
pub(crate) mod session_cache;
pub(crate) mod store;

pub use config::{Apple, AuthConfig, Discord, GitHub, Google, OAuthProvider, Oidc, RateLimits, SmtpConfig};
pub use email::{DevLogMailer, Email, Mailer, MemoryMailer};
pub use http::Caller;
pub use identity::{Auth, FORBIDDEN, Identity, SignedIn, UNAUTHENTICATED};
pub use jwt::{JwtAlgorithm, JwtProvider};
pub use mfa::{MfaSetup, MfaStatus};
pub use revocation::{Revocations, SessionWatch};
pub use service::{
    AuthFailure, AuthService, AuthTokens, Authenticated, CodeProof, SignIn, SignInMethod, SignInOutcome, SignUpAttempt,
    SignUpMethod, SignUpResult,
};
pub use store::{ClientInfo, normalize_email};
pub use tables::{Account, Admin, MfaFactor, Session, User, VerificationCode};
pub use tokens::TokenError;
pub use users::{DeletedUser, Users};

use crate::prelude::*;

/// Startup work that needs the open database (called by `App::open`): apply the runtime settings from `_settings`
/// and start the audit log's retention sweep.
pub(crate) async fn start(app: &crate::App) -> Result<()> {
    app.auth().reload_settings(app).await?;
    crate::audit::spawn_retention(app);
    Ok(())
}

/// Warn when sign-in methods that send email have no mailer. `serve` calls it: offline commands (`migrate`,
/// `check`) send no email.
pub(crate) fn warn_without_mailer(app: &crate::App) {
    let auth = app.auth();
    let config = auth.config();
    if auth.current().mailer.is_none() && (config.password || config.magic_link) {
        tracing::warn!(
            "auth: no SMTP configured (--smtp-url / RXFERRIX_SMTP_URL, or the dashboard's settings); verification, reset \
             and magic-link emails can't be sent"
        );
    }
}

/// The signed-in user's document, or `null` when signed out (or signed in as an admin). Reactive: it reruns when
/// the identity or the user's profile changes. Contains no secrets (passwords live in `_credentials`).
#[query]
pub async fn me(ctx: &QueryCtx) -> Result<Option<Doc<User>>> {
    ctx.auth.user(&ctx.db).await
}

/// Update the signed-in user's display name and/or image URL. A missing argument leaves the field unchanged; an
/// empty string clears it.
#[mutation]
pub async fn update_profile(ctx: &MutationCtx, name: Option<String>, image: Option<String>) -> Result<()> {
    let id = ctx.auth.require_user()?;
    let Some(mut user) = ctx.db.get(id).await? else {
        return Err(UserError::new(UNAUTHENTICATED, "This account no longer exists").into());
    };
    if let Some(name) = name {
        let name = name.trim();
        if name.chars().count() > 200 {
            return Err(UserError::new("invalid_name", "Name must be at most 200 characters").into());
        }
        user.value.name = (!name.is_empty()).then(|| name.to_string());
    }
    if let Some(image) = image {
        let image = image.trim();
        if !image.is_empty() && !(image.starts_with("https://") || image.starts_with("http://")) {
            return Err(UserError::new("invalid_image", "Image must be an http(s) URL").into());
        }
        if image.len() > 2048 {
            return Err(UserError::new("invalid_image", "Image URL is too long").into());
        }
        user.value.image = (!image.is_empty()).then(|| image.to_string());
    }
    ctx.db.replace(id, user.value).await
}
