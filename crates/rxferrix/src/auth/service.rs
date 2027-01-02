//! [`AuthService`]: the auth state an [`App`] carries (keys, config, mailer, rate limiter, OAuth flows, the admin
//! setup token), and the operations behind the HTTP endpoints, the sync worker and the CLI.

use std::net::IpAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use super::config::{AuthConfig, OAuthProvider};
use super::effective::Effective;
use super::email::{Mailer, Purpose, auth_email};
use super::hashing::{For, Hashing};
use super::identity::Identity;
use super::jwt::JwtVerifier;
use super::oauth::OAuthFlows;
use super::password;
use super::rate_limit::{RateLimiter, Rule};
use super::revocation::{Revocations, SessionWatch};
use super::session_cache::SessionCache;
use super::store::{self, ClientInfo, Principal, RefreshOutcome};
use super::tables::{Admin, Session, User};
use super::tokens::{AccessClaims, Keys, TokenError, ct_eq, random_token};
use crate::UserError;
use crate::id::Id;
use crate::ops::follow::Role;
use crate::runtime::{Api, App};
use crate::settings::model::StoredSettings;
use crate::settings::rate_limits::TokenCaller;

/// On a follower: how long a session that isn't known here is waited for, with a token no older than this many
/// seconds.
const SESSION_ARRIVES: Duration = Duration::from_secs(3);
const NEW_TOKEN_S: u64 = 60;

/// Tokens returned by every successful sign-in and refresh.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthTokens {
    pub access_token: String,
    pub refresh_token: String,
    /// Seconds until the access token expires.
    pub expires_in: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admin_id: Option<String>,
    /// A device token ([`super::tokens::DeviceClaims`]), on sessions a sign-in started: sent back with the next
    /// password sign-in to the same account, it is counted on a budget of its own rather than the account's, so
    /// guesses from elsewhere can't keep this client out ([`AuthService::sign_in_from`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_token: Option<String>,
}

/// A successful user sign-in, as [`super::AuthConfig::on_sign_in`] sees it.
#[derive(Debug, Clone)]
pub struct SignIn {
    pub user: Id<User>,
    /// The session it started.
    pub session: Id<Session>,
    pub method: SignInMethod,
    /// User agent and IP address of the client.
    pub client: ClientInfo,
}

/// How a user signed in.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SignInMethod {
    Password,
    /// A sign-up that signed the new user in.
    SignUp,
    /// Setting a new password with a reset code signs the user in.
    PasswordReset,
    /// A magic link or a one-time code.
    MagicLink,
    /// The OAuth provider's id (`google`, `github`, ...).
    OAuth(String),
}

impl std::fmt::Display for SignInMethod {
    /// `password`, `sign_up`, `password_reset`, `magic_link`, `oauth:<provider>`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SignInMethod::Password => f.write_str("password"),
            SignInMethod::SignUp => f.write_str("sign_up"),
            SignInMethod::PasswordReset => f.write_str("password_reset"),
            SignInMethod::MagicLink => f.write_str("magic_link"),
            SignInMethod::OAuth(provider) => write!(f, "oauth:{provider}"),
        }
    }
}

impl SignInMethod {
    /// The inverse of `Display` (for the method carried by a second-factor token).
    pub(crate) fn parse(s: &str) -> Option<SignInMethod> {
        Some(match s {
            "password" => SignInMethod::Password,
            "sign_up" => SignInMethod::SignUp,
            "password_reset" => SignInMethod::PasswordReset,
            "magic_link" => SignInMethod::MagicLink,
            _ => SignInMethod::OAuth(s.strip_prefix("oauth:")?.to_string()),
        })
    }
}

/// A sign-up about to create an account, as [`super::AuthConfig::before_sign_up`] sees it.
#[derive(Debug, Clone)]
pub struct SignUpAttempt {
    /// The address the new account gets (normalized). `None` for an OAuth sign-up whose provider shared no verified
    /// address (the account gets none).
    pub email: Option<String>,
    /// Whether the address is proven: by the magic link or code, or by the OAuth provider. A password sign-up's isn't
    /// (yet).
    pub email_verified: bool,
    pub method: SignUpMethod,
    /// The app URL this sign-up returns to: the `redirectTo` the client passed (to `signUp`, `requestMagicLink`, or the
    /// OAuth start), which passed the redirect allowlist, else the default (first allowed) one; `None` without either.
    /// Comes from the client: it proves nothing by itself, but a secret in it (an invite token) does.
    pub redirect_to: Option<String>,
    /// The name given at password sign-up, or the OAuth provider's.
    pub name: Option<String>,
    /// User agent and IP address of the client.
    pub client: ClientInfo,
}

/// How a user signs up.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SignUpMethod {
    Password,
    /// A magic link or a one-time code to an address without an account.
    MagicLink,
    /// The OAuth provider's id (`google`, `github`, ...).
    OAuth(String),
}

impl std::fmt::Display for SignUpMethod {
    /// `password`, `magic_link`, `oauth:<provider>`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SignUpMethod::Password => f.write_str("password"),
            SignUpMethod::MagicLink => f.write_str("magic_link"),
            SignUpMethod::OAuth(provider) => write!(f, "oauth:{provider}"),
        }
    }
}

/// How a sign-in ended: with a session, or, for an account with two-factor authentication, with a short-lived
/// token to present together with a code (`POST /api/auth/mfa/verify`), which then starts the session.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum SignInOutcome {
    Tokens(AuthTokens),
    #[serde(rename_all = "camelCase")]
    MfaRequired {
        /// Always `true` (so clients can tell the two apart).
        mfa_required: bool,
        mfa_token: String,
        /// The factors that can complete it (`"totp"`; a recovery code is accepted wherever a code is).
        methods: Vec<&'static str>,
    },
}

impl SignInOutcome {
    /// The tokens, if the sign-in started a session (tests and callers that don't support a second factor).
    pub fn tokens(self) -> Option<AuthTokens> {
        match self {
            SignInOutcome::Tokens(t) => Some(t),
            SignInOutcome::MfaRequired { .. } => None,
        }
    }
}

/// An access token that passed validation.
#[derive(Debug, Clone)]
pub struct Authenticated {
    pub identity: Identity,
    /// When the access token expires.
    pub expires_at: SystemTime,
}

/// A failed auth operation: an HTTP status plus a `UserError` code and message for the client.
#[derive(Debug, Clone)]
pub struct AuthFailure {
    pub status: u16,
    pub error: UserError,
    pub retry_after: Option<Duration>,
}

impl AuthFailure {
    pub fn new(status: u16, code: &str, message: impl Into<String>) -> Self {
        AuthFailure { status, error: UserError::new(code, message), retry_after: None }
    }

    pub fn bad_request(e: UserError) -> Self {
        AuthFailure { status: 400, error: e, retry_after: None }
    }

    pub fn not_found(what: &str) -> Self {
        AuthFailure::new(404, "not_enabled", format!("{what} is not enabled on this server"))
    }

    fn invalid_credentials() -> Self {
        AuthFailure::new(401, "invalid_credentials", "Invalid email or password")
    }

    fn invalid_code() -> Self {
        AuthFailure::new(400, "invalid_code", "The code or link is invalid or has expired")
    }
}

impl From<anyhow::Error> for AuthFailure {
    fn from(e: anyhow::Error) -> Self {
        if let Some(u) = e.downcast_ref::<UserError>() {
            return AuthFailure::bad_request(u.clone());
        }
        tracing::error!("auth: internal error: {e:#}");
        AuthFailure::new(500, "server_error", "Server Error")
    }
}

impl From<UserError> for AuthFailure {
    fn from(e: UserError) -> Self {
        AuthFailure::bad_request(e)
    }
}

pub type AuthResult<T> = Result<T, AuthFailure>;

/// Endpoint groups for rate limiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Limit {
    /// Credential checks, per client IP.
    Credentials,
    Email,
    Refresh,
    /// Password checks per user account (keyed by the email), so a distributed attacker gets no steady guess rate
    /// against one account either. Three times the `Credentials` burst and twice its rate: one address runs out of
    /// its own budget before it can keep an account locked.
    Account,
    /// The same, per administrator account: a budget of its own, so guesses at a user account with the same email
    /// don't lock the administrator out.
    AdminAccount,
    /// Password sign-ins from a client that shows a device token of the account (a sign-in to it succeeded there
    /// before), keyed by account and device, with the `Credentials` budget, instead of the account's: guesses from
    /// any number of addresses spend the account's budget, not this one, so they can't keep the owner's own devices
    /// out. A device that never signed in still meets the account's budget.
    Device,
    /// Confirmations of the current password by a signed-in account (changing the password, starting a second-factor
    /// setup), keyed by the account's id, with the `Account` budget. Without it, a stolen access token used from many
    /// addresses would guess the password with no limit but each address's. A budget apart from sign-in's, so that
    /// a token holder can't spend the owner's sign-in budget either.
    PasswordConfirm,
}

/// Auth state of an [`App`]. Get it with `app.auth()`.
pub struct AuthService {
    pub(crate) config: AuthConfig,
    pub(crate) keys: Keys,
    dev: bool,
    /// The mailer configured in code or on the command line (wins over SMTP from `_settings`).
    pub(crate) config_mailer: Option<Arc<dyn Mailer>>,
    /// `config` merged with `_settings`; swapped when the settings change.
    effective: RwLock<Arc<Effective>>,
    /// Every password hashed or checked, within a memory budget.
    pub(crate) hashing: Hashing,
    limiter: RateLimiter,
    /// Buckets of the `rateLimits` setting's rules, by (rule, client IP) (`crate::settings::rate_limits`).
    pub(crate) request_limiter: RateLimiter<(u64, IpAddr)>,
    /// Whether the effective configuration has path / function rate limit rules: read on every request, so a server
    /// without rules pays one atomic load instead of a lock and a reference count.
    path_limits_on: AtomicBool,
    function_limits_on: AtomicBool,
    pub(crate) oauth: OAuthFlows,
    pub(crate) jwt: JwtVerifier,
    setup_token_hash: Mutex<Option<String>>,
    revocations: Arc<Revocations>,
    /// Sessions recently found active, so most calls with an access token skip reading theirs.
    sessions: SessionCache,
    /// External JWTs recently verified, and their users.
    external: super::external_cache::ExternalCache,
}

/// How long a device token ([`AuthTokens::device_token`]) is good for; every sign-in gives a fresh one.
pub const DEVICE_TOKEN_TTL: Duration = Duration::from_secs(180 * 24 * 3600);

/// The longest an impersonation session may last.
pub const MAX_IMPERSONATION_TTL: Duration = Duration::from_secs(3600);
/// The default lifetime of an impersonation session.
pub const DEFAULT_IMPERSONATION_TTL: Duration = Duration::from_secs(15 * 60);

/// What a pending reset password is sealed for: one user, and nothing else sealed with the settings key.
fn pending_password_aad(user: Id<User>) -> String {
    format!("mfa-reset-password:{user}")
}

pub(crate) fn now_ms() -> f64 {
    crate::db::wall_clock_ms()
}

pub(crate) fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

impl AuthService {
    /// Which keys this server goes by.
    pub(crate) fn key_ids(&self) -> &super::keyfile::KeyIds {
        self.keys.ids()
    }

    /// Load the server secret from `dir` and set up mail, OAuth and limits from `config`.
    pub fn new(dir: &Path, config: AuthConfig, dev: bool) -> crate::Result<AuthService> {
        let keys = Keys::load_or_create(dir)?;
        let jwt = JwtVerifier::new(&config.jwt)?;
        let oauth = OAuthFlows::new(keys.oauth_box());
        if config.oauth.iter().any(|p| p.is_configured()) {
            // Now rather than when the first user signs in.
            oauth.http.get();
        }
        let mailer = super::effective::config_mailer(&config)?;
        Self::with_parts(keys, config, dev, jwt, oauth, mailer)
    }

    /// [`AuthService::new`] for the org whose directory is `dir`: it has no secret of its own ([`Keys::of_org`]), and
    /// shares this one's HTTP clients and mailer (`config` is this one's, but for the URL).
    pub(crate) fn for_org(&self, dir: &str, config: AuthConfig, dev: bool) -> crate::Result<AuthService> {
        let keys = self.keys.of_org(dir);
        let jwt = JwtVerifier::with_client(&config.jwt, self.jwt.http.clone())?;
        let oauth = OAuthFlows::with_client(keys.oauth_box(), self.oauth.http.clone());
        Self::with_parts(keys, config, dev, jwt, oauth, self.config_mailer.clone())
    }

    fn with_parts(
        keys: Keys,
        config: AuthConfig,
        dev: bool,
        jwt: JwtVerifier,
        oauth: OAuthFlows,
        config_mailer: Option<Arc<dyn Mailer>>,
    ) -> crate::Result<AuthService> {
        for p in config.oauth.iter().filter(|p| !p.is_configured()) {
            tracing::warn!("auth: OAuth provider `{}` has no client id/secret configured; it is disabled", p.id);
        }
        for p in &config.oauth {
            if let Some(problem) = p.problem() {
                tracing::error!("auth: OAuth provider `{}` can't sign anyone in: {problem}", p.id);
            }
        }
        // Settings are loaded once the database is open (`start`); until then the configuration alone applies.
        let effective = Effective::build(&config, dev, config_mailer.clone(), &StoredSettings::default(), 0)?;
        effective.proxy.warn_if_open();
        let hashing = Hashing::new(config.password_hash_memory, config.rate_limits.is_some());
        Ok(AuthService {
            config,
            keys,
            dev,
            config_mailer,
            effective: RwLock::new(Arc::new(effective)),
            hashing,
            limiter: RateLimiter::default(),
            request_limiter: RateLimiter::default(),
            path_limits_on: AtomicBool::new(false),
            function_limits_on: AtomicBool::new(false),
            oauth,
            jwt,
            setup_token_hash: Mutex::new(None),
            revocations: Arc::default(),
            sessions: SessionCache::default(),
            external: Default::default(),
        })
    }

    /// The configuration given in code and on the command line (without `_settings`; the merged result is `current()`).
    pub fn config(&self) -> &AuthConfig {
        &self.config
    }

    /// The configuration in effect: [`AuthService::config`] merged with the runtime settings in `_settings`.
    pub(crate) fn current(&self) -> Arc<Effective> {
        self.effective.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Re-read `_settings` and swap in the resulting configuration (a newer one is never replaced by an older one).
    pub(crate) async fn reload_settings(&self, app: &App) -> crate::Result<()> {
        let snapshot = app.db().snapshot().await?;
        let ts = snapshot.ts;
        let stored = StoredSettings::load(&app.db_at(snapshot), self.keys.secret_box()).await?;
        let next = match Effective::build(&self.config, self.dev, self.config_mailer.clone(), &stored, ts) {
            Ok(e) => e,
            Err(e) => {
                tracing::error!("settings: the stored settings can't be applied; keeping the previous ones: {e:#}");
                return Ok(());
            }
        };
        let mut current = self.effective.write().unwrap_or_else(|e| e.into_inner());
        if next.ts >= current.ts {
            // Warned when it starts (`new`) and whenever a change opens it, not on every reload.
            if !current.proxy.trusts_any_peer() {
                next.proxy.warn_if_open();
            }
            self.path_limits_on.store(next.rate_limits.has_paths(), Ordering::Relaxed);
            self.function_limits_on.store(next.rate_limits.has_functions(), Ordering::Relaxed);
            *current = Arc::new(next);
        }
        Ok(())
    }

    /// Whether any path rate limit rule is in effect.
    pub(crate) fn path_limits_on(&self) -> bool {
        self.path_limits_on.load(Ordering::Relaxed)
    }

    /// Whether any function rate limit rule is in effect.
    pub(crate) fn function_limits_on(&self) -> bool {
        self.function_limits_on.load(Ordering::Relaxed)
    }

    /// Who `token` says the caller is, as far as its signature and expiry tell (no session lookup for RxFerrix's own
    /// tokens): how path rate limit rules tell signed-in users from guests on every request without a database read.
    pub(crate) async fn token_caller(&self, app: &App, token: &str) -> TokenCaller {
        if !self.jwt.is_empty() && super::tokens::header_alg(token).is_some_and(|alg| alg != "HS256") {
            return match self.authenticate(app, token).await {
                Ok(a) if a.identity.admin_id.is_some() => TokenCaller::Admin,
                Ok(_) => TokenCaller::User,
                Err(_) => TokenCaller::Guest,
            };
        }
        match self.keys.verify(token, now_s()) {
            Ok(claims) if claims.adm && app.options().api == Api::Full => TokenCaller::Admin,
            // Refused by `authenticate`: no exemption from the limits either.
            Ok(claims) if claims.adm => TokenCaller::Guest,
            Ok(_) => TokenCaller::User,
            Err(_) => TokenCaller::Guest,
        }
    }

    /// The OAuth provider `id`, if enabled (in code or in `_settings`).
    pub(crate) fn oauth_provider(&self, id: &str) -> Option<OAuthProvider> {
        self.current().oauth.get(id).cloned()
    }

    /// The ids of the enabled OAuth providers.
    pub fn oauth_provider_ids(&self) -> Vec<String> {
        self.current().oauth.keys().cloned().collect()
    }

    /// Whether sign-ups are allowed (configuration, then `_settings`).
    pub fn signups_allowed(&self) -> bool {
        self.current().signups
    }

    /// Whether a browser origin may call the API (CORS); every origin unless `_settings` restricts them.
    pub fn cors_allows(&self, origin: &str) -> bool {
        match &self.current().cors_origins {
            None => true,
            Some(list) => list.iter().any(|o| o == origin),
        }
    }

    /// Whether sign-ups go through a check ([`AuthConfig::before_sign_up`], or an allowlist) before an account is
    /// created.
    fn sign_ups_checked(&self) -> bool {
        self.config.before_sign_up.is_some() || self.config.has_signup_allowlist()
    }

    /// The allowlists, then the `before_sign_up` hook: may `attempt` create an account?
    async fn check_sign_up(&self, app: &App, attempt: SignUpAttempt) -> AuthResult<()> {
        let proven = attempt.email_verified || attempt.method == SignUpMethod::Password;
        if !self.config.allowlist_admits(attempt.email.as_deref().filter(|_| proven)) {
            return Err(AuthFailure::new(403, "signup_not_allowed", "This email address can't be used to sign up"));
        }
        let Some(hook) = &self.config.before_sign_up else { return Ok(()) };
        hook(app.clone(), attempt).await.map_err(|e| match e.downcast::<UserError>() {
            Ok(refusal) => AuthFailure { status: 403, error: refusal, retry_after: None },
            Err(e) => AuthFailure::from(e.context("the before_sign_up hook failed")),
        })
    }

    /// Whether signing in as `email` would create an account (none has the address), for the magic link and code.
    async fn new_email(&self, app: &App, email: &str) -> AuthResult<bool> {
        let email = email.to_string();
        Ok(app.read(|db| async move { store::user_by_email(&db, &email).await }).await?.is_none())
    }

    fn access_ttl_s(&self) -> u64 {
        self.current().access_token_ttl.as_secs().max(1)
    }

    fn session_ttl_ms(&self) -> f64 {
        self.current().session_ttl.as_secs_f64() * 1000.0
    }

    /// Take a rate-limit token for `(group, key)`.
    pub(crate) fn limit(&self, group: Limit, key: &str) -> AuthResult<()> {
        let Some(limits) = self.config.rate_limits else { return Ok(()) };
        let (name, rule) = match group {
            Limit::Credentials => {
                ("credentials", Rule { burst: limits.credential_burst, per_minute: limits.credential_per_minute })
            }
            Limit::Email => ("email", Rule { burst: limits.email_burst, per_minute: limits.email_per_minute }),
            Limit::Refresh => ("refresh", Rule { burst: limits.refresh_burst, per_minute: limits.refresh_per_minute }),
            Limit::Device => {
                ("device", Rule { burst: limits.credential_burst, per_minute: limits.credential_per_minute })
            }
            Limit::Account | Limit::AdminAccount | Limit::PasswordConfirm => {
                let name = match group {
                    Limit::Account => "account",
                    Limit::AdminAccount => "admin_account",
                    _ => "password_confirm",
                };
                let rule = Rule {
                    burst: limits.credential_burst.saturating_mul(3),
                    per_minute: limits.credential_per_minute.saturating_mul(2),
                };
                (name, rule)
            }
        };
        self.limiter.check(name, key, rule).map_err(|retry| AuthFailure {
            status: 429,
            error: UserError::new("rate_limited", "Too many requests; try again later"),
            retry_after: Some(retry),
        })
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Access tokens

    /// Validate an access token: signature, expiry, and that its session is still active (so sign-out and
    /// revocation take effect for every new connection and request immediately).
    pub async fn authenticate(&self, app: &App, token: &str) -> Result<Authenticated, TokenError> {
        self.authenticate_inner(app, token, false).await.map(|(a, _)| a)
    }

    /// [`AuthService::authenticate`] for long-lived connections: also returns a [`SessionWatch`] that fires as soon
    /// as the token's session ends (sign-out, revocation, user deletion, ...; see [`super::revocation`]). The watch is
    /// registered before the session check, so no revocation can slip in between.
    pub async fn authenticate_watched(
        &self,
        app: &App,
        token: &str,
    ) -> Result<(Authenticated, Option<SessionWatch>), TokenError> {
        self.authenticate_inner(app, token, true).await
    }

    /// The registry of connections watching their sessions (live revocation).
    pub fn revocations(&self) -> &Arc<Revocations> {
        &self.revocations
    }

    async fn authenticate_inner(
        &self,
        app: &App,
        token: &str,
        watch: bool,
    ) -> Result<(Authenticated, Option<SessionWatch>), TokenError> {
        if !self.jwt.is_empty() && super::tokens::header_alg(token).is_some_and(|alg| alg != "HS256") {
            return self.authenticate_external(app, token, watch).await;
        }
        let claims = self.keys.verify(token, now_s())?;
        // Signed in before the app was set up without administrators (`Api::WithoutAdmin`).
        if claims.adm && app.options().api != Api::Full {
            return Err(TokenError::SessionEnded);
        }
        let session: Id<Session> = claims.sid.parse().map_err(|_| TokenError::Malformed)?;
        let (principal, identity) = if claims.adm {
            let admin: Id<Admin> = claims.sub.parse().map_err(|_| TokenError::Malformed)?;
            (Principal::Admin(admin), Identity::admin(admin, Some(session)))
        } else {
            let user: Id<User> = claims.sub.parse().map_err(|_| TokenError::Malformed)?;
            (Principal::User(user), Identity::user(user, Some(session)))
        };
        let watch = watch.then(|| self.revocations.watch(app, session.to_string()));
        let authenticated = Authenticated { identity, expires_at: UNIX_EPOCH + Duration::from_secs(claims.exp) };
        let log = app.db().write_log();
        let by_id = match app.db().catalog().table(<Session as crate::Table>::NAME) {
            Ok(table) => table.by_id().id,
            Err(e) => {
                tracing::error!("auth: session lookup failed: {e:#}");
                return Err(TokenError::Unavailable);
            }
        };
        let now = now_ms();
        if self.sessions.is_active(log, by_id, session.as_bytes(), principal, now) {
            return Ok((authenticated, watch));
        }
        // Read before the session: the snapshot has every commit up to it (see `session_cache`).
        let mut read_from = log.latest();
        let mut found = store::session_active(app, session, principal, now).await;
        if app.options().role == Role::Follower && now_s().saturating_sub(claims.iat) < NEW_TOKEN_S {
            // Another server started it a moment ago, and its commit isn't here yet.
            let mut commits = log.subscribe();
            commits.mark_changed();
            let deadline = tokio::time::Instant::now() + SESSION_ARRIVES;
            while matches!(found, Ok(None))
                && let Ok(Ok(())) = tokio::time::timeout_at(deadline, commits.changed()).await
            {
                read_from = log.latest();
                found = store::session_active(app, session, principal, now).await;
            }
        }
        match found {
            Ok(Some(expires_at)) => {
                self.sessions.insert(log, by_id, *session.as_bytes(), principal, expires_at, read_from);
                Ok((authenticated, watch))
            }
            Ok(None) => Err(TokenError::SessionEnded),
            // (Not that it has ended: the client would give up the session.)
            Err(e) => {
                match e.is::<crate::error::Unconfirmed>() {
                    true => tracing::debug!("auth: session lookup: {e:#}"),
                    false => tracing::error!("auth: session lookup failed: {e:#}"),
                }
                Err(TokenError::Unavailable)
            }
        }
    }

    /// An external JWT (`super::jwt`): verify it, find or provision its user, and (for connections) watch the user
    /// document, since such tokens have no `_sessions` row: deleting the user ends their connections at once.
    async fn authenticate_external(
        &self,
        app: &App,
        token: &str,
        watch: bool,
    ) -> Result<(Authenticated, Option<SessionWatch>), TokenError> {
        use super::external_cache::{Verified, token_key};
        let failed = |e: crate::Error| {
            tracing::error!("auth: provisioning the user of an external token failed: {e:#}");
            // Refused, or it just didn't work.
            match e.downcast_ref::<crate::UserError>() {
                Some(refused) if refused.code != "primary_unavailable" => TokenError::SessionEnded,
                _ => TokenError::Unavailable,
            }
        };
        let (now, log) = (now_s(), app.db().write_log());
        let by_id = |table: &str| app.db().catalog().table(table).map(|t| t.by_id().id);
        let watched = [by_id(<User as crate::Table>::NAME), by_id(<super::tables::Account as crate::Table>::NAME)];
        let [Ok(users), Ok(accounts)] = watched else { return Err(failed(anyhow::anyhow!("no _users or _accounts"))) };
        let watched = [users, accounts];
        let key = token_key(token);
        let (user, expires_at) = match self.external.get(log, watched, &key, now) {
            Some(v) if self.jwt.key_generation(&v.claims.issuer).await == Some(v.generation) => {
                (v.user, v.claims.expires_at)
            }
            _ => {
                let (claims, generation) = self.jwt.verify_keyed(token, now).await?;
                // Read before the user: the snapshot has every commit up to it (see `external_cache`).
                let mut read_from = log.latest();
                let mut found = store::find_external_user(app, &claims).await.map_err(failed)?;
                if found.is_none()
                    && let Some(primary) = app.primary().get()
                {
                    primary.first_sign_in(app, token).await.map_err(failed)?;
                    read_from = log.latest();
                    found = store::find_external_user(app, &claims).await.map_err(failed)?;
                }
                let (user, account) = match found {
                    Some(found) => found,
                    None => store::create_external_user(app, &claims).await.map_err(failed)?,
                };
                let expires_at = claims.expires_at;
                let verified = Verified { claims, generation, user, account: *account.as_bytes() };
                self.external.insert(log, watched, key, verified, read_from);
                (user, expires_at)
            }
        };
        let identity = Identity::user(user, None);
        let authenticated = Authenticated { identity, expires_at: UNIX_EPOCH + Duration::from_secs(expires_at) };
        if !watch {
            return Ok((authenticated, None));
        }
        // Registered before this existence check, like sessions (see `super::revocation`).
        let w = self.revocations.watch(app, user.to_string());
        match store::exists(app, user.to_string()).await {
            Ok(true) => Ok((authenticated, Some(w))),
            Ok(false) => Err(TokenError::SessionEnded),
            Err(e) => Err(failed(e)),
        }
    }

    /// Sign tokens for a session. The access token never outlives the session (`session_expires_at`, ms).
    fn issue(
        &self,
        session: Id<Session>,
        principal: Principal,
        refresh: String,
        session_expires_at: f64,
        impersonated: bool,
    ) -> AuthTokens {
        let left_s = ((session_expires_at - now_ms()) / 1000.0).ceil().max(1.0) as u64;
        let ttl = self.access_ttl_s().min(left_s);
        let (sub, adm, user_id, admin_id) = match principal {
            Principal::User(u) => (u.to_string(), false, Some(u.to_string()), None),
            Principal::Admin(a) => (a.to_string(), true, None, Some(a.to_string())),
        };
        let mut claims = AccessClaims::new(sub, session.to_string(), adm, now_s(), ttl);
        claims.imp = impersonated;
        let access_token = self.keys.sign(&claims);
        AuthTokens { access_token, refresh_token: refresh, expires_in: ttl, user_id, admin_id, device_token: None }
    }

    /// Start a session. A user sign-in (`method`) then runs the `on_sign_in` hook. `password_hash`: the hash a
    /// password sign-in was just checked against; the session is refused if it changed meanwhile, or if the principal
    /// is gone (`store::create_session`).
    pub(super) async fn start_session(
        &self,
        app: &App,
        principal: Principal,
        client: ClientInfo,
        method: Option<SignInMethod>,
        password_hash: Option<String>,
    ) -> AuthResult<AuthTokens> {
        let (now, ttl) = (now_ms(), self.session_ttl_ms());
        let created =
            store::create_session(app, &self.keys, principal, client.clone(), now, ttl, password_hash).await?;
        // Deleted, or the password was reset, while this sign-in was being checked: as if the check had failed.
        let Some((session, refresh)) = created else { return Err(AuthFailure::invalid_credentials()) };
        let mut tokens = self.issue(session, principal, refresh, now + ttl, false);
        // A sign-in (not `sign_in_as`, which has no method) proves this client: it gets a device token.
        if method.is_some() || matches!(principal, Principal::Admin(_)) {
            tokens.device_token = self.device_token_of(app, principal).await;
        }
        if let (Some(method), Principal::User(user), Some(hook)) = (method, principal, &self.config.on_sign_in) {
            hook(app.clone(), SignIn { user, session, method, client }).await;
        }
        Ok(tokens)
    }

    /// What a device token of `email`'s account carries in `acc` (a keyed hash: the token doesn't hold the address).
    /// It covers the account's password hash too, so a new password (changed, reset, or removed when an unverified
    /// account is claimed) retires every device token given before: whoever knew the old one and collected tokens
    /// then (each a budget of its own) can't use them to guess the new one faster than the account's budget allows.
    /// Users and administrators with the same address are different accounts.
    fn device_account(&self, admin: bool, email: &str, password_hash: Option<&str>) -> String {
        let kind = if admin { "admin" } else { "user" };
        let password = password_hash.map(|h| self.keys.hash_token(&format!("device-password:{h}"))).unwrap_or_default();
        self.keys.hash_token(&format!("device-account:{kind}:{email}:{password}"))
    }

    /// A fresh device token for `principal`'s account, if it has an email (password sign-ins are by email).
    async fn device_token_of(&self, app: &App, principal: Principal) -> Option<String> {
        let found = app
            .read(|db| async move {
                Ok(match principal {
                    Principal::User(u) => match db.get(u).await?.and_then(|d| d.value.email) {
                        Some(email) => {
                            Some((email, store::credential_of(&db, u).await?.map(|c| c.value.password_hash)))
                        }
                        None => None,
                    },
                    Principal::Admin(a) => db.get(a).await?.map(|d| (d.value.email, Some(d.value.password_hash))),
                })
            })
            .await;
        let (email, password_hash) = match found {
            Ok(found) => found?,
            Err(e) => {
                tracing::warn!("auth: no device token for a sign-in: {e:#}");
                return None;
            }
        };
        let acc = self.device_account(matches!(principal, Principal::Admin(_)), &email, password_hash.as_deref());
        let claims = super::tokens::DeviceClaims::new(acc, random_token(), now_s(), DEVICE_TOKEN_TTL.as_secs());
        Some(self.keys.sign_device(&claims))
    }

    /// Take the budget a password sign-in to `email` is counted on: the device's own, when `device_token` is a valid
    /// token of that account and its current password (`password_hash`), else the account's (`account`:
    /// `Limit::Account` or `Limit::AdminAccount`).
    fn limit_sign_in(
        &self,
        account: Limit,
        email: &str,
        password_hash: Option<&str>,
        device_token: Option<&str>,
    ) -> AuthResult<()> {
        let acc = self.device_account(account == Limit::AdminAccount, email, password_hash);
        let device = device_token
            .and_then(|t| self.keys.verify_device(t, now_s()).ok())
            .filter(|claims| ct_eq(&claims.acc, &acc));
        match device {
            Some(claims) => self.limit(Limit::Device, &format!("{acc}:{}", claims.did)),
            None => self.limit(account, email),
        }
    }

    /// The second step of a sign-in: a session right away, unless the account has a confirmed second factor, in
    /// which case a short-lived second-factor token is issued and [`AuthService::mfa_verify`] starts the session.
    async fn finish_sign_in(
        &self,
        app: &App,
        principal: Principal,
        client: ClientInfo,
        method: Option<SignInMethod>,
    ) -> AuthResult<SignInOutcome> {
        self.finish_password_sign_in(app, principal, client, method, None).await
    }

    /// [`Self::finish_sign_in`] after checking a password against `password_hash` (see [`Self::start_session`]). With
    /// a second factor, the session starts later, from the second-factor token, without this check.
    async fn finish_password_sign_in(
        &self,
        app: &App,
        principal: Principal,
        client: ClientInfo,
        method: Option<SignInMethod>,
        password_hash: Option<String>,
    ) -> AuthResult<SignInOutcome> {
        if super::mfa::has_confirmed_factor(app, principal).await? {
            return Ok(self.mfa_challenge(principal, method, None));
        }
        Ok(SignInOutcome::Tokens(self.start_session(app, principal, client, method, password_hash).await?))
    }

    /// The second-factor step of a sign-in, carrying a reset's sealed new password hash (`pending_password`).
    fn mfa_challenge(
        &self,
        principal: Principal,
        method: Option<SignInMethod>,
        pending_password: Option<String>,
    ) -> SignInOutcome {
        let (sub, adm) = match principal {
            Principal::User(u) => (u.to_string(), false),
            Principal::Admin(a) => (a.to_string(), true),
        };
        let mut claims = super::tokens::MfaClaims::new(
            sub,
            adm,
            method.map(|m| m.to_string()),
            now_s(),
            super::mfa::MFA_TOKEN_TTL.as_secs(),
        );
        claims.pwd = pending_password;
        SignInOutcome::MfaRequired { mfa_required: true, mfa_token: self.keys.sign_mfa(&claims), methods: vec!["totp"] }
    }

    /// Mint tokens for `user` without credentials, e.g. from a test or an admin tool.
    pub async fn sign_in_as(&self, app: &App, user: Id<User>) -> crate::Result<AuthTokens> {
        self.start_session(app, Principal::User(user), ClientInfo::default(), None, None)
            .await
            .map_err(|f| anyhow::anyhow!(f.error))
    }

    /// Delete `user` with their sessions, accounts, password, second factor and email codes, in a transaction of its
    /// own (from a mutation: `ctx.users.delete`, [`super::Users`]). `None` if there is no such user.
    pub async fn delete_user(&self, app: &App, user: Id<User>) -> crate::Result<Option<super::DeletedUser>> {
        app.write(|db| async move { super::users::delete_user_in(&db, user).await }).await
    }

    /// End every session of `user` (from a mutation: `ctx.users.revoke_sessions`). Returns how many there were.
    pub async fn revoke_sessions(&self, app: &App, user: Id<User>) -> crate::Result<u32> {
        app.write(|db| async move { super::Users::new(db, false).revoke_sessions(user).await }).await
    }

    /// Impersonation: a real session of `user` minted by `admin`, marked `impersonated_by`, expiring after `ttl`
    /// (capped at [`MAX_IMPERSONATION_TTL`]; refreshing never extends it), and audited (`impersonate`) in the same
    /// transaction. `purpose` goes into the audit entry's details. `None` if the user doesn't exist.
    pub(crate) async fn impersonate(
        &self,
        app: &App,
        admin: Id<Admin>,
        user: Id<User>,
        ttl: Duration,
        purpose: serde_json::Value,
        client: ClientInfo,
    ) -> crate::Result<Option<(AuthTokens, Id<Session>, f64)>> {
        let ttl_ms = ttl.min(MAX_IMPERSONATION_TTL).max(Duration::from_secs(1)).as_secs_f64() * 1000.0;
        let created =
            store::create_impersonation_session(app, &self.keys, admin, user, client, now_ms(), ttl_ms, purpose)
                .await?;
        Ok(created.map(|(session, refresh, expires_at)| {
            (self.issue(session, Principal::User(user), refresh, expires_at, true), session, expires_at)
        }))
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Password

    fn require_password(&self) -> AuthResult<()> {
        if self.config.password { Ok(()) } else { Err(AuthFailure::not_found("Password sign-in")) }
    }

    /// Password sign-up. `redirect_to` is the app URL the verification email links to (checked against the redirect
    /// allowlist; default: the first allowed URL), and what [`super::AuthConfig::before_sign_up`] sees.
    pub async fn sign_up(
        &self,
        app: &App,
        email: &str,
        password: String,
        name: Option<String>,
        redirect_to: Option<&str>,
        client: ClientInfo,
    ) -> AuthResult<SignUpResult> {
        self.require_password()?;
        if !self.current().signups {
            return Err(AuthFailure::new(403, "signups_disabled", "New accounts can't be created"));
        }
        let email = store::normalize_email(email)?;
        password::check_password_policy(&password)?;
        let redirect = self.resolve_redirect(redirect_to)?;
        let name = name.map(|n| n.trim().chars().take(200).collect::<String>()).filter(|n| !n.is_empty());
        if self.sign_ups_checked() {
            // A taken address gets the answer it gets without a check (and the check never runs for it).
            if !self.new_email(app, &email).await? {
                return Err(store::email_in_use().into());
            }
            let attempt = SignUpAttempt {
                email: Some(email.clone()),
                email_verified: false,
                method: SignUpMethod::Password,
                redirect_to: redirect.clone(),
                name: name.clone(),
                client: client.clone(),
            };
            self.check_sign_up(app, attempt).await?;
        }
        let hash = self.hashing.hash(password, For::Client(client.ip.as_deref())).await?;
        let user = store::create_password_user(app, email.clone(), hash, name).await??;
        if self.current().mailer.is_some() {
            self.send_code(app, email, Purpose::VerifyEmail, Some(user), redirect).await?;
        }
        if self.config.verification_required() {
            return Ok(SignUpResult::VerificationRequired);
        }
        Ok(SignUpResult::SignedIn(
            self.start_session(app, Principal::User(user), client, Some(SignInMethod::SignUp), None).await?,
        ))
    }

    /// Password sign-in. The outcome is a session, or a second-factor token when the user has two-factor
    /// authentication.
    pub async fn sign_in(
        &self,
        app: &App,
        email: &str,
        password: String,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        self.sign_in_from(app, email, password, None, client).await
    }

    /// [`Self::sign_in`] from a client that may show a device token of the account ([`AuthTokens::device_token`]):
    /// with one, the attempt is counted on that device's budget instead of the account's.
    pub async fn sign_in_from(
        &self,
        app: &App,
        email: &str,
        password: String,
        device_token: Option<&str>,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        self.require_password()?;
        // An invalid email gets the same answer as a wrong password (no enumeration through validation either).
        let email = store::normalize_email(email).map_err(|_| AuthFailure::invalid_credentials())?;
        // The account is looked up first: which budget the attempt takes depends on its password hash.
        let found = store::password_login(app, email.clone()).await?;
        let (user, stored) = match found {
            Some((u, h)) => (Some(u), Some(h)),
            None => (None, None),
        };
        self.limit_sign_in(Limit::Account, &email, stored.as_deref(), device_token)?;
        // An imported (bcrypt) hash becomes argon2id once the password is known to be right.
        let rehash = stored.clone().filter(|h| password::needs_rehash(h)).map(|h| (h, password.clone()));
        // The hash the password is checked against: the session only starts if it is still the user's by then.
        let mut checked = stored.clone();
        // Always runs argon2 (against a dummy hash for unknown accounts), so timing reveals nothing.
        if !self.hashing.verify(password, stored, For::Client(client.ip.as_deref())).await? {
            return Err(AuthFailure::invalid_credentials());
        }
        let user = user.expect("verified against a real hash");
        if let Some((old_hash, password)) = rehash {
            let upgraded = async {
                let new_hash = self.hashing.hash(password.clone(), For::Trusted).await?;
                let replaced = store::upgrade_password_hash(app, user.id, old_hash, new_hash.clone()).await?;
                Ok::<_, anyhow::Error>(replaced.then_some(new_hash))
            };
            match upgraded.await {
                Ok(Some(new_hash)) => checked = Some(new_hash),
                // The hash changed meanwhile. Usually another sign-in of this user upgraded it first (two tabs, a
                // retry): the password is as right against that hash, and the session must not be refused for it.
                // After a reset it isn't, and the check at the session's start refuses.
                Ok(None) => {
                    let current = store::password_hash_of(app, user.id).await?;
                    if current.is_some() && self.hashing.verify(password, current.clone(), For::Trusted).await? {
                        checked = current;
                    }
                }
                Err(e) => tracing::warn!(user = %user.id, "could not upgrade an imported password hash: {e:#}"),
            }
        }
        if self.config.verification_required() && !user.email_verified {
            return Err(AuthFailure::new(403, "email_not_verified", "Verify your email address before signing in"));
        }
        let method = Some(SignInMethod::Password);
        self.finish_password_sign_in(app, Principal::User(user.id), client, method, checked).await
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Refresh and sign-out

    pub async fn refresh(&self, app: &App, refresh_token: &str, client: ClientInfo) -> AuthResult<AuthTokens> {
        let grace = self.config.refresh_reuse_grace.as_secs_f64() * 1000.0;
        let outcome =
            store::rotate_refresh_token(app, &self.keys, refresh_token, client, now_ms(), self.session_ttl_ms(), grace)
                .await?;
        match outcome {
            // `authenticate` would refuse the access token (`Api::WithoutAdmin`).
            RefreshOutcome::Rotated { principal: Principal::Admin(_), .. } if app.options().api != Api::Full => {
                Err(AuthFailure::new(401, "invalid_refresh_token", "Invalid refresh token"))
            }
            RefreshOutcome::Rotated { session, principal, refresh, expires_at, impersonated } => {
                Ok(self.issue(session, principal, refresh, expires_at, impersonated))
            }
            RefreshOutcome::Invalid => Err(AuthFailure::new(401, "invalid_refresh_token", "Invalid refresh token")),
            RefreshOutcome::Expired => Err(AuthFailure::new(401, "session_expired", "The session has expired")),
            RefreshOutcome::Stale => Err(AuthFailure::new(
                401,
                "stale_refresh_token",
                "This refresh token was just rotated; use the newer one",
            )),
            RefreshOutcome::Reused => {
                tracing::warn!("auth: a rotated refresh token was reused; the session has been revoked");
                Err(AuthFailure::new(
                    401,
                    "refresh_token_reused",
                    "Refresh token reuse detected; the session was revoked",
                ))
            }
        }
    }

    /// End the session of `refresh_token`, or else of the (valid) `access_token`. Always succeeds.
    pub async fn sign_out(&self, app: &App, refresh_token: Option<&str>, access_token: Option<&str>) -> AuthResult<()> {
        if let Some(r) = refresh_token
            && store::delete_session_by_refresh(app, &self.keys, r).await?
        {
            return Ok(());
        }
        if let Some(a) = access_token
            && let Ok(claims) = self.keys.verify(a, now_s())
            && let Ok(session) = claims.sid.parse::<Id<Session>>()
        {
            store::delete_session(app, session).await?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Email codes

    /// The mailer auth emails go through (code, `--smtp-url`, or SMTP from the dashboard's settings; the dev log
    /// mailer in `--dev`), if any. Apps send their own email with it through `ActionCtx::send_email`.
    pub fn mailer(&self) -> Option<Arc<dyn Mailer>> {
        self.current().mailer.clone()
    }

    fn require_mailer(&self) -> AuthResult<Arc<dyn Mailer>> {
        self.current()
            .mailer
            .clone()
            .ok_or_else(|| AuthFailure::new(503, "email_not_configured", "Email is not configured on this server"))
    }

    /// Resolve an app URL for links/redirects. An explicit URL that isn't allowed is an error (never silently
    /// replaced); no URL means the default target, if any.
    pub(crate) fn resolve_redirect(&self, redirect_to: Option<&str>) -> AuthResult<Option<String>> {
        match redirect_to.filter(|r| !r.is_empty()) {
            Some(r) => match self.current().redirects.resolve(Some(r)) {
                Some(url) => Ok(Some(url)),
                None => Err(AuthFailure::new(400, "invalid_redirect", "This redirect URL is not allowed")),
            },
            None => Ok(self.current().redirects.default_target()),
        }
    }

    /// Store a fresh code and send it (the sending happens in the background, so the response time doesn't depend
    /// on whether an email went out).
    async fn send_code(
        &self,
        app: &App,
        email: String,
        purpose: Purpose,
        user: Option<Id<User>>,
        redirect: Option<String>,
    ) -> AuthResult<()> {
        let mailer = self.require_mailer()?;
        let expires_at = now_ms() + purpose.ttl_ms();
        // A sign-in code keeps its app URL for the `before_sign_up` hook, which runs when it is used.
        let keep_redirect = redirect.clone().filter(|_| matches!(purpose, Purpose::SignIn));
        let (code, token) =
            store::create_code(app, &self.keys, email.clone(), purpose.as_str(), user, keep_redirect, expires_at)
                .await?;
        let link = redirect.as_ref().map(|r| format!("{r}#{}={token}", purpose.fragment_key()));
        let e = self.current();
        let message = auth_email(email, purpose, &code, link.as_deref(), e.email_templates.get(purpose), &e.app_name);
        tokio::spawn(async move {
            if let Err(e) = mailer.send(message).await {
                tracing::warn!("auth: sending email failed: {e:#}");
            }
        });
        Ok(())
    }

    /// Consume a code given either as a link token or as `(email, code)`.
    async fn consume(
        &self,
        app: &App,
        purpose: Purpose,
        proof: CodeProof,
    ) -> AuthResult<super::tables::VerificationCode> {
        let now = now_ms();
        let row = match proof {
            CodeProof::Token(t) => store::consume_token(app, &self.keys, purpose.as_str(), &t, now).await?,
            CodeProof::Code { email, code } => {
                let email = store::normalize_email(&email).map_err(|_| AuthFailure::invalid_code())?;
                store::consume_code(app, &self.keys, purpose.as_str(), email, &code, now).await?
            }
        };
        row.ok_or_else(AuthFailure::invalid_code)
    }

    /// Send an email verification code to `email` if it belongs to an unverified user. Always succeeds (no
    /// enumeration).
    pub async fn request_email_verification(
        &self,
        app: &App,
        email: &str,
        redirect_to: Option<&str>,
    ) -> AuthResult<()> {
        self.require_password()?;
        self.require_mailer()?;
        let redirect = self.resolve_redirect(redirect_to)?;
        let Ok(email) = store::normalize_email(email) else { return Ok(()) };
        self.limit(Limit::Email, &email)?;
        let user = app
            .read(|db| {
                let email = email.clone();
                async move { store::user_by_email(&db, &email).await }
            })
            .await?;
        if let Some(user) = user.filter(|u| !u.email_verified) {
            self.send_code(app, email, Purpose::VerifyEmail, Some(user.id), redirect).await?;
        }
        Ok(())
    }

    /// Confirm an email address with the code or link of a verification email, from a client that proves it holds
    /// the account too: signed in as that user (`access_token`), or with the account's `password`. An account without
    /// a password (none to prove) needs only the code.
    ///
    /// The inbox alone isn't enough. A password sign-up doesn't prove the address, so anyone can create an account
    /// with someone else's, keep its password and session, and have the verification email (re)sent to them. If the
    /// inbox's owner clicking the link verified the account, the earlier holder's password and sessions would keep
    /// working on an account that is now verified, and that later OAuth sign-ins link into: a pre-hijacked account.
    /// The other ways of proving the inbox (a password reset, a magic link, an OAuth sign-in) take an unverified
    /// account over from whoever set it up; a verification can't, or the real owner, who signed up on a laptop and
    /// clicked the link on a phone, would lose their password. So: the same user, or their password, or nothing
    /// changes, and the code isn't used up (400 `password_required`; 401 `invalid_credentials` for a wrong password,
    /// spending the account's password confirmation budget). The inbox's owner, who doesn't know an attacker's
    /// password, resets it instead, which takes the account over.
    pub async fn confirm_email_verification(
        &self,
        app: &App,
        proof: CodeProof,
        password: Option<String>,
        access_token: Option<&str>,
    ) -> AuthResult<()> {
        self.require_password()?;
        let now = now_ms();
        // First check the proof without using it up: a missing or wrong password leaves it for the next try.
        let row = match &proof {
            CodeProof::Token(t) => store::peek_token(app, &self.keys, Purpose::VerifyEmail.as_str(), t, now).await?,
            CodeProof::Code { email, code } => {
                let email = store::normalize_email(email).map_err(|_| AuthFailure::invalid_code())?;
                let purpose = Purpose::VerifyEmail.as_str();
                store::check_code(app, &self.keys, purpose, email, code, now, false).await?
            }
        };
        let user = row.and_then(|r| r.user).ok_or_else(AuthFailure::invalid_code)?;
        let same_user = match access_token {
            // A token that doesn't authenticate (expired, another user's) is as good as none.
            Some(token) => self
                .authenticate(app, token)
                .await
                .is_ok_and(|a| a.identity.user_id.as_deref() == Some(user.to_string().as_str())),
            None => false,
        };
        if !same_user && let Some(stored) = store::password_hash_of(app, user).await? {
            let Some(password) = password.filter(|p| !p.is_empty()) else {
                return Err(AuthFailure::new(
                    400,
                    "password_required",
                    "Enter the account's password to confirm this email address, or sign in first",
                ));
            };
            self.limit(Limit::PasswordConfirm, &user.to_string())?;
            if !self.hashing.verify(password, Some(stored), For::Client(None)).await? {
                return Err(AuthFailure::invalid_credentials());
            }
        }
        let row = self.consume(app, Purpose::VerifyEmail, proof).await?;
        // The code that was checked, for the same user (replaced meanwhile: as if it had been wrong).
        if row.user != Some(user) {
            return Err(AuthFailure::invalid_code());
        }
        store::mark_email_verified(app, user).await?;
        Ok(())
    }

    /// Send a password reset code if `email` belongs to a user. Always succeeds (no enumeration).
    pub async fn request_password_reset(&self, app: &App, email: &str, redirect_to: Option<&str>) -> AuthResult<()> {
        self.require_password()?;
        self.require_mailer()?;
        let redirect = self.resolve_redirect(redirect_to)?;
        let Ok(email) = store::normalize_email(email) else { return Ok(()) };
        self.limit(Limit::Email, &email)?;
        let user = app
            .read(|db| {
                let email = email.clone();
                async move { store::user_by_email(&db, &email).await }
            })
            .await?;
        if let Some(user) = user {
            self.send_code(app, email, Purpose::ResetPassword, Some(user.id), redirect).await?;
        }
        Ok(())
    }

    /// Set a new password with a reset code. Ends every other session, marks the email verified (the user proved
    /// they read it) and signs in. A user with a second factor gets its step first, and the password changes only
    /// once the code is accepted ([`Self::mfa_verify`]): a reset email doesn't bypass the factor, nor change the
    /// password and end the user's sessions without it. An unverified account is claimed: whatever its previous
    /// holder set up (password, sessions, providers, second factor) is removed first.
    pub async fn confirm_password_reset(
        &self,
        app: &App,
        proof: CodeProof,
        new_password: String,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        self.require_password()?;
        password::check_password_policy(&new_password)?;
        let row = self.consume(app, Purpose::ResetPassword, proof).await?;
        let user = row.user.ok_or_else(AuthFailure::invalid_code)?;
        // The code is spent: the reset must not fail for want of room.
        let hash = self.hashing.hash(new_password, For::Trusted).await?;
        store::strip_if_unverified(app, user).await?;
        let principal = Principal::User(user);
        if super::mfa::has_confirmed_factor(app, principal).await? {
            let sealed = self.keys.secret_box().seal(&pending_password_aad(user), hash.as_bytes());
            return Ok(self.mfa_challenge(principal, Some(SignInMethod::PasswordReset), Some(sealed)));
        }
        self.apply_reset(app, user, hash).await?;
        self.finish_sign_in(app, principal, client, Some(SignInMethod::PasswordReset)).await
    }

    /// The effect of a password reset: the new password (ending every session) and a verified email.
    pub(crate) async fn apply_reset(&self, app: &App, user: Id<User>, hash: String) -> crate::Result<()> {
        store::set_password(app, user, hash).await?;
        store::mark_email_verified(app, user).await
    }

    /// The new password hash a reset's second-factor token carries ([`super::tokens::MfaClaims::pwd`]).
    pub(crate) fn open_pending_password(&self, user: Id<User>, sealed: &str) -> crate::Result<String> {
        let hash = self.keys.secret_box().open(&pending_password_aad(user), sealed)?;
        Ok(String::from_utf8(hash)?)
    }

    /// Change the password of the user signed in with `access_token`, who proves it's them with `current`. The user's
    /// other sessions end; the one making the change stays signed in. A user without a password (OAuth only) sets one
    /// through a password reset instead.
    pub async fn change_password(
        &self,
        app: &App,
        access_token: &str,
        current: String,
        new_password: String,
    ) -> AuthResult<()> {
        self.require_password()?;
        let identity = self.authenticate(app, access_token).await.map_err(super::http::token_failure)?.identity;
        let user = identity.user_id.as_deref().and_then(|u| u.parse::<Id<User>>().ok());
        let Some(user) = user else {
            return Err(AuthFailure::new(403, "forbidden", "Only a signed-in user can change their password here"));
        };
        let session = identity.session_id.as_deref().and_then(|s| s.parse::<Id<Session>>().ok());
        password::check_password_policy(&new_password)?;
        self.limit(Limit::PasswordConfirm, &user.to_string())?;
        // Always runs the hash check (against a dummy for users without a password), like sign-in.
        let stored = store::password_hash_of(app, user).await?;
        if !self.hashing.verify(current, stored, For::Client(None)).await? {
            return Err(AuthFailure::new(400, "invalid_current_password", "The current password is not correct"));
        }
        let hash = self.hashing.hash(new_password, For::Trusted).await?;
        store::set_password_keeping(app, user, hash, session).await?;
        Ok(())
    }

    /// Send a magic link + one-time code. Always succeeds (no enumeration): unknown emails get one too when
    /// sign-ups are allowed and the sign-up check would let the link create the account, and nothing otherwise.
    pub async fn request_magic_link(&self, app: &App, email: &str, redirect_to: Option<&str>) -> AuthResult<()> {
        self.request_magic_link_from(app, email, redirect_to, ClientInfo::default()).await
    }

    /// [`Self::request_magic_link`] for a client, which the sign-up check sees.
    pub(crate) async fn request_magic_link_from(
        &self,
        app: &App,
        email: &str,
        redirect_to: Option<&str>,
        client: ClientInfo,
    ) -> AuthResult<()> {
        if !self.config.magic_link {
            return Err(AuthFailure::not_found("Magic link sign-in"));
        }
        self.require_mailer()?;
        let redirect = self.resolve_redirect(redirect_to)?;
        let email = store::normalize_email(email)?;
        self.limit(Limit::Email, &email)?;
        // No email for an address that couldn't sign up anyway (the same answer either way: no enumeration), so an
        // invite-only app doesn't mail strangers. Using the link runs the check again: the answer may have changed.
        let signups = self.current().signups;
        if (!signups || self.sign_ups_checked()) && self.new_email(app, &email).await? {
            if !signups {
                return Ok(());
            }
            let attempt = SignUpAttempt {
                email: Some(email.clone()),
                // The sign-up the link would make, which only the owner of the inbox can use.
                email_verified: true,
                method: SignUpMethod::MagicLink,
                redirect_to: redirect.clone(),
                name: None,
                client,
            };
            match self.check_sign_up(app, attempt).await {
                Ok(()) => {}
                // A refusal (a failing hook is a server error, and stays one).
                Err(refused) if refused.status == 403 => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        self.send_code(app, email, Purpose::SignIn, None, redirect).await
    }

    pub async fn verify_magic_link(
        &self,
        app: &App,
        proof: CodeProof,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        if !self.config.magic_link {
            return Err(AuthFailure::not_found("Magic link sign-in"));
        }
        let row = self.consume(app, Purpose::SignIn, proof).await?;
        let signups = self.current().signups;
        // Without a check, the sign-in creates the account if needed. With one, only after the check passed; if the
        // account appears or goes between this look and the write, the write decides without creating anything.
        let mut create = signups && !self.sign_ups_checked();
        if signups && self.sign_ups_checked() && self.new_email(app, &row.email).await? {
            let attempt = SignUpAttempt {
                email: Some(row.email.clone()),
                email_verified: true,
                method: SignUpMethod::MagicLink,
                redirect_to: row.redirect_to.clone(),
                name: None,
                client: client.clone(),
            };
            self.check_sign_up(app, attempt).await?;
            create = true;
        }
        let user = store::passwordless_user(app, row.email, create).await??;
        self.finish_sign_in(app, Principal::User(user), client, Some(SignInMethod::MagicLink)).await
    }

    /// Finish an OAuth sign-in for a provider profile. `redirect_to` is the flow's app URL.
    pub(crate) async fn oauth_sign_in(
        &self,
        app: &App,
        provider: &str,
        profile: store::ExternalProfile,
        redirect_to: Option<String>,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        let signups = self.current().signups;
        // As for magic links: create an account only without a check, or once it passed.
        let mut create = signups && !self.sign_ups_checked();
        if signups && self.sign_ups_checked() && store::oauth_would_create(app, provider, &profile).await? {
            let email = profile.email.as_deref().and_then(|e| store::normalize_email(e).ok());
            let email = email.filter(|_| profile.email_verified);
            let attempt = SignUpAttempt {
                email_verified: email.is_some(),
                email,
                method: SignUpMethod::OAuth(provider.to_string()),
                redirect_to,
                name: profile.name.clone(),
                client: client.clone(),
            };
            self.check_sign_up(app, attempt).await?;
            create = true;
        }
        let user = store::oauth_user(app, provider.to_string(), profile, create).await??;
        self.finish_sign_in(app, Principal::User(user), client, Some(SignInMethod::OAuth(provider.to_string()))).await
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Admins

    /// Administrator sign-in: a session, or a second-factor token when the admin has two-factor authentication.
    pub async fn admin_sign_in(
        &self,
        app: &App,
        email: &str,
        password: String,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        self.admin_sign_in_from(app, email, password, None, client).await
    }

    /// [`Self::admin_sign_in`] with a device token, as [`Self::sign_in_from`].
    pub async fn admin_sign_in_from(
        &self,
        app: &App,
        email: &str,
        password: String,
        device_token: Option<&str>,
        client: ClientInfo,
    ) -> AuthResult<SignInOutcome> {
        let email = store::normalize_email(email).map_err(|_| AuthFailure::invalid_credentials())?;
        let admin = store::admin_by_email(app, email.clone()).await?;
        let stored = admin.as_ref().map(|a| a.password_hash.clone());
        self.limit_sign_in(Limit::AdminAccount, &email, stored.as_deref(), device_token)?;
        if !self.hashing.verify(password, stored, For::Client(client.ip.as_deref())).await? {
            return Err(AuthFailure::invalid_credentials());
        }
        let admin = admin.expect("verified against a real hash");
        self.finish_sign_in(app, Principal::Admin(admin.id), client, None).await
    }

    /// Create an admin (CLI `admin create`).
    pub async fn create_admin(&self, app: &App, email: &str, password: String) -> crate::Result<Id<Admin>> {
        let email = store::normalize_email(email)?;
        password::check_password_policy(&password)?;
        let hash = self.hashing.hash(password, For::Trusted).await?;
        Ok(store::create_admin(app, email, hash, false).await??)
    }

    /// Set an admin's password (CLI `admin reset-password`). Ends the admin's sessions.
    pub async fn reset_admin_password(&self, app: &App, email: &str, password: String) -> crate::Result<()> {
        let email = store::normalize_email(email)?;
        password::check_password_policy(&password)?;
        let hash = self.hashing.hash(password, For::Trusted).await?;
        if !store::set_admin_password(app, email.clone(), hash).await? {
            anyhow::bail!("no administrator with email {email}");
        }
        Ok(())
    }

    /// Remove an admin's second factor (CLI `admin disable-2fa`): for an administrator who lost their
    /// authenticator and recovery codes. `false` if there is no such admin.
    pub async fn disable_admin_mfa(&self, app: &App, email: &str) -> crate::Result<bool> {
        let email = store::normalize_email(email)?;
        let Some(admin) = store::admin_by_email(app, email).await? else { return Ok(false) };
        super::mfa::remove_factor(app, Principal::Admin(admin.id)).await?;
        Ok(true)
    }

    pub async fn needs_setup(&self, app: &App) -> crate::Result<bool> {
        Ok(!store::any_admin(app).await?)
    }

    /// When no admin exists, create a one-time setup token (replacing any earlier one) and return it; it is kept
    /// only in memory, hashed. `serve` prints it as `<public url>/_/setup#token=<token>`.
    pub async fn create_setup_token(&self, app: &App) -> crate::Result<Option<String>> {
        if !self.needs_setup(app).await? {
            return Ok(None);
        }
        let token = random_token();
        *self.setup_token_hash.lock().unwrap_or_else(|e| e.into_inner()) = Some(self.keys.hash_token(&token));
        Ok(Some(token))
    }

    /// Create the first admin with the setup token, and sign them in.
    pub async fn complete_setup(
        &self,
        app: &App,
        token: &str,
        email: &str,
        password: String,
        client: ClientInfo,
    ) -> AuthResult<AuthTokens> {
        let expected = self.setup_token_hash.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let valid = expected.is_some_and(|h| ct_eq(&h, &self.keys.hash_token(token)));
        if !valid {
            return Err(AuthFailure::new(401, "invalid_setup_token", "Invalid or used setup token"));
        }
        let email = store::normalize_email(email)?;
        password::check_password_policy(&password)?;
        let hash = self.hashing.hash(password, For::Trusted).await?;
        let admin = store::create_admin(app, email, hash, true).await??;
        *self.setup_token_hash.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.start_session(app, Principal::Admin(admin), client, None, None).await
    }
}

/// Result of a sign-up.
#[derive(Debug)]
#[non_exhaustive]
pub enum SignUpResult {
    SignedIn(AuthTokens),
    /// `require_email_verification` is on (or a sign-up allowlist is set): a verification email was sent; sign in after
    /// verifying.
    VerificationRequired,
}

/// Proof of email ownership: the token from a link, or the numeric code plus the email it was sent to.
#[derive(Debug, Clone)]
pub enum CodeProof {
    Token(String),
    Code { email: String, code: String },
}
