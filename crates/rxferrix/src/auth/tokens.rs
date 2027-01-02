//! Secrets and tokens: the server secret, HS256 access tokens, random opaque tokens and keyed hashes.
//!
//! **The server secret** is 64 random bytes in `<data dir>/auth_secret.key`, created on first start with mode 0600.
//! It lives in a file rather than in the database so that copies of `data.db` (backups, exports, the dashboard's
//! data browser) never contain it. Two independent keys are derived from it with BLAKE3's KDF mode:
//! - the HS256 key that signs access tokens;
//! - the key of the keyed hash ("pepper") applied to refresh tokens, link tokens and numeric codes before they are
//!   stored, so a leaked database alone does not allow brute-forcing 6-digit codes or matching tokens;
//! - the HMAC key that signs file upload URLs (`crate::storage`);
//! - the XChaCha20-Poly1305 key that encrypts secrets stored in `_settings` (OAuth client secrets, the SMTP password;
//!   see `super::secretbox`);
//! - the key by which a primary and its followers know each other (`crate::ops::follow`).
//!
//! Deleting the file signs everyone out: every access token and every stored token hash becomes invalid. To replace the
//! key without that, the file can hold more than one (`super::keyfile`).
//!
//! **Access tokens** are compact JWTs with header `{"alg":"HS256","typ":"JWT"}` and claims
//! `{ iss: "rxferrix", typ: "access", sub, sid, adm?, imp?, iat, exp }`. Verification accepts exactly that header (no
//! algorithm negotiation, so no `alg: none` / key-confusion attacks) and compares the MAC in constant time.
//! **Second-factor tokens** ([`MfaClaims`], `typ: "mfa"`) and **device tokens** ([`DeviceClaims`], `typ: "device"`)
//! are signed the same way with the same key; the `typ` check keeps them apart.

use std::path::Path;
use std::sync::{Arc, LazyLock};

use anyhow::Context;
use data_encoding::BASE64URL_NOPAD;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

use super::keyfile::{KeyFile, KeyIds, Stage, Stored};
use super::secretbox::SecretBox;

/// What the refresh tokens of impersonation sessions start with (and no other: `.` is not in the base64url
/// alphabet of the others). With the access tokens' `imp` claim, it lets the client tell a link an administrator
/// minted (`POST /api/admin/impersonate`) from tokens someone put in a URL to sign the reader into their own account:
/// the server only ever issues such a refresh token for an impersonation session, so neither half can be forged.
pub const IMPERSONATION_REFRESH_PREFIX: &str = "imp.";

/// File name of the server secret inside the data directory.
pub const SECRET_FILE: &str = "auth_secret.key";

const ISSUER: &str = "rxferrix";
const ACCESS_TYPE: &str = "access";
const MFA_TYPE: &str = "mfa";
const DEVICE_TYPE: &str = "device";
/// The header of every token signed here, as it stands in them.
static ENCODED_HEADER: LazyLock<String> = LazyLock::new(|| BASE64URL_NOPAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#));

/// Keys derived from one server secret.
struct Derived {
    jwt: [u8; 32],
    hash: [u8; 32],
    storage: [u8; 32],
    follow: [u8; 32],
    orgs: [u8; 32],
    settings: [u8; 32],
}

impl Derived {
    fn of(secret: &[u8]) -> Derived {
        Derived {
            jwt: blake3::derive_key("rxferrix auth v1 access token HS256 key", secret),
            hash: blake3::derive_key("rxferrix auth v1 stored token hash key", secret),
            storage: blake3::derive_key("rxferrix storage v1 upload url HMAC key", secret),
            follow: blake3::derive_key("rxferrix followers v1 Ed25519 link key seed", secret),
            orgs: blake3::derive_key("rxferrix orgs v1 server secret", secret),
            settings: blake3::derive_key("rxferrix settings v1 XChaCha20-Poly1305 secret encryption key", secret),
        }
    }
}

/// What reads the database, of the key derived from `secret`.
pub(super) fn stored_part(secret: &[u8]) -> Stored {
    let Derived { hash, settings, orgs, .. } = Derived::of(secret);
    Stored { hash, settings, orgs }
}

/// The secret of the org whose directory is `dir`, by [`Derived::orgs`].
fn org_secret(orgs: &[u8; 32], dir: &str) -> [u8; 32] {
    *blake3::keyed_hash(orgs, dir.as_bytes()).as_bytes()
}

/// The keys of the server. While its secret is being replaced there are two, and after that a part of the earlier ones
/// (`super::keyfile`): everything is made with the current one.
pub struct Keys {
    current: Derived,
    /// Accepted as well.
    other: Option<Derived>,
    /// Of earlier ones: these only read what is stored.
    stored: Vec<Stored>,
    settings: Arc<SecretBox>,
    /// (An org's: those that its keys follow from.)
    ids: KeyIds,
}

impl Keys {
    /// Load `<dir>/auth_secret.key`, creating it (0600) if missing.
    pub fn load_or_create(dir: &Path) -> crate::Result<Keys> {
        crate::ops::backup::create_private_dir_all(dir)
            .with_context(|| format!("creating data dir {}", dir.display()))?;
        let path = dir.join(SECRET_FILE);
        let file = match KeyFile::read(&path)? {
            Some(file) => {
                check_permissions(&path);
                file
            }
            None => {
                let file = KeyFile::generate();
                write_new_secret(&path, &file.render())?;
                tracing::info!("auth: created a new server secret at {}", path.display());
                file
            }
        };
        if let (stage @ (Stage::Added | Stage::Used), Some(other)) = (file.stage(), file.other_id()) {
            let (next, then) = if stage == Stage::Added { ("new", "use") } else { ("old", "finish") };
            tracing::info!(
                "auth: the key in use is {}, and the {next} one, {other}, is accepted as well: once all \
                            servers say so, go on with `key {then}`",
                file.id()
            );
        }
        Ok(Keys::from_file(&file))
    }

    /// The keys of a key file.
    pub(crate) fn from_file(file: &KeyFile) -> Keys {
        let other = file.next.as_deref().or(file.previous.as_deref()).map(Derived::of);
        Keys::with(Derived::of(&file.current), other, file.stored.clone(), file.ids())
    }

    fn with(current: Derived, other: Option<Derived>, stored: Vec<Stored>, ids: KeyIds) -> Keys {
        let earlier = other.iter().map(|key| key.settings).chain(stored.iter().map(|key| key.settings));
        let settings = Arc::new(SecretBox::new(current.settings).and_open(earlier));
        Keys { current, other, stored, settings, ids }
    }

    pub fn from_secret(secret: &[u8]) -> Keys {
        Keys::from_file(&KeyFile::one(secret.to_vec()))
    }

    pub(crate) fn ids(&self) -> &KeyIds {
        &self.ids
    }

    /// The keys of the org whose directory is `dir`. They follow from this app's, which every server of the app has:
    /// what an org signed (the URLs of its files) is good on any server it moves to. Another org's are others, also
    /// one's that had its name before (`dir` is never used again).
    pub(crate) fn of_org(&self, dir: &str) -> Keys {
        let of = |orgs: &[u8; 32]| Derived::of(&org_secret(orgs, dir));
        let stored = self.stored.iter().map(|key| stored_part(&org_secret(&key.orgs, dir))).collect();
        Keys::with(of(&self.current.orgs), self.other.as_ref().map(|key| of(&key.orgs)), stored, self.ids.clone())
    }

    /// The HMAC-SHA256 keys of file upload URLs (`crate::storage`): the first signs, any of them is accepted.
    pub(crate) fn storage_keys(&self) -> Vec<[u8; 32]> {
        std::iter::once(&self.current).chain(&self.other).map(|key| key.storage).collect()
    }

    /// The seeds of the keys by which servers know each other (`crate::ops::follow`): this one proves itself with the
    /// first, and others may with any of them.
    pub(crate) fn follow_keys(&self) -> Vec<[u8; 32]> {
        std::iter::once(&self.current).chain(&self.other).map(|key| key.follow).collect()
    }

    /// Encrypts and decrypts secrets stored in `_settings` and `_env`.
    pub(crate) fn secret_box(&self) -> &Arc<SecretBox> {
        &self.settings
    }

    /// Encrypts and decrypts the OAuth flow cookie (`super::oauth`). (Not with an earlier key, whose hash key is kept:
    /// a cookie comes from a client, and who has that key could make one.)
    pub(crate) fn oauth_box(&self) -> SecretBox {
        let of = |key: &Derived| blake3::derive_key("rxferrix auth v1 OAuth flow cookie key", &key.hash);
        SecretBox::new(of(&self.current)).and_open(self.other.iter().map(of))
    }

    /// The keyed hash under which a token or code is stored (hex).
    pub fn hash_token(&self, token: &str) -> String {
        hash_with(&self.current.hash, token)
    }

    /// The hash keys that something stored may have been hashed with, the current one first.
    fn hash_keys(&self) -> impl Iterator<Item = &[u8; 32]> {
        let stored = self.stored.iter().map(|key| &key.hash);
        std::iter::once(&self.current).chain(&self.other).map(|key| &key.hash).chain(stored)
    }

    /// The keyed hashes ([`Self::hash_token`]) under which a token or code may be stored: one, unless the server secret
    /// was replaced.
    pub(crate) fn stored_hashes(&self, token: &str) -> Vec<String> {
        self.hash_keys().map(|key| hash_with(key, token)).collect()
    }

    /// The refresh token that follows `current` when it is rotated: a keyed hash of it, not a new random one.
    /// Rotating the same token again therefore gives the same successor, so a refresh whose answer was lost, or one
    /// that raced another tab's, can be answered again with what the first one got (`store::rotate_refresh_token`).
    /// Without the server's key nobody can tell a token's successor; 256 bits, like a random one.
    /// An impersonation session's tokens keep their [`IMPERSONATION_REFRESH_PREFIX`].
    pub fn next_refresh_token(&self, current: &str) -> String {
        next_with(&self.current.hash, current)
    }

    /// The successors that `current` may have been given ([`Self::next_refresh_token`]), each with the hash it is
    /// stored under: a refresh may be asked again just after the server secret was replaced.
    pub(crate) fn given_successors(&self, current: &str) -> Vec<(String, String)> {
        let given = |key| {
            let next = next_with(key, current);
            let hash = hash_with(key, &next);
            (next, hash)
        };
        self.hash_keys().map(given).collect()
    }

    /// Sign access token claims.
    pub fn sign(&self, claims: &AccessClaims) -> String {
        self.sign_claims(claims)
    }

    /// Verify an access token's header, signature, issuer, type and expiry (`now_s`: seconds since the epoch).
    pub fn verify(&self, token: &str, now_s: u64) -> Result<AccessClaims, TokenError> {
        let claims: AccessClaims = self.verify_claims(token)?;
        check(&claims.iss, &claims.typ, ACCESS_TYPE, claims.exp, now_s)?;
        Ok(claims)
    }

    /// Sign the claims of a second-factor token (`typ: "mfa"`, see [`MfaClaims`]).
    pub fn sign_mfa(&self, claims: &MfaClaims) -> String {
        self.sign_claims(claims)
    }

    /// Verify a second-factor token (same checks as [`Keys::verify`], for `typ: "mfa"`). An access token is never
    /// accepted here, nor the other way round: the two types are checked exactly.
    pub fn verify_mfa(&self, token: &str, now_s: u64) -> Result<MfaClaims, TokenError> {
        let claims: MfaClaims = self.verify_claims(token)?;
        check(&claims.iss, &claims.typ, MFA_TYPE, claims.exp, now_s)?;
        Ok(claims)
    }

    /// Sign the claims of a device token (`typ: "device"`, see [`DeviceClaims`]).
    pub fn sign_device(&self, claims: &DeviceClaims) -> String {
        self.sign_claims(claims)
    }

    /// Verify a device token (same checks as [`Keys::verify`], for `typ: "device"`).
    pub fn verify_device(&self, token: &str, now_s: u64) -> Result<DeviceClaims, TokenError> {
        let claims: DeviceClaims = self.verify_claims(token)?;
        check(&claims.iss, &claims.typ, DEVICE_TYPE, claims.exp, now_s)?;
        Ok(claims)
    }

    fn sign_claims<T: Serialize>(&self, claims: &T) -> String {
        let header = &*ENCODED_HEADER;
        let payload = BASE64URL_NOPAD.encode(&serde_json::to_vec(claims).expect("claims serialize"));
        let signing_input = format!("{header}.{payload}");
        let sig = mac(&self.current.jwt, signing_input.as_bytes()).finalize().into_bytes();
        format!("{signing_input}.{}", BASE64URL_NOPAD.encode(&sig))
    }

    /// The header, signature and payload checks shared by every token type (the claims' own checks follow).
    fn verify_claims<T: serde::de::DeserializeOwned>(&self, token: &str) -> Result<T, TokenError> {
        let mut parts = token.split('.');
        let (Some(header), Some(payload), Some(sig), None) = (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(TokenError::Malformed);
        };
        // Ours is always the same; any other is read.
        if header != *ENCODED_HEADER && header_alg(token).as_deref() != Some("HS256") {
            return Err(TokenError::Malformed);
        }
        let sig = BASE64URL_NOPAD.decode(sig.as_bytes()).map_err(|_| TokenError::Malformed)?;
        let signing_input_len = header.len() + 1 + payload.len();
        let signed = &token.as_bytes()[..signing_input_len];
        // `verify_slice` compares in constant time.
        let signed_with = |key: &Derived| mac(&key.jwt, signed).verify_slice(&sig).is_ok();
        if !signed_with(&self.current) && !self.other.as_ref().is_some_and(signed_with) {
            return Err(TokenError::BadSignature);
        }
        let payload = BASE64URL_NOPAD.decode(payload.as_bytes()).map_err(|_| TokenError::Malformed)?;
        serde_json::from_slice(&payload).map_err(|_| TokenError::Malformed)
    }
}

fn mac(key: &[u8; 32], data: &[u8]) -> Hmac<Sha256> {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(data);
    mac
}

fn hash_with(key: &[u8; 32], token: &str) -> String {
    blake3::keyed_hash(key, token.as_bytes()).to_hex().to_string()
}

fn next_with(hash: &[u8; 32], current: &str) -> String {
    // A key of its own, derived from the hashing key: what [`Keys::hash_token`] computes for some input (it
    // hashes whatever a client presents) is never a successor.
    let key = blake3::derive_key("rxferrix auth v1 refresh token successor", hash);
    let next = BASE64URL_NOPAD.encode(blake3::keyed_hash(&key, current.as_bytes()).as_bytes());
    if current.starts_with(IMPERSONATION_REFRESH_PREFIX) {
        format!("{IMPERSONATION_REFRESH_PREFIX}{next}")
    } else {
        next
    }
}

/// The checks of the claims every token has: issued here, as a token of type `expected`, and not expired.
fn check(iss: &str, typ: &str, expected: &str, exp: u64, now_s: u64) -> Result<(), TokenError> {
    if iss != ISSUER || typ != expected {
        return Err(TokenError::Malformed);
    }
    if exp <= now_s {
        return Err(TokenError::Expired);
    }
    Ok(())
}

/// The `alg` of a JWT's header, without verifying anything (to route a token to rxferrix's own verifier or to an
/// external issuer's).
pub fn header_alg(token: &str) -> Option<String> {
    let header = token.split('.').next()?;
    let json = BASE64URL_NOPAD.decode(header.as_bytes()).ok()?;
    let v: serde_json::Value = serde_json::from_slice(&json).ok()?;
    v.get("alg")?.as_str().map(str::to_string)
}

/// Claims of an access token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessClaims {
    pub iss: String,
    pub typ: String,
    /// `Id<User>`, or `Id<Admin>` when `adm` is true.
    pub sub: String,
    /// `Id<Session>`.
    pub sid: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adm: bool,
    /// The session is an impersonation session (an administrator acting as the user).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub imp: bool,
    pub iat: u64,
    pub exp: u64,
}

impl AccessClaims {
    pub fn new(sub: String, sid: String, adm: bool, now_s: u64, ttl_s: u64) -> Self {
        let (iss, typ) = (ISSUER.into(), ACCESS_TYPE.into());
        AccessClaims { iss, typ, sub, sid, adm, imp: false, iat: now_s, exp: now_s + ttl_s }
    }
}

/// Claims of a second-factor token: the first step of a sign-in (password, magic link, OAuth, ...) succeeded for
/// an account that has two-factor authentication, and the session starts once a code is presented with it
/// (`POST /api/auth/mfa/verify`). Short-lived; it grants nothing by itself. `{ iss: "rxferrix", typ: "mfa", sub,
/// adm?, mth, pwd?, iat, exp }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MfaClaims {
    pub iss: String,
    pub typ: String,
    /// `Id<User>`, or `Id<Admin>` when `adm` is true.
    pub sub: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adm: bool,
    /// How the first step was passed (`SignInMethod`'s string form, e.g. `password`, `oauth:github`), for the
    /// `on_sign_in` hook of the session it ends up starting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mth: Option<String>,
    /// A password reset's new password hash, sealed (`super::secretbox`) for the user: it is set once the second
    /// factor is checked, so a reset email alone can't change the password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pwd: Option<String>,
    pub iat: u64,
    pub exp: u64,
}

impl MfaClaims {
    pub fn new(sub: String, adm: bool, mth: Option<String>, now_s: u64, ttl_s: u64) -> Self {
        MfaClaims { iss: ISSUER.into(), typ: MFA_TYPE.into(), sub, adm, mth, pwd: None, iat: now_s, exp: now_s + ttl_s }
    }
}

/// Claims of a device token: proof that this client signed in to an account before, which password sign-ins
/// present so that they are counted on a budget of their own rather than the account's
/// (`super::AuthService::sign_in`). It grants nothing else. `{ iss: "rxferrix", typ: "device", acc, did, iat, exp }`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceClaims {
    pub iss: String,
    pub typ: String,
    /// The account it stands for: a keyed hash of its kind and email ([`Keys::hash_token`]), so the token doesn't
    /// carry the address.
    pub acc: String,
    /// The device's random id: its budget's key.
    pub did: String,
    pub iat: u64,
    pub exp: u64,
}

impl DeviceClaims {
    pub fn new(acc: String, did: String, now_s: u64, ttl_s: u64) -> Self {
        DeviceClaims { iss: ISSUER.into(), typ: DEVICE_TYPE.into(), acc, did, iat: now_s, exp: now_s + ttl_s }
    }
}

/// Why an access token was rejected. The messages are safe to show to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TokenError {
    Malformed,
    BadSignature,
    Expired,
    /// Signed and unexpired, but its session has ended (signed out, revoked or expired).
    SessionEnded,
    /// An external token (not HS256) whose `iss` is not a configured JWT provider (`super::jwt`).
    UnknownIssuer,
    /// An external token whose `kid` (or key type) matches no key of the issuer's JWKS, even after a refetch.
    UnknownKey,
    /// An external token with a wrong audience, or no `exp` or user id.
    InvalidClaims,
    /// An external token whose `nbf` is still in the future.
    NotYetValid,
    /// Whether it is good can't be told right now, e.g. because another server is becoming the primary. Nothing is
    /// known against the token.
    Unavailable,
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            TokenError::Malformed => "malformed access token",
            TokenError::BadSignature => "invalid access token signature",
            TokenError::Expired => "access token expired",
            TokenError::SessionEnded => "session has ended",
            TokenError::UnknownIssuer => "unknown token issuer",
            TokenError::UnknownKey => "unknown token signing key",
            TokenError::InvalidClaims => "invalid access token claims",
            TokenError::NotYetValid => "access token not yet valid",
            TokenError::Unavailable => "the access token can't be checked right now",
        })
    }
}

impl std::error::Error for TokenError {}

/// A random URL-safe token with 256 bits of entropy (43 characters).
pub fn random_token() -> String {
    let bytes: [u8; 32] = rand::random();
    BASE64URL_NOPAD.encode(&bytes)
}

/// A uniformly random numeric code of `digits` digits (leading zeros kept).
pub fn random_code(digits: u32) -> String {
    let modulus = 10u64.pow(digits);
    // Rejection sampling: no modulo bias.
    let zone = u64::MAX - (u64::MAX % modulus);
    loop {
        let n: u64 = rand::random();
        if n < zone {
            return format!("{:0width$}", n % modulus, width = digits as usize);
        }
    }
}

/// Constant-time string equality (for secrets of public length).
pub fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

/// SHA-256 PKCE challenge (`S256`) of a verifier.
pub fn pkce_challenge(verifier: &str) -> String {
    use sha2::Digest;
    BASE64URL_NOPAD.encode(&Sha256::digest(verifier.as_bytes()))
}

#[cfg(unix)]
pub(super) fn write_new_secret(path: &Path, contents: &str) -> crate::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    f.write_all(contents.as_bytes())?;
    f.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn write_new_secret(path: &Path, contents: &str) -> crate::Result<()> {
    std::fs::write(path, contents).with_context(|| format!("creating {}", path.display()))
}

#[cfg(unix)]
fn check_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = std::fs::metadata(path)
        // (Its group may read it: a Kubernetes secret is root's, and in the group of who runs the server.)
        && meta.permissions().mode() & 0o037 != 0
    {
        tracing::warn!("auth: {} is open to other users; run `chmod 600` on it", path.display());
    }
}

#[cfg(not(unix))]
fn check_permissions(_: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mfa_tokens_are_their_own_type() {
        let keys = Keys::from_secret(&[7u8; 64]);
        let mfa = keys.sign_mfa(&MfaClaims::new("u1".into(), false, Some("password".into()), 1000, 300));
        let claims = keys.verify_mfa(&mfa, 1200).unwrap();
        assert_eq!((claims.sub.as_str(), claims.adm, claims.mth.as_deref()), ("u1", false, Some("password")));
        assert_eq!(keys.verify_mfa(&mfa, 1300), Err(TokenError::Expired));
        assert_eq!(keys.verify(&mfa, 1200), Err(TokenError::Malformed), "not an access token");
        let access = keys.sign(&AccessClaims::new("u1".into(), "s1".into(), false, 1000, 900));
        assert_eq!(keys.verify_mfa(&access, 1200), Err(TokenError::Malformed), "not a second-factor token");
        assert!(Keys::from_secret(&[8u8; 64]).verify_mfa(&mfa, 1200).is_err(), "another server's key");
    }

    #[test]
    fn sign_and_verify() {
        let keys = Keys::from_secret(&[7u8; 64]);
        let claims = AccessClaims::new("u".into(), "s".into(), false, 1000, 900);
        let token = keys.sign(&claims);
        assert_eq!(keys.verify(&token, 1000).unwrap(), claims);
        assert_eq!(keys.verify(&token, 1900), Err(TokenError::Expired));
        // Another key, a tampered payload, a truncated token and alg=none are all rejected.
        assert_eq!(Keys::from_secret(&[8u8; 64]).verify(&token, 1000), Err(TokenError::BadSignature));
        let parts: Vec<&str> = token.split('.').collect();
        let forged_claims = AccessClaims::new("admin".into(), "s".into(), true, 1000, 900);
        let forged = BASE64URL_NOPAD.encode(&serde_json::to_vec(&forged_claims).unwrap());
        assert_eq!(keys.verify(&format!("{}.{forged}.{}", parts[0], parts[2]), 1000), Err(TokenError::BadSignature));
        assert_eq!(keys.verify(&format!("{}.{}", parts[0], parts[1]), 1000), Err(TokenError::Malformed));
        let none = BASE64URL_NOPAD.encode(br#"{"alg":"none","typ":"JWT"}"#);
        assert_eq!(keys.verify(&format!("{none}.{}.", parts[1]), 1000), Err(TokenError::Malformed));
    }

    #[test]
    fn codes_and_tokens() {
        for _ in 0..100 {
            let c = random_code(6);
            assert_eq!(c.len(), 6);
            assert!(c.chars().all(|ch| ch.is_ascii_digit()));
        }
        assert_eq!(random_token().len(), 43);
        assert_ne!(random_token(), random_token());
        let keys = Keys::from_secret(&[1u8; 64]);
        assert_eq!(keys.hash_token("a"), keys.hash_token("a"));
        assert_ne!(keys.hash_token("a"), Keys::from_secret(&[2u8; 64]).hash_token("a"));
        assert!(ct_eq("abc", "abc") && !ct_eq("abc", "abd") && !ct_eq("abc", "ab"));
        // BASE64URL(SHA256(verifier)), cross-checked with Python's hashlib.
        assert_eq!(
            pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r7wW1gFWFOEjXk"),
            "bwWFMyPfdG9qreDhH2lmftFx_dFeLDalzcT1gb_j68g"
        );
    }

    #[test]
    fn secret_file_is_created_once_with_0600() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("not-yet-created");
        let a = Keys::load_or_create(&dir).unwrap();
        let b = Keys::load_or_create(&dir).unwrap();
        assert_eq!(a.hash_token("x"), b.hash_token("x"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join(SECRET_FILE)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
