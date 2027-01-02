//! [`StorageService`]: the blob store of an [`App`] (`app.storage()`), upload URL signing, signed file URLs,
//! streaming writes with hashing and a size limit, the `_storage` document writes, the thumbnail cache, and the
//! orphan sweep.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use axum::body::Bytes;
use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, Stream, StreamExt};
use hmac::{Hmac, KeyInit, Mac};
use object_store::path::Path as ObjectPath;
use object_store::signer::{SignedUrlOptions, Signer};
use object_store::{GetOptions, GetRange, GetResult, ObjectStore, ObjectStoreExt, PutPayload, WriteMultipart};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::config::{StorageConfig, upload_rule};
use super::thumbs::{ThumbError, ThumbSpec};
use super::{StoredFile, UsedUpload};
use crate::auth::rate_limit::RateLimiter;
use crate::id::{DocId, Id};
use crate::runtime::App;
use crate::schema::Table;

/// Bodies up to this size are buffered and written with one `put`; larger ones use a multipart upload.
const SINGLE_PUT_MAX: usize = 8 * 1024 * 1024;
/// Part size of multipart uploads (S3 needs at least 5 MiB per part but the last).
const PART_SIZE: usize = 8 * 1024 * 1024;
/// Parts uploaded concurrently per multipart upload.
const PART_CONCURRENCY: usize = 4;

/// The table that earlier versions had for [`UsedUpload`].
const EARLIER_USED_TOKENS: &str = "_storage_used_upload_tokens";
/// Expired [`UsedUpload`]s that an upload deletes at most.
const MAX_PURGED: usize = 100;

/// The claims of an upload URL's token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct UploadToken {
    /// Random nonce (128 bits, base64url): makes the token single-use.
    pub n: String,
    /// Expiry, seconds since the epoch.
    pub e: u64,
    /// Who generated the URL (`Identity::log_summary`), recorded as the file's `createdBy`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub b: Option<String>,
}

/// Why an upload token was refused. The messages are safe to show to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenProblem {
    Invalid,
    Expired,
    Used,
    InProgress,
}

impl TokenProblem {
    pub(crate) fn code(self) -> &'static str {
        match self {
            TokenProblem::Invalid => "invalid_upload_url",
            TokenProblem::Expired => "upload_url_expired",
            TokenProblem::Used => "upload_url_used",
            TokenProblem::InProgress => "upload_in_progress",
        }
    }

    pub(crate) fn status(self) -> u16 {
        match self {
            TokenProblem::InProgress => 409,
            _ => 403,
        }
    }
}

impl fmt::Display for TokenProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TokenProblem::Invalid => "The upload URL is invalid",
            TokenProblem::Expired => "The upload URL has expired; generate a new one",
            TokenProblem::Used => "The upload URL has already been used; generate a new one",
            TokenProblem::InProgress => "An upload with this URL is already in progress",
        })
    }
}

/// Why writing a blob failed.
#[derive(Debug)]
pub(crate) enum WriteError {
    /// More than the allowed size was sent.
    TooLarge,
    /// The request body failed (e.g. the client disconnected).
    Body(String),
    /// The object store failed.
    Store(anyhow::Error),
}

/// Why a signed file URL was refused. The messages are safe to show to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignatureProblem {
    /// Private mode and no signature.
    Required,
    /// Malformed or wrongly signed.
    Invalid,
    Expired,
}

impl SignatureProblem {
    pub(crate) fn code(self) -> &'static str {
        match self {
            SignatureProblem::Required => "signature_required",
            SignatureProblem::Invalid => "invalid_signature",
            SignatureProblem::Expired => "url_expired",
        }
    }
}

impl fmt::Display for SignatureProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SignatureProblem::Required => "Files are private: use a signed URL",
            SignatureProblem::Invalid => "The file URL's signature is invalid",
            SignatureProblem::Expired => "The file URL has expired",
        })
    }
}

/// What [`StorageService::sweep`] did (also the result of the `_storage_sweep` system cron's jobs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(crate = "::rxferrix::__private::ts_rs", rename_all = "camelCase")]
#[non_exhaustive]
pub struct SweepStats {
    /// Blobs looked at.
    #[ts(type = "number")]
    pub scanned: u64,
    /// Blobs deleted because no `_storage` document refers to them.
    #[ts(type = "number")]
    pub deleted: u64,
    /// Cached thumbnails deleted because their file is gone.
    #[ts(type = "number")]
    pub thumbnails: u64,
    /// Blobs (and thumbnails) of deleted files kept for `StorageConfig::keep_deleted`.
    #[ts(type = "number")]
    pub kept: u64,
}

/// The longest a direct download URL (`get_download_url` with a presigning backend) can last: S3's limit.
pub const MAX_DIRECT_URL_TTL: Duration = Duration::from_secs(7 * 86_400);

/// File storage of an [`App`]: get it with `app.storage()`.
pub struct StorageService {
    pub(crate) config: StorageConfig,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    /// Presigns direct download URLs (`get_download_url`): the S3 store itself, or `StorageConfig::signer`.
    signer: Option<Arc<dyn Signer>>,
    /// The app's clock (the test clock in tests): URL expiries count from it.
    clock: Arc<crate::db::Clock>,
    /// Of upload URLs: the first signs, any of them is accepted (two while the server secret is being replaced).
    keys: Vec<[u8; 32]>,
    /// Of file URLs (`get_signed_url`); derived from `keys`.
    file_url_keys: Vec<[u8; 32]>,
    base_url: String,
    pub(crate) limiter: RateLimiter,
    /// Nonces of upload tokens whose upload is running (a second concurrent upload with one token is refused).
    tokens_in_flight: Mutex<HashSet<String>>,
    /// Blobs being written whose document doesn't exist yet (never swept).
    blobs_in_flight: Mutex<HashSet<DocId>>,
    /// Thumbnails generated at the same time.
    pub(crate) thumbnail_permits: tokio::sync::Semaphore,
    /// The thumbnails that requests are being answered with ([`StorageService::want_thumbnail`]).
    wanted_thumbnails: Mutex<HashMap<(DocId, ThumbSpec), WantedEntry>>,
}

impl fmt::Debug for StorageService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageService").field("store", &self.store.to_string()).field("prefix", &self.prefix).finish()
    }
}

fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn mac(key: &[u8; 32], data: &[u8]) -> Hmac<Sha256> {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(data);
    mac
}

/// (Each compared in constant time.)
fn signed_with_any(keys: &[[u8; 32]], data: &[u8], sig: &[u8]) -> bool {
    keys.iter().any(|key| mac(key, data).verify_slice(sig).is_ok())
}

/// Removes an entry from an in-flight set when dropped.
pub(crate) struct InFlight<'a, T: std::hash::Hash + Eq> {
    set: &'a Mutex<HashSet<T>>,
    value: Option<T>,
}

impl<T: std::hash::Hash + Eq> Drop for InFlight<'_, T> {
    fn drop(&mut self) {
        if let Some(v) = self.value.take() {
            self.set.lock().unwrap_or_else(|e| e.into_inner()).remove(&v);
        }
    }
}

/// What rendering a thumbnail came to, for each request that waited for it.
pub(crate) type Rendered = Result<Bytes, Arc<Result<ThumbError, anyhow::Error>>>;

#[derive(Default)]
struct WantedEntry {
    /// How many requests want it. The entry goes with the last of them.
    requests: usize,
    /// Under way or done. It runs as long as one of the requests waits for it, whichever that is.
    render: Option<Shared<BoxFuture<'static, Rendered>>>,
}

/// One request's interest in a thumbnail ([`StorageService::want_thumbnail`]).
pub(crate) struct WantedThumbnail {
    service: Arc<StorageService>,
    key: (DocId, ThumbSpec),
}

impl WantedThumbnail {
    /// The rendering of this thumbnail that another request started, or else a new one: `start` makes it, or refuses to
    /// (which is this request's own problem: another one may still start it). A failed one is forgotten once it has
    /// failed, so only those that waited for it get the error.
    pub(crate) fn render<E>(
        &self,
        start: impl FnOnce() -> Result<BoxFuture<'static, Rendered>, E>,
    ) -> Result<Shared<BoxFuture<'static, Rendered>>, E> {
        let mut wanted = self.service.wanted_thumbnails();
        let entry = wanted.get_mut(&self.key).expect("the entry stays while a request wants it");
        if let Some(render) = &entry.render {
            return Ok(render.clone());
        }
        let work = start()?;
        let (service, key) = (self.service.clone(), self.key);
        let render = async move {
            let rendered = AssertUnwindSafe(work).catch_unwind().await;
            let rendered =
                rendered.unwrap_or_else(|_| Err(Arc::new(Err(anyhow::anyhow!("rendering a thumbnail panicked")))));
            if rendered.is_err()
                && let Some(entry) = service.wanted_thumbnails().get_mut(&key)
            {
                entry.render = None;
            }
            rendered
        };
        let render = render.boxed().shared();
        entry.render = Some(render.clone());
        Ok(render)
    }
}

impl Drop for WantedThumbnail {
    fn drop(&mut self) {
        let mut wanted = self.service.wanted_thumbnails();
        let last = wanted.get_mut(&self.key).is_some_and(|entry| {
            entry.requests -= 1;
            entry.requests == 0
        });
        let entry = if last { wanted.remove(&self.key) } else { None };
        // Unlocked first: with the entry goes a rendering that nobody waits for any more.
        drop(wanted);
        drop(entry);
    }
}

impl StorageService {
    /// Open the configured backend. `public_url` is the fallback base URL (the auth public URL); `keys`: of upload
    /// URLs, the first of them signs. `fsync`: a local directory syncs each blob to the disk before its upload is answered
    /// (`AppOptions::fsync_commits`).
    pub(crate) fn new(
        data_dir: &std::path::Path,
        config: StorageConfig,
        public_url: Option<&str>,
        keys: Vec<[u8; 32]>,
        clock: Arc<crate::db::Clock>,
        fsync: bool,
    ) -> crate::Result<StorageService> {
        let (store, prefix, signer) = config.build_store(data_dir, fsync)?;
        let base_url = config
            .public_url
            .as_deref()
            .or(public_url)
            .map(|u| u.trim_end_matches('/').to_string())
            .unwrap_or_default();
        let file_url_key = |key: &[u8; 32]| blake3::derive_key("rxferrix storage v1 signed file url HMAC key", key);
        let file_url_keys = keys.iter().map(file_url_key).collect();
        let thumbnail_permits = std::thread::available_parallelism().map_or(2, |n| n.get().clamp(1, 4));
        Ok(StorageService {
            config,
            store,
            prefix,
            signer,
            clock,
            keys,
            file_url_keys,
            base_url,
            limiter: RateLimiter::default(),
            tokens_in_flight: Mutex::new(HashSet::new()),
            blobs_in_flight: Mutex::new(HashSet::new()),
            thumbnail_permits: tokio::sync::Semaphore::new(thumbnail_permits),
            wanted_thumbnails: Mutex::new(HashMap::new()),
        })
    }

    /// The settings this service runs with.
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// The underlying object store (blobs are named `<prefix>/<storage id>`).
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// The key of a file's blob in the object store.
    pub fn blob_path(&self, id: &str) -> ObjectPath {
        if self.prefix.is_empty() { ObjectPath::from(id) } else { ObjectPath::from(format!("{}/{id}", self.prefix)) }
    }

    /// The serving URL of a file: `<public url>/api/storage/<id>` (root-relative without a public URL). Stable: the
    /// id is an unguessable capability, so the URL is the same in every query and needs no signature. (In private
    /// mode it is refused; see [`StorageService::signed_url`].)
    pub fn file_url(&self, id: &str) -> String {
        format!("{}/api/storage/{id}", self.base_url)
    }

    /// A signed file URL valid until `expires` (seconds since the epoch):
    /// `<public url>/api/storage/<id>?exp=<expires>&sig=<base64url HMAC-SHA256(id "\n" expires)>`, keyed by a key
    /// derived from the storage key. Query parameters such as `thumb`, `fit` and `download` may be appended: the
    /// signature covers the file and the expiry, not the variant.
    pub fn signed_url(&self, id: &str, expires: u64) -> String {
        format!("{}?exp={expires}&sig={}", self.file_url(id), self.file_signature(id, expires))
    }

    /// Now, in ms since the epoch, by the app's clock.
    pub(crate) fn now_ms(&self) -> f64 {
        self.clock.now_ms()
    }

    /// Whether `StorageService::direct_url` can presign URLs to the backend (S3, or a store with a
    /// `StorageConfig::signer`). Without, `get_download_url` falls back to a signed URL of this server.
    pub fn presigns_downloads(&self) -> bool {
        self.signer.is_some()
    }

    /// A presigned `GET` URL of the file's blob, straight from the backend, valid for `expires_in` (at most
    /// [`MAX_DIRECT_URL_TTL`], S3's limit). The response headers S3 lets a URL override are set the way this server
    /// serves files: the file's content type, `inline` only for types safe to show (else `attachment`, or always
    /// with `attachment`), the original file name, and caching for at most the URL's lifetime. `None` without a
    /// signer.
    pub(crate) async fn direct_url(
        &self,
        id: &str,
        file: &StoredFile,
        expires_in: Duration,
        attachment: bool,
    ) -> crate::Result<Option<String>> {
        let Some(signer) = &self.signer else { return Ok(None) };
        let content_type = super::http::served_content_type(file.content_type.as_deref());
        let inline = !attachment && super::http::inline_safe(Some(&content_type));
        let disposition = super::http::content_disposition(inline, file.filename.as_deref());
        let cache = format!("private, max-age={}", expires_in.as_secs());
        let options = SignedUrlOptions::default().with_query([
            ("response-cache-control", cache.as_str()),
            ("response-content-disposition", disposition.as_str()),
            ("response-content-type", content_type.as_str()),
        ]);
        let url = signer.signed_url_opts(axum::http::Method::GET, &self.blob_path(id), expires_in, &options).await?;
        Ok(Some(url.to_string()))
    }

    fn file_signature(&self, id: &str, expires: u64) -> String {
        let signed = mac(&self.file_url_keys[0], format!("{id}\n{expires}").as_bytes());
        BASE64URL_NOPAD.encode(&signed.finalize().into_bytes())
    }

    /// Check a request's `exp` / `sig` for file `id` at `now_s` (constant-time comparison). Without either, the
    /// request is fine unless storage is private.
    pub(crate) fn check_signature(
        &self,
        id: &str,
        exp: Option<&str>,
        sig: Option<&str>,
        now_s: u64,
    ) -> Result<Option<u64>, SignatureProblem> {
        let (exp, sig) = match (exp, sig) {
            (None, None) if self.config.private => return Err(SignatureProblem::Required),
            (None, None) => return Ok(None),
            (Some(exp), Some(sig)) => (exp, sig),
            _ => return Err(SignatureProblem::Invalid),
        };
        let expires: u64 = exp.parse().map_err(|_| SignatureProblem::Invalid)?;
        let sig = BASE64URL_NOPAD.decode(sig.as_bytes()).map_err(|_| SignatureProblem::Invalid)?;
        if !signed_with_any(&self.file_url_keys, format!("{id}\n{expires}").as_bytes(), &sig) {
            return Err(SignatureProblem::Invalid);
        }
        if expires <= now_s {
            return Err(SignatureProblem::Expired);
        }
        Ok(Some(expires))
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Thumbnails

    /// The cache directory of a file's thumbnails: `<prefix>/_thumbs/<id>`.
    fn thumbs_dir(&self, id: &str) -> ObjectPath {
        let dir = format!("{}/{id}", super::thumbs::THUMBS_DIR);
        if self.prefix.is_empty() { ObjectPath::from(dir) } else { ObjectPath::from(format!("{}/{dir}", self.prefix)) }
    }

    /// The cache key of one thumbnail variant (`200x200-cover`) of a file.
    pub fn thumbnail_path(&self, id: &str, variant: &str) -> ObjectPath {
        self.thumbs_dir(id).join(variant)
    }

    fn wanted_thumbnails(&self) -> std::sync::MutexGuard<'_, HashMap<(DocId, ThumbSpec), WantedEntry>> {
        self.wanted_thumbnails.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Say that a request wants a thumbnail, *before* looking for it in the cache: a rendering that ends while the
    /// request looks is then still there for it ([`WantedThumbnail::render`]), and isn't done twice.
    pub(crate) fn want_thumbnail(self: &Arc<Self>, file: DocId, spec: ThumbSpec) -> WantedThumbnail {
        let key = (file, spec);
        self.wanted_thumbnails().entry(key).or_default().requests += 1;
        WantedThumbnail { service: self.clone(), key }
    }

    /// A cached thumbnail, if any.
    pub(crate) async fn cached_thumbnail(&self, id: &str, variant: &str) -> crate::Result<Option<Bytes>> {
        match self.store.get(&self.thumbnail_path(id, variant)).await {
            Ok(result) => Ok(Some(result.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(anyhow::Error::from(e).context(format!("reading a thumbnail of {id}"))),
        }
    }

    /// Cache a generated thumbnail (a failure is only logged: it is generated again next time). With
    /// `thumbnail_max_variants`, the file's oldest cached variants are deleted first to stay under it. This runs only
    /// for variants just generated (rate limited, at most a few at once), so the listing it takes is not per request.
    /// Two misses of one file at the same moment may each keep one more variant than the cap; the next miss trims.
    pub(crate) async fn cache_thumbnail(&self, id: &str, variant: &str, bytes: Bytes) {
        if let Some(max) = self.config.thumbnail_max_variants
            && let Err(e) = self.evict_thumbnails(id, variant, max).await
        {
            // Not cached rather than over the cap: it is served all the same.
            tracing::warn!("storage: making room for thumbnail {variant} of {id} failed: {e:#}");
            return;
        }
        if let Err(e) = self.store.put(&self.thumbnail_path(id, variant), PutPayload::from(bytes)).await {
            tracing::warn!("storage: caching thumbnail {variant} of {id} failed: {e}");
        }
    }

    /// Delete the oldest cached variants of a file (by last write) until `variant` fits within `max`.
    async fn evict_thumbnails(&self, id: &str, variant: &str, max: usize) -> crate::Result<()> {
        let keep = self.thumbnail_path(id, variant);
        let mut cached: Vec<(i64, ObjectPath)> = Vec::new();
        let mut listing = self.store.list(Some(&self.thumbs_dir(id)));
        while let Some(meta) = listing.next().await {
            let meta = meta.with_context(|| format!("listing the thumbnails of {id}"))?;
            if meta.location != keep {
                cached.push((meta.last_modified.timestamp_millis(), meta.location));
            }
        }
        drop(listing);
        let excess = (cached.len() + 1).saturating_sub(max.max(1));
        if excess == 0 {
            return Ok(());
        }
        cached.sort();
        for (_, path) in cached.into_iter().take(excess) {
            self.delete_object(&path).await.with_context(|| format!("deleting a thumbnail of {id}"))?;
        }
        Ok(())
    }

    /// Delete every cached thumbnail of a file.
    async fn delete_thumbnails(&self, id: &str) -> crate::Result<()> {
        let dir = self.thumbs_dir(id);
        let mut listing = self.store.list(Some(&dir));
        while let Some(meta) = listing.next().await {
            let meta = meta.with_context(|| format!("listing the thumbnails of {id}"))?;
            self.delete_object(&meta.location).await.with_context(|| format!("deleting a thumbnail of {id}"))?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Upload URLs

    /// A new single-use upload URL, valid for `config.upload_url_ttl`; `created_by` becomes the file's `createdBy`.
    pub(crate) fn upload_url(&self, created_by: Option<String>) -> String {
        let nonce: [u8; 16] = rand::random();
        let claims = UploadToken {
            n: BASE64URL_NOPAD.encode(&nonce),
            e: now_s() + self.config.upload_url_ttl.as_secs().max(1),
            b: created_by,
        };
        format!("{}/api/storage/upload?token={}", self.base_url, self.sign(&claims))
    }

    pub(crate) fn sign(&self, claims: &UploadToken) -> String {
        let payload = BASE64URL_NOPAD.encode(&serde_json::to_vec(claims).expect("claims serialize"));
        let sig = mac(&self.keys[0], payload.as_bytes()).finalize().into_bytes();
        format!("{payload}.{}", BASE64URL_NOPAD.encode(&sig))
    }

    /// Check an upload token's signature (in constant time) and expiry.
    pub(crate) fn verify(&self, token: &str) -> Result<UploadToken, TokenProblem> {
        let (payload, sig) = token.split_once('.').ok_or(TokenProblem::Invalid)?;
        let sig = BASE64URL_NOPAD.decode(sig.as_bytes()).map_err(|_| TokenProblem::Invalid)?;
        if !signed_with_any(&self.keys, payload.as_bytes(), &sig) {
            return Err(TokenProblem::Invalid);
        }
        let json = BASE64URL_NOPAD.decode(payload.as_bytes()).map_err(|_| TokenProblem::Invalid)?;
        let claims: UploadToken = serde_json::from_slice(&json).map_err(|_| TokenProblem::Invalid)?;
        if claims.e <= now_s() {
            return Err(TokenProblem::Expired);
        }
        Ok(claims)
    }

    /// Reserve a verified token for one upload: refused when it was already used or another upload with it is
    /// running. The reservation ends when the guard drops; the token is only marked used when the file's document is
    /// committed ([`StorageService::insert_file`]), so a failed upload can be retried with the same URL.
    pub(crate) async fn claim(&self, app: &App, token: &UploadToken) -> Result<InFlight<'_, String>, TokenProblem> {
        if !self.tokens_in_flight.lock().unwrap_or_else(|e| e.into_inner()).insert(token.n.clone()) {
            return Err(TokenProblem::InProgress);
        }
        let guard = InFlight { set: &self.tokens_in_flight, value: Some(token.n.clone()) };
        let used = async {
            let nonce = token.n.clone();
            app.read(|db| async move { token_used(&db, &nonce).await }).await
        }
        .await;
        match used {
            Ok(false) => Ok(guard),
            Ok(true) => Err(TokenProblem::Used),
            Err(e) => {
                tracing::error!("storage: checking an upload token failed: {e:#}");
                Err(TokenProblem::Invalid)
            }
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Blobs

    /// A fresh storage id, protected from the sweep until the guard drops.
    pub(crate) fn new_id(&self, app: &App) -> crate::Result<(DocId, InFlight<'_, DocId>)> {
        let table = app.db().catalog().table(StoredFile::NAME)?;
        let id = DocId::new_random(table.number);
        self.blobs_in_flight.lock().unwrap_or_else(|e| e.into_inner()).insert(id);
        Ok((id, InFlight { set: &self.blobs_in_flight, value: Some(id) }))
    }

    /// Stream `body` into the blob of `id`, hashing it on the way, and fail with [`WriteError::TooLarge`] as soon as
    /// more than `max` bytes arrive. Returns the hex SHA-256 and the size. The blob only becomes visible in the store
    /// once complete: small bodies are written with one `put`, larger ones with a multipart upload (staged file +
    /// rename for the local filesystem, a multipart upload completed at the end for S3), aborted on failure.
    pub(crate) async fn write_blob<S, E>(&self, id: DocId, mut body: S, max: u64) -> Result<(String, u64), WriteError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: fmt::Display,
    {
        let path = self.blob_path(&id.encode());
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        let mut buffered: Vec<Bytes> = Vec::new();
        let mut buffered_len = 0usize;
        let mut upload: Option<WriteMultipart> = None;
        let result = async {
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|e| WriteError::Body(e.to_string()))?;
                size += chunk.len() as u64;
                if size > max {
                    return Err(WriteError::TooLarge);
                }
                hasher.update(&chunk);
                match &mut upload {
                    Some(w) => {
                        w.wait_for_capacity(PART_CONCURRENCY).await.map_err(|e| WriteError::Store(e.into()))?;
                        w.put(chunk);
                    }
                    None => {
                        buffered_len += chunk.len();
                        buffered.push(chunk);
                        if buffered_len >= SINGLE_PUT_MAX {
                            let parts =
                                self.store.put_multipart(&path).await.map_err(|e| WriteError::Store(e.into()))?;
                            let mut w = WriteMultipart::new_with_chunk_size(parts, PART_SIZE);
                            for b in buffered.drain(..) {
                                w.put(b);
                            }
                            upload = Some(w);
                        }
                    }
                }
            }
            Ok(())
        }
        .await;
        match (result, upload) {
            (Ok(()), Some(w)) => {
                w.finish().await.map_err(|e| WriteError::Store(e.into()))?;
            }
            (Ok(()), None) => {
                let payload: PutPayload = buffered.into_iter().collect();
                self.store.put(&path, payload).await.map_err(|e| WriteError::Store(e.into()))?;
            }
            (Err(e), Some(w)) => {
                if let Err(abort) = w.abort().await {
                    tracing::warn!("storage: aborting the upload of {id} failed: {abort}");
                }
                return Err(e);
            }
            (Err(e), None) => return Err(e),
        }
        Ok((HEXLOWER.encode(&hasher.finalize()), size))
    }

    /// Read a blob, optionally a byte range of it.
    pub(crate) async fn read_blob(
        &self,
        id: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> object_store::Result<GetResult> {
        let options = GetOptions { range: range.map(GetRange::Bounded), ..Default::default() };
        self.store.get_opts(&self.blob_path(id), options).await
    }

    /// Delete an object; a missing one is fine.
    async fn delete_object(&self, path: &object_store::path::Path) -> object_store::Result<()> {
        match self.store.delete(path).await {
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            result => result,
        }
    }

    /// Delete a blob and its cached thumbnails (missing ones are fine).
    pub(crate) async fn delete_blob(&self, id: &str) -> crate::Result<()> {
        self.delete_object(&self.blob_path(id)).await.with_context(|| format!("deleting the blob of file {id}"))?;
        self.delete_thumbnails(id).await
    }

    /// Delete everything stored under `sub`, a directory below this storage's place (`crate::orgs`).
    pub(crate) async fn delete_under(&self, sub: &str) -> crate::Result<()> {
        let path = if self.prefix.is_empty() { sub.to_string() } else { format!("{}/{sub}", self.prefix) };
        crate::ops::upload::delete_under(&self.store, &ObjectPath::from(path)).await
    }

    /// Delete a blob in the background (after the deleting transaction committed). A failure is logged; the sweep
    /// removes the blob later.
    pub(crate) fn delete_blob_later(self: &Arc<Self>, id: String) {
        let this = self.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    if let Err(e) = this.delete_blob(&id).await {
                        tracing::warn!("storage: {e:#} (the orphan sweep will retry)");
                    }
                });
            }
            Err(_) => tracing::warn!("storage: no runtime to delete the blob of {id}; the orphan sweep will remove it"),
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Documents

    /// Insert the `_storage` document of a blob that has been written, in its own transaction. With `token`, the
    /// token is marked used in the same transaction (failing with [`TokenProblem::Used`] if it already was).
    pub(crate) async fn insert_file(
        &self,
        app: &App,
        id: DocId,
        file: &StoredFile,
        token: Option<&UploadToken>,
    ) -> crate::Result<Result<Id<StoredFile>, TokenProblem>> {
        let table = app.db().catalog().table(StoredFile::NAME)?.clone();
        let Value::Object(fields) = serde_json::to_value(file)? else { anyhow::bail!("StoredFile is not an object") };
        let txn = app.db().begin_write().await?;
        if let Some(token) = token {
            let db = crate::db::query::MutationDb::new(txn.clone());
            if token_used(&db, &token.n).await? {
                txn.rollback();
                return Ok(Err(TokenProblem::Used));
            }
            // An index seek: nearly always there is nothing to delete.
            let expired = db
                .query::<UsedUpload>()
                .with_index(UsedUpload::by_expires_at, |q| q.lt(UsedUpload::expires_at, now_s() as f64));
            for used in expired.take(MAX_PURGED).await? {
                db.delete(used.id).await?;
            }
            db.insert(UsedUpload { nonce: token.n.clone(), expires_at: token.e as f64 }).await?;
        }
        txn.with_state(|s| {
            s.insert_with_id(&table, id, fields, |doc| {
                crate::private::validate_doc::<StoredFile>(&Value::Object(doc.clone())).map_err(|e| {
                    anyhow::anyhow!("inserted document {id} does not match table `{}`: {e}", StoredFile::NAME)
                })
            })
        })?;
        txn.commit_with(|_, _| Ok(())).await.context("committing the file's document")?;
        Ok(Ok(Id::from_doc_id(id)))
    }

    /// Write `bytes` as a new file (no upload URL involved): the blob, then its document.
    pub(crate) async fn store_bytes(
        &self,
        app: &App,
        bytes: Bytes,
        content_type: Option<String>,
        created_by: Option<String>,
        filename: Option<String>,
    ) -> crate::Result<Id<StoredFile>> {
        let (id, _guard) = self.new_id(app)?;
        let stream = futures::stream::iter([Ok::<_, std::convert::Infallible>(bytes)]);
        let (sha256, size) = match self.write_blob(id, stream, u64::MAX).await {
            Ok(v) => v,
            Err(WriteError::Store(e)) => return Err(e.context("storing a file")),
            Err(e) => anyhow::bail!("storing a file failed: {e:?}"),
        };
        let file = StoredFile { sha256, size, content_type, created_by, filename };
        app.spread_file(id, size).await;
        match self.insert_file(app, id, &file, None).await {
            Ok(Ok(id)) => Ok(id),
            Ok(Err(problem)) => anyhow::bail!("{problem}"),
            Err(e) => {
                self.delete_blob_of(id, &e).await;
                Err(e)
            }
        }
    }

    /// The document of this blob could not be inserted. (Unless that isn't known: then it stays for the sweep.)
    pub(crate) async fn delete_blob_of(&self, id: DocId, e: &crate::Error) {
        if !e.is::<crate::error::Unconfirmed>() {
            self.delete_blob(&id.encode()).await.ok();
        }
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Sweep

    /// Delete blobs that no `_storage` document refers to: left behind by a crash between an upload and its
    /// document, or by a failed post-commit delete; and cached thumbnails (`_thumbs/<id>/…`) whose file is gone.
    /// Blobs and thumbnails younger than `config.orphan_grace`, blobs being uploaded and keys that aren't storage ids
    /// are left alone. Runs as the system cron `_storage_sweep`.
    pub async fn sweep(&self, app: &App) -> crate::Result<SweepStats> {
        let prefix = (!self.prefix.is_empty()).then(|| ObjectPath::from(self.prefix.as_str()));
        let table_number = app.db().catalog().table(StoredFile::NAME)?.number;
        // The app's clock (the wall clock, moved forward by `TestApp::advance_time` in tests).
        let cutoff_ms = app.db().clock().now_ms() as i64 - self.config.orphan_grace.as_millis() as i64;
        let mut stats = SweepStats::default();
        let mut listing = self.store.list(prefix.as_ref());
        // (file id, key, is a thumbnail, written at ms)
        let mut candidates: Vec<(DocId, ObjectPath, bool, i64)> = Vec::new();
        let thumbs_root = format!("{}/", super::thumbs::THUMBS_DIR);
        while let Some(meta) = listing.next().await {
            let meta = meta.context("listing stored blobs")?;
            stats.scanned += 1;
            // Direct children of the prefix named like a storage id, and `_thumbs/<storage id>/<variant>`.
            let location = meta.location.as_ref();
            let relative = if self.prefix.is_empty() {
                Some(location)
            } else {
                location.strip_prefix(&format!("{}/", self.prefix))
            };
            let Some(relative) = relative else { continue };
            let (name, thumbnail) = match relative.strip_prefix(&thumbs_root) {
                Some(rest) => match rest.split_once('/') {
                    Some((id, variant)) if !variant.contains('/') => (id, true),
                    _ => continue,
                },
                None if !relative.contains('/') => (relative, false),
                None => continue,
            };
            let Ok(id) = DocId::decode(name) else { continue };
            if id.table_number() != table_number || meta.last_modified.timestamp_millis() > cutoff_ms {
                continue;
            }
            candidates.push((id, meta.location, thumbnail, meta.last_modified.timestamp_millis()));
        }
        // With `keep_deleted`, an orphan is kept until that long after its file was deleted (or, if no deletion is
        // recorded, e.g. a file written after the point a restore went back to, after it was written).
        let now_ms = app.db().clock().now_ms();
        let keep_cutoff_ms = self.config.keep_deleted.map(|keep| now_ms - keep.as_secs_f64() * 1000.0);
        for chunk in candidates.chunks(500) {
            let snapshot = app.db().snapshot().await?;
            let (orphans, kept): (Vec<&(DocId, ObjectPath, bool, i64)>, u64) = snapshot.with_conn(|c| {
                let (mut out, mut kept) = (Vec::new(), 0);
                for entry in chunk {
                    if crate::db::storage::get_document(c, &entry.0.0)?.is_some() {
                        continue;
                    }
                    if let Some(cutoff) = keep_cutoff_ms {
                        let deleted_at: Option<f64> = c
                            .prepare_cached("SELECT deleted_at FROM _storage_deleted WHERE id = ?1")?
                            .query_row([&entry.0.0[..]], |r| r.get(0))
                            .optional()?;
                        if deleted_at.unwrap_or(entry.3 as f64) > cutoff {
                            kept += 1;
                            continue;
                        }
                    }
                    out.push(entry);
                }
                Ok((out, kept))
            })?;
            let ts = snapshot.ts;
            drop(snapshot);
            // A deletion that may still be lost with this server doesn't count.
            app.db().settled(ts).await?;
            stats.kept += kept;
            for (id, path, thumbnail, _) in orphans {
                if self.blobs_in_flight.lock().unwrap_or_else(|e| e.into_inner()).contains(id) {
                    continue;
                }
                match self.delete_object(path).await {
                    Ok(()) if *thumbnail => stats.thumbnails += 1,
                    Ok(()) => stats.deleted += 1,
                    Err(e) => tracing::warn!("storage sweep: deleting {path} failed: {e}"),
                }
            }
        }
        // Deletion times past every use: their blobs were deleted above (one that couldn't be is then kept by its
        // write time instead, and swept later).
        let keep = self.config.keep_deleted.unwrap_or_default().max(self.config.orphan_grace);
        let forget_before = now_ms - keep.as_secs_f64() * 1000.0;
        let forget = |c: &Connection| {
            Ok(c.prepare_cached("DELETE FROM _storage_deleted WHERE deleted_at < ?1")?.execute([forget_before])?)
        };
        app.db().keep_books(forget).await?;
        if stats.deleted > 0 || stats.thumbnails > 0 {
            tracing::info!(
                "storage sweep: deleted {} orphaned blob(s) and {} thumbnail(s) of {} scanned",
                stats.deleted,
                stats.thumbnails,
                stats.scanned
            );
        }
        Ok(stats)
    }
}

async fn token_used(db: &crate::QueryDb, nonce: &str) -> crate::Result<bool> {
    let used =
        db.query::<UsedUpload>().with_index(UsedUpload::by_nonce, |q| q.eq(UsedUpload::nonce, nonce.to_string()));
    Ok(used.first().await?.is_some())
}

/// What an earlier version kept in a table of its own is in [`UsedUpload`]: other servers have that one too. Runs once
/// when the app opens.
pub(crate) async fn ensure_schema(app: &App) -> crate::Result<()> {
    let snapshot = app.db().snapshot().await?;
    let left: Vec<(String, i64)> = snapshot.with_conn(|c| {
        let there = "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)";
        if !c.query_row(there, [EARLIER_USED_TOKENS], |r| r.get::<_, bool>(0))? {
            return Ok(Vec::new());
        }
        let mut stmt =
            c.prepare(&format!("SELECT nonce, expires_at FROM {EARLIER_USED_TOKENS} WHERE expires_at >= ?1"))?;
        let left = stmt.query_map([now_s() as i64], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<_, _>>()?;
        Ok(left)
    })?;
    drop(snapshot);
    if !left.is_empty() {
        app.write(|db| async move {
            for (nonce, expires_at) in left {
                if !token_used(&db, &nonce).await? {
                    db.insert(UsedUpload { nonce, expires_at: expires_at as f64 }).await?;
                }
            }
            Ok(())
        })
        .await?;
    }
    app.db().with_writer(|c| Ok(c.execute_batch(&format!("DROP TABLE IF EXISTS {EARLIER_USED_TOKENS}"))?)).await
}

/// The upload rate limit check for `ip`: `Err(retry_after)` when exhausted.
pub(crate) fn check_upload_rate(service: &StorageService, ip: &str) -> Result<(), Duration> {
    match upload_rule(&service.config) {
        Some(rule) => service.limiter.check("storage_upload", ip, rule),
        None => Ok(()),
    }
}

/// The thumbnail generation rate limit check for `ip` (`StorageConfig::thumbnail_rate_limit`): `Err(retry_after)`
/// when exhausted. Called only when a thumbnail is about to be rendered: neither for cached ones nor by requests that
/// wait for another one's rendering.
pub(crate) fn check_thumbnail_rate(service: &StorageService, ip: &str) -> Result<(), Duration> {
    match service.config.thumbnail_rate_limit {
        Some((burst, per_minute)) => {
            service.limiter.check("storage_thumbnail", ip, crate::auth::rate_limit::Rule { burst, per_minute })
        }
        None => Ok(()),
    }
}

#[cfg(test)]
mod used_upload_tests {
    use super::*;

    #[tokio::test]
    async fn uploads_that_an_earlier_version_recorded_stay_used() {
        let dir = tempfile::tempdir().unwrap();
        let open = async || App::open(dir.path(), crate::AppOptions::default()).await.unwrap();
        let close = async |app: App| {
            app.db().seal().await.unwrap();
            drop(app);
        };
        close(open().await).await;
        let raw = || Connection::open(dir.path().join("data.db")).unwrap();
        let (soon, before) = (now_s() as i64 + 1000, now_s() as i64 - 1000);
        raw()
            .execute_batch(&format!(
                "CREATE TABLE {EARLIER_USED_TOKENS} (nonce TEXT PRIMARY KEY, expires_at INTEGER NOT NULL) WITHOUT ROWID;
                 INSERT INTO {EARLIER_USED_TOKENS} VALUES ('valid', {soon}), ('expired', {before});"
            ))
            .unwrap();
        for _ in 0..2 {
            let app = open().await;
            let used = async |nonce| app.read(|db| async move { token_used(&db, nonce).await }).await.unwrap();
            assert!(used("valid").await && !used("expired").await && !used("other").await);
            close(app).await;
            let left = "SELECT COUNT(*) FROM sqlite_master WHERE name = ?1";
            assert_eq!(raw().query_row(left, [EARLIER_USED_TOKENS], |r| r.get::<_, i64>(0)).unwrap(), 0);
        }
    }
}

#[cfg(test)]
mod wanted_thumbnail_tests {
    use std::convert::Infallible;

    use futures::poll;
    use tokio::sync::oneshot;

    use super::super::thumbs::Fit;
    use super::*;

    const SPEC: ThumbSpec = ThumbSpec { width: 10, height: 10, fit: Fit::Contain };

    fn service() -> (tempfile::TempDir, Arc<StorageService>) {
        let dir = tempfile::tempdir().unwrap();
        let config = StorageConfig::default();
        let service = StorageService::new(dir.path(), config, None, vec![[1; 32]], Default::default(), false).unwrap();
        (dir, Arc::new(service))
    }

    /// A rendering that ends when the sender says how (or panics when it is dropped).
    fn rendering() -> (oneshot::Sender<Rendered>, BoxFuture<'static, Rendered>) {
        let (tx, rx) = oneshot::channel();
        (tx, async move { rx.await.expect("a rendering that panics") }.boxed())
    }

    fn started(wanted: &WantedThumbnail, work: BoxFuture<'static, Rendered>) -> Shared<BoxFuture<'static, Rendered>> {
        wanted.render(|| Ok::<_, Infallible>(work)).unwrap()
    }

    /// The rendering that is there already.
    fn joined(wanted: &WantedThumbnail) -> Shared<BoxFuture<'static, Rendered>> {
        wanted.render(|| -> Result<_, Infallible> { panic!("rendered twice") }).unwrap()
    }

    #[tokio::test]
    async fn a_rendering_is_shared_and_outlives_the_request_that_started_it() {
        let (_dir, service) = service();
        let id = DocId::new_random(1);
        let (first, second, late) =
            (service.want_thumbnail(id, SPEC), service.want_thumbnail(id, SPEC), service.want_thumbnail(id, SPEC));
        let (done, work) = rendering();
        let mut render = started(&first, work);
        assert!(poll!(&mut render).is_pending());
        let waiting = tokio::spawn({
            let render = joined(&second);
            async move { (render.await, second) }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "it waits, with a waker of its own");
        // The first client is gone.
        drop((render, first));
        // Other variants and files have renderings of their own.
        let cover = service.want_thumbnail(id, ThumbSpec { fit: Fit::Cover, ..SPEC });
        let other = service.want_thumbnail(DocId::new_random(1), SPEC);
        for (wanted, bytes) in [(&cover, "cover"), (&other, "other")] {
            let work = async move { Ok(Bytes::from(bytes)) }.boxed();
            assert_eq!(started(wanted, work).await.unwrap(), bytes);
        }
        assert!(done.send(Ok(Bytes::from("thumbnail"))).is_ok(), "the rendering goes on");
        let (rendered, second) = waiting.await.unwrap();
        assert_eq!(rendered.unwrap(), "thumbnail");
        drop(second);
        // One that was still looking in the cache when the rendering ended doesn't start another.
        assert_eq!(joined(&late).await.unwrap(), "thumbnail");
        drop((late, cover, other));
        assert!(service.wanted_thumbnails().is_empty());
    }

    #[tokio::test]
    async fn a_failed_rendering_is_not_remembered() {
        let (_dir, service) = service();
        let id = DocId::new_random(1);
        let (first, second) = (service.want_thumbnail(id, SPEC), service.want_thumbnail(id, SPEC));
        for panics in [false, true] {
            let (done, work) = rendering();
            let (a, b) = (started(&first, work), joined(&second));
            if panics {
                drop(done);
            } else {
                done.send(Err(Arc::new(Ok(ThumbError::Unsupported)))).unwrap();
            }
            for render in [a, b] {
                let e = render.await.unwrap_err();
                assert_eq!(matches!(&*e, Ok(ThumbError::Unsupported)), !panics);
                assert_eq!(e.is_err(), panics);
            }
        }
        // The next one tries again.
        assert_eq!(started(&second, async { Ok(Bytes::from("fine")) }.boxed()).await.unwrap(), "fine");
        drop((first, second));
        assert!(service.wanted_thumbnails().is_empty());
    }

    #[tokio::test]
    async fn a_refused_request_leaves_the_rendering_to_others() {
        let (_dir, service) = service();
        let id = DocId::new_random(1);
        let (refused, allowed) = (service.want_thumbnail(id, SPEC), service.want_thumbnail(id, SPEC));
        assert_eq!(refused.render(|| Err("rate limited")).err(), Some("rate limited"));
        let (done, work) = rendering();
        let render = started(&allowed, work);
        // Now that somebody else renders it, waiting for it is free.
        let waiting = joined(&refused);
        done.send(Ok(Bytes::from("thumbnail"))).unwrap();
        assert_eq!((render.await.unwrap(), waiting.await.unwrap()), ("thumbnail".into(), "thumbnail".into()));
    }

    #[tokio::test]
    async fn a_rendering_that_nobody_waits_for_is_dropped() {
        let (_dir, service) = service();
        let id = DocId::new_random(1);
        let (first, second) = (service.want_thumbnail(id, SPEC), service.want_thumbnail(id, SPEC));
        let (done, work) = rendering();
        let (mut a, mut b) = (started(&first, work), joined(&second));
        assert!(poll!(&mut a).is_pending() && poll!(&mut b).is_pending());
        drop((a, first));
        assert!(!done.is_closed());
        drop((b, second));
        assert!(done.is_closed());
        assert!(service.wanted_thumbnails().is_empty());
    }
}
