//! `ctx.storage` in queries ([`QueryStorage`]), mutations ([`MutationStorage`]) and actions ([`ActionStorage`]).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;

use super::StoredFile;
use super::service::{MAX_DIRECT_URL_TTL, StorageService};
use crate::db::query::{MutationDb, QueryDb};
use crate::id::Id;
use crate::runtime::{App, Identity};
use crate::schema::Doc;
use crate::{Result, UserError};

fn not_found(id: Id<StoredFile>) -> crate::Error {
    UserError::new("not_found", format!("File {id} does not exist")).into()
}

/// How a signed URL's expiry is chosen.
#[derive(Clone, Copy)]
enum Expiry {
    /// `now + ttl` (mutations and actions).
    Exact,
    /// `now + ttl` rounded up to a multiple of `ttl` (queries): the same URL for every rerun within one `ttl`
    /// window, so query results stay deterministic and cacheable; valid for between `ttl` and `2·ttl`.
    Bucketed,
}

/// The expiry of a URL signed now for `ttl`, and now (both in seconds since the epoch, by the app's clock). Not the
/// time of a query's snapshot: that is the last commit's, possibly hours ago on a quiet database.
fn expiry(service: &StorageService, ttl: Duration, mode: Expiry) -> Result<(u64, u64)> {
    let max = service.config.max_signed_url_ttl;
    if ttl < Duration::from_secs(1) || ttl > max {
        let message = format!("A signed URL's TTL must be between 1 second and {max:?} (got {ttl:?})");
        return Err(UserError::new("invalid_ttl", message).into());
    }
    let now = (service.now_ms() / 1000.0).floor() as u64;
    let ttl = ttl.as_secs();
    let expires = match mode {
        Expiry::Exact => now + ttl,
        Expiry::Bucketed => (now + ttl).div_ceil(ttl) * ttl,
    };
    Ok((expires, now))
}

/// Options of `get_download_url_with`.
#[derive(Debug, Clone, Default)]
pub struct DownloadOptions {
    attachment: bool,
}

impl DownloadOptions {
    /// Make the browser save the file rather than show it (`Content-Disposition: attachment`, with its name).
    pub fn attachment(mut self) -> Self {
        self.attachment = true;
        self
    }
}

/// A download URL for `file` (see [`QueryStorage::get_download_url`]): presigned to the backend when it can, else a
/// signed URL of this server.
async fn download_url(
    service: &StorageService,
    file: Option<Doc<StoredFile>>,
    ttl: Duration,
    mode: Expiry,
    options: &DownloadOptions,
) -> Result<Option<String>> {
    let (expires, now) = expiry(service, ttl, mode)?;
    let direct = service.presigns_downloads();
    if direct && ttl > MAX_DIRECT_URL_TTL {
        let message = format!("A direct download URL lasts at most {MAX_DIRECT_URL_TTL:?}, S3's limit (got {ttl:?})");
        return Err(UserError::new("invalid_ttl", message).into());
    }
    let Some(file) = file else { return Ok(None) };
    let id = file.id.as_str();
    if direct {
        let expires_in = Duration::from_secs((expires - now).min(MAX_DIRECT_URL_TTL.as_secs()));
        return service.direct_url(&id, &file, expires_in, options.attachment).await;
    }
    let url = service.signed_url(&id, expires);
    Ok(Some(if options.attachment { format!("{url}&download=1") } else { url }))
}

/// `get_url` in private mode.
fn private_storage() -> crate::Error {
    UserError::new("storage_private", "File storage is private: use ctx.storage.get_signed_url(id, ttl)").into()
}

async fn signed_url(
    db: &QueryDb,
    service: &StorageService,
    id: Id<StoredFile>,
    ttl: Duration,
    mode: Expiry,
) -> Result<Option<String>> {
    // Reading the time makes a query's result time-dependent: never answered from the query cache.
    let _ = db.time();
    let (expires, _) = expiry(service, ttl, mode)?;
    Ok(db.get(id).await?.map(|_| service.signed_url(&id.as_str(), expires)))
}

/// `ctx.storage` in a query: deterministic reads only. Both reads are tracked like `ctx.db` reads, so a query using
/// them reruns when the file is deleted.
pub struct QueryStorage {
    db: QueryDb,
    service: Arc<StorageService>,
}

impl QueryStorage {
    pub(crate) fn new(db: QueryDb, service: Arc<StorageService>) -> Self {
        QueryStorage { db, service }
    }

    /// The URL serving the file (`<public url>/api/storage/<id>`), or `None` if it doesn't exist. Stable for a given
    /// id: the id itself is the unguessable capability. In private mode (`StorageConfig::private`) this fails with
    /// the user error `storage_private`: use [`QueryStorage::get_signed_url`].
    pub async fn get_url(&self, id: Id<StoredFile>) -> Result<Option<String>> {
        get_url(&self.db, &self.service, id).await
    }

    /// A signed URL for the file that expires (`<url>?exp=<s>&sig=<hmac>`), or `None` if it doesn't exist; the only
    /// kind of URL that works in private mode. `ttl` is at least 1 second and at most
    /// `StorageConfig::max_signed_url_ttl` (7 days), else the user error `invalid_ttl`.
    ///
    /// **Determinism.** Here the expiry is now plus `ttl`, **rounded up to a multiple of `ttl`**: every rerun within
    /// one `ttl` window returns the same URL (browsers cache it), and it stays valid for between `ttl` and `2·ttl`.
    /// The result depends on the time, so the query is never answered from the query cache. A subscription is only
    /// rerun when data it read changes, not when the URL expires, so choose a `ttl` longer than the page will show
    /// the result, or get fresh URLs from a mutation or an action (exact expiry there).
    pub async fn get_signed_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        signed_url(&self.db, &self.service, id, ttl.into(), Expiry::Bucketed).await
    }

    /// A temporary URL that downloads the file **straight from the storage backend**, or `None` if the file doesn't
    /// exist. With S3 (or a custom store with a [`StorageConfig::signer`](super::StorageConfig::signer)) it is a
    /// presigned URL to the bucket: the bytes don't go through this server, and the bucket can stay private. S3
    /// serves it with the file's content type and name, `inline` only for types safe to show (like this server),
    /// and refuses it once it expires. With local storage it is the same as [`QueryStorage::get_signed_url`], so
    /// app code works with either backend.
    ///
    /// Valid for at least `ttl` (1 second to 7 days, S3's limit: else the user error `invalid_ttl`); in a query, up
    /// to `2·ttl` as with `get_signed_url`. Unlike a signed URL of this server, a presigned URL embeds the time it
    /// was signed, so in a query it changes with every rerun, and the query is never answered from the query cache.
    /// Variants such as `?thumb=` can't be appended to it (the signature covers the whole URL): use `get_signed_url`
    /// for thumbnails. Deleting the file makes the URL fail (404) once its blob is deleted (right after the commit;
    /// with `keep_deleted`, only when the blob is swept: until then a URL handed out earlier keeps working).
    /// With temporary credentials (an STS session, an instance role), the URL stops working when they expire.
    pub async fn get_download_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        self.get_download_url_with(id, ttl.into(), DownloadOptions::default()).await
    }

    /// [`QueryStorage::get_download_url`] with options: `DownloadOptions::default().attachment()`.
    pub async fn get_download_url_with(
        &self,
        id: Id<StoredFile>,
        ttl: impl Into<Duration>,
        options: DownloadOptions,
    ) -> Result<Option<String>> {
        let _ = self.db.time();
        download_url(&self.service, self.db.get(id).await?, ttl.into(), Expiry::Bucketed, &options).await
    }

    /// The file's `_storage` document (sha256, size, content type, ...), or `None`.
    pub async fn get_metadata(&self, id: Id<StoredFile>) -> Result<Option<Doc<StoredFile>>> {
        self.db.get(id).await
    }

    /// The serving URL of `id` without checking that the file exists: plain, or in private mode signed for an hour
    /// (bucketed, see [`QueryStorage::get_signed_url`]). For the dashboard's Files page.
    pub(crate) fn url_unchecked(&self, id: &str) -> String {
        if !self.service.config.private {
            return self.service.file_url(id);
        }
        let ttl = Duration::from_secs(3600).min(self.service.config.max_signed_url_ttl).max(Duration::from_secs(1));
        let _ = self.db.time();
        match expiry(&self.service, ttl, Expiry::Bucketed) {
            Ok((expires, _)) => self.service.signed_url(id, expires),
            Err(_) => self.service.file_url(id),
        }
    }
}

async fn get_url(db: &QueryDb, service: &StorageService, id: Id<StoredFile>) -> Result<Option<String>> {
    if service.config.private {
        return Err(private_storage());
    }
    Ok(db.get(id).await?.map(|_| service.file_url(&id.as_str())))
}

/// `ctx.storage` in a mutation. `delete` is transactional: the document goes away with the mutation's transaction,
/// and the blob is deleted after it commits (never if it rolls back).
pub struct MutationStorage {
    db: MutationDb,
    service: Arc<StorageService>,
    identity: Identity,
}

impl MutationStorage {
    pub(crate) fn new(db: MutationDb, service: Arc<StorageService>, identity: Identity) -> Self {
        MutationStorage { db, service, identity }
    }

    pub(crate) fn service(&self) -> &Arc<StorageService> {
        &self.service
    }

    /// A short-lived (`upload_url_ttl`, default 1 hour), single-use, signed URL to `POST` a file to. The response is
    /// `{ "storageId": "<Id<"_storage">>" }`; the file's `createdBy` is the caller of this mutation.
    pub async fn generate_upload_url(&self) -> Result<String> {
        Ok(self.service.upload_url(self.identity.log_summary()))
    }

    /// See [`QueryStorage::get_url`].
    pub async fn get_url(&self, id: Id<StoredFile>) -> Result<Option<String>> {
        get_url(&self.db, &self.service, id).await
    }

    /// A signed URL valid for exactly `ttl` from now, or `None` if the file doesn't exist. See
    /// [`QueryStorage::get_signed_url`].
    pub async fn get_signed_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        signed_url(&self.db, &self.service, id, ttl.into(), Expiry::Exact).await
    }

    /// A download URL valid for exactly `ttl` from now: see [`QueryStorage::get_download_url`].
    pub async fn get_download_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        self.get_download_url_with(id, ttl.into(), DownloadOptions::default()).await
    }

    /// See [`QueryStorage::get_download_url_with`].
    pub async fn get_download_url_with(
        &self,
        id: Id<StoredFile>,
        ttl: impl Into<Duration>,
        options: DownloadOptions,
    ) -> Result<Option<String>> {
        download_url(&self.service, self.db.get(id).await?, ttl.into(), Expiry::Exact, &options).await
    }

    /// See [`QueryStorage::get_metadata`].
    pub async fn get_metadata(&self, id: Id<StoredFile>) -> Result<Option<Doc<StoredFile>>> {
        self.db.get(id).await
    }

    /// Delete the file: its document now (in this transaction), its blob once the transaction has committed (or, with
    /// `StorageConfig::keep_deleted`, by the orphan sweep once that has passed). Fails with the user error `not_found`
    /// if it doesn't exist.
    pub async fn delete(&self, id: Id<StoredFile>) -> Result<()> {
        if self.db.get(id).await?.is_none() {
            return Err(not_found(id));
        }
        self.db.delete(id).await?;
        if self.service.config.keep_deleted.is_none() {
            let service = self.service.clone();
            self.db.txn().on_commit(move || service.delete_blob_later(id.as_str()));
        }
        Ok(())
    }
}

/// `ctx.storage` in an action: everything a mutation can do (each write in its own transaction), plus storing and
/// reading file contents.
pub struct ActionStorage {
    app: App,
    identity: Identity,
}

impl ActionStorage {
    pub(crate) fn new(app: App, identity: Identity) -> Self {
        ActionStorage { app, identity }
    }

    fn service(&self) -> &Arc<StorageService> {
        self.app.storage()
    }

    /// See [`MutationStorage::generate_upload_url`].
    pub async fn generate_upload_url(&self) -> Result<String> {
        Ok(self.service().upload_url(self.identity.log_summary()))
    }

    async fn metadata(&self, id: Id<StoredFile>) -> Result<Option<Doc<StoredFile>>> {
        let snapshot = self.app.db().snapshot().await?;
        let db = QueryDb::new(crate::db::query::Source::Snapshot(snapshot), self.app.db().catalog().clone());
        db.get(id).await
    }

    /// See [`QueryStorage::get_url`] (read at the latest snapshot).
    pub async fn get_url(&self, id: Id<StoredFile>) -> Result<Option<String>> {
        if self.service().config.private {
            return Err(private_storage());
        }
        Ok(self.metadata(id).await?.map(|_| self.service().file_url(&id.as_str())))
    }

    /// A signed URL valid for exactly `ttl` from now, or `None` if the file doesn't exist. See
    /// [`QueryStorage::get_signed_url`].
    pub async fn get_signed_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        let (expires, _) = expiry(self.service(), ttl.into(), Expiry::Exact)?;
        Ok(self.metadata(id).await?.map(|_| self.service().signed_url(&id.as_str(), expires)))
    }

    /// A download URL valid for exactly `ttl` from now: see [`QueryStorage::get_download_url`].
    pub async fn get_download_url(&self, id: Id<StoredFile>, ttl: impl Into<Duration>) -> Result<Option<String>> {
        self.get_download_url_with(id, ttl.into(), DownloadOptions::default()).await
    }

    /// See [`QueryStorage::get_download_url_with`].
    pub async fn get_download_url_with(
        &self,
        id: Id<StoredFile>,
        ttl: impl Into<Duration>,
        options: DownloadOptions,
    ) -> Result<Option<String>> {
        download_url(self.service(), self.metadata(id).await?, ttl.into(), Expiry::Exact, &options).await
    }

    /// See [`QueryStorage::get_metadata`] (read at the latest snapshot).
    pub async fn get_metadata(&self, id: Id<StoredFile>) -> Result<Option<Doc<StoredFile>>> {
        self.metadata(id).await
    }

    /// Store `bytes` as a new file and return its id. `createdBy` is the action's caller.
    pub async fn store(&self, bytes: impl Into<Bytes>, content_type: Option<&str>) -> Result<Id<StoredFile>> {
        let content_type = match content_type {
            Some(ct) => {
                Some(super::http::validate_content_type(ct).map_err(|m| UserError::new("invalid_content_type", m))?)
            }
            None => None,
        };
        self.service().store_bytes(&self.app, bytes.into(), content_type, self.identity.log_summary(), None).await
    }

    /// The contents of a file, or `None` if it doesn't exist.
    pub async fn get(&self, id: Id<StoredFile>) -> Result<Option<Bytes>> {
        if self.metadata(id).await?.is_none() {
            return Ok(None);
        }
        match self.service().read_blob(&id.as_str(), None).await {
            Ok(result) => Ok(Some(result.bytes().await?)),
            // Deleted between the read of its document and of its blob.
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(anyhow::Error::from(e).context(format!("reading file {id}"))),
        }
    }

    /// Delete the file (its document in its own transaction, then its blob). Fails with `not_found` if it doesn't
    /// exist.
    pub async fn delete(&self, id: Id<StoredFile>) -> Result<()> {
        let txn = self.app.db().begin_write().await?;
        let db = MutationDb::new(txn.clone());
        if db.get(id).await?.is_none() {
            txn.rollback();
            return Err(not_found(id));
        }
        db.delete(id).await?;
        txn.commit_with(|_, _| Ok(())).await?;
        if self.service().config.keep_deleted.is_some() {
            return Ok(()); // the orphan sweep deletes the blob once `keep_deleted` has passed
        }
        self.service().delete_blob(&id.as_str()).await
    }
}
