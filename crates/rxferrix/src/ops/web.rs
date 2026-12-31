//! Serving the app's own frontend and extra routes from the same binary (docs/operations/deploying.md).
//!
//! ```ignore
//! #[derive(rxferrix::rust_embed::Embed)]
//! #[folder = "../web/dist/"]
//! #[crate_path = "rxferrix::rust_embed"]
//! struct Assets;
//!
//! RxFerrix::new()
//!     .embed_static::<Assets>()                       // or .static_dir("./web/dist") (read at runtime)
//!     .routes(axum::Router::new().route("/webhooks/stripe", post(stripe_webhook)))
//!     .app_routes(axum::Router::new().route("/hooks/payment", post(payment)))   // handlers take `State<App>`
//!     .run()
//! ```
//!
//! **Routing.** RxFerrix's own routes (`/api/*`, `/_/*`, `/metrics`) and the app's [`routes`](WebOptions::routes) come
//! first; static files are the fallback for everything else, and never answer under `/api` or `/_` (those get a
//! plain 404), so they can't shadow the API or the dashboard.
//!
//! **Files.** `GET`/`HEAD` of an existing file serves it; a directory path serves its `index.html`. Any other path is
//! a client-side route and gets the root `index.html` (SPA fallback), unless its last segment has a file extension
//! and the client doesn't accept HTML (a missing `/logo.png` is a 404, not HTML).
//!
//! **Caching.** HTML is `Cache-Control: no-cache` (always revalidated, so a deploy shows up at once); files with a
//! content hash in their name (anything under `assets/`, Vite's output, or a name like `app.3f2a1b9c.js` /
//! `index-D8aSd0Fw.js`) are `public, max-age=31536000, immutable`; everything else is `no-cache`. Every file has an
//! `ETag` (`If-None-Match` → 304).
//!
//! **Precompressed files.** When `<file>.br` or `<file>.gz` exists next to a file and the client accepts that
//! encoding (`Accept-Encoding`), it is served instead with `Content-Encoding` and `Vary: Accept-Encoding` (Brotli
//! preferred).
//!
//! **Compression.** Other text files (scripts, styles, HTML, SVG, JSON, WebAssembly, ..) of 1 KiB to 8 MiB are sent
//! compressed with gzip to clients that accept it. A file is compressed once, by the first request for it, and the copy
//! kept in memory until the file changes. The dashboard's files are sent the same way; nothing else is
//! compressed (the API, stored files, the app's routes).

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Semaphore;

use crate::runtime::App;

/// Looks a file up in an embedded asset bundle (`<A as rust_embed::RustEmbed>::get`).
pub type EmbeddedLookup = fn(&str) -> Option<rust_embed::EmbeddedFile>;

/// Where the frontend's files come from.
#[derive(Clone)]
pub enum StaticFiles {
    /// A directory read at runtime (relative paths are relative to the working directory).
    Dir(PathBuf),
    /// Files embedded in the binary with `rust-embed` ([`crate::RxFerrix::embed_static`]).
    Embedded(EmbeddedLookup),
}

impl std::fmt::Debug for StaticFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StaticFiles::Dir(d) => f.debug_tuple("Dir").field(d).finish(),
            StaticFiles::Embedded(_) => f.write_str("Embedded"),
        }
    }
}

/// The frontend and the extra routes of a server (`RxFerrix::static_dir`, `embed_static`, `routes`, `app_routes`).
#[derive(Clone, Debug, Default)]
pub struct WebOptions {
    pub static_files: Option<StaticFiles>,
    /// Extra axum routes (webhooks, custom endpoints), merged with RxFerrix's own. They must not overlap them. Handlers
    /// can take `State<App>`; a router without state becomes one with `router.with_state(())`.
    pub routes: Option<Router<App>>,
}

/// The complete router of a server: RxFerrix's routes, the app's routes, the static frontend as the fallback, and
/// request counting when metrics are enabled.
pub fn router(app: App, web: &WebOptions) -> Router {
    let mut router = crate::server::router(app.clone());
    // RxFerrix's routes count against the path rate limits inside `server::router`; the app's routes and static files
    // get the same middleware here (each request passes through it once).
    use crate::settings::rate_limits::limit_requests;
    if let Some(routes) = &web.routes {
        router = router.merge(
            routes
                .clone()
                .layer(axum::middleware::from_fn_with_state(app.clone(), limit_requests))
                .with_state(app.clone()),
        );
    }
    if let Some(files) = &web.static_files {
        let files = Arc::new(files.clone());
        let fallback = Router::new()
            .fallback(move |request: Request| {
                let files = files.clone();
                async move { serve_static(&files, request.method(), request.uri().path(), request.headers()).await }
            })
            .layer(axum::middleware::from_fn_with_state(app.clone(), limit_requests))
            .with_state(app.clone());
        router = router.fallback_service(fallback);
    }
    if app.options().ops.metrics.enabled {
        router = router.layer(axum::middleware::from_fn_with_state(app, super::metrics::track_requests));
    }
    router
}

/// A file found in the static source.
struct Found {
    len: u64,
    etag: String,
    /// What a compressed copy of it is kept by ([`Copies`]). `None`: it may still be changing, so none is made.
    version: Option<String>,
    content: Content,
}

/// A file's bytes. One in a directory is read once it is known to be sent, from the file its `ETag` was made of: another
/// may have been put in its place since.
enum Content {
    Bytes(Bytes),
    File(tokio::fs::File),
}

impl Content {
    /// `len` is what is expected, and `most` how much is read of a file that has grown since.
    async fn read(self, len: u64, most: u64) -> std::io::Result<Bytes> {
        match self {
            Content::Bytes(data) => Ok(data),
            Content::File(mut from) => {
                // From the start, also after a [`Content::share`] was read.
                from.rewind().await?;
                let mut data = Vec::with_capacity(len as usize);
                from.take(most).read_to_end(&mut data).await?;
                Ok(data.into())
            }
        }
    }

    /// The same contents, for another to read; not both at the same time.
    async fn share(&self) -> std::io::Result<Content> {
        Ok(match self {
            Content::Bytes(data) => Content::Bytes(data.clone()),
            Content::File(from) => Content::File(from.try_clone().await?),
        })
    }
}

fn not_found() -> Response {
    (StatusCode::NOT_FOUND, [(header::CACHE_CONTROL, "no-store")], "not found").into_response()
}

/// Percent-decode a URL path; `None` for invalid UTF-8.
fn percent_decode(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// A request path as the file server reads it ([`relative_path`]): percent-decoded, without empty and `.` segments.
/// `//downloads/x`, `/./downloads/x` and `/%64ownloads/x` all serve the file of `/downloads/x`, so whatever decides
/// by path prefix (the path rate limits) must look at this form, or each spelling gets past it. A path that is
/// already in this form is returned as is; one that can't be decoded or leaves the root (never served) too.
pub(crate) fn canonical_path(path: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    let plain = !path.contains('%') && !path.contains("//") && !path.contains("/./") && !path.ends_with("/.");
    if plain && path.starts_with('/') {
        return Cow::Borrowed(path);
    }
    let Some(decoded) = percent_decode(path) else { return Cow::Borrowed(path) };
    let mut out = String::with_capacity(decoded.len() + 1);
    for segment in decoded.split('/') {
        match segment {
            "" | "." => {}
            ".." => return Cow::Borrowed(path),
            segment => {
                out.push('/');
                out.push_str(segment);
            }
        }
    }
    if out.is_empty() || decoded.ends_with('/') {
        out.push('/');
    }
    Cow::Owned(out)
}

/// The relative file path for a request path, or `None` if it tries to leave the root.
fn relative_path(path: &str) -> Option<String> {
    let decoded = percent_decode(path)?;
    if decoded.contains(['\\', '\0']) {
        return None;
    }
    let mut parts = Vec::new();
    for c in std::path::Path::new(decoded.trim_start_matches('/')).components() {
        match c {
            Component::Normal(p) => parts.push(p.to_str()?.to_string()),
            Component::CurDir => {}
            _ => return None,
        }
    }
    let mut rel = parts.join("/");
    if rel.is_empty() || decoded.ends_with('/') {
        if !rel.is_empty() {
            rel.push('/');
        }
        rel.push_str("index.html");
    }
    Some(rel)
}

/// Whether a file name carries a content hash: under `assets/`, or a `.`/`-`-separated part of 8+ letters and digits
/// with at least one digit (`app.3f2a1b9c.js`, `index-D8aSd0Fw.js`).
pub fn looks_hashed(rel: &str) -> bool {
    if rel.starts_with("assets/") || rel.contains("/assets/") {
        return true;
    }
    let name = rel.rsplit('/').next().unwrap_or(rel);
    let stem = name.rsplit_once('.').map(|(s, _)| s).unwrap_or(name);
    stem.split(['.', '-']).skip(1).any(|part| {
        (8..=64).contains(&part.len())
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            && part.chars().any(|c| c.is_ascii_digit())
    })
}

fn cache_control(rel: &str) -> &'static str {
    if rel.ends_with(".html") {
        "no-cache"
    } else if looks_hashed(rel) {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    }
}

fn content_type(rel: &str) -> HeaderValue {
    let mime = mime_guess::from_path(rel).first_or_octet_stream();
    let text = mime.type_() == mime_guess::mime::TEXT
        || matches!(mime.subtype().as_str(), "javascript" | "json" | "xml" | "svg+xml" | "manifest+json");
    let value =
        if text && mime.get_param("charset").is_none() { format!("{mime}; charset=utf-8") } else { mime.to_string() };
    HeaderValue::from_str(&value).unwrap_or(HeaderValue::from_static("application/octet-stream"))
}

async fn lookup(files: &StaticFiles, rel: &str) -> Option<Found> {
    match files {
        StaticFiles::Embedded(get) => get(rel).map(embedded),
        StaticFiles::Dir(root) => {
            let file = tokio::fs::File::open(root.join(rel)).await.ok()?;
            let meta = file.metadata().await.ok().filter(|m| m.is_file())?;
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let etag = format!("W/\"{:x}-{mtime:x}\"", meta.len());
            let version = version(&meta, &etag);
            Some(Found { len: meta.len(), content: Content::File(file), etag, version })
        }
    }
}

fn embedded(file: rust_embed::EmbeddedFile) -> Found {
    let hash = data_encoding::HEXLOWER.encode(&file.metadata.sha256_hash()[..16]);
    let etag = format!("\"{hash}\"");
    let data = match file.data {
        Cow::Borrowed(data) => Bytes::from_static(data),
        Cow::Owned(data) => data.into(),
    };
    Found { len: data.len() as u64, version: Some(etag.clone()), etag, content: Content::Bytes(data) }
}

/// Tells a file's contents apart in more cases than its `ETag` does: tools that set modification times (`rsync -t`,
/// reproducible builds) can put a file of the same length and time in its place. And two writes within one tick of the
/// file system's clock leave the same time, so a file changed just now has no version yet. Nor has any where the system
/// doesn't say more than the `ETag` does.
fn version(meta: &std::fs::Metadata, etag: &str) -> Option<String> {
    if meta.modified().ok()?.elapsed().ok()? < SETTLED {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(format!("{etag} {} {} {} {}", meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()))
    }
    #[cfg(not(unix))]
    {
        let _ = etag;
        None
    }
}

fn accepts(headers: &HeaderMap, coding: &str) -> bool {
    let mut any = false;
    let values = headers.get_all(header::ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok());
    for item in values.flat_map(|v| v.split(',')) {
        let mut parts = item.split(';');
        let name = parts.next().unwrap_or("").trim();
        let q_zero = parts.any(|p| {
            let q = p.trim().strip_prefix(['q', 'Q']).and_then(|p| p.trim_start().strip_prefix('='));
            q.is_some_and(|q| q.trim().parse::<f32>().is_ok_and(|q| q == 0.0))
        });
        // What is said about the coding itself counts, whatever `*` says.
        if name.eq_ignore_ascii_case(coding) {
            return !q_zero;
        }
        any |= name == "*" && !q_zero;
    }
    any
}

fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let strip = |t: &str| t.trim().trim_start_matches("W/").to_string();
    headers.get_all(header::IF_NONE_MATCH).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).any(|t| {
        let t = t.trim();
        t == "*" || strip(t) == strip(etag)
    })
}

/// How long a file must have been left alone for a compressed copy of it to be kept ([`version`]).
const SETTLED: Duration = Duration::from_secs(2);
/// Smaller files gain nothing worth having; larger ones would take long to compress, and much of the memory for copies.
const COMPRESSED: std::ops::RangeInclusive<u64> = 1 << 10..=8 << 20;
/// The memory all copies may take.
const COPIES_SIZE: usize = 32 << 20;
/// What a copy takes besides its bytes, roughly. A file that isn't worth compressing is remembered at this price.
const COPY_OVERHEAD: usize = 1 << 10;
/// A copy unused for this long makes room for others. Others stay, and new files are sent as they are: if they took
/// turns, files would be compressed again and again.
const COPY_IDLE: Duration = Duration::from_secs(600);
/// How many files are compressed at once: the first visit after a start asks for all of a page's files.
const COMPRESSING: usize = 2;
/// How many files wait for that or are compressed, each of them open. More are sent as they are meanwhile.
const QUEUED: usize = 64;

/// Whether files of this name are text, or compress as well as text does. Images, fonts and archives are compressed
/// already.
fn compressible(place: &Path) -> bool {
    const EXTENSIONS: &str = "js mjs cjs css html htm svg json map webmanifest wasm txt md xml rss atom";
    let extension = place.extension().and_then(|e| e.to_str()).unwrap_or("");
    EXTENSIONS.split(' ').any(|e| extension.eq_ignore_ascii_case(e))
}

/// The gzip of `data`, unless it isn't clearly smaller.
fn gzip(data: &[u8]) -> Option<Bytes> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).ok()?;
    let copy = encoder.finish().ok()?;
    (copy.len() <= data.len() / 10 * 9).then(|| Bytes::from(copy.into_boxed_slice()))
}

/// A file's gzip, once it is made (`Ok(None)`: not worth it). `Err`: it couldn't be made.
type Compressed = Shared<BoxFuture<'static, Result<Option<Bytes>, ()>>>;

/// The compressed copies of static files, by where the file is. One per file: a changed file's takes the old one's
/// place, and is told from it by its [`version`].
struct Copies {
    kept: Mutex<Kept>,
    turns: Semaphore,
    queue: Semaphore,
}

#[derive(Default)]
struct Kept {
    copies: HashMap<PathBuf, Entry>,
    /// The sum of the copies' sizes.
    size: usize,
}

struct Entry {
    version: String,
    gzip: Compressed,
    /// While the copy is being made, that of the file: it is in memory until then.
    size: usize,
    used: Instant,
}

/// One for the process: a server that changes roles sets up its router again (`ops::cluster`).
static COPIES: std::sync::LazyLock<Copies> = std::sync::LazyLock::new(Copies::new);

impl Copies {
    fn new() -> Copies {
        Copies { kept: Mutex::default(), turns: Semaphore::new(COMPRESSING), queue: Semaphore::new(QUEUED) }
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn find(&self, place: &Path, version: &str) -> Option<Compressed> {
        self.kept().find(place, version)
    }

    /// Have `file`, which is at `place`, read and compressed, unless there is no room for it or too many are waiting. That
    /// goes on if the request that asked for it goes away: others may be waiting for the same copy. (It is read here and
    /// not by each request, or many at once would each hold the whole file.)
    async fn make(&'static self, place: &Path, version: &str, file: &Found) -> Option<Compressed> {
        // Before the file is opened once more.
        let queued = self.queue.try_acquire().ok()?;
        let (content, len) = (file.content.share().await.ok()?, file.len);
        let mut kept = self.kept();
        // Another request may have begun since this one looked.
        if let Some(gzip) = kept.find(place, version) {
            return Some(gzip);
        }
        kept.remove(place);
        let size = len as usize + COPY_OVERHEAD;
        if kept.size + size > COPIES_SIZE {
            let idle = kept.copies.iter().filter(|(_, copy)| copy.used.elapsed() > COPY_IDLE);
            for place in idle.map(|(place, _)| place.clone()).collect::<Vec<_>>() {
                kept.remove(&place);
            }
            if kept.size + size > COPIES_SIZE {
                return None;
            }
        }
        let (at, of) = (place.to_path_buf(), version.to_string());
        let made = tokio::spawn(async move {
            let _queued = queued;
            let _turn = self.turns.acquire().await.ok()?;
            // Another length: it is being written to.
            let data = content.read(len, len + 1).await.ok().filter(|data| data.len() as u64 == len)?;
            let copy = tokio::task::spawn_blocking(move || gzip(&data)).await.ok()?;
            self.kept().resize(&at, &of, copy.as_ref().map_or(0, Bytes::len) + COPY_OVERHEAD);
            Some(copy)
        });
        let gzip = async move { made.await.ok().flatten().ok_or(()) }.boxed().shared();
        let entry = Entry { version: version.to_string(), gzip: gzip.clone(), size, used: Instant::now() };
        kept.copies.insert(place.to_path_buf(), entry);
        kept.size += size;
        Some(gzip)
    }

    /// Wait for a copy. One that couldn't be made is forgotten, so that a later request tries again.
    async fn wait(&self, place: &Path, version: &str, gzip: Compressed) -> Option<Bytes> {
        if let Ok(copy) = gzip.await {
            return copy;
        }
        let mut kept = self.kept();
        if kept.copies.get(place).is_some_and(|copy| copy.version == version) {
            kept.remove(place);
        }
        None
    }
}

impl Kept {
    fn find(&mut self, place: &Path, version: &str) -> Option<Compressed> {
        let copy = self.copies.get_mut(place).filter(|copy| copy.version == version)?;
        copy.used = Instant::now();
        Some(copy.gzip.clone())
    }

    fn remove(&mut self, place: &Path) {
        if let Some(copy) = self.copies.remove(place) {
            self.size -= copy.size;
        }
    }

    fn resize(&mut self, place: &Path, version: &str, size: usize) {
        if let Some(copy) = self.copies.get_mut(place).filter(|copy| copy.version == version) {
            self.size = self.size - copy.size + size;
            copy.size = size;
        }
    }
}

/// `data`, or no body for `None` (`HEAD`).
fn send(data: Option<Bytes>, len: u64, etag: &str, coding: Option<&'static str>) -> Response {
    let mut response = Response::new(data.map_or_else(Body::empty, Body::from));
    response.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    with_etag(response, etag, coding)
}

fn not_modified(etag: &str, coding: Option<&'static str>) -> Response {
    with_etag(StatusCode::NOT_MODIFIED.into_response(), etag, coding)
}

fn with_etag(mut response: Response, etag: &str, coding: Option<&'static str>) -> Response {
    let h = response.headers_mut();
    if let Ok(v) = HeaderValue::from_str(etag) {
        h.insert(header::ETAG, v);
    }
    if let Some(coding) = coding {
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static(coding));
    }
    response
}

/// A file as it is found.
async fn send_plain(
    file: Found,
    etag: &str,
    coding: Option<&'static str>,
    headers: &HeaderMap,
    head: bool,
) -> Response {
    if etag_matches(headers, etag) {
        return not_modified(etag, coding);
    }
    if head {
        return send(None, file.len, etag, coding);
    }
    match file.content.read(file.len, u64::MAX).await {
        Ok(data) => {
            let len = data.len() as u64;
            send(Some(data), len, etag, coding)
        }
        Err(_) => not_found(),
    }
}

/// The file at `place` (what its compressed copy is kept under), compressed if that is worth it and the client accepts
/// it.
async fn send_compressed(place: &Path, mut file: Found, headers: &HeaderMap, head: bool) -> Response {
    let plain = file.etag.clone();
    // A client that has the file as it is needs no other form of it.
    if etag_matches(headers, &plain) {
        return not_modified(&plain, None);
    }
    // A part of a file is a part of the file as it is.
    let wanted = COMPRESSED.contains(&file.len) && accepts(headers, "gzip") && !headers.contains_key(header::RANGE);
    if wanted {
        // Weak: another version of the compressor may make other bytes of the same file.
        let etag = format!("W/\"{}-gzip\"", plain.trim_start_matches("W/").trim_matches('"'));
        if etag_matches(headers, &etag) {
            return not_modified(&etag, Some("gzip"));
        }
        if let Some(version) = file.version.take() {
            let mut gzip = COPIES.find(place, &version);
            if gzip.is_none() {
                gzip = COPIES.make(place, &version, &file).await;
            }
            if let Some(gzip) = gzip
                && let Some(copy) = COPIES.wait(place, &version, gzip).await
            {
                let len = copy.len() as u64;
                return send((!head).then_some(copy), len, &etag, Some("gzip"));
            }
        }
    }
    send_plain(file, &plain, None, headers, head).await
}

fn vary(response: &mut Response) {
    response.headers_mut().insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
}

/// Serve `rel` (found as `file`), negotiating a precompressed variant, or else a compressed copy.
async fn respond(files: &StaticFiles, rel: &str, file: Found, headers: &HeaderMap, head: bool) -> Response {
    let mut variant = None;
    let mut varies = compressible(Path::new(rel));
    for (coding, ext) in [("br", "br"), ("gzip", "gz")] {
        let candidate = format!("{rel}.{ext}");
        if let Some(found) = lookup(files, &candidate).await {
            varies = true;
            if variant.is_none() && accepts(headers, coding) {
                variant = Some((coding, found));
            }
        }
    }
    let mut response = match variant {
        Some((coding, found)) => {
            let etag = format!("{}-{coding}\"", found.etag.trim_end_matches('"'));
            send_plain(found, &etag, Some(coding), headers, head).await
        }
        None if compressible(Path::new(rel)) => {
            let place = match files {
                StaticFiles::Dir(root) => root.join(rel),
                StaticFiles::Embedded(_) => PathBuf::from(rel),
            };
            send_compressed(&place, file, headers, head).await
        }
        None => {
            let etag = file.etag.clone();
            send_plain(file, &etag, None, headers, head).await
        }
    };
    if response.status() == StatusCode::NOT_FOUND {
        return response;
    }
    let h = response.headers_mut();
    h.insert(header::CONTENT_TYPE, content_type(rel));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache_control(rel)));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    if varies {
        vary(&mut response);
    }
    response
}

/// A file of the dashboard (`crate::dashboard::assets`), which adds the other headers. axum leaves out the body for
/// `HEAD`.
#[cfg(feature = "dashboard")]
pub(crate) async fn dashboard_file(name: &str, file: rust_embed::EmbeddedFile, headers: &HeaderMap) -> Response {
    // Apart from the app's own `index.html`: no static file is ever served under `/_`.
    let place = Path::new("/_").join(name);
    let file = embedded(file);
    if !compressible(&place) {
        let etag = file.etag.clone();
        return send_plain(file, &etag, None, headers, false).await;
    }
    let mut response = send_compressed(&place, file, headers, false).await;
    vary(&mut response);
    response
}

/// Whether `path` belongs to RxFerrix (never served from static files).
fn reserved(path: &str) -> bool {
    path == "/api" || path.starts_with("/api/") || path == "/_" || path.starts_with("/_/")
}

/// The fallback handler: a file, the SPA's `index.html`, or 404.
pub async fn serve_static(files: &StaticFiles, method: &Method, path: &str, headers: &HeaderMap) -> Response {
    if reserved(path) || (method != Method::GET && method != Method::HEAD) {
        return not_found();
    }
    let head = method == Method::HEAD;
    let Some(rel) = relative_path(path) else { return not_found() };
    if let Some(found) = lookup(files, &rel).await {
        return respond(files, &rel, found, headers, head).await;
    }
    let last = rel.rsplit('/').next().unwrap_or("");
    let wants_html = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()).is_some_and(|a| a.contains("text/html"));
    if last.contains('.') && !wants_html {
        return not_found();
    }
    match lookup(files, "index.html").await {
        Some(index) => respond(files, "index.html", index, headers, head).await,
        None => not_found(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths() {
        for (spelling, canonical) in [
            ("/downloads/x.zip", "/downloads/x.zip"),
            ("//downloads/x.zip", "/downloads/x.zip"),
            ("/./downloads//x.zip", "/downloads/x.zip"),
            ("/%64ownloads/x.zip", "/downloads/x.zip"),
            ("/downloads/%2e/x.zip", "/downloads/x.zip"),
            ("/downloads/", "/downloads/"),
            ("//downloads//", "/downloads/"),
            ("/", "/"),
            ("//", "/"),
            ("/a%20b", "/a b"),
            // Never served: left as they are.
            ("/../etc/passwd", "/../etc/passwd"),
            ("/a/%2e%2e/x", "/a/%2e%2e/x"),
            ("/%ff", "/%ff"),
        ] {
            assert_eq!(canonical_path(spelling), canonical, "{spelling}");
            // The file served is the same one.
            if let Some(file) = relative_path(spelling) {
                assert_eq!(relative_path(canonical).as_deref(), Some(file.as_str()), "{spelling}");
            }
        }
        assert_eq!(relative_path("/").as_deref(), Some("index.html"));
        assert_eq!(relative_path("/a/b.js").as_deref(), Some("a/b.js"));
        assert_eq!(relative_path("/docs/").as_deref(), Some("docs/index.html"));
        assert_eq!(relative_path("/a%20b.txt").as_deref(), Some("a b.txt"));
        assert_eq!(relative_path("/../etc/passwd"), None);
        assert_eq!(relative_path("/a/%2e%2e/%2e%2e/x"), None);
        assert_eq!(relative_path("/a\\b"), None);
        assert_eq!(relative_path("/%ff"), None);
        assert!(reserved("/api") && reserved("/api/x") && reserved("/_") && reserved("/_/data"));
        assert!(!reserved("/apiary") && !reserved("/_x"));
    }

    #[test]
    fn hashed_names_and_cache_control() {
        assert!(looks_hashed("assets/index-D8aSd0Fw.js"));
        assert!(looks_hashed("static/app.3f2a1b9c.js"));
        assert!(looks_hashed("index-D8aSd0Fw.css"));
        assert!(!looks_hashed("favicon.ico"));
        assert!(!looks_hashed("robots.txt"));
        assert!(!looks_hashed("my-component.js"));
        assert_eq!(cache_control("index.html"), "no-cache");
        assert_eq!(cache_control("assets/a-12345678.js"), "public, max-age=31536000, immutable");
        assert_eq!(content_type("a.js"), "text/javascript; charset=utf-8");
        assert_eq!(content_type("a.png"), "image/png");
    }

    #[tokio::test]
    async fn a_replaced_file_is_not_sent_with_the_etag_of_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.js");
        std::fs::write(&path, "old").unwrap();
        let files = StaticFiles::Dir(dir.path().to_path_buf());
        let found = lookup(&files, "a.js").await.unwrap();
        let etag = found.etag.clone();
        std::fs::write(dir.path().join("new"), "longer").unwrap();
        std::fs::rename(dir.path().join("new"), &path).unwrap();
        let response = respond(&files, "a.js", found, &HeaderMap::new(), false).await;
        assert_eq!(response.headers()[header::ETAG], etag);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "3");
        assert_eq!(axum::body::to_bytes(response.into_body(), 100).await.unwrap(), "old");
        assert!(lookup(&files, "").await.is_none(), "a directory is no file");
    }

    #[test]
    fn encodings() {
        let mut h = HeaderMap::new();
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip, deflate, br;q=0"));
        assert!(accepts(&h, "gzip") && !accepts(&h, "br"));
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("*"));
        assert!(accepts(&h, "br"));
        assert!(!accepts(&HeaderMap::new(), "gzip"));
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("*, gzip;Q=0.0"));
        assert!(accepts(&h, "br") && !accepts(&h, "gzip"));
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip;q=0.5, *;q=0"));
        assert!(accepts(&h, "gzip") && !accepts(&h, "br"));
    }

    fn copies() -> &'static Copies {
        Box::leak(Box::new(Copies::new()))
    }

    fn found(content: Content, len: usize) -> Found {
        Found { content, len: len as u64, etag: String::new(), version: None }
    }

    async fn make(copies: &'static Copies, place: &Path, version: &str, data: impl Into<Bytes>) -> Option<Compressed> {
        let data = data.into();
        let len = data.len();
        copies.make(place, version, &found(Content::Bytes(data), len)).await
    }

    /// Each has its file open while it waits.
    #[tokio::test]
    async fn few_files_wait_to_be_compressed() {
        let copies = copies();
        let turns = copies.turns.acquire_many(COMPRESSING as u32).await.unwrap();
        let place = |n: usize| PathBuf::from(format!("{n}.js"));
        let text = "some text ".repeat(500);
        let mut waiting = Vec::new();
        for n in 0..QUEUED {
            waiting.push(make(copies, &place(n), "1", text.clone()).await.unwrap());
        }
        assert!(make(copies, &place(QUEUED), "1", text.clone()).await.is_none());
        drop(turns);
        for gzip in waiting {
            assert!(gzip.await.unwrap().is_some());
        }
        assert!(make(copies, &place(QUEUED), "1", text).await.is_some());
    }

    /// No more is read of a file that has grown than it takes to notice.
    #[tokio::test]
    async fn a_file_that_grew_is_not_compressed() {
        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().join("app.js");
        std::fs::write(&place, "some text ".repeat(500)).unwrap();
        let open = async || Content::File(tokio::fs::File::open(&place).await.unwrap());
        assert_eq!(open().await.read(2000, 2001).await.unwrap().len(), 2001);
        let copies = copies();
        assert!(copies.make(&place, "1", &found(open().await, 2000)).await.unwrap().await.is_err());
        assert!(copies.make(&place, "2", &found(open().await, 5000)).await.unwrap().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_file_is_compressed_once() {
        let copies = copies();
        let place = Path::new("a.js");
        let text = Bytes::from("some text ".repeat(500));
        // The request that asked for it first goes away.
        drop(make(copies, place, "1", text.clone()).await.unwrap());
        let made = futures::future::join_all((0..8).map(|_| async {
            let gzip = make(copies, place, "1", text.clone()).await.unwrap();
            copies.wait(place, "1", gzip).await.unwrap()
        }))
        .await;
        assert!(made.iter().all(|copy| copy.as_ptr() == made[0].as_ptr()), "the same copy");
        assert_eq!(copies.kept().size, made[0].len() + COPY_OVERHEAD);

        // Another version takes its place.
        assert!(copies.find(place, "2").is_none());
        let gzip = make(copies, place, "2", "other text ".repeat(500)).await.unwrap();
        let other = copies.wait(place, "2", gzip).await.unwrap();
        assert_ne!(other, made[0]);
        assert!(copies.find(place, "1").is_none());
        assert_eq!(copies.kept().size, other.len() + COPY_OVERHEAD);

        // One that isn't smaller is remembered, not kept.
        let noise: Vec<u8> = (0..200u32).flat_map(|n| *blake3::hash(&n.to_le_bytes()).as_bytes()).collect();
        let place = Path::new("noise.js");
        let gzip = make(copies, place, "1", noise).await.unwrap();
        assert!(copies.wait(place, "1", gzip).await.is_none());
        assert!(copies.find(place, "1").is_some());
        assert_eq!(copies.kept().size, other.len() + 2 * COPY_OVERHEAD);
    }

    #[tokio::test]
    async fn copies_have_a_limit() {
        let copies = copies();
        let text = Bytes::from("some text ".repeat(500));
        let gzip = make(copies, Path::new("a.js"), "1", text.clone()).await.unwrap();
        copies.wait(Path::new("a.js"), "1", gzip).await.unwrap();
        copies.kept().size += COPIES_SIZE;
        assert!(make(copies, Path::new("b.js"), "1", text.clone()).await.is_none(), "no room");
        assert!(copies.find(Path::new("a.js"), "1").is_some(), "it is in use");
        copies.kept().size -= COPIES_SIZE;
        assert!(make(copies, Path::new("b.js"), "1", text).await.is_some());
    }

    /// Who has a file read to be compressed can still send it as it is.
    #[tokio::test]
    async fn a_file_that_does_not_compress_is_sent_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("noise.js");
        let noise: Vec<u8> = (0..200u32).flat_map(|n| *blake3::hash(&n.to_le_bytes()).as_bytes()).collect();
        std::fs::write(&path, &noise).unwrap();
        let hour_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(hour_ago).unwrap();
        let files = StaticFiles::Dir(dir.path().to_path_buf());
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        let responses = (0..4).map(|_| serve_static(&files, &Method::GET, "/noise.js", &headers));
        for response in futures::future::join_all(responses).await {
            assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
            assert_eq!(axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap(), noise);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_changed_just_now_is_sent_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.js");
        let text = "some text ".repeat(500);
        std::fs::write(&path, &text).unwrap();
        let files = StaticFiles::Dir(dir.path().to_path_buf());
        let changed = |at: std::time::SystemTime| {
            std::fs::File::options().write(true).open(&path).unwrap().set_modified(at).unwrap();
        };
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        // (Ahead of the clock, so that it stays recent however long this test takes.)
        let hour = Duration::from_secs(3600);
        for (at, coding) in
            [(std::time::SystemTime::now() + hour, None), (std::time::SystemTime::now() - hour, Some("gzip"))]
        {
            changed(at);
            let response = serve_static(&files, &Method::GET, "/a.js", &headers).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers().get(header::CONTENT_ENCODING).map(|v| v.to_str().unwrap()), coding);
            assert_eq!(response.headers()[header::VARY], "Accept-Encoding");
        }
    }
}
