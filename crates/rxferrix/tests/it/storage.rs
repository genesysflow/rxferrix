//! File storage over real HTTP: the upload flow (hash, size, content type), single-use and expiring upload URLs,
//! the size limit (413, streamed), serving (ETag/304, ranges, multipart/byteranges over a raw socket, safe headers),
//! signed URLs and private mode, thumbnails (cache, invalidation, decompression bombs), transactional deletes,
//! actions' `store`/`get`, reactivity of `get_url`, the dashboard's admin-only functions, the orphan sweep (and its
//! system cron), rate limits, an in-memory `object_store` backend under a prefix (the same code path as S3), and
//! direct downloads: presigned URLs to an S3-compatible server (a fake that checks SigV4 signatures).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::stream::BoxStream;
use futures::{SinkExt, StreamExt};
use rxferrix::FunctionRef;
use rxferrix::auth::AuthConfig;
use rxferrix::runtime::{AppOptions, Identity};
use rxferrix::storage::object_store::memory::InMemory;
use rxferrix::storage::object_store::path::Path as ObjectPath;
use rxferrix::storage::object_store::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rxferrix::storage::{StorageConfig, StoredFile};
use rxferrix::testing::TestApp;
use rxferrix::{Id, UserError};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Semaphore, watch};
use tokio_tungstenite::tungstenite::Message;

pub mod app {
    use rxferrix::prelude::*;
    use rxferrix::storage::StoredFile;

    #[table(name = "attachments")]
    pub struct Attachment {
        pub name: String,
        pub file: Id<StoredFile>,
    }

    #[mutation]
    pub async fn upload_url(ctx: &MutationCtx) -> Result<String> {
        ctx.storage.generate_upload_url().await
    }

    #[query]
    pub async fn download_url_q(ctx: &QueryCtx, file: Id<StoredFile>, ttl_seconds: u32) -> Result<Option<String>> {
        ctx.storage.get_download_url(file, std::time::Duration::from_secs(ttl_seconds.into())).await
    }

    /// From a mutation; with `attachment`, as a download.
    #[mutation]
    pub async fn download_url_m(
        ctx: &MutationCtx,
        file: Id<StoredFile>,
        ttl_seconds: u32,
        attachment: bool,
    ) -> Result<Option<String>> {
        let ttl = std::time::Duration::from_secs(ttl_seconds.into());
        let options = rxferrix::storage::DownloadOptions::default();
        let options = if attachment { options.attachment() } else { options };
        ctx.storage.get_download_url_with(file, ttl, options).await
    }

    #[internal_action]
    pub async fn download_url_a(ctx: &ActionCtx, file: Id<StoredFile>, ttl_seconds: u32) -> Result<Option<String>> {
        ctx.storage.get_download_url(file, std::time::Duration::from_secs(ttl_seconds.into())).await
    }

    #[mutation]
    pub async fn attach(ctx: &MutationCtx, name: String, file: Id<StoredFile>) -> Result<Id<Attachment>> {
        ctx.db.insert(Attachment { name, file }).await
    }

    #[derive(serde::Serialize, serde::Deserialize, ts_rs::TS)]
    #[serde(rename_all = "camelCase")]
    #[ts(crate = "::rxferrix::__private::ts_rs")]
    pub struct AttachmentView {
        pub name: String,
        pub url: Option<String>,
        pub size: Option<u32>,
    }

    /// Every attachment with its file's URL and size (both `None` once the file is gone).
    #[query]
    pub async fn list(ctx: &QueryCtx) -> Result<Vec<AttachmentView>> {
        let mut out = Vec::new();
        for a in ctx.db.query::<Attachment>().collect().await? {
            let url = ctx.storage.get_url(a.file).await?;
            let size = ctx.storage.get_metadata(a.file).await?.map(|m| m.size as u32);
            out.push(AttachmentView { name: a.name.clone(), url, size });
        }
        Ok(out)
    }

    #[query]
    pub async fn url_of(ctx: &QueryCtx, file: Id<StoredFile>) -> Result<Option<String>> {
        ctx.storage.get_url(file).await
    }

    /// Delete a file, then fail when `fail` (rolling the delete back).
    #[mutation]
    pub async fn delete_file(ctx: &MutationCtx, file: Id<StoredFile>, fail: bool) -> Result<()> {
        ctx.storage.delete(file).await?;
        if fail {
            return Err(UserError::new("nope", "rolled back").into());
        }
        Ok(())
    }

    #[action]
    pub async fn store_text(ctx: &ActionCtx, text: String) -> Result<Id<StoredFile>> {
        ctx.storage.store(text.into_bytes(), Some("text/plain; charset=utf-8")).await
    }

    #[action]
    pub async fn read_text(ctx: &ActionCtx, file: Id<StoredFile>) -> Result<Option<String>> {
        Ok(ctx.storage.get(file).await?.map(|b| String::from_utf8_lossy(&b).into_owned()))
    }

    #[action]
    /// `[url, content type]` (codegen can't inline tuples).
    pub async fn action_meta(ctx: &ActionCtx, file: Id<StoredFile>) -> Result<Vec<Option<String>>> {
        let url = ctx.storage.get_url(file).await?;
        let ct = ctx.storage.get_metadata(file).await?.and_then(|m| m.value.content_type);
        Ok(vec![url, ct])
    }

    #[action]
    pub async fn action_delete(ctx: &ActionCtx, file: Id<StoredFile>) -> Result<()> {
        ctx.storage.delete(file).await
    }

    #[action]
    pub async fn action_upload_url(ctx: &ActionCtx) -> Result<String> {
        ctx.storage.generate_upload_url().await
    }

    #[query]
    pub async fn signed_url_q(ctx: &QueryCtx, file: Id<StoredFile>, ttl_seconds: u32) -> Result<Option<String>> {
        ctx.storage.get_signed_url(file, std::time::Duration::from_secs(ttl_seconds.into())).await
    }

    #[mutation]
    pub async fn signed_url_m(ctx: &MutationCtx, file: Id<StoredFile>, ttl_seconds: u32) -> Result<Option<String>> {
        ctx.storage.get_signed_url(file, std::time::Duration::from_secs(ttl_seconds.into())).await
    }

    #[action]
    pub async fn signed_url_a(ctx: &ActionCtx, file: Id<StoredFile>, ttl_seconds: u32) -> Result<Option<String>> {
        ctx.storage.get_signed_url(file, std::time::Duration::from_secs(ttl_seconds.into())).await
    }
}

struct Server {
    t: TestApp,
    base: String,
    addr: SocketAddr,
    client: reqwest::Client,
}

async fn server_with(storage: StorageConfig) -> Server {
    let options = AppOptions { dev: true, storage, ..Default::default() };
    let t = TestApp::with_options(options).await.unwrap();
    let addr = t.serve().await.unwrap();
    Server { t, base: format!("http://{addr}"), addr, client: reqwest::Client::new() }
}

async fn server() -> Server {
    server_with(StorageConfig::default()).await
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

impl Server {
    /// A URL from the server (root-relative without a public URL) made absolute.
    fn abs(&self, url: &str) -> String {
        if url.starts_with('/') { format!("{}{url}", self.base) } else { url.to_string() }
    }

    async fn upload_url(&self) -> String {
        self.abs(&self.t.mutation::<app::upload_url>(()).await.unwrap())
    }

    async fn post(&self, url: &str, body: impl Into<reqwest::Body>, content_type: Option<&str>) -> (u16, Value) {
        let mut req = self.client.post(url).body(body);
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    }

    /// Upload through a fresh URL; returns the storage id.
    async fn upload(&self, bytes: &[u8], content_type: &str, filename: Option<&str>) -> Id<StoredFile> {
        let mut url = self.upload_url().await;
        if let Some(name) = filename {
            url = format!("{url}&filename={}", urlencode(name));
        }
        let (s, b) = self.post(&url, bytes.to_vec(), Some(content_type)).await;
        assert_eq!(s, 200, "{b}");
        b["storageId"].as_str().unwrap().parse().unwrap()
    }

    async fn get(&self, id: Id<StoredFile>, headers: &[(&str, &str)]) -> reqwest::Response {
        self.get_url(&format!("{}/api/storage/{id}", self.base), headers).await
    }

    async fn get_url(&self, url: &str, headers: &[(&str, &str)]) -> reqwest::Response {
        let mut req = self.client.get(url);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        req.send().await.unwrap()
    }

    async fn metadata(&self, id: Id<StoredFile>) -> rxferrix::Doc<StoredFile> {
        blob_doc(&self.t, id).await.expect("document exists")
    }

    async fn blob_exists(&self, id: Id<StoredFile>) -> bool {
        let storage = self.t.app().storage();
        storage.object_store().head(&storage.blob_path(&id.to_string())).await.is_ok()
    }
}

/// The `_storage` document of `id` (through `ctx.storage.get_metadata` in an internal query).
async fn blob_doc(t: &TestApp, id: Id<StoredFile>) -> Option<rxferrix::Doc<StoredFile>> {
    t.query::<meta_q::metadata>((id,)).await.unwrap()
}

mod meta_q {
    use rxferrix::prelude::*;
    use rxferrix::storage::StoredFile;

    #[internal_query]
    pub async fn metadata(ctx: &QueryCtx, file: Id<StoredFile>) -> Result<Option<Doc<StoredFile>>> {
        ctx.storage.get_metadata(file).await
    }
}

fn urlencode(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn code_of(v: &Value) -> &str {
    v["errorData"]["code"].as_str().unwrap_or("")
}

async fn eventually(mut f: impl AsyncFnMut() -> bool) {
    for _ in 0..200 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

// ---------------------------------------------------------------------------------------------------------------------

#[tokio::test]
async fn upload_flow_end_to_end() {
    let s = server().await;
    // The upload URL is created by a signed-in user: that user becomes `createdBy`.
    let user = Identity { user_id: Some("uploader".into()), ..Default::default() };
    let url = s.abs(&s.t.mutation_as::<app::upload_url>(&user, ()).await.unwrap());
    assert!(url.contains("/api/storage/upload?token="), "{url}");

    let bytes: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    let (status, body) =
        s.post(&format!("{url}&filename=photo%20%C3%A9t%C3%A9.png"), bytes.clone(), Some("image/png")).await;
    assert_eq!(status, 200, "{body}");
    let id: Id<StoredFile> = body["storageId"].as_str().unwrap().parse().unwrap();

    let doc = s.metadata(id).await;
    assert_eq!(doc.sha256, sha256_hex(&bytes));
    assert_eq!(doc.size, bytes.len() as u64);
    assert_eq!(doc.content_type.as_deref(), Some("image/png"));
    assert_eq!(doc.filename.as_deref(), Some("photo été.png"));
    assert_eq!(doc.created_by.as_deref(), Some("user:uploader"));
    assert!(doc.creation_time > 0.0);

    // The app stores the id in its own document; the query resolves the URL.
    s.t.mutation::<app::attach>(("avatar".to_string(), id)).await.unwrap();
    let list = s.t.query::<app::list>(()).await.unwrap();
    assert_eq!(list.len(), 1);
    let file_url = list[0].url.clone().unwrap();
    assert_eq!(file_url, format!("/api/storage/{id}"));
    assert_eq!(list[0].size, Some(bytes.len() as u32));

    // Served back byte for byte with the right headers.
    let res = s.get_url(&s.abs(&file_url), &[]).await;
    assert_eq!(res.status(), 200);
    let h = res.headers().clone();
    assert_eq!(h["content-type"], "image/png");
    assert_eq!(h["content-length"], bytes.len().to_string().as_str());
    assert_eq!(h["etag"], format!("\"{}\"", sha256_hex(&bytes)).as_str());
    assert_eq!(h["x-content-type-options"], "nosniff");
    assert_eq!(h["accept-ranges"], "bytes");
    assert!(h["cache-control"].to_str().unwrap().starts_with("private, max-age="), "{h:?}");
    assert_eq!(
        h["content-disposition"],
        "inline; filename=\"photo _t_.png\"; filename*=UTF-8''photo%20%C3%A9t%C3%A9.png"
    );
    assert_eq!(res.bytes().await.unwrap().as_ref(), bytes.as_slice());

    // No content type: stored as none, served as octet-stream (an attachment).
    let url = s.upload_url().await;
    let (status, body) = s.post(&url, b"raw".to_vec(), None).await;
    assert_eq!(status, 200, "{body}");
    let raw: Id<StoredFile> = body["storageId"].as_str().unwrap().parse().unwrap();
    assert_eq!(s.metadata(raw).await.content_type, None);
    let res = s.get(raw, &[]).await;
    assert_eq!(res.headers()["content-type"], "application/octet-stream");
    assert_eq!(res.headers()["content-disposition"], "attachment");

    // An empty file works too.
    let empty = s.upload(b"", "text/plain", None).await;
    let res = s.get(empty, &[]).await;
    assert_eq!((res.status().as_u16(), res.headers()["content-length"].to_str().unwrap()), (200, "0"));
    assert_eq!(s.metadata(empty).await.sha256, sha256_hex(b""));

    // A bad content type is refused: one media type.
    for bad in ["not a type", "text/plain, text/html"] {
        let url = s.upload_url().await;
        let (status, body) = s.post(&url, b"x".to_vec(), Some(bad)).await;
        assert_eq!((status, code_of(&body)), (400, "invalid_content_type"), "{bad}: {body}");
    }
    // Parameters other than the charset are neither kept nor served back.
    for (given, kept) in [
        ("Application/PDF; name=\"a b\"", "application/pdf"),
        ("application/pdf;,text/html", "application/pdf"),
        ("video/webm;codecs=vp9,opus", "video/webm"),
    ] {
        let file = s.upload(b"%PDF-1.4", given, None).await;
        assert_eq!(s.metadata(file).await.content_type.as_deref(), Some(kept));
        assert_eq!(s.get(file, &[]).await.headers()["content-type"], kept);
    }

    // Unknown ids, ids of other tables and garbage are 404s.
    let attachment_table_id = s.t.mutation::<app::attach>(("x".to_string(), id)).await.unwrap();
    for path in [format!("/api/storage/{attachment_table_id}"), "/api/storage/nope".to_string()] {
        let res = s.get_url(&format!("{}{path}", s.base), &[]).await;
        assert_eq!(res.status(), 404, "{path}");
    }
    assert_eq!(s.metadata(id).await.size, bytes.len() as u64);
}

#[tokio::test]
async fn upload_urls_are_single_use_signed_and_expire() {
    let s = server_with(StorageConfig::default().upload_url_ttl(Duration::from_secs(3)).max_upload_size(1000)).await;
    let url = s.upload_url().await;

    // A failed upload (too large) doesn't use the URL up.
    let (status, body) = s.post(&url, vec![0u8; 2000], Some("text/plain")).await;
    assert_eq!((status, code_of(&body)), (413, "file_too_large"), "{body}");
    let (status, body) = s.post(&url, b"first".to_vec(), Some("text/plain")).await;
    assert_eq!(status, 200, "{body}");
    // The second use is refused.
    let (status, body) = s.post(&url, b"second".to_vec(), Some("text/plain")).await;
    assert_eq!((status, code_of(&body)), (403, "upload_url_used"), "{body}");

    // A tampered or missing token is refused.
    let fresh = s.upload_url().await;
    let tampered = fresh.replacen("token=e", "token=f", 1).replacen("token=", "token=x", 1);
    let (status, body) = s.post(&tampered, b"x".to_vec(), None).await;
    assert_eq!((status, code_of(&body)), (403, "invalid_upload_url"), "{body}");
    let (status, body) = s.post(&format!("{}/api/storage/upload", s.base), b"x".to_vec(), None).await;
    assert_eq!((status, code_of(&body)), (403, "invalid_upload_url"), "{body}");
    // Neither is a token signed with another server's secret.
    let other = server().await;
    let foreign = other.upload_url().await.replace(&other.base, &s.base);
    let (status, body) = s.post(&foreign, b"x".to_vec(), None).await;
    assert_eq!((status, code_of(&body)), (403, "invalid_upload_url"), "{body}");

    // Expired after the TTL.
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let (status, body) = s.post(&fresh, b"late".to_vec(), None).await;
    assert_eq!((status, code_of(&body)), (403, "upload_url_expired"), "{body}");

    // Actions can create upload URLs too.
    let url = s.abs(&s.t.action::<app::action_upload_url>(()).await.unwrap());
    let (status, body) = s.post(&url, b"from an action".to_vec(), None).await;
    assert_eq!(status, 200, "{body}");
}

#[tokio::test]
async fn oversized_uploads_get_413_while_streaming() {
    const MAX: u64 = 1 << 20;
    let s = server_with(StorageConfig::default().max_upload_size(MAX)).await;

    // A declared Content-Length above the limit is refused before reading the body.
    let url = s.upload_url().await;
    let (status, body) = s.post(&url, vec![7u8; MAX as usize + 1], Some("application/octet-stream")).await;
    assert_eq!((status, code_of(&body)), (413, "file_too_large"), "{body}");

    // A chunked body (no Content-Length) of 64 MiB: the server stops reading once past the limit. Sent over a raw
    // socket so the response can be read while the body is still being written.
    let url = s.upload_url().await;
    let path = url.trim_start_matches(&s.base).to_string();
    let produced = Arc::new(AtomicUsize::new(0));
    let mut sock = tokio::net::TcpStream::connect(s.addr).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
        s.addr
    );
    sock.write_all(head.as_bytes()).await.unwrap();
    let (mut rd, mut wr) = sock.into_split();
    let writer = {
        let produced = produced.clone();
        tokio::spawn(async move {
            let chunk = vec![1u8; 64 * 1024];
            for _ in 0..1024 {
                let mut frame = format!("{:x}\r\n", chunk.len()).into_bytes();
                frame.extend_from_slice(&chunk);
                frame.extend_from_slice(b"\r\n");
                if wr.write_all(&frame).await.is_err() {
                    return;
                }
                produced.fetch_add(chunk.len(), Ordering::Relaxed);
            }
            let _ = wr.write_all(b"0\r\n\r\n").await;
        })
    };
    let mut response = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match tokio::time::timeout(Duration::from_secs(10), rd.read(&mut buf)).await.expect("response in time") {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                response.extend_from_slice(&buf[..n]);
                if response.windows(4).any(|w| w == b"\r\n\r\n")
                    && String::from_utf8_lossy(&response).contains("file_too_large")
                {
                    break;
                }
            }
        }
    }
    let text = String::from_utf8_lossy(&response);
    assert!(text.starts_with("HTTP/1.1 413"), "{text}");
    assert!(text.contains("file_too_large"), "{text}");
    writer.abort();
    // Far less than the whole body was consumed (socket buffers allow a few MiB beyond the limit).
    assert!(
        produced.load(Ordering::Relaxed) < 32 << 20,
        "the whole body was read: {}",
        produced.load(Ordering::Relaxed)
    );

    // Nothing was stored: no documents and no blobs.
    let blobs: Vec<_> = s.t.app().storage().object_store().list(None).collect().await;
    assert!(blobs.is_empty(), "{blobs:?}");

    // A body of exactly the limit is fine, and multipart-sized bodies (beyond the single-put buffer) work.
    let big = server_with(StorageConfig::default().max_upload_size(20 << 20)).await;
    let bytes: Vec<u8> = (0..(20u32 << 20)).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
    let id = big.upload(&bytes, "application/octet-stream", None).await;
    assert_eq!(big.metadata(id).await.sha256, sha256_hex(&bytes));
    let served = big.get(id, &[]).await.bytes().await.unwrap();
    assert!(served.as_ref() == bytes.as_slice(), "multipart blob round trip");
}

#[tokio::test]
async fn serving_etags_ranges_and_safe_headers() {
    let s = server().await;
    let data = b"0123456789abcdefghij".to_vec();
    let id = s.upload(&data, "video/mp4", Some("clip.mp4")).await;
    let etag = format!("\"{}\"", sha256_hex(&data));

    // ETag / If-None-Match.
    let res = s.get(id, &[("if-none-match", &etag)]).await;
    assert_eq!(res.status(), 304);
    assert_eq!(res.headers()["etag"], etag.as_str());
    let res = s.get(id, &[("if-none-match", &format!("\"other\", W/{etag}"))]).await;
    assert_eq!(res.status(), 304);
    let res = s.get(id, &[("if-none-match", "\"other\"")]).await;
    assert_eq!(res.status(), 200);

    // Ranges.
    let res = s.get(id, &[("range", "bytes=2-5")]).await;
    assert_eq!(res.status(), 206);
    assert_eq!(res.headers()["content-range"], "bytes 2-5/20");
    assert_eq!(res.headers()["content-length"], "4");
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"2345");
    let res = s.get(id, &[("range", "bytes=-3")]).await;
    assert_eq!((res.status().as_u16(), res.headers()["content-range"].to_str().unwrap()), (206, "bytes 17-19/20"));
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"hij");
    let res = s.get(id, &[("range", "bytes=15-")]).await;
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"fghij");
    let res = s.get(id, &[("range", "bytes=20-")]).await;
    assert_eq!(res.status(), 416);
    assert_eq!(res.headers()["content-range"], "bytes */20");
    // Multiple ranges: multipart/byteranges (more in `multiple_ranges_are_served_as_multipart_byteranges`).
    let res = s.get(id, &[("range", "bytes=0-1,4-5")]).await;
    assert_eq!(res.status(), 206);
    assert!(res.headers()["content-type"].to_str().unwrap().starts_with("multipart/byteranges; boundary="));
    // If-Range with another ETag: the whole file; with ours: the range.
    let res = s.get(id, &[("range", "bytes=0-1"), ("if-range", "\"stale\"")]).await;
    assert_eq!(res.status(), 200);
    let res = s.get(id, &[("range", "bytes=0-1"), ("if-range", &etag)]).await;
    assert_eq!(res.status(), 206);

    // HEAD: headers only.
    let res = s.client.head(format!("{}/api/storage/{id}", s.base)).send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-length"], "20");
    assert_eq!(res.bytes().await.unwrap().len(), 0);

    // Media is inline, sandboxed; ?download makes it an attachment.
    let res = s.get(id, &[]).await;
    assert_eq!(res.headers()["content-disposition"], "inline; filename=\"clip.mp4\"; filename*=UTF-8''clip.mp4");
    assert!(res.headers()["content-security-policy"].to_str().unwrap().contains("sandbox"));
    let res = s.get_url(&format!("{}/api/storage/{id}?download=1", s.base), &[]).await;
    assert!(res.headers()["content-disposition"].to_str().unwrap().starts_with("attachment;"));

    // Active content (HTML, SVG, XML) is never rendered inline on the app's origin.
    for (ct, body) in [
        ("text/html", "<script>alert(document.cookie)</script>"),
        ("image/svg+xml", "<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>"),
        ("application/xhtml+xml", "<html/>"),
        ("text/javascript", "alert(1)"),
    ] {
        let id = s.upload(body.as_bytes(), ct, Some("evil.html")).await;
        let res = s.get(id, &[]).await;
        let h = res.headers();
        assert_eq!(h["content-type"], ct);
        assert!(h["content-disposition"].to_str().unwrap().starts_with("attachment;"), "{ct}");
        assert_eq!(h["content-security-policy"], "default-src 'none'; style-src 'unsafe-inline'; sandbox");
        assert_eq!(h["x-content-type-options"], "nosniff");
    }
    // Images and text are inline.
    for ct in ["image/png", "text/plain; charset=utf-8", "audio/ogg"] {
        let id = s.upload(b"x", ct, None).await;
        assert_eq!(s.get(id, &[]).await.headers()["content-disposition"], "inline", "{ct}");
    }
}

#[tokio::test]
async fn deletes_in_mutations_are_transactional() {
    let s = server().await;
    let id = s.upload(b"keep me", "text/plain", None).await;

    // A mutation that deletes the file and then fails rolls the delete back: the file is still served.
    let err = s.t.mutation::<app::delete_file>((id, true)).await.unwrap_err();
    assert_eq!(err.downcast_ref::<UserError>().unwrap().code, "nope");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(s.blob_exists(id).await);
    let res = s.get(id, &[]).await;
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"keep me");

    // A committed delete removes the document at once and the blob right after the commit.
    s.t.mutation::<app::delete_file>((id, false)).await.unwrap();
    assert_eq!(s.get(id, &[]).await.status(), 404);
    assert_eq!(s.t.query::<app::url_of>((id,)).await.unwrap(), None);
    eventually(async || !s.blob_exists(id).await).await;

    // Deleting a missing file is a user error.
    let err = s.t.mutation::<app::delete_file>((id, false)).await.unwrap_err();
    assert_eq!(err.downcast_ref::<UserError>().unwrap().code, "not_found");
}

#[tokio::test]
async fn actions_store_and_get() {
    let s = server().await;
    let caller = Identity { user_id: Some("robot".into()), ..Default::default() };
    let id = s.t.action_as::<app::store_text>(&caller, ("hello from an action".to_string(),)).await.unwrap();
    let doc = s.metadata(id).await;
    assert_eq!(doc.size, 20);
    assert_eq!(doc.sha256, sha256_hex(b"hello from an action"));
    assert_eq!(doc.content_type.as_deref(), Some("text/plain; charset=utf-8"));
    assert_eq!(doc.created_by.as_deref(), Some("user:robot"));
    assert_eq!(s.t.action::<app::read_text>((id,)).await.unwrap().as_deref(), Some("hello from an action"));
    let meta = s.t.action::<app::action_meta>((id,)).await.unwrap();
    assert_eq!(meta, vec![Some(format!("/api/storage/{id}")), Some("text/plain; charset=utf-8".to_string())]);
    // Served over HTTP like an upload.
    assert_eq!(s.get(id, &[]).await.text().await.unwrap(), "hello from an action");

    // An uploaded file is readable from an action.
    let up = s.upload(b"uploaded", "text/plain", None).await;
    assert_eq!(s.t.action::<app::read_text>((up,)).await.unwrap().as_deref(), Some("uploaded"));

    // Delete from an action: the document and the blob are gone; get returns None.
    s.t.action::<app::action_delete>((id,)).await.unwrap();
    assert!(!s.blob_exists(id).await);
    assert_eq!(s.t.action::<app::read_text>((id,)).await.unwrap(), None);
    assert_eq!(s.t.action::<app::action_meta>((id,)).await.unwrap(), vec![None, None]);
    let err = s.t.action::<app::action_delete>((id,)).await.unwrap_err();
    assert!(format!("{err:#}").contains("does not exist"), "{err:#}");
}

#[tokio::test]
async fn queries_with_get_url_are_reactive() {
    let s = server().await;
    let id = s.upload(b"reactive", "text/plain", None).await;
    s.t.mutation::<app::attach>(("doc".to_string(), id)).await.unwrap();

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/api/sync", s.addr)).await.unwrap();
    let send = |v: Value| Message::text(v.to_string());
    ws.send(send(json!({ "type": "Connect", "sessionId": "s", "connectionCount": 0, "lastCloseReason": null })))
        .await
        .unwrap();
    ws.send(send(json!({ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
        { "type": "Add", "queryId": 0, "udfPath": app::list::path(), "args": {} }
    ] })))
    .await
    .unwrap();
    async fn next_value(
        ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    ) -> Value {
        loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(10), ws.next()).await.expect("timeout").unwrap().unwrap();
            let Message::Text(text) = msg else { continue };
            let v: Value = serde_json::from_str(text.as_str()).unwrap();
            if v["type"] != "Transition" {
                continue;
            }
            if let Some(m) = v["modifications"].as_array().unwrap().iter().find(|m| m["queryId"] == 0) {
                return m["value"].clone();
            }
        }
    }
    let first = next_value(&mut ws).await;
    assert_eq!(first[0]["url"], format!("/api/storage/{id}"));
    assert_eq!(first[0]["size"], 8);

    // Deleting the file (only `_storage` changes) reruns the query: the URL is gone.
    s.t.mutation::<app::delete_file>((id, false)).await.unwrap();
    let after = next_value(&mut ws).await;
    assert_eq!(after[0]["url"], Value::Null);
    assert_eq!(after[0]["size"], Value::Null);
}

#[tokio::test]
async fn dashboard_file_functions_are_admin_only() {
    let t = TestApp::with_auth(AuthConfig::password().rate_limits(None)).await.unwrap();
    let app = t.app().clone();
    let addr = t.serve().await.unwrap();
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();
    let post = async |path: &str, token: Option<&str>, body: Value| -> (u16, Value) {
        let mut req = client.post(format!("{base}{path}")).json(&body);
        if let Some(t) = token {
            req = req.bearer_auth(t);
        }
        let res = req.send().await.unwrap();
        (res.status().as_u16(), res.json().await.unwrap_or(Value::Null))
    };
    app.auth().create_admin(&app, "admin@example.com", "admin password".into()).await.unwrap();
    let (_, admin) =
        post("/api/auth/admin/signin", None, json!({ "email": "admin@example.com", "password": "admin password" }))
            .await;
    let (_, user) =
        post("/api/auth/signup", None, json!({ "email": "user@example.com", "password": "user password" })).await;
    let admin = admin["accessToken"].as_str().unwrap().to_string();
    let user = user["accessToken"].as_str().unwrap().to_string();
    let call = async |kind: &str, name: &str, args: Value, token: Option<&str>| {
        post(&format!("/api/{kind}"), token, json!({ "path": format!("_system/storage:{name}"), "args": args })).await
    };

    let some_id = "0000000000000000000000000000"[..26].to_string();
    let calls = [
        ("query", "files", json!({ "paginationOpts": { "numItems": 10, "cursor": null } })),
        ("query", "file", json!({ "id": some_id })),
        ("mutation", "delete_file", json!({ "id": some_id })),
        ("mutation", "generate_upload_url", json!({})),
    ];
    for (kind, name, args) in &calls {
        let (s, b) = call(kind, name, args.clone(), None).await;
        assert_eq!((s, code_of(&b)), (400, "unauthenticated"), "anonymous {name}: {b}");
        let (s, b) = call(kind, name, args.clone(), Some(&user)).await;
        assert_eq!((s, code_of(&b)), (400, "forbidden"), "user {name}: {b}");
    }

    // An admin uploads through their own upload URL, sees it listed, and deletes it.
    let (s, b) = call("mutation", "generate_upload_url", json!({}), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let url = b["value"].as_str().unwrap();
    let res = client
        .post(format!("{base}{url}&filename=notes.txt"))
        .header("content-type", "text/plain")
        .body("admin file")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let id = res.json::<Value>().await.unwrap()["storageId"].as_str().unwrap().to_string();
    let (s, b) =
        call("query", "files", json!({ "paginationOpts": { "numItems": 10, "cursor": null } }), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let f = &b["value"]["page"][0];
    assert_eq!(f["_id"], id.as_str());
    assert_eq!(f["filename"], "notes.txt");
    assert_eq!(f["contentType"], "text/plain");
    assert_eq!(f["size"], 10);
    assert_eq!(f["url"], format!("/api/storage/{id}"));
    assert!(f["createdBy"].as_str().unwrap().starts_with("admin:"), "{f}");
    let (_, b) = call("query", "file", json!({ "id": id }), Some(&admin)).await;
    assert_eq!(b["value"]["_id"], id.as_str());
    let (_, b) = call("query", "file", json!({ "id": "nope" }), Some(&admin)).await;
    assert_eq!(code_of(&b), "invalid_id");

    // `_storage` is read-only through the generic dashboard writes.
    let (_, b) = post(
        "/api/mutation",
        Some(&admin),
        json!({ "path": "_system/dashboard:delete_documents", "args": { "ids": [id] } }),
    )
    .await;
    assert_eq!(code_of(&b), "read_only_table", "{b}");

    let (s, b) = call("mutation", "delete_file", json!({ "id": id }), Some(&admin)).await;
    assert_eq!(s, 200, "{b}");
    let (_, b) =
        call("query", "files", json!({ "paginationOpts": { "numItems": 10, "cursor": null } }), Some(&admin)).await;
    assert_eq!(b["value"]["page"], json!([]));
    let (_, b) = call("mutation", "delete_file", json!({ "id": id }), Some(&admin)).await;
    assert_eq!(code_of(&b), "not_found");
    assert_eq!(client.get(format!("{base}/api/storage/{id}")).send().await.unwrap().status(), 404);
}

#[tokio::test]
async fn object_store_backend_under_a_prefix() {
    // An in-memory object store stands in for S3: the same code path (object_store + a key prefix), no network.
    let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let s = server_with(StorageConfig::object_store(memory.clone(), "/apps/demo/").orphan_grace(Duration::ZERO)).await;
    let data = b"stored in memory".to_vec();
    let id = s.upload(&data, "text/plain", None).await;

    let key = ObjectPath::from(format!("apps/demo/{id}"));
    assert_eq!(memory.get(&key).await.unwrap().bytes().await.unwrap().as_ref(), data.as_slice());
    let res = s.get(id, &[("range", "bytes=10-")]).await;
    assert_eq!(res.status(), 206);
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"memory");

    // Actions read and write it too; the 8 MiB+ multipart path works against it.
    let stored = s.t.action::<app::store_text>(("via action".to_string(),)).await.unwrap();
    assert!(memory.head(&ObjectPath::from(format!("apps/demo/{stored}"))).await.is_ok());
    let big: Vec<u8> = (0..(9u32 << 20)).map(|i| (i % 253) as u8).collect();
    let big_id = s.upload(&big, "application/octet-stream", None).await;
    assert_eq!(s.metadata(big_id).await.sha256, sha256_hex(&big));

    // The sweep deletes orphaned blobs (a storage id without a document) and leaves everything else alone.
    let orphan = {
        s.t.mutation::<app::delete_file>((stored, false)).await.unwrap();
        stored
    };
    let orphan_key = ObjectPath::from(format!("apps/demo/{orphan}"));
    // Put the blob back as if the post-commit delete had failed.
    eventually(async || memory.head(&orphan_key).await.is_err()).await;
    memory.put(&orphan_key, b"orphan".to_vec().into()).await.unwrap();
    let foreign = ObjectPath::from("apps/demo/not-a-storage-id");
    let outside = ObjectPath::from(format!("elsewhere/{orphan}"));
    memory.put(&foreign, b"x".to_vec().into()).await.unwrap();
    memory.put(&outside, b"x".to_vec().into()).await.unwrap();
    let stats = s.t.app().storage().sweep(s.t.app()).await.unwrap();
    assert_eq!(stats.deleted, 1, "{stats:?}");
    assert!(memory.head(&orphan_key).await.is_err());
    assert!(memory.head(&foreign).await.is_ok() && memory.head(&outside).await.is_ok());
    assert!(memory.head(&key).await.is_ok(), "files with documents stay");

    // Deleting removes the blob from the store.
    s.t.mutation::<app::delete_file>((id, false)).await.unwrap();
    eventually(async || memory.head(&key).await.is_err()).await;
}

#[tokio::test]
async fn local_sweep_respects_the_grace_period() {
    let s = server().await;
    let kept = s.upload(b"kept", "text/plain", None).await;
    // Delete the document behind the blob's back, leaving an orphan (as a crash after the upload would).
    let orphan = s.upload(b"orphan", "text/plain", None).await;
    let storage = s.t.app().storage().clone();
    // Recreate the blob after a normal delete.
    s.t.mutation::<app::delete_file>((orphan, false)).await.unwrap();
    eventually(async || !s.blob_exists(orphan).await).await;
    storage.object_store().put(&storage.blob_path(&orphan.to_string()), b"orphan".to_vec().into()).await.unwrap();
    // Within the grace period (default one hour) nothing is swept.
    assert_eq!(storage.sweep(s.t.app()).await.unwrap().deleted, 0);
    assert!(s.blob_exists(orphan).await);
    // The files live in <data dir>/storage/<id>.
    assert!(s.t.dir().join("storage").join(kept.to_string()).is_file());
}

#[tokio::test]
async fn uploads_are_rate_limited() {
    let s = server_with(StorageConfig::default().upload_rate_limit(Some((2, 1)))).await;
    for _ in 0..2 {
        let url = s.upload_url().await;
        assert_eq!(s.post(&url, b"x".to_vec(), None).await.0, 200);
    }
    let url = s.upload_url().await;
    let res = s.client.post(&url).body("x").send().await.unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers().contains_key("retry-after"));
    assert_eq!(res.json::<Value>().await.unwrap()["errorData"]["code"], "rate_limited");
}

#[tokio::test]
async fn thumbnail_generation_is_rate_limited_per_address() {
    let s = server_with(StorageConfig::default().thumbnail_rate_limit(Some((2, 1)))).await;
    let id = s.upload(&png_bytes(400, 300, false), "image/png", None).await;
    let thumb = |q: &str| format!("{}/api/storage/{id}?{q}", s.base);
    assert_eq!(s.get_url(&thumb("thumb=10x10"), &[]).await.status(), 200);
    assert_eq!(s.get_url(&thumb("thumb=20x20"), &[]).await.status(), 200);
    // A third new size within the budget is refused...
    let res = s.get_url(&thumb("thumb=30x30"), &[]).await;
    assert_eq!(res.status(), 429);
    assert!(res.headers().contains_key("retry-after"));
    assert_eq!(code_of(&res.json::<Value>().await.unwrap()), "rate_limited");
    // ...while sizes already generated are served from the cache, and the original is not a thumbnail.
    assert_eq!(s.get_url(&thumb("thumb=10x10"), &[]).await.status(), 200);
    assert_eq!(s.get(id, &[]).await.status(), 200);
}

/// Any size up to the maximum is served, but a file keeps only so many cached variants: the oldest make room, so
/// requesting every size of a public image fills neither the disk nor the bucket.
#[tokio::test]
async fn cached_thumbnails_per_file_are_capped() {
    let config = StorageConfig::default().thumbnail_rate_limit(None).thumbnail_max_variants(Some(3));
    let s = server_with(config).await;
    let id = s.upload(&png_bytes(400, 300, false), "image/png", None).await;
    let thumb = |q: &str| format!("{}/api/storage/{id}?{q}", s.base);
    let storage = s.t.app().storage().clone();
    let cached = || async {
        let dir = storage.thumbnail_path(&id.to_string(), "x");
        let dir = dir.parts().take(dir.parts().count() - 1).collect::<ObjectPath>();
        let listed: Vec<_> = storage.object_store().list(Some(&dir)).collect().await;
        listed.into_iter().map(|m| m.unwrap().location.filename().unwrap().to_string()).collect::<Vec<_>>()
    };
    for size in 10..20 {
        assert_eq!(s.get_url(&thumb(&format!("thumb={size}x{size}")), &[]).await.status(), 200);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut kept = cached().await;
    kept.sort();
    assert_eq!(kept, ["17x17-contain", "18x18-contain", "19x19-contain"], "the newest three");
    // An evicted size is still served (generated again, and cached in place of the oldest).
    assert_eq!(s.get_url(&thumb("thumb=10x10"), &[]).await.status(), 200);
    let mut kept = cached().await;
    kept.sort();
    assert_eq!(kept, ["10x10-contain", "18x18-contain", "19x19-contain"]);
}

#[tokio::test]
async fn public_url_makes_absolute_urls() {
    let t = TestApp::with_options(AppOptions {
        dev: true,
        storage: StorageConfig::default().public_url("https://files.example.com/"),
        ..Default::default()
    })
    .await
    .unwrap();
    let url = t.mutation::<app::upload_url>(()).await.unwrap();
    assert!(url.starts_with("https://files.example.com/api/storage/upload?token="), "{url}");
    let id = t.action::<app::store_text>(("x".to_string(),)).await.unwrap();
    assert_eq!(
        t.query::<app::url_of>((id,)).await.unwrap(),
        Some(format!("https://files.example.com/api/storage/{id}"))
    );
}

// ---------------------------------------------------------------------------------------------------------------------
// Signed URLs and private mode
// ---------------------------------------------------------------------------------------------------------------------

/// The `exp` of a signed URL.
fn exp_of(url: &str) -> u64 {
    let query = url.split_once('?').unwrap().1;
    query.split('&').find_map(|kv| kv.strip_prefix("exp=")).unwrap().parse().unwrap()
}

fn now_s(t: &TestApp) -> u64 {
    (t.app().db().clock().now_ms() / 1000.0) as u64
}

#[tokio::test]
async fn signed_urls_expire_and_are_tamper_proof() {
    let s = server().await;
    let data = b"signed content".to_vec();
    let id = s.upload(&data, "text/plain", None).await;

    // From an action and a mutation: exactly `ttl` from now.
    let url = s.abs(&s.t.action::<app::signed_url_a>((id, 60)).await.unwrap().unwrap());
    assert!(url.contains(&format!("/api/storage/{id}?exp=")) && url.contains("&sig="), "{url}");
    let exp = exp_of(&url);
    assert!(exp.abs_diff(now_s(&s.t) + 60) <= 1, "{url}");
    let res = s.get_url(&url, &[]).await;
    assert_eq!(res.status(), 200);
    let max_age: u64 = res.headers()["cache-control"]
        .to_str()
        .unwrap()
        .split("max-age=")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert!(max_age <= 60, "cached at most until it expires");
    assert_eq!(res.bytes().await.unwrap().as_ref(), data.as_slice());
    let from_mutation = s.t.mutation::<app::signed_url_m>((id, 120)).await.unwrap().unwrap();
    assert!(exp_of(&from_mutation).abs_diff(now_s(&s.t) + 120) <= 1);

    // Tampering with the expiry, the signature or the file fails.
    let tampered_exp = url.replace(&format!("exp={exp}"), &format!("exp={}", exp + 1000));
    let other = s.upload(b"other", "text/plain", None).await;
    let other_file = url.replace(&id.to_string(), &other.to_string());
    let no_sig = url.split("&sig=").next().unwrap().to_string();
    let bad_sig = format!("{no_sig}&sig=AAAA");
    for bad in [tampered_exp, other_file, no_sig, bad_sig] {
        let res = s.get_url(&bad, &[]).await;
        assert_eq!(res.status(), 403, "{bad}");
        assert_eq!(code_of(&res.json().await.unwrap()), "invalid_signature");
    }
    // Variants of a signed URL work too (the signature covers the file and the expiry).
    assert_eq!(s.get_url(&format!("{url}&download=1"), &[]).await.status(), 200);

    // Once expired: 403 url_expired (the server's clock, here the test clock).
    s.t.app().db().clock().advance(Duration::from_secs(61));
    let res = s.get_url(&url, &[]).await;
    assert_eq!(res.status(), 403);
    assert_eq!(code_of(&res.json().await.unwrap()), "url_expired");
    // Not in private mode: the plain URL still works.
    assert_eq!(s.get(id, &[]).await.status(), 200);

    // TTLs out of range, and missing files.
    for ttl in [0, 8 * 24 * 3600] {
        let err = s.t.action::<app::signed_url_a>((id, ttl)).await.unwrap_err();
        assert_eq!(err.downcast_ref::<UserError>().map(|e| e.code.as_str()), Some("invalid_ttl"), "{ttl}: {err}");
    }
    s.t.mutation::<app::delete_file>((other, false)).await.unwrap();
    assert_eq!(s.t.action::<app::signed_url_a>((other, 60)).await.unwrap(), None);
}

/// A query's signed URL counts from now, not from the snapshot's last commit: on a database nobody has written to for
/// hours, a fresh URL must still be valid for at least its TTL.
#[tokio::test]
async fn signed_urls_in_queries_are_valid_after_a_quiet_spell() {
    let s = server().await;
    let id = s.upload(b"quiet", "text/plain", None).await;
    s.t.app().db().clock().advance(Duration::from_secs(3 * 3600)); // no commits meanwhile
    let url = s.abs(&s.t.query::<app::signed_url_q>((id, 3600)).await.unwrap().unwrap());
    let exp = exp_of(&url);
    let now = now_s(&s.t);
    assert!(exp >= now + 3600, "expires at {exp}, {}s from now", exp as i64 - now as i64);
    assert_eq!(s.get_url(&url, &[]).await.status(), 200);
}

#[tokio::test]
async fn signed_urls_in_queries_are_stable_within_a_bucket() {
    let s = server().await;
    // Start one second into an hour window (windows are aligned to the epoch), so the test can't straddle two.
    let into_window = now_s(&s.t) % 3600;
    s.t.app().db().clock().advance(Duration::from_secs(3600 - into_window + 1));
    let id = s.upload(b"q", "text/plain", None).await;
    // Rounded up to a multiple of the TTL: valid for between ttl and 2·ttl, the same for every run in the window.
    let first = s.t.query::<app::signed_url_q>((id, 3600)).await.unwrap().unwrap();
    let exp = exp_of(&first);
    assert_eq!(exp % 3600, 0);
    let now = now_s(&s.t);
    assert!(exp >= now + 3600 && exp < now + 7200 + 1, "{exp} vs {now}");
    // A rerun at a later snapshot (after a write) in the same window: the same URL.
    s.upload(b"another write", "text/plain", None).await;
    assert_eq!(s.t.query::<app::signed_url_q>((id, 3600)).await.unwrap().unwrap(), first);
    assert_eq!(s.get_url(&s.abs(&first), &[]).await.status(), 200);
    // In the next window, a new one.
    s.t.app().db().clock().advance(Duration::from_secs(3600));
    s.upload(b"a write in the next window", "text/plain", None).await;
    let next = s.t.query::<app::signed_url_q>((id, 3600)).await.unwrap().unwrap();
    assert_eq!(exp_of(&next), exp + 3600);
}

#[tokio::test]
async fn private_mode_serves_signed_urls_only() {
    let s = server_with(StorageConfig::default().private(true)).await;
    let png = png_bytes(64, 48, false);
    let id = s.upload(&png, "image/png", Some("p.png")).await;

    // The plain URL is refused, for existing and unknown ids alike (nothing to probe).
    for url in [format!("{}/api/storage/{id}", s.base), format!("{}/api/storage/nonexistent", s.base)] {
        let res = s.get_url(&url, &[]).await;
        assert_eq!(res.status(), 403);
        assert_eq!(code_of(&res.json().await.unwrap()), "signature_required");
    }
    // get_url fails loudly instead of returning a URL that doesn't work.
    let err = s.t.query::<app::url_of>((id,)).await.unwrap_err();
    assert_eq!(err.downcast_ref::<UserError>().map(|e| e.code.as_str()), Some("storage_private"));
    // Signed URLs work, thumbnails included.
    let url = s.abs(&s.t.query::<app::signed_url_q>((id, 600)).await.unwrap().unwrap());
    let res = s.get_url(&url, &[]).await;
    assert_eq!(res.status(), 200);
    assert_eq!(res.bytes().await.unwrap().as_ref(), png.as_slice());
    let res = s.get_url(&format!("{url}&thumb=32x32"), &[]).await;
    assert_eq!((res.status().as_u16(), res.headers()["content-type"].to_str().unwrap()), (200, "image/jpeg"));
    let res = s.get_url(&format!("{}/api/storage/{id}?thumb=32x32", s.base), &[]).await;
    assert_eq!(res.status(), 403);
    // The dashboard's file list gets signed URLs (an hour, bucketed).
    let app = s.t.app();
    let admin = Identity::admin(
        app.auth().create_admin(app, "admin@example.com", "admin password".into()).await.unwrap(),
        None,
    );
    let page = rxferrix::PaginationOpts::first(10);
    let files = s.t.query_as::<rxferrix::storage::files>(&admin, (page,)).await.unwrap();
    let url = s.abs(&files.page[0].url);
    assert!(url.contains("&sig="), "{url}");
    assert_eq!(s.get_url(&url, &[]).await.status(), 200);
    let res = s.get_url(&s.abs(&files.page[0].download_url), &[]).await;
    assert_eq!(res.status(), 200);
    assert!(res.headers()["content-disposition"].to_str().unwrap().starts_with("attachment;"));
}

// ---------------------------------------------------------------------------------------------------------------------
// Thumbnails
// ---------------------------------------------------------------------------------------------------------------------

fn encode(image: image::DynamicImage, format: image::ImageFormat) -> Vec<u8> {
    let mut out = Vec::new();
    image.write_to(&mut std::io::Cursor::new(&mut out), format).unwrap();
    out
}

fn png_bytes(width: u32, height: u32, alpha: bool) -> Vec<u8> {
    let image = if alpha {
        image::DynamicImage::ImageRgba8(image::RgbaImage::from_fn(width, height, |x, y| {
            image::Rgba([x as u8, y as u8, 7, 100])
        }))
    } else {
        image::DynamicImage::ImageRgb8(image::RgbImage::from_fn(width, height, |x, y| {
            image::Rgb([x as u8, y as u8, 7])
        }))
    };
    encode(image, image::ImageFormat::Png)
}

fn dimensions(bytes: &[u8]) -> (u32, u32) {
    let image = image::load_from_memory(bytes).unwrap();
    (image.width(), image.height())
}

/// CRC-32 (IEEE), for patching PNG chunks.
fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
        }
    }
    !crc
}

/// A decompression bomb: a tiny, valid-looking PNG whose header claims 50000×50000 pixels (2.5 GP, 7.5 GB as RGB).
fn png_bomb() -> Vec<u8> {
    let mut png = png_bytes(1, 1, false);
    // Signature (8), then the IHDR chunk: length (4), "IHDR" (4), width (4), height (4), ... and its CRC.
    assert_eq!(&png[12..16], b"IHDR");
    png[16..20].copy_from_slice(&50_000u32.to_be_bytes());
    png[20..24].copy_from_slice(&50_000u32.to_be_bytes());
    let crc = crc32(&png[12..29]);
    png[29..33].copy_from_slice(&crc.to_be_bytes());
    png
}

#[tokio::test]
async fn thumbnails_are_generated_cached_and_invalidated() {
    let s = server().await;
    let photo = png_bytes(400, 300, false);
    let id = s.upload(&photo, "image/png", Some("photo.png")).await;
    let thumb = |q: &str| format!("{}/api/storage/{id}?{q}", s.base);

    // contain (default): fits inside the box, aspect ratio kept; opaque → JPEG.
    let res = s.get_url(&thumb("thumb=100x100"), &[]).await;
    assert_eq!(res.status(), 200);
    let etag = format!("\"{}.t1.100x100.contain\"", sha256_hex(&photo));
    assert_eq!(res.headers()["etag"], etag.as_str());
    assert_eq!(res.headers()["content-type"], "image/jpeg");
    assert_eq!(res.headers()["content-disposition"], "inline");
    assert_eq!(res.headers()["x-content-type-options"], "nosniff");
    let first = res.bytes().await.unwrap();
    assert_eq!(dimensions(&first), (100, 75));
    // Cached in the blob store, and served from there (byte for byte).
    let storage = s.t.app().storage().clone();
    let cached = storage.thumbnail_path(&id.to_string(), "100x100-contain");
    assert!(storage.object_store().head(&cached).await.is_ok());
    assert_eq!(s.get_url(&thumb("thumb=100x100"), &[]).await.bytes().await.unwrap(), first);
    // ETag per variant; If-None-Match → 304.
    assert_eq!(s.get_url(&thumb("thumb=100x100"), &[("if-none-match", &etag)]).await.status(), 304);
    assert_eq!(s.get_url(&thumb("thumb=100x100&fit=cover"), &[("if-none-match", &etag)]).await.status(), 200);
    // cover: exactly the box.
    let res = s.get_url(&thumb("thumb=50x80&fit=cover"), &[]).await;
    assert_eq!(res.headers()["etag"], format!("\"{}.t1.50x80.cover\"", sha256_hex(&photo)).as_str());
    assert_eq!(dimensions(&res.bytes().await.unwrap()), (50, 80));
    // Never scaled up with contain.
    assert_eq!(dimensions(&s.get_url(&thumb("thumb=1000x1000"), &[]).await.bytes().await.unwrap()), (400, 300));
    // A single number is a square box.
    let res = s.get_url(&thumb("thumb=80"), &[]).await;
    assert_eq!(res.headers()["etag"], format!("\"{}.t1.80x80.contain\"", sha256_hex(&photo)).as_str());
    assert_eq!(dimensions(&res.bytes().await.unwrap()), (80, 60));
    // HEAD: headers only.
    let res = s.client.head(thumb("thumb=100x100")).send().await.unwrap();
    assert_eq!(
        (res.status().as_u16(), res.headers()["content-length"].to_str().unwrap()),
        (200, first.len().to_string().as_str())
    );

    // Transparency → PNG; GIF (first frame) and WebP sources work too.
    let transparent = s.upload(&png_bytes(80, 80, true), "image/png", None).await;
    let res = s.get_url(&format!("{}/api/storage/{transparent}?thumb=40x40", s.base), &[]).await;
    assert_eq!(res.headers()["content-type"], "image/png");
    assert_eq!(dimensions(&res.bytes().await.unwrap()), (40, 40));
    let rgb = image::DynamicImage::ImageRgb8(image::RgbImage::from_fn(60, 30, |x, _| image::Rgb([x as u8 * 4, 0, 0])));
    for (format, ct) in [
        (image::ImageFormat::Gif, "image/gif"),
        (image::ImageFormat::WebP, "image/webp"),
        (image::ImageFormat::Jpeg, "image/jpeg"),
    ] {
        let file = s.upload(&encode(rgb.clone(), format), ct, None).await;
        let res = s.get_url(&format!("{}/api/storage/{file}?thumb=30x30", s.base), &[]).await;
        assert_eq!(res.status(), 200, "{ct}");
        assert_eq!(dimensions(&res.bytes().await.unwrap()), (30, 15), "{ct}");
    }

    // Bad requests.
    for (q, status, code) in [
        ("thumb=0x10", 400, "invalid_thumbnail"),
        ("thumb=2000x10", 400, "invalid_thumbnail"),
        ("thumb=abc", 400, "invalid_thumbnail"),
        ("thumb=10x10&fit=stretch", 400, "invalid_thumbnail"),
    ] {
        let res = s.get_url(&thumb(q), &[]).await;
        assert_eq!(res.status(), status, "{q}");
        assert_eq!(code_of(&res.json().await.unwrap()), code, "{q}");
    }
    let text = s.upload(b"not an image", "text/plain", None).await;
    let res = s.get_url(&format!("{}/api/storage/{text}?thumb=10x10", s.base), &[]).await;
    assert_eq!((res.status().as_u16(), code_of(&res.json().await.unwrap())), (415, "unsupported_image"));
    let liar = s.upload(b"\x89PNG\r\n\x1a\n but broken", "image/png", None).await;
    let res = s.get_url(&format!("{}/api/storage/{liar}?thumb=10x10", s.base), &[]).await;
    assert_eq!((res.status().as_u16(), code_of(&res.json().await.unwrap())), (422, "invalid_image"));

    // Deleting the file deletes its cached thumbnails; its thumbnail URLs are 404.
    s.t.mutation::<app::delete_file>((id, false)).await.unwrap();
    eventually(async || storage.object_store().head(&cached).await.is_err()).await;
    assert_eq!(s.get_url(&thumb("thumb=100x100"), &[]).await.status(), 404);
}

/// Counts the reads of files (each thumbnail rendered reads its file once) and the lookups of cached thumbnails. Files
/// can only be read once `open` has a permit.
#[derive(Debug)]
struct GatedStore {
    inner: InMemory,
    open: Semaphore,
    files: watch::Sender<usize>,
    lookups: watch::Sender<usize>,
}

impl GatedStore {
    fn new() -> Arc<GatedStore> {
        Arc::new(GatedStore {
            inner: InMemory::new(),
            open: Semaphore::new(0),
            files: watch::Sender::new(0),
            lookups: watch::Sender::new(0),
        })
    }

    async fn reached(count: &watch::Sender<usize>, n: usize) {
        count.subscribe().wait_for(|count| *count >= n).await.unwrap();
    }
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> object_store::Result<GetResult> {
        if location.as_ref().contains("_thumbs/") {
            self.lookups.send_modify(|n| *n += 1);
        } else {
            self.files.send_modify(|n| *n += 1);
            let _open = self.open.acquire().await.unwrap();
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &ObjectPath, to: &ObjectPath, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// `GET` a URL in a task of its own.
fn fetch(s: &Server, url: &str) -> tokio::task::JoinHandle<(u16, Vec<u8>)> {
    let request = s.client.get(url);
    tokio::spawn(async move {
        let res = request.send().await.unwrap();
        (res.status().as_u16(), res.bytes().await.unwrap().to_vec())
    })
}

#[tokio::test]
async fn simultaneous_requests_for_a_new_thumbnail_share_one_rendering() {
    let store = GatedStore::new();
    // Two renderings are all that the caller may cause.
    let config = StorageConfig::object_store(store.clone(), "files").thumbnail_rate_limit(Some((2, 1)));
    let s = server_with(config).await;
    let id = s.upload(&png_bytes(400, 300, false), "image/png", None).await;
    let thumb = |size: u32| format!("{}/api/storage/{id}?thumb={size}x{size}", s.base);
    let requests: Vec<_> = (0..20).map(|i| fetch(&s, &thumb(if i % 2 == 0 { 100 } else { 40 }))).collect();
    // Every request has found nothing in the cache before anything is rendered.
    GatedStore::reached(&store.lookups, 20).await;
    store.open.add_permits(1);
    let mut answers = Vec::new();
    for request in requests {
        let (status, bytes) = request.await.unwrap();
        assert_eq!(status, 200);
        answers.push(bytes);
    }
    assert_eq!((dimensions(&answers[0]), dimensions(&answers[1])), ((100, 75), (40, 30)));
    assert!(answers.chunks(2).all(|pair| pair == &answers[..2]));
    assert_eq!(*store.files.borrow(), 2, "each size is rendered once");
    // From the cache now; a third rendering is over the limit.
    assert_eq!(fetch(&s, &thumb(100)).await.unwrap(), (200, answers[0].clone()));
    assert_eq!(fetch(&s, &thumb(50)).await.unwrap().0, 429);
    assert_eq!(*store.files.borrow(), 2);
}

#[tokio::test]
async fn a_thumbnail_is_still_rendered_when_the_first_client_leaves() {
    let store = GatedStore::new();
    let s = server_with(StorageConfig::object_store(store.clone(), "files")).await;
    let id = s.upload(&png_bytes(400, 300, false), "image/png", None).await;
    let url = format!("{}/api/storage/{id}?thumb=100x100", s.base);
    let first = fetch(&s, &url);
    GatedStore::reached(&store.files, 1).await;
    let second = fetch(&s, &url);
    GatedStore::reached(&store.lookups, 2).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    store.open.add_permits(1);
    let (status, bytes) = second.await.unwrap();
    assert_eq!((status, dimensions(&bytes)), (200, (100, 75)));
    assert_eq!(*store.files.borrow(), 1);
}

#[tokio::test]
async fn a_failed_thumbnail_is_the_same_answer_for_all_and_is_tried_again() {
    let store = GatedStore::new();
    let s = server_with(StorageConfig::object_store(store.clone(), "files")).await;
    let id = s.upload(b"\x89PNG\r\n\x1a\n but broken", "image/png", None).await;
    let url = format!("{}/api/storage/{id}?thumb=100x100", s.base);
    let requests: Vec<_> = (0..10).map(|_| fetch(&s, &url)).collect();
    GatedStore::reached(&store.lookups, 10).await;
    store.open.add_permits(1);
    for request in requests {
        let (status, body) = request.await.unwrap();
        assert_eq!((status, code_of(&serde_json::from_slice(&body).unwrap())), (422, "invalid_image"));
    }
    // Nothing is remembered: with a readable image in its place, the next request gets a thumbnail.
    let photo = png_bytes(400, 300, false);
    store.inner.put(&ObjectPath::from(format!("files/{id}")), photo.into()).await.unwrap();
    let (status, bytes) = fetch(&s, &url).await.unwrap();
    assert_eq!((status, dimensions(&bytes)), (200, (100, 75)));
}

#[tokio::test]
async fn decompression_bombs_are_refused_before_decoding() {
    let s = server().await;
    let bomb = png_bomb();
    assert!(bomb.len() < 100, "a tiny file");
    let id = s.upload(&bomb, "image/png", None).await;
    let started = std::time::Instant::now();
    let res = s.get_url(&format!("{}/api/storage/{id}?thumb=64x64", s.base), &[]).await;
    assert_eq!(res.status(), 422);
    let body: Value = res.json().await.unwrap();
    assert_eq!(code_of(&body), "image_too_large");
    assert!(body["errorMessage"].as_str().unwrap().contains("50000x50000"), "{body}");
    assert!(started.elapsed() < Duration::from_secs(2), "refused from the header, nothing decoded");
    // Nothing was cached.
    let storage = s.t.app().storage();
    assert!(storage.object_store().head(&storage.thumbnail_path(&id.to_string(), "64x64-contain")).await.is_err());
    // The original file itself is still served as is.
    assert_eq!(s.get(id, &[]).await.bytes().await.unwrap().as_ref(), bomb.as_slice());

    // The limits are configurable: source pixels, source bytes, and an allowlist of sizes.
    let s = server_with(
        StorageConfig::default()
            .thumbnail_max_source_pixels(10_000)
            .thumbnail_max_source_bytes(50_000)
            .thumbnail_sizes(&[(64, 64)]),
    )
    .await;
    let small = s.upload(&png_bytes(100, 100, false), "image/png", None).await;
    let res = s.get_url(&format!("{}/api/storage/{small}?thumb=64x64", s.base), &[]).await;
    assert_eq!(res.status(), 200, "exactly at the pixel limit");
    let big = s.upload(&png_bytes(101, 100, false), "image/png", None).await;
    let res = s.get_url(&format!("{}/api/storage/{big}?thumb=64x64", s.base), &[]).await;
    assert_eq!((res.status().as_u16(), code_of(&res.json().await.unwrap())), (422, "image_too_large"));
    let res = s.get_url(&format!("{}/api/storage/{small}?thumb=32x32", s.base), &[]).await;
    let body: Value = res.json().await.unwrap();
    assert_eq!(code_of(&body), "invalid_thumbnail");
    assert!(body["errorMessage"].as_str().unwrap().contains("allowed: 64x64"), "{body}");
    let heavy = s.upload(&vec![0u8; 50_001], "image/png", None).await;
    let res = s.get_url(&format!("{}/api/storage/{heavy}?thumb=64x64", s.base), &[]).await;
    assert_eq!((res.status().as_u16(), code_of(&res.json().await.unwrap())), (422, "image_too_large"));
}

// ---------------------------------------------------------------------------------------------------------------------
// Multiple ranges (raw HTTP)
// ---------------------------------------------------------------------------------------------------------------------

struct RawResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RawResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// One HTTP/1.1 request over a plain TCP socket, read until the server closes it.
async fn raw_request(addr: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)]) -> RawResponse {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in headers {
        request.push_str(&format!("{k}: {v}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("end of headers");
    let head = String::from_utf8(raw[..split].to_vec()).unwrap();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap().split(' ').nth(1).unwrap().parse().unwrap();
    let headers = lines
        .map(|l| l.split_once(':').unwrap())
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    RawResponse { status, headers, body: raw[split + 4..].to_vec() }
}

/// A part of a `multipart/byteranges` body: its headers (lowercase names) and data.
type Part = (Vec<(String, String)>, Vec<u8>);

/// The parts of a `multipart/byteranges` body.
fn multipart_parts(body: &[u8], boundary: &str) -> Vec<Part> {
    let delimiter = format!("--{boundary}");
    let text = body;
    let mut parts = Vec::new();
    let mut at = 0;
    let find =
        |from: usize, needle: &[u8]| text[from..].windows(needle.len()).position(|w| w == needle).map(|p| p + from);
    assert!(text.starts_with(delimiter.as_bytes()), "the body starts with the first boundary");
    loop {
        at += delimiter.len();
        if text[at..].starts_with(b"--\r\n") {
            assert_eq!(at + 4, text.len(), "nothing after the closing boundary");
            return parts;
        }
        assert!(text[at..].starts_with(b"\r\n"));
        let head_end = find(at, b"\r\n\r\n").unwrap();
        let headers = String::from_utf8(text[at + 2..head_end].to_vec())
            .unwrap()
            .split("\r\n")
            .map(|l| l.split_once(':').unwrap())
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
            .collect();
        let data_start = head_end + 4;
        let next = find(data_start, format!("\r\n{delimiter}").as_bytes()).unwrap();
        parts.push((headers, text[data_start..next].to_vec()));
        at = next + 2;
    }
}

#[tokio::test]
async fn multiple_ranges_are_served_as_multipart_byteranges() {
    let s = server().await;
    let data: Vec<u8> = (0..1000u32).map(|i| b'a' + (i % 26) as u8).collect();
    let id = s.upload(&data, "text/plain", None).await;
    let path = format!("/api/storage/{id}");

    // Three ranges (one a suffix), listed out of order: three parts, ascending.
    let res = raw_request(s.addr, "GET", &path, &[("Range", "bytes=100-109, 0-9, -5")]).await;
    assert_eq!(res.status, 206);
    let content_type = res.header("content-type").unwrap();
    let boundary = content_type.strip_prefix("multipart/byteranges; boundary=").expect(content_type).to_string();
    assert_eq!(res.header("content-length").unwrap(), res.body.len().to_string(), "exact Content-Length");
    assert!(res.header("content-range").is_none(), "Content-Range is per part");
    assert!(res.header("transfer-encoding").is_none());
    let parts = multipart_parts(&res.body, &boundary);
    let expected = [(0usize, 10usize), (100, 110), (995, 1000)];
    assert_eq!(parts.len(), 3);
    for ((headers, body), (start, end)) in parts.iter().zip(expected) {
        let get = |name: &str| headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str());
        assert_eq!(get("content-type"), Some("text/plain"));
        assert_eq!(get("content-range"), Some(format!("bytes {start}-{}/1000", end - 1).as_str()));
        assert_eq!(body.as_slice(), &data[start..end]);
    }

    // Overlapping and adjacent ranges coalesce: a plain single-range 206.
    let res = raw_request(s.addr, "GET", &path, &[("Range", "bytes=0-9,5-19,20-29")]).await;
    assert_eq!(res.status, 206);
    assert_eq!(res.header("content-range"), Some("bytes 0-29/1000"));
    assert_eq!(res.header("content-type"), Some("text/plain"));
    assert_eq!(res.body, &data[0..30]);
    // Unsatisfiable ranges are dropped; when all are, 416.
    let res = raw_request(s.addr, "GET", &path, &[("Range", "bytes=990-999,5000-6000")]).await;
    assert_eq!((res.status, res.header("content-range")), (206, Some("bytes 990-999/1000")));
    let res = raw_request(s.addr, "GET", &path, &[("Range", "bytes=5000-6000,7000-")]).await;
    assert_eq!((res.status, res.header("content-range")), (416, Some("bytes */1000")));
    // More than 16 ranges: ignored, the whole file.
    let many: Vec<String> = (0..17).map(|i| format!("{}-{}", i * 10, i * 10 + 1)).collect();
    let res = raw_request(s.addr, "GET", &path, &[("Range", &format!("bytes={}", many.join(",")))]).await;
    assert_eq!((res.status, res.body.len()), (200, 1000));
    // HEAD: the multipart headers, no body.
    let res = raw_request(s.addr, "HEAD", &path, &[("Range", "bytes=0-0,2-2")]).await;
    assert_eq!(res.status, 206);
    assert!(res.header("content-type").unwrap().starts_with("multipart/byteranges; boundary="));
    assert!(res.body.is_empty());
    // If-Range with another ETag: the whole file.
    let res = raw_request(s.addr, "GET", &path, &[("Range", "bytes=0-0,2-2"), ("If-Range", "\"stale\"")]).await;
    assert_eq!((res.status, res.body.len()), (200, 1000));
}

// ---------------------------------------------------------------------------------------------------------------------
// The orphan sweep as a system cron
// ---------------------------------------------------------------------------------------------------------------------

mod sweep_q {
    use rxferrix::prelude::*;
    use rxferrix::scheduler::{Cron, ScheduledJob};

    #[internal_query]
    pub async fn cron_rows(ctx: &QueryCtx) -> Result<Vec<Doc<Cron>>> {
        ctx.db.query::<Cron>().collect().await
    }

    #[internal_query]
    pub async fn sweep_jobs(ctx: &QueryCtx) -> Result<Vec<Doc<ScheduledJob>>> {
        Ok(ctx
            .db
            .query::<ScheduledJob>()
            .collect()
            .await?
            .into_iter()
            .filter(|j| j.origin.as_deref() == Some("cron:_storage_sweep"))
            .collect())
    }
}

#[tokio::test]
async fn the_orphan_sweep_runs_as_a_system_cron() {
    let s = server().await;
    let crons = s.t.query::<sweep_q::cron_rows>(()).await.unwrap();
    let sweep = crons.iter().find(|c| c.name == rxferrix::scheduler::SWEEP_CRON).expect("declared by rxferrix");
    assert_eq!((sweep.schedule.as_str(), sweep.path.as_str()), ("every 6h", "_system/storage:sweep_orphans"));

    // An orphaned blob and an orphaned thumbnail (their file's document is gone).
    let photo = s.upload(&png_bytes(20, 20, false), "image/png", None).await;
    assert_eq!(s.get_url(&format!("{}/api/storage/{photo}?thumb=10x10", s.base), &[]).await.status(), 200);
    let storage = s.t.app().storage().clone();
    let thumb = storage.thumbnail_path(&photo.to_string(), "10x10-contain");
    s.t.mutation::<app::delete_file>((photo, false)).await.unwrap();
    eventually(async || !s.blob_exists(photo).await).await;
    storage.object_store().put(&storage.blob_path(&photo.to_string()), b"orphan".to_vec().into()).await.unwrap();
    storage.object_store().put(&thumb, b"orphan thumbnail".to_vec().into()).await.unwrap();
    let kept = s.upload(b"kept", "text/plain", None).await;

    // Five hours on: the sweep isn't due yet.
    assert_eq!(s.t.advance_time(Duration::from_secs(5 * 3600)).await.unwrap(), 0);
    assert!(s.blob_exists(photo).await);
    // At six hours the cron's job runs the sweep; the blobs are older than the grace period (one hour) by then.
    assert_eq!(s.t.advance_time(Duration::from_secs(3600)).await.unwrap(), 1);
    assert!(!s.blob_exists(photo).await);
    assert!(storage.object_store().head(&thumb).await.is_err());
    assert!(s.blob_exists(kept).await);
    let jobs = s.t.query::<sweep_q::sweep_jobs>(()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    let stats: Value = serde_json::from_str(jobs[0].result.as_deref().unwrap()).unwrap();
    assert_eq!((stats["deleted"].as_u64(), stats["thumbnails"].as_u64()), (Some(1), Some(1)), "{stats}");

    // Without a sweep interval there is no system cron.
    let t = TestApp::with_options(AppOptions {
        dev: true,
        storage: StorageConfig::default().sweep_interval(None),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(t.query::<sweep_q::cron_rows>(()).await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------------------------------------------------
// Keeping deleted files (`StorageConfig::keep_deleted`)
// ---------------------------------------------------------------------------------------------------------------------

/// Whether a deletion time is recorded for `id` (`_storage_deleted`, maintained by the write path).
fn deletion_recorded(dir: &std::path::Path, id: Id<StoredFile>) -> bool {
    let id = rxferrix::id::DocId::decode(&id.to_string()).unwrap();
    let conn = rusqlite::Connection::open(dir.join("data.db")).unwrap();
    conn.query_row("SELECT count(*) FROM _storage_deleted WHERE id = ?1", [&id.0[..]], |r| r.get::<_, i64>(0)).unwrap()
        > 0
}

#[tokio::test]
async fn deleted_files_are_kept_for_keep_deleted_then_swept() {
    let day = Duration::from_secs(86_400);
    let s = server_with(StorageConfig::default().keep_deleted(Some(day))).await;
    let id = s.upload(b"keep me", "text/plain", None).await;
    let blob = s.t.dir().join("storage").join(id.to_string());
    s.t.mutation::<app::delete_file>((id, false)).await.unwrap();
    // Gone for everyone at once...
    assert_eq!(s.get(id, &[]).await.status(), 404);
    assert!(s.t.action::<app::read_text>((id,)).await.unwrap().is_none());
    // ...but its blob stays, with its deletion time recorded.
    assert!(blob.exists(), "the blob was deleted at once");
    assert!(deletion_recorded(s.t.dir(), id));

    // Past the orphan grace, within keep_deleted: the sweep keeps it.
    s.t.advance_time(Duration::from_secs(2 * 3600)).await.unwrap();
    let stats = s.t.app().storage().sweep(s.t.app()).await.unwrap();
    assert_eq!((stats.deleted, stats.kept), (0, 1), "{stats:?}");
    assert!(blob.exists());

    // Past keep_deleted: deleted (by the system cron `_storage_sweep`, which moving the clock runs, or by this sweep),
    // and the deletion time forgotten.
    s.t.advance_time(day).await.unwrap();
    let stats = s.t.app().storage().sweep(s.t.app()).await.unwrap();
    assert_eq!(stats.kept, 0, "{stats:?}");
    assert!(!blob.exists());
    assert!(!deletion_recorded(s.t.dir(), id));
}

// ----------------------------------------------------------------------------- direct downloads (presigned URLs)

/// A tiny S3-compatible server: stores objects in memory (path-style, no auth on the API calls), and serves
/// **presigned** GETs only if their SigV4 signature checks out and they haven't expired, applying the
/// `response-*` header overrides the way S3 does.
/// An in-memory S3 (path-style): objects, listing, multipart uploads, presigned GETs (also used by the backup
/// settings tests).
pub(crate) mod fake_s3 {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::{Digest, Sha256};

    pub const KEY_ID: &str = "AKIDEXAMPLE";
    pub const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    pub const REGION: &str = "eu-central-1";
    const XML: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";

    #[derive(Default)]
    pub struct Fake {
        pub objects: Mutex<HashMap<String, Bytes>>,
        /// Multipart uploads in progress: upload id → parts by number.
        pub uploads: Mutex<HashMap<String, std::collections::BTreeMap<u32, Bytes>>>,
        /// The access key ids of header-signed requests (`Authorization: AWS4-HMAC-SHA256 Credential=<id>/…`).
        pub signed_by: Mutex<Vec<String>>,
        /// Presigned GETs served (signature valid, not expired).
        pub served: Mutex<usize>,
    }

    pub async fn start() -> (String, Arc<Fake>) {
        let fake = Arc::new(Fake::default());
        let app = axum::Router::new().fallback(handle).with_state(fake.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), fake)
    }

    async fn handle(
        State(fake): State<Arc<Fake>>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let path = uri.path().to_string();
        let presigned = uri.query().is_some_and(|q| q.contains("X-Amz-Signature="));
        if let Some(id) = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.split("Credential=").nth(1))
            .and_then(|c| c.split('/').next())
        {
            fake.signed_by.lock().unwrap().push(id.to_string());
        }
        let query: HashMap<String, String> = url::Url::parse(&format!("http://h{uri}"))
            .unwrap()
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let mut objects = fake.objects.lock().unwrap();
        match method {
            // Multipart: create, upload a part, complete.
            Method::POST if query.contains_key("uploads") => {
                let id = format!("upload-{}", rand::random::<u32>());
                fake.uploads.lock().unwrap().insert(id.clone(), Default::default());
                format!("{XML}<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>")
                    .into_response()
            }
            Method::PUT if query.contains_key("uploadId") => {
                let n: u32 = query["partNumber"].parse().unwrap();
                fake.uploads.lock().unwrap().get_mut(&query["uploadId"]).unwrap().insert(n, body);
                (StatusCode::OK, [("etag", format!("\"part{n}\""))]).into_response()
            }
            Method::POST if query.contains_key("uploadId") => {
                let parts = fake.uploads.lock().unwrap().remove(&query["uploadId"]).unwrap();
                let whole: Vec<u8> = parts.into_values().flat_map(|b| b.to_vec()).collect();
                objects.insert(path, Bytes::from(whole));
                format!("{XML}<CompleteMultipartUploadResult><ETag>\"fake\"</ETag></CompleteMultipartUploadResult>")
                    .into_response()
            }
            Method::HEAD => match objects.get(&path) {
                Some(o) => (
                    StatusCode::OK,
                    [
                        ("content-length", o.len().to_string()),
                        ("etag", "\"fake\"".to_string()),
                        ("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT".to_string()),
                    ],
                )
                    .into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            },
            Method::PUT => {
                objects.insert(path, body);
                (StatusCode::OK, [("etag", "\"fake\"")]).into_response()
            }
            Method::DELETE => {
                objects.remove(&path);
                StatusCode::NO_CONTENT.into_response()
            }
            // DeleteObjects (`<Delete><Object><Key>k</Key></Object>…</Delete>`), how object_store deletes.
            Method::POST if uri.query() == Some("delete") => {
                let body = String::from_utf8_lossy(&body);
                let bucket = path.trim_end_matches('/');
                let mut deleted = String::new();
                for key in body.split("<Key>").skip(1).filter_map(|k| k.split("</Key>").next()) {
                    objects.remove(&format!("{bucket}/{key}"));
                    deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                }
                format!("{XML}<DeleteResult>{deleted}</DeleteResult>").into_response()
            }
            // ListObjectsV2, prefix only (thumbnails of a file).
            Method::GET if uri.query().is_some_and(|q| q.contains("list-type=2")) => {
                let url = url::Url::parse(&format!("http://h{uri}")).unwrap();
                let prefix = url.query_pairs().find(|(k, _)| k == "prefix").map(|(_, v)| v.into_owned());
                let prefix = prefix.unwrap_or_default();
                let bucket = format!("{}/", path.trim_end_matches('/'));
                let contents: String = objects
                    .iter()
                    .filter_map(|(k, v)| Some((k.strip_prefix(&bucket)?, v)))
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, v)| {
                        let modified = "<LastModified>2026-01-01T00:00:00.000Z</LastModified>";
                        let size = v.len();
                        format!("<Contents><Key>{k}</Key>{modified}<ETag>\"fake\"</ETag><Size>{size}</Size></Contents>")
                    })
                    .collect();
                let list = format!("<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>");
                format!("{XML}{list}").into_response()
            }
            // A header-signed GET (object_store's own reads; presigned ones are checked below).
            Method::GET if !presigned => match objects.get(&path) {
                // One range with both ends (`bytes=3-9`), as object_store asks.
                Some(o) if headers.contains_key("range") => {
                    let range = headers["range"].to_str().unwrap().strip_prefix("bytes=").unwrap();
                    let (first, last) = range.split_once('-').unwrap();
                    let (first, last): (usize, usize) = (first.parse().unwrap(), last.parse().unwrap());
                    let part = o.slice(first..(last + 1).min(o.len()));
                    let of = format!("bytes {first}-{}/{}", first + part.len() - 1, o.len());
                    let modified = "Thu, 01 Jan 2026 00:00:00 GMT".to_string();
                    let headers =
                        [("etag", "\"fake\"".to_string()), ("last-modified", modified), ("content-range", of)];
                    (StatusCode::PARTIAL_CONTENT, headers, part).into_response()
                }
                Some(o) => (
                    StatusCode::OK,
                    [("etag", "\"fake\"".to_string()), ("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT".to_string())],
                    o.clone(),
                )
                    .into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            },
            Method::GET if presigned => {
                let host = headers.get("host").and_then(|h| h.to_str().ok()).unwrap_or_default();
                if let Err(why) = verify(&uri, host) {
                    return (StatusCode::FORBIDDEN, why).into_response();
                }
                let Some(object) = objects.get(&path).cloned() else { return StatusCode::NOT_FOUND.into_response() };
                *fake.served.lock().unwrap() += 1;
                let mut response = object.into_response();
                let url = url::Url::parse(&format!("http://h{uri}")).unwrap();
                for (k, v) in url.query_pairs() {
                    if let Some(header) = k.strip_prefix("response-") {
                        let name = axum::http::HeaderName::from_bytes(header.as_bytes()).unwrap();
                        response.headers_mut().insert(name, HeaderValue::from_str(&v).unwrap());
                    }
                }
                response
            }
            _ => {
                eprintln!("fake S3: unhandled {method} {uri}");
                StatusCode::NOT_IMPLEMENTED.into_response()
            }
        }
    }

    /// RFC 3986 encoding as SigV4 wants it: everything but unreserved characters, uppercase hex.
    fn encode(s: &str) -> String {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
                _ => format!("%{b:02X}"),
            })
            .collect()
    }

    fn hmac(key: &[u8], data: &str) -> Vec<u8> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).unwrap();
        mac.update(data.as_bytes());
        mac.finalize().into_bytes().to_vec()
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Check a presigned URL the way S3 does (AWS Signature Version 4, query-string auth).
    fn verify(uri: &Uri, host: &str) -> Result<(), String> {
        let url = url::Url::parse(&format!("http://{host}{uri}")).map_err(|e| e.to_string())?;
        let pairs: Vec<(String, String)> = url.query_pairs().into_owned().collect();
        let get = |k: &str| pairs.iter().find(|(key, _)| key == k).map(|(_, v)| v.clone()).ok_or(format!("no {k}"));
        if get("X-Amz-Algorithm")? != "AWS4-HMAC-SHA256" || get("X-Amz-SignedHeaders")? != "host" {
            return Err("unexpected algorithm or signed headers".into());
        }
        let amz_date = get("X-Amz-Date")?;
        let date = &amz_date[..8];
        let scope = format!("{date}/{REGION}/s3/aws4_request");
        if get("X-Amz-Credential")? != format!("{KEY_ID}/{scope}") {
            return Err("wrong credential".into());
        }
        let signed_at =
            chrono::NaiveDateTime::parse_from_str(&amz_date, "%Y%m%dT%H%M%SZ").map_err(|e| e.to_string())?;
        let expires: i64 = get("X-Amz-Expires")?.parse().map_err(|_| "bad X-Amz-Expires")?;
        if expires > 604_800 {
            return Err("X-Amz-Expires must be at most 7 days".into());
        }
        if chrono::Utc::now().naive_utc() > signed_at + chrono::Duration::seconds(expires) {
            return Err("Request has expired".into());
        }
        let mut query: Vec<(String, String)> =
            pairs.iter().filter(|(k, _)| k != "X-Amz-Signature").map(|(k, v)| (encode(k), encode(v))).collect();
        query.sort();
        let query = query.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
        let canonical = format!("GET\n{}\n{query}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD", url.path());
        let to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", hex(&Sha256::digest(canonical.as_bytes())));
        let key = ["s3", "aws4_request"]
            .iter()
            .fold(hmac(&hmac(format!("AWS4{SECRET}").as_bytes(), date), REGION), |key, part| hmac(&key, part));
        if hex(&hmac(&key, &to_sign)) != get("X-Amz-Signature")? {
            return Err("SignatureDoesNotMatch".into());
        }
        Ok(())
    }
}

/// Storage in the fake S3 bucket, under `uploads/`.
pub(crate) async fn s3_storage() -> (StorageConfig, Arc<fake_s3::Fake>, String) {
    use rxferrix::storage::object_store::aws::AmazonS3Builder;
    let (endpoint, fake) = fake_s3::start().await;
    let s3 = Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name("bucket")
            .with_region(fake_s3::REGION)
            .with_access_key_id(fake_s3::KEY_ID)
            .with_secret_access_key(fake_s3::SECRET)
            .with_endpoint(&endpoint)
            .with_allow_http(true)
            .build()
            .unwrap(),
    );
    (StorageConfig::object_store(s3.clone(), "uploads").signer(s3), fake, endpoint)
}

/// A served app whose files live in the fake S3 bucket.
async fn s3_server(private: bool) -> (Server, Arc<fake_s3::Fake>, String) {
    let (storage, fake, endpoint) = s3_storage().await;
    (server_with(storage.private(private)).await, fake, endpoint)
}

fn query_param(url: &str, key: &str) -> Option<String> {
    let url = reqwest::Url::parse(url).unwrap();
    url.query_pairs().find(|(k, _)| k == key).map(|(_, v)| v.into_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn download_urls_go_straight_to_s3_signed_and_expiring() {
    let (s, fake, endpoint) = s3_server(true).await;
    assert!(s.t.app().storage().presigns_downloads());
    let data = b"report contents".to_vec();
    let id = s.upload(&data, "text/plain", Some("Q3 report.txt")).await;
    assert!(fake.objects.lock().unwrap().contains_key(&format!("/bucket/uploads/{id}")), "the blob is in the bucket");

    // From a query: a presigned URL to the bucket, valid for between ttl and 2·ttl, with S3's header overrides.
    let url = s.t.query::<app::download_url_q>((id, 600)).await.unwrap().unwrap();
    assert!(url.starts_with(&format!("{endpoint}/bucket/uploads/{id}?")), "{url}");
    let expires: u64 = query_param(&url, "X-Amz-Expires").unwrap().parse().unwrap();
    assert!((600..=1200).contains(&expires), "{expires}");
    let res = s.client.get(&url).send().await.unwrap();
    assert_eq!(res.status(), 200, "{}", res.text().await.unwrap());
    let res = s.client.get(&url).send().await.unwrap();
    assert_eq!(res.headers()["content-type"], "text/plain");
    let disposition = res.headers()["content-disposition"].to_str().unwrap().to_string();
    assert!(disposition.starts_with("inline; filename=\"Q3 report.txt\""), "{disposition}");
    assert!(res.headers()["cache-control"].to_str().unwrap().starts_with("private, max-age="));
    assert_eq!(res.bytes().await.unwrap().as_ref(), data.as_slice());
    assert_eq!(*fake.served.lock().unwrap(), 2);
    // The signature covers everything: changing an override, the file or the lifetime is refused (by "S3").
    let other = s.upload(b"other", "text/html", None).await;
    for tampered in [
        url.replace("response-content-type=text%2Fplain", "response-content-type=text%2Fhtml"),
        url.replace(&id.to_string(), &other.to_string()),
        url.replace(&format!("X-Amz-Expires={expires}"), "X-Amz-Expires=604800"),
    ] {
        assert_ne!(tampered, url);
        assert_eq!(s.client.get(&tampered).send().await.unwrap().status(), 403, "{tampered}");
    }

    // From a mutation: exactly the ttl. Unsafe types and `attachment` are downloads.
    let html = s.t.mutation::<app::download_url_m>((other, 120, false)).await.unwrap().unwrap();
    assert_eq!(query_param(&html, "X-Amz-Expires").as_deref(), Some("120"));
    let res = s.client.get(&html).send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-type"], "text/html");
    assert_eq!(res.headers()["content-disposition"], "attachment");
    let save = s.t.mutation::<app::download_url_m>((id, 120, true)).await.unwrap().unwrap();
    let res = s.client.get(&save).send().await.unwrap();
    let disposition = res.headers()["content-disposition"].to_str().unwrap().to_string();
    assert!(disposition.starts_with("attachment; filename=\"Q3 report.txt\""), "{disposition}");
    let from_action = s.t.action::<app::download_url_a>((id, 60)).await.unwrap().unwrap();
    assert_eq!(query_param(&from_action, "X-Amz-Expires").as_deref(), Some("60"));

    // TTLs: 1 second to 7 days (S3's limit), and missing files.
    for ttl in [0, 7 * 86_400 + 1] {
        let err = s.t.action::<app::download_url_a>((id, ttl)).await.unwrap_err();
        assert_eq!(err.downcast_ref::<UserError>().map(|e| e.code.as_str()), Some("invalid_ttl"), "{ttl}: {err}");
    }
    s.t.mutation::<app::delete_file>((other, false)).await.unwrap();
    assert_eq!(s.t.action::<app::download_url_a>((other, 60)).await.unwrap(), None);
    // The deleted file's blob goes (after the commit), and with it what the earlier URL pointed at.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while s.client.get(&html).send().await.unwrap().status() != 404 {
        assert!(std::time::Instant::now() < deadline, "the blob was not deleted");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn download_urls_fall_back_to_signed_urls_without_a_presigning_backend() {
    let s = server().await;
    assert!(!s.t.app().storage().presigns_downloads());
    let id = s.upload(b"local", "text/plain", None).await;
    let url = s.abs(&s.t.mutation::<app::download_url_m>((id, 60, false)).await.unwrap().unwrap());
    assert!(url.contains(&format!("/api/storage/{id}?exp=")) && url.contains("&sig="), "{url}");
    assert!(exp_of(&url).abs_diff(now_s(&s.t) + 60) <= 1);
    assert_eq!(s.get_url(&url, &[]).await.status(), 200);
    let save = s.abs(&s.t.mutation::<app::download_url_m>((id, 60, true)).await.unwrap().unwrap());
    assert!(save.ends_with("&download=1"), "{save}");
    let res = s.get_url(&save, &[]).await;
    assert!(res.headers()["content-disposition"].to_str().unwrap().starts_with("attachment"));
    // Local storage has no S3 limit: the configured maximum applies (7 days by default).
    s.t.action::<app::download_url_a>((id, 7 * 86_400)).await.unwrap().unwrap();
}

/// `TestUser::storage` stores a file as that user uploaded it (`createdBy`), `TestApp::storage` as nobody.
#[tokio::test]
async fn tests_store_files_as_a_user() {
    let t = TestApp::new().await.unwrap();
    let ann = t.create_user("ann@example.com", None).await.unwrap();
    let id = t.as_user(ann).storage().store(b"png".to_vec(), Some("image/png")).await.unwrap();
    let meta = t.storage().get_metadata(id).await.unwrap().unwrap();
    assert_eq!(meta.created_by, Some(format!("user:{ann}")));
    assert_eq!(meta.content_type.as_deref(), Some("image/png"));
    assert_eq!(t.storage().get(id).await.unwrap().unwrap().as_ref(), b"png");
    let id = t.storage().store(b"x".to_vec(), None).await.unwrap();
    assert_eq!(t.storage().get_metadata(id).await.unwrap().unwrap().created_by, None);
}
