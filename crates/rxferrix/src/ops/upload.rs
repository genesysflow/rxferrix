//! Files uploaded to an object store in parts, without leaving an unfinished upload behind: an object store keeps (and
//! bills) the parts of an upload that was neither finished nor aborted.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};

/// The size of an upload's parts.
pub(crate) const PART_SIZE: usize = 8 << 20;

/// Store the file at `source` as the object `path`, in parts read one after another. An upload that isn't finished is
/// aborted, also when this future is dropped part way (another upload of the same import failed, or the work was
/// canceled).
pub(crate) async fn put_parts(store: &Arc<dyn ObjectStore>, path: &ObjectPath, source: &Path) -> crate::Result<()> {
    let mut file = tokio::fs::File::open(source).await?;
    let upload = store.put_multipart(path).await.context("starting an upload")?;
    let mut upload = AbortUnlessFinished(Some(WriteMultipart::new_with_chunk_size(upload, PART_SIZE)));
    let sent = async {
        loop {
            let mut part = vec![0u8; PART_SIZE];
            let mut filled = 0;
            while filled < part.len() {
                match tokio::io::AsyncReadExt::read(&mut file, &mut part[filled..]).await? {
                    0 => break,
                    n => filled += n,
                }
            }
            if filled == 0 {
                return Ok::<_, crate::Error>(());
            }
            part.truncate(filled);
            let upload = upload.0.as_mut().expect("taken only below");
            // At most two parts in flight besides the one being read.
            upload.wait_for_capacity(2).await.context("uploading a part")?;
            upload.put(part.into());
        }
    }
    .await;
    let upload = upload.0.take().expect("taken only here");
    match sent {
        Ok(()) => upload.finish().await.context("finishing an upload").map(drop),
        Err(e) => {
            let _ = upload.abort().await;
            Err(e)
        }
    }
}

/// A multipart upload that is aborted (in a task of its own) if it is dropped before being taken out.
struct AbortUnlessFinished(Option<WriteMultipart>);

/// The abort tasks still running ([`AbortUnlessFinished`]), for a caller that is about to drop the runtime
/// ([`finish_aborts`]).
static ABORTS: Mutex<Vec<tokio::task::JoinHandle<()>>> = Mutex::new(Vec::new());

impl Drop for AbortUnlessFinished {
    fn drop(&mut self) {
        if let Some(upload) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let abort = runtime.spawn(async move {
                let _ = upload.abort().await;
            });
            let mut aborts = ABORTS.lock().unwrap_or_else(|e| e.into_inner());
            aborts.retain(|task| !task.is_finished());
            aborts.push(abort);
        }
    }
}

/// Wait (for at most `limit`) for the aborts of uploads that were dropped unfinished. A server's runtime runs them to
/// their end by itself; a command that returns an error and exits would cut them off, leaving the parts already sent
/// in the bucket.
pub async fn finish_aborts(limit: Duration) {
    let aborts = std::mem::take(&mut *ABORTS.lock().unwrap_or_else(|e| e.into_inner()));
    let _ = tokio::time::timeout(limit, futures::future::join_all(aborts)).await;
}
