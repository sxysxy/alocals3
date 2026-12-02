//! Resumable downloads keep a version-bound partial next to the destination.
//! A filesystem lock prevents two processes from writing the same partial.
use super::python_auth::{AsyncAuth, BlockingAuth};
use super::{http_error, http_status_error, io_error};
use pyo3::{exceptions::PyRuntimeError, PyResult};
use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    future::Future,
    io::{Read, Write},
    path::{Path, PathBuf},
};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;

/// Cooperative cancellation lets an acknowledged download drain file I/O.
/// Dropping a Tokio file future can leave its blocking filesystem operation
/// running, so only network waits are interruptible; file operations finish.
#[derive(Clone)]
pub(super) struct DownloadCancellation {
    signal: watch::Sender<bool>,
}

impl DownloadCancellation {
    pub(super) fn new() -> Self {
        let (signal, _) = watch::channel(false);
        Self { signal }
    }

    pub(super) fn cancel(&self) {
        self.signal.send_replace(true);
    }

    fn check(&self) -> PyResult<()> {
        if *self.signal.borrow() {
            Err(error("download cancelled"))
        } else {
            Ok(())
        }
    }

    async fn interrupt<T>(&self, operation: impl Future<Output = T>) -> PyResult<T> {
        let mut receiver = self.signal.subscribe();
        self.check()?;
        tokio::select! {
            biased;
            _ = receiver.changed() => Err(error("download cancelled")),
            result = operation => Ok(result),
        }
    }
}

async fn finish_file_io<T>(
    file: &mut (impl AsyncWrite + Unpin),
    outcome: PyResult<T>,
) -> PyResult<T> {
    // Always join buffered filesystem operations, preserving the original
    // transfer failure if flushing reports a secondary error.
    let flushed = file.flush().await.map_err(io_error);
    match outcome {
        Ok(value) => {
            flushed?;
            Ok(value)
        }
        Err(error) => Err(error),
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
struct Identity {
    url: String,
    etag: String,
    size: u64,
}
struct Partial {
    path: PathBuf,
    state: PathBuf,
    _lock: File,
}
fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}
fn error(detail: &str) -> pyo3::PyErr {
    PyRuntimeError::new_err(format!("ALOCALS3_DOWNLOAD_ERROR:{detail}"))
}
impl Partial {
    fn open(output: &Path) -> PyResult<Self> {
        if let Some(parent) = output.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(sidecar(output, ".alocals3.lock"))
            .map_err(io_error)?;
        lock.try_lock()
            .map_err(|_| error("destination is already being downloaded"))?;
        Ok(Self {
            path: sidecar(output, ".alocals3.part"),
            state: sidecar(output, ".alocals3.json"),
            _lock: lock,
        })
    }
    fn prepare(&self, identity: &Identity, resume: bool) -> PyResult<u64> {
        let previous = std::fs::read(&self.state)
            .ok()
            .and_then(|b| serde_json::from_slice::<Identity>(&b).ok());
        let size = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if !self.path.exists()
            || !resume
            || previous.as_ref() != Some(identity)
            || size > identity.size
        {
            File::create(&self.path).map_err(io_error)?;
        }
        // A stale/missing sidecar only causes a full restart, never mixed versions.
        let bytes = serde_json::to_vec(identity).map_err(|e| error(&e.to_string()))?;
        let mut file = File::create(&self.state).map_err(io_error)?;
        file.write_all(&bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        Ok(std::fs::metadata(&self.path).map_err(io_error)?.len())
    }
    fn finish(&self, output: &Path) -> PyResult<()> {
        std::fs::rename(&self.path, output).map_err(io_error)?;
        let _ = std::fs::remove_file(&self.state);
        Ok(())
    }
}
fn identity(url: &str, headers: &HeaderMap) -> PyResult<Identity> {
    let etag = headers
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| error("HEAD is missing ETag"))?;
    if etag.starts_with("W/") {
        return Err(error("resuming requires a strong ETag"));
    }
    let size = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| error("HEAD is missing Content-Length"))?;
    Ok(Identity {
        url: url.to_owned(),
        etag: etag.to_owned(),
        size,
    })
}
fn check_response(
    status: reqwest::StatusCode,
    headers: &HeaderMap,
    id: &Identity,
    offset: u64,
) -> PyResult<()> {
    if !status.is_success() {
        return Err(http_status_error(status.as_u16()));
    }
    if headers.get("etag").and_then(|v| v.to_str().ok()) != Some(id.etag.as_str()) {
        return Err(error("object changed during download"));
    }
    if offset > 0 {
        let expected = format!("bytes {}-{}/{}", offset, id.size - 1, id.size);
        if status != reqwest::StatusCode::PARTIAL_CONTENT
            || headers.get("content-range").and_then(|v| v.to_str().ok()) != Some(expected.as_str())
        {
            return Err(error("invalid resumed Content-Range"));
        }
    } else if status != reqwest::StatusCode::OK {
        return Err(error("unexpected download status"));
    }
    if headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        != Some(id.size - offset)
    {
        return Err(error("unexpected download length"));
    }
    Ok(())
}
fn validate_digest(id: &Identity, digest: md5::Digest) -> PyResult<()> {
    let etag = id.etag.trim_matches('"');
    if etag.len() == 32
        && etag.bytes().all(|b| b.is_ascii_hexdigit())
        && format!("{:x}", digest) != etag.to_ascii_lowercase()
    {
        return Err(error("download checksum mismatch; retry with resume=False"));
    }
    Ok(())
}

pub(super) fn blocking(
    client: &reqwest::blocking::Client,
    auth: &BlockingAuth,
    url: &str,
    output: &Path,
    resume: bool,
    max_retries: u32,
) -> PyResult<HeaderMap> {
    let partial = Partial::open(output)?;
    let head = auth.send(client.head(url))?;
    if !head.status().is_success() {
        return Err(http_status_error(head.status().as_u16()));
    }
    let headers = head.headers().clone();
    let id = identity(url, &headers)?;
    let mut offset = partial.prepare(&id, resume)?;
    for attempt in 0..=max_retries {
        if offset == id.size {
            break;
        }
        let mut request = client.get(url).header("if-match", &id.etag);
        if offset > 0 {
            request = request.header("range", format!("bytes={offset}-"));
        }
        let (sender, request) = auth.prepare(request)?;
        let response = sender.execute(request);
        let mut response = match response {
            Ok(r) => r,
            Err(e) if attempt < max_retries => {
                std::thread::sleep(std::time::Duration::from_millis(100 * (attempt as u64 + 1)));
                let _ = e;
                continue;
            }
            Err(e) => return Err(http_error(e)),
        };
        if response.status().is_server_error() && attempt < max_retries {
            std::thread::sleep(std::time::Duration::from_millis(100 * (attempt as u64 + 1)));
            continue;
        }
        check_response(response.status(), response.headers(), &id, offset)?;
        let mut file = OpenOptions::new()
            .append(true)
            .open(&partial.path)
            .map_err(io_error)?;
        let mut buffer = vec![0; 1024 * 1024];
        loop {
            match response.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => {
                    file.write_all(&buffer[..n]).map_err(io_error)?;
                    offset += n as u64;
                }
                Err(e) if attempt == max_retries => return Err(io_error(e)),
                Err(_) => break,
            }
        }
        file.sync_all().map_err(io_error)?;
        if offset == id.size {
            break;
        }
    }
    if offset != id.size {
        return Err(error("download incomplete; partial retained"));
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&partial.path)
        .map_err(io_error)?;
    let mut md5 = md5::Context::new();
    let mut buffer = vec![0; 1024 * 1024];
    loop {
        let n = file.read(&mut buffer).map_err(io_error)?;
        if n == 0 {
            break;
        }
        md5.consume(&buffer[..n]);
    }
    validate_digest(&id, md5.compute())?;
    // Sync also covers an empty object or a complete partial from an earlier run.
    file.sync_all().map_err(io_error)?;
    drop(file);
    partial.finish(output)?;
    Ok(headers)
}

pub(super) async fn asynchronous(
    client: &reqwest::Client,
    auth: &AsyncAuth,
    url: &str,
    output: &Path,
    resume: bool,
    max_retries: u32,
    cancellation: DownloadCancellation,
) -> PyResult<HeaderMap> {
    cancellation.check()?;
    let partial = Partial::open(output)?;
    let head = cancellation
        .interrupt(auth.send(client.head(url)))
        .await??;
    if !head.status().is_success() {
        return Err(http_status_error(head.status().as_u16()));
    }
    let headers = head.headers().clone();
    let id = identity(url, &headers)?;
    cancellation.check()?;
    let mut offset = partial.prepare(&id, resume)?;
    for attempt in 0..=max_retries {
        cancellation.check()?;
        if offset == id.size {
            break;
        }
        let mut request = client.get(url).header("if-match", &id.etag);
        if offset > 0 {
            request = request.header("range", format!("bytes={offset}-"));
        }
        let (sender, request) = cancellation.interrupt(auth.prepare(request)).await??;
        let mut response = match cancellation.interrupt(sender.execute(request)).await? {
            Ok(r) => r,
            Err(_) if attempt < max_retries => {
                cancellation
                    .interrupt(tokio::time::sleep(std::time::Duration::from_millis(
                        100 * (attempt as u64 + 1),
                    )))
                    .await?;
                continue;
            }
            Err(e) => return Err(http_error(e)),
        };
        if response.status().is_server_error() && attempt < max_retries {
            cancellation
                .interrupt(tokio::time::sleep(std::time::Duration::from_millis(
                    100 * (attempt as u64 + 1),
                )))
                .await?;
            continue;
        }
        check_response(response.status(), response.headers(), &id, offset)?;
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&partial.path)
            .await
            .map_err(io_error)?;
        let outcome: PyResult<()> = async {
            loop {
                match cancellation.interrupt(response.chunk()).await? {
                    Ok(None) => break,
                    Ok(Some(bytes)) => {
                        file.write_all(&bytes).await.map_err(io_error)?;
                        offset += bytes.len() as u64;
                        cancellation.check()?;
                    }
                    Err(e) if attempt == max_retries => return Err(http_error(e)),
                    Err(_) => break,
                }
            }
            Ok(())
        }
        .await;
        // A successful write_all can leave a buffered Tokio write outstanding.
        // Drain it on every exit, including network errors and cancellation.
        finish_file_io(&mut file, outcome).await?;
        cancellation.check()?;
        file.sync_all().await.map_err(io_error)?;
        cancellation.check()?;
        if offset == id.size {
            break;
        }
    }
    if offset != id.size {
        return Err(error("download incomplete; partial retained"));
    }
    cancellation.check()?;
    let mut file = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&partial.path)
        .await
        .map_err(io_error)?;
    let mut md5 = md5::Context::new();
    let mut buffer = vec![0; 1024 * 1024];
    let verified: PyResult<()> = async {
        loop {
            cancellation.check()?;
            let n = file.read(&mut buffer).await.map_err(io_error)?;
            if n == 0 {
                break;
            }
            md5.consume(&buffer[..n]);
        }
        validate_digest(&id, md5.compute())?;
        file.sync_all().await.map_err(io_error)?;
        Ok(())
    }
    .await;
    let verified = finish_file_io(&mut file, verified).await;
    drop(file);
    verified?;
    cancellation.check()?;
    partial.finish(output)?;
    Ok(headers)
}

pub(super) fn blocking_range(
    client: &reqwest::blocking::Client,
    auth: &BlockingAuth,
    url: &str,
    output: &Path,
    range: &str,
) -> PyResult<HeaderMap> {
    let partial = Partial::open(output)?;
    let _ = std::fs::remove_file(&partial.state);
    let mut response = auth.send(client.get(url).header("range", range))?;
    if !response.status().is_success() {
        return Err(http_status_error(response.status().as_u16()));
    }
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(error("server ignored Range"));
    }
    let headers = response.headers().clone();
    let mut file = File::create(&partial.path).map_err(io_error)?;
    std::io::copy(&mut response, &mut file).map_err(io_error)?;
    file.sync_all().map_err(io_error)?;
    drop(file);
    partial.finish(output)?;
    Ok(headers)
}
pub(super) async fn asynchronous_range(
    client: &reqwest::Client,
    auth: &AsyncAuth,
    url: &str,
    output: &Path,
    range: &str,
    cancellation: DownloadCancellation,
) -> PyResult<HeaderMap> {
    cancellation.check()?;
    let partial = Partial::open(output)?;
    let _ = std::fs::remove_file(&partial.state);
    let mut response = cancellation
        .interrupt(auth.send(client.get(url).header("range", range)))
        .await??;
    if !response.status().is_success() {
        return Err(http_status_error(response.status().as_u16()));
    }
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(error("server ignored Range"));
    }
    let headers = response.headers().clone();
    let mut file = tokio::fs::File::create(&partial.path)
        .await
        .map_err(io_error)?;
    let outcome: PyResult<()> = async {
        while let Some(bytes) = cancellation
            .interrupt(response.chunk())
            .await?
            .map_err(http_error)?
        {
            file.write_all(&bytes).await.map_err(io_error)?;
            cancellation.check()?;
        }
        file.sync_all().await.map_err(io_error)?;
        Ok(())
    }
    .await;
    let outcome = finish_file_io(&mut file, outcome).await;
    drop(file);
    outcome?;
    cancellation.check()?;
    partial.finish(output)?;
    Ok(headers)
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use pyo3::Python;
    use std::{
        io,
        pin::Pin,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        task::{Context, Poll},
    };
    use tokio::sync::oneshot;

    struct BufferedFile {
        entered: Option<oneshot::Sender<()>>,
        completion: Option<oneshot::Receiver<()>>,
        closed: Arc<AtomicBool>,
    }

    impl Drop for BufferedFile {
        fn drop(&mut self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    impl AsyncWrite for BufferedFile {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            // Like Tokio's buffered file, write_all has accepted the bytes
            // while the actual filesystem operation still needs flushing.
            Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            if let Some(completion) = self.completion.as_mut() {
                match Pin::new(completion).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(_)) => {
                        return Poll::Ready(Err(io::Error::other("controlled flush failure")))
                    }
                    Poll::Ready(Ok(())) => self.completion = None,
                }
            }
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_flush(cx)
        }
    }

    #[tokio::test]
    async fn cancelled_write_waits_for_flush_and_file_drop(
    ) -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        let (entered, waiting) = oneshot::channel();
        let (finish, completion) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false));
        let observed = closed.clone();
        let task = tokio::spawn(async move {
            let mut file = BufferedFile {
                entered: Some(entered),
                completion: Some(completion),
                closed,
            };
            file.write_all(b"accepted but not yet flushed")
                .await
                .map_err(io_error)?;
            let result: PyResult<()> =
                finish_file_io(&mut file, Err(error("download cancelled"))).await;
            drop(file);
            result
        });
        waiting.await?;
        assert!(!task.is_finished());
        assert!(!observed.load(Ordering::SeqCst));
        assert!(finish.send(()).is_ok());
        assert!(task.await?.is_err());
        assert!(observed.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_during_verification_waits_for_current_io(
    ) -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        let (entered, waiting) = oneshot::channel();
        let (finish, completion) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false));
        let observed = closed.clone();
        let cancellation = DownloadCancellation::new();
        let signal = cancellation.clone();
        let task = tokio::spawn(async move {
            let mut file = BufferedFile {
                entered: Some(entered),
                completion: Some(completion),
                closed,
            };
            let result = finish_file_io(&mut file, Ok(())).await;
            drop(file);
            result?;
            cancellation.check()
        });
        waiting.await?;
        signal.cancel();
        assert!(!task.is_finished());
        assert!(!observed.load(Ordering::SeqCst));
        assert!(finish.send(()).is_ok());
        assert!(task.await?.is_err());
        assert!(observed.load(Ordering::SeqCst));
        Ok(())
    }

    #[test]
    fn cancellation_joins_a_real_tokio_file_write_queued_on_the_blocking_pool(
    ) -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        struct OwnedDirectory(PathBuf);
        impl Drop for OwnedDirectory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let directory = OwnedDirectory(
            std::env::temp_dir().join(format!("alocals3-cancel-io-test-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir(&directory.0)?;
        let path = directory.0.join("partial");
        let native = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        // Drop the runtime before the directory even if an assertion fails.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?;
        runtime.block_on(async {
            let (occupied, waiting) = oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = occupied.send(());
                // Dropping release on any failing test path also opens the gate.
                let _ = gate.recv();
            });
            waiting.await?;
            let (accepted, accepted_write) = oneshot::channel();
            let (flushing, waiting_for_io) = oneshot::channel();
            let cancellation = DownloadCancellation::new();
            let signal = cancellation.clone();
            let task = tokio::spawn(async move {
                let mut file = tokio::fs::File::from_std(native);
                file.write_all(b"accepted pending filesystem write")
                    .await
                    .map_err(io_error)?;
                let _ = accepted.send(());
                let outcome = cancellation.interrupt(std::future::pending::<()>()).await;
                let _ = flushing.send(());
                let outcome = finish_file_io(&mut file, outcome).await;
                drop(file);
                outcome
            });
            accepted_write.await?;
            signal.cancel();
            waiting_for_io.await?;
            // write_all accepted bytes, but the only blocking thread is held.
            // A real Tokio File must keep the cancellation pending until flush
            // joins its queued filesystem work, rather than dropping that work.
            assert_eq!(std::fs::metadata(&path)?.len(), 0);
            assert!(!task.is_finished());
            release.send(())?;
            assert!(task.await?.is_err());
            blocker.await?;
            assert_eq!(std::fs::read(&path)?, b"accepted pending filesystem write");
            Ok::<(), Box<dyn std::error::Error>>(())
        })?;
        Ok(())
    }
}
