//! NBD server loop.
//!
//! One connection serves one exported block device. Requests are processed in
//! order, which makes FLUSH a natural barrier and keeps write ordering simple
//! to reason about. Multiple devices use independent connections and can make
//! progress concurrently.
//!
//! Lifecycle:
//! - a clean client disconnect or a cancelled shutdown token ends the loop;
//! - a shutdown waits for the request already in flight, then closes;
//! - a partial header or a socket error is treated as an abrupt disconnect and
//!   still returns a summary so the exporter can release the device.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use crate::core::error::AppError;
use crate::nbd::backend::{BlockBackend, NBD_BLOCK_SIZE, errno_for};
use crate::nbd::protocol::{
    NBD_CMD_DISC, NBD_CMD_FLUSH, NBD_CMD_READ, NBD_CMD_TRIM, NBD_CMD_WRITE, NBD_CMD_WRITE_ZEROES,
    NBD_ERR_EINVAL, NBD_ERR_EIO, NBD_ERR_EOPNOTSUPP, Reply, Request,
};
use crate::observability::Metrics;
use crate::observability::http::names;

#[derive(Debug, Clone)]
pub struct NbdServerConfig {
    /// Backstop timeout for one request. The backend applies the configured
    /// quorum timeout first; this catches wedged operations.
    pub request_timeout: Duration,
    /// Largest READ/WRITE payload accepted.
    pub max_request_bytes: u32,
    /// Time allowed for the final best-effort flush on graceful shutdown.
    pub shutdown_grace: Duration,
}

impl Default for NbdServerConfig {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(35),
            max_request_bytes: 4 * 1024 * 1024,
            shutdown_grace: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionEnd {
    ClientDisconnect,
    Shutdown,
    ProtocolError,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SessionSummary {
    pub requests: u64,
    pub reads: u64,
    pub writes: u64,
    pub flushes: u64,
    pub end: Option<SessionEnd>,
}

enum HandleError {
    Disconnected,
    Protocol(String),
}

enum HandleResult {
    Ok,
    Error { timeout: bool },
    Disconnect,
}

/// Serves requests on one connected stream until the peer disconnects or the
/// shutdown token is cancelled.
pub async fn serve_connection<S>(
    mut stream: S,
    backend: Arc<dyn BlockBackend>,
    config: NbdServerConfig,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) -> Result<SessionSummary, AppError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    if config.max_request_bytes < NBD_BLOCK_SIZE as u32 {
        return Err(AppError::Configuration(
            "NBD max_request_bytes must be at least 4096".into(),
        ));
    }
    if config.request_timeout.is_zero() {
        return Err(AppError::Configuration(
            "NBD request timeout must be positive".into(),
        ));
    }

    let mut summary = SessionSummary::default();
    loop {
        let request = tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                summary.end = Some(SessionEnd::Shutdown);
                break;
            }
            request = Request::read_from(&mut stream) => request,
        };

        let request = match request {
            Ok(Some(request)) => request,
            Ok(None) => {
                summary.end = Some(SessionEnd::ClientDisconnect);
                break;
            }
            Err(error) if is_disconnect(&error) => {
                summary.end = Some(SessionEnd::ClientDisconnect);
                break;
            }
            Err(error) => {
                tracing::warn!(
                    volume = backend.volume_id(),
                    error = %error,
                    "NBD protocol error; closing connection"
                );
                summary.end = Some(SessionEnd::ProtocolError);
                break;
            }
        };

        summary.requests += 1;
        match request.command {
            NBD_CMD_READ => summary.reads += 1,
            NBD_CMD_WRITE => summary.writes += 1,
            NBD_CMD_FLUSH => summary.flushes += 1,
            _ => {}
        }

        let operation = request.command_name();
        let started = Instant::now();
        let result = handle_request(&mut stream, &backend, &config, &request).await;
        metrics.observe(
            names::NBD_REQUEST_DURATION_SECONDS,
            &[("op", operation)],
            started.elapsed().as_secs_f64(),
        );

        match result {
            Ok(HandleResult::Ok) => metrics.counter_inc(
                names::NBD_REQUESTS_TOTAL,
                &[("op", operation), ("result", "ok")],
            ),
            Ok(HandleResult::Error { timeout }) => {
                metrics.counter_inc(
                    names::NBD_REQUESTS_TOTAL,
                    &[
                        ("op", operation),
                        ("result", if timeout { "timeout" } else { "error" }),
                    ],
                );
                if timeout {
                    metrics.counter_inc(
                        names::NBD_QUORUM_FAILURES_TOTAL,
                        &[("reason", "request_timeout")],
                    );
                }
            }
            Ok(HandleResult::Disconnect) => {
                metrics.counter_inc(
                    names::NBD_REQUESTS_TOTAL,
                    &[("op", operation), ("result", "ok")],
                );
                summary.end = Some(SessionEnd::ClientDisconnect);
                break;
            }
            Err(HandleError::Disconnected) => {
                summary.end = Some(SessionEnd::ClientDisconnect);
                break;
            }
            Err(HandleError::Protocol(message)) => {
                tracing::warn!(
                    volume = backend.volume_id(),
                    %message,
                    "NBD protocol error; closing connection"
                );
                summary.end = Some(SessionEnd::ProtocolError);
                break;
            }
        }
    }

    if summary.end == Some(SessionEnd::Shutdown) {
        // Requests are processed in order, so no earlier write is in flight.
        // The engine already fsynced acknowledged writes; this flush verifies
        // quorum reachability before the device goes away.
        match tokio::time::timeout(config.shutdown_grace, backend.flush()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(
                    volume = backend.volume_id(),
                    error = %error,
                    "NBD shutdown flush did not reach quorum"
                );
            }
            Err(_) => {
                tracing::warn!(volume = backend.volume_id(), "NBD shutdown flush timed out");
            }
        }
    }

    Ok(summary)
}

async fn handle_request<S>(
    stream: &mut S,
    backend: &Arc<dyn BlockBackend>,
    config: &NbdServerConfig,
    request: &Request,
) -> Result<HandleResult, HandleError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    match request.command {
        NBD_CMD_READ => handle_read(stream, backend, config, request).await,
        NBD_CMD_WRITE => handle_write(stream, backend, config, request).await,
        NBD_CMD_FLUSH => {
            let result = tokio::time::timeout(config.request_timeout, backend.flush()).await;
            reply_from_result(stream, request, result).await
        }
        NBD_CMD_DISC => Ok(HandleResult::Disconnect),
        NBD_CMD_TRIM => {
            send_error(stream, request, NBD_ERR_EOPNOTSUPP).await?;
            Ok(HandleResult::Error { timeout: false })
        }
        NBD_CMD_WRITE_ZEROES => {
            send_error(stream, request, NBD_ERR_EOPNOTSUPP).await?;
            Ok(HandleResult::Error { timeout: false })
        }
        _ => {
            send_error(stream, request, NBD_ERR_EINVAL).await?;
            Ok(HandleResult::Error { timeout: false })
        }
    }
}

async fn handle_read<S>(
    stream: &mut S,
    backend: &Arc<dyn BlockBackend>,
    config: &NbdServerConfig,
    request: &Request,
) -> Result<HandleResult, HandleError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let length = request.length as usize;
    if length == 0 || request.length > config.max_request_bytes {
        send_error(stream, request, NBD_ERR_EINVAL).await?;
        return Ok(HandleResult::Error { timeout: false });
    }
    if request.offset.checked_add(length as u64).is_none() {
        send_error(stream, request, NBD_ERR_EINVAL).await?;
        return Ok(HandleResult::Error { timeout: false });
    }

    let result =
        tokio::time::timeout(config.request_timeout, backend.read(request.offset, length)).await;
    match result {
        Ok(Ok(data)) if data.len() == length => {
            Reply::ok(request.handle)
                .write_to(stream)
                .await
                .map_err(|_| HandleError::Disconnected)?;
            stream
                .write_all(&data)
                .await
                .map_err(|_| HandleError::Disconnected)?;
            Ok(HandleResult::Ok)
        }
        Ok(Ok(data)) => {
            tracing::warn!(
                volume = backend.volume_id(),
                expected = length,
                got = data.len(),
                "NBD backend returned a short read"
            );
            send_error(stream, request, NBD_ERR_EIO).await?;
            Ok(HandleResult::Error { timeout: false })
        }
        Ok(Err(error)) => {
            send_error(stream, request, errno_for(&error)).await?;
            Ok(HandleResult::Error { timeout: false })
        }
        Err(_) => {
            send_error(stream, request, NBD_ERR_EIO).await?;
            Ok(HandleResult::Error { timeout: true })
        }
    }
}

async fn handle_write<S>(
    stream: &mut S,
    backend: &Arc<dyn BlockBackend>,
    config: &NbdServerConfig,
    request: &Request,
) -> Result<HandleResult, HandleError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    if request.length > config.max_request_bytes {
        // The payload length is untrusted. Closing is safer than trying to
        // drain an unbounded amount of data.
        return Err(HandleError::Protocol(format!(
            "write length {} exceeds limit {}",
            request.length, config.max_request_bytes
        )));
    }

    let length = request.length as usize;
    let mut data = vec![0u8; length];
    if length > 0 {
        stream.read_exact(&mut data).await.map_err(|error| {
            if is_disconnect(&error) {
                HandleError::Disconnected
            } else {
                HandleError::Protocol(format!("short write payload: {error}"))
            }
        })?;
    }

    let result = tokio::time::timeout(
        config.request_timeout,
        backend.write(request.offset, &data, request.fua()),
    )
    .await;
    reply_from_result(stream, request, result).await
}

async fn reply_from_result<S>(
    stream: &mut S,
    request: &Request,
    result: Result<Result<(), AppError>, tokio::time::error::Elapsed>,
) -> Result<HandleResult, HandleError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    match result {
        Ok(Ok(())) => {
            Reply::ok(request.handle)
                .write_to(stream)
                .await
                .map_err(|_| HandleError::Disconnected)?;
            Ok(HandleResult::Ok)
        }
        Ok(Err(error)) => {
            send_error(stream, request, errno_for(&error)).await?;
            Ok(HandleResult::Error { timeout: false })
        }
        Err(_) => {
            send_error(stream, request, NBD_ERR_EIO).await?;
            Ok(HandleResult::Error { timeout: true })
        }
    }
}

async fn send_error<S>(stream: &mut S, request: &Request, errno: u32) -> Result<(), HandleError>
where
    S: AsyncWrite + Unpin,
{
    Reply::error(request.handle, errno)
        .write_to(stream)
        .await
        .map_err(|_| HandleError::Disconnected)
}

fn is_disconnect(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionAborted
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use tokio::io::duplex;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct MemoryBackend {
        data: Mutex<Vec<u8>>,
        flush_calls: Mutex<u64>,
        fail_reads: AtomicBool,
        write_delay: Mutex<Duration>,
        write_started: Notify,
        write_finished: AtomicBool,
    }

    impl MemoryBackend {
        fn with_size(size: usize) -> Arc<Self> {
            Arc::new(Self {
                data: Mutex::new(vec![0; size]),
                ..Self::default()
            })
        }
    }

    #[async_trait]
    impl BlockBackend for MemoryBackend {
        fn volume_id(&self) -> &str {
            "vol-1"
        }
        fn size_bytes(&self) -> u64 {
            self.data.lock().unwrap().len() as u64
        }
        async fn read(&self, offset: u64, length: usize) -> Result<Vec<u8>, AppError> {
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(AppError::Unavailable("injected read failure".into()));
            }
            let data = self.data.lock().unwrap();
            Ok(data[offset as usize..offset as usize + length].to_vec())
        }
        async fn write(&self, offset: u64, data: &[u8], _fua: bool) -> Result<(), AppError> {
            let delay = *self.write_delay.lock().unwrap();
            self.write_started.notify_one();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let mut storage = self.data.lock().unwrap();
            storage[offset as usize..offset as usize + data.len()].copy_from_slice(data);
            self.write_finished.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn flush(&self) -> Result<(), AppError> {
            *self.flush_calls.lock().unwrap() += 1;
            Ok(())
        }
    }

    fn config() -> NbdServerConfig {
        NbdServerConfig {
            request_timeout: Duration::from_millis(200),
            max_request_bytes: 64 * 1024,
            shutdown_grace: Duration::from_secs(1),
        }
    }

    fn request(command: u32, flags: u32, offset: u64, length: u32) -> Request {
        Request::new(command, flags, [9; 8], offset, length)
    }

    async fn send(client: &mut tokio::io::DuplexStream, request: &Request, data: &[u8]) {
        client.write_all(&request.encode()).await.unwrap();
        if !data.is_empty() {
            client.write_all(data).await.unwrap();
        }
    }

    #[tokio::test]
    async fn write_read_flush_round_trip() {
        let memory = MemoryBackend::with_size(8192);
        let backend: Arc<dyn BlockBackend> = memory.clone();
        let (mut client, server_stream) = duplex(64 * 1024);
        let metrics = Arc::new(Metrics::new());
        let token = CancellationToken::new();
        let server = tokio::spawn(serve_connection(
            server_stream,
            Arc::clone(&backend),
            config(),
            Arc::clone(&metrics),
            token.clone(),
        ));

        let payload = vec![0x7a; 4096];
        send(
            &mut client,
            &request(NBD_CMD_WRITE, 1 << 16, 4096, 4096),
            &payload,
        )
        .await;
        let reply = Reply::read_from(&mut client).await.unwrap();
        assert!(reply.is_ok());

        send(&mut client, &request(NBD_CMD_READ, 0, 4096, 4096), &[]).await;
        let reply = Reply::read_from(&mut client).await.unwrap();
        assert!(reply.is_ok());
        let mut data = vec![0u8; 4096];
        client.read_exact(&mut data).await.unwrap();
        assert_eq!(data, payload);

        send(&mut client, &request(NBD_CMD_FLUSH, 0, 0, 0), &[]).await;
        assert!(Reply::read_from(&mut client).await.unwrap().is_ok());
        assert_eq!(*memory.flush_calls.lock().unwrap(), 1);

        drop(client);
        let summary = server.await.unwrap().unwrap();
        assert_eq!(summary.requests, 3);
        assert_eq!(summary.reads, 1);
        assert_eq!(summary.writes, 1);
        assert_eq!(summary.flushes, 1);
        assert_eq!(summary.end, Some(SessionEnd::ClientDisconnect));
        let rendered = metrics.render();
        assert!(rendered.contains("ksp_nbd_requests_total{op=\"read\",result=\"ok\"} 1"));
        assert!(rendered.contains("ksp_nbd_request_duration_seconds"));
    }

    #[tokio::test]
    async fn backend_error_is_returned_as_eio() {
        let memory = MemoryBackend::with_size(4096);
        memory.fail_reads.store(true, Ordering::SeqCst);
        let backend: Arc<dyn BlockBackend> = memory;
        let (mut client, server_stream) = duplex(4096);
        let token = CancellationToken::new();
        let server = tokio::spawn(serve_connection(
            server_stream,
            backend,
            config(),
            Arc::new(Metrics::new()),
            token,
        ));

        send(&mut client, &request(NBD_CMD_READ, 0, 0, 4096), &[]).await;
        let reply = Reply::read_from(&mut client).await.unwrap();
        assert_eq!(reply.error, NBD_ERR_EIO);
        drop(client);
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn request_timeout_replies_eio_and_keeps_the_session() {
        let memory = MemoryBackend::with_size(4096);
        *memory.write_delay.lock().unwrap() = Duration::from_millis(100);
        let backend: Arc<dyn BlockBackend> = memory;
        let (mut client, server_stream) = duplex(8192);
        let metrics = Arc::new(Metrics::new());
        let token = CancellationToken::new();
        let server = tokio::spawn(serve_connection(
            server_stream,
            Arc::clone(&backend),
            NbdServerConfig {
                request_timeout: Duration::from_millis(10),
                ..config()
            },
            Arc::clone(&metrics),
            token,
        ));

        send(
            &mut client,
            &request(NBD_CMD_WRITE, 0, 0, 4096),
            &vec![1; 4096],
        )
        .await;
        let reply = Reply::read_from(&mut client).await.unwrap();
        assert_eq!(reply.error, NBD_ERR_EIO);

        // The session remains usable after a timed-out request.
        send(&mut client, &request(NBD_CMD_FLUSH, 0, 0, 0), &[]).await;
        assert!(Reply::read_from(&mut client).await.unwrap().is_ok());

        drop(client);
        server.await.unwrap().unwrap();
        assert!(
            metrics
                .render()
                .contains("ksp_nbd_requests_total{op=\"write\",result=\"timeout\"} 1")
        );
        assert!(
            metrics
                .render()
                .contains("ksp_nbd_quorum_failures_total{reason=\"request_timeout\"} 1")
        );
    }

    #[tokio::test]
    async fn shutdown_waits_for_an_inflight_write() {
        let memory = MemoryBackend::with_size(4096);
        *memory.write_delay.lock().unwrap() = Duration::from_millis(60);
        let backend: Arc<dyn BlockBackend> = memory.clone();
        let (mut client, server_stream) = duplex(8192);
        let token = CancellationToken::new();
        let server = tokio::spawn(serve_connection(
            server_stream,
            Arc::clone(&backend),
            config(),
            Arc::new(Metrics::new()),
            token.clone(),
        ));

        send(
            &mut client,
            &request(NBD_CMD_WRITE, 0, 0, 4096),
            &vec![3; 4096],
        )
        .await;
        memory.write_started.notified().await;
        token.cancel();

        let reply = Reply::read_from(&mut client).await.unwrap();
        assert!(reply.is_ok());
        assert!(memory.write_finished.load(Ordering::SeqCst));

        let summary = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(summary.end, Some(SessionEnd::Shutdown));
        assert_eq!(summary.writes, 1);
        assert_eq!(*memory.flush_calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn abrupt_disconnect_ends_the_session_cleanly() {
        let backend: Arc<dyn BlockBackend> = MemoryBackend::with_size(4096);
        let (mut client, server_stream) = duplex(4096);
        let server = tokio::spawn(serve_connection(
            server_stream,
            backend,
            config(),
            Arc::new(Metrics::new()),
            CancellationToken::new(),
        ));

        // Send only the first half of a header, then drop the peer.
        client
            .write_all(&crate::nbd::protocol::NBD_REQUEST_MAGIC.to_be_bytes())
            .await
            .unwrap();
        client.write_all(&[0u8; 4]).await.unwrap();
        drop(client);

        let summary = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(summary.end, Some(SessionEnd::ClientDisconnect));
    }

    #[tokio::test]
    async fn oversized_write_closes_the_connection() {
        let backend: Arc<dyn BlockBackend> = MemoryBackend::with_size(4096);
        let (mut client, server_stream) = duplex(4096);
        let server = tokio::spawn(serve_connection(
            server_stream,
            backend,
            NbdServerConfig {
                max_request_bytes: 4096,
                ..config()
            },
            Arc::new(Metrics::new()),
            CancellationToken::new(),
        ));
        send(&mut client, &request(NBD_CMD_WRITE, 0, 0, 8192), &[]).await;
        let summary = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(summary.end, Some(SessionEnd::ProtocolError));
    }
}
