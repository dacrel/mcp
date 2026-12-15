use std::io::IsTerminal;
use std::sync::Arc;

use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument as _;
use tracing::instrument::WithSubscriber as _;
use uuid::Uuid;

use crate::mcp::{
    JSONRPC_INVALID_REQUEST, JSONRPC_PARSE_ERROR, JsonRpcResponse, McpServer, jsonrpc_error,
};

/// Maximum permitted byte length of a single line-delimited JSON-RPC 2.0 frame over stdio (1 MiB,
/// matching the Streamable HTTP `/mcp` body limit).
pub const MAX_STDIO_LINE_BYTES: usize = 1024 * 1024;
/// Maximum number of concurrent asynchronous JSON-RPC frames executed in parallel over stdio.
pub const MAX_STDIO_CONCURRENCY: usize = 16;
const STDIO_OUTBOUND_QUEUE_CAPACITY: usize = 32;
const STDIO_BUF_SHRINK_THRESHOLD: usize = 64 * 1024;
const STDIN_READ_CHUNK_BYTES: usize = 8 * 1024;
const STDIN_CHANNEL_CAPACITY: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundedLine {
    Eof,
    Line,
    TooLong,
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<BoundedLine> {
    buf.clear();
    let mut total_read: usize = 0;
    let mut exceeded = false;

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if total_read == 0 {
                return Ok(BoundedLine::Eof);
            }
            return Ok(if exceeded {
                buf.clear();
                BoundedLine::TooLong
            } else {
                BoundedLine::Line
            });
        }

        let newline_pos = available.iter().position(|&b| b == b'\n');
        let to_consume = match newline_pos {
            Some(pos) => pos + 1,
            None => available.len(),
        };

        total_read = total_read.saturating_add(to_consume);
        if !exceeded {
            if total_read > max_bytes {
                exceeded = true;
                buf.clear();
            } else {
                buf.extend_from_slice(&available[..to_consume]);
            }
        }

        reader.consume(to_consume);

        if newline_pos.is_some() {
            return Ok(if exceeded {
                BoundedLine::TooLong
            } else {
                BoundedLine::Line
            });
        }
    }
}

#[cfg(unix)]
fn isolate_fd(
    source_fd: std::ffi::c_int,
    redirect_to_fd: std::ffi::c_int,
) -> std::io::Result<std::fs::File> {
    use std::os::fd::{AsRawFd, FromRawFd};

    unsafe extern "C" {
        fn dup(fd: std::ffi::c_int) -> std::ffi::c_int;
        fn dup2(oldfd: std::ffi::c_int, newfd: std::ffi::c_int) -> std::ffi::c_int;
    }

    // Duplicate `source_fd` into a private descriptor dedicated exclusively to JSON-RPC output.
    // SAFETY: `dup` is called on a valid Unix file descriptor; negative errors are checked before
    // wrapping the returned descriptor in `std::fs::File`.
    let jsonrpc_fd = unsafe { dup(source_fd) };
    if jsonrpc_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }

    // Take immediate RAII ownership so `jsonrpc_fd` cannot leak on any error path.
    // SAFETY: `jsonrpc_fd` was freshly allocated by `dup` above and has no other owner.
    let file = unsafe { std::fs::File::from_raw_fd(jsonrpc_fd) };

    let dup2_retry = |oldfd: std::ffi::c_int, newfd: std::ffi::c_int| -> std::io::Result<()> {
        loop {
            // SAFETY: `dup2` atomically redirects `newfd` to refer to `oldfd`'s open file
            // description.
            let rc = unsafe { dup2(oldfd, newfd) };
            if rc >= 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
    };

    if let Err(err) = dup2_retry(redirect_to_fd, source_fd) {
        // If stderr is closed (e.g. daemon started with `2>&-`), redirect fd 1 to `/dev/null`
        // rather than leaving fd 1 pointing at the JSON-RPC stream or unallocated.
        if let Ok(dev_null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
            let _ = dup2_retry(dev_null.as_raw_fd(), source_fd);
        } else {
            return Err(err);
        }
    }

    Ok(file)
}

#[cfg(unix)]
fn isolate_stdout_unix() -> std::io::Result<std::fs::File> {
    use std::io::Write as _;

    const STDOUT_FD: std::ffi::c_int = 1;
    const STDERR_FD: std::ffi::c_int = 2;

    // Flush any buffered Rust stdout before redirecting fd 1 -> fd 2 so no pending output leaks
    // onto stderr after the descriptor swap.
    let _ = std::io::stdout().flush();
    isolate_fd(STDOUT_FD, STDERR_FD)
}

/// `AsyncBufRead` adapter backed by a detached OS thread so blocked `stdin` reads never park on
/// Tokio's `spawn_blocking` pool and therefore never stall runtime shutdown on `SIGTERM`/`Ctrl-C`.
struct ThreadStdinReader {
    rx: mpsc::Receiver<std::io::Result<Vec<u8>>>,
    current: Vec<u8>,
    pos: usize,
    eof: bool,
}

impl ThreadStdinReader {
    fn spawn_stdin() -> std::io::Result<Self> {
        Self::spawn_reader(std::io::stdin())
    }

    fn spawn_reader<R: std::io::Read + Send + 'static>(mut reader: R) -> std::io::Result<Self> {
        let (tx, rx) = mpsc::channel(STDIN_CHANNEL_CAPACITY);
        std::thread::Builder::new()
            .name("dacrel-stdio-stdin".to_string())
            .spawn(move || {
                let mut buf = vec![0u8; STDIN_READ_CHUNK_BYTES];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            if tx.blocking_send(Ok(buf[..n].to_vec())).is_err() {
                                break;
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            let _ = tx.blocking_send(Err(err));
                            break;
                        }
                    }
                }
            })?;
        Ok(Self {
            rx,
            current: Vec::new(),
            pos: 0,
            eof: false,
        })
    }
}

impl AsyncRead for ThreadStdinReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.as_mut().poll_fill_buf(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Err(err)) => std::task::Poll::Ready(Err(err)),
            std::task::Poll::Ready(Ok(avail)) => {
                let amt = avail.len().min(buf.remaining());
                buf.put_slice(&avail[..amt]);
                self.consume(amt);
                std::task::Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncBufRead for ThreadStdinReader {
    fn poll_fill_buf(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<&[u8]>> {
        let this = self.get_mut();
        while this.pos >= this.current.len() {
            if this.eof {
                return std::task::Poll::Ready(Ok(&[]));
            }
            match this.rx.poll_recv(cx) {
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    this.current = chunk;
                    this.pos = 0;
                }
                std::task::Poll::Ready(Some(Err(err))) => {
                    this.eof = true;
                    return std::task::Poll::Ready(Err(err));
                }
                std::task::Poll::Ready(None) => {
                    this.eof = true;
                    return std::task::Poll::Ready(Ok(&[]));
                }
            }
        }
        std::task::Poll::Ready(Ok(&this.current[this.pos..]))
    }

    fn consume(mut self: std::pin::Pin<&mut Self>, amt: usize) {
        self.pos = self.pos.saturating_add(amt).min(self.current.len());
        if self.pos == self.current.len() {
            self.current.clear();
            self.pos = 0;
        }
    }
}

#[cfg(unix)]
type WriterRequest = (Vec<u8>, tokio::sync::oneshot::Sender<std::io::Result<usize>>);

/// Async writer backed by an owned `std::fs::File` on a detached OS thread so the isolated stdout
/// descriptor works uniformly across pipes, sockets, terminals, and regular files without
/// requiring Tokio's `fs` feature or risking `spawn_blocking` shutdown stalls on a full pipe.
#[cfg(unix)]
struct BlockingFileWriter {
    tx: Option<std::sync::mpsc::SyncSender<WriterRequest>>,
    inflight: Option<tokio::sync::oneshot::Receiver<std::io::Result<usize>>>,
}

#[cfg(unix)]
impl BlockingFileWriter {
    fn spawn(mut file: std::fs::File) -> std::io::Result<Self> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<WriterRequest>(1);
        std::thread::Builder::new()
            .name("dacrel-stdio-stdout".to_string())
            .spawn(move || {
                use std::io::Write as _;
                while let Ok((bytes, reply)) = rx.recv() {
                    let len = bytes.len();
                    let res = file.write_all(&bytes).map(|()| len);
                    let _ = reply.send(res);
                }
            })?;
        Ok(Self {
            tx: Some(tx),
            inflight: None,
        })
    }

    fn poll_inflight_write(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<usize>> {
        let Some(rx) = self.inflight.as_mut() else {
            unreachable!("poll_inflight_write called without in-flight write");
        };
        match std::pin::Pin::new(rx).poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Ok(res)) => {
                self.inflight = None;
                std::task::Poll::Ready(res)
            }
            std::task::Poll::Ready(Err(_)) => {
                self.inflight = None;
                self.tx = None;
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "stdout writer closed",
                )))
            }
        }
    }
}

#[cfg(unix)]
impl AsyncWrite for BlockingFileWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.inflight.is_some() {
            return self.poll_inflight_write(cx);
        }

        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }

        let Some(tx) = self.tx.as_ref() else {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "stdout writer closed",
            )));
        };

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if tx.send((buf.to_vec(), reply_tx)).is_err() {
            self.tx = None;
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "stdout writer closed",
            )));
        }
        self.inflight = Some(reply_rx);
        self.poll_inflight_write(cx)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.inflight.is_some() {
            return match self.poll_inflight_write(cx) {
                std::task::Poll::Pending => std::task::Poll::Pending,
                std::task::Poll::Ready(Ok(_)) => std::task::Poll::Ready(Ok(())),
                std::task::Poll::Ready(Err(err)) => std::task::Poll::Ready(Err(err)),
            };
        }
        // `std::fs::File` is unbuffered in userspace, so completed writes are already flushed to
        // the underlying kernel descriptor.
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.as_mut().poll_flush(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(res) => {
                self.tx = None;
                std::task::Poll::Ready(res)
            }
        }
    }
}

/// Run the MCP server over stdin and stdout using line-delimited JSON-RPC 2.0.
pub async fn run_stdio(server: McpServer, api_key: Option<String>) -> std::io::Result<()> {
    // On Unix, isolate the original stdout fd for JSON-RPC framing and redirect fd 1 -> fd 2 so no
    // dependency or panic hook can ever pollute stdout.
    #[cfg(unix)]
    let stdout = BlockingFileWriter::spawn(isolate_stdout_unix()?)?;
    #[cfg(not(unix))]
    let stdout = tokio::io::stdout();

    if std::io::stdin().is_terminal() {
        eprintln!(
            "dacrel-mcp: listening for JSON-RPC 2.0 on stdin (Ctrl-C to exit). Run 'dacrel-mcp --help' for usage."
        );
        if api_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .is_none()
        {
            eprintln!(
                "dacrel-mcp: DACREL_API_KEY is not set (only list_sources and send_feedback work without a key)."
            );
        }
    }

    let stdin = ThreadStdinReader::spawn_stdin()?;
    tokio::select! {
        res = serve_streams(server, api_key, stdin, stdout) => res,
        _ = stdio_shutdown_signal() => Ok(()),
    }
}

async fn stdio_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// Run the MCP line-delimited JSON-RPC 2.0 loop over arbitrary async streams (also used by tests).
pub async fn serve_streams<R, W>(
    server: McpServer,
    api_key: Option<String>,
    reader: R,
    writer: W,
) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    serve_streams_with_max_line_bytes(server, api_key, reader, writer, MAX_STDIO_LINE_BYTES).await
}

/// Returns `true` for JSON-RPC frames that `McpServer` always resolves locally in O(1) without
/// upstream I/O. Running these inline avoids task-spawn overhead, preserves deterministic FIFO
/// ordering for adjacent control/error frames, and ensures `ping` / `notifications/cancelled`
/// never stall behind saturated upstream tool slots.
fn is_sync_local_frame(payload: &Value) -> bool {
    let Some(obj) = payload.as_object() else {
        return !payload.is_array();
    };

    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return true;
    };

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return true;
    }

    match obj.get("id") {
        None => return true,
        Some(id) if !(id.is_string() || id.is_number()) => return true,
        Some(_) => {}
    }

    matches!(
        method,
        "ping"
            | "initialize"
            | "tools/list"
            | "prompts/list"
            | "prompts/get"
            | "resources/list"
            | "resources/templates/list"
    )
}

fn log_task_join_error(result: Result<(), JoinError>) {
    if let Err(err) = result {
        tracing::error!(
            is_panic = err.is_panic(),
            is_cancelled = err.is_cancelled(),
            "stdio request task failed"
        );
    }
}

async fn write_responses<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut out_rx: mpsc::Receiver<JsonRpcResponse>,
) -> std::io::Result<()> {
    let mut buf: Vec<u8> = Vec::new();
    while let Some(resp) = out_rx.recv().await {
        buf.clear();
        let est = resp.estimated_json_bytes().saturating_add(1);
        if buf.capacity() < est {
            buf.reserve(est);
        }
        resp.write_json_to(&mut buf)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        buf.push(b'\n');
        if let Err(err) = writer.write_all(&buf).await {
            if err.kind() == std::io::ErrorKind::BrokenPipe {
                return Ok(());
            }
            return Err(err);
        }
        if let Err(err) = writer.flush().await {
            if err.kind() == std::io::ErrorKind::BrokenPipe {
                return Ok(());
            }
            return Err(err);
        }
        if buf.capacity() > STDIO_BUF_SHRINK_THRESHOLD {
            buf = Vec::new();
        }
    }
    Ok(())
}

async fn dispatch_incoming<R: AsyncBufRead + Unpin>(
    server: McpServer,
    api_key: Option<String>,
    mut reader: R,
    out_tx: mpsc::Sender<JsonRpcResponse>,
    max_line_bytes: usize,
) -> std::io::Result<()> {
    let api_key: Option<Arc<str>> = api_key.map(Arc::from);
    let concurrency = Arc::new(Semaphore::new(MAX_STDIO_CONCURRENCY));
    let mut join_set: JoinSet<()> = JoinSet::new();
    let mut line_buf: Vec<u8> = Vec::new();

    loop {
        while let Some(joined) = join_set.try_join_next() {
            log_task_join_error(joined);
        }

        if line_buf.capacity() > STDIO_BUF_SHRINK_THRESHOLD {
            line_buf = Vec::new();
        }

        let immediate_response =
            match read_bounded_line(&mut reader, &mut line_buf, max_line_bytes).await? {
                BoundedLine::Eof => break,
                BoundedLine::TooLong => Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                    Value::Null,
                    JSONRPC_INVALID_REQUEST,
                    format!(
                        "JSON-RPC message exceeds maximum stdio line size of {max_line_bytes} bytes."
                    ),
                    None,
                ))),
                BoundedLine::Line => match std::str::from_utf8(&line_buf) {
                    Ok(text) => {
                        let trimmed = text.trim_start_matches('\u{feff}').trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if trimmed
                            .get(..15)
                            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("content-length:"))
                        {
                            Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                                Value::Null,
                                JSONRPC_PARSE_ERROR,
                                "MCP stdio uses newline-delimited JSON-RPC (one JSON object per line), not Content-Length headers.",
                                None,
                            )))
                        } else {
                            match serde_json::from_str::<Value>(trimmed) {
                                Ok(payload) => {
                                    let req_id = format!("mcp_{}", Uuid::new_v4().simple());
                                    if is_sync_local_frame(&payload) {
                                        server
                                            .handle_payload_serialized(
                                                payload,
                                                api_key.as_deref(),
                                                Some(req_id.as_str()),
                                            )
                                            .await
                                            .response
                                    } else {
                                        let Ok(permit) =
                                            Arc::clone(&concurrency).acquire_owned().await
                                        else {
                                            break;
                                        };
                                        let server = server.clone();
                                        let api_key = api_key.clone();
                                        let out_tx = out_tx.clone();
                                        let span = tracing::Span::current();
                                        join_set.spawn(
                                            async move {
                                                let _permit = permit;
                                                let output = server
                                                    .handle_payload_serialized(
                                                        payload,
                                                        api_key.as_deref(),
                                                        Some(req_id.as_str()),
                                                    )
                                                    .await;
                                                if let Some(resp) = output.response {
                                                    let _ = out_tx.send(resp).await;
                                                }
                                            }
                                            .instrument(span)
                                            .with_current_subscriber(),
                                        );
                                        None
                                    }
                                }
                                Err(err) => Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                                    Value::Null,
                                    JSONRPC_PARSE_ERROR,
                                    format!("Parse error: {err}"),
                                    None,
                                ))),
                            }
                        }
                    }
                    Err(err) => Some(JsonRpcResponse::Dynamic(jsonrpc_error(
                        Value::Null,
                        JSONRPC_PARSE_ERROR,
                        format!("Invalid UTF-8 in JSON-RPC message: {err}"),
                        None,
                    ))),
                },
            };

        if let Some(resp) = immediate_response
            && out_tx.send(resp).await.is_err()
        {
            join_set.abort_all();
            return Ok(());
        }
    }

    // Drain all in-flight asynchronous requests before closing stdout on stdin EOF.
    while let Some(joined) = join_set.join_next().await {
        log_task_join_error(joined);
    }

    drop(out_tx);
    Ok(())
}

/// Run the MCP stdio loop with an explicit per-line byte cap.
pub async fn serve_streams_with_max_line_bytes<R, W>(
    server: McpServer,
    api_key: Option<String>,
    reader: R,
    writer: W,
    max_line_bytes: usize,
) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let max_line_bytes = max_line_bytes.max(1);
    let (out_tx, out_rx) = mpsc::channel::<JsonRpcResponse>(STDIO_OUTBOUND_QUEUE_CAPACITY);

    let reader_fut = dispatch_incoming(server, api_key, reader, out_tx, max_line_bytes);
    let writer_fut = write_responses(writer, out_rx);
    tokio::pin!(reader_fut);
    tokio::pin!(writer_fut);

    tokio::select! {
        writer_res = &mut writer_fut => {
            // `writer_fut` only finishes while `reader_fut` is still alive if writing stopped
            // early (e.g. BrokenPipe -> Ok(()) or another I/O error). Dropping `reader_fut`
            // aborts any in-flight request tasks in its JoinSet immediately.
            writer_res
        }
        reader_res = &mut reader_fut => {
            match reader_res {
                Ok(()) => writer_fut.await,
                Err(read_err) => Err(read_err),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use axum::Router;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, duplex};
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, Notify, oneshot};

    use super::*;
    use crate::api_client::ApiClient;

    fn test_server(base_url: &str) -> McpServer {
        let client = ApiClient::new(base_url, Duration::from_secs(10)).unwrap();
        McpServer::new(client)
    }

    async fn read_json_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> Value {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await.unwrap();
        assert!(n > 0, "expected a JSON-RPC response line before EOF");
        serde_json::from_str(&line).expect("response line must be valid JSON")
    }

    #[derive(Clone)]
    struct SlowSourcesState {
        started_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
        release: Arc<Notify>,
    }

    async fn start_blocking_sources_api() -> (String, oneshot::Receiver<()>, Arc<Notify>) {
        let (started_tx, started_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let state = SlowSourcesState {
            started_tx: Arc::new(Mutex::new(Some(started_tx))),
            release: Arc::clone(&release),
        };

        let app = Router::new()
            .route(
                "/v1/sources",
                get(|State(state): State<SlowSourcesState>| async move {
                    if let Some(tx) = state.started_tx.lock().await.take() {
                        let _ = tx.send(());
                    }
                    state.release.notified().await;
                    (
                        StatusCode::OK,
                        axum::Json(json!({
                            "sources": [
                                { "code": "LEGI", "name": "Codes consolidés", "document_count": 10 }
                            ]
                        })),
                    )
                        .into_response()
                }),
            )
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), started_rx, release)
    }

    #[tokio::test]
    async fn concurrent_ping_completes_under_100ms_while_tool_call_is_blocked_and_drains_on_eof() {
        let (api_url, started_rx, release) = start_blocking_sources_api().await;
        let server = test_server(&api_url);

        let (mut client_in, server_in) = duplex(16 * 1024);
        let (server_out, client_out) = duplex(16 * 1024);

        let serve_task = tokio::spawn(serve_streams(
            server,
            None,
            BufReader::new(server_in),
            server_out,
        ));

        // 1. Send a slow `tools/call` (list_sources) that blocks on the mock server.
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"list_sources\",\"arguments\":{}}}\n",
            )
            .await
            .unwrap();
        client_in.flush().await.unwrap();

        // Wait until the mock upstream server confirms the slow request is actively in flight.
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("slow tool call should reach mock server")
            .unwrap();

        // 2. While id=1 is blocked, send `notifications/cancelled` + `ping` (id=2).
        let ping_start = Instant::now();
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":1}}\n\
                  {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n",
            )
            .await
            .unwrap();
        client_in.flush().await.unwrap();

        let mut out_reader = BufReader::new(client_out);
        let ping_resp = tokio::time::timeout(Duration::from_millis(100), read_json_line(&mut out_reader))
            .await
            .expect("ping must complete in <100ms while slow tool call is blocked");
        let ping_elapsed = ping_start.elapsed();
        assert_eq!(ping_resp["id"], 2);
        assert_eq!(ping_resp["result"], json!({}));
        assert!(
            ping_elapsed < Duration::from_millis(100),
            "expected ping < 100ms, got {ping_elapsed:?}"
        );

        // 3. Close stdin (EOF) while id=1 is still in flight; serve_streams MUST drain id=1 before returning.
        drop(client_in);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !serve_task.is_finished(),
            "serve_streams must not exit before draining in-flight tasks on stdin EOF"
        );

        // 4. Release the slow tool call and verify its response arrives and serve_streams exits cleanly.
        release.notify_one();
        let tool_resp = tokio::time::timeout(Duration::from_secs(2), read_json_line(&mut out_reader))
            .await
            .expect("in-flight tool response should arrive after release");
        assert_eq!(tool_resp["id"], 1);
        assert_eq!(tool_resp["result"]["isError"], false);

        let mut trailing = String::new();
        assert_eq!(out_reader.read_line(&mut trailing).await.unwrap(), 0);
        serve_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn adversarial_framing_errors_recovery_bom_and_lsp_hint() {
        let server = test_server("http://127.0.0.1:1");
        let (mut client_in, server_in) = duplex(16 * 1024);
        let (server_out, client_out) = duplex(16 * 1024);

        let serve_task = tokio::spawn(serve_streams_with_max_line_bytes(
            server,
            None,
            BufReader::new(server_in),
            server_out,
            128,
        ));

        // 1. Truncated JSON
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1\n")
            .await
            .unwrap();
        // 2. Invalid UTF-8 bytes
        client_in
            .write_all(b"\xff\xfe{\"jsonrpc\":\"2.0\",\"id\":2}\n")
            .await
            .unwrap();
        // 3. Multi-byte UTF-8 spanning byte index 15 (must never panic on prefix check)
        client_in
            .write_all("éééééééé\n".as_bytes())
            .await
            .unwrap();
        // 4. Oversized line (>128 bytes) followed immediately by valid recovery line
        let oversized = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"ping\",\"pad\":\"{}\"}}\n",
            "x".repeat(256)
        );
        client_in.write_all(oversized.as_bytes()).await.unwrap();
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        // 5. Leading UTF-8 BOM on valid JSON-RPC request
        client_in
            .write_all("\u{feff}{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"ping\"}\n".as_bytes())
            .await
            .unwrap();
        // 6. Blank / whitespace-only lines (silently ignored)
        client_in.write_all(b"   \r\n\n").await.unwrap();
        // 7. LSP Content-Length header hint (case-insensitive)
        client_in
            .write_all(b"Content-Length: 42\r\n")
            .await
            .unwrap();
        // 8. Final valid ping proving stream stayed healthy after all errors
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        client_in.flush().await.unwrap();
        drop(client_in);

        let mut out_reader = BufReader::new(client_out);

        let r1 = read_json_line(&mut out_reader).await;
        assert_eq!(r1["error"]["code"], JSONRPC_PARSE_ERROR);
        assert!(r1["error"]["message"].as_str().unwrap().contains("Parse error"));

        let r2 = read_json_line(&mut out_reader).await;
        assert_eq!(r2["error"]["code"], JSONRPC_PARSE_ERROR);
        assert!(
            r2["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Invalid UTF-8")
        );

        let r3 = read_json_line(&mut out_reader).await;
        assert_eq!(r3["error"]["code"], JSONRPC_PARSE_ERROR);

        let r4 = read_json_line(&mut out_reader).await;
        assert_eq!(r4["error"]["code"], JSONRPC_INVALID_REQUEST);
        assert!(
            r4["error"]["message"]
                .as_str()
                .unwrap()
                .contains("maximum stdio line size of 128 bytes")
        );

        let r5 = read_json_line(&mut out_reader).await;
        assert_eq!(r5["id"], 4);
        assert_eq!(r5["result"], json!({}));

        let r6 = read_json_line(&mut out_reader).await;
        assert_eq!(r6["id"], 5);
        assert_eq!(r6["result"], json!({}));

        let r7 = read_json_line(&mut out_reader).await;
        assert_eq!(r7["error"]["code"], JSONRPC_PARSE_ERROR);
        assert!(
            r7["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Content-Length")
        );

        let r8 = read_json_line(&mut out_reader).await;
        assert_eq!(r8["id"], 6);
        assert_eq!(r8["result"], json!({}));

        let mut eof = String::new();
        assert_eq!(out_reader.read_line(&mut eof).await.unwrap(), 0);
        serve_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn broken_pipe_returns_ok_cleanly_even_with_inflight_task() {
        let (api_url, started_rx, _release) = start_blocking_sources_api().await;
        let server = test_server(&api_url);

        let (mut client_in, server_in) = duplex(16 * 1024);
        let (server_out, client_out) = duplex(16 * 1024);

        let serve_task = tokio::spawn(serve_streams(
            server,
            None,
            BufReader::new(server_in),
            server_out,
        ));

        // Launch a slow in-flight task that will never be released.
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"list_sources\",\"arguments\":{}}}\n",
            )
            .await
            .unwrap();
        client_in.flush().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .unwrap()
            .unwrap();

        // Drop the stdout reader end to trigger BrokenPipe on the next write.
        drop(client_out);

        // Send a ping to trigger an immediate write attempt on the closed stdout pipe.
        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        client_in.flush().await.unwrap();

        // serve_streams must abort the stuck in-flight task and return Ok(()) promptly.
        let res = tokio::time::timeout(Duration::from_secs(2), serve_task)
            .await
            .expect("serve_streams should exit promptly on BrokenPipe")
            .unwrap();
        assert!(res.is_ok(), "BrokenPipe must return Ok(()), got {res:?}");
    }

    #[tokio::test]
    async fn multiple_tool_calls_execute_concurrently_without_head_of_line_blocking() {
        use tokio::sync::Barrier;

        let barrier = Arc::new(Barrier::new(2));
        let app = Router::new()
            .route(
                "/v1/sources",
                get(|State(barrier): State<Arc<Barrier>>| async move {
                    // Only completes if two `tools/call` requests reach the handler concurrently.
                    barrier.wait().await;
                    (
                        StatusCode::OK,
                        axum::Json(json!({
                            "sources": [
                                { "code": "LEGI", "name": "Codes consolidés", "document_count": 10 }
                            ]
                        })),
                    )
                        .into_response()
                }),
            )
            .with_state(barrier);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let server = test_server(&format!("http://{addr}"));
        let (mut client_in, server_in) = duplex(16 * 1024);
        let (server_out, client_out) = duplex(16 * 1024);

        let serve_task = tokio::spawn(serve_streams(
            server,
            None,
            BufReader::new(server_in),
            server_out,
        ));

        // Send two tool calls back-to-back; if stdio serialized them, the 2-party barrier would hang.
        client_in
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"name\":\"list_sources\",\"arguments\":{}}}\n\
                  {\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"tools/call\",\"params\":{\"name\":\"list_sources\",\"arguments\":{}}}\n",
            )
            .await
            .unwrap();
        client_in.flush().await.unwrap();
        drop(client_in);

        let mut out_reader = BufReader::new(client_out);
        let first = tokio::time::timeout(Duration::from_secs(2), read_json_line(&mut out_reader))
            .await
            .expect("concurrent tool calls must unblock each other at the barrier");
        let second = tokio::time::timeout(Duration::from_secs(2), read_json_line(&mut out_reader))
            .await
            .expect("second concurrent tool response should arrive");

        let mut ids = vec![first["id"].as_i64().unwrap(), second["id"].as_i64().unwrap()];
        ids.sort_unstable();
        assert_eq!(ids, vec![10, 11]);
        assert_eq!(first["result"]["isError"], false);
        assert_eq!(second["result"]["isError"], false);

        serve_task.await.unwrap().unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_fd_isolation_redirects_stray_writes_to_stderr_and_keeps_jsonrpc_clean() {
        use std::io::{Read as _, Write as _};
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;

        let (mut fake_stdout_w, mut fake_stdout_r) = UnixStream::pair().unwrap();
        let (fake_stderr_w, mut fake_stderr_r) = UnixStream::pair().unwrap();

        let isolated_file = isolate_fd(fake_stdout_w.as_raw_fd(), fake_stderr_w.as_raw_fd())
            .expect("isolate_fd should duplicate source fd and redirect it to stderr");

        // Stray write to the original fd (simulating println! or C library stdout pollution)
        // must land on stderr, never on the JSON-RPC stream.
        fake_stdout_w
            .write_all(b"stray stdout pollution\n")
            .unwrap();
        drop(fake_stdout_w);
        drop(fake_stderr_w);

        let mut stderr_captured = String::new();
        fake_stderr_r.read_to_string(&mut stderr_captured).unwrap();
        assert_eq!(stderr_captured, "stray stdout pollution\n");

        // JSON-RPC output written via BlockingFileWriter must arrive cleanly on the isolated stream.
        let mut writer = BlockingFileWriter::spawn(isolated_file).unwrap();
        writer
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n")
            .await
            .unwrap();
        writer.flush().await.unwrap();
        drop(writer);

        let mut jsonrpc_captured = String::new();
        fake_stdout_r.read_to_string(&mut jsonrpc_captured).unwrap();
        assert_eq!(
            jsonrpc_captured,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_blocking_file_writer_broken_pipe_returns_ok_in_serve_streams() {
        use std::os::fd::OwnedFd;
        use std::os::unix::net::UnixStream;

        let (writer_sock, reader_sock) = UnixStream::pair().unwrap();
        let file = std::fs::File::from(OwnedFd::from(writer_sock));
        // Close reader end so the first write from serve_streams hits EPIPE / BrokenPipe.
        drop(reader_sock);

        let server = test_server("http://127.0.0.1:1");
        let (mut client_in, server_in) = duplex(4096);
        let serve_task = tokio::spawn(serve_streams(
            server,
            None,
            BufReader::new(server_in),
            BlockingFileWriter::spawn(file).unwrap(),
        ));

        client_in
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        client_in.flush().await.unwrap();
        drop(client_in);

        let res = tokio::time::timeout(Duration::from_secs(2), serve_task)
            .await
            .expect("serve_streams with BlockingFileWriter should exit on BrokenPipe")
            .unwrap();
        assert!(res.is_ok(), "expected Ok(()) on BrokenPipe, got {res:?}");
    }

    #[cfg(unix)]
    #[test]
    fn thread_stdin_reader_does_not_stall_tokio_runtime_shutdown_while_stdin_open() {
        use std::os::unix::net::UnixStream;

        // Keep `writer_end` open so the reader thread remains blocked in `read()` when the
        // Tokio runtime shuts down (mirroring `SIGTERM` while parent keeps stdin pipe open).
        let (writer_end, reader_end) = UnixStream::pair().unwrap();
        let shutdown_start = Instant::now();
        {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let server = test_server("http://127.0.0.1:1");
                let stdin = ThreadStdinReader::spawn_reader(reader_end).unwrap();
                let (server_out, _client_out) = duplex(4096);
                let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let _ = cancel_tx.send(());
                });
                let res = tokio::select! {
                    r = serve_streams(server, None, stdin, server_out) => r,
                    _ = cancel_rx => Ok(()),
                };
                assert!(res.is_ok());
            });
            // `rt` drops here while `writer_end` is still open; MUST NOT hang.
        }
        let elapsed = shutdown_start.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "Tokio runtime shutdown stalled for {elapsed:?} with open stdin"
        );
        // Closing `writer_end` after runtime drop lets the detached reader thread exit cleanly.
        drop(writer_end);
    }
}
