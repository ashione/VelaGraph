//! HTTP/1.1 timing for non-pipelined clients. There is at most one in-progress
//! response and one unreported completion per socket. No cross-connection map.
use axum::{
    extract::{connect_info::Connected, ConnectInfo, FromRequestParts},
    http::{request::Parts, HeaderMap, Version},
    serve::{IncomingStream, Listener},
};
use std::{
    convert::Infallible,
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};

const ID: &str = "x-velagraph-trace-id";
const STAGES: &str = "x-velagraph-stages-ns";
const HANDLER: &str = "x-velagraph-handler-ns";
const PREVIOUS: &str = "x-velagraph-previous-ns";
const HEADER_LIMIT: usize = 1024;

pub(super) struct TimedListener(pub TcpListener);

impl Listener for TimedListener {
    type Io = Socket<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (inner, address) = Listener::accept(&mut self.0).await;
        (
            Socket {
                inner,
                connection: Connection::default(),
            },
            address,
        )
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

#[derive(Clone, Default)]
pub(super) struct Connection(Arc<Mutex<Wire>>);

impl Connected<IncomingStream<'_, TimedListener>> for Connection {
    fn connect_info(stream: IncomingStream<'_, TimedListener>) -> Self {
        stream.io().connection.clone()
    }
}

pub(super) struct Trace {
    connection: Connection,
    id: u64,
    previous: Option<Completion>,
    entered: Option<(Instant, SystemTime)>,
}

fn token(headers: &HeaderMap) -> Option<u64> {
    let mut values = headers.get_all(ID).iter();
    let raw = values.next()?.to_str().ok()?;
    if values.next().is_some() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>().ok().filter(|v| *v != 0)
}

impl<S: Send + Sync> FromRequestParts<S> for Trace {
    type Rejection = Infallible;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        let connection = parts
            .extensions
            .get::<ConnectInfo<Connection>>()
            .map(|c| c.0.clone())
            .unwrap_or_default();
        // Always consume the preceding completion, even for a rejected body,
        // unsupported version or absent trace token.
        let previous = connection.0.lock().ok().and_then(|mut w| w.begin());
        let id = if parts.version == Version::HTTP_11 {
            token(&parts.headers).unwrap_or_default()
        } else {
            0
        };
        Ok(Self {
            connection,
            id,
            previous,
            entered: (id != 0).then(|| (Instant::now(), SystemTime::now())),
        })
    }
}

impl Trace {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn ready(
        self,
        headers: &mut HeaderMap,
        body_len: usize,
        parse: u64,
        serialize: u64,
        resume: u64,
    ) {
        if self.id == 0 {
            return;
        }
        let id = self.id;
        headers.insert(
            STAGES,
            format!("{id},{parse},{serialize},{resume}")
                .parse()
                .unwrap(),
        );
        if let Some(Completion {
            id,
            to_write,
            write,
        }) = self.previous
        {
            headers.insert(
                PREVIOUS,
                format!("{id},{to_write},{write}").parse().unwrap(),
            );
        }
        if let Ok(mut wire) = self.connection.0.lock() {
            let ready = Instant::now();
            if let Some((start, wall)) = self.entered {
                // The epoch anchor is for approximate alignment on loopback
                // only. Every duration still uses the process monotonic clock.
                if let Ok(epoch) = wall.duration_since(UNIX_EPOCH) {
                    let at = epoch.as_nanos();
                    let elapsed = ready.duration_since(start).as_nanos();
                    headers.insert(HANDLER, format!("{id},{at},{elapsed}").parse().unwrap());
                }
            }
            wire.prepare(id, body_len, ready);
        }
    }
}

struct Completion {
    id: u64,
    to_write: u64,
    write: u64,
}

struct Response {
    id: u64,
    ready: Instant,
    first: Option<Instant>,
    last: Option<Instant>,
    headers_done: bool,
    remaining: usize,
}

impl Response {
    // Only inspect a bounded prefix of our own outgoing bytes. Confirm status,
    // token and exact framing before trusting a flush. Never retain body bytes.
    fn accepts(&mut self, header: &mut Vec<u8>, mut bytes: &[u8]) -> bool {
        while !self.headers_done {
            let Some((&byte, rest)) = bytes.split_first() else {
                return true;
            };
            bytes = rest;
            if header.len() >= HEADER_LIMIT {
                return false;
            }
            header.push(byte);
            if !header.ends_with(b"\r\n\r\n") {
                continue;
            }
            let Ok(raw) = std::str::from_utf8(header) else {
                return false;
            };
            if !raw.starts_with("HTTP/1.1 200 ") {
                return false;
            }
            let mut id = None;
            let mut length = None;
            for (key, value) in raw.lines().filter_map(|line| line.split_once(':')) {
                if key.eq_ignore_ascii_case(STAGES) {
                    id = value.trim().split(',').next().and_then(|v| v.parse().ok());
                } else if key.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().ok();
                } else if key.eq_ignore_ascii_case("transfer-encoding") {
                    return false;
                }
            }
            if id != Some(self.id) || length != Some(self.remaining) {
                return false;
            }
            self.headers_done = true;
        }
        let Some(remaining) = self.remaining.checked_sub(bytes.len()) else {
            return false;
        };
        self.remaining = remaining;
        true
    }
}

#[derive(Default)]
struct Wire {
    header: Vec<u8>,
    pending: Option<Response>,
    complete: Option<Completion>,
}

impl Wire {
    fn begin(&mut self) -> Option<Completion> {
        self.pending = None;
        self.complete.take()
    }

    fn prepare(&mut self, id: u64, remaining: usize, ready: Instant) {
        self.header.clear();
        self.pending = Some(Response {
            id,
            ready,
            first: None,
            last: None,
            headers_done: false,
            remaining,
        });
    }

    fn wrote<'a>(
        &mut self,
        start: Instant,
        end: Instant,
        poll: &Poll<io::Result<usize>>,
        buffers: impl Iterator<Item = &'a [u8]>,
    ) {
        // Any intervening untracked response invalidates the previous sample.
        self.complete = None;
        let Some(response) = self.pending.as_mut() else {
            return;
        };
        response.first.get_or_insert(start);
        let mut n = match poll {
            Poll::Pending => return,
            Poll::Ready(Ok(n)) if *n > 0 => *n,
            _ => {
                self.pending = None;
                return;
            }
        };
        for b in buffers {
            let part = n.min(b.len());
            if !response.accepts(&mut self.header, &b[..part]) {
                self.pending = None;
                return;
            }
            n -= part;
            if n == 0 {
                response.last = Some(end);
                return;
            }
        }
        self.pending = None;
    }

    fn flushed(&mut self, poll: &Poll<io::Result<()>>) {
        match poll {
            Poll::Pending => return,
            Poll::Ready(Err(_)) => {
                self.begin();
                return;
            }
            Poll::Ready(Ok(())) => {}
        }
        let Some(response) = &self.pending else {
            return;
        };
        if !response.headers_done || response.remaining != 0 {
            return;
        }
        if let (Some(first), Some(last)) = (response.first, response.last) {
            self.complete = Some(Completion {
                id: response.id,
                to_write: first.duration_since(response.ready).as_nanos() as u64,
                write: last.duration_since(first).as_nanos() as u64,
            });
        }
        self.pending = None;
    }
}

pub(super) struct Socket<T> {
    inner: T,
    connection: Connection,
}

impl<T: AsyncRead + Unpin> AsyncRead for Socket<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, dst)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Socket<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let start = Instant::now();
        let poll = Pin::new(&mut self.inner).poll_write(cx, bytes);
        let end = Instant::now();
        if !bytes.is_empty() {
            if let Ok(mut wire) = self.connection.0.lock() {
                wire.wrote(start, end, &poll, std::iter::once(bytes));
            }
        }
        poll
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let start = Instant::now();
        let poll = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        let end = Instant::now();
        if bufs.iter().any(|b| !b.is_empty()) {
            if let Ok(mut wire) = self.connection.0.lock() {
                wire.wrote(start, end, &poll, bufs.iter().map(|b| &b[..]));
            }
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let poll = Pin::new(&mut self.inner).poll_flush(cx);
        if let Ok(mut wire) = self.connection.0.lock() {
            wire.flushed(&poll);
        }
        poll
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Ok(mut wire) = self.connection.0.lock() {
            wire.begin();
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[path = "send_tests.rs"]
mod tests;
