// SPDX-License-Identifier: Apache-2.0

use std::fs::{self, DirBuilder, Permissions};
use std::future::Future;
use std::io;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use compio::net::{UnixListener, UnixStream};
use compio::time::{sleep, timeout};
use compio_io::compat::AsyncStream;
use futures_util::future::{Either, select};
use futures_util::stream::{FuturesUnordered, StreamExt};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use lonewolf_storage::Storage;
use lonewolf_util::listener::resource_exhausted;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::api;
use crate::deleter::AccountDeleter;
use crate::rooms::ConferenceRooms;
use crate::s2s::S2sConnections;

const MAX_CONNECTIONS: usize = 32;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Owns the socket path and removes it on drop if it still names this socket.
pub struct Server {
    listener: UnixListener,
    socket: SocketFile,
    router: Router,
}

impl Server {
    /// Requires a private parent directory owned by the current user.
    ///
    /// Creates missing directories with mode 0700 and the socket with mode 0600.
    /// Refuses existing paths, including stale sockets.
    /// The S2S listing answers `s2s_inactive` without a source, and the room routes answer
    /// `rooms_inactive` without one.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::PermissionDenied`] if the parent has another
    /// owner or permits group or other access, or [`io::ErrorKind::AddrInUse`]
    /// if the path exists. Also returns filesystem, socket, or runtime
    /// attachment errors.
    ///
    /// # Panics
    ///
    /// Panics when attaching the listener outside a compio runtime.
    pub fn bind(
        path: &Path,
        storage: impl Storage,
        deleter: Arc<dyn AccountDeleter>,
        s2s: Option<Arc<dyn S2sConnections>>,
        rooms: Option<Arc<dyn ConferenceRooms>>,
    ) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
        let parent_metadata = fs::metadata(parent)?;
        if parent_metadata.uid() != nix::unistd::geteuid().as_raw()
            || parent_metadata.mode() & 0o077 != 0
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "admin socket directory must be owned by the current user with mode 0700",
            ));
        }
        match fs::symlink_metadata(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "admin socket path already exists",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = std::os::unix::net::UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let socket = SocketFile {
            path: path.to_path_buf(),
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        fs::set_permissions(path, Permissions::from_mode(0o600))?;
        Ok(Self {
            listener: UnixListener::from_std(listener)?,
            socket,
            router: api::router(storage, deleter, s2s, rooms),
        })
    }

    /// Stops accepting on shutdown, then drains connections within their deadlines.
    ///
    /// Each connection serves one request with a 30-second deadline. An account
    /// creation or deletion that the deadline abandons still runs to completion.
    /// Up to 32 connections run concurrently on the calling runtime. Accepting
    /// waits and retries when descriptors or memory run out.
    ///
    /// # Errors
    ///
    /// Returns an accept error that a retry cannot fix or the error from `shutdown`
    /// after draining accepted connections. Individual request failures do not stop
    /// the server.
    ///
    /// # Panics
    ///
    /// Panics if it submits socket I/O or registers a connection timeout
    /// outside a compio runtime.
    pub async fn run(self, shutdown: impl Future<Output = io::Result<()>>) -> io::Result<()> {
        tracing::info!(socket_path = ?self.socket.path, "admin service started");
        let (result, mut connections) = accept_connections(
            || self.listener.accept(),
            |(stream, _)| serve_connection(stream, self.router.clone()),
            shutdown,
            ACCEPT_RETRY_DELAY,
        )
        .await;
        drop(self.listener);
        while connections.next().await.is_some() {}
        tracing::info!("admin service stopped");
        result
    }
}

/// Returns why accepting stopped and the connections that are still open.
async fn accept_connections<T, A, AF, S, C>(
    mut next_accept: A,
    mut serve: S,
    shutdown: impl Future<Output = io::Result<()>>,
    retry_delay: Duration,
) -> (io::Result<()>, FuturesUnordered<C>)
where
    A: FnMut() -> AF,
    AF: Future<Output = io::Result<T>>,
    S: FnMut(T) -> C,
    C: Future<Output = ()>,
{
    let mut shutdown = pin!(shutdown);
    let mut connections = FuturesUnordered::new();
    // Cancelling a pending accept can discard a new connection.
    let mut accept = pin!(accept_after(None, next_accept()));
    let result = loop {
        let event = {
            let progress = async {
                if connections.len() >= MAX_CONNECTIONS {
                    connections.next().await;
                    return None;
                }
                if connections.is_empty() {
                    return Some(accept.as_mut().await);
                }
                match select(accept.as_mut(), pin!(connections.next())).await {
                    Either::Left((accepted, _)) => Some(accepted),
                    Either::Right(_) => None,
                }
            };
            match select(shutdown.as_mut(), pin!(progress)).await {
                Either::Left((result, _)) => break result,
                Either::Right((event, _)) => event,
            }
        };
        let retry = match event {
            None => continue,
            Some(Ok(accepted)) => {
                connections.push(serve(accepted));
                None
            }
            Some(Err(error)) => match error.kind() {
                io::ErrorKind::Interrupted => None,
                io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset => {
                    tracing::debug!(error_kind = ?error.kind(), "admin connection closed before admission");
                    None
                }
                _ if resource_exhausted(&error) => {
                    tracing::warn!(error_kind = ?error.kind(), "admin accept delayed by resource exhaustion");
                    Some(retry_delay)
                }
                _ => break Err(error),
            },
        };
        accept.set(accept_after(retry, next_accept()));
    };
    (result, connections)
}

async fn accept_after<F: Future>(delay: Option<Duration>, accept: F) -> F::Output {
    if let Some(delay) = delay {
        sleep(delay).await;
    }
    accept.await
}

async fn serve_connection(stream: UnixStream, router: Router) {
    let io = TokioIo::new(Box::pin(AsyncStream::with_limits(4096, 16384, stream)).compat());
    let mut builder = http1::Builder::new();
    builder
        .keep_alive(false)
        .max_buf_size(16384)
        .max_headers(32);
    let connection = builder.serve_connection(io, TowerToHyperService::new(router));
    match timeout(CONNECTION_TIMEOUT, connection).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => tracing::debug!(outcome = "connection_failed", "admin connection closed"),
        Err(_) => tracing::warn!(outcome = "timeout", "admin connection deadline exceeded"),
    }
}

struct SocketFile {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        // A replacement at this path must survive cleanup of the old listener.
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
            && fs::remove_file(&self.path).is_err()
        {
            tracing::warn!("cannot remove admin socket");
        }
    }
}

#[cfg(test)]
mod tests;
