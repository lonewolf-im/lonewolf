// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::error::Error;
use std::fs;
use std::future::{pending, poll_fn, ready};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use compio::buf::BufResult;
use compio::net::UnixStream;
use compio::runtime::Runtime;
use compio::time::timeout;
use compio_io::{AsyncReadExt as _, AsyncWriteExt as _};
use futures_channel::oneshot;
use futures_util::future::join;
use lonewolf_storage::RedbStorage;
use nix::libc;

use super::{Server, accept_connections, serve_connection};
use crate::deleter::{AccountDeleter, RecordDeleter};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_AFTER_TIMEOUT: Duration = Duration::from_secs(60);

struct SocketFixture {
    directory: tempfile::TempDir,
    path: PathBuf,
    storage: RedbStorage,
    deleter: Arc<dyn AccountDeleter>,
}

impl SocketFixture {
    fn new() -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("accounts.redb"))?;
        let deleter = Arc::new(RecordDeleter::new(storage.clone()));
        let path = directory.path().join("private/admin.sock");
        Ok(Self {
            directory,
            path,
            storage,
            deleter,
        })
    }

    fn create_private_parent(&self) -> TestResult {
        let parent = self.path.parent().ok_or("missing parent")?;
        fs::create_dir(parent)?;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    fn bind(&self) -> io::Result<Server> {
        Server::bind(
            &self.path,
            self.storage.clone(),
            Arc::clone(&self.deleter),
            None,
            None,
            None,
        )
    }

    fn bind_error(&self) -> TestResult<io::ErrorKind> {
        Ok(self
            .bind()
            .err()
            .ok_or("accepted an existing or public socket path")?
            .kind())
    }
}

#[test]
fn binding_creates_private_directory_and_socket_and_drop_removes_socket() -> TestResult {
    let fixture = SocketFixture::new()?;
    Runtime::new()?.block_on(async {
        let server = fixture.bind()?;
        assert_eq!(
            fs::metadata(fixture.path.parent().ok_or("missing parent")?)?.mode() & 0o777,
            0o700
        );
        assert_eq!(fs::metadata(&fixture.path)?.mode() & 0o777, 0o600);
        drop(server);
        assert!(!fixture.path.exists());
        Ok(())
    })
}

#[test]
fn binding_refuses_a_live_socket_and_preserves_its_inode() -> TestResult {
    let fixture = SocketFixture::new()?;
    Runtime::new()?.block_on(async {
        let server = fixture.bind()?;
        let before = fs::symlink_metadata(&fixture.path)?;
        assert_eq!(fixture.bind_error()?, io::ErrorKind::AddrInUse);
        let after = fs::symlink_metadata(&fixture.path)?;
        assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
        assert!(after.file_type().is_socket());
        drop(server);
        assert!(!fixture.path.exists());
        Ok(())
    })
}

#[test]
fn binding_refuses_a_stale_socket_and_preserves_its_inode() -> TestResult {
    let fixture = SocketFixture::new()?;
    fixture.create_private_parent()?;
    let stale = std::os::unix::net::UnixListener::bind(&fixture.path)?;
    drop(stale);
    let before = fs::symlink_metadata(&fixture.path)?;
    Runtime::new()?.block_on(async {
        assert_eq!(fixture.bind_error()?, io::ErrorKind::AddrInUse);
        let after = fs::symlink_metadata(&fixture.path)?;
        assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
        assert!(after.file_type().is_socket());
        Ok(())
    })
}

#[test]
fn binding_refuses_an_existing_file_and_preserves_its_contents() -> TestResult {
    let fixture = SocketFixture::new()?;
    fixture.create_private_parent()?;
    fs::write(&fixture.path, "keep")?;
    Runtime::new()?.block_on(async {
        assert_eq!(fixture.bind_error()?, io::ErrorKind::AddrInUse);
        assert_eq!(fs::read_to_string(&fixture.path)?, "keep");
        Ok(())
    })
}

#[test]
fn binding_refuses_a_dangling_symlink_and_preserves_its_target() -> TestResult {
    let fixture = SocketFixture::new()?;
    fixture.create_private_parent()?;
    let target = fixture.directory.path().join("target");
    symlink(&target, &fixture.path)?;
    Runtime::new()?.block_on(async {
        assert_eq!(fixture.bind_error()?, io::ErrorKind::AddrInUse);
        assert_eq!(fs::read_link(&fixture.path)?, target);
        assert!(!target.try_exists()?);
        Ok(())
    })
}

#[test]
fn dropping_the_server_preserves_a_replacement_file() -> TestResult {
    let fixture = SocketFixture::new()?;
    Runtime::new()?.block_on(async {
        let server = fixture.bind()?;
        fs::remove_file(&fixture.path)?;
        fs::write(&fixture.path, "replacement")?;
        drop(server);
        assert_eq!(fs::read_to_string(&fixture.path)?, "replacement");
        Ok(())
    })
}

#[test]
fn binding_refuses_a_public_parent_with_permission_denied() -> TestResult {
    let fixture = SocketFixture::new()?;
    let parent = fixture.path.parent().ok_or("missing parent")?;
    fs::create_dir(parent)?;
    fs::set_permissions(parent, fs::Permissions::from_mode(0o755))?;
    Runtime::new()?.block_on(async {
        assert_eq!(fixture.bind_error()?, io::ErrorKind::PermissionDenied);
        assert_eq!(fs::metadata(parent)?.mode() & 0o777, 0o755);
        assert!(!fixture.path.exists());
        Ok(())
    })
}

#[test]
fn accepts_of_closed_connections_are_skipped_without_a_wait() -> TestResult {
    Runtime::new()?.block_on(async {
        for kind in [
            io::ErrorKind::Interrupted,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
        ] {
            let accepts = Cell::new(0);
            let (stop, stopped) = oneshot::channel();
            let stop = Cell::new(Some(stop));
            let (result, _) = timeout(
                TIMEOUT,
                accept_connections(
                    || {
                        poll_fn(|_| {
                            accepts.set(accepts.get() + 1);
                            match accepts.get() {
                                1 => Poll::Ready(Err(io::Error::from(kind))),
                                2 => Poll::Ready(Ok(())),
                                _ => Poll::Pending,
                            }
                        })
                    },
                    |()| async {
                        if let Some(stop) = stop.take() {
                            assert!(stop.send(()).is_ok());
                        }
                    },
                    async { stopped.await.map_err(io::Error::other) },
                    RETRY_AFTER_TIMEOUT,
                ),
            )
            .await?;
            result?;
        }
        Ok(())
    })
}

#[test]
fn request_is_answered_after_descriptors_run_out() -> TestResult {
    let fixture = SocketFixture::new()?;
    Runtime::new()?.block_on(async {
        let server = fixture.bind()?;
        let exhausted = Cell::new(true);
        let (stop, stopped) = oneshot::channel();
        let serving = accept_connections(
            || {
                let exhausted = exhausted.take();
                let listener = &server.listener;
                async move {
                    if exhausted {
                        return Err(io::Error::from_raw_os_error(libc::EMFILE));
                    }
                    listener.accept().await
                }
            },
            |(stream, _)| serve_connection(stream, server.router.clone()),
            async { stopped.await.map_err(io::Error::other) },
            Duration::from_millis(10),
        );
        let request = async {
            let mut client = UnixStream::connect(&fixture.path).await?;
            let BufResult(written, _) = client
                .write_all(b"GET /v1/accounts HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await;
            written?;
            let BufResult(read, response) = client.read_to_end(Vec::new()).await;
            read?;
            assert!(response.starts_with(b"HTTP/1.1 200 OK"));
            stop.send(()).map_err(|()| "accepting stopped early")?;
            TestResult::Ok(())
        };
        let ((result, _), answered) = timeout(TIMEOUT, join(serving, request)).await?;
        answered?;
        Ok(result?)
    })
}

#[test]
fn connections_are_served_while_accepting_waits_for_descriptors() -> TestResult {
    Runtime::new()?.block_on(async {
        let accepts = Cell::new(0);
        let (release, released) = oneshot::channel();
        let (release, released) = (Cell::new(Some(release)), Cell::new(Some(released)));
        let (stop, stopped) = oneshot::channel();
        let stop = Cell::new(Some(stop));
        let (result, connections) = timeout(
            TIMEOUT,
            accept_connections(
                || {
                    poll_fn(|_| {
                        accepts.set(accepts.get() + 1);
                        match accepts.get() {
                            1 => Poll::Ready(Ok(())),
                            2 => {
                                assert!(release.take().unwrap().send(()).is_ok());
                                Poll::Ready(Err(io::Error::from_raw_os_error(libc::EMFILE)))
                            }
                            _ => panic!("accepted during the wait"),
                        }
                    })
                },
                |()| async {
                    released.take().unwrap().await.unwrap();
                    assert!(stop.take().unwrap().send(()).is_ok());
                },
                async { stopped.await.map_err(io::Error::other) },
                RETRY_AFTER_TIMEOUT,
            ),
        )
        .await?;
        result?;
        assert!(connections.is_empty());
        Ok(())
    })
}

#[test]
fn shutdown_does_not_wait_for_descriptors() -> TestResult {
    Runtime::new()?.block_on(async {
        let accepts = Cell::new(0);
        let (stop, stopped) = oneshot::channel();
        let stop = Cell::new(Some(stop));
        let (result, _) = timeout(
            TIMEOUT,
            accept_connections(
                || {
                    poll_fn(|_| {
                        accepts.set(accepts.get() + 1);
                        assert_eq!(accepts.get(), 1, "accepted during the wait");
                        assert!(stop.take().unwrap().send(()).is_ok());
                        Poll::Ready(Err(io::Error::from_raw_os_error(libc::EMFILE)))
                    })
                },
                |()| ready(()),
                async { stopped.await.map_err(io::Error::other) },
                RETRY_AFTER_TIMEOUT,
            ),
        )
        .await?;
        Ok(result?)
    })
}

#[test]
fn fatal_accept_error_ends_accepting_and_keeps_open_connections() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut accepts = [Ok(()), Err(io::Error::from_raw_os_error(libc::EINVAL))].into_iter();
        let (result, connections) = timeout(
            TIMEOUT,
            accept_connections(
                || ready(accepts.next().unwrap()),
                |()| pending(),
                pending(),
                RETRY_AFTER_TIMEOUT,
            ),
        )
        .await?;
        assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EINVAL));
        assert_eq!(connections.len(), 1);
        Ok(())
    })
}
