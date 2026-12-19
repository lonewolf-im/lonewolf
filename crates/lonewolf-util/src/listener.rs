// SPDX-License-Identifier: Apache-2.0

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use compio::buf::{BufResult, IntoInner as _};
use compio::driver::{ToSharedFd as _, op::Accept};
use compio::net::{TcpListener, TcpStream};
use compio::time::sleep;
use nix::errno::Errno;

/// On Apple systems a connection reset before it is accepted can have no peer address, and compio's
/// own accept panics on it.
pub async fn accept_with_checked_peer(
    listener: &TcpListener,
) -> io::Result<(TcpStream, SocketAddr)> {
    let operation = Accept::new(listener.to_shared_fd());
    let BufResult(accepted, operation) = compio::runtime::submit(operation).await;
    accepted?;
    let (socket, peer) = operation.into_inner();
    let peer = peer.as_socket().ok_or(io::ErrorKind::ConnectionAborted)?;
    Ok((TcpStream::from_std(socket.into())?, peer))
}

/// Reports whether an accept can succeed later because it only lacked descriptors or memory.
pub fn resource_exhausted(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::OutOfMemory
        || matches!(
            error.raw_os_error().map(Errno::from_raw),
            Some(Errno::EMFILE | Errno::ENFILE | Errno::ENOBUFS | Errno::ENOMEM)
        )
}

pub async fn accept_after<F: Future>(delay: Option<Duration>, accept: F) -> F::Output {
    if let Some(delay) = delay {
        sleep(delay).await;
    }
    accept.await
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io::Write as _;
    use std::net::{Ipv4Addr, TcpStream as StdTcpStream};
    use std::time::Duration;

    use compio::buf::BufResult;
    use compio::io::AsyncRead as _;
    use compio::net::TcpListener;
    use compio::runtime::Runtime;
    use compio::time::timeout;

    use super::accept_with_checked_peer;

    #[test]
    fn checked_accept_reports_the_peer_address() -> Result<(), Box<dyn Error>> {
        Runtime::new()?.block_on(async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let mut client = StdTcpStream::connect(listener.local_addr()?)?;
            let (mut stream, peer) = accept_with_checked_peer(&listener).await?;
            assert_eq!(peer, client.local_addr()?);
            client.write_all(b"x")?;
            let BufResult(read, byte) =
                timeout(Duration::from_secs(5), stream.read([0; 1])).await?;
            assert_eq!((read?, byte), (1, *b"x"));
            Ok(())
        })
    }
}
