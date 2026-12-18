// SPDX-License-Identifier: Apache-2.0

#![expect(
    unreachable_pub,
    reason = "Test targets compile shared fixtures as private modules."
)]
#![expect(
    clippy::disallowed_macros,
    reason = "Integration fixtures report diagnostics on the console."
)]

#[path = "interop/peer.rs"]
mod peer;
#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
#[path = "support/process.rs"]
mod process;
#[path = "interop/rooms.rs"]
mod rooms;
#[path = "interop/suite.rs"]
mod suite;

#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
mod support {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use rustls::{ClientConfig, SupportedProtocolVersion};

    use super::TestResult;
    use super::process::TIMEOUT;
    pub use client::{Client, PlainClient};

    #[path = "../../support/client.rs"]
    mod client;
    #[path = "../../support/federation/pki.rs"]
    pub mod pki;
    #[path = "../../support/xml.rs"]
    pub mod xml;

    const OPEN: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' version='1.0'>";
    pub const TLS_NAMESPACE: &str = "urn:ietf:params:xml:ns:xmpp-tls";
    pub const SASL_NAMESPACE: &str = "urn:ietf:params:xml:ns:xmpp-sasl";
    const BIND_NAMESPACE: &str = "urn:ietf:params:xml:ns:xmpp-bind";
    const ROSTER_VERSIONING_NAMESPACE: &str = "urn:xmpp:features:rosterver";
    const PRE_APPROVAL_NAMESPACE: &str = "urn:xmpp:features:pre-approval";
    const STREAM_ERRORS: &str = "urn:ietf:params:xml:ns:xmpp-streams";

    /// The shared client takes the server to connect to as a type of this name.
    pub struct C2sSuite {
        pub address: SocketAddr,
        pub tls: Arc<ClientConfig>,
        pub domain: Option<&'static str>,
    }

    impl C2sSuite {
        pub fn client_domain_override(&self) -> Option<&str> {
            self.domain
        }

        pub fn tls_with_versions(
            &self,
            _: &[&'static SupportedProtocolVersion],
        ) -> TestResult<Arc<ClientConfig>> {
            Err("the interoperability tests use every TLS version".into())
        }
    }
}

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;

use process::{Server, TIMEOUT};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ADMIN_SOCKET: &str = "private/admin.sock";

fn create_account(server: &Server, jid: &str, password: &str) -> TestResult {
    let body = serde_json::json!({ "jid": jid, "password": password }).to_string();
    admin(server, "POST", "/v1/accounts", &body)?;
    Ok(())
}

fn admin(server: &Server, method: &str, path: &str, body: &str) -> TestResult<String> {
    let mut stream = UnixStream::connect(server.directory.path().join(ADMIN_SOCKET))?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (head, body) = response.split_once("\r\n\r\n").ok_or("no HTTP response")?;
    assert!(head.starts_with("HTTP/1.1 20"), "{response}");
    Ok(body.to_owned())
}
