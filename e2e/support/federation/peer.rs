// SPDX-License-Identifier: Apache-2.0

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::Instant;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustls::pki_types::ServerName;

use super::super::wire::{WireIo, WireSnapshot};
use super::super::xml::{CloseTransport, Element, XmlStream};
use super::super::{SASL_NAMESPACE, TIMEOUT, TLS_NAMESPACE, TestResult};

enum PeerTransport {
    Plain(TcpStream),
    Client(Box<rustls::StreamOwned<rustls::ClientConnection, WireIo<TcpStream>>>),
    Server(Box<rustls::StreamOwned<rustls::ServerConnection, WireIo<TcpStream>>>),
}
impl Read for PeerTransport {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(bytes),
            Self::Client(stream) => stream.read(bytes),
            Self::Server(stream) => stream.read(bytes),
        }
    }
}
impl Write for PeerTransport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(bytes),
            Self::Client(stream) => stream.write(bytes),
            Self::Server(stream) => stream.write(bytes),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Client(stream) => stream.flush(),
            Self::Server(stream) => stream.flush(),
        }
    }
}
impl CloseTransport for PeerTransport {
    fn close_notify(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream) => stream.shutdown(std::net::Shutdown::Write),
            Self::Client(stream) => {
                stream.conn.send_close_notify();
                stream.flush()
            }
            Self::Server(stream) => {
                stream.conn.send_close_notify();
                stream.flush()
            }
        }
    }
}

pub struct RawS2sPeer {
    stream: XmlStream<PeerTransport>,
    from: String,
    to: String,
    local_max: u32,
    local_idle: u32,
}
impl RawS2sPeer {
    pub fn expecting_limits(mut self, max_bytes: u32, idle_seconds: u32) -> Self {
        self.local_max = max_bytes;
        self.local_idle = idle_seconds;
        self
    }
    fn local_limits_xml(&self) -> String {
        limits_xml(self.local_max, self.local_idle)
    }

    pub fn connect(address: SocketAddr, from: &str, to: &str) -> TestResult<Self> {
        Self::connect_with_response_from(address, from, to, to)
    }
    pub fn connect_with_response_from(
        address: SocketAddr,
        from: &str,
        to: &str,
        response_from: &str,
    ) -> TestResult<Self> {
        let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
        configure(&socket)?;
        let mut peer = Self {
            stream: XmlStream::new(PeerTransport::Plain(socket)),
            from: from.into(),
            to: to.into(),
            local_max: 524288,
            local_idle: 600,
        };
        assert_header(
            &peer.stream.open_with(&opening(from, to))?,
            response_from,
            from,
        );
        Ok(peer)
    }
    pub fn tls_first(
        address: SocketAddr,
        from: &str,
        to: &str,
        config: Arc<rustls::ClientConfig>,
    ) -> TestResult<Self> {
        let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
        configure(&socket)?;
        let mut socket = WireIo::new(socket);
        let mut connection =
            rustls::ClientConnection::new(config, ServerName::try_from(to.to_owned())?)?;
        while connection.is_handshaking() {
            connection.complete_io(&mut socket)?;
        }
        Ok(Self {
            stream: XmlStream::new(PeerTransport::Client(Box::new(rustls::StreamOwned::new(
                connection, socket,
            )))),
            from: from.into(),
            to: to.into(),
            local_max: 524288,
            local_idle: 600,
        })
    }

    pub fn protected(
        mode: lonewolf_core::config::TlsMode,
        address: SocketAddr,
        from: &str,
        to: &str,
        config: Arc<rustls::ClientConfig>,
        expected_to: Option<&str>,
    ) -> TestResult<Self> {
        let header = opening(from, to);
        match mode {
            lonewolf_core::config::TlsMode::StartTls => {
                let mut peer = Self::connect(address, from, to)?;
                peer.expect_starttls_features()?;
                peer.start_tls_with_header(config, &header, expected_to)
            }
            lonewolf_core::config::TlsMode::Direct => {
                let mut peer = Self::tls_first(address, from, to, config)?;
                peer.open_protected(&header, expected_to)?;
                Ok(peer)
            }
        }
    }

    pub fn tls_totals(&mut self) -> TestResult<WireSnapshot> {
        match self.stream.transport() {
            PeerTransport::Plain(_) => Err("peer has no TLS transport".into()),
            PeerTransport::Client(stream) => Ok(stream.sock.counters().snapshot()),
            PeerTransport::Server(stream) => Ok(stream.sock.counters().snapshot()),
        }
    }

    pub fn peer_certificates(&mut self) -> Option<&[rustls::pki_types::CertificateDer<'static>]> {
        match self.stream.transport() {
            PeerTransport::Plain(_) => None,
            PeerTransport::Client(stream) => stream.conn.peer_certificates(),
            PeerTransport::Server(stream) => stream.conn.peer_certificates(),
        }
    }

    pub fn open_protected(&mut self, header: &str, expected_to: Option<&str>) -> TestResult {
        let response = self.stream.open_with(header)?;
        assert_eq!(
            response.attribute("from"),
            Some(self.to.as_str()),
            "{response:?}"
        );
        assert_eq!(response.attribute("to"), expected_to, "{response:?}");
        assert_eq!(response.attribute("version"), Some("1.0"), "{response:?}");
        Ok(())
    }

    pub fn open_rejected(
        &mut self,
        header: &str,
        version: Option<&str>,
        condition: &str,
    ) -> TestResult {
        let response = self.stream.open_with(header)?;
        assert_eq!(
            response.attribute("from"),
            Some(self.to.as_str()),
            "{response:?}"
        );
        assert_eq!(response.attribute("version"), version, "{response:?}");
        self.expect_stream_error(condition)
    }

    pub fn alpn_protocol(&mut self) -> Option<&[u8]> {
        match self.stream.transport() {
            PeerTransport::Plain(_) => None,
            PeerTransport::Client(stream) => stream.conn.alpn_protocol(),
            PeerTransport::Server(stream) => stream.conn.alpn_protocol(),
        }
    }

    pub fn expect_starttls_features(&mut self) -> TestResult {
        let limits = self.local_limits_xml();
        self.stream.features()?.assert_xml(&format!(
            "<stream:features xmlns:stream='http://etherx.jabber.org/streams'><starttls xmlns='{TLS_NAMESPACE}'><required/></starttls>{limits}</stream:features>"
        ))?;
        Ok(())
    }
    pub fn start_tls_socket(mut self) -> TestResult<TcpStream> {
        self.stream
            .send(&format!("<starttls xmlns='{TLS_NAMESPACE}'/>"))?;
        self.stream.receive()?.assert_name(TLS_NAMESPACE, "proceed");
        assert!(!self.stream.has_buffered_input());
        let PeerTransport::Plain(socket) = self.stream.into_inner().into_inner() else {
            return Err("peer already uses TLS".into());
        };
        Ok(socket)
    }
    pub fn into_plain_socket(self) -> TestResult<TcpStream> {
        match self.stream.into_inner().into_inner() {
            PeerTransport::Plain(socket) => Ok(socket),
            _ => Err("peer already uses TLS".into()),
        }
    }

    pub fn start_tls(self, config: Arc<rustls::ClientConfig>) -> TestResult<Self> {
        let header = opening(&self.from, &self.to);
        let expected_to = self.from.clone();
        self.start_tls_with_header(config, &header, Some(&expected_to))
    }
    pub fn start_tls_with_header(
        mut self,
        config: Arc<rustls::ClientConfig>,
        header: &str,
        expected_to: Option<&str>,
    ) -> TestResult<Self> {
        self.stream
            .send(&format!("<starttls xmlns='{TLS_NAMESPACE}'/>"))?;
        self.stream.receive()?.assert_name(TLS_NAMESPACE, "proceed");
        assert!(!self.stream.has_buffered_input());
        let PeerTransport::Plain(socket) = self.stream.into_inner().into_inner() else {
            return Err("peer already uses TLS".into());
        };
        let connection =
            rustls::ClientConnection::new(config, ServerName::try_from(self.to.clone())?)?;
        self.stream = XmlStream::new(PeerTransport::Client(Box::new(rustls::StreamOwned::new(
            connection,
            WireIo::new(socket),
        ))));
        let response = self.stream.open_with(header)?;
        assert_eq!(
            response.attribute("from"),
            Some(self.to.as_str()),
            "{response:?}"
        );
        assert_eq!(response.attribute("to"), expected_to, "{response:?}");
        assert_eq!(response.attribute("version"), Some("1.0"), "{response:?}");
        Ok(self)
    }
    pub fn expect_external_offered(&mut self) -> TestResult {
        let limits = self.local_limits_xml();
        let features = self.stream.features()?;
        features.assert_xml(&format!(
            "<stream:features xmlns:stream='http://etherx.jabber.org/streams'><mechanisms xmlns='{SASL_NAMESPACE}'><mechanism>EXTERNAL</mechanism></mechanisms>{limits}</stream:features>"
        ))?;
        Ok(())
    }
    pub fn expect_external_and_bidi_offered(&mut self) -> TestResult {
        let limits = self.local_limits_xml();
        self.stream.features()?.assert_xml(&format!(
            "<stream:features xmlns:stream='http://etherx.jabber.org/streams'><mechanisms xmlns='{SASL_NAMESPACE}'><mechanism>EXTERNAL</mechanism></mechanisms><bidi xmlns='urn:xmpp:features:bidi'/>{limits}</stream:features>"
        ))
    }
    pub fn request_bidi(&mut self) -> TestResult {
        self.send("<bidi xmlns='urn:xmpp:bidi'/>")
    }
    pub fn auth_external(&mut self, authzid: Option<&str>) -> TestResult {
        let text = authzid
            .map(|identity| {
                if identity.is_empty() {
                    "=".into()
                } else {
                    STANDARD.encode(identity)
                }
            })
            .unwrap_or_default();
        self.send(&format!(
            "<auth xmlns='{SASL_NAMESPACE}' mechanism='EXTERNAL'>{text}</auth>"
        ))
    }
    pub fn expect_sasl_success(&mut self) -> TestResult {
        self.receive()?.assert_name(SASL_NAMESPACE, "success");
        Ok(())
    }
    pub fn restart(mut self, from: &str, to: &str) -> TestResult<Self> {
        self.from = from.into();
        self.to = to.into();
        self.stream = self.stream.restart();
        assert_header(&self.stream.open_with(&opening(from, to))?, to, from);
        let features = self.stream.features()?;
        features.assert_xml(&format!(
            "<stream:features xmlns:stream='http://etherx.jabber.org/streams'>{}</stream:features>",
            self.local_limits_xml()
        ))?;
        Ok(self)
    }
    pub fn restart_rejected(
        mut self,
        header: &str,
        version: Option<&str>,
        condition: &str,
    ) -> TestResult {
        self.stream = self.stream.restart();
        self.open_rejected(header, version, condition)
    }
    pub fn send(&mut self, xml: &str) -> TestResult {
        self.stream.send(xml)
    }
    pub fn receive(&mut self) -> TestResult<Element> {
        self.stream.receive()
    }
    /// Reads decrypted bytes past the XML parser, which loses its place in the stream.
    pub fn read_raw(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.transport().read(bytes)
    }
    pub fn set_read_timeout(&mut self, timeout: std::time::Duration) -> io::Result<()> {
        let socket = match self.stream.transport() {
            PeerTransport::Plain(stream) => &*stream,
            PeerTransport::Client(stream) => &stream.sock.inner,
            PeerTransport::Server(stream) => &stream.sock.inner,
        };
        socket.set_read_timeout(Some(timeout))
    }
    pub fn expect_stream_error(&mut self, condition: &str) -> TestResult {
        let error = super::phase("stream error reply", self.receive())?;
        error.assert_name(super::super::xml::STREAM_NAMESPACE, "error");
        assert_eq!(error.children.len(), 1);
        error.child(super::super::STREAM_ERRORS, condition)?;
        self.answer_close()
    }
    pub fn expect_terminal_stream_error(&mut self, condition: &str) -> TestResult {
        let error = self.receive()?;
        error.assert_name(super::super::xml::STREAM_NAMESPACE, "error");
        assert_eq!(error.children.len(), 1);
        error.child(super::super::STREAM_ERRORS, condition)?;
        self.stream.expect_footer()?;
        self.expect_eof()
    }
    pub fn close(&mut self) -> TestResult {
        super::phase("send XML footer", self.stream.send("</stream:stream>"))?;
        super::phase("receive XML footer", self.stream.expect_footer())?;
        self.complete_tls_close()
    }
    /// Reads the stanzas still in flight until the footer arrives, and returns how many were read.
    pub fn drain_until_footer(&mut self) -> TestResult<usize> {
        let mut received = 0;
        while super::phase("drain until XML footer", self.stream.receive_or_footer())?.is_some() {
            received += 1;
        }
        Ok(received)
    }
    pub fn answer_close(&mut self) -> TestResult {
        super::phase("receive XML footer", self.stream.expect_footer())?;
        self.send_footer()
    }
    pub fn send_footer(&mut self) -> TestResult {
        super::phase(
            "send reciprocal XML footer",
            self.stream.send("</stream:stream>"),
        )?;
        self.complete_tls_close()
    }
    fn complete_tls_close(&mut self) -> TestResult {
        super::phase(
            "send TLS close alert",
            self.stream.transport().close_notify().map_err(Into::into),
        )?;
        self.expect_eof()
    }
    pub fn expect_eof(&mut self) -> TestResult {
        assert!(
            !self.stream.has_buffered_input(),
            "input follows the peer footer"
        );
        let mut byte = [0];
        let count = super::phase(
            "receive TLS close alert and EOF",
            self.stream.transport().read(&mut byte).map_err(Into::into),
        )?;
        if count == 0 {
            Ok(())
        } else {
            Err("data follows the peer footer".into())
        }
    }
    pub fn protocol_version(&mut self) -> Option<rustls::ProtocolVersion> {
        match self.stream.transport() {
            PeerTransport::Plain(_) => None,
            PeerTransport::Client(stream) => stream.conn.protocol_version(),
            PeerTransport::Server(stream) => stream.conn.protocol_version(),
        }
    }
}

pub struct RawS2sListener {
    direct_tls: bool,
    listener: TcpListener,
    local_max: u32,
    local_idle: u32,
    advertisements: [String; 3],
}
impl RawS2sListener {
    pub fn with_transport(mut self, mode: lonewolf_core::config::TlsMode) -> Self {
        self.direct_tls = mode == lonewolf_core::config::TlsMode::Direct;
        self
    }

    pub fn direct_tls(mut self) -> Self {
        self.direct_tls = true;
        self
    }

    pub fn advertising(mut self, pre_tls: &str, post_tls: &str, post_sasl: &str) -> Self {
        self.advertisements = [pre_tls.into(), post_tls.into(), post_sasl.into()];
        self
    }

    pub fn expecting_limits(mut self, max_bytes: u32, idle_seconds: u32) -> Self {
        self.local_max = max_bytes;
        self.local_idle = idle_seconds;
        self
    }

    pub fn bind() -> TestResult<Self> {
        Ok(Self {
            listener: TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?,
            direct_tls: false,
            local_max: 524288,
            local_idle: 600,
            advertisements: Default::default(),
        })
    }
    pub fn address(&self) -> TestResult<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }
    pub fn set_receive_buffer_size(&self, size: usize) -> TestResult {
        socket2::SockRef::from(&self.listener).set_recv_buffer_size(size)?;
        Ok(())
    }
    pub fn accept_socket(&self) -> TestResult<TcpStream> {
        let deadline = Instant::now() + TIMEOUT;
        let socket = loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or("raw peer accept timed out")?;
            let mut descriptor = nix::libc::pollfd {
                fd: self.listener.as_raw_fd(),
                events: nix::libc::POLLIN,
                revents: 0,
            };
            // SAFETY: The listener and descriptor remain live during poll.
            let ready =
                unsafe { nix::libc::poll(&mut descriptor, 1, remaining.as_millis().try_into()?) };
            if ready < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error.into());
            }
            if ready == 0 {
                return Err("raw peer accept timed out".into());
            }
            break self.listener.accept()?.0;
        };
        configure(&socket)?;
        Ok(socket)
    }

    pub fn assert_not_contacted(&self) -> TestResult {
        let mut descriptor = nix::libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: nix::libc::POLLIN,
            revents: 0,
        };
        // SAFETY: The listener and descriptor remain live during poll.
        let ready = unsafe { nix::libc::poll(&mut descriptor, 1, 0) };
        if ready < 0 {
            return Err(io::Error::last_os_error().into());
        }
        assert_eq!(ready, 0, "unexpected connection to decoy listener");
        Ok(())
    }

    pub fn accept_client_hello(
        &self,
        domain: &str,
    ) -> TestResult<(TcpStream, rustls::server::Accepted)> {
        let socket = self.accept_socket()?;
        let mut first = [0];
        assert_eq!(socket.peek(&mut first)?, 1);
        assert_eq!(first, [22]);
        client_hello(socket, domain)
    }

    pub fn accept_until_proceed(&self, from: &str, to: &str) -> TestResult<RawS2sPeer> {
        let socket = self.accept_socket()?;
        let mut stream = XmlStream::new(PeerTransport::Plain(socket));
        let header = stream.open_with(&opening(from, to))?;
        assert_header(&header, to, from);
        stream.send(&format!("<stream:features><starttls xmlns='{TLS_NAMESPACE}'><required/></starttls>{}</stream:features>", self.advertisements[0]))?;
        stream.receive()?.assert_name(TLS_NAMESPACE, "starttls");
        stream.send(&format!("<proceed xmlns='{TLS_NAMESPACE}'/>"))?;
        assert!(!stream.has_buffered_input());
        Ok(RawS2sPeer {
            stream,
            from: from.into(),
            to: to.into(),
            local_max: 524288,
            local_idle: 600,
        })
    }
    pub fn accept(
        &self,
        from: &str,
        to: &str,
        config: Arc<rustls::ServerConfig>,
        external: bool,
    ) -> TestResult<RawS2sPeer> {
        self.accept_with_features(from, to, config, external, false)
            .map(|(peer, _)| peer)
    }

    pub fn accept_offering_bidi(
        &self,
        from: &str,
        to: &str,
        config: Arc<rustls::ServerConfig>,
    ) -> TestResult<(RawS2sPeer, bool)> {
        self.accept_with_features(from, to, config, true, true)
    }

    fn accept_with_features(
        &self,
        from: &str,
        to: &str,
        config: Arc<rustls::ServerConfig>,
        external: bool,
        bidi: bool,
    ) -> TestResult<(RawS2sPeer, bool)> {
        let (socket, connection) = if self.direct_tls {
            let socket = self.accept_socket()?;
            let mut first = [0];
            assert_eq!(socket.peek(&mut first)?, 1);
            assert_eq!(first, [22]);
            let (mut socket, accepted) = client_hello(WireIo::new(socket), from)?;
            let connection = match accepted.into_connection(config) {
                Ok(connection) => connection,
                Err((error, mut alert)) => {
                    alert.write_all(&mut socket)?;
                    return Err(error.into());
                }
            };
            (socket, connection)
        } else {
            let peer = self.accept_until_proceed(from, to)?;
            let PeerTransport::Plain(socket) = peer.stream.into_inner().into_inner() else {
                return Err("expected plain peer transport".into());
            };
            (WireIo::new(socket), rustls::ServerConnection::new(config)?)
        };
        let mut stream = XmlStream::new(PeerTransport::Server(Box::new(rustls::StreamOwned::new(
            connection, socket,
        ))));
        assert_header(&stream.open_with(&opening(from, to))?, to, from);
        let mut requested = false;
        if external {
            let feature = if bidi {
                "<bidi xmlns='urn:xmpp:features:bidi'/>"
            } else {
                ""
            };
            stream.send(&format!("<stream:features><mechanisms xmlns='{SASL_NAMESPACE}'><mechanism>EXTERNAL</mechanism></mechanisms>{feature}{}</stream:features>", self.advertisements[1]))?;
            let mut auth = stream.receive()?;
            if bidi && auth.name == "bidi" && auth.namespace == "urn:xmpp:bidi" {
                auth.assert_xml(&format!(
                    "<bidi xmlns='urn:xmpp:bidi'>{}</bidi>",
                    limits_xml(self.local_max, self.local_idle)
                ))?;
                requested = true;
                auth = stream.receive()?;
            }
            auth.assert_name(SASL_NAMESPACE, "auth");
            assert_eq!(auth.attribute("mechanism"), Some("EXTERNAL"));
            stream.send(&format!("<success xmlns='{SASL_NAMESPACE}'/>"))?;
            stream = stream.restart();
            assert_header(&stream.open_with(&opening(from, to))?, to, from);
            if self.advertisements[2].is_empty() {
                stream.send("<stream:features/>")?;
            } else {
                stream.send(&format!(
                    "<stream:features>{}</stream:features>",
                    self.advertisements[2]
                ))?;
            }
        } else {
            stream.send("<stream:features/>")?;
        }
        Ok((
            RawS2sPeer {
                stream,
                from: from.into(),
                to: to.into(),
                local_max: 524288,
                local_idle: 600,
            },
            requested,
        ))
    }
}
pub fn limits_xml(max_bytes: u32, idle_seconds: u32) -> String {
    format!(
        "<limits xmlns='urn:xmpp:stream-limits:0'><max-bytes>{max_bytes}</max-bytes><idle-seconds>{idle_seconds}</idle-seconds></limits>"
    )
}

fn opening(from: &str, to: &str) -> String {
    format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' version='1.0' from='{from}' to='{to}'>"
    )
}
fn configure(socket: &TcpStream) -> io::Result<()> {
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    socket.set_nodelay(true)
}

pub fn client_config(
    ca: &super::FederationCa,
    key: Arc<rustls::sign::CertifiedKey>,
) -> TestResult<Arc<rustls::ClientConfig>> {
    client_config_with_versions(ca, key, rustls::DEFAULT_VERSIONS)
}

pub fn client_config_with_versions(
    ca: &super::FederationCa,
    key: Arc<rustls::sign::CertifiedKey>,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> TestResult<Arc<rustls::ClientConfig>> {
    Ok(super::super::tls::with_client_certificate(
        &super::super::tls::client_config(ca.roots()?, versions)?,
        key,
    ))
}

pub fn server_config(
    ca: &super::FederationCa,
    key: Arc<rustls::sign::CertifiedKey>,
    domain: &str,
) -> TestResult<Arc<rustls::ServerConfig>> {
    server_config_with_versions(ca, key, domain, rustls::DEFAULT_VERSIONS)
}

pub fn server_config_with_versions(
    ca: &super::FederationCa,
    key: Arc<rustls::sign::CertifiedKey>,
    domain: &str,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> TestResult<Arc<rustls::ServerConfig>> {
    server_config_with_roots(ca.roots()?, key, domain, versions)
}

pub fn server_config_with_roots(
    roots: rustls::RootCertStore,
    key: Arc<rustls::sign::CertifiedKey>,
    domain: &str,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> TestResult<Arc<rustls::ServerConfig>> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::clone(&provider),
    )
    .build()?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)?
            .with_client_cert_verifier(Arc::new(PeerVerifier(
                verifier,
                ServerName::try_from(domain.to_owned())?,
            )))
            .with_cert_resolver(Arc::new(PeerKey(key))),
    ))
}
#[derive(Debug)]
struct PeerKey(Arc<rustls::sign::CertifiedKey>);
impl rustls::server::ResolvesServerCert for PeerKey {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}
#[derive(Debug)]
struct PeerVerifier(
    Arc<dyn rustls::client::danger::ServerCertVerifier>,
    ServerName<'static>,
);
impl rustls::server::danger::ClientCertVerifier for PeerVerifier {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }
    fn verify_client_cert(
        &self,
        leaf: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        self.0
            .verify_server_cert(leaf, intermediates, &self.1, &[], now)?;
        Ok(rustls::server::danger::ClientCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &rustls::pki_types::CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0
            .verify_tls12_signature(message, certificate, signature)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &rustls::pki_types::CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0
            .verify_tls13_signature(message, certificate, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

fn assert_header(header: &Element, from: &str, to: &str) {
    assert_eq!(header.attribute("from"), Some(from), "{header:?}");
    assert_eq!(header.attribute("to"), Some(to), "{header:?}");
    assert_eq!(header.attribute("version"), Some("1.0"), "{header:?}");
}

fn client_hello<T: Read>(mut socket: T, domain: &str) -> TestResult<(T, rustls::server::Accepted)> {
    let mut acceptor = rustls::server::Acceptor::default();
    loop {
        if acceptor.read_tls(&mut socket)? == 0 {
            return Err("connection ended before ClientHello".into());
        }
        if let Some(accepted) = acceptor.accept().map_err(|(error, _)| error)? {
            let hello = accepted.client_hello();
            assert_eq!(hello.server_name(), Some(domain));
            assert_eq!(
                hello.alpn().ok_or("missing ALPN")?.collect::<Vec<_>>(),
                [b"xmpp-server".as_slice()]
            );
            return Ok((socket, accepted));
        }
    }
}
