// SPDX-License-Identifier: Apache-2.0

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::digest::Output;
use hmac::{EagerHash, Hmac, KeyInit, Mac};
use quick_xml::escape::escape;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned, SupportedProtocolVersion};
use sha1::Sha1;
use sha2::{Digest, Sha256, Sha512};
use socket2::SockRef;

use super::xml::{Element, XmlStream};
use super::{
    BIND_NAMESPACE, C2sSuite, PRE_APPROVAL_NAMESPACE, ROSTER_VERSIONING_NAMESPACE, SASL_NAMESPACE,
    TIMEOUT, TLS_NAMESPACE, TestResult,
};

pub type Client = XmlStream<StreamOwned<ClientConnection, TcpStream>>;
pub type PlainClient = XmlStream<TcpStream>;

pub struct ScramExchange {
    response: String,
    server_signature: Vec<u8>,
}

impl PlainClient {
    pub fn tcp(server: &C2sSuite) -> TestResult<Self> {
        Self::tcp_at(server.address)
    }

    fn tcp_at(address: SocketAddr) -> TestResult<Self> {
        let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        socket.set_nodelay(true)?;
        Ok(Self::new(socket))
    }

    pub fn start_tls(self, server: &C2sSuite) -> TestResult<Client> {
        self.start_tls_for_domain(Arc::clone(&server.tls), server.client_domain_override())
    }

    fn start_tls_for_domain(
        self,
        config: Arc<ClientConfig>,
        domain: Option<&str>,
    ) -> TestResult<Client> {
        match domain {
            Some(domain) => {
                self.start_tls_with_identity(config, ServerName::try_from(domain)?.to_owned())
            }
            None => self.start_tls_with_config(config),
        }
    }

    pub fn start_tls_with_config(self, config: Arc<ClientConfig>) -> TestResult<Client> {
        self.start_tls_with_identity(config, ServerName::try_from("localhost")?)
    }

    pub fn start_tls_with_identity(
        mut self,
        config: Arc<ClientConfig>,
        identity: ServerName<'static>,
    ) -> TestResult<Client> {
        self.send(&format!("<starttls xmlns='{TLS_NAMESPACE}'/>"))?;
        self.receive()?.assert_name(TLS_NAMESPACE, "proceed");
        let socket = self.into_inner();
        assert!(socket.buffer().is_empty());
        let connection = ClientConnection::new(config, identity)?;
        Ok(XmlStream::new(StreamOwned::new(
            connection,
            socket.into_inner(),
        )))
    }
}

impl Client {
    pub fn direct_tls(server: &C2sSuite) -> TestResult<Self> {
        let mut config = (*server.tls).clone();
        config.alpn_protocols = vec![b"xmpp-client".to_vec()];
        let identity =
            ServerName::try_from(server.client_domain_override().unwrap_or("localhost"))?
                .to_owned();
        Self::direct_tls_with_config(server.address, Arc::new(config), identity)
    }

    pub fn direct_tls_with_config(
        address: SocketAddr,
        config: Arc<ClientConfig>,
        identity: ServerName<'static>,
    ) -> TestResult<Self> {
        let socket = PlainClient::tcp_at(address)?.into_inner();
        assert!(socket.buffer().is_empty());
        let connection = ClientConnection::new(config, identity)?;
        Ok(XmlStream::new(StreamOwned::new(
            connection,
            socket.into_inner(),
        )))
    }

    pub fn complete_tls(&mut self) -> std::io::Result<()> {
        let stream = self.transport();
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock)?;
        }
        Ok(())
    }

    pub fn encrypted(server: &C2sSuite) -> TestResult<Self> {
        Self::encrypted_at(server, server.address)
    }

    fn encrypted_at(server: &C2sSuite, address: SocketAddr) -> TestResult<Self> {
        let mut plain = PlainClient::tcp_at(address)?;
        let features = open_domain(&mut plain, server.client_domain_override())?;
        features
            .child(TLS_NAMESPACE, "starttls")?
            .child(TLS_NAMESPACE, "required")?;
        assert_eq!(features.children.len(), 1);
        plain.start_tls(server)
    }

    pub fn secure(server: &C2sSuite) -> TestResult<Self> {
        Self::secure_at(server, server.address)
    }

    pub fn secure_with_versions(
        server: &C2sSuite,
        versions: &[&'static SupportedProtocolVersion],
    ) -> TestResult<Self> {
        let mut plain = PlainClient::tcp(server)?;
        open_domain(&mut plain, server.client_domain_override())?
            .child(TLS_NAMESPACE, "starttls")?;
        let mut client = plain.start_tls_for_domain(
            server.tls_with_versions(versions)?,
            server.client_domain_override(),
        )?;
        open_domain(&mut client, server.client_domain_override())?
            .child(SASL_NAMESPACE, "mechanisms")?;
        Ok(client)
    }

    fn secure_at(server: &C2sSuite, address: SocketAddr) -> TestResult<Self> {
        let mut client = Self::encrypted_at(server, address)?;
        open_domain(&mut client, server.client_domain_override())?
            .child(SASL_NAMESPACE, "mechanisms")?;
        Ok(client)
    }

    pub fn authenticated(server: &C2sSuite, username: &str, password: &str) -> TestResult<Self> {
        Ok(Self::authenticated_with_features(server, username, password)?.0)
    }

    pub fn authenticated_with_features(
        server: &C2sSuite,
        username: &str,
        password: &str,
    ) -> TestResult<(Self, Element)> {
        Self::authenticated_with_features_at(server, server.address, username, password)
    }

    fn authenticated_with_features_at(
        server: &C2sSuite,
        address: SocketAddr,
        username: &str,
        password: &str,
    ) -> TestResult<(Self, Element)> {
        let mut client = Self::secure_at(server, address)?;
        client.authenticate(username, password)?;
        let mut client = client.restart();
        let features = open_domain(&mut client, server.client_domain_override())?;
        features.child(BIND_NAMESPACE, "bind")?;
        for feature in &features.children {
            assert!(
                matches!(
                    (feature.namespace.as_str(), feature.name.as_str()),
                    (BIND_NAMESPACE, "bind")
                        | (ROSTER_VERSIONING_NAMESPACE, "ver")
                        | (PRE_APPROVAL_NAMESPACE, "sub")
                ),
                "unexpected feature {}:{}",
                feature.namespace,
                feature.name
            );
        }
        Ok((client, features))
    }

    pub fn connect(
        server: &C2sSuite,
        username: &str,
        password: &str,
        resource: &str,
    ) -> TestResult<Self> {
        Self::connect_at(server, server.address, username, password, resource)
    }

    pub fn connect_at(
        server: &C2sSuite,
        address: SocketAddr,
        username: &str,
        password: &str,
        resource: &str,
    ) -> TestResult<Self> {
        let mut client =
            Self::authenticated_with_features_at(server, address, username, password)?.0;
        let jid = client.bind(Some(resource))?;
        assert_eq!(
            jid,
            format!(
                "{username}@{}/{resource}",
                server.client_domain_override().unwrap_or("localhost")
            )
        );
        Ok(client)
    }

    pub fn send_sasl_auth(&mut self, mechanism: &str, first: &str) -> TestResult {
        self.send(&format!(
            "<auth xmlns='{SASL_NAMESPACE}' mechanism='{mechanism}'>{}</auth>",
            STANDARD.encode(first)
        ))
    }

    pub fn send_external_auth(&mut self, authzid: Option<&str>) -> TestResult {
        match authzid {
            None => self.send(&format!(
                "<auth xmlns='{SASL_NAMESPACE}' mechanism='EXTERNAL'/>"
            )),
            Some("") => self.send(&format!(
                "<auth xmlns='{SASL_NAMESPACE}' mechanism='EXTERNAL'>=</auth>"
            )),
            Some(identity) => self.send_sasl_auth("EXTERNAL", identity),
        }
    }

    pub fn abort_sasl(&mut self) -> TestResult {
        self.send(&format!("<abort xmlns='{SASL_NAMESPACE}'/>"))
    }

    pub fn receive_sasl_challenge(&mut self) -> TestResult<String> {
        let reply = self.receive()?;
        reply.assert_name(SASL_NAMESPACE, "challenge");
        Ok(String::from_utf8(STANDARD.decode(reply.text)?)?)
    }

    pub fn send_sasl_response(&mut self, response: &str) -> TestResult {
        self.send_sasl_response_with_attributes(response, "")
    }

    pub fn send_sasl_response_with_attributes(
        &mut self,
        response: &str,
        attributes: &str,
    ) -> TestResult {
        self.send(&format!(
            "<response xmlns='{SASL_NAMESPACE}' {attributes}>{}</response>",
            STANDARD.encode(response)
        ))
    }

    pub fn authenticate(&mut self, username: &str, password: &str) -> TestResult {
        let reply = self.scram(username, password, "SCRAM-SHA-256", None)?;
        reply.assert_name(SASL_NAMESPACE, "success");
        Ok(())
    }

    pub fn bind(&mut self, resource: Option<&str>) -> TestResult<String> {
        let resource = resource
            .map(|value| format!("<resource>{}</resource>", escape(value)))
            .unwrap_or_default();
        self.send(&format!(
            "<iq type='set' id='bind'><bind xmlns='{BIND_NAMESPACE}'>{resource}</bind></iq>"
        ))?;
        let reply = self.receive()?;
        reply.assert_name("jabber:client", "iq");
        assert_eq!(reply.attribute("id"), Some("bind"));
        assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
        Ok(reply
            .child(BIND_NAMESPACE, "bind")?
            .child(BIND_NAMESPACE, "jid")?
            .text
            .clone())
    }
}

impl Client {
    pub fn send_tls_close(&mut self) -> TestResult {
        self.transport().conn.send_close_notify();
        self.transport().flush()?;
        Ok(())
    }

    pub fn expect_tls_close(&mut self) -> TestResult {
        assert!(!self.has_buffered_input());
        assert_eq!(self.transport().read(&mut [0; 1])?, 0);
        Ok(())
    }

    pub fn expect_tcp_open(&mut self) -> TestResult {
        let socket = &self.transport().sock;
        socket.set_read_timeout(Some(Duration::from_millis(100)))?;
        let result = socket.peek(&mut [0; 1]);
        socket.set_read_timeout(Some(TIMEOUT))?;
        assert!(
            matches!(result, Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut))
        );
        Ok(())
    }

    pub fn expect_tcp_eof(&mut self) -> TestResult {
        assert_eq!(self.transport().sock.read(&mut [0; 1])?, 0);
        Ok(())
    }

    pub fn expect_no_tls_input(&mut self) -> TestResult {
        assert!(!self.has_buffered_input());
        self.transport()
            .sock
            .set_read_timeout(Some(Duration::from_millis(100)))?;
        let result = self.transport().read(&mut [0; 1]);
        self.transport().sock.set_read_timeout(Some(TIMEOUT))?;
        assert!(
            matches!(result, Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut))
        );
        Ok(())
    }

    /// Forces a TCP reset to expose failed writes.
    pub fn reset(self) -> TestResult {
        let stream = self.into_inner().into_inner();
        SockRef::from(&stream.sock).set_linger(Some(Duration::ZERO))?;
        Ok(())
    }

    pub fn drain(&mut self) -> TestResult {
        let mut sink = [0; 4096];
        loop {
            match self.transport().read(&mut sink) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                    ) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub fn scram(
        &mut self,
        username: &str,
        password: &str,
        mechanism: &str,
        binding: Option<&str>,
    ) -> TestResult<Element> {
        let exchange = self.begin_scram(username, password, mechanism, binding, None)?;
        self.finish_scram(exchange)
    }

    pub fn begin_scram(
        &mut self,
        username: &str,
        password: &str,
        mechanism: &str,
        binding: Option<&str>,
        authzid: Option<&str>,
    ) -> TestResult<ScramExchange> {
        let flag = binding
            .map(|binding| format!("p={binding}"))
            .unwrap_or_else(|| "n".into());
        let authzid = authzid
            .map(|value| format!("a={}", value.replace('=', "=3D").replace(',', "=2C")))
            .unwrap_or_default();
        let gs2 = format!("{flag},{authzid},");
        let mut channel = gs2.as_bytes().to_vec();
        match binding {
            Some("tls-exporter") => {
                let mut exporter = [0; 32];
                self.transport().conn.export_keying_material(
                    &mut exporter,
                    b"EXPORTER-Channel-Binding",
                    Some(&[]),
                )?;
                channel.extend_from_slice(&exporter);
            }
            Some("tls-server-end-point") => {
                let certificate = self
                    .transport()
                    .conn
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .ok_or("missing peer certificate")?;
                channel.extend_from_slice(&Sha256::digest(certificate.as_ref()));
            }
            Some(_) => return Err("unsupported test channel binding".into()),
            None => {}
        }
        self.scram_exchange(
            username,
            password,
            mechanism,
            &gs2,
            &channel,
            |client, first| client.send_sasl_auth(mechanism, first),
        )
    }

    pub fn begin_scram_without_initial_response(
        &mut self,
        username: &str,
        password: &str,
        mechanism: &str,
        response_attributes: &str,
    ) -> TestResult<ScramExchange> {
        let gs2 = "n,,";
        self.scram_exchange(
            username,
            password,
            mechanism,
            gs2,
            gs2.as_bytes(),
            |client, first| {
                client.send_sasl_auth(mechanism, "")?;
                assert!(client.receive_sasl_challenge()?.is_empty());
                client.send_sasl_response_with_attributes(first, response_attributes)
            },
        )
    }

    pub fn begin_scram_with_channel_binding(
        &mut self,
        username: &str,
        password: &str,
        mechanism: &str,
        binding: &str,
        data: &[u8],
    ) -> TestResult<ScramExchange> {
        let gs2 = format!("p={binding},,");
        let mut channel = gs2.as_bytes().to_vec();
        channel.extend_from_slice(data);
        self.scram_exchange(
            username,
            password,
            mechanism,
            &gs2,
            &channel,
            |client, first| client.send_sasl_auth(mechanism, first),
        )
    }

    fn scram_exchange(
        &mut self,
        username: &str,
        password: &str,
        mechanism: &str,
        gs2: &str,
        channel: &[u8],
        send_first: impl FnOnce(&mut Self, &str) -> TestResult,
    ) -> TestResult<ScramExchange> {
        if !matches!(
            mechanism,
            "SCRAM-SHA-1"
                | "SCRAM-SHA-1-PLUS"
                | "SCRAM-SHA-256"
                | "SCRAM-SHA-256-PLUS"
                | "SCRAM-SHA-512"
                | "SCRAM-SHA-512-PLUS"
        ) {
            return Err("unsupported test client SCRAM mechanism".into());
        }
        let mut random = [0; 18];
        aws_lc_rs::rand::fill(&mut random)?;
        let nonce = STANDARD.encode(random);
        let username = username.replace('=', "=3D").replace(',', "=2C");
        let first = format!("n={username},r={nonce}");
        send_first(self, &format!("{gs2}{first}"))?;
        let challenge = self.receive()?;
        assert_eq!(challenge.name, "challenge", "{challenge:?}");
        assert_eq!(challenge.namespace, SASL_NAMESPACE);
        let challenge = String::from_utf8(STANDARD.decode(&challenge.text)?)?;
        let server_nonce = scram_attribute(&challenge, "r=")?;
        assert!(server_nonce.starts_with(&nonce) && server_nonce.len() > nonce.len());
        let salt = STANDARD.decode(scram_attribute(&challenge, "s=")?)?;
        let iterations = scram_attribute(&challenge, "i=")?.parse()?;
        assert!((1..=1_000_000).contains(&iterations));
        let final_without_proof = format!("c={},r={server_nonce}", STANDARD.encode(channel));
        let auth_message = format!("{first},{challenge},{final_without_proof}");
        match mechanism {
            "SCRAM-SHA-1" | "SCRAM-SHA-1-PLUS" => scram_proof::<Sha1, 20>(
                password,
                &salt,
                iterations,
                &auth_message,
                &final_without_proof,
            ),
            "SCRAM-SHA-256" | "SCRAM-SHA-256-PLUS" => scram_proof::<Sha256, 32>(
                password,
                &salt,
                iterations,
                &auth_message,
                &final_without_proof,
            ),
            "SCRAM-SHA-512" | "SCRAM-SHA-512-PLUS" => scram_proof::<Sha512, 64>(
                password,
                &salt,
                iterations,
                &auth_message,
                &final_without_proof,
            ),
            _ => Err("unsupported test client SCRAM mechanism".into()),
        }
    }

    pub fn finish_scram(&mut self, exchange: ScramExchange) -> TestResult<Element> {
        self.finish_scram_with_attributes(exchange, "")
    }

    pub fn finish_scram_with_attributes(
        &mut self,
        exchange: ScramExchange,
        attributes: &str,
    ) -> TestResult<Element> {
        self.send_sasl_response_with_attributes(&exchange.response, attributes)?;
        let success = self.receive()?;
        if success.name != "success" || success.namespace != SASL_NAMESPACE {
            return Ok(success);
        }
        let final_message = String::from_utf8(STANDARD.decode(&success.text)?)?;
        let signature = STANDARD.decode(scram_attribute(&final_message, "v=")?)?;
        assert_eq!(
            signature, exchange.server_signature,
            "incorrect SCRAM server signature"
        );
        Ok(success)
    }
}

fn scram_proof<H: EagerHash, const N: usize>(
    password: &str,
    salt: &[u8],
    iterations: u32,
    message: &str,
    final_without_proof: &str,
) -> TestResult<ScramExchange>
where
    [u8; N]: From<Output<H>> + From<Output<Hmac<H>>>,
{
    let mut salted = [0; N];
    pbkdf2::pbkdf2_hmac::<H>(password.as_bytes(), salt, iterations, &mut salted);
    let mut proof = hmac::<H, N>(&salted, b"Client Key")?;
    let stored_key: [u8; N] = H::digest(proof).into();
    let signature = hmac::<H, N>(&stored_key, message.as_bytes())?;
    for (byte, signature) in proof.iter_mut().zip(signature) {
        *byte ^= signature;
    }
    let server_key = hmac::<H, N>(&salted, b"Server Key")?;
    Ok(ScramExchange {
        response: format!("{final_without_proof},p={}", STANDARD.encode(proof)),
        server_signature: hmac::<H, N>(&server_key, message.as_bytes())?.to_vec(),
    })
}

fn hmac<H: EagerHash, const N: usize>(key: &[u8], message: &[u8]) -> TestResult<[u8; N]>
where
    [u8; N]: From<Output<Hmac<H>>>,
{
    let mut mac = Hmac::<H>::new_from_slice(key)?;
    mac.update(message);
    Ok(mac.finalize().into_bytes().into())
}

fn scram_attribute<'a>(message: &'a str, prefix: &str) -> TestResult<&'a str> {
    message
        .split(',')
        .find_map(|part| part.strip_prefix(prefix))
        .ok_or_else(|| format!("missing SCRAM attribute {prefix}").into())
}

fn open_domain<R: Read + Write>(
    client: &mut XmlStream<R>,
    domain: Option<&str>,
) -> TestResult<Element> {
    let Some(domain) = domain else {
        return client.open();
    };
    client.open_with(&format!("<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' to='{domain}' version='1.0'>"))?;
    client.features()
}
