// SPDX-License-Identifier: Apache-2.0

use std::fs::{self, File, Permissions};
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use rustls::ClientConfig;
use rustls::pki_types::ServerName;

use super::TestResult;
use super::process::TIMEOUT;
use super::support::pki::FederationCa;
use super::support::xml::{Element, XmlStream};
use super::support::{Client, PlainClient, SASL_NAMESPACE, TLS_NAMESPACE};

const RUNTIME_VARIABLE: &str = "LONEWOLF_INTEROP_RUNTIME";
const START_TIMEOUT: Duration = Duration::from_secs(60);
const CLIENT_PORT: u16 = 5222;
pub const SERVER_PORT: u16 = 5269;

pub const CLIENT: &str = "jabber:client";
pub const MUC: &str = "http://jabber.org/protocol/muc";
pub const MUC_USER: &str = "http://jabber.org/protocol/muc#user";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const VERSION: &str = "jabber:iq:version";
const DELAY: &str = "urn:xmpp:delay";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Peer {
    Prosody,
    Ejabberd,
}

impl Peer {
    pub fn name(self) -> &'static str {
        match self {
            Self::Prosody => "prosody",
            Self::Ejabberd => "ejabberd",
        }
    }

    pub fn domain(self) -> &'static str {
        match self {
            Self::Prosody => "prosody.test",
            Self::Ejabberd => "ejabberd.test",
        }
    }

    pub fn conference(self) -> &'static str {
        match self {
            Self::Prosody => "conference.prosody.test",
            Self::Ejabberd => "conference.ejabberd.test",
        }
    }

    fn image(self) -> TestResult<String> {
        let peers: toml::Table = include_str!("peers.toml").parse()?;
        let field = |key| {
            peers[self.name()]
                .get(key)
                .and_then(toml::Value::as_str)
                .ok_or_else(|| format!("peers.toml has no {key} for {}", self.name()))
        };
        Ok(format!("{}@{}", field("image")?, field("digest")?))
    }

    fn configuration(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Prosody => (
                "/etc/prosody",
                "prosody.cfg.lua",
                include_str!("prosody.cfg.lua"),
            ),
            Self::Ejabberd => (
                "/opt/ejabberd/conf",
                "ejabberd.yml",
                include_str!("ejabberd.yml"),
            ),
        }
    }

    fn control_program(self) -> &'static str {
        match self {
            Self::Prosody => "prosodyctl",
            Self::Ejabberd => "ejabberdctl",
        }
    }
}

struct Container {
    runtime: String,
    name: String,
    log: PathBuf,
}

impl Container {
    fn run(&self, arguments: &[&str]) -> TestResult<String> {
        run(&self.runtime, arguments)
    }

    fn exec(&self, arguments: &[&str]) -> TestResult<String> {
        self.run(&[&["exec", &self.name], arguments].concat())
    }

    fn published(&self, port: u16) -> TestResult<SocketAddr> {
        let published = self.run(&["port", &self.name, &format!("{port}/tcp")])?;
        Ok(published.lines().next().unwrap_or_default().parse()?)
    }

    fn write_log(&self) -> TestResult {
        let log = File::create(&self.log)?;
        Command::new(&self.runtime)
            .args(["logs", &self.name])
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .status()?;
        Ok(())
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        if let Err(error) = self.write_log() {
            eprintln!("cannot write the log of {}: {error}", self.name);
        }
        if let Err(error) = self.run(&["rm", "--force", "--volumes", &self.name]) {
            eprintln!("cannot remove {}: {error}", self.name);
        }
    }
}

fn run(runtime: &str, arguments: &[&str]) -> TestResult<String> {
    let output = Command::new(runtime)
        .args(arguments)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("cannot run {runtime}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "{runtime} {} failed with {}: {}",
            arguments.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

pub struct PeerServer {
    peer: Peer,
    container: Container,
    tls: Arc<ClientConfig>,
    client_address: SocketAddr,
    server_address: SocketAddr,
    lonewolf: IpAddr,
}

impl PeerServer {
    /// `names` are the domains that the peer must find at the address of this computer.
    pub fn start(
        peer: Peer,
        ca: &FederationCa,
        directory: &Path,
        names: &[&str],
        log: PathBuf,
    ) -> TestResult<Self> {
        let runtime = std::env::var(RUNTIME_VARIABLE)
            .ok()
            .filter(|runtime| ["docker", "podman"].contains(&runtime.as_str()))
            .ok_or_else(|| {
                format!(
                    "set {RUNTIME_VARIABLE} to docker or podman; see e2e/server/interop/README.md"
                )
            })?;
        let image = peer.image()?;
        let (target, file, configuration) = peer.configuration();
        let files = directory.join(peer.name());
        fs::create_dir(&files)?;
        ca.server(&files, peer.name(), &[peer.domain(), peer.conference()])?;
        fs::copy(ca.trust_anchors_path(), files.join("trust-anchors.pem"))?;
        fs::write(files.join(file), configuration)?;
        // The container gets these modes, and the peer can run there as another user.
        fs::set_permissions(&files, Permissions::from_mode(0o755))?;
        for entry in fs::read_dir(&files)? {
            fs::set_permissions(entry?.path(), Permissions::from_mode(0o644))?;
        }

        let mut random = [0; 4];
        aws_lc_rs::rand::fill(&mut random)?;
        let name = format!(
            "lonewolf-interop-{}-{:08x}",
            peer.name(),
            u32::from_ne_bytes(random)
        );
        let mut create = vec![
            "create".to_owned(),
            "--pull=never".to_owned(),
            format!("--name={name}"),
            // Nothing answers DNS queries there, so the peer can find only the names added below.
            "--dns=127.0.0.1".to_owned(),
            format!("--publish=127.0.0.1::{CLIENT_PORT}"),
            format!("--publish=127.0.0.1::{SERVER_PORT}"),
        ];
        if runtime == "podman" {
            // Podman copies the hosts file of this computer, and an entry there can stop the peer's resolver.
            create.push("--hosts-file=none".to_owned());
        }
        create.extend(
            names
                .iter()
                .map(|name| format!("--add-host={name}:host-gateway")),
        );
        create.push(image.clone());
        run(
            &runtime,
            &create.iter().map(String::as_str).collect::<Vec<_>>(),
        )
        .map_err(|error| format!("{error}\nif the image is missing: {runtime} pull {image}"))?;
        let container = Container { runtime, name, log };
        container.run(&[
            "cp",
            &format!("{}/.", files.display()),
            &format!("{}:{target}", container.name),
        ])?;
        container.run(&["start", &container.name])?;

        let hosts = container.exec(&["cat", "/etc/hosts"])?;
        let lonewolf = hosts
            .lines()
            .find(|line| line.split_whitespace().any(|name| names.contains(&name)))
            .and_then(|line| line.split_whitespace().next())
            .ok_or("the container has no address for this computer")?
            .parse()?;
        let server = Self {
            peer,
            tls: client_config(ca)?,
            client_address: container.published(CLIENT_PORT)?,
            server_address: container.published(SERVER_PORT)?,
            lonewolf,
            container,
        };
        server.wait_until_ready()?;
        Ok(server)
    }

    fn wait_until_ready(&self) -> TestResult {
        let deadline = Instant::now() + START_TIMEOUT;
        loop {
            let ready = answers(self.client_address, CLIENT, self.peer.domain())
                .and_then(|()| answers(self.server_address, "jabber:server", self.peer.domain()));
            let Err(error) = ready else { return Ok(()) };
            let state = [
                "inspect",
                "--format={{.State.Running}}",
                &self.container.name,
            ];
            if self.container.run(&state)? != "true" {
                return Err(format!("{} stopped while it started", self.peer.name()).into());
            }
            if Instant::now() >= deadline {
                return Err(format!("{} is not ready: {error}", self.peer.name()).into());
            }
            // The runtime can accept a connection before the peer listens, so only a new one tells.
            thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn server_address(&self) -> SocketAddr {
        self.server_address
    }

    /// The address where Lonewolf must listen for the peer.
    ///
    /// A runtime can translate the address that the container uses. This computer then has no such address, and the connection arrives at another one.
    pub fn lonewolf_address(&self) -> SocketAddr {
        let address = match TcpListener::bind((self.lonewolf, 0)) {
            Ok(_) => self.lonewolf,
            Err(_) => Ipv4Addr::UNSPECIFIED.into(),
        };
        (address, SERVER_PORT).into()
    }

    pub fn create_account(&self, user: &str, password: &str) -> TestResult {
        let program = self.peer.control_program();
        self.container
            .exec(&[program, "register", user, self.peer.domain(), password])?;
        Ok(())
    }

    pub fn client(&self, user: &str, password: &str, resource: &str) -> TestResult<Client> {
        let domain = self.peer.domain();
        let mut plain = PlainClient::new(connect(self.client_address)?);
        open(&mut plain, CLIENT, domain)?.child(TLS_NAMESPACE, "starttls")?;
        let mut client =
            plain.start_tls_with_identity(Arc::clone(&self.tls), ServerName::try_from(domain)?)?;
        let features = open(&mut client, CLIENT, domain)?;
        let mechanisms = features.child(SASL_NAMESPACE, "mechanisms")?;
        let mechanism = ["SCRAM-SHA-256", "SCRAM-SHA-1"]
            .into_iter()
            .find(|name| mechanisms.children.iter().any(|offer| offer.text == *name))
            .ok_or_else(|| format!("no SCRAM mechanism in {mechanisms:?}"))?;
        client
            .scram(user, password, mechanism, None)?
            .assert_name(SASL_NAMESPACE, "success");
        let mut client = client.restart();
        open(&mut client, CLIENT, domain)?;
        assert_eq!(
            client.bind(Some(resource))?,
            format!("{user}@{domain}/{resource}")
        );
        Ok(client)
    }

    pub fn kill(&mut self) -> TestResult {
        self.container.run(&["kill", &self.container.name])?;
        Ok(())
    }
}

pub fn client_config(ca: &FederationCa) -> TestResult<Arc<ClientConfig>> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    Ok(Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(ca.roots()?)
            .with_no_client_auth(),
    ))
}

fn connect(address: SocketAddr) -> TestResult<TcpStream> {
    let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    socket.set_nodelay(true)?;
    Ok(socket)
}

fn open<R: Read + Write>(
    stream: &mut XmlStream<R>,
    namespace: &str,
    domain: &str,
) -> TestResult<Element> {
    stream.open_with(&format!("<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='{namespace}' to='{domain}' version='1.0'>"))?;
    stream.features()
}

fn answers(address: SocketAddr, namespace: &str, domain: &str) -> TestResult {
    let mut stream = XmlStream::new(connect(address)?);
    open(&mut stream, namespace, domain)?.child(TLS_NAMESPACE, "starttls")?;
    Ok(())
}

pub fn available(client: &mut Client, jid: &str) -> TestResult {
    client.send("<presence/>")?;
    assert_presence(&client.receive()?, None, jid);
    Ok(())
}

pub fn version(client: &mut Client, domain: &str) -> TestResult<String> {
    client.send(&format!(
        "<iq type='get' to='{domain}' id='version'><query xmlns='{VERSION}'/></iq>"
    ))?;
    let reply = client.receive()?;
    let query = reply.child(VERSION, "query")?;
    let name = &query.child(VERSION, "name")?.text;
    Ok(format!("{name} {}", query.child(VERSION, "version")?.text))
}

fn user_element(stanza: &Element) -> &Element {
    stanza
        .child(MUC_USER, "x")
        .unwrap_or_else(|error| panic!("{error}"))
}

fn item(stanza: &Element) -> &Element {
    user_element(stanza)
        .child(MUC_USER, "item")
        .unwrap_or_else(|error| panic!("{error}"))
}

fn statuses(stanza: &Element) -> Vec<&str> {
    user_element(stanza)
        .children
        .iter()
        .filter(|child| child.name == "status")
        .filter_map(|status| status.attribute("code"))
        .collect()
}

fn assert_stanza(stanza: &Element, name: &str, kind: Option<&str>, from: &str) {
    stanza.assert_name(CLIENT, name);
    assert_eq!(stanza.attribute("from"), Some(from), "{stanza:?}");
    assert_eq!(stanza.attribute("type"), kind, "{stanza:?}");
}

pub fn assert_presence(stanza: &Element, kind: Option<&str>, from: &str) {
    assert_stanza(stanza, "presence", kind, from);
}

/// Checks a message whose body is its ID.
pub fn assert_message(stanza: &Element, kind: &str, from: &str, id: &str) -> TestResult {
    assert_stanza(stanza, "message", Some(kind), from);
    assert_eq!(stanza.attribute("id"), Some(id), "{stanza:?}");
    assert_eq!(stanza.child(CLIENT, "body")?.text, id, "{stanza:?}");
    Ok(())
}

pub fn assert_subject(stanza: &Element, from: &str, subject: &str) -> TestResult {
    assert_stanza(stanza, "message", Some("groupchat"), from);
    assert_eq!(stanza.child(CLIENT, "subject")?.text, subject, "{stanza:?}");
    assert!(stanza.child(CLIENT, "body").is_err(), "{stanza:?}");
    Ok(())
}

pub fn assert_delayed(stanza: &Element, from: &str) -> TestResult {
    let delay = stanza.child(DELAY, "delay")?;
    assert_eq!(delay.attribute("from"), Some(from), "{stanza:?}");
    let stamp = delay.attribute("stamp").ok_or("a delay has no stamp")?;
    assert!(
        stamp.len() >= 20 && stamp.ends_with('Z') && stamp.as_bytes()[10] == b'T',
        "{stanza:?}"
    );
    Ok(())
}

pub fn assert_item(stanza: &Element, affiliation: &str, role: &str) {
    let item = item(stanza);
    assert_eq!(
        item.attribute("affiliation"),
        Some(affiliation),
        "{stanza:?}"
    );
    assert_eq!(item.attribute("role"), Some(role), "{stanza:?}");
}

pub fn assert_real_address(stanza: &Element, jid: Option<&str>) {
    assert_eq!(item(stanza).attribute("jid"), jid, "{stanza:?}");
}

pub fn assert_new_nickname(stanza: &Element, nick: &str) {
    assert_eq!(item(stanza).attribute("nick"), Some(nick), "{stanza:?}");
}

pub fn assert_status(stanza: &Element, code: &str) {
    assert!(statuses(stanza).contains(&code), "no {code} in {stanza:?}");
}

pub fn assert_no_status(stanza: &Element, code: &str) {
    assert!(!statuses(stanza).contains(&code), "{code} in {stanza:?}");
}

pub fn assert_error(stanza: &Element, kind: &str, condition: &str) -> TestResult {
    assert_eq!(stanza.attribute("type"), Some("error"), "{stanza:?}");
    let error = stanza.child(CLIENT, "error")?;
    assert_eq!(error.attribute("type"), Some(kind), "{stanza:?}");
    error.child(STANZAS, condition)?;
    Ok(())
}
