// SPDX-License-Identifier: Apache-2.0

#![expect(
    clippy::cognitive_complexity,
    reason = "Keep each test scenario and its assertions together."
)]

use std::error::Error;
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, UNIX_EPOCH};

use compio::runtime::Runtime;
use futures_channel::oneshot;
use lonewolf_admin::{
    ConferenceRoom, ConferenceRoomState, ConferenceRooms, EventingNode, EventingNodes, NodeDeleted,
    NodePage, NodesError, NodesFuture, RecordDeleter, RoomDestroyed, RoomPage, RoomSummary,
    RoomsError, RoomsFuture, S2sConnection, S2sConnections, S2sDirection, S2sTlsMode, Server,
};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbStorage, StorageError, StorageErrorKind};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

fn with_admin_server(test: impl FnOnce(&Path) -> TestResult) -> TestResult {
    with_admin_server_and_sources(None, None, None, test)
}

fn with_admin_server_and_s2s(
    source: Option<Arc<dyn S2sConnections>>,
    test: impl FnOnce(&Path) -> TestResult,
) -> TestResult {
    with_admin_server_and_sources(source, None, None, test)
}

fn with_admin_server_and_sources(
    s2s: Option<Arc<dyn S2sConnections>>,
    rooms: Option<Arc<dyn ConferenceRooms>>,
    nodes: Option<Arc<dyn EventingNodes>>,
    test: impl FnOnce(&Path) -> TestResult,
) -> TestResult {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("run/lonewolf/admin.sock");
    let storage = RedbStorage::open(directory.path().join("accounts.redb"))?;
    let (stop, stopped) = oneshot::channel::<()>();
    let (ready, readiness) = mpsc::channel();
    let worker = thread::spawn(move || -> io::Result<()> {
        Runtime::new()?.block_on(async {
            let server = Server::bind(
                &socket,
                storage.clone(),
                Arc::new(RecordDeleter::new(storage)),
                s2s,
                rooms,
                nodes,
            )?;
            ready.send(()).map_err(io::Error::other)?;
            server
                .run(async move {
                    let _ = stopped.await;
                    Ok(())
                })
                .await
        })
    });
    readiness.recv_timeout(Duration::from_secs(5))?;
    let result = test(directory.path());
    let _ = stop.send(());
    worker.join().map_err(|_| "admin thread panicked")??;
    result
}

fn ctl(directory: &Path, arguments: &[&str], input: Option<&str>) -> Result<Output, io::Error> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lonewolfctl"));
    command
        .current_dir(directory)
        .args(arguments)
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    if let Some(input) = input {
        child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("missing child stdin"))?
            .write_all(input.as_bytes())?;
    }
    child.wait_with_output()
}

#[test]
fn account_commands_use_the_default_socket_and_preserve_json_errors() -> TestResult {
    with_admin_server(|directory| {
        let created = ctl(
            directory,
            &["account", "create", "Alice@EXAMPLE.ORG", "--password-stdin"],
            Some("first copper lantern meadow\n"),
        )?;
        assert!(created.status.success());
        assert_eq!(created.stdout, b"alice@example.org\n");
        assert!(created.stderr.is_empty());

        let got = ctl(
            directory,
            &["--json", "account", "get", "ALICE@example.org"],
            None,
        )?;
        assert!(got.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&got.stdout)?,
            json!({"jid":"alice@example.org"})
        );

        let listed = ctl(directory, &["account", "list"], None)?;
        assert!(listed.status.success());
        assert_eq!(listed.stdout, b"alice@example.org\n");
        let listed_json = ctl(directory, &["account", "list", "--json"], None)?;
        assert!(listed_json.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&listed_json.stdout)?,
            json!({"accounts":[{"jid":"alice@example.org"}]})
        );

        let duplicate = ctl(
            directory,
            &[
                "--json",
                "account",
                "create",
                "alice@example.org",
                "--password-stdin",
            ],
            Some("private password\n"),
        )?;
        assert!(!String::from_utf8_lossy(&duplicate.stderr).contains("private password"));
        assert_eq!(duplicate.status.code(), Some(1));
        assert!(duplicate.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&duplicate.stderr)?,
            json!({"error":{"code":"account_exists"}})
        );

        let changed = ctl(
            directory,
            &[
                "account",
                "password",
                "alice@example.org",
                "--password-stdin",
                "--json",
            ],
            Some("violet cedar cloud orchard\n"),
        )?;
        assert!(changed.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&changed.stdout)?,
            json!({"ok":true})
        );

        let unconfirmed = ctl(directory, &["account", "delete", "alice@example.org"], None)?;
        assert_eq!(unconfirmed.status.code(), Some(1));
        assert_eq!(
            unconfirmed.stderr,
            b"deletion requires a terminal confirmation or --yes\n"
        );
        assert!(
            ctl(directory, &["account", "get", "alice@example.org"], None)?
                .status
                .success()
        );

        let deleted = ctl(
            directory,
            &["account", "delete", "alice@example.org", "--yes", "--json"],
            None,
        )?;
        assert!(deleted.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&deleted.stdout)?,
            json!({"ok":true})
        );
        let missing = ctl(
            directory,
            &["--json", "account", "get", "alice@example.org"],
            None,
        )?;
        assert_eq!(missing.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&missing.stderr)?,
            json!({"error":{"code":"not_found"}})
        );
        Ok(())
    })
}

#[test]
fn socket_override_and_usage_errors() -> TestResult {
    with_admin_server(|directory| {
        let socket = directory.join("run/lonewolf/admin.sock");
        let socket = socket.to_str().ok_or("invalid socket path")?;
        let output = ctl(
            directory,
            &["--socket", socket, "account", "list", "--limit", "1"],
            None,
        )?;
        assert!(output.status.success());
        assert!(output.stdout.is_empty());

        let invalid = ctl(directory, &["account", "list", "--limit", "0"], None)?;
        assert_eq!(invalid.status.code(), Some(2));
        let empty_password = ctl(
            directory,
            &[
                "--json",
                "account",
                "create",
                "alice@example.org",
                "--password-stdin",
            ],
            Some(""),
        )?;
        assert_eq!(empty_password.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&empty_password.stderr)?,
            json!({"error":{"code":"password_required"}})
        );
        let missing = ctl(
            directory,
            &["--socket", "missing.sock", "--json", "account", "list"],
            None,
        )?;
        assert_eq!(missing.status.code(), Some(1));
        assert_eq!(
            serde_json::from_slice::<Value>(&missing.stderr)?,
            json!({"error":{"code":"connection_failed"}})
        );
        Ok(())
    })
}

fn scripted_server(
    path: PathBuf,
    script: Vec<(String, u16, Vec<u8>)>,
) -> io::Result<thread::JoinHandle<io::Result<()>>> {
    scripted_exchanges(
        path,
        script
            .into_iter()
            .map(|(target, status, body)| ScriptedExchange {
                method: "GET",
                target,
                request_body: RequestBody::Unchecked,
                response: http_response(status, &body),
            })
            .collect(),
    )
}

struct ScriptedExchange {
    method: &'static str,
    target: String,
    request_body: RequestBody,
    response: Vec<u8>,
}

enum RequestBody {
    Unchecked,
    Empty,
    Json(Value),
}

fn http_response(status: u16, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

fn scripted_exchanges(
    path: PathBuf,
    script: Vec<ScriptedExchange>,
) -> io::Result<thread::JoinHandle<io::Result<()>>> {
    let listener = UnixListener::bind(path)?;
    listener.set_nonblocking(true)?;
    Ok(thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = {
            let _entered = runtime.enter();
            tokio::net::UnixListener::from_std(listener)?
        };
        for exchange in script {
            let (stream, _) = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), listener.accept())
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "client did not connect")
                    })?
            })?;
            let mut stream = stream.into_std()?;
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
            let mut request = Vec::new();
            let header_end = loop {
                let mut buffer = [0_u8; 1024];
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    return Err(io::Error::other("request ended before headers"));
                }
                request.extend_from_slice(&buffer[..read]);
                if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                    break end + 4;
                }
            };
            let headers = std::str::from_utf8(&request[..header_end]).map_err(io::Error::other)?;
            if !headers.starts_with(&format!(
                "{} {} HTTP/1.1\r\n",
                exchange.method, exchange.target
            )) {
                return Err(io::Error::other("unexpected request method or target"));
            }
            let content_length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.trim().parse::<usize>())
                .transpose()
                .map_err(io::Error::other)?
                .unwrap_or(0);
            while request.len() < header_end + content_length {
                let mut buffer = [0_u8; 1024];
                let read = stream.read(&mut buffer)?;
                if read == 0 {
                    return Err(io::Error::other("request ended before body"));
                }
                request.extend_from_slice(&buffer[..read]);
            }
            match exchange.request_body {
                RequestBody::Unchecked => {}
                RequestBody::Empty => assert_eq!(content_length, 0),
                RequestBody::Json(expected) => {
                    let actual: Value =
                        serde_json::from_slice(&request[header_end..]).map_err(io::Error::other)?;
                    assert_eq!(actual, expected);
                }
            }
            stream.write_all(&exchange.response)?;
        }
        Ok(())
    }))
}

#[test]
fn listing_follows_pages_and_honors_total_limit() -> TestResult {
    let directory = tempfile::tempdir()?;
    let first_page: Vec<_> = (0..100)
        .map(|index| json!({"jid":format!("user{index:03}@example.org")}))
        .collect();
    let first = serde_json::to_vec(&json!({
        "accounts":first_page,
        "next_cursor":"user099@example.org"
    }))?;
    let second = serde_json::to_vec(&json!({
        "accounts":[{"jid":"user100@example.org"}],
        "next_cursor":null
    }))?;
    let socket = directory.path().join("page.sock");
    let worker = scripted_server(
        socket.clone(),
        vec![
            ("/v1/accounts?limit=100".into(), 200, first),
            (
                "/v1/accounts?limit=100&after=user099%40example%2Eorg".into(),
                200,
                second,
            ),
        ],
    )?;
    let socket = socket.to_str().ok_or("invalid socket path")?;
    let output = ctl(
        directory.path(),
        &["--socket", socket, "account", "list"],
        None,
    )?;
    worker.join().map_err(|_| "fake server panicked")??;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let lines: Vec<_> = std::str::from_utf8(&output.stdout)?.lines().collect();
    assert_eq!(lines.len(), 101);
    assert_eq!(lines[0], "user000@example.org");
    assert_eq!(lines[100], "user100@example.org");

    let limited_socket = directory.path().join("limited.sock");
    let worker = scripted_server(
        limited_socket.clone(),
        vec![(
            "/v1/accounts?limit=1".into(),
            200,
            serde_json::to_vec(&json!({
                "accounts":[{"jid":"user000@example.org"}],
                "next_cursor":"user000@example.org"
            }))?,
        )],
    )?;
    let limited_socket = limited_socket.to_str().ok_or("invalid socket path")?;
    let output = ctl(
        directory.path(),
        &[
            "--socket",
            limited_socket,
            "--json",
            "account",
            "list",
            "--limit",
            "1",
        ],
        None,
    )?;
    worker.join().map_err(|_| "fake server panicked")??;
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({"accounts":[{"jid":"user000@example.org"}]})
    );
    Ok(())
}

struct ListedConnections(Vec<S2sConnection>);

impl S2sConnections for ListedConnections {
    fn connections(
        &self,
        after: Option<u64>,
        remote_domain: Option<&str>,
        limit: NonZeroUsize,
    ) -> Vec<S2sConnection> {
        self.0
            .iter()
            .filter(|c| after.is_none_or(|id| c.connection_id > id))
            .filter(|c| remote_domain.is_none_or(|domain| c.remote_domain.as_ref() == domain))
            .take(limit.get())
            .cloned()
            .collect()
    }
}

#[test]
fn s2s_list_prints_an_aligned_table_and_json() -> TestResult {
    let inbound = S2sConnection {
        connection_id: 1,
        direction: S2sDirection::Inbound,
        bidirectional: false,
        local_domain: "a.test".into(),
        remote_domain: "b.test".into(),
        remote_address: Some("192.0.2.1:5269".parse()?),
        tls_mode: S2sTlsMode::StartTls,
        tls_version: "TLSv1.3",
        cipher_suite: "TLS13_AES_256_GCM_SHA384",
        established_at: UNIX_EPOCH,
        uptime: Duration::from_secs(59),
        certificate_expires_at: UNIX_EPOCH + Duration::from_secs(86400),
        bytes_received: 1536,
        bytes_sent: 1,
    };
    let outbound = S2sConnection {
        connection_id: 23,
        direction: S2sDirection::Outbound,
        bidirectional: true,
        remote_domain: "long.example".into(),
        remote_address: Some("[2001:db8::1]:5269".parse()?),
        tls_mode: S2sTlsMode::Direct,
        tls_version: "TLSv1.2",
        cipher_suite: "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
        uptime: Duration::from_secs(3720),
        bytes_received: 1048576,
        bytes_sent: 2048,
        ..inbound.clone()
    };
    let no_address = S2sConnection {
        connection_id: 300,
        remote_domain: "c.test".into(),
        remote_address: None,
        tls_mode: S2sTlsMode::Direct,
        uptime: Duration::from_secs(86400),
        bytes_received: 0,
        bytes_sent: 0,
        ..inbound.clone()
    };
    let source = ListedConnections(vec![inbound, outbound, no_address]);
    with_admin_server_and_s2s(Some(Arc::new(source)), |directory| {
        let plain = ctl(directory, &["s2s", "list"], None)?;
        assert!(
            plain.status.success(),
            "{}",
            String::from_utf8_lossy(&plain.stderr)
        );
        assert!(plain.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&plain.stdout)?,
            concat!(
                "ID   DIRECTION  BIDI  LOCAL   REMOTE        ADDRESS             TLS               UPTIME  RECEIVED  SENT\n",
                "1    inbound    no    a.test  b.test        192.0.2.1:5269      starttls TLSv1.3  59s     1.5KiB    1B\n",
                "23   outbound   yes   a.test  long.example  [2001:db8::1]:5269  direct TLSv1.2    1h02m   1.0MiB    2.0KiB\n",
                "300  inbound    no    a.test  c.test        -                   direct TLSv1.3    1d00h   0B        0B\n",
            )
        );
        let output = ctl(directory, &["--json", "s2s", "list"], None)?;
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&output.stdout)?,
            concat!(
                r#"{"connections":["#,
                r#"{"connection_id":1,"direction":"inbound","bidirectional":false,"local_domain":"a.test","remote_domain":"b.test","remote_address":"192.0.2.1:5269","tls_mode":"starttls","tls_version":"TLSv1.3","cipher_suite":"TLS13_AES_256_GCM_SHA384","established_at":"1970-01-01T00:00:00Z","uptime_secs":59,"certificate_expires_at":"1970-01-02T00:00:00Z","bytes_received":1536,"bytes_sent":1},"#,
                r#"{"connection_id":23,"direction":"outbound","bidirectional":true,"local_domain":"a.test","remote_domain":"long.example","remote_address":"[2001:db8::1]:5269","tls_mode":"direct","tls_version":"TLSv1.2","cipher_suite":"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256","established_at":"1970-01-01T00:00:00Z","uptime_secs":3720,"certificate_expires_at":"1970-01-02T00:00:00Z","bytes_received":1048576,"bytes_sent":2048},"#,
                r#"{"connection_id":300,"direction":"inbound","bidirectional":false,"local_domain":"a.test","remote_domain":"c.test","remote_address":null,"tls_mode":"direct","tls_version":"TLSv1.3","cipher_suite":"TLS13_AES_256_GCM_SHA384","established_at":"1970-01-01T00:00:00Z","uptime_secs":86400,"certificate_expires_at":"1970-01-02T00:00:00Z","bytes_received":0,"bytes_sent":0}"#,
                "]}\n"
            )
        );
        let empty = ctl(directory, &["s2s", "list", "--domain", "absent.test"], None)?;
        assert!(empty.status.success());
        assert!(empty.stderr.is_empty());
        assert_eq!(
            empty.stdout,
            b"ID  DIRECTION  BIDI  LOCAL  REMOTE  ADDRESS  TLS  UPTIME  RECEIVED  SENT\n"
        );
        Ok(())
    })
}

fn s2s_connection(id: u64) -> Value {
    json!({
        "connection_id":id, "direction":"inbound", "bidirectional":false,
        "local_domain":"a.test", "remote_domain":"b.test", "remote_address":null,
        "tls_mode":"direct", "tls_version":"TLSv1.3", "cipher_suite":"TLS13_AES_128_GCM_SHA256",
        "established_at":null, "uptime_secs":42, "certificate_expires_at":null,
        "bytes_received":12, "bytes_sent":34
    })
}

fn scripted_listing(
    command: &[&str],
    args: &[&str],
    script: &[(&str, u16, Value)],
) -> Result<Output, Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let exchanges = script
        .iter()
        .map(|(target, status, body)| {
            Ok(((*target).to_owned(), *status, serde_json::to_vec(body)?))
        })
        .collect::<serde_json::Result<_>>()?;
    let worker = scripted_server(directory.path().join("listing.sock"), exchanges)?;
    let mut arguments = vec!["--socket", "listing.sock"];
    arguments.extend_from_slice(command);
    arguments.extend_from_slice(args);
    let output = ctl(directory.path(), &arguments, None)?;
    assert_ne!(
        output.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    worker.join().map_err(|_| "fake server panicked")??;
    Ok(output)
}

#[test]
fn s2s_list_follows_pages_and_honors_total_limit() -> TestResult {
    let rows = [s2s_connection(8), s2s_connection(11), s2s_connection(19)];
    let mut first = rows[0].clone();
    first["future_field"] = json!("ignored");
    let output = scripted_listing(
        &["s2s", "list"],
        &["--domain", "b.test", "--limit", "3", "--json"],
        &[
            (
                "/v1/s2s/connections?limit=3&remote_domain=b%2Etest",
                200,
                json!({"connections":[first,rows[1]],"next_cursor":11}),
            ),
            (
                "/v1/s2s/connections?limit=1&after=11&remote_domain=b%2Etest",
                200,
                json!({"connections":[rows[2]],"next_cursor":19}),
            ),
        ],
    )?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({"connections":rows})
    );
    Ok(())
}

#[test]
fn s2s_list_reports_inactive_federation_and_invalid_domains() -> TestResult {
    with_admin_server(|directory| {
        for (args, code, message) in [
            (
                vec!["s2s", "list"],
                "s2s_inactive",
                "federation is not active on this server\n",
            ),
            (
                vec!["s2s", "list", "--domain", "me@b.test"],
                "invalid_domain",
                "invalid domain name\n",
            ),
        ] {
            let plain = ctl(directory, &args, None)?;
            assert_eq!(
                plain.status.code(),
                Some(1),
                "{}",
                String::from_utf8_lossy(&plain.stderr)
            );
            assert!(plain.stdout.is_empty());
            assert_eq!(plain.stderr, message.as_bytes());
            let mut args = args;
            args.push("--json");
            let output = ctl(directory, &args, None)?;
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stderr)?,
                json!({"error":{"code":code}})
            );
        }
        Ok(())
    })
}

#[test]
fn s2s_list_rejects_malformed_pages_without_printing_rows() -> TestResult {
    let first = "/v1/s2s/connections?limit=2";
    let next = "/v1/s2s/connections?limit=1&after=8";
    let row = s2s_connection(8);
    let valid = json!({"connections":[row],"next_cursor":8});
    for (script, code) in [
        (
            vec![(
                first,
                200,
                json!({"connections":[row,row,row],"next_cursor":null}),
            )],
            "invalid_response",
        ),
        (
            vec![(first, 200, json!({"connections":[],"next_cursor":8}))],
            "invalid_response",
        ),
        (
            vec![
                (first, 200, valid.clone()),
                (
                    next,
                    200,
                    json!({"connections":[s2s_connection(9)],"next_cursor":8}),
                ),
            ],
            "invalid_response",
        ),
        (
            vec![
                (first, 200, valid),
                (next, 500, json!({"error":{"code":"internal_error"}})),
            ],
            "internal_error",
        ),
    ] {
        for json_mode in [false, true] {
            let mut args = vec!["--limit", "2"];
            if json_mode {
                args.push("--json");
            }
            let output = scripted_listing(&["s2s", "list"], &args, &script)?;
            assert_eq!(output.status.code(), Some(1), "{code}");
            assert!(output.stdout.is_empty(), "{code}");
            if json_mode {
                assert_eq!(
                    serde_json::from_slice::<Value>(&output.stderr)?,
                    json!({"error":{"code":code}})
                );
            } else {
                assert!(!output.stderr.is_empty());
            }
        }
    }
    Ok(())
}

#[test]
fn s2s_list_replaces_control_characters() -> TestResult {
    let mut row = s2s_connection(8);
    row["remote_domain"] = json!("b\u{1b}[31m.test");
    let output = scripted_listing(
        &["s2s", "list"],
        &[],
        &[(
            "/v1/s2s/connections?limit=100",
            200,
            json!({"connections":[row],"next_cursor":null}),
        )],
    )?;
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let table = std::str::from_utf8(&output.stdout)?;
    assert_eq!(
        table
            .lines()
            .nth(1)
            .and_then(|line| line.split_whitespace().nth(4)),
        Some("b?[31m.test")
    );
    Ok(())
}

#[test]
fn a_later_page_failure_returns_nonzero_after_partial_output() -> TestResult {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("failing.sock");
    let worker = scripted_server(
        socket.clone(),
        vec![
            (
                "/v1/accounts?limit=100".into(),
                200,
                serde_json::to_vec(&json!({
                    "accounts":[{"jid":"alice@example.org"}],
                    "next_cursor":"alice@example.org"
                }))?,
            ),
            (
                "/v1/accounts?limit=100&after=alice%40example%2Eorg".into(),
                503,
                serde_json::to_vec(&json!({"error":{"code":"future_error"}}))?,
            ),
        ],
    )?;
    let socket = socket.to_str().ok_or("invalid socket path")?;
    let output = ctl(
        directory.path(),
        &["--socket", socket, "--json", "account", "list"],
        None,
    )?;
    worker.join().map_err(|_| "fake server panicked")??;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        output.stdout,
        b"{\"accounts\":[{\"jid\":\"alice@example.org\"}"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stderr)?,
        json!({"error":{"code":"future_error"}})
    );
    Ok(())
}

#[test]
fn weak_password_errors_are_private_in_plain_and_json_modes() -> TestResult {
    with_admin_server(|directory| {
        let created = ctl(
            directory,
            &["account", "create", "alice@example.org", "--password-stdin"],
            Some("ocean copper lantern meadow\n"),
        )?;
        assert!(created.status.success());
        for json_mode in [false, true] {
            for action in ["create", "password"] {
                let secret = "weak-unique";
                let mut arguments = vec![
                    "account",
                    action,
                    if action == "create" {
                        "missing@example.org"
                    } else {
                        "alice@example.org"
                    },
                    "--password-stdin",
                ];
                if json_mode {
                    arguments.push("--json");
                }
                let output = ctl(directory, &arguments, Some(&format!("{secret}\n")))?;
                assert_eq!(output.status.code(), Some(1));
                assert!(output.stdout.is_empty());
                assert!(!String::from_utf8_lossy(&output.stderr).contains(secret));
                if json_mode {
                    assert_eq!(
                        serde_json::from_slice::<Value>(&output.stderr)?,
                        json!({"error":{"code":"weak_password"}})
                    );
                } else {
                    assert_eq!(
                        String::from_utf8(output.stderr)?,
                        "password must contain at least 15 characters and 3 distinct characters after SASLprep\n"
                    );
                }
            }
        }
        Ok(())
    })
}

#[test]
fn malformed_http_and_json_replies_return_specific_client_errors() -> TestResult {
    for (response, code) in [
        (b"not an HTTP response\r\n\r\n".to_vec(), "request_failed"),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length:".to_vec(),
            "request_failed",
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 30\r\n\r\n{}".to_vec(),
            "invalid_response",
        ),
        (http_response(200, b"not JSON"), "invalid_response"),
        (
            http_response(200, br#"{"jid":"truncated""#),
            "invalid_response",
        ),
        (http_response(200, br#"{"jid":42}"#), "invalid_response"),
        (
            http_response(201, br#"{"jid":"alice@example.org"}"#),
            "invalid_response",
        ),
    ] {
        let directory = tempfile::tempdir()?;
        let socket = directory.path().join("hostile.sock");
        let worker = scripted_exchanges(
            socket.clone(),
            vec![ScriptedExchange {
                method: "GET",
                target: "/v1/accounts/alice%40example%2Eorg".into(),
                request_body: RequestBody::Unchecked,
                response,
            }],
        )?;
        let socket = socket.to_str().ok_or("invalid socket path")?;
        let output = ctl(
            directory.path(),
            &[
                "--socket",
                socket,
                "--json",
                "account",
                "get",
                "alice@example.org",
            ],
            None,
        )?;
        worker.join().map_err(|_| "fake server panicked")??;
        assert_eq!(output.status.code(), Some(1), "{code}");
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":code}})
        );
    }
    Ok(())
}

#[test]
fn response_body_accepts_one_mebibyte_and_rejects_the_next_byte() -> TestResult {
    for (length, accepted) in [(1024 * 1024, true), (1024 * 1024 + 1, false)] {
        let directory = tempfile::tempdir()?;
        let socket = directory.path().join("boundary.sock");
        let mut body = br#"{"jid":"alice@example.org"}"#.to_vec();
        body.resize(length, b' ');
        let worker = scripted_server(
            socket.clone(),
            vec![("/v1/accounts/alice%40example%2Eorg".into(), 200, body)],
        )?;
        let socket = socket.to_str().ok_or("invalid socket path")?;
        let output = ctl(
            directory.path(),
            &[
                "--socket",
                socket,
                "--json",
                "account",
                "get",
                "alice@example.org",
            ],
            None,
        )?;
        worker.join().map_err(|_| "fake server panicked")??;
        if accepted {
            assert_eq!(output.status.code(), Some(0));
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout)?,
                json!({"jid":"alice@example.org"})
            );
            assert!(output.stderr.is_empty());
        } else {
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stderr)?,
                json!({"error":{"code":"invalid_response"}})
            );
        }
    }
    Ok(())
}

#[test]
fn malformed_account_pages_fail_before_any_accounts_are_printed() -> TestResult {
    let oversized_page: Vec<_> = (0..101)
        .map(|index| json!({"jid":format!("user{index:03}@example.org")}))
        .collect();
    for page in [
        json!({"accounts":{},"next_cursor":null}),
        json!({"accounts":[{"jid":42}],"next_cursor":null}),
        json!({"accounts":[],"next_cursor":"alice@example.org"}),
        json!({"accounts":[{"jid":"alice@example.org"}],"next_cursor":42}),
        json!({"accounts":oversized_page,"next_cursor":null}),
    ] {
        let directory = tempfile::tempdir()?;
        let socket = directory.path().join("invalid-page.sock");
        let worker = scripted_server(
            socket.clone(),
            vec![(
                "/v1/accounts?limit=100".into(),
                200,
                serde_json::to_vec(&page)?,
            )],
        )?;
        let socket = socket.to_str().ok_or("invalid socket path")?;
        let output = ctl(
            directory.path(),
            &["--socket", socket, "--json", "account", "list"],
            None,
        )?;
        worker.join().map_err(|_| "fake server panicked")??;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, b"{\"accounts\":[");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":"invalid_response"}})
        );
    }
    Ok(())
}

#[test]
fn nonprogressing_page_cursors_fail_after_the_accounts_already_received() -> TestResult {
    for next in ["alice@example.org", "aardvark@example.org"] {
        let directory = tempfile::tempdir()?;
        let socket = directory.path().join("cursor.sock");
        let worker = scripted_server(
            socket.clone(),
            vec![
                (
                    "/v1/accounts?limit=100".into(),
                    200,
                    serde_json::to_vec(&json!({
                        "accounts":[{"jid":"alice@example.org"}],
                        "next_cursor":"alice@example.org"
                    }))?,
                ),
                (
                    "/v1/accounts?limit=100&after=alice%40example%2Eorg".into(),
                    200,
                    serde_json::to_vec(&json!({
                        "accounts":[{"jid":"bob@example.org"}],
                        "next_cursor":next
                    }))?,
                ),
            ],
        )?;
        let socket = socket.to_str().ok_or("invalid socket path")?;
        let output = ctl(
            directory.path(),
            &["--socket", socket, "--json", "account", "list"],
            None,
        )?;
        worker.join().map_err(|_| "fake server panicked")??;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            output.stdout,
            b"{\"accounts\":[{\"jid\":\"alice@example.org\"},{\"jid\":\"bob@example.org\"}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":"invalid_response"}})
        );
    }
    Ok(())
}

#[test]
fn password_stdin_preserves_maximum_bytes_and_strips_only_line_endings() -> TestResult {
    let maximum_ascii = "a".repeat(8192);
    let maximum_utf8 = "é".repeat(4096);
    let mut cases = vec![
        ("a\n".into(), "a"),
        (" a \r\n".into(), " a "),
        ("a\r".into(), "a\r"),
    ];
    for password in [&maximum_ascii, &maximum_utf8] {
        for ending in ["", "\n", "\r\n"] {
            cases.push((format!("{password}{ending}"), password));
        }
    }
    for action in ["create", "password"] {
        for (input, normalized) in &cases {
            let directory = tempfile::tempdir()?;
            let socket = directory.path().join("password.sock");
            let (method, target, expected_body, status, response) = if action == "create" {
                (
                    "POST",
                    "/v1/accounts",
                    json!({"jid":"alice@example.org","password":normalized}),
                    201,
                    br#"{"jid":"alice@example.org"}"#.as_slice(),
                )
            } else {
                (
                    "PUT",
                    "/v1/accounts/alice%40example%2Eorg/password",
                    json!({"password":normalized}),
                    204,
                    b"".as_slice(),
                )
            };
            let worker = scripted_exchanges(
                socket.clone(),
                vec![ScriptedExchange {
                    method,
                    target: target.into(),
                    request_body: RequestBody::Json(expected_body),
                    response: http_response(status, response),
                }],
            )?;
            let socket = socket.to_str().ok_or("invalid socket path")?;
            let output = ctl(
                directory.path(),
                &[
                    "--socket",
                    socket,
                    "--json",
                    "account",
                    action,
                    "alice@example.org",
                    "--password-stdin",
                ],
                Some(input),
            )?;
            worker.join().map_err(|_| "fake server panicked")??;
            assert_eq!(output.status.code(), Some(0));
            assert!(output.stderr.is_empty());
            let expected = if action == "create" {
                json!({"jid":"alice@example.org"})
            } else {
                json!({"ok":true})
            };
            assert_eq!(serde_json::from_slice::<Value>(&output.stdout)?, expected);
        }
    }
    Ok(())
}

#[test]
fn empty_and_oversized_password_stdin_fail_before_connecting() -> TestResult {
    let directory = tempfile::tempdir()?;
    let oversized = "a".repeat(8193);
    let oversized_utf8 = "é".repeat(4097);
    for action in ["create", "password"] {
        for (input, code) in [
            ("", "password_required"),
            ("\n", "invalid_password"),
            ("\r\n", "invalid_password"),
            (oversized.as_str(), "invalid_password"),
            (oversized_utf8.as_str(), "invalid_password"),
        ] {
            let output = ctl(
                directory.path(),
                &[
                    "--json",
                    "account",
                    action,
                    "alice@example.org",
                    "--password-stdin",
                ],
                Some(input),
            )?;
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stderr)?,
                json!({"error":{"code":code}})
            );
        }
    }
    Ok(())
}

type Destroy = (String, String, Option<String>);

struct FakeRooms {
    configured: bool,
    rooms: Vec<ConferenceRoom>,
    outcome: Result<RoomDestroyed, StorageErrorKind>,
    destroys: Mutex<Vec<Destroy>>,
}

impl FakeRooms {
    fn listing(configured: bool, rooms: Vec<ConferenceRoom>) -> Arc<Self> {
        Arc::new(Self {
            configured,
            rooms,
            outcome: Ok(RoomDestroyed::Done),
            destroys: Mutex::new(Vec::new()),
        })
    }

    fn destroying(outcome: Result<RoomDestroyed, StorageErrorKind>) -> Arc<Self> {
        Arc::new(Self {
            configured: true,
            rooms: Vec::new(),
            outcome,
            destroys: Mutex::new(Vec::new()),
        })
    }

    fn destroys(&self) -> Vec<Destroy> {
        self.destroys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ConferenceRooms for FakeRooms {
    fn rooms<'a>(
        &'a self,
        _domain: &'a str,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> RoomsFuture<'a, RoomPage> {
        let rooms = self
            .rooms
            .iter()
            .filter(|room| after.is_none_or(|after| &*room.room > after))
            .take(limit.get())
            .cloned()
            .collect();
        Box::pin(std::future::ready(Ok(RoomPage {
            configured: self.configured,
            rooms,
        })))
    }

    fn destroy<'a>(
        &'a self,
        domain: &'a str,
        room: &'a str,
        reason: Option<&'a str>,
    ) -> RoomsFuture<'a, RoomDestroyed> {
        self.destroys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((domain.into(), room.into(), reason.map(str::to_owned)));
        let outcome = self
            .outcome
            .map_err(|kind| RoomsError::Storage(StorageError::new(kind)));
        Box::pin(std::future::ready(outcome))
    }
}

fn with_rooms(rooms: &Arc<FakeRooms>, test: impl FnOnce(&Path) -> TestResult) -> TestResult {
    let rooms: Arc<dyn ConferenceRooms> = Arc::clone(rooms) as _;
    with_admin_server_and_sources(None, Some(rooms), None, test)
}

fn conference_room(room: &str, state: ConferenceRoomState) -> ConferenceRoom {
    ConferenceRoom {
        room: room.into(),
        state,
    }
}

fn room_summary(owners: &[&str], persistent: bool, public: bool, occupants: usize) -> RoomSummary {
    RoomSummary {
        owners: owners.iter().copied().map(Box::from).collect(),
        persistent,
        public,
        occupants,
    }
}

#[test]
fn room_list_prints_an_aligned_table_and_json() -> TestResult {
    let rooms = FakeRooms::listing(
        true,
        vec![
            conference_room("broken", ConferenceRoomState::Undecodable),
            conference_room(
                "coven",
                ConferenceRoomState::Live(room_summary(
                    &["alice@localhost", "bob@localhost"],
                    false,
                    true,
                    2,
                )),
            ),
            conference_room(
                "old",
                ConferenceRoomState::Stored(room_summary(
                    &["bob\u{1b}[31m@localhost", "carol@localhost"],
                    true,
                    false,
                    0,
                )),
            ),
        ],
    );
    with_rooms(&rooms, |directory| {
        let plain = ctl(directory, &["room", "list", "Conference.LOCALHOST"], None)?;
        assert!(
            plain.status.success(),
            "{}",
            String::from_utf8_lossy(&plain.stderr)
        );
        assert!(plain.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&plain.stdout)?,
            concat!(
                "JID                          OWNERS                              PERSISTENT  PUBLIC  OCCUPANTS  STATE\n",
                "broken@conference.localhost  -                                   yes         -       0          undecodable\n",
                "coven@conference.localhost   alice@localhost,bob@localhost       no          yes     2          live\n",
                "old@conference.localhost     bob?[31m@localhost,carol@localhost  yes         no      0          stored\n",
            )
        );
        let output = ctl(
            directory,
            &["--json", "room", "list", "conference.localhost"],
            None,
        )?;
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&output.stdout)?,
            concat!(
                r#"{"configured":true,"rooms":["#,
                r#"{"jid":"broken@conference.localhost","state":"undecodable","owners":null,"persistent":true,"public":null,"occupants":0},"#,
                r#"{"jid":"coven@conference.localhost","state":"live","owners":["alice@localhost","bob@localhost"],"persistent":false,"public":true,"occupants":2},"#,
                r#"{"jid":"old@conference.localhost","state":"stored","owners":["bob\u001b[31m@localhost","carol@localhost"],"persistent":true,"public":false,"occupants":0}"#,
                "]}\n"
            )
        );
        Ok(())
    })
}

fn room_row(room: &str) -> Value {
    json!({
        "jid":format!("{room}@conference.localhost"), "state":"live", "owners":["alice@localhost"],
        "persistent":true, "public":true, "occupants":1
    })
}

#[test]
fn room_list_follows_pages_and_honors_total_limit() -> TestResult {
    let rows = [room_row("a"), room_row("b+c"), room_row("c")];
    let mut first = rows[0].clone();
    first["future_field"] = json!("ignored");
    let output = scripted_listing(
        &["room", "list"],
        &["conference.localhost", "--limit", "3", "--json"],
        &[
            (
                "/v1/rooms?domain=conference%2Elocalhost&limit=3",
                200,
                json!({"configured":true,"rooms":[first,rows[1]],"next_cursor":"b+c"}),
            ),
            (
                "/v1/rooms?domain=conference%2Elocalhost&limit=1&after=b%2Bc",
                200,
                json!({"configured":false,"rooms":[rows[2]],"next_cursor":"c"}),
            ),
        ],
    )?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({"configured":true,"rooms":rows})
    );
    Ok(())
}

#[test]
fn room_list_notes_an_unconfigured_domain() -> TestResult {
    let rooms = FakeRooms::listing(
        false,
        vec![conference_room(
            "old",
            ConferenceRoomState::Stored(room_summary(&["bob@localhost"], true, false, 0)),
        )],
    );
    with_rooms(&rooms, |directory| {
        let plain = ctl(directory, &["room", "list", "conference.localhost"], None)?;
        assert_eq!(plain.status.code(), Some(0));
        assert_eq!(
            std::str::from_utf8(&plain.stderr)?,
            "note: conference.localhost is not a configured conference domain; showing stored rooms only\n"
        );
        assert_eq!(
            std::str::from_utf8(&plain.stdout)?,
            concat!(
                "JID                       OWNERS         PERSISTENT  PUBLIC  OCCUPANTS  STATE\n",
                "old@conference.localhost  bob@localhost  yes         no      0          stored\n",
            )
        );
        let output = ctl(
            directory,
            &["room", "list", "conference.localhost", "--json"],
            None,
        )?;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout)?,
            json!({"configured":false,"rooms":[{
                "jid":"old@conference.localhost", "state":"stored", "owners":["bob@localhost"],
                "persistent":true, "public":false, "occupants":0
            }]})
        );
        Ok(())
    })
}

#[test]
fn room_list_rejects_malformed_pages_without_printing_rows() -> TestResult {
    let first = "/v1/rooms?domain=conference%2Elocalhost&limit=2";
    let next = "/v1/rooms?domain=conference%2Elocalhost&limit=1&after=a";
    let row = room_row("a");
    for script in [
        vec![(
            first,
            200,
            json!({"configured":true,"rooms":[row,row,row],"next_cursor":null}),
        )],
        vec![(
            first,
            200,
            json!({"configured":true,"rooms":[],"next_cursor":"a"}),
        )],
        vec![
            (
                first,
                200,
                json!({"configured":true,"rooms":[row],"next_cursor":"a"}),
            ),
            (
                next,
                200,
                json!({"configured":true,"rooms":[room_row("b")],"next_cursor":"a"}),
            ),
        ],
    ] {
        for json_mode in [false, true] {
            let mut args = vec!["conference.localhost", "--limit", "2"];
            if json_mode {
                args.push("--json");
            }
            let output = scripted_listing(&["room", "list"], &args, &script)?;
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            if json_mode {
                assert_eq!(
                    serde_json::from_slice::<Value>(&output.stderr)?,
                    json!({"error":{"code":"invalid_response"}})
                );
            } else {
                assert_eq!(
                    output.stderr,
                    b"admin service returned an invalid response\n"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn room_commands_report_an_inactive_server_and_invalid_input() -> TestResult {
    with_admin_server(|directory| {
        for (args, code, message) in [
            (
                vec!["room", "list", "conference.localhost"],
                "rooms_inactive",
                "room administration is not available on this server\n",
            ),
            (
                vec!["room", "destroy", "coven@conference.localhost", "--yes"],
                "rooms_inactive",
                "room administration is not available on this server\n",
            ),
            (
                vec!["room", "list", "alice@localhost"],
                "invalid_domain",
                "invalid domain name\n",
            ),
            (
                vec!["room", "destroy", "conference.localhost", "--yes"],
                "invalid_jid",
                "invalid bare JID\n",
            ),
        ] {
            let plain = ctl(directory, &args, None)?;
            assert_eq!(plain.status.code(), Some(1), "{code}");
            assert!(plain.stdout.is_empty());
            assert_eq!(plain.stderr, message.as_bytes());
            let mut args = args;
            args.push("--json");
            let output = ctl(directory, &args, None)?;
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stderr)?,
                json!({"error":{"code":code}})
            );
        }
        Ok(())
    })
}

#[test]
fn room_destroy_sends_the_reason_and_reports_success() -> TestResult {
    let rooms = FakeRooms::destroying(Ok(RoomDestroyed::Done));
    with_rooms(&rooms, |directory| {
        let output = ctl(
            directory,
            &[
                "room",
                "destroy",
                "Coven@conference.localhost",
                "--reason",
                "Closed by the operator",
                "--yes",
                "--json",
            ],
            None,
        )?;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, b"{\"ok\":true}\n");

        let plain = ctl(
            directory,
            &["room", "destroy", "old@conference.localhost", "--yes"],
            None,
        )?;
        assert_eq!(plain.status.code(), Some(0));
        assert!(plain.stdout.is_empty());
        assert!(plain.stderr.is_empty());
        Ok(())
    })?;
    assert_eq!(
        rooms.destroys(),
        [
            (
                "conference.localhost".to_owned(),
                "coven".to_owned(),
                Some("Closed by the operator".to_owned())
            ),
            ("conference.localhost".to_owned(), "old".to_owned(), None),
        ]
    );
    Ok(())
}

#[test]
fn room_destroy_without_a_reason_sends_no_body() -> TestResult {
    let directory = tempfile::tempdir()?;
    let worker = scripted_exchanges(
        directory.path().join("destroy.sock"),
        vec![ScriptedExchange {
            method: "DELETE",
            target: "/v1/rooms/coven%40conference%2Elocalhost".into(),
            request_body: RequestBody::Empty,
            response: http_response(204, b""),
        }],
    )?;
    let output = ctl(
        directory.path(),
        &[
            "--socket",
            "destroy.sock",
            "--json",
            "room",
            "destroy",
            "coven@conference.localhost",
            "--yes",
        ],
        None,
    )?;
    worker.join().map_err(|_| "fake server panicked")??;
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(output.stdout, b"{\"ok\":true}\n");
    Ok(())
}

#[test]
fn room_destroy_reports_pending() -> TestResult {
    let rooms = FakeRooms::destroying(Ok(RoomDestroyed::Pending));
    with_rooms(&rooms, |directory| {
        let args = ["room", "destroy", "coven@conference.localhost", "--yes"];
        let output = ctl(directory, &[&args[..], &["--json"]].concat(), None)?;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, b"{\"ok\":true,\"pending\":true}\n");

        let plain = ctl(directory, &args, None)?;
        assert_eq!(plain.status.code(), Some(0));
        assert!(plain.stdout.is_empty());
        assert_eq!(
            std::str::from_utf8(&plain.stderr)?,
            "note: the room's record is deleted and the room ends before it handles anything else\n"
        );
        Ok(())
    })
}

#[test]
fn room_destroy_reports_room_not_found() -> TestResult {
    let rooms = FakeRooms::destroying(Ok(RoomDestroyed::NotFound));
    with_rooms(&rooms, |directory| {
        let args = ["room", "destroy", "coven@conference.localhost", "--yes"];
        let plain = ctl(directory, &args, None)?;
        assert_eq!(plain.status.code(), Some(1));
        assert!(plain.stdout.is_empty());
        assert_eq!(plain.stderr, b"room not found\n");

        let output = ctl(directory, &[&args[..], &["--json"]].concat(), None)?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":"room_not_found"}})
        );
        Ok(())
    })
}

#[test]
fn room_destroy_reports_storage_failures_in_neutral_terms() -> TestResult {
    for (kind, code, message) in [
        (
            StorageErrorKind::Unavailable,
            "storage_unavailable",
            "storage is unavailable\n",
        ),
        (
            StorageErrorKind::CommitUnknown,
            "commit_unknown",
            "change outcome is unknown\n",
        ),
    ] {
        let rooms = FakeRooms::destroying(Err(kind));
        with_rooms(&rooms, |directory| {
            let args = ["room", "destroy", "coven@conference.localhost", "--yes"];
            let plain = ctl(directory, &args, None)?;
            assert_eq!(plain.status.code(), Some(1), "{code}");
            assert!(plain.stdout.is_empty());
            assert_eq!(plain.stderr, message.as_bytes());

            let output = ctl(directory, &[&args[..], &["--json"]].concat(), None)?;
            assert_eq!(output.status.code(), Some(1));
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stderr)?,
                json!({"error":{"code":code}})
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn room_destroy_requires_confirmation_without_yes() -> TestResult {
    let rooms = FakeRooms::destroying(Ok(RoomDestroyed::Done));
    with_rooms(&rooms, |directory| {
        let output = ctl(
            directory,
            &["room", "destroy", "coven@conference.localhost"],
            None,
        )?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"destroy requires a terminal confirmation or --yes\n"
        );
        Ok(())
    })?;
    assert!(rooms.destroys().is_empty());
    Ok(())
}

#[test]
fn room_destroy_refuses_an_overlong_reason_locally() -> TestResult {
    let directory = tempfile::tempdir()?;
    let longest = "a".repeat(1024);
    let longest_utf8 = "é".repeat(512);
    let oversized = "a".repeat(1025);
    let oversized_utf8 = "é".repeat(513);
    for (reason, code) in [
        (&longest, "connection_failed"),
        (&longest_utf8, "connection_failed"),
        (&oversized, "invalid_reason"),
        (&oversized_utf8, "invalid_reason"),
    ] {
        let mut args = vec![
            "--socket",
            "missing.sock",
            "room",
            "destroy",
            "coven@conference.localhost",
            "--reason",
            reason,
        ];
        if code == "connection_failed" {
            args.push("--yes");
        }
        let plain = ctl(directory.path(), &args, None)?;
        assert_eq!(plain.status.code(), Some(1), "{code}");
        assert!(plain.stdout.is_empty());
        if code == "invalid_reason" {
            assert_eq!(
                plain.stderr,
                b"destroy reason must contain at most 1024 bytes\n"
            );
        }

        args.push("--json");
        let output = ctl(directory.path(), &args, None)?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":code}})
        );
    }
    Ok(())
}

struct FakeNodes {
    configured: bool,
    nodes: Vec<EventingNode>,
    outcome: Result<NodeDeleted, StorageErrorKind>,
    deletions: Mutex<Vec<(String, String)>>,
}

impl FakeNodes {
    fn listing(configured: bool, nodes: Vec<EventingNode>) -> Arc<Self> {
        Arc::new(Self {
            configured,
            nodes,
            outcome: Ok(NodeDeleted::Done),
            deletions: Mutex::default(),
        })
    }

    fn deleting(outcome: Result<NodeDeleted, StorageErrorKind>) -> Arc<Self> {
        Arc::new(Self {
            configured: true,
            nodes: Vec::new(),
            outcome,
            deletions: Mutex::default(),
        })
    }

    fn deleted(&self) -> Vec<String> {
        let mut deletions = self
            .deletions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *deletions)
            .into_iter()
            .map(|(account, node)| {
                assert_eq!(account, "alice@localhost");
                node
            })
            .collect()
    }
}

impl EventingNodes for FakeNodes {
    fn nodes<'a>(
        &'a self,
        account: &'a AccountKey,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> NodesFuture<'a, Option<NodePage>> {
        let page = (account.as_str() == "alice@localhost").then(|| NodePage {
            configured: self.configured,
            nodes: self
                .nodes
                .iter()
                .filter(|node| after.is_none_or(|after| &*node.node > after))
                .take(limit.get())
                .cloned()
                .collect(),
        });
        Box::pin(std::future::ready(Ok(page)))
    }

    fn delete<'a>(
        &'a self,
        account: &'a AccountKey,
        node: &'a str,
    ) -> NodesFuture<'a, NodeDeleted> {
        self.deletions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((account.as_str().into(), node.into()));
        let outcome = self.outcome.map_err(|kind| NodesError::Storage {
            error: StorageError::new(kind),
            operation: "test",
        });
        Box::pin(std::future::ready(outcome))
    }
}

fn with_nodes(nodes: &Arc<FakeNodes>, test: impl FnOnce(&Path) -> TestResult) -> TestResult {
    let nodes: Arc<dyn EventingNodes> = Arc::clone(nodes) as _;
    with_admin_server_and_sources(None, None, Some(nodes), test)
}

fn eventing_node(
    node: &str,
    access_model: Option<&'static str>,
    items: u32,
    bytes: u64,
) -> EventingNode {
    EventingNode {
        node: node.into(),
        access_model,
        items,
        bytes,
    }
}

const HOSTILE_NODE: &str = "it's\n\u{1b}]0;x\u{7}\u{9b}2J\u{202e}";

#[test]
fn node_list_prints_a_table_and_json_that_cannot_control_the_terminal() -> TestResult {
    let nodes = FakeNodes::listing(
        true,
        vec![
            eventing_node("a b#c%/d", None, 0, 12),
            eventing_node(HOSTILE_NODE, Some("whitelist"), 1024, 4_194_304),
            eventing_node("urn:xmpp:avatar:data", Some("open"), 1, 2048),
        ],
    );
    with_nodes(&nodes, |directory| {
        let plain = ctl(directory, &["node", "list", "Alice@LOCALHOST"], None)?;
        assert!(
            plain.status.success(),
            "{}",
            String::from_utf8_lossy(&plain.stderr)
        );
        assert!(plain.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&plain.stdout)?,
            concat!(
                "ACCESS     ITEMS  SIZE    NODE\n",
                "-          0      12B     'a b#c%/d'\n",
                r"whitelist  1024   4.0MiB  $'it\'s\012\033]0;x\007\302\2332J\342\200\256'",
                "\n",
                "open       1      2.0KiB  urn:xmpp:avatar:data\n",
            )
        );
        let output = ctl(
            directory,
            &["--json", "node", "list", "alice@localhost"],
            None,
        )?;
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(
            std::str::from_utf8(&output.stdout)?,
            concat!(
                r#"{"configured":true,"nodes":["#,
                r#"{"node":"a b#c%/d","access_model":null,"items":0,"bytes":12},"#,
                r#"{"node":"it's\n\u001b]0;x\u0007\u009b2J\u202e","access_model":"whitelist","items":1024,"bytes":4194304},"#,
                r#"{"node":"urn:xmpp:avatar:data","access_model":"open","items":1,"bytes":2048}"#,
                "]}\n"
            )
        );
        let listing: Value = serde_json::from_slice(&output.stdout)?;
        assert_eq!(listing["nodes"][1]["node"], HOSTILE_NODE);
        Ok(())
    })
}

fn node_row(node: &str) -> Value {
    json!({"node":node, "access_model":"presence", "items":1, "bytes":10})
}

#[test]
fn node_list_follows_pages_and_honors_total_limit() -> TestResult {
    let rows = [node_row("a"), node_row("b/c#d"), node_row("e")];
    let mut first = rows[0].clone();
    first["future_field"] = json!("ignored");
    let output = scripted_listing(
        &["node", "list"],
        &["alice@localhost", "--limit", "3", "--json"],
        &[
            (
                "/v1/accounts/alice%40localhost/nodes?limit=3",
                200,
                json!({"configured":true,"nodes":[first,rows[1]],"next_cursor":"b/c#d"}),
            ),
            (
                "/v1/accounts/alice%40localhost/nodes?limit=1&after=b%2Fc%23d",
                200,
                json!({"configured":true,"nodes":[rows[2]],"next_cursor":"e"}),
            ),
        ],
    )?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({"configured":true,"nodes":rows})
    );
    Ok(())
}

#[test]
fn node_list_notes_a_host_without_personal_eventing() -> TestResult {
    let nodes = FakeNodes::listing(false, vec![eventing_node("n", Some("open"), 1, 10)]);
    with_nodes(&nodes, |directory| {
        let plain = ctl(directory, &["node", "list", "alice@localhost"], None)?;
        assert_eq!(plain.status.code(), Some(0));
        assert_eq!(
            std::str::from_utf8(&plain.stderr)?,
            "note: the host of alice@localhost does not run personal eventing; showing stored nodes only\n"
        );
        assert_eq!(
            std::str::from_utf8(&plain.stdout)?,
            "ACCESS  ITEMS  SIZE  NODE\nopen    1      10B   n\n"
        );
        let output = ctl(
            directory,
            &["node", "list", "alice@localhost", "--json"],
            None,
        )?;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout)?["configured"],
            json!(false)
        );
        Ok(())
    })
}

#[test]
fn node_delete_passes_every_name_on_unchanged() -> TestResult {
    let nodes = FakeNodes::deleting(Ok(NodeDeleted::Done));
    with_nodes(&nodes, |directory| {
        let longest = "n".repeat(255);
        for node in [
            "http://jabber.org/protocol/tune",
            "a/../b//",
            "..",
            "a#b?c&d=e",
            "100% %2F %zz+",
            " ",
            "-x",
            "--unknown",
            "caf\u{e9}",
            HOSTILE_NODE,
            &longest,
        ] {
            let args = ["node", "delete", "Alice@localhost", node, "--yes"];
            let plain = ctl(directory, &args, None)?;
            assert_eq!(plain.status.code(), Some(0), "{node:?}");
            assert!(plain.stdout.is_empty());
            assert!(plain.stderr.is_empty());
            assert_eq!(nodes.deleted(), [node]);
        }

        let args = ["--json", "node", "delete", "--yes", "alice@localhost"];
        let output = ctl(directory, &[&args[..], &["--", "--yes"]].concat(), None)?;
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, b"{\"ok\":true}\n");
        assert_eq!(nodes.deleted(), ["--yes"]);
        Ok(())
    })
}

#[test]
fn node_delete_requires_confirmation_without_yes() -> TestResult {
    let nodes = FakeNodes::deleting(Ok(NodeDeleted::Done));
    with_nodes(&nodes, |directory| {
        let output = ctl(
            directory,
            &["node", "delete", "alice@localhost", HOSTILE_NODE],
            None,
        )?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"deletion requires a terminal confirmation or --yes\n"
        );
        Ok(())
    })?;
    assert!(nodes.deleted().is_empty());
    Ok(())
}

#[test]
fn node_delete_refuses_a_name_that_no_node_has_locally() -> TestResult {
    let directory = tempfile::tempdir()?;
    let longest = "\u{e9}".repeat(127);
    let oversized = "\u{e9}".repeat(128);
    for (node, code) in [
        ("", "invalid_node"),
        (&oversized, "invalid_node"),
        (&longest, "connection_failed"),
    ] {
        let mut args = vec!["--socket", "missing.sock", "node", "delete"];
        args.extend(["alice@localhost", node, "--yes"]);
        let plain = ctl(directory.path(), &args, None)?;
        assert_eq!(plain.status.code(), Some(1), "{code}");
        assert!(plain.stdout.is_empty());
        if code == "invalid_node" {
            assert_eq!(plain.stderr, b"node name must contain 1 to 255 bytes\n");
        }
        args.push("--json");
        let output = ctl(directory.path(), &args, None)?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stderr)?,
            json!({"error":{"code":code}})
        );
    }
    Ok(())
}

#[test]
fn node_commands_tell_their_failures_apart_without_repeating_the_name() -> TestResult {
    let list = ["node", "list", "bob@localhost"];
    let delete = ["node", "delete", "alice@localhost", HOSTILE_NODE, "--yes"];
    let missing_account = (&delete[..], "not_found", "account not found\n");
    for (outcome, (args, code, message)) in [
        (
            Ok(NodeDeleted::Done),
            (&list[..], "not_found", "account not found\n"),
        ),
        (Ok(NodeDeleted::AccountNotFound), missing_account),
        (
            Ok(NodeDeleted::NodeNotFound),
            (&delete[..], "node_not_found", "node not found\n"),
        ),
        (
            Err(StorageErrorKind::Unavailable),
            (
                &delete[..],
                "storage_unavailable",
                "storage is unavailable\n",
            ),
        ),
        (
            Err(StorageErrorKind::CommitUnknown),
            (&delete[..], "commit_unknown", "change outcome is unknown\n"),
        ),
    ] {
        with_nodes(&FakeNodes::deleting(outcome), |directory| {
            assert_ctl_error(directory, args, code, message)
        })?;
    }
    with_admin_server(|directory| {
        for args in [&list[..], &delete[..]] {
            assert_ctl_error(
                directory,
                args,
                "nodes_inactive",
                "node administration is not available on this server\n",
            )?;
        }
        assert_ctl_error(
            directory,
            &["node", "list", "localhost"],
            "invalid_jid",
            "invalid bare JID\n",
        )
    })
}

fn assert_ctl_error(directory: &Path, args: &[&str], code: &str, message: &str) -> TestResult {
    let plain = ctl(directory, args, None)?;
    assert_eq!(plain.status.code(), Some(1), "{code}");
    assert!(plain.stdout.is_empty());
    assert_eq!(String::from_utf8_lossy(&plain.stderr), message);

    let output = ctl(directory, &[args, &["--json"]].concat(), None)?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stderr)?,
        json!({"error":{"code":code}})
    );
    Ok(())
}
