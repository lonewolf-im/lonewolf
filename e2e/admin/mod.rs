// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use compio::io::{AsyncReadExt, AsyncWriteExt};
use compio::net::UnixStream;
use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::future::join;
use lonewolf_admin::{
    RecordDeleter, S2sConnection, S2sConnections, S2sDirection, S2sTlsMode, Server,
};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramHash, ScramIterations, ScramVerifier,
};
use lonewolf_storage::account::{AccountKey, AccountReads, AccountWrites, NewAccount};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

fn with_server<F, Fut>(test: F) -> TestResult
where
    F: FnOnce(PathBuf, RedbStorage) -> Fut,
    Fut: Future<Output = TestResult>,
{
    with_s2s_server(None, test)
}

fn with_s2s_server<F, Fut>(source: Option<Arc<dyn S2sConnections>>, test: F) -> TestResult
where
    F: FnOnce(PathBuf, RedbStorage) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("private/admin.sock");
    let storage = RedbStorage::open(directory.path().join("accounts.redb"))?;
    Runtime::new()?.block_on(async {
        let server = Server::bind(
            &path,
            storage.clone(),
            Arc::new(RecordDeleter::new(storage.clone())),
            source,
            None,
            None,
        )?;
        let (stop, stopped) = oneshot::channel();
        let client = async {
            let result = test(path.clone(), storage).await;
            let _ = stop.send(());
            result
        };
        let (server_result, test_result) = compio::time::timeout(
            Duration::from_secs(60),
            join(
                server.run(async { stopped.await.map_err(io::Error::other) }),
                client,
            ),
        )
        .await?;
        server_result?;
        test_result?;
        assert!(!path.exists());
        Ok(())
    })
}

struct Reply {
    status: u16,
    headers: String,
    body: Value,
}

async fn raw(path: &Path, request: String) -> Result<Reply, Box<dyn Error>> {
    let mut stream = UnixStream::connect(path).await?;
    stream.write_all(request).await.0?;
    read_reply(stream).await
}

async fn read_reply(mut stream: UnixStream) -> Result<Reply, Box<dyn Error>> {
    let compio::BufResult(result, bytes) = stream.read_to_end(Vec::new()).await;
    result?;
    let response = std::str::from_utf8(&bytes)?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .ok_or("missing HTTP headers")?;
    let status = headers
        .split_whitespace()
        .nth(1)
        .ok_or("missing status")?
        .parse()?;
    let body = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(body)?
    };
    Ok(Reply {
        status,
        headers: headers.to_owned(),
        body,
    })
}

async fn request(
    path: &Path,
    method: &str,
    target: &str,
    body: Option<Value>,
) -> Result<Reply, Box<dyn Error>> {
    let body = body.map(|body| body.to_string()).unwrap_or_default();
    raw(path, format!("{method} {target} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len())).await
}

fn key(text: &str) -> Result<AccountKey, Box<dyn Error>> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(text, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn seed(storage: &RedbStorage, text: &str) -> TestResult {
    let verifier = ScramVerifier::derive(
        ScramHash::Sha256,
        "initial silver river valley",
        [1; 16],
        ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?,
    )?;
    let mut transaction = storage.begin_write().await?;
    transaction
        .create_account(NewAccount {
            key: key(text)?,
            credentials: ScramCredentials::new(verifier),
        })
        .await?;
    transaction.commit().await?;
    Ok(())
}

async fn scram(
    storage: &RedbStorage,
    key: &AccountKey,
    hash: ScramHash,
) -> Result<Option<ScramVerifier>, Box<dyn Error>> {
    Ok(storage.begin_read().await?.scram(key, hash).await?)
}

async fn account_exists(storage: &RedbStorage, key: &AccountKey) -> Result<bool, Box<dyn Error>> {
    Ok(storage.begin_read().await?.account(key).await?.is_some())
}

async fn delete(storage: &RedbStorage, key: &AccountKey) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction.delete_account(key).await?;
    transaction.commit().await?;
    Ok(())
}

async fn assert_password(storage: &RedbStorage, password: &str) -> TestResult {
    for hash in [ScramHash::Sha1, ScramHash::Sha256, ScramHash::Sha512] {
        let verifier = scram(storage, &key("alice@example.org")?, hash)
            .await?
            .ok_or("missing credentials")?;
        let (salt, iterations) = match &verifier {
            ScramVerifier::Sha1(v) => (*v.salt(), v.iterations()),
            ScramVerifier::Sha256(v) => (*v.salt(), v.iterations()),
            ScramVerifier::Sha512(v) => (*v.salt(), v.iterations()),
        };
        let expected = ScramVerifier::derive(
            hash,
            password,
            salt,
            ScramIterations::new(iterations.get())?,
        )?;
        match (verifier, expected) {
            (ScramVerifier::Sha1(actual), ScramVerifier::Sha1(expected)) => {
                assert_eq!(actual.stored_key(), expected.stored_key());
                assert_eq!(actual.server_key(), expected.server_key());
            }
            (ScramVerifier::Sha256(actual), ScramVerifier::Sha256(expected)) => {
                assert_eq!(actual.stored_key(), expected.stored_key());
                assert_eq!(actual.server_key(), expected.server_key());
            }
            (ScramVerifier::Sha512(actual), ScramVerifier::Sha512(expected)) => {
                assert_eq!(actual.stored_key(), expected.stored_key());
                assert_eq!(actual.server_key(), expected.server_key());
            }
            _ => return Err("unexpected verifier".into()),
        }
    }
    Ok(())
}

#[test]
fn account_lifecycle_uses_canonical_jids_and_never_returns_credentials() -> TestResult {
    with_server(|path, accounts| async move {
        let input = json!({"jid":"Alice@EXAMPLE.ORG", "password":"first copper lantern meadow"});
        let reply = request(&path, "POST", "/v1/accounts", Some(input.clone())).await?;
        assert_eq!(reply.status, 201);
        assert_eq!(reply.body, json!({"jid":"alice@example.org"}));
        assert!(reply.headers.contains("cache-control: no-store"));
        assert_password(&accounts, "first copper lantern meadow").await?;

        assert_eq!(
            request(&path, "POST", "/v1/accounts", Some(input))
                .await?
                .status,
            409
        );
        let reply = request(&path, "GET", "/v1/accounts/ALICE%40example.org", None).await?;
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, json!({"jid":"alice@example.org"}));

        let reply = request(
            &path,
            "PUT",
            "/v1/accounts/alice%40example.org/password",
            Some(json!({"password":"violet cedar cloud orchard"})),
        )
        .await?;
        assert_eq!(reply.status, 204);
        assert_eq!(reply.body, Value::Null);
        assert_password(&accounts, "violet cedar cloud orchard").await?;

        assert_eq!(
            request(&path, "DELETE", "/v1/accounts/alice%40example.org", None)
                .await?
                .status,
            204
        );
        assert_eq!(
            request(&path, "GET", "/v1/accounts/alice%40example.org", None)
                .await?
                .status,
            404
        );
        assert_eq!(
            request(&path, "DELETE", "/v1/accounts/alice%40example.org", None)
                .await?
                .status,
            404
        );
        for hash in [ScramHash::Sha1, ScramHash::Sha256, ScramHash::Sha512] {
            assert!(
                scram(&accounts, &key("alice@example.org")?, hash)
                    .await?
                    .is_none()
            );
        }
        Ok(())
    })
}

#[test]
fn ipv6_account_identities_reject_zones_without_aliasing_the_pure_address() -> TestResult {
    with_server(|path, accounts| async move {
        let reply = request(
            &path,
            "POST",
            "/v1/accounts",
            Some(json!({"jid":"ALICE@[FE80::1]", "password":"initial silver river valley"})),
        )
        .await?;
        assert_eq!(reply.status, 201);
        assert_eq!(reply.body, json!({"jid":"alice@[fe80::1]"}));
        let pure = key("alice@[fe80::1]")?;
        let before = scram(&accounts, &pure, ScramHash::Sha256).await?;
        for zone in ["eth0", "25eth0"] {
            let reply = request(
                &path,
                "POST",
                "/v1/accounts",
                Some(json!({"jid":format!("alice@[fe80::1%{zone}]"), "password":"violet cedar cloud orchard"})),
            )
            .await?;
            assert_eq!(reply.status, 400);
            let target = format!("/v1/accounts/alice%40%5Bfe80%3A%3A1%25{zone}%5D");
            assert_eq!(request(&path, "GET", &target, None).await?.status, 400);
            assert_eq!(request(&path, "DELETE", &target, None).await?.status, 400);
            assert_eq!(
                request(
                    &path,
                    "PUT",
                    &format!("{target}/password"),
                    Some(json!({"password":"violet cedar cloud orchard"}))
                )
                .await?
                .status,
                400
            );
        }
        match (scram(&accounts, &pure, ScramHash::Sha256).await?, before) {
            (Some(ScramVerifier::Sha256(actual)), Some(ScramVerifier::Sha256(expected))) => {
                assert_eq!(actual.salt(), expected.salt());
                assert_eq!(actual.iterations(), expected.iterations());
                assert_eq!(actual.stored_key(), expected.stored_key());
                assert_eq!(actual.server_key(), expected.server_key());
            }
            _ => return Err("missing SHA-256 credentials".into()),
        }
        let reply = request(&path, "GET", "/v1/accounts", None).await?;
        assert_eq!(
            reply.body,
            json!({"accounts":[{"jid":"alice@[fe80::1]"}],"next_cursor":null})
        );
        Ok(())
    })
}

#[test]
fn pagination_handles_empty_exact_and_partial_pages_and_deleted_cursors() -> TestResult {
    with_server(|path, accounts| async move {
        let reply = request(&path, "GET", "/v1/accounts", None).await?;
        assert_eq!(reply.body, json!({"accounts":[],"next_cursor":null}));
        for jid in [
            "charlie@example.org",
            "alice@example.org",
            "bob@example.org",
        ] {
            seed(&accounts, jid).await?;
        }
        let reply = request(&path, "GET", "/v1/accounts?limit=2", None).await?;
        assert_eq!(
            reply.body,
            json!({"accounts":[{"jid":"alice@example.org"},{"jid":"bob@example.org"}],"next_cursor":"bob@example.org"})
        );
        delete(&accounts, &key("bob@example.org")?).await?;
        let reply = request(
            &path,
            "GET",
            "/v1/accounts?limit=2&after=bob%40example.org",
            None,
        )
        .await?;
        assert_eq!(
            reply.body,
            json!({"accounts":[{"jid":"charlie@example.org"}],"next_cursor":null})
        );
        let reply = request(&path, "GET", "/v1/accounts?limit=2", None).await?;
        assert_eq!(
            reply.body["accounts"]
                .as_array()
                .ok_or("missing accounts")?
                .len(),
            2
        );
        assert_eq!(reply.body["next_cursor"], Value::Null);
        Ok(())
    })
}

#[test]
fn rejects_invalid_routes_keys_queries_and_json() -> TestResult {
    with_server(|path, _| async move {
        for target in [
            "/v1/accounts?limit=0",
            "/v1/accounts?limit=101",
            "/v1/accounts?limit=no",
            "/v1/accounts?limit=1&limit=2",
            "/v1/accounts?unknown=1",
            "/v1/accounts?after=a%40example.org&after=b%40example.org",
            "/v1/accounts?after=%GG",
            "/v1/accounts?after=%FF",
            "/v1/accounts?after=example.org",
            "/v1/accounts/a%40example.org%2Fresource",
            "/v1/accounts/a%40example.org?limit=1",
            "/v1/accounts/bad%",
            "/v1/accounts/bad%GG%40example.org",
            "/v1/accounts/%FF%40example.org",
        ] {
            assert_eq!(
                request(&path, "GET", target, None).await?.status,
                400,
                "{target}"
            );
        }
        for input in [
            json!({"jid":"example.org","password":"valid"}),
            json!({"jid":"a@example.org/resource","password":"valid"}),
            json!({"jid":"a@example.org","password":""}),
            json!({"jid":"a@example.org","password":"valid","extra":true}),
            json!({"jid":"a@example.org"}),
        ] {
            assert_eq!(
                request(&path, "POST", "/v1/accounts", Some(input))
                    .await?
                    .status,
                400
            );
        }
        assert_eq!(
            raw(
                &path,
                "POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}"
                    .into()
            )
            .await?
            .status,
            415
        );
        assert_eq!(raw(&path, "POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 1\r\n\r\n{".into()).await?.status, 400);
        Ok(())
    })
}

#[test]
fn s2s_listing_over_the_socket_answers_json_and_rejects_other_methods() -> TestResult {
    struct Source(S2sConnection);

    impl S2sConnections for Source {
        fn connections(
            &self,
            after: Option<u64>,
            remote_domain: Option<&str>,
            _: NonZeroUsize,
        ) -> Vec<S2sConnection> {
            if after.is_none_or(|after| self.0.connection_id > after)
                && remote_domain.is_none_or(|domain| domain == &*self.0.remote_domain)
            {
                vec![self.0.clone()]
            } else {
                Vec::new()
            }
        }
    }

    let source = Arc::new(Source(S2sConnection {
        connection_id: 17,
        direction: S2sDirection::Outbound,
        bidirectional: true,
        local_domain: Arc::from("example.com"),
        remote_domain: Arc::from("example.org"),
        remote_address: Some("203.0.113.7:5269".parse()?),
        tls_mode: S2sTlsMode::StartTls,
        tls_version: "TLSv1.3",
        cipher_suite: "TLS13_AES_256_GCM_SHA384",
        established_at: UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        uptime: Duration::from_secs(12),
        certificate_expires_at: UNIX_EPOCH + Duration::from_secs(1_800_000_000),
        bytes_received: 1234,
        bytes_sent: 4321,
    }));
    let target = "/v1/s2s/connections";
    with_s2s_server(Some(source), |path, _| async move {
        let reply = request(&path, "GET", target, None).await?;
        assert_eq!(reply.status, 200);
        assert!(reply.headers.contains("content-type: application/json"));
        assert!(reply.headers.contains("cache-control: no-store"));
        assert_eq!(
            reply.body,
            json!({
                "connections": [{
                    "connection_id": 17, "direction": "outbound", "bidirectional": true,
                    "local_domain": "example.com", "remote_domain": "example.org",
                    "remote_address": "203.0.113.7:5269", "tls_mode": "starttls",
                    "tls_version": "TLSv1.3", "cipher_suite": "TLS13_AES_256_GCM_SHA384",
                    "established_at": "2023-11-14T22:13:20Z", "uptime_secs": 12,
                    "certificate_expires_at": "2027-01-15T08:00:00Z",
                    "bytes_received": 1234, "bytes_sent": 4321
                }],
                "next_cursor": null
            })
        );

        let reply = request(&path, "POST", target, None).await?;
        assert_eq!(reply.status, 405);
        assert_eq!(reply.body, json!({"error":{"code":"method_not_allowed"}}));
        assert!(reply.headers.lines().any(|line| line == "allow: GET"));
        Ok(())
    })?;
    with_server(|path, _| async move {
        let reply = request(&path, "GET", target, None).await?;
        assert_eq!(reply.status, 404);
        assert_eq!(reply.body, json!({"error":{"code":"s2s_inactive"}}));
        Ok(())
    })
}

#[test]
fn s2s_listing_validates_parameters_before_reporting_inactive_federation() -> TestResult {
    with_server(|path, _| async move {
        for (query, status, code) in [
            ("", 404, "s2s_inactive"),
            (
                "?after=18446744073709551615&limit=100&remote_domain=EXAMPLE.org",
                404,
                "s2s_inactive",
            ),
            ("?limit=1&limit=2", 400, "invalid_request"),
            ("?after=18446744073709551616", 400, "invalid_request"),
            ("?remote_domain=%zz", 400, "invalid_request"),
            ("?remote_domain=user%40example.org", 400, "invalid_domain"),
        ] {
            let target = format!("/v1/s2s/connections{query}");
            let reply = request(&path, "GET", &target, None).await?;
            assert_eq!(reply.status, status, "{target}");
            assert_eq!(reply.body, json!({"error":{"code":code}}), "{target}");
        }
        Ok(())
    })
}

#[test]
fn s2s_listing_rejects_non_get_methods_even_when_federation_is_inactive() -> TestResult {
    with_server(|path, _| async move {
        let target = "/v1/s2s/connections";
        let post = request(&path, "POST", target, None).await?;
        assert_eq!(post.status, 405);
        assert_eq!(post.body, json!({"error":{"code":"method_not_allowed"}}));
        let head = request(&path, "HEAD", target, None).await?;
        assert_eq!(head.status, 405);
        assert_eq!(head.body, Value::Null);
        Ok(())
    })
}

#[test]
fn route_fallbacks_return_json_and_advertise_allowed_methods() -> TestResult {
    with_server(|path, _| async move {
        for target in [
            "/unknown",
            "/v1/accounts/",
            "/v1/accounts/a@example.org/resource",
            "/v1/accounts/a@example.org/password/",
        ] {
            let reply = request(&path, "GET", target, None).await?;
            assert_eq!(reply.status, 404, "{target}");
            assert_eq!(reply.body, json!({"error":{"code":"not_found"}}));
            assert!(reply.headers.contains("content-type: application/json"));
            assert!(reply.headers.contains("cache-control: no-store"));
        }
        for (target, expected) in [
            ("/v1/accounts", &["GET", "HEAD", "POST"][..]),
            ("/v1/accounts/a@example.org", &["DELETE", "GET", "HEAD"][..]),
            ("/v1/accounts/a@example.org/password", &["PUT"][..]),
        ] {
            let reply = request(&path, "PATCH", target, None).await?;
            assert_eq!(reply.status, 405, "{target}");
            assert_eq!(reply.body, json!({"error":{"code":"method_not_allowed"}}));
            assert!(reply.headers.contains("content-type: application/json"));
            assert!(reply.headers.contains("cache-control: no-store"));
            let mut allowed: Vec<_> = reply
                .headers
                .lines()
                .find_map(|line| line.strip_prefix("allow: "))
                .ok_or("missing Allow header")?
                .split(',')
                .map(str::trim)
                .collect();
            allowed.sort_unstable();
            assert_eq!(allowed, expected);
        }
        Ok(())
    })
}

#[test]
fn head_routes_match_get_status_and_headers_without_a_body() -> TestResult {
    with_server(|path, accounts| async move {
        seed(&accounts, "alice@example.org").await?;
        for target in [
            "/v1/accounts?limit=1",
            "/v1/accounts/alice%40example.org",
            "/v1/accounts/missing%40example.org",
            "/v1/accounts/bad%",
        ] {
            let get = request(&path, "GET", target, None).await?;
            let head = request(&path, "HEAD", target, None).await?;
            assert_eq!(head.status, get.status, "{target}");
            assert_eq!(head.body, Value::Null);
            assert!(head.headers.contains("content-type: application/json"));
            assert!(head.headers.contains("cache-control: no-store"));
            let content_length = get
                .headers
                .lines()
                .find(|line| line.starts_with("content-length: "))
                .ok_or("missing Content-Length header")?;
            assert!(head.headers.lines().any(|line| line == content_length));
        }
        Ok(())
    })
}

#[test]
fn account_paths_decode_once_and_preserve_plus_signs() -> TestResult {
    with_server(|path, accounts| async move {
        for (jid, encoded) in [
            ("alice+tag@example.org", "alice+tag%40example.org"),
            ("percent%name@example.org", "percent%25name%40example.org"),
            ("literal%2f@example.org", "literal%252f%40example.org"),
            ("alice@bücher.example", "alice%40b%C3%BCcher.example"),
        ] {
            seed(&accounts, jid).await?;
            let reply = request(&path, "GET", &format!("/v1/accounts/{encoded}"), None).await?;
            assert_eq!(reply.status, 200, "{encoded}");
            assert_eq!(reply.body, json!({"jid":jid}));
        }
        Ok(())
    })
}

#[test]
fn mutations_reject_query_parameters_before_changing_accounts() -> TestResult {
    with_server(|path, accounts| async move {
        let reply = request(
            &path,
            "POST",
            "/v1/accounts?limit=1",
            Some(json!({"jid":"alice@example.org","password":"valid"})),
        )
        .await?;
        assert_eq!(reply.status, 400);
        let key = key("alice@example.org")?;
        assert!(!account_exists(&accounts, &key).await?);

        seed(&accounts, "alice@example.org").await?;
        let Some(ScramVerifier::Sha256(before)) = scram(&accounts, &key, ScramHash::Sha256).await?
        else {
            return Err("missing credentials".into());
        };
        let reply = request(
            &path,
            "PUT",
            "/v1/accounts/alice%40example.org/password?limit=1",
            Some(json!({"password":"changed"})),
        )
        .await?;
        assert_eq!(reply.status, 400);
        let Some(ScramVerifier::Sha256(after)) = scram(&accounts, &key, ScramHash::Sha256).await?
        else {
            return Err("missing credentials".into());
        };
        assert_eq!(after.salt(), before.salt());
        assert_eq!(after.iterations(), before.iterations());
        assert_eq!(after.stored_key(), before.stored_key());
        assert_eq!(after.server_key(), before.server_key());

        let reply = request(
            &path,
            "DELETE",
            "/v1/accounts/alice%40example.org?limit=1",
            None,
        )
        .await?;
        assert_eq!(reply.status, 400);
        assert!(account_exists(&accounts, &key).await?);
        Ok(())
    })
}

#[test]
fn limits_fixed_length_and_chunked_request_bodies() -> TestResult {
    with_server(|path, _| async move {
        let oversized = "x".repeat(17 * 1024);
        assert_eq!(
            request(
                &path,
                "POST",
                "/v1/accounts",
                Some(json!({"jid":"a@example.org","password":oversized}))
            )
            .await?
            .status,
            413
        );
        let reply = raw(&path, format!("POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:X}\r\n{}\r\n0\r\n\r\n", oversized.len(), oversized)).await?;
        assert_eq!(reply.status, 413);
        Ok(())
    })
}

#[test]
fn slow_client_does_not_block_other_connections() -> TestResult {
    with_server(|path, _| async move {
        let mut slow = UnixStream::connect(&path).await?;
        slow.write_all("POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\nContent-Type: application/json\r\n\r\n{").await.0?;
        let reply = compio::time::timeout(
            Duration::from_secs(2),
            request(&path, "GET", "/v1/accounts", None),
        )
        .await??;
        assert_eq!(reply.status, 200);
        drop(slow);
        Ok(())
    })
}

#[test]
fn shutdown_drains_an_accepted_request_and_removes_the_socket() -> TestResult {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("accounts.redb"))?;
    let path = directory.path().join("private/admin.sock");
    Runtime::new()?.block_on(async {
        let server = Server::bind(
            &path,
            storage.clone(),
            Arc::new(RecordDeleter::new(storage.clone())),
            None,
            None,
            None,
        )?;
        let (stop, stopped) = oneshot::channel();
        let client = async {
            let body = r#"{"jid":"alice@example.org","password":"ocean copper lantern meadow"}"#;
            let mut stream = UnixStream::connect(&path).await?;
            stream.write_all(format!("POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{{", body.len())).await.0?;
            assert_eq!(request(&path, "GET", "/v1/accounts", None).await?.status, 200);
            stop.send(()).map_err(|_| "server stopped early")?;
            stream.write_all(body[1..].to_owned()).await.0?;
            assert_eq!(read_reply(stream).await?.status, 201);
            TestResult::Ok(())
        };
        let (server_result, client_result) = compio::time::timeout(Duration::from_secs(30), join(
            server.run(async { stopped.await.map_err(io::Error::other) }), client,
        )).await?;
        server_result?;
        client_result?;
        assert!(!path.exists());
        assert!(account_exists(&storage, &key("alice@example.org")?).await?);
        Ok(())
    })
}

#[test]
fn weak_creation_and_replacement_preserve_account_state() -> TestResult {
    with_server(|path, accounts| async move {
        let alice = key("alice@example.org")?;
        for password in [
            "a",
            "password",
            "aaaaaaaaaaaaaaaaaaaaaaaa",
            "abababababababababababab",
        ] {
            let reply = request(
                &path,
                "POST",
                "/v1/accounts",
                Some(json!({"jid":"alice@example.org", "password":password})),
            )
            .await?;
            assert_eq!(reply.status, 400);
            assert!(reply.body == json!({"error":{"code":"weak_password"}}));
            assert!(!account_exists(&accounts, &alice).await?);
        }
        let reply = request(
            &path,
            "POST",
            "/v1/accounts",
            Some(json!({"jid":"alice@example.org", "password":"ocean copper lantern meadow"})),
        )
        .await?;
        assert_eq!(reply.status, 201);
        for hash in [ScramHash::Sha1, ScramHash::Sha256, ScramHash::Sha512] {
            let before = scram(&accounts, &alice, hash)
                .await?
                .ok_or("missing verifier")?;
            let reply = request(
                &path,
                "PUT",
                "/v1/accounts/alice%40example.org/password",
                Some(json!({"password":"a"})),
            )
            .await?;
            assert_eq!(reply.status, 400);
            assert!(reply.body == json!({"error":{"code":"weak_password"}}));
            let after = scram(&accounts, &alice, hash)
                .await?
                .ok_or("missing verifier")?;
            match (before, after) {
                (ScramVerifier::Sha1(before), ScramVerifier::Sha1(after)) => {
                    assert_eq!(before.salt(), after.salt());
                    assert_eq!(before.stored_key(), after.stored_key());
                    assert_eq!(before.server_key(), after.server_key());
                }
                (ScramVerifier::Sha256(before), ScramVerifier::Sha256(after)) => {
                    assert_eq!(before.salt(), after.salt());
                    assert_eq!(before.stored_key(), after.stored_key());
                    assert_eq!(before.server_key(), after.server_key());
                }
                (ScramVerifier::Sha512(before), ScramVerifier::Sha512(after)) => {
                    assert_eq!(before.salt(), after.salt());
                    assert_eq!(before.stored_key(), after.stored_key());
                    assert_eq!(before.server_key(), after.server_key());
                }
                _ => return Err("verifier hash changed".into()),
            }
        }
        assert_password(&accounts, "ocean copper lantern meadow").await?;
        for password in ["\u{ad}", "\u{7}"] {
            let reply = request(
                &path,
                "PUT",
                "/v1/accounts/alice%40example.org/password",
                Some(json!({"password":password})),
            )
            .await?;
            assert_eq!(reply.status, 400);
            assert!(reply.body == json!({"error":{"code":"invalid_password"}}));
        }
        let reply = request(
            &path,
            "PUT",
            "/v1/accounts/alice%40example.org/password",
            Some(json!({"password":"violet cedar cloud orchard"})),
        )
        .await?;
        assert_eq!(reply.status, 204);
        assert_password(&accounts, "violet cedar cloud orchard").await?;
        Ok(())
    })
}
