// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use async_lock::Mutex;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, FromRequestParts, MatchedPath, Path, Request, State};
use axum::http::header::{ALLOW, CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, request::Parts};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, put};
use futures_channel::oneshot;
use http_body_util::BodyExt;
use lonewolf_auth::scram::{
    ProvisioningError, SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramError, ScramIterations,
};
use lonewolf_storage::account::{
    AccountError, AccountKey, AccountReads, AccountWrites, NewAccount,
};
use lonewolf_storage::{Storage, StorageError, StorageErrorKind, WriteTransaction};

use crate::deleter::{AccountDeleter, DeleterError};
use crate::nodes::{self, EventingNodes, NodeDeleted, NodesError, node_name, nodes_inactive};
use crate::rooms::{
    self, ConferenceRooms, MAX_DESTROY_REASON_BYTES, RoomDestroyed, RoomsError, rooms_inactive,
};
use crate::s2s::{self, S2sConnections};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_util::blocking::BlockingExecutor;
use lonewolf_xmpp::jid::{Jid, JidError, JidRef, MAX_PART_LEN};
use lonewolf_xmpp::stanza::is_xml_text;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

const MAX_BODY: usize = 16 * 1024;
const LIFECYCLE_SHARDS: usize = 64;
const S2S_CONNECTIONS_PATH: &str = "/v1/s2s/connections";
const ROOMS_PATH: &str = "/v1/rooms";
const ROOM_PATH: &str = "/v1/rooms/{jid}";
const NODES_PATH: &str = "/v1/accounts/{jid}/nodes";
const NODE_PATH: &str = "/v1/accounts/{jid}/nodes/{node}";
pub(crate) const MAX_PAGE: usize = 100;
pub(crate) const DEFAULT_PAGE: usize = 50;

pub(crate) fn router<S: Storage>(
    storage: S,
    deleter: Arc<dyn AccountDeleter>,
    s2s: Option<Arc<dyn S2sConnections>>,
    rooms: Option<Arc<dyn ConferenceRooms>>,
    nodes: Option<Arc<dyn EventingNodes>>,
) -> Router {
    Router::new()
        .route(
            "/v1/accounts",
            get(list_accounts::<S>).post(create_account::<S>),
        )
        .route(
            "/v1/accounts/{jid}",
            get(get_account::<S>).delete(delete_account::<S>),
        )
        .route("/v1/accounts/{jid}/password", put(change_password::<S>))
        .route(
            S2S_CONNECTIONS_PATH,
            get(list_s2s_connections::<S>).head(method_not_allowed),
        )
        .route(ROOMS_PATH, get(list_rooms::<S>).head(method_not_allowed))
        .route(ROOM_PATH, delete(destroy_room::<S>))
        .route(NODES_PATH, get(list_nodes::<S>).head(method_not_allowed))
        .route(NODE_PATH, delete(delete_node::<S>))
        .fallback(|| async { ApiError::not_found() })
        .method_not_allowed_fallback(method_not_allowed)
        .layer(middleware::from_fn(log_request))
        .with_state(Arc::new(Api::new(storage, deleter, s2s, rooms, nodes)))
}

async fn method_not_allowed(route: Option<MatchedPath>) -> Response {
    let mut response =
        ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed").into_response();
    if matches!(
        route.as_ref().map(MatchedPath::as_str),
        Some(S2S_CONNECTIONS_PATH | ROOMS_PATH | NODES_PATH)
    ) {
        response
            .headers_mut()
            .insert(ALLOW, HeaderValue::from_static("GET"));
    }
    response
}

async fn log_request(route: Option<MatchedPath>, request: Request, next: Next) -> Response {
    let route = route.as_ref().map(MatchedPath::as_str);
    let command = admin_command(request.method(), route);
    let started = Instant::now();
    let response = next.run(request).await;
    if let Some(command) = command {
        tracing::info!(
            command,
            status = response.status().as_u16(),
            latency_ms = started.elapsed().as_millis(),
            "admin command handled"
        );
    } else {
        // Concrete paths and queries can contain account identities or secrets.
        tracing::debug!(
            route = route.unwrap_or("unmatched"),
            status = response.status().as_u16(),
            latency_ms = started.elapsed().as_millis(),
            "admin request completed"
        );
    }
    response
}

fn admin_command(method: &Method, route: Option<&str>) -> Option<&'static str> {
    match (method.as_str(), route) {
        ("GET", Some("/v1/accounts")) => Some("account_list"),
        ("POST", Some("/v1/accounts")) => Some("account_create"),
        ("GET", Some("/v1/accounts/{jid}")) => Some("account_get"),
        ("DELETE", Some("/v1/accounts/{jid}")) => Some("account_delete"),
        ("PUT", Some("/v1/accounts/{jid}/password")) => Some("account_password"),
        ("GET", Some(S2S_CONNECTIONS_PATH)) => Some("s2s_connection_list"),
        ("GET", Some(ROOMS_PATH)) => Some("room_list"),
        ("DELETE", Some(ROOM_PATH)) => Some("room_destroy"),
        ("GET", Some(NODES_PATH)) => Some("node_list"),
        ("DELETE", Some(NODE_PATH)) => Some("node_delete"),
        _ => None,
    }
}

async fn list_accounts<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    uri: Uri,
) -> Result<Response, ApiError> {
    api.list(uri.query()).await
}

async fn list_s2s_connections<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    uri: Uri,
) -> Result<Response, ApiError> {
    s2s::list(api.s2s.as_deref(), uri.query())
}

async fn list_rooms<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    uri: Uri,
) -> Result<Response, ApiError> {
    rooms::list(api.rooms.as_deref(), uri.query()).await
}

async fn destroy_room<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    RoomPath { domain, room }: RoomPath,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let rooms = api.rooms.as_deref().ok_or_else(rooms_inactive)?;
    let body = read_body(body).await?;
    let reason = if body.is_empty() {
        None
    } else {
        require_json(&headers)?;
        serde_json::from_slice::<DestroyRoom>(&body)
            .map_err(|_| ApiError::bad_request())?
            .reason
            .filter(|reason| !reason.is_empty())
    };
    if reason
        .as_deref()
        .is_some_and(|reason| reason.len() > MAX_DESTROY_REASON_BYTES || !is_xml_text(reason))
    {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "invalid_reason"));
    }
    match rooms.destroy(&domain, &room, reason.as_deref()).await? {
        RoomDestroyed::Done => Ok(empty()),
        RoomDestroyed::Pending => Ok(response(StatusCode::ACCEPTED, Bytes::new())),
        RoomDestroyed::NotFound => Err(ApiError::new(StatusCode::NOT_FOUND, "room_not_found")),
    }
}

async fn list_nodes<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    NodesPath(account): NodesPath,
    uri: Uri,
) -> Result<Response, ApiError> {
    nodes::list(api.nodes.as_deref(), &account, uri.query()).await
}

async fn delete_node<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    NodePath { account, node }: NodePath,
) -> Result<Response, ApiError> {
    let nodes = api.nodes.as_deref().ok_or_else(nodes_inactive)?;
    let outcome = nodes
        .delete(&account, &node)
        .await
        .map_err(|error| ApiError::from_nodes(error, &account))?;
    match outcome {
        NodeDeleted::Done => Ok(empty()),
        NodeDeleted::AccountNotFound => Err(ApiError::not_found()),
        NodeDeleted::NodeNotFound => Err(ApiError::new(StatusCode::NOT_FOUND, "node_not_found")),
    }
}

async fn create_account<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    SensitiveJson(input): SensitiveJson<CreateAccount>,
) -> Result<Response, ApiError> {
    api.create(account_key(&input.jid)?, input.password).await
}

async fn get_account<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    AccountPath(key): AccountPath,
) -> Result<Response, ApiError> {
    let account = api
        .storage
        .begin_read()
        .await?
        .account(&key)
        .await?
        .ok_or_else(ApiError::not_found)?;
    json(
        StatusCode::OK,
        &AccountView {
            jid: account.key.as_str(),
        },
    )
}

async fn delete_account<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    AccountPath(key): AccountPath,
) -> Result<Response, ApiError> {
    api.delete(key).await
}

async fn change_password<S: Storage>(
    State(api): State<Arc<Api<S>>>,
    AccountPath(key): AccountPath,
    SensitiveJson(input): SensitiveJson<ChangePassword>,
) -> Result<Response, ApiError> {
    let credentials = api.credentials(input.password).await?;
    let mut write = api.storage.begin_write().await?;
    write.replace_credentials(&key, credentials).await?;
    write.commit().await?;
    Ok(empty())
}

struct AccountPath(AccountKey);

impl<S: Send + Sync> FromRequestParts<S> for AccountPath {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        stored_account_key(&path_jid(parts, state).await?).map(Self)
    }
}

struct RoomPath {
    domain: Box<str>,
    room: Box<str>,
}

impl<S: Send + Sync> FromRequestParts<S> for RoomPath {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let (domain, room) = room_address(&path_jid(parts, state).await?)?;
        Ok(Self { domain, room })
    }
}

/// Leaves the query to the handler.
struct NodesPath(AccountKey);

impl<S: Send + Sync> FromRequestParts<S> for NodesPath {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let jid: String = path_parameters(parts, state).await?;
        stored_account_key(&jid).map(Self)
    }
}

struct NodePath {
    account: AccountKey,
    node: String,
}

impl<S: Send + Sync> FromRequestParts<S> for NodePath {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        refuse_query(parts)?;
        let (jid, node): (String, String) = path_parameters(parts, state).await?;
        Ok(Self {
            account: stored_account_key(&jid)?,
            node: node_name(node)?,
        })
    }
}

async fn path_jid<S: Send + Sync>(parts: &mut Parts, state: &S) -> Result<String, ApiError> {
    refuse_query(parts)?;
    path_parameters(parts, state).await
}

fn refuse_query(parts: &Parts) -> Result<(), ApiError> {
    match parts.uri.query() {
        Some(_) => Err(ApiError::bad_request()),
        None => Ok(()),
    }
}

async fn path_parameters<T, S>(parts: &mut Parts, state: &S) -> Result<T, ApiError>
where
    T: serde::de::DeserializeOwned + Send,
    S: Send + Sync,
{
    validate_percent_encoding(parts.uri.path())?;
    let Path(parameters) = Path::<T>::from_request_parts(parts, state)
        .await
        .map_err(|_| ApiError::bad_request())?;
    Ok(parameters)
}

struct SensitiveJson<T>(T);

impl<S, T> FromRequest<S> for SensitiveJson<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned,
{
    type Rejection = ApiError;

    async fn from_request(request: Request, _: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = request.into_parts();
        if parts.uri.query().is_some() {
            return Err(ApiError::bad_request());
        }
        read_json(&parts.headers, body).await.map(Self)
    }
}

struct Api<S> {
    storage: S,
    deleter: Arc<dyn AccountDeleter>,
    s2s: Option<Arc<dyn S2sConnections>>,
    rooms: Option<Arc<dyn ConferenceRooms>>,
    nodes: Option<Arc<dyn EventingNodes>>,
    passwords: BlockingExecutor,
    /// New sessions must wait until account deletion retires the old sessions.
    lifecycle: [Mutex<()>; LIFECYCLE_SHARDS],
    hash_state: RandomState,
}

impl<S: Storage> Api<S> {
    fn new(
        storage: S,
        deleter: Arc<dyn AccountDeleter>,
        s2s: Option<Arc<dyn S2sConnections>>,
        rooms: Option<Arc<dyn ConferenceRooms>>,
        nodes: Option<Arc<dyn EventingNodes>>,
    ) -> Self {
        Self {
            storage,
            deleter,
            s2s,
            rooms,
            nodes,
            passwords: BlockingExecutor::new(const { NonZeroUsize::new(2).unwrap() }),
            lifecycle: [const { Mutex::new(()) }; LIFECYCLE_SHARDS],
            hash_state: RandomState::new(),
        }
    }

    fn lifecycle(&self, key: &AccountKey) -> &Mutex<()> {
        &self.lifecycle[(self.hash_state.hash_one(key) as usize) % LIFECYCLE_SHARDS]
    }

    async fn create(&self, key: AccountKey, password: Password) -> Result<Response, ApiError> {
        let response = json(StatusCode::CREATED, &AccountView { jid: key.as_str() })?;
        let _lifecycle = self.lifecycle(&key).lock().await;
        let credentials = self.credentials(password).await?;
        let mut write = self.storage.begin_write().await?;
        write
            .create_account(NewAccount { key, credentials })
            .await?;
        write.commit().await?;
        Ok(response)
    }

    async fn delete(self: &Arc<Self>, key: AccountKey) -> Result<Response, ApiError> {
        let existed = self
            .run_to_completion(key, |api, key| async move {
                let _lifecycle = api.lifecycle(&key).lock().await;
                Ok(api.deleter.delete(&key).await?)
            })
            .await?;
        if existed {
            Ok(empty())
        } else {
            Err(ApiError::not_found())
        }
    }

    /// Deletion must outlive HTTP cancellation to deliver notifications and retire sessions.
    async fn run_to_completion<T, Fut>(
        self: &Arc<Self>,
        key: AccountKey,
        operation: impl FnOnce(Arc<Self>, AccountKey) -> Fut + 'static,
    ) -> Result<T, ApiError>
    where
        Fut: Future<Output = Result<T, ApiError>> + 'static,
        T: 'static,
    {
        let (done, completed) = oneshot::channel();
        let api = Arc::clone(self);
        compio::runtime::spawn(async move {
            let result = operation(api, key).await;
            let _ = done.send(result);
        })
        .detach();
        completed
            .await
            .unwrap_or_else(|_| Err(ApiError::internal()))
    }

    async fn list(&self, query: Option<&str>) -> Result<Response, ApiError> {
        let (after, limit) = list_parameters(query, |after| stored_account_key(&after))?;
        let lookahead = NonZeroUsize::MIN.saturating_add(limit);
        let mut page = self
            .storage
            .begin_read()
            .await?
            .accounts_after(after.as_ref(), lookahead)
            .await?;
        let has_more = page.len() > limit;
        page.truncate(limit);
        let mut bytes = Vec::with_capacity(1024);
        bytes.extend_from_slice(b"{\"accounts\":[");
        for (index, account) in page.iter().enumerate() {
            if index > 0 {
                bytes.push(b',');
            }
            serde_json::to_writer(
                &mut bytes,
                &AccountView {
                    jid: account.key.as_str(),
                },
            )
            .map_err(|_| ApiError::internal())?;
        }
        bytes.extend_from_slice(b"],\"next_cursor\":");
        let cursor = page
            .last()
            .filter(|_| has_more)
            .map(|account| account.key.as_str());
        serde_json::to_writer(&mut bytes, &cursor).map_err(|_| ApiError::internal())?;
        bytes.push(b'}');
        Ok(response(StatusCode::OK, bytes.into()))
    }

    async fn credentials(&self, password: Password) -> Result<ScramCredentials, ApiError> {
        self.passwords
            .run(move || {
                let iterations = ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?;
                ScramCredentials::provision(&password.0, iterations)
            })
            .await
            .map_err(|error| match error {
                ProvisioningError::WeakPassword => {
                    ApiError::new(StatusCode::BAD_REQUEST, "weak_password")
                }
                ProvisioningError::Scram(ScramError::InvalidPassword) => {
                    ApiError::new(StatusCode::BAD_REQUEST, "invalid_password")
                }
                _ => {
                    tracing::error!("admin password derivation failed");
                    ApiError::internal()
                }
            })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateAccount {
    jid: String,
    password: Password,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangePassword {
    password: Password,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DestroyRoom {
    reason: Option<String>,
}

#[derive(Deserialize)]
#[serde(transparent)]
struct Password(String);

impl Drop for Password {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

#[derive(Serialize)]
struct AccountView<'a> {
    jid: &'a str,
}

async fn read_json<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    body: Body,
) -> Result<T, ApiError> {
    require_json(headers)?;
    serde_json::from_slice(&read_body(body).await?).map_err(|_| ApiError::bad_request())
}

fn require_json(headers: &HeaderMap) -> Result<(), ApiError> {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json")
    {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        ));
    }
    Ok(())
}

async fn read_body(mut body: Body) -> Result<Zeroizing<Vec<u8>>, ApiError> {
    let mut bytes = Zeroizing::new(Vec::new());
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| ApiError::bad_request())?;
        if let Ok(data) = frame.into_data() {
            if data.len() > MAX_BODY - bytes.len() {
                return Err(ApiError::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "body_too_large",
                ));
            }
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes)
}

pub(crate) fn account_key(text: &str) -> Result<AccountKey, ApiError> {
    parse_jid(text, Jid::parse_in, |jid| AccountKey::try_from(jid).ok())
}

/// Accepts an account as it is stored, so that the operator can delete one whose username is no longer valid.
fn stored_account_key(text: &str) -> Result<AccountKey, ApiError> {
    parse_jid(text, Jid::parse_stored_in, |jid| {
        AccountKey::try_from(jid).ok()
    })
}

/// Returns the domainpart and localpart of a bare room address, prepared or as stored.
fn room_address(text: &str) -> Result<(Box<str>, Box<str>), ApiError> {
    parse_jid(text, Jid::parse_stored_in, |jid| {
        match (jid.localpart(), jid.resourcepart()) {
            (Some(room), None) => Some((jid.domainpart().into(), room.into())),
            _ => None,
        }
    })
}

fn parse_jid<T>(
    text: &str,
    parse: impl FnOnce(&str, &mut Arena) -> Result<Jid, JidError>,
    accept: impl FnOnce(JidRef<'_>) -> Option<T>,
) -> Result<T, ApiError> {
    let invalid = || ApiError::new(StatusCode::BAD_REQUEST, "invalid_jid");
    if text.len() > MAX_PART_LEN * 2 + 1 {
        return Err(invalid());
    }
    let mut arena = Arena::try_new(ArenaConfig::default()).map_err(|_| ApiError::internal())?;
    let jid = parse(text, &mut arena).map_err(|error| match error {
        JidError::AllocationFailed(_) => ApiError::internal(),
        _ => invalid(),
    })?;
    let jid = jid.resolve(&arena).map_err(|_| ApiError::internal())?;
    accept(jid).ok_or_else(invalid)
}

// The percent decoder preserves malformed escapes instead of rejecting them.
fn validate_percent_encoding(value: &str) -> Result<(), ApiError> {
    for (i, byte) in value.bytes().enumerate() {
        if byte == b'%'
            && !value
                .as_bytes()
                .get(i + 1..i + 3)
                .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
        {
            return Err(ApiError::bad_request());
        }
    }
    Ok(())
}

pub(crate) fn decode(value: &str) -> Result<Cow<'_, str>, ApiError> {
    validate_percent_encoding(value)?;
    percent_decode_str(value)
        .decode_utf8()
        .map_err(|_| ApiError::bad_request())
}

/// Reads the parameters of a list that has no filter. `cursor` checks the decoded value of `after`.
pub(crate) fn list_parameters<'a, T>(
    query: Option<&'a str>,
    cursor: impl Fn(Cow<'a, str>) -> Result<T, ApiError>,
) -> Result<(Option<T>, usize), ApiError> {
    let mut after = None;
    let mut limit = None;
    if let Some(query) = query {
        for parameter in query.split('&') {
            let (name, value) = parameter
                .split_once('=')
                .ok_or_else(ApiError::bad_request)?;
            match name {
                "after" if after.is_none() => after = Some(cursor(decode(value)?)?),
                "limit" if limit.is_none() => {
                    let value = value
                        .parse::<usize>()
                        .map_err(|_| ApiError::bad_request())?;
                    if !(1..=MAX_PAGE).contains(&value) {
                        return Err(ApiError::bad_request());
                    }
                    limit = Some(value);
                }
                _ => return Err(ApiError::bad_request()),
            }
        }
    }
    Ok((after, limit.unwrap_or(DEFAULT_PAGE)))
}

pub(crate) fn json(status: StatusCode, value: &impl Serialize) -> Result<Response, ApiError> {
    serde_json::to_vec(value)
        .map(|bytes| response(status, bytes.into()))
        .map_err(|_| ApiError::internal())
}

pub(crate) fn response(status: StatusCode, body: Bytes) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn empty() -> Response {
    response(StatusCode::NO_CONTENT, Bytes::new())
}

pub(crate) struct ApiError {
    status: StatusCode,
    code: &'static str,
}

impl ApiError {
    pub(crate) fn new(status: StatusCode, code: &'static str) -> Self {
        Self { status, code }
    }
    pub(crate) fn bad_request() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request")
    }
    pub(crate) fn not_found() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found")
    }
    pub(crate) fn internal() -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
    }
}

impl ApiError {
    fn storage(kind: StorageErrorKind) -> Self {
        match kind {
            StorageErrorKind::Unavailable => {
                Self::new(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
            }
            StorageErrorKind::CommitUnknown => {
                Self::new(StatusCode::INTERNAL_SERVER_ERROR, "commit_unknown")
            }
            _ => Self::internal(),
        }
    }

    /// Logs the failure, because the reply names neither the operation nor the account.
    pub(crate) fn from_nodes(error: NodesError, account: &AccountKey) -> Self {
        match error {
            NodesError::Storage { error, operation } => {
                tracing::error!(
                    kind = ?error.kind(),
                    operation,
                    account_jid = ?account.as_str(),
                    "node storage operation failed"
                );
                Self::storage(error.kind())
            }
            NodesError::Other(error) => {
                tracing::error!(
                    error = %error,
                    account_jid = ?account.as_str(),
                    "node request failed"
                );
                Self::internal()
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        response(
            self.status,
            format!("{{\"error\":{{\"code\":\"{}\"}}}}", self.code).into(),
        )
    }
}

impl From<AccountError> for ApiError {
    fn from(error: AccountError) -> Self {
        match error {
            AccountError::AlreadyExists => Self::new(StatusCode::CONFLICT, "account_exists"),
            AccountError::NotFound => Self::not_found(),
            AccountError::UnsupportedIterations => {
                tracing::error!("admin generated unsupported SCRAM iterations");
                Self::internal()
            }
            AccountError::Storage(error) => {
                tracing::error!(kind = ?error.kind(), "admin storage operation failed");
                Self::storage(error.kind())
            }
        }
    }
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        Self::from(AccountError::Storage(error))
    }
}

impl From<DeleterError> for ApiError {
    fn from(error: DeleterError) -> Self {
        match error {
            DeleterError::Storage(error) => Self::from(error),
            DeleterError::Other(error) => {
                tracing::error!(error = %error, "account deletion failed");
                Self::internal()
            }
        }
    }
}

impl From<RoomsError> for ApiError {
    fn from(error: RoomsError) -> Self {
        match error {
            RoomsError::Storage(error) => Self::from(error),
            RoomsError::Other(error) => {
                tracing::error!(error = %error, "room request failed");
                Self::internal()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ops::Bound;
    use std::pin::{Pin, pin};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use async_lock::{Mutex, MutexGuardArc};
    use compio::time::timeout;
    use hyper::service::Service as _;
    use hyper_util::service::TowerToHyperService;
    use lonewolf_auth::scram::{ScramHash, ScramVerifier};
    use lonewolf_auth::server::ScramDecoy;
    use lonewolf_storage::ReadTransaction;
    use lonewolf_storage::account::Account;
    use lonewolf_storage::archive::{
        ArchiveAppend, ArchiveError, ArchiveId, ArchiveOrder, ArchivePage, ArchiveRange,
        ArchiveReads, ArchiveTrim, ArchiveUsage, ArchiveWrites, NewArchiveEntry,
        StoredArchiveEntry, TrimLimits,
    };
    use lonewolf_storage::blocking::{
        BlockChange, BlockDelta, BlockError, BlockingReads, BlockingWrites,
    };
    use lonewolf_storage::muc::{
        MucRoomError, MucRoomReads, MucRoomWrites, StoredMucAffiliation, StoredMucRoom,
    };
    use lonewolf_storage::offline::{
        OfflineError, OfflinePage, OfflineReads, OfflineSequence, OfflineWrites, StoredMessage,
    };
    use lonewolf_storage::private::{
        PrivateXmlChange, PrivateXmlEntry, PrivateXmlError, PrivateXmlQuota, PrivateXmlReads,
        PrivateXmlWrites, StoredPrivateXml,
    };
    use lonewolf_storage::pubsub::{
        NewPubsubItem, PubsubError, PubsubItemIdPage, PubsubItemPage, PubsubPageLimits, PubsubPut,
        PubsubQuota, PubsubReads, PubsubUsage, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
    };
    use lonewolf_storage::roster::{self, RosterJid, RosterReads, RosterWrites};
    use lonewolf_storage::vcard::{StoredVCard, VCardError, VCardQuota, VCardReads, VCardWrites};
    use lonewolf_xmpp::jid::JidRef;
    use parking_lot::{Mutex as PlMutex, MutexGuard as PlMutexGuard};
    use serde_json::{Value, json};

    use super::*;
    use crate::deleter::{DeleterError, RecordDeleter};
    use crate::nodes::tests::{self as node_tests, FakeNodes};
    use crate::rooms::tests::{Failure, FakeRooms};

    type TestError = Box<dyn std::error::Error + Send + Sync>;
    type TestResult = Result<(), TestError>;

    #[test]
    fn s2s_listing_has_a_stable_admin_command_name() {
        assert_eq!(
            admin_command(&Method::GET, Some("/v1/s2s/connections")),
            Some("s2s_connection_list")
        );
    }

    #[test]
    fn admin_commands_name_route_templates_and_ignore_concrete_paths() {
        for (method, route, command) in [
            (Method::GET, "/v1/accounts", "account_list"),
            (Method::POST, "/v1/accounts", "account_create"),
            (Method::GET, "/v1/accounts/{jid}", "account_get"),
            (Method::DELETE, "/v1/accounts/{jid}", "account_delete"),
            (
                Method::PUT,
                "/v1/accounts/{jid}/password",
                "account_password",
            ),
            (Method::GET, "/v1/rooms", "room_list"),
            (Method::DELETE, "/v1/rooms/{jid}", "room_destroy"),
            (Method::GET, "/v1/accounts/{jid}/nodes", "node_list"),
            (
                Method::DELETE,
                "/v1/accounts/{jid}/nodes/{node}",
                "node_delete",
            ),
        ] {
            assert_eq!(admin_command(&method, Some(route)), Some(command));
        }
        for route in [
            "/v1/accounts/private-account%40example.org",
            "/v1/accounts?token=private-token",
            "/v1/rooms/coven%40conference.example.org",
            "/v1/rooms?domain=conference.example.org",
            "/v1/accounts/alice%40example.org/nodes",
        ] {
            assert_eq!(admin_command(&Method::GET, Some(route)), None);
        }
        assert_eq!(
            admin_command(&Method::PATCH, Some("/v1/accounts/{jid}")),
            None
        );
        assert_eq!(admin_command(&Method::GET, None), None);
        assert_eq!(
            admin_command(
                &Method::DELETE,
                Some("/v1/rooms/coven%40conference.example.org")
            ),
            None
        );
    }

    /// Read snapshots exclude staged writes until the single writer commits.
    #[derive(Clone)]
    struct MemoryStorage {
        inner: Arc<MemoryInner>,
    }

    struct MemoryInner {
        state: PlMutex<MemoryState>,
        writer: Arc<Mutex<()>>,
        decoy: ScramDecoy,
        write_admissions: AtomicUsize,
    }

    #[derive(Default)]
    struct MemoryState {
        accounts: BTreeSet<AccountKey>,
        listing_failure: Option<StorageErrorKind>,
        last_listing: Option<(Option<AccountKey>, NonZeroUsize)>,
    }

    struct MemoryTransaction {
        storage: MemoryStorage,
        accounts: BTreeSet<AccountKey>,
        _writer: Option<MutexGuardArc<()>>,
    }

    impl MemoryStorage {
        fn new(keys: impl IntoIterator<Item = AccountKey>) -> Self {
            Self {
                inner: Arc::new(MemoryInner {
                    state: PlMutex::new(MemoryState {
                        accounts: keys.into_iter().collect(),
                        ..MemoryState::default()
                    }),
                    writer: Arc::new(Mutex::new(())),
                    decoy: ScramDecoy::from_secret([0; 32]),
                    write_admissions: AtomicUsize::new(0),
                }),
            }
        }

        fn state(&self) -> PlMutexGuard<'_, MemoryState> {
            self.inner.state.lock()
        }

        fn fail_listing(&self, kind: StorageErrorKind) {
            self.state().listing_failure = Some(kind);
        }

        fn last_listing(&self) -> Option<(Option<AccountKey>, NonZeroUsize)> {
            self.state().last_listing.take()
        }

        fn transaction(&self, writer: Option<MutexGuardArc<()>>) -> MemoryTransaction {
            MemoryTransaction {
                storage: self.clone(),
                accounts: self.state().accounts.clone(),
                _writer: writer,
            }
        }
    }

    impl Storage for MemoryStorage {
        type Read = MemoryTransaction;
        type Write = MemoryTransaction;

        async fn begin_read(&self) -> Result<MemoryTransaction, StorageError> {
            Ok(self.transaction(None))
        }

        async fn begin_write(&self) -> Result<MemoryTransaction, StorageError> {
            self.inner.write_admissions.fetch_add(1, Ordering::SeqCst);
            let writer = Arc::clone(&self.inner.writer).lock_arc().await;
            Ok(self.transaction(Some(writer)))
        }

        fn scram_decoy(&self) -> &ScramDecoy {
            &self.inner.decoy
        }
    }

    impl ReadTransaction for MemoryTransaction {}

    impl WriteTransaction for MemoryTransaction {
        async fn commit_observed(
            self,
            mut observer: impl lonewolf_storage::CommitObserver,
        ) -> Result<(), StorageError> {
            observer.before_commit();
            self.storage.state().accounts = self.accounts;
            observer.after_commit(true);
            Ok(())
        }
    }

    impl AccountReads for MemoryTransaction {
        async fn account(&self, key: &AccountKey) -> Result<Option<Account>, AccountError> {
            Ok(self
                .accounts
                .contains(key)
                .then(|| Account { key: key.clone() }))
        }

        async fn scram(
            &self,
            _: &AccountKey,
            _: ScramHash,
        ) -> Result<Option<ScramVerifier>, AccountError> {
            Ok(None)
        }

        async fn accounts_after(
            &self,
            after: Option<&AccountKey>,
            limit: NonZeroUsize,
        ) -> Result<Vec<Account>, AccountError> {
            let mut state = self.storage.state();
            state.last_listing = Some((after.cloned(), limit));
            if let Some(kind) = state.listing_failure {
                return Err(StorageError::with_source(
                    kind,
                    std::io::Error::other("secret backend details"),
                )
                .into());
            }
            Ok(self
                .accounts
                .range((
                    after.map_or(Bound::Unbounded, Bound::Excluded),
                    Bound::Unbounded,
                ))
                .take(limit.get())
                .map(|key| Account { key: key.clone() })
                .collect())
        }
    }

    impl AccountWrites for MemoryTransaction {
        async fn create_account(&mut self, account: NewAccount) -> Result<(), AccountError> {
            self.accounts
                .insert(account.key)
                .then_some(())
                .ok_or(AccountError::AlreadyExists)
        }

        async fn delete_account(&mut self, key: &AccountKey) -> Result<(), AccountError> {
            self.accounts
                .remove(key)
                .then_some(())
                .ok_or(AccountError::NotFound)
        }

        async fn replace_credentials(
            &mut self,
            key: &AccountKey,
            _: ScramCredentials,
        ) -> Result<(), AccountError> {
            self.accounts
                .contains(key)
                .then_some(())
                .ok_or(AccountError::NotFound)
        }
    }

    impl RosterReads for MemoryTransaction {
        async fn roster(
            &self,
            _: &AccountKey,
            _quota: lonewolf_storage::roster::RosterQuota,
        ) -> Result<roster::RosterSnapshot, roster::RosterError> {
            unreachable!()
        }

        async fn roster_item(
            &self,
            _: &AccountKey,
            _: &roster::RosterJid,
            _quota: lonewolf_storage::roster::RosterQuota,
        ) -> Result<Option<roster::RosterItem>, roster::RosterError> {
            unreachable!()
        }

        async fn pending_requests(
            &self,
            _: &AccountKey,
        ) -> Result<Vec<roster::PendingSubscription>, roster::RosterError> {
            unreachable!()
        }

        async fn pending_page(
            &self,
            _: &AccountKey,
            _: Option<&roster::RosterJid>,
            _: NonZeroUsize,
            _: roster::PendingPage,
        ) -> Result<roster::PendingPage, roster::RosterError> {
            unreachable!()
        }

        async fn pending_request(
            &self,
            _: &AccountKey,
            _: &roster::RosterJid,
        ) -> Result<Option<roster::PendingSubscription>, roster::RosterError> {
            unreachable!()
        }

        async fn approved_contact(
            &self,
            _: &AccountKey,
            _: &roster::RosterJid,
            _: roster::RosterQuota,
        ) -> Result<Option<roster::ApprovedContact>, roster::RosterError> {
            unreachable!()
        }
        async fn roster_version(
            &self,
            _: &AccountKey,
        ) -> Result<lonewolf_storage::roster::RosterVersion, lonewolf_storage::roster::RosterError>
        {
            unreachable!()
        }
        async fn roster_subscription(
            &self,
            _: &AccountKey,
            _: &lonewolf_storage::roster::RosterJid,
        ) -> Result<
            Option<lonewolf_storage::roster::RosterSubscription>,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
        async fn next_roster_subscription(
            &self,
            _: &AccountKey,
            _: Option<&lonewolf_storage::roster::RosterJid>,
        ) -> Result<
            Option<(
                lonewolf_storage::roster::RosterJid,
                lonewolf_storage::roster::RosterSubscription,
            )>,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
        async fn next_pending_sender(
            &self,
            _: &AccountKey,
            _: Option<&lonewolf_storage::roster::RosterJid>,
        ) -> Result<
            Option<lonewolf_storage::roster::RosterJid>,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
        async fn pending_request_exists(
            &self,
            _: &AccountKey,
            _: &lonewolf_storage::roster::RosterJid,
        ) -> Result<bool, lonewolf_storage::roster::RosterError> {
            unreachable!()
        }
    }

    impl RosterWrites for MemoryTransaction {
        type Snapshot = Self;
        async fn put_roster_item(
            &mut self,
            _: &AccountKey,
            _: &roster::RosterItem,
            _: lonewolf_storage::roster::RosterQuota,
        ) -> Result<roster::RosterVersion, roster::RosterError> {
            unreachable!()
        }
        async fn remove_roster_item(
            &mut self,
            _: &AccountKey,
            _: &roster::RosterJid,
        ) -> Result<Option<roster::RosterMutation<roster::RosterItem>>, roster::RosterError>
        {
            unreachable!()
        }
        async fn put_pending_request(
            &mut self,
            _: &AccountKey,
            _: roster::PendingSubscription,
            _: std::num::NonZeroUsize,
        ) -> Result<(), roster::RosterError> {
            unreachable!()
        }
        async fn remove_pending_request(
            &mut self,
            _: &AccountKey,
            _: &roster::RosterJid,
        ) -> Result<bool, roster::RosterError> {
            unreachable!()
        }
        async fn clear_roster(&mut self, _: &AccountKey) -> Result<(), roster::RosterError> {
            unreachable!()
        }
        async fn set_roster_subscription(
            &mut self,
            _: &Self::Snapshot,
            _: &AccountKey,
            _: &lonewolf_storage::roster::RosterJid,
            _: lonewolf_storage::roster::RosterSubscription,
        ) -> Result<
            Option<lonewolf_storage::roster::RosterVersion>,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
        async fn transition_roster_subscription(
            &mut self,
            _: &AccountKey,
            _: &lonewolf_storage::roster::RosterJid,
            _: lonewolf_storage::roster::RosterSubscription,
            _: lonewolf_storage::roster::RosterSubscription,
        ) -> Result<
            Option<lonewolf_storage::roster::RosterVersion>,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
        async fn remove_roster_subscription(
            &mut self,
            _: &AccountKey,
            _: &lonewolf_storage::roster::RosterJid,
        ) -> Result<
            Option<
                lonewolf_storage::roster::RosterMutation<
                    lonewolf_storage::roster::RosterSubscription,
                >,
            >,
            lonewolf_storage::roster::RosterError,
        > {
            unreachable!()
        }
    }

    impl VCardReads for MemoryTransaction {
        async fn vcard(&self, _: &AccountKey) -> Result<Option<StoredVCard>, VCardError> {
            unreachable!()
        }
    }

    impl VCardWrites for MemoryTransaction {
        async fn replace_vcard(
            &mut self,
            _: &AccountKey,
            _: &str,
            _: VCardQuota,
        ) -> Result<(), VCardError> {
            unreachable!()
        }

        async fn delete_vcard(&mut self, _: &AccountKey) -> Result<(), VCardError> {
            unreachable!()
        }
    }

    impl MucRoomReads for MemoryTransaction {
        async fn muc_rooms_after(
            &self,
            _: &str,
            _: Option<&str>,
            _: NonZeroUsize,
        ) -> Result<Vec<StoredMucRoom>, MucRoomError> {
            unreachable!()
        }

        async fn muc_affiliations_after(
            &self,
            _: &str,
            _: &str,
            _: Option<&str>,
            _: NonZeroUsize,
        ) -> Result<Vec<StoredMucAffiliation>, MucRoomError> {
            unreachable!()
        }
    }

    impl MucRoomWrites for MemoryTransaction {
        async fn put_muc_room(&mut self, _: &str, _: &str, _: &[u8]) -> Result<(), MucRoomError> {
            unreachable!()
        }

        async fn delete_muc_room(&mut self, _: &str, _: &str) -> Result<bool, MucRoomError> {
            unreachable!()
        }

        async fn put_muc_affiliation(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
            _: &[u8],
        ) -> Result<(), MucRoomError> {
            unreachable!()
        }

        async fn delete_muc_affiliation(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<bool, MucRoomError> {
            unreachable!()
        }
    }

    impl PrivateXmlReads for MemoryTransaction {
        async fn private_xml(
            &self,
            _: &AccountKey,
            _: &str,
            _: &str,
        ) -> Result<Option<StoredPrivateXml>, PrivateXmlError> {
            unreachable!()
        }

        async fn private_xml_entries(
            &self,
            _: &AccountKey,
        ) -> Result<Vec<PrivateXmlEntry>, PrivateXmlError> {
            unreachable!()
        }
    }

    impl PrivateXmlWrites for MemoryTransaction {
        async fn update_private_xml(
            &mut self,
            _: &AccountKey,
            _: &[PrivateXmlChange<'_>],
            _: PrivateXmlQuota,
        ) -> Result<(), PrivateXmlError> {
            unreachable!()
        }

        async fn clear_private_xml(&mut self, _: &AccountKey) -> Result<(), PrivateXmlError> {
            unreachable!()
        }
    }

    impl ArchiveReads for MemoryTransaction {
        async fn archive_entry(
            &self,
            _: &str,
            _: ArchiveId,
        ) -> Result<Option<StoredArchiveEntry>, ArchiveError> {
            unreachable!()
        }

        async fn archive_page(
            &self,
            _: &str,
            _: ArchiveRange<'_>,
            _: ArchiveOrder,
            _: NonZeroUsize,
            _: NonZeroUsize,
            _: ArchivePage,
        ) -> Result<ArchivePage, ArchiveError> {
            unreachable!()
        }

        async fn archive_bounds(
            &self,
            _: &str,
            _: u64,
        ) -> Result<Option<(ArchiveId, ArchiveId)>, ArchiveError> {
            unreachable!()
        }

        async fn archive_usage(&self, _: &str) -> Result<Option<ArchiveUsage>, ArchiveError> {
            unreachable!()
        }

        async fn archives_after(
            &self,
            _: Option<&str>,
            _: NonZeroUsize,
        ) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError> {
            unreachable!()
        }

        async fn archive_guard_exists(&self, _: &str) -> Result<bool, ArchiveError> {
            unreachable!()
        }
    }

    impl ArchiveWrites for MemoryTransaction {
        async fn append_archive_entry(
            &mut self,
            _: &NewArchiveEntry,
        ) -> Result<ArchiveAppend, ArchiveError> {
            unreachable!()
        }

        async fn trim_archive(
            &mut self,
            _: &str,
            _: u64,
            _: TrimLimits,
        ) -> Result<ArchiveTrim, ArchiveError> {
            unreachable!()
        }

        async fn clear_archive(&mut self, _: &str) -> Result<u64, ArchiveError> {
            unreachable!()
        }
    }

    impl PubsubReads for MemoryTransaction {
        async fn pubsub_node(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<StoredPubsubNode>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_nodes_after(
            &self,
            _: &str,
            _: Option<&str>,
            _: NonZeroUsize,
        ) -> Result<Vec<StoredPubsubNode>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_item(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Option<StoredPubsubItem>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_last_item(
            &self,
            _: &str,
            _: &str,
        ) -> Result<Option<StoredPubsubItem>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_items_before(
            &self,
            _: &str,
            _: &str,
            _: Option<u64>,
            _: PubsubPageLimits,
        ) -> Result<PubsubItemPage, PubsubError> {
            unreachable!()
        }

        async fn pubsub_item_ids_before(
            &self,
            _: &str,
            _: &str,
            _: Option<u64>,
            _: NonZeroUsize,
            _: NonZeroUsize,
        ) -> Result<PubsubItemIdPage, PubsubError> {
            unreachable!()
        }

        async fn pubsub_subscription(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Option<Vec<u8>>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_subscriptions_after(
            &self,
            _: &str,
            _: &str,
            _: Option<&str>,
            _: NonZeroUsize,
        ) -> Result<Vec<(String, Vec<u8>)>, PubsubError> {
            unreachable!()
        }

        async fn pubsub_usage(&self, _: &str) -> Result<PubsubUsage, PubsubError> {
            unreachable!()
        }
    }

    impl PubsubWrites for MemoryTransaction {
        async fn create_pubsub_node(
            &mut self,
            _: &str,
            _: &str,
            _: &[u8],
            _: PubsubQuota,
        ) -> Result<(), PubsubError> {
            unreachable!()
        }

        async fn update_pubsub_node(
            &mut self,
            _: &str,
            _: &str,
            _: &[u8],
            _: NonZeroUsize,
            _: PubsubQuota,
        ) -> Result<Vec<String>, PubsubError> {
            unreachable!()
        }

        async fn put_pubsub_item(
            &mut self,
            _: &str,
            _: &str,
            _: NewPubsubItem<'_>,
            _: NonZeroUsize,
            _: PubsubQuota,
        ) -> Result<PubsubPut, PubsubError> {
            unreachable!()
        }

        async fn remove_pubsub_item(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<bool, PubsubError> {
            unreachable!()
        }

        async fn purge_pubsub_node(&mut self, _: &str, _: &str) -> Result<u32, PubsubError> {
            unreachable!()
        }

        async fn delete_pubsub_node(&mut self, _: &str, _: &str) -> Result<bool, PubsubError> {
            unreachable!()
        }

        async fn put_pubsub_subscription(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
            _: &[u8],
            _: PubsubQuota,
        ) -> Result<bool, PubsubError> {
            unreachable!()
        }

        async fn remove_pubsub_subscription(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<bool, PubsubError> {
            unreachable!()
        }

        async fn clear_pubsub_subscriber(&mut self, _: &str) -> Result<(), PubsubError> {
            unreachable!()
        }

        async fn clear_pubsub_service(&mut self, _: &str) -> Result<(), PubsubError> {
            unreachable!()
        }
    }

    impl BlockingReads for MemoryTransaction {
        async fn blocklist(&self, _: &AccountKey) -> Result<Vec<RosterJid>, BlockError> {
            unreachable!()
        }

        async fn is_blocked(&self, _: &AccountKey, _: JidRef<'_>) -> Result<bool, BlockError> {
            unreachable!()
        }
    }

    impl BlockingWrites for MemoryTransaction {
        async fn change_blocklist(
            &mut self,
            _: &AccountKey,
            _: BlockChange<'_>,
        ) -> Result<BlockDelta, BlockError> {
            unreachable!()
        }

        async fn delete_blocklist(&mut self, _: &AccountKey) -> Result<(), StorageError> {
            unreachable!()
        }
    }

    impl OfflineReads for MemoryTransaction {
        async fn offline_messages(
            &self,
            _: &AccountKey,
        ) -> Result<Vec<StoredMessage>, OfflineError> {
            unreachable!()
        }

        async fn last_offline_sequence(
            &self,
            _: &AccountKey,
        ) -> Result<Option<OfflineSequence>, OfflineError> {
            unreachable!()
        }

        async fn offline_page(
            &self,
            _: &AccountKey,
            _: Option<OfflineSequence>,
            _: OfflineSequence,
            _: NonZeroUsize,
            _: OfflinePage,
        ) -> Result<OfflinePage, OfflineError> {
            unreachable!()
        }

        async fn offline_count(&self, _: &AccountKey) -> Result<usize, OfflineError> {
            unreachable!()
        }
    }

    impl OfflineWrites for MemoryTransaction {
        async fn push_offline_message(
            &mut self,
            _: &AccountKey,
            _: u64,
            _: &[u8],
        ) -> Result<OfflineSequence, OfflineError> {
            unreachable!()
        }

        async fn remove_offline_messages_through(
            &mut self,
            _: &AccountKey,
            _: OfflineSequence,
        ) -> Result<usize, OfflineError> {
            unreachable!()
        }

        async fn remove_offline_message(
            &mut self,
            _: &AccountKey,
            _: OfflineSequence,
        ) -> Result<bool, OfflineError> {
            unreachable!()
        }

        async fn clear_offline_messages(&mut self, _: &AccountKey) -> Result<(), OfflineError> {
            unreachable!()
        }
    }

    struct GatedDeleter {
        storage: MemoryStorage,
        started: PlMutex<Option<oneshot::Sender<()>>>,
        release: PlMutex<Option<oneshot::Receiver<()>>>,
        failures: AtomicUsize,
        failure_kind: Option<StorageErrorKind>,
        calls: AtomicUsize,
    }

    impl GatedDeleter {
        fn new(
            storage: MemoryStorage,
            started: Option<oneshot::Sender<()>>,
            release: Option<oneshot::Receiver<()>>,
            failures: usize,
            failure_kind: Option<StorageErrorKind>,
        ) -> Arc<Self> {
            Arc::new(Self {
                storage,
                started: PlMutex::new(started),
                release: PlMutex::new(release),
                failures: AtomicUsize::new(failures),
                failure_kind,
                calls: AtomicUsize::new(0),
            })
        }

        fn counting(storage: MemoryStorage) -> Arc<Self> {
            Self::new(storage, None, None, 0, None)
        }

        fn failing_once(storage: MemoryStorage) -> Arc<Self> {
            Self::new(storage, None, None, 1, None)
        }

        fn failing_once_with(storage: MemoryStorage, kind: StorageErrorKind) -> Arc<Self> {
            Self::new(storage, None, None, 1, Some(kind))
        }

        fn gated(
            storage: MemoryStorage,
        ) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (started, deletion_started) = oneshot::channel();
            let (release, released) = oneshot::channel();
            (
                Self::new(storage, Some(started), Some(released), 0, None),
                deletion_started,
                release,
            )
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl AccountDeleter for GatedDeleter {
        fn delete<'a>(
            &'a self,
            account: &'a AccountKey,
        ) -> Pin<Box<dyn Future<Output = Result<bool, DeleterError>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let started = self.started.lock().take();
            let release = self.release.lock().take();
            let fails = self
                .failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            Box::pin(async move {
                if let Some(started) = started {
                    let _ = started.send(());
                }
                if let Some(release) = release {
                    let _ = release.await;
                }
                if fails {
                    return Err(match self.failure_kind {
                        Some(kind) => DeleterError::Storage(StorageError::new(kind)),
                        None => DeleterError::Other("deletion failed".into()),
                    });
                }
                let mut transaction = self.storage.begin_write().await?;
                let existed = match transaction.delete_account(account).await {
                    Ok(()) => true,
                    Err(AccountError::NotFound) => false,
                    Err(error) => return Err(error.into()),
                };
                transaction.commit().await?;
                Ok(existed)
            })
        }
    }

    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    fn user_keys(count: usize) -> Result<Vec<AccountKey>, &'static str> {
        (0..count)
            .map(|index| account_key(&format!("user{index:05}@example.org")))
            .collect::<Result<_, _>>()
            .map_err(|error| error.code)
    }

    async fn list_body(api: &Api<MemoryStorage>, query: &str) -> Result<Value, TestError> {
        let response = api.list(Some(query)).await.map_err(|error| error.code)?;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await?.to_bytes();
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn stored(storage: &MemoryStorage, key: &AccountKey) -> Result<bool, TestError> {
        Ok(storage.begin_read().await?.account(key).await?.is_some())
    }

    async fn expect_error(
        result: Result<Response, ApiError>,
        status: StatusCode,
        code: &str,
    ) -> TestResult {
        let response = match result {
            Err(error) => error.into_response(),
            Ok(_) => return Err("request should fail".into()),
        };
        assert_eq!(response.status(), status);
        let bytes = response.into_body().collect().await?.to_bytes();
        assert_eq!(
            &bytes[..],
            format!("{{\"error\":{{\"code\":\"{code}\"}}}}").as_bytes()
        );
        Ok(())
    }

    #[test]
    fn deletion_answers_no_content_and_removes_the_record() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([key.clone()]);
            let deleter = GatedDeleter::counting(storage.clone());
            let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));

            let response = api.delete(key.clone()).await.map_err(|error| error.code)?;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(!stored(&storage, &key).await?);
            assert_eq!(deleter.calls(), 1);
            Ok(())
        })
    }

    #[test]
    fn deleting_an_absent_account_answers_not_found() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([]);
            let deleter = GatedDeleter::counting(storage.clone());
            let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));

            let result = api.delete(key.clone()).await;
            expect_error(result, StatusCode::NOT_FOUND, "not_found").await?;
            assert_eq!(deleter.calls(), 1);
            Ok(())
        })
    }

    #[test]
    fn failed_deletion_answers_internal_error_and_changes_nothing() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([key.clone()]);
            let deleter = GatedDeleter::failing_once(storage.clone());
            let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));

            let failed = api.delete(key.clone()).await;
            expect_error(failed, StatusCode::INTERNAL_SERVER_ERROR, "internal_error").await?;
            assert!(stored(&storage, &key).await?);
            assert_eq!(deleter.calls(), 1);

            let response = api.delete(key.clone()).await.map_err(|error| error.code)?;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(!stored(&storage, &key).await?);
            assert_eq!(deleter.calls(), 2);
            Ok(())
        })
    }

    #[test]
    fn abandoned_deletion_completes_and_blocks_recreation_meanwhile() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([key.clone()]);
            let (deleter, deletion_started, release) = GatedDeleter::gated(storage.clone());
            let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));
            {
                let mut delete = pin!(api.delete(key.clone()));
                assert!(poll_once(delete.as_mut()).is_pending());
            }
            deletion_started.await?;
            assert!(stored(&storage, &key).await?);

            let mut create =
                pin!(api.create(key.clone(), Password("ocean copper lantern meadow".into())));
            assert!(
                timeout(Duration::from_millis(200), create.as_mut())
                    .await
                    .is_err()
            );
            release.send(()).map_err(|_| "deletion is not waiting")?;
            let response = create.await.map_err(|error| error.code)?;
            assert_eq!(response.status(), StatusCode::CREATED);
            assert!(stored(&storage, &key).await?);
            assert_eq!(deleter.calls(), 1);
            Ok(())
        })
    }

    #[test]
    fn deleter_storage_errors_keep_their_status_codes() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            for (kind, status, code) in [
                (
                    StorageErrorKind::Unavailable,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable",
                ),
                (
                    StorageErrorKind::CommitUnknown,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "commit_unknown",
                ),
            ] {
                let key = account_key("alice@example.org").map_err(|error| error.code)?;
                let storage = MemoryStorage::new([key.clone()]);
                let deleter = GatedDeleter::failing_once_with(storage.clone(), kind);
                let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));
                let failed = api.delete(key.clone()).await;
                expect_error(failed, status, code).await?;
                assert!(stored(&storage, &key).await?);
            }
            Ok(())
        })
    }

    #[test]
    fn recreation_after_deletion_succeeds() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([key.clone()]);
            let deleter = GatedDeleter::counting(storage.clone());
            let api = Arc::new(Api::new(storage.clone(), deleter.clone(), None, None, None));

            let response = api.delete(key.clone()).await.map_err(|error| error.code)?;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert!(!stored(&storage, &key).await?);

            let response = api
                .create(key.clone(), Password("ocean copper lantern meadow".into()))
                .await
                .map_err(|error| error.code)?;
            assert_eq!(response.status(), StatusCode::CREATED);
            assert!(stored(&storage, &key).await?);
            Ok(())
        })
    }

    #[test]
    fn record_deleter_removes_the_record_and_reports_whether_it_existed() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let storage = MemoryStorage::new([key.clone()]);
            let deleter = RecordDeleter::new(storage.clone());

            assert!(deleter.delete(&key).await?);
            assert!(!stored(&storage, &key).await?);
            assert!(!deleter.delete(&key).await?);
            assert!(!stored(&storage, &key).await?);
            Ok(())
        })
    }

    #[test]
    fn listing_requests_one_extra_entry_to_report_has_more() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let keys = user_keys(3)?;
            let lookahead = const { NonZeroUsize::new(3).unwrap() };
            for (stored, cursor) in [
                (0, Value::Null),
                (1, Value::Null),
                (2, Value::Null),
                (3, Value::from("user00001@example.org")),
            ] {
                let storage = MemoryStorage::new(keys.iter().take(stored).cloned());
                let api = Api::new(
                    storage.clone(),
                    Arc::new(RecordDeleter::new(storage.clone())),
                    None,
                    None,
                    None,
                );
                let body = list_body(&api, "limit=2").await?;
                assert_eq!(
                    storage.last_listing(),
                    Some((None, lookahead)),
                    "stored {stored}"
                );
                assert_eq!(
                    body["accounts"].as_array().map(Vec::len),
                    Some(stored.min(2)),
                    "stored {stored}"
                );
                assert_eq!(body["next_cursor"], cursor, "stored {stored}");
            }

            let storage = MemoryStorage::new(keys.iter().cloned());
            let api = Api::new(
                storage.clone(),
                Arc::new(RecordDeleter::new(storage.clone())),
                None,
                None,
                None,
            );
            let body = list_body(&api, "after=user00000%40example.org&limit=2").await?;
            assert_eq!(
                storage.last_listing(),
                Some((Some(keys[0].clone()), lookahead))
            );
            assert_eq!(
                body["accounts"],
                json!([{"jid": "user00001@example.org"}, {"jid": "user00002@example.org"}])
            );
            assert_eq!(body["next_cursor"], Value::Null);
            Ok(())
        })
    }

    #[test]
    fn listing_failures_yield_the_mapped_error_without_partial_output() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let keys = user_keys(3)?;
            for (kind, status, code) in [
                (
                    StorageErrorKind::CorruptData,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                ),
                (
                    StorageErrorKind::Unavailable,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable",
                ),
            ] {
                let storage = MemoryStorage::new(keys.iter().cloned());
                storage.fail_listing(kind);
                let api = Api::new(
                    storage.clone(),
                    Arc::new(RecordDeleter::new(storage.clone())),
                    None,
                    None,
                    None,
                );
                let Err(error) = api.list(Some("limit=2")).await else {
                    return Err("listing should fail".into());
                };
                let response = error.into_response();
                assert_eq!(response.status(), status);
                let bytes = response.into_body().collect().await?.to_bytes();
                assert_eq!(
                    &bytes[..],
                    format!("{{\"error\":{{\"code\":\"{code}\"}}}}").as_bytes()
                );
            }
            Ok(())
        })
    }

    #[test]
    fn unknown_commits_are_distinct_from_unavailable_storage() {
        let unknown = ApiError::from(StorageError::new(StorageErrorKind::CommitUnknown));
        assert_eq!(unknown.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(unknown.code, "commit_unknown");
        let unavailable = ApiError::from(AccountError::Storage(StorageError::new(
            StorageErrorKind::Unavailable,
        )));
        assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(unavailable.code, "storage_unavailable");
    }

    #[test]
    fn weak_provisioning_is_rejected_before_account_write_admission() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let storage = MemoryStorage::new([]);
            let api = Api::new(
                storage.clone(),
                Arc::new(RecordDeleter::new(storage.clone())),
                None,
                None,
                None,
            );
            let key = account_key("alice@example.org").map_err(|error| error.code)?;
            let Err(error) = api.create(key.clone(), Password("a".into())).await else {
                return Err("weak creation succeeded".into());
            };
            assert_eq!(error.code, "weak_password");
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert!(!stored(&storage, &key).await?);
            assert_eq!(storage.inner.write_admissions.load(Ordering::SeqCst), 0);
            let Err(error) = api.credentials(Password("\u{ad}".into())).await else {
                return Err("empty prepared input succeeded".into());
            };
            assert_eq!(error.code, "invalid_password");
            Ok(())
        })
    }
    const JSON: &str = "application/json";

    fn room_router(rooms: Option<Arc<FakeRooms>>) -> Router {
        let storage = MemoryStorage::new([]);
        router(
            storage.clone(),
            Arc::new(RecordDeleter::new(storage)),
            None,
            rooms.map(|rooms| rooms as Arc<dyn ConferenceRooms>),
            None,
        )
    }

    fn node_router(nodes: Option<Arc<FakeNodes>>) -> Router {
        let storage = MemoryStorage::new([]);
        router(
            storage.clone(),
            Arc::new(RecordDeleter::new(storage)),
            None,
            None,
            nodes.map(|nodes| nodes as Arc<dyn EventingNodes>),
        )
    }

    struct Reply {
        status: StatusCode,
        allow: Option<HeaderValue>,
        body: Bytes,
    }

    async fn send(
        router: &Router,
        method: Method,
        target: &str,
        content_type: Option<&str>,
        body: impl Into<Body>,
    ) -> Result<Reply, TestError> {
        let mut request = axum::http::Request::builder().method(method).uri(target);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        let response = TowerToHyperService::new(router.clone())
            .call(request.body(body.into())?)
            .await?;
        Ok(Reply {
            status: response.status(),
            allow: response.headers().get(ALLOW).cloned(),
            body: response.into_body().collect().await?.to_bytes(),
        })
    }

    fn error_body(code: &str) -> String {
        format!("{{\"error\":{{\"code\":\"{code}\"}}}}")
    }

    #[test]
    fn room_routes_answer_rooms_inactive_without_a_source() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let router = room_router(None);
            for (method, target, content_type) in [
                (Method::GET, "/v1/rooms?domain=x", None),
                (Method::DELETE, "/v1/rooms/a%40x", None),
                (Method::DELETE, "/v1/rooms/a%40x", Some("text/plain")),
            ] {
                let reply = send(&router, method, target, content_type, "not json").await?;
                assert_eq!(reply.status, StatusCode::NOT_FOUND, "{target}");
                assert_eq!(reply.body, error_body("rooms_inactive"), "{target}");
            }
            Ok(())
        })
    }

    #[test]
    fn room_routes_reject_other_methods_and_advertise_the_allowed_one() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let rooms = Arc::new(FakeRooms::destroying(Ok(RoomDestroyed::Done)));
            let router = room_router(Some(Arc::clone(&rooms)));
            for (method, target, allow) in [
                (Method::POST, "/v1/rooms?domain=x", "GET"),
                (Method::HEAD, "/v1/rooms?domain=x", "GET"),
                (Method::GET, "/v1/rooms/a%40x", "DELETE"),
            ] {
                let reply = send(&router, method.clone(), target, None, Body::empty()).await?;
                assert_eq!(
                    reply.status,
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {target}"
                );
                assert_eq!(
                    reply.allow,
                    Some(HeaderValue::from_static(allow)),
                    "{method} {target}"
                );
            }
            assert!(rooms.listings.lock().is_empty());
            assert!(rooms.destroys.lock().is_empty());
            Ok(())
        })
    }

    #[test]
    fn room_destroy_prepares_the_address_and_maps_every_outcome() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            for (outcome, status, code) in [
                (Ok(RoomDestroyed::Done), StatusCode::NO_CONTENT, None),
                (Ok(RoomDestroyed::Pending), StatusCode::ACCEPTED, None),
                (
                    Ok(RoomDestroyed::NotFound),
                    StatusCode::NOT_FOUND,
                    Some("room_not_found"),
                ),
                (
                    Err(Failure::Storage(StorageErrorKind::Unavailable)),
                    StatusCode::SERVICE_UNAVAILABLE,
                    Some("storage_unavailable"),
                ),
                (
                    Err(Failure::Storage(StorageErrorKind::CommitUnknown)),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("commit_unknown"),
                ),
                (
                    Err(Failure::Other),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("internal_error"),
                ),
            ] {
                let rooms = Arc::new(FakeRooms::destroying(outcome));
                let reply = send(
                    &room_router(Some(Arc::clone(&rooms))),
                    Method::DELETE,
                    "/v1/rooms/Coven%40Conference.Localhost",
                    None,
                    Body::empty(),
                )
                .await?;
                assert_eq!(reply.status, status);
                assert_eq!(reply.body, code.map(error_body).unwrap_or_default());
                assert_eq!(
                    *rooms.destroys.lock(),
                    [("conference.localhost".to_owned(), "coven".to_owned(), None)]
                );
            }
            Ok(())
        })
    }

    #[test]
    fn room_destroy_rejects_addresses_that_are_not_bare_room_jids() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let rooms = Arc::new(FakeRooms::destroying(Ok(RoomDestroyed::Done)));
            let router = room_router(Some(Arc::clone(&rooms)));
            let overlong = format!("/v1/rooms/{}%40x", "a".repeat(MAX_PART_LEN * 2));
            for (target, code) in [
                ("/v1/rooms/conference.localhost", "invalid_jid"),
                ("/v1/rooms/a%40b%2Fc", "invalid_jid"),
                (&overlong, "invalid_jid"),
                ("/v1/rooms/a%40b?reason=x", "invalid_request"),
                ("/v1/rooms/a%zz%40b", "invalid_request"),
            ] {
                let reply = send(&router, Method::DELETE, target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{target}");
                assert_eq!(reply.body, error_body(code), "{target}");
            }
            assert!(rooms.destroys.lock().is_empty());
            Ok(())
        })
    }

    #[test]
    fn node_routes_answer_nodes_inactive_without_a_source() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let router = node_router(None);
            for (method, target) in [
                (Method::GET, "/v1/accounts/a%40x/nodes"),
                (Method::DELETE, "/v1/accounts/a%40x/nodes/n"),
            ] {
                let reply = send(&router, method, target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::NOT_FOUND, "{target}");
                assert_eq!(reply.body, error_body("nodes_inactive"), "{target}");
            }
            Ok(())
        })
    }

    #[test]
    fn node_routes_reject_other_methods_and_advertise_the_allowed_one() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let nodes = Arc::new(FakeNodes::deleting(Ok(NodeDeleted::Done)));
            let router = node_router(Some(Arc::clone(&nodes)));
            for (method, target, allow) in [
                (Method::POST, "/v1/accounts/a%40x/nodes", "GET"),
                (Method::HEAD, "/v1/accounts/a%40x/nodes", "GET"),
                (Method::GET, "/v1/accounts/a%40x/nodes/n", "DELETE"),
            ] {
                let reply = send(&router, method.clone(), target, None, Body::empty()).await?;
                assert_eq!(
                    reply.status,
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {target}"
                );
                assert_eq!(
                    reply.allow,
                    Some(HeaderValue::from_static(allow)),
                    "{method} {target}"
                );
            }
            assert!(nodes.listings.lock().is_empty());
            assert!(nodes.deletions.lock().is_empty());
            Ok(())
        })
    }

    #[test]
    fn node_list_reads_the_account_from_the_path_and_the_page_from_the_query() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let nodes = Arc::new(FakeNodes::deleting(Ok(NodeDeleted::Done)));
            let router = node_router(Some(Arc::clone(&nodes)));
            let target = "/v1/accounts/Alice%40Example.Org/nodes?limit=1&after=a%2Fb";
            let reply = send(&router, Method::GET, target, None, Body::empty()).await?;
            assert_eq!(reply.status, StatusCode::OK);
            assert_eq!(
                *nodes.listings.lock(),
                [("alice@example.org".to_owned(), Some("a/b".to_owned()), 2)]
            );

            for (target, code) in [
                ("/v1/accounts/example.org/nodes", "invalid_jid"),
                ("/v1/accounts/a%40b%2Fc/nodes", "invalid_jid"),
                ("/v1/accounts/a%zz%40b/nodes", "invalid_request"),
                ("/v1/accounts/a%40b/nodes?limit=0", "invalid_request"),
            ] {
                let reply = send(&router, Method::GET, target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{target}");
                assert_eq!(reply.body, error_body(code), "{target}");
            }
            assert_eq!(nodes.listings.lock().len(), 1);
            Ok(())
        })
    }

    #[test]
    fn node_delete_maps_every_outcome() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            for (outcome, status, code) in [
                (Ok(NodeDeleted::Done), StatusCode::NO_CONTENT, None),
                (
                    Ok(NodeDeleted::AccountNotFound),
                    StatusCode::NOT_FOUND,
                    Some("not_found"),
                ),
                (
                    Ok(NodeDeleted::NodeNotFound),
                    StatusCode::NOT_FOUND,
                    Some("node_not_found"),
                ),
                (
                    Err(node_tests::Failure::Storage(StorageErrorKind::Unavailable)),
                    StatusCode::SERVICE_UNAVAILABLE,
                    Some("storage_unavailable"),
                ),
                (
                    Err(node_tests::Failure::Storage(
                        StorageErrorKind::CommitUnknown,
                    )),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("commit_unknown"),
                ),
                (
                    Err(node_tests::Failure::Other),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Some("internal_error"),
                ),
            ] {
                let nodes = Arc::new(FakeNodes::deleting(outcome));
                let reply = send(
                    &node_router(Some(Arc::clone(&nodes))),
                    Method::DELETE,
                    "/v1/accounts/Alice%40Example.Org/nodes/N",
                    None,
                    Body::empty(),
                )
                .await?;
                assert_eq!(reply.status, status);
                assert_eq!(reply.body, code.map(error_body).unwrap_or_default());
                assert_eq!(
                    *nodes.deletions.lock(),
                    [("alice@example.org".to_owned(), "N".to_owned())]
                );
            }
            Ok(())
        })
    }

    #[test]
    fn node_delete_takes_every_name_that_a_node_can_have() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let nodes = Arc::new(FakeNodes::deleting(Ok(NodeDeleted::Done)));
            let router = node_router(Some(Arc::clone(&nodes)));
            let longest = "n".repeat(255);
            let names = [
                (
                    "http%3A%2F%2Fjabber.org%2Fprotocol%2Ftune",
                    "http://jabber.org/protocol/tune",
                ),
                ("a%2F%2Fb%2F", "a//b/"),
                ("%2F", "/"),
                ("%2E", "."),
                ("%2E%2E", ".."),
                ("%2E%2E%2F%2E%2E", "../.."),
                ("a%23b%3Fc%26d", "a#b?c&d"),
                ("100%25%20%2541", "100% %41"),
                ("a+b", "a+b"),
                ("%0A%1B%5B2J", "\n\u{1b}[2J"),
                ("caf%C3%A9%E2%80%AE", "caf\u{e9}\u{202e}"),
                (&longest, &longest),
            ];
            for (encoded, _) in names {
                let target = format!("/v1/accounts/a%40x/nodes/{encoded}");
                let reply = send(&router, Method::DELETE, &target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::NO_CONTENT, "{target}");
            }
            let deleted: Vec<_> = nodes
                .deletions
                .lock()
                .drain(..)
                .map(|(_, node)| node)
                .collect();
            assert_eq!(deleted, names.map(|(_, name)| name));
            Ok(())
        })
    }

    #[test]
    fn node_delete_rejects_what_names_no_account_or_no_node() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let nodes = Arc::new(FakeNodes::deleting(Ok(NodeDeleted::Done)));
            let router = node_router(Some(Arc::clone(&nodes)));
            let overlong = format!("/v1/accounts/a%40x/nodes/{}", "n".repeat(256));
            for (target, code) in [
                ("/v1/accounts/localhost/nodes/n", "invalid_jid"),
                ("/v1/accounts/a%40b%2Fc/nodes/n", "invalid_jid"),
                ("/v1/accounts/a%40x/nodes/n?x=y", "invalid_request"),
                ("/v1/accounts/a%40x/nodes/n?", "invalid_request"),
                ("/v1/accounts/a%40x/nodes/n%zz", "invalid_request"),
                ("/v1/accounts/a%40x/nodes/n%ff", "invalid_request"),
                (&overlong, "invalid_node"),
            ] {
                let reply = send(&router, Method::DELETE, target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{target}");
                assert_eq!(reply.body, error_body(code), "{target}");
            }
            for target in ["/v1/accounts/a%40x/nodes/", "/v1/accounts/a%40x/nodes/a/b"] {
                let reply = send(&router, Method::DELETE, target, None, Body::empty()).await?;
                assert_eq!(reply.status, StatusCode::NOT_FOUND, "{target}");
                assert_eq!(reply.body, error_body("not_found"), "{target}");
            }
            assert!(nodes.deletions.lock().is_empty());
            Ok(())
        })
    }

    #[test]
    fn room_destroy_takes_an_optional_reason() -> TestResult {
        compio::runtime::Runtime::new()?.block_on(async {
            let longest = "a".repeat(MAX_DESTROY_REASON_BYTES);
            let reason = |text: &str| format!("{{\"reason\":\"{text}\"}}");
            let accepted = reason(&longest);
            let too_long = reason(&"a".repeat(MAX_DESTROY_REASON_BYTES + 1));
            let oversized = reason(&"a".repeat(MAX_BODY));
            for (content_type, body, expected) in [
                (None, "", Ok(None)),
                (Some(JSON), r#"{"reason":"Spam"}"#, Ok(Some("Spam"))),
                (Some(JSON), r#"{"reason":""}"#, Ok(None)),
                (Some(JSON), "{}", Ok(None)),
                (Some(JSON), &accepted, Ok(Some(longest.as_str()))),
                (
                    Some(JSON),
                    &too_long,
                    Err((StatusCode::BAD_REQUEST, "invalid_reason")),
                ),
                (
                    Some(JSON),
                    r#"{"reason":"\u0001"}"#,
                    Err((StatusCode::BAD_REQUEST, "invalid_reason")),
                ),
                (
                    Some(JSON),
                    r#"{"reason":"x","jid":"y"}"#,
                    Err((StatusCode::BAD_REQUEST, "invalid_request")),
                ),
                (
                    Some("text/plain"),
                    r#"{"reason":"x"}"#,
                    Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type")),
                ),
                (
                    Some(JSON),
                    &oversized,
                    Err((StatusCode::PAYLOAD_TOO_LARGE, "body_too_large")),
                ),
            ] {
                let rooms = Arc::new(FakeRooms::destroying(Ok(RoomDestroyed::Done)));
                let reply = send(
                    &room_router(Some(Arc::clone(&rooms))),
                    Method::DELETE,
                    "/v1/rooms/coven%40conference.localhost",
                    content_type,
                    body.to_owned(),
                )
                .await?;
                let destroys = rooms.destroys.lock();
                match expected {
                    Ok(reason) => {
                        assert_eq!(reply.status, StatusCode::NO_CONTENT, "{reason:?}");
                        assert_eq!(
                            *destroys,
                            [(
                                "conference.localhost".to_owned(),
                                "coven".to_owned(),
                                reason.map(str::to_owned)
                            )]
                        );
                    }
                    Err((status, code)) => {
                        assert_eq!(reply.status, status, "{code}");
                        assert_eq!(reply.body, error_body(code), "{code}");
                        assert!(destroys.is_empty(), "{code}");
                    }
                }
            }
            Ok(())
        })
    }
}
