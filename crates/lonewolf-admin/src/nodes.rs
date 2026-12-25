// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;

use axum::http::StatusCode;
use axum::response::Response;
use lonewolf_storage::StorageError;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::MAX_PUBSUB_NODE_ID_BYTES;
use serde::Serialize;

use crate::api::{ApiError, json, list_parameters};

pub type NodesFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, NodesError>> + Send + 'a>>;

/// The personal eventing nodes that accounts keep on this server, as the operator sees them.
///
/// The names of the nodes come from clients and can hold any character.
pub trait EventingNodes: Send + Sync {
    /// Up to `limit` nodes of `account` whose names sort after `after`, in byte order of the name. `None` when the
    /// account does not exist.
    fn nodes<'a>(
        &'a self,
        account: &'a AccountKey,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> NodesFuture<'a, Option<NodePage>>;

    /// Deletes `node` with its items and subscriptions and tells whom the account itself would tell. Dropping the
    /// future must leave the node either untouched or deleted.
    fn delete<'a>(&'a self, account: &'a AccountKey, node: &'a str)
    -> NodesFuture<'a, NodeDeleted>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodePage {
    /// False when the domain of the account does not run personal eventing, so that nobody can reach the nodes.
    pub configured: bool,
    pub nodes: Vec<EventingNode>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EventingNode {
    pub node: String,
    /// The XEP-0060 name of the access model. `None` when the stored settings cannot be read.
    pub access_model: Option<&'static str>,
    pub items: u32,
    /// Counts what the node, its items and its subscriptions take of the bytes that the account may store.
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeDeleted {
    Done,
    AccountNotFound,
    NodeNotFound,
}

/// Why a node request failed. The error is logged, so it must not name a node or an account.
#[derive(Debug)]
pub enum NodesError {
    /// The store failed; the `CommitUnknown` kind means the deletion may have committed.
    Storage {
        error: StorageError,
        operation: &'static str,
    },
    /// A failure before anything changed.
    Other(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for NodesError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage { error, operation } => {
                write!(formatter, "node storage failed in {operation}: {error}")
            }
            Self::Other(error) => write!(formatter, "node request failed: {error}"),
        }
    }
}

impl Error for NodesError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Storage { error, .. } => Some(error),
            Self::Other(error) => Some(error.as_ref()),
        }
    }
}

pub(crate) fn nodes_inactive() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "nodes_inactive")
}

/// Accepts every name that a node can have.
pub(crate) fn node_name<T: AsRef<str>>(name: T) -> Result<T, ApiError> {
    if (1..=MAX_PUBSUB_NODE_ID_BYTES).contains(&name.as_ref().len()) {
        Ok(name)
    } else {
        Err(ApiError::new(StatusCode::BAD_REQUEST, "invalid_node"))
    }
}

pub(crate) async fn list(
    source: Option<&dyn EventingNodes>,
    account: &AccountKey,
    query: Option<&str>,
) -> Result<Response, ApiError> {
    let (after, limit) = list_parameters(query, node_name::<Cow<'_, str>>)?;
    let source = source.ok_or_else(nodes_inactive)?;

    let lookahead = NonZeroUsize::MIN.saturating_add(limit);
    let NodePage {
        configured,
        mut nodes,
    } = source
        .nodes(account, after.as_deref(), lookahead)
        .await
        .map_err(|error| ApiError::from_nodes(error, account))?
        .ok_or_else(ApiError::not_found)?;
    let has_more = nodes.len() > limit;
    nodes.truncate(limit);
    json(
        StatusCode::OK,
        &PageView {
            configured,
            nodes: &nodes,
            next_cursor: nodes.last().filter(|_| has_more).map(|node| &*node.node),
        },
    )
}

#[derive(Serialize)]
struct PageView<'a> {
    configured: bool,
    nodes: &'a [EventingNode],
    next_cursor: Option<&'a str>,
}

#[cfg(test)]
pub(crate) mod tests {
    use axum::body::Bytes;
    use axum::response::IntoResponse;
    use futures_util::FutureExt;
    use http_body_util::BodyExt;
    use lonewolf_storage::StorageErrorKind;
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use super::*;
    use crate::api::account_key;

    pub(crate) type Listing = (String, Option<String>, usize);

    #[derive(Clone, Copy)]
    pub(crate) enum Failure {
        Storage(StorageErrorKind),
        Other,
    }

    impl Failure {
        fn error(self) -> NodesError {
            match self {
                Self::Storage(kind) => NodesError::Storage {
                    error: StorageError::new(kind),
                    operation: "test",
                },
                Self::Other => NodesError::Other("node admin is unavailable".into()),
            }
        }
    }

    pub(crate) struct FakeNodes {
        page: Result<Option<NodePage>, Failure>,
        outcome: Result<NodeDeleted, Failure>,
        pub(crate) listings: Mutex<Vec<Listing>>,
        pub(crate) deletions: Mutex<Vec<(String, String)>>,
    }

    impl FakeNodes {
        fn new(
            page: Result<Option<NodePage>, Failure>,
            outcome: Result<NodeDeleted, Failure>,
        ) -> Self {
            Self {
                page,
                outcome,
                listings: Mutex::new(Vec::new()),
                deletions: Mutex::new(Vec::new()),
            }
        }

        fn listing(page: Result<Option<NodePage>, Failure>) -> Self {
            Self::new(page, Ok(NodeDeleted::Done))
        }

        pub(crate) fn deleting(outcome: Result<NodeDeleted, Failure>) -> Self {
            Self::new(Ok(Some(page(true, Vec::new()))), outcome)
        }
    }

    impl EventingNodes for FakeNodes {
        fn nodes<'a>(
            &'a self,
            account: &'a AccountKey,
            after: Option<&'a str>,
            limit: NonZeroUsize,
        ) -> NodesFuture<'a, Option<NodePage>> {
            self.listings.lock().push((
                account.as_str().to_owned(),
                after.map(str::to_owned),
                limit.get(),
            ));
            let page = self.page.clone().map_err(Failure::error);
            Box::pin(async move { page })
        }

        fn delete<'a>(
            &'a self,
            account: &'a AccountKey,
            node: &'a str,
        ) -> NodesFuture<'a, NodeDeleted> {
            self.deletions
                .lock()
                .push((account.as_str().to_owned(), node.to_owned()));
            let result = self.outcome.map_err(Failure::error);
            Box::pin(async move { result })
        }
    }

    fn page(configured: bool, nodes: Vec<EventingNode>) -> NodePage {
        NodePage { configured, nodes }
    }

    fn node(
        node: &str,
        access_model: Option<&'static str>,
        items: u32,
        bytes: u64,
    ) -> EventingNode {
        EventingNode {
            node: node.to_owned(),
            access_model,
            items,
            bytes,
        }
    }

    fn get(source: &FakeNodes, query: Option<&str>) -> (StatusCode, Bytes) {
        let account = account_key("alice@localhost")
            .ok()
            .expect("the account is valid");
        let response = list(Some(source), &account, query)
            .now_or_never()
            .expect("the fake answers at once")
            .unwrap_or_else(IntoResponse::into_response);
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .now_or_never()
            .expect("the body is buffered")
            .expect("the body is readable")
            .to_bytes();
        (status, body)
    }

    fn error(code: &str) -> String {
        format!(r#"{{"error":{{"code":"{code}"}}}}"#)
    }

    #[test]
    fn node_list_rejects_invalid_parameters() {
        let source = FakeNodes::listing(Ok(Some(page(true, Vec::new()))));
        let oversized = format!("after={}", "n".repeat(MAX_PUBSUB_NODE_ID_BYTES + 1));
        for (query, code) in [
            ("limit=0", "invalid_request"),
            ("limit=101", "invalid_request"),
            ("limit=1&limit=1", "invalid_request"),
            ("after=a&after=b", "invalid_request"),
            ("other=1", "invalid_request"),
            ("after=%ff", "invalid_request"),
            ("after=", "invalid_node"),
            (&oversized, "invalid_node"),
        ] {
            let (status, body) = get(&source, Some(query));
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
            assert_eq!(body, error(code), "{query}");
        }
        assert!(source.listings.lock().is_empty());
    }

    #[test]
    fn node_list_asks_for_one_more_row_and_passes_the_cursor_on_verbatim() {
        let source = FakeNodes::listing(Ok(Some(page(true, Vec::new()))));
        assert_eq!(get(&source, None).0, StatusCode::OK);
        assert_eq!(
            get(&source, Some("limit=2&after=Urn%3Aa%2Fb%23c%25%20%26d")).0,
            StatusCode::OK
        );
        let account = || "alice@localhost".to_owned();
        assert_eq!(
            *source.listings.lock(),
            [
                (account(), None, 51),
                (account(), Some("Urn:a/b#c% &d".to_owned()), 3),
            ]
        );
    }

    #[test]
    fn node_list_renders_the_nodes_and_the_next_cursor() -> Result<(), serde_json::Error> {
        let source = FakeNodes::listing(Ok(Some(page(
            true,
            vec![
                node("broken", None, 1, 20),
                node("urn:x \"y\"\n", Some("open"), 1024, 4_194_304),
                node("z", Some("presence"), 0, 0),
            ],
        ))));
        let (status, body) = get(&source, Some("limit=2"));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body)?,
            json!({
                "configured": true,
                "nodes": [
                    {"node": "broken", "access_model": null, "items": 1, "bytes": 20},
                    {"node": "urn:x \"y\"\n", "access_model": "open", "items": 1024, "bytes": 4_194_304},
                ],
                "next_cursor": "urn:x \"y\"\n",
            })
        );
        Ok(())
    }

    #[test]
    fn node_list_reports_an_unconfigured_domain() -> Result<(), serde_json::Error> {
        let nodes = vec![node("n", Some("open"), 1, 20)];
        let source = FakeNodes::listing(Ok(Some(page(false, nodes))));
        let (status, body) = get(&source, None);
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body)?,
            json!({
                "configured": false,
                "nodes": [{"node": "n", "access_model": "open", "items": 1, "bytes": 20}],
                "next_cursor": null,
            })
        );
        Ok(())
    }

    #[test]
    fn node_list_tells_a_missing_account_and_failures_apart() {
        for (page, status, code) in [
            (Ok(None), StatusCode::NOT_FOUND, "not_found"),
            (
                Err(Failure::Storage(StorageErrorKind::Unavailable)),
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
            ),
            (
                Err(Failure::Other),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ),
        ] {
            let (actual, body) = get(&FakeNodes::listing(page), None);
            assert_eq!(actual, status, "{code}");
            assert_eq!(body, error(code), "{code}");
        }
    }
}
