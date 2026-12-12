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
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::MAX_PART_LEN;
use serde::{Serialize, Serializer};

use crate::api::{ApiError, DEFAULT_PAGE, MAX_PAGE, decode, response};
use crate::s2s::{invalid_domain, prepare_domain};

pub const MAX_DESTROY_REASON_BYTES: usize = 1_024;

pub type RoomsFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, RoomsError>> + Send + 'a>>;

/// The rooms of the conference domains that this server runs, as the operator sees them.
pub trait ConferenceRooms: Send + Sync {
    /// Up to `limit` rooms of `domain` whose IDs sort after `after`, in byte order of the ID.
    fn rooms<'a>(
        &'a self,
        domain: &'a str,
        after: Option<&'a str>,
        limit: NonZeroUsize,
    ) -> RoomsFuture<'a, RoomPage>;

    /// Destroys the room `room` (its ID) of `domain`. `reason` is at most
    /// `MAX_DESTROY_REASON_BYTES` bytes of XML character data and is never empty. Dropping
    /// the future must leave the room either untouched or destroyed, never partly destroyed.
    fn destroy<'a>(
        &'a self,
        domain: &'a str,
        room: &'a str,
        reason: Option<&'a str>,
    ) -> RoomsFuture<'a, RoomDestroyed>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoomPage {
    /// False when no running service holds rooms on the domain, so the rooms come from storage alone.
    pub configured: bool,
    pub rooms: Vec<ConferenceRoom>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConferenceRoom {
    /// The room ID: the prepared localpart of the room's address.
    pub room: Box<str>,
    pub state: ConferenceRoomState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConferenceRoomState {
    Live(RoomSummary),
    Stored(RoomSummary),
    Undecodable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoomSummary {
    /// The owners' bare JIDs in byte order, at least one.
    pub owners: Box<[Box<str>]>,
    pub persistent: bool,
    pub public: bool,
    pub occupants: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoomDestroyed {
    /// The room and its record are gone.
    Done,
    /// The record is gone and the room ends before its next command.
    Pending,
    /// Neither a record nor a room existed.
    NotFound,
}

/// Why a room request failed. The error is logged, so it must not name a room or an owner.
#[derive(Debug)]
pub enum RoomsError {
    /// The store failed; the `CommitUnknown` kind means the destroy may have committed.
    Storage(StorageError),
    /// A failure before anything changed.
    Other(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for RoomsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "room storage failed: {error}"),
            Self::Other(error) => write!(formatter, "room request failed: {error}"),
        }
    }
}

impl Error for RoomsError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::Other(error) => Some(error.as_ref()),
        }
    }
}

pub(crate) fn rooms_inactive() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "rooms_inactive")
}

pub(crate) async fn list(
    source: Option<&dyn ConferenceRooms>,
    query: Option<&str>,
) -> Result<Response, ApiError> {
    let ListParameters {
        domain,
        after,
        limit,
    } = list_parameters(query)?;
    let domain = prepared_domain(&domain)?;
    let source = source.ok_or_else(rooms_inactive)?;

    let lookahead = NonZeroUsize::MIN.saturating_add(limit);
    let RoomPage {
        configured,
        mut rooms,
    } = source.rooms(&domain, after.as_deref(), lookahead).await?;
    let has_more = rooms.len() > limit;
    rooms.truncate(limit);
    let page = PageView {
        configured,
        rooms: RoomsView {
            domain: &domain,
            rooms: &rooms,
        },
        next_cursor: rooms.last().filter(|_| has_more).map(|room| &*room.room),
    };
    let mut bytes = Vec::with_capacity(1024);
    serde_json::to_writer(&mut bytes, &page).map_err(|_| ApiError::internal())?;
    Ok(response(StatusCode::OK, bytes.into()))
}

struct ListParameters<'a> {
    domain: Cow<'a, str>,
    after: Option<Cow<'a, str>>,
    limit: usize,
}

fn list_parameters(query: Option<&str>) -> Result<ListParameters<'_>, ApiError> {
    let mut domain = None;
    let mut after = None;
    let mut limit = None;
    for parameter in query.ok_or_else(ApiError::bad_request)?.split('&') {
        let (name, value) = parameter
            .split_once('=')
            .ok_or_else(ApiError::bad_request)?;
        match name {
            "domain" if domain.is_none() => domain = Some(decode(value)?),
            "after" if after.is_none() => {
                let value = decode(value)?;
                if !(1..=MAX_PART_LEN).contains(&value.len()) {
                    return Err(ApiError::bad_request());
                }
                after = Some(value);
            }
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
    Ok(ListParameters {
        domain: domain.ok_or_else(ApiError::bad_request)?,
        after,
        limit: limit.unwrap_or(DEFAULT_PAGE),
    })
}

fn prepared_domain(domain: &str) -> Result<Box<str>, ApiError> {
    if domain.len() > MAX_PART_LEN {
        return Err(invalid_domain());
    }
    let mut arena = Arena::try_new(ArenaConfig::default()).map_err(|_| ApiError::internal())?;
    prepare_domain(domain, &mut arena).map(Box::from)
}

#[derive(Serialize)]
struct PageView<'a> {
    configured: bool,
    rooms: RoomsView<'a>,
    next_cursor: Option<&'a str>,
}

struct RoomsView<'a> {
    domain: &'a str,
    rooms: &'a [ConferenceRoom],
}

impl Serialize for RoomsView<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            self.rooms
                .iter()
                .map(|room| RoomView::new(room, self.domain)),
        )
    }
}

#[derive(Serialize)]
struct RoomView<'a> {
    jid: RoomJid<'a>,
    state: &'static str,
    owners: Option<&'a [Box<str>]>,
    persistent: bool,
    public: Option<bool>,
    occupants: usize,
}

impl<'a> RoomView<'a> {
    fn new(room: &'a ConferenceRoom, domain: &'a str) -> Self {
        let jid = RoomJid {
            room: &room.room,
            domain,
        };
        let (state, summary) = match &room.state {
            ConferenceRoomState::Live(summary) => ("live", summary),
            ConferenceRoomState::Stored(summary) => ("stored", summary),
            ConferenceRoomState::Undecodable => {
                return Self {
                    jid,
                    state: "undecodable",
                    owners: None,
                    persistent: true,
                    public: None,
                    occupants: 0,
                };
            }
        };
        Self {
            jid,
            state,
            owners: Some(&summary.owners),
            persistent: summary.persistent,
            public: Some(summary.public),
            occupants: summary.occupants,
        }
    }
}

struct RoomJid<'a> {
    room: &'a str,
    domain: &'a str,
}

impl Serialize for RoomJid<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{}@{}", self.room, self.domain))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use axum::body::Bytes;
    use axum::response::IntoResponse;
    use futures_util::FutureExt;
    use http_body_util::BodyExt;
    use lonewolf_storage::StorageErrorKind;
    use parking_lot::Mutex as PlMutex;
    use serde_json::{Value, json};

    use super::*;

    pub(crate) type Listing = (String, Option<String>, usize);
    pub(crate) type Destroy = (String, String, Option<String>);

    #[derive(Clone, Copy)]
    pub(crate) enum Failure {
        Storage(StorageErrorKind),
        Other,
    }

    impl Failure {
        fn error(self) -> RoomsError {
            match self {
                Self::Storage(kind) => RoomsError::Storage(StorageError::new(kind)),
                Self::Other => RoomsError::Other("room actor stopped".into()),
            }
        }
    }

    pub(crate) struct FakeRooms {
        page: Result<RoomPage, Failure>,
        outcome: Result<RoomDestroyed, Failure>,
        pub(crate) listings: PlMutex<Vec<Listing>>,
        pub(crate) destroys: PlMutex<Vec<Destroy>>,
    }

    impl FakeRooms {
        fn new(page: Result<RoomPage, Failure>, outcome: Result<RoomDestroyed, Failure>) -> Self {
            Self {
                page,
                outcome,
                listings: PlMutex::new(Vec::new()),
                destroys: PlMutex::new(Vec::new()),
            }
        }

        fn listing(page: Result<RoomPage, Failure>) -> Self {
            Self::new(page, Ok(RoomDestroyed::Done))
        }

        pub(crate) fn destroying(outcome: Result<RoomDestroyed, Failure>) -> Self {
            Self::new(
                Ok(RoomPage {
                    configured: true,
                    rooms: Vec::new(),
                }),
                outcome,
            )
        }
    }

    impl ConferenceRooms for FakeRooms {
        fn rooms<'a>(
            &'a self,
            domain: &'a str,
            after: Option<&'a str>,
            limit: NonZeroUsize,
        ) -> RoomsFuture<'a, RoomPage> {
            self.listings
                .lock()
                .push((domain.to_owned(), after.map(str::to_owned), limit.get()));
            let page = self.page.clone().map_err(Failure::error);
            Box::pin(async move { page })
        }

        fn destroy<'a>(
            &'a self,
            domain: &'a str,
            room: &'a str,
            reason: Option<&'a str>,
        ) -> RoomsFuture<'a, RoomDestroyed> {
            self.destroys.lock().push((
                domain.to_owned(),
                room.to_owned(),
                reason.map(str::to_owned),
            ));
            let result = self.outcome.map_err(Failure::error);
            Box::pin(async move { result })
        }
    }

    fn summary(owners: &[&str], public: bool, occupants: usize) -> RoomSummary {
        RoomSummary {
            owners: owners.iter().copied().map(Box::from).collect(),
            persistent: true,
            public,
            occupants,
        }
    }

    fn room(room: &str, state: ConferenceRoomState) -> ConferenceRoom {
        ConferenceRoom {
            room: room.into(),
            state,
        }
    }

    fn get(source: &FakeRooms, query: Option<&str>) -> (StatusCode, Bytes) {
        let response = list(Some(source), query)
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
    fn room_list_requires_a_domain_and_valid_parameters() {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: true,
            rooms: Vec::new(),
        }));
        for query in [
            None,
            Some("limit=10"),
            Some("domain=a&domain=b"),
            Some("domain=x&after="),
            Some("domain=x&limit=0"),
            Some("domain=x&limit=101"),
            Some("domain=x&other=1"),
            Some("domain"),
        ] {
            let (status, body) = get(&source, query);
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query:?}");
            assert_eq!(body, error("invalid_request"), "{query:?}");
        }
        assert!(source.listings.lock().is_empty());
    }

    #[test]
    fn room_list_rejects_a_domain_that_is_not_a_bare_domain() {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: true,
            rooms: Vec::new(),
        }));
        let oversized = format!("domain={}", "a".repeat(MAX_PART_LEN + 1));
        for query in [
            "domain=alice%40localhost",
            "domain=localhost%2Fr",
            &oversized,
        ] {
            let (status, body) = get(&source, Some(query));
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
            assert_eq!(body, error("invalid_domain"), "{query}");
        }
        assert!(source.listings.lock().is_empty());
    }

    #[test]
    fn room_list_prepares_the_domain_and_asks_for_one_more_row() {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: true,
            rooms: Vec::new(),
        }));
        assert_eq!(
            get(&source, Some("domain=Conference.LOCALHOST")).0,
            StatusCode::OK
        );
        assert_eq!(
            get(
                &source,
                Some("domain=Conference.LOCALHOST&limit=2&after=coven")
            )
            .0,
            StatusCode::OK
        );
        assert_eq!(
            *source.listings.lock(),
            [
                ("conference.localhost".to_owned(), None, 51),
                (
                    "conference.localhost".to_owned(),
                    Some("coven".to_owned()),
                    3
                ),
            ]
        );
    }

    #[test]
    fn room_list_passes_the_cursor_on_verbatim() {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: true,
            rooms: Vec::new(),
        }));
        assert_eq!(
            get(&source, Some("domain=x&after=Coven%20Hall")).0,
            StatusCode::OK
        );
        assert_eq!(source.listings.lock()[0].1.as_deref(), Some("Coven Hall"));
    }

    #[test]
    fn room_list_renders_every_state_and_the_next_cursor() -> Result<(), serde_json::Error> {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: true,
            rooms: vec![
                room("broken", ConferenceRoomState::Undecodable),
                room(
                    "coven",
                    ConferenceRoomState::Live(summary(
                        &["alice@example.com", "bob@example.com"],
                        true,
                        2,
                    )),
                ),
                room(
                    "old",
                    ConferenceRoomState::Stored(summary(&["bob@example.com"], false, 0)),
                ),
            ],
        }));
        let (status, body) = get(&source, Some("domain=conference.example.com&limit=2"));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body)?,
            json!({
                "configured": true,
                "rooms": [
                    {"jid": "broken@conference.example.com", "state": "undecodable", "owners": null,
                     "persistent": true, "public": null, "occupants": 0},
                    {"jid": "coven@conference.example.com", "state": "live",
                     "owners": ["alice@example.com", "bob@example.com"],
                     "persistent": true, "public": true, "occupants": 2},
                ],
                "next_cursor": "coven",
            })
        );
        Ok(())
    }

    #[test]
    fn room_list_maps_source_failures_without_a_partial_body() {
        for (failure, status, code) in [
            (
                Failure::Storage(StorageErrorKind::Unavailable),
                StatusCode::SERVICE_UNAVAILABLE,
                "storage_unavailable",
            ),
            (
                Failure::Storage(StorageErrorKind::CommitUnknown),
                StatusCode::INTERNAL_SERVER_ERROR,
                "commit_unknown",
            ),
            (
                Failure::Storage(StorageErrorKind::CorruptData),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ),
            (
                Failure::Other,
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ),
        ] {
            let source = FakeRooms::listing(Err(failure));
            let (actual, body) = get(&source, Some("domain=conference.localhost"));
            assert_eq!(actual, status, "{code}");
            assert_eq!(body, error(code), "{code}");
        }
    }

    #[test]
    fn room_list_reports_an_unconfigured_domain() -> Result<(), serde_json::Error> {
        let source = FakeRooms::listing(Ok(RoomPage {
            configured: false,
            rooms: vec![room(
                "old",
                ConferenceRoomState::Stored(summary(&["bob@example.com"], false, 0)),
            )],
        }));
        let (status, body) = get(&source, Some("domain=gone.example.com"));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body)?,
            json!({
                "configured": false,
                "rooms": [
                    {"jid": "old@gone.example.com", "state": "stored", "owners": ["bob@example.com"],
                     "persistent": true, "public": false, "occupants": 0},
                ],
                "next_cursor": null,
            })
        );
        Ok(())
    }
}
