// SPDX-License-Identifier: Apache-2.0

use std::time::UNIX_EPOCH;

use futures_executor::block_on;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage, Storage};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::limits::meta;
use super::{Archive, BALCONY, JULIET, ORCHARD, TestResult, element, field, filter, paging};
use crate::ExtensionFuture;
use crate::delivery::{BoundResource, DeliveryError, SessionLookup};
use crate::discovery::Discovery;
use crate::iq::{IqErrorPayload, IqHandler, IqRequest, Requester};

const QUERY: &str = "<query xmlns='urn:xmpp:mam:2'/>";
const METADATA: &str = "<metadata xmlns='urn:xmpp:mam:2'/>";

struct NoSessions;

impl SessionLookup for NoSessions {
    fn resources<'a>(
        &'a self,
        _: &'a AccountKey,
    ) -> ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>> {
        panic!("a query does not look for sessions")
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Get,
    Query,
}

impl Archive {
    /// The number of results, or the condition of the error.
    fn request(
        &self,
        kind: Kind,
        (sender, target): (&str, &str),
        requester: Option<Requester>,
        payload: &str,
    ) -> TestResult<Result<usize, StanzaErrorCondition>> {
        let mut names = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let sender = Jid::parse_in(sender, &mut names)?;
        let target = Jid::parse_in(target, &mut names)?;
        let payload = element(payload)?;
        let request = IqRequest {
            sender: sender.resolve(&names)?,
            target: target.resolve(&names)?,
            discovery: &Discovery::default(),
            sessions: &NoSessions,
            requester,
            lang: None,
            space: None,
            received_at: UNIX_EPOCH,
            payload: payload.value().resolve(payload.arena())?,
        };
        let mut response = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let handler: &dyn IqHandler<GlobalChunkAllocator, RedbStorage> = &self.rig.mam;
        block_on(async {
            let read: RedbRead = self.rig.storage.begin_read().await?;
            let reply = match kind {
                Kind::Get => handler.get(request, &read, &mut response).await,
                Kind::Query => handler.query(request, &read, &mut response).await,
            };
            Ok(match reply {
                Ok(reply) => {
                    assert!(reply.payload.is_some());
                    for result in &reply.results {
                        let to = result.resolve(&response)?.to()?.ok_or("no recipient")?;
                        assert_eq!(to.as_str(), BALCONY);
                    }
                    Ok(reply.results.len())
                }
                Err(error) => {
                    assert_eq!(error.payload(), IqErrorPayload::Omit);
                    Err(error.condition())
                }
            })
        })
    }

    fn own(&self, kind: Kind, payload: &str) -> TestResult<Result<usize, StanzaErrorCondition>> {
        let requester = match kind {
            Kind::Get => Some(Requester::Owner),
            Kind::Query => None,
        };
        self.request(kind, (BALCONY, JULIET), requester, payload)
    }
}

fn query(content: &str) -> String {
    format!("<query xmlns='urn:xmpp:mam:2'>{content}</query>")
}

#[test]
fn only_the_owner_reads_an_archive_at_its_bare_address() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(2)?;
    let requests = [
        (Kind::Query, QUERY, 2),
        (Kind::Get, QUERY, 0),
        (Kind::Get, METADATA, 0),
    ];
    for (kind, payload, results) in requests {
        assert_eq!(archive.own(kind, payload)?, Ok(results), "{kind:?}");
        for addresses in [
            (ORCHARD, JULIET),
            ("nurse@capulet.example/hall", JULIET),
            ("capulet.example", JULIET),
            (JULIET, JULIET),
            (BALCONY, BALCONY),
            (BALCONY, "nurse@capulet.example"),
            (BALCONY, "capulet.example"),
        ] {
            assert_eq!(
                archive.request(kind, addresses, None, payload)?,
                Err(StanzaErrorCondition::Forbidden),
                "{kind:?} {addresses:?}"
            );
        }
        for requester in [Requester::PresenceAuthorized, Requester::Other] {
            assert_eq!(
                archive.request(kind, (BALCONY, JULIET), Some(requester), payload)?,
                Err(StanzaErrorCondition::Forbidden),
                "{kind:?} {requester:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_request_examines_fifty_thousand_entries() -> TestResult {
    let archive = Archive::new()?;
    let resources = ["romeo@montague.example/last", "romeo@montague.example/next"];
    let others = std::iter::repeat_n(ORCHARD, 49_999);
    let entries = others.chain(resources).map(|from| (meta(from), ""));
    archive.store_raw(entries)?;
    for (resource, results) in resources.into_iter().zip([1, 0]) {
        let content = filter(&field("with", &[resource]));
        assert_eq!(archive.own(Kind::Query, &query(&content))?, Ok(results));
    }
    Ok(())
}

#[test]
fn a_request_reads_sixteen_mebibytes() -> TestResult {
    let archive = Archive::new()?;
    let [last, next] = ["romeo@montague.example/last", "romeo@montague.example/next"];
    let mut sizes = [262_144; 66];
    sizes[0] -= 1;
    let senders = std::iter::repeat_n(ORCHARD, 64).chain([last, next]);
    let ids = archive.store_raw(senders.zip(sizes).map(|(from, size)| {
        let meta = meta(from);
        let payload = vec![b'x'; size - meta.len()];
        (meta, payload)
    }))?;
    let second = paging(&format!("<after>{}</after>", ids[0]));
    for (position, from, results) in [("", last, 1), (&second, last, 1), (&second, next, 0)] {
        let content = filter(&field("with", &[from])) + position;
        assert_eq!(archive.own(Kind::Query, &query(&content))?, Ok(results));
    }
    Ok(())
}

#[test]
fn each_request_counts_its_kind_and_outcome() -> TestResult {
    use StanzaErrorCondition::{
        BadRequest, FeatureNotImplemented, Forbidden, ItemNotFound, PolicyViolation,
    };

    let sample = |kind: &str, outcome: &str| {
        format!(r#"mam_queries_total{{kind="{kind}",outcome="{outcome}"}} 1"#)
    };
    for (kind, payload, answer, name, outcome) in [
        (Kind::Query, query(""), Ok(3), "page", "ok"),
        (
            Kind::Query,
            query(&filter(&field("ids", &["KNOWN"]))),
            Ok(1),
            "ids",
            "ok",
        ),
        (Kind::Get, METADATA.into(), Ok(0), "metadata", "ok"),
        (Kind::Get, QUERY.into(), Ok(0), "form", "ok"),
        (
            Kind::Query,
            query(&paging("<after>0</after>")),
            Err(ItemNotFound),
            "page",
            "not_found",
        ),
        (
            Kind::Query,
            query(&filter(&field("ids", &["0"]))),
            Err(ItemNotFound),
            "ids",
            "not_found",
        ),
        (
            Kind::Query,
            query(&filter(&field("start", &["0"]))),
            Err(BadRequest),
            "page",
            "invalid",
        ),
        (
            Kind::Query,
            query(&filter(&field("ids", &["0"; 101]))),
            Err(PolicyViolation),
            "page",
            "invalid",
        ),
        (
            Kind::Query,
            query(&paging("<index>1</index>")),
            Err(FeatureNotImplemented),
            "page",
            "unsupported",
        ),
    ] {
        let archive = Archive::new()?;
        let payload = payload.replace("KNOWN", &archive.fill(3)?[0]);
        assert_eq!(archive.own(kind, &payload)?, answer, "{payload}");
        let mut expected = vec![sample(name, outcome)];
        if let Ok(results @ 1..) = answer {
            expected.push(format!("mam_results_total {results}"));
        }
        assert_eq!(archive.rig.samples()?, expected, "{payload}");
    }
    for (kind, name) in [(Kind::Query, "page"), (Kind::Get, "form")] {
        let archive = Archive::new()?;
        let refused = archive.request(kind, (ORCHARD, JULIET), None, QUERY)?;
        assert_eq!(refused, Err(Forbidden));
        assert_eq!(archive.rig.samples()?, [sample(name, "forbidden")]);
    }
    Ok(())
}
