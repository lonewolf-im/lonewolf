// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_executor::block_on;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage, Storage};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::limits::meta;
use super::{
    Archive, BALCONY, JULIET, NAMESPACE, NO_HURRY, ORCHARD, TestResult, element, field, filter,
    paging,
};
use crate::ExtensionFuture;
use crate::delivery::{BoundResource, DeliveryError, SessionLookup};
use crate::discovery::Discovery;
use crate::iq::{IqErrorPayload, IqHandler, IqRequest, Requester};
use crate::mam::query::SCAN_ENTRIES;

const QUERY: &str = "<query xmlns='urn:xmpp:mam:2'/>";
pub(super) const METADATA: &str = "<metadata xmlns='urn:xmpp:mam:2'/>";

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
pub(super) enum Kind {
    Get,
    Query,
}

/// The IDs of the results and the payload of the reply.
pub(super) type Reply = (Vec<String>, String);

impl Archive {
    /// The number of results, or the condition of the error.
    fn request(
        &self,
        kind: Kind,
        addresses: (&str, &str),
        requester: Option<Requester>,
        payload: &str,
    ) -> TestResult<Result<usize, StanzaErrorCondition>> {
        let reply = self.request_at(UNIX_EPOCH, kind, addresses, requester, payload)?;
        Ok(reply.map(|(ids, _)| ids.len()))
    }

    fn request_at(
        &self,
        received_at: SystemTime,
        kind: Kind,
        (sender, target): (&str, &str),
        requester: Option<Requester>,
        payload: &str,
    ) -> TestResult<Result<Reply, StanzaErrorCondition>> {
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
            received_at,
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
                    let mut ids = Vec::new();
                    for result in &reply.results {
                        let view = result.resolve(&response)?;
                        assert_eq!(view.to()?.ok_or("no recipient")?.as_str(), BALCONY);
                        let result = view.child("result", NAMESPACE)?.ok_or("no result")?;
                        ids.push(result.attribute("id", "")?.ok_or("no ID")?.to_owned());
                    }
                    let mut xml = String::new();
                    let payload = reply.payload.ok_or("no payload")?;
                    payload.resolve(&response)?.write_xml(&mut xml)?;
                    Ok((ids, xml))
                }
                Err(error) => {
                    assert_eq!(error.payload(), IqErrorPayload::Omit);
                    Err(error.condition())
                }
            })
        })
    }

    fn own(&self, kind: Kind, payload: &str) -> TestResult<Result<usize, StanzaErrorCondition>> {
        let reply = self.own_at(UNIX_EPOCH, kind, payload)?;
        Ok(reply.map(|(ids, _)| ids.len()))
    }

    pub(super) fn own_at(
        &self,
        received_at: SystemTime,
        kind: Kind,
        payload: &str,
    ) -> TestResult<Result<Reply, StanzaErrorCondition>> {
        let requester = match kind {
            Kind::Get => Some(Requester::Owner),
            Kind::Query => None,
        };
        self.request_at(received_at, kind, (BALCONY, JULIET), requester, payload)
    }
}

pub(super) fn query(content: &str) -> String {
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
    let mut archive = Archive::new()?;
    archive.rig.mam.query_time = NO_HURRY;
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
fn a_request_out_of_time_ends_after_one_read() -> TestResult {
    let mut archive = Archive::new()?;
    let last = "romeo@montague.example/last";
    let senders = std::iter::repeat_n(ORCHARD, SCAN_ENTRIES.get()).chain([last]);
    archive.store_raw(senders.map(|from| (meta(from), "")))?;
    let content = query(&filter(&field("with", &[last])));
    for (time, results) in [(Duration::ZERO, 0), (NO_HURRY, 1)] {
        archive.rig.mam.query_time = time;
        assert_eq!(archive.own(Kind::Query, &content)?, Ok(results));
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
