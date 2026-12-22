// SPDX-License-Identifier: Apache-2.0

fn test_router() -> LocalRouterHandle<GlobalChunkAllocator> {
    LocalRouter::new(GlobalChunkAllocator).handle()
}

use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind};

use compio::runtime::Runtime;
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::{PresenceType, StanzaType};

use super::super::registration::release_deferred;
use super::super::shards::LocalRouter;
use super::*;
use crate::router::metrics::MailboxOutcome;

fn account() -> Result<AccountKey, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let jid = Jid::parse_in("alice@localhost", &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn routed(xml: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' version='1.0'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4096).ok_or("zero stanza size")?,
            arena: Default::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(RoutedStanza::from_parsed(parsed)),
        _ => Err("expected a stanza".into()),
    }
}

#[test]
fn copy_builders_run_outside_the_shard_lock() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let local = LocalRouter::new(GlobalChunkAllocator);
        let local_handle = local.handle();
        let config = crate::config::Config::default();
        let hosts = crate::hosts::Hosts::new(&config.hosts, None)?;
        let router = crate::router::Router::new(hosts, local);
        let handle = router.handle();
        let account = account()?;
        let registration = handle
            .register(&account, Some("desk"), NonZeroUsize::MIN)
            .await?;
        registration.handle().tag(SessionTag::Carbons).await?;
        let stanza = routed("<message to='alice@localhost/desk'/>").await?;
        let index = local_handle.shard_index(account.as_str());
        handle
            .copy_to_tagged(
                &account,
                SessionTag::Carbons,
                &[],
                Box::new(|targets| {
                    assert_eq!(targets, ["alice@localhost/desk"]);
                    assert_eq!(local_handle.try_with_shard(index, |_| ()), Some(Ok(())));
                    Ok(vec![stanza])
                }),
            )
            .await?;
        assert_eq!(registration.take_queued().len(), 1);
        drop(registration);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn resource_replacement_requires_new_eligibility() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let local = LocalRouter::new(GlobalChunkAllocator);
        let local_handle = local.handle();
        let hosts = crate::hosts::Hosts::new(&crate::config::Config::default().hosts, None)?;
        let router = crate::router::Router::new(hosts, local);
        let handle = router.handle();
        let owner = account()?;
        let old = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        old.handle().tag(SessionTag::Carbons).await?;
        let index = local_handle.shard_index(owner.as_str());
        let mut replacement = None;
        let first = routed("<message to='alice@localhost/desk' id='first'/>").await?;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[],
                Box::new(|targets| {
                    assert_eq!(targets, ["alice@localhost/desk"]);
                    replacement =
                        local_handle.try_with_shard(index, |shard| -> Result<_, Box<dyn Error>> {
                            shard.cleanup(&owner, "desk", old.token);
                            let new = register_probe_session(shard, &local_handle, &owner, "desk")?;
                            shard.tag(&owner, "desk", new.token, SessionTag::Carbons)?;
                            Ok(new)
                        });
                    Ok(vec![first])
                }),
            )
            .await?;
        let replacement = replacement.ok_or("copy builder held the shard lock")???;
        assert_ne!(old.session_id(), replacement.session_id());
        assert!(old.take_queued().is_empty());
        assert!(replacement.take_queued().is_empty());
        let next = routed("<message to='alice@localhost/desk' id='next'/>").await?;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[],
                Box::new(|targets| {
                    assert_eq!(targets, ["alice@localhost/desk"]);
                    Ok(vec![next])
                }),
            )
            .await?;
        let fresh = replacement.take_queued();
        assert_eq!(fresh.len(), 1);
        assert_eq!(fresh[0].stanza.resolve()?.id()?, Some("next"));
        drop((replacement, old));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn copies_skip_sessions_that_change_before_delivery() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let limit = NonZeroUsize::MIN.saturating_add(7);
        let mut registrations = Vec::new();
        for resource in ["disabled", "rebound", "ended", "closed", "gone", "steady"] {
            let (outbound, inbound) = async_channel::bounded(2);
            let registration = shard.register(
                account.clone(),
                Some(resource.into()),
                limit,
                outbound,
                inbound,
                test_router(),
            )?;
            shard.tag(&account, resource, registration.token, SessionTag::Carbons)?;
            registrations.push(registration);
        }
        let targets = shard.tagged_sessions(&account, SessionTag::Carbons, &[]);
        assert_eq!(targets.len(), 6);
        let mut copies = Vec::new();
        for (resource, token) in targets {
            let stanza = routed(&format!(
                "<message to='alice@localhost/{resource}' id='copy'/>"
            ))
            .await?;
            copies.push((resource, token, stanza));
        }
        let disabled = &registrations[0];
        assert!(
            shard
                .change_tag(
                    &account,
                    "disabled",
                    disabled.token,
                    TagChange::Remove(SessionTag::Carbons)
                )?
                .is_empty()
        );
        shard.cleanup(&account, "rebound", registrations[1].token);
        let (outbound, inbound) = async_channel::bounded(2);
        let replacement = shard.register(
            account.clone(),
            Some("rebound".into()),
            limit,
            outbound,
            inbound,
            test_router(),
        )?;
        assert_ne!(replacement.token, registrations[1].token);
        shard.tag(&account, "rebound", replacement.token, SessionTag::Carbons)?;
        shard.cleanup(&account, "gone", registrations[4].token);
        let (outbound, inbound) = async_channel::bounded(2);
        let late = shard.register(
            account.clone(),
            Some("late".into()),
            limit,
            outbound,
            inbound,
            test_router(),
        )?;
        shard.tag(&account, "late", late.token, SessionTag::Carbons)?;
        registrations[2].alive.store(false, Ordering::Release);
        registrations[3].links.inbound.close();
        shard.deliver_copies(&account, SessionTag::Carbons, copies);
        for registration in &registrations {
            let queued = registration.take_queued();
            if registration.resource() == "steady" {
                assert_eq!(queued.len(), 1);
                assert_eq!(queued[0].stanza.resolve()?.id()?, Some("copy"));
            } else {
                assert!(queued.is_empty(), "{}", registration.resource());
            }
        }
        for registration in &registrations[1..5] {
            assert_eq!(
                registration.wait_retired().await?.cause,
                RetireCause::Evicted
            );
            assert!(!registration.liveness().is_alive());
            if registration.resource() != "rebound" {
                assert!(!shard.accounts[account.as_str()].contains_key(registration.resource()));
            }
        }
        assert!(replacement.take_queued().is_empty());
        assert!(late.take_queued().is_empty());
        assert!(replacement.liveness().is_alive());
        assert!(late.liveness().is_alive());
        assert_eq!(shard.session_count(), shard.counted_sessions());
        Ok(())
    })
}

#[test]
fn copies_never_reach_another_account() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob_jid = Jid::parse_in("bob@localhost", &mut arena)?;
        let bob = AccountKey::try_from(bob_jid.resolve(&arena)?)?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let mut mailboxes = Vec::new();
        let mut retirements = Vec::new();
        for owner in [&alice, &bob] {
            for (resource, token) in [("desk", 1), ("phone", 2)] {
                let (mailbox, retirement) =
                    retirement_session(&mut shard, owner, resource, token, None);
                shard.tag(owner, resource, token, SessionTag::Carbons)?;
                mailboxes.push(mailbox);
                retirements.push(retirement);
            }
        }
        let targets = shard.tagged_sessions(&alice, SessionTag::Carbons, &[SessionId::new(1)]);
        assert_eq!(targets, vec![(Box::<str>::from("phone"), 2)]);
        let stanza = routed("<message to='alice@localhost/phone'/>").await?;
        shard.deliver_copies(
            &alice,
            SessionTag::Carbons,
            vec![("phone".into(), 2, stanza)],
        );
        for (index, mailbox) in mailboxes.iter().enumerate() {
            assert_eq!(mailbox.len(), usize::from(index == 1));
        }
        Ok(())
    })
}

#[test]
fn tagged_copy_snapshots_skip_dead_and_closed_sessions_without_mutation()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let (dead, _dead_retired) = retirement_session(&mut shard, &account, "dead", 1, None);
        let (closed, _closed_retired) = retirement_session(&mut shard, &account, "closed", 2, None);
        for (resource, token) in [("dead", 1), ("closed", 2)] {
            shard.tag(&account, resource, token, SessionTag::Carbons)?;
        }
        shard.accounts[account.as_str()]["dead"]
            .alive
            .store(false, Ordering::Release);
        closed.close();
        let targets = shard.tagged_sessions(&account, SessionTag::Carbons, &[]);
        assert!(targets.is_empty());
        assert_eq!(targets.capacity(), 0);
        assert_eq!(shard.accounts[account.as_str()].len(), 2);
        assert!(dead.is_empty());
        Ok(())
    })
}

#[test]
fn change_tag_inserts_and_removes_idempotently() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let (outbound, inbound) = async_channel::bounded(4);
        let registration = shard.register(
            account.clone(),
            Some("desk".into()),
            NonZeroUsize::MIN,
            outbound,
            inbound,
            test_router(),
        )?;
        shard.tag(&account, "desk", registration.token, SessionTag::Interested)?;
        let push = routed("<presence to='alice@localhost' id='push'/>").await?;
        for (change, enabled) in [
            (TagChange::Insert(SessionTag::Carbons), true),
            (TagChange::Insert(SessionTag::Carbons), true),
            (TagChange::Remove(SessionTag::Carbons), false),
            (TagChange::Remove(SessionTag::Carbons), false),
            (TagChange::Insert(SessionTag::Carbons), true),
            (TagChange::Remove(SessionTag::Carbons), false),
        ] {
            assert!(
                shard
                    .change_tag(&account, "desk", registration.token, change)?
                    .is_empty()
            );
            shard.deliver_presence_to_tagged(SessionTag::Carbons, push.clone())?;
            let queued = registration.take_queued();
            assert_eq!(queued.len(), usize::from(enabled));
            if enabled {
                assert_eq!(queued[0].stanza.resolve()?.id()?, Some("push"));
            }
            assert!(
                shard.accounts[account.as_str()]["desk"]
                    .tags
                    .contains(SessionTag::Interested)
            );
        }
        Ok(())
    })
}

#[test]
fn change_tag_returns_entries_admitted_before_the_change() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for change in [
            TagChange::Insert(SessionTag::Carbons),
            TagChange::Remove(SessionTag::Carbons),
        ] {
            let account = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let (outbound, inbound) = async_channel::bounded(4);
            let registration = shard.register(
                account.clone(),
                Some("desk".into()),
                NonZeroUsize::MIN,
                outbound,
                inbound,
                test_router(),
            )?;
            shard.tag(&account, "desk", registration.token, SessionTag::Carbons)?;
            for id in ["first", "second"] {
                shard.deliver(
                    routed(&format!("<message to='alice@localhost/desk' id='{id}'/>")).await?,
                    false,
                    None,
                )?;
            }
            let queued = shard.change_tag(&account, "desk", registration.token, change)?;
            assert_eq!(queued.len(), 2);
            assert_eq!(queued[0].stanza.resolve()?.id()?, Some("first"));
            assert_eq!(queued[1].stanza.resolve()?.id()?, Some("second"));
            assert!(registration.links.inbound.is_empty());
            shard.deliver(
                routed("<message to='alice@localhost/desk' id='after'/>").await?,
                false,
                None,
            )?;
            let after = registration.take_queued();
            assert_eq!(after.len(), 1);
            assert_eq!(after[0].stanza.resolve()?.id()?, Some("after"));
        }
        Ok(())
    })
}

#[test]
fn change_tag_rejects_stale_tokens_and_retired_sessions() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for state in ["stale", "missing", "retired", "removed"] {
            for change in [
                TagChange::Insert(SessionTag::Carbons),
                TagChange::Remove(SessionTag::Carbons),
            ] {
                let account = account()?;
                let mut shard = Shard::<GlobalChunkAllocator>::new();
                let (outbound, inbound) = async_channel::bounded(4);
                let registration = shard.register(
                    account.clone(),
                    Some("desk".into()),
                    NonZeroUsize::MIN,
                    outbound,
                    inbound,
                    test_router(),
                )?;
                shard.tag(&account, "desk", registration.token, SessionTag::Interested)?;
                if matches!(change, TagChange::Remove(_)) {
                    shard.tag(&account, "desk", registration.token, SessionTag::Carbons)?;
                }
                let tags = shard.accounts[account.as_str()]["desk"].tags;
                shard.deliver(
                    routed("<message to='alice@localhost/desk' id='queued'/>").await?,
                    false,
                    None,
                )?;
                match state {
                    "retired" => registration.alive.store(false, Ordering::Release),
                    "removed" => shard.remove(
                        account.as_str(),
                        "desk",
                        registration.token,
                        RetireCause::Evicted,
                    ),
                    _ => {}
                }
                let token = registration.token + u64::from(state == "stale");
                let resource = if state == "missing" { "absent" } else { "desk" };
                assert!(matches!(
                    shard.change_tag(&account, resource, token, change),
                    Err(RouterError::NotFound)
                ));
                if state == "removed" {
                    assert!(!shard.accounts.contains_key(account.as_str()));
                } else {
                    assert_eq!(shard.accounts[account.as_str()]["desk"].tags, tags);
                }
                let queued = registration.take_queued();
                assert_eq!(queued.len(), 1);
                assert_eq!(queued[0].stanza.resolve()?.id()?, Some("queued"));
            }
        }
        Ok(())
    })
}

#[test]
fn invalid_target_forms_fail_without_touching_a_shard() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {

        let router = test_router();
        for target in [
            "",
            " to='localhost'",
            " to='localhost/desk'",
            " to='alice@localhost'",
        ] {
            let xml = format!("<presence type='error'{target}><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
            assert_eq!(
                router
                    .deliver_full_or_chat_fallback(routed(&xml).await?, false, None, None)
                    .now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
            assert_eq!(
                router
                    .deliver_iq_request(routed(&xml).await?, false, None)
                    .now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
        }
        for target in [
            "",
            " to='localhost'",
            " to='localhost/desk'",
            " to='alice@localhost/desk'",
        ] {
            let xml = format!("<presence type='error'{target}><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
            assert_eq!(
                router.deliver_bare(routed(&xml).await?, None).now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
            assert_eq!(
                router
                    .deliver_presence(routed(&xml).await?)
                    .now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
            assert_eq!(
                router
                    .deliver_presence_error(routed(&xml).await?)
                    .now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
            assert_eq!(
                router
                    .deliver_presence_to_tagged(SessionTag::Interested, routed(&xml).await?)
                    .now_or_never(),
                Some(Err(RouterError::InvalidTarget))
            );
        }
        assert_eq!(
            router
                .deliver_presence_error(routed("<presence to='alice@localhost'/>").await?)
                .now_or_never(),
            Some(Err(RouterError::InvalidTarget))
        );
        Ok(())
    })
}

#[test]
fn closing_selected_bare_recipient_rechecks_eligibility_without_retrying_a_sibling()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for kind in ["normal", "chat"] {
            for eligible_sibling in [false, true] {
                let mut sessions = HashMap::new();
                let mut receivers = Vec::new();
                for (token, resource, priority) in [
                    (1, "selected", Some(1)),
                    (2, "sibling", eligible_sibling.then_some(0)),
                ] {
                    let (outbound, inbound) = async_channel::bounded(1);
                    let (retired, _) = oneshot::channel();
                    sessions.insert(
                        resource.into(),
                        Session {
                            token,
                            alive: Arc::new(AtomicBool::new(true)),
                            outbound: MailboxSender::with_private_metrics(outbound),
                            inbound: inbound.clone(),
                            priority,
                            tags: SessionTags::default(),
                            presence: None,
                            unavailable: None,
                            directed: Vec::new(),
                            withdrawn: Vec::new(),
                            blocked: Default::default(),
                            retired,
                        },
                    );
                    receivers.push(inbound);
                }
                let selected = &sessions["selected"];
                assert!(selected.accepts_bare_message());
                receivers[0].close();
                let stanza =
                    routed(&format!("<message to='alice@localhost' type='{kind}'/>")).await?;
                assert_eq!(
                    enqueue_bare_message(&sessions, selected, stanza, None),
                    Err(if eligible_sibling {
                        RouterError::NotFound
                    } else {
                        RouterError::Offline
                    })
                );
                assert!(receivers[1].is_empty());
            }
        }
        Ok(())
    })
}

#[test]
fn headline_prefers_success_then_busy_and_keeps_closed_sessions() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let mut sessions = HashMap::new();
        let mut receivers = Vec::new();
        for (token, resource) in [(1, "ready"), (2, "full"), (3, "closed")] {
            let (outbound, inbound) = async_channel::bounded(1);
            let (retired, _) = oneshot::channel();
            sessions.insert(
                resource.into(),
                Session {
                    token,
                    alive: Arc::new(AtomicBool::new(true)),
                    outbound: MailboxSender::with_private_metrics(outbound),
                    inbound: inbound.clone(),
                    priority: Some(0),
                    tags: SessionTags::default(),
                    presence: None,
                    unavailable: None,
                    directed: Vec::new(),
                    withdrawn: Vec::new(),
                    blocked: Default::default(),
                    retired,
                },
            );
            receivers.push(inbound);
        }
        let stanza = routed("<message to='alice@localhost' type='headline'/>").await?;
        assert!(
            sessions["full"]
                .outbound
                .try_send(MailboxEntry::new(stanza.clone()))
                .is_ok()
        );
        receivers[2].close();
        shard.accounts.insert(account.as_str().into(), sessions);

        assert_eq!(
            shard.deliver_bare(stanza.clone(), false, None),
            Ok(Admitted::One(SessionId::new(1)))
        );
        let delivery = receivers[0].try_recv()?;
        assert_eq!(
            delivery.stanza.resolve()?.stanza_type(),
            StanzaType::Message(MessageType::Headline)
        );
        assert_eq!(receivers[1].len(), 1);
        receivers[0].close();
        assert_eq!(
            shard.deliver_bare(stanza.clone(), false, None),
            Err(RouterError::Busy)
        );
        receivers[1].close();
        assert_eq!(
            shard.deliver_bare(stanza, false, None),
            Err(RouterError::Offline)
        );
        let sessions = &shard.accounts[account.as_str()];
        assert_eq!(sessions.len(), 3);
        assert!(
            sessions
                .values()
                .all(|session| session.alive.load(Ordering::Acquire))
        );
        Ok(())
    })
}

#[test]
fn full_normal_delivery_linearizes_at_exact_resource_binding_and_disconnect()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for sibling_priority in [None, Some(-1), Some(0)] {
            for closed in [false, true] {
                let account = account()?;
                let mut shard = Shard::<GlobalChunkAllocator>::new();

                let limit = NonZeroUsize::new(2).ok_or("zero resource limit")?;
                let (outbound, inbound) = async_channel::bounded(64);
                let sibling = shard.register(
                    account.clone(),
                    Some("phone".into()),
                    limit,
                    outbound,
                    inbound,
                    test_router(),
                )?;
                shard
                    .accounts
                    .get_mut(account.as_str())
                    .ok_or("missing account")?
                    .get_mut("phone")
                    .ok_or("missing sibling")?
                    .priority = sibling_priority;
                let stanza = routed("<message to='alice@localhost/desk' type='normal'/>").await?;
                assert_eq!(
                    shard.deliver(stanza.clone(), true, None),
                    Err(RouterError::NotFound)
                );
                let (outbound, inbound) = async_channel::bounded(64);
                let desk = shard.register(
                    account.clone(),
                    Some("desk".into()),
                    limit,
                    outbound,
                    inbound,
                    test_router(),
                )?;
                for priority in [None, Some(-1)] {
                    shard
                        .accounts
                        .get_mut(account.as_str())
                        .ok_or("missing account")?
                        .get_mut("desk")
                        .ok_or("missing resource")?
                        .priority = priority;
                    assert!(shard.deliver(stanza.clone(), true, None).is_ok());
                    let delivered = desk.links.inbound.try_recv()?;
                    assert_eq!(
                        delivered
                            .stanza
                            .resolve()?
                            .to()?
                            .ok_or("missing target")?
                            .as_str(),
                        "alice@localhost/desk"
                    );
                }
                if closed {
                    desk.links.inbound.close();
                } else {
                    desk.alive.store(false, Ordering::Release);
                }
                assert_eq!(
                    shard.deliver(stanza.clone(), true, None),
                    Err(RouterError::NotFound)
                );
                assert_eq!(
                    shard.deliver(stanza, true, None),
                    Err(RouterError::NotFound)
                );
                assert!(sibling.take_queued().is_empty());
                assert!(!shard.accounts[account.as_str()].contains_key("desk"));
            }
        }
        Ok(())
    })
}

#[test]
fn account_resources_lists_live_sessions_sorted_with_availability() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let limit = NonZeroUsize::MIN.saturating_add(2);
        let mut registrations = Vec::with_capacity(3);
        for resource in ["phone", "desk", "tablet"] {
            let (outbound, inbound) = async_channel::bounded(64);
            registrations.push(shard.register(
                account.clone(),
                Some(resource.into()),
                limit,
                outbound,
                inbound,
                test_router(),
            )?);
        }
        shard.presence(
            &account,
            "desk",
            registrations[1].token,
            Some(0),
            routed("<presence from='alice@localhost/desk'/>").await?,
            None,
        )?;
        registrations[2].alive.store(false, Ordering::Release);
        assert_eq!(
            shard.account_resources(&account),
            [
                BoundResource {
                    resource: "desk".into(),
                    available: true
                },
                BoundResource {
                    resource: "phone".into(),
                    available: false
                },
            ]
        );
        let mut arena = Arena::try_new(Default::default())?;
        let unknown = Jid::parse_in("unknown@localhost", &mut arena)?;
        let unknown = AccountKey::try_from(unknown.resolve(&arena)?)?;
        assert!(shard.account_resources(&unknown).is_empty());
        registrations[0].links.inbound.close();
        assert_eq!(
            shard.account_resources(&account),
            [BoundResource {
                resource: "desk".into(),
                available: true
            }]
        );
        Ok(())
    })
}

#[test]
fn resource_match_ignores_dead_and_closed_sessions() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for closed in [false, true] {
            let account = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();

            let (outbound, inbound) = async_channel::bounded(64);
            let registration = shard.register(
                account.clone(),
                Some("desk".into()),
                NonZeroUsize::MIN,
                outbound,
                inbound,
                test_router(),
            )?;
            if closed {
                registration.links.inbound.close();
            } else {
                registration.alive.store(false, Ordering::Release);
            }
            assert_eq!(shard.resource_match(&account, "desk"), None);
        }
        Ok(())
    })
}

#[test]
fn a_registration_dropped_by_a_panic_is_released_afterwards() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let router = test_router();
        let desk = router
            .register(&account, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let caught = catch_unwind(AssertUnwindSafe(move || {
            let _held = desk;
            panic!("deliberate");
        }));
        assert!(caught.is_err());
        let index = router.shard_index(account.as_str());
        assert!(
            router
                .with_shard(index, |shard| shard
                    .accounts
                    .get(account.as_str())
                    .is_some_and(|sessions| sessions.contains_key("desk")))
                .await?
        );
        release_deferred();
        assert!(
            !router
                .with_shard(index, |shard| shard
                    .accounts
                    .get(account.as_str())
                    .is_some_and(|sessions| sessions.contains_key("desk")))
                .await?
        );
        Ok(())
    })
}

#[test]
fn a_busy_shard_defers_registration_cleanup_to_its_next_operation() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let router = test_router();
        let desk = router
            .register(&account, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let index = router.shard_index(account.as_str());
        let guard = router.inner.slots[index].shard.lock().await;
        drop(desk);
        assert_eq!(router.inner.slots[index].pending.lock().len(), 1);
        drop(guard);
        assert_eq!(router.resource_match(&account, "desk").await?, None);
        assert!(router.inner.slots[index].pending.lock().is_empty());
        assert!(
            !router
                .with_shard(index, |shard| shard.accounts.contains_key(account.as_str()))
                .await?
        );
        Ok(())
    })
}

#[test]
fn full_delivery_removes_stale_session_and_broadcasts_unavailable() -> Result<(), Box<dyn Error>> {
    for xml in [
        "<message to='alice@localhost/desk'/>",
        "<presence from='bob@localhost/desk' to='alice@localhost/desk' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>",
    ] {
        Runtime::new()?.block_on(async {
            let account = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();

            let (desk_outbound, desk_inbound) = async_channel::bounded(64);
            let desk = shard.register(
                account.clone(),
                Some("desk".into()),
                NonZeroUsize::new(2).ok_or("zero resource limit")?,
                desk_outbound,
                desk_inbound,
                test_router(),
            )?;
            let (phone_outbound, phone_inbound) = async_channel::bounded(64);
            let phone = shard.register(
                account.clone(),
                Some("phone".into()),
                NonZeroUsize::new(2).ok_or("zero resource limit")?,
                phone_outbound,
                phone_inbound,
                test_router(),
            )?;
            let became_available = shard.presence(
                &account,
                "desk",
                desk.token,
                Some(0),
                routed("<presence from='alice@localhost/desk'/>").await?,
                Some(routed("<presence from='alice@localhost/desk' type='unavailable'/>").await?),
            )?;
            assert!(became_available.availability.became_available());
            assert!(became_available.siblings.is_empty());
            let became_available = shard.presence(
                &account,
                "phone",
                phone.token,
                Some(0),
                routed("<presence from='alice@localhost/phone'/>").await?,
                None,
            )?;
            assert!(became_available.availability.became_available());
            assert_eq!(became_available.siblings.len(), 1);
            if desk.recv().await.is_none() {
                return Err("missing peer presence".into());
            }

            drop(desk);
            assert_eq!(
                shard.deliver(routed(xml).await?, false, None),
                Err(RouterError::NotFound)
            );
            let Some(unavailable) = phone.recv().await else {
                return Err("missing unavailable".into());
            };
            assert_eq!(
                unavailable.stanza.resolve()?.stanza_type(),
                StanzaType::Presence(PresenceType::Unavailable)
            );
            assert!(!shard.accounts[account.as_str()].contains_key("desk"));
            assert!(phone.take_queued().is_empty());
            Ok::<_, Box<dyn Error>>(())
        })?;
    }
    Ok(())
}

fn directed_recipient(text: &str) -> Result<DirectedRecipient, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    Ok(DirectedRecipient::new(
        Jid::parse_in(text, &mut arena)?.resolve(&arena)?,
    ))
}

#[test]
fn directed_presence_limit_counts_exact_recipients_per_resource() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard =
            Shard::with_directed_presence_limit(NonZeroUsize::new(2).ok_or("zero limit")?);

        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        for target in ["bob@localhost", "bob@localhost/desk"] {
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient(target)?,
                true,
            )?;
        }
        shard.record_directed_presence(
            &alice,
            "desk",
            desk.token,
            directed_recipient("bob@localhost")?,
            true,
        )?;
        assert_eq!(
            shard.accounts[alice.as_str()]["desk"].directed[0].as_str(),
            "bob@localhost"
        );
        assert_eq!(shard.accounts[alice.as_str()]["desk"].directed.len(), 2);
        assert_eq!(
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient("carol@localhost")?,
                true
            ),
            Err(RouterError::DirectedPresenceLimit)
        );
        assert_eq!(shard.accounts[alice.as_str()]["desk"].directed.len(), 2);
        shard.record_directed_presence(
            &alice,
            "phone",
            phone.token,
            directed_recipient("carol@localhost")?,
            true,
        )?;
        assert_eq!(shard.accounts[alice.as_str()]["phone"].directed.len(), 1);
        shard.record_directed_presence(
            &alice,
            "desk",
            desk.token,
            directed_recipient("alice@localhost/phone")?,
            true,
        )?;
        shard.record_directed_presence(
            &alice,
            "desk",
            desk.token,
            directed_recipient("unknown@localhost")?,
            false,
        )?;
        assert_eq!(shard.accounts[alice.as_str()]["desk"].directed.len(), 2);
        shard.record_directed_presence(
            &alice,
            "desk",
            desk.token,
            directed_recipient("bob@localhost")?,
            false,
        )?;
        assert!(
            shard.accounts[alice.as_str()]["desk"]
                .directed
                .iter()
                .all(|grant| grant.as_str() != "bob@localhost")
        );
        shard.record_directed_presence(
            &alice,
            "desk",
            desk.token,
            directed_recipient("bob@localhost")?,
            true,
        )?;
        assert_eq!(
            shard.accounts[alice.as_str()]["desk"].directed[1].as_str(),
            "bob@localhost"
        );
        assert_eq!(shard.accounts[alice.as_str()]["desk"].directed.len(), 2);
        Ok(())
    })
}

#[test]
fn recipient_unavailable_releases_directed_presence_limit() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for sender in ["bob@localhost/desk", "bob@localhost"] {
            let alice = account()?;
            let mut shard =
                Shard::with_directed_presence_limit(NonZeroUsize::new(2).ok_or("zero limit")?);

            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for target in ["bob@localhost", "bob@localhost/desk"] {
                shard.record_directed_presence(
                    &alice,
                    "desk",
                    desk.token,
                    directed_recipient(target)?,
                    true,
                )?;
            }
            shard.prune_directed(
                &routed(&format!(
                    "<presence from='{sender}' to='alice@localhost/desk' type='unavailable'/>"
                ))
                .await?,
                None,
            )?;
            assert_eq!(
                shard.accounts[alice.as_str()]["desk"].directed.len(),
                usize::from(sender.contains('/'))
            );
            if sender.contains('/') {
                assert_eq!(
                    shard.accounts[alice.as_str()]["desk"].directed[0].as_str(),
                    "bob@localhost"
                );
            }
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient("bob@localhost/desk")?,
                true,
            )?;
            assert_eq!(
                shard.accounts[alice.as_str()]["desk"]
                    .directed
                    .last()
                    .ok_or("missing grant")?
                    .as_str(),
                "bob@localhost/desk"
            );
        }
        Ok(())
    })
}

const ROOM: &str = "room@conference.localhost";

fn occupant_unavailable(nick: &str, x: &str) -> String {
    format!(
        "<presence from='{ROOM}/{nick}' to='alice@localhost/desk' type='unavailable'>\
         <x xmlns='http://jabber.org/protocol/muc#user'>{x}</x></presence>"
    )
}

fn renamed(from: &str, to: &str) -> String {
    occupant_unavailable(
        from,
        &format!(
            "<item affiliation='none' role='participant' nick='{to}'/>\
             <status code='303'/><status code='110'/>"
        ),
    )
}

fn grants(shard: &Shard<GlobalChunkAllocator>, account: &AccountKey) -> Vec<String> {
    let mut grants: Vec<String> = shard.accounts[account.as_str()]["desk"]
        .directed
        .iter()
        .map(|grant| grant.as_str().to_owned())
        .collect();
    grants.sort();
    grants
}

struct Rename {
    held: &'static [&'static str],
    exchanges: &'static [(&'static str, &'static str)],
    expected: &'static [&'static str],
}

#[test]
fn rename_unavailable_moves_the_grant_to_the_new_nickname() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for Rename {
            held,
            exchanges,
            expected,
        } in [
            Rename {
                held: &["thirdwitch"],
                exchanges: &[("thirdwitch", "oldhag")],
                expected: &["oldhag"],
            },
            Rename {
                held: &["thirdwitch", "oldhag"],
                exchanges: &[("thirdwitch", "oldhag"), ("oldhag", "thirdwitch")],
                expected: &["thirdwitch"],
            },
            Rename {
                held: &["thirdwitch", "oldhag"],
                exchanges: &[
                    ("thirdwitch", "oldhag"),
                    ("oldhag", "thirdwitch"),
                    ("thirdwitch", "oldhag"),
                ],
                expected: &["oldhag"],
            },
            Rename {
                held: &["thirdwitch"],
                exchanges: &[("thirdwitch", "e\u{301}")],
                expected: &["\u{e9}"],
            },
            Rename {
                held: &["oldhag"],
                exchanges: &[("thirdwitch", "crone")],
                expected: &["oldhag"],
            },
        ] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for nick in held {
                shard.record_directed_presence(
                    &alice,
                    "desk",
                    desk.token,
                    directed_recipient(&format!("{ROOM}/{nick}"))?,
                    true,
                )?;
            }
            for (from, to) in exchanges {
                shard.prune_directed(&routed(&renamed(from, to)).await?, None)?;
            }
            let expected: Vec<String> = expected
                .iter()
                .map(|nick| format!("{ROOM}/{nick}"))
                .collect();
            assert_eq!(grants(&shard, &alice), expected, "{held:?} {exchanges:?}");
        }
        Ok(())
    })
}

const LEFT: &str = "<item affiliation='none' role='none'/><status code='110'/>";
const KICKED: &str =
    "<item affiliation='none' role='none'/><status code='307'/><status code='110'/>";

fn grant(
    shard: &mut Shard<GlobalChunkAllocator>,
    account: &AccountKey,
    token: u64,
    nick: &str,
    available: bool,
) -> Result<(), Box<dyn Error>> {
    shard.record_directed_presence(
        account,
        "desk",
        token,
        directed_recipient(&format!("{ROOM}/{nick}"))?,
        available,
    )?;
    Ok(())
}

async fn answer(
    shard: &mut Shard<GlobalChunkAllocator>,
    nick: &str,
    x: &str,
) -> Result<(), Box<dyn Error>> {
    shard.prune_directed(&routed(&occupant_unavailable(nick, x)).await?, None)?;
    Ok(())
}

#[test]
fn answer_to_an_own_unavailable_keeps_a_grant_renewed_before_it_arrives()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let thirdwitch = vec![format!("{ROOM}/thirdwitch")];
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", false)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        assert_eq!(grants(&shard, &alice), thirdwitch);
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert!(grants(&shard, &alice).is_empty());

        grant(&mut shard, &alice, desk.token, "thirdwitch", false)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        assert_eq!(grants(&shard, &alice), thirdwitch);
        Ok(())
    })
}

#[test]
fn answer_before_the_renewal_uses_up_its_mark() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", false)?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        assert!(grants(&shard, &alice).is_empty());
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert!(grants(&shard, &alice).is_empty());
        Ok(())
    })
}

#[test]
fn each_own_unavailable_marks_one_answer_and_the_newest_marks_stay() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let thirdwitch = vec![format!("{ROOM}/thirdwitch")];
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        for available in [false, true, false, true] {
            grant(&mut shard, &alice, desk.token, "thirdwitch", available)?;
        }
        answer(&mut shard, "thirdwitch", LEFT).await?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        assert_eq!(grants(&shard, &alice), thirdwitch);
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert!(grants(&shard, &alice).is_empty());

        let mut shard =
            Shard::with_directed_presence_limit(NonZeroUsize::new(2).ok_or("zero limit")?);
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        for nick in ["oldhag", "thirdwitch", "crone"] {
            grant(&mut shard, &alice, desk.token, nick, false)?;
        }
        for nick in ["oldhag", "crone"] {
            grant(&mut shard, &alice, desk.token, nick, true)?;
        }
        answer(&mut shard, "oldhag", LEFT).await?;
        answer(&mut shard, "crone", LEFT).await?;
        assert_eq!(grants(&shard, &alice), vec![format!("{ROOM}/crone")]);
        Ok(())
    })
}

#[test]
fn broadcast_unavailable_marks_every_withdrawn_grant() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let thirdwitch = vec![format!("{ROOM}/thirdwitch")];
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        let change = shard.presence(
            &alice,
            "desk",
            desk.token,
            None,
            routed("<presence from='alice@localhost/desk' type='unavailable'/>").await?,
            None,
        )?;
        assert_eq!(change.directed.recipients.len(), 1);
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        assert_eq!(grants(&shard, &alice), thirdwitch);
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert!(grants(&shard, &alice).is_empty());
        Ok(())
    })
}

const REFUSED: &str = "<item affiliation='none' role='none'/>\
     <status code='110'/><status code='307'/><status code='333'/>";

#[test]
fn a_refusal_takes_back_the_oldest_presence_and_keeps_a_grant_renewed_since()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for (sent, answers, kept) in [
            (&[true][..], &[REFUSED][..], false),
            (&[true, true], &[REFUSED], true),
            (&[true, true], &[REFUSED, REFUSED], false),
            (&[true, true, true], &[REFUSED, REFUSED], true),
            (&[true, false, true], &[REFUSED], true),
            (&[true, false, true], &[REFUSED, KICKED], false),
            (&[true, true, false, true], &[REFUSED, LEFT], true),
            (&[true, true, false, true], &[REFUSED, LEFT, KICKED], false),
            (&[true, true, false, true], &[REFUSED, REFUSED], true),
            (
                &[true, true, false, true],
                &[REFUSED, REFUSED, KICKED],
                false,
            ),
            (&[false, true], &[REFUSED], false),
            (&[false, true, true], &[REFUSED, KICKED], false),
        ] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for available in sent {
                grant(&mut shard, &alice, desk.token, "thirdwitch", *available)?;
            }
            for x in answers {
                answer(&mut shard, "thirdwitch", x).await?;
            }
            let expected = if kept {
                vec![format!("{ROOM}/thirdwitch")]
            } else {
                Vec::new()
            };
            assert_eq!(grants(&shard, &alice), expected, "{sent:?} {answers:?}");
        }
        Ok(())
    })
}

#[test]
fn a_refusal_before_a_broadcast_unavailable_keeps_a_grant_renewed_since()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        for _ in 0..2 {
            grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        }
        shard.presence(
            &alice,
            "desk",
            desk.token,
            None,
            routed("<presence from='alice@localhost/desk' type='unavailable'/>").await?,
            None,
        )?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        for x in [REFUSED, LEFT] {
            answer(&mut shard, "thirdwitch", x).await?;
            assert_eq!(
                grants(&shard, &alice),
                vec![format!("{ROOM}/thirdwitch")],
                "{x}"
            );
        }
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert!(grants(&shard, &alice).is_empty());
        Ok(())
    })
}

#[test]
fn a_refusal_from_a_bare_address_removes_the_grants_of_its_resources() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        for nick in ["thirdwitch", "thirdwitch", "oldhag"] {
            grant(&mut shard, &alice, desk.token, nick, true)?;
        }
        let refusal = occupant_unavailable("", REFUSED).replace(&format!("{ROOM}/"), ROOM);
        shard.prune_directed(&routed(&refusal).await?, None)?;
        assert!(grants(&shard, &alice).is_empty());
        Ok(())
    })
}

#[test]
fn a_removal_from_the_room_ends_a_grant_renewed_before_it() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for codes in [
            &["110"][..],
            &["110", "301"],
            &["110", "307"],
            &["110", "321"],
            &["110", "322"],
            &["110", "332"],
            &["110", "333"],
        ] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for _ in 0..3 {
                grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
            }
            let statuses: String = codes
                .iter()
                .map(|code| format!("<status code='{code}'/>"))
                .collect();
            let x = format!("<item affiliation='none' role='none'/>{statuses}");
            answer(&mut shard, "thirdwitch", &x).await?;
            assert!(grants(&shard, &alice).is_empty(), "{x}");
        }
        Ok(())
    })
}

const ABOUT_ANOTHER: [&str; 7] = [
    "<item affiliation='none' role='none'/>",
    "<item affiliation='none' role='none'/><status code='307'/>",
    "<item affiliation='none' role='none'/><status code='333'/>",
    "<item affiliation='none' role='participant'/><status code='303'/>",
    "<item affiliation='none' role='participant' nick='oldhag'/><status code='303'/>",
    "<item affiliation='none' role='none'/><status xmlns='urn:example' code='110'/>",
    "<item affiliation='none' role='none'/><destroy xmlns='urn:example'/>",
];

#[test]
fn a_presence_about_another_occupant_leaves_the_mark_to_the_rooms_answer()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for x in ABOUT_ANOTHER {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            let thirdwitch = vec![format!("{ROOM}/thirdwitch")];
            for available in [true, false, true] {
                grant(&mut shard, &alice, desk.token, "thirdwitch", available)?;
            }
            answer(&mut shard, "thirdwitch", x).await?;
            assert_eq!(grants(&shard, &alice), thirdwitch, "before the answer: {x}");
            answer(&mut shard, "thirdwitch", LEFT).await?;
            assert_eq!(grants(&shard, &alice), thirdwitch, "after the answer: {x}");
            answer(&mut shard, "thirdwitch", KICKED).await?;
            assert!(grants(&shard, &alice).is_empty(), "after a kick: {x}");
        }
        Ok(())
    })
}

#[test]
fn the_previous_holders_departure_keeps_a_grant_made_for_its_nickname() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        for x in ABOUT_ANOTHER {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            let crone = vec![format!("{ROOM}/crone")];
            grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
            grant(&mut shard, &alice, desk.token, "thirdwitch", false)?;
            grant(&mut shard, &alice, desk.token, "crone", true)?;
            answer(&mut shard, "crone", x).await?;
            assert_eq!(grants(&shard, &alice), crone, "{x}");
            answer(&mut shard, "thirdwitch", LEFT).await?;
            assert_eq!(grants(&shard, &alice), crone, "{x}");
            answer(&mut shard, "crone", KICKED).await?;
            assert!(grants(&shard, &alice).is_empty(), "{x}");
        }
        Ok(())
    })
}

#[test]
fn a_rename_of_another_occupant_does_not_move_the_grant() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        let anothers = renamed("thirdwitch", "oldhag").replace("<status code='110'/>", "");
        shard.prune_directed(&routed(&anothers).await?, None)?;
        assert_eq!(grants(&shard, &alice), vec![format!("{ROOM}/thirdwitch")]);
        shard.prune_directed(&routed(&renamed("thirdwitch", "oldhag")).await?, None)?;
        assert_eq!(grants(&shard, &alice), vec![format!("{ROOM}/oldhag")]);
        Ok(())
    })
}

#[test]
fn unavailable_without_the_room_payload_uses_up_a_mark_or_removes_the_grant()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for payload in ["", "<x xmlns='http://jabber.org/protocol/muc'/>"] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for available in [true, false, true] {
                grant(&mut shard, &alice, desk.token, "thirdwitch", available)?;
            }
            let unavailable = format!(
                "<presence from='{ROOM}/thirdwitch' to='alice@localhost/desk' type='unavailable'>\
                 {payload}</presence>"
            );
            shard.prune_directed(&routed(&unavailable).await?, None)?;
            assert_eq!(
                grants(&shard, &alice),
                vec![format!("{ROOM}/thirdwitch")],
                "{unavailable}"
            );
            shard.prune_directed(&routed(&unavailable).await?, None)?;
            assert!(grants(&shard, &alice).is_empty(), "{unavailable}");
        }
        Ok(())
    })
}

#[test]
fn a_destruction_without_status_110_uses_up_a_mark_or_removes_the_grant()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        const DESTROYED: &str = "<item affiliation='none' role='none'/>\
             <destroy jid='coven@chat.shakespeare.lit'><reason>Macbeth doth come.</reason></destroy>";
        for (sent, kept) in [(&[true][..], false), (&[true, false, true], true)] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for available in sent {
                grant(&mut shard, &alice, desk.token, "thirdwitch", *available)?;
            }
            answer(&mut shard, "thirdwitch", DESTROYED).await?;
            assert_eq!(!grants(&shard, &alice).is_empty(), kept, "{sent:?}");
            answer(&mut shard, "thirdwitch", DESTROYED).await?;
            assert!(grants(&shard, &alice).is_empty(), "{sent:?}");
        }
        Ok(())
    })
}

#[test]
fn a_presence_about_another_occupant_from_a_bare_address_removes_the_grants_of_its_resources()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for x in ABOUT_ANOTHER {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            for nick in ["thirdwitch", "oldhag"] {
                grant(&mut shard, &alice, desk.token, nick, true)?;
            }
            let bare = occupant_unavailable("", x).replace(&format!("{ROOM}/"), ROOM);
            shard.prune_directed(&routed(&bare).await?, None)?;
            assert!(grants(&shard, &alice).is_empty(), "{x}");
        }
        Ok(())
    })
}

#[test]
fn occupant_unavailable_without_a_rename_removes_the_grant() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for x in [
            "<item affiliation='none' role='none'/><status code='110'/>",
            "<item affiliation='none' role='participant'/><status code='303'/><status code='110'/>",
            "<item affiliation='none' role='participant' nick=''/>\
             <status code='303'/><status code='110'/>",
            "<item affiliation='none' role='participant' nick='oldhag'/>\
             <status code='307'/><status code='110'/>",
            "<status xmlns='urn:example' code='303'/><item nick='oldhag'/><status code='110'/>",
        ] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient(&format!("{ROOM}/thirdwitch"))?,
                true,
            )?;
            shard.prune_directed(&routed(&occupant_unavailable("thirdwitch", x)).await?, None)?;
            assert!(grants(&shard, &alice).is_empty(), "{x}");
        }
        Ok(())
    })
}

#[test]
fn requests_from_other_occupants_are_delivered_while_the_room_grant_lasts()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let router = test_router();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let request = |from: &str| {
            format!(
                "<iq type='get' from='{from}' to='alice@localhost/desk' id='v1'>\
                 <query xmlns='jabber:iq:version'/></iq>"
            )
        };
        let occupant = request(&format!("{ROOM}/firstwitch"));
        let stranger = request("bob@localhost/desk");

        assert_eq!(
            shard.deliver_iq_request(routed(&occupant).await?, false, None),
            Err(RouterError::NotFound),
            "before the join"
        );
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        shard.deliver_iq_request(routed(&occupant).await?, false, None)?;
        assert_eq!(
            shard.deliver_iq_request(routed(&stranger).await?, false, None),
            Err(RouterError::NotFound)
        );
        shard.prune_directed(&routed(&renamed("thirdwitch", "oldhag")).await?, None)?;
        shard.deliver_iq_request(routed(&occupant).await?, false, None)?;

        grant(&mut shard, &alice, desk.token, "oldhag", false)?;
        answer(&mut shard, "oldhag", LEFT).await?;
        assert_eq!(
            shard.deliver_iq_request(routed(&occupant).await?, false, None),
            Err(RouterError::NotFound),
            "after leaving"
        );

        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", false)?;
        grant(&mut shard, &alice, desk.token, "thirdwitch", true)?;
        answer(&mut shard, "thirdwitch", LEFT).await?;
        shard.deliver_iq_request(routed(&occupant).await?, false, None)?;
        answer(&mut shard, "thirdwitch", KICKED).await?;
        assert_eq!(
            shard.deliver_iq_request(routed(&occupant).await?, false, None),
            Err(RouterError::NotFound),
            "after a kick"
        );
        Ok(())
    })
}

#[test]
fn directed_presence_limit_resets_on_withdrawal_and_retirement_without_touching_replacements()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for action in ["unavailable", "disconnect", "evict", "delete", "drop"] {
            let alice = account()?;
            let mut shard = Shard::with_directed_presence_limit(NonZeroUsize::MIN);

            let router = test_router();
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            let token = desk.token;
            shard.record_directed_presence(
                &alice,
                "desk",
                token,
                directed_recipient("bob@localhost")?,
                true,
            )?;
            let mut held = Some(desk);
            match action {
                "unavailable" => {
                    let change = shard.presence(
                        &alice,
                        "desk",
                        token,
                        None,
                        routed("<presence from='alice@localhost/desk' type='unavailable'/>")
                            .await?,
                        None,
                    )?;
                    assert_eq!(change.directed.recipients.len(), 1);
                    assert_eq!(change.directed.recipients[0].as_str(), "bob@localhost");
                    assert!(shard.accounts[alice.as_str()]["desk"].directed.is_empty());
                }
                "disconnect" => {
                    let withdrawal = shard.end_presence(&alice, "desk", token)?;
                    assert_eq!(withdrawal.directed.recipients.len(), 1);
                    assert_eq!(withdrawal.directed.recipients[0].as_str(), "bob@localhost");
                    assert!(shard.accounts[alice.as_str()]["desk"].directed.is_empty());
                }
                "delete" => shard.retire_account(&alice),
                "drop" => {
                    drop(held.take());
                    shard.cleanup(&alice, "desk", token);
                }
                _ => shard.remove(alice.as_str(), "desk", token, RetireCause::Evicted),
            }
            if !matches!(action, "unavailable" | "disconnect") {
                assert!(
                    shard
                        .accounts
                        .get(alice.as_str())
                        .is_none_or(|sessions| !sessions.contains_key("desk")),
                    "{action}"
                );
            }
            let replacement = if action == "unavailable" {
                held.take().ok_or("missing registration")?
            } else {
                register_probe_session(&mut shard, &router, &alice, "desk")?
            };
            assert!(shard.accounts[alice.as_str()]["desk"].directed.is_empty());
            shard.record_directed_presence(
                &alice,
                "desk",
                replacement.token,
                directed_recipient("carol@localhost")?,
                true,
            )?;
            if action != "unavailable" {
                assert_ne!(token, replacement.token);
                assert_eq!(
                    shard.record_directed_presence(
                        &alice,
                        "desk",
                        token,
                        directed_recipient("carol@localhost")?,
                        false
                    ),
                    Err(RouterError::NotFound)
                );
                assert!(matches!(
                    shard.end_presence(&alice, "desk", token),
                    Err(RouterError::NotFound)
                ));
                shard.remove(alice.as_str(), "desk", token, RetireCause::Evicted);
                shard.finish_presence(&alice, token);
            }
            let grants = &shard.accounts[alice.as_str()]["desk"].directed;
            assert_eq!(grants.len(), 1);
            assert_eq!(grants[0].as_str(), "carol@localhost");
            assert_eq!(
                shard.record_directed_presence(
                    &alice,
                    "desk",
                    replacement.token,
                    directed_recipient("dave@localhost")?,
                    true
                ),
                Err(RouterError::DirectedPresenceLimit)
            );
        }
        Ok(())
    })
}

#[test]
fn a_pending_block_withdrawal_survives_a_join_refused_by_the_directed_limit()
-> Result<(), Box<dyn Error>> {
    let alice = account()?;
    let mut shard = Shard::with_directed_presence_limit(NonZeroUsize::MIN);
    let router = test_router();
    let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
    let token = desk.token;
    let room = directed_recipient("room@echo.localhost/a")?;
    let bob = directed_recipient("bob@localhost")?;
    let record = |shard: &mut Shard<GlobalChunkAllocator>, to: &DirectedRecipient| {
        shard.record_directed_presence(&alice, "desk", token, to.clone(), true)
    };
    record(&mut shard, &room)?;
    shard.withdraw_directed_by_block(&alice, |address| address.starts_with("room@"));
    record(&mut shard, &bob)?;
    assert_eq!(
        record(&mut shard, &room),
        Err(RouterError::DirectedPresenceLimit)
    );
    assert_eq!(
        shard.blocked_withdrawals(&alice, "desk", token)?[0].as_str(),
        "room@echo.localhost/a"
    );
    drop(desk);
    Ok(())
}

#[test]
fn blocking_presence_admission_checks_the_full_target_and_never_retires_it()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let account = account()?;
        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let (outbound, inbound) = async_channel::bounded(1);
        let desk = shard.register(
            account.clone(),
            Some("desk".into()),
            limit,
            outbound,
            inbound,
            router.clone(),
        )?;
        let phone = register_probe_session(&mut shard, &router, &account, "phone")?;
        let target = SessionId::new(desk.token);
        let from = "bob@localhost/desk";
        let to = desk.full_jid();
        let stanza = routed(&format!(
            "<presence from='{from}' to='{to}' type='unavailable'/>"
        ))
        .await?;
        assert_eq!(
            shard.deliver_blocking_presence(
                stanza.clone(),
                SessionId::new(phone.token),
                false,
                None
            ),
            Err(RouterError::NotFound)
        );
        assert_eq!(
            shard.deliver_blocking_presence(stanza.clone(), target, true, None),
            Err(RouterError::NotFound)
        );
        let retired = SessionLiveness(Arc::new(AtomicBool::new(false)));
        assert_eq!(
            shard.deliver_blocking_presence(stanza.clone(), target, false, Some(&retired)),
            Err(RouterError::NotFound)
        );
        assert!(desk.take_queued().is_empty());
        shard.deliver_blocking_presence(stanza.clone(), target, false, None)?;
        shard.deliver_blocking_presence(stanza, target, false, None)?;
        assert_eq!(
            router.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        assert!(desk.liveness().is_alive());
        assert_eq!(desk.take_queued().len(), 1);
        assert!(phone.take_queued().is_empty());
        Ok(())
    })
}

#[test]
fn blocking_withdrawal_keeps_pending_directed_grants_until_terminal_delivery()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for evict in [false, true] {
            let alice = account()?;
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let desk = register_probe_session(&mut shard, &test_router(), &alice, "desk")?;
            let peer = "bob@localhost/desk";
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient(peer)?,
                true,
            )?;
            if evict {
                shard.remove(alice.as_str(), "desk", desk.token, RetireCause::Evicted);
            } else {
                shard.end_presence(&alice, "desk", desk.token)?;
            }
            assert!(shard.blocking_presence_sources(&alice, false).is_empty());
            let pending = shard.blocking_presence_sources(&alice, true);
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].resource.as_ref(), "desk");
            assert_eq!(pending[0].directed.len(), 1);
            assert_eq!(pending[0].directed[0].as_str(), peer);
            assert!(!pending[0].published);
            shard.finish_presence(&alice, desk.token);
            assert!(shard.blocking_presence_sources(&alice, true).is_empty());
        }
        Ok(())
    })
}

#[test]
fn committed_directed_unavailable_survives_source_retirement_and_replacement()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for evict in [false, true] {
            let alice = account()?;
            let mut arena = Arena::try_new(Default::default())?;
            let bob_jid = Jid::parse_in("bob@localhost/desk", &mut arena)?.resolve(&arena)?;
            let bob = AccountKey::try_from(bob_jid.bare())?;
            let mut source = Shard::<GlobalChunkAllocator>::new();
            let mut destination = Shard::<GlobalChunkAllocator>::new();

            let router = test_router();
            let (outbound, inbound) = async_channel::bounded(64);
            let desk = source.register(alice.clone(), Some("desk".into()), NonZeroUsize::MIN, outbound, inbound, router.clone())?;
            let (outbound, inbound) = async_channel::bounded(64);
            let observer = destination.register(bob, Some("desk".into()), NonZeroUsize::MIN, outbound, inbound, router.clone())?;
            source.record_directed_presence(&alice, "desk", desk.token, DirectedRecipient::new(bob_jid), true)?;
            let unavailable = routed("<presence from='alice@localhost/desk' to='bob@localhost/desk' type='unavailable'/>").await?;
            source.record_directed_presence(&alice, "desk", desk.token, DirectedRecipient::new(bob_jid), false)?;
            assert!(source.accounts[alice.as_str()]["desk"].directed.is_empty());
            if evict {
                source.remove(alice.as_str(), "desk", desk.token, RetireCause::Evicted);
                let retired = desk.wait_retired().await?;
                assert!(retired.unavailable.is_none());
                assert!(retired.directed.take().ok_or("missing retired withdrawal")?.recipients.is_empty());
            } else {
                let withdrawal = source.end_presence(&alice, "desk", desk.token)?;
                assert!(withdrawal.unavailable.is_none());
                assert!(withdrawal.directed.recipients.is_empty());
            }
            let (outbound, inbound) = async_channel::bounded(64);
            let replacement = source.register(alice.clone(), Some("desk".into()), NonZeroUsize::MIN, outbound, inbound, router.clone())?;
            assert_ne!(replacement.token, desk.token);
            source.record_directed_presence(&alice, "desk", replacement.token, DirectedRecipient::new(bob_jid), true)?;
            destination.deliver(unavailable, false, None)?;
            let delivered = observer.take_queued();
            assert_eq!(delivered.len(), 1);
            assert_eq!(delivered[0].stanza.resolve()?.stanza_type(), StanzaType::Presence(PresenceType::Unavailable));
            source.finish_presence(&alice, desk.token);
            let replacement_state = &source.accounts[alice.as_str()]["desk"];
            assert_eq!(replacement_state.token, replacement.token);
            assert_eq!(replacement_state.directed.len(), 1);
            assert_eq!(replacement_state.directed[0].as_str(), "bob@localhost/desk");
        }
        Ok(())
    })
}
fn register_probe_session(
    shard: &mut Shard<GlobalChunkAllocator>,
    router: &LocalRouterHandle<GlobalChunkAllocator>,
    owner: &AccountKey,
    resource: &str,
) -> Result<Registration<GlobalChunkAllocator>, Box<dyn Error>> {
    let (outbound, inbound) = async_channel::bounded(64);
    Ok(shard.register(
        owner.clone(),
        Some(resource.into()),
        NonZeroUsize::new(4).ok_or("zero limit")?,
        outbound,
        inbound,
        router.clone(),
    )?)
}

#[test]
fn guarded_delivery_from_a_stopped_source_reports_no_session() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let owner = account()?;
        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let source = register_probe_session(&mut shard, &router, &owner, "source")?;
        let target = register_probe_session(&mut shard, &router, &owner, "target")?;
        let liveness = source.liveness();
        let message = routed("<message from='alice@localhost/source' to='alice@localhost/target' type='chat' id='guarded'/>").await?;
        shard.remove(owner.as_str(), "source", source.token, RetireCause::Evicted);
        assert!(!liveness.is_alive());
        let admitted = shard.deliver_with_guard(message, true, || liveness.is_alive(), None)?;
        assert!(admitted.is_none());
        assert!(target.take_queued().is_empty());
        assert!(target.liveness().is_alive());
        Ok(())
    })
}

#[test]
fn iq_admission_checks_source_liveness_at_delivery() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for kind in ["get", "set", "result", "error"] {
            for action in ["unchanged", "drop", "evict", "replace"] {
                let alice = account()?;
                let mut arena = Arena::try_new(Default::default())?;
                let bob = AccountKey::try_from(
                    Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?
                )?;
                let mut source = Shard::<GlobalChunkAllocator>::new();
                let mut destination = Shard::<GlobalChunkAllocator>::new();

                let router = test_router();
                let origin = register_probe_session(&mut source, &router, &alice, "desk")?;
                let target = register_probe_session(&mut destination, &router, &bob, "phone")?;
                let token = origin.token;
                let liveness = origin.liveness();
                let error = if kind == "error" {
                    "<error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>"
                } else {
                    ""
                };
                let stanza = routed(&format!(
                    "<iq type='{kind}' from='alice@localhost/desk' to='bob@localhost/phone' id='queued'><query xmlns='urn:test:iq'/>{error}</iq>"
                )).await?;
                let mut replacement = None;
                match action {
                    "drop" => drop(origin),
                    "evict" => {
                        source.remove(alice.as_str(), "desk", token, RetireCause::Evicted);
                    }
                    "replace" => {
                        source.remove(alice.as_str(), "desk", token, RetireCause::Evicted);
                        replacement = Some(register_probe_session(&mut source, &router, &alice, "desk")?);
                        assert_ne!(replacement.as_ref().ok_or("missing replacement")?.token, token);
                    }
                    _ => {}
                }
                if matches!(kind, "get" | "set") {
                    destination.deliver_iq_request(stanza, true, Some(liveness))?;
                } else {
                    destination.deliver_with_guard(stanza, false, || liveness.is_alive(), None)?;
                }
                assert_eq!(target.take_queued().len(), usize::from(action == "unchanged"), "{kind} {action}");
                drop(replacement);
            }
        }
        Ok(())
    })
}

#[test]
fn probe_replies_enter_the_requester_mailbox() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;

        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        let request = routed("<presence from='bob@localhost/desk' to='alice@localhost' type='probe' id='none'/>").await?;
        let unavailable = shard.probe(&observer.handle(), &request, true)?.ok_or("missing unavailable")?;
        assert_eq!(unavailable.resolve()?.stanza_type(), StanzaType::Presence(PresenceType::Unavailable));
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        let view = replies[0].stanza.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Unavailable));
        assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost");
        assert_eq!(view.to()?.ok_or("missing target")?.as_str(), "bob@localhost/desk");
        assert_eq!(view.id()?, Some("none"));
        assert!(view.child("delay", "urn:xmpp:delay")?.is_none());

        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        shard.presence(&alice, "desk", desk.token, Some(0), routed("<presence from='alice@localhost/desk' id='p'><status>here</status></presence>").await?, None)?;
        let request = routed("<presence from='bob@localhost/desk' to='alice@localhost' type='probe' id='bare'/>").await?;
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        let view = replies[0].stanza.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Available));
        assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost/desk");
        assert_eq!(view.to()?.ok_or("missing target")?.as_str(), "bob@localhost/desk");
        assert_eq!(view.child("status", "jabber:client")?.ok_or("missing status")?.text()?, Some("here"));

        let request = routed("<presence from='bob@localhost/desk' to='alice@localhost/desk' type='probe' id='full'/>").await?;
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        let view = replies[0].stanza.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Available));
        assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost/desk");
        assert_eq!(view.to()?.ok_or("missing target")?.as_str(), "bob@localhost/desk");
        assert_eq!(view.id()?, Some("p"));
        assert!(view.children()?.next().is_none());

        let request = routed("<presence from='bob@localhost/desk' to='alice@localhost' type='probe' id='denied'/>").await?;
        assert!(shard.probe(&observer.handle(), &request, false)?.is_none());
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        let view = replies[0].stanza.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Unsubscribed));
        assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost");
        assert_eq!(view.to()?.ok_or("missing target")?.as_str(), "bob@localhost/desk");
        assert_eq!(view.id()?, Some("denied"));
        Ok(())
    })
}

#[test]
fn full_probes_use_the_selected_resources_latest_optional_presence_id() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        shard.presence(&alice, "phone", phone.token, Some(-1), routed("<presence from='alice@localhost/phone' id='phone'><priority>-1</priority></presence>").await?, None)?;
        for (source_id, expected_id) in [(" id='first'", Some("first")), (" id='latest'", Some("latest")), ("", None)] {
            let presence = routed(&format!("<presence from='alice@localhost/desk'{source_id}><show>away</show><status>private</status><priority>1</priority><x xmlns='urn:test'/></presence>")).await?;
            shard.presence(&alice, "desk", desk.token, Some(1), presence, None)?;
            let updates = phone.take_queued();
            assert_eq!(updates.len(), 1);
            assert_eq!(updates[0].stanza.resolve()?.id()?, expected_id);
            for probe_id in [" id='probe'", ""] {
                for (requester, from, subscribed) in [
                    (&observer, "bob@localhost/desk", true),
                    (&phone, "alice@localhost/phone", false),
                ] {
                    for (resource, id) in [("desk", expected_id), ("phone", Some("phone"))] {
                        let request = routed(&format!("<presence from='{from}' to='alice@localhost/{resource}' type='probe'{probe_id}/>")).await?;
                        assert!(shard.probe(&requester.handle(), &request, subscribed)?.is_none());
                        let replies = requester.take_queued();
                        assert_eq!(replies.len(), 1);
                        let view = replies[0].stanza.resolve()?;
                        assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Available));
                        assert_eq!(view.from()?.ok_or("missing source")?.resourcepart(), Some(resource));
                        assert_eq!(view.to()?.ok_or("missing target")?.as_str(), from);
                        assert_eq!(view.id()?, id);
                        assert!(view.children()?.next().is_none());
                    }
                }
                let request = routed(&format!("<presence from='bob@localhost/desk' to='alice@localhost' type='probe'{probe_id}/>")).await?;
                assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
                let replies = observer.take_queued();
                assert_eq!(replies.len(), 2);
                for reply in replies {
                    let view = reply.stanza.resolve()?;
                    let resource = view.from()?.ok_or("missing source")?.resourcepart().ok_or("missing resource")?;
                    assert_eq!(view.id()?, if resource == "desk" { expected_id } else { Some("phone") });
                    assert!(view.children()?.next().is_some());
                }
            }
            assert!(desk.take_queued().is_empty());
        }
        Ok(())
    })
}

#[test]
fn full_probes_find_connected_resources_without_making_them_available() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        for probe_id in [" id='probe'", ""] {
        for (target, subscribed, kind, from) in [
            ("alice@localhost/desk", true, PresenceType::Available, "alice@localhost/desk"),
            ("alice@localhost", true, PresenceType::Unavailable, "alice@localhost"),
            ("alice@localhost/desk", false, PresenceType::Unsubscribed, "alice@localhost"),
        ] {
            let request = routed(&format!("<presence from='bob@localhost/desk' to='{target}' type='probe'{probe_id}/>")).await?;
            assert_eq!(shard.probe(&observer.handle(), &request, subscribed)?.is_some(), kind == PresenceType::Unavailable);
            let replies = observer.take_queued();
            assert_eq!(replies.len(), 1);
            let view = replies[0].stanza.resolve()?;
            assert_eq!(view.stanza_type(), StanzaType::Presence(kind));
            assert_eq!(view.from()?.ok_or("missing source")?.as_str(), from);
            assert_eq!(view.to()?.ok_or("missing target")?.as_str(), "bob@localhost/desk");
            assert_eq!(view.id()?, if probe_id.is_empty() { None } else { Some("probe") });
            assert!(view.children()?.next().is_none());
        }
        }
        let request = routed("<presence from='alice@localhost/desk' to='alice@localhost/desk' type='probe'/>").await?;
        assert!(shard.probe(&desk.handle(), &request, false)?.is_none());
        let replies = desk.take_queued();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].stanza.resolve()?.stanza_type(), StanzaType::Presence(PresenceType::Available));

        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        shard.presence(&alice, "phone", phone.token, Some(2), routed("<presence from='alice@localhost/phone'><status>private</status><priority>2</priority><x xmlns='urn:test'/></presence>").await?, None)?;
        for target in ["alice@localhost/desk", "alice@localhost"] {
            let request = routed(&format!("<presence from='bob@localhost/desk' to='{target}' type='probe'/>")).await?;
            assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
            let replies = observer.take_queued();
            assert_eq!(replies.len(), 1);
            let view = replies[0].stanza.resolve()?;
            assert_eq!(view.stanza_type(), StanzaType::Presence(PresenceType::Available));
            if target.contains('/') {
                assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost/desk");
                assert!(view.children()?.next().is_none());
            } else {
                assert_eq!(view.from()?.ok_or("missing source")?.as_str(), "alice@localhost/phone");
                assert!(view.child("status", "jabber:client")?.is_some());
            }
        }
        let session = &shard.accounts[alice.as_str()]["desk"];
        assert!(session.presence.is_none());
        assert!(session.priority.is_none());
        assert!(session.directed.is_empty());
        assert!(!session.accepts_bare_message());
        assert!(desk.take_queued().is_empty());
        assert!(phone.take_queued().is_empty());
        Ok(())
    })
}

#[test]
fn full_probes_skip_missing_retired_and_closed_sources() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for action in ["missing", "end", "evict", "drop", "closed", "replace"] {
            let alice = account()?;
            let mut arena = Arena::try_new(Default::default())?;
            let bob =
                AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
            let router = test_router();
            let mut shard = Shard::<GlobalChunkAllocator>::new();
            let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
            let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
            let old = desk.handle();
            let mut replacement = None;
            match action {
                "missing" => shard.cleanup(&alice, "desk", desk.token),
                "end" => {
                    shard.end_presence(&alice, "desk", desk.token)?;
                }
                "evict" => shard.remove(alice.as_str(), "desk", desk.token, RetireCause::Evicted),
                "drop" => drop(desk),
                "closed" => {
                    desk.links.inbound.close();
                }
                "replace" => {
                    shard.remove(alice.as_str(), "desk", desk.token, RetireCause::Evicted);
                    replacement =
                        Some(register_probe_session(&mut shard, &router, &alice, "desk")?);
                    assert_ne!(
                        replacement.as_ref().ok_or("missing replacement")?.token,
                        old.token
                    );
                }
                _ => unreachable!(),
            }
            let request = routed(
                "<presence from='bob@localhost/desk' to='alice@localhost/desk' type='probe'/>",
            )
            .await?;
            assert_eq!(
                shard.probe(&observer.handle(), &request, true)?.is_some(),
                action != "replace"
            );
            let replies = observer.take_queued();
            assert_eq!(replies.len(), 1, "{action}");
            let view = replies[0].stanza.resolve()?;
            let kind = if action == "replace" {
                PresenceType::Available
            } else {
                PresenceType::Unavailable
            };
            assert_eq!(view.stanza_type(), StanzaType::Presence(kind), "{action}");
            assert_eq!(
                view.from()?.ok_or("missing source")?.as_str(),
                "alice@localhost/desk"
            );
            assert!(view.children()?.next().is_none());
            if let Some(replacement) = replacement {
                assert!(replacement.take_queued().is_empty());
            }
        }
        Ok(())
    })
}

#[test]
fn probe_reply_never_reaches_an_ended_requester_or_its_replacement() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for target in ["alice@localhost", "alice@localhost/desk"] {
            for action in ["end", "evict", "drop", "closed_only"] {
                let alice = account()?;
                let mut arena = Arena::try_new(Default::default())?;
                let bob = AccountKey::try_from(
                    Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?,
                )?;

                let router = test_router();
                let mut source = Shard::<GlobalChunkAllocator>::new();
                let mut destination = Shard::<GlobalChunkAllocator>::new();
                let desk = register_probe_session(&mut source, &router, &alice, "desk")?;
                if target == "alice@localhost" {
                    source.presence(
                        &alice,
                        "desk",
                        desk.token,
                        Some(0),
                        routed("<presence from='alice@localhost/desk'/>").await?,
                        None,
                    )?;
                }
                let observer = register_probe_session(&mut destination, &router, &bob, "desk")?;
                let old = observer.handle();
                let old_mailbox = observer.mailbox();
                let replacement = match action {
                    "end" => {
                        destination.end_presence(&bob, "desk", old.token)?;
                        Some(register_probe_session(
                            &mut destination,
                            &router,
                            &bob,
                            "desk",
                        )?)
                    }
                    "evict" => {
                        destination.remove(bob.as_str(), "desk", old.token, RetireCause::Evicted);
                        Some(register_probe_session(
                            &mut destination,
                            &router,
                            &bob,
                            "desk",
                        )?)
                    }
                    "drop" => {
                        drop(observer);
                        None
                    }
                    _ => {
                        observer.links.inbound.close();
                        None
                    }
                };
                assert_eq!(old.liveness.is_alive(), action == "closed_only");
                let request = routed(&format!(
                    "<presence from='bob@localhost/desk' to='{target}' type='probe'/>"
                ))
                .await?;
                assert!(source.probe(&old, &request, true)?.is_none());
                assert!(old_mailbox.take_queued().is_empty());
                if let Some(replacement) = replacement {
                    assert_eq!(replacement.resource(), "desk");
                    assert_ne!(replacement.token, old.token);
                    assert!(replacement.take_queued().is_empty());
                }
            }
        }
        Ok(())
    })
}

#[test]
fn probe_reads_grants_when_it_runs() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;

        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        shard.presence(&alice, "desk", desk.token, Some(0), routed("<presence from='alice@localhost/desk' id='private-broadcast'><status>private</status></presence>").await?, None)?;
        for target in ["alice@localhost", "alice@localhost/desk"] {
        for probe_id in [" id='directed'", ""] {
        let request = routed(&format!("<presence from='bob@localhost/desk' to='{target}' type='probe'{probe_id}/>")).await?;
        for available in [true, false] {
            shard.record_directed_presence(
                &alice,
                "desk",
                desk.token,
                directed_recipient("bob@localhost/desk")?,
                available,
            )?;
            assert!(shard.probe(&observer.handle(), &request, false)?.is_none());
            let replies = observer.take_queued();
            assert_eq!(replies.len(), 1);
            let view = replies[0].stanza.resolve()?;
            let (kind, from) = if available {
                (PresenceType::Available, "alice@localhost/desk")
            } else {
                (PresenceType::Unsubscribed, "alice@localhost")
            };
            assert_eq!(view.stanza_type(), StanzaType::Presence(kind));
            assert_eq!(view.from()?.ok_or("missing source")?.as_str(), from);
            assert_eq!(
                view.to()?.ok_or("missing target")?.as_str(),
                "bob@localhost/desk"
            );
            assert_eq!(view.id()?, if probe_id.is_empty() { None } else { Some("directed") });
            assert!(view.children()?.next().is_none());
        }
        }
        }
        Ok(())
    })
}

#[test]
fn requester_prune_is_limited_to_its_generation() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let mut arena = Arena::try_new(Default::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;

        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        shard.record_directed_presence(
            &bob,
            "desk",
            observer.token,
            directed_recipient("alice@localhost")?,
            true,
        )?;
        let stanza =
            routed("<presence from='alice@localhost' to='bob@localhost/desk' type='unavailable'/>")
                .await?;
        shard.prune_directed(&stanza, Some(observer.token + 1))?;
        assert_eq!(shard.accounts[bob.as_str()]["desk"].directed.len(), 1);
        shard.prune_directed(&stanza, Some(observer.token))?;
        assert!(shard.accounts[bob.as_str()]["desk"].directed.is_empty());
        Ok(())
    })
}

#[test]
fn full_probe_mailbox_preserves_the_requester_and_unavailable_prune() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;

        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let (outbound, inbound) = async_channel::bounded(1);
        let observer = shard.register(
            bob.clone(),
            Some("desk".into()),
            NonZeroUsize::MIN,
            outbound,
            inbound,
            router.clone(),
        )?;
        let queued =
            routed("<presence from='carol@localhost/desk' to='bob@localhost/desk' id='queued'/>")
                .await?;
        shard.accounts[bob.as_str()]["desk"]
            .outbound
            .try_send(MailboxEntry::new(queued))?;
        shard.record_directed_presence(
            &bob,
            "desk",
            observer.token,
            directed_recipient("alice@localhost")?,
            true,
        )?;
        let request =
            routed("<presence from='bob@localhost/desk' to='alice@localhost' type='probe'/>")
                .await?;
        let unavailable = shard
            .probe(&observer.handle(), &request, true)?
            .ok_or("missing unavailable prune")?;
        shard.prune_directed(&unavailable, Some(observer.token + 1))?;
        assert_eq!(shard.accounts[bob.as_str()]["desk"].directed.len(), 1);
        shard.prune_directed(&unavailable, Some(observer.token))?;
        assert!(shard.accounts[bob.as_str()]["desk"].directed.is_empty());
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        for session in [&desk, &phone] {
            shard.presence(
                &alice,
                session.resource(),
                session.token,
                Some(0),
                routed(&format!("<presence from='{}'/>", session.full_jid())).await?,
                None,
            )?;
        }
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        assert!(observer.liveness().is_alive());
        assert!(!observer.links.inbound.is_closed());
        let queued = observer.take_queued();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].stanza.resolve()?.id()?, Some("queued"));
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        assert_eq!(observer.take_queued().len(), 1);
        let quiet = register_probe_session(&mut shard, &router, &alice, "quiet")?;
        let queued =
            routed("<presence from='carol@localhost/desk' to='bob@localhost/desk' id='queued'/>")
                .await?;
        shard.accounts[bob.as_str()]["desk"]
            .outbound
            .try_send(MailboxEntry::new(queued))?;
        let request =
            routed("<presence from='bob@localhost/desk' to='alice@localhost/quiet' type='probe'/>")
                .await?;
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        assert!(observer.liveness().is_alive());
        assert!(!observer.links.inbound.is_closed());
        let queued = observer.take_queued();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].stanza.resolve()?.id()?, Some("queued"));
        assert!(shard.probe(&observer.handle(), &request, true)?.is_none());
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        let view = replies[0].stanza.resolve()?;
        assert_eq!(
            view.stanza_type(),
            StanzaType::Presence(PresenceType::Available)
        );
        assert_eq!(
            view.from()?.ok_or("missing source")?.as_str(),
            "alice@localhost/quiet"
        );
        assert!(view.children()?.next().is_none());
        assert!(quiet.take_queued().is_empty());
        Ok(())
    })
}

#[test]
fn probe_unavailable_cache_is_bounded_and_does_not_invent_history() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;

        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        let request = routed(
            "<presence from='bob@localhost/desk' to='alice@localhost' type='probe' id='offline'/>",
        )
        .await?;
        shard.probe(&observer.handle(), &request, true)?;
        let first = observer.take_queued().pop().ok_or("missing reply")?;
        assert!(first.stanza.resolve()?.children()?.next().is_none());
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        let available = routed("<presence from='alice@localhost/desk'/>").await?;
        let unavailable =
            routed("<presence from='alice@localhost/desk' type='unavailable'/>").await?;
        shard.presence(
            &alice,
            "desk",
            desk.token,
            Some(0),
            available.clone(),
            Some(unavailable.clone()),
        )?;
        shard.presence(
            &alice,
            "phone",
            phone.token,
            Some(0),
            available.clone(),
            Some(unavailable.clone()),
        )?;
        shard.end_presence(&alice, "desk", desk.token)?;
        assert!(shard.last_unavailable.is_empty());
        shard.end_presence(&alice, "phone", phone.token)?;
        let at = shard.last_unavailable[0].1.at;
        shard.probe(&observer.handle(), &request, true)?;
        let offline = observer.take_queued().pop().ok_or("missing reply")?;
        assert!(
            offline
                .stanza
                .resolve()?
                .child("delay", "urn:xmpp:delay")?
                .is_some()
        );
        shard.record_last_unavailable(alice.as_str());
        assert_eq!(shard.last_unavailable[0].1.at, at);
        for index in 0..LAST_UNAVAILABLE_PER_SHARD {
            shard.record_last_unavailable(&format!("user{index}@localhost"));
        }
        assert_eq!(shard.last_unavailable.len(), LAST_UNAVAILABLE_PER_SHARD);
        shard.probe(&observer.handle(), &request, true)?;
        let evicted = observer.take_queued().pop().ok_or("missing reply")?;
        assert!(
            evicted
                .stanza
                .resolve()?
                .child("delay", "urn:xmpp:delay")?
                .is_none()
        );
        shard.record_last_unavailable(alice.as_str());
        let replacement = register_probe_session(&mut shard, &router, &alice, "desk")?;
        shard.presence(
            &alice,
            "desk",
            replacement.token,
            Some(0),
            available.clone(),
            Some(unavailable),
        )?;
        assert!(
            !shard
                .last_unavailable
                .iter()
                .any(|(known, _)| known.as_ref() == alice.as_str())
        );
        drop(replacement);
        shard.remove(
            alice.as_str(),
            "desk",
            shard.accounts[alice.as_str()]["desk"].token,
            RetireCause::Evicted,
        );
        assert!(
            shard
                .last_unavailable
                .iter()
                .any(|(known, _)| known.as_ref() == alice.as_str())
        );
        shard.retire_account(&alice);
        assert!(
            !shard
                .last_unavailable
                .iter()
                .any(|(known, _)| known.as_ref() == alice.as_str())
        );
        Ok(())
    })
}

fn retirement_session(
    shard: &mut Shard<GlobalChunkAllocator>,
    account: &AccountKey,
    resource: &str,
    token: u64,
    unavailable: Option<RoutedStanza<GlobalChunkAllocator>>,
) -> (
    Receiver<MailboxEntry<GlobalChunkAllocator>>,
    oneshot::Receiver<Retired<GlobalChunkAllocator>>,
) {
    let (outbound, inbound) = async_channel::bounded(1);
    let (retired, retirement) = oneshot::channel();
    shard
        .accounts
        .entry(account.as_str().into())
        .or_default()
        .insert(
            resource.into(),
            Session {
                token,
                alive: Arc::new(AtomicBool::new(true)),
                outbound: MailboxSender::with_private_metrics(outbound),
                inbound: inbound.clone(),
                priority: Some(0),
                tags: SessionTags::default(),
                presence: unavailable.clone(),
                unavailable,
                directed: Vec::new(),
                withdrawn: Vec::new(),
                blocked: Default::default(),
                retired,
            },
        );
    (inbound, retirement)
}

#[test]
fn retiring_push_families_distinguish_full_and_closed_mailboxes() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for family in ["presence", "end", "cascade", "selected", "tagged"] {
            for full in [true, false] {
                let account = account()?;
                let mut shard = Shard::new();
                let unavailable =
                    routed("<presence from='alice@localhost/root' type='unavailable'/>").await?;
                let (_root_inbound, _root_retired) =
                    retirement_session(&mut shard, &account, "root", 1, Some(unavailable.clone()));
                let (inbound, retirement) =
                    retirement_session(&mut shard, &account, "recipient", 2, None);
                let stanza = routed(
                    "<presence from='alice@localhost/root' to='alice@localhost' type='unavailable'/>",
                )
                .await?;
                if full {
                    shard.accounts[account.as_str()]["recipient"]
                        .outbound
                        .try_send(MailboxEntry::new(stanza.clone()))?;
                } else {
                    inbound.close();
                }
                match family {
                    "presence" => {
                        shard.presence(&account, "root", 1, Some(0), stanza, Some(unavailable))?;
                    }
                    "end" => {
                        shard.end_presence(&account, "root", 1)?;
                    }
                    "cascade" => shard.cleanup(&account, "root", 1),
                    "selected" => assert_eq!(
                        shard.deliver_presence_where(stanza, |session| session.token == 2),
                        Err(if full {
                            RouterError::Busy
                        } else {
                            RouterError::NotFound
                        })
                    ),
                    "tagged" => {
                        shard.tag(&account, "recipient", 2, SessionTag::Interested)?;
                        let push =
                            routed("<iq to='alice@localhost/recipient' type='set' id='push'><query xmlns='jabber:iq:roster'/></iq>")
                                .await?;
                        shard.deliver_to_tagged(&account, SessionTag::Interested, &mut |_| {
                            Ok(push.clone())
                        })?;
                    }
                    _ => unreachable!(),
                }
                let retired = retirement.await?;
                if full {
                    assert_eq!(retired.cause, RetireCause::MailboxOverflow, "{family}");
                    assert_eq!(inbound.len(), 1);
                } else {
                    assert_eq!(retired.cause, RetireCause::Evicted, "{family}");
                }
            }
        }
        Ok(())
    })
}

#[test]
fn cascade_mailbox_failures_keep_independent_causes() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        for overflow_root in [true, false] {
            let account = account()?;
            let mut shard = Shard::new();
            let unavailable =
                routed("<presence from='alice@localhost/root' type='unavailable'/>").await?;
            let (root_inbound, root_retirement) =
                retirement_session(&mut shard, &account, "root", 1, Some(unavailable));
            let (sibling_inbound, sibling_retirement) =
                retirement_session(&mut shard, &account, "sibling", 2, None);
            let stanza = routed(
                "<presence from='alice@localhost/sibling' to='alice@localhost' type='unavailable'/>",
            )
            .await?;
            if overflow_root {
                shard.accounts[account.as_str()]["root"]
                    .outbound
                    .try_send(MailboxEntry::new(stanza.clone()))?;
                sibling_inbound.close();
                assert_eq!(
                    shard.deliver_presence_where(stanza, |session| session.token == 1),
                    Err(RouterError::Busy)
                );
            } else {
                root_inbound.close();
                shard.accounts[account.as_str()]["sibling"]
                    .outbound
                    .try_send(MailboxEntry::new(stanza))?;
                shard.cleanup(&account, "root", 1);
            }
            assert_eq!(
                root_retirement.await?.cause,
                if overflow_root {
                    RetireCause::MailboxOverflow
                } else {
                    RetireCause::Evicted
                }
            );
            assert_eq!(
                sibling_retirement.await?.cause,
                if overflow_root {
                    RetireCause::Evicted
                } else {
                    RetireCause::MailboxOverflow
                }
            );
            assert!(shard.accounts.is_empty());
            assert_eq!(shard.last_unavailable.len(), 1);
        }
        Ok(())
    })
}

#[test]
fn selected_fault_and_deletion_causes_survive_full_mailbox_cascades() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        for failure in [
            None,
            Some(RouterError::Unavailable),
            Some(RouterError::InvalidTarget),
        ] {
            let deletion = failure.is_none();
            for first in ["desk", "phone"] {
                let account = account()?;
                let mut shard = Shard::new();
                let stanza = routed("<presence to='alice@localhost'/>").await?;
                let mut retirements = Vec::new();
                for (token, resource) in [
                    (1, first),
                    (2, if first == "desk" { "phone" } else { "desk" }),
                    (3, "unrelated"),
                ] {
                    let unavailable = routed(&format!(
                        "<presence from='alice@localhost/{resource}' type='unavailable'/>"
                    ))
                    .await?;
                    let (_inbound, retirement) = retirement_session(
                        &mut shard,
                        &account,
                        resource,
                        token,
                        Some(unavailable),
                    );
                    shard.accounts[account.as_str()][resource]
                        .outbound
                        .try_send(MailboxEntry::new(stanza.clone()))?;
                    if resource != "unrelated" {
                        shard.tag(&account, resource, token, SessionTag::Interested)?;
                    }
                    retirements.push((resource, retirement));
                }
                shard.record_last_unavailable(account.as_str());
                if deletion {
                    shard.retire_account(&account);
                } else {
                    let invalid =
                        routed("<iq to='bob@localhost/desk' type='set' id='push'><query xmlns='jabber:iq:roster'/></iq>").await?;
                    assert_eq!(
                        shard.deliver_to_tagged(&account, SessionTag::Interested, &mut |_| {
                            if failure == Some(RouterError::InvalidTarget) {
                                Ok(invalid.clone())
                            } else {
                                Err(RouterError::Unavailable)
                            }
                        }),
                        Err(failure.ok_or("missing build failure")?)
                    );
                }
                for (resource, retirement) in retirements {
                    assert_eq!(
                        retirement.await?.cause,
                        if deletion {
                            RetireCause::AccountDeleted
                        } else if resource == "unrelated" {
                            RetireCause::MailboxOverflow
                        } else {
                            RetireCause::Evicted
                        },
                        "{resource}"
                    );
                }
                assert!(shard.accounts.is_empty());
                assert_eq!(shard.last_unavailable.is_empty(), deletion);
            }
        }
        Ok(())
    })
}

#[test]
fn last_mailbox_overflow_records_unavailable_until_account_deletion() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let account = account()?;
        let mut shard = Shard::new();
        let unavailable =
            routed("<presence from='alice@localhost/desk' type='unavailable'/>").await?;
        let (_inbound, retirement) =
            retirement_session(&mut shard, &account, "desk", 1, Some(unavailable));
        let stanza = routed(
            "<presence from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>",
        )
        .await?;
        shard.accounts[account.as_str()]["desk"]
            .outbound
            .try_send(MailboxEntry::new(stanza.clone()))?;
        assert_eq!(
            shard.deliver_presence_where(stanza, |_| true),
            Err(RouterError::Busy)
        );
        assert_eq!(retirement.await?.cause, RetireCause::MailboxOverflow);
        assert_eq!(shard.last_unavailable.len(), 1);
        shard.retire_account(&account);
        assert!(shard.last_unavailable.is_empty());
        Ok(())
    })
}

#[test]
fn probe_for_matches_local_mailbox_replies() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        let router = test_router();
        let mut shard = Shard::<GlobalChunkAllocator>::new();
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        for available in [false, true] {
            if available {
                for (resource, token) in [("desk", desk.token), ("phone", phone.token)] {
                    shard.presence(&alice, resource, token, Some(0), routed(&format!("<presence from='alice@localhost/{resource}' id='{resource}'><show>away</show><status>private</status></presence>")).await?, None)?;
                }
            }
            for target in ["alice@localhost", "alice@localhost/desk", "alice@localhost/missing", "missing@localhost"] {
                for subscribed in [false, true] {
                    let request = routed(&format!("<presence from='bob@localhost/desk' to='{target}' type='probe' id='probe'/>")).await?;
                    let observer_jid = request.resolve()?.from()?.ok_or("observer")?;
                    let returned = shard.probe_for(observer_jid, &request, subscribed, &GlobalChunkAllocator)?;
                    shard.probe(&observer.handle(), &request, subscribed)?;
                    let queued = observer.take_queued();
                    assert_eq!(returned.len(), queued.len());
                    for stanza in returned {
                        let view = stanza.resolve()?;
                        let matching = queued.iter().find(|queued| queued.stanza.resolve().is_ok_and(|queued| queued.from().ok().flatten().map(|jid| jid.as_str()) == view.from().ok().flatten().map(|jid| jid.as_str()))).ok_or("same sender")?;
                        let actual = matching.stanza.resolve()?;
                        assert_eq!(view.stanza_type(), actual.stanza_type());
                        assert_eq!(view.to()?.map(|jid| jid.as_str()), actual.to()?.map(|jid| jid.as_str()));
                        assert_eq!(view.id()?, actual.id()?);
                        for child in ["show", "status"] {
                            assert_eq!(view.child(child, "jabber:client")?.map(|child| child.text()).transpose()?, actual.child(child, "jabber:client")?.map(|child| child.text()).transpose()?);
                        }
                        assert_eq!(view.child("delay", "urn:xmpp:delay")?.is_some(), actual.child("delay", "urn:xmpp:delay")?.is_some());
                    }
                }
            }
        }
        Ok(())
    })
}

#[test]
fn filtered_presence_admits_only_the_selected_session_tokens() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let owner = account()?;
        let router = test_router();
        let mut shard = Shard::new();
        let desk = register_probe_session(&mut shard, &router, &owner, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &owner, "phone")?;
        shard
            .accounts
            .get_mut(owner.as_str())
            .and_then(|sessions| sessions.get_mut("desk"))
            .ok_or("missing desk")?
            .priority = Some(0);
        shard
            .accounts
            .get_mut(owner.as_str())
            .and_then(|sessions| sessions.get_mut("phone"))
            .ok_or("missing phone")?
            .priority = Some(0);
        let approved = shard
            .presence_targets(&owner)
            .into_iter()
            .map(|target| target.session)
            .collect::<Vec<_>>();

        shard.cleanup(&owner, "desk", desk.token);
        let replacement = register_probe_session(&mut shard, &router, &owner, "desk")?;
        shard
            .accounts
            .get_mut(owner.as_str())
            .and_then(|sessions| sessions.get_mut("desk"))
            .ok_or("missing desk")?
            .priority = Some(0);
        let presence = routed("<presence from='bob@localhost/desk' to='alice@localhost'/>").await?;
        shard.deliver_filtered_presence(presence, None, Some(&approved), || true)?;
        assert_eq!(phone.take_queued().len(), 1);
        assert!(replacement.take_queued().is_empty());
        assert!(desk.take_queued().is_empty());
        Ok(())
    })
}

#[test]
fn prepared_probe_replies_follow_the_original_sources() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let alice = account()?;
        let mut arena = Arena::try_new(Default::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        let router = test_router();
        let mut shard = Shard::new();
        let desk = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let phone = register_probe_session(&mut shard, &router, &alice, "phone")?;
        let observer = register_probe_session(&mut shard, &router, &bob, "desk")?;
        for (resource, token) in [("desk", desk.token), ("phone", phone.token)] {
            let stanza = routed(&format!(
                "<presence from='alice@localhost/{resource}' id='{resource}'/>"
            ))
            .await?;
            shard.presence(&alice, resource, token, Some(0), stanza, None)?;
        }
        let probe =
            routed("<presence from='bob@localhost/desk' to='alice@localhost' type='probe'/>")
                .await?;
        let requester = probe.resolve()?.from()?.ok_or("missing requester")?;
        let replies = shard.probe_candidates(requester, &probe, true, &GlobalChunkAllocator)?;
        assert_eq!(replies.len(), 2);

        shard.cleanup(&alice, "desk", desk.token);
        let replacement = register_probe_session(&mut shard, &router, &alice, "desk")?;
        let stanza = routed("<presence from='alice@localhost/desk' id='new'/>").await?;
        shard.presence(&alice, "desk", replacement.token, Some(0), stanza, None)?;
        assert!(observer.handle().enqueue_probe(replies).is_none());
        let replies = observer.take_queued();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].stanza.resolve()?.id()?, Some("phone"));
        Ok(())
    })
}
