// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;

use compio::runtime::Runtime;
use lonewolf_extension::Extensions;
use lonewolf_extension::ping::{NAME, NAMESPACE, Ping};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{Element, IqType, RoutedStanza, Stanza, StanzaNamespace, StanzaType};

use super::{Context, dispatch};
use crate::Config;
use crate::component::credentials;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::ComponentRegistry;
use crate::config::ComponentLimits;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::{Router, ServiceRoute, local::LocalRouter};

const DOMAIN: &str = "muc.localhost";
const SENDER: &str = "room@muc.localhost/guest";

fn ping(id: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let from = Jid::parse_in(SENDER, &mut arena)?;
    let to = Jid::parse_in("localhost", &mut arena)?;
    let payload = Element::builder_in("ping", NAMESPACE, &mut arena)?.build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::ComponentAccept,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some(id))?
    .child(payload)?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn component_iq_answers_keep_attachment_selection_on_busy_detached_and_stopped_routes()
-> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let config = Config::default();
        let components = toml::from_str(
            "[domains.'muc.localhost']\nsecret='component-test-secret-0001'\nmax_connections=2",
        )?;
        let limits = ComponentLimits {
            max_queued_stanzas: NonZeroUsize::MIN,
            ..config.limits.components
        };
        let metrics = ComponentMetrics::new(1, 1);
        let registry = ComponentRegistry::new(
            &components,
            credentials::load(&components)?,
            &limits,
            Arc::clone(&metrics),
        );
        let mut requesting = registry
            .attach(DOMAIN)
            .map_err(|_| "requesting attachment")?;
        let mut survivor = registry
            .attach(DOMAIN)
            .map_err(|_| "surviving attachment")?;
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Ping))?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", [NAME])?,
        )]));
        let mut work = WorkGroup::new();
        let mut context = Context {
            router: router.handle(),
            storage,
            allocator: GlobalChunkAllocator,
            work: work.handle(),
            registry: registry.clone(),
            connection_id: survivor.id(),
        };

        dispatch(&context, DOMAIN, ping("survivor")?)
            .await
            .map_err(|_| "survivor dispatch")?;
        let reply = survivor.try_next().ok_or("survivor answer")?;
        assert_eq!(reply.resolve()?.id()?, Some("survivor"));
        assert!(requesting.try_next().is_none());
        context.connection_id = requesting.id();

        dispatch(&context, DOMAIN, ping("first")?)
            .await
            .map_err(|_| "first dispatch")?;
        dispatch(&context, DOMAIN, ping("busy")?)
            .await
            .map_err(|_| "busy dispatch")?;
        let reply = requesting.try_next().ok_or("first answer")?;
        assert_eq!(
            reply.resolve()?.stanza_type(),
            StanzaType::Iq(IqType::Result)
        );
        assert_eq!(reply.resolve()?.id()?, Some("first"));
        assert!(requesting.try_next().is_none());
        assert!(survivor.try_next().is_none());

        let detached = requesting.detach();
        assert_eq!(detached.moved, 0);
        assert!(detached.stranded.is_empty());
        dispatch(&context, DOMAIN, ping("detached")?)
            .await
            .map_err(|_| "detached dispatch")?;
        let reply = survivor
            .try_next()
            .ok_or("answer to the surviving attachment")?;
        let view = reply.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Result));
        assert_eq!(view.id()?, Some("detached"));
        assert_eq!(view.from()?.ok_or("from")?.as_str(), "localhost");
        assert_eq!(view.to()?.ok_or("to")?.as_str(), SENDER);

        registry.stop();
        dispatch(&context, DOMAIN, ping("stopped")?)
            .await
            .map_err(|_| "stopped dispatch")?;
        assert!(survivor.try_next().is_none());

        let mut root = prometheus_client::registry::Registry::default();
        metrics.register(&mut root);
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &root)?;
        for reason in ["queue_full", "stopped"] {
            let expected = format!("component_admission_rejections_total{{reason=\"{reason}\"}} 1");
            assert!(output.lines().any(|line| line == expected), "{output}");
        }

        drop(survivor);
        work.drain().await;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_iq_answer_between_components_that_the_target_could_not_echo_is_replaced_by_an_error()
-> Result<(), Box<dyn Error>> {
    use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

    Runtime::new()?.block_on(async {
        let config = Config::default();
        let components = toml::from_str(
            "[domains.'muc.localhost']\nsecret='component-test-secret-0001'\n\n[domains.'bots.localhost']\nsecret='component-test-secret-0002'",
        )?;
        let registry = ComponentRegistry::new(
            &components,
            credentials::load(&components)?,
            &config.limits.components,
            ComponentMetrics::new(2, 1),
        );
        let mut sender = registry.attach(DOMAIN).map_err(|_| "sender")?;
        let mut target = registry.attach("bots.localhost").map_err(|_| "target")?;
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_services(BTreeMap::from([(
            "bots.localhost".into(),
            ServiceRoute::component(Arc::from("bots.localhost"), registry.clone()),
        )]));
        let mut work = WorkGroup::new();
        let context = Context {
            router: router.handle(),
            storage,
            allocator: GlobalChunkAllocator,
            work: work.handle(),
            registry: registry.clone(),
            connection_id: sender.id(),
        };
        let declarations: String = (0..61)
            .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
            .collect();
        let input = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept'><iq type='result' from='{SENDER}' to='bot@bots.localhost/x' id='answer'{declarations}><query xmlns='urn:q'/></iq>"
        );
        let mut parser = XmppParser::new(
            input.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("size")?,
                arena: Default::default(),
            },
            GlobalChunkAllocator,
        );
        assert!(matches!(
            parser.next_event().await?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
            return Err("expected stanza".into());
        };
        let (stanza, mut arena) = parsed.into_parts();
        let stanza = stanza.rescope_derive_in(StanzaNamespace::Client, &mut arena)?;
        dispatch(&context, DOMAIN, RoutedStanza::from_parts(stanza, arena))
            .await
            .map_err(|_| "dispatch")?;
        let refusal = target.try_next().ok_or("missing refusal")?;
        let view = refusal.resolve()?;
        assert!(view.stanza_type().is_error());
        assert_eq!(view.id()?, Some("answer"));
        assert_eq!(view.from()?.ok_or("from")?.as_str(), SENDER);
        assert_eq!(view.to()?.ok_or("to")?.as_str(), "bot@bots.localhost/x");
        assert!(view.child("query", "urn:q")?.is_none());
        assert!(target.try_next().is_none());
        assert!(sender.try_next().is_none());
        drop((sender, target));
        work.drain().await;
        router.shutdown().await?;
        Ok(())
    })
}
