// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use lonewolf_extension::delivery::{DeliveryError, DeliveryFuture, DeliveryHandle, HostLookup};
use lonewolf_extension::iq::{
    IqFuture, IqHandler, IqReply, IqRequest, IqRequestType, IqRoute, IqScope,
};
use lonewolf_extension::observer::{ContactPresence, ContactPresenceObserver};
use lonewolf_extension::{
    Effects, Extension, ExtensionFuture, Extensions, RegistrationError, Slots,
};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage, RedbWrite};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{
    BuildError, Element, IqType, MessageType, RoutedStanza, Stanza, StanzaErrorCondition,
    StanzaNamespace, StanzaType,
};
use parking_lot::Mutex as PlMutex;

use super::{Client, TestResult};

const NAMESPACE: &str = "urn:lonewolf:test:account-delivery";

const HEADLINE: IqRoute = IqRoute {
    scope: IqScope::Account,
    kind: IqRequestType::Set,
    namespace: NAMESPACE,
    name: "headline",
};

const ASK: IqRoute = IqRoute {
    name: "ask",
    ..HEADLINE
};

const LOG: IqRoute = IqRoute {
    scope: IqScope::Server,
    kind: IqRequestType::Get,
    name: "log",
    ..HEADLINE
};

type Log = Arc<PlMutex<Vec<String>>>;

pub(super) fn register<A: ChunkAllocator + 'static>(
    extensions: &mut Extensions<A, RedbStorage>,
) -> Result<(), RegistrationError> {
    let log = Log::default();
    for (name, fail) in [
        ("test-contact-presence", false),
        ("test-failing-contact-presence", true),
    ] {
        extensions.register(Arc::new(PresenceWitness {
            name,
            fail,
            log: Arc::clone(&log),
        }))?;
    }
    extensions.register(Arc::new(AccountSender { log }))
}

struct PresenceWitness {
    name: &'static str,
    fail: bool,
    log: Log,
}

impl<A: ChunkAllocator> Extension<A, RedbStorage> for PresenceWitness {
    fn name(&self) -> &'static str {
        self.name
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, A, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.contact_presence_observer(self);
        Ok(())
    }
}

impl<A: ChunkAllocator> ContactPresenceObserver<A, RedbStorage> for PresenceWitness {
    fn contact_presence<'a>(
        &'a self,
        presence: ContactPresence<'a, A>,
        _: &'a RedbStorage,
        _: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move {
            let view = presence.stanza.resolve()?;
            let from = view.from()?.ok_or(DeliveryError)?;
            self.log.lock().push(format!(
                "{} {} {:?} {}",
                self.name,
                presence.account.as_str(),
                presence.kind,
                from.as_str()
            ));
            if self.fail {
                Err(DeliveryError)
            } else {
                Ok(())
            }
        })
    }
}

struct AccountSender {
    log: Log,
}

impl<A: ChunkAllocator + 'static> Extension<A, RedbStorage> for AccountSender {
    fn name(&self) -> &'static str {
        "test-account-delivery"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, A, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.iq(HEADLINE, self.clone())?;
        slots.iq(ASK, self.clone())?;
        slots.iq(LOG, self)
    }
}

struct Envelope {
    from: Box<str>,
    to: Box<str>,
    chat: bool,
}

impl Envelope {
    fn stanza<A: ChunkAllocator>(
        &self,
        kind: StanzaType,
        payload: (&str, &str),
        mut arena: Arena<A>,
    ) -> Result<RoutedStanza<A>, BuildError> {
        let from = Jid::parse_in(&self.from, &mut arena)?;
        let to = Jid::parse_in(&self.to, &mut arena)?;
        let payload = Element::builder_in(payload.0, payload.1, &mut arena)?.build()?;
        let stanza = Stanza::builder_in(kind, StanzaNamespace::Client, &mut arena)
            .id(Some("from-account"))?
            .from(Some(from))?
            .to(Some(to))?
            .child(payload)?
            .build()?;
        Ok(RoutedStanza::from_parts(stanza, arena))
    }
}

fn send_headline<A: ChunkAllocator + 'static>(
    log: Log,
    envelope: Envelope,
    delivery: &dyn DeliveryHandle<A>,
) -> ExtensionFuture<'_, Result<(), DeliveryError>> {
    Box::pin(async move {
        let kind = StanzaType::Message(if envelope.chat {
            MessageType::Chat
        } else {
            MessageType::Headline
        });
        let stanza = envelope.stanza(kind, ("event", "urn:test:event"), delivery.arena()?)?;
        let sent = delivery.account_headline(stanza).await;
        log.lock().push(format!("headline {sent:?}"));
        Ok(())
    })
}

fn ask<A: ChunkAllocator + 'static>(
    log: Log,
    envelope: Envelope,
    timeout: Duration,
    delivery: &dyn DeliveryHandle<A>,
) -> ExtensionFuture<'_, Result<(), DeliveryError>> {
    Box::pin(async move {
        let stanza = envelope.stanza(
            StanzaType::Iq(IqType::Get),
            ("ping", "urn:xmpp:ping"),
            delivery.arena()?,
        )?;
        let outcome = match delivery.request_iq(stanza, timeout).await {
            Ok(reply) => {
                let view = reply.resolve()?;
                let payload = view.children()?.next().transpose()?;
                format!(
                    "ask {:?} {}",
                    view.stanza_type(),
                    payload.map_or("", |payload| payload.name())
                )
            }
            Err(_) => "ask failed".into(),
        };
        log.lock().push(outcome);
        Ok(())
    })
}

impl<A: ChunkAllocator + 'static> IqHandler<A, RedbStorage> for AccountSender {
    fn set<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        _: &'a mut RedbWrite,
        _: &'a dyn HostLookup,
        _: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let attribute = |name| {
                request
                    .payload
                    .attribute(name, "")
                    .map_err(|_| StanzaErrorCondition::BadRequest)
            };
            let envelope = Envelope {
                from: attribute("from")?
                    .ok_or(StanzaErrorCondition::BadRequest)?
                    .into(),
                to: attribute("to")?
                    .ok_or(StanzaErrorCondition::BadRequest)?
                    .into(),
                chat: attribute("type")? == Some("chat"),
            };
            let account = AccountKey::try_from(request.target.bare())
                .map_err(|_| StanzaErrorCondition::BadRequest)?;
            let log = Arc::clone(&self.log);
            let effects = if request.payload.name() == ASK.name {
                let timeout = attribute("timeout")?
                    .and_then(|value| value.parse().ok())
                    .map(Duration::from_secs)
                    .ok_or(StanzaErrorCondition::BadRequest)?;
                Effects::new(Vec::new(), move |delivery| {
                    Box::pin(async move {
                        delivery.detach(Box::new(move |delivery| {
                            ask(log, envelope, timeout, delivery)
                        }))
                    })
                })
            } else {
                Effects::new(vec![account], move |delivery| {
                    send_headline(log, envelope, delivery)
                })
            };
            Ok(IqReply::new(None, effects))
        })
    }

    fn get<'a>(
        &'a self,
        _: IqRequest<'a, A>,
        _: &'a RedbRead,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let entries = self.log.lock().join("\n");
            Element::builder_in(LOG.name, NAMESPACE, response)
                .and_then(|builder| builder.text(&entries))
                .and_then(|builder| builder.build())
                .map(|payload| IqReply::new(Some(payload), Effects::none()))
                .map_err(|_| StanzaErrorCondition::InternalServerError.into())
        })
    }
}

/// Returns once the server has decided the outcome of the headline.
pub fn headline(client: &mut Client, attributes: &str) -> TestResult {
    command(client, "headline", attributes)
}

/// Returns before the request is sent.
pub fn ask_as(client: &mut Client, from: &str, to: &str, timeout: u64) -> TestResult {
    command(
        client,
        "ask",
        &format!("from='{from}' to='{to}' timeout='{timeout}'"),
    )
}

fn command(client: &mut Client, name: &str, attributes: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' id='command'><{name} xmlns='{NAMESPACE}' {attributes}/></iq>"
    ))?;
    let reply = client.receive()?;
    assert_eq!(reply.attribute("id"), Some("command"), "{reply:?}");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    Ok(())
}

pub fn log(client: &mut Client, domain: &str) -> TestResult<Vec<String>> {
    client.send(&format!(
        "<iq type='get' to='{domain}' id='log'><log xmlns='{NAMESPACE}'/></iq>"
    ))?;
    let reply = client.receive()?;
    assert_eq!(reply.attribute("id"), Some("log"), "{reply:?}");
    let entries = &reply.child(NAMESPACE, "log")?.text;
    Ok(entries.lines().map(Into::into).collect())
}

pub fn wait_for_log(client: &mut Client, domain: &str, expected: &[&str]) -> TestResult {
    let deadline = std::time::Instant::now() + super::TIMEOUT;
    loop {
        let entries = log(client, domain)?;
        if entries.len() >= expected.len() || std::time::Instant::now() >= deadline {
            assert_eq!(entries, expected);
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
