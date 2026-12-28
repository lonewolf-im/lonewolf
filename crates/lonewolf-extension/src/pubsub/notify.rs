// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    BuildError, Element, MessageType, Stanza, StanzaNamespace, StanzaType,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::{EVENT_NAMESPACE, Event, NodeConfig};
use crate::detached::{self, Unreadable};

pub const ADDRESS_NAMESPACE: &str = "http://jabber.org/protocol/address";
pub const DELAY_NAMESPACE: &str = "urn:xmpp:delay";

/// The length of a stamp in whole seconds and UTC.
const STAMP_BYTES: usize = 20;

/// What one notification says.
#[derive(Clone, Copy)]
pub enum Notice<'a> {
    Item {
        node: &'a str,
        item: &'a str,
        /// `None` sends the item empty.
        payload: Option<&'a Parsed<Element, GlobalChunkAllocator>>,
        /// When the item was published, in seconds since the Unix epoch, for one that is not new.
        delayed_from: Option<i64>,
    },
    Retract {
        node: &'a str,
        items: &'a [String],
    },
    Purge {
        node: &'a str,
    },
    Delete {
        node: &'a str,
    },
}

impl<'a> Notice<'a> {
    /// The same notice, with this payload if it is one of an item.
    pub(crate) fn with_payload(
        mut self,
        new: Option<&'a Parsed<Element, GlobalChunkAllocator>>,
    ) -> Self {
        if let Self::Item { payload, .. } = &mut self {
            *payload = new;
        }
        self
    }
}

/// The JIDs belong to the arena of the notification.
#[derive(Clone, Copy)]
pub struct Addressing<'a> {
    pub from: Jid,
    pub to: Jid,
    pub id: &'a str,
    /// Tells the recipient who caused the event, so leave it out for one that may not see the presence of `from`.
    pub reply_to: Option<&'a str>,
}

/// Whether a node with this configuration tells its subscribers about an event.
pub fn is_announced(event: &Event, config: Option<&NodeConfig>) -> bool {
    let delivers = config.is_some_and(|config| config.deliver_notifications);
    let retracts = config.is_some_and(|config| config.notify_retract);
    match event {
        Event::Published { .. } | Event::Purged { .. } => delivers,
        Event::Retracted { notify, .. } => *notify || retracts,
        Event::Evicted { .. } => retracts,
        Event::Deleted { .. } => true,
    }
}

pub fn notification_in<A: ChunkAllocator>(
    addressing: &Addressing<'_>,
    notice: &Notice<'_>,
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let change = match *notice {
        Notice::Item {
            node,
            item,
            payload,
            ..
        } => {
            let payload = payload
                .map(|payload| payload.value().resolve(payload.arena())?.clone_in(arena))
                .transpose()?;
            let mut entry =
                Element::builder_in("item", EVENT_NAMESPACE, arena)?.attribute("id", "", item)?;
            if let Some(payload) = payload {
                entry = entry.child(payload)?;
            }
            let entry = entry.build()?;
            Element::builder_in("items", EVENT_NAMESPACE, arena)?
                .attribute("node", "", node)?
                .child(entry)?
                .build()?
        }
        Notice::Retract { node, items } => {
            let mut removed = Vec::with_capacity(items.len());
            for item in items {
                removed.push(
                    Element::builder_in("retract", EVENT_NAMESPACE, arena)?
                        .attribute("id", "", item)?
                        .build()?,
                );
            }
            let mut list = Element::builder_in("items", EVENT_NAMESPACE, arena)?
                .attribute("node", "", node)?;
            for item in removed {
                list = list.child(item)?;
            }
            list.build()?
        }
        Notice::Purge { node } => node_change("purge", node, arena)?,
        Notice::Delete { node } => node_change("delete", node, arena)?,
    };
    let event = Element::builder_in("event", EVENT_NAMESPACE, arena)?
        .child(change)?
        .build()?;
    let addresses = addressing
        .reply_to
        .map(|jid| addresses_in(jid, arena))
        .transpose()?;
    let delay = match *notice {
        Notice::Item {
            delayed_from: Some(seconds),
            ..
        } => delay_in(seconds, arena)?,
        _ => None,
    };
    let mut message = Stanza::builder_in(
        StanzaType::Message(MessageType::Headline),
        StanzaNamespace::Client,
        arena,
    )
    .from(Some(addressing.from))?
    .to(Some(addressing.to))?
    .id(Some(addressing.id))?
    .child(event)?;
    for child in [addresses, delay].into_iter().flatten() {
        message = message.child(child)?;
    }
    message.build()
}

/// Loads the payload of a stored item.
pub(crate) async fn parse_payload(
    xml: &str,
) -> Result<Parsed<Element, GlobalChunkAllocator>, Unreadable> {
    #[cfg(test)]
    PARSED_BYTES.with(|bytes| bytes.set(bytes.get() + xml.len()));
    // The stored length bounds the parser, because an item can be larger than the limit for new ones.
    detached::parse(
        xml,
        NonZeroUsize::new(xml.len()).ok_or(Unreadable::Corrupt)?,
    )
    .await
}

#[cfg(test)]
thread_local! {
    pub(crate) static PARSED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn node_change<A: ChunkAllocator>(
    name: &str,
    node: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    Element::builder_in(name, EVENT_NAMESPACE, arena)?
        .attribute("node", "", node)?
        .build()
}

fn addresses_in<A: ChunkAllocator>(
    reply_to: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let address = Element::builder_in("address", ADDRESS_NAMESPACE, arena)?
        .attribute("type", "", "replyto")?
        .attribute("jid", "", reply_to)?
        .build()?;
    Element::builder_in("addresses", ADDRESS_NAMESPACE, arena)?
        .child(address)?
        .build()
}

/// Returns `None` for a time that a stamp cannot hold.
fn delay_in<A: ChunkAllocator>(
    seconds: i64,
    arena: &mut Arena<A>,
) -> Result<Option<Element>, BuildError> {
    let mut stamp = [0; STAMP_BYTES];
    let Some(stamp) = OffsetDateTime::from_unix_timestamp(seconds)
        .ok()
        .and_then(|time| time.format_into(&mut stamp.as_mut_slice(), &Rfc3339).ok())
        .and_then(|written| std::str::from_utf8(stamp.get(..written)?).ok())
    else {
        return Ok(None);
    };
    Element::builder_in("delay", DELAY_NAMESPACE, arena)?
        .attribute("stamp", "", stamp)?
        .build()
        .map(Some)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use futures_executor::block_on;

    use super::*;
    use crate::pubsub::config::tests::presence_config;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    const PAYLOAD: &str = "<tune xmlns='urn:test:tune' xml:lang='' xml:space='default'>Aria</tune>";
    const WRITTEN_PAYLOAD: &str =
        "<tune xmlns=\"urn:test:tune\" xml:lang=\"\" xml:space=\"default\">Aria</tune>";
    const ADDRESSES: &str = "<addresses xmlns=\"http://jabber.org/protocol/address\"><address type=\"replyto\" jid=\"juliet@capulet.example/balcony\"/></addresses>";

    fn write(reply_to: Option<&str>, notice: &Notice<'_>) -> TestResult<String> {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let addressing = Addressing {
            from: Jid::parse_in("juliet@capulet.example", &mut arena)?,
            to: Jid::parse_in("romeo@montague.example/orchard", &mut arena)?,
            id: "one",
            reply_to,
        };
        let stanza = notification_in(&addressing, notice, &mut arena)?;
        let mut xml = String::new();
        stanza.resolve(&arena)?.write_xml(&mut xml)?;
        Ok(xml)
    }

    fn message(event: &str, rest: &str) -> String {
        format!(
            "<message xmlns=\"jabber:client\" from=\"juliet@capulet.example\" to=\"romeo@montague.example/orchard\" id=\"one\" type=\"headline\"><event xmlns=\"http://jabber.org/protocol/pubsub#event\">{event}</event>{rest}</message>"
        )
    }

    #[test]
    fn an_item_notification_has_the_payload_the_stamp_and_the_publisher_that_it_is_given()
    -> TestResult {
        let payload = block_on(parse_payload(PAYLOAD)).map_err(|_| "corrupt payload")?;
        let publisher = Some("juliet@capulet.example/balcony");
        let stamp = "<delay xmlns=\"urn:xmpp:delay\" stamp=\"2003-12-13T23:58:37Z\"/>";
        for (payload, content) in [
            (
                Some(&payload),
                format!("<item id=\"i\">{WRITTEN_PAYLOAD}</item>"),
            ),
            (None, "<item id=\"i\"/>".to_owned()),
        ] {
            let items = format!("<items node=\"n\">{content}</items>");
            for (reply_to, addresses) in [(publisher, ADDRESSES), (None, "")] {
                for (delayed_from, delay) in [(Some(1_071_359_917), stamp), (None, "")] {
                    let notice = Notice::Item {
                        node: "n",
                        item: "i",
                        payload,
                        delayed_from,
                    };
                    assert_eq!(
                        write(reply_to, &notice)?,
                        message(&items, &format!("{addresses}{delay}"))
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn a_retraction_lists_every_item_in_one_notification() -> TestResult {
        let items = ["a".to_owned(), "b".to_owned()];
        let notice = Notice::Retract {
            node: "n",
            items: &items,
        };
        assert_eq!(
            write(Some("juliet@capulet.example/balcony"), &notice)?,
            message(
                "<items node=\"n\"><retract id=\"a\"/><retract id=\"b\"/></items>",
                ADDRESSES
            )
        );
        Ok(())
    }

    #[test]
    fn a_purge_and_a_deletion_name_only_the_node() -> TestResult {
        for (notice, event) in [
            (Notice::Purge { node: "n" }, "<purge node=\"n\"/>"),
            (Notice::Delete { node: "n" }, "<delete node=\"n\"/>"),
        ] {
            assert_eq!(write(None, &notice)?, message(event, ""));
            assert_eq!(
                write(Some("juliet@capulet.example/balcony"), &notice)?,
                message(event, ADDRESSES)
            );
        }
        Ok(())
    }

    #[test]
    fn a_time_that_no_stamp_can_hold_leaves_the_item_without_one() -> TestResult {
        let notice = Notice::Item {
            node: "n",
            item: "i",
            payload: None,
            delayed_from: Some(i64::MAX),
        };
        assert_eq!(
            write(None, &notice)?,
            message("<items node=\"n\"><item id=\"i\"/></items>", "")
        );
        Ok(())
    }

    #[test]
    fn the_configuration_and_the_request_decide_which_events_are_announced() {
        let node = || "n".to_owned();
        let published = Event::Published {
            node: node(),
            sequence: 1,
            item: "i".into(),
            publisher: "juliet@capulet.example/balcony".into(),
            published_at: 0,
        };
        let retracted = |notify| Event::Retracted {
            node: node(),
            items: vec!["i".into()],
            notify,
        };
        let evicted = Event::Evicted {
            node: node(),
            items: vec!["i".into()],
        };
        let events = [
            published,
            Event::Purged { node: node() },
            retracted(false),
            retracted(true),
            evicted,
            Event::Deleted { node: node() },
        ];
        let announced = |config: Option<&NodeConfig>| {
            events.each_ref().map(|event| is_announced(event, config))
        };
        let silent = NodeConfig {
            deliver_notifications: false,
            ..presence_config()
        };
        let retracting = NodeConfig {
            notify_retract: true,
            ..silent.clone()
        };
        assert_eq!(
            announced(Some(&presence_config())),
            [true, true, false, true, false, true]
        );
        assert_eq!(
            announced(Some(&silent)),
            [false, false, false, true, false, true]
        );
        assert_eq!(
            announced(Some(&retracting)),
            [false, false, true, true, true, true]
        );
        assert_eq!(announced(None), [false, false, false, true, false, true]);
    }
}
