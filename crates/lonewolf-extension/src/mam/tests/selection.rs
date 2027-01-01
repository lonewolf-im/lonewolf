// SPDX-License-Identifier: Apache-2.0

use super::{Rig, TestResult, children};
use crate::mam::tests::JULIET;
use crate::tests::from_stream;

const CHAT: &str = " type='chat'";
const NORMAL: &str = " type='normal'";
const BODY: &str = "<body>Anon</body>";
const STORE: &str = "<store xmlns='urn:xmpp:hints'/>";
const NO_STORE: &str = "<no-store xmlns='urn:xmpp:hints'/>";
const NO_PERMANENT_STORE: &str = "<no-permanent-store xmlns='urn:xmpp:hints'/>";
const OMEMO: &str =
    "<encrypted xmlns='eu.siacs.conversations.axolotl'><header sid='1'/></encrypted>";

fn message(kind: &str, children: &str) -> String {
    format!(
        "<message from='juliet@capulet.example/balcony' to='nurse@capulet.example'{kind}>{children}</message>"
    )
}

#[test]
fn conversation_messages_are_stored_once_for_each_party() -> TestResult {
    for (kind, children) in [
        (CHAT, BODY),
        (NORMAL, BODY),
        ("", BODY),
        (" type='unknown'", BODY),
        (CHAT, STORE),
        (NORMAL, STORE),
        (CHAT, OMEMO),
        (CHAT, "<encrypted xmlns='urn:xmpp:omemo:2'/>"),
        (
            CHAT,
            "<openpgp xmlns='urn:xmpp:openpgp:0'>bWVzc2FnZQ==</openpgp>",
        ),
    ] {
        let rig = Rig::new()?;
        rig.send(&message(kind, children))?;
        assert_eq!(rig.counts()?, (1, 1), "{kind} {children}");
        assert_eq!(
            rig.samples()?,
            [r#"mam_messages_total{outcome="stored"} 2"#],
            "{kind} {children}"
        );
    }
    Ok(())
}

#[test]
fn other_messages_are_passed_over_without_a_count() -> TestResult {
    let rig = Rig::new()?;
    let forwarded = format!(
        "<forwarded xmlns='urn:xmpp:forward:0'><message xmlns='jabber:client'>{BODY}{STORE}{NO_STORE}{OMEMO}</message></forwarded>"
    );
    let refused = format!(
        "{BODY}{STORE}<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>"
    );
    for (kind, children) in [
        (
            CHAT,
            "<composing xmlns='http://jabber.org/protocol/chatstates'/>",
        ),
        (NORMAL, "<subject>Anon</subject>"),
        (CHAT, ""),
        (
            CHAT,
            "<body xmlns='http://www.w3.org/1999/xhtml'>Anon</body>",
        ),
        (CHAT, "<store xmlns='urn:example:hints'/>"),
        (CHAT, "<encrypted xmlns='urn:example:omemo'/>"),
        (CHAT, "<encrypted xmlns='urn:xmpp:openpgp:0'/>"),
        (CHAT, "<openpgp xmlns='urn:xmpp:omemo:2'/>"),
        (CHAT, forwarded.as_str()),
        (" type='headline'", BODY),
        (" type='headline'", STORE),
        (" type='groupchat'", BODY),
        (" type='groupchat'", NO_STORE),
        (" type='error'", refused.as_str()),
    ] {
        rig.send(&message(kind, children))?;
        assert_eq!(rig.counts()?, (0, 0), "{kind} {children}");
    }
    assert!(rig.samples()?.is_empty());
    Ok(())
}

#[test]
fn a_hint_keeps_a_message_out_whatever_else_it_carries() -> TestResult {
    for children in [
        format!("{BODY}{NO_STORE}"),
        format!("{NO_STORE}{BODY}"),
        format!("{BODY}{NO_PERMANENT_STORE}"),
        format!("{BODY}{STORE}{NO_STORE}"),
        format!("{NO_PERMANENT_STORE}{STORE}{BODY}"),
        format!("{OMEMO}{STORE}{NO_STORE}"),
        NO_STORE.into(),
    ] {
        let rig = Rig::new()?;
        rig.send(&message(CHAT, &children))?;
        assert_eq!(rig.counts()?, (0, 0), "{children}");
        assert_eq!(
            rig.samples()?,
            [r#"mam_messages_total{outcome="hinted"} 2"#],
            "{children}"
        );
    }
    Ok(())
}

#[test]
fn a_body_counts_only_in_the_namespace_of_the_stanza() -> TestResult {
    for (body, stored) in [(BODY, 1), ("<body xmlns='jabber:client'>Anon</body>", 0)] {
        let rig = Rig::new()?;
        let xml = format!(
            "<message from='romeo@montague.example/orchard' to='juliet@capulet.example' type='chat'>{body}</message>"
        );
        rig.route(&from_stream("jabber:server", &xml))?;
        assert_eq!(rig.counts()?, (stored, 0), "{body}");
    }
    Ok(())
}

#[test]
fn an_invitation_with_a_body_is_stored_with_its_password() -> TestResult {
    let rig = Rig::new()?;
    let invitation = "<x xmlns='http://jabber.org/protocol/muc#user'><invite from='romeo@montague.example'/><password>cauldronburn</password></x>";
    for (body, stored) in [("", 0), (BODY, 1)] {
        rig.route(&from_stream(
                "jabber:server",
                &format!(
                    "<message from='ball@rooms.example' to='juliet@capulet.example'>{invitation}{body}</message>"
                ),
            ))?;
        assert_eq!(rig.counts()?, (stored, 0), "{body}");
    }
    let stored = children(&rig.entries(JULIET)?[0])?.concat();
    assert!(stored.contains("cauldronburn"), "{stored}");
    Ok(())
}
