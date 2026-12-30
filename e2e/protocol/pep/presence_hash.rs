// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    EXTENSIONS, INFO, close, configure, publish, publish_options, publish_with,
    receive_other_than_presence, regroup, retrieve, user,
};
use super::vcard_photo::{
    DATA, METADATA, Photo, REMOVALS, answer, assert_photo, publish_avatar, save, start,
};

const UPDATE: &str = "vcard-temp:x:update";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const BOB: &str = "bob@localhost/desk";
const STRANGER: &str = "stranger@localhost/desk";
const FEATURE: &str = "urn:xmpp:pep-vcard-conversion:0";

/// The forms in which clients speak of their avatar.
const NOTHING: &str = "";
const UNKNOWN: &str = "<x xmlns='vcard-temp:x:update'/>";
const NO_PHOTO: &str = "<x xmlns='vcard-temp:x:update'><photo/></x>";
const BLANK_PHOTO: &str = "<x xmlns='vcard-temp:x:update'><photo>  </photo></x>";
const OLD: &str = "<x xmlns='vcard-temp:x:update'><photo>old</photo></x>";
const NESTED: &str = "<x xmlns='vcard-temp:x:update'><photo><old/></photo></x>";

fn hash(photo: &Photo) -> String {
    OLD.replace("old", &photo.id)
}

/// What a presence says of the avatar, written as in the constants.
fn updates(presence: &Element) -> String {
    fn write(element: &Element, attributes: &str) -> String {
        let children = element.children.iter().map(|child| write(child, ""));
        let content = children.collect::<String>() + &element.text;
        let name = &element.name;
        if content.is_empty() {
            format!("<{name}{attributes}/>")
        } else {
            format!("<{name}{attributes}>{content}</{name}>")
        }
    }
    let children = presence.children.iter();
    children
        .filter(|child| child.namespace == UPDATE)
        .map(|update| write(update, &format!(" xmlns='{UPDATE}'")))
        .collect()
}

fn next_presence(client: &mut Client, is_wanted: impl Fn(&Element) -> bool) -> TestResult<Element> {
    loop {
        let stanza = client.receive()?;
        if stanza.name == "presence" && is_wanted(&stanza) {
            return Ok(stanza);
        }
    }
}

fn has_id(id: &str) -> impl Fn(&Element) -> bool {
    move |presence| presence.attribute("id") == Some(id)
}

fn is_from(from: &str) -> impl Fn(&Element) -> bool {
    move |presence| presence.attribute("from") == Some(from)
}

/// Every presence that the client gets before the answer to a request that it sends now.
fn presences(client: &mut Client) -> TestResult<Vec<Element>> {
    client.send("<iq type='get' id='settled'><query xmlns='urn:test:settled'/></iq>")?;
    let mut presences = Vec::new();
    loop {
        let stanza = client.receive()?;
        if stanza.name == "presence" {
            presences.push(stanza);
        } else if stanza.attribute("id") == Some("settled") {
            return Ok(presences);
        }
    }
}

/// Sends an available presence and returns what `receiver` learns from it. Without `to`, it goes to the contacts.
fn announce(
    sender: &mut Client,
    to: Option<&str>,
    children: &str,
    receiver: &mut Client,
) -> TestResult<String> {
    let to = to.map(|to| format!(" to='{to}'")).unwrap_or_default();
    sender.send(&format!("<presence id='seen'{to}>{children}</presence>"))?;
    let presence = next_presence(receiver, has_id("seen"))?;
    assert_eq!(presence.attribute("type"), None, "{presence:?}");
    Ok(updates(&presence))
}

fn set_access(client: &mut Client, data: &str, metadata: &str) -> TestResult {
    for (node, access) in [(DATA, data), (METADATA, metadata)] {
        let fields = [
            ("pubsub#access_model", access),
            ("pubsub#roster_groups_allowed", "Friends"),
        ];
        configure(client, node, &fields)?;
    }
    Ok(())
}

/// Alice and Bob, who are contacts and online.
fn contacts(suite: &C2sSuite) -> TestResult<(Client, Client)> {
    let mut alice = user(suite, "alice")?;
    let mut bob = user(suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    bob.send("<presence id='online'/>")?;
    next_presence(&mut bob, has_id("online"))?;
    Ok((alice, bob))
}

#[test]
fn presence_has_the_hash_only_when_everyone_it_reaches_may_see_the_avatar() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut stranger = user(&suite, "stranger")?;
    phone.send("<presence id='online'/>")?;
    next_presence(&mut phone, has_id("online"))?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "open")?;
    let models = ["open", "presence", "roster", "whitelist"];
    for (data, metadata) in models
        .iter()
        .flat_map(|data| models.map(|metadata| (*data, metadata)))
    {
        set_access(&mut alice, data, metadata)?;
        let both = |allowed: &[&str]| {
            let is_allowed = allowed.contains(&data) && allowed.contains(&metadata);
            if is_allowed {
                hash(&photo)
            } else {
                NOTHING.into()
            }
        };
        let (broadcast, directed) = (both(&["open", "presence"]), both(&["open"]));
        let case = format!("data {data}, metadata {metadata}");
        let seen = announce(&mut alice, None, "", &mut bob)?;
        assert_eq!(seen, broadcast, "{case}");
        for own in [&mut alice, &mut phone] {
            assert_eq!(
                updates(&next_presence(own, has_id("seen"))?),
                broadcast,
                "{case}"
            );
        }
        for (address, receiver) in [
            (STRANGER, &mut stranger),
            (BOB, &mut bob),
            ("alice@localhost/phone", &mut phone),
        ] {
            let seen = announce(&mut alice, Some(address), "", receiver)?;
            assert_eq!(seen, directed, "{case}, to {address}");
        }
    }
    close([alice, bob, phone, stranger])
}

#[test]
fn every_form_of_what_the_client_says_of_its_avatar_has_its_answer() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let photo = Photo::png(900);
    let known = &*hash(&photo);
    let old_first = &*[OLD, UNKNOWN].concat();
    let old_last = &*[UNKNOWN, OLD].concat();
    let no_photo_first = &*[NO_PHOTO, OLD].concat();
    let no_photo_last = &*[OLD, NO_PHOTO].concat();
    let unknown_twice = &*[UNKNOWN, UNKNOWN].concat();
    let forms = [
        (NOTHING, known, NOTHING),
        (UNKNOWN, known, UNKNOWN),
        (NO_PHOTO, NO_PHOTO, NO_PHOTO),
        (BLANK_PHOTO, NO_PHOTO, BLANK_PHOTO),
        (OLD, known, UNKNOWN),
        (known, known, UNKNOWN),
        (NESTED, known, UNKNOWN),
        (old_first, known, UNKNOWN),
        (old_last, known, UNKNOWN),
        (no_photo_first, NO_PHOTO, NO_PHOTO),
        (no_photo_last, NO_PHOTO, NO_PHOTO),
        (unknown_twice, known, unknown_twice),
    ];
    let targets = [None, Some(BOB)];

    for (sent, _, _) in forms {
        for to in targets {
            let seen = announce(&mut alice, to, sent, &mut bob)?;
            assert_eq!(seen, sent, "to {to:?} without an avatar");
        }
    }
    publish_avatar(&mut alice, &photo, "open")?;
    for (sent, shown, _) in forms {
        for to in targets {
            let seen = announce(&mut alice, to, sent, &mut bob)?;
            assert_eq!(seen, shown, "sent {sent} to {to:?}");
        }
    }
    for (access, to) in [
        ("whitelist", None),
        ("roster", None),
        ("presence", Some(BOB)),
    ] {
        set_access(&mut alice, access, "open")?;
        for (sent, _, hidden) in forms {
            let seen = announce(&mut alice, to, sent, &mut bob)?;
            assert_eq!(seen, hidden, "sent {sent} to {to:?}, access {access}");
        }
    }
    close([alice, bob])
}

#[test]
fn the_rest_of_the_presence_stays_as_the_client_sent_it() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "open")?;
    let rest = "<show>away</show><status xml:lang='en'>Tea</status><priority>3</priority><x xmlns='urn:test:other'><photo xmlns='vcard-temp:x:update'/></x>";
    for to in [None, Some(BOB)] {
        let address = to.map(|to| format!(" to='{to}'")).unwrap_or_default();
        alice.send(&format!(
            "<presence id='seen'{address}>{rest}{OLD}</presence>"
        ))?;
        next_presence(&mut bob, has_id("seen"))?.assert_xml(&format!(
            "<presence xmlns='jabber:client' id='seen' from='{DESK}' to='{}'>{rest}{}</presence>",
            to.unwrap_or("bob@localhost"),
            hash(&photo)
        ))?;
    }
    close([alice, bob])
}

#[test]
fn only_an_available_presence_gets_the_hash() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    publish_avatar(&mut alice, &Photo::png(900), "open")?;
    for sent in [NOTHING, UNKNOWN] {
        for to in ["", " to='bob@localhost/desk'"] {
            alice.send(&format!(
                "<presence{to}/><presence type='unavailable'{to}>{sent}</presence>"
            ))?;
            let presence = next_presence(&mut bob, |presence| {
                presence.attribute("type") == Some("unavailable")
            })?;
            assert_eq!(updates(&presence), sent, "to {to:?}");
        }
    }
    close([alice, bob])
}

#[test]
fn the_last_presence_keeps_its_hash_for_contacts_only() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let mut carol = user(&suite, "carol")?;
    let mut stranger = user(&suite, "stranger")?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "presence")?;
    assert_eq!(announce(&mut alice, None, "", &mut bob)?, hash(&photo));
    let probe = |client: &mut Client| -> TestResult<String> {
        client.send("<presence type='probe' to='alice@localhost'/>")?;
        Ok(updates(&next_presence(client, is_from(DESK))?))
    };

    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    phone.send("<presence/>")?;
    let seen = updates(&next_presence(&mut phone, is_from(DESK))?);
    assert_eq!(seen, hash(&photo));
    assert_eq!(probe(&mut bob)?, hash(&photo));

    for client in [&mut carol, &mut stranger] {
        client.send("<presence/>")?;
    }
    carol.send("<presence type='subscribe' to='alice@localhost'/>")?;
    presences(&mut carol)?;
    alice.send("<presence type='subscribed' to='carol@localhost'/>")?;
    let seen = updates(&next_presence(&mut carol, is_from(DESK))?);
    assert_eq!(seen, hash(&photo));

    let seen = announce(&mut alice, Some(STRANGER), "", &mut stranger)?;
    assert_eq!(seen, NOTHING);
    assert_eq!(probe(&mut stranger)?, NOTHING);

    set_access(&mut alice, "whitelist", "whitelist")?;
    assert_eq!(probe(&mut bob)?, hash(&photo));
    assert_eq!(announce(&mut alice, None, "", &mut bob)?, NOTHING);
    assert_eq!(probe(&mut bob)?, NOTHING);
    close([alice, bob, phone, carol, stranger])
}

#[test]
fn a_new_avatar_waits_for_the_next_presence() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    assert_eq!(announce(&mut alice, None, "", &mut bob)?, NOTHING);
    for photo in [Photo::png(900), Photo::png(81_003)] {
        save(&mut alice, &photo.element())?;
        assert!(presences(&mut bob)?.is_empty());
        for to in [None, Some(BOB)] {
            assert_eq!(announce(&mut alice, to, "", &mut bob)?, hash(&photo));
        }
        let published = Photo::png(700);
        publish(&mut alice, DATA, &published.id, &published.data())?;
        publish(&mut alice, METADATA, &published.id, &published.metadata())?;
        assert!(presences(&mut bob)?.is_empty());
        assert_eq!(announce(&mut alice, None, "", &mut bob)?, hash(&published));
    }
    close([alice, bob])
}

#[test]
fn every_removal_of_the_avatar_removes_its_hash() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let photo = Photo::png(900);
    for remove in REMOVALS {
        publish_avatar(&mut alice, &photo, "open")?;
        assert_eq!(announce(&mut alice, None, "", &mut bob)?, hash(&photo));
        remove(&suite, &mut alice, &photo)?;
        for to in [None, Some(BOB)] {
            for sent in [NOTHING, OLD] {
                assert_eq!(announce(&mut alice, to, sent, &mut bob)?, sent);
            }
        }
        for node in [DATA, METADATA] {
            let node = node.replace(':', "%3A");
            suite.admin_delete(
                &format!("/v1/accounts/alice%40localhost/nodes/{node}"),
                None,
            )?;
        }
    }
    close([alice, bob])
}

#[test]
fn the_photo_and_its_hash_are_of_the_same_stored_picture() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let png = Photo::png(900);
    let jpeg = Photo::new("image/jpeg", b"\xff\xd8\xff", 800);
    let avif = Photo::new("image/avif", b"\0\0\0\x20ftypavif", 700);
    let mut capitals = Photo::png(900);
    capitals.id.make_ascii_uppercase();
    let mut named = Photo::png(900);
    named.id = "a-name".into();
    let access = publish_options(&[("pubsub#access_model", "open")]);
    for (stored, listed, shown) in [
        (&[&png, &jpeg][..], &[&png, &jpeg][..], Some(&jpeg)),
        (&[&jpeg, &png], &[&jpeg, &png], Some(&png)),
        (&[&jpeg], &[&avif, &png, &jpeg], Some(&jpeg)),
        (&[&named], &[&named], None),
        (&[&avif], &[&png, &jpeg], None),
        (&[&capitals], &[&capitals], Some(&png)),
    ] {
        for photo in stored {
            publish_with(&mut alice, DATA, &photo.id, &photo.data(), &access)?;
        }
        let infos: String = listed.iter().map(|photo| photo.info()).collect();
        let metadata = format!("<metadata xmlns='{METADATA}'>{infos}</metadata>");
        publish_with(&mut alice, METADATA, "listed", &metadata, &access)?;
        assert_photo(&answer(&mut bob, Some(ALICE))?, shown);
        let expected = shown.map(hash).unwrap_or_default();
        assert_eq!(announce(&mut alice, None, "", &mut bob)?, expected);

        save(
            &mut alice,
            &shown.map(|photo| photo.element()).unwrap_or_default(),
        )?;
        let page = retrieve(&mut alice, &format!("<items node='{METADATA}'/>"))?;
        let is_kept = page.ids() == ["listed"];
        assert_eq!(is_kept, shown.is_some(), "{:?}", page.items);
    }

    // Whether the vCard can show the format is only known from the picture itself.
    publish_with(&mut alice, DATA, &avif.id, &avif.data(), &access)?;
    publish_with(&mut alice, METADATA, "listed", &avif.metadata(), &access)?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, None);
    assert_eq!(announce(&mut alice, None, "", &mut bob)?, hash(&avif));
    close([alice, bob])
}

#[test]
fn a_presence_that_is_too_large_with_the_hash_is_refused() -> TestResult {
    let suite = start("")?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let with = |count: usize| {
        format!(
            "<many xmlns='urn:test:many'>{}</many>",
            "<a/>".repeat(count)
        )
    };
    announce(&mut alice, None, &with(127), &mut bob)?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "open")?;
    let seen = announce(&mut alice, None, &with(125), &mut bob)?;
    assert_eq!(seen, hash(&photo));

    presences(&mut alice)?;
    alice.send(&format!("<presence id='large'>{}</presence>", with(126)))?;
    let refusal = next_presence(&mut alice, has_id("large"))?;
    assert_eq!(refusal.attribute("type"), Some("error"), "{refusal:?}");
    refusal
        .child("jabber:client", "error")?
        .child("urn:ietf:params:xml:ns:xmpp-stanzas", "not-acceptable")?;
    assert!(presences(&mut bob)?.is_empty());
    close([alice, bob])
}

#[test]
fn a_room_shows_only_the_hash_of_an_avatar_that_everyone_may_see() -> TestResult {
    const NAMESPACE: &str = "http://jabber.org/protocol/muc";
    let suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = [{EXTENSIONS}, 'vcard', 'muc']"
    ))?;
    let (mut alice, mut bob) = contacts(&suite)?;
    let mut carol = user(&suite, "carol")?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "open")?;
    let enter = |client: &mut Client, room: &str, nick: &str| {
        client.send(&format!(
            "<presence to='{room}/{nick}'><x xmlns='{NAMESPACE}'/></presence>"
        ))
    };
    for (room, whois) in [
        ("hidden@conference.localhost", "moderators"),
        ("named@conference.localhost", "anyone"),
    ] {
        let occupant = &*format!("{room}/thirdwitch");
        let seen = |client: &mut Client| -> TestResult<String> {
            Ok(updates(&next_presence(client, is_from(occupant))?))
        };
        set_access(&mut alice, "open", "open")?;
        enter(&mut carol, room, "carol")?;
        carol.send(&format!("<iq type='set' to='{room}' id='form'><query xmlns='{NAMESPACE}#owner'><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE'><value>{NAMESPACE}#roomconfig</value></field><field var='muc#roomconfig_whois'><value>{whois}</value></field></x></query></iq>"))?;
        while carol.receive()?.attribute("id") != Some("form") {}
        enter(&mut alice, room, "thirdwitch")?;
        assert_eq!(seen(&mut carol)?, hash(&photo));
        assert_eq!(seen(&mut alice)?, hash(&photo));
        while alice.receive()?.name != "message" {}
        enter(&mut bob, room, "bob")?;
        assert_eq!(seen(&mut bob)?, hash(&photo));

        for (access, sent, expected) in [
            ("presence", NOTHING, NOTHING),
            ("presence", OLD, UNKNOWN),
            ("whitelist", OLD, UNKNOWN),
            ("open", UNKNOWN, &hash(&photo)),
            ("open", NO_PHOTO, NO_PHOTO),
        ] {
            set_access(&mut alice, access, "open")?;
            alice.send(&format!("<presence to='{occupant}'>{sent}</presence>"))?;
            for client in [&mut alice, &mut bob, &mut carol] {
                assert_eq!(seen(client)?, expected, "{access}, sent {sent}");
            }
        }
    }
    close([alice, bob, carol])
}

#[test]
fn users_of_another_server_get_the_hash_under_the_same_rules() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: format!("{EXTENSIONS}, 'vcard'"),
            b_extensions: "'roster'".into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("alice", PASSWORD)?;
    for name in ["bob", "stranger"] {
        pair.b.create_account(name, PASSWORD)?;
    }
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "desk")?;
    let mut stranger = pair.b.connect("stranger", PASSWORD, "desk")?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "presence")?;
    alice.send("<presence id='online'/>")?;
    next_presence(&mut alice, has_id("online"))?;
    for client in [&mut bob, &mut stranger] {
        client.send("<presence id='online'/>")?;
        next_presence(client, has_id("online"))?;
    }

    bob.send("<presence type='subscribe' to='alice@a.test'/>")?;
    next_presence(&mut alice, |presence| {
        presence.attribute("type") == Some("subscribe")
    })?;
    alice.send("<presence type='subscribed' to='bob@b.test'/>")?;
    let seen = updates(&next_presence(&mut bob, is_from("alice@a.test/desk"))?);
    assert_eq!(seen, hash(&photo));

    let to = Some("stranger@b.test/desk");
    for (access, directed, broadcast) in [
        ("presence", UNKNOWN, &*hash(&photo)),
        ("open", &hash(&photo), &hash(&photo)),
        ("whitelist", UNKNOWN, UNKNOWN),
    ] {
        set_access(&mut alice, access, access)?;
        assert_eq!(announce(&mut alice, to, OLD, &mut stranger)?, directed);
        assert_eq!(announce(&mut alice, None, OLD, &mut bob)?, broadcast);
    }
    close([alice, bob, stranger])?;
    pair.stop()
}

#[test]
fn an_account_announces_the_conversion_on_a_host_with_both_extensions() -> TestResult {
    for (extensions, is_expected) in [
        ("'roster', 'disco', 'pep', 'vcard'", true),
        ("'roster', 'disco', 'vcard', 'pep'", true),
        ("'roster', 'disco', 'pep'", false),
        ("'roster', 'disco', 'vcard'", false),
    ] {
        let suite = C2sSuite::with_extensions(extensions)?;
        let (mut alice, mut bob) = contacts(&suite)?;
        let mut stranger = user(&suite, "stranger")?;
        for (client, is_expected) in [
            (&mut alice, is_expected),
            (&mut bob, is_expected),
            (&mut stranger, false),
        ] {
            client.send(&format!(
                "<iq type='get' id='info' to='{ALICE}'><query xmlns='{INFO}'/></iq>"
            ))?;
            let reply = receive_other_than_presence(client)?;
            let is_announced = format!("{reply:?}").contains(FEATURE);
            assert_eq!(is_announced, is_expected, "{extensions}: {reply:?}");
        }
        assert_eq!(announce(&mut alice, None, OLD, &mut bob)?, OLD);
        close([alice, bob, stranger])?;
    }
    Ok(())
}
