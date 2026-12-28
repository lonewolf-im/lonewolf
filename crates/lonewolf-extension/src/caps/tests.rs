// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use futures_executor::block_on;
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::RoutedStanza;

use super::*;

const EXODUS: &str = "client/pc//Exodus 0.9.1<http://jabber.org/protocol/caps<http://jabber.org/protocol/disco#info<http://jabber.org/protocol/disco#items<http://jabber.org/protocol/muc<";
const PSI: &str = "<identity xml:lang='en' category='client' name='Psi 0.11' type='pc'/><identity xml:lang='el' category='client' name='Ψ 0.11' type='pc'/><feature var='http://jabber.org/protocol/caps'/><feature var='http://jabber.org/protocol/disco#info'/><feature var='http://jabber.org/protocol/disco#items'/><feature var='http://jabber.org/protocol/muc'/><x xmlns='jabber:x:data' type='result'><field var='FORM_TYPE' type='hidden'><value>urn:xmpp:dataforms:softwareinfo</value></field><field var='ip_version' type='text-multi'><value>ipv4</value><value>ipv6</value></field><field var='os'><value>Mac</value></field><field var='os_version'><value>10.5.1</value></field><field var='software'><value>Psi</value></field><field var='software_version'><value>0.11</value></field></x>";

/// The stanza as it arrives on a client stream.
pub(crate) fn stanza(xml: &str) -> RoutedStanza<GlobalChunkAllocator> {
    block_on(parse_stanza(xml))
}

pub(crate) async fn parse_stanza(xml: &str) -> RoutedStanza<GlobalChunkAllocator> {
    let input = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let config = ParserConfig {
        max_stanza_bytes: NonZeroUsize::new(1_048_576).unwrap(),
        arena: ArenaConfig::default(),
    };
    let mut parser = XmppParser::new(input.as_bytes(), config, GlobalChunkAllocator);
    assert!(matches!(
        parser.next_event().await.unwrap(),
        Some(StreamEvent::StreamStart { .. })
    ));
    let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await.unwrap() else {
        panic!("expected a stanza");
    };
    RoutedStanza::from_parsed(parsed)
}

fn answer(content: &str) -> RoutedStanza<GlobalChunkAllocator> {
    stanza(&format!(
        "<iq type='result' id='1'><query xmlns='{INFO_NAMESPACE}'>{content}</query></iq>"
    ))
}

fn hashed(input: &str) -> String {
    STANDARD.encode(Sha1::digest(input))
}

fn check(content: &str, ver: &str) -> Verification {
    let answer = answer(content);
    let view = answer.resolve().unwrap();
    verify(&view.child("query", INFO_NAMESPACE).unwrap().unwrap(), ver)
}

/// Whether `content` is verified by the hash of `input`.
fn assert_hashed_as(content: &str, input: &str) {
    assert_eq!(
        check(content, &hashed(input)),
        Verification::Match,
        "{content}"
    );
}

fn assert_malformed(content: &str) {
    assert_eq!(
        check(content, &hashed("")),
        Verification::Malformed,
        "{content}"
    );
}

fn wanted(content: &str) -> Vec<Box<str>> {
    let answer = answer(content);
    let view = answer.resolve().unwrap();
    wanted_nodes(&view.child("query", INFO_NAMESPACE).unwrap().unwrap())
}

fn form(kind: &str, fields: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='result'><field var='FORM_TYPE' type='hidden'><value>{kind}</value></field>{fields}</x>"
    )
}

fn features(names: impl IntoIterator<Item = String>) -> String {
    names
        .into_iter()
        .map(|name| format!("<feature var='{name}'/>"))
        .collect()
}

#[test]
fn the_simple_example_of_the_specification_is_verified() {
    let content = "<identity category='client' type='pc' name='Exodus 0.9.1'/><feature var='http://jabber.org/protocol/muc'/><feature var='http://jabber.org/protocol/disco#items'/><feature var='http://jabber.org/protocol/disco#info'/><feature var='http://jabber.org/protocol/caps'/>";
    let ver = "QgayPKawpkPSDYmwT/WM94uAlu0=";
    assert_eq!(hashed(EXODUS), ver);
    assert_eq!(check(content, ver), Verification::Match);
    for other in [
        "",
        "QgayPKawpkPSDYmwT/WM94uAlu0",
        "QgayPKawpkPSDYmwT/WM94uAlu1=",
        "qgaypkawpkpsdymwt/wm94ualu0=",
        &"A".repeat(128),
    ] {
        assert_eq!(check(content, other), Verification::Mismatch, "{other}");
    }
}

#[test]
fn the_complex_example_of_the_specification_is_verified() {
    assert_eq!(
        check(PSI, "q07IKJEyjvHSyhy//CH0CxmKi8w="),
        Verification::Match
    );
}

#[test]
fn every_part_is_sorted_by_octets() {
    let identities = "<identity category='client' type='pc-x' name='b'/><identity category='client' type='pc' name='é'/><identity category='client' type='pc' name='z'/><identity category='client' type='pc' xml:lang='de' name='a'/><identity category='Client' type='pc'/>";
    let features = "<feature var='a'/><feature var='Z'/><feature var='é'/><feature var='~'/>";
    let forms = format!(
        "{}{}",
        form(
            "urn:b",
            "<field var='two'><value>é</value><value>z</value><value/><value>Z</value></field><field var='one'/>"
        ),
        form("urn:B", "")
    );
    assert_hashed_as(
        &format!("{forms}{features}{identities}"),
        "Client/pc//<client/pc//z<client/pc//é<client/pc/de/a<client/pc-x//b<Z<a<~<é<urn:B<urn:b<one<two<<Z<z<é<",
    );
}

#[test]
fn repeated_identities_features_and_form_types_are_malformed() {
    let identity = "<identity category='client' type='pc' xml:lang='en' name='a'/>";
    let feature = "<feature var='a'/>";
    let kind = form("urn:a", "");
    for part in [identity, feature, &kind] {
        assert_malformed(&format!("{part}{part}"));
    }
    assert_malformed(&format!(
        "{kind}{}",
        kind.replace("type='hidden'", "type='text-single'")
    ));
    assert_malformed(
        "<x xmlns='jabber:x:data'><field var='FORM_TYPE' type='hidden'><value>a</value><value>b</value></field></x>",
    );
    assert_hashed_as(
        "<x xmlns='jabber:x:data'><field var='FORM_TYPE' type='hidden'><value>a</value><value>a</value></field></x>",
        "a<",
    );
    assert_hashed_as(
        "<identity category='client' type='pc' xml:lang='en' name='a'/><identity category='client' type='pc' name='a'/>",
        "client/pc//a<client/pc/en/a<",
    );
}

#[test]
fn a_form_without_a_hidden_form_type_is_ignored() {
    let kept = form("urn:b", "");
    for ignored in [
        "<x xmlns='jabber:x:data'><field var='a'><value>b</value></field></x>",
        "<x xmlns='jabber:x:data'><field var='FORM_TYPE' type='hidden'/></x>",
        "<x xmlns='jabber:x:data'><field var='FORM_TYPE'><value>urn:a</value></field></x>",
        "<x xmlns='jabber:x:data'><field var='FORM_TYPE' type='text-single'><value>urn:a</value></field></x>",
    ] {
        assert_hashed_as(&format!("<feature var='a'/>{ignored}{kept}"), "a<urn:b<");
    }
}

#[test]
fn an_escaped_less_than_sign_in_the_text_is_hashed_as_four_characters() {
    assert_hashed_as(
        "<feature var='a&amp;lt;http://jabber.org/protocol/muc'/>",
        "a&lt;http://jabber.org/protocol/muc<",
    );
}

#[test]
fn a_result_that_hides_the_wanted_nodes_of_the_same_hash_is_malformed() {
    let honest = "<identity category='client' type='pc' name='a'/><feature var='b'/><feature var='http://c/d+notify'/><feature var='n+notify'/>";
    let input = "client/pc//a<b<http://c/d+notify<n+notify<";
    assert_hashed_as(honest, input);
    for forged in [
        "<identity category='client' type='pc' name='a'/><feature var='b&lt;http://c/d+notify&lt;n+notify'/>",
        "<identity category='client' type='pc' name='a&lt;b'/><feature var='http://c/d+notify'/><feature var='n+notify'/>",
        &format!(
            "<identity category='client' type='pc' name='a'/><feature var='b'/><feature var='http://c/d+notify'/>{}",
            form("n+notify", "")
        ),
        &format!(
            "<identity category='client' type='pc' name='a'/>{}",
            form(
                "b",
                "<field var='http://c/d+notify'/><field var='n+notify'/>"
            )
        ),
        &format!(
            "<identity category='client' type='pc' name='a'/>{}",
            form(
                "b",
                "<field var='http://c/d+notify'><value>n+notify</value></field>"
            )
        ),
        "<identity category='client' type='pc' name='a'/><identity category='b&lt;http:' type='' xml:lang='c' name='d+notify'/><feature var='n+notify'/>",
    ] {
        assert_eq!(
            check(forged, &hashed(input)),
            Verification::Malformed,
            "{forged}"
        );
    }
    for text in [
        "<identity category='http:' type='' xml:lang='c' name='d+notify'/>",
        &form("n+notify", ""),
        &form("b", "<field var='n+notify'/>"),
        &form("b", "<field var='c'><value>n+notify</value></field>"),
    ] {
        assert_malformed(text);
    }
}

#[test]
fn a_result_over_a_bound_is_malformed() {
    let identities = |count| -> String {
        (0..count)
            .map(|index| format!("<identity category='client' type='{index}'/>"))
            .collect()
    };
    let forms = |count| -> String {
        (0..count)
            .map(|index| form(&format!("urn:{index}"), ""))
            .collect()
    };
    let features = |count| features((0..count).map(|index| index.to_string()));
    for (at, over) in [
        (identities(MAX_IDENTITIES), identities(MAX_IDENTITIES + 1)),
        (features(MAX_FEATURES), features(MAX_FEATURES + 1)),
        (forms(MAX_FORMS), forms(MAX_FORMS + 1)),
    ] {
        assert_eq!(check(&at, "other"), Verification::Mismatch);
        assert_eq!(check(&over, "other"), Verification::Malformed);
    }
    let untyped = "<x xmlns='jabber:x:data'/>";
    assert_malformed(&untyped.repeat(MAX_FORMS + 1));
}

#[test]
fn wanted_nodes_are_the_names_before_the_suffix() {
    let long = "n".repeat(MAX_PUBSUB_NODE_ID_BYTES);
    let content = features([
        "urn:xmpp:bookmarks:1+notify".into(),
        "http://jabber.org/protocol/tune+notify".into(),
        "http://jabber.org/protocol/mood".into(),
        "+notify".into(),
        "a+notify+notify".into(),
        "b+NOTIFY".into(),
        "urn:xmpp:bookmarks:1+notify".into(),
        format!("{long}+notify"),
        format!("{long}n+notify"),
    ]);
    let ignored = "<feature xmlns='urn:other' var='c+notify'/><identity category='client' type='pc' name='d+notify'/>";
    assert_eq!(
        wanted(&format!("{content}{ignored}")),
        [
            "a+notify",
            "http://jabber.org/protocol/tune",
            &long,
            "urn:xmpp:bookmarks:1",
        ]
        .map(Box::from)
    );
}

#[test]
fn wanted_nodes_stop_at_the_bound_in_an_order_that_the_sender_does_not_choose() {
    let names: Vec<_> = (0..=MAX_WANTED_NODES)
        .map(|index| format!("{index:03}+notify"))
        .collect();
    let expected: Vec<Box<str>> = (0..MAX_WANTED_NODES)
        .map(|index| format!("{index:03}").into())
        .collect();
    assert_eq!(wanted(&features(names.iter().cloned())), expected);
    assert_eq!(wanted(&features(names.into_iter().rev())), expected);
}

#[test]
fn wanted_nodes_that_do_not_fit_are_ignored_in_the_same_order() {
    let long = |first: char| format!("{first}{}", "n".repeat(MAX_PUBSUB_NODE_ID_BYTES - 1));
    let mut expected: Vec<_> = ('a'..='p').map(long).collect();
    expected.push("r".repeat(16));
    assert_eq!(expected.concat().len(), 4_096);

    let mut names = expected.clone();
    names.extend([long('q'), "s".into()]);
    for _ in 0..2 {
        names.reverse();
        let sent = features(names.iter().map(|name| format!("{name}+notify")));
        let kept: Vec<_> = wanted(&sent).into_iter().map(String::from).collect();
        assert_eq!(kept, expected);
    }
}

#[test]
fn announced_capabilities_need_a_node_and_a_ver_within_their_bounds() {
    let read = |capabilities: &str| {
        let presence = stanza(&format!("<presence>{capabilities}</presence>"));
        let view = presence.resolve().unwrap();
        announced(&view).map(|announced| {
            (
                announced.hash.map(str::len),
                announced.node.len(),
                announced.ver.len(),
            )
        })
    };
    let element = |hash: usize, node: usize, ver: usize| {
        format!(
            "<c xmlns='{NAMESPACE}' hash='{}' node='{}' ver='{}'/>",
            "h".repeat(hash),
            "n".repeat(node),
            "v".repeat(ver)
        )
    };
    let bounds = (MAX_HASH_BYTES, MAX_NODE_BYTES, MAX_VER_BYTES);
    assert_eq!(
        read(&element(bounds.0, bounds.1, bounds.2)),
        Some((Some(bounds.0), bounds.1, bounds.2))
    );
    for over in [
        element(bounds.0 + 1, bounds.1, bounds.2),
        element(bounds.0, bounds.1 + 1, bounds.2),
        element(bounds.0, bounds.1, bounds.2 + 1),
    ] {
        assert_eq!(read(&over), None);
    }
    assert_eq!(
        read(&format!("<c xmlns='{NAMESPACE}' node='n' ver='v'/>")),
        Some((None, 1, 1))
    );
    for incomplete in [
        "",
        "<c xmlns='urn:other' hash='sha-1' node='n' ver='v'/>",
        &format!("<c xmlns='{NAMESPACE}' hash='sha-1' ver='v'/>"),
        &format!("<c xmlns='{NAMESPACE}' hash='sha-1' node='n'/>"),
    ] {
        assert_eq!(read(incomplete), None, "{incomplete}");
    }
}
