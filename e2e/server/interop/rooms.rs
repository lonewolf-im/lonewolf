// SPDX-License-Identifier: Apache-2.0

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;

use super::peer::{
    CLIENT, MUC, MUC_USER, Peer, PeerServer, assert_delayed, assert_error, assert_item,
    assert_message, assert_new_nickname, assert_no_status, assert_presence, assert_real_address,
    assert_status, assert_subject, available, client_config, version,
};
use super::process::Server;
use super::support::pki::FederationCa;
use super::support::xml::Element;
use super::support::{C2sSuite, Client};
use super::{ADMIN_SOCKET, TestResult, admin, create_account};

const LOG_VARIABLE: &str = "LONEWOLF_INTEROP_LOG_DIR";
const LOSS_TIMEOUT: Duration = Duration::from_secs(60);
const PASSWORD: &str = "ocean copper lantern meadow";
const HOST: &str = "lonewolf.test";
const SERVICE: &str = "conference.lonewolf.test";
const COVEN: &str = "coven@conference.lonewolf.test";
const CELLAR: &str = "cellar@conference.lonewolf.test";
const ALICE: &str = "alice@lonewolf.test/desk";
const CAROL: &str = "carol@lonewolf.test/tablet";

const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";
const DISCO_ITEMS: &str = "http://jabber.org/protocol/disco#items";
const MUC_ADMIN: &str = "http://jabber.org/protocol/muc#admin";
const MUC_OWNER: &str = "http://jabber.org/protocol/muc#owner";
const CARBONS: &str = "urn:xmpp:carbons:2";
const FORWARD: &str = "urn:xmpp:forward:0";
const DATA_FORM: &str = "jabber:x:data";

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_user_chats_in_a_room_here() -> TestResult {
    run(
        Peer::Prosody,
        "user-in-a-room-here",
        peer_user_chats_in_a_room_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_user_chats_in_a_room_here() -> TestResult {
    run(
        Peer::Ejabberd,
        "user-in-a-room-here",
        peer_user_chats_in_a_room_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_user_is_moderated_invited_and_banned_here() -> TestResult {
    run(
        Peer::Prosody,
        "moderation",
        peer_user_is_moderated_invited_and_banned_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_user_is_moderated_invited_and_banned_here() -> TestResult {
    run(
        Peer::Ejabberd,
        "moderation",
        peer_user_is_moderated_invited_and_banned_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_user_sees_real_addresses_only_in_a_non_anonymous_room_here() -> TestResult {
    run(
        Peer::Prosody,
        "real-addresses",
        peer_user_sees_real_addresses_only_in_a_non_anonymous_room_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_user_sees_real_addresses_only_in_a_non_anonymous_room_here() -> TestResult {
    run(
        Peer::Ejabberd,
        "real-addresses",
        peer_user_sees_real_addresses_only_in_a_non_anonymous_room_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_user_has_its_nickname_kept_adapted_or_refused_here() -> TestResult {
    run(
        Peer::Prosody,
        "nicknames",
        peer_user_has_its_nickname_kept_adapted_or_refused_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_user_has_its_nickname_kept_adapted_or_refused_here() -> TestResult {
    run(
        Peer::Ejabberd,
        "nicknames",
        peer_user_has_its_nickname_kept_adapted_or_refused_here,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_rooms_serve_a_local_user_until_they_are_destroyed() -> TestResult {
    run(
        Peer::Prosody,
        "local-user-in-a-room-there",
        rooms_there_serve_a_local_user_until_they_are_destroyed,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_rooms_serve_a_local_user_until_they_are_destroyed() -> TestResult {
    run(
        Peer::Ejabberd,
        "local-user-in-a-room-there",
        rooms_there_serve_a_local_user_until_they_are_destroyed,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn prosody_users_leave_with_333_after_their_server_is_lost() -> TestResult {
    run(
        Peer::Prosody,
        "lost-peer",
        peer_users_leave_with_333_after_their_server_is_lost,
    )
}

#[test]
#[ignore = "needs a container runtime; see e2e/server/interop/README.md"]
fn ejabberd_users_leave_with_333_after_their_server_is_lost() -> TestResult {
    run(
        Peer::Ejabberd,
        "lost-peer",
        peer_users_leave_with_333_after_their_server_is_lost,
    )
}

fn run(peer: Peer, name: &str, scenario: fn(&mut Federation) -> TestResult) -> TestResult {
    let mut temporary = tempfile::tempdir()?;
    let logs = match std::env::var_os(LOG_VARIABLE) {
        Some(path) => std::path::absolute(path)?.join(format!("{}-{name}", peer.name())),
        None => {
            temporary.disable_cleanup(true);
            temporary.path().to_owned()
        }
    };
    fs::create_dir_all(&logs)?;
    println!("logs: {}", logs.display());
    let mut federation = Federation::start(peer, &logs)?;
    scenario(&mut federation)?;
    federation.lonewolf.stop(Signal::SIGTERM)?;
    drop(federation);
    temporary.disable_cleanup(false);
    Ok(())
}

struct Federation {
    peer: Peer,
    remote: PeerServer,
    lonewolf: Server,
    clients: C2sSuite,
    _files: tempfile::TempDir,
}

impl Federation {
    fn start(peer: Peer, logs: &Path) -> TestResult<Self> {
        let files = tempfile::tempdir()?;
        let ca = FederationCa::new(files.path())?;
        let remote = PeerServer::start(
            peer,
            &ca,
            files.path(),
            &[HOST, SERVICE],
            logs.join("peer.log"),
        )?;
        ca.server(files.path(), "lonewolf", &[HOST, SERVICE])?;
        let mut lonewolf = Server::start_with_log(
            &format!(
                r#"
default_host = "{HOST}"
[hosts."{HOST}"]
extensions = ["roster", "disco", "version", "carbons", "muc"]
[hosts."{HOST}".tls]
certificate_chain_path = {:?}
private_key_path = {:?}
[[c2s.listeners]]
address = "127.0.0.1:0"
[s2s]
# With one connection for each direction, both servers must sign in.
bidirectional = false
[[s2s.listeners]]
address = "{}"
[s2s.tls]
trust_anchors_path = {:?}
[s2s.routes]
"{}" = ["{address}"]
"{}" = ["{address}"]
[admin]
socket_path = "{ADMIN_SOCKET}"
"#,
                files.path().join("certificate-lonewolf.pem"),
                files.path().join("private-key-lonewolf.pem"),
                remote.lonewolf_address(),
                ca.trust_anchors_path(),
                peer.domain(),
                peer.conference(),
                address = remote.server_address(),
            ),
            2,
            Some(logs.join("server.log")),
        )?;
        let address = lonewolf.ready_with(|readiness| readiness.c2s[0])?;
        for user in ["alice", "carol"] {
            create_account(&lonewolf, &format!("{user}@{HOST}"), PASSWORD)?;
        }
        for user in ["bob", "dana"] {
            remote.create_account(user, PASSWORD)?;
        }
        let version = version(
            &mut remote.client("dana", PASSWORD, "version")?,
            peer.domain(),
        )?;
        println!("peer: {version}");
        fs::write(logs.join("version.txt"), version)?;
        Ok(Self {
            peer,
            remote,
            lonewolf,
            clients: C2sSuite {
                address,
                tls: client_config(&ca)?,
                domain: Some(HOST),
            },
            _files: files,
        })
    }

    fn local(&self, user: &str, resource: &str) -> TestResult<Client> {
        Client::connect(&self.clients, user, PASSWORD, resource)
    }

    fn remote(&self, user: &str, resource: &str) -> TestResult<Client> {
        let mut client = self.remote.client(user, PASSWORD, resource)?;
        available(
            &mut client,
            &format!("{user}@{}/{resource}", self.peer.domain()),
        )?;
        Ok(client)
    }

    /// Lonewolf lists only links that signed in, and SASL EXTERNAL is the only way to do so.
    fn assert_linked(&self, local: &str, remote: &str) -> TestResult {
        let page: serde_json::Value =
            serde_json::from_str(&admin(&self.lonewolf, "GET", "/v1/s2s/connections", "")?)?;
        let links = page["connections"]
            .as_array()
            .ok_or("no list of connections")?;
        for direction in ["inbound", "outbound"] {
            assert!(
                links.iter().any(|link| link["local_domain"] == local
                    && link["remote_domain"] == remote
                    && link["direction"] == direction),
                "no {direction} link between {local} and {remote}: {page}"
            );
        }
        Ok(())
    }
}

fn request(
    client: &mut Client,
    kind: &str,
    to: &str,
    id: &str,
    payload: &str,
) -> TestResult<Element> {
    client.send(&format!(
        "<iq type='{kind}' to='{to}' id='{id}'>{payload}</iq>"
    ))?;
    expect_result(client, to, id)
}

fn features(client: &mut Client, to: &str, id: &str) -> TestResult<Vec<String>> {
    let reply = request(
        client,
        "get",
        to,
        id,
        &format!("<query xmlns='{DISCO_INFO}'/>"),
    )?;
    Ok(reply
        .child(DISCO_INFO, "query")?
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var").map(str::to_owned))
        .collect())
}

fn enter(client: &mut Client, occupant: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}'><x xmlns='{MUC}'/></presence>"
    ))
}

/// Creates a room with the given values of its configuration form and returns after every answer to it.
fn create_room(owner: &mut Client, occupant: &str, settings: &[(&str, &str)]) -> TestResult {
    let (room, _) = occupant.split_once('/').ok_or("no nickname")?;
    enter(owner, occupant)?;
    let created = owner.receive()?;
    assert_presence(&created, None, occupant);
    assert_item(&created, "owner", "moderator");
    assert_status(&created, "110");
    assert_status(&created, "201");
    assert_subject(&owner.receive()?, room, "")?;
    configure(owner, room, "create", settings)?;
    expect_result(owner, room, "create")?;
    if !settings.is_empty() {
        let notice = owner.receive()?;
        assert_eq!(notice.attribute("from"), Some(room), "{notice:?}");
        notice.child(MUC_USER, "x")?.child(MUC_USER, "status")?;
    }
    Ok(())
}

fn configure(owner: &mut Client, room: &str, id: &str, settings: &[(&str, &str)]) -> TestResult {
    let fields = settings
        .iter()
        .map(|(name, value)| {
            format!("<field var='muc#roomconfig_{name}'><value>{value}</value></field>")
        })
        .collect::<String>();
    owner.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{MUC_OWNER}'><x xmlns='{DATA_FORM}' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/muc#roomconfig</value></field>{fields}</x></query></iq>"
    ))
}

fn say(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{room}' id='{id}'><body>{id}</body></message>"
    ))
}

fn whisper(client: &mut Client, occupant: &str, id: &str) -> TestResult {
    client.send(&format!("<message type='chat' to='{occupant}' id='{id}'><body>{id}</body><x xmlns='{MUC_USER}'/></message>"))
}

fn administer(client: &mut Client, room: &str, id: &str, item: &str) -> TestResult {
    client.send(&format!("<iq type='set' to='{room}' id='{id}'><query xmlns='{MUC_ADMIN}'><item {item}/></query></iq>"))
}

fn expect_result(client: &mut Client, from: &str, id: &str) -> TestResult<Element> {
    let reply = client.receive()?;
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(from), "{reply:?}");
    Ok(reply)
}

fn expect_refusal(client: &mut Client, from: &str, kind: &str, condition: &str) -> TestResult {
    let refusal = client.receive()?;
    assert_eq!(refusal.attribute("from"), Some(from), "{refusal:?}");
    assert_error(&refusal, kind, condition)
}

fn peer_user_chats_in_a_room_here(federation: &mut Federation) -> TestResult {
    let domain = federation.peer.domain();
    let bob_jid = format!("bob@{domain}/phone");
    let firstwitch = format!("{COVEN}/firstwitch");
    let thirdwitch = format!("{COVEN}/thirdwitch");
    let fourthwitch = format!("{COVEN}/fourthwitch");
    let mut alice = federation.local("alice", "desk")?;
    let mut bob = federation.remote("bob", "phone")?;

    create_room(&mut alice, &firstwitch, &[("publicroom", "1")])?;
    say(&mut alice, COVEN, "before")?;
    assert_message(&alice.receive()?, "groupchat", &firstwitch, "before")?;
    alice.send(&format!(
        "<message type='groupchat' to='{COVEN}'><subject>Fire Burn</subject></message>"
    ))?;
    assert_subject(&alice.receive()?, &firstwitch, "Fire Burn")?;

    assert!(features(&mut bob, SERVICE, "service")?.contains(&MUC.to_owned()));
    let rooms = request(
        &mut bob,
        "get",
        SERVICE,
        "rooms",
        &format!("<query xmlns='{DISCO_ITEMS}'/>"),
    )?;
    let rooms = &rooms.child(DISCO_ITEMS, "query")?.children;
    assert_eq!(rooms.len(), 1, "{rooms:?}");
    assert_eq!(rooms[0].attribute("jid"), Some(COVEN));
    let room = features(&mut bob, COVEN, "room")?;
    for feature in [MUC, "muc_public", "muc_open", "muc_semianonymous"] {
        assert!(room.iter().any(|name| name == feature), "{room:?}");
    }

    enter(&mut bob, &thirdwitch)?;
    let occupant = bob.receive()?;
    assert_presence(&occupant, None, &firstwitch);
    assert_item(&occupant, "owner", "moderator");
    assert_no_status(&occupant, "110");
    let own = bob.receive()?;
    assert_presence(&own, None, &thirdwitch);
    assert_item(&own, "none", "participant");
    assert_status(&own, "110");
    let history = bob.receive()?;
    assert_message(&history, "groupchat", &firstwitch, "before")?;
    assert_delayed(&history, COVEN)?;
    assert_subject(&bob.receive()?, &firstwitch, "Fire Burn")?;
    let joined = alice.receive()?;
    assert_presence(&joined, None, &thirdwitch);
    assert_item(&joined, "none", "participant");
    assert_real_address(&joined, Some(&bob_jid));

    say(&mut alice, COVEN, "from-alice")?;
    say(&mut bob, COVEN, "from-bob")?;
    for client in [&mut alice, &mut bob] {
        let mut messages = [client.receive()?, client.receive()?];
        messages.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
        assert_message(&messages[0], "groupchat", &firstwitch, "from-alice")?;
        assert_message(&messages[1], "groupchat", &thirdwitch, "from-bob")?;
    }

    whisper(&mut alice, &thirdwitch, "to-bob")?;
    let private = bob.receive()?;
    assert_message(&private, "chat", &firstwitch, "to-bob")?;
    private.child(MUC_USER, "x")?;
    whisper(&mut bob, &firstwitch, "to-alice")?;
    let private = alice.receive()?;
    assert_message(&private, "chat", &thirdwitch, "to-alice")?;
    private.child(MUC_USER, "x")?;

    bob.send(&format!("<presence to='{fourthwitch}'/>"))?;
    for (client, own) in [(&mut alice, false), (&mut bob, true)] {
        let old = client.receive()?;
        assert_presence(&old, Some("unavailable"), &thirdwitch);
        assert_status(&old, "303");
        assert_new_nickname(&old, "fourthwitch");
        let new = client.receive()?;
        assert_presence(&new, None, &fourthwitch);
        assert_item(&new, "none", "participant");
        assert_own(&new, own);
    }

    bob.send(&format!(
        "<presence to='{fourthwitch}'><show>away</show></presence>"
    ))?;
    for (client, own) in [(&mut alice, false), (&mut bob, true)] {
        let away = client.receive()?;
        assert_presence(&away, None, &fourthwitch);
        assert_eq!(away.child(CLIENT, "show")?.text, "away");
        assert_own(&away, own);
    }
    federation.assert_linked(SERVICE, domain)?;

    bob.send(&format!(
        "<presence type='unavailable' to='{fourthwitch}'/>"
    ))?;
    for (client, own) in [(&mut alice, false), (&mut bob, true)] {
        let left = client.receive()?;
        assert_presence(&left, Some("unavailable"), &fourthwitch);
        assert_item(&left, "none", "none");
        assert_own(&left, own);
    }
    Ok(())
}

fn assert_own(presence: &Element, own: bool) {
    if own {
        assert_status(presence, "110");
    } else {
        assert_no_status(presence, "110");
    }
}

fn peer_user_is_moderated_invited_and_banned_here(federation: &mut Federation) -> TestResult {
    let domain = federation.peer.domain();
    let bob_bare = format!("bob@{domain}");
    let firstwitch = format!("{COVEN}/firstwitch");
    let thirdwitch = format!("{COVEN}/thirdwitch");
    let mut alice = federation.local("alice", "desk")?;
    let mut bob = federation.remote("bob", "phone")?;

    create_room(&mut alice, &firstwitch, &[("moderatedroom", "1")])?;
    enter(&mut bob, &thirdwitch)?;
    assert_presence(&bob.receive()?, None, &firstwitch);
    let own = bob.receive()?;
    assert_presence(&own, None, &thirdwitch);
    assert_item(&own, "none", "visitor");
    assert_status(&own, "110");
    assert_subject(&bob.receive()?, COVEN, "")?;
    assert_item(&alice.receive()?, "none", "visitor");

    for (role, message) in [("participant", "voiced"), ("visitor", "silenced")] {
        administer(
            &mut alice,
            COVEN,
            message,
            &format!("nick='thirdwitch' role='{role}'"),
        )?;
        expect_result(&mut alice, COVEN, message)?;
        for (client, own) in [(&mut alice, false), (&mut bob, true)] {
            let changed = client.receive()?;
            assert_presence(&changed, None, &thirdwitch);
            assert_item(&changed, "none", role);
            assert_own(&changed, own);
        }
        say(&mut bob, COVEN, message)?;
        if role == "visitor" {
            expect_refusal(&mut bob, COVEN, "auth", "forbidden")?;
        } else {
            assert_message(&bob.receive()?, "groupchat", &thirdwitch, message)?;
            assert_message(&alice.receive()?, "groupchat", &thirdwitch, message)?;
        }
    }

    administer(&mut alice, COVEN, "kick", "nick='thirdwitch' role='none'")?;
    let kicked = bob.receive()?;
    assert_presence(&kicked, Some("unavailable"), &thirdwitch);
    assert_item(&kicked, "none", "none");
    assert_status(&kicked, "307");
    expect_result(&mut alice, COVEN, "kick")?;
    let kicked = alice.receive()?;
    assert_presence(&kicked, Some("unavailable"), &thirdwitch);
    assert_status(&kicked, "307");
    enter(&mut bob, &thirdwitch)?;
    assert_presence(&bob.receive()?, None, &firstwitch);
    assert_status(&bob.receive()?, "110");
    assert_message(&bob.receive()?, "groupchat", &thirdwitch, "voiced")?;
    assert_subject(&bob.receive()?, COVEN, "")?;
    assert_presence(&alice.receive()?, None, &thirdwitch);

    let host = format!("{CELLAR}/firstwitch");
    let guest = format!("{CELLAR}/thirdwitch");
    create_room(&mut alice, &host, &[("membersonly", "1")])?;
    enter(&mut bob, &guest)?;
    expect_refusal(&mut bob, &guest, "auth", "registration-required")?;
    administer(
        &mut alice,
        CELLAR,
        "member",
        &format!("jid='{bob_bare}' affiliation='member'"),
    )?;
    expect_result(&mut alice, CELLAR, "member")?;
    let invitation = bob.receive()?;
    invitation.assert_name(CLIENT, "message");
    assert_eq!(invitation.attribute("from"), Some(CELLAR), "{invitation:?}");
    let invite = invitation.child(MUC_USER, "x")?.child(MUC_USER, "invite")?;
    assert_eq!(invite.attribute("from"), Some("alice@lonewolf.test"));
    enter(&mut bob, &guest)?;
    assert_presence(&bob.receive()?, None, &host);
    let own = bob.receive()?;
    assert_presence(&own, None, &guest);
    assert_item(&own, "member", "participant");
    assert_subject(&bob.receive()?, CELLAR, "")?;
    assert_item(&alice.receive()?, "member", "participant");
    federation.assert_linked(SERVICE, domain)?;

    administer(
        &mut alice,
        CELLAR,
        "ban",
        &format!("jid='{bob_bare}' affiliation='outcast'"),
    )?;
    expect_result(&mut alice, CELLAR, "ban")?;
    for client in [&mut alice, &mut bob] {
        let banned = client.receive()?;
        assert_presence(&banned, Some("unavailable"), &guest);
        assert_item(&banned, "outcast", "none");
        assert_status(&banned, "301");
    }
    enter(&mut bob, &guest)?;
    expect_refusal(&mut bob, &guest, "auth", "forbidden")
}

fn peer_user_sees_real_addresses_only_in_a_non_anonymous_room_here(
    federation: &mut Federation,
) -> TestResult {
    let domain = federation.peer.domain();
    let bob_jid = format!("bob@{domain}/phone");
    let mut alice = federation.local("alice", "desk")?;
    let mut carol = federation.local("carol", "tablet")?;
    let mut bob = federation.remote("bob", "phone")?;

    for (room, settings, visible) in [
        (COVEN, &[][..], false),
        (CELLAR, &[("whois", "anyone")], true),
    ] {
        let shown = |jid| visible.then_some(jid);
        let firstwitch = format!("{room}/firstwitch");
        let secondwitch = format!("{room}/secondwitch");
        let thirdwitch = format!("{room}/thirdwitch");
        let hecate = format!("{room}/hecate");
        create_room(&mut alice, &firstwitch, settings)?;

        enter(&mut bob, &thirdwitch)?;
        let occupant = bob.receive()?;
        assert_presence(&occupant, None, &firstwitch);
        assert_real_address(&occupant, shown(ALICE));
        let own = bob.receive()?;
        assert_presence(&own, None, &thirdwitch);
        assert_status(&own, "110");
        assert_real_address(&own, shown(&bob_jid));
        if visible {
            assert_status(&own, "100");
        } else {
            assert_no_status(&own, "100");
        }
        assert_subject(&bob.receive()?, room, "")?;
        assert_real_address(&alice.receive()?, Some(&bob_jid));

        enter(&mut carol, &secondwitch)?;
        let joined = bob.receive()?;
        assert_presence(&joined, None, &secondwitch);
        assert_real_address(&joined, shown(CAROL));
        carol.send(&format!("<presence to='{hecate}'/>"))?;
        let old = bob.receive()?;
        assert_presence(&old, Some("unavailable"), &secondwitch);
        assert_status(&old, "303");
        assert_real_address(&old, shown(CAROL));
        let new = bob.receive()?;
        assert_presence(&new, None, &hecate);
        assert_real_address(&new, shown(CAROL));
        carol.send(&format!("<presence type='unavailable' to='{hecate}'/>"))?;
        let left = bob.receive()?;
        assert_presence(&left, Some("unavailable"), &hecate);
        assert_item(&left, "none", "none");
        assert_real_address(&left, shown(CAROL));
        for (kind, occupant) in [
            (None, &secondwitch),
            (Some("unavailable"), &secondwitch),
            (None, &hecate),
            (Some("unavailable"), &hecate),
        ] {
            assert_presence(&alice.receive()?, kind, occupant);
        }
    }
    federation.assert_linked(SERVICE, domain)
}

fn peer_user_has_its_nickname_kept_adapted_or_refused_here(
    federation: &mut Federation,
) -> TestResult {
    let firstwitch = format!("{COVEN}/firstwitch");
    let mut alice = federation.local("alice", "desk")?;
    let mut bob = federation.remote("bob", "phone")?;
    create_room(&mut alice, &firstwitch, &[])?;

    let cyrillic = format!("{COVEN}/Геката");
    enter(&mut bob, &cyrillic)?;
    assert_presence(&bob.receive()?, None, &firstwitch);
    let own = bob.receive()?;
    assert_presence(&own, None, &cyrillic);
    assert_status(&own, "110");
    assert_no_status(&own, "210");
    assert_subject(&bob.receive()?, COVEN, "")?;
    assert_presence(&alice.receive()?, None, &cyrillic);

    let chinese = format!("{COVEN}/魔女");
    let heath = format!("{COVEN}/Heath");
    for (previous, asked, given) in [
        (&cyrillic, &chinese, &chinese),
        (&chinese, &format!("{COVEN}/\u{210c}eath"), &heath),
    ] {
        bob.send(&format!("<presence to='{asked}'/>"))?;
        for (client, own) in [(&mut alice, false), (&mut bob, true)] {
            let old = client.receive()?;
            assert_presence(&old, Some("unavailable"), previous);
            assert_status(&old, "303");
            let new = client.receive()?;
            assert_presence(&new, None, given);
            // Section 17.1 requires Resourceprep for nicknames, and Prosody applies it before it sends the presence. The service here then changes nothing, and section 7.6 asks for 210 only when it does.
            if own && asked != given && federation.peer == Peer::Ejabberd {
                assert_status(&new, "210");
            } else {
                assert_no_status(&new, "210");
            }
        }
    }

    let refused = match federation.peer {
        Peer::Prosody => "\u{1f600}",
        // Section 17.1 requires Resourceprep for nicknames, and ejabberd itself refuses the characters that it does not know, such as emoji.
        Peer::Ejabberd => "\u{314b}",
    };
    for nick in [refused, " "] {
        let occupant = format!("{COVEN}/{nick}");
        bob.send(&format!("<presence to='{occupant}'/>"))?;
        expect_refusal(&mut bob, &occupant, "modify", "jid-malformed")?;
    }
    say(&mut bob, COVEN, "still-here")?;
    for client in [&mut alice, &mut bob] {
        assert_message(&client.receive()?, "groupchat", &heath, "still-here")?;
    }
    federation.assert_linked(SERVICE, federation.peer.domain())
}

fn rooms_there_serve_a_local_user_until_they_are_destroyed(
    federation: &mut Federation,
) -> TestResult {
    let service = federation.peer.conference();
    let bob_jid = format!("bob@{}/phone", federation.peer.domain());
    let coven = format!("coven@{service}");
    let firstwitch = format!("{coven}/firstwitch");
    let thirdwitch = format!("{coven}/thirdwitch");
    let mut alice = federation.local("alice", "desk")?;
    let mut tablet = federation.local("alice", "tablet")?;
    let mut bob = federation.remote("bob", "phone")?;
    tablet.send(&format!(
        "<iq type='set' id='carbons'><enable xmlns='{CARBONS}'/></iq>"
    ))?;
    assert_eq!(tablet.receive()?.attribute("type"), Some("result"));

    assert!(features(&mut alice, service, "service")?.contains(&MUC.to_owned()));
    enter(&mut alice, &firstwitch)?;
    let created = receive_in(&mut alice, &coven)?;
    assert_presence(&created, None, &firstwitch);
    assert_item(&created, "owner", "moderator");
    assert_status(&created, "110");
    assert_status(&created, "201");
    assert_subject(&receive_in(&mut alice, &coven)?, &coven, "")?;
    alice.send(&format!(
        "<iq type='get' to='{coven}' id='form'><query xmlns='{MUC_OWNER}'/></iq>"
    ))?;
    let reply = receive_in(&mut alice, &coven)?;
    let form = reply.child(MUC_OWNER, "query")?.child(DATA_FORM, "x")?;
    assert!(
        form.children
            .iter()
            .any(|field| field.attribute("var") == Some("muc#roomconfig_roomname")),
        "{form:?}"
    );
    configure(&mut alice, &coven, "name", &[("roomname", "Macbeth")])?;
    assert_status(&notice_with_result(&mut alice, &coven, "name")?, "104");

    enter(&mut bob, &thirdwitch)?;
    assert_presence(&receive_in(&mut bob, &coven)?, None, &firstwitch);
    let own = receive_in(&mut bob, &coven)?;
    assert_presence(&own, None, &thirdwitch);
    assert_status(&own, "110");
    assert_subject(&receive_in(&mut bob, &coven)?, &coven, "")?;
    let joined = receive_in(&mut alice, &coven)?;
    assert_presence(&joined, None, &thirdwitch);
    assert_real_address(&joined, Some(&bob_jid));

    for (from_alice, sender, id) in [
        (true, &firstwitch, "from-alice"),
        (false, &thirdwitch, "from-bob"),
    ] {
        say(if from_alice { &mut alice } else { &mut bob }, &coven, id)?;
        for client in [&mut alice, &mut bob] {
            assert_message(&receive_in(client, &coven)?, "groupchat", sender, id)?;
        }
    }
    whisper(&mut bob, &firstwitch, "to-alice")?;
    let private = receive_in(&mut alice, &coven)?;
    assert_message(&private, "chat", &thirdwitch, "to-alice")?;
    private.child(MUC_USER, "x")?;
    whisper(&mut alice, &thirdwitch, "to-bob")?;
    let private = receive_in(&mut bob, &coven)?;
    assert_message(&private, "chat", &firstwitch, "to-bob")?;
    private.child(MUC_USER, "x")?;
    // Carbons copies only the private message that Alice sent, and it is the last of these messages.
    let copy = tablet.receive()?;
    let copied = copy
        .child(CARBONS, "sent")?
        .child(FORWARD, "forwarded")?
        .child(CLIENT, "message")?;
    assert_message(copied, "chat", ALICE, "to-bob")?;
    federation.assert_linked(HOST, service)?;

    let cellar = format!("cellar@{service}");
    let host = format!("{cellar}/thirdwitch");
    let guest = format!("{cellar}/firstwitch");
    enter(&mut bob, &host)?;
    assert_status(&receive_in(&mut bob, &cellar)?, "201");
    assert_subject(&receive_in(&mut bob, &cellar)?, &cellar, "")?;
    configure(&mut bob, &cellar, "create", &[])?;
    expect_result(&mut bob, &cellar, "create")?;
    for kicked in [true, false] {
        enter(&mut alice, &guest)?;
        assert_presence(&receive_in(&mut alice, &cellar)?, None, &host);
        let own = receive_in(&mut alice, &cellar)?;
        assert_presence(&own, None, &guest);
        assert_item(&own, "none", "participant");
        assert_status(&own, "110");
        assert_subject(&receive_in(&mut alice, &cellar)?, &cellar, "")?;
        assert_presence(&receive_in(&mut bob, &cellar)?, None, &guest);
        if kicked {
            administer(&mut bob, &cellar, "kick", "nick='firstwitch' role='none'")?;
            let seen = notice_with_result(&mut bob, &cellar, "kick")?;
            for left in [seen, receive_in(&mut alice, &cellar)?] {
                assert_presence(&left, Some("unavailable"), &guest);
                assert_item(&left, "none", "none");
                assert_status(&left, "307");
            }
        }
    }
    bob.send(&format!(
        "<iq type='set' to='{cellar}' id='destroy'><query xmlns='{MUC_OWNER}'><destroy><reason>Macbeth doth come.</reason></destroy></query></iq>"
    ))?;
    notice_with_result(&mut bob, &cellar, "destroy")?;
    let destroyed = receive_in(&mut alice, &cellar)?;
    assert_presence(&destroyed, Some("unavailable"), &guest);
    assert_item(&destroyed, "none", "none");
    let destroy = destroyed.child(MUC_USER, "x")?.child(MUC_USER, "destroy")?;
    assert_eq!(
        destroy.child(MUC_USER, "reason")?.text,
        "Macbeth doth come."
    );
    Ok(())
}

/// Returns the next stanza that is not a presence of the room itself.
///
/// ejabberd sends such a presence, with the room's capabilities, to each joiner and after each configuration. Section 7.2.2 is about the presence of the occupants, and no section forbids another one.
fn receive_in(client: &mut Client, room: &str) -> TestResult<Element> {
    loop {
        let stanza = client.receive()?;
        if stanza.name != "presence" || stanza.attribute("from") != Some(room) {
            return Ok(stanza);
        }
    }
}

/// Returns what the room tells its occupants about a request, which can arrive before or after the result.
///
/// Sections 10.2.1 and 10.9 set no order between the two. Section 8.2 asks for the result of a kick first, but both peers send the presence first. The conformance of the peers is not what these scenarios check.
fn notice_with_result(client: &mut Client, room: &str, id: &str) -> TestResult<Element> {
    let (first, second) = (receive_in(client, room)?, receive_in(client, room)?);
    let (result, notice) = if first.name == "iq" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(result.attribute("id"), Some(id), "{result:?}");
    assert_eq!(result.attribute("type"), Some("result"), "{result:?}");
    Ok(notice)
}

fn peer_users_leave_with_333_after_their_server_is_lost(federation: &mut Federation) -> TestResult {
    let domain = federation.peer.domain();
    let firstwitch = format!("{COVEN}/firstwitch");
    let secondwitch = format!("{COVEN}/secondwitch");
    let thirdwitch = format!("{COVEN}/thirdwitch");
    let fourthwitch = format!("{COVEN}/fourthwitch");
    let mut alice = federation.local("alice", "desk")?;
    let mut carol = federation.local("carol", "tablet")?;
    let mut bob = federation.remote("bob", "phone")?;
    let mut dana = federation.remote("dana", "laptop")?;
    create_room(&mut alice, &firstwitch, &[])?;
    enter(&mut carol, &secondwitch)?;
    for occupant in [&firstwitch, &secondwitch] {
        assert_presence(&carol.receive()?, None, occupant);
    }
    assert_subject(&carol.receive()?, COVEN, "")?;
    assert_presence(&alice.receive()?, None, &secondwitch);
    for (client, occupant) in [(&mut bob, &thirdwitch), (&mut dana, &fourthwitch)] {
        enter(client, occupant)?;
        for local in [&mut alice, &mut carol] {
            assert_presence(&local.receive()?, None, occupant);
        }
    }
    say(&mut alice, COVEN, "together")?;
    for client in [&mut alice, &mut carol, &mut bob, &mut dana] {
        while client.receive()?.attribute("id") != Some("together") {}
    }
    federation.assert_linked(SERVICE, domain)?;

    federation.remote.kill()?;
    let deadline = Instant::now() + LOSS_TIMEOUT;
    let mut lost = Vec::new();
    for index in 0.. {
        assert!(Instant::now() < deadline, "only {lost:?} left");
        let id = format!("lost{index}");
        say(&mut alice, COVEN, &id)?;
        let left = departures_before(&mut alice, &firstwitch, &id)?;
        assert_eq!(departures_before(&mut carol, &firstwitch, &id)?, left);
        lost.extend(left);
        if lost.len() == 2 {
            break;
        }
    }
    lost.sort();
    assert_eq!(lost, [fourthwitch, thirdwitch]);
    say(&mut carol, COVEN, "alone")?;
    for client in [&mut alice, &mut carol] {
        assert_message(&client.receive()?, "groupchat", &secondwitch, "alone")?;
    }
    Ok(())
}

/// Returns the occupants that left with status 333 before the message with `id` arrived.
fn departures_before(client: &mut Client, sender: &str, id: &str) -> TestResult<Vec<String>> {
    let mut left = Vec::new();
    loop {
        let stanza = client.receive()?;
        if stanza.name == "message" {
            assert_message(&stanza, "groupchat", sender, id)?;
            return Ok(left);
        }
        let occupant = stanza.attribute("from").unwrap_or_default().to_owned();
        assert_presence(&stanza, Some("unavailable"), &occupant);
        assert_item(&stanza, "none", "none");
        assert_status(&stanza, "333");
        left.push(occupant);
    }
}
