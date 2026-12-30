// SPDX-License-Identifier: Apache-2.0

use crate::blocking::host_reader;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::fixtures::{
    EXTENSIONS, NOT_FOUND, TUNE, check_notification, close, expect_items, expect_news,
    expect_refusal, expect_silence, item, item_with, publish, publish_options, publishing,
    receive_reply_and_message, request, retraction, stored, want,
};
use super::legacy_bookmarks::{CURRENT, expect_node, list_news, publish_list};
use super::private_bookmarks::{
    ALICE, DESK, LEGACY, NATIVE, PHONE, URL, conversions, expect_element, expect_list, kept, list,
    native, reconfigure, room, save, suite,
};

const TABLET: &str = "alice@localhost/tablet";
/// The address, the name, the nickname and the password of a room.
type Fields = [&'static str; 4];
const PLAY: Fields = ["play@r", "The Play", "JC", "Gl0b3"];
const ORCHARD: Fields = ["orchard@r", "The Orchard", "Romeo", "r0se"];

/// A room with every field, as an entry of a list.
fn entry([jid, name, nick, password]: Fields) -> String {
    format!(
        "<conference jid='{jid}' name='{name}' autojoin='true'><nick>{nick}</nick><password>{password}</password></conference>"
    )
}

/// The same room as a native bookmark.
fn bookmark([_, name, nick, password]: Fields, extensions: &str) -> String {
    format!(
        "<conference xmlns='{NATIVE}' name='{name}' autojoin='true'><nick>{nick}</nick><password>{password}</password>{extensions}</conference>"
    )
}

/// Connects a client of native bookmarks, one of the legacy node and one of private XML.
fn connect(suite: &C2sSuite) -> TestResult<[Client; 3]> {
    let connect = |resource| suite.connect("alice", PASSWORD, resource);
    Ok([connect("phone")?, connect("tablet")?, connect("desk")?])
}

/// Each client reads the bookmarks with its own method.
fn expect_rooms([phone, tablet, desk]: &mut [Client; 3], items: &str, rooms: &str) -> TestResult {
    expect_items(phone, NATIVE, items)?;
    expect_node(tablet, rooms)?;
    expect_list(desk, rooms)
}

/// Sends a change and expects its reply and one notification, which comes back to the client that made the change.
fn change(client: &mut Client, jid: &str, actions: &str, news: &str) -> TestResult {
    client.send(&request("set", None, actions))?;
    let (reply, message) = receive_reply_and_message(client)?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    let (_, stamp) = check_notification(&message, [ALICE, jid, jid], news)?;
    assert_eq!(stamp, None, "{news}");
    Ok(())
}

/// Expects no other notification, because those of an account come in the order of its changes.
fn expect_no_more_news(phone: &mut Client, tablet: &mut Client, desk: &mut Client) -> TestResult {
    publish(desk, "end", "1", TUNE)?;
    for (client, jid) in [(phone, PHONE), (tablet, TABLET)] {
        expect_news(client, [ALICE, jid, DESK], &item("end", "1"))?;
    }
    Ok(())
}

#[test]
fn a_change_by_one_method_reaches_the_clients_of_the_others_once() -> TestResult {
    let suite = suite("")?;
    suite.create_account("alice", PASSWORD)?;
    let mut clients = connect(&suite)?;
    let [phone, tablet, desk] = &mut clients;
    want(phone, PHONE, &[NATIVE, "end"], &[])?;
    want(tablet, TABLET, &[LEGACY, "end"], &[])?;
    desk.send("<presence/>")?;
    expect_silence(desk)?;

    let extensions = "<extensions><state xmlns='urn:test:state' minimized='true'/></extensions>";
    let play = bookmark(PLAY, extensions);
    let options = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#max_items", "max"),
        ("pubsub#send_last_published_item", "never"),
        ("pubsub#access_model", "whitelist"),
    ]);
    let add = publishing(NATIVE, "play@r", &play) + &options;
    change(phone, PHONE, &add, &item_with(NATIVE, "play@r", &play))?;
    let rooms = entry(PLAY);
    expect_news(tablet, [ALICE, TABLET, PHONE], &list_news(&rooms))?;
    expect_list(desk, &rooms)?;
    expect_no_more_news(phone, tablet, desk)?;

    let same_play = entry(PLAY).replace("autojoin='true'", "autojoin='1'");
    save(desk, &(same_play + &entry(ORCHARD)))?;
    let orchard = bookmark(ORCHARD, "");
    let news = item_with(NATIVE, "orchard@r", &orchard);
    expect_news(phone, [ALICE, PHONE, DESK], &news)?;
    let rooms = entry(PLAY) + &entry(ORCHARD);
    expect_news(tablet, [ALICE, TABLET, DESK], &list_news(&rooms))?;
    expect_no_more_news(phone, tablet, desk)?;

    let new_nick = ["play@r", "The Play", "Portia", "Gl0b3"];
    let rooms = entry(new_nick) + &entry(ORCHARD);
    let options = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#access_model", "whitelist"),
    ]);
    let replace = publishing(LEGACY, CURRENT, &list(&rooms)) + &options;
    change(tablet, TABLET, &replace, &list_news(&rooms))?;
    let play = bookmark(new_nick, extensions);
    let news = item_with(NATIVE, "play@r", &play);
    expect_news(phone, [ALICE, PHONE, TABLET], &news)?;
    expect_list(desk, &(entry(ORCHARD) + &entry(new_nick)))?;
    expect_no_more_news(phone, tablet, desk)?;

    let remove = format!("<retract node='{NATIVE}' notify='true'><item id='orchard@r'/></retract>");
    change(phone, PHONE, &remove, &retraction(NATIVE, "orchard@r"))?;
    let rooms = entry(new_nick);
    expect_news(tablet, [ALICE, TABLET, PHONE], &list_news(&rooms))?;
    expect_list(desk, &rooms)?;
    expect_no_more_news(phone, tablet, desk)?;

    let items = format!("<item id='play@r'>{}</item>", stored(&play));
    expect_rooms(&mut clients, &items, &rooms)?;
    close(clients)
}

#[test]
fn the_clients_of_every_method_find_their_rooms_after_a_restart() -> TestResult {
    let mut suite = suite("")?;
    suite.create_account("alice", PASSWORD)?;
    let mut clients = connect(&suite)?;
    let [phone, tablet, desk] = &mut clients;
    publish(phone, NATIVE, "a@r", &native("A"))?;
    save(desk, &(room("a@r", "A") + &room("b@r", "B")))?;
    publish_list(tablet, &(room("a@r", "Renamed") + &room("b@r", "B")))?;
    let rooms = room("b@r", "B") + &room("a@r", "Renamed");
    let items = kept("b@r", "B") + &kept("a@r", "Renamed");
    expect_rooms(&mut clients, &items, &rooms)?;
    close(clients)?;

    suite.restart()?;
    let mut clients = connect(&suite)?;
    let [phone, tablet, _] = &mut clients;
    want(phone, PHONE, &[NATIVE], &[])?;
    let newest = (ALICE, TABLET, list_news(&rooms));
    want(tablet, TABLET, &[LEGACY], &[newest])?;
    expect_rooms(&mut clients, &items, &rooms)?;
    close(clients)?;
    suite.stop()
}

#[test]
fn a_room_that_a_list_leaves_out_is_gone_for_every_method() -> TestResult {
    let suite = suite("")?;
    suite.create_account("alice", PASSWORD)?;
    let mut clients = connect(&suite)?;
    let globe = room("globe@r", "Globe");
    let rooms = [entry(PLAY), entry(ORCHARD), globe.clone()];
    publish_list(&mut clients[1], &rooms.concat())?;
    let items = [
        format!("<item id='play@r'>{}</item>", stored(&bookmark(PLAY, ""))),
        format!(
            "<item id='orchard@r'>{}</item>",
            stored(&bookmark(ORCHARD, ""))
        ),
        kept("globe@r", "Globe"),
    ];
    expect_rooms(&mut clients, &items.concat(), &rooms.concat())?;
    save(&mut clients[2], &rooms[1..].concat())?;
    expect_rooms(&mut clients, &items[1..].concat(), &rooms[1..].concat())?;
    publish_list(&mut clients[1], &globe)?;
    expect_rooms(&mut clients, &items[2], &globe)?;
    close(clients)
}

#[test]
fn a_new_account_starts_without_the_bookmarks_of_a_deleted_one() -> TestResult {
    let with = format!("extensions = [{EXTENSIONS}, 'private']");
    let without = with.replace(", 'pep'", "");
    let mut suite = C2sSuite::with_hosts(&format!("[hosts.localhost]\n{with}"))?;
    suite.create_account("alice", PASSWORD)?;
    let mut clients = connect(&suite)?;
    let [phone, tablet, desk] = &mut clients;
    publish(phone, NATIVE, "a@r", &native("A"))?;
    save(desk, &(room("a@r", "A") + &room("b@r", "B") + URL))?;
    let rooms = ["a@r", "b@r", "c@r"].map(|jid| room(jid, "A")).concat();
    publish_list(tablet, &(rooms + URL))?;
    close(clients)?;

    suite.delete_account("alice")?;
    suite.create_account("alice", PASSWORD)?;
    let mut clients = connect(&suite)?;
    let [phone, tablet, desk] = &mut clients;
    for (client, node) in [(phone, NATIVE), (tablet, LEGACY)] {
        let items = format!("<items node='{node}'/>");
        expect_refusal(client, "get", &items, NOT_FOUND)?;
    }
    expect_list(desk, "")?;
    close(clients)?;

    reconfigure(&mut suite, &with, &without)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    save(&mut desk, &room("d@r", "D"))?;
    desk.close()?;
    reconfigure(&mut suite, &without, &with)?;
    let mut clients = connect(&suite)?;
    expect_rooms(&mut clients, &kept("d@r", "D"), &room("d@r", "D"))?;
    close(clients)?;
    suite.stop()
}

#[test]
fn each_host_converts_only_between_the_methods_that_it_enables() -> TestResult {
    let mut suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]
         extensions = [{EXTENSIONS}, 'private']
         [hosts.'enabled.localhost']
         extensions = [{EXTENSIONS}]
         [hosts.'enabled.localhost'.tls]
         certificate_chain_path = 'certificate.pem'
         private_key_path = 'private-key.pem'
         [hosts.'other.localhost']
         extensions = ['roster', 'disco', 'private']
         [hosts.'other.localhost'.tls]
         certificate_chain_path = 'certificate.pem'
         private_key_path = 'private-key.pem'"
    ))?;
    let connect = |domain, announced: &[&str]| -> TestResult<Client> {
        let account = format!("alice@{domain}");
        suite.create_account_jid(&account, PASSWORD)?;
        let mut client = host_reader(&suite, domain)?;
        assert_eq!(conversions(&mut client, &account)?, announced, "{domain}");
        Ok(client)
    };
    let both = connect("localhost", &["compat", "compat-pep"])?;
    let without_private_xml = connect("enabled.localhost", &["compat-pep"])?;
    let mut without_nodes = connect("other.localhost", &[])?;

    let unusual = "<conference name='No address'/><conference jid='a@r' color='red'/>";
    let rooms = [URL, &room("a@r", "A"), unusual].concat();
    save(&mut without_nodes, &rooms)?;
    expect_element(&mut without_nodes, &list(""), &stored(&list(&rooms)))?;
    close([both, without_private_xml, without_nodes])?;
    suite.stop()
}
