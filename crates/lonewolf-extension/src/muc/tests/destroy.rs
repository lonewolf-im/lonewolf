// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::IqType;

use super::rooms::{
    ALICE, BOB, CAROL, FIRSTWITCH, OWNER, ROOM, SECONDWITCH, THIRDWITCH, iq, join, open_room,
};
use super::support::{El, Harness, el};

fn destroy(children: Vec<El>) -> El {
    let destroy = children.into_iter().fold(
        el("destroy", OWNER).attr("jid", "coven@chat.shakespeare.lit"),
        El::child,
    );
    el("query", OWNER).child(destroy)
}

fn room_with_bob() -> Harness {
    let h = Harness::new(None);
    open_room(&h);
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
    h
}

#[test]
fn destroy_password_is_accepted_and_not_passed_on() {
    let h = room_with_bob();
    let request = destroy(vec![
        el("password", OWNER).text("cauldronburn"),
        el("reason", OWNER).text("Macbeth doth come."),
    ]);
    h.send(iq(IqType::Set, ALICE, ROOM, request)).unwrap();
    let sent = h.delivered();
    let to: Vec<(&str, &str)> = sent
        .iter()
        .map(|out| (out.to.as_str(), out.from.as_str()))
        .collect();
    assert_eq!(
        to,
        [(ALICE, FIRSTWITCH), (BOB, THIRDWITCH), (ALICE, ROOM)],
        "{sent:?}"
    );
    let destroy =
        "<destroy jid=\"coven@chat.shakespeare.lit\"><reason>Macbeth doth come.</reason></destroy>";
    assert!(sent[1].xml.contains(destroy), "{}", sent[1].xml);
    assert!(sent.iter().all(|out| !out.xml.contains("cauldronburn")));
    assert!(sent.iter().all(|out| !out.xml.contains("password")));
    assert!(h.routed().is_empty());
}

#[test]
fn destroyed_room_id_can_be_reused_at_once() {
    let h = room_with_bob();
    h.send(iq(IqType::Set, ALICE, ROOM, destroy(Vec::new())))
        .unwrap();
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    let sent = h.delivered();
    let carol: Vec<&str> = sent
        .iter()
        .filter(|out| out.to == CAROL)
        .map(|out| out.xml.as_str())
        .collect();
    assert_eq!(carol.len(), 2, "{sent:?}");
    assert!(
        carol[0].contains(&format!("from=\"{SECONDWITCH}\""))
            && carol[0].contains("<item affiliation=\"owner\" role=\"moderator\"")
            && carol[0].ends_with("<status code=\"110\"/><status code=\"201\"/></x></presence>"),
        "the join creates a new locked room: {}",
        carol[0]
    );

    let result = h.send(join(BOB, THIRDWITCH));
    assert!(result.is_ok());
    let refused = h.delivered();
    assert!(
        refused
            .iter()
            .any(|out| out.to == BOB && out.xml.contains("item-not-found")),
        "the new room is locked: {refused:?}"
    );
}
