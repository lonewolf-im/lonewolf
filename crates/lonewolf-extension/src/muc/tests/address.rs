// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;

use crate::muc::address::{Address, classify};
use crate::muc::nick::Nick;

fn classified(text: &str, expected: Address<'_>) {
    let mut arena: Arena<GlobalChunkAllocator> =
        Arena::try_new(ArenaConfig::default()).expect("arena");
    let jid = Jid::parse_in(text, &mut arena).expect("jid");
    assert_eq!(classify(jid.resolve(&arena).expect("resolve")), expected);
}

#[test]
fn addresses_classify_service_room_and_occupant() {
    classified("conference.example.com", Address::Service);
    classified("room@conference.example.com", Address::Room("room"));
    classified(
        "room@conference.example.com/nick",
        Address::Occupant {
            room: "room",
            nick: Nick::new("nick"),
        },
    );
    classified(
        "room@conference.example.com/a@b/c",
        Address::Occupant {
            room: "room",
            nick: Nick::new("a@b/c"),
        },
    );
    classified("conference.example.com/nick", Address::Invalid);
    classified("conference.example.com/a@b", Address::Invalid);
}
