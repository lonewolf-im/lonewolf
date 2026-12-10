// SPDX-License-Identifier: Apache-2.0

use super::Listing;

const ROOMS: [&str; 7] = ["room-1", "coven", "room", "heath", "room.x", "a", "room0"];

fn read(listing: &Listing, after: Option<&str>) -> Vec<(String, Option<String>)> {
    listing.read(|rooms| {
        rooms
            .after(after)
            .map(|(room, name)| (room.to_owned(), name.map(str::to_owned)))
            .collect()
    })
}

fn sorted() -> Vec<&'static str> {
    let mut sorted = ROOMS.to_vec();
    sorted.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    sorted
}

#[test]
fn listing_orders_by_room_id_and_reads_after_a_cursor() {
    let sorted = sorted();
    assert!(
        sorted.iter().position(|room| *room == "room")
            < sorted.iter().position(|room| *room == "room-1"),
        "{sorted:?}"
    );
    for rotation in 0..ROOMS.len() {
        let listing = Listing::default();
        let mut order = ROOMS.to_vec();
        order.rotate_left(rotation);
        order.swap(0, ROOMS.len() - 1 - rotation);
        for room in &order {
            listing.set(room, (*room == "coven").then_some("A Dark Cave"));
        }
        let listed = read(&listing, None);
        let rooms: Vec<&str> = listed.iter().map(|(room, _)| room.as_str()).collect();
        assert_eq!(rooms, sorted, "inserted as {order:?}");
        assert_eq!(
            listed
                .iter()
                .find(|(room, _)| room == "coven")
                .and_then(|(_, name)| name.as_deref()),
            Some("A Dark Cave")
        );
    }

    let listing = Listing::default();
    for room in ROOMS {
        listing.set(room, None);
    }
    for (index, room) in sorted.iter().enumerate() {
        let after: Vec<String> = read(&listing, Some(room))
            .into_iter()
            .map(|(room, _)| room)
            .collect();
        assert_eq!(after, sorted[index + 1..], "after {room:?}");
    }
    for (cursor, first) in [
        ("", Some("a")),
        ("b", Some("coven")),
        ("room-", Some("room-1")),
        ("room/", Some("room0")),
        ("zzz", None),
    ] {
        let after = read(&listing, Some(cursor));
        assert_eq!(
            after.first().map(|(room, _)| room.as_str()),
            first,
            "after unlisted {cursor:?}"
        );
        assert!(after.iter().all(|(room, _)| room.as_str() > cursor));
    }
}

#[test]
fn set_replaces_the_name_and_remove_forgets_the_room() {
    let listing = Listing::default();
    listing.set("coven", Some("A Dark Cave"));
    listing.set("coven", None);
    listing.set("heath", Some("A Lonely Heath"));
    assert_eq!(
        read(&listing, None),
        [
            ("coven".to_owned(), None),
            ("heath".to_owned(), Some("A Lonely Heath".to_owned()))
        ]
    );
    listing.remove("coven");
    listing.remove("absent");
    assert_eq!(
        read(&listing, None),
        [("heath".to_owned(), Some("A Lonely Heath".to_owned()))]
    );
}

#[test]
fn listed_rooms_count_rank_and_read_backwards_and_from_a_position() {
    let sorted = sorted();
    let listing = Listing::default();
    for room in ROOMS {
        listing.set(room, (room == "heath").then_some("A Lonely Heath"));
    }
    let rooms = |iter: &mut dyn Iterator<Item = (&str, Option<&str>)>| -> Vec<String> {
        iter.map(|(room, _)| room.to_owned()).collect()
    };
    let reversed = |rooms: &[&str]| -> Vec<String> {
        rooms.iter().rev().map(|room| (*room).to_owned()).collect()
    };
    listing.read(|listed| {
        assert_eq!(listed.len(), ROOMS.len());

        for (index, room) in sorted.iter().enumerate() {
            assert_eq!(listed.rank(room), index, "rank of {room:?}");
        }
        for (cursor, rank) in [("", 0), ("b", 1), ("room-", 4), ("room/", 6), ("zzz", 7)] {
            assert_eq!(listed.rank(cursor), rank, "rank of unlisted {cursor:?}");
        }

        assert_eq!(rooms(&mut listed.before(None)), reversed(&sorted));
        for (index, room) in sorted.iter().enumerate() {
            assert_eq!(
                rooms(&mut listed.before(Some(room))),
                reversed(&sorted[..index]),
                "before {room:?}"
            );
        }
        for (cursor, rank) in [("", 0), ("b", 1), ("room/", 6), ("zzz", 7)] {
            assert_eq!(
                rooms(&mut listed.before(Some(cursor))),
                reversed(&sorted[..rank]),
                "before unlisted {cursor:?}"
            );
        }
        assert_eq!(
            listed.before(Some("i")).next(),
            Some(("heath", Some("A Lonely Heath")))
        );

        for position in [0, 3, ROOMS.len() - 1] {
            assert_eq!(
                rooms(&mut listed.starting_at(position)),
                sorted[position..],
                "from {position}"
            );
        }
        assert_eq!(
            listed.starting_at(2).next(),
            Some(("heath", Some("A Lonely Heath")))
        );
        for position in [ROOMS.len(), ROOMS.len() + 1, usize::MAX] {
            assert_eq!(listed.starting_at(position).next(), None, "from {position}");
        }
    });
}
