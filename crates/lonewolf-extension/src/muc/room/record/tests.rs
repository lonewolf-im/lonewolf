// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use lonewolf_storage::muc::MAX_MUC_ROOM_BYTES;
use lonewolf_xmpp::jid::MAX_PART_LEN;

use super::{RecordOwner, RoomRecord, encode};
use crate::muc::MAX_LANG_BYTES;
use crate::muc::message::MAX_SUBJECT_BYTES;
use crate::muc::room::config::{
    AllowPm, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MAX_ROOM_SECRET_BYTES, RoomConfig,
    RoomSecret, Whois,
};
use crate::muc::room::{MAX_OWNER_BYTES, MAX_OWNERS, MAX_RESERVED_NICK_BYTES, Subject};
use crate::muc::tests::support::record_owner;
use crate::record::RecordError;

fn configured() -> RoomConfig {
    RoomConfig {
        name: "The Coven".into(),
        description: "Where witches meet".into(),
        lang: "en-GB".into(),
        public: true,
        persistent: true,
        changesubject: true,
        allowinvites: true,
        maxhistoryfetch: Some(7),
        allowpm: AllowPm::Moderators,
        maxusers: NonZeroUsize::new(50),
        password_protected: true,
        secret: RoomSecret::new("cauldronburn").unwrap(),
        whois: Whois::Anyone,
        moderated: true,
        membersonly: true,
    }
}

fn subject() -> Subject {
    Subject {
        xml: "<subject xmlns='jabber:client'>Fire Burn and Cauldron Bubble!</subject>".into(),
        nick: "secondwitch".into(),
        stamp: UNIX_EPOCH + Duration::new(1_765_000_000, 123_456_789),
    }
}

const CRONE: &str = "crone@shakespeare.lit";
const HECATE: &str = "hecate@shakespeare.lit";
const WITCH: &str = "witch@shakespeare.lit";

fn record(config: RoomConfig, subject: Option<Subject>) -> RoomRecord {
    RoomRecord {
        owners: vec![record_owner(CRONE, None)],
        holder: CRONE.into(),
        config,
        subject,
    }
}

fn encoded(record: &RoomRecord) -> Vec<u8> {
    encode(
        record
            .owners
            .iter()
            .map(|owner| (&*owner.jid, owner.nick.as_deref())),
        &record.holder,
        &record.config,
        record.subject.as_ref(),
    )
}

fn field(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut field = vec![tag];
    field.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    field.extend_from_slice(value);
    field
}

#[test]
fn record_round_trips_every_setting_owner_and_subject() {
    let full = record(configured(), Some(subject()));
    assert_eq!(RoomRecord::decode(&encoded(&full)), Ok(full));

    let plain = record(
        RoomConfig {
            persistent: true,
            ..RoomConfig::default()
        },
        None,
    );
    assert_eq!(RoomRecord::decode(&encoded(&plain)), Ok(plain));

    for allowpm in AllowPm::ALL {
        for whois in Whois::ALL {
            let choice = record(
                RoomConfig {
                    allowpm,
                    whois,
                    ..configured()
                },
                None,
            );
            assert_eq!(RoomRecord::decode(&encoded(&choice)), Ok(choice));
        }
    }
}

#[test]
fn a_stored_room_decodes_as_persistent() {
    let stored = record(RoomConfig::default(), None);
    let decoded = RoomRecord::decode(&encoded(&stored)).unwrap();
    assert!(decoded.config.persistent);
}

#[test]
fn a_record_without_the_moderation_tag_decodes_as_unmoderated() {
    let owner = field(1, b"crone@shakespeare.lit");
    let decoded = RoomRecord::decode(&owner).unwrap();
    assert!(!decoded.config.moderated);
    for moderated in [false, true] {
        let bytes = [owner.clone(), field(16, &[u8::from(moderated)])].concat();
        assert_eq!(
            RoomRecord::decode(&bytes).map(|record| record.config.moderated),
            Ok(moderated)
        );
    }
}

#[test]
fn a_record_without_the_members_only_tag_decodes_as_open() {
    let owner = field(1, b"crone@shakespeare.lit");
    let decoded = RoomRecord::decode(&owner).unwrap();
    assert!(!decoded.config.membersonly);
    for membersonly in [false, true] {
        let bytes = [owner.clone(), field(17, &[u8::from(membersonly)])].concat();
        assert_eq!(
            RoomRecord::decode(&bytes).map(|record| record.config.membersonly),
            Ok(membersonly)
        );
    }
}

#[test]
fn a_record_without_the_invitation_tag_lets_only_owners_and_admins_invite() {
    let owner = field(1, b"crone@shakespeare.lit");
    let decoded = RoomRecord::decode(&owner).unwrap();
    assert!(!decoded.config.allowinvites);
    for allowinvites in [false, true] {
        let bytes = [owner.clone(), field(19, &[u8::from(allowinvites)])].concat();
        assert_eq!(
            RoomRecord::decode(&bytes).map(|record| record.config.allowinvites),
            Ok(allowinvites)
        );
    }
}

#[test]
fn record_decoder_skips_unknown_tags() {
    let original = record(configured(), Some(subject()));
    let bytes = encoded(&original);
    let mut extended = field(200, b"a later field");
    extended.extend_from_slice(&bytes[..3 + CRONE.len()]);
    extended.extend(field(99, &[]));
    extended.extend_from_slice(&bytes[3 + CRONE.len()..]);
    extended.extend(field(21, &[0xff; 300]));
    for unknown in [0, 21, 31, 200] {
        extended.extend(field(unknown, b"again"));
    }
    extended.extend(field(0, b"once more"));
    assert_eq!(RoomRecord::decode(&extended), Ok(original));
}

#[test]
fn record_decoder_refuses_what_it_did_not_write() {
    let bytes = encoded(&record(configured(), Some(subject())));
    let with = |extra: &[u8]| [&bytes[..], extra].concat();
    let seventeen: Vec<u8> = (0..=MAX_OWNERS)
        .flat_map(|index| field(1, format!("o{index}@shakespeare.lit").as_bytes()))
        .collect();
    let oversized: Vec<u8> = (0..2)
        .flat_map(|index| {
            field(
                1,
                format!("{index}{}", "o".repeat(MAX_OWNER_BYTES / 2)).as_bytes(),
            )
        })
        .collect();
    let crone = field(1, CRONE.as_bytes());
    let full = |index: usize, nick: &[u8]| {
        let jid = format!("{index}{}", "o".repeat(MAX_OWNER_BYTES / 2 - 9));
        [field(1, jid.as_bytes()), field(20, nick)].concat()
    };
    let fitting = [full(0, b"nickname"), full(1, b"nickname")].concat();
    assert!(RoomRecord::decode(&fitting).is_ok());
    let past = [full(0, b"nickname"), full(1, b"nicknames")].concat();
    let cases: [(&str, Vec<u8>); 26] = [
        ("truncated", bytes[..bytes.len() - 1].to_vec()),
        ("cut header", with(&[1, 0])),
        ("repeated owner", with(&field(1, CRONE.as_bytes()))),
        ("no owner", bytes[3 + CRONE.len()..].to_vec()),
        ("only a holder", field(18, CRONE.as_bytes())),
        (
            "a nickname before any owner",
            [field(20, b"firstwitch"), crone.clone()].concat(),
        ),
        (
            "two nicknames of one owner",
            [crone.clone(), field(20, b"first"), field(20, b"second")].concat(),
        ),
        (
            "an empty nickname",
            [crone.clone(), field(20, b"")].concat(),
        ),
        (
            "a nickname past its bytes",
            [
                crone.clone(),
                field(20, &b"n".repeat(MAX_RESERVED_NICK_BYTES + 1)),
            ]
            .concat(),
        ),
        (
            "a nickname that is not UTF-8",
            [crone, field(20, &[0xff])].concat(),
        ),
        ("owners and nicknames past their bytes", past),
        ("seventeen owners", seventeen),
        ("owners past their bytes", oversized),
        ("two holders", with(&field(18, HECATE.as_bytes()))),
        (
            "empty holder",
            [field(1, CRONE.as_bytes()), field(18, b"")].concat(),
        ),
        (
            "public of two",
            [field(1, b"crone@shakespeare.lit"), field(5, &[2])].concat(),
        ),
        (
            "unknown whois",
            [field(1, b"crone@shakespeare.lit"), field(12, &[9])].concat(),
        ),
        (
            "zero maxusers",
            [field(1, b"crone@shakespeare.lit"), field(9, &[0; 8])].concat(),
        ),
        (
            "subject without a nick",
            [
                field(1, b"crone@shakespeare.lit"),
                field(13, b"<subject/>"),
                field(15, &[0; 12]),
            ]
            .concat(),
        ),
        (
            "protected without a password",
            [field(1, b"crone@shakespeare.lit"), field(10, &[1])].concat(),
        ),
        ("repeated moderation", with(&field(16, &[0]))),
        (
            "moderation of two",
            [field(1, b"crone@shakespeare.lit"), field(16, &[2])].concat(),
        ),
        ("repeated members-only", with(&field(17, &[0]))),
        (
            "members-only of two",
            [field(1, b"crone@shakespeare.lit"), field(17, &[2])].concat(),
        ),
        ("repeated invitation setting", with(&field(19, &[0]))),
        (
            "invitation setting of two",
            [field(1, b"crone@shakespeare.lit"), field(19, &[2])].concat(),
        ),
    ];
    for (case, bytes) in cases {
        assert_eq!(RoomRecord::decode(&bytes), Err(RecordError), "{case}");
    }
    assert_eq!(
        RoomRecord::decode(&[field(1, b"crone@shakespeare.lit"), field(2, &[0xff])].concat()),
        Err(RecordError),
        "a name that is not UTF-8"
    );
}

#[test]
fn record_at_every_bound_fits_storage() {
    let half = MAX_OWNER_BYTES / MAX_OWNERS / 2;
    let owners: Vec<RecordOwner> = (0..MAX_OWNERS)
        .map(|index| {
            let named = |fill: &str| format!("{index:02}{}", fill.repeat(half - 2));
            record_owner(&named("o"), Some(&named("n")))
        })
        .collect();
    let largest = RoomRecord {
        owners,
        holder: format!("{}@{}", "h".repeat(MAX_PART_LEN), "d".repeat(MAX_PART_LEN)).into(),
        config: RoomConfig {
            name: "n".repeat(MAX_ROOM_NAME_BYTES).into(),
            description: "d".repeat(MAX_ROOM_DESCRIPTION_BYTES).into(),
            lang: "l".repeat(MAX_LANG_BYTES).into(),
            secret: RoomSecret::new(&"s".repeat(MAX_ROOM_SECRET_BYTES)).unwrap(),
            maxusers: NonZeroUsize::new(usize::MAX),
            maxhistoryfetch: Some(usize::MAX),
            ..configured()
        },
        subject: Some(Subject {
            xml: Arc::from("x".repeat(MAX_SUBJECT_BYTES)),
            nick: Arc::from("k".repeat(MAX_PART_LEN)),
            ..subject()
        }),
    };
    let bytes = encoded(&largest);
    assert!(bytes.len() <= MAX_MUC_ROOM_BYTES, "{}", bytes.len());
    assert_eq!(
        bytes.capacity(),
        bytes.len(),
        "a full record fills what was reserved"
    );
    assert_eq!(RoomRecord::decode(&bytes), Ok(largest));
}

#[test]
fn a_record_with_one_owner_and_no_holder_counts_against_that_owner() {
    let legacy = field(1, CRONE.as_bytes());
    let decoded = RoomRecord::decode(&legacy).unwrap();
    assert_eq!(decoded.owners, [record_owner(CRONE, None)]);
    assert_eq!(&*decoded.holder, CRONE);
    assert_eq!(RoomRecord::holder(&legacy), Some(CRONE));
}

#[test]
fn owners_decode_in_byte_order_and_the_first_holds_a_record_without_a_holder() {
    let bytes = [
        field(1, WITCH.as_bytes()),
        field(1, CRONE.as_bytes()),
        field(1, HECATE.as_bytes()),
    ]
    .concat();
    let decoded = RoomRecord::decode(&bytes).unwrap();
    assert_eq!(
        decoded.owners,
        [CRONE, HECATE, WITCH].map(|jid| record_owner(jid, None))
    );
    assert_eq!(&*decoded.holder, CRONE);
    let read: Vec<&str> = RoomRecord::owners(&bytes).unwrap().collect();
    assert_eq!(read, [WITCH, CRONE, HECATE]);
    assert_eq!(RoomRecord::holder(&bytes), Some(CRONE));

    let held = [bytes, field(18, b"maker@shakespeare.lit")].concat();
    assert_eq!(
        &*RoomRecord::decode(&held).unwrap().holder,
        "maker@shakespeare.lit"
    );
    assert_eq!(RoomRecord::holder(&held), Some("maker@shakespeare.lit"));
    let names: Vec<&str> = RoomRecord::names(&held).collect();
    assert_eq!(names, [WITCH, CRONE, HECATE, "maker@shakespeare.lit"]);
}

#[test]
fn the_owner_readers_refuse_owners_and_holders_the_decoder_refuses() {
    let seventeen: Vec<u8> = (0..=MAX_OWNERS)
        .flat_map(|index| field(1, format!("o{index}@shakespeare.lit").as_bytes()))
        .collect();
    let crone = field(1, CRONE.as_bytes());
    for (case, bytes) in [
        ("cut header", [&crone[..], &[1, 0]].concat()),
        ("repeated owner", [crone.clone(), crone.clone()].concat()),
        ("no owner", field(2, b"The Coven")),
        (
            "two holders",
            [
                crone.clone(),
                field(18, CRONE.as_bytes()),
                field(18, HECATE.as_bytes()),
            ]
            .concat(),
        ),
        ("seventeen owners", seventeen),
        ("owner not UTF-8", field(1, &[0xff])),
    ] {
        assert!(RoomRecord::decode(&bytes).is_err(), "{case}");
        assert!(RoomRecord::owners(&bytes).is_none(), "{case}");
        assert_eq!(RoomRecord::holder(&bytes), None, "{case}");
        assert!(RoomRecord::without_owner(&bytes, CRONE).is_none(), "{case}");
    }
}

fn owned(owners: &[&str], holder: &str) -> Vec<u8> {
    let owners: Vec<_> = owners.iter().map(|owner| (*owner, None)).collect();
    owned_under(&owners, holder)
}

fn owned_under(owners: &[(&str, Option<&str>)], holder: &str) -> Vec<u8> {
    encode(
        owners.iter().copied(),
        holder,
        &configured(),
        Some(&subject()),
    )
}

#[test]
fn owner_nicknames_round_trip_and_stay_with_their_owners_in_any_order() {
    let named = RoomRecord {
        owners: vec![
            record_owner(CRONE, Some("firstwitch")),
            record_owner(HECATE, None),
            record_owner(WITCH, Some("third/witch")),
        ],
        ..record(configured(), Some(subject()))
    };
    assert_eq!(RoomRecord::decode(&encoded(&named)), Ok(named));

    let shuffled = [
        field(1, WITCH.as_bytes()),
        field(20, b"thirdwitch"),
        field(1, HECATE.as_bytes()),
        field(1, CRONE.as_bytes()),
        field(20, b"firstwitch"),
    ]
    .concat();
    assert_eq!(
        RoomRecord::decode(&shuffled).unwrap().owners,
        [
            record_owner(CRONE, Some("firstwitch")),
            record_owner(HECATE, None),
            record_owner(WITCH, Some("thirdwitch")),
        ]
    );
    let names: Vec<&str> = RoomRecord::names(&shuffled).collect();
    assert_eq!(names, [WITCH, HECATE, CRONE], "a nickname names no account");
}

#[test]
fn removing_an_owner_removes_its_nickname_and_no_other() {
    let (crone, hecate, witch) = (
        (CRONE, Some("firstwitch")),
        (HECATE, None),
        (WITCH, Some("thirdwitch")),
    );
    let bytes = owned_under(&[crone, hecate, witch], WITCH);
    for (removed, kept) in [(CRONE, [hecate, witch]), (HECATE, [crone, witch])] {
        assert_eq!(
            RoomRecord::without_owner(&bytes, removed).map(|record| record.to_vec()),
            Some(owned_under(&kept, WITCH)),
            "{removed}"
        );
    }
    assert_eq!(
        RoomRecord::without_owner(&bytes, WITCH).map(|record| record.to_vec()),
        Some(owned_under(&[crone, hecate], CRONE))
    );
}

#[test]
fn removing_an_owner_keeps_every_other_byte_and_moves_the_holder_it_held() {
    let later = field(200, b"a later field");
    let bytes = [owned(&[CRONE, HECATE, WITCH], HECATE), later.clone()].concat();

    let without_witch = RoomRecord::without_owner(&bytes, WITCH).unwrap();
    assert_eq!(
        *without_witch,
        [owned(&[CRONE, HECATE], HECATE), later.clone()].concat()
    );
    let without_hecate = RoomRecord::without_owner(&bytes, HECATE).unwrap();
    assert_eq!(
        *without_hecate,
        [owned(&[CRONE, WITCH], CRONE), later.clone()].concat()
    );

    let given_away = [owned(&[WITCH, HECATE], CRONE), later.clone()].concat();
    let without_creator = RoomRecord::without_owner(&given_away, CRONE).unwrap();
    assert_eq!(
        *without_creator,
        [owned(&[WITCH, HECATE], HECATE), later].concat(),
        "a holder that no longer owns the room passes it to the first owner in byte order"
    );
    assert_eq!(
        RoomRecord::without_owner(&owned(&[CRONE], CRONE), CRONE),
        None
    );
    assert_eq!(
        RoomRecord::without_owner(&owned(&[CRONE], HECATE), HECATE).map(|record| record.to_vec()),
        Some(owned(&[CRONE], CRONE))
    );
}

#[test]
fn a_record_without_a_holder_field_passes_its_holder_to_the_next_owner() {
    let name = field(2, b"The Coven");
    let bytes = [
        field(1, CRONE.as_bytes()),
        field(1, HECATE.as_bytes()),
        name.clone(),
    ]
    .concat();
    let rewritten = RoomRecord::without_owner(&bytes, CRONE).unwrap();
    assert_eq!(*rewritten, [field(1, HECATE.as_bytes()), name].concat());
    assert_eq!(RoomRecord::holder(&rewritten), Some(HECATE));
}
