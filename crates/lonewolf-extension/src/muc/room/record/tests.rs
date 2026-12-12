// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use lonewolf_storage::muc::MAX_MUC_ROOM_BYTES;
use lonewolf_xmpp::jid::MAX_PART_LEN;

use super::{RecordError, RoomRecord, encode};
use crate::muc::MAX_LANG_BYTES;
use crate::muc::message::MAX_SUBJECT_BYTES;
use crate::muc::room::Subject;
use crate::muc::room::config::{
    AllowPm, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MAX_ROOM_SECRET_BYTES, RoomConfig,
    RoomSecret, Whois,
};

fn configured() -> RoomConfig {
    RoomConfig {
        name: "The Coven".into(),
        description: "Where witches meet".into(),
        lang: "en-GB".into(),
        public: true,
        persistent: true,
        changesubject: true,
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

fn record(config: RoomConfig, subject: Option<Subject>) -> RoomRecord {
    RoomRecord {
        owner: "crone@shakespeare.lit".into(),
        config,
        subject,
    }
}

fn encoded(record: &RoomRecord) -> Vec<u8> {
    encode(&record.owner, &record.config, record.subject.as_ref())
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
fn record_decoder_skips_unknown_tags() {
    let original = record(configured(), Some(subject()));
    let bytes = encoded(&original);
    let mut extended = field(200, b"a later field");
    extended.extend_from_slice(&bytes[..3 + original.owner.len()]);
    extended.extend(field(99, &[]));
    extended.extend_from_slice(&bytes[3 + original.owner.len()..]);
    extended.extend(field(18, &[0xff; 300]));
    for unknown in [0, 18, 31, 200] {
        extended.extend(field(unknown, b"again"));
    }
    extended.extend(field(0, b"once more"));
    assert_eq!(RoomRecord::decode(&extended), Ok(original));
}

#[test]
fn record_decoder_refuses_what_it_did_not_write() {
    let bytes = encoded(&record(configured(), Some(subject())));
    let with = |extra: &[u8]| [&bytes[..], extra].concat();
    let cases: [(&str, Vec<u8>); 13] = [
        ("truncated", bytes[..bytes.len() - 1].to_vec()),
        ("cut header", with(&[1, 0])),
        ("repeated owner", with(&field(1, b"other@shakespeare.lit"))),
        (
            "no owner",
            bytes[3 + "crone@shakespeare.lit".len()..].to_vec(),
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
    let largest = RoomRecord {
        owner: format!("{}@{}", "o".repeat(MAX_PART_LEN), "d".repeat(MAX_PART_LEN)).into(),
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
