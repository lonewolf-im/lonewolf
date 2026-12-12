// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;

use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;

use crate::muc::options::{
    DEFAULT_MAX_AFFILIATIONS_PER_ROOM, DEFAULT_MAX_HISTORY_MESSAGES, DEFAULT_MAX_MESSAGE_BYTES,
    DEFAULT_MAX_OCCUPANTS_PER_ROOM, DEFAULT_MAX_ROOMS, MucOptions,
};
use crate::muc::{Limits, Muc};
use crate::{EnableError, Extensions, HostOptions, HostSelection, RegistrationError, builtin};

type TestResult = Result<(), Box<dyn Error>>;

fn catalog() -> Result<Extensions<GlobalChunkAllocator, RedbStorage>, RegistrationError> {
    let mut catalog = Extensions::default();
    for factory in builtin(env!("CARGO_PKG_VERSION")) {
        catalog.register_factory(factory)?;
    }
    Ok(catalog)
}

fn enable(hosts: &[(&str, Option<&str>)]) -> Result<BTreeMap<String, Vec<String>>, Box<dyn Error>> {
    let names = ["muc".to_owned()];
    let tables = hosts
        .iter()
        .map(|(_, options)| {
            options
                .map(|options| {
                    toml::from_str::<toml::Table>(options)
                        .map(|table| BTreeMap::from([("muc".to_owned(), table)]))
                })
                .transpose()
                .map(Option::unwrap_or_default)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let selections = hosts
        .iter()
        .zip(&tables)
        .map(|((domain, _), options)| HostSelection {
            domain,
            extensions: &names,
            options,
        })
        .collect::<Vec<_>>();
    let enabled = catalog()?.enable(&selections)?;
    Ok(enabled
        .into_iter()
        .map(|(host, registry)| {
            let domains = registry
                .services()
                .iter()
                .map(|(domain, _)| domain.clone())
                .collect();
            (host, domains)
        })
        .collect())
}

fn failure(hosts: &[(&str, Option<&str>)]) -> Result<EnableError, Box<dyn Error>> {
    enable(hosts)
        .err()
        .ok_or("invalid options accepted")?
        .downcast::<EnableError>()
        .map(|error| *error)
        .map_err(|error| format!("unexpected error: {error}").into())
}

fn assert_names_host(hosts: &[(&str, Option<&str>)], host: &str) -> TestResult {
    let error = failure(hosts)?;
    assert_eq!(error.host, host, "{hosts:?}");
    assert!(
        matches!(
            error.source,
            RegistrationError::InvalidOptions { extension: "muc", ref reason } if !reason.is_empty()
        ),
        "{hosts:?}: {error}"
    );
    Ok(())
}

#[test]
fn muc_options_default_and_validate_per_host() -> TestResult {
    let defaults: MucOptions = toml::from_str("")?;
    assert_eq!(defaults.domain, None);
    assert_eq!(defaults.max_rooms, DEFAULT_MAX_ROOMS);
    assert_eq!(defaults.max_rooms.get(), 1_024);
    assert_eq!(
        defaults.max_occupants_per_room,
        DEFAULT_MAX_OCCUPANTS_PER_ROOM
    );
    assert_eq!(defaults.max_occupants_per_room.get(), 256);
    assert_eq!(defaults.max_message_bytes, DEFAULT_MAX_MESSAGE_BYTES);
    assert_eq!(defaults.max_message_bytes, 8_192);

    let enabled = enable(&[
        ("default.example", None),
        ("empty.example", Some("")),
        ("explicit.example", Some("domain = 'rooms.example'")),
        ("[::1]", Some("domain = 'rooms.invalid'")),
    ])?;
    assert_eq!(enabled["default.example"], ["conference.default.example"]);
    assert_eq!(enabled["empty.example"], ["conference.empty.example"]);
    assert_eq!(enabled["explicit.example"], ["rooms.example"]);
    assert_eq!(enabled["[::1]"], ["rooms.invalid"]);

    let table: toml::Table = toml::from_str("max_rooms = 3\nmax_occupants_per_room = 5")?;
    let hosts = [
        HostOptions {
            domain: "limits.example",
            options: Some(&table),
        },
        HostOptions {
            domain: "default.example",
            options: None,
        },
    ];
    let muc = Muc::<GlobalChunkAllocator>::from_hosts(&hosts).map_err(|error| error.reason)?;
    let limits = muc
        .services()
        .iter()
        .map(|service| (service.host(), service.domain(), service.limits()))
        .collect::<Vec<_>>();
    assert_eq!(
        limits,
        [
            (
                "limits.example",
                "conference.limits.example",
                Limits {
                    max_history_messages: DEFAULT_MAX_HISTORY_MESSAGES,
                    max_rooms: 3.try_into()?,
                    max_occupants_per_room: 5.try_into()?,
                    max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES.try_into()?,
                    max_affiliations_per_room: DEFAULT_MAX_AFFILIATIONS_PER_ROOM,
                },
            ),
            (
                "default.example",
                "conference.default.example",
                Limits {
                    max_history_messages: DEFAULT_MAX_HISTORY_MESSAGES,
                    max_rooms: DEFAULT_MAX_ROOMS,
                    max_occupants_per_room: DEFAULT_MAX_OCCUPANTS_PER_ROOM,
                    max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES.try_into()?,
                    max_affiliations_per_room: DEFAULT_MAX_AFFILIATIONS_PER_ROOM,
                },
            ),
        ]
    );

    for setting in [
        "unknown = 1",
        "max_rooms = 0",
        "max_rooms = -1",
        "max_rooms = '1'",
        "max_occupants_per_room = 0",
        "max_occupants_per_room = 1.5",
        "domain = 7",
        "domain = ''",
        "domain = 'Conference.invalid.example'",
        "domain = 'conference..invalid.example'",
        "domain = 'conference.invalid.example.'",
        "domain = 'room@conference.invalid.example'",
        "domain = 'valid.example'",
        "domain = 'invalid.example'",
    ] {
        assert_names_host(
            &[("valid.example", None), ("invalid.example", Some(setting))],
            "invalid.example",
        )?;
    }

    for host in ["[::1]", "192.0.2.1"] {
        assert_names_host(&[("valid.example", None), (host, None)], host)?;
        assert_names_host(&[("valid.example", None), (host, Some(""))], host)?;
    }

    assert_names_host(
        &[
            ("valid.example", None),
            ("invalid.example", Some("domain = 'valid.example'")),
        ],
        "invalid.example",
    )?;
    assert_names_host(
        &[("conference.example", None), ("example", None)],
        "example",
    )?;
    assert_names_host(
        &[
            ("valid.example", Some("domain = 'rooms.example'")),
            ("invalid.example", Some("domain = 'rooms.example'")),
        ],
        "invalid.example",
    )?;
    assert_names_host(
        &[
            ("a.example", None),
            ("b.example", Some("domain = 'conference.a.example'")),
        ],
        "b.example",
    )?;
    Ok(())
}

#[test]
fn max_message_bytes_outside_its_range_fails_startup_naming_the_host() -> TestResult {
    let valid: toml::Table = toml::from_str("")?;
    for setting in ["max_message_bytes = 1023", "max_message_bytes = 65537"] {
        let table: toml::Table = toml::from_str(setting)?;
        let hosts = [
            HostOptions {
                domain: "valid.example",
                options: Some(&valid),
            },
            HostOptions {
                domain: "invalid.example",
                options: Some(&table),
            },
        ];
        let error = Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
            .err()
            .ok_or("out-of-range max_message_bytes accepted")?;
        assert_eq!(error.domain, "invalid.example", "{setting}");
        assert_eq!(
            error.reason, "max_message_bytes must be between 1024 and 65536",
            "{setting}"
        );
    }
    for setting in ["max_message_bytes = 1024", "max_message_bytes = 65536"] {
        let table: toml::Table = toml::from_str(setting)?;
        let hosts = [HostOptions {
            domain: "limits.example",
            options: Some(&table),
        }];
        Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
            .map_err(|error| format!("{setting}: {}", error.reason))?;
    }
    Ok(())
}

#[test]
fn max_history_messages_defaults_to_20_and_rejects_out_of_range() -> TestResult {
    let defaults: MucOptions = toml::from_str("")?;
    assert_eq!(defaults.max_history_messages, DEFAULT_MAX_HISTORY_MESSAGES);
    assert_eq!(defaults.max_history_messages, 20);

    let table: toml::Table = toml::from_str("max_history_messages = 101")?;
    let hosts = [HostOptions {
        domain: "invalid.example",
        options: Some(&table),
    }];
    let error = Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
        .err()
        .ok_or("out-of-range max_history_messages accepted")?;
    assert_eq!(error.domain, "invalid.example");
    assert_eq!(
        error.reason,
        "max_history_messages must be between 0 and 100"
    );
    let negative: Result<MucOptions, _> = toml::from_str("max_history_messages = -1");
    assert!(negative.is_err());

    for setting in ["max_history_messages = 0", "max_history_messages = 100"] {
        let table: toml::Table = toml::from_str(setting)?;
        let hosts = [HostOptions {
            domain: "limits.example",
            options: Some(&table),
        }];
        Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
            .map_err(|error| format!("{setting}: {}", error.reason))?;
    }
    Ok(())
}

#[test]
fn max_affiliations_per_room_defaults_to_1024_and_rejects_out_of_range() -> TestResult {
    let defaults: MucOptions = toml::from_str("")?;
    assert_eq!(
        defaults.max_affiliations_per_room,
        DEFAULT_MAX_AFFILIATIONS_PER_ROOM
    );
    assert_eq!(defaults.max_affiliations_per_room.get(), 1_024);

    let table: toml::Table = toml::from_str("max_affiliations_per_room = 2049")?;
    let hosts = [HostOptions {
        domain: "invalid.example",
        options: Some(&table),
    }];
    let error = Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
        .err()
        .ok_or("out-of-range max_affiliations_per_room accepted")?;
    assert_eq!(error.domain, "invalid.example");
    assert_eq!(
        error.reason,
        "max_affiliations_per_room must be between 1 and 2048"
    );
    for setting in [
        "max_affiliations_per_room = 0",
        "max_affiliations_per_room = -1",
    ] {
        let refused: Result<MucOptions, _> = toml::from_str(setting);
        assert!(refused.is_err(), "{setting}");
    }

    for (setting, limit) in [
        ("max_affiliations_per_room = 1", 1),
        ("max_affiliations_per_room = 2048", 2_048),
    ] {
        let table: toml::Table = toml::from_str(setting)?;
        let hosts = [HostOptions {
            domain: "limits.example",
            options: Some(&table),
        }];
        let muc = Muc::<GlobalChunkAllocator>::from_hosts(&hosts)
            .map_err(|error| format!("{setting}: {}", error.reason))?;
        let limits = muc.services()[0].limits();
        assert_eq!(limits.max_affiliations_per_room.get(), limit, "{setting}");
    }
    Ok(())
}
