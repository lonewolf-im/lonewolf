// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::time::Duration;

use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;

use super::{LOCAL_DOMAIN, TestResult};
use crate::discovery::DiscoScope;
use crate::mam::NAME;
use crate::{EnableError, ExtensionRegistry, Extensions, HostSelection, RegistrationError, Slots};

type Registry = ExtensionRegistry<GlobalChunkAllocator, RedbStorage>;

fn enable(setting: &str) -> TestResult<Result<Registry, EnableError>> {
    let mut catalog = Extensions::default();
    for factory in crate::builtin(env!("CARGO_PKG_VERSION")) {
        catalog.register_factory(factory)?;
    }
    let enabled = catalog.enable(&[HostSelection {
        domain: LOCAL_DOMAIN,
        extensions: &[NAME.into()],
        options: &BTreeMap::from([(NAME.into(), toml::from_str(setting)?)]),
    }]);
    Ok(enabled.map(|mut hosts| hosts.remove(LOCAL_DOMAIN).unwrap_or_default()))
}

#[test]
fn the_byte_limit_has_a_range() -> TestResult {
    for bytes in ["1048576", "16777216", "1073741824"] {
        let setting = format!("max_archive_bytes = {bytes}");
        assert!(enable(&setting)?.is_ok(), "{setting}");
    }
    for bytes in ["0", "-1", "1048575", "1073741825"] {
        let setting = format!("max_archive_bytes = {bytes}");
        let error = enable(&setting)?.err().ok_or("accepted")?;
        assert_eq!(error.host, LOCAL_DOMAIN);
        let error = error.to_string();
        assert!(error.starts_with("invalid mam options: "), "{error}");
        assert!(error.contains("max_archive_bytes"), "{error}");
    }
    Ok(())
}

#[test]
fn the_retention_time_has_a_range_and_is_registered_for_the_host() -> TestResult {
    const DAY: Duration = Duration::from_secs(86_400);
    for (setting, days) in [
        ("", 30),
        ("retention_days = 1", 1),
        ("retention_days = 3650", 3_650),
    ] {
        let registry = enable(setting)?.map_err(|error| error.to_string())?;
        assert_eq!(
            registry.archive_retention(),
            [(LOCAL_DOMAIN.to_owned(), days * DAY)],
            "{setting}"
        );
    }
    for days in ["0", "-1", "3651", "4294967297"] {
        let setting = format!("retention_days = {days}");
        let error = enable(&setting)?.err().ok_or("accepted")?;
        assert_eq!(error.host, LOCAL_DOMAIN);
        let error = error.to_string();
        assert!(error.starts_with("invalid mam options: "), "{error}");
        assert!(error.contains("retention_days"), "{error}");
    }
    Ok(())
}

#[test]
fn a_domain_gets_one_retention_time() -> TestResult {
    let mut registry = enable("")?.map_err(|error| error.to_string())?;
    let mut slots = Slots::new(&mut registry, "other");
    let error = slots.archive_retention(LOCAL_DOMAIN, Duration::from_secs(1));
    let duplicate = RegistrationError::DuplicateArchiveRetention(LOCAL_DOMAIN.into());
    assert_eq!(error, Err(duplicate));
    assert!(
        slots
            .archive_retention("rooms.capulet.example", Duration::from_secs(1))
            .is_ok()
    );
    assert_eq!(registry.archive_retention().len(), 2);
    Ok(())
}

#[test]
fn only_the_account_lists_the_archive_features() -> TestResult {
    let registry = enable("")?.map_err(|error| error.to_string())?;
    let discovery = registry.discovery();
    assert_eq!(
        discovery.features(DiscoScope::Account),
        [
            "urn:xmpp:mam:2",
            "urn:xmpp:mam:2#extended",
            "urn:xmpp:mam:2#groupchat-field",
            "urn:xmpp:sid:0",
        ]
    );
    assert!(discovery.features(DiscoScope::Server).is_empty());
    assert!(registry.archive().is_some());
    Ok(())
}
