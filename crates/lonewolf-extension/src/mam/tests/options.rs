// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;

use super::{LOCAL_DOMAIN, TestResult};
use crate::discovery::DiscoScope;
use crate::mam::NAME;
use crate::{EnableError, ExtensionRegistry, Extensions, HostSelection};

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
