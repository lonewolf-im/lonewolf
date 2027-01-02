// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::config::limits::C2sLimitProfile;
use crate::config::{
    AccountConfig, ClientCertificateConfig, ComponentBalancing, ComponentDomainConfig,
    ComponentSecretSource, Config, ConfigError, HostConfig, HostTlsConfig, HostTlsSource,
    MetricsConfig, S2sRouteEndpoint, StoreConfig, TcpListenerConfig, TlsMode, XmppConfig,
};
use lonewolf_auth::server::Mechanism;
use lonewolf_extension::{Extensions, HostSelection};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;

mod components;
mod hosts;
mod limits;

type TestResult = Result<(), Box<dyn Error>>;

const DEFAULT_EXTENSIONS: [&str; 10] = [
    "roster", "offline", "disco", "ping", "vcard", "carbons", "version", "private", "blocking",
    "pep",
];

fn config_file(contents: &str) -> io::Result<tempfile::NamedTempFile> {
    let mut file = tempfile::NamedTempFile::new()?;
    file.write_all(contents.as_bytes())?;
    Ok(file)
}

#[test]
fn host_extensions_default_to_builtin_services() -> TestResult {
    assert_eq!(HostConfig::default().extensions, DEFAULT_EXTENSIONS);
    assert_eq!(
        Config::default().hosts["localhost"].extensions,
        DEFAULT_EXTENSIONS
    );
    for contents in ["", "[hosts.localhost]"] {
        let file = config_file(contents)?;
        assert_eq!(
            Config::load(Some(file.path()))?.hosts["localhost"].extensions,
            DEFAULT_EXTENSIONS
        );
    }
    Ok(())
}

#[test]
fn configured_host_extensions_replace_the_default_list() -> TestResult {
    let mut catalog = Extensions::<GlobalChunkAllocator, RedbStorage>::default();
    for factory in lonewolf_extension::builtin(env!("CARGO_PKG_VERSION")) {
        catalog.register_factory(factory)?;
    }
    for (setting, expected) in [
        ("[]", [].as_slice()),
        ("['roster']", ["roster"].as_slice()),
        ("['offline']", ["offline"].as_slice()),
        ("['ping']", ["ping"].as_slice()),
        ("['vcard']", ["vcard"].as_slice()),
        ("['carbons']", ["carbons"].as_slice()),
        ("['disco']", ["disco"].as_slice()),
        ("['version']", ["version"].as_slice()),
        ("['disco', 'version']", ["disco", "version"].as_slice()),
        ("['version', 'disco']", ["version", "disco"].as_slice()),
        ("['private']", ["private"].as_slice()),
        ("['disco', 'private']", ["disco", "private"].as_slice()),
        ("['private', 'disco']", ["private", "disco"].as_slice()),
        ("['blocking']", ["blocking"].as_slice()),
        ("['disco', 'blocking']", ["disco", "blocking"].as_slice()),
        ("['blocking', 'disco']", ["blocking", "disco"].as_slice()),
        ("['disco', 'carbons']", ["disco", "carbons"].as_slice()),
        ("['carbons', 'disco']", ["carbons", "disco"].as_slice()),
        ("['ping', 'disco']", ["ping", "disco"].as_slice()),
        ("['disco', 'ping']", ["disco", "ping"].as_slice()),
        ("['disco', 'vcard']", ["disco", "vcard"].as_slice()),
        (
            "['roster', 'disco', 'pep']",
            ["roster", "disco", "pep"].as_slice(),
        ),
        ("['vcard', 'disco']", ["vcard", "disco"].as_slice()),
        (
            "['roster', 'offline', 'disco']",
            ["roster", "offline", "disco"].as_slice(),
        ),
        ("['offline', 'roster']", ["offline", "roster"].as_slice()),
        (
            "['roster', 'offline', 'ping', 'vcard']",
            ["roster", "offline", "ping", "vcard"].as_slice(),
        ),
    ] {
        let file = config_file(&format!("[hosts.localhost]\nextensions = {setting}"))?;
        let config = Config::load(Some(file.path()))?;
        let host = &config.hosts["localhost"];
        assert_eq!(host.extensions, expected);
        let prepared = catalog.enable(&[HostSelection {
            domain: "localhost",
            extensions: &host.extensions,
            options: &host.options,
        }]);
        let prepared = prepared?;
        let registry = &prepared["localhost"];
        assert_eq!(registry.enabled(), expected);
        for scope in [
            lonewolf_extension::discovery::DiscoScope::Server,
            lonewolf_extension::discovery::DiscoScope::Account,
        ] {
            for (extension, feature) in [("ping", "urn:xmpp:ping"), ("vcard", "vcard-temp")] {
                assert_eq!(
                    registry.discovery().features(scope).contains(&feature),
                    expected.contains(&extension),
                );
            }
            assert_eq!(
                registry
                    .discovery()
                    .features(scope)
                    .contains(&"jabber:iq:version"),
                matches!(scope, lonewolf_extension::discovery::DiscoScope::Server)
                    && expected.contains(&"version"),
            );
            assert_eq!(
                registry
                    .discovery()
                    .features(scope)
                    .contains(&"jabber:iq:private"),
                matches!(scope, lonewolf_extension::discovery::DiscoScope::Server)
                    && expected.contains(&"private"),
            );
            assert_eq!(
                registry
                    .discovery()
                    .features(scope)
                    .contains(&"urn:xmpp:carbons:2"),
                matches!(scope, lonewolf_extension::discovery::DiscoScope::Server)
                    && expected.contains(&"carbons"),
            );
            assert_eq!(
                registry
                    .discovery()
                    .features(scope)
                    .contains(&"urn:xmpp:blocking"),
                matches!(scope, lonewolf_extension::discovery::DiscoScope::Server)
                    && expected.contains(&"blocking"),
            );
        }
    }
    Ok(())
}

#[test]
fn no_configuration_file_enables_default_extensions() -> TestResult {
    const CHILD: &str = "LONEWOLF_CONFIG_DEFAULTS_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(!Path::new(super::DEFAULT_CONFIG_PATH).exists());
        let config = Config::load(None)?;
        assert_eq!(config, Config::default());
        assert_eq!(config.hosts["localhost"].extensions, DEFAULT_EXTENSIONS);
    } else {
        let directory = tempfile::tempdir()?;
        let output = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "config::tests::no_configuration_file_enables_default_extensions",
            ])
            .env(CHILD, "1")
            .current_dir(directory.path())
            .output()?;
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8(output.stdout)?.contains("1 passed;"));
    }
    Ok(())
}

#[test]
fn admin_defaults_are_enabled_on_a_unix_socket() {
    let config = Config::default();

    assert!(config.admin.enabled);
    assert_eq!(
        config.admin.socket_path,
        Path::new("./run/lonewolf/admin.sock")
    );
}

#[test]
fn metrics_defaults_are_disabled_on_loopback() -> TestResult {
    assert_eq!(
        Config::default().metrics,
        MetricsConfig {
            enabled: false,
            address: "127.0.0.1:9520".parse()?,
        }
    );
    Ok(())
}

#[test]
fn explicit_metrics_settings_override_defaults() -> TestResult {
    let file = config_file("[metrics]\nenabled = true\naddress = '[::1]:9100'\n")?;
    assert_eq!(
        Config::load(Some(file.path()))?.metrics,
        MetricsConfig {
            enabled: true,
            address: "[::1]:9100".parse()?,
        }
    );
    Ok(())
}

#[test]
fn partial_metrics_settings_preserve_other_defaults() -> TestResult {
    let file = config_file("[metrics]\nenabled = true\n")?;
    assert_eq!(
        Config::load(Some(file.path()))?.metrics,
        MetricsConfig {
            enabled: true,
            ..MetricsConfig::default()
        }
    );
    Ok(())
}

#[test]
fn unknown_metrics_keys_are_rejected() -> TestResult {
    let file = config_file("[metrics]\npath = '/metrics'\n")?;
    assert!(matches!(
        Config::load(Some(file.path())),
        Err(ConfigError::Parse { .. })
    ));
    Ok(())
}

#[test]
fn enabled_metrics_address_must_not_overlap_client_endpoints() -> TestResult {
    let file = config_file(
        "[[c2s.listeners]]\naddress = '0.0.0.0:5222'\n[metrics]\nenabled = true\naddress = '127.0.0.1:5222'\n",
    )?;
    assert!(matches!(
        Config::load(Some(file.path())),
        Err(ConfigError::Invalid { reason, .. })
            if reason.contains("metrics.address overlaps c2s.listeners[0]")
    ));

    for contents in [
        "[[c2s.listeners]]\naddress = '0.0.0.0:5222'\n[metrics]\nenabled = false\naddress = '127.0.0.1:5222'\n",
        "[[c2s.listeners]]\naddress = '127.0.0.1:0'\n[metrics]\nenabled = true\naddress = '127.0.0.1:0'\n",
    ] {
        let file = config_file(contents)?;
        Config::load(Some(file.path()))?;
    }
    Ok(())
}

#[test]
fn xmpp_defaults_reserve_256_mib_for_stanza_arenas() {
    assert_eq!(Config::default().xmpp.stanza_pool_size_mib, 256);
}

#[test]
fn c2s_defaults_to_one_ipv4_endpoint_on_port_5222() -> TestResult {
    let config = Config::default();
    assert_eq!(config.c2s.listeners.len(), 1);
    assert!(config.c2s.listeners[0].auth_mechanisms.allows_external());
    assert_eq!(config.c2s.listeners[0].address, "0.0.0.0:5222".parse()?);
    for mechanism in [
        Mechanism::Sha1,
        Mechanism::Sha1Plus,
        Mechanism::Sha256,
        Mechanism::Sha256Plus,
    ] {
        assert!(config.c2s.listeners[0].auth_mechanisms.allows(mechanism));
    }
    Ok(())
}

#[test]
fn sha512_mechanisms_are_independent_and_opt_in() -> TestResult {
    for mechanisms in [
        super::AuthMechanisms::default(),
        TcpListenerConfig::default().auth_mechanisms,
    ] {
        assert!(!mechanisms.allows(Mechanism::Sha512));
        assert!(!mechanisms.allows(Mechanism::Sha512Plus));
    }
    let file = config_file("[[c2s.listeners]]\n")?;
    assert_eq!(
        Config::load(Some(file.path()))?.c2s.listeners[0].auth_mechanisms,
        super::AuthMechanisms::DEFAULT
    );
    for (names, normal, plus) in [
        ("['SCRAM-SHA-512']", true, false),
        ("['SCRAM-SHA-512-PLUS']", false, true),
        ("['SCRAM-SHA-512', 'SCRAM-SHA-512-PLUS']", true, true),
    ] {
        let file = config_file(&format!("[[c2s.listeners]]\nauth_mechanisms = {names}\n"))?;
        let mechanisms = Config::load(Some(file.path()))?.c2s.listeners[0].auth_mechanisms;
        assert_eq!(mechanisms.allows(Mechanism::Sha512), normal);
        assert_eq!(mechanisms.allows(Mechanism::Sha512Plus), plus);
        assert_eq!(mechanisms.has_plus(), plus);
        assert!(!mechanisms.allows_external());
        assert!(!mechanisms.allows(Mechanism::Sha256));
    }
    assert!(super::AuthMechanisms::ALL.allows(Mechanism::Sha512));
    assert!(super::AuthMechanisms::ALL.allows(Mechanism::Sha512Plus));
    Ok(())
}

#[test]
fn configured_c2s_endpoints_replace_the_default_and_allow_ipv6() -> TestResult {
    let file = config_file(
        "[[c2s.listeners]]\naddress = '127.0.0.1:6222'\n[[c2s.listeners]]\naddress = '[::1]:6222'\n",
    )?;
    let config = Config::load(Some(file.path()))?;
    assert_eq!(
        config.c2s.listeners,
        vec![
            TcpListenerConfig {
                address: "127.0.0.1:6222".parse()?,
                ..TcpListenerConfig::default()
            },
            TcpListenerConfig {
                address: "[::1]:6222".parse()?,
                ..TcpListenerConfig::default()
            },
        ]
    );
    Ok(())
}

#[test]
fn empty_c2s_listener_list_is_rejected() -> TestResult {
    let file = config_file("[c2s]\nlisteners = []\n")?;
    let error = Config::load(Some(file.path()))
        .err()
        .ok_or("empty listener list accepted")?;

    assert!(matches!(error, ConfigError::Invalid { .. }));
    assert!(
        error
            .to_string()
            .contains("c2s.listeners must define at least one listener")
    );
    Ok(())
}

#[test]
fn auth_mechanisms_are_configured_per_listener() -> TestResult {
    let file = config_file(
        "[[c2s.listeners]]\naddress = '127.0.0.1:5222'\nauth_mechanisms = ['SCRAM-SHA-256']\n[[c2s.listeners]]\naddress = '127.0.0.1:5223'\nauth_mechanisms = ['SCRAM-SHA-1-PLUS']\n",
    )?;
    let config = Config::load(Some(file.path()))?;
    let first = config.c2s.listeners[0].auth_mechanisms;
    let second = config.c2s.listeners[1].auth_mechanisms;
    assert!(!first.allows_external());
    assert!(!second.allows_external());

    assert!(first.allows(Mechanism::Sha256));
    assert!(!first.allows(Mechanism::Sha1Plus));
    assert!(!first.has_plus());
    assert!(second.allows(Mechanism::Sha1Plus));
    assert!(!second.allows(Mechanism::Sha256));
    assert!(second.has_plus());
    Ok(())
}

#[test]
fn empty_auth_mechanisms_are_rejected() -> TestResult {
    let file = config_file("[[c2s.listeners]]\nauth_mechanisms = []\n")?;
    let error = Config::load(Some(file.path())).expect_err("empty mechanism list accepted");

    assert!(matches!(error, ConfigError::Invalid { .. }));
    assert!(
        error
            .to_string()
            .contains("auth_mechanisms must define at least one mechanism")
    );
    Ok(())
}

#[test]
fn unsupported_or_duplicate_auth_mechanisms_are_rejected() -> TestResult {
    for (names, reason) in [
        ("['PLAIN']", "unsupported auth mechanism"),
        ("['scram-sha-512']", "unsupported auth mechanism"),
        (
            "['SCRAM-SHA-512', 'SCRAM-SHA-512']",
            "duplicate auth mechanism",
        ),
        (
            "['SCRAM-SHA-512-PLUS', 'SCRAM-SHA-512-PLUS']",
            "duplicate auth mechanism",
        ),
        ("['EXTERNAL', 'EXTERNAL']", "duplicate auth mechanism"),
        (
            "['SCRAM-SHA-256', 'SCRAM-SHA-256']",
            "duplicate auth mechanism",
        ),
    ] {
        let file = config_file(&format!("[[c2s.listeners]]\nauth_mechanisms = {names}\n"))?;
        let error = Config::load(Some(file.path())).expect_err("invalid mechanism list accepted");
        assert!(matches!(error, ConfigError::Parse { .. }));
        assert!(error.to_string().contains(reason));
    }
    Ok(())
}

#[test]
fn overlapping_c2s_endpoints_are_rejected() -> TestResult {
    for (first, second) in [
        ("127.0.0.1:5222", "127.0.0.1:5222"),
        ("0.0.0.0:5222", "127.0.0.1:5222"),
        ("127.0.0.1:5222", "0.0.0.0:5222"),
        ("[::]:5222", "[::1]:5222"),
        ("[::1]:5222", "[::]:5222"),
        ("[::1]:5222", "[::1]:5222"),
    ] {
        let file = config_file(&format!(
            "[[c2s.listeners]]\naddress = '{first}'\n[[c2s.listeners]]\naddress = '{second}'\n"
        ))?;
        let error = Config::load(Some(file.path()))
            .err()
            .ok_or("overlapping endpoints accepted")?;
        assert!(matches!(error, ConfigError::Invalid { .. }));
        assert!(
            error
                .to_string()
                .contains("c2s.listeners[1] overlaps c2s.listeners[0]")
        );
    }
    Ok(())
}

#[test]
fn distinct_c2s_endpoints_and_automatic_ports_are_valid() -> TestResult {
    for (first, second) in [
        ("127.0.0.1:5222", "127.0.0.1:6222"),
        ("0.0.0.0:5222", "[::]:5222"),
        ("127.0.0.1:5222", "127.0.0.2:5222"),
        ("127.0.0.1:0", "127.0.0.1:0"),
    ] {
        let file = config_file(&format!(
            "[[c2s.listeners]]\naddress = '{first}'\n[[c2s.listeners]]\naddress = '{second}'\n"
        ))?;
        assert_eq!(Config::load(Some(file.path()))?.c2s.listeners.len(), 2);
    }
    Ok(())
}

#[test]
fn omitted_settings_use_defaults() -> TestResult {
    for contents in [
        "",
        "# defaults\n",
        "account = {}",
        "[account]",
        "admin = {}",
        "[admin]",
        "logging = {}",
        "[logging]",
        "storage = {}",
        "[storage]",
        "xmpp = {}",
        "[xmpp]",
        "[hosts.localhost]",
        "c2s = {}",
        "[c2s]",
        "[[c2s.listeners]]",
        "[s2s]",
        "[[s2s.listeners]]",
        "[s2s.tls]",
        "[s2s.dns]",
        "[s2s.routes]",
    ] {
        let file = config_file(contents)?;
        assert_eq!(Config::load(Some(file.path()))?, Config::default());
    }
    Ok(())
}

#[test]
fn valid_stanza_pool_sizes_override_the_default() -> TestResult {
    for size_mib in [8, 16, 128, 1024] {
        let file = config_file(&format!("[xmpp]\nstanza_pool_size_mib = {size_mib}\n"))?;
        assert_eq!(
            Config::load(Some(file.path()))?.xmpp.stanza_pool_size_mib,
            size_mib
        );
    }
    Ok(())
}

#[test]
fn stanza_pool_size_requires_a_power_of_two_of_at_least_8_mib() -> TestResult {
    for size_mib in [0, 1, 7, 9, 12, 255, 257] {
        let file = config_file(&format!("[xmpp]\nstanza_pool_size_mib = {size_mib}\n"))?;
        let error = Config::load(Some(file.path())).expect_err("invalid stanza pool size");
        assert!(matches!(error, ConfigError::Invalid { .. }));
        assert!(
            error
                .to_string()
                .contains("must be a power of two of at least 8 MiB")
        );
    }
    Ok(())
}

#[test]
fn stanza_pool_size_must_fit_the_platform_address_space() -> TestResult {
    let size_mib = 1_usize << (usize::BITS - 2);
    let file = config_file(&format!("[xmpp]\nstanza_pool_size_mib = {size_mib}\n"))?;
    let error = Config::load(Some(file.path())).expect_err("stanza pool size must fit");

    assert!(matches!(error, ConfigError::Invalid { .. }));
    assert!(error.to_string().contains("is too large for this platform"));
    Ok(())
}

#[test]
fn partial_admin_settings_preserve_other_defaults() -> TestResult {
    let file = config_file("[admin]\nenabled = false\n")?;
    let config = Config::load(Some(file.path()))?;
    assert!(!config.admin.enabled);
    assert_eq!(
        config.admin.socket_path,
        Config::default().admin.socket_path
    );

    let file = config_file("[admin]\nsocket_path = 'private/admin.sock'\n")?;
    let config = Config::load(Some(file.path()))?;
    assert!(config.admin.enabled);
    assert_eq!(config.admin.socket_path, Path::new("private/admin.sock"));
    Ok(())
}

#[test]
fn explicit_admin_settings_override_defaults() -> TestResult {
    let file = config_file("[admin]\nenabled = false\nsocket_path = 'private/custom.sock'\n")?;
    let config = Config::load(Some(file.path()))?;

    assert!(!config.admin.enabled);
    assert_eq!(config.admin.socket_path, Path::new("private/custom.sock"));
    Ok(())
}

#[test]
fn named_stores_replace_builtins_and_select_the_default() -> TestResult {
    let file = config_file(
        r#"
[storage]
default = "accounts"

[storage.stores.accounts]
backend = "redb"
path = "db/accounts.redb"

[storage.stores.archive]
backend = "redb"
path = "db/archive.redb"
"#,
    )?;
    let config = Config::load(Some(file.path()))?;

    assert_eq!(config.storage.default, "accounts");
    assert_eq!(config.account.storage, None);
    assert_eq!(config.storage.stores.len(), 2);
    assert!(!config.storage.stores.contains_key("primary"));
    assert!(matches!(
        config.storage.stores.get("accounts"),
        Some(StoreConfig::Redb { path }) if path == Path::new("db/accounts.redb")
    ));
    assert!(matches!(
        config.storage.stores.get("archive"),
        Some(StoreConfig::Redb { path }) if path == Path::new("db/archive.redb")
    ));
    Ok(())
}

#[test]
fn single_store_is_selected_when_default_is_omitted() -> TestResult {
    for name in ["primary", "accounts"] {
        let file = config_file(&format!(
            "[storage.stores.{name}]\nbackend = 'redb'\npath = 'db/accounts.redb'"
        ))?;
        let config = Config::load(Some(file.path()))?;

        assert_eq!(config.storage.default, name);
        assert_eq!(config.account.storage, None);
        assert_eq!(config.storage.stores.len(), 1);
        assert!(matches!(
            config.storage.stores.get(name),
            Some(StoreConfig::Redb { path }) if path == Path::new("db/accounts.redb")
        ));
    }
    Ok(())
}

#[test]
fn multiple_stores_require_an_explicit_default() -> TestResult {
    for name in ["primary", "accounts"] {
        let file = config_file(&format!(
            r#"
[account]
storage = "{name}"

[storage.stores.{name}]
backend = "redb"
path = "db/accounts.redb"

[storage.stores.archive]
backend = "redb"
path = "db/archive.redb"
"#
        ))?;
        let error = Config::load(Some(file.path())).expect_err("default must be explicit");
        assert!(
            error
                .to_string()
                .contains("storage.default is required when multiple stores are defined")
        );
        assert!(
            error
                .to_string()
                .contains(&file.path().display().to_string())
        );
    }
    Ok(())
}

#[test]
fn empty_store_lists_are_rejected() -> TestResult {
    for contents in [
        "[storage]\nstores = {}",
        "[storage]\ndefault = 'primary'\nstores = {}",
    ] {
        let file = config_file(contents)?;
        let error = Config::load(Some(file.path())).expect_err("at least one store is required");
        assert!(
            error
                .to_string()
                .contains("storage.stores must define at least one store")
        );
    }
    Ok(())
}

#[test]
fn account_storage_can_select_a_nondefault_store() -> TestResult {
    let file = config_file(
        r#"
[account]
storage = "accounts"

[storage]
default = "primary"

[storage.stores.primary]
backend = "redb"
path = "db/primary.redb"

[storage.stores.accounts]
backend = "redb"
path = "db/accounts.redb"
"#,
    )?;
    let config = Config::load(Some(file.path()))?;

    assert_eq!(config.account.storage.as_deref(), Some("accounts"));
    assert_eq!(config.storage.default, "primary");
    Ok(())
}

#[test]
fn invalid_storage_references_and_empty_values_are_rejected() -> TestResult {
    for contents in [
        "[admin]\nsocket_path = ''",
        "[account]\nstorage = 'missing'",
        "[account]\nstorage = ''",
        "[storage]\ndefault = 'missing'",
        "[storage]\ndefault = ''",
        "[storage]\ndefault = 'primary'\n[storage.stores.archive]\nbackend = 'redb'\npath = 'archive.redb'",
        "[storage]\ndefault = ''\n[storage.stores.'']\nbackend = 'redb'\npath = 'db.redb'",
        "[storage.stores.primary]\nbackend = 'redb'\npath = ''",
    ] {
        let file = config_file(contents)?;
        let error = Config::load(Some(file.path())).expect_err(contents);
        assert!(matches!(error, ConfigError::Invalid { .. }), "{error}");
        assert!(
            error
                .to_string()
                .contains(&file.path().display().to_string())
        );
    }
    Ok(())
}

#[test]
fn invalid_configuration_is_rejected() -> TestResult {
    for contents in [
        "[admni]",
        "[account]\nstroage = 'primary'",
        "[account]\nstorage = 1",
        "[admin]\nenable = false",
        "[admin]\nenabled = []",
        "[admin]\nenabled = maybe",
        "[admin]\nenabled = 'false'",
        "[admin]\nsocket_path = 42",
        "[admin]\nlisten_addr = '127.0.0.1:8080'",
        "[admin]\nenabled = true\nenabled = false",
        "[admin]\n[admin]",
        "admin = [",
        "[[admin]]",
        "admin:\n  enabled: false",
        "[logging]\nlevle = 'debug'",
        "[logging]\nlevel = 'verbose'",
        "[logging]\nlevel = 'INFO'",
        "[logging]\nlevel = 3",
        "[logging]\nlevel = false",
        "[storage]\ndefualt = 'primary'",
        "[storage]\ndefault = 1",
        "[storage.stores.primary]\nbackend = 'postgresql'\npath = 'db.redb'",
        "[storage.stores.primary]\nbackend = 'redb'",
        "[storage.stores.primary]\npath = 'db.redb'",
        "[storage.stores.primary]\nbackend = 'redb'\npath = 'db.redb'\nunknown = true",
        "[storage.stores.primary]\nbackend = 'redb'\npath = 1",
        "[xmpp]\nstanza_pool_size_mb = 256",
        "[xmpp]\nstanza_pool_size_mib = '256'",
        "[xmpp]\nstanza_pool_size_mib = -1",
        "[xmpp]\nstanza_pool_size_mib = 1.5",
        "[c2s]\nlistener = []",
        "[c2s]\nlisteners = {}",
        "[[c2s.listeners]]\nadress = '127.0.0.1:5222'",
        "[[c2s.listeners]]\naddress = 'localhost:5222'",
        "[[c2s.listeners]]\naddress = '127.0.0.1'",
        "[[c2s.listeners]]\naddress = '127.0.0.1:65536'",
        "[[c2s.listeners]]\naddress = '::1:5222'",
        "[[c2s.listeners]]\naddress = 5222",
        "[[c2s.listeners]]\ntransport = 'udp'",
    ] {
        let file = config_file(contents)?;
        let error = Config::load(Some(file.path())).expect_err(contents);
        assert!(matches!(error, ConfigError::Parse { .. }), "{error}");
        assert!(error.source().is_some());
        assert!(
            error
                .to_string()
                .contains(&file.path().display().to_string())
        );
    }
    Ok(())
}

#[test]
fn explicit_missing_files_are_errors() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("missing.toml");
    let error = Config::load(Some(&path)).expect_err("explicit path must exist");

    assert!(error.source().is_some());
    assert!(matches!(
        error,
        ConfigError::Read { path: error_path, source }
            if error_path == path && source.kind() == io::ErrorKind::NotFound
    ));
    Ok(())
}

#[test]
fn unreadable_configuration_is_an_error() -> TestResult {
    let directory = tempfile::tempdir()?;
    assert!(matches!(
        Config::load(Some(directory.path())),
        Err(ConfigError::Read { .. })
    ));

    let file = config_file("")?;
    fs::write(file.path(), [0xff])?;
    assert!(matches!(
        Config::load(Some(file.path())),
        Err(ConfigError::Read { source, .. }) if source.kind() == io::ErrorKind::InvalidData
    ));
    Ok(())
}

#[test]
fn reference_configuration_is_commented_and_loads_builtin_defaults() -> TestResult {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/lonewolf.toml");
    let reference = fs::read_to_string(&path)?;
    assert!(
        reference
            .lines()
            .all(|line| line.trim().is_empty() || line.trim_start().starts_with('#'))
    );
    assert_eq!(Config::load(Some(&path))?, Config::default());
    Ok(())
}

fn documented_settings_and_examples() -> Result<(String, Vec<String>), Box<dyn Error>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/lonewolf.toml");
    let reference = fs::read_to_string(path)?;
    let mut uncommented = String::with_capacity(reference.len());
    let mut example = None;
    let mut examples = Vec::new();
    for line in reference.lines() {
        if line == "# ```toml" {
            assert!(example.is_none());
            example = Some(String::new());
            continue;
        }
        if line == "# ```" {
            examples.push(example.take().ok_or("missing example start")?);
            continue;
        }
        if let Some(setting) = line.strip_prefix("# ")
            && (setting.starts_with('[') || setting.contains(" = "))
        {
            let contents = example.as_mut().unwrap_or(&mut uncommented);
            contents.push_str(setting);
            contents.push('\n');
        }
    }
    assert!(example.is_none());
    Ok((uncommented, examples))
}

#[test]
fn reference_configuration_fenced_examples_load() -> TestResult {
    let (_, examples) = documented_settings_and_examples()?;
    assert_eq!(examples.len(), 7);
    for example in examples {
        let contents = if example.starts_with("[letsencrypt]") {
            format!("[hosts.'example.com'.tls]\nprovider = 'letsencrypt'\n{example}")
        } else {
            example
        };
        let file = config_file(&contents)?;
        Config::load(Some(file.path()))?;
    }
    Ok(())
}

#[test]
fn reference_configuration_settings_match_documented_defaults() -> TestResult {
    let (uncommented, _) = documented_settings_and_examples()?;
    assert!(!uncommented.is_empty());
    let mut documented: toml::Value = toml::from_str(&uncommented)?;
    let example_profile = documented
        .get_mut("limits")
        .and_then(|value| value.get_mut("c2s"))
        .and_then(|value| value.get_mut("profiles"))
        .and_then(toml::Value::as_table_mut)
        .and_then(|profiles| profiles.remove("internal"))
        .ok_or("missing example profile")?;
    assert_eq!(
        example_profile,
        toml::from_str::<toml::Value>("max_stanza_bytes = 1_048_576")?
    );
    assert_eq!(
        documented.get("limits"),
        Some(&toml::Value::try_from(Config::default().limits)?)
    );
    let file = config_file(&uncommented)?;
    let mut expected = Config {
        account: AccountConfig {
            storage: Some("primary".into()),
        },
        ..Config::default()
    };
    expected.hosts.insert(
        "example.com".into(),
        HostConfig {
            federation: true,
            extensions: DEFAULT_EXTENSIONS
                .into_iter()
                .chain(["muc", "mam"])
                .map(String::from)
                .collect(),
            options: BTreeMap::from([
                (
                    "mam".into(),
                    toml::Table::from_iter([
                        ("max_archive_bytes".into(), toml::Value::Integer(16_777_216)),
                        ("retention_days".into(), toml::Value::Integer(30)),
                    ]),
                ),
                (
                    "muc".into(),
                    toml::Table::from_iter([
                        (
                            "domain".into(),
                            toml::Value::String("conference.example.com".into()),
                        ),
                        ("max_rooms".into(), toml::Value::Integer(1_024)),
                        ("max_occupants_per_room".into(), toml::Value::Integer(256)),
                        ("max_message_bytes".into(), toml::Value::Integer(8_192)),
                        ("max_history_messages".into(), toml::Value::Integer(20)),
                        (
                            "max_affiliations_per_room".into(),
                            toml::Value::Integer(1_024),
                        ),
                    ]),
                ),
                (
                    "pep".into(),
                    toml::Table::from_iter([
                        ("max_nodes".into(), toml::Value::Integer(128)),
                        ("max_items".into(), toml::Value::Integer(1_024)),
                        ("max_item_bytes".into(), toml::Value::Integer(240_000)),
                        ("max_bytes".into(), toml::Value::Integer(4_194_304)),
                    ]),
                ),
                (
                    "private".into(),
                    toml::Table::from_iter([
                        ("max_items".into(), toml::Value::Integer(50)),
                        ("max_bytes".into(), toml::Value::Integer(2_097_152)),
                    ]),
                ),
                (
                    "version".into(),
                    toml::Table::from_iter([("show_os".into(), toml::Value::Boolean(false))]),
                ),
                (
                    "vcard".into(),
                    toml::Table::from_iter([("max_bytes".into(), toml::Value::Integer(262144))]),
                ),
                (
                    "roster".into(),
                    toml::Table::from_iter([
                        ("max_items".into(), toml::Value::Integer(1000)),
                        ("max_bytes".into(), toml::Value::Integer(2097152)),
                        (
                            "max_pending_subscription_requests".into(),
                            toml::Value::Integer(100),
                        ),
                    ]),
                ),
                (
                    "offline".into(),
                    toml::Table::from_iter([(
                        "max_messages_per_account".into(),
                        toml::Value::Integer(100),
                    )]),
                ),
            ]),
            tls: Some(HostTlsConfig {
                source: HostTlsSource::Files {
                    certificate_chain_path: PathBuf::from("./certs/example.com.crt"),
                    private_key_path: PathBuf::from("./certs/example.com.key"),
                },
                client_auth: Some(ClientCertificateConfig {
                    trust_anchors_path: PathBuf::from("./certs/client-roots.pem"),
                    crls_path: PathBuf::from("./certs/client-crls.pem"),
                }),
            }),
        },
    );
    expected.s2s.tls.trust_anchors_path = Some("./certs/federation-roots.pem".into());
    expected.components.domains.insert(
        "muc.example.com".into(),
        ComponentDomainConfig {
            secret: ComponentSecretSource::File("./secrets/muc.example.com".into()),
            discoverable: true,
            max_connections: NonZeroUsize::MIN,
            balancing: ComponentBalancing::Source,
        },
    );
    expected.s2s.tls.crls_path = Some("./certs/federation-crls.pem".into());
    expected.s2s.routes.insert(
        "remote.example".into(),
        vec![
            "127.0.0.1:5269".parse()?,
            S2sRouteEndpoint {
                address: "127.0.0.1:5270".parse()?,
                tls_mode: TlsMode::Direct,
            },
        ],
    );
    expected.xmpp.default_host = Some("localhost".into());
    expected.c2s.listeners[0].limits = Some("default".into());
    expected.c2s.listeners.push(TcpListenerConfig {
        address: "127.0.0.1:5223".parse()?,
        limits: Some("internal".into()),
        ..TcpListenerConfig::default()
    });
    expected.limits.c2s.profiles.insert(
        "internal".into(),
        C2sLimitProfile {
            max_stanza_bytes: NonZeroUsize::new(1_048_576).ok_or("invalid example stanza size")?,
            ..C2sLimitProfile::default()
        },
    );
    let loaded = Config::load(Some(file.path()))?;
    assert_eq!(loaded, expected);
    Ok(())
}

#[test]
fn reference_configuration_extensions_enable_for_each_host() -> TestResult {
    let (uncommented, _) = documented_settings_and_examples()?;
    let file = config_file(&uncommented)?;
    let loaded = Config::load(Some(file.path()))?;
    assert_eq!(loaded.hosts["localhost"].extensions, DEFAULT_EXTENSIONS);
    assert_eq!(
        loaded.hosts["example.com"].extensions,
        [DEFAULT_EXTENSIONS.as_slice(), &["muc", "mam"]].concat()
    );
    let mut extensions = Extensions::<GlobalChunkAllocator, RedbStorage>::default();
    for factory in lonewolf_extension::builtin(env!("CARGO_PKG_VERSION")) {
        extensions.register_factory(factory)?;
    }
    let selections = loaded
        .hosts
        .iter()
        .map(|(domain, host)| HostSelection {
            domain,
            extensions: &host.extensions,
            options: &host.options,
        })
        .collect::<Vec<_>>();
    let enabled = extensions.enable(&selections)?;
    assert_eq!(
        enabled.keys().map(String::as_str).collect::<Vec<_>>(),
        ["example.com", "localhost"]
    );
    assert_eq!(
        enabled["example.com"]
            .services()
            .iter()
            .map(|(domain, _)| domain.as_str())
            .collect::<Vec<_>>(),
        ["conference.example.com"]
    );
    assert!(enabled["localhost"].services().is_empty());
    Ok(())
}

#[test]
fn stanza_pool_shard_count_matches_worker_count() -> Result<(), Box<dyn Error>> {
    let worker_count = NonZeroUsize::new(3).ok_or("worker count must be nonzero")?;

    let config = XmppConfig::default().stanza_pool_config(worker_count)?;

    assert_eq!(config.shards_per_bucket, worker_count);
    Ok(())
}

#[test]
fn external_only_listener_requires_client_auth_for_every_host() -> TestResult {
    let file = config_file("[[c2s.listeners]]\nauth_mechanisms = ['EXTERNAL']\n")?;
    assert!(
        matches!(Config::load(Some(file.path())), Err(ConfigError::Invalid { reason, .. })
        if reason == "c2s.listeners[0].auth_mechanisms offers only EXTERNAL, but host \"localhost\" does not configure tls.client_auth")
    );

    for missing in ["localhost", "example.com"] {
        let mut contents = String::from(
            "[xmpp]\ndefault_host = 'localhost'\n[[c2s.listeners]]\naddress = '127.0.0.1:0'\nauth_mechanisms = ['SCRAM-SHA-256']\n[[c2s.listeners]]\naddress = '127.0.0.1:0'\nauth_mechanisms = ['EXTERNAL']\n",
        );
        for host in ["localhost", "example.com"] {
            contents.push_str(&format!("[hosts.'{host}'.tls]\ncertificate_chain_path = 'server.pem'\nprivate_key_path = 'server.key'\n"));
            if host != missing {
                contents.push_str(&format!("[hosts.'{host}'.tls.client_auth]\ntrust_anchors_path = 'roots.pem'\ncrls_path = 'crls.pem'\n"));
            }
        }
        let file = config_file(&contents)?;
        assert!(
            matches!(Config::load(Some(file.path())), Err(ConfigError::Invalid { reason, .. })
            if reason == format!("c2s.listeners[1].auth_mechanisms offers only EXTERNAL, but host {missing:?} does not configure tls.client_auth"))
        );
    }
    Ok(())
}

#[test]
fn external_only_listener_accepts_client_auth_for_every_host_and_preserves_scram_bits() -> TestResult
{
    let mut contents = String::from(
        "[xmpp]\ndefault_host = 'localhost'\n[[c2s.listeners]]\nauth_mechanisms = ['EXTERNAL']\n",
    );
    for host in ["localhost", "example.com"] {
        contents.push_str(&format!("[hosts.'{host}'.tls]\ncertificate_chain_path = 'server.pem'\nprivate_key_path = 'server.key'\n[hosts.'{host}'.tls.client_auth]\ntrust_anchors_path = 'roots.pem'\ncrls_path = 'crls.pem'\n"));
    }
    let file = config_file(&contents)?;
    let config = Config::load(Some(file.path()))?;
    let mechanisms = config.c2s.listeners[0].auth_mechanisms;
    assert!(mechanisms.allows_external());
    assert!(!mechanisms.is_empty());
    assert!(!mechanisms.has_plus());
    for mechanism in [
        Mechanism::Sha1,
        Mechanism::Sha1Plus,
        Mechanism::Sha256,
        Mechanism::Sha256Plus,
    ] {
        assert!(!mechanisms.allows(mechanism));
    }
    Ok(())
}

#[test]
fn letsencrypt_defaults_and_partial_settings_preserve_exact_directory_identity() -> TestResult {
    let defaults = Config::default().letsencrypt;
    assert_eq!(
        defaults.listen,
        vec!["0.0.0.0:80".parse::<std::net::SocketAddr>()?]
    );
    assert_eq!(defaults.state_path, Path::new("./data/lonewolf/acme.redb"));
    assert_eq!(
        defaults.directory_url,
        "https://acme-v02.api.letsencrypt.org/directory"
    );
    assert_eq!(defaults.ca_certificates_path, None);
    assert_eq!(defaults.certificate_profile, None);
    for url in [
        "https://acme-v02.api.letsencrypt.org/directory",
        "https://acme-staging-v02.api.letsencrypt.org/directory",
        "https://ca.example:8443/acme/directory?profile=test&mode=1",
        "https://localhost:443/directory",
        "https://ca.example:65535/directory",
        "https://127.0.0.1:9443/directory",
        "https://[::1]:9443/directory",
        "https://[::1]/directory",
        "https://ca.example",
        "https://ca.example/",
        "https://ca.example?profile=test",
        "https://CA.example:0443/Directory?profile=%23test",
    ] {
        let file = config_file(&format!("[letsencrypt]\ndirectory_url = '{url}'"))?;
        let config = Config::load(Some(file.path()))?;
        assert_eq!(
            config.letsencrypt,
            crate::config::LetsEncryptConfig {
                directory_url: url.into(),
                ..defaults.clone()
            }
        );
    }
    Ok(())
}

#[test]
fn letsencrypt_certificate_profile_accepts_valid_names_and_rejects_others() -> TestResult {
    let longest_valid = "a".repeat(64);
    let too_long = "a".repeat(65);
    for hosts in ["", "[hosts.'example.com'.tls]\nprovider = 'letsencrypt'\n"] {
        for name in [
            "shortlived",
            "tlsserver",
            "classic",
            "A-b_c.9",
            &longest_valid,
        ] {
            let file = config_file(&format!(
                "{hosts}[letsencrypt]\ncertificate_profile = '{name}'"
            ))?;
            let config = Config::load(Some(file.path()))?;
            assert_eq!(
                config.letsencrypt.certificate_profile.as_deref(),
                Some(name)
            );
        }
        for name in ["", &too_long, "short lived", "café", "a/b"] {
            let file = config_file(&format!(
                "{hosts}[letsencrypt]\ncertificate_profile = '{name}'"
            ))?;
            assert!(
                matches!(Config::load(Some(file.path())), Err(ConfigError::Invalid { reason, .. })
                    if reason == "letsencrypt.certificate_profile must be 1 to 64 ASCII letters, digits, '.', '-' or '_'"),
                "accepted {name:?}"
            );
        }
        for value in ["6", "[]"] {
            let file = config_file(&format!(
                "{hosts}[letsencrypt]\ncertificate_profile = {value}"
            ))?;
            assert!(Config::load(Some(file.path())).is_err(), "accepted {value}");
        }
    }
    Ok(())
}

#[test]
fn invalid_directory_urls_are_rejected_even_without_managed_hosts() -> TestResult {
    for url in [
        "",
        "http://ca.example/directory",
        "/directory",
        "ca.example/directory",
        "https:///directory",
        "https://:443/directory",
        "https://user@ca.example/directory",
        "https://user:password@ca.example/directory",
        "https://@ca.example/directory",
        "https://@/directory",
        "https://user@/directory",
        "https://ca.example/directory#fragment",
        "https://ca.example/directory#",
        "https://ca.example/#/directory",
        "https://ca.example:0/directory",
        "https://ca.example:65536/directory",
        "https://ca.example:abc/directory",
        "https://ca.example:/directory",
        "https://ca.example:-1/directory",
        "https://ca.example:+443/directory",
        "https://ca.example:1x/directory",
        "https://[::1]:0/directory",
        "https://[::1]:abc/directory",
        "https://[not-an-ip]/directory",
        "https://[::1]extra:443/directory",
        "https://ca.example\\other/directory",
        " https://ca.example/directory",
        "https://ca.example/directory ",
        "https://ca.example/dir ectory",
        "https://ca.example/\u{a0}directory",
    ] {
        let file = config_file(&format!("[letsencrypt]\ndirectory_url = '{url}'"))?;
        assert!(Config::load(Some(file.path())).is_err(), "accepted {url:?}");
    }
    Ok(())
}

#[test]
fn letsencrypt_rejects_invalid_shapes_paths_and_overlapping_listeners_while_inactive() -> TestResult
{
    for fields in [
        "listen = ['127.0.0.1:0']",
        "listen = ['[::1]:0']",
        "listen = ['127.0.0.1:8080', '127.0.0.1:8080']",
        "listen = ['0.0.0.0:8080', '127.0.0.1:8080']",
        "listen = ['127.0.0.1:8080', '0.0.0.0:8080']",
        "listen = ['[::]:8080', '[::1]:8080']",
        "listen = ['[::1]:8080', '[::]:8080']",
        "listen = ['localhost:8080']",
        "listen = '0.0.0.0:80'",
        "listen = ['[::1]']",
        "state_path = ''",
        "ca_certificates_path = ''",
        "certificate_profile = ''",
        "profile = 'shortlived'",
        "enabled = false",
        "email = 'a@example.com'",
        "terms = true",
        "challenge = 'http-01'",
        "renewal_interval_secs = 60",
    ] {
        let file = config_file(&format!("[letsencrypt]\n{fields}"))?;
        assert!(
            Config::load(Some(file.path())).is_err(),
            "accepted {fields}"
        );
    }
    let file = config_file("[letsencrypt]\nlisten = []")?;
    Config::load(Some(file.path()))?;
    Ok(())
}

#[test]
fn letsencrypt_listener_conflicts_require_an_active_managed_host() -> TestResult {
    let managed = "[hosts.'example.com'.tls]\nprovider = 'letsencrypt'\n";
    for (rest, conflict) in [
        ("[letsencrypt]\nlisten = []", true),
        ("[letsencrypt]\nlisten = ['0.0.0.0:5222']", true),
        ("[letsencrypt]\nlisten = ['127.0.0.1:5222']", true),
        ("[[c2s.listeners]]\naddress = '127.0.0.1:80'", true),
        (
            "[letsencrypt]\nlisten = ['[::]:8080']\n[[c2s.listeners]]\naddress = '[::1]:8080'",
            true,
        ),
        (
            "[letsencrypt]\nlisten = ['[::1]:8080']\n[[c2s.listeners]]\naddress = '[::]:8080'",
            true,
        ),
        ("[metrics]\nenabled = true\naddress = '127.0.0.1:80'", true),
        (
            "[letsencrypt]\nlisten = ['[::1]:8080']\n[metrics]\nenabled = true\naddress = '[::]:8080'",
            true,
        ),
        (
            "[letsencrypt]\nlisten = ['127.0.0.1:8080']\n[metrics]\nenabled = true\naddress = '0.0.0.0:8080'",
            true,
        ),
        (
            "[letsencrypt]\nlisten = ['127.0.0.1:8080', '127.0.0.2:8080', '[::1]:8080']",
            false,
        ),
        ("[letsencrypt]\nlisten = ['0.0.0.0:80', '[::]:80']", false),
        ("[[c2s.listeners]]\naddress = '[::]:80'", false),
        ("[[c2s.listeners]]\naddress = '127.0.0.1:0'", false),
        (
            "[metrics]\nenabled = false\naddress = '127.0.0.1:80'",
            false,
        ),
        ("[metrics]\nenabled = true\naddress = '[::]:80'", false),
        (
            "[letsencrypt]\nlisten = ['127.0.0.1:8080']\n[[c2s.listeners]]\naddress = '127.0.0.2:8080'",
            false,
        ),
    ] {
        let file = config_file(rest)?;
        Config::load(Some(file.path()))?;
        let file = config_file(&format!("{managed}{rest}"))?;
        assert_eq!(Config::load(Some(file.path())).is_err(), conflict, "{rest}");
    }
    Ok(())
}

#[test]
fn inactive_letsencrypt_configuration_does_not_bind_or_create_state() -> TestResult {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let directory = tempfile::tempdir()?;
    let state = directory.path().join("absent/acme.redb");
    let trust = directory.path().join("absent/ca.pem");
    let file = config_file(&format!(
        "[letsencrypt]\nlisten = ['{}']\nstate_path = '{}'\nca_certificates_path = '{}'",
        listener.local_addr()?,
        state.display(),
        trust.display()
    ))?;
    let config = Config::load(Some(file.path()))?;
    let hosts = crate::hosts::Hosts::new(&config.hosts, None)?;
    assert!(hosts.is_local_host("localhost"));
    assert!(!state.exists());
    assert!(!trust.exists());
    assert!(!directory.path().join("absent").exists());
    Ok(())
}

#[test]
fn s2s_defaults_preserve_localhost_without_a_certificate() -> TestResult {
    let config = Config::load(Some(config_file("")?.path()))?;
    assert!(config.s2s.enabled);
    assert!(config.s2s.bidirectional);
    assert_eq!(config.s2s.listeners.len(), 1);
    assert_eq!(config.s2s.listeners[0].address, "0.0.0.0:5269".parse()?);
    assert_eq!(config.s2s.tls.trust_anchors_path, None);
    assert!(config.s2s.tls.fetch_crls);
    assert!(config.s2s.tls.crls_path.is_none());
    assert!(config.s2s.dns.nameservers.is_empty());
    assert_eq!(config.s2s.dns.timeout_secs.get(), 5);
    assert!(config.s2s.routes.is_empty());
    assert!(config.hosts["localhost"].federation);
    assert!(config.hosts["localhost"].tls.is_none());
    Ok(())
}

#[test]
fn host_federation_is_a_boolean_outside_extension_options() -> TestResult {
    assert!(HostConfig::default().federation);
    for (setting, expected) in [
        ("", true),
        ("federation = true", true),
        ("federation = false", false),
    ] {
        let file = config_file(&format!("[hosts.localhost]\n{setting}\n"))?;
        let config = Config::load(Some(file.path()))?;
        assert_eq!(config.hosts["localhost"].federation, expected);
        assert!(config.hosts["localhost"].options.is_empty());
    }
    let file = config_file("[hosts.localhost]\nfederation = 'false'")?;
    assert!(matches!(
        Config::load(Some(file.path())),
        Err(ConfigError::Parse { .. })
    ));
    Ok(())
}

#[test]
fn s2s_explicit_settings_replace_defaults() -> TestResult {
    let file = config_file(
        r#"
[s2s]
enabled = false
bidirectional = false
[[s2s.listeners]]
address = "[::]:5269"
[s2s.tls]
trust_anchors_path = "private.pem"
fetch_crls = false
crls_path = "private-crls.pem"
[s2s.dns]
nameservers = ["127.0.0.1:53", "[::1]:5353"]
timeout_secs = 7
[s2s.routes]
"remote.example" = ["127.0.0.1:5270", "[::1]:5270"]
"#,
    )?;
    let config = Config::load(Some(file.path()))?;
    assert!(!config.s2s.enabled);
    assert!(!config.s2s.bidirectional);
    assert_eq!(
        config.s2s.listeners,
        vec![super::S2sListenerConfig {
            address: "[::]:5269".parse()?,
            tls_mode: TlsMode::StartTls,
        }]
    );
    assert_eq!(
        config.s2s.tls.trust_anchors_path.as_deref(),
        Some(Path::new("private.pem"))
    );
    assert!(!config.s2s.tls.fetch_crls);
    assert_eq!(
        config.s2s.tls.crls_path.as_deref(),
        Some(Path::new("private-crls.pem"))
    );
    assert_eq!(
        config.s2s.dns.nameservers,
        vec!["127.0.0.1:53".parse()?, "[::1]:5353".parse()?]
    );
    assert_eq!(config.s2s.dns.timeout_secs.get(), 7);
    assert_eq!(
        config.s2s.routes["remote.example"],
        vec!["127.0.0.1:5270".parse()?, "[::1]:5270".parse()?]
    );
    Ok(())
}

#[test]
fn s2s_rejects_unknown_fields_and_invalid_shapes() -> TestResult {
    for contents in [
        "[s2s]\nunknown = true",
        "[s2s]\nbidirectional = 'yes'",
        "[[s2s.listeners]]\nunknown = true",
        "[s2s.tls]\nunknown = true",
        "[s2s.tls]\nfetch_crls = 'yes'",
        "[s2s.tls]\ntrust_anchors_path = 'roots.pem'\ncrls_path = 'crls.pem'\nunknown = true",
        "[s2s.dns]\nunknown = true",
        "[s2s.dns]\ntimeout_secs = 0",
        "[s2s.dns]\nnameservers = ['resolver.example:53']",
        "[s2s.routes]\n'remote.example' = ['127.0.0.1']",
        "[[s2s.listeners]]\naddress = 'example.com:5269'",
    ] {
        let file = config_file(contents)?;
        let result = Config::load(Some(file.path()));
        assert!(
            matches!(result, Err(ConfigError::Parse { .. })),
            "{contents}: {result:?}"
        );
    }
    Ok(())
}

#[test]
fn s2s_unconditional_validation_applies_when_disabled() -> TestResult {
    for enabled in [false, true] {
        for (settings, reason) in [
            (
                "[s2s.tls]\ntrust_anchors_path = ''",
                "s2s.tls.trust_anchors_path must not be empty",
            ),
            (
                "[s2s.tls]\ntrust_anchors_path = 'roots.pem'\ncrls_path = ''",
                "s2s.tls.crls_path must not be empty",
            ),
            (
                "[s2s.tls]\ncrls_path = 'crls.pem'",
                "s2s.tls.crls_path requires s2s.tls.trust_anchors_path",
            ),
            (
                "[s2s.routes]\n'localhost' = ['127.0.0.1:5269']",
                "s2s.routes.localhost must not be a configured host",
            ),
            (
                "[s2s.routes]\n'remote.example' = []",
                "s2s.routes.remote.example must define at least one endpoint",
            ),
            (
                "[s2s.routes]\n'remote.example' = ['[::1]:5269', '127.0.0.1:0']",
                "s2s.routes.remote.example[1] must not use port zero",
            ),
            (
                "[s2s.routes]\n'Remote.Example' = ['127.0.0.1:5269']",
                "s2s.routes.Remote.Example must use the normalized form",
            ),
            (
                "[s2s.routes]\n'bad domain' = ['127.0.0.1:5269']",
                "s2s.routes.bad domain is not a valid XMPP domain",
            ),
            (
                "[limits.s2s]\nmax_stanza_bytes = 9999",
                "limits.s2s.max_stanza_bytes must be between 10000",
            ),
            (
                "[limits.s2s]\nfailure_backoff_initial_secs = 901",
                "limits.s2s.failure_backoff_initial_secs must not exceed limits.s2s.failure_backoff_max_secs",
            ),
        ] {
            let file = config_file(&format!("[s2s]\nenabled = {enabled}\n{settings}"))?;
            let result = Config::load(Some(file.path()));
            assert!(
                matches!(result, Err(ConfigError::Invalid { reason: ref actual, .. }) if actual.starts_with(reason)),
                "{settings}: {result:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn s2s_timeouts_reject_platform_clock_overflow() -> TestResult {
    for path in [
        "s2s.dns.timeout_secs",
        "limits.s2s.negotiation_timeout_secs",
        "limits.s2s.connect_timeout_secs",
        "limits.s2s.idle_timeout_secs",
        "limits.s2s.stalled_write_timeout_secs",
        "limits.s2s.failure_backoff_initial_secs",
        "limits.s2s.failure_backoff_max_secs",
    ] {
        for enabled in [false, true] {
            let mut config = Config::default();
            config.s2s.enabled = enabled;
            let overflow = std::num::NonZeroU64::MAX;
            match path {
                "s2s.dns.timeout_secs" => config.s2s.dns.timeout_secs = overflow,
                "limits.s2s.negotiation_timeout_secs" => {
                    config.limits.s2s.negotiation_timeout_secs = overflow
                }
                "limits.s2s.connect_timeout_secs" => {
                    config.limits.s2s.connect_timeout_secs = overflow
                }
                "limits.s2s.idle_timeout_secs" => config.limits.s2s.idle_timeout_secs = overflow,
                "limits.s2s.stalled_write_timeout_secs" => {
                    config.limits.s2s.stalled_write_timeout_secs = overflow
                }
                "limits.s2s.failure_backoff_initial_secs" => {
                    config.limits.s2s.failure_backoff_initial_secs = overflow
                }
                "limits.s2s.failure_backoff_max_secs" => {
                    config.limits.s2s.failure_backoff_max_secs = overflow
                }
                _ => return Err("missing timeout field".into()),
            }
            assert_eq!(
                config.validate(),
                Err(if path == "limits.s2s.idle_timeout_secs" {
                    format!("{path} must not exceed {}", u32::MAX)
                } else {
                    format!("{path} exceeds the platform clock range")
                })
            );
        }
    }
    Ok(())
}

#[test]
fn s2s_stanza_size_and_backoff_accept_their_boundaries() -> TestResult {
    let maximum = (u32::MAX as usize).min(isize::MAX as usize);
    for size in [10_000, maximum] {
        let mut config = Config::default();
        config.limits.s2s.max_stanza_bytes = NonZeroUsize::new(size).ok_or("invalid size")?;
        config.limits.s2s.failure_backoff_initial_secs = config.limits.s2s.failure_backoff_max_secs;
        config.validate()?;
    }
    let mut config = Config::default();
    config.limits.s2s.max_stanza_bytes = NonZeroUsize::new(maximum + 1).ok_or("invalid size")?;
    assert_eq!(
        config.validate(),
        Err(format!(
            "limits.s2s.max_stanza_bytes must be between 10000 and {}",
            maximum
        ))
    );
    Ok(())
}

#[test]
fn s2s_enabled_listeners_reject_overlaps() -> TestResult {
    for (contents, reason) in [
        (
            "listeners = []",
            "s2s.listeners must define at least one listener",
        ),
        (
            "[[s2s.listeners]]\naddress = '0.0.0.0:5269'\n[[s2s.listeners]]\naddress = '127.0.0.1:5269'",
            "s2s.listeners[1] overlaps s2s.listeners[0]",
        ),
        (
            "[[s2s.listeners]]\naddress = '127.0.0.1:5222'",
            "s2s.listeners[0] overlaps c2s.listeners[0]",
        ),
        (
            "[[s2s.listeners]]\naddress = '[::1]:5269'\n[[s2s.listeners]]\naddress = '[::]:5269'",
            "s2s.listeners[1] overlaps s2s.listeners[0]",
        ),
        (
            "[metrics]\nenabled = true\naddress = '127.0.0.1:5269'",
            "s2s.listeners[0] overlaps metrics.address",
        ),
        (
            "[hosts.'example.com'.tls]\nprovider = 'letsencrypt'\n[letsencrypt]\nlisten = ['127.0.0.1:5269']",
            "s2s.listeners[0] overlaps letsencrypt.listen[0]",
        ),
    ] {
        for enabled in [true, false] {
            let file = config_file(&format!("[s2s]\nenabled = {enabled}\n{contents}"))?;
            let result = Config::load(Some(file.path()));
            if enabled {
                assert!(
                    matches!(result, Err(ConfigError::Invalid { reason: ref actual, .. }) if actual == reason),
                    "{contents}: {result:?}"
                );
            } else {
                assert!(!result?.s2s.enabled);
            }
        }
    }
    Ok(())
}

#[test]
fn s2s_listener_overlap_exemptions_and_normalized_routes_are_valid() -> TestResult {
    for contents in [
        "[[s2s.listeners]]\naddress = '0.0.0.0:5269'\n[[s2s.listeners]]\naddress = '[::]:5269'",
        "[[s2s.listeners]]\naddress = '127.0.0.1:0'\n[[s2s.listeners]]\naddress = '127.0.0.1:0'",
        "[[s2s.listeners]]\naddress = '127.0.0.1:5269'\n[[s2s.listeners]]\naddress = '127.0.0.2:5269'",
        "[metrics]\nenabled = false\naddress = '127.0.0.1:5269'",
        "[letsencrypt]\nlisten = ['127.0.0.1:5269']",
        "[[s2s.listeners]]\naddress = '[::]:5222'",
        "[s2s.routes]\n'remote.example' = ['127.0.0.1:5269']\n'127.0.0.2' = ['[::1]:5269']\n'[::1]' = ['127.0.0.1:5269']",
    ] {
        let file = config_file(contents)?;
        Config::load(Some(file.path()))?;
    }
    Ok(())
}

#[test]
fn s2s_route_tables_preserve_order_and_default_to_starttls() -> TestResult {
    let config: Config = toml::from_str(
        "[s2s.routes]\n'remote.example' = [{ address='127.0.0.1:5270', tls_mode='direct' }, '127.0.0.1:5269', { address='[::1]:5270' }]",
    )?;
    assert_eq!(
        config.s2s.routes["remote.example"],
        [
            S2sRouteEndpoint {
                address: "127.0.0.1:5270".parse()?,
                tls_mode: TlsMode::Direct
            },
            "127.0.0.1:5269".parse()?,
            "[::1]:5270".parse()?,
        ]
    );
    Ok(())
}

#[test]
fn s2s_route_tables_reject_invalid_shapes_and_direct_literal_domains() -> TestResult {
    for endpoint in [
        "{}",
        "{ address='hostname:5270' }",
        "{ address='127.0.0.1:5270', tls_mode='DIRECT' }",
        "{ address='127.0.0.1:5270', extra=true }",
    ] {
        assert!(
            toml::from_str::<Config>(&format!("[s2s.routes]\n'remote.example'=[{endpoint}]"))
                .is_err()
        );
    }
    for (domain, address) in [
        ("127.0.0.2", "127.0.0.1:5270"),
        ("[::1]", "[::1]:5270"),
        ("remote.example", "127.0.0.1:0"),
    ] {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(
            file.path(),
            format!("[s2s.routes]\n'{domain}'=[{{address='{address}',tls_mode='direct'}}]"),
        )?;
        assert!(matches!(
            Config::load(Some(file.path())),
            Err(ConfigError::Invalid { .. })
        ));
    }
    Ok(())
}

#[test]
fn c2s_tls_modes_preserve_defaults_addresses_and_listener_replacement() -> TestResult {
    let default = Config::default();
    assert_eq!(default.c2s.listeners[0].tls_mode, TlsMode::StartTls);
    assert_eq!(default.c2s.listeners[0].address.port(), 5222);
    let config: Config = toml::from_str(
        "[[c2s.listeners]]\naddress='127.0.0.1:0'\ntls_mode='direct'\n[[c2s.listeners]]\naddress='[::1]:0'\n",
    )?;
    assert_eq!(config.c2s.listeners.len(), 2);
    assert_eq!(config.c2s.listeners[0].tls_mode, TlsMode::Direct);
    assert_eq!(config.c2s.listeners[1].tls_mode, TlsMode::StartTls);
    assert_eq!(config.c2s.listeners[0].address.port(), 0);
    for mode in ["DIRECT", "tls", ""] {
        assert!(
            toml::from_str::<Config>(&format!("[[c2s.listeners]]\ntls_mode='{mode}'")).is_err()
        );
    }
    let file = config_file(
        "[[c2s.listeners]]\naddress='127.0.0.1:5222'\ntls_mode='direct'\n[[c2s.listeners]]\naddress='127.0.0.1:5222'\n",
    )?;
    assert!(Config::load(Some(file.path())).is_err());
    Ok(())
}

#[test]
fn s2s_tls_modes_preserve_default_address_replacement_and_overlap_validation() -> TestResult {
    let config = Config::default();
    assert_eq!(config.s2s.listeners[0].address.port(), 5269);
    assert_eq!(config.s2s.listeners[0].tls_mode, TlsMode::StartTls);
    let file = config_file(
        "[[s2s.listeners]]\naddress='127.0.0.1:0'\n[[s2s.listeners]]\naddress='[::1]:0'\ntls_mode='direct'\n",
    )?;
    let config = Config::load(Some(file.path()))?;
    assert_eq!(config.s2s.listeners.len(), 2);
    assert_eq!(config.s2s.listeners[0].tls_mode, TlsMode::StartTls);
    assert_eq!(config.s2s.listeners[1].tls_mode, TlsMode::Direct);
    assert_eq!(config.s2s.listeners[1].address.port(), 0);
    for mode in ["DIRECT", "tls", ""] {
        assert!(
            toml::from_str::<Config>(&format!("[[s2s.listeners]]\ntls_mode='{mode}'")).is_err()
        );
    }
    let file = config_file(
        "[[s2s.listeners]]\naddress='127.0.0.1:5269'\ntls_mode='direct'\n[[s2s.listeners]]\naddress='127.0.0.1:5269'\n",
    )?;
    assert!(Config::load(Some(file.path())).is_err());
    Ok(())
}

#[test]
fn component_tls_modes_preserve_plain_default_and_reject_starttls() -> TestResult {
    use crate::config::{ComponentListenerConfig, ComponentTlsMode};
    assert_eq!(
        ComponentListenerConfig::default().tls_mode,
        ComponentTlsMode::None
    );
    for (name, mode) in [
        ("none", ComponentTlsMode::None),
        ("direct", ComponentTlsMode::Direct),
    ] {
        let config: Config =
            toml::from_str(&format!("[[components.listeners]]\ntls_mode='{name}'"))?;
        assert_eq!(config.components.listeners[0].tls_mode, mode);
        assert_eq!(mode.as_str(), name);
    }
    assert!(toml::from_str::<Config>("[[components.listeners]]\ntls_mode='starttls'").is_err());
    Ok(())
}
