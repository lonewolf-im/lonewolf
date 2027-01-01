// SPDX-License-Identifier: Apache-2.0

use super::*;

fn local(scenario: &str) -> String {
    format!("[target]\nmode = 'local'\nserver_binary = 'server'\n[scenario]\nkind = '{scenario}'\n")
}
fn parse(text: &str) -> BenchResult<RunConfig> {
    let config: RunConfig =
        toml::from_str(text).map_err(|_| invalid("invalid configuration syntax or fields"))?;
    config.validate()?;
    Ok(config)
}

#[test]
fn all_scenarios_and_target_defaults() -> BenchResult<()> {
    for (kind, count) in [("idle", 100), ("messages", 100), ("churn", 64)] {
        let config = parse(&local(kind))?;
        assert_eq!(config.account_count(), count);
        assert_eq!(config.scenario.kind(), kind);
        assert_eq!(config.measurement, MeasurementConfig::default());
        assert!(matches!(
            config.target,
            TargetConfig::Local {
                server_workers: 2,
                stanza_pool_size_mib: 256,
                ..
            }
        ));
    }
    Ok(())
}

#[test]
fn local_target_defaults_to_roster_and_offline_extensions() -> BenchResult<()> {
    assert!(matches!(
        parse(&local("messages"))?.target,
        TargetConfig::Local { extensions, .. } if extensions == ["roster", "offline"]
    ));
    Ok(())
}

fn local_with_extensions(extensions: &str) -> String {
    local("messages").replace(
        "[scenario]",
        &format!("extensions = {extensions}\n[scenario]"),
    )
}

#[test]
fn local_target_preserves_explicit_extensions() -> BenchResult<()> {
    assert!(matches!(
        parse(&local_with_extensions("['offline', 'blocking', 'extension_1-a']"))?.target,
        TargetConfig::Local { extensions, .. } if extensions == ["offline", "blocking", "extension_1-a"]
    ));
    Ok(())
}

#[test]
fn local_target_rejects_duplicate_extensions() {
    assert!(parse(&local_with_extensions("['blocking', 'blocking']")).is_err());
}

#[test]
fn local_target_rejects_invalid_extensions() {
    for extensions in [
        "[]",
        "['']",
        "['bad.name']",
        "['Uppercase']",
        "['quoted\"name']",
        "['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q']",
    ] {
        assert!(
            parse(&local_with_extensions(extensions)).is_err(),
            "{extensions}"
        );
    }
}

#[test]
fn strict_missing_unknown_and_irrelevant_fields() {
    let text = local("idle");
    for changed in [
        format!("unexpected = 1\n{text}"),
        text.replace(
            "server_binary = 'server'",
            "credentials_file = 'secret'\nserver_binary = 'server'",
        ),
        text.replace(
            "server_binary = 'server'",
            "server_binary = 'server'\nserver_profile = 'release'",
        ),
        text.replace("server_binary = 'server'", ""),
        text.replace("kind = 'idle'", "kind = 'idle'\npairs = 1"),
        text.clone() + "[measurement]\nunexpected = 1\n",
        text.clone() + "[measurement]\ndispatch_quantum_us = 1000\n",
    ] {
        assert!(parse(&changed).is_err(), "{changed}");
    }
}

#[test]
fn numeric_bounds_and_overflow() -> BenchResult<()> {
    for kind in ["idle", "messages", "churn"] {
        let mut config = parse(&local(kind))?;
        config.scenario = match kind {
            "idle" => ScenarioConfig::Idle { connections: 0 },
            "messages" => ScenarioConfig::Messages {
                pairs: usize::MAX,
                rate_per_second: 1000,
                body_bytes: 256,
            },
            _ => ScenarioConfig::Churn {
                accounts: 100_001,
                rate_per_second: 20,
            },
        };
        assert!(config.validate().is_err());
    }
    let text = local("messages");
    for setting in [
        "duration_ms = 0",
        "duration_ms = 3600001",
        "warmup_ms = 18446744073709551615",
        "driver_workers = 0",
        "driver_workers = 257",
        "max_in_flight = 65537",
        "connect_concurrency = 0",
        "operation_timeout_ms = 0",
        "shutdown_timeout_ms = 600001",
        "setup_timeout_ms = 86400001",
        "ramp_rate_per_second = 0",
        "ramp_rate_per_second = 1000001",
        "max_schedule_lag_ms = 0",
        "max_schedule_lag_ms = 1001",
        "operation_timeout_ms = 100",
    ] {
        assert!(
            parse(&format!("{text}[measurement]\n{setting}\n")).is_err(),
            "{setting}"
        );
    }
    assert!(parse(&format!("{text}[measurement]\nwarmup_ms = 0\n")).is_ok());
    assert!(
        parse(&format!(
            "{}[measurement]\nduration_ms = 3600000\n",
            text.replace(
                "kind = 'messages'",
                "kind = 'messages'\nrate_per_second = 10000"
            )
        ))
        .is_err()
    );
    for scenario in [
        "kind = 'messages'\nbody_bytes = 65537",
        "kind = 'messages'\nrate_per_second = 0",
        "kind = 'messages'\nrate_per_second = 1000001",
    ] {
        assert!(parse(&text.replace("kind = 'messages'", scenario)).is_err());
    }
    assert!(
        parse(&format!(
            "{}[measurement]\nduration_ms = 1000\n",
            text.replace(
                "kind = 'messages'",
                "kind = 'messages'\nrate_per_second = 1000000"
            )
        ))
        .is_ok()
    );
    assert!(
        parse(&text.replace(
            "server_binary = 'server'",
            "server_binary = 'server'\nstanza_pool_size_mib = 9"
        ))
        .is_err()
    );
    Ok(())
}

#[test]
fn remote_syntax_and_metrics_policy() -> BenchResult<()> {
    let text = "[target]\nmode='remote'\nconnect_host='127.0.0.1'\nport=5222\nxmpp_domain='example.org'\ncredentials_file='credentials.json'\n[scenario]\nkind='idle'";
    parse(text)?;
    for change in [
        text.replace("port=5222", "port=0"),
        text.replace("example.org", "127.0.0.1"),
        text.replace("example.org", "bad_name"),
        text.replace("mode='remote'", "mode='remote'\nserver_workers=2"),
        text.replace(
            "mode='remote'",
            "mode='remote'\nenvironment_file='env.json'",
        ),
    ] {
        assert!(parse(&change).is_err());
    }
    for value in [
        "https://example.org/metrics",
        "http://u:p@example.org/metrics",
        "http://example.org/metrics?x=1",
        "http://example.org/metrics#x",
        "http://example.org/",
        "example.org/metrics",
        "http://example.org:0/metrics",
        "http://example.org:99999/metrics",
        "http://example.org:bad/metrics",
        "http://example.org:/metrics",
        "http://[invalid]/metrics",
    ] {
        assert!(validate_metrics_url(value).is_err());
    }
    validate_metrics_url("http://[::1]:9000/metrics")?;
    assert_eq!(normalize_dns("EXAMPLE.Org.")?, "example.org");
    Ok(())
}

#[test]
fn errors_do_not_echo_configuration_values() -> BenchResult<()> {
    let secret = "TOP_SECRET_PASSWORD";
    let failure = parse(&local("idle").replace("kind = 'idle'", &format!("kind = '{secret}'")))
        .err()
        .ok_or_else(|| invalid("expected error"))?;
    assert!(!format!("{failure:?} {failure}").contains(secret));
    Ok(())
}

#[test]
fn config_relative_paths_caller_override_and_new_output() -> Result<(), Box<dyn std::error::Error>>
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("bench.toml");
    fs::write(&path, local("idle"))?;
    let config = RunConfig::load(&path, None)?;
    assert!(
        matches!(config.target, TargetConfig::Local { server_binary, .. }
        if server_binary == directory.path().join("server"))
    );
    let config = RunConfig::load(&path, Some(Path::new("caller-server")))?;
    assert!(
        matches!(config.target, TargetConfig::Local { server_binary, .. } if server_binary == std::env::current_dir()?.join("caller-server"))
    );
    let remote = local("idle").replace("mode = 'local'\nserver_binary = 'server'", "mode='remote'\nconnect_host='EXAMPLE.org'\nport=5222\nxmpp_domain='EXAMPLE.org.'\ncredentials_file='creds'\nca_pem='ca'");
    fs::write(&path, remote)?;
    let config = RunConfig::load(&path, None)?;
    assert!(
        matches!(config.target, TargetConfig::Remote { credentials_file, ca_pem: Some(ca), xmpp_domain, .. }
        if credentials_file == directory.path().join("creds") && ca == directory.path().join("ca") && xmpp_domain == "example.org")
    );
    assert!(RunConfig::load(&path, Some(Path::new("server"))).is_err());
    validate_new_output(&directory.path().join("new"))?;
    assert!(validate_new_output(&path).is_err());
    assert!(validate_new_output(&directory.path().join("absent/new")).is_err());
    std::os::unix::fs::symlink(
        directory.path().join("missing"),
        directory.path().join("dangling"),
    )?;
    assert!(validate_new_output(&directory.path().join("dangling")).is_err());
    Ok(())
}

#[test]
fn operator_examples_parse_without_accessing_remote_endpoints() -> BenchResult<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/bench");
    for name in [
        "idle",
        "messages",
        "messages-mam",
        "churn",
        "rooms",
        "rooms-large",
        "rooms-persistent",
        "pep",
        "pep-avatars",
        "remote",
    ] {
        RunConfig::load(&root.join(format!("{name}.toml")), None)?;
    }
    Ok(())
}

fn rooms(keys: &str) -> String {
    local("rooms").replace("[scenario]", "extensions = ['muc']\n[scenario]") + keys
}

fn refusal(text: &str) -> Option<&'static str> {
    parse(text).err().map(|error| error.context())
}

#[test]
fn room_defaults_and_derived_rates() -> BenchResult<()> {
    let config = parse(&rooms(""))?;
    assert_eq!(
        config.scenario,
        ScenarioConfig::Rooms {
            rooms: 10,
            occupants_per_room: 50,
            rate_per_second: 100,
            body_bytes: 256,
            persistent: false,
        }
    );
    assert_eq!(config.scenario.kind(), "rooms");
    assert_eq!(config.account_count(), 500);
    assert_eq!(config.offered_rate(), Some(100));
    assert_eq!(config.delivery_rate(), 5000);
    assert_eq!(parse(&local("messages"))?.delivery_rate(), 0);
    Ok(())
}

#[test]
fn each_room_rule_refuses_values_outside_its_limits() -> BenchResult<()> {
    for keys in [
        "rooms = 1\noccupants_per_room = 2",
        "rooms = 1000\noccupants_per_room = 2",
        "rooms = 1\noccupants_per_room = 1000",
        "body_bytes = 1",
        "body_bytes = 7168",
        "occupants_per_room = 50\nrate_per_second = 5000",
        "persistent = true",
    ] {
        parse(&rooms(keys))?;
    }
    for (keys, context) in [
        ("rooms = 0", "room count is out of bounds"),
        ("rooms = 1001", "room count is out of bounds"),
        (
            "occupants_per_room = 1",
            "occupants per room are out of bounds",
        ),
        (
            "occupants_per_room = 1001",
            "occupants per room are out of bounds",
        ),
        ("body_bytes = 0", "room body size is out of bounds"),
        ("body_bytes = 7169", "room body size is out of bounds"),
        (
            "occupants_per_room = 50\nrate_per_second = 5001",
            "delivery rate is out of bounds",
        ),
        (
            "rooms = 1000\noccupants_per_room = 101",
            "account count is out of bounds",
        ),
    ] {
        assert_eq!(refusal(&rooms(keys)), Some(context), "{keys}");
    }
    assert_eq!(
        refusal(&local("rooms")),
        Some("rooms require the muc extension")
    );
    let remote = "[target]\nmode='remote'\nconnect_host='127.0.0.1'\nport=5222\nxmpp_domain='example.org'\ncredentials_file='credentials.json'\n[scenario]\nkind='rooms'";
    parse(remote)?;
    assert_eq!(
        refusal(&format!("{remote}\npersistent=true")),
        Some("persistent rooms require a local target")
    );
    Ok(())
}

fn pep(keys: &str) -> String {
    local("pep").replace(
        "[scenario]",
        "extensions = ['roster', 'disco', 'pep']\n[scenario]",
    ) + keys
}

#[test]
fn pep_defaults_and_derived_rates() -> BenchResult<()> {
    let config = parse(&pep(""))?;
    assert_eq!(
        config.scenario,
        ScenarioConfig::Pep {
            groups: 10,
            accounts_per_group: 20,
            rate_per_second: 100,
            item_bytes: 256,
        }
    );
    assert_eq!(config.scenario.kind(), "pep");
    assert_eq!(config.account_count(), 200);
    assert_eq!(config.offered_rate(), Some(100));
    assert_eq!(config.delivery_rate(), 2000);
    Ok(())
}

#[test]
fn each_pep_rule_refuses_values_outside_its_limits() -> BenchResult<()> {
    for keys in [
        "groups = 1\naccounts_per_group = 2",
        "groups = 1000\naccounts_per_group = 2",
        "groups = 1\naccounts_per_group = 200",
        "item_bytes = 1",
        "item_bytes = 240000",
        "accounts_per_group = 50\nitem_bytes = 240000",
        "accounts_per_group = 50\nrate_per_second = 5000",
    ] {
        parse(&pep(keys))?;
    }
    for (keys, context) in [
        ("groups = 0", "group count is out of bounds"),
        ("groups = 1001", "group count is out of bounds"),
        (
            "accounts_per_group = 1",
            "accounts per group are out of bounds",
        ),
        (
            "accounts_per_group = 201",
            "accounts per group are out of bounds",
        ),
        ("item_bytes = 0", "item size is out of bounds"),
        ("item_bytes = 240001", "item size is out of bounds"),
        (
            "accounts_per_group = 50\nitem_bytes = 240001",
            "item size is out of bounds",
        ),
        (
            "accounts_per_group = 51\nitem_bytes = 240000",
            "items of a group are too large together",
        ),
        (
            "accounts_per_group = 50\nrate_per_second = 5001",
            "notification rate is out of bounds",
        ),
        (
            "groups = 1000\naccounts_per_group = 101",
            "account count is out of bounds",
        ),
        ("rate_per_second = 0", "rate is out of bounds"),
    ] {
        assert_eq!(refusal(&pep(keys)), Some(context), "{keys}");
    }
    for extensions in ["'roster', 'disco'", "'roster', 'pep'", "'disco', 'pep'"] {
        assert_eq!(
            refusal(&pep("").replace("'roster', 'disco', 'pep'", extensions)),
            Some("pep requires the roster, disco and pep extensions"),
            "{extensions}"
        );
    }
    let remote = "[target]\nmode='remote'\nconnect_host='127.0.0.1'\nport=5222\nxmpp_domain='example.org'\ncredentials_file='credentials.json'\n[scenario]\nkind='pep'";
    assert_eq!(refusal(remote), Some("pep requires a local target"));
    Ok(())
}
