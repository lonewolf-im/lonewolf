// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use futures_executor::block_on;
use lonewolf_storage::pubsub::PubsubQuota;
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::parser::{Parsed, ParserConfig, parse_element};

use super::*;
use crate::pubsub::Profile;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

pub(in crate::pubsub) fn presence_config() -> NodeConfig {
    NodeConfig {
        access: AccessModel::Presence,
        roster_groups: Vec::new(),
        persist_items: true,
        max_items: MaxItems::Count(NonZeroU32::MIN),
        send_last_item: SendLastItem::OnSubAndPresence,
        deliver_notifications: true,
        deliver_payloads: true,
        notify_retract: false,
        title: String::new(),
        payload_type: String::new(),
    }
}

pub(in crate::pubsub) fn profile() -> Profile {
    Profile {
        defaults: presence_config(),
        access_models: &AccessModel::ALL,
        reserved: Vec::new(),
        max_items: const { NonZeroU32::new(1_024).unwrap() },
        max_item_bytes: const { NonZeroUsize::new(65_536).unwrap() },
        quota: PubsubQuota {
            max_nodes: const { NonZeroUsize::new(3).unwrap() },
            max_bytes: const { NonZeroUsize::new(4_194_304).unwrap() },
            max_subscriptions: NonZeroUsize::MIN,
        },
    }
}

pub(in crate::pubsub) fn parse(xml: &str) -> TestResult<Parsed<Element, GlobalChunkAllocator>> {
    Ok(block_on(parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4 * 1_048_576).ok_or("zero maximum")?,
            arena: Default::default(),
        },
        GlobalChunkAllocator,
    ))?)
}

fn read(xml: &str, wanted: &str, profile: &Profile) -> TestResult<Result<ConfigChange, Refusal>> {
    let parsed = parse(xml)?;
    let form = parsed.value().resolve(parsed.arena())?;
    Ok(ConfigChange::read(&form, wanted, profile.access_models))
}

fn options(fields: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{PUBLISH_OPTIONS_FORM_TYPE}</value></field>{fields}</x>"
    )
}

fn field_of(var: &str, value: &str) -> String {
    format!("<field var='{var}'><value>{value}</value></field>")
}

fn change(fields: &str) -> TestResult<Result<ConfigChange, Refusal>> {
    read(&options(fields), PUBLISH_OPTIONS_FORM_TYPE, &profile())
}

fn customized() -> NodeConfig {
    NodeConfig {
        access: AccessModel::Roster,
        roster_groups: vec!["Friends & Family".into(), "Work".into()],
        persist_items: false,
        max_items: MaxItems::Max,
        send_last_item: SendLastItem::OnSub,
        deliver_notifications: false,
        deliver_payloads: false,
        notify_retract: true,
        title: "Princely <Musings>".into(),
        payload_type: "http://www.w3.org/2005/Atom".into(),
    }
}

fn configs() -> Vec<NodeConfig> {
    let mut configs = vec![presence_config(), customized()];
    configs.extend(AccessModel::ALL.map(|access| NodeConfig {
        access,
        ..presence_config()
    }));
    configs.extend(SendLastItem::ALL.map(|send_last_item| NodeConfig {
        send_last_item,
        ..presence_config()
    }));
    configs.extend([2, u32::MAX].map(|count| NodeConfig {
        max_items: MaxItems::Count(NonZeroU32::new(count).unwrap()),
        ..presence_config()
    }));
    configs
}

#[test]
fn a_configuration_round_trips_through_its_form() -> TestResult {
    for config in configs() {
        let mut arena = Arena::try_new(Default::default())?;
        let form = config.form_in(&AccessModel::ALL, &mut arena)?;
        let mut xml = String::new();
        form.resolve(&arena)?.write_xml(&mut xml)?;
        let change = read(&xml, NODE_CONFIG_FORM_TYPE, &profile())?.map_err(|_| "refused form")?;

        assert_eq!(change.complete(), Some(config));
    }
    Ok(())
}

#[test]
fn the_form_offers_only_the_access_models_of_the_service() -> TestResult {
    let profile = Profile {
        access_models: &[AccessModel::Open, AccessModel::Whitelist],
        ..profile()
    };
    let mut arena = Arena::try_new(Default::default())?;
    let form = presence_config().form_in(profile.access_models, &mut arena)?;
    let mut xml = String::new();
    form.resolve(&arena)?.write_xml(&mut xml)?;
    assert!(xml.starts_with(concat!(
        r#"<x xmlns="jabber:x:data" type="form"><field type="hidden" var="FORM_TYPE"><value>http://jabber.org/protocol/pubsub#node_config</value></field>"#,
        r#"<field label="Who may subscribe and retrieve items" type="list-single" var="pubsub#access_model"><value>presence</value><option label="open"><value>open</value></option><option label="whitelist"><value>whitelist</value></option></field>"#,
        r#"<field label="Roster groups allowed to subscribe and retrieve items" type="list-multi" var="pubsub#roster_groups_allowed"/>"#,
        r#"<field label="Persist items to storage" type="boolean" var="pubsub#persist_items"><value>1</value></field>"#,
    )), "{xml}");

    assert_eq!(
        read(
            &options(&field_of("pubsub#access_model", "presence")),
            PUBLISH_OPTIONS_FORM_TYPE,
            &profile
        )?,
        Err(Refusal::UnsupportedAccessModel)
    );
    Ok(())
}

#[test]
fn the_form_describes_every_setting_and_its_choices() -> TestResult {
    let mut arena = Arena::try_new(Default::default())?;
    let form = customized().form_in(&AccessModel::ALL, &mut arena)?;
    let mut xml = String::new();
    form.resolve(&arena)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        concat!(
            r#"<x xmlns="jabber:x:data" type="form"><field type="hidden" var="FORM_TYPE"><value>http://jabber.org/protocol/pubsub#node_config</value></field>"#,
            r#"<field label="Who may subscribe and retrieve items" type="list-single" var="pubsub#access_model"><value>roster</value><option label="open"><value>open</value></option><option label="presence"><value>presence</value></option><option label="roster"><value>roster</value></option><option label="whitelist"><value>whitelist</value></option></field>"#,
            r#"<field label="Roster groups allowed to subscribe and retrieve items" type="list-multi" var="pubsub#roster_groups_allowed"><value>Friends &amp; Family</value><value>Work</value><option label="Friends &amp; Family"><value>Friends &amp; Family</value></option><option label="Work"><value>Work</value></option></field>"#,
            r#"<field label="Persist items to storage" type="boolean" var="pubsub#persist_items"><value>0</value></field>"#,
            r#"<field label="Max number of items to persist" type="text-single" var="pubsub#max_items"><value>max</value></field>"#,
            r#"<field label="When to send the last published item" type="list-single" var="pubsub#send_last_published_item"><value>on_sub</value><option label="never"><value>never</value></option><option label="on_sub"><value>on_sub</value></option><option label="on_sub_and_presence"><value>on_sub_and_presence</value></option></field>"#,
            r#"<field label="Deliver event notifications" type="boolean" var="pubsub#deliver_notifications"><value>0</value></field>"#,
            r#"<field label="Deliver payloads with event notifications" type="boolean" var="pubsub#deliver_payloads"><value>0</value></field>"#,
            r#"<field label="Notify subscribers when items are removed from the node" type="boolean" var="pubsub#notify_retract"><value>1</value></field>"#,
            r#"<field label="Notify subscribers when the node is deleted" type="boolean" var="pubsub#notify_delete"><value>1</value></field>"#,
            r#"<field label="Who may publish items" type="list-single" var="pubsub#publish_model"><value>publishers</value><option label="publishers"><value>publishers</value></option></field>"#,
            r#"<field label="A friendly name for the node" type="text-single" var="pubsub#title"><value>Princely &lt;Musings&gt;</value></field>"#,
            r#"<field label="The type of node data" type="text-single" var="pubsub#type"><value>http://www.w3.org/2005/Atom</value></field></x>"#,
        )
    );
    Ok(())
}

#[test]
fn a_change_leaves_the_settings_that_it_does_not_name() -> TestResult {
    let submitted = customized();
    for named in Setting::ALL {
        let values: String = submitted
            .values(named)
            .iter()
            .map(|value| {
                let value = value.replace('&', "&amp;").replace('<', "&lt;");
                format!("<value>{value}</value>")
            })
            .collect();
        let mut config = presence_config();
        change(&format!("<field var='{}'>{values}</field>", named.var()))?
            .map_err(|_| "refused")?
            .apply(&mut config);
        for setting in Setting::ALL {
            let source = if setting == named {
                submitted.clone()
            } else {
                presence_config()
            };
            assert_eq!(
                config.values(setting),
                source.values(setting),
                "{setting:?} after {named:?}"
            );
        }
    }

    let mut config = submitted;
    change("<field var='pubsub#roster_groups_allowed'/><field var='pubsub#title'/>")?
        .map_err(|_| "refused")?
        .apply(&mut config);
    assert_eq!(
        config,
        NodeConfig {
            roster_groups: Vec::new(),
            title: String::new(),
            ..customized()
        }
    );
    Ok(())
}

#[test]
fn a_configuration_round_trips_through_its_record() {
    for config in configs() {
        assert_eq!(NodeConfig::decode(&config.encode()), Some(config));
    }
}

#[test]
fn a_record_skips_unknown_settings_and_refuses_broken_ones() {
    let config = customized();
    let record = config.encode();

    let mut newer = record.clone();
    field(&mut newer, 200, b"\xffunknown");
    assert_eq!(NodeConfig::decode(&newer), Some(config));

    assert_eq!(NodeConfig::decode(b""), None);
    assert_eq!(NodeConfig::decode(&record[..record.len() - 1]), None);
    for (case, tag, value) in [
        ("repeated", Setting::Title as u8, b"again".as_slice()),
        ("repeated model", Setting::AccessModel as u8, b"open"),
        ("not text", Setting::RosterGroups as u8, b"\xff"),
        ("empty group", Setting::RosterGroups as u8, b""),
    ] {
        let mut broken = record.clone();
        field(&mut broken, tag, value);
        assert_eq!(NodeConfig::decode(&broken), None, "{case}");
    }
    for missing in Setting::ALL {
        if matches!(
            missing,
            Setting::RosterGroups | Setting::NotifyDelete | Setting::PublishModel
        ) {
            continue;
        }
        let mut partial = Vec::new();
        for (tag, value) in framed(&record).map(Result::unwrap) {
            if tag != missing as u8 {
                field(&mut partial, tag, value);
            }
        }
        assert_eq!(NodeConfig::decode(&partial), None, "{missing:?}");
    }
}

#[test]
fn deletions_are_always_notified_and_no_record_says_so() -> TestResult {
    let config = presence_config();
    let mut arena = Arena::try_new(Default::default())?;
    let mut xml = String::new();
    config
        .form_in(&AccessModel::ALL, &mut arena)?
        .resolve(&arena)?
        .write_xml(&mut xml)?;
    assert!(
        xml.contains(r#"<field label="Notify subscribers when the node is deleted" type="boolean" var="pubsub#notify_delete"><value>1</value></field>"#),
        "{xml}"
    );

    for value in ["1", "true"] {
        let change =
            change(&field_of("pubsub#notify_delete", value))?.map_err(|_| "refused boolean")?;
        assert!(change.is_met_by(&config), "{value}");
        let mut changed = config.clone();
        change.apply(&mut changed);
        assert_eq!(changed.encode(), config.encode(), "{value}");
    }

    let tag = Setting::NotifyDelete as u8;
    let mut record = config.encode();
    assert!(framed(&record).all(|entry| entry.is_ok_and(|(stored, _)| stored != tag)));
    field(&mut record, tag, b"0");
    assert_eq!(NodeConfig::decode(&record), Some(config));
    Ok(())
}

#[test]
fn every_boolean_spelling_is_accepted() -> TestResult {
    for (var, read) in [
        (
            "pubsub#persist_items",
            (|config| config.persist_items) as fn(&NodeConfig) -> bool,
        ),
        ("pubsub#deliver_notifications", |config| {
            config.deliver_notifications
        }),
        ("pubsub#deliver_payloads", |config| config.deliver_payloads),
        ("pubsub#notify_retract", |config| config.notify_retract),
    ] {
        for (value, expected) in [("0", false), ("false", false), ("1", true), ("true", true)] {
            let mut config = presence_config();
            change(&field_of(var, value))?
                .map_err(|_| "refused boolean")?
                .apply(&mut config);
            assert_eq!(read(&config), expected, "{var} {value}");
        }
    }
    Ok(())
}

#[test]
fn unknown_repeated_and_invalid_fields_are_refused() -> TestResult {
    let long = "x".repeat(257);
    for (var, value) in [
        ("pubsub#roster_groups_allowed", ""),
        ("pubsub#persist_items", "yes"),
        ("pubsub#persist_items", ""),
        ("pubsub#max_items", "0"),
        ("pubsub#max_items", "-1"),
        ("pubsub#max_items", "Max"),
        ("pubsub#max_items", "4294967296"),
        ("pubsub#send_last_published_item", "always"),
        ("pubsub#deliver_notifications", "TRUE"),
        ("pubsub#deliver_payloads", "2"),
        ("pubsub#notify_retract", "no"),
        ("pubsub#notify_delete", "0"),
        ("pubsub#notify_delete", "false"),
        ("pubsub#notify_delete", "yes"),
        ("pubsub#publish_model", "open"),
        ("pubsub#title", &long),
        ("pubsub#type", &long),
        ("pubsub#collection", "blogs"),
        ("persist_items", "1"),
    ] {
        assert_eq!(
            change(&field_of(var, value))?,
            Err(Refusal::UnacceptableConfig),
            "{var}={value}"
        );
    }
    for model in ["authorize", "Open", ""] {
        assert_eq!(
            change(&field_of("pubsub#access_model", model))?,
            Err(Refusal::UnsupportedAccessModel),
            "{model}"
        );
    }
    for setting in Setting::ALL {
        let value = customized()
            .values(setting)
            .first()
            .map(|value| value.replace('&', "&amp;").replace('<', "&lt;"))
            .ok_or("missing value")?;
        let once = field_of(setting.var(), &value);
        assert!(change(&once)?.is_ok(), "{setting:?}");
        assert_eq!(
            change(&once.repeat(2))?,
            Err(Refusal::UnacceptableConfig),
            "{setting:?}"
        );
        if setting != Setting::RosterGroups {
            let doubled = format!(
                "<field var='{}'><value>{value}</value><value>{value}</value></field>",
                setting.var()
            );
            assert_eq!(
                change(&doubled)?,
                Err(Refusal::UnacceptableConfig),
                "{setting:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_form_of_another_type_is_malformed() -> TestResult {
    let field = field_of("pubsub#persist_items", "1");
    let submit = "<x xmlns='jabber:x:data' type='submit'>";
    for xml in [
        format!("{submit}{field}</x>"),
        format!(
            "{submit}<field var='FORM_TYPE' type='hidden'><value>{NODE_CONFIG_FORM_TYPE}</value></field>{field}</x>"
        ),
        format!("{submit}<field var='FORM_TYPE' type='hidden'/>{field}</x>"),
    ] {
        assert_eq!(
            read(&xml, PUBLISH_OPTIONS_FORM_TYPE, &profile())?,
            Err(Refusal::Malformed),
            "{xml}"
        );
    }
    Ok(())
}

#[test]
fn a_change_is_met_only_by_equal_settings_as_written() -> TestResult {
    let config = NodeConfig {
        roster_groups: vec!["Friends".into(), "Work".into()],
        ..presence_config()
    };
    let max = NodeConfig {
        max_items: MaxItems::Max,
        ..config.clone()
    };
    let unlimited = change(&field_of("pubsub#max_items", "max"))?.map_err(|_| "refused")?;
    assert!(unlimited.is_met_by(&max));
    assert!(!unlimited.is_met_by(&config));
    let count = change(&field_of("pubsub#max_items", "1024"))?.map_err(|_| "refused")?;
    assert!(!count.is_met_by(&max));

    let groups = "<field var='pubsub#roster_groups_allowed'><value>Work</value><value>Friends</value><value>Work</value></field>";
    let groups = change(groups)?.map_err(|_| "refused")?;
    assert!(groups.is_met_by(&config));
    assert!(!groups.is_met_by(&presence_config()));

    let both = change(&format!(
        "{}{}",
        field_of("pubsub#persist_items", "true"),
        field_of("pubsub#access_model", "whitelist")
    ))?
    .map_err(|_| "refused")?;
    assert!(!both.is_met_by(&config));
    assert!(ConfigChange::default().is_met_by(&config));
    Ok(())
}

#[test]
fn the_item_limit_follows_persistence_the_setting_and_the_service() {
    let ceiling = NonZeroU32::new(10).unwrap();
    let count = |count| MaxItems::Count(NonZeroU32::new(count).unwrap());
    for (persist_items, max_items, expected) in [
        (true, count(1), 1),
        (true, count(3), 3),
        (true, count(10), 10),
        (true, count(11), 10),
        (true, MaxItems::Max, 10),
        (false, count(3), 1),
        (false, MaxItems::Max, 1),
    ] {
        let config = NodeConfig {
            persist_items,
            max_items,
            ..presence_config()
        };
        assert_eq!(
            config.item_limit(ceiling).get(),
            expected,
            "{persist_items} {max_items:?}"
        );
    }
}
