// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroU32;

use lonewolf_storage::StorageErrorKind;
use lonewolf_util::arena::Arena;
use lonewolf_xmpp::stanza::rsm::{self, Position};
use lonewolf_xmpp::stanza::{StanzaNamespace, error_element_in};

use super::*;
use crate::pubsub::config::tests::{parse, profile};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const PAYLOAD: &str = "<tune xmlns='http://jabber.org/protocol/tune'/>";

/// Gives `check` the outcome of reading `actions` inside a `<pubsub/>` element.
fn read<T>(
    actions: &str,
    check: impl FnOnce(Result<Request<'_, Arena>, Refusal>) -> T,
) -> TestResult<T> {
    read_in(NAMESPACE, actions, check)
}

fn read_in<T>(
    namespace: &str,
    actions: &str,
    check: impl FnOnce(Result<Request<'_, Arena>, Refusal>) -> T,
) -> TestResult<T> {
    let parsed = parse(&format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>"))?;
    let pubsub = parsed.value().resolve(parsed.arena())?;
    Ok(check(
        Envelope::read(pubsub).and_then(|envelope| envelope.request(&profile())),
    ))
}

fn refusal_of(actions: &str) -> TestResult<Refusal> {
    read(actions, |request| request.err())?.ok_or_else(|| format!("accepted {actions}").into())
}

fn owner_refusal_of(actions: &str) -> TestResult<Refusal> {
    read_in(OWNER_NAMESPACE, actions, |request| request.err())?
        .ok_or_else(|| format!("accepted {actions}").into())
}

/// Reads a form of the configuration type, which the caller knows to be valid.
fn config_change(fields: &str) -> TestResult<ConfigChange> {
    let parsed = parse(&form(NODE_CONFIG_FORM_TYPE, fields))?;
    let form = parsed.value().resolve(parsed.arena())?;
    ConfigChange::read(&form, NODE_CONFIG_FORM_TYPE, &AccessModel::ALL)
        .map_err(|refusal| format!("{refusal:?}").into())
}

fn options(form: &str) -> String {
    format!(
        "<publish node='n'><item id='1'>{PAYLOAD}</item></publish><publish-options>{form}</publish-options>"
    )
}

fn form(form_type: &str, fields: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{form_type}</value></field>{fields}</x>"
    )
}

#[test]
fn a_publish_names_its_node_item_and_payload() -> TestResult {
    for (id, expected) in [
        ("id='current'", Some("current")),
        ("", None),
        ("id=''", None),
    ] {
        let actions = format!("<publish node='n'><item {id}> {PAYLOAD}\n</item></publish>");
        read(&actions, |request| {
            let Ok(Request::Publish(publish)) = request else {
                panic!("not a publish");
            };
            assert_eq!((publish.node, publish.item), ("n", expected));
            assert_eq!(
                (publish.payload.name(), publish.payload.namespace()),
                ("tune", "http://jabber.org/protocol/tune")
            );
            assert_eq!(publish.options, ConfigChange::default());
            assert_eq!((publish.lang, publish.space), (None, None));
        })?;
    }
    Ok(())
}

#[test]
fn a_payload_takes_the_nearest_language_and_space_around_it() -> TestResult {
    let actions = format!(
        "<publish node='n' xml:lang='es' xml:space='preserve'><item xml:lang='en'>{PAYLOAD}</item></publish>"
    );
    read(&actions, |request| {
        let Ok(Request::Publish(publish)) = request else {
            panic!("not a publish");
        };
        assert_eq!(publish.lang, Some("en"));
        assert_eq!(publish.space, Some(XmlSpace::Preserve));
    })
}

#[test]
fn a_malformed_publish_is_refused() -> TestResult {
    for (actions, expected) in [
        (
            format!("<publish><item id='1'>{PAYLOAD}</item></publish>"),
            Refusal::NodeRequired,
        ),
        (
            format!("<publish node=''><item id='1'>{PAYLOAD}</item></publish>"),
            Refusal::NodeRequired,
        ),
        ("<publish node='n'/>".into(), Refusal::ItemRequired),
        (
            format!("<publish node='n'>{PAYLOAD}</publish>"),
            Refusal::ItemRequired,
        ),
        (
            format!(
                "<publish node='n'><item id='1'>{PAYLOAD}</item><item id='2'>{PAYLOAD}</item></publish>"
            ),
            Refusal::TooManyItems,
        ),
        (
            "<publish node='n'><item id='1'/></publish>".into(),
            Refusal::PayloadRequired,
        ),
        (
            "<publish node='n'><item id='1'>text</item></publish>".into(),
            Refusal::PayloadRequired,
        ),
        (
            format!("<publish node='n'><item id='1'>{PAYLOAD}{PAYLOAD}</item></publish>"),
            Refusal::InvalidPayload,
        ),
        (
            format!("<publish node='n'><item id='1'>text{PAYLOAD}</item></publish>"),
            Refusal::InvalidPayload,
        ),
    ] {
        assert_eq!(refusal_of(&actions)?, expected, "{actions}");
    }
    Ok(())
}

#[test]
fn publish_options_hold_one_submitted_form_of_their_type() -> TestResult {
    let private = form(
        PUBLISH_OPTIONS_FORM_TYPE,
        "<field var='pubsub#persist_items'><value>true</value></field>",
    );
    read(&options(&private), |request| {
        let Ok(Request::Publish(publish)) = request else {
            panic!("not a publish");
        };
        assert_ne!(publish.options, ConfigChange::default());
    })?;

    for (options, expected) in [
        (options(""), Refusal::Malformed),
        (options(&private.repeat(2)), Refusal::Malformed),
        (
            options(&private.replace("type='submit'", "type='form'")),
            Refusal::Malformed,
        ),
        (
            options(&form("http://jabber.org/protocol/pubsub#node_config", "")),
            Refusal::Malformed,
        ),
        (
            options(&form(
                PUBLISH_OPTIONS_FORM_TYPE,
                "<field var='pubsub#unknown'><value>1</value></field>",
            )),
            Refusal::UnacceptableConfig,
        ),
        (
            format!("{}<publish-options/>", options(&private)),
            Refusal::Malformed,
        ),
    ] {
        assert_eq!(refusal_of(&options)?, expected, "{options}");
    }
    Ok(())
}

#[test]
fn a_retract_names_one_empty_item() -> TestResult {
    for (notify, expected) in [
        ("", false),
        ("notify='0'", false),
        ("notify='false'", false),
        ("notify='1'", true),
        ("notify='true'", true),
    ] {
        read(
            &format!("<retract node='n' {notify}><item id='1'/></retract>"),
            |request| {
                let Ok(Request::Retract(retract)) = request else {
                    panic!("not a retract");
                };
                assert_eq!(
                    retract,
                    Retract {
                        node: "n",
                        item: "1",
                        notify: expected
                    }
                );
            },
        )?;
    }
    for (actions, expected) in [
        ("<retract><item id='1'/></retract>", Refusal::NodeRequired),
        ("<retract node='n'/>", Refusal::ItemRequired),
        ("<retract node='n'><item/></retract>", Refusal::ItemRequired),
        (
            "<retract node='n'><item id=''/></retract>",
            Refusal::ItemRequired,
        ),
        (
            "<retract node='n'><item id='1'/><item id='2'/></retract>",
            Refusal::ItemRequired,
        ),
        (
            "<retract node='n'><item id='1'><a xmlns='urn:a'/></item></retract>",
            Refusal::ItemRequired,
        ),
        (
            "<retract node='n' notify='yes'><item id='1'/></retract>",
            Refusal::Malformed,
        ),
    ] {
        assert_eq!(refusal_of(actions)?, expected, "{actions}");
    }
    Ok(())
}

#[test]
fn a_retrieval_names_items_a_limit_or_a_page() -> TestResult {
    let page = format!(
        "<set xmlns='{}'><max>5</max><before>7</before></set>",
        rsm::NAMESPACE
    );
    let everything = Items {
        node: "n",
        max_items: None,
        ids: Vec::new(),
        paging: None,
    };
    for (actions, expected) in [
        ("<items node='n'/>".to_owned(), everything.clone()),
        (
            "<items node='n' max_items='2'/>".into(),
            Items {
                max_items: NonZeroU32::new(2),
                ..everything.clone()
            },
        ),
        (
            "<items node='n'><item id='b'/><item id='a'/><item id='b'/></items>".into(),
            Items {
                ids: vec!["a", "b"],
                ..everything.clone()
            },
        ),
        (
            format!("<items node='n'/>{page}"),
            Items {
                paging: Some(rsm::Request {
                    max: Some(5),
                    position: Position::Before("7"),
                }),
                ..everything
            },
        ),
    ] {
        read(&actions, |request| {
            let Ok(Request::Items(items)) = request else {
                panic!("not a retrieval");
            };
            assert_eq!(items, expected, "{actions}");
        })?;
    }

    let named = |count: usize| {
        let items: String = (0..count).map(|id| format!("<item id='{id}'/>")).collect();
        format!("<items node='n'>{items}</items>")
    };
    assert!(read(&named(MAX_REPLY_ITEMS), |request| request.is_ok())?);
    for (actions, expected) in [
        ("<items/>".to_owned(), Refusal::NodeRequired),
        ("<items node='n' max_items='0'/>".into(), Refusal::Malformed),
        ("<items node='n' max_items='x'/>".into(), Refusal::Malformed),
        ("<items node='n'><item/></items>".into(), Refusal::Malformed),
        (format!("<items node='n'/>{page}{page}"), Refusal::Malformed),
        (named(MAX_REPLY_ITEMS + 1), Refusal::TooManyIds),
    ] {
        assert_eq!(refusal_of(&actions)?, expected);
    }
    Ok(())
}

const TITLE: &str = "<field var='pubsub#title'><value>Musings</value></field>";

#[test]
fn a_creation_names_a_node_and_the_settings_of_its_form() -> TestResult {
    let titled = form(NODE_CONFIG_FORM_TYPE, TITLE);
    for (configure, change) in [
        (String::new(), ConfigChange::default()),
        ("<configure/>".into(), ConfigChange::default()),
        (
            format!("<configure>{titled}</configure>"),
            config_change(TITLE)?,
        ),
        (
            format!("<configure>{}</configure>", form(NODE_CONFIG_FORM_TYPE, "")),
            ConfigChange::default(),
        ),
    ] {
        let actions = format!("<create node='n'/>{configure}");
        read(&actions, |request| {
            let Ok(Request::Create(create)) = request else {
                panic!("not a creation: {actions}");
            };
            assert_eq!(create, Create { node: "n", change }, "{actions}");
        })?;
    }

    for (actions, expected) in [
        ("<create/>".to_owned(), Refusal::InstantNode),
        ("<create node=''/>".into(), Refusal::InstantNode),
        ("<configure/><create node='n'/>".into(), Refusal::Malformed),
        (
            "<create node='n'/><configure node='n'/>".into(),
            Refusal::Malformed,
        ),
        (
            "<create node='n'/><configure node=''/>".into(),
            Refusal::Malformed,
        ),
        (
            "<create node='n'/><configure/><configure/>".into(),
            Refusal::Malformed,
        ),
        (
            "<create node='n'/><create node='m'/>".into(),
            Refusal::Malformed,
        ),
    ] {
        assert_eq!(refusal_of(&actions)?, expected, "{actions}");
    }
    Ok(())
}

#[test]
fn a_configuration_form_is_requested_submitted_or_cancelled() -> TestResult {
    let titled = form(NODE_CONFIG_FORM_TYPE, TITLE);
    for (content, form) in [
        (String::new(), None),
        (
            "<x xmlns='jabber:x:data' type='cancel'/>".into(),
            Some(ConfigForm::Cancel),
        ),
        (titled, Some(ConfigForm::Submit(config_change(TITLE)?))),
    ] {
        let actions = format!("<configure node='n'>{content}</configure>");
        read_in(OWNER_NAMESPACE, &actions, |request| {
            let Ok(Request::Configure(configure)) = request else {
                panic!("not a configuration: {actions}");
            };
            assert_eq!(configure, Configure { node: "n", form }, "{actions}");
        })?;
    }
    for actions in ["<configure/>", "<configure node=''/>"] {
        assert_eq!(owner_refusal_of(actions)?, Refusal::NodeRequired);
    }
    Ok(())
}

#[test]
fn a_node_takes_only_a_submitted_form_of_the_configuration_type() -> TestResult {
    let titled = form(NODE_CONFIG_FORM_TYPE, TITLE);
    for (content, expected) in [
        (titled.repeat(2), Refusal::Malformed),
        (
            titled.replace("type='submit'", "type='form'"),
            Refusal::Malformed,
        ),
        (titled.replace("type='submit'", ""), Refusal::Malformed),
        (form(PUBLISH_OPTIONS_FORM_TYPE, TITLE), Refusal::Malformed),
        (
            format!("<x xmlns='jabber:x:data' type='submit'>{TITLE}</x>"),
            Refusal::Malformed,
        ),
        (
            form(NODE_CONFIG_FORM_TYPE, &TITLE.repeat(2)),
            Refusal::UnacceptableConfig,
        ),
        (
            form(
                NODE_CONFIG_FORM_TYPE,
                "<field var='pubsub#notify_config'><value>0</value></field>",
            ),
            Refusal::UnacceptableConfig,
        ),
        (
            form(
                NODE_CONFIG_FORM_TYPE,
                "<field var='pubsub#notify_delete'><value>0</value></field>",
            ),
            Refusal::UnacceptableConfig,
        ),
        (
            form(
                NODE_CONFIG_FORM_TYPE,
                "<field var='pubsub#access_model'><value>authorize</value></field>",
            ),
            Refusal::UnsupportedAccessModel,
        ),
    ] {
        let created = format!("<create node='n'/><configure>{content}</configure>");
        assert_eq!(refusal_of(&created)?, expected, "{created}");
        let configured = format!("<configure node='n'>{content}</configure>");
        assert_eq!(owner_refusal_of(&configured)?, expected, "{configured}");
    }
    let cancelled =
        "<create node='n'/><configure><x xmlns='jabber:x:data' type='cancel'/></configure>";
    assert_eq!(refusal_of(cancelled)?, Refusal::Malformed);
    Ok(())
}

#[test]
fn a_deletion_and_a_purge_name_their_node() -> TestResult {
    for actions in [
        "<delete node='n'/>",
        "<delete node='n'><redirect uri='xmpp:a@b?;node=m'/></delete>",
    ] {
        assert!(read_in(OWNER_NAMESPACE, actions, |request| matches!(
            request,
            Ok(Request::Delete { node: "n" })
        ))?);
    }
    assert!(read_in(
        OWNER_NAMESPACE,
        "<purge node='n'/>",
        |request| matches!(request, Ok(Request::Purge { node: "n" }))
    )?);
    assert!(read_in(OWNER_NAMESPACE, "<default/>", |request| {
        matches!(request, Ok(Request::DefaultConfiguration))
    })?);
    for actions in ["<delete/>", "<delete node=''/>", "<purge/>"] {
        assert_eq!(owner_refusal_of(actions)?, Refusal::NodeRequired);
    }
    Ok(())
}

#[test]
fn an_action_belongs_to_one_namespace() -> TestResult {
    for actions in ["<delete node='n'/>", "<purge node='n'/>", "<configure/>"] {
        assert_eq!(refusal_of(actions)?, Refusal::Malformed, "{actions}");
    }
    for actions in [
        "",
        "<create node='n'/>",
        "<items node='n'/>",
        "<publish-options/>",
        "<purge node='n'/><delete node='n'/>",
        "<configure node='n'/><configure node='n'/>",
        "<delete node='n' xmlns='http://jabber.org/protocol/pubsub'/>",
    ] {
        assert_eq!(owner_refusal_of(actions)?, Refusal::Malformed, "{actions}");
    }
    Ok(())
}

#[test]
fn a_request_holds_exactly_one_action_with_its_companion() -> TestResult {
    let publish = format!("<publish node='n'><item id='1'>{PAYLOAD}</item></publish>");
    for actions in [
        String::new(),
        "<items xmlns='urn:other' node='n'/>".into(),
        "<unknown/>".into(),
        "<publish-options/>".into(),
        format!("<items node='n'/>{publish}"),
        publish.repeat(2),
        "<items node='n'/><publish-options/>".into(),
        format!("{publish}<configure/>"),
        format!("{publish}<unknown/>"),
    ] {
        assert_eq!(refusal_of(&actions)?, Refusal::Malformed, "{actions}");
    }
    assert!(read(
        &format!("<extra xmlns='urn:other'/>{publish}"),
        |request| request.is_ok()
    )?);
    Ok(())
}

#[test]
fn an_unsupported_action_names_the_missing_feature() -> TestResult {
    for (actions, feature) in [
        ("<subscriptions/>", "retrieve-subscriptions"),
        ("<affiliations/>", "retrieve-affiliations"),
        ("<options node='n' jid='a@b'/>", "subscription-options"),
        ("<default/>", "retrieve-default-sub"),
        (
            "<subscribe node='n' jid='a@b'/><options><x xmlns='jabber:x:data'/></options>",
            "subscription-options",
        ),
        ("<subscribe/><options/>", "subscription-options"),
    ] {
        let Refusal::Unsupported(missing) = refusal_of(actions)? else {
            return Err(actions.into());
        };
        assert_eq!(*missing, unsupported(feature), "{actions}");
    }
    for (actions, feature) in [
        ("<subscriptions node='n'/>", "manage-subscriptions"),
        ("<affiliations node='n'/>", "modify-affiliations"),
    ] {
        let Refusal::Unsupported(missing) = owner_refusal_of(actions)? else {
            return Err(actions.into());
        };
        assert_eq!(*missing, unsupported(feature), "{actions}");
    }
    Ok(())
}

#[test]
fn a_subscription_names_a_node_and_an_address() -> TestResult {
    let wanted = Subscription {
        node: "n",
        jid: "a@b/c",
    };
    assert!(read("<subscribe node='n' jid='a@b/c'/>", |request| {
        matches!(request, Ok(Request::Subscribe(request)) if request == wanted)
    })?);
    assert!(read(
        "<unsubscribe node='n' jid='a@b/c' subid='old'/>",
        |request| matches!(request, Ok(Request::Unsubscribe(request)) if request == wanted)
    )?);
    for action in ["subscribe", "unsubscribe"] {
        for (attributes, expected) in [
            ("jid='a@b'", Refusal::NodeRequired),
            ("node='' jid='a@b'", Refusal::NodeRequired),
            ("node='n'", Refusal::InvalidJid),
        ] {
            assert_eq!(refusal_of(&format!("<{action} {attributes}/>"))?, expected);
        }
    }
    Ok(())
}

#[test]
fn subscription_options_are_only_understood_after_one_subscription() -> TestResult {
    let subscribe = "<subscribe node='n' jid='a@b'/>";
    for actions in [
        format!("<options/>{subscribe}"),
        format!("{subscribe}<options/><options/>"),
        format!("{subscribe}{subscribe}"),
        "<unsubscribe node='n' jid='a@b'/><options/>".into(),
        "<items node='n'/><options/>".into(),
    ] {
        assert_eq!(refusal_of(&actions)?, Refusal::Malformed, "{actions}");
    }
    Ok(())
}

#[test]
fn a_new_subscription_is_confirmed_with_its_address() -> TestResult {
    let mut arena = Arena::try_new(Default::default())?;
    let mut xml = String::new();
    subscribed_in("n", "a@b/c", &mut arena)?
        .resolve(&arena)?
        .write_xml(&mut xml)?;
    assert_eq!(
        xml,
        format!(
            r#"<pubsub xmlns="{NAMESPACE}"><subscription node="n" jid="a@b/c" subscription="subscribed"/></pubsub>"#
        )
    );
    Ok(())
}

fn error_xml(refusal: Refusal) -> TestResult<String> {
    let mut arena = Arena::try_new(Default::default())?;
    let error = error_element_in(
        StanzaNamespace::Client,
        HandlerError::from(refusal).stanza_error(),
        &mut arena,
    )?;
    let mut xml = String::new();
    error.resolve(&arena)?.write_xml(&mut xml)?;
    Ok(xml)
}

#[test]
fn each_refusal_has_the_conditions_of_the_specification() -> TestResult {
    let required = |name| ("bad-request", "modify", Some(name));
    for (refusal, (condition, class, pubsub)) in [
        (Refusal::Malformed, ("bad-request", "modify", None)),
        (Refusal::NodeRequired, required("<nodeid-required")),
        (
            Refusal::InstantNode,
            ("not-acceptable", "modify", Some("<nodeid-required")),
        ),
        (Refusal::ItemRequired, required("<item-required")),
        (Refusal::PayloadRequired, required("<payload-required")),
        (Refusal::InvalidPayload, required("<invalid-payload")),
        (Refusal::InvalidSpace, ("bad-request", "modify", None)),
        (
            Refusal::TooManyItems,
            ("not-allowed", "cancel", Some("<max-items-exceeded")),
        ),
        (Refusal::TooManyIds, ("not-acceptable", "modify", None)),
        (
            Refusal::PayloadTooBig { limit: 5 },
            ("not-acceptable", "modify", Some("<payload-too-big")),
        ),
        (
            Refusal::PayloadTooComplex,
            ("resource-constraint", "wait", None),
        ),
        (Refusal::TooLong, ("not-acceptable", "modify", None)),
        (
            Refusal::UnacceptableConfig,
            ("not-acceptable", "modify", None),
        ),
        (
            Refusal::UnsupportedAccessModel,
            (
                "not-acceptable",
                "modify",
                Some("<unsupported-access-model"),
            ),
        ),
        (
            Refusal::Unsupported(&const { unsupported("subscribe") }),
            (
                "feature-not-implemented",
                "cancel",
                Some(r#" feature="subscribe"/>"#),
            ),
        ),
        (
            Refusal::UnsupportedPaging,
            ("feature-not-implemented", "cancel", None),
        ),
        (Refusal::Forbidden, ("forbidden", "auth", None)),
        (
            Refusal::PresenceRequired,
            (
                "not-authorized",
                "auth",
                Some("<presence-subscription-required"),
            ),
        ),
        (
            Refusal::NotInRosterGroup,
            ("not-authorized", "auth", Some("<not-in-roster-group")),
        ),
        (
            Refusal::ClosedNode,
            ("not-allowed", "cancel", Some("<closed-node")),
        ),
        (
            Refusal::InvalidJid,
            ("bad-request", "modify", Some("<invalid-jid")),
        ),
        (
            Refusal::NotSubscribed,
            ("unexpected-request", "cancel", Some("<not-subscribed")),
        ),
        (
            Refusal::TooManySubscriptions,
            ("policy-violation", "wait", Some("<too-many-subscriptions")),
        ),
        (Refusal::NodeMissing, ("item-not-found", "cancel", None)),
        (Refusal::NodeExists, ("conflict", "cancel", None)),
        (Refusal::ItemMissing, ("item-not-found", "cancel", None)),
        (
            Refusal::PreconditionNotMet,
            ("conflict", "cancel", Some("<precondition-not-met")),
        ),
        (
            Refusal::NodeLimit { limit: 1 },
            ("resource-constraint", "wait", None),
        ),
        (
            Refusal::ByteLimit { limit: 1 },
            ("resource-constraint", "wait", None),
        ),
        (
            Refusal::ReplyTooComplex,
            ("resource-constraint", "wait", None),
        ),
        (Refusal::Overloaded, ("resource-constraint", "wait", None)),
        (Refusal::Internal, ("internal-server-error", "cancel", None)),
        (
            Refusal::corrupt("read"),
            ("internal-server-error", "cancel", None),
        ),
    ] {
        let xml = error_xml(refusal)?;
        assert!(xml.contains(&format!(r#" type="{class}""#)), "{xml}");
        assert!(xml.contains(&format!("><{condition} xmlns=")), "{xml}");
        assert_eq!(xml.contains(ERRORS_NAMESPACE), pubsub.is_some(), "{xml}");
        if let Some(pubsub) = pubsub {
            assert!(xml.contains(pubsub), "{xml}");
        }
    }
    let failure = HandlerError::from(Refusal::corrupt("read")).failure();
    assert_eq!(
        failure.map(|failure| (failure.kind, failure.operation)),
        Some((FailureKind::Storage(StorageErrorKind::CorruptData), "read"))
    );
    Ok(())
}
