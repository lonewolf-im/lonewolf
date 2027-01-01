// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use compio::runtime::Runtime;
use lonewolf_extension::iq::{IqDestinationRule, IqRequestKey, IqRequestType};
use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::{TestResult, account};
use crate::config::Config;
use crate::hosts::Hosts;
use crate::retention_fixtures::parse;
use crate::router::Router;
use crate::router::local::LocalRouter;
use crate::stages::iq::destination_error;

const NAMESPACE: &str = "urn:test:destination";

struct Rules;

impl Extension<GlobalChunkAllocator, RedbStorage> for Rules {
    fn name(&self) -> &'static str {
        "rules"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        for (name, rule) in [
            ("sender-bare", IqDestinationRule::SenderBare),
            ("own-account", IqDestinationRule::OwnAccount),
        ] {
            let key = IqRequestKey {
                kind: IqRequestType::Set,
                namespace: NAMESPACE,
                name,
            };
            slots.iq_destination(key, rule)?;
        }
        Ok(())
    }
}

#[test]
fn an_own_account_rule_lets_a_local_sender_reach_other_hosts() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Rules))?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["rules"])?,
        )]));
        let alice = Some("alice@localhost");
        for (sender, to, [sender_bare, own_account]) in [
            (alice, None, [false, false]),
            (alice, Some("alice@localhost"), [false, false]),
            (alice, Some("alice@localhost/desk"), [true, true]),
            (alice, Some("bob@localhost"), [true, true]),
            (alice, Some("localhost"), [true, true]),
            (alice, Some("room@muc.localhost"), [true, false]),
            (alice, Some("bob@remote.test"), [true, false]),
            (
                Some("carol@other.localhost"),
                Some("alice@localhost"),
                [true, true],
            ),
            (None, Some("alice@localhost"), [true, true]),
        ] {
            let to_attribute = to.map_or_else(String::new, |to| format!(" to='{to}'"));
            let sender = sender.map(account).transpose()?;
            for (name, rejected) in [("sender-bare", sender_bare), ("own-account", own_account)] {
                let xml = format!(
                    "<iq type='set' id='request'{to_attribute}><{name} xmlns='{NAMESPACE}'/></iq>"
                );
                let request = parse(&xml, GlobalChunkAllocator).await?;
                let view = request.value().resolve(request.arena())?;
                let error = destination_error(&router.handle(), sender.as_ref(), &view)
                    .map_err(|_| "the check failed")?;
                let expected = rejected.then_some(StanzaErrorCondition::Forbidden);
                assert_eq!(
                    error.map(|error| error.condition()),
                    expected,
                    "{name} from {sender:?} to {to:?}"
                );
            }
        }
        router.shutdown().await?;
        Ok(())
    })
}
