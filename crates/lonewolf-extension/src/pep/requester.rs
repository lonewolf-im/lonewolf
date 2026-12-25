// SPDX-License-Identifier: Apache-2.0

//! Relates the sender of a request to the owner, and decides who may learn whether a node exists (XEP-0163 §8).

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::{PubsubError, PubsubReads};
use lonewolf_storage::roster::{RosterError, RosterJid, RosterReads, SubscriptionState};
use lonewolf_util::arena::ArenaRead;
use lonewolf_xmpp::jid::JidRef;

use super::notify::ANY_ROSTER;
use super::{Denial, storage_refusal};
use crate::iq::IqRequestType;
use crate::pubsub::{
    AccessModel, Action, Envelope, NodeConfig, Profile, Refusal, Request, Standing,
};

/// The groups in which the owner put a contact.
pub(super) type Groups = Vec<Box<str>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Relation {
    Owner,
    /// The sender has a presence subscription to the owner.
    Contact,
    Other,
}

impl Relation {
    pub(super) fn standing<'a>(self, groups: &'a [&'a str]) -> Standing<'a> {
        match self {
            Self::Owner => Standing::Owner,
            Self::Contact => Standing::Contact { groups },
            Self::Other => Standing::Other,
        }
    }
}

pub(super) fn is_owner(owner: &AccountKey, sender: JidRef<'_>) -> bool {
    sender.bare().as_str() == owner.as_str()
}

/// Reads the entry that the owner has for the sender. The one that the sender has for the owner grants nothing.
pub(super) async fn relate<T: RosterReads>(
    owner: &AccountKey,
    sender: JidRef<'_>,
    transaction: &T,
) -> Result<Relation, Refusal> {
    if is_owner(owner, sender) {
        return Ok(Relation::Owner);
    }
    let subscription = transaction
        .roster_subscription(owner, &RosterJid::from(sender.bare()))
        .await
        .map_err(|error| roster_refusal(&error))?;
    Ok(match subscription.map(|subscription| subscription.state) {
        Some(SubscriptionState::From | SubscriptionState::Both) => Relation::Contact,
        Some(SubscriptionState::None | SubscriptionState::To) | None => Relation::Other,
    })
}

/// Reads the request of a sender. Whatever is wrong with the one of a stranger, the answer hides the service.
pub(super) fn read_request<'a, R: ArenaRead>(
    envelope: Result<Envelope<'a, R>, Refusal>,
    kind: IqRequestType,
    relation: Relation,
    profile: &Profile,
) -> Result<Request<'a, R>, Denial> {
    let request = envelope.and_then(|envelope| {
        if relation != Relation::Owner && is_reserved(envelope.action()) {
            return Err(Refusal::Forbidden);
        }
        envelope.request(profile)
    });
    match (relation, kind, request) {
        (Relation::Owner | Relation::Contact, _, request) => request.map_err(Denial::Refused),
        (Relation::Other, IqRequestType::Get, Ok(request @ Request::Items(_)))
        | (Relation::Other, IqRequestType::Set, Ok(request @ Request::Subscribe(_))) => Ok(request),
        (Relation::Other, ..) => Err(Denial::Hidden),
    }
}

/// Whether only the owner may ask for this, so that anyone else is refused whatever the request says.
fn is_reserved(action: Action) -> bool {
    match action {
        Action::Publish
        | Action::Retract
        | Action::Create
        | Action::Configure
        | Action::DefaultConfiguration
        | Action::Delete
        | Action::Purge
        | Action::ManageSubscriptions
        | Action::ManageAffiliations => true,
        Action::Items
        | Action::Subscribe
        | Action::Unsubscribe
        | Action::Subscriptions
        | Action::Affiliations
        | Action::Options
        | Action::DefaultOptions => false,
    }
}

/// The groups that decide whether the sender may read `node`, which are read only when they matter.
///
/// `None` hides the node from a stranger. It does not tell whether the node is missing, not open or unreadable.
pub(super) async fn groups_for<T: PubsubReads + RosterReads>(
    owner: &AccountKey,
    sender: JidRef<'_>,
    relation: Relation,
    node: &str,
    transaction: &T,
) -> Result<Option<Groups>, Refusal> {
    if relation == Relation::Owner {
        return Ok(Some(Groups::new()));
    }
    let access = transaction
        .pubsub_node(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_refusal(&error))?
        .and_then(|stored| NodeConfig::decode(&stored.record))
        .map(|config| config.access);
    match (relation, access) {
        (Relation::Other, access) if access != Some(AccessModel::Open) => Ok(None),
        (Relation::Contact, Some(AccessModel::Roster)) => {
            groups_of(owner, sender, transaction).await.map(Some)
        }
        _ => Ok(Some(Groups::new())),
    }
}

pub(super) async fn groups_of<T: RosterReads>(
    owner: &AccountKey,
    sender: JidRef<'_>,
    transaction: &T,
) -> Result<Groups, Refusal> {
    let item = transaction
        .roster_item(owner, &RosterJid::from(sender.bare()), ANY_ROSTER)
        .await
        .map_err(|error| roster_refusal(&error))?;
    Ok(item.map(|item| item.groups).unwrap_or_default())
}

pub(super) fn pubsub_refusal(error: &PubsubError) -> Refusal {
    match error {
        PubsubError::Storage(error) => storage_refusal(error, "pubsub_node_read"),
        _ => Refusal::Internal,
    }
}

fn roster_refusal(error: &RosterError) -> Refusal {
    match error {
        RosterError::Storage(error) => storage_refusal(error, "roster_read"),
        _ => Refusal::Internal,
    }
}
