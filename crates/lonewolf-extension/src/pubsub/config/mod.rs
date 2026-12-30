// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::num::NonZeroU32;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::data_form::{
    self, FieldType, FormError, boolean, boolean_value, form_type, form_type_in, option_in,
    read_submit, set, single, value_in,
};
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef};

use super::Refusal;
use crate::record::{RecordError, field, framed, utf8};

pub const NODE_CONFIG_FORM_TYPE: &str = "http://jabber.org/protocol/pubsub#node_config";
pub const PUBLISH_OPTIONS_FORM_TYPE: &str = "http://jabber.org/protocol/pubsub#publish-options";

const MAX_TITLE_BYTES: usize = 256;
const MAX_TYPE_BYTES: usize = 256;
const MAX_ITEMS_CEILING: &str = "max";
/// The only publish model, which lets the owner and publishers publish.
const PUBLISHERS: &str = "publishers";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessModel {
    Open,
    Presence,
    Roster,
    Whitelist,
}

impl AccessModel {
    pub const ALL: [Self; 4] = [Self::Open, Self::Presence, Self::Roster, Self::Whitelist];

    pub const fn value(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Presence => "presence",
            Self::Roster => "roster",
            Self::Whitelist => "whitelist",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|model| model.value() == value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SendLastItem {
    Never,
    OnSub,
    OnSubAndPresence,
}

impl SendLastItem {
    pub const ALL: [Self; 3] = [Self::Never, Self::OnSub, Self::OnSubAndPresence];

    pub const fn value(self) -> &'static str {
        match self {
            Self::Never => "never",
            Self::OnSub => "on_sub",
            Self::OnSubAndPresence => "on_sub_and_presence",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|when| when.value() == value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MaxItems {
    Count(NonZeroU32),
    /// As many as the service allows.
    Max,
}

impl MaxItems {
    fn parse(value: &str) -> Option<Self> {
        match value {
            MAX_ITEMS_CEILING => Some(Self::Max),
            count => count.parse().ok().map(Self::Count),
        }
    }

    fn value(self) -> Cow<'static, str> {
        match self {
            Self::Count(count) => count.to_string().into(),
            Self::Max => MAX_ITEMS_CEILING.into(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeConfig {
    pub access: AccessModel,
    /// The groups that the `roster` access model admits, sorted and without repeats.
    pub roster_groups: Vec<String>,
    pub persist_items: bool,
    pub max_items: MaxItems,
    pub send_last_item: SendLastItem,
    pub deliver_notifications: bool,
    pub deliver_payloads: bool,
    pub notify_retract: bool,
    pub title: String,
    pub payload_type: String,
}

/// The settings of a node. The discriminant is the tag of the setting in a stored record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum Setting {
    AccessModel = 1,
    RosterGroups = 2,
    PersistItems = 3,
    MaxItems = 4,
    SendLastItem = 5,
    DeliverNotifications = 6,
    DeliverPayloads = 7,
    NotifyRetract = 8,
    PublishModel = 9,
    Title = 10,
    Type = 11,
    NotifyDelete = 12,
}

impl Setting {
    const ALL: [Self; 12] = [
        Self::AccessModel,
        Self::RosterGroups,
        Self::PersistItems,
        Self::MaxItems,
        Self::SendLastItem,
        Self::DeliverNotifications,
        Self::DeliverPayloads,
        Self::NotifyRetract,
        Self::NotifyDelete,
        Self::PublishModel,
        Self::Title,
        Self::Type,
    ];

    const fn var(self) -> &'static str {
        match self {
            Self::AccessModel => "pubsub#access_model",
            Self::RosterGroups => "pubsub#roster_groups_allowed",
            Self::PersistItems => "pubsub#persist_items",
            Self::MaxItems => "pubsub#max_items",
            Self::SendLastItem => "pubsub#send_last_published_item",
            Self::DeliverNotifications => "pubsub#deliver_notifications",
            Self::DeliverPayloads => "pubsub#deliver_payloads",
            Self::NotifyRetract => "pubsub#notify_retract",
            Self::NotifyDelete => "pubsub#notify_delete",
            Self::PublishModel => "pubsub#publish_model",
            Self::Title => "pubsub#title",
            Self::Type => "pubsub#type",
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::AccessModel => "Who may subscribe and retrieve items",
            Self::RosterGroups => "Roster groups allowed to subscribe and retrieve items",
            Self::PersistItems => "Persist items to storage",
            Self::MaxItems => "Max number of items to persist",
            Self::SendLastItem => "When to send the last published item",
            Self::DeliverNotifications => "Deliver event notifications",
            Self::DeliverPayloads => "Deliver payloads with event notifications",
            Self::NotifyRetract => "Notify subscribers when items are removed from the node",
            Self::NotifyDelete => "Notify subscribers when the node is deleted",
            Self::PublishModel => "Who may publish items",
            Self::Title => "A friendly name for the node",
            Self::Type => "The type of node data",
        }
    }

    const fn kind(self) -> FieldType {
        match self {
            Self::AccessModel | Self::SendLastItem | Self::PublishModel => FieldType::ListSingle,
            Self::RosterGroups => FieldType::ListMulti,
            Self::PersistItems
            | Self::DeliverNotifications
            | Self::DeliverPayloads
            | Self::NotifyRetract
            | Self::NotifyDelete => FieldType::Boolean,
            Self::MaxItems | Self::Title | Self::Type => FieldType::TextSingle,
        }
    }

    fn named(var: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|setting| setting.var() == var)
    }

    /// Every deletion is notified, so records leave out the setting that would say so.
    const fn is_stored(self) -> bool {
        !matches!(self, Self::NotifyDelete)
    }

    fn tagged(tag: u8) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|setting| setting.is_stored() && *setting as u8 == tag)
    }
}

impl NodeConfig {
    /// The most items that the node keeps, where `ceiling` is the most that the service allows.
    pub fn item_limit(&self, ceiling: NonZeroU32) -> NonZeroU32 {
        match self.max_items {
            _ if !self.persist_items => NonZeroU32::MIN,
            MaxItems::Count(count) => count.min(ceiling),
            MaxItems::Max => ceiling,
        }
    }

    fn values(&self, setting: Setting) -> Vec<Cow<'_, str>> {
        let value = match setting {
            Setting::AccessModel => self.access.value().into(),
            Setting::RosterGroups => {
                return self
                    .roster_groups
                    .iter()
                    .map(|group| group.as_str().into())
                    .collect();
            }
            Setting::PersistItems => boolean_value(self.persist_items).into(),
            Setting::MaxItems => self.max_items.value(),
            Setting::SendLastItem => self.send_last_item.value().into(),
            Setting::DeliverNotifications => boolean_value(self.deliver_notifications).into(),
            Setting::DeliverPayloads => boolean_value(self.deliver_payloads).into(),
            Setting::NotifyRetract => boolean_value(self.notify_retract).into(),
            Setting::NotifyDelete => boolean_value(true).into(),
            Setting::PublishModel => PUBLISHERS.into(),
            Setting::Title => self.title.as_str().into(),
            Setting::Type => self.payload_type.as_str().into(),
        };
        vec![value]
    }

    /// Builds the configuration form with the current values, which offers `access_models`.
    pub fn form_in<A: ChunkAllocator>(
        &self,
        access_models: &[AccessModel],
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        let mut fields = Vec::with_capacity(Setting::ALL.len() + 1);
        fields.push(form_type_in(NODE_CONFIG_FORM_TYPE, arena)?);
        for setting in Setting::ALL {
            let mut children = Vec::new();
            for value in self.values(setting) {
                children.push(value_in(&value, arena)?);
            }
            for option in self.offered(setting, access_models) {
                children.push(option_in(option, option, arena)?);
            }
            let mut field = Element::builder_in("field", data_form::NAMESPACE, arena)?
                .attribute("label", "", setting.label())?
                .attribute("type", "", setting.kind().as_str())?
                .attribute("var", "", setting.var())?;
            for child in children {
                field = field.child(child)?;
            }
            fields.push(field.build()?);
        }
        let mut form =
            Element::builder_in("x", data_form::NAMESPACE, arena)?.attribute("type", "", "form")?;
        for field in fields {
            form = form.child(field)?;
        }
        form.build()
    }

    /// The values that a list field offers.
    fn offered<'a>(&'a self, setting: Setting, access_models: &[AccessModel]) -> Vec<&'a str> {
        match setting {
            Setting::AccessModel => access_models.iter().map(|model| model.value()).collect(),
            // The service does not know which other groups there are.
            Setting::RosterGroups => self.roster_groups.iter().map(String::as_str).collect(),
            Setting::SendLastItem => SendLastItem::ALL.map(SendLastItem::value).into(),
            Setting::PublishModel => vec![PUBLISHERS],
            _ => Vec::new(),
        }
    }

    /// Encodes the record that storage keeps for the node, without checking its size.
    pub fn encode(&self) -> Vec<u8> {
        let mut record = Vec::new();
        for setting in Setting::ALL
            .into_iter()
            .filter(|setting| setting.is_stored())
        {
            for value in self.values(setting) {
                field(&mut record, setting as u8, value.as_bytes());
            }
        }
        record
    }

    /// Skips settings with unknown tags, so that a record from a later version still decodes. None for a record that
    /// lacks a setting or holds a value that no form could have set.
    pub(in crate::pubsub) fn decode(record: &[u8]) -> Option<Self> {
        ConfigChange::from_record(record).ok()?.complete()
    }
}

/// The settings that a form or a record names.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConfigChange {
    access: Option<AccessModel>,
    roster_groups: Option<Vec<String>>,
    persist_items: Option<bool>,
    max_items: Option<MaxItems>,
    send_last_item: Option<SendLastItem>,
    deliver_notifications: Option<bool>,
    deliver_payloads: Option<bool>,
    notify_retract: Option<bool>,
    notify_delete: Option<()>,
    publish_model: Option<()>,
    title: Option<String>,
    payload_type: Option<String>,
}

impl ConfigChange {
    pub(crate) fn readers(access: AccessModel, roster_groups: Vec<String>) -> Self {
        Self {
            access: Some(access),
            roster_groups: Some(roster_groups),
            ..Self::default()
        }
    }

    /// Reads a submitted form that must name `wanted` as its form type. A field that is unknown, that repeats or that
    /// holds a value the service does not allow makes the whole form unacceptable. The node takes `access_models`.
    pub fn read<R: ArenaRead>(
        form: &ElementRef<'_, R>,
        wanted: &str,
        access_models: &[AccessModel],
    ) -> Result<Self, Refusal> {
        if form_type(form).map_err(|error| refusal(error, Refusal::Malformed))? != Some(wanted) {
            return Err(Refusal::Malformed);
        }
        let mut change = Self::default();
        let mut unacceptable = Refusal::UnacceptableConfig;
        read_submit(form, wanted, |var, values| {
            let setting = Setting::named(var).ok_or(FormError::Malformed)?;
            if setting == Setting::AccessModel
                && !AccessModel::parse(single(values)?)
                    .is_some_and(|model| access_models.contains(&model))
            {
                unacceptable = Refusal::UnsupportedAccessModel;
                return Err(FormError::Malformed);
            }
            change.set(setting, values)
        })
        .map_err(|error| refusal(error, unacceptable))?;
        Ok(change)
    }

    fn from_record(record: &[u8]) -> Result<Self, RecordError> {
        let mut change = Self::default();
        let mut groups = Vec::new();
        for entry in framed(record) {
            let (tag, value) = entry?;
            match Setting::tagged(tag) {
                Some(Setting::RosterGroups) => groups.push(utf8(value)?),
                Some(setting) => change
                    .set(setting, &[utf8(value)?])
                    .map_err(|_| RecordError)?,
                None => {}
            }
        }
        change
            .set(Setting::RosterGroups, &groups)
            .map_err(|_| RecordError)?;
        Ok(change)
    }

    fn set(&mut self, setting: Setting, values: &[&str]) -> Result<(), FormError> {
        let value = || single(values);
        match setting {
            Setting::AccessModel => set(&mut self.access, AccessModel::parse(value()?)),
            Setting::RosterGroups => set(&mut self.roster_groups, groups(values)),
            Setting::PersistItems => set(&mut self.persist_items, boolean(value()?)),
            Setting::MaxItems => set(&mut self.max_items, MaxItems::parse(value()?)),
            Setting::SendLastItem => set(&mut self.send_last_item, SendLastItem::parse(value()?)),
            Setting::DeliverNotifications => {
                set(&mut self.deliver_notifications, boolean(value()?))
            }
            Setting::DeliverPayloads => set(&mut self.deliver_payloads, boolean(value()?)),
            Setting::NotifyRetract => set(&mut self.notify_retract, boolean(value()?)),
            Setting::NotifyDelete => set(
                &mut self.notify_delete,
                (boolean(value()?) == Some(true)).then_some(()),
            ),
            Setting::PublishModel => set(
                &mut self.publish_model,
                (value()? == PUBLISHERS).then_some(()),
            ),
            Setting::Title => set(&mut self.title, bounded(value()?, MAX_TITLE_BYTES)),
            Setting::Type => set(&mut self.payload_type, bounded(value()?, MAX_TYPE_BYTES)),
        }
    }

    pub fn apply(&self, config: &mut NodeConfig) {
        fn replace<T: Clone>(slot: &mut T, value: &Option<T>) {
            if let Some(value) = value {
                slot.clone_from(value);
            }
        }
        replace(&mut config.access, &self.access);
        replace(&mut config.roster_groups, &self.roster_groups);
        replace(&mut config.persist_items, &self.persist_items);
        replace(&mut config.max_items, &self.max_items);
        replace(&mut config.send_last_item, &self.send_last_item);
        replace(
            &mut config.deliver_notifications,
            &self.deliver_notifications,
        );
        replace(&mut config.deliver_payloads, &self.deliver_payloads);
        replace(&mut config.notify_retract, &self.notify_retract);
        replace(&mut config.title, &self.title);
        replace(&mut config.payload_type, &self.payload_type);
    }

    /// Whether every named setting already has its value in `config`, compared as written.
    pub fn is_met_by(&self, config: &NodeConfig) -> bool {
        let mut changed = config.clone();
        self.apply(&mut changed);
        changed == *config
    }

    fn complete(self) -> Option<NodeConfig> {
        Some(NodeConfig {
            access: self.access?,
            roster_groups: self.roster_groups?,
            persist_items: self.persist_items?,
            max_items: self.max_items?,
            send_last_item: self.send_last_item?,
            deliver_notifications: self.deliver_notifications?,
            deliver_payloads: self.deliver_payloads?,
            notify_retract: self.notify_retract?,
            title: self.title?,
            payload_type: self.payload_type?,
        })
    }
}

fn groups(values: &[&str]) -> Option<Vec<String>> {
    if values.iter().any(|group| group.is_empty()) {
        return None;
    }
    let mut groups = values.to_vec();
    groups.sort_unstable();
    groups.dedup();
    Some(groups.into_iter().map(String::from).collect())
}

fn bounded(value: &str, max: usize) -> Option<String> {
    (value.len() <= max).then(|| value.into())
}

fn refusal(error: FormError, malformed: Refusal) -> Refusal {
    match error {
        FormError::Malformed => malformed,
        FormError::Access(_) => Refusal::Internal,
    }
}

#[cfg(test)]
pub(in crate::pubsub) mod tests;
