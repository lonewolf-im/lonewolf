// SPDX-License-Identifier: Apache-2.0

use std::time::SystemTime;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidError, JidRef};
use lonewolf_xmpp::stanza::data_form::{self, FieldType, FormError, boolean, form_type};
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, NodeRef, StanzaErrorCondition, StanzaErrorText, rsm,
};

use super::{MAX_IDS, MAX_QUERY_ID_BYTES, NAMESPACE};
use crate::delivery::HandlerError;
use crate::time::timestamp;

const WITH: &str = "with";
const START: &str = "start";
const END: &str = "end";
const BEFORE_ID: &str = "before-id";
const AFTER_ID: &str = "after-id";
const IDS: &str = "ids";
const INCLUDE_GROUPCHAT: &str = "include-groupchat";

const VALIDATE_NAMESPACE: &str = "http://jabber.org/protocol/xdata-validate";

const LONG_QUERY_ID: StanzaErrorText =
    StanzaErrorText::Static("The queryid attribute can have at most 1024 bytes.");
const MANY_IDS: StanzaErrorText =
    StanzaErrorText::Static("The ids field can have at most 100 values.");

/// What the requester asked for. The IDs are the text that it sent, which can name no entry.
#[derive(Debug)]
pub(crate) struct Query<'a> {
    pub(crate) query_id: Option<&'a str>,
    pub(crate) with: Option<JidRef<'a>>,
    pub(crate) start: Option<SystemTime>,
    pub(crate) end: Option<SystemTime>,
    pub(crate) before_id: Option<&'a str>,
    pub(crate) after_id: Option<&'a str>,
    /// Empty when the query does not have the field.
    pub(crate) ids: Vec<&'a str>,
    /// The query has the `include-groupchat` field. Its value changes nothing, because no groupchat message is stored.
    pub(crate) include_groupchat: bool,
    pub(crate) paging: rsm::Request<'a>,
    pub(crate) flipped: bool,
}

#[derive(Default)]
struct Filter<'a> {
    with: Option<Jid>,
    start: Option<SystemTime>,
    end: Option<SystemTime>,
    before_id: Option<&'a str>,
    after_id: Option<&'a str>,
    ids: Option<Vec<&'a str>>,
    include_groupchat: Option<bool>,
}

/// `names` holds the normalized address of the `with` field.
pub(crate) fn parse<'a, A: ChunkAllocator, R: ArenaRead>(
    query: &ElementRef<'a, R>,
    names: &'a mut Arena<A>,
) -> Result<Query<'a>, HandlerError> {
    if query.attribute("node", "").map_err(internal)?.is_some() {
        return Err(StanzaErrorCondition::FeatureNotImplemented.into());
    }
    let query_id = query.attribute("queryid", "").map_err(internal)?;
    if query_id.is_some_and(|id| id.len() > MAX_QUERY_ID_BYTES) {
        return Err(HandlerError::described(
            StanzaErrorCondition::PolicyViolation,
            LONG_QUERY_ID,
        ));
    }
    let (mut form, mut flipped) = (None, false);
    for node in query.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        match (child.name(), child.namespace()) {
            ("x", data_form::NAMESPACE) => set(&mut form, child)?,
            ("flip-page", NAMESPACE) => flipped = true,
            _ => {}
        }
    }
    let filter = form
        .map(|form| read_form(&form, names))
        .transpose()?
        .unwrap_or_default();
    let paging = rsm::Request::parse(query)?.unwrap_or_default();
    if matches!(paging.position, rsm::Position::Index(_)) {
        return Err(StanzaErrorCondition::FeatureNotImplemented.into());
    }
    let names = &*names;
    Ok(Query {
        query_id,
        with: filter
            .with
            .map(|with| with.resolve(names))
            .transpose()
            .map_err(internal)?,
        start: filter.start,
        end: filter.end,
        before_id: filter.before_id,
        after_id: filter.after_id,
        ids: filter.ids.unwrap_or_default(),
        include_groupchat: filter.include_groupchat.is_some(),
        paging,
        flipped,
    })
}

fn read_form<'a, A: ChunkAllocator, R: ArenaRead>(
    form: &ElementRef<'a, R>,
    names: &mut Arena<A>,
) -> Result<Filter<'a>, HandlerError> {
    if form.attribute("type", "").map_err(internal)? != Some("submit")
        || form_type(form).map_err(form_error)? != Some(NAMESPACE)
    {
        return Err(StanzaErrorCondition::BadRequest.into());
    }
    let mut filter = Filter::default();
    let mut refusal = None;
    let read = data_form::read_submit(form, NAMESPACE, |var, values| {
        filter.field(var, values, names).map_err(|error| {
            refusal = Some(error);
            FormError::Malformed
        })
    });
    match (read, refusal) {
        (Ok(()), _) => Ok(filter),
        (Err(_), Some(refusal)) => Err(refusal),
        (Err(error), None) => Err(form_error(error)),
    }
}

impl<'a> Filter<'a> {
    fn field<A: ChunkAllocator>(
        &mut self,
        var: &str,
        values: &[&'a str],
        names: &mut Arena<A>,
    ) -> Result<(), HandlerError> {
        match var {
            WITH => set(&mut self.with, address(one(values)?, names)?),
            START => set(&mut self.start, time(values)?),
            END => set(&mut self.end, time(values)?),
            BEFORE_ID => set(&mut self.before_id, one(values)?),
            AFTER_ID => set(&mut self.after_id, one(values)?),
            IDS => match values.len() {
                0 => Err(StanzaErrorCondition::BadRequest.into()),
                1..=MAX_IDS => set(&mut self.ids, values.to_vec()),
                _ => Err(HandlerError::described(
                    StanzaErrorCondition::PolicyViolation,
                    MANY_IDS,
                )),
            },
            INCLUDE_GROUPCHAT => set(
                &mut self.include_groupchat,
                boolean(one(values)?).ok_or(StanzaErrorCondition::BadRequest)?,
            ),
            _ => Err(StanzaErrorCondition::FeatureNotImplemented.into()),
        }
    }
}

fn set<T>(slot: &mut Option<T>, value: T) -> Result<(), HandlerError> {
    if slot.replace(value).is_some() {
        return Err(StanzaErrorCondition::BadRequest.into());
    }
    Ok(())
}

fn one<'a>(values: &[&'a str]) -> Result<&'a str, StanzaErrorCondition> {
    match values {
        [value] => Ok(value),
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

fn time(values: &[&str]) -> Result<SystemTime, StanzaErrorCondition> {
    timestamp(one(values)?).ok_or(StanzaErrorCondition::BadRequest)
}

fn address<A: ChunkAllocator>(
    text: &str,
    names: &mut Arena<A>,
) -> Result<Jid, StanzaErrorCondition> {
    Jid::parse_in(text, names).map_err(|error| match error {
        JidError::AllocationFailed(_) => StanzaErrorCondition::InternalServerError,
        _ => StanzaErrorCondition::BadRequest,
    })
}

fn form_error(error: FormError) -> HandlerError {
    match error {
        FormError::Malformed => StanzaErrorCondition::BadRequest,
        FormError::Access(_) => StanzaErrorCondition::InternalServerError,
    }
    .into()
}

fn internal<E>(_: E) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// The answer to a `get` of a query: an empty form with the supported fields.
///
/// `groupchat_field` tells whether the archive knows the `include-groupchat` field.
pub(crate) fn form<A: ChunkAllocator>(
    groupchat_field: bool,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let open = Element::builder_in("open", VALIDATE_NAMESPACE, arena)?.build()?;
    let any_id = Element::builder_in("validate", VALIDATE_NAMESPACE, arena)?
        .attribute("datatype", "", "xs:string")?
        .child(open)?
        .build()?;
    let mut fields = Vec::with_capacity(8);
    fields.push(data_form::form_type_in(NAMESPACE, arena)?);
    for (var, kind) in [
        (WITH, FieldType::JidSingle),
        (START, FieldType::TextSingle),
        (END, FieldType::TextSingle),
        (BEFORE_ID, FieldType::TextSingle),
        (AFTER_ID, FieldType::TextSingle),
        (IDS, FieldType::ListMulti),
        (INCLUDE_GROUPCHAT, FieldType::Boolean),
    ] {
        if var == INCLUDE_GROUPCHAT && !groupchat_field {
            continue;
        }
        let mut field = Element::builder_in("field", data_form::NAMESPACE, arena)?
            .attribute("type", "", kind.as_str())?
            .attribute("var", "", var)?;
        if var == IDS {
            field = field.child(any_id)?;
        }
        fields.push(field.build()?);
    }
    let mut form =
        Element::builder_in("x", data_form::NAMESPACE, arena)?.attribute("type", "", "form")?;
    for field in fields {
        form = form.child(field)?;
    }
    let form = form.build()?;
    Element::builder_in("query", NAMESPACE, arena)?
        .child(form)?
        .build()
}
