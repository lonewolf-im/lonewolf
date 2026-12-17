// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::rsm;
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, IqType, MessageType, NodeRef, PresenceType, RoutedStanza,
    Stanza, StanzaBuilder, StanzaErrorClass, StanzaErrorCondition, StanzaNamespace, StanzaRef,
    StanzaType, XML_NAMESPACE,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::invite::Invitation;
use super::message::{DELAY_NAMESPACE, HISTORY_CEILING, SUBJECT_CEILING, Skip, room_claims};
use super::room::{
    Affiliation, AffiliationEntry, Changes, Event, FORWARD_ID_CHARS, ForwardId, HistoryEntry,
    Invited, Lapse, Lapsed, ListPage, Member, NO_VISIT, Occupant, Outgoing, Output, Payload,
    PendingIq, RefusedItem, Regrade, Removal, Removed, Render, Reply, Request, RequestKind, Role,
    RoomSecret, Source, Subject, Target, Targets, Whois, bare_jid,
};
use super::{
    ADMIN_NAMESPACE, NAMESPACE, OWNER_NAMESPACE, USER_NAMESPACE, disco, form, presence, register,
    retained, voice,
};
use crate::delivery::DeliveryError;
use crate::service::ServiceSender;

const CLIENT: StanzaNamespace = StanzaNamespace::Client;
/// The length of an XEP-0082 UTC date and time with whole seconds: `YYYY-MM-DDThh:mm:ssZ`.
pub(super) const STAMP_BYTES: usize = 20;
/// Stands in for the stamp of a history stanza that is only counted, which is formatted later but has the same length.
const COUNTED_STAMP: &str = "1970-01-01T00:00:00Z";
const _: () = assert!(COUNTED_STAMP.len() == STAMP_BYTES);

type Retained = Result<Option<Parsed<Element, GlobalChunkAllocator>>, DeliveryError>;

pub(super) struct Renderer;

#[derive(Clone)]
struct Env {
    room: Arc<str>,
}

fn trusted<A: ChunkAllocator>(text: &str, arena: &mut Arena<A>) -> Result<Jid, JidError> {
    let (bare, resource) = text
        .split_once('/')
        .map_or((text, None), |(bare, resource)| (bare, Some(resource)));
    let (local, domain) = bare
        .split_once('@')
        .map_or((None, bare), |(local, domain)| (Some(local), domain));
    Jid::from_trusted_parts_in(local, domain, resource, arena)
}

impl Env {
    fn room_jid<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Jid, JidError> {
        trusted(&self.room, arena)
    }

    fn occupant<A: ChunkAllocator>(
        &self,
        nick: &str,
        arena: &mut Arena<A>,
    ) -> Result<Jid, JidError> {
        let (local, domain) = self
            .room
            .split_once('@')
            .map_or((None, &*self.room), |(local, domain)| (Some(local), domain));
        Jid::from_trusted_parts_in(local, domain, Some(nick), arena)
    }

    fn outgoing<A: ChunkAllocator>(
        stanza: Stanza,
        arena: Arena<A>,
        recipient: &Arc<str>,
        visit: u64,
    ) -> Outgoing<A> {
        Outgoing {
            stanza: RoutedStanza::from_parts(stanza, arena),
            recipient: Arc::clone(recipient),
            visit,
        }
    }
}

pub(super) fn role_text(role: Role) -> &'static str {
    match role {
        Role::Moderator => "moderator",
        Role::Participant => "participant",
        Role::Visitor => "visitor",
    }
}

pub(super) fn affiliation_text(affiliation: Option<Affiliation>) -> &'static str {
    match affiliation {
        Some(Affiliation::Owner) => "owner",
        Some(Affiliation::Admin) => "admin",
        Some(Affiliation::Member) => "member",
        Some(Affiliation::Outcast) => "outcast",
        None => "none",
    }
}

/// The status codes of a removed occupant's unavailable presence, with 110 for the occupant itself.
fn removal_codes(removal: Removal, own: bool) -> &'static [&'static str] {
    match (removal, own) {
        (Removal::Kicked, true) => &["110", "307"],
        (Removal::Kicked, false) => &["307"],
        (Removal::Banned, true) => &["110", "301"],
        (Removal::Banned, false) => &["301"],
        (Removal::Unaffiliated, true) => &["110", "321"],
        (Removal::Unaffiliated, false) => &["321"],
        (Removal::MembersOnly, true) => &["110", "322"],
        (Removal::MembersOnly, false) => &["322"],
    }
}

struct Seen<'a> {
    affiliation: &'static str,
    role: &'static str,
    jid: Option<&'a str>,
    nick: Option<&'a str>,
    /// The nick of the moderator who made the change.
    actor: Option<&'a str>,
    reason: Option<&'a str>,
}

impl<'a> Seen<'a> {
    fn of(member: &'a Member, sees_jids: bool) -> Self {
        Self {
            affiliation: affiliation_text(member.affiliation),
            role: role_text(member.role),
            jid: sees_jids.then_some(&*member.real),
            nick: None,
            actor: None,
            reason: None,
        }
    }

    /// The row as a moderator's request left it.
    fn moderated(self, actor: Option<&'a str>, reason: Option<&'a str>) -> Self {
        Self {
            actor,
            reason,
            ..self
        }
    }

    /// The member's row after a nick change, which names the new nick and keeps the role.
    fn renamed(member: &'a Member, sees_jids: bool) -> Self {
        Self {
            nick: Some(&*member.nick),
            ..Self::of(member, sees_jids)
        }
    }

    fn left(member: &'a Member, sees_jids: bool) -> Self {
        Self {
            role: "none",
            ..Self::of(member, sees_jids)
        }
    }

    fn destroyed(member: &'a Member, sees_jids: bool) -> Self {
        Self {
            affiliation: "none",
            ..Self::left(member, sees_jids)
        }
    }
}

fn retained_lang<'a>(
    root: Option<&ElementRef<'a, Arena<GlobalChunkAllocator>>>,
) -> Option<&'a str> {
    root?
        .attribute("lang", XML_NAMESPACE)
        .ok()
        .flatten()
        .filter(|lang| !lang.is_empty())
}

/// The `<destroy/>` of a presence that tells an occupant the room is gone.
#[derive(Clone, Copy, Default)]
struct Destroy<'a> {
    alternate: Option<&'a str>,
    reason: Option<&'a str>,
}

fn reason_element<A: ChunkAllocator>(
    reason: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Option<Element>, BuildError> {
    reason
        .map(|reason| {
            Element::builder_in("reason", USER_NAMESPACE, arena)?
                .text(reason)?
                .build()
        })
        .transpose()
}

fn destroy_element<A: ChunkAllocator>(
    destroy: Destroy<'_>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let reason = reason_element(destroy.reason, arena)?;
    let mut element = Element::builder_in("destroy", USER_NAMESPACE, arena)?;
    if let Some(alternate) = destroy.alternate {
        element = element.attribute("jid", "", alternate)?;
    }
    if let Some(reason) = reason {
        element = element.child(reason)?;
    }
    element.build()
}

fn user_payload<A: ChunkAllocator>(
    seen: &Seen<'_>,
    destroy: Option<Destroy<'_>>,
    codes: &[&str],
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let actor = seen
        .actor
        .map(|nick| {
            Element::builder_in("actor", USER_NAMESPACE, arena)?
                .attribute("nick", "", nick)?
                .build()
        })
        .transpose()?;
    let reason = reason_element(seen.reason, arena)?;
    let mut item = Element::builder_in("item", USER_NAMESPACE, arena)?
        .attribute("affiliation", "", seen.affiliation)?
        .attribute("role", "", seen.role)?;
    if let Some(jid) = seen.jid {
        item = item.attribute("jid", "", jid)?;
    }
    if let Some(nick) = seen.nick {
        item = item.attribute("nick", "", nick)?;
    }
    for child in [actor, reason].into_iter().flatten() {
        item = item.child(child)?;
    }
    let item = item.build()?;
    let destroy = destroy
        .map(|destroy| destroy_element(destroy, arena))
        .transpose()?;
    let mut statuses = [None; 4];
    for (slot, code) in statuses.iter_mut().zip(codes) {
        *slot = Some(
            Element::builder_in("status", USER_NAMESPACE, arena)?
                .attribute("code", "", code)?
                .build()?,
        );
    }
    let mut payload = Element::builder_in("x", USER_NAMESPACE, arena)?.child(item)?;
    if let Some(destroy) = destroy {
        payload = payload.child(destroy)?;
    }
    for status in statuses.into_iter().flatten() {
        payload = payload.child(status)?;
    }
    payload.build()
}

struct PresenceSpec<'a, 'r> {
    unavailable: bool,
    lang: Option<&'a str>,
    retained: Option<&'a ElementRef<'r, Arena<GlobalChunkAllocator>>>,
    status: Option<&'a str>,
    seen: Seen<'a>,
    destroy: Option<Destroy<'a>>,
    codes: &'a [&'a str],
}

fn presence_stanza<A: ChunkAllocator>(
    from: Jid,
    to: Jid,
    spec: &PresenceSpec<'_, '_>,
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let mut children = Vec::with_capacity(4);
    if let Some(root) = spec.retained {
        for node in root.children()? {
            if let NodeRef::Element(child) = node? {
                children.push(child.clone_in(arena)?);
            }
        }
    }
    if let Some(text) = spec.status {
        children.push(
            Element::builder_in("status", CLIENT.as_str(), arena)?
                .text(text)?
                .build()?,
        );
    }
    children.push(user_payload(&spec.seen, spec.destroy, spec.codes, arena)?);
    let kind = if spec.unavailable {
        PresenceType::Unavailable
    } else {
        PresenceType::Available
    };
    let mut builder = Stanza::builder_in(StanzaType::Presence(kind), CLIENT, arena)
        .from(Some(from))?
        .to(Some(to))?
        .lang(spec.lang)?;
    for child in children {
        builder = builder.child(child)?;
    }
    builder.build()
}

/// The member's retained presence from its occupant JID. `retained` caches the parse for every recipient of one event.
fn available_presence<A: ChunkAllocator>(
    env: &Env,
    retained: &mut Option<Retained>,
    member: &Member,
    seen: Seen<'_>,
    codes: &[&str],
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let retained = retained
        .get_or_insert_with(|| presence::parse(&member.presence))
        .as_ref()
        .map_err(|_| DeliveryError)?;
    let root = retained
        .as_ref()
        .map(|parsed| parsed.value().resolve(parsed.arena()))
        .transpose()?;
    let from = env.occupant(&member.nick, arena)?;
    let spec = PresenceSpec {
        unavailable: false,
        lang: retained_lang(root.as_ref()),
        retained: root.as_ref(),
        status: None,
        seen,
        destroy: None,
        codes,
    };
    Ok(presence_stanza(from, to, &spec, arena)?)
}

/// The unavailable presence of an occupant that the room removed, with status 110 when `own`.
fn kicked_presence<A: ChunkAllocator>(
    env: &Env,
    kicked: &Removed,
    actor: Option<&str>,
    sees_jids: bool,
    own: bool,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let member = &kicked.occupant.member;
    let from = env.occupant(&member.nick, arena)?;
    let spec = PresenceSpec {
        unavailable: true,
        lang: None,
        retained: None,
        status: None,
        seen: Seen::left(member, sees_jids).moderated(actor, kicked.reason.as_deref()),
        destroy: None,
        codes: removal_codes(kicked.removal, own),
    };
    Ok(presence_stanza(from, to, &spec, arena)?)
}

/// The empty subject of a room that never had one, which carries no `<delay/>`.
fn unset_subject<A: ChunkAllocator>(
    from: Jid,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let subject = Element::builder_in("subject", CLIENT.as_str(), arena)?.build()?;
    Stanza::builder_in(StanzaType::Message(MessageType::Groupchat), CLIENT, arena)
        .from(Some(from))?
        .to(Some(to))?
        .child(subject)?
        .build()
}

/// The status codes of an occupant's own presence. `adapted` tells it that the room changed the nick it asked for.
fn own_codes(non_anonymous: bool, created: bool, adapted: bool) -> &'static [&'static str] {
    match (non_anonymous, created, adapted) {
        (false, false, false) => &["110"],
        (false, false, true) => &["110", "210"],
        (false, true, false) => &["110", "201"],
        (false, true, true) => &["110", "201", "210"],
        (true, false, false) => &["100", "110"],
        (true, false, true) => &["100", "110", "210"],
        (true, true, false) => &["100", "110", "201"],
        (true, true, true) => &["100", "110", "201", "210"],
    }
}

/// The status codes of a configuration notice, a change of JID visibility first.
fn notice_codes(changes: Changes) -> &'static [&'static str] {
    match (changes.whois, changes.other) {
        (Some(Whois::Anyone), false) => &["172"],
        (Some(Whois::Anyone), true) => &["172", "104"],
        (Some(Whois::Moderators), false) => &["173"],
        (Some(Whois::Moderators), true) => &["173", "104"],
        (None, _) => &["104"],
    }
}

/// A groupchat from the room with only `muc#user` status `codes` and no body.
fn notice<A: ChunkAllocator>(
    from: Jid,
    to: Jid,
    codes: &[&str],
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let mut statuses = [None; 2];
    for (slot, code) in statuses.iter_mut().zip(codes) {
        *slot = Some(
            Element::builder_in("status", USER_NAMESPACE, arena)?
                .attribute("code", "", code)?
                .build()?,
        );
    }
    let mut user = Element::builder_in("x", USER_NAMESPACE, arena)?;
    for status in statuses.into_iter().flatten() {
        user = user.child(status)?;
    }
    let user = user.build()?;
    Stanza::builder_in(StanzaType::Message(MessageType::Groupchat), CLIENT, arena)
        .from(Some(from))?
        .to(Some(to))?
        .child(user)?
        .build()
}

pub(super) fn stamp(time: SystemTime, into: &mut [u8; STAMP_BYTES]) -> Result<&str, DeliveryError> {
    let seconds = match time.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_secs()),
        Err(before) => i64::try_from(before.duration().as_secs()).map(|seconds| -seconds),
    }
    .map_err(|_| DeliveryError)?;
    let time = OffsetDateTime::from_unix_timestamp(seconds).map_err(|_| DeliveryError)?;
    let written = time
        .format_into(&mut into.as_mut_slice(), &Rfc3339)
        .map_err(|_| DeliveryError)?;
    std::str::from_utf8(&into[..written]).map_err(|_| DeliveryError)
}

/// A groupchat from `from` with the children of a retained `root` and its language, then one `<delay/>` from `room`.
fn stamped_copy<A: ChunkAllocator>(
    room: &str,
    from: Jid,
    to: Option<Jid>,
    id: Option<&str>,
    root: &ElementRef<'_, Arena<GlobalChunkAllocator>>,
    stamp: &str,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let mut children = Vec::new();
    for node in root.children()? {
        if let NodeRef::Element(child) = node? {
            children.push(child.clone_in(arena)?);
        }
    }
    let delay = Element::builder_in("delay", DELAY_NAMESPACE, arena)?
        .attribute("from", "", room)?
        .attribute("stamp", "", stamp)?
        .build()?;
    children.push(delay);
    let mut builder =
        Stanza::builder_in(StanzaType::Message(MessageType::Groupchat), CLIENT, arena)
            .from(Some(from))?
            .to(to)?
            .id(id)?
            .lang(retained_lang(Some(root)))?;
    for child in children {
        builder = builder.child(child)?;
    }
    Ok(builder.build()?)
}

/// The stored subject from the occupant JID that set it, with one `<delay/>` from the room at the time of the change.
fn stored_subject<A: ChunkAllocator>(
    env: &Env,
    subject: &Subject,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let parsed = retained::parse(&subject.xml, SUBJECT_CEILING)?.ok_or(DeliveryError)?;
    let root = parsed.value().resolve(parsed.arena())?;
    let mut stamped = [0; STAMP_BYTES];
    let stamp = stamp(subject.stamp, &mut stamped)?;
    let from = env.occupant(&subject.nick, arena)?;
    stamped_copy(&env.room, from, Some(to), None, &root, stamp, arena)
}

/// One history message: the kept children of `xml` from `from`, with one `<delay/>` from `room`.
fn history_message<A: ChunkAllocator>(
    room: &str,
    from: Jid,
    to: Option<Jid>,
    id: Option<&str>,
    xml: &str,
    stamp: &str,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let parsed = retained::parse(xml, HISTORY_CEILING)?.ok_or(DeliveryError)?;
    let root = parsed.value().resolve(parsed.arena())?;
    stamped_copy(room, from, to, id, &root, stamp, arena)
}

struct CharCount(usize);

impl fmt::Write for CharCount {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0 += value.chars().count();
        Ok(())
    }
}

/// The characters of the history message for `xml` as it is written from the bare `room` JID, without `to`.
/// A history entry adds the sender's nick and each recipient's `to` to this count.
pub(super) fn history_chars<A: ChunkAllocator>(
    room: &str,
    id: Option<&str>,
    xml: &str,
    arena: &mut Arena<A>,
) -> Result<usize, DeliveryError> {
    let from = trusted(room, arena)?;
    let stanza = history_message(room, from, None, id, xml, COUNTED_STAMP, arena)?;
    let mut chars = CharCount(0);
    stanza
        .resolve(arena)?
        .write_xml(&mut chars)
        .map_err(|_| DeliveryError)?;
    Ok(chars.0)
}

/// A copy of `stanza` in the client namespace without the top-level children at `claims`.
fn client_copy<'b, A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    claims: &[usize],
    arena: &'b mut Arena<A>,
) -> Result<StanzaBuilder<'b, A>, DeliveryError> {
    let view = stanza.resolve()?;
    let mut skip = Skip::new(claims);
    Ok(if view.namespace() == CLIENT {
        view.to_builder_in_filtered(arena, |_| Ok(skip.keeps_next()))?
    } else {
        view.rescope_in(CLIENT, arena)?
            .derive_in(arena)?
            .retain_children(|_| Ok(skip.keeps_next()))?
    })
}

fn reflect<A: ChunkAllocator>(
    message: &RoutedStanza<A>,
    claims: &[usize],
    from: Jid,
    to: Jid,
    marker: Option<Element>,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let mut builder = client_copy(message, claims, arena)?
        .from(Some(from))?
        .to(Some(to))?;
    if let Some(marker) = marker {
        builder = builder.child(marker)?;
    }
    Ok(builder.build()?)
}

/// The answer to a forwarded request as its requester gets it: from the target's occupant JID, with the requester's
/// `id`, and without the `by` of an error, which can name the target.
pub(super) fn relayed_answer<A: ChunkAllocator, R: ArenaRead>(
    answer: &StanzaRef<'_, R>,
    room: &str,
    service: &str,
    entry: &PendingIq,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let from = Jid::from_trusted_parts_in(Some(room), service, Some(&*entry.target_nick), arena)?;
    let to = trusted(&entry.requester, arena)?;
    let copy = answer.rescope_in(CLIENT, arena)?;
    let error = copy.resolve(arena)?.child("error", CLIENT.as_str())?;
    let error = match error.map(|error| error.handle()) {
        Some(error) => Some(
            error
                .derive_in(arena)?
                .remove_attribute("by", "")?
                .build()?,
        ),
        None => None,
    };
    let mut builder = copy.derive_in(arena)?;
    if let Some(error) = error {
        builder = builder
            .remove_children("error", CLIENT.as_str())?
            .child(error)?;
    }
    Ok(builder
        .id(entry.original_id.as_deref())?
        .from(Some(from))?
        .to(Some(to))?
        .build()?)
}

/// The stanza a refusal sends. `class` overrides the condition's usual error type.
pub(super) struct Refusal<'a> {
    pub(super) kind: RequestKind,
    pub(super) id: Option<&'a str>,
    pub(super) condition: StanzaErrorCondition,
    pub(super) class: Option<StanzaErrorClass>,
    /// The item that the error names.
    pub(super) item: Option<&'a RefusedItem>,
}

fn refused_item<A: ChunkAllocator>(
    item: &RefusedItem,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let item = match item {
        RefusedItem::Role(item) => Element::builder_in("item", ADMIN_NAMESPACE, arena)?
            .attribute("nick", "", &item.nick)?
            .attribute("role", "", item.role.map_or("none", role_text))?,
        RefusedItem::Affiliation(item) => Element::builder_in("item", ADMIN_NAMESPACE, arena)?
            .attribute("affiliation", "", affiliation_text(item.affiliation))?
            .attribute("jid", "", &item.jid)?,
    }
    .build()?;
    Element::builder_in("query", ADMIN_NAMESPACE, arena)?
        .child(item)?
        .build()
}

/// Builds an error from `addressed` to `to`, echoing the `muc` element of a join or the refused `muc#admin` item.
/// The error is built from a request-shaped message because only a request can become a reply.
pub(super) fn error_stanza<A: ChunkAllocator>(
    refusal: &Refusal<'_>,
    addressed: Jid,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let echo = match (refusal.kind, refusal.item) {
        (_, Some(item)) => Some(refused_item(item, arena)?),
        (RequestKind::Presence { echo_muc: true }, None) => {
            Some(Element::builder_in("x", NAMESPACE, arena)?.build()?)
        }
        _ => None,
    };
    let mut request = Stanza::builder_in(StanzaType::Message(MessageType::Normal), CLIENT, arena)
        .id(refusal.id)?
        .from(Some(to))?
        .to(Some(addressed))?;
    if let Some(echo) = echo {
        request = request.child(echo)?;
    }
    let request = request.build()?;
    let reply = match refusal.class {
        Some(class) => request.error_reply_with_class_in(
            arena,
            refusal.condition,
            class,
            None,
            refusal.condition.default_text(),
        )?,
        None => request.error_reply_in(arena, refusal.condition)?,
    };
    let stanza_type = match refusal.kind {
        RequestKind::Presence { .. } => StanzaType::Presence(PresenceType::Error),
        RequestKind::Iq => StanzaType::Iq(IqType::Error),
        RequestKind::Message => StanzaType::Message(MessageType::Error),
    };
    reply.stanza_type(stanza_type).build()
}

fn refusal_of(reply: &Reply) -> Option<(StanzaErrorCondition, Option<StanzaErrorClass>)> {
    Some(match reply {
        Reply::ItemNotFound => (StanzaErrorCondition::ItemNotFound, None),
        Reply::Conflict => (StanzaErrorCondition::Conflict, None),
        Reply::JidMalformed => (StanzaErrorCondition::JidMalformed, None),
        Reply::NotAcceptable => (StanzaErrorCondition::NotAcceptable, None),
        Reply::NotAuthorized => (StanzaErrorCondition::NotAuthorized, None),
        Reply::RegistrationRequired => (StanzaErrorCondition::RegistrationRequired, None),
        Reply::NotOccupant => (
            StanzaErrorCondition::NotAcceptable,
            Some(StanzaErrorClass::Cancel),
        ),
        Reply::Forbidden => (StanzaErrorCondition::Forbidden, None),
        Reply::NotAllowed => (StanzaErrorCondition::NotAllowed, None),
        Reply::BadRequest => (StanzaErrorCondition::BadRequest, None),
        Reply::RoomFull => (
            StanzaErrorCondition::ServiceUnavailable,
            Some(StanzaErrorClass::Wait),
        ),
        Reply::ResourceConstraint => (StanzaErrorCondition::ResourceConstraint, None),
        Reply::StorageFailed => (
            StanzaErrorCondition::InternalServerError,
            Some(StanzaErrorClass::Cancel),
        ),
        Reply::NotJoined
        | Reply::Done
        | Reply::Configuration { .. }
        | Reply::RoomInfo(_)
        | Reply::RoomItems
        | Reply::ReservedNick(_)
        | Reply::RegistrationForm
        | Reply::Registered(_)
        | Reply::RoleList(_)
        | Reply::AffiliationList { .. } => return None,
    })
}

fn reply_stanza<A: ChunkAllocator>(
    env: &Env,
    reply: &Reply,
    request: &Request,
    refused: Option<&RefusedItem>,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let addressed = match &request.nick {
        Some(nick) => env.occupant(nick, arena)?,
        None => env.room_jid(arena)?,
    };
    let to = trusted(&request.real, arena)?;
    if let Some((condition, class)) = refusal_of(reply) {
        let refusal = Refusal {
            kind: request.kind,
            id: request.id.as_deref(),
            condition,
            class,
            item: refused,
        };
        return Ok(error_stanza(&refusal, addressed, to, arena)?);
    }
    if *reply == Reply::NotJoined {
        let seen = Seen {
            affiliation: "none",
            role: "none",
            jid: None,
            nick: None,
            actor: None,
            reason: None,
        };
        let spec = PresenceSpec {
            unavailable: true,
            lang: None,
            retained: None,
            status: None,
            seen,
            destroy: None,
            codes: &["110", "307", "333"],
        };
        return Ok(presence_stanza(addressed, to, &spec, arena)?);
    }
    let payload = match reply {
        Reply::Configuration { config, limits } => {
            let local = env
                .room
                .split_once('@')
                .map_or(&*env.room, |(local, _)| local);
            let form = form::configuration_form(config, limits, local, arena)?;
            Some(
                Element::builder_in("query", OWNER_NAMESPACE, arena)?
                    .child(form)?
                    .build()?,
            )
        }
        Reply::RoomInfo(info) => Some(disco::room_info(info, arena)?),
        Reply::RoomItems => Some(disco::room_items(arena)?),
        Reply::ReservedNick(nick) => Some(disco::reserved_nick(nick.as_deref(), arena)?),
        Reply::RegistrationForm => Some(register::registration_form(arena)?),
        Reply::Registered(nick) => Some(register::registered(nick, arena)?),
        Reply::RoleList(page) => Some(role_list(page, arena)?),
        Reply::AffiliationList { affiliation, page } => {
            Some(affiliation_list(*affiliation, page, arena)?)
        }
        _ => None,
    };
    let mut result = Stanza::builder_in(StanzaType::Iq(IqType::Result), CLIENT, arena)
        .id(request.id.as_deref())?
        .from(Some(addressed))?
        .to(Some(to))?;
    if let Some(payload) = payload {
        result = result.child(payload)?;
    }
    Ok(result.build()?)
}

/// Each item shows the occupant's full JID, because only moderators and owners read role lists.
fn role_list<A: ChunkAllocator>(
    page: &ListPage<Member>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut children = Vec::with_capacity(page.items.len() + 1);
    for member in &page.items {
        children.push(
            Element::builder_in("item", ADMIN_NAMESPACE, arena)?
                .attribute("affiliation", "", affiliation_text(member.affiliation))?
                .attribute("jid", "", &member.real)?
                .attribute("nick", "", &member.nick)?
                .attribute("role", "", role_text(member.role))?
                .build()?,
        );
    }
    if let Some(set) = page.set {
        let shown = match (set.index, page.items.first(), page.items.last()) {
            (Some(index), Some(first), Some(last)) => Some(rsm::Page {
                first: &first.nick,
                index: Some(index),
                last: &last.nick,
            }),
            _ => None,
        };
        let set = rsm::Reply {
            page: shown,
            count: Some(set.count),
        };
        children.push(set.build_in(arena)?);
    }
    let mut query = Element::builder_in("query", ADMIN_NAMESPACE, arena)?;
    for child in children {
        query = query.child(child)?;
    }
    query.build()
}

/// Each item shows the bare address, the reserved nickname and, for a ban that kept one, its reason.
fn affiliation_list<A: ChunkAllocator>(
    affiliation: Affiliation,
    page: &ListPage<AffiliationEntry>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut children = Vec::with_capacity(page.items.len() + 1);
    for entry in &page.items {
        let reason = entry
            .reason
            .as_deref()
            .map(|reason| {
                Element::builder_in("reason", ADMIN_NAMESPACE, arena)?
                    .text(reason)?
                    .build()
            })
            .transpose()?;
        let mut item = Element::builder_in("item", ADMIN_NAMESPACE, arena)?
            .attribute("affiliation", "", affiliation_text(Some(affiliation)))?
            .attribute("jid", "", &entry.jid)?;
        if let Some(nick) = &entry.nick {
            item = item.attribute("nick", "", nick)?;
        }
        if let Some(reason) = reason {
            item = item.child(reason)?;
        }
        children.push(item.build()?);
    }
    if let Some(set) = page.set {
        let shown = match (set.index, page.items.first(), page.items.last()) {
            (Some(index), Some(first), Some(last)) => Some(rsm::Page {
                first: &first.jid,
                index: Some(index),
                last: &last.jid,
            }),
            _ => None,
        };
        let set = rsm::Reply {
            page: shown,
            count: Some(set.count),
        };
        children.push(set.build_in(arena)?);
    }
    let mut query = Element::builder_in("query", ADMIN_NAMESPACE, arena)?;
    for child in children {
        query = query.child(child)?;
    }
    query.build()
}

/// The answer to a request for a room that does not exist, built without a room actor.
pub(super) fn absent_reply<A: ChunkAllocator>(
    room: &Arc<str>,
    reply: Reply,
    request: &Request,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let env = Env {
        room: Arc::clone(room),
    };
    reply_stanza(&env, &reply, request, None, arena)
}

struct ReplySource<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    reply: Reply,
    request: Request,
    refused: Option<RefusedItem>,
    visit: u64,
    done: bool,
}

impl<A: ChunkAllocator> ReplySource<A> {
    fn emit(&self) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let refused = self.refused.as_ref();
        let stanza = reply_stanza(&self.env, &self.reply, &self.request, refused, &mut arena)?;
        Ok(Env::outgoing(stanza, arena, &self.request.real, self.visit))
    }
}

impl<A: ChunkAllocator> Source<A> for ReplySource<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        if std::mem::replace(&mut self.done, true) {
            return None;
        }
        Some(self.emit())
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

/// One private message, which carries exactly one empty `muc#user` element so the recipient's server keeps Carbons
/// copies from the recipient's other clients.
struct Private<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    from_nick: Arc<str>,
    to: Target,
    message: Payload<A>,
    done: bool,
}

impl<A: ChunkAllocator> Private<A> {
    fn emit(&self) -> Result<Outgoing<A>, DeliveryError> {
        let view = self.message.message.resolve()?;
        let claims = room_claims(&view, &self.env.room, || self.sender.arena())?;
        let mut arena = self.sender.arena()?;
        let from = self.env.occupant(&self.from_nick, &mut arena)?;
        let to = trusted(&self.to.real, &mut arena)?;
        let marker = Element::builder_in("x", USER_NAMESPACE, &mut arena)?.build()?;
        let stanza = reflect(
            &self.message.message,
            &claims,
            from,
            to,
            Some(marker),
            &mut arena,
        )?;
        Ok(Env::outgoing(stanza, arena, &self.to.real, self.to.visit))
    }
}

impl<A: ChunkAllocator> Source<A> for Private<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        if std::mem::replace(&mut self.done, true) {
            return None;
        }
        Some(self.emit())
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

/// One forwarded request, from the requester's occupant JID with the room's own `id`.
struct Forwarded<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    from_nick: Arc<str>,
    to: Target,
    bare: bool,
    id: ForwardId,
    request: Payload<A>,
    done: bool,
}

impl<A: ChunkAllocator> Forwarded<A> {
    fn emit(&self) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let from = self.env.occupant(&self.from_nick, &mut arena)?;
        let real = &*self.to.real;
        let to = trusted(if self.bare { bare_jid(real) } else { real }, &mut arena)?;
        let mut written = [0; FORWARD_ID_CHARS];
        let id = self.id.write(&mut written).map_err(|_| DeliveryError)?;
        let stanza = client_copy(&self.request.message, &[], &mut arena)?
            .id(Some(id))?
            .from(Some(from))?
            .to(Some(to))?
            .build()?;
        Ok(Env::outgoing(stanza, arena, &self.to.real, self.to.visit))
    }
}

impl<A: ChunkAllocator> Source<A> for Forwarded<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        if std::mem::replace(&mut self.done, true) {
            return None;
        }
        Some(self.emit())
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

/// One error per lapsed request, from the target's occupant JID with the requester's `id`.
struct Lapses<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    condition: StanzaErrorCondition,
    entries: std::vec::IntoIter<PendingIq>,
}

impl<A: ChunkAllocator> Lapses<A> {
    fn emit(&self, entry: &PendingIq) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let addressed = self.env.occupant(&entry.target_nick, &mut arena)?;
        let to = trusted(&entry.requester, &mut arena)?;
        let refusal = Refusal {
            kind: RequestKind::Iq,
            id: entry.original_id.as_deref(),
            condition: self.condition,
            class: None,
            item: None,
        };
        let stanza = error_stanza(&refusal, addressed, to, &mut arena)?;
        Ok(Env::outgoing(
            stanza,
            arena,
            &entry.requester,
            entry.requester_visit,
        ))
    }
}

impl<A: ChunkAllocator> Source<A> for Lapses<A> {
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        let entry = self
            .entries
            .find(|entry| !gone.contains(&entry.requester_visit))?;
        Some(self.emit(&entry))
    }
}

enum ApprovalForm {
    /// Gives voice to the visitor `nick`, whose real JID is `real`.
    Voice { nick: Arc<str>, real: Arc<str> },
    /// Makes `requester`, a bare JID, a member with the nickname `nick`.
    Registration { nick: Arc<str>, requester: Arc<str> },
}

impl ApprovalForm {
    fn build<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Element, DeliveryError> {
        match self {
            Self::Voice { nick, real } => voice::approval_form(nick, real, arena),
            Self::Registration { nick, requester } => {
                register::approval_form(nick, requester, arena)
            }
        }
    }
}

/// An approval form, from the room to each occupant who can answer it in turn.
struct Approval<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    form: ApprovalForm,
    approvers: std::vec::IntoIter<Target>,
}

impl<A: ChunkAllocator> Approval<A> {
    fn emit(&self, approver: &Target) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let from = self.env.room_jid(&mut arena)?;
        let to = trusted(&approver.real, &mut arena)?;
        let form = self.form.build(&mut arena)?;
        let stanza =
            Stanza::builder_in(StanzaType::Message(MessageType::Normal), CLIENT, &mut arena)
                .from(Some(from))?
                .to(Some(to))?
                .child(form)?
                .build()?;
        Ok(Env::outgoing(stanza, arena, &approver.real, approver.visit))
    }
}

impl<A: ChunkAllocator> Source<A> for Approval<A> {
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        let approver = self
            .approvers
            .find(|approver| !gone.contains(&approver.visit))?;
        Some(self.emit(&approver))
    }
}

/// The `muc#user` payload of one invitation from `inviter`, with the room password when given.
fn invitation<A: ChunkAllocator>(
    inviter: &str,
    invite: &Invitation,
    password: Option<&RoomSecret>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let reason = reason_element(invite.reason.as_deref(), arena)?;
    let continues = match &invite.continues {
        Some(thread) => {
            let mut element = Element::builder_in("continue", USER_NAMESPACE, arena)?;
            if let Some(thread) = thread {
                element = element.attribute("thread", "", thread)?;
            }
            Some(element.build()?)
        }
        None => None,
    };
    let mut element =
        Element::builder_in("invite", USER_NAMESPACE, arena)?.attribute("from", "", inviter)?;
    for child in [reason, continues].into_iter().flatten() {
        element = element.child(child)?;
    }
    let invite = element.build()?;
    let password = match password {
        Some(password) => {
            arena.wipe_on_release();
            Some(
                Element::builder_in("password", USER_NAMESPACE, arena)?
                    .text(password.as_str())?
                    .build()?,
            )
        }
        None => None,
    };
    let mut payload = Element::builder_in("x", USER_NAMESPACE, arena)?.child(invite)?;
    if let Some(password) = password {
        payload = payload.child(password)?;
    }
    payload.build()
}

/// One invitation to each invitee's bare JID in turn, from the room. A failed send concerns no visit.
struct Invites<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    /// The ID of an invitation request. None when the inviter changed the member list, because the result has that ID.
    id: Option<Box<str>>,
    inviter: Arc<str>,
    invites: std::vec::IntoIter<Invitation>,
    password: Option<RoomSecret>,
}

impl<A: ChunkAllocator> Invites<A> {
    fn emit(&self, invite: &Invitation) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let from = self.env.room_jid(&mut arena)?;
        let to = trusted(&invite.to, &mut arena)?;
        let payload = invitation(&self.inviter, invite, self.password.as_ref(), &mut arena)?;
        let stanza =
            Stanza::builder_in(StanzaType::Message(MessageType::Normal), CLIENT, &mut arena)
                .id(self.id.as_deref())?
                .from(Some(from))?
                .to(Some(to))?
                .child(payload)?
                .build()?;
        Ok(Env::outgoing(stanza, arena, &invite.to, NO_VISIT))
    }
}

impl<A: ChunkAllocator> Source<A> for Invites<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        let invite = self.invites.next()?;
        Some(self.emit(&invite))
    }
}

/// A decline, from the room to the inviter's bare JID with the decline's `id`.
struct Declined<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    id: Option<Box<str>>,
    invitee: Arc<str>,
    inviter: Arc<str>,
    reason: Option<Arc<str>>,
    done: bool,
}

impl<A: ChunkAllocator> Declined<A> {
    fn emit(&self) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let from = self.env.room_jid(&mut arena)?;
        let to = trusted(&self.inviter, &mut arena)?;
        let reason = reason_element(self.reason.as_deref(), &mut arena)?;
        let mut decline = Element::builder_in("decline", USER_NAMESPACE, &mut arena)?.attribute(
            "from",
            "",
            &self.invitee,
        )?;
        if let Some(reason) = reason {
            decline = decline.child(reason)?;
        }
        let decline = decline.build()?;
        let payload = Element::builder_in("x", USER_NAMESPACE, &mut arena)?
            .child(decline)?
            .build()?;
        let stanza =
            Stanza::builder_in(StanzaType::Message(MessageType::Normal), CLIENT, &mut arena)
                .id(self.id.as_deref())?
                .from(Some(from))?
                .to(Some(to))?
                .child(payload)?
                .build()?;
        Ok(Env::outgoing(stanza, arena, &self.inviter, NO_VISIT))
    }
}

impl<A: ChunkAllocator> Source<A> for Declined<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        if std::mem::replace(&mut self.done, true) {
            return None;
        }
        Some(self.emit())
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

/// Each removed occupant's own unavailable presence, with status 110 and the code of its removal.
struct Kicked<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    kicked: std::vec::IntoIter<Removed>,
    actor: Option<Arc<str>>,
    whois: Whois,
}

impl<A: ChunkAllocator> Kicked<A> {
    fn emit(&self, kicked: &Removed) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let occupant = &kicked.occupant;
        let to = trusted(&occupant.member.real, &mut arena)?;
        let sees_jids = self.whois.reveals_to(occupant.member.role);
        let actor = self.actor.as_deref();
        let stanza = kicked_presence(&self.env, kicked, actor, sees_jids, true, to, &mut arena)?;
        Ok(Env::outgoing(
            stanza,
            arena,
            &occupant.member.real,
            occupant.visit,
        ))
    }
}

impl<A: ChunkAllocator> Source<A> for Kicked<A> {
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        let kicked = self
            .kicked
            .find(|kicked| !gone.contains(&kicked.occupant.visit))?;
        Some(self.emit(&kicked))
    }
}

enum Stage {
    Others,
    OwnPresence,
    History,
    Subject,
    Done,
}

enum Part<'a> {
    Other(&'a Member),
    Own,
    History(&'a HistoryEntry),
    Subject,
}

/// The joiner's view of the room: every other member, itself, the history and the subject.
struct Welcome<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    joiner: Occupant,
    created: bool,
    adapted: bool,
    whois: Whois,
    members: Arc<Vec<Member>>,
    history: Vec<Arc<HistoryEntry>>,
    subject: Option<Arc<Subject>>,
    cursor: usize,
    stage: Stage,
}

impl<A: ChunkAllocator> Welcome<A> {
    fn presence_of(
        &self,
        member: &Member,
        own: bool,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, DeliveryError> {
        let sees_jids = self.whois.reveals_to(self.joiner.member.role);
        let to = trusted(&self.joiner.member.real, arena)?;
        let codes = if own {
            own_codes(self.whois == Whois::Anyone, self.created, self.adapted)
        } else {
            &[]
        };
        let seen = Seen::of(member, sees_jids);
        available_presence(&self.env, &mut None, member, seen, codes, to, arena)
    }

    fn emit(&self, part: Part<'_>) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let stanza = match part {
            Part::Other(member) => self.presence_of(member, false, &mut arena)?,
            Part::Own => self.presence_of(&self.joiner.member, true, &mut arena)?,
            Part::History(entry) => self.history_of(entry, &mut arena)?,
            Part::Subject => self.subject(&mut arena)?,
        };
        let joiner = &self.joiner;
        Ok(Env::outgoing(
            stanza,
            arena,
            &joiner.member.real,
            joiner.visit,
        ))
    }

    fn history_of(
        &self,
        entry: &HistoryEntry,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, DeliveryError> {
        let mut stamped = [0; STAMP_BYTES];
        let stamp = stamp(entry.stamp, &mut stamped)?;
        let from = self.env.occupant(&entry.nick, arena)?;
        let to = trusted(&self.joiner.member.real, arena)?;
        let id = entry.id.as_deref();
        history_message(&self.env.room, from, Some(to), id, &entry.xml, stamp, arena)
    }

    fn subject(&self, arena: &mut Arena<A>) -> Result<Stanza, DeliveryError> {
        let to = trusted(&self.joiner.member.real, arena)?;
        match &self.subject {
            Some(subject) => stored_subject(&self.env, subject, to, arena),
            None => {
                let from = self.env.room_jid(arena)?;
                Ok(unset_subject(from, to, arena)?)
            }
        }
    }
}

impl<A: ChunkAllocator> Source<A> for Welcome<A> {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        loop {
            let index = self.cursor;
            match self.stage {
                Stage::Others => {
                    let Some(member) = self.members.get(index) else {
                        self.stage = Stage::OwnPresence;
                        continue;
                    };
                    self.cursor += 1;
                    if member.real != self.joiner.member.real {
                        return Some(self.emit(Part::Other(&self.members[index])));
                    }
                }
                Stage::OwnPresence => {
                    self.stage = Stage::History;
                    self.cursor = 0;
                    return Some(self.emit(Part::Own));
                }
                Stage::History => {
                    if index == self.history.len() {
                        self.stage = Stage::Subject;
                        continue;
                    }
                    self.cursor += 1;
                    return Some(self.emit(Part::History(&self.history[index])));
                }
                Stage::Subject => {
                    self.stage = Stage::Done;
                    return Some(self.emit(Part::Subject));
                }
                Stage::Done => return None,
            }
        }
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

enum Cast<A: ChunkAllocator> {
    /// The occupant's current presence. `echo` sends the occupant its own copy, with status 110.
    Presence {
        occupant: Occupant,
        echo: bool,
        adapted: bool,
    },
    /// The unavailable presence of nick `old` to every target, then the new presence to every target.
    Renamed {
        old: Arc<str>,
        occupant: Occupant,
        adapted: bool,
    },
    Departed {
        leaver: Occupant,
        status: Option<Arc<str>>,
        lang: Option<Arc<str>>,
        destroyed: bool,
        failed: bool,
        whois: Whois,
    },
    Destroyed {
        members: Arc<Vec<Member>>,
        alternate: Option<Box<str>>,
        reason: Option<Box<str>>,
    },
    Closed {
        members: Arc<Vec<Member>>,
    },
    Message {
        nick: Arc<str>,
        message: Arc<Payload<A>>,
    },
    /// The notice of a configuration change.
    Configured(Changes),
    /// A removed occupant's unavailable presence with the code of its removal.
    Kicked {
        kicked: Removed,
        actor: Option<Arc<str>>,
    },
    /// The presence of an occupant with the role a request gave it, with status 110 to the occupant itself.
    Regraded {
        regraded: Regrade,
        actor: Option<Arc<str>>,
    },
}

/// The row of `target` in `members`, looked up from `next` first because the targets usually follow the rows in order.
fn own_row<'m>(
    next: &mut usize,
    members: &'m [Member],
    target: &Target,
) -> Result<&'m Member, DeliveryError> {
    let position = members
        .iter()
        .skip(*next)
        .position(|member| member.real == target.real)
        .map(|offset| *next + offset)
        .or_else(|| members.iter().position(|member| member.real == target.real))
        .ok_or(DeliveryError)?;
    *next = position + 1;
    Ok(&members[position])
}

/// One stanza per target, built from the event's own membership.
struct Broadcast<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    cast: Cast<A>,
    targets: Targets,
    cursor: usize,
    /// A rename walks the targets again to send the new presence once every unavailable one is out.
    second: bool,
    member: usize,
    leaver_pending: bool,
    retained: Option<Retained>,
    claims: Option<Result<Vec<usize>, DeliveryError>>,
}

impl<A: ChunkAllocator> Broadcast<A> {
    fn skips(&self, target: &Target) -> bool {
        matches!(&self.cast, Cast::Presence { occupant, echo: false, .. } if occupant.visit == target.visit)
    }

    fn leaver_stanza(&self, arena: &mut Arena<A>) -> Result<(Stanza, &Occupant), DeliveryError> {
        let Cast::Departed {
            leaver,
            status,
            lang,
            destroyed,
            failed,
            whois,
        } = &self.cast
        else {
            return Err(DeliveryError);
        };
        let sees_jids = whois.reveals_to(leaver.member.role);
        let from = self.env.occupant(&leaver.member.nick, arena)?;
        let to = trusted(&leaver.member.real, arena)?;
        let codes: &[&str] = if *failed { &["110", "333"] } else { &["110"] };
        let spec = if *destroyed {
            PresenceSpec {
                unavailable: true,
                lang: None,
                retained: None,
                status: None,
                seen: Seen::destroyed(&leaver.member, sees_jids),
                destroy: Some(Destroy::default()),
                codes,
            }
        } else {
            PresenceSpec {
                unavailable: true,
                lang: lang.as_deref(),
                retained: None,
                status: status.as_deref(),
                seen: Seen::left(&leaver.member, sees_jids),
                destroy: None,
                codes,
            }
        };
        Ok((presence_stanza(from, to, &spec, arena)?, leaver))
    }

    fn emit_leaver(&self) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let (stanza, leaver) = self.leaver_stanza(&mut arena)?;
        Ok(Env::outgoing(
            stanza,
            arena,
            &leaver.member.real,
            leaver.visit,
        ))
    }

    fn emit(&mut self, target: &Target) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let stanza = self.build(target, &mut arena)?;
        Ok(Env::outgoing(stanza, arena, &target.real, target.visit))
    }

    fn build(&mut self, target: &Target, arena: &mut Arena<A>) -> Result<Stanza, DeliveryError> {
        let to = trusted(&target.real, arena)?;
        match &self.cast {
            Cast::Renamed { old, occupant, .. } if !self.second => {
                let from = self.env.occupant(old, arena)?;
                let codes: &[&str] = if occupant.visit == target.visit {
                    &["303", "110"]
                } else {
                    &["303"]
                };
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: None,
                    retained: None,
                    status: None,
                    seen: Seen::renamed(&occupant.member, target.sees_jids),
                    destroy: None,
                    codes,
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Presence {
                occupant, adapted, ..
            }
            | Cast::Renamed {
                occupant, adapted, ..
            } => {
                let member = &occupant.member;
                let codes = if occupant.visit == target.visit {
                    own_codes(false, false, *adapted)
                } else {
                    &[]
                };
                let seen = Seen::of(member, target.sees_jids);
                available_presence(
                    &self.env,
                    &mut self.retained,
                    member,
                    seen,
                    codes,
                    to,
                    arena,
                )
            }
            Cast::Departed {
                leaver,
                status,
                lang,
                failed,
                ..
            } => {
                let from = self.env.occupant(&leaver.member.nick, arena)?;
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: lang.as_deref(),
                    retained: None,
                    status: status.as_deref(),
                    seen: Seen::left(&leaver.member, target.sees_jids),
                    destroy: None,
                    codes: if *failed { &["333"] } else { &[] },
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Destroyed {
                members,
                alternate,
                reason,
            } => {
                let member = own_row(&mut self.member, members, target)?;
                let from = self.env.occupant(&member.nick, arena)?;
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: None,
                    retained: None,
                    status: None,
                    seen: Seen::destroyed(member, target.sees_jids),
                    destroy: Some(Destroy {
                        alternate: alternate.as_deref(),
                        reason: reason.as_deref(),
                    }),
                    codes: &["110"],
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Closed { members } => {
                let member = own_row(&mut self.member, members, target)?;
                let from = self.env.occupant(&member.nick, arena)?;
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: None,
                    retained: None,
                    status: None,
                    seen: Seen::left(member, target.sees_jids),
                    destroy: None,
                    codes: &["110", "332"],
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Message { nick, message } => {
                let claims = self
                    .claims
                    .get_or_insert_with(|| {
                        let view = message.message.resolve()?;
                        room_claims(&view, &self.env.room, || self.sender.arena())
                    })
                    .as_deref()
                    .map_err(|_| DeliveryError)?;
                let from = self.env.occupant(nick, arena)?;
                reflect(&message.message, claims, from, to, None, arena)
            }
            Cast::Configured(changes) => {
                let from = self.env.room_jid(arena)?;
                Ok(notice(from, to, notice_codes(*changes), arena)?)
            }
            Cast::Kicked { kicked, actor } => kicked_presence(
                &self.env,
                kicked,
                actor.as_deref(),
                target.sees_jids,
                false,
                to,
                arena,
            ),
            Cast::Regraded { regraded, actor } => {
                let occupant = &regraded.occupant;
                let codes: &[&str] = if occupant.visit == target.visit {
                    &["110"]
                } else {
                    &[]
                };
                let seen = Seen::of(&occupant.member, target.sees_jids)
                    .moderated(actor.as_deref(), regraded.reason.as_deref());
                available_presence(
                    &self.env,
                    &mut self.retained,
                    &occupant.member,
                    seen,
                    codes,
                    to,
                    arena,
                )
            }
        }
    }
}

impl<A: ChunkAllocator> Source<A> for Broadcast<A> {
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        if std::mem::take(&mut self.leaver_pending) {
            return Some(self.emit_leaver());
        }
        let targets = Arc::clone(&self.targets);
        let target = loop {
            let Some(target) = targets.get(self.cursor) else {
                if self.second || !matches!(self.cast, Cast::Renamed { .. }) {
                    return None;
                }
                self.second = true;
                self.cursor = 0;
                continue;
            };
            self.cursor += 1;
            if !gone.contains(&target.visit) && !self.skips(target) {
                break target;
            }
        };
        Some(self.emit(target))
    }
}

impl<A: ChunkAllocator> Render<A> for Renderer {
    fn sources(
        &self,
        room: &Arc<str>,
        sender: &Arc<dyn ServiceSender<A>>,
        output: Output<A>,
        into: &mut Vec<Box<dyn Source<A>>>,
    ) {
        let env = Env {
            room: Arc::clone(room),
        };
        let Output {
            mut reply,
            mut refused,
            mut request,
            visit,
            event,
            invited,
            lapsed,
        } = output;
        let asked = request.as_ref().and_then(|request| request.nick.clone());
        let is_adapted = |occupant: &Occupant| {
            asked
                .as_ref()
                .is_some_and(|asked| *asked != occupant.member.nick)
        };
        let welcome =
            |joiner: Occupant, created, whois, members, history, subject| -> Box<dyn Source<A>> {
                Box::new(Welcome {
                    adapted: is_adapted(&joiner),
                    env: env.clone(),
                    sender: Arc::clone(sender),
                    joiner,
                    created,
                    whois,
                    members,
                    history,
                    subject,
                    cursor: 0,
                    stage: Stage::Others,
                })
            };
        let broadcast = |cast, targets, leaver_pending| -> Box<dyn Source<A>> {
            Box::new(Broadcast {
                env: env.clone(),
                sender: Arc::clone(sender),
                cast,
                targets,
                cursor: 0,
                second: false,
                member: 0,
                leaver_pending,
                retained: None,
                claims: None,
            })
        };
        let reply_source = |reply, request, refused| -> Box<dyn Source<A>> {
            Box::new(ReplySource {
                env: env.clone(),
                sender: Arc::clone(sender),
                reply,
                request,
                refused,
                visit: visit.unwrap_or(NO_VISIT),
                done: false,
            })
        };
        let approval = |form, approvers: Vec<Target>| -> Box<dyn Source<A>> {
            Box::new(Approval {
                env: env.clone(),
                sender: Arc::clone(sender),
                form,
                approvers: approvers.into_iter(),
            })
        };
        let mut renamed_welcome = None;
        let mut removals = None;
        let mut regrades = Vec::new();
        let mut notice = None;
        let cast = match event {
            None => None,
            Some(Event::Joined {
                joiner,
                created,
                members,
                history,
                subject,
                targets,
                whois,
            }) => {
                into.push(welcome(
                    joiner.clone(),
                    created,
                    whois,
                    members,
                    history,
                    subject,
                ));
                let cast = Cast::Presence {
                    occupant: joiner,
                    echo: false,
                    adapted: false,
                };
                Some((cast, targets, false))
            }
            Some(Event::Resynced {
                joiner,
                members,
                history,
                subject,
                update,
                whois,
            }) => {
                into.push(welcome(
                    joiner.clone(),
                    false,
                    whois,
                    members,
                    history,
                    subject,
                ));
                update.map(|targets| {
                    let cast = Cast::Presence {
                        occupant: joiner,
                        echo: false,
                        adapted: false,
                    };
                    (cast, targets, false)
                })
            }
            Some(Event::Updated { occupant, targets }) => {
                let cast = Cast::Presence {
                    adapted: is_adapted(&occupant),
                    occupant,
                    echo: true,
                };
                Some((cast, targets, false))
            }
            Some(Event::Renamed {
                old,
                occupant,
                targets,
                welcome: members,
                history,
                subject,
                whois,
            }) => {
                renamed_welcome = members.map(|members| {
                    welcome(occupant.clone(), false, whois, members, history, subject)
                });
                let cast = Cast::Renamed {
                    old,
                    adapted: is_adapted(&occupant),
                    occupant,
                };
                Some((cast, targets, false))
            }
            Some(Event::Departed {
                leaver,
                status,
                notify_leaver,
                destroyed,
                failed,
                targets,
                whois,
            }) => {
                let lang: Option<Arc<str>> = status
                    .as_ref()
                    .and(request.as_ref())
                    .and_then(|request| request.lang.as_deref())
                    .map(Arc::from);
                let cast = Cast::Departed {
                    leaver,
                    status,
                    lang,
                    destroyed,
                    failed,
                    whois,
                };
                Some((cast, targets, notify_leaver))
            }
            Some(Event::Destroyed {
                members,
                targets,
                alternate,
                reason,
            }) => {
                let cast = Cast::Destroyed {
                    members,
                    alternate,
                    reason,
                };
                Some((cast, targets, false))
            }
            Some(Event::Closed { members, targets }) => {
                Some((Cast::Closed { members }, targets, false))
            }
            Some(Event::Configured {
                changes,
                removed,
                targets,
                whois,
            }) => {
                removals = Some((removed, None, whois, Arc::clone(&targets)));
                notice = Some((changes, targets));
                None
            }
            Some(Event::Moderated {
                kicked,
                regraded,
                actor,
                targets,
                whois,
            }) => {
                removals = Some((kicked, actor, whois, targets));
                regrades = regraded;
                None
            }
            Some(Event::Message {
                nick,
                message,
                targets,
            }) => Some((Cast::Message { nick, message }, targets, false)),
            Some(Event::Private {
                from_nick,
                to,
                message,
            }) => {
                into.push(Box::new(Private {
                    env: env.clone(),
                    sender: Arc::clone(sender),
                    from_nick,
                    to,
                    message,
                    done: false,
                }));
                None
            }
            Some(Event::Forward {
                from_nick,
                to,
                bare,
                id,
                request,
            }) => {
                into.push(Box::new(Forwarded {
                    env: env.clone(),
                    sender: Arc::clone(sender),
                    from_nick,
                    to,
                    bare,
                    id,
                    request,
                    done: false,
                }));
                None
            }
            Some(Event::VoiceAsked {
                nick,
                real,
                moderators,
            }) => {
                into.push(approval(ApprovalForm::Voice { nick, real }, moderators));
                None
            }
            Some(Event::RegistrationAsked {
                nick,
                requester,
                approvers,
            }) => {
                into.push(approval(
                    ApprovalForm::Registration { nick, requester },
                    approvers,
                ));
                None
            }
            Some(Event::Declined {
                invitee,
                inviter,
                reason,
            }) => {
                into.push(Box::new(Declined {
                    env: env.clone(),
                    sender: Arc::clone(sender),
                    id: request.as_mut().and_then(|request| request.id.take()),
                    invitee,
                    inviter,
                    reason,
                    done: false,
                }));
                None
            }
        };
        if let Some((kicked, actor, whois, targets)) = removals {
            if !kicked.is_empty() {
                into.push(Box::new(Kicked {
                    env: env.clone(),
                    sender: Arc::clone(sender),
                    kicked: kicked.clone().into_iter(),
                    actor: actor.clone(),
                    whois,
                }));
            }
            if let (Some(reply), Some(request)) = (reply.take(), request.take()) {
                into.push(reply_source(reply, request, refused.take()));
            }
            if !targets.is_empty() {
                let kicked = kicked.into_iter().map(|kicked| Cast::Kicked {
                    kicked,
                    actor: actor.clone(),
                });
                let regraded = regrades.into_iter().map(|regraded| Cast::Regraded {
                    regraded,
                    actor: actor.clone(),
                });
                for cast in kicked.chain(regraded) {
                    into.push(broadcast(cast, Arc::clone(&targets), false));
                }
            }
        }
        if let Some((cast, targets, leaver_pending)) = cast
            && (!targets.is_empty() || leaver_pending)
        {
            into.push(broadcast(cast, targets, leaver_pending));
        }
        into.extend(renamed_welcome);
        if let Some(Lapsed { cause, entries }) = lapsed {
            let condition = match cause {
                Lapse::Expired => StanzaErrorCondition::RemoteServerTimeout,
                Lapse::Withdrawn => StanzaErrorCondition::ItemNotFound,
            };
            into.push(Box::new(Lapses {
                env: env.clone(),
                sender: Arc::clone(sender),
                condition,
                entries: entries.into_iter(),
            }));
        }
        if let Some(reply) = reply
            && let Some(request) = request.take()
        {
            into.push(reply_source(reply, request, refused));
        }
        if let Some((changes, targets)) = notice.filter(|(_, targets)| !targets.is_empty()) {
            into.push(broadcast(Cast::Configured(changes), targets, false));
        }
        if let Some(Invited {
            inviter,
            invites,
            password,
        }) = invited
        {
            into.push(Box::new(Invites {
                env: env.clone(),
                sender: Arc::clone(sender),
                id: request.and_then(|request| request.id),
                inviter,
                invites: invites.into_iter(),
                password,
            }));
        }
    }
}

#[cfg(test)]
mod tests;
