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
    Stanza, StanzaBuilder, StanzaError, StanzaErrorClass, StanzaErrorCondition, StanzaErrorText,
    StanzaNamespace, StanzaRef, StanzaType, XML_NAMESPACE,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::invite::Invitation;
use super::message::{DELAY_NAMESPACE, HISTORY_CEILING, SUBJECT_CEILING, Skip, room_claims};
use super::room::{
    Affiliation, AffiliationEntry, Changes, Event, FORWARD_ID_CHARS, ForwardId, HistoryEntry,
    Invited, Lapse, Lapsed, ListPage, Member, NO_VISIT, Occupant, Outgoing, Output, Payload,
    PendingIq, Publicised, RefusedItem, Regrade, Removal, Removed, Render, Reply, Request,
    RequestKind, Role, RoomSecret, Source, Subject, Target, Targets, Whois, bare_jid,
};
use super::{
    ADMIN_NAMESPACE, NAMESPACE, NOT_JOINED_STATUSES, OWNER_NAMESPACE, USER_NAMESPACE, disco, form,
    presence, register, retained, voice,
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
    presence_builder(from, to, spec, arena)?.build()
}

fn presence_builder<'a, A: ChunkAllocator>(
    from: Jid,
    to: Jid,
    spec: &PresenceSpec<'_, '_>,
    arena: &'a mut Arena<A>,
) -> Result<StanzaBuilder<'a, A>, BuildError> {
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
    Ok(builder)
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

/// The stanza a refusal sends.
pub(super) struct Refusal<'a> {
    pub(super) kind: RequestKind,
    pub(super) id: Option<&'a str>,
    pub(super) error: StanzaError,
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
    let reply = request.error_reply_in(arena, refusal.error)?;
    let stanza_type = match refusal.kind {
        RequestKind::Presence { .. } => StanzaType::Presence(PresenceType::Error),
        RequestKind::Iq => StanzaType::Iq(IqType::Error),
        RequestKind::Message => StanzaType::Message(MessageType::Error),
    };
    reply.stanza_type(stanza_type).build()
}

fn refusal_of(reply: &Reply) -> Option<StanzaError> {
    Some(match reply {
        Reply::ItemNotFound => StanzaErrorCondition::ItemNotFound.into(),
        Reply::Conflict => StanzaErrorCondition::Conflict.into(),
        Reply::JidMalformed => StanzaErrorCondition::JidMalformed.into(),
        Reply::NotAcceptable => StanzaErrorCondition::NotAcceptable.into(),
        Reply::NotAuthorized => StanzaErrorCondition::NotAuthorized.into(),
        Reply::MembersOnly => StanzaError {
            text: StanzaErrorText::Static("Only members can enter this room."),
            ..StanzaErrorCondition::RegistrationRequired.into()
        },
        Reply::RegistrationRequired => StanzaErrorCondition::RegistrationRequired.into(),
        Reply::NotOccupant => StanzaError {
            class: StanzaErrorClass::Cancel,
            ..StanzaErrorCondition::NotAcceptable.into()
        },
        Reply::Forbidden => StanzaErrorCondition::Forbidden.into(),
        Reply::NotAllowed => StanzaErrorCondition::NotAllowed.into(),
        Reply::BadRequest => StanzaErrorCondition::BadRequest.into(),
        Reply::RoomFull => StanzaError {
            class: StanzaErrorClass::Wait,
            text: StanzaErrorText::Static("The room is full. Try again later."),
            ..StanzaErrorCondition::ServiceUnavailable.into()
        },
        Reply::ResourceConstraint => StanzaErrorCondition::ResourceConstraint.into(),
        Reply::StorageFailed => StanzaError {
            class: StanzaErrorClass::Cancel,
            ..StanzaErrorCondition::InternalServerError.into()
        },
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
    if let Some(error) = refusal_of(reply) {
        let refusal = Refusal {
            kind: request.kind,
            id: request.id.as_deref(),
            error,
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
            codes: &NOT_JOINED_STATUSES,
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

/// One stanza for one recipient. It keeps `build` until the source is dropped after the send, so a payload that `build`
/// captured stays charged while its stanza is sent. `build` must capture the whole payload, not only its stanza.
struct Once<F> {
    build: F,
    done: bool,
}

fn once<A: ChunkAllocator>(
    build: impl Fn() -> Result<Outgoing<A>, DeliveryError> + 'static,
) -> Box<dyn Source<A>> {
    Box::new(Once { build, done: false })
}

impl<A: ChunkAllocator, F> Source<A> for Once<F>
where
    F: Fn() -> Result<Outgoing<A>, DeliveryError>,
{
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        (!std::mem::replace(&mut self.done, true)).then(|| (self.build)())
    }

    fn single_recipient(&self) -> bool {
        true
    }
}

/// One stanza for each of `items` in turn, without those whose `visit` is gone.
struct Each<T, F> {
    items: std::vec::IntoIter<T>,
    visit: fn(&T) -> u64,
    build: F,
}

impl<A: ChunkAllocator, T, F> Source<A> for Each<T, F>
where
    F: Fn(&T) -> Result<Outgoing<A>, DeliveryError>,
{
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        let visit = self.visit;
        let item = self.items.find(|item| !gone.contains(&visit(item)))?;
        Some((self.build)(&item))
    }
}

/// One private message, which carries exactly one empty `muc#user` element so the recipient's server keeps Carbons
/// copies from the recipient's other clients.
fn private<A: ChunkAllocator>(
    env: &Env,
    sender: &dyn ServiceSender<A>,
    from_nick: &str,
    to: &Target,
    message: &Payload<A>,
) -> Result<Outgoing<A>, DeliveryError> {
    let claims = room_claims(&message.message.resolve()?, &env.room, || sender.arena())?;
    let mut arena = sender.arena()?;
    let from = env.occupant(from_nick, &mut arena)?;
    let real = trusted(&to.real, &mut arena)?;
    let marker = Element::builder_in("x", USER_NAMESPACE, &mut arena)?.build()?;
    let stanza = reflect(
        &message.message,
        &claims,
        from,
        real,
        Some(marker),
        &mut arena,
    )?;
    Ok(Env::outgoing(stanza, arena, &to.real, to.visit))
}

/// One forwarded request, from the requester's occupant JID with the room's own `id`.
fn forwarded<A: ChunkAllocator>(
    env: &Env,
    sender: &dyn ServiceSender<A>,
    from_nick: &str,
    to: &Target,
    bare: bool,
    id: ForwardId,
    request: &Payload<A>,
) -> Result<Outgoing<A>, DeliveryError> {
    let mut arena = sender.arena()?;
    let from = env.occupant(from_nick, &mut arena)?;
    let real = &*to.real;
    let addressed = trusted(if bare { bare_jid(real) } else { real }, &mut arena)?;
    let mut written = [0; FORWARD_ID_CHARS];
    let id = id.write(&mut written).map_err(|_| DeliveryError)?;
    let stanza = client_copy(&request.message, &[], &mut arena)?
        .id(Some(id))?
        .from(Some(from))?
        .to(Some(addressed))?
        .build()?;
    Ok(Env::outgoing(stanza, arena, &to.real, to.visit))
}

/// The error of one lapsed request, from the target's occupant JID with the requester's `id`.
fn lapse<A: ChunkAllocator>(
    env: &Env,
    sender: &dyn ServiceSender<A>,
    condition: StanzaErrorCondition,
    entry: &PendingIq,
) -> Result<Outgoing<A>, DeliveryError> {
    let mut arena = sender.arena()?;
    let addressed = env.occupant(&entry.target_nick, &mut arena)?;
    let to = trusted(&entry.requester, &mut arena)?;
    let refusal = Refusal {
        kind: RequestKind::Iq,
        id: entry.original_id.as_deref(),
        error: condition.into(),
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

/// A normal message from the room to `to`, with one payload.
fn room_message<A: ChunkAllocator>(
    env: &Env,
    id: Option<&str>,
    to: &str,
    payload: Element,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let from = env.room_jid(arena)?;
    let to = trusted(to, arena)?;
    Ok(
        Stanza::builder_in(StanzaType::Message(MessageType::Normal), CLIENT, arena)
            .id(id)?
            .from(Some(from))?
            .to(Some(to))?
            .child(payload)?
            .build()?,
    )
}

/// The approval form that `form` builds, from the room to each of `approvers`, who can answer it.
fn approval<A: ChunkAllocator>(
    env: &Env,
    sender: &Arc<dyn ServiceSender<A>>,
    approvers: Vec<Target>,
    form: impl Fn(&mut Arena<A>) -> Result<Element, DeliveryError> + 'static,
) -> Box<dyn Source<A>> {
    let (env, sender) = (env.clone(), Arc::clone(sender));
    Box::new(Each {
        items: approvers.into_iter(),
        visit: |approver: &Target| approver.visit,
        build: move |approver: &Target| {
            let mut arena = sender.arena()?;
            let form = form(&mut arena)?;
            let stanza = room_message(&env, None, &approver.real, form, &mut arena)?;
            Ok(Env::outgoing(stanza, arena, &approver.real, approver.visit))
        },
    })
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

/// The `muc#user` payload of a decline that `invitee` sent.
fn decline<A: ChunkAllocator>(
    invitee: &str,
    reason: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let reason = reason_element(reason, arena)?;
    let mut decline =
        Element::builder_in("decline", USER_NAMESPACE, arena)?.attribute("from", "", invitee)?;
    if let Some(reason) = reason {
        decline = decline.child(reason)?;
    }
    let decline = decline.build()?;
    Element::builder_in("x", USER_NAMESPACE, arena)?
        .child(decline)?
        .build()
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
                    if member.shown && member.nick != self.joiner.member.nick {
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
    /// One occupant's presence to every target but `skip`: a session in `own` gets its own presence with status 110,
    /// and status 210 when it is `adapted`, and any other target gets `shown`, or nothing when it is None. `own` is
    /// sorted by visit number.
    Presence {
        shown: Option<Occupant>,
        own: Vec<Occupant>,
        skip: Option<u64>,
        adapted: Option<u64>,
    },
    /// The unavailable presence of nick `old` to every target, then the new presence to every target.
    Renamed {
        old: Arc<str>,
        occupant: Occupant,
        adapted: bool,
    },
    /// The unavailable presence of nick `old`: to the mover with statuses 303 and 110 and its new nick, and to any other
    /// target as a leave sends it.
    Vacated {
        old: Arc<str>,
        mover: Occupant,
    },
    Departed {
        leaver: Occupant,
        /// The ID of the leave, which only the leaver gets back.
        id: Option<Box<str>>,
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
    /// The presence of an occupant with the role a request gave it, from its shown session in `regraded`. Each session
    /// in `regraded` and `siblings` gets its own presence with status 110. `siblings` is sorted by visit number.
    Regraded {
        regraded: Regrade,
        siblings: Vec<Occupant>,
        actor: Option<Arc<str>>,
    },
}

fn publicity<A: ChunkAllocator>(
    publicised: Publicised,
    adapted: Option<u64>,
) -> (Cast<A>, Targets) {
    let Publicised {
        shown,
        mut own,
        skip,
        targets,
    } = publicised;
    own.sort_unstable_by_key(|own| own.visit);
    let cast = Cast::Presence {
        shown,
        own,
        skip,
        adapted,
    };
    (cast, targets)
}

/// Each shown session in `regraded` with the other sessions of its occupant, which the list holds too.
fn by_occupant(regraded: Vec<Regrade>) -> Vec<(Regrade, Vec<Occupant>)> {
    let (shown, others): (Vec<Regrade>, Vec<Regrade>) = regraded
        .into_iter()
        .partition(|regrade| regrade.occupant.member.shown);
    shown
        .into_iter()
        .map(|regrade| {
            let mut siblings: Vec<Occupant> = others
                .iter()
                .filter(|other| other.occupant.member.nick == regrade.occupant.member.nick)
                .map(|other| other.occupant.clone())
                .collect();
            siblings.sort_unstable_by_key(|sibling| sibling.visit);
            (regrade, siblings)
        })
        .collect()
}

/// The session `visit` among `sessions`, which are sorted by visit number, so that a broadcast to every target does
/// not scan the sessions of the occupant once per target.
fn session(sessions: &[Occupant], visit: u64) -> Option<&Occupant> {
    let index = sessions
        .binary_search_by_key(&visit, |session| session.visit)
        .ok()?;
    sessions.get(index)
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
        let Cast::Presence {
            shown, own, skip, ..
        } = &self.cast
        else {
            return false;
        };
        *skip == Some(target.visit) || (shown.is_none() && session(own, target.visit).is_none())
    }

    fn leaver_stanza(&self, arena: &mut Arena<A>) -> Result<(Stanza, &Occupant), DeliveryError> {
        let Cast::Departed {
            leaver,
            id,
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
        let stanza = presence_builder(from, to, &spec, arena)?
            .id(id.as_deref())?
            .build()?;
        Ok((stanza, leaver))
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
            Cast::Renamed {
                occupant, adapted, ..
            } => {
                let codes = if occupant.visit == target.visit {
                    own_codes(false, false, *adapted)
                } else {
                    &[]
                };
                let seen = Seen::of(&occupant.member, target.sees_jids);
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
            Cast::Presence {
                shown,
                own,
                adapted,
                ..
            } => {
                if let Some(own) = session(own, target.visit) {
                    let codes = own_codes(false, false, *adapted == Some(own.visit));
                    let seen = Seen::of(&own.member, target.sees_jids);
                    return available_presence(
                        &self.env,
                        &mut None,
                        &own.member,
                        seen,
                        codes,
                        to,
                        arena,
                    );
                }
                let shown = shown.as_ref().ok_or(DeliveryError)?;
                let seen = Seen::of(&shown.member, target.sees_jids);
                available_presence(
                    &self.env,
                    &mut self.retained,
                    &shown.member,
                    seen,
                    &[],
                    to,
                    arena,
                )
            }
            Cast::Vacated { old, mover } => {
                let from = self.env.occupant(old, arena)?;
                // A 303 would make the other occupants rename a row to a nick that they already show.
                let (seen, codes): (_, &[&str]) = if mover.visit == target.visit {
                    (
                        Seen::renamed(&mover.member, target.sees_jids),
                        &["303", "110"],
                    )
                } else {
                    (Seen::left(&mover.member, target.sees_jids), &[])
                };
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: None,
                    retained: None,
                    status: None,
                    seen,
                    destroy: None,
                    codes,
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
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
            Cast::Regraded {
                regraded,
                siblings,
                actor,
            } => {
                let reason = regraded.reason.as_deref();
                let shown = &regraded.occupant;
                if let Some(sibling) = session(siblings, target.visit) {
                    let seen = Seen::of(&sibling.member, target.sees_jids)
                        .moderated(actor.as_deref(), reason);
                    let member = &sibling.member;
                    return available_presence(
                        &self.env,
                        &mut None,
                        member,
                        seen,
                        &["110"],
                        to,
                        arena,
                    );
                }
                let codes: &[&str] = if shown.visit == target.visit {
                    &["110"]
                } else {
                    &[]
                };
                let seen =
                    Seen::of(&shown.member, target.sees_jids).moderated(actor.as_deref(), reason);
                available_presence(
                    &self.env,
                    &mut self.retained,
                    &shown.member,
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
        let reply_source =
            |reply, request: Request, refused: Option<RefusedItem>| -> Box<dyn Source<A>> {
                let (env, sender) = (env.clone(), Arc::clone(sender));
                let visit = visit.unwrap_or(NO_VISIT);
                once(move || {
                    let mut arena = sender.arena()?;
                    let stanza =
                        reply_stanza(&env, &reply, &request, refused.as_ref(), &mut arena)?;
                    Ok(Env::outgoing(stanza, arena, &request.real, visit))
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
                    shown: Some(joiner),
                    own: Vec::new(),
                    skip: None,
                    adapted: None,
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
                into.push(welcome(joiner, false, whois, members, history, subject));
                update.map(|update| {
                    let (cast, targets) = publicity(update, None);
                    (cast, targets, false)
                })
            }
            Some(Event::Updated(update)) => {
                let sender = request.as_ref().map(|request| &request.real);
                let adapted = update
                    .own
                    .iter()
                    .find(|own| Some(&own.member.real) == sender && is_adapted(own))
                    .map(|own| own.visit);
                let (cast, targets) = publicity(update, adapted);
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
            Some(Event::Moved {
                old,
                mover,
                joined,
                vacated,
                entered,
                left,
                welcome: members,
                history,
                subject,
                whois,
            }) => {
                let own = entered
                    .targets
                    .iter()
                    .filter(|target| target.visit == mover.visit)
                    .cloned()
                    .collect::<Vec<_>>();
                let own = Arc::new(own);
                // The mover's client already lists the occupant it joins, and would list it twice after the 303.
                if let Some(joined) = joined {
                    let cast = Cast::Departed {
                        leaver: joined,
                        id: None,
                        status: None,
                        lang: None,
                        destroyed: false,
                        failed: false,
                        whois,
                    };
                    into.push(broadcast(cast, Arc::clone(&own), false));
                }
                let unavailable = if vacated {
                    Arc::clone(&entered.targets)
                } else {
                    Arc::clone(&own)
                };
                let vacated = Cast::Vacated {
                    old,
                    mover: mover.clone(),
                };
                into.push(broadcast(vacated, unavailable, false));
                let adapted = is_adapted(&mover).then_some(mover.visit);
                let presence = Cast::Presence {
                    shown: None,
                    own: vec![mover.clone()],
                    skip: None,
                    adapted,
                };
                into.push(broadcast(presence, own, false));
                let (cast, targets) = publicity(entered, None);
                into.push(broadcast(cast, targets, false));
                renamed_welcome =
                    members.map(|members| welcome(mover, false, whois, members, history, subject));
                left.map(|left| {
                    let (cast, targets) = publicity(left, None);
                    (cast, targets, false)
                })
            }
            Some(Event::Departed {
                leaver,
                status,
                notify_leaver,
                destroyed,
                failed,
                targets,
                whois,
                remaining,
            }) => {
                let lang: Option<Arc<str>> = status
                    .as_ref()
                    .and(request.as_ref())
                    .and_then(|request| request.lang.as_deref())
                    .map(Arc::from);
                let cast = Cast::Departed {
                    leaver,
                    id: request.as_mut().and_then(|request| request.id.take()),
                    status,
                    lang,
                    destroyed,
                    failed,
                    whois,
                };
                if let Some(remaining) = remaining {
                    into.push(broadcast(cast, targets, notify_leaver));
                    let (cast, targets) = publicity(remaining, None);
                    Some((cast, targets, false))
                } else {
                    Some((cast, targets, notify_leaver))
                }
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
                let (env, sender) = (env.clone(), Arc::clone(sender));
                into.push(Box::new(Each {
                    items: to.into_iter(),
                    visit: |to: &Target| to.visit,
                    build: move |to: &Target| private(&env, &*sender, &from_nick, to, &message),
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
                let (env, sender) = (env.clone(), Arc::clone(sender));
                into.push(once(move || {
                    forwarded(&env, &*sender, &from_nick, &to, bare, id, &request)
                }));
                None
            }
            Some(Event::VoiceAsked {
                nick,
                real,
                moderators,
            }) => {
                into.push(approval(&env, sender, moderators, move |arena| {
                    voice::approval_form(&nick, &real, arena)
                }));
                None
            }
            Some(Event::RegistrationAsked {
                nick,
                requester,
                approvers,
            }) => {
                into.push(approval(&env, sender, approvers, move |arena| {
                    register::approval_form(&nick, &requester, arena)
                }));
                None
            }
            Some(Event::Declined {
                invitee,
                inviter,
                reason,
            }) => {
                let (env, sender) = (env.clone(), Arc::clone(sender));
                let id = request.as_mut().and_then(|request| request.id.take());
                into.push(once(move || {
                    let mut arena = sender.arena()?;
                    let payload = decline(&invitee, reason.as_deref(), &mut arena)?;
                    let stanza = room_message(&env, id.as_deref(), &inviter, payload, &mut arena)?;
                    Ok(Env::outgoing(stanza, arena, &inviter, NO_VISIT))
                }));
                None
            }
        };
        if let Some((kicked, actor, whois, targets)) = removals {
            if !kicked.is_empty() {
                let (env, sender) = (env.clone(), Arc::clone(sender));
                let actor = actor.clone();
                into.push(Box::new(Each {
                    items: kicked.clone().into_iter(),
                    visit: |kicked: &Removed| kicked.occupant.visit,
                    build: move |kicked: &Removed| {
                        let mut arena = sender.arena()?;
                        let Occupant { member, visit } = &kicked.occupant;
                        let to = trusted(&member.real, &mut arena)?;
                        let sees_jids = whois.reveals_to(member.role);
                        let actor = actor.as_deref();
                        let stanza =
                            kicked_presence(&env, kicked, actor, sees_jids, true, to, &mut arena)?;
                        Ok(Env::outgoing(stanza, arena, &member.real, *visit))
                    },
                }));
            }
            if let (Some(reply), Some(request)) = (reply.take(), request.take()) {
                into.push(reply_source(reply, request, refused.take()));
            }
            if !targets.is_empty() {
                let kicked = kicked
                    .into_iter()
                    .filter(|kicked| kicked.occupant.member.shown)
                    .map(|kicked| Cast::Kicked {
                        kicked,
                        actor: actor.clone(),
                    });
                let regraded = by_occupant(regrades)
                    .into_iter()
                    .map(|(regraded, siblings)| Cast::Regraded {
                        regraded,
                        siblings,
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
            let (env, sender) = (env.clone(), Arc::clone(sender));
            into.push(Box::new(Each {
                items: entries.into_iter(),
                visit: |entry: &PendingIq| entry.requester_visit,
                build: move |entry: &PendingIq| lapse(&env, &*sender, condition, entry),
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
            let (env, sender) = (env.clone(), Arc::clone(sender));
            // None when the inviter changed the member list, because the result has that ID.
            let id = request.and_then(|request| request.id);
            into.push(Box::new(Each {
                items: invites.into_iter(),
                visit: |_: &Invitation| NO_VISIT,
                build: move |invite: &Invitation| {
                    let mut arena = sender.arena()?;
                    let payload = invitation(&inviter, invite, password.as_ref(), &mut arena)?;
                    let stanza =
                        room_message(&env, id.as_deref(), &invite.to, payload, &mut arena)?;
                    Ok(Env::outgoing(stanza, arena, &invite.to, NO_VISIT))
                },
            }));
        }
    }
}

#[cfg(test)]
mod tests;
