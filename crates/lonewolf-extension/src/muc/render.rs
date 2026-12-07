// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, IqType, MessageType, NodeRef, PresenceType, RoutedStanza,
    Stanza, StanzaErrorClass, StanzaErrorCondition, StanzaNamespace, StanzaType, XML_NAMESPACE,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::message::SUBJECT_CEILING;
use super::room::{
    Affiliation, Event, Member, NO_VISIT, Occupant, Outgoing, Output, Payload, Render, Reply,
    Request, RequestKind, Role, Source, Subject, Target, Targets,
};
use super::{NAMESPACE, OWNER_NAMESPACE, USER_NAMESPACE, disco, presence, retained};
use crate::delivery::DeliveryError;
use crate::discovery::QueryKind;
use crate::service::ServiceSender;

const CLIENT: StanzaNamespace = StanzaNamespace::Client;
const DELAY_NAMESPACE: &str = "urn:xmpp:delay";
/// The length of an XEP-0082 UTC date and time with whole seconds: `YYYY-MM-DDThh:mm:ssZ`.
const STAMP_BYTES: usize = 20;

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

fn role_text(role: Role) -> &'static str {
    match role {
        Role::Moderator => "moderator",
        Role::Participant => "participant",
    }
}

fn affiliation_text(affiliation: Option<Affiliation>) -> &'static str {
    match affiliation {
        Some(Affiliation::Owner) => "owner",
        None => "none",
    }
}

struct Seen<'a> {
    affiliation: &'static str,
    role: &'static str,
    jid: Option<&'a str>,
    nick: Option<&'a str>,
}

impl<'a> Seen<'a> {
    fn of(member: &'a Member, sees_jids: bool) -> Self {
        Self {
            affiliation: affiliation_text(member.affiliation),
            role: role_text(member.role),
            jid: sees_jids.then_some(&*member.real),
            nick: None,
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

fn user_payload<A: ChunkAllocator>(
    seen: &Seen<'_>,
    destroy: bool,
    codes: &[&str],
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut item = Element::builder_in("item", USER_NAMESPACE, arena)?
        .attribute("affiliation", "", seen.affiliation)?
        .attribute("role", "", seen.role)?;
    if let Some(jid) = seen.jid {
        item = item.attribute("jid", "", jid)?;
    }
    if let Some(nick) = seen.nick {
        item = item.attribute("nick", "", nick)?;
    }
    let item = item.build()?;
    let destroy = if destroy {
        Some(Element::builder_in("destroy", USER_NAMESPACE, arena)?.build()?)
    } else {
        None
    };
    let mut statuses = [None; 3];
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
    destroy: bool,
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
        destroy: false,
        codes,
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

fn stamp(time: SystemTime, into: &mut [u8; STAMP_BYTES]) -> Result<&str, DeliveryError> {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DeliveryError)?
        .as_secs();
    let seconds = i64::try_from(seconds).map_err(|_| DeliveryError)?;
    let time = OffsetDateTime::from_unix_timestamp(seconds).map_err(|_| DeliveryError)?;
    let written = time
        .format_into(&mut into.as_mut_slice(), &Rfc3339)
        .map_err(|_| DeliveryError)?;
    std::str::from_utf8(&into[..written]).map_err(|_| DeliveryError)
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
    let mut children = Vec::with_capacity(2);
    for node in root.children()? {
        if let NodeRef::Element(child) = node? {
            children.push(child.clone_in(arena)?);
        }
    }
    let mut stamped = [0; STAMP_BYTES];
    let delay = Element::builder_in("delay", DELAY_NAMESPACE, arena)?
        .attribute("from", "", &env.room)?
        .attribute("stamp", "", stamp(subject.stamp, &mut stamped)?)?
        .build()?;
    children.push(delay);
    let from = env.occupant(&subject.nick, arena)?;
    let mut builder =
        Stanza::builder_in(StanzaType::Message(MessageType::Groupchat), CLIENT, arena)
            .from(Some(from))?
            .to(Some(to))?
            .lang(retained_lang(Some(&root)))?;
    for child in children {
        builder = builder.child(child)?;
    }
    Ok(builder.build()?)
}

/// Top-level children that claim the room or its service vouched for a message, with the attribute that names the claimant.
const CLAIMS: [(&str, &str, &str); 3] = [
    ("delay", "urn:xmpp:delay", "from"),
    ("x", "jabber:x:delay", "from"),
    ("stanza-id", "urn:xmpp:sid:0", "by"),
];

/// Compares after normalization, because clients normalize an address back to the room whatever its spelling.
/// A claim that is not an address carries nothing legitimate, so it counts as naming the room.
fn names_room<A: ChunkAllocator>(
    value: &str,
    room: &str,
    scratch: &mut Arena<A>,
) -> Result<bool, DeliveryError> {
    let jid = match Jid::parse_in(value, scratch) {
        Ok(jid) => jid,
        Err(JidError::AllocationFailed(_) | JidError::AccessFailed(_)) => {
            return Err(DeliveryError);
        }
        Err(_) => return Ok(true),
    };
    let jid = jid.resolve(scratch)?;
    let (local, domain) = room
        .split_once('@')
        .map_or((None, room), |(local, domain)| (Some(local), domain));
    Ok(jid.domainpart() == domain && (jid.localpart().is_none() || jid.localpart() == local))
}

/// The positions of the top-level children that a reflected message must not carry:
/// `muc#user` content and claims that the room or its service stamped the message.
fn room_claims<A: ChunkAllocator>(
    message: &RoutedStanza<A>,
    room: &str,
    sender: &dyn ServiceSender<A>,
) -> Result<Vec<usize>, DeliveryError> {
    let view = message.resolve()?;
    let mut claims = Vec::new();
    let mut scratch = None;
    for (index, child) in view.children()?.enumerate() {
        let child = child?;
        if child.namespace() == USER_NAMESPACE {
            claims.push(index);
            continue;
        }
        let Some((_, _, attribute)) = CLAIMS
            .iter()
            .find(|(name, namespace, _)| child.name() == *name && child.namespace() == *namespace)
        else {
            continue;
        };
        let Some(value) = child
            .attribute(attribute, "")?
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let scratch = match &mut scratch {
            Some(scratch) => scratch,
            None => scratch.insert(sender.arena()?),
        };
        if names_room(value, room, scratch)? {
            claims.push(index);
        }
    }
    Ok(claims)
}

/// Walks the ascending positions of the dropped children while the children are visited in order,
/// so each child costs one comparison however many children a message carries.
struct Skip<'a> {
    claims: &'a [usize],
    position: usize,
}

impl<'a> Skip<'a> {
    fn new(claims: &'a [usize]) -> Self {
        Self {
            claims,
            position: 0,
        }
    }

    fn keeps_next(&mut self) -> bool {
        let dropped = self.claims.first() == Some(&self.position);
        if dropped {
            self.claims = &self.claims[1..];
        }
        self.position += 1;
        !dropped
    }
}

fn reflect<A: ChunkAllocator>(
    message: &RoutedStanza<A>,
    claims: &[usize],
    from: Jid,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let view = message.resolve()?;
    let mut skip = Skip::new(claims);
    let builder = if view.namespace() == CLIENT {
        view.to_builder_in_filtered(arena, |_| Ok(skip.keeps_next()))?
    } else {
        view.rescope_in(CLIENT, arena)?
            .derive_in(arena)?
            .retain_children(|_| Ok(skip.keeps_next()))?
    };
    Ok(builder.from(Some(from))?.to(Some(to))?.build()?)
}

/// The stanza a refusal sends. `class` overrides the condition's usual error type.
pub(super) struct Refusal<'a> {
    pub(super) kind: RequestKind,
    pub(super) id: Option<&'a str>,
    pub(super) condition: StanzaErrorCondition,
    pub(super) class: Option<StanzaErrorClass>,
}

/// Builds an error from `addressed` to `to`, echoing the `muc` element of a join.
/// The error is built from a request-shaped message because only a request can become a reply.
pub(super) fn error_stanza<A: ChunkAllocator>(
    refusal: &Refusal<'_>,
    addressed: Jid,
    to: Jid,
    arena: &mut Arena<A>,
) -> Result<Stanza, BuildError> {
    let echo = match refusal.kind {
        RequestKind::Presence { echo_muc: true } => {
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

fn refusal_of(reply: Reply) -> Option<(StanzaErrorCondition, Option<StanzaErrorClass>)> {
    Some(match reply {
        Reply::ItemNotFound => (StanzaErrorCondition::ItemNotFound, None),
        Reply::Conflict => (StanzaErrorCondition::Conflict, None),
        Reply::JidMalformed => (StanzaErrorCondition::JidMalformed, None),
        Reply::NotAcceptable => (StanzaErrorCondition::NotAcceptable, None),
        Reply::Forbidden => (StanzaErrorCondition::Forbidden, None),
        Reply::BadRequest => (StanzaErrorCondition::BadRequest, None),
        Reply::RoomFull => (
            StanzaErrorCondition::ServiceUnavailable,
            Some(StanzaErrorClass::Wait),
        ),
        Reply::ResourceConstraint => (StanzaErrorCondition::ResourceConstraint, None),
        Reply::Unsupported => (StanzaErrorCondition::ServiceUnavailable, None),
        Reply::NotJoined
        | Reply::Done
        | Reply::Configuration
        | Reply::RoomInfo
        | Reply::RoomItems => return None,
    })
}

fn reply_stanza<A: ChunkAllocator>(
    env: &Env,
    reply: Reply,
    request: &Request,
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
        };
        return Ok(error_stanza(&refusal, addressed, to, arena)?);
    }
    if reply == Reply::NotJoined {
        let seen = Seen {
            affiliation: "none",
            role: "none",
            jid: None,
            nick: None,
        };
        let spec = PresenceSpec {
            unavailable: true,
            lang: None,
            retained: None,
            status: None,
            seen,
            destroy: false,
            codes: &["110", "307", "333"],
        };
        return Ok(presence_stanza(addressed, to, &spec, arena)?);
    }
    let payload = match reply {
        Reply::Configuration => {
            Some(Element::builder_in("query", OWNER_NAMESPACE, arena)?.build()?)
        }
        Reply::RoomInfo => Some(disco::room_answer(QueryKind::Info, arena)?),
        Reply::RoomItems => Some(disco::room_answer(QueryKind::Items, arena)?),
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
    reply_stanza(&env, reply, request, arena)
}

struct ReplySource<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    reply: Reply,
    request: Request,
    visit: u64,
    done: bool,
}

impl<A: ChunkAllocator> ReplySource<A> {
    fn emit(&self) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let stanza = reply_stanza(&self.env, self.reply, &self.request, &mut arena)?;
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

enum Stage {
    Others,
    OwnPresence,
    Subject,
    Done,
}

/// The joiner's view of the room: every other member, itself and the subject.
struct Welcome<A: ChunkAllocator> {
    env: Env,
    sender: Arc<dyn ServiceSender<A>>,
    joiner: Occupant,
    created: bool,
    members: Arc<Vec<Member>>,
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
        let sees_jids = self.joiner.member.role == Role::Moderator;
        let to = trusted(&self.joiner.member.real, arena)?;
        let codes: &[&str] = match (own, self.created) {
            (true, true) => &["110", "201"],
            (true, false) => &["110"],
            (false, _) => &[],
        };
        let seen = Seen::of(member, sees_jids);
        available_presence(&self.env, &mut None, member, seen, codes, to, arena)
    }

    fn emit(&self, other: Option<&Member>, own: bool) -> Result<Outgoing<A>, DeliveryError> {
        let mut arena = self.sender.arena()?;
        let stanza = match other {
            Some(member) => self.presence_of(member, false, &mut arena)?,
            None if own => self.presence_of(&self.joiner.member, true, &mut arena)?,
            None => self.subject(&mut arena)?,
        };
        let joiner = &self.joiner;
        Ok(Env::outgoing(
            stanza,
            arena,
            &joiner.member.real,
            joiner.visit,
        ))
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
        let members = Arc::clone(&self.members);
        let other = loop {
            match self.stage {
                Stage::Others => match members.get(self.cursor) {
                    Some(member) => {
                        self.cursor += 1;
                        if member.real != self.joiner.member.real {
                            break Some(member);
                        }
                    }
                    None => self.stage = Stage::OwnPresence,
                },
                Stage::OwnPresence | Stage::Subject => break None,
                Stage::Done => return None,
            }
        };
        let own = matches!(self.stage, Stage::OwnPresence);
        let subject = matches!(self.stage, Stage::Subject);
        if own {
            self.stage = Stage::Subject;
        } else if subject {
            self.stage = Stage::Done;
        }
        Some(self.emit(other, own))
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
    },
    /// The unavailable presence of nick `old` to every target, then the new presence to every target.
    Renamed {
        old: Arc<str>,
        occupant: Occupant,
    },
    Departed {
        leaver: Occupant,
        status: Option<Arc<str>>,
        lang: Option<Arc<str>>,
        destroyed: bool,
    },
    Cancelled {
        members: Arc<Vec<Member>>,
    },
    Message {
        nick: Arc<str>,
        message: Arc<Payload<A>>,
    },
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
        matches!(&self.cast, Cast::Presence { occupant, echo: false } if occupant.visit == target.visit)
    }

    fn leaver_stanza(&self, arena: &mut Arena<A>) -> Result<(Stanza, &Occupant), DeliveryError> {
        let Cast::Departed {
            leaver,
            status,
            lang,
            destroyed,
        } = &self.cast
        else {
            return Err(DeliveryError);
        };
        let sees_jids = leaver.member.role == Role::Moderator;
        let from = self.env.occupant(&leaver.member.nick, arena)?;
        let to = trusted(&leaver.member.real, arena)?;
        let spec = if *destroyed {
            PresenceSpec {
                unavailable: true,
                lang: None,
                retained: None,
                status: None,
                seen: Seen::destroyed(&leaver.member, sees_jids),
                destroy: true,
                codes: &["110"],
            }
        } else {
            PresenceSpec {
                unavailable: true,
                lang: lang.as_deref(),
                retained: None,
                status: status.as_deref(),
                seen: Seen::left(&leaver.member, sees_jids),
                destroy: false,
                codes: &["110"],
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
            Cast::Renamed { old, occupant } if !self.second => {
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
                    destroy: false,
                    codes,
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Presence { occupant, .. } | Cast::Renamed { occupant, .. } => {
                let member = &occupant.member;
                let codes: &[&str] = if occupant.visit == target.visit {
                    &["110"]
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
                ..
            } => {
                let from = self.env.occupant(&leaver.member.nick, arena)?;
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: lang.as_deref(),
                    retained: None,
                    status: status.as_deref(),
                    seen: Seen::left(&leaver.member, target.sees_jids),
                    destroy: false,
                    codes: &[],
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Cancelled { members } => {
                let position = members
                    .iter()
                    .skip(self.member)
                    .position(|member| member.real == target.real)
                    .map(|offset| self.member + offset)
                    .or_else(|| members.iter().position(|member| member.real == target.real))
                    .ok_or(DeliveryError)?;
                self.member = position + 1;
                let member = &members[position];
                let from = self.env.occupant(&member.nick, arena)?;
                let spec = PresenceSpec {
                    unavailable: true,
                    lang: None,
                    retained: None,
                    status: None,
                    seen: Seen::destroyed(member, target.sees_jids),
                    destroy: true,
                    codes: &["110"],
                };
                Ok(presence_stanza(from, to, &spec, arena)?)
            }
            Cast::Message { nick, message } => {
                let claims = self
                    .claims
                    .get_or_insert_with(|| {
                        room_claims(&message.message, &self.env.room, self.sender.as_ref())
                    })
                    .as_deref()
                    .map_err(|_| DeliveryError)?;
                let from = self.env.occupant(nick, arena)?;
                reflect(&message.message, claims, from, to, arena)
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
            reply,
            request,
            visit,
            event,
        } = output;
        let welcome = |joiner, created, members, subject| -> Box<dyn Source<A>> {
            Box::new(Welcome {
                env: env.clone(),
                sender: Arc::clone(sender),
                joiner,
                created,
                members,
                subject,
                cursor: 0,
                stage: Stage::Others,
            })
        };
        let mut renamed_welcome = None;
        let cast = match event {
            None => None,
            Some(Event::Joined {
                joiner,
                created,
                members,
                subject,
                targets,
            }) => {
                into.push(welcome(joiner.clone(), created, members, subject));
                let cast = Cast::Presence {
                    occupant: joiner,
                    echo: false,
                };
                Some((cast, targets, false))
            }
            Some(Event::Resynced {
                joiner,
                members,
                subject,
                update,
            }) => {
                into.push(welcome(joiner.clone(), false, members, subject));
                update.map(|targets| {
                    let cast = Cast::Presence {
                        occupant: joiner,
                        echo: false,
                    };
                    (cast, targets, false)
                })
            }
            Some(Event::Updated { occupant, targets }) => {
                let cast = Cast::Presence {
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
                subject,
            }) => {
                renamed_welcome =
                    members.map(|members| welcome(occupant.clone(), false, members, subject));
                Some((Cast::Renamed { old, occupant }, targets, false))
            }
            Some(Event::Departed {
                leaver,
                status,
                notify_leaver,
                destroyed,
                targets,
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
                };
                Some((cast, targets, notify_leaver))
            }
            Some(Event::Cancelled { members, targets }) => {
                Some((Cast::Cancelled { members }, targets, false))
            }
            Some(Event::Message {
                nick,
                message,
                targets,
            }) => Some((Cast::Message { nick, message }, targets, false)),
        };
        if let Some((cast, targets, leaver_pending)) = cast
            && (!targets.is_empty() || leaver_pending)
        {
            into.push(Box::new(Broadcast {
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
            }));
        }
        into.extend(renamed_welcome);
        if let (Some(reply), Some(request)) = (reply, request) {
            into.push(Box::new(ReplySource {
                env,
                sender: Arc::clone(sender),
                reply,
                request,
                visit: visit.unwrap_or(NO_VISIT),
                done: false,
            }));
        }
    }
}

#[cfg(test)]
mod tests;
