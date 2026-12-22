// SPDX-License-Identifier: Apache-2.0

mod actor;
mod affiliations;
mod budget;
mod config;
mod facts;
mod forgotten;
mod history;
mod invitations;
mod listing;
mod moderation;
pub(super) mod operator;
mod paging;
mod pending;
mod record;
mod registration;
mod registry;
mod remembered;
mod requesters;
mod rows;
mod senders;
mod store;
#[cfg(test)]
mod tests;
mod visitors;
mod writers;

pub(super) use affiliations::{AFFILIATION_BYTES_PER_ENTRY, MAX_RESERVED_NICK_BYTES};
use affiliations::{Affiliations, Holder};
pub(super) use budget::{Charge, Payload, QueueBudgets};
pub(super) use config::{
    AllowPm, Changes, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MAXUSERS_SIZES, MaxUsers,
    Pinned, RoomConfig, RoomInfo, RoomSecret, Submission, Whois, bounded_text, offered_sizes,
    room_lang,
};
pub(super) use forgotten::Forgotten;
use history::History;
pub(super) use history::{HistoryCopy, HistoryEntry, HistoryRequest, MAX_HISTORY_BYTES};
use invitations::Invitations;
pub(super) use listing::{ListedRooms, Listing};
pub(super) use paging::{ListPage, PagePosition, PageRequest, Selection, select};
use pending::PENDING_IQ_TIMEOUT;
pub(super) use pending::{FORWARD_ID_CHARS, ForwardId, Lapse, Lapsed, PendingIq, PendingIqs};
pub(super) use record::{RecordOwner, RoomRecord};
#[cfg(test)]
pub(super) use registry::Ended;
pub(super) use registry::{Refusal, Refused, Registry};
use remembered::RememberedRoles;
use requesters::Requesters;
pub(super) use rows::StoredAffiliation;
#[cfg(test)]
pub(super) use senders::InvitationSenders;
pub(super) use store::{RoomStore, StoredLists, StoredRooms};
use visitors::VisitorHold;
pub(super) use visitors::Visitors;
#[cfg(test)]
pub(super) use writers::OWN_WRITE_INTERVAL;
use writers::{Place, Writers};

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::RoutedStanza;
use parking_lot::Mutex as PlMutex;
use zeroize::Zeroizing;

use budget::COMMAND_BYTES;

use super::Limits;
use super::invite::Invitation;
use super::metrics::{DepartureReason, JoinOutcome, MucMetrics};
use super::register::{Decision, RegisterRequest};
use crate::delivery::DeliveryError;
use crate::service::{RoomFacts, ServiceSender};

pub(super) const ROOM_MAILBOX: usize = 256;
pub(super) const RELIABLE_HEADROOM: usize = 32;
pub(super) const OWNER_HEADROOM: usize = 4;
pub(super) const MAX_REQUEST_ID_BYTES: usize = 1_024;
pub(in crate::muc) const MAX_DESTROY_REASON_BYTES: usize = 1_024;
/// Never issued as a visit number.
pub(super) const NO_VISIT: u64 = u64::MAX;
/// The least time between two voice requests that one visit gets forwarded.
pub(super) const VOICE_REQUEST_INTERVAL: Duration = Duration::from_secs(60);
/// How long a private message or a replay keeps error replies from ending its recipient's visit, because the server of
/// a user who blocked the author can send the same error as for a session that is gone.
pub(super) const BOUNCE_GRACE: Duration = Duration::from_secs(60);
pub(super) const MAX_OWNERS: usize = 16;
/// The address and reserved nickname bytes of all owners of one room.
pub(super) const MAX_OWNER_BYTES: usize = 4_096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Phase {
    Absent,
    Locked,
    Open,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Affiliation {
    Owner,
    Admin,
    Member,
    Outcast,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Role {
    Moderator,
    Participant,
    Visitor,
}

/// Issues visit numbers that never repeat within one conference service.
#[derive(Default)]
pub(super) struct VisitNumbers(AtomicU64);

impl VisitNumbers {
    fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }

    #[cfg(test)]
    fn issued(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

struct Visit {
    number: u64,
    nick: Arc<str>,
    /// The `<priority>` of the session's last presence, which picks the session that shows its occupant.
    priority: i8,
    /// When the room last forwarded a voice request of this visit.
    voice_asked: Option<Instant>,
    /// When the room last sent this visit a private message, a history or a stored subject, whoever wrote it.
    grace_from: Option<Instant>,
    /// Releases the visitor slot, so every path that removes a visit returns it.
    _hold: VisitorHold,
}

/// One session in the room. The sessions of one bare JID that share a nick are one occupant and share its affiliation
/// and role.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Member {
    pub(super) nick: Arc<str>,
    pub(super) real: Arc<str>,
    pub(super) affiliation: Option<Affiliation>,
    pub(super) role: Role,
    pub(super) presence: Arc<str>,
    /// The other occupants see this session's real JID and presence for the occupant.
    pub(super) shown: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Target {
    pub(super) real: Arc<str>,
    pub(super) visit: u64,
    pub(super) sees_jids: bool,
}

/// Broadcast recipients in join order.
pub(super) type Targets = Arc<Vec<Target>>;

/// The room subject as its last change left it. An empty `<subject/>` is a cleared subject, not an unset one.
#[derive(Debug, Eq, PartialEq)]
pub(super) struct Subject {
    /// The retained `<subject/>` elements.
    pub(super) xml: Arc<str>,
    /// The changer's nick at the time of the change.
    pub(super) nick: Arc<str>,
    pub(super) stamp: SystemTime,
}

/// What a persistent room keeps while it has no visits and no actor.
pub(super) struct DormantRoom {
    affiliations: Affiliations,
    holder: Holder,
    config: RoomConfig,
    subject: Option<Arc<Subject>>,
    history: History,
    remembered: RememberedRoles,
    /// Kept because an owner or admin outside an empty room can make it invite, which would otherwise start each time
    /// with a full budget and forget the invitation at once.
    invitations: Invitations,
    /// Kept because a user can ask an empty room for a membership, and a table that started anew each time would tell
    /// from its refusals that the room is empty.
    requesters: Requesters,
    /// Kept because a user can register with an empty room, which would otherwise forget each write at once.
    writers: Writers,
}

impl DormantRoom {
    /// Removes the affiliation, remembered role, remembered invitations, recent registration request and recent write
    /// of `account`, the bare JID of a deleted local account, and moves the room to the first remaining owner when the
    /// account holds it.
    fn forget(&mut self, account: &str) {
        self.affiliations.forget(account);
        self.holder
            .forget(&self.affiliations, |jid| *jid == *account);
        self.remembered.forget(account);
        self.invitations.forget(account);
        self.requesters.forget(account);
        self.writers.forget(account);
    }

    /// Whether the deleted local account `account` is the only owner.
    fn is_owned_only_by(&self, account: &str) -> bool {
        self.affiliations.is_owned_only_by(|jid| *jid == *account)
    }

    /// A stored room with its owners, its holder and the stored entries of its lists, which a limit lowered since does
    /// not cut, without history, remembered roles, invitations, registration requests or recent writes. Its owners are
    /// local accounts, because only those may own a persistent room.
    pub(super) fn restored(record: RoomRecord, lists: Vec<StoredAffiliation>) -> Self {
        let mut affiliations = Affiliations::default();
        for owner in record.owners {
            let jid = owner.jid.into();
            affiliations.set(&jid, Some(Affiliation::Owner), None, true);
            affiliations.reserve(&jid, owner.nick.map(Arc::from).as_ref());
        }
        for entry in lists {
            affiliations.set(
                &entry.jid,
                Some(entry.affiliation.into()),
                entry.reason.as_ref(),
                false,
            );
            affiliations.reserve(&entry.jid, entry.nick.as_ref());
        }
        Self {
            affiliations,
            holder: Holder::stored(record.holder),
            config: record.config,
            subject: record.subject.map(Arc::new),
            history: History::default(),
            remembered: RememberedRoles::default(),
            invitations: Invitations::default(),
            requesters: Requesters::default(),
            writers: Writers::default(),
        }
    }

    /// The creator key the room counts against.
    pub(super) fn holder(&self) -> &str {
        self.holder.key()
    }

    /// The name under which the room is listed, or None for a hidden room.
    pub(super) fn listed_name(&self) -> Option<Option<&str>> {
        self.config
            .public
            .then(|| Some(&*self.config.name).filter(|name| !name.is_empty()))
    }

    pub(in crate::muc) fn facts(&self) -> RoomFacts {
        RoomFacts {
            owners: self.affiliations.owners().map(Box::from).collect(),
            persistent: true,
            public: self.config.public,
            occupants: 0,
        }
    }
}

/// The stored change that a command needs before it applies.
pub(super) enum RoomWrite {
    Put {
        /// Holds the room password, so its bytes are wiped when dropped and have no `Debug` output.
        record: Zeroizing<Vec<u8>>,
        /// The entries the same command changes: all of them when the room becomes persistent, and those of an
        /// affiliation set that changes an owner.
        lists: Option<StoredLists>,
    },
    Affiliations {
        put: Vec<StoredAffiliation>,
        delete: Vec<Arc<str>>,
    },
    /// Removes the record and every stored entry.
    Delete,
}

/// State of one room. Owned by one actor, so it needs no lock.
pub(super) struct Room {
    /// The room ID, which keys the room in `listing`.
    id: Box<str>,
    phase: Phase,
    affiliations: Affiliations,
    /// Set by the creating join and kept until the room ends, whoever owns the room meanwhile.
    holder: Holder,
    visits: HashMap<Box<str>, Visit>,
    nicks: HashMap<Arc<str>, Box<str>>,
    members: Arc<Vec<Member>>,
    targets: Targets,
    config: RoomConfig,
    subject: Option<Arc<Subject>>,
    history: History,
    remembered: RememberedRoles,
    invitations: Invitations,
    requesters: Requesters,
    writers: Writers,
    numbers: Arc<VisitNumbers>,
    visitors: Arc<Visitors>,
    pending: Arc<PlMutex<PendingIqs>>,
    listing: Arc<Listing>,
    metrics: Arc<MucMetrics>,
}

/// What the renderer needs to answer the stanza behind a command. Holds no stanza and no arena.
pub(super) struct Request {
    pub(super) id: Option<Box<str>>,
    pub(super) kind: RequestKind,
    /// The addressed nick when `to` is an occupant JID.
    pub(super) nick: Option<Arc<str>>,
    pub(super) real: Arc<str>,
    /// The language of a leave, which its status text is written in.
    pub(super) lang: Option<Box<str>>,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RequestKind {
    Presence { echo_muc: bool },
    Iq,
    Message,
}

pub(super) struct Command<A: ChunkAllocator> {
    /// None only for a command that gets no reply.
    pub(super) request: Option<Request>,
    /// The sender's normalized JID, empty without a sender. It is a full JID, except that an IQ other than an owner or
    /// admin request may come from a bare JID.
    pub(super) real: Arc<str>,
    pub(super) kind: CommandKind<A>,
    /// Set by the registry once the command is queued.
    pub(super) charge: Option<Charge>,
}

pub(super) enum CommandKind<A: ChunkAllocator> {
    /// A presence carrying the `muc` element.
    Join {
        nick: Arc<str>,
        presence: Arc<str>,
        priority: i8,
        /// The sender's domain is not a host this server serves.
        remote: bool,
        history: HistoryRequest,
        password: Option<RoomSecret>,
    },
    /// An available presence without the `muc` element.
    Presence {
        nick: Arc<str>,
        presence: Arc<str>,
        priority: i8,
        /// An occupant may change to `nick`.
        usable: bool,
    },
    Leave {
        status: Option<Arc<str>>,
    },
    Owner(OwnerRequest),
    Groupchat {
        message: RoutedStanza<A>,
        /// None when the room keeps no history or the message is not kept.
        history: Option<HistoryCopy>,
    },
    /// A groupchat that changes the subject to the retained `subject`.
    Subject {
        /// The sender's domain is not a host this server serves.
        remote: bool,
        subject: Arc<str>,
        message: RoutedStanza<A>,
    },
    /// A `chat` or `normal` message to the occupant `nick`.
    Private {
        nick: Arc<str>,
        message: RoutedStanza<A>,
    },
    Info(InfoTarget),
    /// An IQ request to an occupant.
    Forward(Forward<A>),
    Undeliverable {
        visit: u64,
    },
    /// A message or presence error whose condition ends the sender's visit.
    Bounced,
    /// A `muc#admin` set of role items, at least one.
    Roles(Vec<RoleItem>),
    /// A `muc#admin` request for the occupants that hold `role`.
    RoleList {
        role: Role,
        page: PageRequest,
    },
    /// A `muc#admin` set of affiliation items, at least one.
    Affiliations {
        /// The sender's domain is not a host this server serves.
        remote: bool,
        items: Vec<AffiliationItem>,
    },
    /// A `muc#admin` request for the addresses that hold `affiliation`.
    AffiliationList {
        affiliation: Affiliation,
        page: PageRequest,
    },
    /// A submitted `muc#request` form.
    Voice(VoiceRequest),
    /// A mediated invitation of at most 16 invitees.
    Invite {
        /// The sender's domain is not a host this server serves.
        remote: bool,
        invites: Vec<Invitation>,
    },
    /// A decline of the invitation that the inviter `to`, a normalized bare JID, sent.
    Decline {
        to: Arc<str>,
        reason: Option<Arc<str>>,
    },
    /// A `jabber:iq:register` request.
    Register {
        /// The sender's domain is not a host this server serves.
        remote: bool,
        request: RegisterRequest,
    },
    /// The answer of an owner or admin to a request for membership.
    RegisterDecision {
        /// The sender's domain is not a host this server serves.
        remote: bool,
        decision: Decision,
        /// The named user is an account of this server.
        local: bool,
    },
    /// Carries nothing; the actor handles its condemnations before every command.
    Wake,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum OwnerRequest {
    Get,
    /// None when the form cannot be read, or a field asks for a setting that no room provides.
    Submit(Option<Submission>),
    Cancel,
    /// `alternate` is a normalized address and `reason` at most `MAX_DESTROY_REASON_BYTES` bytes.
    Destroy {
        alternate: Option<Box<str>>,
        reason: Option<Box<str>>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum VoiceRequest {
    /// A visitor asks the moderators for voice.
    Ask,
    /// A moderator's answer for the occupant `nick`, whose normalized full JID the answer names as `jid`.
    Decide {
        nick: Arc<str>,
        jid: Arc<str>,
        allow: bool,
    },
}

/// One item of a role request, with a normalized `nick` and a bounded `reason`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RoleItem {
    pub(super) nick: Arc<str>,
    /// None is a kick.
    pub(super) role: Option<Role>,
    pub(super) reason: Option<Arc<str>>,
}

/// One item of an affiliation request, with a bounded `reason`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct AffiliationItem {
    /// A normalized bare JID, or a bare domain.
    pub(super) jid: Arc<str>,
    /// None removes the affiliation.
    pub(super) affiliation: Option<Affiliation>,
    /// The reserved nickname that an owner, admin or member gets, Some(None) to release it, or None to keep it.
    pub(super) nick: Option<Option<Arc<str>>>,
    pub(super) reason: Option<Arc<str>>,
    /// Whether the address is an account of this server.
    pub(super) local: bool,
}

impl AffiliationItem {
    /// The reserved nickname that the item leaves its address with, or None when the item keeps the one it has. An
    /// affiliation that cannot hold a nickname leaves none.
    fn reservation(&self) -> Option<Option<&Arc<str>>> {
        if may_reserve_nick(self.affiliation) {
            self.nick.as_ref().map(Option::as_ref)
        } else {
            Some(None)
        }
    }
}

/// One entry of an affiliation list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct AffiliationEntry {
    pub(super) jid: Arc<str>,
    pub(super) nick: Option<Arc<str>>,
    pub(super) reason: Option<Arc<str>>,
}

/// The item that the error reply to a refused `muc#admin` set names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum RefusedItem {
    Role(RoleItem),
    Affiliation(AffiliationItem),
}

/// Why the room removed an occupant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Removal {
    Kicked,
    Banned,
    /// The occupant lost its affiliation in a members-only room.
    Unaffiliated,
    /// The room became members-only and the occupant has no affiliation.
    MembersOnly,
}

impl From<Removal> for DepartureReason {
    fn from(removal: Removal) -> Self {
        match removal {
            Removal::Kicked => Self::Kicked,
            Removal::Banned => Self::Banned,
            Removal::Unaffiliated => Self::Unaffiliated,
            Removal::MembersOnly => Self::MembersOnly,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum InfoTarget {
    Room,
    RoomItems,
    /// The sender's own reserved nickname.
    ReservedNick,
}

/// An IQ request to the occupant `nick`, which the room forwards with `id`.
pub(super) struct Forward<A: ChunkAllocator> {
    pub(super) nick: Arc<str>,
    pub(super) id: ForwardId,
    /// The request goes to the occupant's bare JID, which its server answers.
    pub(super) bare: bool,
    /// The request is an XMPP ping, which the room answers itself when a session pings its own occupant.
    pub(super) ping: bool,
    /// The bounded copy of the request.
    pub(super) request: RoutedStanza<A>,
}

impl<A: ChunkAllocator> Command<A> {
    /// The bytes this command keeps queued: a fixed cost, its strings and any stanza it holds.
    pub(super) fn queued_bytes(&self) -> usize {
        let request = self.request.as_ref().map_or(0, |request| {
            len(request.id.as_deref())
                + len(request.nick.as_deref())
                + request.real.len()
                + len(request.lang.as_deref())
        });
        let kind = match &self.kind {
            CommandKind::Join {
                nick,
                presence,
                password,
                ..
            } => nick.len() + presence.len() + password.as_ref().map_or(0, RoomSecret::len),
            CommandKind::Presence { nick, presence, .. } => nick.len() + presence.len(),
            CommandKind::Leave { status } => len(status.as_deref()),
            CommandKind::Groupchat { message, history } => {
                message.reserved_bytes() + history.as_ref().map_or(0, |history| history.xml.len())
            }
            CommandKind::Subject {
                subject, message, ..
            } => subject.len() + message.reserved_bytes(),
            CommandKind::Private { nick, message } => nick.len() + message.reserved_bytes(),
            CommandKind::Forward(forward) => forward.nick.len() + forward.request.reserved_bytes(),
            CommandKind::Owner(OwnerRequest::Submit(Some(submission))) => submission.text_bytes(),
            CommandKind::Owner(OwnerRequest::Destroy { alternate, reason }) => {
                len(alternate.as_deref()) + len(reason.as_deref())
            }
            CommandKind::Roles(items) => items
                .iter()
                .map(|item| size_of::<RoleItem>() + item.nick.len() + len(item.reason.as_deref()))
                .sum(),
            CommandKind::Affiliations { items, .. } => items
                .iter()
                .map(|item| {
                    size_of::<AffiliationItem>()
                        + item.jid.len()
                        + len(item.nick.as_ref().and_then(Option::as_deref))
                        + len(item.reason.as_deref())
                })
                .sum(),
            CommandKind::RoleList { page, .. } | CommandKind::AffiliationList { page, .. } => {
                page.uid_len()
            }
            CommandKind::Voice(VoiceRequest::Decide { nick, jid, .. })
            | CommandKind::RegisterDecision {
                decision: Decision { nick, jid, .. },
                ..
            } => nick.len() + jid.len(),
            CommandKind::Invite { invites, .. } => invites
                .iter()
                .map(|invite| {
                    size_of::<Invitation>()
                        + invite.to.len()
                        + len(invite.reason.as_deref())
                        + len(invite.continues.as_ref().and_then(Option::as_deref))
                })
                .sum(),
            CommandKind::Decline { to, reason } => to.len() + len(reason.as_deref()),
            CommandKind::Register {
                request: RegisterRequest::Reserve { nick },
                ..
            } => nick.len(),
            CommandKind::Owner(_)
            | CommandKind::Info(_)
            | CommandKind::Undeliverable { .. }
            | CommandKind::Bounced
            | CommandKind::Voice(_)
            | CommandKind::Register { .. }
            | CommandKind::Wake => 0,
        };
        COMMAND_BYTES + request + self.real.len() + kind
    }
}

fn len(text: Option<&str>) -> usize {
    text.map_or(0, str::len)
}

impl<A: ChunkAllocator> CommandKind<A> {
    /// The answer for a room that has no registry entry or is in phase `Absent`.
    /// None when the command needs no answer or creates the room.
    pub(super) fn missing_reply(&self) -> Option<Reply> {
        match self {
            Self::Presence { .. } => Some(Reply::NotJoined),
            Self::Owner(_)
            | Self::Groupchat { .. }
            | Self::Subject { .. }
            | Self::Private { .. }
            | Self::Info(_)
            | Self::Forward(_)
            | Self::Roles(_)
            | Self::RoleList { .. }
            | Self::Affiliations { .. }
            | Self::AffiliationList { .. }
            | Self::Voice(_)
            | Self::Invite { .. }
            | Self::Decline { .. }
            | Self::Register { .. }
            | Self::RegisterDecision { .. } => Some(Reply::ItemNotFound),
            Self::Join { .. }
            | Self::Leave { .. }
            | Self::Undeliverable { .. }
            | Self::Bounced
            | Self::Wake => None,
        }
    }
}

/// One stanza to the sender, named by its cause. The renderer picks the stanza type and error class.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Reply {
    /// Unavailable presence from the occupant JID with status 110, 307 and 333.
    NotJoined,
    ItemNotFound,
    Conflict,
    JidMalformed,
    NotAcceptable,
    /// The join to a protected room gave no password or a wrong one.
    NotAuthorized,
    /// The join to a members-only room came from a user without an affiliation.
    MembersOnly,
    /// A user without a reserved nickname asked to release it.
    RegistrationRequired,
    /// A private message from a sender that holds no visit.
    NotOccupant,
    Forbidden,
    /// The role of an owner or admin cannot change that way, or the affiliation change is not permitted.
    NotAllowed,
    BadRequest,
    /// The room is at its capacity.
    RoomFull,
    /// A place limit refused the join, or the room holds as many forwarded requests as it may.
    ResourceConstraint,
    /// The change could not be stored, so the room did not make it.
    StorageFailed,
    /// An empty IQ result.
    Done,
    /// An IQ result with the configuration form, which shows `config` as the current values.
    Configuration {
        config: RoomConfig,
        limits: Limits,
    },
    /// A `disco#info` result with the room's identity, features and room information.
    RoomInfo(RoomInfo),
    /// An empty `disco#items` result for the room.
    RoomItems,
    /// A `disco#info` result with the sender's reserved nickname, if any.
    ReservedNick(Option<Arc<str>>),
    /// A `jabber:iq:register` result with the form that asks for a nickname.
    RegistrationForm,
    /// A `jabber:iq:register` result with the sender's reserved nickname.
    Registered(Arc<str>),
    /// A `muc#admin` result with one page of a role list.
    RoleList(ListPage<Member>),
    /// A `muc#admin` result with one page of the addresses that hold `affiliation`.
    AffiliationList {
        affiliation: Affiliation,
        page: ListPage<AffiliationEntry>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Change {
    None,
    Created,
    Joined,
    Updated,
    Renamed,
    Left,
    Removed,
    Unlocked,
    Configured,
    Cancelled,
    Destroyed,
    Subject,
    Moderated,
}

/// One visit, as the event sees it.
#[derive(Clone, Debug)]
pub(super) struct Occupant {
    pub(super) member: Member,
    pub(super) visit: u64,
}

/// One session whose role or affiliation a request changed, with the reason the request gave.
#[derive(Clone, Debug)]
pub(super) struct Regrade {
    pub(super) occupant: Occupant,
    pub(super) reason: Option<Arc<str>>,
}

/// One session that the room removed, with the reason the request gave.
#[derive(Clone, Debug)]
pub(super) struct Removed {
    pub(super) occupant: Occupant,
    pub(super) reason: Option<Arc<str>>,
    pub(super) removal: Removal,
}

/// The presence of one occupant as the room publishes it to each of `targets` but `skip`: a session of the occupant in
/// `own` gets its own presence with status 110, and any other target gets `shown`, or nothing when it is None.
#[derive(Clone, Debug)]
pub(super) struct Publicised {
    pub(super) shown: Option<Occupant>,
    pub(super) own: Vec<Occupant>,
    pub(super) skip: Option<u64>,
    pub(super) targets: Targets,
}

/// What the room tells its occupants. Membership lists are the ones the event applies to.
pub(super) enum Event<A: ChunkAllocator> {
    /// To the joiner: the presence of every shown row in `members`, the joiner's own, each of `history` oldest first
    /// and the subject, which is unset when None. `whois` decides which real JIDs the joiner sees.
    /// To each of `targets`: the joiner's presence.
    /// `members` and `targets` do not contain the joiner.
    Joined {
        joiner: Occupant,
        created: bool,
        members: Arc<Vec<Member>>,
        history: Vec<Arc<HistoryEntry>>,
        subject: Option<Arc<Subject>>,
        targets: Targets,
        whois: Whois,
    },
    /// To the joiner, a new session of an occupant that may already have others: the room state as `Joined` sends it,
    /// without the rows of the joiner's nick. Then `update`, which skips the joiner.
    Resynced {
        joiner: Occupant,
        members: Arc<Vec<Member>>,
        history: Vec<Arc<HistoryEntry>>,
        subject: Option<Arc<Subject>>,
        update: Option<Publicised>,
        whois: Whois,
    },
    /// A changed presence of a session.
    Updated(Publicised),
    /// To each of `targets`, the renamed occupant included: the unavailable presence of nick `old`,
    /// then the available presence of the new nick. Neither ends the visit.
    /// `welcome` is set for a join under another nick: the renamed occupant then gets the room state as `Joined` sends it,
    /// with `history` and `subject`.
    Renamed {
        old: Arc<str>,
        occupant: Occupant,
        targets: Targets,
        welcome: Option<Arc<Vec<Member>>>,
        history: Vec<Arc<HistoryEntry>>,
        subject: Option<Arc<Subject>>,
        whois: Whois,
    },
    /// A session that moved from the occupant `old` to another occupant, when either has other sessions. To the mover:
    /// the unavailable presence of `joined` as a leave sends it, when set, then the unavailable presence of `old` with
    /// statuses 303 and 110 and its new nick, which every other target of `entered` gets as a leave sends it when
    /// `vacated`, then its own presence. Then `entered` publishes the occupant it joined and `left` the occupant it
    /// left, whose presence the mover gets either way. `joined` is the shown session of an occupant that already had
    /// sessions, as it was before the move. `welcome` is set for a join under another nick, as for `Renamed`.
    Moved {
        old: Arc<str>,
        mover: Occupant,
        joined: Option<Occupant>,
        vacated: bool,
        entered: Publicised,
        left: Option<Publicised>,
        welcome: Option<Arc<Vec<Member>>>,
        history: Vec<Arc<HistoryEntry>>,
        subject: Option<Arc<Subject>>,
        whois: Whois,
    },
    /// To the leaver when `notify_leaver`, and to each of `targets`, which no longer holds the leaver.
    /// `destroyed` is set when this leave emptied a locked room, which the leaver is told with the destroy form.
    /// `failed` is set when a delivery problem ended the visit, which status 333 tells everyone.
    /// `whois` decides whether the leaver sees its own real JID.
    /// `remaining` publishes the leaver's occupant when it keeps other sessions and its shown session changed; then
    /// `targets` is empty.
    Departed {
        leaver: Occupant,
        status: Option<Arc<str>>,
        notify_leaver: bool,
        destroyed: bool,
        failed: bool,
        targets: Targets,
        whois: Whois,
        remaining: Option<Publicised>,
    },
    /// To each of `kicked` before the reply: its own unavailable presence, from its row as it was before the removal.
    /// After the reply, to each of `targets`, which no longer holds the kicked: the unavailable presence of each shown
    /// session of `kicked`, then the current presence of each shown session of `regraded`, which every session of its
    /// occupant gets as its own presence. Both lists hold every session of the occupants they name. `actor` is the
    /// requester's nick when it is in the room. `whois` decides whether a kicked occupant sees its own real JID.
    Moderated {
        kicked: Vec<Removed>,
        regraded: Vec<Regrade>,
        actor: Option<Arc<str>>,
        targets: Targets,
        whois: Whois,
    },
    /// To each of `removed` before the reply: its own unavailable presence. After the reply, to every visit in
    /// `targets`, which no longer holds the removed: the unavailable presence of each shown session of `removed`, then
    /// the status-only notice of `changes`. `targets` and `whois` show real JIDs as the room did before the change.
    Configured {
        changes: Changes,
        removed: Vec<Removed>,
        targets: Targets,
        whois: Whois,
    },
    /// To every visit in `targets`, from its own row in `members`, with the alternate venue and reason when given.
    Destroyed {
        members: Arc<Vec<Member>>,
        targets: Targets,
        alternate: Option<Box<str>>,
        reason: Option<Box<str>>,
    },
    /// To every visit in `targets`, from its own row in `members`: the end of its visit because the server stops.
    Closed {
        members: Arc<Vec<Member>>,
        targets: Targets,
    },
    /// To every visit in `targets`, the sender included.
    Message {
        nick: Arc<str>,
        message: Arc<Payload<A>>,
        targets: Targets,
    },
    /// To each session in `to`, from the occupant JID of `from_nick`.
    Private {
        from_nick: Arc<str>,
        to: Vec<Target>,
        message: Payload<A>,
    },
    /// To `to` only, or to its bare JID when `bare`: `request` from the occupant JID of `from_nick`, with `id`.
    Forward {
        from_nick: Arc<str>,
        to: Target,
        bare: bool,
        id: ForwardId,
        request: Payload<A>,
    },
    /// To each of `moderators`, from the room: the form that approves voice for the visitor `nick` with real JID
    /// `real`.
    VoiceAsked {
        nick: Arc<str>,
        real: Arc<str>,
        moderators: Vec<Target>,
    },
    /// To each of `approvers`, from the room: the form that makes `requester`, a bare JID, a member with the reserved
    /// nickname `nick`.
    RegistrationAsked {
        nick: Arc<str>,
        requester: Arc<str>,
        approvers: Vec<Target>,
    },
    /// To `inviter`, a bare JID, from the room: the decline of `invitee`, a bare JID.
    Declined {
        invitee: Arc<str>,
        inviter: Arc<str>,
        reason: Option<Arc<str>>,
    },
}

/// To the bare JID of each of `invites` in turn, from the room: an invitation from `inviter`, a bare JID, with
/// `password` when the room is protected.
pub(super) struct Invited {
    pub(super) inviter: Arc<str>,
    pub(super) invites: Vec<Invitation>,
    pub(super) password: Option<RoomSecret>,
}

/// What one command asks the renderer to deliver.
pub(super) struct Output<A: ChunkAllocator> {
    pub(super) reply: Option<Reply>,
    /// The item that the error reply carries.
    pub(super) refused: Option<RefusedItem>,
    /// Moved from the command unchanged.
    pub(super) request: Option<Request>,
    /// The sender's visit number before the command ran.
    pub(super) visit: Option<u64>,
    pub(super) event: Option<Event<A>>,
    /// Apart from `event`, because one change of the lists can tell the occupants and invite new members.
    pub(super) invited: Option<Invited>,
    pub(super) lapsed: Option<Lapsed>,
}

impl<A: ChunkAllocator> Output<A> {
    pub(super) fn is_empty(&self) -> bool {
        self.reply.is_none()
            && self.event.is_none()
            && self.invited.is_none()
            && self.lapsed.is_none()
    }
}

pub(super) struct Outcome<A: ChunkAllocator> {
    pub(super) change: Change,
    pub(super) occupants: usize,
    pub(super) output: Output<A>,
}

impl<A: ChunkAllocator> Outcome<A> {
    fn lapsing(mut self, lapsed: Option<Lapsed>) -> Self {
        self.output.lapsed = lapsed;
        self
    }

    fn inviting(mut self, invited: Option<Invited>) -> Self {
        self.output.invited = invited;
        self
    }
}

/// One stanza for one recipient.
pub(super) struct Outgoing<A: ChunkAllocator> {
    pub(super) stanza: RoutedStanza<A>,
    /// The recipient's full JID.
    pub(super) recipient: Arc<str>,
    /// The recipient's visit number, or `NO_VISIT` for a sender that holds no visit.
    pub(super) visit: u64,
}

/// Yields the stanzas of one output in delivery order and builds each one when it is asked for.
pub(super) trait Source<A: ChunkAllocator> {
    /// May skip, without building, the visits in `gone`, which a send found gone earlier in this step.
    fn next(&mut self, gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>>;

    /// Every stanza goes to the same recipient, so the actor drops the source once that recipient is gone.
    fn single_recipient(&self) -> bool {
        false
    }
}

pub(super) trait Render<A: ChunkAllocator>: Send + Sync {
    /// Turns one output into sources in delivery order: the joiner's view, the broadcast, the reply.
    /// `room` is the room's bare JID.
    fn sources(
        &self,
        room: &Arc<str>,
        sender: &Arc<dyn ServiceSender<A>>,
        output: Output<A>,
        into: &mut Vec<Box<dyn Source<A>>>,
    );
}

struct Availability {
    xml: Arc<str>,
    priority: i8,
}

struct Ctx<'a> {
    limits: &'a Limits,
    /// The invitations that the budgets of the room and the sender both cover for this command, already taken from the
    /// sender's.
    granted: usize,
    wall: SystemTime,
    now: Instant,
}

impl Ctx<'_> {
    fn outcome<A: ChunkAllocator>(reply: Option<Reply>, event: Option<Event<A>>) -> Outcome<A> {
        Outcome {
            change: Change::None,
            occupants: 0,
            output: Output {
                reply,
                refused: None,
                request: None,
                visit: None,
                event,
                invited: None,
                lapsed: None,
            },
        }
    }

    fn answer<A: ChunkAllocator>(self, reply: Reply) -> Outcome<A> {
        Self::outcome(Some(reply), None)
    }

    fn quiet<A: ChunkAllocator>(self) -> Outcome<A> {
        Self::outcome(None, None)
    }

    /// Tells the occupants `event`, then answers the sender with `reply`.
    fn changed<A: ChunkAllocator>(
        self,
        change: Change,
        event: Event<A>,
        reply: Reply,
    ) -> Outcome<A> {
        Outcome {
            change,
            ..Self::outcome(Some(reply), Some(event))
        }
    }

    fn told<A: ChunkAllocator>(self, change: Change, event: Event<A>) -> Outcome<A> {
        Outcome {
            change,
            ..Self::outcome(None, Some(event))
        }
    }
}

fn default_role(affiliation: Option<Affiliation>, moderated: bool) -> Role {
    match affiliation {
        Some(Affiliation::Owner | Affiliation::Admin) => Role::Moderator,
        Some(Affiliation::Member) => Role::Participant,
        Some(Affiliation::Outcast) | None if moderated => Role::Visitor,
        Some(Affiliation::Outcast) | None => Role::Participant,
    }
}

/// Whether `affiliation` is admin or owner, which administers the room.
fn administers(affiliation: Option<Affiliation>) -> bool {
    matches!(affiliation, Some(Affiliation::Owner | Affiliation::Admin))
}

/// Whether a user with `affiliation` can hold a reserved nickname.
pub(super) fn may_reserve_nick(affiliation: Option<Affiliation>) -> bool {
    matches!(
        affiliation,
        Some(Affiliation::Owner | Affiliation::Admin | Affiliation::Member)
    )
}

/// The targets of the visits whose member `wanted` picks, in join order.
fn targets_of(
    members: &[Member],
    targets: &[Target],
    wanted: impl Fn(&Member) -> bool,
) -> Vec<Target> {
    members
        .iter()
        .zip(targets)
        .filter(|(member, target)| member.real == target.real && wanted(member))
        .map(|(_, target)| target.clone())
        .collect()
}

pub(super) fn bare_jid(full: &str) -> &str {
    full.split_once('/').map_or(full, |(bare, _)| bare)
}

pub(super) fn domain_of(full: &str) -> &str {
    let bare = bare_jid(full);
    bare.split_once('@').map_or(bare, |(_, domain)| domain)
}

impl Room {
    pub(super) fn new(
        id: &str,
        numbers: Arc<VisitNumbers>,
        visitors: Arc<Visitors>,
        pending: Arc<PlMutex<PendingIqs>>,
        listing: Arc<Listing>,
        metrics: Arc<MucMetrics>,
    ) -> Self {
        Self {
            id: id.into(),
            phase: Phase::Absent,
            affiliations: Affiliations::default(),
            holder: Holder::default(),
            visits: HashMap::new(),
            nicks: HashMap::new(),
            members: Arc::default(),
            targets: Arc::default(),
            config: RoomConfig::default(),
            subject: None,
            history: History::default(),
            remembered: RememberedRoles::default(),
            invitations: Invitations::default(),
            requesters: Requesters::default(),
            writers: Writers::default(),
            numbers,
            visitors,
            pending,
            listing,
            metrics,
        }
    }

    /// Opens an absent room with the state that `dormant` kept, without visits.
    pub(super) fn wake(&mut self, dormant: DormantRoom) {
        let DormantRoom {
            affiliations,
            holder,
            config,
            subject,
            history,
            remembered,
            invitations,
            requesters,
            writers,
        } = dormant;
        self.phase = Phase::Open;
        self.affiliations = affiliations;
        self.holder = holder;
        self.config = config;
        self.subject = subject;
        self.history = history;
        self.remembered = remembered;
        self.invitations = invitations;
        self.requesters = requesters;
        self.writers = writers;
    }

    pub(super) fn id(&self) -> &str {
        &self.id
    }

    pub(super) fn is_vacant(&self) -> bool {
        self.visits.is_empty()
    }

    /// Moves out what a persistent room without visits keeps at `now`, which leaves the room absent but still listed.
    /// None for any other room.
    pub(super) fn take_dormant(&mut self, now: Instant) -> Option<DormantRoom> {
        if !self.config.persistent || !self.visits.is_empty() || self.owner_jid().is_none() {
            return None;
        }
        self.phase = Phase::Absent;
        self.writers.expire(now);
        Some(DormantRoom {
            affiliations: std::mem::take(&mut self.affiliations),
            holder: std::mem::take(&mut self.holder),
            config: std::mem::take(&mut self.config),
            subject: self.subject.take(),
            history: std::mem::take(&mut self.history),
            remembered: std::mem::take(&mut self.remembered),
            invitations: std::mem::take(&mut self.invitations),
            requesters: std::mem::take(&mut self.requesters),
            writers: std::mem::take(&mut self.writers),
        })
    }

    /// The first owner in byte order of the address.
    pub(super) fn owner_jid(&self) -> Option<&str> {
        self.affiliations.first_owner()
    }

    /// The owners in byte order of the address.
    pub(super) fn owners(&self) -> impl Iterator<Item = &str> + Clone {
        self.affiliations.owners()
    }

    /// The creator key the room counts against, empty while the room is absent.
    pub(super) fn holder(&self) -> &str {
        self.holder.key()
    }

    /// Whether the room may become persistent: every owner is a local account, and a local account holds it.
    fn may_persist(&self) -> bool {
        self.holder.is_local() && self.affiliations.owners_are_local()
    }

    fn is_listed(&self) -> bool {
        self.phase == Phase::Open && self.config.public
    }

    /// Takes the room out of the listing, for an actor that ends without resetting the room.
    pub(super) fn unlist(&self) {
        if self.is_listed() {
            self.listing.remove(&self.id);
        }
    }

    /// Applies one command at wall-clock time `wall` and monotonic time `now`. `granted` is what
    /// [`Self::take_invitations`] returned for it.
    /// A refused admission leaves the room and the visit numbers unchanged.
    pub(super) fn apply<A: ChunkAllocator>(
        &mut self,
        command: Command<A>,
        limits: &Limits,
        granted: usize,
        wall: SystemTime,
        now: Instant,
    ) -> Outcome<A> {
        let Command {
            mut request,
            real,
            kind,
            charge,
        } = command;
        let visit = self.visits.get(&*real).map(|visit| visit.number);
        let id = request.as_ref().and_then(|request| request.id.as_deref());
        let ctx = Ctx {
            limits,
            granted,
            wall,
            now,
        };
        let mut outcome =
            if self.phase == Phase::Absent && !matches!(kind, CommandKind::Join { .. }) {
                match kind.missing_reply() {
                    Some(reply) => ctx.answer(reply),
                    None => ctx.quiet(),
                }
            } else {
                match kind {
                    CommandKind::Join {
                        nick,
                        presence,
                        priority,
                        remote,
                        history,
                        password,
                    } => self.join(
                        ctx,
                        real,
                        nick,
                        Availability {
                            xml: presence,
                            priority,
                        },
                        remote,
                        &history,
                        password.as_ref(),
                    ),
                    CommandKind::Presence {
                        nick,
                        presence,
                        priority,
                        usable,
                    } => {
                        let availability = Availability {
                            xml: presence,
                            priority,
                        };
                        self.presence(ctx, &real, nick, availability, usable)
                    }
                    CommandKind::Leave { status } => self.leave(ctx, &real, status),
                    CommandKind::Owner(request) => self.owner(ctx, &real, request),
                    CommandKind::Groupchat { message, history } => {
                        self.groupchat(ctx, &real, message, history, id, charge)
                    }
                    CommandKind::Subject {
                        remote,
                        subject,
                        message,
                    } => self.change_subject(ctx, &real, remote, subject, message, charge),
                    CommandKind::Private { nick, message } => {
                        self.private(ctx, &real, &nick, message, charge)
                    }
                    CommandKind::Info(target) => self.info(ctx, &real, target),
                    CommandKind::Forward(forward) => {
                        self.forward(ctx, real, forward, charge, request.as_mut())
                    }
                    CommandKind::Undeliverable { visit } => self.undeliverable(ctx, &real, visit),
                    CommandKind::Bounced => self.bounced(ctx, &real),
                    CommandKind::Roles(items) => self.moderate(ctx, &real, items),
                    CommandKind::RoleList { role, page } => self.role_list(ctx, &real, role, &page),
                    CommandKind::Affiliations { items, .. } => {
                        self.change_affiliations(ctx, &real, items)
                    }
                    CommandKind::AffiliationList { affiliation, page } => {
                        self.affiliation_list(ctx, &real, affiliation, &page)
                    }
                    CommandKind::Voice(request) => self.voice(ctx, &real, request),
                    CommandKind::Invite { invites, .. } => self.invite(ctx, &real, invites),
                    CommandKind::Decline { to, reason } => self.decline(ctx, &real, to, reason),
                    CommandKind::Register { remote, request } => {
                        self.register(ctx, &real, remote, &request)
                    }
                    CommandKind::RegisterDecision {
                        decision, local, ..
                    } => {
                        let outcome = self.decide_registration(ctx, &real, &decision, local);
                        if outcome.output.reply.is_none() {
                            // The invitation that an approval sends must not carry the ID of the approver's message.
                            request = None;
                        }
                        outcome
                    }
                    CommandKind::Wake => ctx.quiet(),
                }
            };
        outcome.occupants = self.occupants();
        outcome.output.request = request;
        outcome.output.visit = visit;
        outcome
    }

    /// The stored change that `command` needs before it applies at wall-clock time `wall` and monotonic time `now`: a
    /// persistent room stores every accepted change of its settings, subject, owners, lists or reserved nicknames, stores
    /// its lists whole when it becomes persistent, and deletes its record and lists when it ends or stops being
    /// persistent. Runs the checks that applying with the same `granted` and times runs, so a command that would be
    /// refused needs no write.
    pub(super) fn pending_write<A: ChunkAllocator>(
        &self,
        command: &Command<A>,
        limits: &Limits,
        granted: usize,
        wall: SystemTime,
        now: Instant,
    ) -> Option<RoomWrite> {
        if self.phase == Phase::Absent {
            return None;
        }
        let real = &*command.real;
        match &command.kind {
            CommandKind::Owner(request) if self.is_owner(bare_jid(real)) => match request {
                OwnerRequest::Submit(Some(submission))
                    if self.config.persistent || submission.persistent == Some(true) =>
                {
                    let (config, _) = self
                        .config
                        .apply(submission, limits, self.may_persist())
                        .ok()?;
                    if !config.persistent {
                        return Some(RoomWrite::Delete);
                    }
                    if config == self.config {
                        return None;
                    }
                    let lists = (!self.config.persistent)
                        .then(|| StoredLists::Replace(self.affiliations.rows().collect()));
                    self.record(&config, self.subject.as_deref(), lists)
                }
                OwnerRequest::Destroy { .. } if self.config.persistent => Some(RoomWrite::Delete),
                _ => None,
            },
            CommandKind::Subject {
                remote, subject, ..
            } if self.config.persistent => {
                let changer = self.subject_changer(real, *remote, now).ok()?;
                let subject = Subject {
                    xml: Arc::clone(subject),
                    nick: Arc::clone(&changer.nick),
                    stamp: wall,
                };
                self.record(&self.config, Some(&subject), None)
            }
            CommandKind::Affiliations { items, .. } if self.config.persistent => {
                self.accepted_write(real, items, limits)
            }
            CommandKind::Register { remote, request } if self.config.persistent => {
                self.registration_write(real, *remote, request, limits, now)
            }
            CommandKind::RegisterDecision {
                decision, local, ..
            } if self.config.persistent => {
                let member = self.approved_member(real, decision, *local).ok()?;
                self.accepted_write(real, std::slice::from_ref(&member), limits)
            }
            CommandKind::Invite { invites, .. }
                if self.config.persistent && granted >= invites.len() =>
            {
                let members = self.invitation_check(real, invites, limits, now).ok()?;
                let (put, delete) = self.affiliation_rows(&members);
                (!put.is_empty() || !delete.is_empty())
                    .then_some(RoomWrite::Affiliations { put, delete })
            }
            _ => None,
        }
    }

    /// The write that stores the affiliation set `items` from `real`, or None when the room refuses it or it changes
    /// nothing.
    fn accepted_write(
        &self,
        real: &str,
        items: &[AffiliationItem],
        limits: &Limits,
    ) -> Option<RoomWrite> {
        if self.affiliation_refusal(real, items, limits).is_some() {
            return None;
        }
        self.affiliation_write(items)
    }

    /// The write that stores what the accepted set `items` changes, or None when it changes nothing.
    fn affiliation_write(&self, items: &[AffiliationItem]) -> Option<RoomWrite> {
        let (put, delete) = self.affiliation_rows(items);
        match self.affiliations.next_owners(items) {
            Some(owners) => Some(RoomWrite::Put {
                record: Zeroizing::new(record::encode(
                    owners.into_iter(),
                    self.holder.key(),
                    &self.config,
                    self.subject.as_deref(),
                )),
                lists: Some(StoredLists::Change { put, delete }),
            }),
            None if put.is_empty() && delete.is_empty() => None,
            None => Some(RoomWrite::Affiliations { put, delete }),
        }
    }

    /// The write that stores the record of a persistent room as it is, or None for any other room.
    pub(super) fn record_write(&self) -> Option<RoomWrite> {
        if !self.config.persistent {
            return None;
        }
        self.record(&self.config, self.subject.as_deref(), None)
    }

    fn record(
        &self,
        config: &RoomConfig,
        subject: Option<&Subject>,
        lists: Option<StoredLists>,
    ) -> Option<RoomWrite> {
        self.owner_jid()?;
        Some(RoomWrite::Put {
            record: Zeroizing::new(record::encode(
                self.affiliations.owners_with_nicks(),
                self.holder.key(),
                config,
                subject,
            )),
            lists,
        })
    }

    /// Answers the sender of `command` with `reply` and leaves the room as it is.
    pub(super) fn refuse<A: ChunkAllocator>(&self, command: Command<A>, reply: Reply) -> Output<A> {
        Output {
            reply: Some(reply),
            refused: None,
            visit: self.visits.get(&*command.real).map(|visit| visit.number),
            request: command.request,
            event: None,
            invited: None,
            lapsed: None,
        }
    }

    fn is_owner(&self, bare: &str) -> bool {
        self.affiliations.own(bare) == Some(Affiliation::Owner)
    }

    /// Whether another user than that of `real` holds `nick` in the room or reserved it.
    fn is_nick_taken(&self, nick: &str, real: &str) -> bool {
        let bare = bare_jid(real);
        self.nicks
            .get(nick)
            .is_some_and(|holder| bare_jid(holder) != bare)
            || self
                .affiliations
                .reserved_by(nick)
                .is_some_and(|holder| holder != bare)
    }

    /// Refuses a banned user, then a user without an affiliation in a members-only room, before the password, and
    /// checks the password of a new visit before any check whose answer shows who is in the room.
    #[expect(
        clippy::too_many_arguments,
        reason = "Each part of a join command feeds a different entry check."
    )]
    fn join<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: Arc<str>,
        nick: Arc<str>,
        availability: Availability,
        remote: bool,
        history: &HistoryRequest,
        password: Option<&RoomSecret>,
    ) -> Outcome<A> {
        if self.phase == Phase::Absent {
            return self.admit(ctx, real, nick, availability, remote, history);
        }
        let affiliation = self.affiliations.of(bare_jid(&real));
        if self.phase == Phase::Locked && affiliation != Some(Affiliation::Owner) {
            return self.refuse_join(ctx, JoinOutcome::Locked, Reply::ItemNotFound);
        }
        if let Some(visit) = self.visits.get(&*real) {
            return if visit.nick == nick {
                self.resync(ctx, &real, availability, history)
            } else {
                self.rename(ctx, &real, nick, availability, Some(history))
            };
        }
        if affiliation == Some(Affiliation::Outcast) {
            return self.refuse_join(ctx, JoinOutcome::Banned, Reply::Forbidden);
        }
        if self.config.membersonly && affiliation.is_none() {
            return self.refuse_join(ctx, JoinOutcome::MembersOnly, Reply::MembersOnly);
        }
        if self.config.password_protected
            && !password.is_some_and(|offered| self.config.secret.matches(offered))
        {
            return self.refuse_join(ctx, JoinOutcome::Password, Reply::NotAuthorized);
        }
        if self.is_nick_taken(&nick, &real) {
            return self.refuse_join(ctx, JoinOutcome::NicknameConflict, Reply::Conflict);
        }
        let headroom = if administers(affiliation) {
            OWNER_HEADROOM
        } else {
            0
        };
        let capacity = self.config.capacity(ctx.limits.max_occupants_per_room);
        if self.visits.len() >= capacity + headroom {
            return self.refuse_join(ctx, JoinOutcome::RoomFull, Reply::RoomFull);
        }
        self.admit(ctx, real, nick, availability, remote, history)
    }

    fn refuse_join<A: ChunkAllocator>(
        &self,
        ctx: Ctx<'_>,
        outcome: JoinOutcome,
        reply: Reply,
    ) -> Outcome<A> {
        self.metrics.join(outcome);
        ctx.answer(reply)
    }

    /// The history that the visit of `real` gets when it joins now, as the join's `request` and the room limit allow,
    /// and the stored subject. Starts the grace of the visit when there is either: an error that answers a replay would
    /// otherwise end every new visit of a user who blocked an author.
    fn replay(
        &mut self,
        ctx: &Ctx<'_>,
        real: &str,
        request: &HistoryRequest,
    ) -> (Vec<Arc<HistoryEntry>>, Option<Arc<Subject>>) {
        let max = self.config.max_history(ctx.limits.max_history_messages);
        let history = self.history.select(request, max, ctx.wall, real);
        let subject = self.subject.clone();
        if (!history.is_empty() || subject.is_some())
            && let Some(visit) = self.visits.get_mut(real)
        {
            visit.grace_from = Some(ctx.now);
        }
        (history, subject)
    }

    /// Adds a visit, which creates the room when it is absent and joins the occupant of `nick` when there is one.
    fn admit<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: Arc<str>,
        nick: Arc<str>,
        availability: Availability,
        remote: bool,
        history: &HistoryRequest,
    ) -> Outcome<A> {
        let Some(visit_hold) = self.visitors.acquire(&real, remote) else {
            return self.refuse_join(ctx, JoinOutcome::VisitLimit, Reply::ResourceConstraint);
        };
        let created = self.phase == Phase::Absent;
        let before = self.shown_visit(&nick);
        let members = Arc::clone(&self.members);
        let targets = Arc::clone(&self.targets);
        if created {
            self.phase = Phase::Locked;
            self.affiliations = Affiliations::with_owner(bare_jid(&real).into(), !remote);
            self.holder = Holder::of(&real, remote);
        }
        let joiner = self.add_visit(real, nick, availability, visit_hold);
        let (history, subject) = self.replay(&ctx, &joiner.member.real, history);
        self.metrics.join(JoinOutcome::Admitted);
        let whois = self.config.whois;
        if before.is_some() {
            let skip = Some(joiner.visit);
            let update = self.publicised(&joiner.member.nick, before, joiner.visit, skip);
            let event = Event::Resynced {
                joiner,
                members: Arc::clone(&self.members),
                history,
                subject,
                update: Some(update),
                whois,
            };
            return ctx.told(Change::Joined, event);
        }
        let change = if created {
            Change::Created
        } else {
            Change::Joined
        };
        ctx.told(
            change,
            Event::Joined {
                joiner,
                created,
                members,
                history,
                subject,
                targets,
                whois,
            },
        )
    }

    fn resync<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        availability: Availability,
        history: &HistoryRequest,
    ) -> Outcome<A> {
        let Some(kept) = self.occupant(real) else {
            return ctx.quiet();
        };
        let (change, joiner, update) = if kept.member.presence == availability.xml {
            (Change::None, kept, None)
        } else {
            let before = self.shown_visit(&kept.member.nick);
            let Some(joiner) = self.replace_presence(real, availability) else {
                return ctx.quiet();
            };
            let skip = Some(joiner.visit);
            let update = self.publicised(&joiner.member.nick, before, joiner.visit, skip);
            (Change::Updated, joiner, Some(update))
        };
        let members = Arc::clone(&self.members);
        let (history, subject) = self.replay(&ctx, real, history);
        ctx.told(
            change,
            Event::Resynced {
                joiner,
                members,
                history,
                subject,
                update,
                whois: self.config.whois,
            },
        )
    }

    fn occupant(&self, real: &str) -> Option<Occupant> {
        let visit = self.visits.get(real)?.number;
        let member = self.row(real)?;
        Some(Occupant {
            member: member.clone(),
            visit,
        })
    }

    fn row(&self, real: &str) -> Option<&Member> {
        self.members.iter().find(|member| &*member.real == real)
    }

    fn shown_visit(&self, nick: &str) -> Option<u64> {
        let real = self.nicks.get(nick)?;
        Some(self.visits.get(&**real)?.number)
    }

    fn shown_occupant(&self, nick: &str) -> Option<Occupant> {
        self.occupant(self.nicks.get(nick)?)
    }

    /// Marks as shown the session of `nick` with the highest priority. The shown session keeps the mark on a tie, and
    /// the first session in join order takes it when no session has it. Forgets `nick` when it has no session.
    fn reshow(&mut self, nick: &str) {
        let mut current = None;
        let mut top: Option<(usize, i8)> = None;
        for (index, member) in self.members.iter().enumerate() {
            if *member.nick != *nick {
                continue;
            }
            let priority = self
                .visits
                .get(&*member.real)
                .map_or(0, |visit| visit.priority);
            if member.shown {
                current = Some((index, priority));
            }
            if top.is_none_or(|(_, highest)| priority > highest) {
                top = Some((index, priority));
            }
        }
        let Some((top, highest)) = top else {
            self.nicks.remove(nick);
            return;
        };
        let winner = match current {
            Some((index, priority)) if priority >= highest => index,
            _ => top,
        };
        if current.is_some_and(|(index, _)| index == winner) {
            return;
        }
        let members = Arc::make_mut(&mut self.members);
        if let Some((index, _)) = current {
            members[index].shown = false;
        }
        let shown = &mut members[winner];
        shown.shown = true;
        self.nicks
            .insert(Arc::clone(&shown.nick), (&*shown.real).into());
    }

    /// The presence of the occupant `nick` after a change of its session `changed`, whose shown session was `before`:
    /// each of its sessions but `skip` gets its own presence, and every other visit gets the shown presence when the
    /// shown session changed or is `changed`.
    fn publicised(
        &self,
        nick: &str,
        before: Option<u64>,
        changed: u64,
        skip: Option<u64>,
    ) -> Publicised {
        let mut shown = None;
        let mut own = Vec::new();
        for (member, target) in self.members.iter().zip(self.targets.iter()) {
            if *member.nick != *nick || member.real != target.real {
                continue;
            }
            let occupant = Occupant {
                member: member.clone(),
                visit: target.visit,
            };
            if member.shown && (before != Some(target.visit) || target.visit == changed) {
                shown = Some(occupant.clone());
            }
            if skip != Some(target.visit) {
                own.push(occupant);
            }
        }
        Publicised {
            shown,
            own,
            skip,
            targets: Arc::clone(&self.targets),
        }
    }

    fn replace_presence(&mut self, real: &str, availability: Availability) -> Option<Occupant> {
        let visit = self.visits.get_mut(real)?;
        visit.priority = availability.priority;
        let nick = Arc::clone(&visit.nick);
        let member = Arc::make_mut(&mut self.members)
            .iter_mut()
            .find(|member| &*member.real == real)?;
        member.presence = availability.xml;
        self.reshow(&nick);
        self.occupant(real)
    }

    /// Moves a session to another nick. The only session of an occupant that takes a nick nobody holds renames the
    /// occupant in one step, and the visit keeps its number, role, affiliation and visitor hold. A rename by a join
    /// carries the join's history request and welcomes the occupant again.
    fn rename<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        nick: Arc<str>,
        availability: Availability,
        join: Option<&HistoryRequest>,
    ) -> Outcome<A> {
        if self.is_nick_taken(&nick, real) {
            return ctx.answer(Reply::Conflict);
        }
        let Some(old) = self.visits.get(real).map(|visit| Arc::clone(&visit.nick)) else {
            return ctx.quiet();
        };
        let sessions = self.members.iter().filter(|member| member.nick == old);
        if sessions.count() > 1 || self.nicks.contains_key(&*nick) {
            return self.move_session(ctx, real, old, nick, availability, join);
        }
        let Some(position) = self.members.iter().position(|member| &*member.real == real) else {
            return ctx.quiet();
        };
        let Some(visit) = self.visits.get_mut(real) else {
            return ctx.quiet();
        };
        visit.nick = Arc::clone(&nick);
        visit.priority = availability.priority;
        let number = visit.number;
        let holder = self.nicks.remove(&*old).unwrap_or_else(|| real.into());
        self.nicks.insert(Arc::clone(&nick), holder);
        let member = &mut Arc::make_mut(&mut self.members)[position];
        member.nick = nick;
        member.presence = availability.xml;
        let occupant = Occupant {
            member: member.clone(),
            visit: number,
        };
        let lapsed = Lapsed::new(Lapse::Withdrawn, self.pending.lock().for_target(number));
        let (welcome, (history, subject)) = match join {
            Some(request) => (
                Some(Arc::clone(&self.members)),
                self.replay(&ctx, real, request),
            ),
            None => (None, (Vec::new(), None)),
        };
        ctx.told(
            Change::Renamed,
            Event::Renamed {
                old,
                occupant,
                targets: Arc::clone(&self.targets),
                welcome,
                history,
                subject,
                whois: self.config.whois,
            },
        )
        .lapsing(lapsed)
    }

    /// Moves the session `real` from the occupant `old` to the occupant `nick`, which is new or one of the same user,
    /// when either has other sessions. The session takes the role of an occupant it joins, and under a new nick the
    /// role of a new join, so that one revocation still ends a role that a request gave the occupant it left.
    fn move_session<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        old: Arc<str>,
        nick: Arc<str>,
        availability: Availability,
        join: Option<&HistoryRequest>,
    ) -> Outcome<A> {
        let left_before = self.shown_visit(&old);
        let joined = self.shown_occupant(&nick);
        let entered_before = joined.as_ref().map(|joined| joined.visit);
        let role = match &joined {
            Some(shown) => shown.member.role,
            None => {
                let bare = bare_jid(real);
                self.entry_role(bare, self.affiliations.of(bare))
            }
        };
        let Some(number) = self.relabel(real, &nick, availability, role) else {
            return ctx.quiet();
        };
        self.reshow(&old);
        self.reshow(&nick);
        let Some(mover) = self.occupant(real) else {
            return ctx.quiet();
        };
        let lapsed = Lapsed::new(Lapse::Withdrawn, self.pending.lock().for_target(number));
        let vacated = !self.nicks.contains_key(&*old);
        let mut entered = self.publicised(&nick, entered_before, number, Some(number));
        if vacated && entered.shown.is_none() {
            entered.shown = self.shown_occupant(&nick);
        }
        let left = (!vacated).then(|| self.left_behind(&old, left_before, number));
        let (welcome, (history, subject)) = match join {
            Some(request) => (
                Some(Arc::clone(&self.members)),
                self.replay(&ctx, real, request),
            ),
            None => (None, (Vec::new(), None)),
        };
        let event = Event::Moved {
            old,
            mover,
            joined,
            vacated,
            entered,
            left,
            welcome,
            history,
            subject,
            whois: self.config.whois,
        };
        ctx.told(Change::Renamed, event).lapsing(lapsed)
    }

    /// Gives the session `real` the nick `nick`, its new presence and `role`, and unmarks it as shown. Returns its
    /// visit number.
    fn relabel(
        &mut self,
        real: &str,
        nick: &Arc<str>,
        availability: Availability,
        role: Role,
    ) -> Option<u64> {
        let visit = self.visits.get_mut(real)?;
        visit.nick = Arc::clone(nick);
        visit.priority = availability.priority;
        let number = visit.number;
        let member = Arc::make_mut(&mut self.members)
            .iter_mut()
            .find(|member| &*member.real == real)?;
        member.nick = Arc::clone(nick);
        member.presence = availability.xml;
        member.shown = false;
        member.role = role;
        let target = Arc::make_mut(&mut self.targets)
            .iter_mut()
            .find(|target| target.visit == number)?;
        target.sees_jids = self.config.whois.reveals_to(role);
        Some(number)
    }

    /// The presence of the occupant `old` that the session `visit` left, whose shown session was `before`. Every visit
    /// gets its new shown presence, and each of its sessions its own, when `visit` showed it; otherwise only `visit`
    /// gets its presence.
    fn left_behind(&self, old: &str, before: Option<u64>, visit: u64) -> Publicised {
        let publicised = self.publicised(old, before, visit, None);
        if publicised.shown.is_some() {
            return publicised;
        }
        let mover = self
            .targets
            .iter()
            .filter(|target| target.visit == visit)
            .cloned()
            .collect();
        Publicised {
            shown: self.shown_occupant(old),
            own: Vec::new(),
            skip: None,
            targets: Arc::new(mover),
        }
    }

    /// Adds the session `real` under `nick`. A session that joins an occupant takes its role, and shows it only with a
    /// higher priority than the session that shows it now.
    fn add_visit(
        &mut self,
        real: Arc<str>,
        nick: Arc<str>,
        availability: Availability,
        hold: VisitorHold,
    ) -> Occupant {
        let bare = bare_jid(&real);
        let affiliation = self.affiliations.of(bare);
        let shared = self.shown_occupant(&nick).map(|shown| shown.member.role);
        let role = shared.unwrap_or_else(|| self.entry_role(bare, affiliation));
        let number = self.numbers.next();
        self.visits.insert(
            (&*real).into(),
            Visit {
                number,
                nick: Arc::clone(&nick),
                priority: availability.priority,
                voice_asked: None,
                grace_from: None,
                _hold: hold,
            },
        );
        let member = Member {
            nick: Arc::clone(&nick),
            real: Arc::clone(&real),
            affiliation,
            role,
            presence: availability.xml,
            shown: false,
        };
        Arc::make_mut(&mut self.members).push(member.clone());
        Arc::make_mut(&mut self.targets).push(Target {
            real,
            visit: number,
            sees_jids: self.config.whois.reveals_to(role),
        });
        self.reshow(&nick);
        let shown = self.shown_visit(&nick) == Some(number);
        Occupant {
            member: Member { shown, ..member },
            visit: number,
        }
    }

    /// The role a new visit of `bare` gets: the default, unless a moderated room remembers another for an occupant
    /// whose default is not `moderator`.
    fn entry_role(&self, bare: &str, affiliation: Option<Affiliation>) -> Role {
        let default = default_role(affiliation, self.config.moderated);
        if !self.config.moderated || default == Role::Moderator {
            return default;
        }
        self.remembered.get(bare).unwrap_or(default)
    }

    /// Remembers the role a request gave the visit `real`, which only a moderated room does.
    fn remember(&mut self, real: &str, role: Role, limits: &Limits) {
        if !self.config.moderated {
            return;
        }
        let bare = bare_jid(real);
        let default = default_role(self.affiliations.of(bare), true);
        self.remembered
            .set(bare, role, default, limits.max_affiliations_per_room.get());
    }

    /// Removes one session, and passes the mark of a shown session on to another session of its occupant.
    fn remove_visit(&mut self, real: &str) -> Option<Occupant> {
        let visit = self.visits.remove(real)?;
        let members = Arc::make_mut(&mut self.members);
        let position = members.iter().position(|member| &*member.real == real)?;
        let member = members.remove(position);
        let targets = Arc::make_mut(&mut self.targets);
        if let Some(position) = targets.iter().position(|t| t.visit == visit.number) {
            targets.remove(position);
        }
        if member.shown {
            self.reshow(&visit.nick);
        }
        if self.visits.is_empty() && !self.config.persistent {
            self.reset();
        }
        Some(Occupant {
            member,
            visit: visit.number,
        })
    }

    /// Removes the visits of `reals` with one pass over the occupant lists, and resets a temporary room left without
    /// visits. Returns the removed occupants in join order.
    fn remove_visits<'a>(
        &mut self,
        reals: impl ExactSizeIterator<Item = &'a str>,
    ) -> Vec<Occupant> {
        let mut numbers: HashMap<&str, u64> = HashMap::with_capacity(reals.len());
        for real in reals {
            if let Some(visit) = self.visits.remove(real) {
                numbers.insert(real, visit.number);
            }
        }
        if numbers.is_empty() {
            return Vec::new();
        }
        Arc::make_mut(&mut self.targets).retain(|target| !numbers.contains_key(&*target.real));
        let removed: Vec<Occupant> = Arc::make_mut(&mut self.members)
            .extract_if(.., |member| numbers.contains_key(&*member.real))
            .filter_map(|member| {
                let visit = *numbers.get(&*member.real)?;
                Some(Occupant { member, visit })
            })
            .collect();
        for occupant in removed.iter().filter(|occupant| occupant.member.shown) {
            self.reshow(&occupant.member.nick);
        }
        if self.visits.is_empty() && !self.config.persistent {
            self.reset();
        }
        removed
    }

    fn reset(&mut self) {
        self.unlist();
        self.phase = Phase::Absent;
        self.affiliations.clear();
        self.holder = Holder::default();
        self.config = RoomConfig::default();
        self.subject = None;
        self.history = History::default();
        self.remembered.clear();
        self.invitations = Invitations::default();
        self.requesters = Requesters::default();
        self.writers = Writers::default();
    }

    fn presence<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        nick: Arc<str>,
        availability: Availability,
        usable: bool,
    ) -> Outcome<A> {
        match self.visits.get(real).map(|visit| visit.nick == nick) {
            None => ctx.answer(Reply::NotJoined),
            Some(true) => {
                let before = self.shown_visit(&nick);
                match self.replace_presence(real, availability) {
                    Some(occupant) => {
                        let update = self.publicised(&nick, before, occupant.visit, None);
                        ctx.told(Change::Updated, Event::Updated(update))
                    }
                    None => ctx.quiet(),
                }
            }
            Some(false) if !usable => ctx.answer(Reply::JidMalformed),
            Some(false) => self.rename(ctx, real, nick, availability, None),
        }
    }

    fn leave<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        status: Option<Arc<str>>,
    ) -> Outcome<A> {
        self.end_visit(ctx, real, status, DepartureReason::Left)
    }

    fn undeliverable<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        number: u64,
    ) -> Outcome<A> {
        if self
            .visits
            .get(real)
            .is_none_or(|visit| visit.number != number)
        {
            return ctx.quiet();
        }
        self.end_visit(ctx, real, None, DepartureReason::Undeliverable)
    }

    fn bounced<A: ChunkAllocator>(&mut self, ctx: Ctx<'_>, real: &str) -> Outcome<A> {
        let blamed = self.visits.get(real).is_some_and(|visit| {
            visit
                .grace_from
                .is_none_or(|from| ctx.now.saturating_duration_since(from) >= BOUNCE_GRACE)
        });
        if !blamed {
            return ctx.quiet();
        }
        self.end_visit(ctx, real, None, DepartureReason::ErrorReply)
    }

    fn end_visit<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        status: Option<Arc<str>>,
        reason: DepartureReason,
    ) -> Outcome<A> {
        let destroyed = self.phase == Phase::Locked && self.visits.len() == 1;
        let Some(leaver) = self.remove_visit(real) else {
            return ctx.quiet();
        };
        self.metrics.departed(reason, 1);
        let lapsed = self.end_requests(leaver.visit);
        let failed = reason != DepartureReason::Left;
        let nick = &leaver.member.nick;
        let (targets, remaining) = if self.nicks.contains_key(&**nick) {
            let shown = leaver.member.shown;
            let update =
                shown.then(|| self.publicised(nick, Some(leaver.visit), leaver.visit, None));
            (Targets::default(), update)
        } else {
            (Arc::clone(&self.targets), None)
        };
        let event = Event::Departed {
            leaver,
            status,
            notify_leaver: reason != DepartureReason::Undeliverable,
            destroyed,
            failed,
            targets,
            whois: self.config.whois,
            remaining,
        };
        let change = if failed {
            Change::Removed
        } else {
            Change::Left
        };
        ctx.told(change, event).lapsing(lapsed)
    }

    /// Forgets the requests that an ended visit forwarded and fails those forwarded to it.
    fn end_requests(&self, visit: u64) -> Option<Lapsed> {
        let mut pending = self.pending.lock();
        pending.drop_requester(visit);
        Lapsed::new(Lapse::Withdrawn, pending.for_target(visit))
    }

    fn owner<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        request: OwnerRequest,
    ) -> Outcome<A> {
        if !self.is_owner(bare_jid(real)) {
            return ctx.answer(if self.phase == Phase::Open {
                Reply::Forbidden
            } else {
                Reply::ItemNotFound
            });
        }
        match request {
            OwnerRequest::Get => {
                let limits = *ctx.limits;
                ctx.answer(Reply::Configuration {
                    config: self.config.effective(&limits),
                    limits,
                })
            }
            OwnerRequest::Submit(Some(submission)) => self.configure(ctx, &submission),
            OwnerRequest::Submit(None) => ctx.answer(Reply::NotAcceptable),
            OwnerRequest::Cancel if self.phase == Phase::Locked => {
                self.destroy(ctx, Change::Cancelled, None, None)
            }
            OwnerRequest::Cancel => ctx.answer(Reply::Done),
            OwnerRequest::Destroy { alternate, reason } => {
                self.destroy(ctx, Change::Destroyed, alternate, reason)
            }
        }
    }

    /// Applies a submission as a whole and opens a locked room. A room that becomes members-only removes its occupants
    /// without an affiliation, and nobody else leaves, because a lower capacity applies only to later joins. A new
    /// password applies only to later joins, and new JID visibility only to later events. A room left without visits
    /// that is not persistent ends.
    fn configure<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        submission: &Submission,
    ) -> Outcome<A> {
        let may_persist = self.may_persist();
        let Ok((config, changes)) = self.config.apply(submission, ctx.limits, may_persist) else {
            return ctx.answer(Reply::NotAcceptable);
        };
        let unlocked = self.phase == Phase::Locked;
        let listed = self.is_listed();
        let renamed = config.name != self.config.name;
        let whois = self.config.whois;
        self.phase = Phase::Open;
        self.history
            .trim(config.max_history(ctx.limits.max_history_messages));
        self.config = config;
        if !self.config.moderated {
            self.remembered.clear();
        }
        if self.is_listed() {
            if !listed || renamed {
                let name = Some(&*self.config.name).filter(|name| !name.is_empty());
                self.listing.set(&self.id, name);
            }
        } else if listed {
            self.listing.remove(&self.id);
        }
        let (removed, lapsed) = if changes.closed {
            self.remove_unaffiliated()
        } else {
            (Vec::new(), None)
        };
        let targets = Arc::clone(&self.targets);
        if let Some(whois) = changes.whois {
            let targets = Arc::make_mut(&mut self.targets);
            for (target, member) in targets.iter_mut().zip(self.members.iter()) {
                // Members and targets are kept in join order, and a pair that names two visits reveals nothing.
                target.sees_jids = member.real == target.real && whois.reveals_to(member.role);
            }
        }
        let change = if unlocked {
            Change::Unlocked
        } else if changes.any() {
            Change::Configured
        } else {
            Change::None
        };
        let event = changes.any().then_some(Event::Configured {
            changes,
            removed,
            targets,
            whois,
        });
        if self.visits.is_empty() && !self.config.persistent {
            self.reset();
        }
        Outcome {
            change,
            ..Ctx::outcome(Some(Reply::Done), event)
        }
        .lapsing(lapsed)
    }

    /// Removes every visit without an affiliation in one pass and ends the forwarded requests of those visits.
    fn remove_unaffiliated(&mut self) -> (Vec<Removed>, Option<Lapsed>) {
        let unaffiliated: Vec<Arc<str>> = self
            .members
            .iter()
            .filter(|member| member.affiliation.is_none())
            .map(|member| Arc::clone(&member.real))
            .collect();
        let mut withdrawn = Vec::new();
        let removed: Vec<Removed> = self
            .remove_visits(unaffiliated.iter().map(|real| &**real))
            .into_iter()
            .map(|occupant| {
                if let Some(lapsed) = self.end_requests(occupant.visit) {
                    withdrawn.extend(lapsed.entries);
                }
                Removed {
                    occupant,
                    reason: None,
                    removal: Removal::MembersOnly,
                }
            })
            .collect();
        self.metrics
            .departed(DepartureReason::MembersOnly, removed.len());
        (removed, Lapsed::new(Lapse::Withdrawn, withdrawn))
    }

    fn destroy<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        change: Change,
        alternate: Option<Box<str>>,
        reason: Option<Box<str>>,
    ) -> Outcome<A> {
        let event = self.destroyed(alternate, reason);
        ctx.changed(change, event, Reply::Done)
    }

    /// Whether the room exists and every owner is one of `accounts`, bare JIDs of deleted local accounts.
    pub(super) fn is_owned_only_by_any(&self, accounts: &[Box<str>]) -> bool {
        self.affiliations
            .is_owned_only_by(|jid| accounts.iter().any(|account| **account == *jid))
    }

    /// Whether the record of the room names one of `accounts`, bare JIDs of deleted local accounts, as an owner or as
    /// its holder.
    pub(super) fn names_any(&self, accounts: &[Box<str>]) -> bool {
        let deleted = |jid: &str| accounts.iter().any(|account| **account == *jid);
        self.affiliations.is_owned_by(deleted) || self.holder.is_deleted(deleted)
    }

    /// Whether `jid` holds an admin, member or ban entry of its own.
    pub(super) fn lists(&self, jid: &str) -> bool {
        self.affiliations
            .own(jid)
            .is_some_and(|affiliation| affiliation != Affiliation::Owner)
    }

    pub(super) fn is_persistent(&self) -> bool {
        self.config.persistent
    }

    pub(super) fn is_absent(&self) -> bool {
        self.phase == Phase::Absent
    }

    pub(in crate::muc) fn is_public(&self) -> bool {
        self.config.public
    }

    /// The sessions in the room, which its capacity counts.
    pub(in crate::muc) fn occupants(&self) -> usize {
        self.visits.len()
    }

    /// Destroys the room with no alternate venue and no reply, as a temporary room without visits.
    pub(super) fn end_unanswered<A: ChunkAllocator>(
        &mut self,
        reason: Option<Box<str>>,
    ) -> Output<A> {
        Output {
            reply: None,
            refused: None,
            request: None,
            visit: None,
            event: Some(self.destroyed(None, reason)),
            invited: None,
            lapsed: None,
        }
    }

    /// Ends every visit for a server stop and keeps everything else. Forwarded requests get no answer, because their
    /// requesters learn from the notice that they are out of the room.
    pub(super) fn close<A: ChunkAllocator>(&mut self) -> Output<A> {
        let members = std::mem::take(&mut self.members);
        let targets = std::mem::take(&mut self.targets);
        self.metrics
            .departed(DepartureReason::Shutdown, self.visits.len());
        self.visits.clear();
        self.nicks.clear();
        self.pending.lock().clear();
        Output {
            reply: None,
            refused: None,
            request: None,
            visit: None,
            event: Some(Event::Closed { members, targets }),
            invited: None,
            lapsed: None,
        }
    }

    /// Forwarded requests get no answer, because their requesters learn from the destruction that the room is gone.
    fn destroyed<A: ChunkAllocator>(
        &mut self,
        alternate: Option<Box<str>>,
        reason: Option<Box<str>>,
    ) -> Event<A> {
        let members = std::mem::take(&mut self.members);
        let targets = std::mem::take(&mut self.targets);
        self.metrics
            .departed(DepartureReason::Destroyed, self.visits.len());
        self.visits.clear();
        self.nicks.clear();
        self.pending.lock().clear();
        self.reset();
        Event::Destroyed {
            members,
            targets,
            alternate,
            reason,
        }
    }

    /// Reflects the message to every occupant, the sender included, and keeps `history` with the time of the reflection,
    /// or with the time it carries when an owner sent it and that time is not in the future.
    fn groupchat<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        message: RoutedStanza<A>,
        history: Option<HistoryCopy>,
        id: Option<&str>,
        charge: Option<Charge>,
    ) -> Outcome<A> {
        if self.phase != Phase::Open {
            return ctx.answer(Reply::ItemNotFound);
        }
        let Some(sender) = self.members.iter().find(|member| &*member.real == real) else {
            return ctx.answer(Reply::NotAcceptable);
        };
        if !self.config.gives_voice(sender.role) {
            return ctx.answer(Reply::Forbidden);
        }
        let nick = Arc::clone(&sender.nick);
        let owns = sender.affiliation == Some(Affiliation::Owner);
        if let Some(copy) = history {
            let max = self.config.max_history(ctx.limits.max_history_messages);
            let stamp = copy
                .carried
                .filter(|&carried| owns && carried <= ctx.wall)
                .unwrap_or(ctx.wall);
            let entry = HistoryEntry::new(copy, Arc::clone(&nick), id, stamp);
            self.history.push(entry, max);
        }
        let targets = Arc::clone(&self.targets);
        ctx.told(
            Change::None,
            Event::Message {
                nick,
                message: Arc::new(Payload::new(message, charge)),
                targets,
            },
        )
    }

    /// Stores the subject and reflects the change to every occupant, the changer included.
    fn change_subject<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        remote: bool,
        subject: Arc<str>,
        message: RoutedStanza<A>,
        charge: Option<Charge>,
    ) -> Outcome<A> {
        let nick = match self.subject_changer(real, remote, ctx.now) {
            Ok(changer) => Arc::clone(&changer.nick),
            Err(reply) => return ctx.answer(reply),
        };
        self.note_write(real, remote, ctx.now);
        self.subject = Some(Arc::new(Subject {
            xml: subject,
            nick: Arc::clone(&nick),
            stamp: ctx.wall,
        }));
        let targets = Arc::clone(&self.targets);
        ctx.told(
            Change::Subject,
            Event::Message {
                nick,
                message: Arc::new(Payload::new(message, charge)),
                targets,
            },
        )
    }

    /// The occupant `real`, from another server when `remote`, when it may change the subject of the open room at
    /// `now`, otherwise the refusal.
    #[expect(
        clippy::result_large_err,
        reason = "Only the configuration reply is large, and this returns refusals."
    )]
    fn subject_changer(&self, real: &str, remote: bool, now: Instant) -> Result<&Member, Reply> {
        if self.phase != Phase::Open {
            return Err(Reply::ItemNotFound);
        }
        let changer = self
            .members
            .iter()
            .find(|member| &*member.real == real)
            .ok_or(Reply::NotAcceptable)?;
        let allowed = changer.role == Role::Moderator
            || (self.config.changesubject && self.config.gives_voice(changer.role));
        if !allowed {
            return Err(Reply::Forbidden);
        }
        if !self.may_write(real, remote, now) {
            return Err(Reply::ResourceConstraint);
        }
        Ok(changer)
    }

    /// Whether the room takes a change of the subject or of its own reserved nickname from `real` at `now`. Only a
    /// persistent room limits them, because only there each one is a storage write.
    fn may_write(&self, real: &str, remote: bool, now: Instant) -> bool {
        let bare = bare_jid(real);
        !self.config.persistent || self.writers.admits(bare, self.place_of(bare, remote), now)
    }

    /// Starts the interval of `real` for an accepted change of the subject or of its own reserved nickname.
    fn note_write(&mut self, real: &str, remote: bool, now: Instant) {
        if self.config.persistent {
            let bare = bare_jid(real);
            self.writers.note(bare, self.place_of(bare, remote), now);
        }
    }

    /// The places that a write of `bare` takes. Only an entry of its own makes a user an owner or admin, because a
    /// domain can only be banned.
    fn place_of(&self, bare: &str, remote: bool) -> Place {
        if administers(self.affiliations.own(bare)) {
            Place::Managing
        } else if remote {
            Place::Remote
        } else {
            Place::Local
        }
    }

    /// Starts the interval of the sender of `command` when the room could not store its change of the subject or of
    /// its own reserved nickname, so that a failed write costs the same as a stored one.
    pub(super) fn note_failed_write<A: ChunkAllocator>(
        &mut self,
        command: &Command<A>,
        now: Instant,
    ) {
        if let CommandKind::Subject { remote, .. } | CommandKind::Register { remote, .. } =
            &command.kind
        {
            self.note_write(&command.real, *remote, now);
        }
    }

    /// Checks occupancy before the nick, so that a sender outside the room cannot learn which nicks exist.
    fn private<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        nick: &str,
        message: RoutedStanza<A>,
        charge: Option<Charge>,
    ) -> Outcome<A> {
        if self.phase != Phase::Open {
            return ctx.answer(Reply::ItemNotFound);
        }
        let Some(sender) = self.row(real) else {
            return ctx.answer(Reply::NotOccupant);
        };
        if !self.nicks.contains_key(nick) {
            return ctx.answer(Reply::ItemNotFound);
        }
        let voice = self.config.gives_voice(sender.role);
        if !self.config.allowpm.permits(sender.role, voice) {
            return ctx.answer(Reply::Forbidden);
        }
        let from_nick = Arc::clone(&sender.nick);
        let to: Vec<Target> = self
            .members
            .iter()
            .zip(self.targets.iter())
            .filter(|(member, target)| *member.nick == *nick && member.real == target.real)
            .map(|(_, target)| target.clone())
            .collect();
        for target in &to {
            if let Some(visit) = self.visits.get_mut(&*target.real) {
                visit.grace_from = Some(ctx.now);
            }
        }
        if to.is_empty() {
            return ctx.quiet();
        }
        ctx.told(
            Change::None,
            Event::Private {
                from_nick,
                to,
                message: Payload::new(message, charge),
            },
        )
    }

    fn info<A: ChunkAllocator>(&self, ctx: Ctx<'_>, real: &str, target: InfoTarget) -> Outcome<A> {
        if self.phase == Phase::Locked && !self.is_owner(bare_jid(real)) {
            return ctx.answer(Reply::ItemNotFound);
        }
        ctx.answer(match target {
            InfoTarget::Room => Reply::RoomInfo(self.config.info(self.nicks.len())),
            InfoTarget::RoomItems => Reply::RoomItems,
            InfoTarget::ReservedNick => {
                Reply::ReservedNick(self.affiliations.nick_of(bare_jid(real)).cloned())
            }
        })
    }

    /// Checks occupancy before the nick, so that a sender outside the room cannot learn which nicks exist.
    /// Answers a session that pings its own nick, and refuses a ping from outside the room with `not-acceptable`,
    /// which XEP-0410 clients read as not joined.
    /// Takes the `id` of `asked` only once the request is forwarded, because a refusal answers with it.
    fn forward<A: ChunkAllocator>(
        &self,
        ctx: Ctx<'_>,
        real: Arc<str>,
        forward: Forward<A>,
        charge: Option<Charge>,
        asked: Option<&mut Request>,
    ) -> Outcome<A> {
        let requester = self.visits.get(&*real);
        if forward.ping && requester.is_some_and(|requester| requester.nick == forward.nick) {
            return ctx.answer(Reply::Done);
        }
        if self.phase != Phase::Open {
            return ctx.answer(Reply::ItemNotFound);
        }
        let Some(requester) = requester else {
            return ctx.answer(if forward.ping {
                Reply::NotOccupant
            } else {
                Reply::BadRequest
            });
        };
        let Some(target) = self
            .nicks
            .get(&*forward.nick)
            .and_then(|holder| self.visits.get(holder))
        else {
            return ctx.answer(Reply::ItemNotFound);
        };
        let Some(to) = self.targets.iter().find(|to| to.visit == target.number) else {
            return ctx.quiet();
        };
        let mut pending = self.pending.lock();
        if !pending.admits(requester.number) {
            return ctx.answer(Reply::ResourceConstraint);
        }
        let Forward {
            id, bare, request, ..
        } = forward;
        let (original_id, asked_nick) =
            asked.map_or((None, None), |asked| (asked.id.take(), asked.nick.clone()));
        pending.insert(
            id,
            PendingIq {
                requester: real,
                requester_visit: requester.number,
                requester_nick: Arc::clone(&requester.nick),
                original_id,
                target_visit: target.number,
                target_nick: asked_nick.unwrap_or_else(|| Arc::clone(&target.nick)),
                target: Arc::clone(&to.real),
                bare,
                deadline: ctx.now + PENDING_IQ_TIMEOUT,
            },
        );
        drop(pending);
        ctx.told(
            Change::None,
            Event::Forward {
                from_nick: Arc::clone(&requester.nick),
                to: to.clone(),
                bare,
                id,
                request: Payload::new(request, charge),
            },
        )
    }

    /// Fails every forwarded request whose deadline passed by `now`.
    pub(super) fn expire<A: ChunkAllocator>(&self, now: Instant) -> Output<A> {
        Output {
            reply: None,
            refused: None,
            request: None,
            visit: None,
            event: None,
            invited: None,
            lapsed: Lapsed::new(Lapse::Expired, self.pending.lock().expired(now)),
        }
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.pending.lock().earliest()
    }
}
