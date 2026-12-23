// SPDX-License-Identifier: Apache-2.0

use std::slice;
use std::sync::Arc;
use std::time::Instant;

use lonewolf_util::arena::ChunkAllocator;

use super::requesters::Admission;
use super::{
    Affiliation, AffiliationItem, Change, Ctx, Event, Outcome, Phase, Reply, Room, RoomWrite,
    administers, bare_jid, may_reserve_nick, targets_of,
};
use crate::muc::Limits;
use crate::muc::metrics::RegistrationOutcome;
use crate::muc::register::{Decision, RegisterRequest};

/// What a registration request comes to.
enum Registration {
    /// An answer that changes nothing.
    Answer(Reply),
    /// A new reserved nickname for the sender, or none, and no other change.
    Change(AffiliationItem),
    /// A request for membership under this nickname, which an owner or admin decides.
    Ask(Arc<str>),
}

impl Room {
    /// Judges `request` from `real` at `now`, from another server when `remote`, who registers only for its own bare
    /// JID. A bare domain cannot ask for a membership, because only a user can be a member. A user who asks is refused
    /// a reserved nickname but not one in use, so that the answer does not tell who is in the room.
    fn registration(
        &self,
        real: &str,
        remote: bool,
        request: &RegisterRequest,
        limits: &Limits,
        now: Instant,
    ) -> Registration {
        let bare = bare_jid(real);
        if self.phase == Phase::Locked && !self.is_owner(bare) {
            return Registration::Answer(Reply::ItemNotFound);
        }
        let affiliation = self.kept.affiliations.of(bare);
        let may_ask = affiliation.is_none() && bare.contains('@');
        let held = self.kept.affiliations.nick_of(bare);
        let nick = match (request, held) {
            (RegisterRequest::Release, None) => {
                return Registration::Answer(Reply::RegistrationRequired);
            }
            (RegisterRequest::Release, Some(_)) => None,
            _ if !may_ask && !may_reserve_nick(affiliation) => {
                return Registration::Answer(Reply::NotAllowed);
            }
            (RegisterRequest::Requirements, Some(nick)) => {
                return Registration::Answer(Reply::Registered(Arc::clone(nick)));
            }
            (RegisterRequest::Requirements, None) => {
                return Registration::Answer(Reply::RegistrationForm);
            }
            (RegisterRequest::Reserve { nick }, Some(held)) if nick == held => {
                return Registration::Answer(Reply::Done);
            }
            (RegisterRequest::Reserve { nick }, _) if may_ask => {
                return match self.kept.affiliations.reserved_after(nick, &[]) {
                    Some(_) => Registration::Answer(Reply::Conflict),
                    None => Registration::Ask(Arc::clone(nick)),
                };
            }
            (RegisterRequest::Reserve { nick }, _) if self.nick_conflicts(nick, bare, &[]) => {
                return Registration::Answer(Reply::Conflict);
            }
            (RegisterRequest::Reserve { nick }, _) => Some(Arc::clone(nick)),
        };
        let item = AffiliationItem {
            jid: Arc::from(bare),
            affiliation,
            nick: Some(nick),
            reason: None,
            // Read only for a new owner, which a registration never makes.
            local: false,
        };
        match self.limit_refusal(slice::from_ref(&item), limits) {
            Some(reply) => Registration::Answer(reply),
            None if !self.may_write(real, remote, now) => {
                Registration::Answer(Reply::ResourceConstraint)
            }
            None => Registration::Change(item),
        }
    }

    /// Reserves or releases the nickname of `real`, passes its request for membership on, or answers why not. A change
    /// tells the occupants nothing, because no nickname in the room changes.
    pub(super) fn register<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        remote: bool,
        request: &RegisterRequest,
    ) -> Outcome<A> {
        let item = match self.registration(real, remote, request, ctx.limits, ctx.now) {
            Registration::Answer(reply) => return ctx.answer(reply),
            Registration::Ask(nick) => return self.ask_registration(ctx, real, nick),
            Registration::Change(item) => item,
        };
        self.note_write(real, remote, ctx.now);
        let nick = item.nick.as_ref().and_then(Option::as_ref);
        self.kept.affiliations.reserve(&item.jid, nick);
        self.metrics.registration(if nick.is_some() {
            RegistrationOutcome::Reserved
        } else {
            RegistrationOutcome::Released
        });
        ctx.answer(Reply::Done)
    }

    /// Sends the request to every owner and admin in the room. An accepted request takes a place among the recent ones
    /// and gets the same answer whether or not one of them is there, so that the requester cannot tell.
    fn ask_registration<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        nick: Arc<str>,
    ) -> Outcome<A> {
        let requester = bare_jid(real);
        let refusal = match self.kept.requesters.admit(requester, ctx.now) {
            Admission::Admitted => None,
            Admission::Repeated => Some(Reply::Done),
            Admission::Full => Some(Reply::ResourceConstraint),
        };
        if let Some(reply) = refusal {
            self.metrics.registration(RegistrationOutcome::RateLimited);
            return ctx.answer(reply);
        }
        let approvers = targets_of(&self.members, &self.targets, |member| {
            administers(member.affiliation)
        });
        if approvers.is_empty() {
            self.metrics.registration(RegistrationOutcome::Dropped);
            return ctx.answer(Reply::Done);
        }
        self.metrics.registration(RegistrationOutcome::Forwarded);
        let event = Event::RegistrationAsked {
            nick,
            requester: Arc::from(requester),
            approvers,
        };
        ctx.changed(Change::None, event, Reply::Done)
    }

    /// The member that `decision` from `real` adds, before the checks of a member-list change. None in place of a
    /// refusal when the decision changes nothing: a denial, or an approval of a user who meanwhile got an affiliation
    /// or is banned, also by a ban of the whole domain, which a member entry would lift for that user.
    #[expect(
        clippy::result_large_err,
        reason = "Only the configuration reply is large, and this returns refusals."
    )]
    pub(super) fn approved_member(
        &self,
        real: &str,
        decision: &Decision,
        local: bool,
    ) -> Result<AffiliationItem, Option<Reply>> {
        let approver = bare_jid(real);
        if self.phase == Phase::Locked && !self.is_owner(approver) {
            return Err(Some(Reply::ItemNotFound));
        }
        if !administers(self.kept.affiliations.own(approver)) {
            return Err(Some(Reply::Forbidden));
        }
        if !decision.allow || self.kept.affiliations.of(&decision.jid).is_some() {
            return Err(None);
        }
        Ok(AffiliationItem {
            jid: Arc::clone(&decision.jid),
            affiliation: Some(Affiliation::Member),
            nick: Some(Some(Arc::clone(&decision.nick))),
            reason: None,
            local,
        })
    }

    /// Makes the user of an approved request a member with the requested nickname, as a member-list change from `real`
    /// would. The approver gets an answer only when the room refuses that change.
    pub(super) fn decide_registration<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        decision: &Decision,
        local: bool,
    ) -> Outcome<A> {
        let member = match self.approved_member(real, decision, local) {
            Ok(member) => member,
            Err(Some(reply)) => return ctx.answer(reply),
            Err(None) => return ctx.quiet(),
        };
        let mut outcome = self.change_affiliations(ctx, real, vec![member]);
        outcome.output.reply.take_if(|reply| *reply == Reply::Done);
        // The approver sent a form and no `muc#admin` item that an error could name.
        outcome.output.refused = None;
        outcome
    }

    /// The write that stores the nickname change of an accepted registration at `now`, or None when nothing changes.
    pub(super) fn registration_write(
        &self,
        real: &str,
        remote: bool,
        request: &RegisterRequest,
        limits: &Limits,
        now: Instant,
    ) -> Option<RoomWrite> {
        match self.registration(real, remote, request, limits, now) {
            Registration::Answer(_) | Registration::Ask(_) => None,
            Registration::Change(item) => self.affiliation_write(slice::from_ref(&item)),
        }
    }
}
