// SPDX-License-Identifier: Apache-2.0

use std::slice;
use std::sync::Arc;

use lonewolf_util::arena::ChunkAllocator;

use super::{
    AffiliationItem, Ctx, Outcome, Phase, Reply, Room, RoomWrite, bare_jid, may_reserve_nick,
};
use crate::muc::Limits;
use crate::muc::metrics::RegistrationOutcome;
use crate::muc::register::RegisterRequest;

/// What a registration request comes to.
enum Registration {
    /// An answer that changes nothing.
    Answer(Reply),
    /// A new reserved nickname for the sender, or none, and no other change.
    Change(AffiliationItem),
}

impl Room {
    /// Judges `request` from `real`, who registers only for its own bare JID. A banned user and one without an
    /// affiliation get the same answer, so that neither learns of a ban.
    fn registration(&self, real: &str, request: &RegisterRequest, limits: &Limits) -> Registration {
        let bare = bare_jid(real);
        if self.phase == Phase::Locked && !self.is_owner(bare) {
            return Registration::Answer(Reply::ItemNotFound);
        }
        let affiliation = self.affiliations.own(bare);
        let held = self.affiliations.nick_of(bare);
        let nick = match (request, held) {
            (RegisterRequest::Release, None) => {
                return Registration::Answer(Reply::RegistrationRequired);
            }
            (RegisterRequest::Release, Some(_)) => None,
            _ if !may_reserve_nick(affiliation) => {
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
            None => Registration::Change(item),
        }
    }

    /// Reserves or releases the nickname of `real`, or answers why not. Tells the occupants nothing, because no
    /// nickname in the room changes.
    pub(super) fn register<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        request: &RegisterRequest,
    ) -> Outcome<A> {
        let item = match self.registration(real, request, ctx.limits) {
            Registration::Answer(reply) => return ctx.answer(reply),
            Registration::Change(item) => item,
        };
        let nick = item.nick.as_ref().and_then(Option::as_ref);
        self.affiliations.reserve(&item.jid, nick);
        self.metrics.registration(if nick.is_some() {
            RegistrationOutcome::Reserved
        } else {
            RegistrationOutcome::Released
        });
        ctx.answer(Reply::Done)
    }

    /// The write that stores the nickname change of an accepted registration, or None when nothing changes.
    pub(super) fn registration_write(
        &self,
        real: &str,
        request: &RegisterRequest,
        limits: &Limits,
    ) -> Option<RoomWrite> {
        match self.registration(real, request, limits) {
            Registration::Answer(_) => None,
            Registration::Change(item) => self.affiliation_write(slice::from_ref(&item)),
        }
    }
}
