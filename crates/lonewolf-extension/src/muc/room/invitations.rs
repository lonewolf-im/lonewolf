// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lonewolf_util::arena::ChunkAllocator;

use super::{
    Affiliation, AffiliationItem, Change, Ctx, Event, Invited, Outcome, Phase, Reply, Room,
    administers, bare_jid,
};
use crate::muc::Limits;
use crate::muc::invite::Invitation;
use crate::muc::metrics::InvitationOutcome;

pub(super) const INVITATION_BUDGET: u32 = 32;
pub(super) const INVITATION_REFILL: Duration = Duration::from_secs(30);
pub(super) const MAX_REMEMBERED_INVITATIONS: usize = 64;
/// The address bytes of the remembered invitations together, two addresses of 64 bytes for each on average. One
/// invitation between two of the longest bare JIDs still fits.
pub(super) const MAX_REMEMBERED_INVITATION_BYTES: usize = MAX_REMEMBERED_INVITATIONS * 128;

/// A room's invitation budget and the invitations it remembers for declines, which only its actor keeps.
#[derive(Debug, Default)]
pub(super) struct Invitations {
    /// Invitations taken from the budget and not yet regained.
    spent: u32,
    /// When the period of the next regained invitation began, None while nothing is spent.
    since: Option<Instant>,
    /// Oldest first.
    remembered: VecDeque<Remembered>,
    /// The address bytes of `remembered`.
    bytes: usize,
}

#[derive(Debug)]
struct Remembered {
    invitee: Arc<str>,
    inviter: Arc<str>,
    /// False for a banned invitee, who was sent nothing. Its entry still takes a place, so that which invitations a
    /// later one pushes out does not depend on the ban list, but no decline matches it.
    sent: bool,
}

impl Invitations {
    /// The spent invitations and the start of the next period at `now`, once whole periods are regained.
    fn regained(&self, now: Instant) -> (u32, Option<Instant>) {
        let Some(since) = self.since else {
            return (0, None);
        };
        let periods =
            now.saturating_duration_since(since).as_nanos() / INVITATION_REFILL.as_nanos();
        let regained = u32::try_from(periods).unwrap_or(u32::MAX).min(self.spent);
        let spent = self.spent - regained;
        if spent == 0 {
            return (0, None);
        }
        (spent, Some(since + INVITATION_REFILL * regained))
    }

    /// The invitations the budget holds at `now`.
    pub(super) fn left(&self, now: Instant) -> usize {
        let (spent, _) = self.regained(now);
        (INVITATION_BUDGET - spent) as usize
    }

    /// Takes `count` invitations at `now`, at most what `left` allows.
    fn spend(&mut self, count: usize, now: Instant) {
        let (spent, since) = self.regained(now);
        let count = u32::try_from(count).unwrap_or(u32::MAX);
        self.spent = spent.saturating_add(count).min(INVITATION_BUDGET);
        self.since = (self.spent > 0).then(|| since.unwrap_or(now));
    }

    /// Remembers that `inviter` invited `invitee`, in place of an earlier invitation of `invitee`, and forgets the
    /// oldest invitations beyond either bound.
    fn remember(&mut self, invitee: Arc<str>, inviter: Arc<str>, sent: bool) {
        if let Some(position) = self.position(&invitee) {
            self.remove(position);
        }
        let added = invitee.len() + inviter.len();
        while !self.remembered.is_empty()
            && (self.remembered.len() == MAX_REMEMBERED_INVITATIONS
                || self.bytes + added > MAX_REMEMBERED_INVITATION_BYTES)
        {
            self.remove(0);
        }
        self.bytes += added;
        self.remembered.push_back(Remembered {
            invitee,
            inviter,
            sent,
        });
    }

    /// Forgets the invitation of `invitee` by `inviter`, and returns whether the room remembered it.
    fn withdraw(&mut self, invitee: &str, inviter: &str) -> bool {
        match self.position(invitee) {
            Some(position)
                if self.remembered[position].sent
                    && *self.remembered[position].inviter == *inviter =>
            {
                self.remove(position);
                true
            }
            Some(_) | None => false,
        }
    }

    /// Forgets every invitation to or from `account`.
    pub(super) fn forget(&mut self, account: &str) {
        let bytes = &mut self.bytes;
        self.remembered.retain(|entry| {
            let kept = *entry.invitee != *account && *entry.inviter != *account;
            if !kept {
                *bytes -= entry.invitee.len() + entry.inviter.len();
            }
            kept
        });
    }

    fn remove(&mut self, position: usize) {
        if let Some(entry) = self.remembered.remove(position) {
            self.bytes -= entry.invitee.len() + entry.inviter.len();
        }
    }

    fn position(&self, invitee: &str) -> Option<usize> {
        self.remembered
            .iter()
            .position(|entry| *entry.invitee == *invitee)
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    #[cfg(test)]
    pub(super) fn remembered(&self) -> Vec<(&str, &str)> {
        self.remembered
            .iter()
            .map(|entry| (&*entry.invitee, &*entry.inviter))
            .collect()
    }
}

/// Why the room refuses an invitation request.
pub(super) enum Refusal {
    Reply(Reply),
    /// The budget holds fewer invitations than the request's invitees.
    RateLimited(usize),
}

impl Room {
    fn is_banned(&self, bare: &str) -> bool {
        self.affiliations.of(bare) == Some(Affiliation::Outcast)
    }

    /// Checks an invitation request from `real` at `now` in the order a refusal must follow, and returns the members it
    /// adds, as items of a member-list change. A banned invitee becomes no member, but the budget and the member-list
    /// limit count it like any other, and the limit counts an invitee that already holds an affiliation as a new
    /// member, so that no refusal tells the inviter who is banned or affiliated.
    #[expect(
        clippy::result_large_err,
        reason = "Only the configuration reply is large, and this returns refusals."
    )]
    pub(super) fn invitation_check(
        &self,
        real: &str,
        invites: &[Invitation],
        limits: &Limits,
        now: Instant,
    ) -> Result<Vec<AffiliationItem>, Refusal> {
        if self.phase != Phase::Open {
            return Err(Refusal::Reply(Reply::ItemNotFound));
        }
        if !self.visits.contains_key(real) {
            return Err(Refusal::Reply(Reply::NotOccupant));
        }
        if !self.config.allowinvites && !administers(self.affiliations.of(bare_jid(real))) {
            return Err(Refusal::Reply(Reply::Forbidden));
        }
        if self.invitations.left(now) < invites.len() {
            return Err(Refusal::RateLimited(invites.len()));
        }
        if !self.config.membersonly {
            return Ok(Vec::new());
        }
        let mut distinct: Vec<&Invitation> = Vec::with_capacity(invites.len());
        for invite in invites {
            if !distinct.iter().any(|seen| seen.to == invite.to) {
                distinct.push(invite);
            }
        }
        let jids: Vec<&str> = distinct.iter().map(|invite| &*invite.to).collect();
        if !self
            .affiliations
            .admits_new_members(&jids, limits.max_affiliations_per_room)
        {
            return Err(Refusal::Reply(Reply::ResourceConstraint));
        }
        Ok(distinct
            .into_iter()
            .filter(|invite| self.affiliations.of(&invite.to).is_none())
            .map(|invite| AffiliationItem {
                jid: Arc::clone(&invite.to),
                affiliation: Some(Affiliation::Member),
                nick: None,
                reason: None,
                local: invite.local,
            })
            .collect())
    }

    /// Makes the members a members-only room adds, remembers each invitation, takes it from the budget and sends it.
    /// The inviter gets no answer when the room accepts, so that it learns nothing about the invitees.
    pub(super) fn invite<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        invites: Vec<Invitation>,
    ) -> Outcome<A> {
        let members = match self.invitation_check(real, &invites, ctx.limits, ctx.now) {
            Ok(members) => members,
            Err(Refusal::Reply(reply)) => return ctx.answer(reply),
            Err(Refusal::RateLimited(invitees)) => {
                self.metrics
                    .invitations(InvitationOutcome::RateLimited, invitees);
                return ctx.answer(Reply::ResourceConstraint);
            }
        };
        self.invitations.spend(invites.len(), ctx.now);
        let inviter: Arc<str> = Arc::from(bare_jid(real));
        let mut sent = Vec::with_capacity(invites.len());
        for invite in invites {
            let banned = self.is_banned(&invite.to);
            self.invitations
                .remember(Arc::clone(&invite.to), Arc::clone(&inviter), !banned);
            if !banned {
                sent.push(invite);
            }
        }
        for member in members {
            self.affiliations
                .set(&member.jid, member.affiliation, None, member.local);
            self.remembered.forget(&member.jid);
        }
        ctx.quiet().inviting(self.invited(inviter, sent))
    }

    /// Invites `members`, whom `real` just gave their first affiliation, as far as the budget lasts. None of them is in
    /// the room, because a members-only room keeps no occupant without an affiliation.
    pub(super) fn invite_members(
        &mut self,
        real: &str,
        mut members: Vec<Invitation>,
        now: Instant,
    ) -> Option<Invited> {
        // Also covers a temporary room that the same change emptied, because its end reset its settings.
        if members.is_empty() || !self.config.membersonly {
            return None;
        }
        let left = self.invitations.left(now);
        self.metrics.invitations(
            InvitationOutcome::RateLimited,
            members.len().saturating_sub(left),
        );
        members.truncate(left);
        self.invitations.spend(members.len(), now);
        let inviter: Arc<str> = Arc::from(bare_jid(real));
        for member in &members {
            self.invitations
                .remember(Arc::clone(&member.to), Arc::clone(&inviter), true);
        }
        self.invited(inviter, members)
    }

    /// Counts `invites` as sent and gives them the room password. None when there are none.
    fn invited(&self, inviter: Arc<str>, invites: Vec<Invitation>) -> Option<Invited> {
        if invites.is_empty() {
            return None;
        }
        self.metrics
            .invitations(InvitationOutcome::Sent, invites.len());
        let password = self
            .config
            .password_protected
            .then(|| self.config.secret.clone());
        Some(Invited {
            inviter,
            invites,
            password,
        })
    }

    /// Relays the decline of `real` once to `inviter`, only for an invitation the room remembers.
    pub(super) fn decline<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        inviter: Arc<str>,
        reason: Option<Arc<str>>,
    ) -> Outcome<A> {
        let invitee = bare_jid(real);
        if !self.invitations.withdraw(invitee, &inviter) {
            return ctx.answer(Reply::ItemNotFound);
        }
        ctx.told(
            Change::None,
            Event::Declined {
                invitee: Arc::from(invitee),
                inviter,
                reason,
            },
        )
    }
}
