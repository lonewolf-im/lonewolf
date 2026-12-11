// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::ChunkAllocator;

use super::{
    Affiliation, Change, Ctx, Event, Lapse, Lapsed, ListPage, Member, Occupant, Outcome,
    PageRequest, Phase, Regrade, Reply, Role, RoleItem, Room, Selection, Target,
    VOICE_REQUEST_INTERVAL, VoiceRequest, bare_jid, select,
};
use crate::muc::admin::role_item_len;

/// What the requester may do, taken from before its request.
#[derive(Clone, Copy)]
struct Standing {
    /// A visit of the requester's bare JID is a moderator in the room.
    moderates: bool,
    /// The requester's bare JID owns the room.
    administers: bool,
}

/// One accepted item: the visit `real` gets `role`, or leaves when `role` is None.
struct Step {
    real: Arc<str>,
    role: Option<Role>,
    /// The target already holds `role`, which the room only remembers.
    kept: bool,
}

impl Room {
    fn standing(&self, real: &str) -> Standing {
        let bare = bare_jid(real);
        Standing {
            moderates: self
                .members
                .iter()
                .any(|member| member.role == Role::Moderator && bare_jid(&member.real) == bare),
            administers: self.is_owner(bare),
        }
    }

    /// Applies every role item or none. Each item is checked against the room as the earlier items leave it.
    pub(super) fn moderate<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        items: Vec<RoleItem>,
    ) -> Outcome<A> {
        let standing = self.standing(real);
        if self.phase == Phase::Locked && !standing.administers {
            return ctx.answer(Reply::ItemNotFound);
        }
        let mut steps: Vec<Option<Step>> = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            match self.check(&steps, standing, real, item) {
                Ok(step) => steps.push(step),
                Err(reply) => {
                    let mut outcome = ctx.answer(reply);
                    outcome.output.refused = items.into_iter().nth(index);
                    return outcome;
                }
            }
        }
        let actor = self.visits.get(real).map(|visit| Arc::clone(&visit.nick));
        let mut kicked: Vec<Regrade> = Vec::new();
        let mut regraded: Vec<Regrade> = Vec::new();
        let mut withdrawn = Vec::new();
        for (step, item) in steps.into_iter().zip(items) {
            let Some(Step { real, role, kept }) = step else {
                continue;
            };
            let reason = item.reason;
            match role {
                None => {
                    let Some(occupant) = self.remove_visit(&real) else {
                        continue;
                    };
                    regraded.retain(|earlier| earlier.occupant.visit != occupant.visit);
                    if let Some(lapsed) = self.end_requests(occupant.visit) {
                        withdrawn.extend(lapsed.entries);
                    }
                    kicked.push(Regrade { occupant, reason });
                }
                Some(role) if kept => self.remember(&real, role),
                Some(role) => {
                    let Some(occupant) = self.set_role(&real, role) else {
                        continue;
                    };
                    self.remember(&real, role);
                    let regrade = Regrade { occupant, reason };
                    match regraded
                        .iter_mut()
                        .find(|earlier| earlier.occupant.visit == regrade.occupant.visit)
                    {
                        Some(earlier) => *earlier = regrade,
                        None => regraded.push(regrade),
                    }
                }
            }
        }
        if kicked.is_empty() && regraded.is_empty() {
            return ctx.answer(Reply::Done);
        }
        let event = Event::Moderated {
            kicked,
            regraded,
            actor,
            targets: Arc::clone(&self.targets),
            whois: self.config.whois,
        };
        ctx.changed(Change::Moderated, event, Reply::Done)
            .lapsing(Lapsed::new(Lapse::Withdrawn, withdrawn))
    }

    /// The change `item` makes, or the refusal. None, or a kept step when the sender could have given the role, when
    /// the target already holds it.
    /// Standing is checked before the nick, so that a sender without it cannot learn which nicks exist.
    #[expect(
        clippy::result_large_err,
        reason = "Only the configuration reply is large, and this returns refusals."
    )]
    fn check(
        &self,
        earlier: &[Option<Step>],
        standing: Standing,
        requester: &str,
        item: &RoleItem,
    ) -> Result<Option<Step>, Reply> {
        if !standing.moderates && !standing.administers {
            return Err(Reply::Forbidden);
        }
        let target = self
            .nicks
            .get(&*item.nick)
            .and_then(|real| self.members.iter().find(|member| *member.real == **real))
            .ok_or(Reply::ItemNotFound)?;
        let current = earlier
            .iter()
            .rev()
            .flatten()
            .find(|step| step.real == target.real)
            .map_or(Some(target.role), |step| step.role)
            .ok_or(Reply::ItemNotFound)?;
        if item.role == Some(current) {
            let kept = current != Role::Moderator && standing.moderates;
            return Ok(kept.then(|| Step {
                real: Arc::clone(&target.real),
                role: item.role,
                kept: true,
            }));
        }
        match target.affiliation {
            Some(Affiliation::Owner) => return Err(Reply::NotAllowed),
            None => {}
        }
        let allowed = match (current, item.role) {
            (Role::Moderator, None) => standing.administers && standing.moderates,
            (Role::Moderator, Some(_)) | (_, Some(Role::Moderator)) => standing.administers,
            (Role::Participant | Role::Visitor, _) => standing.moderates,
        };
        if !allowed || (item.role.is_none() && *target.real == *requester) {
            return Err(Reply::Forbidden);
        }
        Ok(Some(Step {
            real: Arc::clone(&target.real),
            role: item.role,
            kept: false,
        }))
    }

    /// Answers with the page that `page` asks of the occupants holding `role`, in byte order of their nicks.
    pub(super) fn role_list<A: ChunkAllocator>(
        &self,
        ctx: Ctx<'_>,
        real: &str,
        role: Role,
        page: &PageRequest,
    ) -> Outcome<A> {
        let standing = self.standing(real);
        if self.phase == Phase::Locked && !standing.administers {
            return ctx.answer(Reply::ItemNotFound);
        }
        if !standing.moderates && !standing.administers {
            return ctx.answer(Reply::Forbidden);
        }
        let mut holders: Vec<&Member> = self
            .members
            .iter()
            .filter(|member| member.role == role)
            .collect();
        holders.sort_unstable_by(|a, b| a.nick.cmp(&b.nick));
        let Selection { range, set } = select(
            &holders,
            |member| &member.nick,
            |member| role_item_len(member),
            page,
        );
        let items = holders[range]
            .iter()
            .map(|member| Member::clone(member))
            .collect();
        ctx.answer(Reply::RoleList(ListPage { items, set }))
    }

    pub(super) fn voice<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        request: VoiceRequest,
    ) -> Outcome<A> {
        if self.phase != Phase::Open {
            return ctx.answer(Reply::ItemNotFound);
        }
        match request {
            VoiceRequest::Ask => self.ask_voice(ctx, real),
            VoiceRequest::Decide { nick, jid, allow } => {
                self.decide_voice(ctx, real, &nick, &jid, allow)
            }
        }
    }

    /// Forwards at most one request per visit and interval. A sender with voice, or with no moderator to ask, gets no
    /// answer.
    fn ask_voice<A: ChunkAllocator>(&mut self, ctx: Ctx<'_>, real: &str) -> Outcome<A> {
        let Some(asker) = self.members.iter().find(|member| &*member.real == real) else {
            return ctx.answer(Reply::NotAcceptable);
        };
        if self.config.gives_voice(asker.role) {
            return ctx.quiet();
        }
        let Some(visit) = self.visits.get_mut(real) else {
            return ctx.quiet();
        };
        if visit
            .voice_asked
            .is_some_and(|last| ctx.now.saturating_duration_since(last) < VOICE_REQUEST_INTERVAL)
        {
            return ctx.answer(Reply::ResourceConstraint);
        }
        let moderators: Vec<Target> = self
            .members
            .iter()
            .filter(|member| member.role == Role::Moderator)
            .filter_map(|member| {
                self.targets
                    .iter()
                    .find(|target| target.real == member.real)
                    .cloned()
            })
            .collect();
        if moderators.is_empty() {
            return ctx.quiet();
        }
        visit.voice_asked = Some(ctx.now);
        let event = Event::VoiceAsked {
            nick: Arc::clone(&asker.nick),
            real: Arc::clone(&asker.real),
            moderators,
        };
        ctx.told(Change::None, event)
    }

    /// Gives voice to the visitor `nick` when the moderator allows it and `jid` still holds that nick. The change
    /// reaches every occupant as a role item would, and the moderator gets no other answer.
    fn decide_voice<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        nick: &str,
        jid: &str,
        allow: bool,
    ) -> Outcome<A> {
        if !self.standing(real).moderates {
            return ctx.answer(Reply::Forbidden);
        }
        if !allow {
            return ctx.quiet();
        }
        let Some(target) = self
            .nicks
            .get(nick)
            .filter(|holder| ***holder == *jid)
            .and_then(|holder| self.members.iter().find(|member| *member.real == **holder))
            .filter(|member| member.role == Role::Visitor)
            .map(|member| Arc::clone(&member.real))
        else {
            return ctx.answer(Reply::ItemNotFound);
        };
        let Some(occupant) = self.set_role(&target, Role::Participant) else {
            return ctx.quiet();
        };
        self.remember(&target, Role::Participant);
        let event = Event::Moderated {
            kicked: Vec::new(),
            regraded: vec![Regrade {
                occupant,
                reason: None,
            }],
            actor: self.visits.get(real).map(|visit| Arc::clone(&visit.nick)),
            targets: Arc::clone(&self.targets),
            whois: self.config.whois,
        };
        ctx.told(Change::Moderated, event)
    }

    fn set_role(&mut self, real: &str, role: Role) -> Option<Occupant> {
        let visit = self.visits.get(real)?.number;
        let sees_jids = self.config.whois.reveals_to(role);
        let member = Arc::make_mut(&mut self.members)
            .iter_mut()
            .find(|member| &*member.real == real)?;
        member.role = role;
        let occupant = Occupant {
            member: member.clone(),
            visit,
        };
        let target = Arc::make_mut(&mut self.targets)
            .iter_mut()
            .find(|target| target.visit == visit)?;
        target.sees_jids = sees_jids;
        Some(occupant)
    }
}
