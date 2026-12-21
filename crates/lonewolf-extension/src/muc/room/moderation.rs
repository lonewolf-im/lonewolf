// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::ChunkAllocator;

use super::affiliations::deciding_items;
use super::rows::{Listed, StoredAffiliation};
use super::{
    Affiliation, AffiliationEntry, AffiliationItem, Change, Ctx, Event, Lapse, Lapsed, ListPage,
    MAX_OWNER_BYTES, MAX_OWNERS, Member, Occupant, Outcome, Output, PageRequest, Phase,
    RefusedItem, Regrade, Removal, Removed, Reply, Role, RoleItem, Room, Selection,
    VOICE_REQUEST_INTERVAL, VoiceRequest, Whois, administers, bare_jid, default_role, domain_of,
    select, targets_of,
};
use crate::muc::Limits;
use crate::muc::admin::{affiliation_item_len, role_item_len};
use crate::muc::invite::Invitation;
use crate::muc::metrics::DepartureReason;

/// What the requester may do, taken from before its request.
#[derive(Clone, Copy)]
struct Standing {
    /// A visit of the requester's bare JID is a moderator in the room.
    moderates: bool,
    /// A visit of the requester's bare JID is in the room.
    occupies: bool,
    /// The requester's bare JID's affiliation.
    affiliation: Option<Affiliation>,
}

impl Standing {
    fn administers(self) -> bool {
        administers(self.affiliation)
    }

    fn owns(self) -> bool {
        self.affiliation == Some(Affiliation::Owner)
    }
}

/// The refusal of one affiliation item checked against `current`, the affiliation that the item's address holds by
/// its own entry as the earlier items leave it. An owner makes any change but a self-ban, and gives a `persistent`
/// room only local owners. An admin changes only members, outcasts and users without an affiliation.
fn refusal(
    standing: Standing,
    requester: &str,
    current: Option<Affiliation>,
    item: &AffiliationItem,
    persistent: bool,
) -> Option<Reply> {
    if !standing.administers() {
        return Some(Reply::Forbidden);
    }
    let bans = item.affiliation == Some(Affiliation::Outcast);
    if bans && *item.jid == *requester {
        return Some(Reply::Conflict);
    }
    let grants_owner = item.affiliation == Some(Affiliation::Owner);
    if standing.owns() {
        return (persistent && grants_owner && !item.local).then_some(Reply::NotAllowed);
    }
    if grants_owner {
        return Some(Reply::Forbidden);
    }
    let touches =
        |affiliation| current == Some(affiliation) || item.affiliation == Some(affiliation);
    if touches(Affiliation::Owner) || touches(Affiliation::Admin) {
        return Some(if bans {
            Reply::NotAllowed
        } else {
            Reply::Forbidden
        });
    }
    None
}

/// The item that decides the affiliation of `bare` once `items` apply: its own last item while it keeps an entry of
/// its own, else the last item for its domain.
fn deciding<'a>(
    items: &'a [AffiliationItem],
    bare: &str,
    has_own_entry: bool,
) -> Option<&'a AffiliationItem> {
    let own = items.iter().rev().find(|item| *item.jid == *bare);
    if has_own_entry {
        return own;
    }
    let domain = bare
        .split_once('@')
        .and_then(|(_, domain)| items.iter().rev().find(|item| *item.jid == *domain));
    domain.or(own)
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
        let (mut moderates, mut occupies) = (false, false);
        for member in self
            .members
            .iter()
            .filter(|member| bare_jid(&member.real) == bare)
        {
            occupies = true;
            moderates |= member.role == Role::Moderator;
        }
        Standing {
            moderates,
            occupies,
            affiliation: self.affiliations.own(bare),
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
        if self.phase == Phase::Locked && !standing.owns() {
            return ctx.answer(Reply::ItemNotFound);
        }
        let mut steps: Vec<Option<Step>> = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            match self.check(&steps, standing, real, item) {
                Ok(step) => steps.push(step),
                Err(reply) => {
                    let mut outcome = ctx.answer(reply);
                    outcome.output.refused = items.into_iter().nth(index).map(RefusedItem::Role);
                    return outcome;
                }
            }
        }
        let actor = self.visits.get(real).map(|visit| Arc::clone(&visit.nick));
        let mut kicked: Vec<Removed> = Vec::new();
        let mut regraded: Vec<Regrade> = Vec::new();
        let mut withdrawn = Vec::new();
        for (step, item) in steps.into_iter().zip(items) {
            let Some(Step { real, role, kept }) = step else {
                continue;
            };
            let reason = item.reason;
            match role {
                None => {
                    let Some(nick) = self.visits.get(&*real).map(|visit| Arc::clone(&visit.nick))
                    else {
                        continue;
                    };
                    regraded.retain(|earlier| earlier.occupant.member.nick != nick);
                    for occupant in self.remove_occupant(&nick) {
                        if let Some(lapsed) = self.end_requests(occupant.visit) {
                            withdrawn.extend(lapsed.entries);
                        }
                        self.metrics.departed(DepartureReason::Kicked, 1);
                        kicked.push(Removed {
                            occupant,
                            reason: reason.clone(),
                            removal: Removal::Kicked,
                        });
                    }
                }
                Some(role) if kept => self.remember(&real, role, ctx.limits),
                Some(role) => {
                    let sessions = self.set_role(&real, role);
                    let Some(nick) = sessions.first().map(|first| Arc::clone(&first.member.nick))
                    else {
                        continue;
                    };
                    self.remember(&real, role, ctx.limits);
                    regraded.retain(|earlier| earlier.occupant.member.nick != nick);
                    regraded.extend(sessions.into_iter().map(|occupant| Regrade {
                        occupant,
                        reason: reason.clone(),
                    }));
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
    /// the target already holds it. An admin's role, like an owner's, never drops below moderator, and only an owner
    /// who is a moderator kicks an admin.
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
        if !standing.moderates && !standing.administers() {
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
            Some(Affiliation::Admin)
                if item.role.is_some() || !(standing.owns() && standing.moderates) =>
            {
                return Err(Reply::NotAllowed);
            }
            Some(Affiliation::Admin | Affiliation::Member | Affiliation::Outcast) | None => {}
        }
        let allowed = match (current, item.role) {
            (Role::Moderator, None) => standing.administers() && standing.moderates,
            (Role::Moderator, Some(_)) | (_, Some(Role::Moderator)) => standing.administers(),
            (Role::Participant | Role::Visitor, _) => standing.moderates,
        };
        let own = self
            .visits
            .get(requester)
            .is_some_and(|visit| visit.nick == target.nick);
        if !allowed || (item.role.is_none() && own) {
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
        if self.phase == Phase::Locked && !standing.owns() {
            return ctx.answer(Reply::ItemNotFound);
        }
        if !standing.moderates && !standing.administers() {
            return ctx.answer(Reply::Forbidden);
        }
        let mut holders: Vec<&Member> = self
            .members
            .iter()
            .filter(|member| member.shown && member.role == role)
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
        let moderators = targets_of(&self.members, &self.targets, |member| {
            member.role == Role::Moderator
        });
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
            .visits
            .get(jid)
            .filter(|visit| *visit.nick == *nick)
            .and_then(|_| self.row(jid))
            .filter(|member| member.role == Role::Visitor)
            .map(|member| Arc::clone(&member.real))
        else {
            return ctx.answer(Reply::ItemNotFound);
        };
        let sessions = self.set_role(&target, Role::Participant);
        if sessions.is_empty() {
            return ctx.quiet();
        }
        self.remember(&target, Role::Participant, ctx.limits);
        let event = Event::Moderated {
            kicked: Vec::new(),
            regraded: sessions
                .into_iter()
                .map(|occupant| Regrade {
                    occupant,
                    reason: None,
                })
                .collect(),
            actor: self.visits.get(real).map(|visit| Arc::clone(&visit.nick)),
            targets: Arc::clone(&self.targets),
            whois: self.config.whois,
        };
        ctx.told(Change::Moderated, event)
    }

    /// Applies every affiliation item or none. Each item is checked against the room as the earlier items leave it,
    /// with the requester's standing from before the request, and the last-owner rule and the limits against the
    /// entries the whole set leaves. One pass over the occupants then updates every visit whose affiliation changed
    /// and removes those that may no longer stay. A members-only room invites the users who became members without
    /// having an entry of their own before.
    pub(super) fn change_affiliations<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_>,
        real: &str,
        items: Vec<AffiliationItem>,
    ) -> Outcome<A> {
        if let Some((reply, index)) = self.affiliation_refusal(real, &items, ctx.limits) {
            let mut outcome = ctx.answer(reply);
            outcome.output.refused = index
                .and_then(|index| items.into_iter().nth(index))
                .map(RefusedItem::Affiliation);
            return outcome;
        }
        let changed: Vec<&str> = deciding_items(&items)
            .filter(|item| self.affiliations.own(&item.jid) != item.affiliation)
            .map(|item| &*item.jid)
            .collect();
        let new_members = self
            .new_members(&items)
            .map(|item| Invitation {
                to: Arc::clone(&item.jid),
                local: item.local,
                reason: item.reason.clone(),
                continues: None,
            })
            .collect();
        for item in &items {
            self.affiliations.set(
                &item.jid,
                item.affiliation,
                item.reason.as_ref(),
                item.local,
            );
            if let Some(nick) = item.reservation() {
                self.affiliations.reserve(&item.jid, nick);
            }
        }
        let affiliations = &self.affiliations;
        self.remembered.forget_where(|bare| {
            changed.iter().any(|jid| {
                **jid == *bare || (affiliations.own(bare).is_none() && **jid == *domain_of(bare))
            })
        });
        let actor = self.visits.get(real).map(|visit| Arc::clone(&visit.nick));
        let regraded = self.regrade_affiliated(&items, actor);
        let invited = self.invite_members(real, new_members, ctx.granted, ctx.now);
        match regraded {
            Some((event, lapsed)) => ctx
                .changed(Change::Moderated, event, Reply::Done)
                .lapsing(lapsed),
            None => ctx.answer(Reply::Done),
        }
        .inviting(invited)
    }

    /// The items of `items` that make a user without an entry of their own a member.
    pub(super) fn new_members<'a>(
        &self,
        items: &'a [AffiliationItem],
    ) -> impl Iterator<Item = &'a AffiliationItem> {
        deciding_items(items).filter(|item| {
            item.affiliation == Some(Affiliation::Member)
                && self.affiliations.own(&item.jid).is_none()
        })
    }

    /// The refusal of the affiliation set `items` from `real`, with the index of the item that the refusal names, or None
    /// when the set applies. A set that leaves no owner, or too many, names no item.
    pub(super) fn affiliation_refusal(
        &self,
        real: &str,
        items: &[AffiliationItem],
        limits: &Limits,
    ) -> Option<(Reply, Option<usize>)> {
        let requester = bare_jid(real);
        let standing = self.standing(real);
        if self.phase == Phase::Locked && !standing.owns() {
            return Some((Reply::ItemNotFound, None));
        }
        for (index, item) in items.iter().enumerate() {
            let current = items[..index]
                .iter()
                .rev()
                .find(|earlier| earlier.jid == item.jid)
                .map_or_else(
                    || self.affiliations.own(&item.jid),
                    |earlier| earlier.affiliation,
                );
            if let Some(reply) = refusal(standing, requester, current, item, self.config.persistent)
            {
                return Some((reply, Some(index)));
            }
            if let Some(Some(nick)) = item.reservation()
                && self.nick_conflicts(nick, &item.jid, &items[..index])
            {
                return Some((Reply::Conflict, Some(index)));
            }
        }
        self.limit_refusal(items, limits).map(|reply| (reply, None))
    }

    /// The refusal of `items` because of the owners and entries that the whole set would leave.
    pub(super) fn limit_refusal(
        &self,
        items: &[AffiliationItem],
        limits: &Limits,
    ) -> Option<Reply> {
        let (owners, bytes) = self.affiliations.owners_after(items);
        if owners == 0 {
            return Some(Reply::Conflict);
        }
        if owners > MAX_OWNERS || bytes > MAX_OWNER_BYTES {
            return Some(Reply::ResourceConstraint);
        }
        (!self
            .affiliations
            .admits(items, limits.max_affiliations_per_room))
        .then_some(Reply::ResourceConstraint)
    }

    /// Whether `jid` cannot reserve `nick` once `earlier` apply, because another user reserved it or uses it in the
    /// room right now.
    pub(super) fn nick_conflicts(
        &self,
        nick: &str,
        jid: &str,
        earlier: &[AffiliationItem],
    ) -> bool {
        self.affiliations
            .reserved_after(nick, earlier)
            .is_some_and(|holder| holder != jid)
            || self
                .nicks
                .get(nick)
                .is_some_and(|occupant| bare_jid(occupant) != jid)
    }

    /// The rows that the accepted set `items` changes: the entry each changed address ends with, the last item for an
    /// address deciding it, and the addresses that lose their row, also those that become owners, because the record
    /// keeps the owners.
    pub(super) fn affiliation_rows(
        &self,
        items: &[AffiliationItem],
    ) -> (Vec<StoredAffiliation>, Vec<Arc<str>>) {
        let mut put = Vec::new();
        let mut delete = Vec::new();
        for item in deciding_items(items) {
            let reason = item.reason.as_deref();
            let nick = self.affiliations.nick_after(&item.jid, items);
            if self
                .affiliations
                .holds(&item.jid, item.affiliation, reason, nick)
            {
                continue;
            }
            match item.affiliation.and_then(Listed::of) {
                Some(affiliation) => put.push(StoredAffiliation {
                    jid: Arc::clone(&item.jid),
                    affiliation,
                    reason: item
                        .reason
                        .clone()
                        .filter(|_| affiliation == Listed::Outcast),
                    nick: nick.cloned(),
                }),
                None if self.lists(&item.jid) => delete.push(Arc::clone(&item.jid)),
                None => {}
            }
        }
        (put, delete)
    }

    /// Removes the affiliations, remembered roles, remembered invitations, recent registration requests and recent
    /// writes of `accounts`, bare JIDs of deleted local accounts, moves the room to its first remaining owner when one
    /// of them holds it, and tells the occupants what that changes, as a change of each affiliation to none without an
    /// actor or a reason would. Keeps an owner that no other owner would replace. A domain ban stays, so a visit that
    /// only its own entry exempted from that ban is removed, and so is every visit of those accounts in a members-only
    /// room.
    pub(super) fn forget_accounts<A: ChunkAllocator>(
        &mut self,
        accounts: &[Box<str>],
    ) -> Output<A> {
        let mut changed = false;
        for account in accounts {
            changed |= self.affiliations.forget(account);
            self.remembered.forget(account);
            self.invitations.forget(account);
            self.requesters.forget(account);
            self.writers.forget(account);
        }
        self.holder.forget(&self.affiliations, |jid| {
            accounts.iter().any(|account| **account == *jid)
        });
        let mut output = Output {
            reply: None,
            refused: None,
            request: None,
            visit: None,
            event: None,
            invited: None,
            lapsed: None,
        };
        if changed && let Some((event, lapsed)) = self.regrade_affiliated(&[], None) {
            output.event = Some(event);
            output.lapsed = lapsed;
        }
        output
    }

    /// Gives every visit whose affiliation changed its new affiliation and role, and removes the visits that a ban now
    /// covers or that a members-only or locked room no longer admits. Returns the event that tells the occupants, or None when no
    /// visit changed. `items` give the reasons.
    fn regrade_affiliated<A: ChunkAllocator>(
        &mut self,
        items: &[AffiliationItem],
        actor: Option<Arc<str>>,
    ) -> Option<(Event<A>, Option<Lapsed>)> {
        let (leaving, regraded) = self.apply_affiliations(items);
        let removed = self.remove_visits(leaving.iter().map(|(real, _)| &**real));
        let mut kicked = Vec::with_capacity(removed.len());
        let mut withdrawn = Vec::new();
        // Both lists are in join order, so one forward walk pairs each removed visit with its reason.
        let mut reasons = leaving.into_iter();
        for occupant in removed {
            if let Some(lapsed) = self.end_requests(occupant.visit) {
                withdrawn.extend(lapsed.entries);
            }
            let reason = reasons
                .find(|(real, _)| *real == occupant.member.real)
                .and_then(|(_, reason)| reason);
            let removal = if occupant.member.affiliation == Some(Affiliation::Outcast) {
                Removal::Banned
            } else {
                Removal::Unaffiliated
            };
            self.metrics.departed(removal.into(), 1);
            kicked.push(Removed {
                occupant,
                reason,
                removal,
            });
        }
        if kicked.is_empty() && regraded.is_empty() {
            return None;
        }
        let event = Event::Moderated {
            kicked,
            regraded,
            actor,
            targets: Arc::clone(&self.targets),
            whois: self.config.whois,
        };
        Some((event, Lapsed::new(Lapse::Withdrawn, withdrawn)))
    }

    /// Gives every visit whose affiliation `items` changed its new affiliation and role. Returns the visits that a ban
    /// now covers, that lost every affiliation in a members-only room or that lost owner status in a locked room, which
    /// keep their role until they are removed,
    /// and the regraded visits, each with the reason of the item that decided its affiliation.
    #[expect(
        clippy::type_complexity,
        reason = "The leaving visits are only named here and by the one caller that removes them."
    )]
    fn apply_affiliations(
        &mut self,
        items: &[AffiliationItem],
    ) -> (Vec<(Arc<str>, Option<Arc<str>>)>, Vec<Regrade>) {
        let (moderated, whois) = (self.config.moderated, self.config.whois);
        let membersonly = self.config.membersonly;
        let locked = self.phase == Phase::Locked;
        let mut leaving = Vec::new();
        let mut regraded = Vec::new();
        let members = Arc::make_mut(&mut self.members);
        let targets = Arc::make_mut(&mut self.targets);
        for (member, target) in members.iter_mut().zip(targets.iter_mut()) {
            let bare = bare_jid(&member.real);
            let affiliation = self.affiliations.of(bare);
            if affiliation == member.affiliation {
                continue;
            }
            let reason = deciding(items, bare, self.affiliations.own(bare).is_some())
                .and_then(|item| item.reason.clone());
            let was_administering = administers(member.affiliation);
            member.affiliation = affiliation;
            if affiliation == Some(Affiliation::Outcast)
                || (membersonly && affiliation.is_none())
                || (locked && affiliation != Some(Affiliation::Owner))
            {
                leaving.push((Arc::clone(&member.real), reason));
                continue;
            }
            let stays_moderator = !was_administering && member.role == Role::Moderator;
            if administers(affiliation) || stays_moderator {
                member.role = Role::Moderator;
            } else {
                member.role = default_role(affiliation, moderated);
            }
            // Members and targets are kept in join order, and a pair that names two visits reveals nothing.
            target.sees_jids = member.real == target.real && whois.reveals_to(member.role);
            let Some(visit) = self.visits.get(&*member.real) else {
                continue;
            };
            regraded.push(Regrade {
                occupant: Occupant {
                    member: member.clone(),
                    visit: visit.number,
                },
                reason,
            });
        }
        (leaving, regraded)
    }

    /// Whether the requester may read the list of `affiliation`. The ban list is for admins and owners; in a
    /// non-anonymous room the member list is also for occupants and members, and the admin and owner lists are also
    /// for occupants, members and admins.
    fn may_list(&self, standing: Standing, affiliation: Affiliation) -> bool {
        let open = self.config.whois == Whois::Anyone;
        let member = standing.affiliation == Some(Affiliation::Member);
        match affiliation {
            Affiliation::Outcast => standing.administers(),
            Affiliation::Member => {
                standing.administers() || (open && (standing.occupies || member))
            }
            Affiliation::Admin | Affiliation::Owner => {
                standing.owns() || (open && (standing.occupies || member || standing.administers()))
            }
        }
    }

    /// Answers with the page that `page` asks of the addresses holding `affiliation`, in byte order of the address.
    /// Access is checked first, so that a refused requester learns nothing about the list.
    pub(super) fn affiliation_list<A: ChunkAllocator>(
        &self,
        ctx: Ctx<'_>,
        real: &str,
        affiliation: Affiliation,
        page: &PageRequest,
    ) -> Outcome<A> {
        let standing = self.standing(real);
        if self.phase == Phase::Locked && !standing.owns() {
            return ctx.answer(Reply::ItemNotFound);
        }
        if !self.may_list(standing, affiliation) {
            return ctx.answer(Reply::Forbidden);
        }
        let holders: Vec<_> = self.affiliations.holding(affiliation).collect();
        let Selection { range, set } = select(
            &holders,
            |(jid, ..)| jid,
            |(jid, reason, nick)| {
                affiliation_item_len(
                    affiliation,
                    jid,
                    nick.map(|nick| &**nick),
                    reason.map(|reason| &**reason),
                )
            },
            page,
        );
        let items = holders[range]
            .iter()
            .map(|(jid, reason, nick)| AffiliationEntry {
                jid: Arc::clone(jid),
                nick: nick.cloned(),
                reason: reason.cloned(),
            })
            .collect();
        ctx.answer(Reply::AffiliationList {
            affiliation,
            page: ListPage { items, set },
        })
    }

    /// Gives `role` to every session of the occupant of the session `real`. Returns those sessions in join order.
    fn set_role(&mut self, real: &str, role: Role) -> Vec<Occupant> {
        let Some(nick) = self.visits.get(real).map(|visit| Arc::clone(&visit.nick)) else {
            return Vec::new();
        };
        let sees_jids = self.config.whois.reveals_to(role);
        let members = Arc::make_mut(&mut self.members);
        let targets = Arc::make_mut(&mut self.targets);
        let mut sessions = Vec::new();
        for (member, target) in members.iter_mut().zip(targets.iter_mut()) {
            // Members and targets are kept in join order, and a pair that names two visits changes nothing.
            if member.nick != nick || member.real != target.real {
                continue;
            }
            member.role = role;
            target.sees_jids = sees_jids;
            sessions.push(Occupant {
                member: member.clone(),
                visit: target.visit,
            });
        }
        sessions
    }

    /// Removes every session of the occupant `nick`. Returns them in join order.
    fn remove_occupant(&mut self, nick: &str) -> Vec<Occupant> {
        let reals: Vec<Arc<str>> = self
            .members
            .iter()
            .filter(|member| *member.nick == *nick)
            .map(|member| Arc::clone(&member.real))
            .collect();
        self.remove_visits(reals.iter().map(|real| &**real))
    }
}
