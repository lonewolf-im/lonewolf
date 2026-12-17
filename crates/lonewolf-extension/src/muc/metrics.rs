// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;

/// How a room answered a new join.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum JoinOutcome {
    Admitted,
    Banned,
    MembersOnly,
    Password,
    NicknameConflict,
    RoomFull,
    Locked,
    VisitLimit,
}

impl JoinOutcome {
    pub(in crate::muc) const ALL: [Self; 8] = [
        Self::Admitted,
        Self::Banned,
        Self::MembersOnly,
        Self::Password,
        Self::NicknameConflict,
        Self::RoomFull,
        Self::Locked,
        Self::VisitLimit,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::Banned => "banned",
            Self::MembersOnly => "members_only",
            Self::Password => "password",
            Self::NicknameConflict => "nickname_conflict",
            Self::RoomFull => "room_full",
            Self::Locked => "locked",
            Self::VisitLimit => "visit_limit",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum DepartureReason {
    Left,
    Kicked,
    Banned,
    Unaffiliated,
    MembersOnly,
    Destroyed,
    Undeliverable,
    ErrorReply,
    Shutdown,
}

impl DepartureReason {
    pub(in crate::muc) const ALL: [Self; 9] = [
        Self::Left,
        Self::Kicked,
        Self::Banned,
        Self::Unaffiliated,
        Self::MembersOnly,
        Self::Destroyed,
        Self::Undeliverable,
        Self::ErrorReply,
        Self::Shutdown,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Kicked => "kicked",
            Self::Banned => "banned",
            Self::Unaffiliated => "unaffiliated",
            Self::MembersOnly => "members_only",
            Self::Destroyed => "destroyed",
            Self::Undeliverable => "undeliverable",
            Self::ErrorReply => "error_reply",
            Self::Shutdown => "shutdown",
        }
    }
}

/// Why the service refused a command before a room saw it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum RefusalReason {
    RoomQueue,
    RoomLimit,
    Unavailable,
}

impl RefusalReason {
    pub(in crate::muc) const ALL: [Self; 3] = [Self::RoomQueue, Self::RoomLimit, Self::Unavailable];

    fn as_str(self) -> &'static str {
        match self {
            Self::RoomQueue => "room_queue",
            Self::RoomLimit => "room_limit",
            Self::Unavailable => "unavailable",
        }
    }
}

/// What a room did with one invitee of an invitation request, or one new member of a members-only room.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum InvitationOutcome {
    Sent,
    RateLimited,
}

impl InvitationOutcome {
    pub(in crate::muc) const ALL: [Self; 2] = [Self::Sent, Self::RateLimited];

    fn as_str(self) -> &'static str {
        match self {
            Self::Sent => "sent",
            Self::RateLimited => "rate_limited",
        }
    }
}

/// What a registration request changed, or what the room did with a request for membership. Other requests that change
/// nothing are not counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum RegistrationOutcome {
    Reserved,
    Released,
    Forwarded,
    /// No owner or admin was in the room.
    Dropped,
    RateLimited,
}

impl RegistrationOutcome {
    pub(in crate::muc) const ALL: [Self; 5] = [
        Self::Reserved,
        Self::Released,
        Self::Forwarded,
        Self::Dropped,
        Self::RateLimited,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Released => "released",
            Self::Forwarded => "forwarded",
            Self::Dropped => "dropped",
            Self::RateLimited => "rate_limited",
        }
    }
}

/// The samples of every conference domain of the server together.
#[derive(Default)]
pub(in crate::muc) struct MucMetrics {
    rooms: AtomicU64,
    occupants: AtomicU64,
    joins: [AtomicU64; JoinOutcome::ALL.len()],
    departures: [AtomicU64; DepartureReason::ALL.len()],
    refusals: [AtomicU64; RefusalReason::ALL.len()],
    invitations: [AtomicU64; InvitationOutcome::ALL.len()],
    registrations: [AtomicU64; RegistrationOutcome::ALL.len()],
}

impl MucMetrics {
    pub(in crate::muc) fn room_opened(&self) {
        self.rooms.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn room_closed(&self) {
        self.rooms.fetch_sub(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn occupant_admitted(&self) {
        self.occupants.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn occupant_gone(&self) {
        self.occupants.fetch_sub(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn join(&self, outcome: JoinOutcome) {
        self.joins[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn departed(&self, reason: DepartureReason, visits: usize) {
        self.departures[reason as usize].fetch_add(visits as u64, Ordering::Relaxed);
    }

    pub(in crate::muc) fn command_refused(&self, reason: RefusalReason) {
        self.refusals[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::muc) fn invitations(&self, outcome: InvitationOutcome, invitees: usize) {
        self.invitations[outcome as usize].fetch_add(invitees as u64, Ordering::Relaxed);
    }

    pub(in crate::muc) fn registration(&self, outcome: RegistrationOutcome) {
        self.registrations[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(in crate::muc) fn rooms(&self) -> u64 {
        self.rooms.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn occupants(&self) -> u64 {
        self.occupants.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn joins(&self, outcome: JoinOutcome) -> u64 {
        self.joins[outcome as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn departures(&self, reason: DepartureReason) -> u64 {
        self.departures[reason as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn refusals(&self, reason: RefusalReason) -> u64 {
        self.refusals[reason as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn invited(&self, outcome: InvitationOutcome) -> u64 {
        self.invitations[outcome as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::muc) fn registrations(&self, outcome: RegistrationOutcome) -> u64 {
        self.registrations[outcome as usize].load(Ordering::Relaxed)
    }
}

pub(in crate::muc) struct MucCollector(pub(in crate::muc) Arc<MucMetrics>);

impl fmt::Debug for MucCollector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MucCollector")
            .finish_non_exhaustive()
    }
}

impl Collector for MucCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let metrics = &self.0;
        for (name, help, gauge) in [
            (
                "muc_rooms",
                "Rooms on the conference domains, dormant persistent rooms included.",
                &metrics.rooms,
            ),
            (
                "muc_occupants",
                "Room visits on the conference domains.",
                &metrics.occupants,
            ),
        ] {
            ConstGauge::new(gauge.load(Ordering::Relaxed)).encode(encoder.encode_descriptor(
                name,
                help,
                None,
                MetricType::Gauge,
            )?)?;
        }
        encode_counter(
            &mut encoder,
            "muc_joins",
            "New joins that a room answered, by outcome.",
            JoinOutcome::ALL.map(|outcome| {
                (
                    [("outcome", outcome.as_str())],
                    metrics.joins[outcome as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "muc_departures",
            "Room visits that ended, by reason.",
            DepartureReason::ALL.map(|reason| {
                (
                    [("reason", reason.as_str())],
                    metrics.departures[reason as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "muc_command_refusals",
            "Room commands that the conference service refused before a room saw them, by reason.",
            RefusalReason::ALL.map(|reason| {
                (
                    [("reason", reason.as_str())],
                    metrics.refusals[reason as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "muc_invitations",
            "Users whom rooms invited or did not invite for lack of invitation budget, by outcome.",
            InvitationOutcome::ALL.map(|outcome| {
                (
                    [("outcome", outcome.as_str())],
                    metrics.invitations[outcome as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "muc_registrations",
            "Registrations that changed a reserved nickname or asked for a membership, by outcome.",
            RegistrationOutcome::ALL.map(|outcome| {
                (
                    [("outcome", outcome.as_str())],
                    metrics.registrations[outcome as usize].load(Ordering::Relaxed),
                )
            }),
        )
    }
}

fn encode_counter<L: EncodeLabelSet>(
    encoder: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    samples: impl IntoIterator<Item = (L, u64)>,
) -> Result<(), fmt::Error> {
    let mut samples = samples
        .into_iter()
        .filter(|(_, value)| *value != 0)
        .peekable();
    if samples.peek().is_none() {
        return Ok(());
    }
    let mut family = encoder.encode_descriptor(name, help, None, MetricType::Counter)?;
    for (labels, value) in samples {
        ConstCounter::new(value).encode(family.encode_family(&labels)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use prometheus_client::encoding::text::encode;
    use prometheus_client::registry::Registry;

    use super::*;

    const ROOMS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_rooms Rooms on the conference domains, dormant persistent rooms included.\n",
        "# TYPE lonewolf_muc_rooms gauge\n",
    );
    const OCCUPANTS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_occupants Room visits on the conference domains.\n",
        "# TYPE lonewolf_muc_occupants gauge\n",
    );
    const JOINS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_joins New joins that a room answered, by outcome.\n",
        "# TYPE lonewolf_muc_joins counter\n",
    );
    const DEPARTURES_HEAD: &str = concat!(
        "# HELP lonewolf_muc_departures Room visits that ended, by reason.\n",
        "# TYPE lonewolf_muc_departures counter\n",
    );
    const REFUSALS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_command_refusals Room commands that the conference service refused before a room saw them, by reason.\n",
        "# TYPE lonewolf_muc_command_refusals counter\n",
    );
    const INVITATIONS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_invitations Users whom rooms invited or did not invite for lack of invitation budget, by outcome.\n",
        "# TYPE lonewolf_muc_invitations counter\n",
    );
    const REGISTRATIONS_HEAD: &str = concat!(
        "# HELP lonewolf_muc_registrations Registrations that changed a reserved nickname or asked for a membership, by outcome.\n",
        "# TYPE lonewolf_muc_registrations counter\n",
    );

    fn render(metrics: &Arc<MucMetrics>) -> String {
        let mut root = Registry::default();
        root.sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(MucCollector(Arc::clone(metrics))));
        let mut output = String::new();
        encode(&mut output, &root).unwrap();
        output
    }

    #[test]
    fn an_unused_service_exports_only_its_gauges() {
        let metrics = Arc::<MucMetrics>::default();

        assert_eq!(
            render(&metrics),
            format!(
                "{ROOMS_HEAD}lonewolf_muc_rooms 0\n{OCCUPANTS_HEAD}lonewolf_muc_occupants 0\n# EOF\n"
            )
        );
    }

    #[test]
    fn every_family_exports_each_label_value_it_counted() {
        let metrics = Arc::<MucMetrics>::default();
        metrics.room_opened();
        metrics.room_opened();
        metrics.room_closed();
        for _ in 0..3 {
            metrics.occupant_admitted();
        }
        metrics.occupant_gone();
        for outcome in JoinOutcome::ALL {
            metrics.join(outcome);
        }
        metrics.join(JoinOutcome::Admitted);
        for reason in DepartureReason::ALL {
            metrics.departed(reason, 1);
        }
        metrics.departed(DepartureReason::Destroyed, 4);
        for reason in RefusalReason::ALL {
            metrics.command_refused(reason);
        }
        metrics.invitations(InvitationOutcome::Sent, 3);
        metrics.invitations(InvitationOutcome::RateLimited, 2);
        for outcome in RegistrationOutcome::ALL {
            metrics.registration(outcome);
        }
        metrics.registration(RegistrationOutcome::Reserved);

        assert_eq!(
            render(&metrics),
            [
                ROOMS_HEAD,
                "lonewolf_muc_rooms 1\n",
                OCCUPANTS_HEAD,
                "lonewolf_muc_occupants 2\n",
                JOINS_HEAD,
                "lonewolf_muc_joins_total{outcome=\"admitted\"} 2\n",
                "lonewolf_muc_joins_total{outcome=\"banned\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"members_only\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"password\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"nickname_conflict\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"room_full\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"locked\"} 1\n",
                "lonewolf_muc_joins_total{outcome=\"visit_limit\"} 1\n",
                DEPARTURES_HEAD,
                "lonewolf_muc_departures_total{reason=\"left\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"kicked\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"banned\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"unaffiliated\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"members_only\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"destroyed\"} 5\n",
                "lonewolf_muc_departures_total{reason=\"undeliverable\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"error_reply\"} 1\n",
                "lonewolf_muc_departures_total{reason=\"shutdown\"} 1\n",
                REFUSALS_HEAD,
                "lonewolf_muc_command_refusals_total{reason=\"room_queue\"} 1\n",
                "lonewolf_muc_command_refusals_total{reason=\"room_limit\"} 1\n",
                "lonewolf_muc_command_refusals_total{reason=\"unavailable\"} 1\n",
                INVITATIONS_HEAD,
                "lonewolf_muc_invitations_total{outcome=\"sent\"} 3\n",
                "lonewolf_muc_invitations_total{outcome=\"rate_limited\"} 2\n",
                REGISTRATIONS_HEAD,
                "lonewolf_muc_registrations_total{outcome=\"reserved\"} 2\n",
                "lonewolf_muc_registrations_total{outcome=\"released\"} 1\n",
                "lonewolf_muc_registrations_total{outcome=\"forwarded\"} 1\n",
                "lonewolf_muc_registrations_total{outcome=\"dropped\"} 1\n",
                "lonewolf_muc_registrations_total{outcome=\"rate_limited\"} 1\n",
                "# EOF\n",
            ]
            .concat()
        );
    }

    #[test]
    fn zero_counters_and_counters_without_samples_are_absent() {
        let metrics = Arc::<MucMetrics>::default();
        metrics.join(JoinOutcome::Password);
        metrics.departed(DepartureReason::Kicked, 1);

        assert_eq!(
            render(&metrics),
            [
                ROOMS_HEAD,
                "lonewolf_muc_rooms 0\n",
                OCCUPANTS_HEAD,
                "lonewolf_muc_occupants 0\n",
                JOINS_HEAD,
                "lonewolf_muc_joins_total{outcome=\"password\"} 1\n",
                DEPARTURES_HEAD,
                "lonewolf_muc_departures_total{reason=\"kicked\"} 1\n",
                "# EOF\n",
            ]
            .concat()
        );
    }
}
