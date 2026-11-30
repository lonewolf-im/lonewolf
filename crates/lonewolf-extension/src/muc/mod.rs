// SPDX-License-Identifier: Apache-2.0

mod address;
mod disco;
mod options;

#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_storage::Storage;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::{IqType, MessageType, RoutedStanza, StanzaErrorCondition, StanzaType};

use crate::delivery::{Failure, FailureKind, HandlerError};
use crate::discovery::Query;
use crate::service::{ServiceContext, ServiceHandler};
use crate::{
    Extension, ExtensionFactory, ExtensionFuture, HostOptions, OptionsError, RegistrationError,
    Slots,
};
use address::{Address, classify};
use options::MucOptions;

pub const NAME: &str = "muc";
pub const NAMESPACE: &str = "http://jabber.org/protocol/muc";

const INTERNAL: HandlerError = HandlerError::Stanza(StanzaErrorCondition::InternalServerError);
const REPLY_FAILURE: HandlerError = HandlerError::Internal {
    condition: StanzaErrorCondition::InternalServerError,
    failure: Failure {
        kind: FailureKind::Delivery,
        operation: "muc_discovery_reply",
    },
};

pub struct MucFactory;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    pub max_rooms: NonZeroUsize,
    pub max_occupants_per_room: NonZeroUsize,
}

/// One conference domain served for one host.
#[derive(Debug, Eq, PartialEq)]
pub struct Service {
    host: Box<str>,
    domain: Box<str>,
    limits: Limits,
}

impl Service {
    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn domain(&self) -> &str {
        &self.domain
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }
}

/// Serves every conference domain of the hosts that enable it.
pub struct Muc {
    services: Box<[Service]>,
}

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for MucFactory {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        Ok(Arc::new(Muc::from_hosts(hosts)?))
    }
}

impl Muc {
    fn from_hosts(hosts: &[HostOptions<'_>]) -> Result<Self, OptionsError> {
        let mut services: Vec<Service> = Vec::with_capacity(hosts.len());
        for host in hosts {
            let options = host.parse::<MucOptions>()?.unwrap_or_default();
            let fail = |reason: String| OptionsError {
                domain: host.domain.into(),
                reason,
            };
            let domain = options.conference_domain(host.domain).map_err(fail)?;
            if hosts.iter().any(|enabling| enabling.domain == &*domain) {
                return Err(fail(format!(
                    "domain {domain:?} is a host that enables muc"
                )));
            }
            if services.iter().any(|service| service.domain == domain) {
                return Err(fail(format!(
                    "domain {domain:?} is already used by another host"
                )));
            }
            services.push(Service {
                host: host.domain.into(),
                domain,
                limits: Limits {
                    max_rooms: options.max_rooms,
                    max_occupants_per_room: options.max_occupants_per_room,
                },
            });
        }
        Ok(Self {
            services: services.into(),
        })
    }

    pub fn services(&self) -> &[Service] {
        &self.services
    }

    fn service(&self, domain: &str) -> Option<&Service> {
        self.services
            .iter()
            .find(|service| &*service.domain == domain)
    }
}

impl<A: ChunkAllocator, S: Storage> Extension<A, S> for Muc {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        let service = self
            .services
            .iter()
            .find(|service| &*service.host == host)
            .ok_or_else(|| RegistrationError::InvalidOptions {
                extension: NAME,
                reason: format!("host {host:?} was not built"),
            })?;
        let domain = service.domain.clone();
        slots.service(&domain, self)
    }
}

impl<A: ChunkAllocator, S: Storage> ServiceHandler<A, S> for Muc {
    fn route<'a>(
        &'a self,
        stanza: RoutedStanza<A>,
        context: ServiceContext<'a, A, S>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let Some(service) = self.service(context.domain) else {
                return Err(StanzaErrorCondition::ServiceUnavailable.into());
            };
            let view = stanza.resolve().map_err(|_| INTERNAL)?;
            let Some(to) = view.to().map_err(|_| INTERNAL)? else {
                return Ok(());
            };
            let address = classify(to);
            let component_sender = view
                .from()
                .map_err(|_| INTERNAL)?
                .is_some_and(|from| context.outbound.is_component_domain(from.domainpart()));
            let refusal = match view.stanza_type() {
                StanzaType::Presence(_)
                | StanzaType::Iq(IqType::Result | IqType::Error)
                | StanzaType::Message(MessageType::Error) => {
                    tracing::debug!(
                        service_domain = service.domain(),
                        outcome = "ignored",
                        "conference stanza dropped"
                    );
                    return Ok(());
                }
                _ if component_sender && address.is_room_scoped() => {
                    StanzaErrorCondition::ServiceUnavailable
                }
                StanzaType::Message(_) => StanzaErrorCondition::ItemNotFound,
                StanzaType::Iq(_) if address != Address::Service => {
                    StanzaErrorCondition::ItemNotFound
                }
                StanzaType::Iq(kind) => {
                    let query = match (kind, view.children().map_err(|_| INTERNAL)?.next()) {
                        (IqType::Get, Some(child)) => {
                            Query::parse(child.map_err(|_| INTERNAL)?).map_err(|_| INTERNAL)?
                        }
                        _ => None,
                    };
                    let Some(query) = query else {
                        return Err(StanzaErrorCondition::ServiceUnavailable.into());
                    };
                    if query.node.is_some() {
                        return Err(StanzaErrorCondition::ItemNotFound.into());
                    }
                    let mut arena = context.outbound.arena().map_err(|_| REPLY_FAILURE)?;
                    let payload = disco::service_answer(query.kind, &mut arena).map_err(|_| {
                        HandlerError::Stanza(StanzaErrorCondition::ResourceConstraint)
                    })?;
                    let request = view
                        .to_builder_in(&mut arena)
                        .and_then(|builder| builder.build())
                        .map_err(|_| REPLY_FAILURE)?;
                    let reply = request
                        .reply_in(&mut arena)
                        .and_then(|builder| builder.child(payload))
                        .and_then(|builder| builder.build())
                        .map_err(|_| REPLY_FAILURE)?;
                    tracing::debug!(
                        service_domain = service.domain(),
                        outcome = "answered",
                        "conference discovery answered"
                    );
                    return context
                        .outbound
                        .route(RoutedStanza::from_parts(reply, arena))
                        .await
                        .map_err(|_| REPLY_FAILURE);
                }
            };
            tracing::debug!(
                service_domain = service.domain(),
                outcome = "refused",
                "conference request refused"
            );
            Err(refusal.into())
        })
    }
}
