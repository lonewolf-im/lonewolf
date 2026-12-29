// SPDX-License-Identifier: Apache-2.0

use super::{AccessModel, NodeConfig, Refusal, Standing};

/// Whether a requester may read a node, or which rule of its access model says no.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    Granted,
    PresenceRequired,
    NotInRosterGroup,
    Closed,
}

impl Access {
    /// The standard error for a requester that may not read the node.
    pub const fn granted(self) -> Result<(), Refusal> {
        Err(match self {
            Self::Granted => return Ok(()),
            Self::PresenceRequired => Refusal::PresenceRequired,
            Self::NotInRosterGroup => Refusal::NotInRosterGroup,
            Self::Closed => Refusal::ClosedNode,
        })
    }
}

pub fn read_access(config: &NodeConfig, standing: &Standing<'_>) -> Access {
    match (config.access, standing) {
        (_, Standing::Owner)
        | (AccessModel::Open, _)
        | (AccessModel::Presence, Standing::Contact { .. }) => Access::Granted,
        (AccessModel::Presence, Standing::Other) => Access::PresenceRequired,
        (AccessModel::Roster, Standing::Contact { groups })
            if groups.iter().any(|group| {
                config
                    .roster_groups
                    .binary_search_by(|allowed| allowed.as_str().cmp(group))
                    .is_ok()
            }) =>
        {
            Access::Granted
        }
        (AccessModel::Roster, _) => Access::NotInRosterGroup,
        (AccessModel::Whitelist, _) => Access::Closed,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::pubsub::config::tests::presence_config;

    #[test]
    fn each_access_model_admits_the_requesters_it_names() {
        let friends = Standing::Contact {
            groups: &["Work", "Friends"],
        };
        let colleague = Standing::Contact { groups: &["Work"] };
        let ungrouped = Standing::Contact { groups: &[] };
        for (model, answers) in [
            (AccessModel::Open, [Access::Granted; 5]),
            (
                AccessModel::Presence,
                [
                    Access::Granted,
                    Access::Granted,
                    Access::Granted,
                    Access::Granted,
                    Access::PresenceRequired,
                ],
            ),
            (
                AccessModel::Roster,
                [
                    Access::Granted,
                    Access::Granted,
                    Access::NotInRosterGroup,
                    Access::NotInRosterGroup,
                    Access::NotInRosterGroup,
                ],
            ),
            (
                AccessModel::Whitelist,
                [
                    Access::Granted,
                    Access::Closed,
                    Access::Closed,
                    Access::Closed,
                    Access::Closed,
                ],
            ),
        ] {
            let config = NodeConfig {
                access: model,
                roster_groups: vec!["Family".into(), "Friends".into()],
                ..presence_config()
            };
            let standings = [
                Standing::Owner,
                friends,
                colleague,
                ungrouped,
                Standing::Other,
            ];
            assert_eq!(
                standings.map(|standing| read_access(&config, &standing)),
                answers,
                "{model:?}"
            );
        }
    }

    #[test]
    fn a_node_admits_a_contact_when_one_of_its_groups_has_exactly_an_allowed_name() {
        let lists = || prop::collection::vec("[aAé]{1,2}", 0..6);
        proptest!(|(allowed in lists(), groups in lists())| {
            let submitted = NodeConfig {
                access: AccessModel::Roster,
                roster_groups: allowed.clone(),
                ..presence_config()
            };
            let config = NodeConfig::decode(&submitted.encode());
            let config = config.ok_or(TestCaseError::fail("unreadable"))?;
            let is_named = groups.iter().any(|group| allowed.contains(group));
            let groups: Vec<_> = groups.iter().map(String::as_str).collect();
            let access = read_access(&config, &Standing::Contact { groups: &groups });
            prop_assert_eq!(access == Access::Granted, is_named);
        });
    }

    #[test]
    fn each_denial_has_its_standard_error() {
        for (access, expected) in [
            (Access::Granted, Ok(())),
            (Access::PresenceRequired, Err(Refusal::PresenceRequired)),
            (Access::NotInRosterGroup, Err(Refusal::NotInRosterGroup)),
            (Access::Closed, Err(Refusal::ClosedNode)),
        ] {
            assert_eq!(access.granted(), expected);
        }
    }

    #[test]
    fn a_node_that_allows_no_group_is_closed_to_contacts() {
        let config = NodeConfig {
            access: AccessModel::Roster,
            ..presence_config()
        };
        let contact = Standing::Contact {
            groups: &["Friends"],
        };
        assert_eq!(read_access(&config, &contact), Access::NotInRosterGroup);
        assert_eq!(read_access(&config, &Standing::Owner), Access::Granted);
    }
}
