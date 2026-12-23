// SPDX-License-Identifier: Apache-2.0

use super::{AccessModel, NodeConfig, Standing};

/// Whether a requester may read a node, or which rule of its access model says no.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    Granted,
    PresenceRequired,
    NotInRosterGroup,
    Closed,
}

pub fn read_access(config: &NodeConfig, standing: &Standing<'_>) -> Access {
    match (config.access, standing) {
        (_, Standing::Owner)
        | (AccessModel::Open, _)
        | (AccessModel::Presence, Standing::Contact { .. }) => Access::Granted,
        (AccessModel::Presence, Standing::Other) => Access::PresenceRequired,
        (AccessModel::Roster, Standing::Contact { groups })
            if groups
                .iter()
                .any(|group| config.roster_groups.iter().any(|allowed| allowed == group)) =>
        {
            Access::Granted
        }
        (AccessModel::Roster, _) => Access::NotInRosterGroup,
        (AccessModel::Whitelist, _) => Access::Closed,
    }
}

#[cfg(test)]
mod tests {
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
