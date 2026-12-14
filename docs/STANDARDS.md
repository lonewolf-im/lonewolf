# XMPP support

This page lists the XMPP standards that Lonewolf supports: XMPP extensions (XEPs), external components and the core RFCs. For each one, it explains what you get, how to turn it on, and where support stops. Each entry also links to example tests that show the behavior.

Out of the box, Lonewolf enables `roster`, `offline`, `disco`, `ping`, `vcard`, `carbons`, `version`, `private` and `blocking`. To choose a different set for a host, set `hosts.<domain>.extensions`. The [configuration reference](../examples/lonewolf.toml) describes every setting. Per-host settings on this page are written without their `hosts.<domain>.` prefix, so `muc.max_rooms` means `hosts.<domain>.muc.max_rooms`.

If you maintain a software directory, [`lonewolf.doap`](../lonewolf.doap) has the same summary in the [XEP-0453](https://xmpp.org/extensions/xep-0453.html) format.

## XMPP extensions

| Specification and reviewed version | What you get | How to enable it | Example tests |
| --- | --- | --- | --- |
| [XEP-0004: Data Forms, 2.13.2 (2024-08-30)](https://xmpp.org/extensions/attic/xep-0004-2.13.2.html) | Lonewolf uses data forms only to configure multi-user chat rooms and to describe them in discovery. A room owner gets a form filled in with the current values and sends it back with any changes. Fields left out keep their values, and fields Lonewolf does not know are ignored. A boolean can be written as `0`, `1`, `false` or `true`, and a `FORM_TYPE` field without a type is read as the form type. A form is refused with `not-acceptable` when it has another `FORM_TYPE`, gives two values to a field that takes one, or picks a value that a list does not offer. | `muc`, which is off by default. | [Configuration form](../e2e/protocol/muc/config.rs#L216); [Form type](../crates/lonewolf-extension/src/muc/form/tests.rs#L128); [Booleans](../crates/lonewolf-extension/src/muc/form/tests.rs#L58); [One value per field](../crates/lonewolf-extension/src/muc/form/tests.rs#L84); [List options](../crates/lonewolf-extension/src/muc/form/tests.rs#L104); [Unknown fields](../crates/lonewolf-extension/src/muc/form/tests.rs#L154) |
| [XEP-0030: Service Discovery, 2.5.0 (2024-04-30)](https://xmpp.org/extensions/attic/xep-0030-2.5.0.html) | Clients and other servers can ask what the server supports and which accounts and services it hosts. A user's resources are listed only to people allowed to see that user's presence. A configured component domain is listed under its closest configured parent host, if there is one and `discoverable` is on. | `disco`. Configure component domains in `components.domains`. | [Discovery queries](../e2e/protocol/disco/mod.rs#L14); [Component discovery](../e2e/protocol/disco/component.rs#L7) |
| [XEP-0045: Multi-User Chat, 1.35.6 (2026-11-12)](https://xmpp.org/extensions/attic/xep-0045-1.35.6.html) | Chat rooms for users on this server and on other servers. People create rooms, configure them, join, chat, change nicknames, send private messages and leave. Rooms can be public or hidden, password-protected, non-anonymous, moderated, and persistent across restarts. In a moderated room, newcomers join as visitors and cannot speak until a moderator gives them voice. Moderators can kick occupants and grant or revoke voice, and owners and admins can grant or revoke moderator status. Visitors can ask the moderators for voice, and a moderated room remembers each user's voice until the server restarts. Owners make users admins or owners, up to 16 owners, and can hand a room over, but a room always keeps an owner. Owners and admins make users members or ban them, also a whole domain. Banned users are removed and cannot join again. A members-only room admits only its owners, admins and members, and removes anyone who loses their affiliation or has none when the room becomes members-only. A persistent room stores its owners, admins, members and bans, so they survive a restart, and deleting an account removes its own. Moderators, owners and admins can read who holds each role, and the room's affiliation lists go to the people the room allows. Invitations and registration are not supported. The operator can list and destroy rooms with `lonewolfctl`. [Multi-user chat](#multi-user-chat) covers the details and the limits. | `muc`, which is off by default. [Turning it on](#turning-it-on) lists its settings. | [Join and see each other](../e2e/protocol/muc/mod.rs#L962); [Configuration form](../e2e/protocol/muc/config.rs#L216); [Persistent room across a restart](../e2e/protocol/muc/persistence.rs#L76); [Ban](../e2e/protocol/muc/affiliations.rs#L123); [Remote join, chat, leave and creation](../e2e/protocol/muc/s2s.rs#L127). Each part of [Multi-user chat](#multi-user-chat) links the rest. |
| [XEP-0049: Private XML Storage, 1.2 (2004-03-01)](https://xmpp.org/extensions/xep-0049.html) | Clients can keep their own settings and legacy bookmarks on the server and read them back from any device. Only the account owner can read or change this data. Requests from other users and other servers are refused. Lonewolf does not check what the stored XML means, but it refuses reserved namespaces, such as ones that start with `jabber:`. Each element is stored with only the namespace declarations written inside it. | `private`. Use `private.max_items` and `private.max_bytes` to change the per-account limits of 50 elements and 2 MiB. | [Storing and reading private data](../e2e/protocol/private/mod.rs#L65); [Refusing a remote server](../e2e/protocol/private/s2s.rs#L10) |
| [XEP-0054: vcard-temp, 1.3.0 (2024-06-27)](https://xmpp.org/extensions/attic/xep-0054-1.3.0.html) | Anyone signed in, including users on other servers, can read a user's public vCard, even when the user is offline. Only the owner can change it. Lonewolf does not check what the card contains, and stores it with only the namespace declarations written inside it. vCard4 and avatars are not supported. | `vcard`. Use `vcard.max_bytes` to change the 256 KiB size limit. | [Reading a remote vCard](../e2e/protocol/vcard/s2s.rs#L10) |
| [XEP-0059: Result Set Management, 1.0 (2006-09-20)](https://xmpp.org/extensions/xep-0059.html) | Clients and other servers can page through the conference service's list of public rooms, a room's moderators, owners and admins can page through its role lists, and the people a room allows can page through its admin, member, ban and owner lists. They can ask for pages of up to 256 items, for the next, previous or last page, for the page that starts at a position, or only for the number of items. Each reply stays within 10,000 bytes, so a page can hold fewer items than asked for. A page of a role or affiliation list always holds at least one entry, so its reply can exceed that size when the entry alone, or the request's own ID and addresses, leave it no room. When a list does not fit one reply, a client that did not ask for pages gets the first page and a marker that says the list is partial. Other lists, such as the server's services, an account's resources or a room's item list, are not paged and ignore paging requests, which the specification allows. | `muc`, which is off by default. | [Paging forward, backward, by position and to the last page](../e2e/protocol/muc/paging.rs#L89); [Paging a role list](../e2e/protocol/muc/moderation.rs#L1038); [Partial role list without paging](../e2e/protocol/muc/moderation.rs#L1122); [Role list paging errors](../e2e/protocol/muc/moderation.rs#L1158); [Remote role list paging](../e2e/protocol/muc/s2s.rs#L1495); [Paging the ban list](../e2e/protocol/muc/affiliations.rs#L296); [Partial ban list without paging](../e2e/protocol/muc/affiliations.rs#L355); [Remote ban list paging](../e2e/protocol/muc/s2s.rs#L1864); [Hidden and locked rooms](../e2e/protocol/muc/paging.rs#L161); [Partial list without paging](../e2e/protocol/muc/paging.rs#L220); [Paging errors](../e2e/protocol/muc/paging.rs#L264); [Advertised feature](../e2e/protocol/muc/paging.rs#L320); [Remote paging](../e2e/protocol/muc/s2s.rs#L2433); [Other lists ignore paging](../e2e/protocol/disco/mod.rs#L149) |
| [XEP-0092: Software Version, 1.1 (2007-02-15)](https://xmpp.org/extensions/xep-0092.html) | Clients and other servers can ask a domain which server software and release it runs. Lonewolf keeps the operating system to itself unless you allow it. A request sent to an account gets an error, and a request sent to a connected client reaches that client. | `version`. Set `version.show_os = true` to include the operating system. | [Querying the server](../e2e/protocol/version/mod.rs#L18); [Querying a remote server](../e2e/protocol/version/s2s.rs#L8) |
| [XEP-0114: Jabber Component Protocol, 1.6 (2012-01-25)](https://xmpp.org/extensions/xep-0114.html) | External components, such as gateways and group-chat services, connect to Lonewolf and serve their own domain. [External components](#external-components) explains how routing, scaling and contacts work, and where support stops. | Configure `components.domains` with `secret_file` or `secret`. See [External components](#external-components) for the other settings. | [Component negotiation](../e2e/protocol/core/component/negotiation.rs#L35); [Component routing](../e2e/protocol/core/component/routing.rs#L39); [Connection loss](../e2e/protocol/core/component/loss.rs#L272); [Direct TLS](../e2e/protocol/core/component/direct_tls.rs#L93); [Federation](../e2e/protocol/core/s2s/components.rs#L212); [Queued remote recovery](../e2e/protocol/core/s2s/components.rs#L372); [Component roster subscriptions](../e2e/protocol/roster/component.rs#L206); [Component probe replies](../e2e/protocol/roster/component.rs#L763); [Inbound component presence](../e2e/protocol/roster/component.rs#L816); [Component restart recovery](../e2e/protocol/roster/component.rs#L839); [Gateway roster workflow](../e2e/protocol/roster/component.rs#L875); [Roster presence after unsubscribe](../e2e/protocol/roster/component.rs#L1024); [Pending component approval](../e2e/protocol/roster/component.rs#L1053); [Unavailable and full-JID component presence](../e2e/protocol/roster/component.rs#L1072); [Unlisted component presence](../e2e/protocol/roster/component.rs#L1093); [Component presence on hosts without a roster](../e2e/protocol/roster/component.rs#L1106) |
| [XEP-0128: Service Discovery Extensions, 1.0.1 (2019-07-30)](https://xmpp.org/extensions/attic/xep-0128-1.0.1.html) | Multi-user chat rooms add room information to their discovery answer, as a data form of type `result` with the form type `http://jabber.org/protocol/muc#roominfo`. It holds the room's description and language when set, whether occupants may change the subject, and the number of occupants, for public rooms only. No other discovery answer carries extended information. | `muc`, which is off by default. | [Room information](../e2e/protocol/muc/discovery.rs#L134); [Room information form](../crates/lonewolf-extension/src/muc/render/tests.rs#L776) |
| [XEP-0160: Best Practices for Handling Offline Messages, 1.0.1 (2016-10-07)](https://xmpp.org/extensions/xep-0160.html) | Normal and chat messages sent to an offline user are kept until the user comes back. They are delivered once the user is available with a session priority of zero or higher. Clients cannot fetch them on demand. | `offline`. Use `offline.max_messages_per_account` to change the limit of 100 messages. | [Receiving stored messages](../e2e/protocol/offline/mod.rs#L344) |
| [XEP-0178: Best Practices for Use of SASL EXTERNAL with Certificates, 1.2 (2020-08-19)](https://xmpp.org/extensions/attic/xep-0178-1.2.html) | Clients can sign in with a certificate that names an existing account. Other servers sign in with a certificate for their domain, as described in [Federation](#federation). | `tls.client_auth` for clients. `s2s.tls.trust_anchors_path`, `s2s.tls.fetch_crls` and `s2s.tls.crls_path` for servers. | [Client login](../e2e/protocol/core/authentication/mod.rs#L1289); [Server login](../e2e/protocol/core/s2s/negotiation.rs#L206) |
| [XEP-0191: Blocking Command, 1.3 (2015-03-12)](https://xmpp.org/extensions/xep-0191.html) | Users can block addresses, see their block list and unblock. Blocks are stored on the server, and Lonewolf enforces them on traffic from clients, other servers and components, including stored offline messages and Carbons copies. A block hides presence but does not change roster subscriptions. Each account can block up to 1,024 distinct addresses, and its block list can take up to 64 KiB as serialized XML. A command that would go over either limit fails and leaves the list as it was. | `blocking`. With `disco`, the host advertises `urn:xmpp:blocking` in server discovery. Removing `blocking` turns off the commands and stops enforcing blocks on the host. Stored blocks apply again when you add it back. | [Host discovery](../e2e/protocol/blocking/discovery.rs#L37), [Re-enabling a host](../e2e/protocol/blocking/discovery.rs#L88), [Commands and pushes](../e2e/protocol/blocking/mod.rs#L77), [Quota](../e2e/protocol/blocking/mutations.rs#L255), [Local delivery](../e2e/protocol/blocking/policy.rs#L26), [Offline replay](../e2e/protocol/blocking/offline.rs#L41), [Federation](../e2e/protocol/blocking/s2s.rs#L43), [Components](../e2e/protocol/blocking/component.rs#L11) |
| [XEP-0199: XMPP Ping, 2.0.1 (2019-03-26)](https://xmpp.org/extensions/attic/xep-0199-2.0.1.html) | Lonewolf answers pings from clients and other servers. A ping to an account gets an answer only if the sender may see that user's presence. Lonewolf never sends pings on its own. | `ping`. | [Pinging a remote account](../e2e/protocol/ping/s2s.rs#L10) |
| [XEP-0203: Delayed Delivery, 2.0 (2009-09-15)](https://xmpp.org/extensions/xep-0203.html) | Offline messages and saved presence replies carry the time they were first sent. A room subject sent to a joiner carries the time of the change, and each message of room history carries the time the room reflected it. When clients, other servers or components send a timestamp that claims to come from one of Lonewolf's own domains, Lonewolf removes it, so a sender cannot pass off its own timestamp as the server's. A component can still add timestamps from its own domain. | `offline` for stored messages and `muc` for room subjects and history. Presence timestamps and the removal of forged timestamps are always on. | [Offline timestamps](../e2e/protocol/offline/mod.rs#L932); [Room subject timestamps](../crates/lonewolf-extension/src/muc/render/tests.rs#L2390); [Room history timestamps](../crates/lonewolf-extension/src/muc/render/tests.rs#L2453); [Forged client timestamps](../e2e/protocol/core/routing.rs#L1579); [Forged federated timestamps](../e2e/protocol/core/s2s/messages.rs#L249); [Forged component timestamps](../e2e/protocol/core/component/routing.rs#L74) |
| [XEP-0280: Message Carbons, 1.0.1 (2021-12-26)](https://xmpp.org/extensions/attic/xep-0280-1.0.1.html) | Every connected client of a user sees the same conversation, because Lonewolf copies each message the user sends or receives to the user's other clients, including messages from other servers. Each client turns Carbons on for itself. A private message the user receives from a room occupant is not copied to the user's other clients, but one the user sends to an occupant is. An error from another user or server reaches the other clients even when the message it answers was not copied. For this reason, Lonewolf does not advertise the strict `urn:xmpp:carbons:rules:0` copying rules. | `carbons`. Each client opts in per session. | [Copies across servers](../e2e/protocol/carbons/s2s.rs#L8), [Private messages from room occupants](../e2e/protocol/muc/private.rs#L131) |
| [XEP-0288: Bidirectional Server-to-Server Connections, 1.0.1 (2016-10-17)](https://xmpp.org/extensions/xep-0288.html) | Two servers can share one connection for traffic in both directions, whichever side opened it. Lonewolf offers this to servers that connect to it and asks for it on connections it opens. Requests can include stream limits. A shared connection carries only traffic between the two signed-in domains. Server Dialback and extra domains on a shared connection are not supported. | `s2s.bidirectional`, on by default. | [Sending over a peer's connection](../e2e/protocol/core/s2s/bidi.rs#L28); [Receiving over an outbound connection](../e2e/protocol/core/s2s/bidi.rs#L263) |
| [XEP-0297: Stanza Forwarding, 1.0 (2013-10-02)](https://xmpp.org/extensions/xep-0297.html) | Carbons copies wrap the original message in the standard forwarding format. Lonewolf has no separate forwarding or archive service. | Comes with `carbons`. | [Forwarded copies](../crates/lonewolf-extension/src/carbons/tests/copy.rs#L174) |
| [XEP-0368: SRV records for XMPP over TLS, 1.1.0 (2019-08-20)](https://xmpp.org/extensions/xep-0368.html) | Clients and servers can connect over TLS from the first byte, on dedicated direct-TLS listeners. A client's SNI picks one of the configured hosts, and a server's SNI picks a federating host or a registered service covered by a certificate. Each listener offers the ALPN protocol for its role, and peers can leave ALPN out. For outbound federation, Lonewolf looks up STARTTLS and direct-TLS SRV records together and tries them in priority and weight order, or uses an explicit route. Direct TLS checks domain certificates the same way STARTTLS does, and offers `xmpp-server` ALPN, which peers can leave out. | Set `tls_mode = "direct"` on a `c2s.listeners` or `s2s.listeners` table. Outbound federation uses the remote domain's `_xmpps-server._tcp` SRV records or an `s2s.routes` endpoint table. | [Client login](../e2e/protocol/core/direct_tls/mod.rs#L17); [Federation discovery](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L33); [Inbound federation](../e2e/protocol/core/s2s/direct_tls/mod.rs#L299); [Certificate renewal](../e2e/server/acme/direct_tls.rs#L25); [Deadlines](../e2e/server/s2s_direct_tls.rs#L225); [Shutdown](../e2e/server/s2s_direct_tls.rs#L316) |
| [XEP-0440: SASL Channel-Binding Type Capability, 1.0.0 (2025-12-08)](https://xmpp.org/extensions/attic/xep-0440-1.0.0.html) | Tells clients which TLS channel-binding methods they can use with SCRAM-PLUS. SASL2 is not supported. | Always on, and advertised whenever a PLUS mechanism is enabled. | [Login features](../e2e/protocol/core/stream.rs#L27) |
| [XEP-0478: Stream Limits Advertisement, 0.2.0](https://xmpp.org/extensions/xep-0478.html) | When talking to other servers, Lonewolf announces its maximum stanza size and idle timeout, both in stream features and in bidirectional requests. It respects the size limit each peer announces on its connection, and answers an oversized stanza with a `policy-violation` error where the protocol allows. A peer's idle timeout does not make Lonewolf send keepalives. Limits are not announced to clients. | `limits.s2s.max_stanza_bytes` and `limits.s2s.idle_timeout_secs`. | [Peer size limits](../e2e/protocol/core/s2s/limits.rs#L10) |

## Multi-user chat

Lonewolf has a built-in conference service for group chat ([XEP-0045](https://xmpp.org/extensions/attic/xep-0045-1.35.6.html)).

### Turning it on

Add `muc` to a host's extensions; it is off by default. The conference service then runs at `conference.` followed by the host name, such as `conference.example.com`.

| Setting | Default | What it controls |
| --- | --- | --- |
| `muc.domain` | `conference.` and the host name | The address of the conference service. |
| `muc.max_rooms` | 1,024 | How many rooms the service holds. Each account, or each remote domain, can create at most a sixteenth of this number, and at least one. |
| `muc.max_occupants_per_room` | 256 | How many people one room holds. Owners and admins can take up to four places beyond this limit, or beyond a lower limit that the room's owner sets. |
| `muc.max_message_bytes` | 8,192 | The size of one room message, private message or request to an occupant. |
| `muc.max_history_messages` | 20 | How many recent messages each room keeps for people who join, from 0 to 100. 0 keeps none. |
| `muc.max_affiliations_per_room` | 1,024 | How many admins, members and bans one room holds together, from 1 to 2,048, with 64 bytes of addresses and ban reasons for each. Owners are not counted. It also limits how many users a moderated room remembers voice for. |

### Creating a room

To create a room, join one that does not exist yet. The first person to do so becomes its owner, and the room starts out locked, so nobody else can join while the owner sets it up. The owner then either:

- requests the configuration form, which shows the current settings, and submits it, with or without changes, to unlock the room, or
- cancels the form, which destroys the room.

If the owner leaves a locked room, the room is destroyed too. When two people try to create the same room at the same time, exactly one becomes its owner and the other is refused.

Owners and admins are moderators. New rooms are hidden from the room list until their owner makes them public.

Example tests: [Creation and 201](../e2e/protocol/muc/mod.rs#L738); [Locked room](../e2e/protocol/muc/mod.rs#L755); [Configuration form](../e2e/protocol/muc/config.rs#L216); [Instant creation](../e2e/protocol/muc/mod.rs#L852); [Cancelled creation](../e2e/protocol/muc/mod.rs#L890); [Owner leaves before unlock](../e2e/protocol/muc/mod.rs#L945); [Simultaneous creators](../e2e/protocol/muc/mod.rs#L1772)

### Configuring a room

The owner configures a room with a data form, and can request and submit it without being in the room. The form offers:

- the room's name, description and language
- whether occupants may change the subject
- who may send private messages
- the most occupants: one of 10, 20, 30, 50, 100, 200, 500 and 1,000 that does not exceed `muc.max_occupants_per_room`, or that setting itself
- whether the room is listed publicly
- whether it is persistent
- whether it is moderated
- whether it is members-only
- whether entry needs a password, and the password
- who may see real addresses
- the most history messages, from 0 to `muc.max_history_messages`

Lonewolf applies a submission as a whole and answers an accepted one with an empty result. Fields left out keep their values, and fields the form does not know are ignored. If anything in a submission is refused, nothing changes, so a locked room stays locked. A submission is refused with `not-acceptable` when it:

- has a value that the form does not offer, a value above a service limit, or two values for a field that takes one
- asks for presence that does not reach every role
- asks for a persistent room while an owner is on another server, or for a room that counts against another server, as [Owners](#owners) describes
- asks for a password-protected room without a password
- has a password or room name longer than 256 bytes, or a description longer than 1,024 bytes
- has a language longer than 64 bytes, or with characters other than ASCII letters, digits and `-`
- hides real addresses from everyone, which XEP-0045 deprecates

When a submission changes a setting, every occupant gets one message from the room after the owner gets the result. It carries status 172 if real addresses became visible to everyone, 173 if they became visible to moderators only, and 104 if any other setting changed. These messages are not kept for joiners. A lower occupant limit applies only to later joins and removes nobody. Making a room members-only removes its occupants without an affiliation, as [Members-only rooms](#members-only-rooms) describes.

Only an owner can request the form, submit it or destroy the room. Anyone else is refused with `forbidden` if the room is open, and with `item-not-found` if it is locked or does not exist.

Example tests: [Configuration form values](../crates/lonewolf-extension/src/muc/render/tests.rs#L1935); [Refused configuration](../e2e/protocol/muc/config.rs#L265); [Whole submissions](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L989); [Unknown configuration fields](../e2e/protocol/muc/config.rs#L330); [Refused room settings](../crates/lonewolf-extension/src/muc/tests/config.rs#L145); [Room name, description, language and listing](../crates/lonewolf-extension/src/muc/tests/config.rs#L241); [Persistence offered to local owners](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L88); [Service limits in a submission](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1087); [Configuring without a visit](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L930); [Configuration notice](../e2e/protocol/muc/config.rs#L304); [Visibility and other changes in one notice](../crates/lonewolf-extension/src/muc/render/tests.rs#L571); [Owner-set occupant limit](../e2e/protocol/muc/config.rs#L568); [Owner places within an owner-set limit](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1157)

### Joining, nicknames and leaving

A joiner receives the presence of every occupant, then its own presence, then the room's recent messages, and finally the subject. Each nickname belongs to one session. Room IDs and nicknames follow RFC 7622 normalization, and a nickname needs a visible character. A nickname that another occupant holds is refused with `conflict`.

Joining again with the same nickname sends the room state again, and the other occupants get the new presence if it changed.

An occupant changes its availability by sending presence to its own occupant address, and every occupant gets the new presence.

An occupant changes its nickname by sending presence to another occupant address in the room, or by joining under the new nickname. Every occupant then gets the unavailable presence of the old nickname, with status 303 and the new nickname, followed by the presence of the new nickname. Both carry the occupant's role. A join under another nickname also sends the room state again. If the new nickname is taken, the change is refused with `conflict`, and the occupant keeps its old nickname and presence.

A session that ends does not remove the room visit of a newer session with the same full address.

An occupant on this server who blocks the room or the conference domain is removed from the room. One who blocks another occupant stays joined.

Example tests: [Join and see each other](../e2e/protocol/muc/mod.rs#L962); [History order](../e2e/protocol/muc/history.rs#L73); [Nickname conflict](../e2e/protocol/muc/mod.rs#L1051); [One session per nickname](../e2e/protocol/muc/mod.rs#L1093); [Invisible nickname](../e2e/protocol/muc/mod.rs#L1528); [Address preparation](../crates/lonewolf-xmpp/src/jid/tests.rs#L64); [Rejoin with a new presence](../e2e/protocol/muc/occupants.rs#L226); [Availability change](../e2e/protocol/muc/occupants.rs#L78); [Nickname change](../e2e/protocol/muc/occupants.rs#L155); [Nickname change conflict](../e2e/protocol/muc/occupants.rs#L174); [Join under another nickname](../e2e/protocol/muc/occupants.rs#L262); [Leave](../e2e/protocol/muc/mod.rs#L1369); [Disconnect](../e2e/protocol/muc/mod.rs#L1419); [Disconnect without leaving](../e2e/protocol/muc/mod.rs#L1982); [Disconnect after a nickname change](../e2e/protocol/muc/occupants.rs#L292); [Disconnect after changing back in one write](../e2e/protocol/muc/occupants.rs#L316); [Disconnect after leaving and rejoining in one write](../e2e/protocol/muc/occupants.rs#L389); [Disconnect after going unavailable and rejoining in one write](../e2e/protocol/muc/occupants.rs#L397); [Replaced session](../e2e/protocol/muc/mod.rs#L2039); [Replacement ordering](../e2e/protocol/core/services.rs#L169); [Not joined](../e2e/protocol/muc/mod.rs#L1456); [Blocking the room](../e2e/protocol/muc/mod.rs#L2106); [Blocking another occupant](../e2e/protocol/muc/mod.rs#L2188)

### Messages and the subject

Every message that an occupant with voice sends to the room is reflected to all occupants, the sender included. [Roles and moderated rooms](#roles-and-moderated-rooms) says who has voice.

A moderator changes the subject by sending a room message that has a subject and neither a body nor a thread. Every occupant gets the change from the moderator's occupant address, with the sender's ID. Anyone else who tries is refused with `forbidden`, unless the owner lets occupants change the subject and the sender has voice. A message with a subject and a body or a thread is an ordinary message. An empty subject clears the subject.

A joiner receives the subject from the occupant address that set it, under that nickname as it was at the time, with a delay stamp from the room showing when the subject changed. A room that never had a subject sends an empty subject from the room address, without a stamp. The subject lasts until the room disappears. The room keeps at most 2 KiB of subject and refuses a larger one with `policy-violation`.

Example tests: [Reflection](../e2e/protocol/muc/mod.rs#L1116); [Non-occupant message](../e2e/protocol/muc/mod.rs#L1153); [Subject change and later joiners](../e2e/protocol/muc/subject.rs#L79); [Participant subject change](../e2e/protocol/muc/subject.rs#L102); [Subject with a body](../e2e/protocol/muc/subject.rs#L148); [Subject with a thread](../crates/lonewolf-extension/src/muc/tests/subject.rs#L143); [Cleared subject](../e2e/protocol/muc/subject.rs#L169); [Subject languages](../crates/lonewolf-extension/src/muc/tests/subject.rs#L199); [Oversized subject](../crates/lonewolf-extension/src/muc/tests/subject.rs#L177)

### Roles and moderated rooms

Every occupant has a role, and every presence from the room shows it. Owners and admins join as moderators, and members as participants. Everyone else joins as a participant, or as a visitor if the room is moderated. Making a room moderated or unmoderated changes no occupant's role. Only a request from a moderator, admin or owner changes one, as [Kicks, voice and moderator status](#kicks-voice-and-moderator-status), [Voice requests](#voice-requests) and [Admins, members and bans](#admins-members-and-bans) describe. A moderated room remembers voice for later visits, as [Remembered voice](#remembered-voice) describes. Any other role lasts no longer than the visit.

An occupant has voice unless it is a visitor in a moderated room. Rooms are unmoderated by default, so every occupant has voice. In a moderated room, a visitor's message to the room is refused with `forbidden` and reaches nobody, and it is not kept in the history. A visitor cannot change the subject there, and cannot send private messages when the owner allows them only to occupants with voice.

Example tests: [Visitor in a moderated room](../e2e/protocol/muc/moderation.rs#L72); [Moderation setting](../e2e/protocol/muc/moderation.rs#L108); [Initial roles](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4214); [Visitor presence](../crates/lonewolf-extension/src/muc/render/tests.rs#L387); [Refused visitor message](../crates/lonewolf-extension/src/muc/tests/message.rs#L187); [Refused message not kept](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4244); [Roles kept across a change](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4264); [Subject and voice](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4307); [Private messages and voice](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4342); [Moderation submission](../crates/lonewolf-extension/src/muc/tests/config.rs#L163); [Moderated room across a restart](../e2e/protocol/muc/persistence.rs#L179); [Remote visitor](../e2e/protocol/muc/s2s.rs#L1262)

### Kicks, voice and moderator status

A moderator changes roles by sending the room a `muc#admin` request that names one or more occupants by nickname, each with a new role and an optional reason. The role `none` kicks the occupant out of the room.

- Any moderator can kick a visitor or a participant, and grant or revoke its voice.
- Only an owner or an admin can make an occupant a moderator, or make a moderator a participant or a visitor again. They do not need to be in the room for that.
- Kicking a moderator takes an owner or an admin who is a moderator in the room. Kicking an admin takes an owner who is a moderator in the room.
- Nobody can change an owner's role, the owner included, and nobody can make an admin a participant or a visitor. Such a request is refused with `not-allowed`.
- An owner or admin who is not in the room cannot kick or change voice, and nobody can kick themselves.

This follows Table 5 of XEP-0045, not the literal text of section 8.4, which forbids a moderator to revoke voice from anyone whose affiliation is at or above the moderator's own. Here any moderator can silence or kick a visitor or a participant, whatever their affiliations, so a moderator without an affiliation can silence or kick a member. Only an owner or admin can silence or kick a moderator, only an owner can kick an admin, and nobody can silence an admin or change an owner's role.

The room applies every item of a request or none of them. It checks the items in order, each against the room as the earlier items leave it. The first item it refuses decides the error, which names that item, and no role changes:

| What happened | Error |
| --- | --- |
| The sender is neither a moderator in the room nor an owner or admin, or may not make this change | `forbidden` |
| Nobody in the room holds the nickname | `item-not-found` |
| The item changes an owner's role, makes an admin a participant or a visitor, or kicks an admin for a sender who is not an owner and a moderator in the room | `not-allowed` |

Setting the role an occupant already has changes nothing and succeeds.

A kicked occupant first gets its own unavailable presence with status 307 and 110. Then the sender gets the result, and every other occupant gets the kicked occupant's unavailable presence with status 307. When a role changes, the sender gets the result first, and then every occupant gets the changed occupant's presence with its new role. The changed occupant's own copy carries status 110. Each of these presences carries the reason when one was given, and the sender's nickname as the actor when the sender is in the room, never its real address. A kicked occupant can join again at once. A request that another occupant sent to the kicked occupant fails with `item-not-found`.

A request holds at most 64 items and each reason at most 256 bytes. A larger request is refused with `not-acceptable`. An item that changes both a role and an affiliation is refused with `bad-request`, and so is a request that mixes role items and affiliation items, or a request from a bare JID.

Example tests: [Kick and rejoin](../e2e/protocol/muc/moderation.rs#L297); [Voice](../e2e/protocol/muc/moderation.rs#L360); [Moderator status](../e2e/protocol/muc/moderation.rs#L414); [Owner outside the room](../e2e/protocol/muc/moderation.rs#L584); [Owner's role](../e2e/protocol/muc/moderation.rs#L638); [Several roles in one request](../e2e/protocol/muc/moderation.rs#L674); [Refused item](../e2e/protocol/muc/moderation.rs#L720); [Malformed requests](../e2e/protocol/muc/moderation.rs#L745); [Remote moderator](../e2e/protocol/muc/s2s.rs#L1397); [Remote occupant kicked](../e2e/protocol/muc/s2s.rs#L1569); [Request examples](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L78); [Request checks](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L150); [Kick order](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L246); [Error item](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L298); [Whole or nothing](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4627); [Items in order](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4651); [Own visit](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4705); [Requests to a kicked occupant](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4752); [Delivery order](../crates/lonewolf-extension/src/muc/render/tests.rs#L2698)

### Voice requests

A visitor in a moderated room asks for voice by sending the room a message with a submitted `muc#request` form that asks for the participant role. The room sends the form to every moderator in the room, from the room's address and with the visitor's nickname and real address, and keeps nothing of the request. One visit's requests reach the moderators at most once every 60 seconds, and an earlier repeat is refused with `resource-constraint` and reaches nobody. A request from an occupant who already has voice gets no answer, and neither does one made while no moderator is in the room. A sender outside the room is refused with `not-acceptable`.

A moderator answers by sending the form back to the room with `muc#request_allow` set to true or false. True gives voice to the occupant that the form names, if its nickname still belongs to a visitor with the real address that the form names. Every occupant then gets that occupant's presence with the participant role and the moderator's nickname as the actor, and the moderator gets no other answer. If the occupant is gone, already has voice, or now uses another address, the moderator gets `item-not-found`. False changes nothing. An answer from anyone who is not a moderator in the room is refused with `forbidden`.

A form that asks for another role, or an answer without a nickname or a full real address, is refused with `bad-request`. Any other normal message to the room is refused with `service-unavailable`.

Example tests: [Request and approval](../e2e/protocol/muc/moderation.rs#L1347); [Once a minute](../e2e/protocol/muc/moderation.rs#L1381); [Answers that change nothing](../e2e/protocol/muc/moderation.rs#L1403); [Remote visitor's request](../e2e/protocol/muc/s2s.rs#L1329); [Form examples](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L735); [Malformed forms](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L763); [Other normal messages](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L828); [Absent room](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L863); [Only moderators get the form](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L876); [Interval](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4853); [Requests without an answer](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4879); [Answer checks](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4912); [Approval form](../crates/lonewolf-extension/src/muc/render/tests.rs#L2833); [Approval presence](../crates/lonewolf-extension/src/muc/render/tests.rs#L2877)

### Remembered voice

A moderated room remembers, for each user's bare address, the last participant or visitor role that a moderator's request gave the user, also one the user already had, and gives it to the user's later visits instead of the role it would otherwise get. A kick changes nothing that the room remembers, so a kicked user joins again with the same voice. Moderator status is never remembered and lasts one visit. The room forgets a user when a request gives the user the role it would get anyway or makes the user a moderator, when the user's affiliation changes, and when the user's account is deleted. It forgets everyone when it stops being moderated or ends. Owners and admins always join as moderators.

A persistent room keeps what it remembers while it is empty, but nothing of it is stored, so a restart forgets it. A room remembers at most `muc.max_affiliations_per_room` users, 1,024 by default, within 64 bytes of address per user, and to remember another it forgets the user it remembered longest ago. A decision for an address longer than the whole budget is not remembered and forgets no one.

Example tests: [Voice across visits](../e2e/protocol/muc/moderation.rs#L1501); [Kept and forgotten roles](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4979); [Unmoderated rooms](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L5098); [Owners](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L5128); [Bounds](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L5141); [Bound from the setting](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L843); [Empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L282); [Role given again](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L5021); [Deleted account](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L926); [Deleted account in a running room](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L5057); [Deleted account in an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L316)

### Role lists

A moderator, or an owner or admin whether or not in the room, can ask the room which occupants hold one role: moderator, participant or visitor. Each entry shows the occupant's nickname, role, affiliation and full real address, in every room type. Entries come in byte order of the nickname, so uppercase letters come before lowercase ones. Anyone else is refused with `forbidden`. A role that nobody holds gives an empty list.

The lists are paged with XEP-0059, and the ID of an entry is its nickname. A page can start after or end before any nickname, also one that nobody holds now, so an occupant who leaves between two pages does not disturb paging. A page holds at most 256 entries, and its reply stays within 10,000 bytes, so it can hold fewer entries than asked for. A page always holds at least one entry when the list has one at that position. An occupant can choose a nickname and an address long enough to make its entry alone exceed 10,000 bytes, and such an entry is sent as a page of its own. A request whose own ID and addresses leave no room for any entry gets pages of one entry, also over 10,000 bytes. A request without paging gets the whole list when it fits one reply, and otherwise the first page with a marker that says the list is partial. Paging state is not kept between requests: each page shows the list as it is when sent.

A request names exactly one role and nothing else. A request without a role, with more than one, with the role `none` or an unknown role, or with both a role and an affiliation is refused with `bad-request`. A request that names an affiliation instead of a role reads an affiliation list, as [Admins, members and bans](#admins-members-and-bans) describes. Malformed paging is refused with `bad-request`, and an ID longer than 1,023 bytes, which no nickname can match, with `item-not-found`. These checks come before the room's own, so a request with a malformed shape gets that error even from someone who may not read the list. Then a room that does not exist is `item-not-found`, and a sender without the right standing gets `forbidden`.

Example tests: [Reading the role lists](../e2e/protocol/muc/moderation.rs#L961); [Malformed list requests](../e2e/protocol/muc/moderation.rs#L1000); [Paging](../e2e/protocol/muc/moderation.rs#L1038); [Partial list without paging](../e2e/protocol/muc/moderation.rs#L1122); [Check order](../e2e/protocol/muc/moderation.rs#L1158); [Remote role list](../e2e/protocol/muc/s2s.rs#L1495); [Request examples](../crates/lonewolf-extension/src/muc/tests/moderation.rs#L78); [Page selection](../crates/lonewolf-extension/src/muc/room/paging/tests.rs#L202); [Reply lengths](../crates/lonewolf-extension/src/muc/tests/paging.rs#L752); [Reply bound](../crates/lonewolf-extension/src/muc/tests/paging.rs#L810); [Oversized entry](../crates/lonewolf-extension/src/muc/tests/paging.rs#L855); [No room left by the request](../crates/lonewolf-extension/src/muc/tests/paging.rs#L876)

### Admins, members and bans

Besides its owners, a room can have admins, members and banned users. Each is named by a bare address, and a full address in a request is taken as its bare address. An owner or admin changes them by sending the room a `muc#admin` request whose items each name an address and its new affiliation: `admin`, `member`, `outcast` to ban, or `none` to remove the affiliation, with an optional reason.

- An admin can make a user a member, ban a user, or remove either.
- An owner can also make a user an admin, or remove that.
- An admin who tries to grant admin or owner status, or to change an admin or owner other than by a ban, is refused with `forbidden`. An admin who tries to ban an admin or owner is refused with `not-allowed`.
- An owner can also grant or take away owner status, its own included, as [Owners](#owners) describes.
- Nobody can ban themselves. Such a request is refused with `conflict`.
- Anyone who is neither an owner nor an admin is refused with `forbidden`.

A ban can also name a domain, such as `example.com`. It covers every user of that domain who has no affiliation of their own, so a member or admin from a banned domain can still join. A domain cannot get any other affiliation, and such an item is refused with `not-acceptable`. An address that is not a valid JID is refused with `jid-malformed`. A ban keeps its reason, and a new ban of the same address replaces it. The reasons of other changes go out with the presence they cause and are not kept.

As for role changes, the room applies every item of a request or none of them. It checks the items in order, each against the room as the earlier items leave it. The first item it refuses decides the error, which names that item. A request holds at most 64 items and each reason at most 256 bytes. A larger request is refused with `not-acceptable`, and a request that mixes role items and affiliation items with `bad-request`.

A change applies at once to every session of the user in the room, and a domain ban to every session from that domain without an affiliation of its own. A banned session leaves the room. It first gets its own unavailable presence with status 301 and 110, then the sender gets the result, and then every other occupant gets the departure with status 301. Every other changed session gets a presence with its new affiliation and role:

- A new admin or owner becomes a moderator.
- A moderator who was never an admin or owner stays a moderator.
- Anyone else, a former admin or owner included, gets the role of the new affiliation: participant for a member, and participant or, in a moderated room, visitor without an affiliation.

These presences carry the reason and the actor as for role changes. A user who is not in the room is told nothing. When a user's affiliation changes, the room forgets the user's remembered voice.

A banned user's new join is refused with `forbidden`, before the password is checked. Admins join as moderators and members as participants, also in a moderated room, and admins can take the places beyond the occupant limit that owners have.

Admins have the owner's powers over roles, as [Kicks, voice and moderator status](#kicks-voice-and-moderator-status) describes. In the room or not, they can grant and revoke moderator status of an occupant who is neither an admin nor an owner, and read the role lists. Membership changes nothing in the role rules.

Owners and admins can read the ban list and the member list, and owners can read the admin and owner lists. In a non-anonymous room, occupants and members can also read the member list, and occupants, members and admins can also read the admin and owner lists. Anyone else is refused with `forbidden`, before the room reveals anything about the list, its number of entries included. Each entry shows the affiliation and the bare address, and a ban also shows its reason when it has one. Entries come in byte order of the address and are paged as role lists are, with the address as the ID of an entry. An ID longer than 2,047 bytes, the longest bare address, is refused with `item-not-found`. A list request for the affiliation `none` is refused with `bad-request`. While a room is locked, only its owners can read or change these lists, and anyone else gets `item-not-found`.

A room holds at most `muc.max_affiliations_per_room` admins, members and bans together, 1,024 by default, with at most 64 bytes of addresses and ban reasons for each of them, so 65,536 bytes by default. Owners are not counted. A request that would leave the room beyond either limit is refused with `resource-constraint`, and that error names no item. The limits apply to what the whole request leaves, so one request can remove an entry and add another at the limit.

A persistent room stores its admins, members and bans, each change before the sender gets the result, so they come back after a restart with every ban reason. If storing fails, the request is refused with `internal-server-error`, nobody is removed and the lists stay as they were. A room stores its whole lists when it becomes persistent, and loses them with its record when it is destroyed or made temporary. A temporary room keeps its lists only while it exists.

At startup a room gets back at most 2,048 entries and 131,072 bytes of addresses and ban reasons, the most any setting allows, and an entry that cannot be read is skipped and left in storage. A room that holds more entries than `muc.max_affiliations_per_room` allows, because the setting was lowered since, keeps all of them and enforces its bans, but refuses any request that would leave it more entries or more bytes than it holds.

Deleting an account of this server removes its admin, member or ban entry from every room on the conference domain of any host, empty persistent rooms and storage included, but not from the stored rooms of a domain that is no longer configured, so a new account of the same name starts without them, also after a restart. A ban of the account's whole domain stays. If the account is still in a room, every occupant gets its new presence, with no affiliation and the role that follows, as when an owner removes the affiliation but without an actor or a reason. A session that only its own entry spared from a domain ban leaves the room with status 301. A room that the account owns alone ends instead, as [Persistent rooms](#persistent-rooms) describes, and a room it owns with others loses it as an owner, as [Owners](#owners) describes.

Example tests: [Ban and rejoin](../e2e/protocol/muc/affiliations.rs#L123); [Ban list](../e2e/protocol/muc/affiliations.rs#L246); [Several changes in one request](../e2e/protocol/muc/affiliations.rs#L388); [Domain ban](../e2e/protocol/muc/affiliations.rs#L427); [Admin status](../e2e/protocol/muc/affiliations.rs#L514); [Admins keep their role](../e2e/protocol/muc/affiliations.rs#L598); [Moderators and members](../e2e/protocol/muc/affiliations.rs#L714); [Admin outside the room](../e2e/protocol/muc/affiliations.rs#L823); [Members in a moderated room](../e2e/protocol/muc/affiliations.rs#L873); [Refused item](../e2e/protocol/muc/affiliations.rs#L948); [Who reads the lists](../e2e/protocol/muc/affiliations.rs#L983); [Admin in a full room](../e2e/protocol/muc/affiliations.rs#L1037); [Limit setting](../e2e/protocol/muc/affiliations.rs#L1087); [Deleted accounts](../e2e/protocol/muc/affiliations.rs#L1132); [Deleted account and an empty room](../e2e/protocol/muc/affiliations.rs#L1202); [Ban across a restart](../e2e/protocol/muc/persistence.rs#L371); [Lists of a room made persistent](../e2e/protocol/muc/persistence.rs#L441); [Destroyed room leaves no lists](../e2e/protocol/muc/persistence.rs#L466); [Deleted account after a restart](../e2e/protocol/muc/persistence.rs#L511); [Stored entries](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1187); [Failed store](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1264); [Lists stored on becoming persistent](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1347); [One transaction](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L840); [Unreadable entries](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L602); [Restore bounds](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L638); [Lowered limit](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L677); [Deleted account in storage](../crates/lonewolf-extension/src/muc/tests/account.rs#L264); [Write behind a deletion](../crates/lonewolf-extension/src/muc/tests/account.rs#L302); [Remote user banned](../e2e/protocol/muc/s2s.rs#L1626); [Remote admin](../e2e/protocol/muc/s2s.rs#L1864); [Remote member reads the member list](../e2e/protocol/muc/s2s.rs#L1979); [Request examples](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L99); [List request examples](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L178); [Bare addresses and domains](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L195); [Request checks](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L245); [Entry lengths](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L415); [Reply bound](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L488); [Whole or nothing](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L138); [What an admin changes](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L161); [Every session of a banned user](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L212); [Domain ban in the room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L261); [New roles](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L307); [Entry and the password](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L351); [Places for admins](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L392); [Last occupant banned](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L407); [Remembered voice dropped](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L426); [Limits](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L467); [Byte budget](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L493); [List pages](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L522); [List access](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L577); [Roles of admins](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L627); [Members and moderators](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L697); [Admin outside the room in the room's tests](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L730); [Locked room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L761); [Empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L781); [Deleted admin in the room](../crates/lonewolf-extension/src/muc/tests/account.rs#L209); [Deleted account's visit](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L882); [Domain ban of a deleted account](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L965); [Deleted account in a running room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1034); [Deletion and a full room queue](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1060); [Room of a deleted owner](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1088); [Unaffected room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1112); [Deleted account in an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L1132); [Ban delivery order](../crates/lonewolf-extension/src/muc/render/tests.rs#L2935); [Refused affiliation item](../crates/lonewolf-extension/src/muc/render/tests.rs#L2999); [List entries](../crates/lonewolf-extension/src/muc/render/tests.rs#L3023)

### Owners

A room can have several owners: at most 16, with at most 4,096 bytes of addresses together. An owner changes owner status with the same `muc#admin` request as the other affiliations. An item with `owner` grants it, and an item with any other affiliation takes it away from another owner or from the sender. A new owner's sessions become moderators, and a former owner's sessions get the role of the new affiliation, as a former admin's do. A banned owner leaves the room with status 301, and an owner left without an affiliation in a members-only room leaves with status 321, also when the sender removes itself. The sender then gets its own departure before the result. A locked room admits only owners, so whoever loses owner status in it leaves with status 321, and a locked room that this empties ends, as when its owner leaves.

- A room always keeps an owner. A request that would leave none is refused with `conflict`, and the error names no item. The rule applies to what the whole request leaves, so one request can grant owner status to a successor and take away the sender's, in either order.
- A request that would leave more than 16 owners, or more than 4,096 bytes of their addresses, is refused with `resource-constraint`, and the error names no item.
- An admin cannot grant owner status or change an owner, as [Admins, members and bans](#admins-members-and-bans) describes, and nobody can ban themselves.

The room handles one request at a time and judges each by the sender's affiliation when it is handled. Of two owners who revoke each other at once, the second is refused with `forbidden`, because it is no longer an owner. Of two owners who step down at once, the second is refused with `conflict`.

The owners of a persistent room are users of this server. Granting owner status in a persistent room to a user of another server is refused with `not-allowed`, and the error names the item. A room with an owner on another server can be made persistent once that owner has lost owner status.

A room counts toward the share of `muc.max_rooms` of the account or remote domain that created it for as long as it exists, whoever owns it. A room that counts against a remote domain cannot be made persistent. A persistent room stores its owners and the account it counts against, and both come back after a restart.

Deleting an account of this server ends every room that it owns alone. A room with other owners stays, and the account loses owner status in it. Its sessions get the role of no affiliation, or leave a members-only room with status 321, without an actor or a reason. A persistent room's stored record loses the account in the same transaction that deletes it. A room that counted against the account then counts against its first remaining owner in byte order of the address, even beyond that owner's share.

Example tests: [Owner status](../e2e/protocol/muc/affiliations.rs#L1587); [Owner revoked](../e2e/protocol/muc/affiliations.rs#L1623); [Last owner](../e2e/protocol/muc/affiliations.rs#L1646); [Hand-over](../e2e/protocol/muc/affiliations.rs#L1676); [Owners revoking each other](../e2e/protocol/muc/affiliations.rs#L1770); [Owners stepping down together](../e2e/protocol/muc/affiliations.rs#L1793); [Admins and owners](../e2e/protocol/muc/affiliations.rs#L1812); [Owner limit](../e2e/protocol/muc/affiliations.rs#L1869); [Banned owner](../e2e/protocol/muc/affiliations.rs#L1893); [Co-owners across a restart](../e2e/protocol/muc/persistence.rs#L537); [Deleted co-owner](../e2e/protocol/muc/persistence.rs#L576); [Remote owner](../e2e/protocol/muc/s2s.rs#L1667); [New owner's role](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L67); [Former owner's role](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L98); [Former owner removed](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L131); [Owner who removes itself](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L154); [Locked room](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L186); [Deleted co-owner in a locked room](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L210); [Removal before the result](../crates/lonewolf-extension/src/muc/render/tests.rs#L3174); [Owner address bytes](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L397); [Local owners of a persistent room](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L412); [Owner item from another server](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L751); [Room created by a remote domain](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L453); [Share after stepping down](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L537); [Restored share](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L556); [Restored share of a given-away room](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L222); [Deleted co-owner in the room](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L476); [Share of a deleted creator](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L581); [Record without a deleted co-owner](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L610); [Empty room of a deleted creator](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L653); [One write for owners and lists](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L689); [Failed owner change](../crates/lonewolf-extension/src/muc/room/tests/owners.rs#L737); [Co-owned records in the deletion](../crates/lonewolf-extension/src/muc/tests/account.rs#L342); [Deleted co-owner across a restart](../crates/lonewolf-extension/src/muc/tests/account.rs#L390); [Write behind a co-owner's deletion](../crates/lonewolf-extension/src/muc/tests/account.rs#L422); [Entries that name an owner](../crates/lonewolf-extension/src/muc/tests/affiliations.rs#L731); [Stored owners](../crates/lonewolf-extension/src/muc/room/record/tests.rs#L277); [Rewritten record](../crates/lonewolf-extension/src/muc/room/record/tests.rs#L340)

### Members-only rooms

An owner can make a room members-only with the configuration form. Only its owners, admins and members can then join. Anyone else is refused with `registration-required`, after the ban check and before the password and the nickname are checked, whoever is in the room. Making a room members-only or open again changes no occupant's role.

When an owner or admin leaves a user without an affiliation in a members-only room, also an admin demoted to none, every session of that user leaves the room. Each session first gets its own unavailable presence with status 321 and 110, then the sender gets the result, and then every other occupant gets the departure with status 321. These presences carry the reason and the actor as a ban does. A ban still removes a user with status 301. When an account of this server is deleted, its sessions in a members-only room leave the same way with status 321, without an actor or a reason.

When an owner makes a room members-only, every occupant without an affiliation leaves it, moderators included. Each first gets its own unavailable presence with status 322 and 110, then the owner gets the result, and then every remaining occupant gets each departure with status 322, followed by the configuration notice with status 104. These presences carry no actor or reason, and show real addresses as the room did before the change. A persistent room stores the new setting before it removes anyone, so a failed store removes nobody. A temporary room that the change empties ends. Making a room open again removes nobody.

A request that another occupant sent to a removed session fails with `item-not-found`, as when the session leaves.

XEP-0045 suggests that a members-only room invite a user who becomes a member while outside it. Lonewolf sends no such invitation, because rooms do not send anything to users outside them yet.

Example tests: [Who enters](../e2e/protocol/muc/affiliations.rs#L1232); [Revoked member](../e2e/protocol/muc/affiliations.rs#L1353); [Admin demoted to none](../e2e/protocol/muc/affiliations.rs#L1477); [Room that becomes members-only](../e2e/protocol/muc/config.rs#L646); [Members-only room across a restart](../e2e/protocol/muc/persistence.rs#L328); [Remote member](../e2e/protocol/muc/s2s.rs#L1768); [Setting, form and features](../crates/lonewolf-extension/src/muc/tests/config.rs#L200); [Refusal order](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L86); [Every visit of a revoked member](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L120); [Ban and revocation in one request](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L156); [Demoted admins](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L193); [Revoked member of an open room](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L226); [Occupants removed by the change](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L247); [Requests to removed sessions](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L288); [Emptied temporary room](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L314); [Deleted member](../crates/lonewolf-extension/src/muc/room/tests/members_only.rs#L331); [Failed store](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L416); [Stored setting](../crates/lonewolf-extension/src/muc/room/record/tests.rs#L126); [Refused join](../crates/lonewolf-extension/src/muc/render/tests.rs#L3112); [Revocation order](../crates/lonewolf-extension/src/muc/render/tests.rs#L3128); [Change order](../crates/lonewolf-extension/src/muc/render/tests.rs#L3220)

### Room history

A room keeps its recent messages that have a body and sends them to people who join. Each one comes from the occupant address that sent it, under that nickname as it was at the time, with the sender's ID and other elements. It also carries a delay stamp from the room showing when the room reflected it.

A joiner can limit what it receives by characters, number of messages, age or a starting time, and receives the smallest result. A limit that cannot be read is ignored. Only whole messages are sent, and a character limit of 0 sends none. Joining again, with the same nickname or another one, sends the history again within the new limits.

A room keeps at most `muc.max_history_messages` messages, or the lower number its owner sets, and at most 64 KiB of them. The oldest messages go first. History lives only in memory, so it ends with the room and a restart clears it. A message that cannot be kept is still reflected.

Example tests: [History limits](../e2e/protocol/muc/history.rs#L144); [History limit combinations](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L3892); [Character count](../crates/lonewolf-extension/src/muc/render/tests.rs#L2508); [Unreadable history limits](../crates/lonewolf-extension/src/muc/tests/history.rs#L200); [Messages kept in history](../crates/lonewolf-extension/src/muc/tests/history.rs#L95); [History copy](../crates/lonewolf-extension/src/muc/tests/history.rs#L125); [History nickname and time](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4061); [History on rejoin](../e2e/protocol/muc/history.rs#L169); [History on rejoin with limits](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4034); [History bounds](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L3980); [No history](../crates/lonewolf-extension/src/muc/tests/history.rs#L191); [History ends with the room](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4061); [Message that cannot be kept](../crates/lonewolf-extension/src/muc/tests/history.rs#L252); [Copy larger than the message](../crates/lonewolf-extension/src/muc/tests/history.rs#L290); [Messages with extensions kept](../e2e/protocol/muc/history.rs#L228); [Oversized history entry](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4005); [History and a queued join](../crates/lonewolf-extension/src/muc/tests/history.rs#L223)

### Private messages

An occupant sends a private message by addressing a message of type `chat` or `normal` to another occupant's address. The recipient gets it from the sender's occupant address, never the real one, with the sender's ID, type and other elements. It carries one empty `muc#user` element in place of any the sender added. Only the occupant that holds the nickname receives the message.

The owner chooses who may send private messages: anyone, occupants with voice, moderators or nobody.

| When | Error |
| --- | --- |
| The sender is not in the room, whether or not the nickname exists | `not-acceptable` |
| Nobody in the room holds the nickname | `item-not-found` |
| The room does not let the sender send private messages | `forbidden` |
| The message has type `groupchat` | `bad-request` |
| The message has type `headline` | `service-unavailable` |

Example tests: [Private messages](../e2e/protocol/muc/private.rs#L37); [Private message content](../crates/lonewolf-extension/src/muc/render/tests.rs#L2570); [Private message errors](../e2e/protocol/muc/private.rs#L90); [Private message permissions](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4152); [Message to an occupant](../e2e/protocol/muc/mod.rs#L1206); [Other message types](../e2e/protocol/muc/mod.rs#L1253); [Headline to an occupant](../crates/lonewolf-extension/src/muc/tests/private.rs#L122); [Departed private message recipient](../crates/lonewolf-extension/src/muc/tests/private.rs#L163)

### Requests between occupants

An occupant can send an IQ request to another occupant's address. The room forwards it from the sender's occupant address with an ID of its own, so neither side sees the other's real address. A vCard request goes to the target's account instead of its session, so the target's server answers it. The answer reaches only the requester, from the target's occupant address and with the requester's ID. An error answer loses its `by` attribute.

| When | Error |
| --- | --- |
| The requester is not in the room, whether or not the nickname exists | `bad-request` |
| Nobody in the room holds the nickname | `item-not-found` |
| No answer arrives within 30 seconds | `remote-server-timeout` |
| The target leaves or changes its nickname before answering | `item-not-found` |
| The room already waits for 64 answers, or for 16 answers to this requester | `resource-constraint` |

A requester that leaves gets no answer.

Example tests: [Requests between occupants](../e2e/protocol/muc/occupants.rs#L402); [Forwarded request](../crates/lonewolf-extension/src/muc/tests/iq.rs#L122); [vCard request to an occupant](../e2e/protocol/muc/occupants.rs#L465); [Answer to one requester](../crates/lonewolf-extension/src/muc/tests/iq.rs#L278); [Unexpected answers](../crates/lonewolf-extension/src/muc/tests/iq.rs#L330); [Error without by](../crates/lonewolf-extension/src/muc/tests/iq.rs#L371); [Request from a non-occupant](../e2e/protocol/muc/mod.rs#L1705); [Occupant discovery](../e2e/protocol/muc/mod.rs#L1680); [Request checks](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L2514); [Request timeout](../crates/lonewolf-extension/src/muc/tests/iq.rs#L473); [Departed request target](../crates/lonewolf-extension/src/muc/tests/iq.rs#L539); [Waiting requests limit](../crates/lonewolf-extension/src/muc/tests/iq.rs#L427); [Departed requester](../crates/lonewolf-extension/src/muc/tests/iq.rs#L620); [Answer and timeout together](../crates/lonewolf-extension/src/muc/tests/iq.rs#L672)

### Real addresses and anonymity

Rooms are semi-anonymous by default: moderators see each occupant's real address, and nobody else does. The owner can make a room non-anonymous. Every occupant then sees every real address, including in nickname-change and departure presence, and a joiner's own presence carries status 100 on every join.

A change of who sees real addresses applies to presence sent after the change. The room does not send presence again, and occupants learn of the change from the status 172 or 173 message described in [Configuring a room](#configuring-a-room).

In a semi-anonymous room, an occupant made a moderator sees real addresses from the presence that announces its new role on, and stops seeing them when it loses that role.

Example tests: [Real addresses](../e2e/protocol/muc/mod.rs#L1282); [New moderator](../e2e/protocol/muc/moderation.rs#L800); [Visibility by role](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4774); [Real addresses for moderators](../crates/lonewolf-extension/src/muc/render/tests.rs#L542); [Non-anonymous room](../e2e/protocol/muc/config.rs#L469); [Real addresses for everyone](../crates/lonewolf-extension/src/muc/render/tests.rs#L455); [Real-address visibility options](../crates/lonewolf-extension/src/muc/tests/config.rs#L434); [Change of real-address visibility](../crates/lonewolf-extension/src/muc/tests/config.rs#L464); [Status 172 and 173](../e2e/protocol/muc/config.rs#L529)

### Password-protected rooms

The owner can protect a room with a password. Every joiner, owners included, must then give it in the join. A joiner without the right password is refused with `not-authorized`, before the nickname or the occupant limit is checked. Joining again with the same nickname and changing nickname need no password, and a new password applies only to later joins. A refusal never repeats the password.

Room passwords travel in cleartext. A room also keeps its password in memory in cleartext, so that its owner can read it back in the form. The server zeroes stanza memory that held a password before it reuses that memory, for every stanza the conference service receives or builds. Copies made before a stanza reaches the service are not zeroed, nor are network buffers. A password never appears in logs or in discovery.

Example tests: [Password-protected room](../e2e/protocol/muc/config.rs#L415); [Join password](../crates/lonewolf-extension/src/muc/presence.rs#L240); [Missing or wrong password](../crates/lonewolf-extension/src/muc/tests/config.rs#L378); [Owners and the password](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1283); [Password before nickname and occupant limit](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1258); [Rejoin and nickname change without the password](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1303); [Protection needs a password](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1325); [Stored password](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1357); [Password bound](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1217); [Password in the form](../crates/lonewolf-extension/src/muc/render/tests.rs#L1982); [Zeroed form password](../crates/lonewolf-extension/src/muc/tests/secrets.rs#L308); [Zeroed join password](../crates/lonewolf-extension/src/muc/tests/secrets.rs#L339)

### Persistent rooms

Rooms are temporary by default. A temporary room disappears when its last occupant leaves or disconnects, and it can then be created again.

An owner can make a room persistent when every owner is a user of this server and the room counts against an account of this server. A persistent room stays when its last occupant leaves. The server stores its owners, settings, subject, admins, members and bans, so the room comes back after a restart, listed or hidden as before. Its occupants and recent messages are not stored, so a restart clears them.

Someone who joins a persistent room with no occupants gets no status 201, and owners are moderators again on joining. An owner can configure or destroy the room without joining it.

Lonewolf stores each change to a persistent room before telling anyone: a change of settings, subject, admins, members or bans, its destruction, and making it persistent or temporary. If storing fails, the request is refused with `internal-server-error` and the room stays as it was. A persistent room made temporary while empty disappears at once, and its stored record and lists go with it.

Deleting an account of this server destroys every room it owns alone, persistent or temporary, on the conference domain of any host. A room it owns with others stays, as [Owners](#owners) describes. Occupants are told, without an alternate venue or a reason. The stored record and lists are removed, and the room ID can be used again at once.

At startup:

- Restored rooms count toward `muc.max_rooms` and toward the share of the account they count against, even beyond a limit lowered since.
- A restored occupant or history limit above the current service limits works as the service limit, and the next accepted submission stores it.
- A stored room that cannot be read is skipped and left in storage. The operator can remove it with `lonewolfctl room destroy`.
- A stored room of a conference domain that is no longer configured is not removed, and comes back if that domain is configured again. Its lists come back too, with the entries of accounts deleted while the domain was not configured, so a new account of the same name gets the old entry. The operator can list and remove such a room with `lonewolfctl`.

Example tests: [Rejoin after cleanup](../e2e/protocol/muc/mod.rs#L1920); [Persistent room after the last leave](../e2e/protocol/muc/persistence.rs#L218); [Persistent room across a restart](../e2e/protocol/muc/persistence.rs#L76); [Empty persistent room keeps its place](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L81); [Waking an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L119); [Joining an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L221); [History of an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L252); [Configuring an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L577); [Destroying an empty persistent room](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L550); [Stored before the result](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L463); [Storage failure](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L361); [Stored subject](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L630); [Empty room made temporary](../e2e/protocol/muc/persistence.rs#L243); [Occupied room made temporary](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L535); [Destroyed persistent room across a restart](../e2e/protocol/muc/persistence.rs#L265); [Rooms of a deleted owner](../e2e/protocol/muc/s2s.rs#L2551); [Deleted owner of a room on another host](../e2e/protocol/muc/persistence.rs#L282); [Records of a deleted owner](../crates/lonewolf-extension/src/muc/tests/account.rs#L23); [Room write behind an account deletion](../crates/lonewolf-extension/src/muc/tests/account.rs#L93); [Stored room record](../crates/lonewolf-extension/src/muc/room/record/tests.rs#L76); [What a stored room leaves out](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L706); [Refused stored records](../crates/lonewolf-extension/src/muc/room/record/tests.rs#L156); [Restored rooms of one domain](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L182); [Restored owner share](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L204); [Restored rooms beyond a lowered limit](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L242); [Restored limits](../crates/lonewolf-extension/src/muc/room/tests/persistence.rs#L667); [Unreadable stored room](../crates/lonewolf-extension/src/muc/tests/persistence.rs#L263)

### Finding rooms

The conference service and each room answer discovery requests. The service lists the open rooms whose owner made them public, each with its address and its name when one is set, in byte order of the room ID. Hidden and locked rooms are never listed, whoever asks. The public room list can be paged with XEP-0059. A list that does not fit one reply of 10,000 bytes is sent in part, with a marker that says so.

The conference service and each room advertise `muc#stable_id` and XEP-0059 paging (`http://jabber.org/protocol/rsm`). Each room also advertises one feature from each of these pairs, depending on its settings:

- `muc_membersonly` or `muc_open`
- `muc_public` or `muc_hidden`
- `muc_persistent` or `muc_temporary`
- `muc_passwordprotected` or `muc_unsecured`
- `muc_nonanonymous` or `muc_semianonymous`
- `muc_moderated` or `muc_unmoderated`

A room's identity carries its name when one is set. Its discovery answer also carries room information ([XEP-0128](https://xmpp.org/extensions/attic/xep-0128-1.0.1.html)): the description and the language when set, whether occupants may change the subject, and the number of occupants, for public rooms only. Room information never includes the subject, the password or real addresses. A room's item list is always empty and ignores paging.

Example tests: [Host discovery](../e2e/protocol/muc/mod.rs#L468); [Service identity and features](../e2e/protocol/muc/mod.rs#L491); [Stable IDs](../e2e/protocol/muc/history.rs#L214); [Room features from settings](../crates/lonewolf-extension/src/muc/render/tests.rs#L640); [Room information](../e2e/protocol/muc/discovery.rs#L134); [Room information form](../crates/lonewolf-extension/src/muc/render/tests.rs#L776); [Empty room items](../crates/lonewolf-extension/src/muc/render/tests.rs#L844); [Public room list](../e2e/protocol/muc/discovery.rs#L49); [Hidden and locked rooms](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4451); [Room list order](../crates/lonewolf-extension/src/muc/room/listing/tests.rs#L23); [Room list bound](../crates/lonewolf-extension/src/muc/tests/reply.rs#L224); [Largest addresses](../crates/lonewolf-extension/src/muc/tests/reply.rs#L278); [No room for a first item](../crates/lonewolf-extension/src/muc/tests/reply.rs#L301); [Paging the room list](../e2e/protocol/muc/paging.rs#L89)

### Destroying a room

An owner can destroy a room, whether or not the owner is in it, and can give an alternate venue and a reason. Every occupant gets one unavailable presence from its own occupant address, with status 110, the alternate venue and the reason. The owner then gets an empty result. A password for the alternate venue is accepted and passed on to nobody.

An alternate venue that is not a valid address is refused with `bad-request`, and a reason longer than 1,024 bytes with `not-acceptable`.

The room disappears at once, and its ID can be used again right away. Requests still waiting for an answer from its occupants get none.

Example tests: [Destruction](../e2e/protocol/muc/discovery.rs#L223); [Destruction presence](../crates/lonewolf-extension/src/muc/render/tests.rs#L873); [Destroying without a visit](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4533); [Destruction by a non-owner](../e2e/protocol/muc/discovery.rs#L281); [Destruction request](../crates/lonewolf-extension/src/muc/form/tests.rs#L348); [Refused destruction request](../crates/lonewolf-extension/src/muc/form/tests.rs#L389); [Alternate venue password](../crates/lonewolf-extension/src/muc/tests/destroy.rs#L27); [Room ID reuse](../crates/lonewolf-extension/src/muc/tests/destroy.rs#L53); [Waiting requests at destruction](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L4573)

### Operator commands

The operator can list and destroy rooms over the admin socket.

`lonewolfctl room list conference.example.com` lists the rooms of one conference domain in byte order of the room ID. Each line gives the room's address, its owners in byte order, whether it is persistent and public, its occupant count, and its state:

- `live`: the conference service holds the room, with or without occupants.
- `stored`: a stored room that the service does not hold, such as one of a conference domain that is no longer configured.
- `undecodable`: a stored room that cannot be read. Its owners and visibility are unknown.

The list never shows occupants' addresses, room names, subjects or passwords.

`lonewolfctl room destroy coven@conference.example.com` asks for confirmation unless `--yes` is given. It then destroys the room as its owner would, without an alternate venue. Every occupant gets one unavailable presence with status 110, and with the reason given by `--reason`, which may hold up to 1,024 bytes. The stored record and lists are removed first. If that fails, nothing changes and the command reports the error. The room's place and the share it counts against are freed, and the room ID can be used again at once. The command also removes stored rooms that cannot be read and stored rooms of conference domains that are no longer configured.

A room that is busy for more than 10 seconds is not waited for. The command then reports that the record is removed and that the room ends before it handles anything else.

Example tests: [Room list](../e2e/protocol/muc/admin.rs#L85); [Every owner](../e2e/protocol/muc/admin.rs#L335); [Revoked owner](../e2e/protocol/muc/admin.rs#L362); [Destruction with a reason](../e2e/protocol/muc/admin.rs#L154); [Destruction without a reason](../e2e/protocol/muc/admin.rs#L201); [Longest reason](../e2e/protocol/muc/admin.rs#L219); [Unreadable stored room](../e2e/protocol/muc/admin.rs#L271); [Unconfigured conference domain](../e2e/protocol/muc/admin.rs#L307); [Remote occupant](../e2e/protocol/muc/s2s.rs#L2515); [Failed record removal](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L1869); [Room change during a destruction](../crates/lonewolf-extension/src/muc/tests/operator.rs#L484); [Room list command](../e2e/admin/cli.rs#L1217); [Destroy command](../e2e/admin/cli.rs#L1459)

### Users on other servers

Users on other servers can list public rooms, join, chat, exchange private messages and requests, and leave, and they are told when a room is destroyed. They can be admins, members or banned, as users of this server can. A remote user can create and configure a room and can be made an owner of a temporary room, but a room with a remote owner, or one a remote user created, cannot be made persistent. In a semi-anonymous room, remote users who are not owners never see real addresses, while a remote owner sees every occupant's real address.

Other servers reach the conference service only when the host that enables `muc` federates and that host's own certificate also names the conference domain. A certificate of another host does not count. Without that certificate, the conference domain stays local. Other servers need a separate stream for the conference domain, and a stanza for it sent over a stream authenticated for the host closes that stream with `host-unknown`. Automatic certificates name only their own host, so hosts that use them cannot federate the conference domain.

Example tests: [Discovering from a remote server](../e2e/protocol/muc/s2s.rs#L60); [Remote room list](../e2e/protocol/muc/s2s.rs#L2396); [Remote join, chat, leave and creation](../e2e/protocol/muc/s2s.rs#L127); [Remote owner configuration](../e2e/protocol/muc/s2s.rs#L293); [Remote owner and persistence](../e2e/protocol/muc/s2s.rs#L399); [Remote destruction](../e2e/protocol/muc/s2s.rs#L2481); [Remote joiner with a password](../e2e/protocol/muc/s2s.rs#L1195); [Remote participants and real addresses](../e2e/protocol/muc/s2s.rs#L452); [Remote participant after 173](../e2e/protocol/muc/s2s.rs#L2027); [Remote nickname and availability changes](../e2e/protocol/muc/s2s.rs#L589); [Remote subject](../e2e/protocol/muc/s2s.rs#L767); [Remote history](../e2e/protocol/muc/s2s.rs#L871); [Remote history in the client namespace](../crates/lonewolf-extension/src/muc/tests/history.rs#L162); [Remote private messages](../e2e/protocol/muc/s2s.rs#L1048); [Remote user banned](../e2e/protocol/muc/s2s.rs#L1626); [Remote admin](../e2e/protocol/muc/s2s.rs#L1864); [Remote member reads the member list](../e2e/protocol/muc/s2s.rs#L1979); [Remote occupant requests](../e2e/protocol/muc/s2s.rs#L2069); [Remote vCard request](../e2e/protocol/muc/s2s.rs#L2115); [Oversized remote message](../e2e/protocol/muc/s2s.rs#L2311); [Non-federating owner](../e2e/protocol/muc/s2s.rs#L99); [Uncovered conference domain](../e2e/protocol/muc/s2s.rs#L2148); [Uncovered domain over an authenticated stream](../e2e/protocol/muc/s2s.rs#L2187); [Automatic certificates name only their host](../crates/lonewolf-core/src/hosts/tests.rs#L859); [Service certificate coverage](../crates/lonewolf-core/src/stages/service/tests.rs#L648); [Certificate of the owning host only](../crates/lonewolf-core/src/hosts/peer_identity/tests.rs#L799)

### Slow and unreachable occupants

- An occupant that cannot keep up can miss messages and presence, but keeps its place.
- A join delivers the presence of every occupant while the joiner's session queue has room. The queue holds 1,024 of these stanzas for a client that is not reading, and what does not fit is dropped.
- An occupant on an unreachable server is removed when delivery to it fails. Error replies from other servers do not remove occupants.
- Occupants get no notice when the server stops.

Example tests: [Occupant that cannot keep up](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L692); [Slow occupant](../e2e/protocol/muc/mod.rs#L2426); [Large room join](../e2e/protocol/muc/mod.rs#L2294); [Unreachable server](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L716); [Undeliverable occupant and stale visit number](../crates/lonewolf-extension/src/muc/room/tests/mod.rs#L2514)

### Limits

| What | Limit |
| --- | --- |
| Rooms on the service | `muc.max_rooms` |
| Rooms that one account, or one remote domain, can create | A sixteenth of `muc.max_rooms`, and at least one |
| People in one room | `muc.max_occupants_per_room`, or the lower limit the owner sets, plus up to four places for owners and admins |
| Room places that one account can hold | 1,024 |
| Room places that the users of one remote domain can hold | A sixteenth of `muc.max_rooms` times `muc.max_occupants_per_room`, and at least one |
| A room message, private message or request to an occupant | `muc.max_message_bytes` bytes, with at most one element per 32 bytes of that limit and no more namespace declarations than a client may send |
| Presence data kept from a join or presence change | 2 KiB |
| Request ID | 1,024 bytes |
| Items in one role or affiliation request | 64, each with a reason of at most 256 bytes |
| Entries in one page of a role or affiliation list | 256, within a reply of 10,000 bytes unless its first entry does not fit |
| Voice requests that reach the moderators from one visit | One every 60 seconds |
| Users whose voice one moderated room remembers | `muc.max_affiliations_per_room`, within 64 bytes of address per user |
| Owners of one room | 16, with at most 4,096 bytes of addresses together |
| Admins, members and bans of one room | `muc.max_affiliations_per_room` together, with at most 64 bytes of addresses and ban reasons for each |
| Pending messages and requests | 1 MiB per room and 64 MiB per conference domain |

A message or request over its size, element or declaration limit is refused with `policy-violation`. So can a message whose elements carry many attributes, even within these limits. Beyond the pending budget, further messages and requests are refused with `resource-constraint`.

Example tests: [Room limit](../e2e/protocol/muc/mod.rs#L1574); [Creator quota](../e2e/protocol/muc/mod.rs#L1600); [Full room](../e2e/protocol/muc/mod.rs#L1631); [Admin in a full room](../e2e/protocol/muc/affiliations.rs#L1037); [Affiliation limits](../crates/lonewolf-extension/src/muc/room/tests/affiliations.rs#L467); [Affiliation limit setting](../e2e/protocol/muc/affiliations.rs#L1087); [Account place limit](../crates/lonewolf-extension/src/muc/tests/visits.rs#L61); [Remote domain place limit](../crates/lonewolf-extension/src/muc/tests/visits.rs#L104); [Place limit floor](../crates/lonewolf-extension/src/muc/tests/visits.rs#L128); [Oversized message](../e2e/protocol/muc/mod.rs#L2376); [Default message limit](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L1187); [Element limit](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L1177); [Declaration limit](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L1201); [Attribute-dense message](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L1255); [Oversized private message](../crates/lonewolf-extension/src/muc/tests/private.rs#L133); [Oversized request](../crates/lonewolf-extension/src/muc/tests/iq.rs#L261); [Oversized join presence](../e2e/protocol/muc/mod.rs#L1550); [Request ID limit](../crates/lonewolf-extension/src/muc/tests/rooms.rs#L546); [Room queue budget](../crates/lonewolf-extension/src/muc/tests/budget.rs#L107); [Domain queue budget](../crates/lonewolf-extension/src/muc/tests/budget.rs#L171)

### What is not supported

- Remembered voice is kept only in memory, so a restart loses it.
- There are no invitations and no registration, so a members-only room does not invite its new members. The configuration form offers no other settings.
- Users on external component domains cannot join.

Example tests: [Component senders](../e2e/protocol/muc/mod.rs#L617); [Other room requests](../e2e/protocol/muc/mod.rs#L1736)

## Federation

Federation lets your users talk to users on other XMPP servers. It is on by default for any host that has a certificate and a public DNS name. The default `localhost` host never federates. While federation is off, Lonewolf does not open a server-to-server listener.

To turn federation off everywhere, set `s2s.enabled = false`. To keep a single host local, set `hosts.<domain>.federation = false`.

### How other servers sign in

Other servers connect with STARTTLS or to a dedicated direct-TLS listener, and then sign in with SASL EXTERNAL, using a trusted certificate for their XMPP domain. The certificate must explicitly allow server authentication (`serverAuth`), as proposed for XEP-0178 1.3.

Lonewolf trusts the bundled public root certificates by default. To use your own roots instead, point `s2s.tls.trust_anchors_path` at a certificate bundle.

### Revocation checks with downloaded CRLs

By default, Lonewolf downloads certificate revocation lists (CRLs) over HTTP from the addresses listed in the peer's certificates, and keeps them in memory. When a peer connects, Lonewolf checks every certificate in its chain, except the trusted root, against these lists.

- If a certificate is revoked, the peer is rejected.
- An outdated cached CRL can still prove that a certificate is revoked, unless the entry is a `certificateHold`. It never proves that a certificate is good.
- If Lonewolf cannot tell whether a certificate is revoked, it accepts the peer.

Lonewolf checks open connections again every hour, whenever a cached CRL is due for refresh, and whenever a pending download finishes, as long as their certificates list a usable CRL address. If a peer turns out to be revoked, Lonewolf closes the connection with `<reset/>`. If the recheck times out or the status is unknown, the connection stays open.

With the bundled public roots, CRLs are downloaded only from public unicast addresses. To stop downloading CRLs, set `s2s.tls.fetch_crls = false`.

### Revocation checks with a local CRL file

If you use your own trust anchors, you can provide CRLs yourself with `s2s.tls.crls_path`. That file then becomes the only source of revocation data, and the rules are stricter:

- The file must contain a matching, current CRL for every certificate Lonewolf checks. A peer is rejected if it is revoked or if its status is unknown.
- Lonewolf rereads the file on every check.
- Open connections are rechecked every hour, and closed no later than the earliest `nextUpdate` time in the file.
- If the file cannot be read or is invalid, Lonewolf does not start. If the file is out of date, Lonewolf still starts and serves clients, but federation stays blocked.

Lonewolf does not support OCSP, delta CRLs, indirect CRLs, or CRLs served over HTTPS or LDAP.

### Connections

Servers that support bidirectional streams (XEP-0288) share a single connection for both directions. To use one connection per direction instead, set `s2s.bidirectional = false`.

To reach another server, Lonewolf puts its `_xmpp-server._tcp` (STARTTLS) and `_xmpps-server._tcp` (direct TLS) SRV records in one priority and weight order. An explicit route in `s2s.routes` can also choose direct TLS. Other servers connect with STARTTLS or to a dedicated direct-TLS listener. Dialback, server-to-server stream management, DANE and POSH are not supported.

### Hosted services and delivery

A registered hosted service, such as a component domain, can talk to other servers when the current certificate of a federating host also covers the service's domain. Automatic certificates cover only their own host, so they cannot be used for this. A service that an extension provides, such as the conference service, is stricter: only the certificate of the host that enables it counts, and that host must federate.

To add a contact on another server, use a full account address such as `user@example.com`. A bare domain does not work.

If a delivery fails, the sender may get an error back. Lonewolf does not resend a transmission that was already under way when a connection broke. Messages still waiting to be sent are dropped at shutdown.

## External components

An external component is a separate program, such as a gateway or a group-chat service, that serves its own domain through Lonewolf. The component connects to Lonewolf, proves that it knows the domain's shared secret, and then receives every stanza sent to its domain.

### Setting up a component

Add a `components.domains."<domain>"` table with the domain's shared secret in `secret_file` or `secret`. Components connect to `127.0.0.1:5347` by default. If a component starts TLS before sending any XML, set `tls_mode = "direct"` on its listener. Each connection serves exactly one domain.

A component appears in the service discovery of its closest configured parent host, so `muc.example.com` is listed under `example.com`. To leave it out, set `discoverable = false`.

Components must connect to Lonewolf: Lonewolf never connects to them, so the connect method is not supported. Neither are SASL, STARTTLS, privileged entities or namespace delegation.

### What a component can send

A connected component can send stanzas from any address at its domain. They can go to local users, to the server, to other hosted services and to other XMPP servers. Only connect component software you trust.

A component domain can talk to other servers only when the certificate of a federating host covers it, as described in [Hosted services and delivery](#hosted-services-and-delivery).

### Running several instances

To spread a busy component over several processes, raise `max_connections`. Up to that many instances can connect at once, and Lonewolf divides the domain's traffic between them. The instances must share state, because the answer to a request sent by one instance can reach any of them.

The `balancing` setting decides which connection receives each stanza. By default, all stanzas from one sender use the same connection, so they arrive in order. If the component tracks roster subscriptions, use `balancing = "bare_source"` so that every resource of an account reaches the same instance.

### When a connection drops

When an instance disconnects, Lonewolf moves its queued stanzas to the remaining connections, as long as their queues have room. If no connection is left or the chosen queue is full:

- The sender of an IQ request, or of a message that is not an error, gets an error back.
- A user whose subscription request or answer cannot be delivered gets a presence error.

Stanzas that Lonewolf had already sent over the broken connection are not resent. Lonewolf also sends no presence when a component disconnects.

### Contacts at component domains

Users can add addresses at a component domain to their contact list, and these contacts follow the same subscription and presence rules as any other contact. On hosts with `roster`, subscriptions update the user's roster, and the user's presence updates and probes reach these contacts.

If a user's roster lists a component contact without a subscription to its presence, Lonewolf drops available presence that the contact sends to the user's bare address.

After a restart, a component learns the current presence of its contacts by probing them.

## Core protocols

These specifications cover connections, messaging, addresses and authentication. Each row says how much of the specification Lonewolf supports.

| Specification and publication date | What Lonewolf supports | Example tests |
| --- | --- | --- |
| [RFC 6120 (2011-03)](https://www.rfc-editor.org/rfc/rfc6120.html) | Clients sign in, bind a resource, and exchange messages, presence and IQ requests, with protocol errors where needed. Connections to other servers follow the [Federation](#federation) rules above. Stanza content must not use a prefix for `jabber:client`, `jabber:server` or `jabber:component:accept`, except inside extension payloads such as forwarded messages. A client that does so has its stream closed with `bad-namespace-prefix`. From other servers and components, only that stanza is refused, with a `bad-request` error. | [Resource binding](../e2e/protocol/core/binding.rs#L10); [Two-server chat](../e2e/protocol/core/s2s/mod.rs#L32); [Prefixed content from other servers](../e2e/protocol/core/prefixed_content.rs#L24) |
| [RFC 2782 (2000-02)](https://www.rfc-editor.org/rfc/rfc2782.html) | Lonewolf merges a domain's STARTTLS and direct-TLS SRV records and tries them by priority and weight. It falls back to the domain's own addresses only when neither service has SRV records. A record of just `.` turns off only its own service. When advertised records cannot be used, Lonewolf does not fall back to the domain's addresses. | [Merged service priorities](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L65); [No fallback after advertisement](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L242) |
| [RFC 5280 §4.2.1.12](https://www.rfc-editor.org/rfc/rfc5280.html#section-4.2.1.12), [§4.2.1.13](https://www.rfc-editor.org/rfc/rfc5280.html#section-4.2.1.13) and [§6.3 (2008-05)](https://www.rfc-editor.org/rfc/rfc5280.html#section-6.3) / [RFC 9525 (2023-11)](https://www.rfc-editor.org/rfc/rfc9525.html) | Checks that a trusted certificate names the peer's XMPP domain, and closes the connection when the verified certificate chain expires. Checks revocation with CRLs for client certificates, and for other servers as described in [Federation](#federation). Delta CRLs, indirect CRLs and Common Name fallback are not supported. | [Server identities](../crates/lonewolf-core/src/hosts/peer_identity/tests.rs#L145); [Certificate purpose](../crates/lonewolf-core/src/hosts/peer_identity/tests.rs#L241); [Revoked peers](../e2e/protocol/core/s2s/revocation_fetch.rs#L41) |
| [RFC 6121 (2011-03)](https://www.rfc-editor.org/rfc/rfc6121.html) | Chat, contact lists, subscriptions and presence updates, both locally and across servers, including pending requests, preapproval and roster versioning. Contact lists need `roster`. Contact names and group names can be up to 1,023 bytes each. Available presence from a client can have up to 128 elements and use up to 64 KiB of server memory, and larger presence gets a `not-acceptable` error. Unavailable presence is always accepted: if it is over these limits, the server sends an unavailable presence without the client's content instead. Contacts at component domains follow the same subscription and presence rules, with or without federation. An IQ request to one of a user's sessions is delivered only if it comes from the user's own account, from a contact the user shares presence with, or from an address whose bare JID the session sent directed presence to. That is how a user in a room receives requests from the room's other occupants. Anyone else gets `service-unavailable`. | [IQ requests to a session](../crates/lonewolf-core/src/router/tests.rs#L3684); [Requests from a room's occupants](../crates/lonewolf-core/src/router/local/shard/tests.rs#L1346); [Adding a remote contact](../e2e/protocol/roster/s2s.rs#L15); [Remote presence](../e2e/protocol/blocking/s2s.rs#L177); [Component requests and approval](../e2e/protocol/roster/component.rs#L228); [Initial component probes](../e2e/protocol/roster/component.rs#L655); [Component presence policy](../e2e/protocol/roster/component.rs#L672); [Component status broadcasts](../e2e/protocol/roster/component.rs#L700); [Component session-end presence](../e2e/protocol/roster/component.rs#L714); [Component presence revocation](../e2e/protocol/roster/component.rs#L733); [Component contact removal](../e2e/protocol/roster/component.rs#L937); [Requested contact removal](../e2e/protocol/roster/component.rs#L976); [Component account deletion](../e2e/protocol/roster/component.rs#L992); [Roster presence after unsubscribe](../e2e/protocol/roster/component.rs#L1024) |
| [RFC 7622 (2015-09)](https://www.rfc-editor.org/rfc/rfc7622.html) | Normalizes user and domain names, but keeps the case and spaces of resources. IPv6 zone identifiers are not supported. | [Address preparation](../crates/lonewolf-xmpp/src/jid/tests.rs#L64) |
| [RFC 4422 (2006-06)](https://www.rfc-editor.org/rfc/rfc4422.html) | SCRAM password sign-in and certificate sign-in with EXTERNAL. | [Certificate login](../e2e/protocol/core/authentication/mod.rs#L1289) |
| [RFC 5802 (2010-07)](https://www.rfc-editor.org/rfc/rfc5802.html) / [RFC 7677 (2015-11)](https://www.rfc-editor.org/rfc/rfc7677.html) | SCRAM-SHA-1 and SCRAM-SHA-256, with or without TLS channel binding (PLUS). | [SHA-1](../crates/lonewolf-auth/src/scram/tests/internal.rs#L12); [SHA-256](../crates/lonewolf-auth/src/scram/tests/mod.rs#L63) |
| [draft-melnikov-scram-sha-512-05 (2024-12-02)](https://datatracker.ietf.org/doc/html/draft-melnikov-scram-sha-512-05) | Opt-in SCRAM-SHA-512 and SCRAM-SHA-512-PLUS, with 64-byte keys, proofs and signatures. Revision 05 is an expired individual Internet-Draft, not an RFC or an IANA-registered SASL mechanism. | [Independent known answer](../crates/lonewolf-auth/src/server/tests/sha512.rs); [Client workflows](../e2e/protocol/core/authentication/sha512.rs) |
| [RFC 4013 (2005-02)](https://www.rfc-editor.org/rfc/rfc4013.html) | Prepares SCRAM passwords with SASLprep, so different Unicode spellings of the same password all work. | [Password preparation](../crates/lonewolf-auth/src/scram/tests/mod.rs#L134) |
| [RFC 5929 (2010-07)](https://www.rfc-editor.org/rfc/rfc5929.html) / [RFC 9266 (2022-07)](https://www.rfc-editor.org/rfc/rfc9266.html) | Ties a SCRAM-PLUS sign-in to its TLS connection with `tls-server-end-point` or `tls-exporter`. On TLS 1.2, `tls-exporter` requires Extended Master Secret. `tls-unique` is not supported. | [Certificate binding](../e2e/protocol/core/authentication/mod.rs#L237); [TLS 1.2 exporter](../e2e/protocol/core/authentication/mod.rs#L78) |
| [RFC 7590 (2015-06)](https://www.rfc-editor.org/rfc/rfc7590.html) / [RFC 9325 (2022-11)](https://www.rfc-editor.org/rfc/rfc9325.html) | Requires STARTTLS or direct TLS, with [TLS 1.2](https://www.rfc-editor.org/rfc/rfc5246.html) or [TLS 1.3](https://www.rfc-editor.org/rfc/rfc8446.html). Older TLS versions and renegotiation are rejected. On server-to-server connections, Lonewolf closes the XML stream before closing TLS, and gives up on peers that do not respond in time. | [TLS and orderly closure](../e2e/protocol/core/s2s/mod.rs#L32) |
