# XMPP support

This page lists the XMPP standards that Lonewolf supports, and where support stops. The [configuration reference](../examples/lonewolf.toml) describes the settings, and [`lonewolf.doap`](../lonewolf.doap) summarizes this page for software directories.

These extensions are on by default: `roster`, `offline`, `disco`, `ping`, `vcard`, `carbons`, `version`, `private`, `blocking` and `pep`. Set `hosts.<domain>.extensions` to choose others. Settings such as `muc.max_rooms` are written here without their `hosts.<domain>.` prefix.

## XMPP extensions

| Specification and reviewed version | What you get | Enable with | Tests |
| --- | --- | --- | --- |
| [XEP-0004: Data Forms, 2.13.2 (2024-08-30)][x0004] | Forms for rooms, node settings and archive queries ([limits](#xep-0004)) | `muc`, `pep`, `mam` | [config](../e2e/protocol/muc/config.rs) |
| [XEP-0030: Service Discovery, 2.5.0 (2024-04-30)][x0030] | Features, services, resources and nodes ([limits](#xep-0030)) | `disco` | [disco](../e2e/protocol/disco/) |
| [XEP-0033: Extended Stanza Addressing, 1.2.1 (2017-01-11)][x0033] | Only the `replyto` address in node notifications | `pep` | [notifications](../e2e/protocol/pep/notifications.rs) |
| [XEP-0045: Multi-User Chat, 1.35.6 (2026-11-12)][x0045] | Chat rooms for local and remote users ([details](#multi-user-chat)) | `muc` | [muc](../e2e/protocol/muc/) |
| [XEP-0048: Bookmarks, 1.2 (2020-08-04)][x0048] | Older bookmark lists, shared with native bookmarks ([limits](#xep-0048-and-xep-0402)) | `pep`, `private` | [legacy_bookmarks](../e2e/protocol/pep/legacy_bookmarks.rs) |
| [XEP-0049: Private XML Storage, 1.2 (2004-03-01)][x0049] | Private client settings on the server ([limits](#xep-0049)) | `private` | [private](../e2e/protocol/private/) |
| [XEP-0054: vcard-temp, 1.3.0 (2024-06-27)][x0054] | Public vCards ([limits](#xep-0054)) | `vcard` | [vcard](../e2e/protocol/vcard/) |
| [XEP-0059: Result Set Management, 1.0 (2006-09-20)][x0059] | Paging of room lists, node items and archived messages ([limits](#xep-0059)) | `muc`, `pep`, `mam` | [paging](../e2e/protocol/muc/paging.rs), [query](../e2e/protocol/mam/query.rs) |
| [XEP-0060: Publish-Subscribe, 1.30.0 (2025-11-11)][x0060] | Nodes on user accounts ([limits](#xep-0060)) | `pep` | [nodes](../e2e/protocol/pep/nodes.rs) |
| [XEP-0077: In-Band Registration, 2.4 (2012-01-25)][x0077] | Room nicknames and membership requests ([limits](#xep-0077)) | `muc` | [nicknames](../e2e/protocol/muc/nicknames.rs) |
| [XEP-0084: User Avatar, 1.1.5 (2026-08-23)][x0084] | Avatars in personal eventing | `pep` | [avatar](../e2e/protocol/pep/avatar.rs) |
| [XEP-0092: Software Version, 1.1 (2007-02-15)][x0092] | Server name and version. `version.show_os` adds the operating system | `version` | [version](../e2e/protocol/version/) |
| [XEP-0114: Jabber Component Protocol, 1.6 (2012-01-25)][x0114] | Gateways and other external services ([details](#external-components)) | `components.domains` | [component](../e2e/protocol/core/component/) |
| [XEP-0115: Entity Capabilities, 1.6.0 (2022-03-08)][x0115] | Finds out which notifications a client wants ([limits](#xep-0115)) | `pep` | [capabilities](../e2e/protocol/pep/capabilities.rs) |
| [XEP-0128: Service Discovery Extensions, 1.0.1 (2019-07-30)][x0128] | Room information in discovery, and nothing else | `muc` | [discovery](../e2e/protocol/muc/discovery.rs) |
| [XEP-0153: vCard-Based Avatars, 1.1.1 (2024-06-10)][x0153] | The hash of the avatar in presence ([limits](#xep-0153)) | `pep`, `vcard` | [presence_hash](../e2e/protocol/pep/presence_hash.rs) |
| [XEP-0160: Best Practices for Handling Offline Messages, 1.0.1 (2016-10-07)][x0160] | Messages wait for offline users ([limits](#xep-0160)) | `offline` | [offline](../e2e/protocol/offline/) |
| [XEP-0163: Personal Eventing Protocol, 1.2.2 (2022-02-16)][x0163] | Avatars, encryption keys, bookmarks and other published data ([limits](#xep-0163)) | `pep` | [pep](../e2e/protocol/pep/) |
| [XEP-0178: Best Practices for Use of SASL EXTERNAL with Certificates, 1.2 (2020-08-19)][x0178] | Certificate login for clients and [servers](#federation) | `tls.client_auth`, `s2s.tls` | [authentication](../e2e/protocol/core/authentication/mod.rs) |
| [XEP-0191: Blocking Command, 1.3 (2015-03-12)][x0191] | Blocks local, remote and component addresses ([limits](#xep-0191)) | `blocking` | [blocking](../e2e/protocol/blocking/) |
| [XEP-0199: XMPP Ping, 2.0.1 (2019-03-26)][x0199] | Answers pings, but never sends its own | `ping` | [ping](../e2e/protocol/ping/) |
| [XEP-0203: Delayed Delivery, 2.0 (2009-09-15)][x0203] | Original times on stored and archived messages, room history and node items ([limits](#xep-0203)) | Always on | [offline](../e2e/protocol/offline/mod.rs) |
| [XEP-0223: Persistent Storage of Private Data via PubSub, 1.1.1 (2023-03-23)][x0223] | Private data in nodes that only the owner reads | `pep` | [private_data](../e2e/protocol/pep/private_data.rs) |
| [XEP-0249: Direct MUC Invitations, 1.2 (2011-09-22)][x0249] | Delivered like any other message, and not advertised | Always on | [invitations](../e2e/protocol/muc/invitations.rs) |
| [XEP-0280: Message Carbons, 1.0.1 (2021-12-26)][x0280] | The same conversation on all clients of a user ([limits](#xep-0280)) | `carbons` | [carbons](../e2e/protocol/carbons/) |
| [XEP-0288: Bidirectional Server-to-Server Connections, 1.0.1 (2016-10-17)][x0288] | One connection for both directions, for one pair of domains, without Dialback | `s2s.bidirectional` | [bidi](../e2e/protocol/core/s2s/bidi.rs) |
| [XEP-0297: Stanza Forwarding, 1.0 (2013-10-02)][x0297] | Only as the format of Carbons copies and archived messages | `carbons`, `mam` | [carbons](../e2e/protocol/carbons/), [query](../e2e/protocol/mam/query.rs) |
| [XEP-0313: Message Archive Management, 1.1.3 (2025-04-09)][x0313] | Users read the messages that they sent and received ([limits](#xep-0313)) | `mam` | [mam](../e2e/protocol/mam/) |
| [XEP-0334: Message Processing Hints, 1.0.0 (2024-04-17)][x0334] | Clients choose which messages are archived or copied ([limits](#xep-0334)) | `mam`, `carbons` | [mam](../e2e/protocol/mam/) |
| [XEP-0359: Unique and Stable Stanza IDs, 0.7.0 (2023-02-20)][x0359] | The archive ID on each archived message ([limits](#xep-0359)) | `mam` | [mam](../e2e/protocol/mam/) |
| [XEP-0368: SRV records for XMPP over TLS, 1.1.0 (2019-08-20)][x0368] | Direct TLS for clients and servers | `tls_mode = "direct"` | [direct_tls](../e2e/protocol/core/direct_tls/) |
| [XEP-0398: User Avatar to vCard-Based Avatars Conversion, 1.0.0 (2024-05-06)][x0398] | One avatar for all clients of a user ([limits](#xep-0398)) | `pep`, `vcard` | [vcard_photo](../e2e/protocol/pep/vcard_photo.rs) |
| [XEP-0402: PEP Native Bookmarks, 1.2.0 (2024-08-15)][x0402] | One set of rooms for new and old clients ([limits](#xep-0048-and-xep-0402)) | `pep` | [bookmarks](../e2e/protocol/pep/bookmarks.rs) |
| [XEP-0410: MUC Self-Ping (Schrödinger's Chat), 1.1.0 (2019-09-25)][x0410] | Clients can check that they are still in a room | `muc` | [sessions](../e2e/protocol/muc/sessions.rs) |
| [XEP-0440: SASL Channel-Binding Type Capability, 1.0.0 (2025-12-08)][x0440] | Tells clients which channel bindings work | Always on | [stream](../e2e/protocol/core/stream.rs) |
| [XEP-0478: Stream Limits Advertisement, 0.2.0][x0478] | Tells other servers the stanza size and idle limits ([limits](#xep-0478)) | `limits.s2s` | [limits](../e2e/protocol/core/s2s/limits.rs) |

## Limits of each extension

### XEP-0004

- When a form repeats `FORM_TYPE`, the first one counts. XEP-0004 asks for unique fields, but some clients send this one twice.
- Rooms ignore unknown fields in a configuration form. Personal eventing refuses them with `not-acceptable`, and archive queries with `feature-not-implemented`.

### XEP-0030

- An account's list of nodes ends after 128 KiB, or after reading 256 KiB of nodes, without a sign that nodes are missing.

### XEP-0048 and XEP-0402

- The native node holds the rooms. The lists in private XML and in the node `storage:bookmarks` are views of it.
- Saving a list replaces all rooms, so an old list removes the rooms that other clients added since.
- Only the user can read these nodes, whatever access model a client asks for.
- A room or a published list can have at most 64 KiB. A longer list can be read, but is not sent in notifications.
- Clients of private XML get no notifications.
- `<url/>` entries stay where they were stored. Unknown parts of a room in a list are lost.
- Two spellings of one address are two rooms.
- Room passwords are stored in clear text.
- Rooms that were saved in private XML while `pep` was off are not included. The [deployment guide](DEPLOYMENT.md#shared-bookmarks) explains upgrades.
- The conversion feature of XEP-0411 is not announced.

### XEP-0049

- An account can store 50 elements and 2 MiB (`private.max_items`, `private.max_bytes`).
- Reserved namespaces, such as those that start with `jabber:`, are refused.

### XEP-0054

- A vCard can have 256 KiB (`vcard.max_bytes`). Its content is not checked, except for the photo on a host with `pep`.
- On a host with `pep`, the photo is the user's avatar, as [XEP-0398](#xep-0398) describes. Without `pep`, the vCard keeps the photo as the client saved it.
- vCard4 is not supported.

### XEP-0059

- Rooms page the public room list and the role and affiliation lists. A page has at most 256 entries and 10,000 bytes, but always at least one entry of a role or affiliation list.
- Node items are paged only from the newest to the oldest. Other requests get `feature-not-implemented`.
- Archived messages are paged by archive ID. They have no item count, and no page can be asked for by its position.
- All other lists ignore paging, which the specification allows.

### XEP-0060

- Nodes exist only on user accounts. There is no separate publish-subscribe service.
- Only the account owner can change nodes and items.
- Not supported: affiliations, the `authorize` access model, subscription IDs, options and lists, collections, and redirects from deleted nodes.
- A user can have 4 subscriptions to a node, and one more replaces the oldest. A node takes 256.
- Subscribing a bare address is accepted, but changes nothing.
- A reply holds up to 1,024 items and 128 KiB, or one larger item. Clients page to get the rest.
- An item can have at most 65,536 bytes of tags, attributes and escaped characters.
- While the notifications of 32 changes of an account wait, the next change gets `resource-constraint`.
- Changes of node settings are not announced.

### XEP-0077

- Works only in rooms. Users cannot create, change or cancel an account.
- Only the data form works, not the legacy fields.

### XEP-0115

- Lonewolf does not announce its own capabilities, and does not remove repeated ones from presence.
- A client whose server leaves out repeated capabilities loses its notifications.
- An answer for a hash other than SHA-1 counts only for the client that gave it.
- Lonewolf refuses answers with more than 32 identities, 512 features or 16 forms, and is stricter than the XEP about ill-formed ones.
- It keeps 8 clients per contact, 1,024 for all contacts of an account, and 64 nodes per client.

### XEP-0153

- The hash is that of the avatar in personal eventing. Without `pep`, presence stays as the client sent it.
- Without an avatar, an available presence says so with an empty `<photo/>`, also in place of a hash that the client sent. An avatar at a URL counts as none.
- Contacts get the hash when both avatar nodes are `open` or `presence`. When only some contacts may read the avatar, presence says nothing of it, because some clients would remove the picture for those who may.
- A room, or another address that a presence is sent to, gets the hash only when both nodes are `open`. Otherwise the presence says that there is no avatar, also to a contact who may read it.
- After a change of the avatar or its access model, contacts and rooms keep the old hash until the client sends its next presence.
- The server does not read the picture for a presence. So the hash can name an avatar that the vCard does not show, such as one in another format or one that is too large.

### XEP-0160

- An account can store 100 messages (`offline.max_messages_per_account`).
- Clients cannot fetch messages on demand.
- Room invitations are stored, but room messages are not.

### XEP-0163

- `pep` needs `roster` and `disco`.
- An account can have 128 nodes, 1,024 items per node, 240,000 bytes per item and 4 MiB in all (`pep.max_nodes`, `pep.max_items`, `pep.max_item_bytes`, `pep.max_bytes`).
- Strangers can read open nodes, but get no notifications. Other nodes look to them like an account that does not exist.
- Notifications are best effort. A client that misses one catches up with the next change, or when it comes online again.
- A client can get the newest item twice.
- Without a subscription, a contact on another server gets notifications only when the user can see the contact's presence. A contact on another host of this server gets them only when that host enables `pep` too.

### XEP-0191

- An account can block 1,024 addresses, within 64 KiB.
- Blocked groupchat messages and messages with the `muc#user` element get no error, because a room could take it for a lost session and remove the user. This departs from a SHOULD of the XEP and from RFC 6121, sections 8.5.2.1.1 and 8.5.2.2.1.
- Blocking a user does not stop the invitations that the user sends through a room.
- Removing `blocking` from a host stops enforcing blocks. Stored blocks apply again when you add it back.

### XEP-0203

- Lonewolf removes incoming timestamps that claim to come from one of its own domains.

### XEP-0280

- Room messages are not copied, but room invitations are.
- A private message from a room occupant is not copied, but one that the user sends is.
- Errors are copied even when the original message was not, so `urn:xmpp:carbons:rules:0` is not advertised.

### XEP-0313

- Only user accounts have an archive, and only the user can read it. Rooms have none, and room messages are not in the user's archive.
- Users cannot choose what is archived, except with the hints of [XEP-0334](#xep-0334) on each message.
- `mam.retention_days` limits how long a message can be read, and `mam.max_archive_bytes` how much an archive holds. The oldest messages are removed first.
- A page has 50 messages unless the client asks for another number, and never more than 100. It ends earlier when its messages are large, so a client must not take a short page for the last one.
- Results carry no count and no position.
- A query stops after 50,000 messages or about 50 ms, so a page can end without a match before the archive does. Its `<first/>` and `<last/>` are then the last message examined, which XEP-0059 does not foresee, and the client can go on from there.
- A message that nests too deeply or takes too much memory is returned without its content, so that the client can go on with the next one. Only unusual messages reach these limits.
- A `queryid` can have 1,024 bytes, and the `ids` field 100 values.

### XEP-0334

- Offline storage ignores `no-store` and `no-permanent-store`, so these messages still wait for offline users.

### XEP-0359

- Only messages that are archived get an ID, and only for the local recipient. The sender's other clients find the sender's ID in the Carbons copy.
- Rooms give their messages no ID.
- A message that waits for an offline user from before `mam` was enabled keeps the IDs that it arrived with.

### XEP-0398

- Presence carries the hash of the avatar within the limits of [XEP-0153](#xep-0153).
- Only someone who may read both avatar nodes sees the photo. For anyone else, the vCard looks like one of a user without an avatar.
- An avatar node that a saved photo creates is open. If the other avatar node exists, the new one takes its access model.
- A photo must be a PNG, JPEG, GIF or WebP picture that fits in an item, or the whole vCard is refused. With several photos, the first one with data counts.
- The type of a published picture comes from its content, because clients send wrong ones. XEP-0398, section 3.2, asks for the type that the vCard gives.
- When an avatar lists several pictures, the vCard shows a stored one that is marked as PNG, or else the first stored one. Pictures at a URL do not count.
- These avatars are not shown: one in another format, one whose content does not match its hash, one with more than 4,096 bytes of metadata, and one that makes the vCard too large or too complex.
- Saving a vCard without a photo removes the avatar, also one that the vCard does not show. Only an avatar at a URL stays. A photo that is only a link counts as no photo.
- Photos that clients saved in vCards before are not shown. The [deployment guide](DEPLOYMENT.md#avatars) explains upgrades.

### XEP-0478

- Limits are announced to other servers, but not to clients.
- When a server announces no size, Lonewolf assumes 393,216 bytes.
- The idle timeout of another server does not make Lonewolf send keepalives.

## Multi-user chat

Rooms are off by default. Add `muc` to the extensions of a host to serve them at `conference.<host>`.

Rooms can be public, persistent, moderated, members-only, non-anonymous or password-protected. They support history, private messages, invitations, nickname registration, and several sessions under one nickname.

### How rooms work

- Anyone who can join a room can create one. It stays locked until its owner configures it, without a time limit.
- New rooms are temporary, open, unmoderated and semi-anonymous.
- New rooms are hidden from the room list until their owner makes them public.
- The configuration form offers the most occupants: one of 10, 20, 30, 50, 100, 200, 500 and 1,000 that does not exceed `muc.max_occupants_per_room`, or that setting itself.
- The form has no fields for owners, admins or public logging. Owners change owners and admins with `muc#admin` requests.
- A room always keeps an owner. A request that would leave none gets `conflict`.
- A persistent room stores its settings, subject, affiliations and reserved nicknames. History, remembered voice and pending invitations are lost in a restart.
- Deleting an account destroys the rooms that it owns alone.

### Nicknames

Rooms use the older address rules of [RFC 6122](https://www.rfc-editor.org/rfc/rfc6122.html#appendix-B), so that a nickname looks the same on every server. These rules can change a nickname, for example `ℌeath` to `Heath`, and the user then gets status 210.

These nicknames are refused with `jid-malformed`:

- Characters newer than Unicode 3.2, such as most emoji and some letters of Burmese and Malayalam.
- Right-to-left characters mixed with left-to-right ones, or a right-to-left nickname that ends in a digit or punctuation mark.
- Nicknames without a visible character.

### Differences from XEP-0045

- A room message from a user who is not in the room gets `not-acceptable`, as section 7.4 says. Section 17.2 says `forbidden`.
- Any moderator can kick or silence a participant or visitor of any affiliation, as Table 5 says. Section 8.4 is stricter.
- A `chat`, `headline` or plain `normal` message to a room gets `service-unavailable`.
- A form that hides real addresses from everyone is refused.
- A room's item list is always empty and ignores paging.
- A password for the alternate venue is accepted and passed on to nobody.
- History in a non-anonymous room does not show the real address of the sender.
- The approval form for a membership request has a field of Lonewolf's own, `{urn:lonewolf:muc}jid`, with the address of the user who asks.

### What does not work

- Users of external components cannot join.
- A room with a remote owner, or one that a remote user created, cannot be persistent.
- Rooms cannot show unavailable members or keep a public log.
- A membership request is lost when no owner or admin is in the room, and nobody tells the user about a denial.
- Rooms do not ping their occupants. One who vanishes stays listed until a delivery fails.
- An occupant that reads too slowly can miss messages and presence.
- Room passwords are kept in clear text, and invitations include them.

### Remote users

The host must federate and have a certificate for the conference domain. With certificate files, the host's own certificate must name that domain too. With automatic certificates, Lonewolf requests a separate one, so the domain needs its own DNS records.

When the connection to another server breaks, its users stay in the room until the room sends to them again. They are then removed with status 333 and can join again.

### Room limits

| What | Limit |
| --- | --- |
| Rooms of the service | `muc.max_rooms` |
| Rooms that one account or remote domain creates | A sixteenth of `muc.max_rooms`, and at least one |
| Sessions in a room | `muc.max_occupants_per_room`, plus 4 for owners and admins |
| Message, private message or request | `muc.max_message_bytes` |
| History | `muc.max_history_messages`, within 64 KiB |
| Admins, members and bans | `muc.max_affiliations_per_room`, with 64 bytes of data for each |
| Owners | 16 |
| Room name, password or reserved nickname | 256 bytes |
| Description | 1,024 bytes |
| Subject | 2 KiB |
| Extra data in presence | 2 KiB |
| Changes in one role or affiliation request | 64 |
| Invitees in one invitation request | 16 |
| Invitations, for each room and each sender | 32, and one more every 30 seconds |
| Voice requests from one visit | One every 60 seconds |
| Membership requests | One per user every 60 seconds, from 8 users per room |
| Subject changes and nickname registrations in a persistent room | One per user every 10 seconds, both together |
| Requests that wait for an answer | 64 per room and 16 per requester, for 30 seconds |

## Operator commands

`lonewolfctl` manages rooms and personal eventing nodes. The two commands that remove data ask for confirmation, unless you pass `--yes`.

| Command | What it does |
| --- | --- |
| `lonewolfctl room list <domain>` | Lists the rooms of a conference domain. A `stored` room is in storage only, and an `undecodable` one cannot be read. |
| `lonewolfctl room destroy <room>` | Destroys a room and tells its occupants. It also removes stored rooms that cannot be read. |
| `lonewolfctl node list <account>` | Lists the nodes of an account, but not their items. |
| `lonewolfctl node delete <account> <node>` | Deletes a node and tells its subscribers. A client that publishes to it again creates it again. |

Tests: [rooms](../e2e/protocol/muc/), [command line](../e2e/server/cli.rs).

## Federation

Federation is on for every host with a certificate and a public DNS name, but never for `localhost`. Set `s2s.enabled = false` to turn it off, or `hosts.<domain>.federation = false` for one host.

- Other servers sign in with SASL EXTERNAL, over STARTTLS or direct TLS. Their certificate must be trusted, name their domain and allow `serverAuth`.
- Lonewolf trusts the bundled public root certificates. Set `s2s.tls.trust_anchors_path` to use your own.
- Not supported: Dialback, stream management between servers, DANE and POSH.

Tests: [s2s](../e2e/protocol/core/s2s/).

### Certificate revocation

| | Downloaded CRLs (default) | Your own CRL file |
| --- | --- | --- |
| Setting | `s2s.tls.fetch_crls` | `s2s.tls.crls_path`, with your own trust anchors |
| Revoked certificate | Refused | Refused |
| Unknown status | Accepted | Refused |
| Outdated CRL | Can only prove a revocation | Blocks federation |
| Open connections | Checked every hour and with each new CRL | Checked every hour, and closed at the earliest `nextUpdate` |

Lonewolf does not start when it cannot read your CRL file. OCSP, delta CRLs, indirect CRLs, and CRLs over HTTPS or LDAP are not supported.

### Hosted services and delivery

- A component domain federates only when the certificate of a federating host covers it. Automatic certificates do not.
- A contact on another server needs a full address, such as `user@example.com`.
- Lonewolf does not send a stanza again after a connection breaks.

### Refused stanzas

One bad stanza from another server or a component is refused, and the stream stays open.

| Problem | Answer |
| --- | --- |
| Over 16,384 elements, 128 levels, 256 attributes per element, or 64 namespace declarations (72 from a component) | `policy-violation` |
| Content that is not valid | `bad-request` |
| A component sends to an address that is not valid | `jid-malformed` |
| A component sends from an address that is not valid | None |

- Refused presence gets no answer, unless it was sent to a service of Lonewolf itself, such as a room. A remote room could take the error for a lost occupant. This departs from a SHOULD of RFC 6120, section 8.3.1.
- The stream closes when the XML is malformed, when a stanza is over the announced size, and when the sender is missing or at a domain that the stream does not speak for. Between servers, it also closes when an address is not valid.

## External components

A component is a separate program that serves its own domain through Lonewolf. Add a `components.domains."<domain>"` table with a shared secret, and let the component connect to `127.0.0.1:5347`.

- A component can send from any address at its domain, so connect only software that you trust.
- Several instances can share a domain with `max_connections`. They must share state, because an answer can reach any of them.
- `balancing` chooses the instance for each stanza. Use `bare_source` when the component tracks roster subscriptions.
- When an instance disconnects, its queued stanzas move to the others. If none can take them, the sender gets an error. Stanzas that were already sent are lost.
- Lonewolf sends no presence when a component disconnects.
- Not supported: connections from Lonewolf to a component, SASL, STARTTLS, privileged entities and namespace delegation.

Tests: [component](../e2e/protocol/core/component/), [roster](../e2e/protocol/roster/component.rs), [federation](../e2e/protocol/core/s2s/components.rs).

## Core protocols

| Specification | What Lonewolf supports | Tests |
| --- | --- | --- |
| [RFC 6120 (2011-03)][r6120] | Streams, login, resource binding and stanzas ([limits](#rfc-6120)) | [core](../e2e/protocol/core/) |
| [RFC 6121 (2011-03)][r6121] | Messages, contact lists, subscriptions and presence ([limits](#rfc-6121)) | [roster](../e2e/protocol/roster/) |
| [RFC 7622 (2015-09)][r7622] | Addresses, with the characters of Unicode 17.0 ([limits](#rfc-7622)) | [addresses](../e2e/protocol/core/addresses.rs) |
| [RFC 2782 (2000-02)][r2782] | SRV records for STARTTLS and direct TLS, in one priority order. The domain's own addresses are used only when there are no records | [discovery](../e2e/protocol/core/s2s/direct_tls/discovery.rs) |
| [RFC 5280 §4.2.1.12, §4.2.1.13 and §6.3 (2008-05)][r5280], [RFC 9525 (2023-11)][r9525] | Certificate names, purpose, expiry and [revocation](#certificate-revocation), without Common Name fallback | [revocation](../e2e/protocol/core/s2s/revocation_fetch.rs) |
| [RFC 7590 (2015-06)][r7590], [RFC 9325 (2022-11)][r9325] | [TLS 1.2][r5246] or [TLS 1.3][r8446] is required, without renegotiation | [s2s](../e2e/protocol/core/s2s/mod.rs) |
| [RFC 4422 (2006-06)][r4422] | SASL, with SCRAM and EXTERNAL | [authentication](../e2e/protocol/core/authentication/mod.rs) |
| [RFC 5802 (2010-07)][r5802], [RFC 7677 (2015-11)][r7677] | SCRAM-SHA-1 and SCRAM-SHA-256, with or without PLUS | [scram](../crates/lonewolf-auth/src/scram/tests/mod.rs) |
| [draft-melnikov-scram-sha-512-05 (2024-12-02)][scram512] | Opt-in SCRAM-SHA-512, with or without PLUS. The draft has expired and is not a standard | [sha512](../e2e/protocol/core/authentication/sha512.rs) |
| [RFC 4013 (2005-02)][r4013] | SASLprep. SCRAM login fails for names and passwords with characters newer than Unicode 3.2 | [scram](../crates/lonewolf-auth/src/scram/tests/mod.rs) |
| [RFC 5929 (2010-07)][r5929], [RFC 9266 (2022-07)][r9266] | `tls-server-end-point` and `tls-exporter`, but not `tls-unique`. On TLS 1.2, `tls-exporter` needs Extended Master Secret | [authentication](../e2e/protocol/core/authentication/mod.rs) |

### RFC 6120

- A client that sends a stanza with more than 16,320 elements has its stream closed with `policy-violation`.
- Stanza content must not use a prefix for `jabber:client`, `jabber:server` or `jabber:component:accept`, except inside payloads such as forwarded messages.
- [Refused stanzas](#refused-stanzas) lists the limits for other servers and components.

### RFC 6121

- A contact name or group name can have 1,023 bytes.
- Available presence can have 128 elements and take 64 KiB of memory. Larger presence gets `not-acceptable`.
- A request to a user's session is delivered only from the user's own account, from a contact who shares presence with the user, or from an address that the session sent presence to.
- A request for another account's contact list gets `forbidden`, also when that account does not exist. Section 8.5.1 asks for `service-unavailable`, but that would show which accounts exist.

### RFC 7622

- Emoji are valid only in resources, and not as sequences with a joiner or a variation selector.
- IPv6 zone identifiers are not supported.

[x0004]: https://xmpp.org/extensions/attic/xep-0004-2.13.2.html
[x0030]: https://xmpp.org/extensions/attic/xep-0030-2.5.0.html
[x0033]: https://xmpp.org/extensions/xep-0033.html
[x0045]: https://xmpp.org/extensions/attic/xep-0045-1.35.6.html
[x0048]: https://xmpp.org/extensions/attic/xep-0048-1.2.html
[x0049]: https://xmpp.org/extensions/xep-0049.html
[x0054]: https://xmpp.org/extensions/attic/xep-0054-1.3.0.html
[x0059]: https://xmpp.org/extensions/xep-0059.html
[x0060]: https://xmpp.org/extensions/attic/xep-0060-1.30.0.html
[x0077]: https://xmpp.org/extensions/xep-0077.html
[x0084]: https://xmpp.org/extensions/attic/xep-0084-1.1.5.html
[x0092]: https://xmpp.org/extensions/xep-0092.html
[x0114]: https://xmpp.org/extensions/xep-0114.html
[x0115]: https://xmpp.org/extensions/attic/xep-0115-1.6.0.html
[x0128]: https://xmpp.org/extensions/attic/xep-0128-1.0.1.html
[x0153]: https://xmpp.org/extensions/attic/xep-0153-1.1.1.html
[x0160]: https://xmpp.org/extensions/xep-0160.html
[x0163]: https://xmpp.org/extensions/attic/xep-0163-1.2.2.html
[x0178]: https://xmpp.org/extensions/attic/xep-0178-1.2.html
[x0191]: https://xmpp.org/extensions/xep-0191.html
[x0199]: https://xmpp.org/extensions/attic/xep-0199-2.0.1.html
[x0203]: https://xmpp.org/extensions/xep-0203.html
[x0223]: https://xmpp.org/extensions/attic/xep-0223-1.1.1.html
[x0249]: https://xmpp.org/extensions/xep-0249.html
[x0280]: https://xmpp.org/extensions/attic/xep-0280-1.0.1.html
[x0288]: https://xmpp.org/extensions/xep-0288.html
[x0297]: https://xmpp.org/extensions/xep-0297.html
[x0313]: https://xmpp.org/extensions/attic/xep-0313-1.1.3.html
[x0334]: https://xmpp.org/extensions/attic/xep-0334-1.0.0.html
[x0359]: https://xmpp.org/extensions/attic/xep-0359-0.7.0.html
[x0368]: https://xmpp.org/extensions/xep-0368.html
[x0398]: https://xmpp.org/extensions/xep-0398.html
[x0402]: https://xmpp.org/extensions/attic/xep-0402-1.2.0.html
[x0410]: https://xmpp.org/extensions/attic/xep-0410-1.1.0.html
[x0440]: https://xmpp.org/extensions/attic/xep-0440-1.0.0.html
[x0478]: https://xmpp.org/extensions/xep-0478.html
[r2782]: https://www.rfc-editor.org/rfc/rfc2782.html
[r4013]: https://www.rfc-editor.org/rfc/rfc4013.html
[r4422]: https://www.rfc-editor.org/rfc/rfc4422.html
[r5246]: https://www.rfc-editor.org/rfc/rfc5246.html
[r5280]: https://www.rfc-editor.org/rfc/rfc5280.html
[r5802]: https://www.rfc-editor.org/rfc/rfc5802.html
[r5929]: https://www.rfc-editor.org/rfc/rfc5929.html
[r6120]: https://www.rfc-editor.org/rfc/rfc6120.html
[r6121]: https://www.rfc-editor.org/rfc/rfc6121.html
[r7590]: https://www.rfc-editor.org/rfc/rfc7590.html
[r7622]: https://www.rfc-editor.org/rfc/rfc7622.html
[r7677]: https://www.rfc-editor.org/rfc/rfc7677.html
[r8446]: https://www.rfc-editor.org/rfc/rfc8446.html
[r9266]: https://www.rfc-editor.org/rfc/rfc9266.html
[r9325]: https://www.rfc-editor.org/rfc/rfc9325.html
[r9525]: https://www.rfc-editor.org/rfc/rfc9525.html
[scram512]: https://datatracker.ietf.org/doc/html/draft-melnikov-scram-sha-512-05
