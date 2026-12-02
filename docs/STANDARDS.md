# XMPP support

This page lists the XMPP standards that Lonewolf supports, including XMPP extensions and external components. For each one, it explains what you can do with it, how to configure it when needed, and where support stops.

Out of the box, Lonewolf enables `roster`, `offline`, `disco`, `ping`, `vcard`, `carbons`, `version`, `private` and `blocking`. To choose a different set, set `hosts.<domain>.extensions`. The [configuration reference](../examples/lonewolf.toml) describes every setting.

If you maintain a software directory, [`lonewolf.doap`](../lonewolf.doap) has the same summary in the [XEP-0453](https://xmpp.org/extensions/xep-0453.html) format.

## XMPP extensions

| Specification and reviewed version | What you get | How to enable it | Example tests |
| --- | --- | --- | --- |
| [XEP-0030: Service Discovery, 2.5.0 (2024-04-30)](https://xmpp.org/extensions/attic/xep-0030-2.5.0.html) | Clients and other servers can ask what the server supports and which accounts and services it hosts. A user's resources are listed only to people allowed to see that user's presence. Configured component domains appear under their closest configured DNS parent host, when one exists and `discoverable` is enabled. | `disco`. Configure component domains through `components.domains`. | [Discovery queries](../e2e/protocol/disco/mod.rs#L14); [Component discovery](../e2e/protocol/disco/component.rs#L7) |
| [XEP-0045: Multi-User Chat, 1.35.6 (2026-11-12)](https://xmpp.org/extensions/attic/xep-0045-1.35.6.html) | Only service discovery is available. Clients and other servers can find the conference service in the host's discovery items and ask it for its identity and features. The service lists no rooms, and every request to a room gets an item-not-found error. Other servers reach the service only when the host that enables `muc` has federation on and its own certificate also names the conference domain. A certificate of another host does not count. | `muc`, which is off by default. The conference domain defaults to `conference.` followed by the host name. Use `muc.domain` to change it, and `muc.max_rooms` and `muc.max_occupants_per_room` to change the limits of 1,024 rooms and 256 occupants per room. | [Host discovery](../e2e/protocol/muc/mod.rs#L110); [Service identity and features](../e2e/protocol/muc/mod.rs#L133); [Discovering from a remote server](../e2e/protocol/muc/s2s.rs#L12); [Non-federating owner](../e2e/protocol/muc/s2s.rs#L51) |
| [XEP-0049: Private XML Storage, 1.2 (2004-03-01)](https://xmpp.org/extensions/xep-0049.html) | Clients can keep their own settings and legacy bookmarks on the server and read them back from any device. Only the account owner can read or change this data; requests from other users and other servers are refused. Lonewolf does not check what the stored XML means, but it refuses reserved namespaces, such as ones that start with `jabber:`. | `private`. Use `private.max_items` and `private.max_bytes` to change the per-account limits of 50 elements and 2 MiB. | [Storing and reading private data](../e2e/protocol/private/mod.rs#L64); [Refusing a remote server](../e2e/protocol/private/s2s.rs#L10) |
| [XEP-0054: vcard-temp, 1.3.0 (2024-06-27)](https://xmpp.org/extensions/attic/xep-0054-1.3.0.html) | Any signed-in user, including users on other servers, can read a public vCard, even when its owner is offline. Only the owner can change it. Lonewolf does not check what the card contains. vCard4 and avatars are not supported. | `vcard`. Use `vcard.max_bytes` to change the 256 KiB size limit. | [Reading a remote vCard](../e2e/protocol/vcard/s2s.rs#L10) |
| [XEP-0092: Software Version, 1.1 (2007-02-15)](https://xmpp.org/extensions/xep-0092.html) | Clients and other servers can ask a domain which server software and release it runs. Lonewolf does not reveal the operating system unless you allow it. A request sent to an account gets an error, and a request sent to a connected client reaches that client. | `version`. Set `version.show_os = true` to include the operating system. | [Querying the server](../e2e/protocol/version/mod.rs#L18); [Querying a remote server](../e2e/protocol/version/s2s.rs#L8) |
| [XEP-0114: Jabber Component Protocol, 1.6 (2012-01-25)](https://xmpp.org/extensions/xep-0114.html) | External components, such as gateways and group-chat services, connect to Lonewolf and serve their own domain. [External components](#external-components) explains how routing, scaling and contacts work, and where support stops. | Configure `components.domains` with `secret_file` or `secret`. See [External components](#external-components) for the other settings. | [Component negotiation](../e2e/protocol/core/component/negotiation.rs#L35); [Component routing](../e2e/protocol/core/component/routing.rs#L39); [Connection loss](../e2e/protocol/core/component/loss.rs#L272); [Direct TLS](../e2e/protocol/core/component/direct_tls.rs#L93); [Federation](../e2e/protocol/core/s2s/components.rs#L212); [Queued remote recovery](../e2e/protocol/core/s2s/components.rs#L372); [Component roster subscriptions](../e2e/protocol/roster/component.rs#L206); [Component probe replies](../e2e/protocol/roster/component.rs#L763); [Inbound component presence](../e2e/protocol/roster/component.rs#L816); [Component restart recovery](../e2e/protocol/roster/component.rs#L816); [Gateway roster workflow](../e2e/protocol/roster/component.rs#L875); [Roster presence after unsubscribe](../e2e/protocol/roster/component.rs#L1024); [Pending component approval](../e2e/protocol/roster/component.rs#L1053); [Unavailable and full-JID component presence](../e2e/protocol/roster/component.rs#L1072); [Unlisted component presence](../e2e/protocol/roster/component.rs#L1093); [Component presence on hosts without a roster](../e2e/protocol/roster/component.rs#L1106) |
| [XEP-0160: Best Practices for Handling Offline Messages, 1.0.1 (2016-10-07)](https://xmpp.org/extensions/xep-0160.html) | Normal and chat messages sent to an offline user are kept until they come back. They are delivered once the user is available with a session priority of zero or higher. Clients cannot fetch them on demand. | `offline`. Use `max_messages_per_account` to change the limit of 100 messages. | [Receiving stored messages](../e2e/protocol/offline/mod.rs#L339) |
| [XEP-0178: Best Practices for Use of SASL EXTERNAL with Certificates, 1.2 (2020-08-19)](https://xmpp.org/extensions/attic/xep-0178-1.2.html) | Clients can sign in with a certificate that names an existing account. Other servers sign in with a certificate for their domain, as described in [Federation](#federation). | `tls.client_auth` for clients. `s2s.tls.trust_anchors_path`, `s2s.tls.fetch_crls` and `s2s.tls.crls_path` for servers. | [Client login](../e2e/protocol/core/authentication/mod.rs#L1289); [Server login](../e2e/protocol/core/s2s/negotiation.rs#L206) |
| [XEP-0191: Blocking Command, 1.3 (2015-03-12)](https://xmpp.org/extensions/xep-0191.html) | Accounts can list, add and remove persistent blocks. Lonewolf enforces them across client, federation and component traffic, including offline replay and Carbons. A block hides presence without changing roster subscriptions. Each account can store up to 1,024 distinct JIDs and 64 KiB of serialized blocklist item XML. A command that would exceed either limit fails without changing the list. | `blocking`. With `disco`, the host advertises `urn:xmpp:blocking` in server discovery. Removing `blocking` disables commands and enforcement for the host. Adding it again restores enforcement of stored blocks. | [Host discovery](../e2e/protocol/blocking/discovery.rs#L37), [Re-enabling a host](../e2e/protocol/blocking/discovery.rs#L88), [Commands and pushes](../e2e/protocol/blocking/mod.rs#L77), [Quota](../e2e/protocol/blocking/mutations.rs#L255), [Local delivery](../e2e/protocol/blocking/policy.rs#L26), [Offline replay](../e2e/protocol/blocking/offline.rs#L41), [Federation](../e2e/protocol/blocking/s2s.rs#L43), [Components](../e2e/protocol/blocking/component.rs#L11) |
| [XEP-0199: XMPP Ping, 2.0.1 (2019-03-26)](https://xmpp.org/extensions/attic/xep-0199-2.0.1.html) | Lonewolf answers pings from clients and other servers. A ping to an account gets an answer only if the sender may see that user's presence. Lonewolf never sends pings on its own. | `ping`. | [Pinging a remote account](../e2e/protocol/ping/s2s.rs#L10) |
| [XEP-0203: Delayed Delivery, 2.0 (2009-09-15)](https://xmpp.org/extensions/xep-0203.html) | Offline messages and saved presence replies carry the time they were originally sent. Lonewolf removes timestamps that claim to come from one of its own domains when clients, other servers or components send them, so a sender cannot pass off its own timestamp as the server's. A component can still add timestamps from its own domain. | `offline` for stored messages. Presence timestamps and the removal of forged timestamps are always on. | [Offline timestamps](../e2e/protocol/offline/mod.rs#L923); [Forged client timestamps](../e2e/protocol/core/routing.rs#L1579); [Forged federated timestamps](../e2e/protocol/core/s2s/messages.rs#L249); [Forged component timestamps](../e2e/protocol/core/component/routing.rs#L74) |
| [XEP-0280: Message Carbons, 1.0.1 (2021-12-26)](https://xmpp.org/extensions/attic/xep-0280-1.0.1.html) | Every connected client of a user sees the same conversation, because Lonewolf copies each sent and received message to the others. This includes messages from other servers. Each client turns Carbons on for itself. Private group-chat messages get no special treatment. An error sent by another user or server reaches the other clients even when the message it answers was not copied. For this reason, Lonewolf does not advertise the strict `urn:xmpp:carbons:rules:0` copying rules. | `carbons`. Each client opts in per session. | [Copies across servers](../e2e/protocol/carbons/s2s.rs#L8) |
| [XEP-0288: Bidirectional Server-to-Server Connections, 1.0.1 (2016-10-17)](https://xmpp.org/extensions/xep-0288.html) | Two servers can share one connection for traffic in both directions, no matter which side opened it. Lonewolf offers this to servers that connect to it and asks for it on connections it opens. Requests can include stream limits. A shared connection only carries traffic between the two signed-in domains. Server Dialback and extra domains on a shared connection are not supported. | `s2s.bidirectional`, on by default. | [Sending over a peer's connection](../e2e/protocol/core/s2s/bidi.rs#L28); [Receiving over an outbound connection](../e2e/protocol/core/s2s/bidi.rs#L263) |
| [XEP-0297: Stanza Forwarding, 1.0 (2013-10-02)](https://xmpp.org/extensions/xep-0297.html) | Carbons copies wrap the original message in the standard forwarding format. Lonewolf has no separate forwarding or archive service. | Comes with `carbons`. | [Forwarded copies](../crates/lonewolf-extension/src/carbons/tests/copy.rs#L173) |
| [XEP-0368: SRV records for XMPP over TLS, 1.1.0 (2019-08-20)](https://xmpp.org/extensions/xep-0368.html) | Outbound federation discovers STARTTLS and direct TLS together through SRV priorities and weights, or uses explicit routes. Direct TLS keeps domain certificate checks and offers `xmpp-server` ALPN; peers can omit ALPN. Clients and servers can connect to dedicated direct-TLS listeners. Client SNI selects a configured host; server SNI selects a federating host or registered service with a covering certificate. The listener selects role-specific ALPN and allows its omission. | Set `tls_mode = "direct"` on a `c2s.listeners` or `s2s.listeners` table. Outbound federation uses the remote domain's `_xmpps-server._tcp` SRV records or an `s2s.routes` endpoint table. | [Client login](../e2e/protocol/core/direct_tls/mod.rs#L17); [Federation discovery](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L33); [Inbound federation](../e2e/protocol/core/s2s/direct_tls/mod.rs#L299); [Certificate renewal](../e2e/server/acme/direct_tls.rs#L25); [Deadlines](../e2e/server/s2s_direct_tls.rs#L225); [Shutdown](../e2e/server/s2s_direct_tls.rs#L316) |
| [XEP-0440: SASL Channel-Binding Type Capability, 1.0.0 (2025-12-08)](https://xmpp.org/extensions/attic/xep-0440-1.0.0.html) | Tells clients which TLS channel-binding methods they can use with SCRAM-PLUS. SASL2 is not supported. | Always on. Advertised whenever a PLUS mechanism is enabled. | [Login features](../e2e/protocol/core/stream.rs#L27) |
| [XEP-0478: Stream Limits Advertisement, 0.2.0](https://xmpp.org/extensions/xep-0478.html) | When talking to other servers, Lonewolf announces its maximum stanza size and idle timeout, both in stream features and in bidirectional requests. On each connection it respects the size limit the peer announces, and answers an oversized stanza with a `policy-violation` error where the protocol allows. A peer's idle timeout does not make Lonewolf send keepalives. Limits are not announced to clients. | `limits.s2s.max_stanza_bytes` and `limits.s2s.idle_timeout_secs`. | [Peer size limits](../e2e/protocol/core/s2s/limits.rs#L10) |

## Federation

Federation lets your users talk to users on other XMPP servers. It turns on by default for any host that has a certificate and a public DNS name. The default `localhost` host never federates. While federation is off, Lonewolf does not open a server-to-server listener.

To turn federation off everywhere, set `s2s.enabled = false`. To keep a single host local, set `hosts.<domain>.federation = false`.

### How other servers sign in

Other servers must use STARTTLS or a dedicated direct-TLS listener and then sign in with SASL EXTERNAL, using a trusted certificate for their XMPP domain. The certificate must explicitly allow server authentication (`serverAuth`), as proposed for XEP-0178 1.3.

Lonewolf trusts the bundled public root certificates by default. To use your own roots instead, point `s2s.tls.trust_anchors_path` at a certificate bundle.

### Revocation checks with downloaded CRLs

By default, Lonewolf downloads certificate revocation lists (CRLs) over HTTP from the addresses listed in the peer's certificates. It keeps them in memory. When a peer connects, Lonewolf checks every certificate in its chain, except the trusted root, against these lists.

- If a certificate is revoked, the peer is rejected.
- An outdated cached CRL can still prove that a certificate is revoked, unless the entry is a `certificateHold`. It never proves that a certificate is good.
- If Lonewolf cannot tell whether a certificate is revoked, it accepts the peer.

Open connections are checked again every hour, whenever a cached CRL is due for refresh, and whenever a pending download finishes. This applies to connections whose certificates list a usable CRL address. If a peer turns out to be revoked, Lonewolf closes the connection with `<reset/>`. If the recheck times out or the status is unknown, the connection stays open.

With the bundled public roots, CRLs are only downloaded from public unicast addresses. To stop downloading CRLs, set `s2s.tls.fetch_crls = false`.

### Revocation checks with a local CRL file

If you use your own trust anchors, you can provide CRLs yourself with `s2s.tls.crls_path`. That file then becomes the only source of revocation data, and the rules are stricter:

- The file must contain a matching, current CRL for every certificate Lonewolf checks. A peer is rejected if it is revoked or if its status is unknown.
- Lonewolf rereads the file on every check.
- Open connections are rechecked every hour and closed no later than the earliest `nextUpdate` time in the file.
- If the file cannot be read or is invalid, Lonewolf does not start. If the file is out of date, Lonewolf still starts and serves clients, but federation stays blocked.

Lonewolf does not support OCSP, delta CRLs, indirect CRLs, or CRLs served over HTTPS or LDAP.

### Connections

Servers that support bidirectional streams (XEP-0288) share a single connection for both directions. To use one connection per direction instead, set `s2s.bidirectional = false`.

Outbound federation combines `_xmpp-server._tcp` and `_xmpps-server._tcp` SRV records in one priority and weight order. Explicit routes can also select direct TLS. Incoming federation uses STARTTLS or an explicit direct-TLS listener. Dialback, server-to-server stream management, DANE and POSH are not supported.

### Hosted services and delivery

Registered hosted services, including component domains, can federate when a federating host's current certificate covers the service domain. Managed certificates cover only their own host, not separate service domains. A service enabled by an extension, such as the conference service, uses only the certificate of the host that enables it, and that host must federate. Components keep the rule above.

To add a contact on another server, use a full account address such as `user@example.com`. A bare domain does not work.

If a delivery fails, the sender may get an error back. Lonewolf does not resend a transmission that had already started when a connection broke. Messages still waiting to be sent are dropped at shutdown.

## External components

An external component is a separate program, such as a gateway or a group-chat service, that serves its own domain through Lonewolf. The component connects to Lonewolf, proves that it knows the domain's shared secret, and then receives every stanza sent to its domain.

### Setting up a component

Add a `components.domains."<domain>"` table with the domain's shared secret in `secret_file` or `secret`. Components connect to `127.0.0.1:5347` by default. If a component starts TLS before sending any XML, set `tls_mode = "direct"` on its listener. Each connection serves exactly one domain.

A component appears in the service discovery of its closest configured parent host, so `muc.example.com` is listed under `example.com`. To leave it out, set `discoverable = false`.

Lonewolf only accepts connections from components. It does not support the connect method, SASL, STARTTLS, privileged entities or namespace delegation.

### What a component can send

A connected component can send stanzas from any address at its domain. They can go to local users, to the server, to other hosted services and to other XMPP servers. Only connect component software you trust.

A component domain can talk to other servers only when the certificate of a federating host covers it, as described in [Hosted services and delivery](#hosted-services-and-delivery).

### Running several instances

To spread a busy component over several processes, raise `max_connections`. Up to that many instances can connect at once, and Lonewolf divides the domain's traffic between them. The instances must share state, because the answer to a request sent by one instance can reach any of them.

The `balancing` setting decides which connection receives each stanza. By default, all stanzas from one sender use the same connection, so they arrive in order. If the component tracks roster subscriptions, use `balancing = "bare_source"` so that every resource of an account reaches the same instance.

### When a connection drops

When an instance disconnects, Lonewolf moves its queued stanzas to the remaining connections, as long as their queues have room. If no connection is left or the chosen queue is full:

- The sender of an IQ request or a message that is not an error gets an error back.
- A user whose subscription request or answer cannot be delivered gets a presence error.

Stanzas that Lonewolf had already sent over the broken connection are not resent. Lonewolf also sends no presence when a component disconnects.

### Contacts at component domains

Users can add addresses at a component domain to their contact list, and these contacts follow the same subscription and presence rules as any other contact. On hosts with `roster`, subscriptions update the user's roster, and the user's presence updates and probes reach these contacts.

If a user's roster lists a component contact without a subscription to its presence, Lonewolf drops available presence that the contact sends to the user's bare address.

After a restart, a component learns the current presence of its contacts by probing them.

## Core protocols

These specifications cover connections, messaging, addresses and authentication. The descriptions below define what Lonewolf supports.

| Specification and publication date | What Lonewolf supports | Example tests |
| --- | --- | --- |
| [RFC 6120 (2011-03)](https://www.rfc-editor.org/rfc/rfc6120.html) | Client sign-in, resource binding, and delivery of messages, presence and IQ requests, with protocol errors where needed. Server-to-server connections follow the [Federation](#federation) rules above. | [Resource binding](../e2e/protocol/core/binding.rs#L10); [Two-server chat](../e2e/protocol/core/s2s/mod.rs#L32) |
| [RFC 2782 (2000-02)](https://www.rfc-editor.org/rfc/rfc2782.html) | Combines STARTTLS and direct-TLS SRV records by priority and weight. Falls back to the domain's addresses only when neither service advertises records. A sole `.` disables only its service; unusable advertised records do not trigger address fallback. | [Merged service priorities](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L65); [No fallback after advertisement](../e2e/protocol/core/s2s/direct_tls/discovery.rs#L242) |
| [RFC 5280 §4.2.1.12](https://www.rfc-editor.org/rfc/rfc5280.html#section-4.2.1.12), [§4.2.1.13](https://www.rfc-editor.org/rfc/rfc5280.html#section-4.2.1.13) and [§6.3 (2008-05)](https://www.rfc-editor.org/rfc/rfc5280.html#section-6.3) / [RFC 9525 (2023-11)](https://www.rfc-editor.org/rfc/rfc9525.html) | Checks that a trusted certificate names the peer's XMPP domain. Closes the connection when the verified certificate chain expires. Checks revocation with CRLs for client certificates, and for other servers as described in [Federation](#federation). Delta CRLs, indirect CRLs and Common Name fallback are not supported. | [Server identities](../crates/lonewolf-core/src/hosts/peer_identity/tests.rs#L145); [Certificate purpose](../crates/lonewolf-core/src/hosts/peer_identity/tests.rs#L241); [Revoked peers](../e2e/protocol/core/s2s/revocation_fetch.rs#L41) |
| [RFC 6121 (2011-03)](https://www.rfc-editor.org/rfc/rfc6121.html) | Chat, contact lists, subscriptions and presence updates, both locally and across servers. Includes pending requests, preapproval and roster versioning. Contact lists need `roster`. Contact names and group names allow up to 1023 bytes each. Contacts at component domains follow the same subscription and presence rules, with or without federation. | [Adding a remote contact](../e2e/protocol/roster/s2s.rs#L15); [Remote presence](../e2e/protocol/blocking/s2s.rs#L177); [Component requests and approval](../e2e/protocol/roster/component.rs#L228); [Initial component probes](../e2e/protocol/roster/component.rs#L655); [Component presence policy](../e2e/protocol/roster/component.rs#L672); [Component status broadcasts](../e2e/protocol/roster/component.rs#L700); [Component session-end presence](../e2e/protocol/roster/component.rs#L714); [Component presence revocation](../e2e/protocol/roster/component.rs#L733); [Component contact removal](../e2e/protocol/roster/component.rs#L937); [Requested contact removal](../e2e/protocol/roster/component.rs#L976); [Component account deletion](../e2e/protocol/roster/component.rs#L992); [Roster presence after unsubscribe](../e2e/protocol/roster/component.rs#L1024) |
| [RFC 7622 (2015-09)](https://www.rfc-editor.org/rfc/rfc7622.html) | Normalizes user and domain names, but keeps the case and spaces of resources. IPv6 zone identifiers are not supported. | [Address preparation](../crates/lonewolf-xmpp/src/jid/tests.rs#L62) |
| [RFC 4422 (2006-06)](https://www.rfc-editor.org/rfc/rfc4422.html) | SCRAM password sign-in and certificate sign-in with EXTERNAL. | [Certificate login](../e2e/protocol/core/authentication/mod.rs#L1289) |
| [RFC 5802 (2010-07)](https://www.rfc-editor.org/rfc/rfc5802.html) / [RFC 7677 (2015-11)](https://www.rfc-editor.org/rfc/rfc7677.html) | SCRAM-SHA-1 and SCRAM-SHA-256, with or without TLS channel binding (PLUS). | [SHA-1](../crates/lonewolf-auth/src/scram/tests/internal.rs#L12); [SHA-256](../crates/lonewolf-auth/src/scram/tests/mod.rs#L63) |
| [draft-melnikov-scram-sha-512-05 (2024-12-02)](https://datatracker.ietf.org/doc/html/draft-melnikov-scram-sha-512-05) | Opt-in SCRAM-SHA-512 and SCRAM-SHA-512-PLUS with 64-byte keys, proofs and signatures. Revision 05 is an expired individual Internet-Draft, not an RFC or an IANA-registered SASL mechanism. | [Independent known answer](../crates/lonewolf-auth/src/server/tests/sha512.rs); [Client workflows](../e2e/protocol/core/authentication/sha512.rs) |
| [RFC 4013 (2005-02)](https://www.rfc-editor.org/rfc/rfc4013.html) | Prepares SCRAM passwords with SASLprep, so different Unicode spellings of the same password all work. | [Password preparation](../crates/lonewolf-auth/src/scram/tests/mod.rs#L134) |
| [RFC 5929 (2010-07)](https://www.rfc-editor.org/rfc/rfc5929.html) / [RFC 9266 (2022-07)](https://www.rfc-editor.org/rfc/rfc9266.html) | Ties a SCRAM-PLUS sign-in to its TLS connection with `tls-server-end-point` or `tls-exporter`. On TLS 1.2, `tls-exporter` requires Extended Master Secret. `tls-unique` is not supported. | [Certificate binding](../e2e/protocol/core/authentication/mod.rs#L237); [TLS 1.2 exporter](../e2e/protocol/core/authentication/mod.rs#L78) |
| [RFC 7590 (2015-06)](https://www.rfc-editor.org/rfc/rfc7590.html) / [RFC 9325 (2022-11)](https://www.rfc-editor.org/rfc/rfc9325.html) | Requires STARTTLS or direct TLS, with [TLS 1.2](https://www.rfc-editor.org/rfc/rfc5246.html) or [TLS 1.3](https://www.rfc-editor.org/rfc/rfc8446.html). Older TLS versions and renegotiation are rejected. On server-to-server connections, Lonewolf closes the XML stream before closing TLS, and gives up on peers that do not respond in time. | [TLS and orderly closure](../e2e/protocol/core/s2s/mod.rs#L32) |
