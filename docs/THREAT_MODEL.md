# Threat model

This page describes who can attack a Lonewolf server, what they can reach, and which properties the code must keep. It is written for people and agents who review changes. `REVIEW.md` says how a review is run and how severe a finding is; this page says what to look for.

## What an attacker wants

- Credentials: stored SCRAM keys, component secrets, TLS and ACME private keys.
- Private data: messages, offline messages, presence, rosters, private XML storage, personal eventing nodes and items, blocklists, room passwords, and the real addresses of room occupants who should not see them.
- Identity: sending as another account, domain, or service.
- Availability: exhausting memory, file descriptors, CPU, workers, or another tenant's share of a limit.

## Who the attackers are

Each actor below can do everything in its own row and nothing more. A change that lets one of them do more than its row says is a finding.

| Actor | Reaches Lonewolf through | Is trusted to |
| --- | --- | --- |
| Anyone on the network | Client, server, and component listeners before authentication; the HTTP challenge listener on port 80 | Nothing |
| Network attacker on the path | Every TCP connection, including outbound ones | Nothing; TLS must defeat it |
| Local user with an account | An authenticated client stream | Act as that account only, within its quotas |
| Remote server | An s2s stream authenticated with a certificate for its domain | Speak for addresses at the domain it authenticated as, within the s2s limits |
| External component | A component stream authenticated with its domain's shared secret | Send from any address at its own domain |
| DNS servers and CRL distribution points | Lookups and downloads Lonewolf starts | Nothing; their answers are untrusted input |
| ACME certificate authority | HTTPS requests Lonewolf starts | Issue certificates; its responses are still parsed defensively |
| Operator | The configuration file, the admin socket, and the data directory | Everything |

Anyone who can open the admin socket is the operator: access to it relies only on file permissions. The configuration file is trusted. The data directory is trusted for integrity, but its contents came from peers (see [Storage](#storage)).

## Trust boundaries and the properties to keep

### Parsing

- XML from every stream is restricted XML: DTDs, comments, processing instructions, and entities other than the five predefined ones are refused.
- A limit applies before anything is buffered or allocated: the stanza size limit of the listener, the per-stanza memory budget, and the incoming byte and stanza rates. A new parser for peer data, such as a data form, an HTTP request, a DNS answer, or a CRL, needs its own bounds before it allocates.
- The stream of another server or of a component is shared by many users. Once it has authenticated, a stanza over a limit on elements, depth, attributes, namespace declarations or memory is refused on its own and the stream stays open. So is a component's stanza with an address that is not valid. Lonewolf frees what it had read of the stanza, then checks and discards the rest in memory that does not grow, under the same size limit and rates. The checks of the stream's domains still run before the refusal. XML that is not well formed or is restricted, a stanza over the size limit, a missing address, and an address outside the stream's domains still close it. Between servers, an address that is not valid also closes it, as RFC 6120 requires.
- Peer input never reaches a panic, including through indexing, slicing, or arithmetic overflow.

### Identity and routing

- A client stream sends only as its bound full JID; Lonewolf stamps or checks `from`.
- An s2s stream carries only stanzas from the domain it authenticated as. A bidirectional stream (XEP-0288) carries only traffic between the authenticated domain pair.
- A component sends only from its own domain, and each component connection serves exactly one domain.
- A reply completes a request that the server sent only when it comes from the address that was asked and goes to the address that asked. The IDs of these requests are easy to guess, so an ID alone proves nothing.
- JIDs are compared in their normalized form (RFC 7622). Two strings that normalize to the same JID are the same entity for authorization, quotas, and limits. An address is refused when its normalized form is not itself a valid, normalized address.
- A hosted service federates only when a federating host's certificate covers its domain. A service that an extension provides can use an automatic certificate of its own instead, but only while the host that enables it federates.

### Authentication

- Clients authenticate only after TLS, with the SASL mechanisms the listener offers: SCRAM, with channel binding in the `-PLUS` variants, or EXTERNAL with a verified client certificate for an existing account.
- Remote servers authenticate only with SASL EXTERNAL and a trusted certificate for their domain that allows `serverAuth`. Dialback is not supported, and adding it would change this model.
- Components prove the shared secret of their domain.
- Retries and phase timeouts are bounded by the configured limits.
- A failed authentication does not reveal whether the account exists. An unknown account gets a decoy SCRAM challenge that stays the same across attempts, so its salt and iteration count look like a real account's.
- Credentials, channel binding data, and component secrets are compared in constant time.
- Nothing a peer sends is processed as a stanza before its stream has authenticated, and for clients, bound a resource.

### TLS

- Before TLS, a client or server stream requires STARTTLS and offers no SASL mechanism. A network attacker cannot strip it to reach SASL in plaintext.
- Peer certificates are checked for chain, name, validity, and, on s2s, the `serverAuth` key usage and revocation. No code path skips these checks.
- Direct TLS client and server listeners select the certificate from SNI and need it to name a host they serve. Only the component listener falls back to the default host's certificate without SNI.

### Authorization and privacy

- An account reads and changes only its own roster, private XML storage, personal eventing nodes and items, blocklist, offline messages, and vCard. Other people may read vCards, as described in the trade-offs below.
- A request to the personal eventing service of an account from a sender without a presence subscription to it gets the same answer as for an account that does not exist.
- A personal eventing notification goes only to the full address of an online client that asked for the node. That is a client of the account itself, or of a contact who has a presence subscription to the account and may read the node under its access model. The roster and the settings of the node are checked when the node changes and again right before each contact's messages, except for a deleted node, where only the subscription can be checked again. The blocklists of both sides apply. An account that is being deleted sends no more notifications.
- Presence follows subscriptions. Carbons and offline messages reach only the resources of the account they belong to.
- The blocklist is enforced on every path that delivers to or from the blocking account. A chat room's mediated invitation is a message from the room, as the trade-offs below describe.
- In chat rooms, only owners configure or destroy a room, a password-protected room checks the password, and occupants see real addresses only when the room allows it.
- An error reply reveals no more than the specification allows, for example to a sender whom the recipient has blocked.
- When an account is deleted, every store and every piece of in-memory state that holds its data forgets it.

### Resource exhaustion

- Every queue, map, cache, timer, and retry that a peer can grow has a limit. The limit is configurable or derived from one that is, as `max_rooms` derives the per-account share of rooms.
- One tenant cannot take another tenant's share: limits apply per connection, per IP address, per account, or per remote domain, as the existing limits in `examples/lonewolf.toml` do.
- Rate limits and admission checks run before the work they protect.
- A slow or stalled peer is closed by its timeout. It does not hold a worker or delay other connections.
- Cancellation, errors, timeouts, and shutdown release every slot, counter, and quota a connection holds. A leaked slot slowly denies service, and a doubly released one lets a peer exceed its limit.

### Storage

- Stored data was written from peer input. Code that reads it does not assume it fits the current limits, because operators can lower a limit without removing stored data. A stored contact whose address cannot be read is skipped and logged, so that one entry does not block a user's roster, subscription requests, or blocklist.
- Initialization does not rewrite or delete existing account records.
- Files that hold secrets or certificate state stay private to the user running Lonewolf.

### Outbound requests

- CRL addresses come from peer certificates. With the bundled public roots, Lonewolf downloads CRLs only from public unicast addresses. A new outbound request built from peer data needs the same kind of restriction.
- A request for a client's capabilities goes only to the full address that its presence came from. A client on another server or a component is asked in the name of the account, and the account's blocklist applies. The account must share its presence with that contact when the client is first seen. A client that is already tracked is still asked about each new hash after the subscription ends, until it goes offline. The answer is used for other clients only when it matches the announced hash and has one possible reading.
- DNS answers choose where Lonewolf connects, but certificate checks against the domain name still decide whom it trusts.

### Logs and metrics

- Logs follow section 8 of `AGENTS.md`: no payloads, credentials, IP addresses, stream IDs, or client stanza IDs.
- Metric labels take no JID, domain, IP address, or other value a peer controls.

## Trade-offs Lonewolf makes on purpose

These are documented behaviors, not findings. A change that widens one of them is a finding.

- Components can send from any address at their domain. Operators connect only components they trust.
- The component listener uses no TLS by default and binds to the loopback address.
- The admin API has no authentication of its own; socket permissions control access.
- The metrics endpoint has no authentication. It is off by default and binds to the loopback address.
- With downloaded CRLs, a peer whose revocation status is unknown is accepted. A local CRL file makes the check strict.
- Stored vCards are public to authenticated local users and to users of federated domains.
- A room counts against the share of `muc.max_rooms` of the account or remote domain that created it until the room ends, even after the creator stops owning it. A creator can lose a room only after granting owner status to someone else. Counting the room against a remaining owner instead would let one account fill another's share, since owner status needs no consent. When the creator's account is deleted, the room counts against the account, or the remote domain, of the first remaining owner, even beyond that share. Only the operator deletes accounts, through the admin API, so no user can move a room onto another's share this way.
- A mediated invitation comes from the room's address and names the inviter only inside it, as XEP-0045 defines it. So does the invitation that a members-only room sends to a user whom an owner or admin makes a member. Blocking the inviter does not stop the inviter's invitations; blocking the room or the conference domain does, and blocking the domain also removes the user from every room there.
- A blocked user can confirm the block by sending a groupchat message, or one with the `muc#user` element, that would get an error if there were no block. It gets no reply, so that a room on another server does not remove a user who blocks one of its occupants. With offline storage on, the error for an ordinary chat message already shows the block. Without it, that error looks the same as the one for a user who is offline, so the silence tells the sender more.
- A blocked user can also confirm the block with an IQ request that gets a different answer when there is no block: XEP-0191 requires an error for a blocked request and recommends `service-unavailable`, but without a block, an account answers a request for its service discovery items with a result and a request for its roster with `forbidden`.
- A refused presence from another server or a component gets an error only when it is sent to a service of the server itself, such as the conference service. Any other gets no reply, whatever the reason for the refusal, because a room on another server can take a presence error as a sign that the occupant is gone and remove them. The other side does not learn that its presence was dropped. Refused messages and IQ requests get an error.
- A room removes an occupant when a message or presence error from the occupant's own address says that the occupant cannot be reached, as XEP-0045 recommends. The server of a user who blocked another occupant can answer what that occupant sends with the same error, so the blocked occupant can get the user removed. Speaking or changing the subject does it when the server answers blocked groupchat messages with an error. Any presence, such as a nickname change, does it when the server answers blocked presence with an error, which XEP-0191 forbids. The removal follows right after what the blocked occupant sent, so it can also show that occupant that the user blocks them. Status 333 tells the user's client why it was removed, and the user can join again. Blocking on Lonewolf sends no such error.
- A room ignores such errors from an occupant for 60 seconds after it forwards a private message to the occupant, so that private messages cannot be used to remove a user. It does the same after a join that sends the occupant earlier messages or a stored subject, so that these do not remove the user again on every join. Presence, new messages and subject changes do not start the 60 seconds. The 60 seconds end with the visit, so a user who leaves and joins again while an error for a private message is on its way can still be removed by it, unless the new join sends earlier messages or a stored subject. The rule also keeps some vanished users listed. An occupant can keep one listed by writing to it at least once a minute, until a delivery to that user fails. A private message to a nickname that several sessions of one user share restarts the 60 seconds on every session that gets it, so one message a minute keeps every vanished session of that occupant listed, each holding a place in the room. A user who vanishes right after a join that sent earlier messages or a stored subject stays listed until an error arrives after the 60 seconds or a delivery fails.
- An invitation to a password-protected room carries the password, so whoever can make the room invite can learn it. That includes an admin who never entered a members-only room and whose own join is refused for lack of the password: making another account a member sends the password to that account.
- An occupant who may invite in a members-only room can learn a little about its lists. When the member list has one place left, whether a later invitation is refused shows whether an earlier invitee already held an affiliation. In a non-anonymous room, where occupants can read the member, admin and owner lists, an invitee who appears in none of them after an invitation is banned. Closing either would need entries that hold no affiliation.
- All users of one remote domain share one invitation budget across the rooms of a conference domain, so that throwaway accounts there do not multiply it. One of them can spend it for the others, and can tell from a refusal that another one did. Enough senders with a spent budget, 2,048 of one kind or 256 KiB of their addresses, fill the table, and a new sender of that kind cannot invite until one of them has a full budget again. Dropping a sender to make room would give its budget back. Accounts of this server and remote domains have separate tables, so other servers cannot keep local users from inviting.
- An owner, admin or member can learn whether a nickname is taken in a room by trying to register it, without entering the room and without its password. The answer does not tell whether the nickname is in use or reserved, or for whom. XEP-0045 requires the refusal for a reserved nickname. Refusing one that an occupant is using is Lonewolf's choice, so that nobody reserves a nickname from under its user.
- Any other user who is not banned, also one from another server, can learn the same way that a nickname is reserved, but not for whom. Refused attempts do not count toward the limits on requests for a membership. A nickname that is only in use is not refused to these users, so that the answer does not show who is in the room.
- The nicknames that admins and members register share the byte budget of the room's lists with its bans. Enough members with long nicknames can fill it, about 230 at the default limit, and a ban of a user who has no entry is then refused. An owner can release nicknames or remove members, and the operator can raise `muc.max_affiliations_per_room`.
- A persistent room takes subject changes and registrations of their own nickname from 64 users of this server and 64 users of other servers in 10 seconds who are neither owner nor admin. The addresses of each group share 8 KiB, with no share per account or domain within the group. About seven accounts with addresses of about 1,170 bytes fill the places of users of other servers, for example accounts of one remote domain, and about eight local accounts with long addresses fill those of local users. Members do it from outside the room by registering a new nickname every 10 seconds, and occupants with voice by changing the subject when the owner lets them. A registration tells no occupant, so owners and admins get no direct sign of whom to ban. In a members-only room where occupants may invite, one member can make such accounts members by inviting them. While the places of a group are taken, every other member and moderator of that group who is neither owner nor admin is refused such a change with `resource-constraint`. Because the groups are apart, users of other servers cannot keep local users from such changes. They still compete with each other, as in the invitation tables, so one remote domain can keep the users of every other remote domain out. Owners and admins have places of their own, so they still change the subject and their own nickname. They can also still change the lists and the settings, so banning the accounts or their domain, or no longer letting occupants change the subject or invite, stops it. A refusal for taken places tells the user that other users of the same group changed something there in the last 10 seconds: either 64 of them, or fewer whose addresses, together with the user's own, exceed 8 KiB. It thus hints at the total length of their addresses, but does not name them.
- A room takes requests for a membership from 8 users a minute, with no share per account or domain. The addresses of those users share 2,048 bytes, so two accounts with addresses of about 1,000 bytes also fill it. One remote domain, or a few accounts, can therefore keep other users' requests out, and each request puts a form in front of every owner and admin in the room. Banning the domain or the accounts stops it. The user who asks is not told when no owner or admin is in the room, so that the answer does not show who is there.
- A room owner chooses the past times that room history shows for the owner's own messages, in a stamp that names the room, so that an earlier chat can move into a room. Joiners cannot tell such a time from the time the room reflected a message. History names a sender only by nickname, so an owner who takes the nickname of an occupant who left can make a backdated message look like that occupant's. Nobody else can choose a time, and no message gets a time in the future.
- With personal eventing on, Lonewolf keeps in memory which clients of an account's contacts are available and which nodes each one wants. The limits are fixed. A contact holds up to 8 clients under one account, and one more replaces its own least recent one. The contacts of an account share 1,024 places, so 128 of them with 8 clients each can push out the clients of the others. The server keeps 262,144 clients of contacts and then takes no new ones, which needs at least 256 accounts whose contacts fill their places. A client wants at most 64 nodes, whose names take at most 4 KiB together. With names of its own and the longest addresses, it takes about 9 KB, so the contacts of one account can hold about 9 MiB, and a full server about 2.2 GiB. Ordinary clients share their list of names with all others of the same version.
- Up to 64 requests for capabilities wait for an answer at once, for up to 20 seconds each: 32 for clients of this server and 32 for clients of contacts, so neither group can take the places of the other. One account can hold 4 of each, so it takes at least 8 accounts to fill either half. For clients of contacts, one contact of an account can hold 2 and one remote domain 16. Several accounts together can still fill a half, and two remote domains can fill the half for contacts. A client that finds no room is not asked and gets no notifications until it sends presence with capabilities again.
- One change of a personal eventing node is sent to every client that wants the node: those of the account, those of its contacts on this server, and up to 1,024 of its contacts on other servers, each with a copy of the item. The client that makes the change does not wait for this. The notifications of one account are sent one after another, so they hold one task and at most the items of 33 changes in memory. While 32 changes wait, the next one is refused before it changes anything, so nothing is stored that nobody hears of.
- A client that comes online gets up to 64 items from the account and, when it is a client of this server, up to 64 from each of the account's contacts here. A contact that goes offline and online again and again makes the server read and send these items each time, up to the 4 MiB that an account stores by default. One client at a time is served for each account and 16 for the server, and accounts take turns, so one account cannot keep the others from being served. A client waits in line only once, however often it sends presence. Blocking or removing the contact stops it.
- A notification that finds the queue of its client, or of the link to its server, full is lost. It is not sent again, and nobody is told. The client gets the newest item when it comes online again.
- A notification names the full address of the client that made the change, as XEP-0163 recommends, also when that client is offline by now or never sent presence. Contacts who get the notification learn that resource name.
- Clients that announce the same hash wait for one answer and are asked one at a time. Their accounts take turns, however many clients each one has, and an account counts its own clients and those of its contacts together. A client moves once to a second line when its domain has already failed for this hash or when it finds no room, and the two lines are served alternately. A client that finds no room in the second line either is skipped like a new one. So the first client of an account in a line is asked after at most two failures for each account ahead of it, and one more, whatever the others do. One silent account delays the first client of another account by three requests at most in each line, which is one minute. After one client of a silent domain has failed, the others of that domain use only the turns of the second line, however many accounts share it. Many accounts with silent clients on different domains can still delay the others by two requests each. Within one account, clients are asked in the order in which they announced the hash, one in each round, so the contacts of an account can still delay its other clients for hours. A request remembers 32 domains that failed, and the clients of any others stay in the first line.
- The answers for 2,048 different hashes are kept, and one that a client still uses is not dropped for a new one. The contacts of two accounts can hold that many. Each client with a new hash is then asked itself. All accounts share these answers, as XEP-0115 recommends, so a contact that announces a hash and gets no request can learn that some client known to this server has already proved it.
- The table of outbound links is shared by every sender, with no share per account, room or remote domain. When it is full, a new domain pair takes the place of the first entry found in this order: the cached failure that expires first; a connection attempt older than `connect_timeout_secs`; an established link whose remote address, or IPv6 /64, holds more than a sixteenth of the table, from the largest group; while attempts hold less than a sixteenth of the table, any established link; and finally the oldest attempt. Among established links, idle ones go first, then the one with the oldest admitted stanza. A link that drops and dials again counts as an attempt until it is established again. A queue carried by a peer's inbound stream never gives way, so the table refuses new pairs with `resource-constraint` only when every entry is one. Filling the table that way takes as many inbound streams as the table has entries.
- Under a flood of new domains, attempts evict each other. An attempt lasts about the number of entries that attempts hold divided by the rate of new domains, and never less than a sixteenth of the table divided by that rate: with the default 1,024 entries and 1,000 new domains per second, between 64 ms and about one second. Addresses that never answer, such as IP literals, make each of those domains free. Attempts that do not complete in that time bounce their stanzas with `remote-server-timeout`.
- A sender that spreads its established links over 16 or more addresses keeps each group within its share. On its own, it only makes other senders' idle links reconnect. If it also sustains a flood of new domains, its links keep their place and other senders' attempts bounce. With IPv6 this is cheap: one routed /56 holds 256 groups.
- An evicted established link stops taking stanzas and bounces the ones it had not started with `remote-server-timeout`. While fewer than a sixteenth of the table are still closing after an eviction, it closes its stream in order: on a bidirectional link, it keeps handling what the peer sends until the peer's closing tag, for at most 6 seconds after sending its own, and anything later is lost. Otherwise it drops the socket at once, which can lose what was still in its send buffer and, on a bidirectional link, what the peer had in flight to us.
- That closing share is one count for the whole table, not one per sender. A sender with its own server can keep it full: its evicted links hold a stalled write for up to `stalled_write_timeout_secs` before they close. While the share is full, every other evicted link drops its socket instead of closing in order.
- Grouping by address assumes that one address is one operator. Peers reached through a local NAT64 prefix, or through one gateway in `[s2s.routes]`, form one group and give way first when the table is full. So do IPv6 peers that share a /64 with another operator, who can crowd that group so that their links go first. The well-known prefix `64:ff9b::/96` is grouped by the IPv4 address it carries.
- The HTTP listener for Let's Encrypt validations serves a fixed number of connections. When they are all in use, a new one closes the oldest connection of the IPv4 address or IPv6 /64 that holds the most, so clients behind one proxy or NAT, or an attack from many networks, can displace a connection before it is answered.
- The software version extension tells peers which Lonewolf release runs. The operating system is hidden unless the operator turns it on.

## Out of scope

- An attacker who controls the operator's account, the configuration file, or the data directory.
- Volumetric attacks that cost the attacker as much bandwidth as they cost the server, within the configured rates.
- Bugs in the operating system, the Rust toolchain, or the cryptography provider, other than how Lonewolf configures and calls them.
