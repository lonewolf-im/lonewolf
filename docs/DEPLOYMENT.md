# Deploying Lonewolf

This guide covers running Lonewolf on a public domain with Let's Encrypt certificates, behind an existing web proxy or inside a container. The [configuration reference](../examples/lonewolf.toml) describes every setting.

## Minimal configuration

Serving `xmpp.example.com` with an automatic certificate takes one table:

```toml
[hosts."xmpp.example.com".tls]
provider = "letsencrypt"
```

Everything else comes from the defaults:

- Clients connect on `0.0.0.0:5222` and other servers on `0.0.0.0:5269`.
- Federation and the default extensions are on.
- Let's Encrypt validation requests arrive on `0.0.0.0:80`.
- Accounts and messages live in `./data/lonewolf.dat`, and the certificate state in `./data/lonewolf/acme.redb`.
- `lonewolfctl` reaches the server through `./run/lonewolf/admin.sock`.

Defining a host replaces the built-in `localhost` host. Relative paths start from the directory where Lonewolf was launched.

Choosing this provider accepts Let's Encrypt's subscriber terms. While you test your setup, point `letsencrypt.directory_url` at the staging server so failed attempts do not count against production rate limits.

## Ports and DNS

Lonewolf requests a certificate for the XMPP domain itself, so that domain's A and AAAA records must point to this machine.

When the host enables `muc` and federates, Lonewolf also requests a separate certificate for the conference domain, `conference.xmpp.example.com` by default. Give that domain the same records. Without them, the rooms work only for users of this server, and Lonewolf keeps retrying the request. The host's own certificate is not affected.

| Port | Used by | Notes |
| --- | --- | --- |
| 5222/tcp | XMPP clients | Forward it to Lonewolf. |
| 5269/tcp | Other XMPP servers | Needed only for federation. Forward it to Lonewolf. |
| 80/tcp | Let's Encrypt validation | Let's Encrypt connects to port 80 on every A and AAAA address of the domain. A web proxy may own this port and forward validation requests. |

XMPP connections are not HTTP. Forward ports 5222 and 5269 directly or through a TCP-level proxy, not through an HTTP proxy.

## Behind a web proxy

When a proxy already serves port 80, move the validation listener to a local port:

```toml
[letsencrypt]
listen = ["127.0.0.1:8080"]
```

Then forward the plain HTTP traffic of each domain that gets a certificate to it. The examples include the conference domain; leave it out if the host does not enable `muc`. The proxy must keep the original `Host` header and request path. Lonewolf answers only under `/.well-known/acme-challenge/`.

With Caddy, use an `http://` site address so Caddy does not request its own certificate for the domain or redirect it to HTTPS:

```Caddyfile
http://xmpp.example.com, http://conference.xmpp.example.com {
	reverse_proxy 127.0.0.1:8080
}
```

With nginx, set the `Host` header explicitly, because nginx replaces it by default:

```nginx
server {
    listen 80;
    server_name xmpp.example.com conference.xmpp.example.com;

    location /.well-known/acme-challenge/ {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
    }
}
```

## In a container

Lonewolf writes to `./data` and `./run` below its working directory, so both must be writable by the user the container runs as. Only `./data` needs to survive restarts.

Give `./data` the right owner before the first start. Docker creates a missing bind-mount directory as root, and Lonewolf then cannot create its files. Either create the directory yourself:

```sh
mkdir -p data
sudo chown 1000:1000 data
```

or use a named volume and create the data directory in the image, owned by the runtime user. Docker copies that ownership into a new, empty named volume.

Keep `./data` on a local filesystem. Lonewolf locks and syncs its database files, and network shares or synced folders may not support that.

Inside a container, a high validation port avoids privileged-port rules. Publish it on the port your proxy forwards to, or on the host's port 80 when no proxy is involved:

```toml
[letsencrypt]
listen = ["0.0.0.0:8080"]
```

```yaml
services:
  lonewolf:
    ports:
      - "5222:5222"
      - "5269:5269"
      - "127.0.0.1:8080:8080"
    volumes:
      - ./lonewolf.toml:/app/lonewolf.toml:ro
      - ./data:/app/data
```

This example assumes the image runs Lonewolf from `/app`. Run `lonewolfctl` inside the same container, from the same working directory, so it finds the admin socket:

```sh
docker compose exec lonewolf /app/lonewolfctl account create alice@xmpp.example.com
```

## Shared bookmarks

Clients save the rooms that a user bookmarks in different places. Newer clients keep native bookmarks in personal eventing. Older ones keep one list, in personal eventing or in private XML storage. With the extensions `pep` and `private`, all clients of a user see the same rooms. Both are on by default.

A host that sets `extensions` has only what its list names. A list from a release without personal eventing does not name `pep`. Add it to get personal eventing and shared bookmarks:

```toml
[hosts."xmpp.example.com"]
extensions = ["roster", "offline", "disco", "ping", "vcard", "carbons", "version", "private", "blocking", "pep"]
```

### When a host gets `pep`

**Rooms that clients saved in private XML before are not in the shared bookmarks.** This holds whether `pep` comes with an upgrade or with a change of the list, and a host that does not set `extensions` gets `pep` with the upgrade. Clients that use private XML then show no rooms until some client of the user saves one. Other entries of the old list, such as links to web pages, are still there.

Tell your users to write down their rooms before the change, and to add them again in one of their clients after it. All their clients then see them.

Lonewolf does not delete or change the old list by itself. If a user has no copy of it, turn `pep` off for a while, and the clients that use private XML show the old list again. To turn it off, take `pep` out of `extensions`. If the host does not set `extensions`, set the list above without `pep`. This works only as long as no client saved its bookmarks in private XML while `pep` was on, because that replaces the old list.

### When a host loses `pep`

This happens when you remove `pep` from the list or return to a release without it. Lonewolf deletes no bookmarks, but clients no longer share them:

- Clients that use private XML get the list that one of them saved last. It can be from before the upgrade. It misses what other clients changed since then, so rooms that the user removed can come back.
- Clients that use personal eventing find no bookmarks, and that includes older ones that keep their list there. These bookmarks stay in the database.

When `pep` is back, clients see the shared bookmarks from before it was gone. Rooms that a client saved in private XML meanwhile are not in them, so users have to add these rooms again.

A release without personal eventing that deletes an account leaves the user's bookmarks in the database. If it then creates an account with the same name, the new user finds them after the next upgrade, with any room passwords in them, until you delete the account and create it once more with the newer release. That also deletes what the new user stored. A release with personal eventing does not have this problem, even on a host without `pep`.

## Avatars

Newer clients keep a user's avatar in personal eventing, and older ones in the vCard. With the extensions `pep` and `vcard`, all clients share the avatar in personal eventing. The vCard shows it as its photo, and a photo that a client saves there becomes the avatar. Both extensions are on by default.

Older clients learn of an avatar from presence, where Lonewolf puts its hash. They notice a new or removed avatar only when a client of the user sends its next presence, for example with another status. In a chat room, the others see an avatar only when its owner lets everyone read it.

A photo in a saved vCard must fit in `pep.max_item_bytes`, or the whole vCard is refused. When an avatar makes the vCard larger than `vcard.max_bytes`, the vCard is shown without it. Both limits count the Base64 text, which is a third larger than the picture.

**Photos that clients saved in vCards before are not shown once a host has `pep`.** This holds whether `pep` comes with an upgrade or with a change of the list. Tell your users to set their avatar again if they set it only in a client that keeps it in the vCard. The rest of their vCard stays.

Lonewolf deletes such a photo when the user saves the vCard the next time. Until then, it is shown again if you turn `pep` off. A host without `pep` keeps the photo that a client saves in the vCard, and does not show avatars from personal eventing. They stay in the database until `pep` is back.

## Troubleshooting

Lonewolf stops when it cannot use its certificate state, and prints the state path with the cause:

| Message | What to check |
| --- | --- |
| `ACME state unavailable: Permission denied (os error 13)` | The user running Lonewolf must own the data directory. |
| `ACME state unavailable:` followed by another system error | The error names the cause, such as a full disk or a read-only filesystem. |
| `ACME state is in use by another open instance` | Another Lonewolf process or container uses the same data directory. |
| `ACME state path is not private regular storage` | The state file must be a regular file that only its owner can read and write. |
| `corrupt ACME state` | The file at the state path is not Lonewolf certificate state. |

When validation fails, Lonewolf keeps running and logs `ACME certificate will retry` with an `outcome` field. `outcome=Authorization` usually means Let's Encrypt could not fetch the validation response: check that port 80 reaches Lonewolf from the internet on every published address, and that your proxy keeps the `Host` header.
