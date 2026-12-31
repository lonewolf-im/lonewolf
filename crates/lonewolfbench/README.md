# lonewolfbench

`lonewolfbench` runs repeatable XMPP workloads against a Lonewolf server and
records what happened. Use it to answer two kinds of questions:

- How does this server build behave under this load? For example: delivery
  latency, CPU, memory per connection, login cost.
- Did my change make the server slower, heavier or less reliable than the
  baseline build?

It has three commands:

| Command | Purpose |
| --- | --- |
| `run` | Run one workload and write a result directory. |
| `compare` | Compare two result directories and report the differences. |
| `accounts` | Generate and provision test accounts on a remote server. |

The tool requires Unix. Process CPU, memory and file descriptor figures are
only available on Linux.

## Workloads

| Kind | What it does | What to look at |
| --- | --- | --- |
| `idle` | Opens `connections` sessions and keeps them open without sending anything. | Server memory per connection, unexpected disconnects. |
| `messages` | Opens `pairs` sender and receiver sessions. Senders send chat messages with a `body_bytes` body to their receiver at a fixed total `rate_per_second`. | Delivery latency, on-time deliveries, server CPU. |
| `rooms` | Opens `rooms` x `occupants_per_room` sessions and fills one chat room (XEP-0045) with each group. Occupants send `groupchat` messages with a `body_bytes` body at a fixed total `rate_per_second` over all rooms. The room reflects each message to every occupant, the sender included. | Deliveries per second, missing deliveries, latency to the last occupant, server CPU per delivery. |
| `pep` | Opens `groups` x `accounts_per_group` sessions. The accounts of a group are contacts of each other, and each session asks for the notifications of one personal eventing node (XEP-0163). Accounts publish items of `item_bytes` to their own node at a fixed total `rate_per_second` over all groups. The server stores each item, answers the publisher and notifies every session of the group, the publisher's own included. | Latency to the reply, latency to the last notification, refused publishes, server CPU per publish. |
| `churn` | Repeats full connect, STARTTLS, authenticate, bind and close cycles over `accounts` at a fixed total `rate_per_second`. | Per-stage login latency, clean cycles per second. |

All sessions use STARTTLS and SCRAM-SHA-256. TLS session resumption is
disabled. Churn derives each account's SCRAM keys once before the measurement
and reuses them, so it measures the server's login cost, not the client's.

The load is open loop. Operations follow a fixed schedule, and the tool never
waits for the server before sending the next one. Latency starts at the
scheduled time, so a slow server shows up as higher latency instead of a
quietly lower rate.

Every run has a warmup period followed by a measurement window. Only the
measurement window counts toward the reported results.

## Quick start

Build the server and the tool, then run the message workload. It takes a
little over a minute: 10 s of warmup and 60 s of measurement.

```sh
cargo build --release -p lonewolf -p lonewolfbench --locked
./target/release/lonewolfbench run \
  --config examples/bench/messages.toml \
  --output /tmp/bench-messages
cat /tmp/bench-messages/summary.md
```

The example configurations find the server at `target/release/lonewolf`. If
you build into another target directory, pass `--server-binary <path>`.

## Running a workload

```sh
lonewolfbench run --config <file> --output <new-dir> [--server-binary <path>]
```

The output directory must not exist yet. Its parent directory must exist.

### Local mode

With `mode = "local"`, the tool starts its own server. It creates a private
temporary directory with a self-signed certificate, a fresh Redb database and
exactly the accounts the workload needs. It then starts the server on loopback
with ephemeral ports, samples the server's metrics endpoint during the run,
stops the server at the end and deletes the temporary directory.

The local server uses a fixed benchmark policy: SCRAM-SHA-256 only, one
resource per account, the roster and offline extensions, and rate limits high
enough not to interfere. It is not a recommended production configuration. A
`rooms` workload also needs `muc` in `extensions`, and it raises the server's
occupant limit to `occupants_per_room` when that is over 256. A `pep` workload
needs `roster`, `disco` and `pep` in `extensions`. It fills the rosters before
the server starts, and it sets the server's item limit to `item_bytes` plus
1,024 bytes for the markup.

The database is in the temporary directory of the system. When that is a file
system in memory, such as `/tmp` on many Linux distributions, a write never
waits for a disk. Set `TMPDIR` to a directory on a disk to include that wait.
It matters most for `pep`, which writes to the database for each publish.

The server and the tool share the same machine and compete for CPU and memory.
`server_workers` and `driver_workers` set the thread count of each side.

### Example configurations

| File | Workload |
| --- | --- |
| `examples/bench/idle.toml` | 100 idle connections. |
| `examples/bench/messages.toml` | 50 pairs, 1,000 messages/s, 256-byte bodies. |
| `examples/bench/churn.toml` | 64 accounts, 20 login cycles/s. |
| `examples/bench/rooms.toml` | 10 rooms of 50 occupants, 100 messages/s, 5,000 deliveries/s. |
| `examples/bench/rooms-large.toml` | 1 room of 250 occupants, 40 messages/s, 10,000 deliveries/s. It shows the limit of one room, which one task serves. |
| `examples/bench/rooms-persistent.toml` | As `rooms.toml` with persistent rooms. Use it to measure room archives. |
| `examples/bench/pep.toml` | 10 groups of 20 contacts, 100 publishes/s of 256-byte items, 2,000 notifications/s. |
| `examples/bench/pep-avatars.toml` | 10 groups of 10 contacts, 50 publishes/s of 100,000-byte items, 500 notifications/s. The items have the size of an avatar. |
| `examples/bench/remote.toml` | Template for a remote server. |

The local examples use 10 s of warmup, 60 s of measurement and a ramp of 100
sessions per second. Every other setting uses its default. To make a shorter
run, copy an example and lower `warmup_ms` and `duration_ms`.

Press Ctrl-C to stop a run early. The tool stops sending, closes its sessions,
stops the local server, writes what it has and exits with code 130.

## Configuration

The configuration is a TOML file. Relative paths inside it are resolved from
the file's directory. Unknown keys are rejected.

### `[target]` for a local server

| Key | Default | Meaning |
| --- | --- | --- |
| `mode` | required | `"local"`. |
| `server_binary` | required | Server executable. `--server-binary` overrides it. |
| `server_workers` | `2` | Server worker threads. |
| `stanza_pool_size_mib` | `256` | Server stanza pool size. Must be a power of two and at least 8. |
| `extensions` | `["roster", "offline"]` | Extensions enabled on the local host. List 1 to 16 distinct names using lowercase ASCII letters, digits, underscores, or hyphens. |

### `[target]` for a remote server

| Key | Default | Meaning |
| --- | --- | --- |
| `mode` | required | `"remote"`. |
| `connect_host` | required | Host name or IP address to connect to. |
| `port` | required | Client-to-server port. |
| `xmpp_domain` | required | XMPP domain. It also sets the TLS server name and the certificate check. |
| `credentials_file` | required | Account file from `accounts generate`. |
| `ca_pem` | unset | Extra CA certificates to trust, in PEM format. |
| `metrics_url` | unset | Server metrics endpoint, as `http://<host>:<port>/metrics`. Without it, the result has no server resource figures. |

### `[scenario]`

| Kind | Keys and defaults |
| --- | --- |
| `idle` | `connections = 100` |
| `messages` | `pairs = 50`, `rate_per_second = 1000`, `body_bytes = 256` |
| `churn` | `accounts = 64`, `rate_per_second = 20` |
| `rooms` | `rooms = 10`, `occupants_per_room = 50`, `rate_per_second = 100`, `body_bytes = 256`, `persistent = false` |
| `pep` | `groups = 10`, `accounts_per_group = 20`, `rate_per_second = 100`, `item_bytes = 256` |

Rates are totals across all pairs or accounts. A message workload uses two
accounts per pair: account 0 sends to account 1, account 2 sends to account 3,
and so on. A run can use up to 100,000 accounts.

A room workload uses one account for each occupant, and `rate_per_second` is
the total of messages over all rooms. These limits also apply:

| Key | Accepted values |
| --- | --- |
| `rooms` | 1 to 1,000. |
| `occupants_per_room` | 2 to 1,000. |
| `body_bytes` | 1 to 7,168, so that a message stays under the size that a room accepts by default. |
| `rate_per_second` | `rate_per_second` x `occupants_per_room` can be at most 250,000 deliveries per second. |
| `persistent` | `true` needs a local target, because the rooms would stay on a remote server. |

In a personal eventing workload, `rate_per_second` is the total of publishes
over all groups, and accounts take turns to publish. These limits also apply:

| Key | Accepted values |
| --- | --- |
| `groups` | 1 to 1,000. |
| `accounts_per_group` | 2 to 200. |
| `item_bytes` | 1 to 240,000. It counts the text of an item without its markup. `item_bytes` x `accounts_per_group` can be at most 12,000,000 bytes, because the server queues the newest items of a whole group for each session that comes online. |
| `rate_per_second` | `rate_per_second` x `accounts_per_group` can be at most 250,000 notifications per second. |

This workload needs a local target, because the contacts and the published
items would stay on a remote server.

### `[measurement]`

The examples override several of these defaults.

| Key | Default | Meaning |
| --- | --- | --- |
| `warmup_ms` | `10000` | Load applied before the measurement window. Not reported. |
| `duration_ms` | `60000` | Length of the measurement window. |
| `operation_timeout_ms` | `10000` | Time an operation has, counted from its scheduled slot, before it times out. |
| `setup_timeout_ms` | `900000` | Time allowed for everything before warmup: starting the server, creating accounts, connecting and, for `rooms` and `pep`, filling the rooms or the nodes. |
| `shutdown_timeout_ms` | `10000` | Time allowed for closing sessions and stopping the server. |
| `ramp_rate_per_second` | `10` | Highest rate of new sessions while connecting before warmup. The server's default policy allows 10 new connections per second from one address, so raise this for a remote server only when its policy allows more. |
| `connect_concurrency` | `16` | Connection attempts in flight while connecting. |
| `driver_workers` | `2` | Threads that drive the workload. |
| `max_in_flight` | `4096` | Operations allowed to wait for completion at once. |
| `max_schedule_lag_ms` | `100` | How late the driver may send a scheduled operation. Later operations are skipped and reported. Must be less than `operation_timeout_ms`. |

### `[metrics]`

| Key | Default | Meaning |
| --- | --- | --- |
| `interval_ms` | `1000` | How often the tool samples server and driver metrics, from 1000 to 60000. |
| `timeout_ms` | `2000` | Time allowed for one metrics request. |

## Results

Each run writes these files:

| File | Contents |
| --- | --- |
| `result.json` | The complete result: configuration, counters, rates, latency histograms, resource summaries, phase timings, and build and host facts. |
| `summary.md` | A readable digest of `result.json`. |
| `telemetry.ndjson` | Raw metrics samples from the server and the driver, one JSON object per line. |
| `server.log` | Local mode only. The server's log output, capped at 1 MiB. |

A run never records passwords, keys or message bodies.

The command prints the run status and exits with a matching code:

| Exit | Status | Meaning |
| --- | --- | --- |
| 0 | `passed` | Every scheduled operation succeeded on time. |
| 3 | `degraded` | The measurement completed, but some operations were skipped, timed out, failed or lost their connection. The results are complete and comparable. |
| 1 | `failed` | The setup failed or the measurement could not complete. |
| 2 | `invalid` | The configuration is invalid, or the tool cannot trust its own accounting. |
| 130 | `interrupted` | The run was stopped early. |

`summary.md` starts with the reason for any status other than `passed`. A
degraded run says whether the driver or the server fell behind:

- **Skipped by the driver** means the driver could not apply the offered load:
  a sender was still busy with its previous message, a churn account was
  still busy with its previous cycle, `max_in_flight` was reached, or the
  driver started operations too late. The driver may be the bottleneck, not
  the server.
- **Did not succeed on time** lists operations that timed out, failed, were
  refused, were misrouted or lost their connection. These point at the server
  or the network.

A run fails instead of degrading when nothing succeeds during the measurement,
or when a local server exits on its own.

A degraded warmup does not stop the run. For messages, rooms, pep and churn it
does not affect the status either. For idle, a connection lost during warmup
still degrades the run, because the measurement then holds fewer connections.

The most useful fields in `result.json`:

| Workload | Fields |
| --- | --- |
| all | `status`, `reasons`, `telemetry.server.cpu_average_cores`, `telemetry.server.rss_peak_bytes` |
| `idle` | `counters.connections_at_measurement_end`, `telemetry.server.incremental_rss_per_connection_bytes` |
| `messages` | `counters.dispatched`, `counters.received_on_time`, `latencies.message_schedule_to_receive`, `latencies.message_write_start_to_receive` |
| `rooms` | `rates.deliveries_per_second`, `counters.deliveries_expected`, `counters.deliveries_on_time`, `counters.deliveries_late`, `counters.deliveries_missing`, `latencies.message_schedule_to_occupant`, `latencies.message_schedule_to_receive`, `latencies.message_write_start_to_receive` |
| `pep` | `counters.replies_on_time`, `counters.replies_late`, `counters.replies_missing`, `counters.publishes_refused`, the `counters.deliveries_*` fields of `rooms`, `latencies.publish_schedule_to_reply`, `latencies.publish_schedule_to_notification`, `latencies.message_schedule_to_receive`, `latencies.message_write_start_to_receive` |
| `churn` | `rates.closed_cycles_per_second`, `latencies.login_connect_to_bound`, plus `tcp_connect`, `starttls`, `authenticate`, `bind` and `close` |

Each resource field is an object. Read its `value` together with its
`sample_count`. A missing sample leaves `value` as `null`.

Two latencies end at the same moment, when the last copy or notification of an
operation arrives. `message_schedule_to_receive` starts when the operation was
due, so it includes the delay of the tool. `message_write_start_to_receive`
starts when the tool begins to write it, so it shows only the server and the
connection. [`docs/BENCHMARKS.md`](../../docs/BENCHMARKS.md) uses the second one.

Latency histograms include successful operations only. Always read them
together with the success counts. A low p99 with half of the messages missing
is not a good result.

In a `rooms` run, a delivery is one copy of a message that one occupant
receives. `message_schedule_to_occupant` has one sample for each delivery on
time. `message_schedule_to_receive` has one sample for each message, and it
ends when the last occupant has its copy. A server drops the copy of an
occupant whose queue is full without an error. `deliveries_missing` shows these
copies, and their messages count as timed out.

In a `pep` run, a delivery is one notification that one session receives, and
three latencies show the steps of a publish:

- `publish_schedule_to_reply` ends when the publisher has the reply of the
  server. A slower write or check moves this latency and the two below.
- `publish_schedule_to_notification` has one sample for each notification on
  time.
- `message_schedule_to_receive` has one sample for each publish, and it ends
  when the last session of the group has its notification. When only the
  notifications get slower, this latency grows and the first one does not.

A publish counts in `received_on_time` when its reply and all its
notifications came on time.

The server refuses a publish with `resource-constraint` when the changes that
wait for their notifications take all 32 places of the account. A stored item,
its markup included, takes one place for each 65,536 bytes or part of them. So
32 small items can wait, 16 items of 100,000 bytes or 8 of 240,000 bytes.
`publishes_refused` counts the refused publishes, and the tool expects no
notifications for them. Any other error counts as a failed operation.

`compare` also shows the server CPU for each publish with a reply on time.
`summary.md` shows the CPU only in cores.

Before the warmup, the tool gives each node a first item and waits until every
session has the newest item of each node of its group. These items never count
as deliveries.

## Comparing runs

```sh
lonewolfbench compare <baseline-dir> <candidate-dir> --output <new-dir>
```

The command writes `comparison.json` and `comparison.md`. For each metric of
the workload, it reports the baseline value, the candidate value, the
difference (candidate minus baseline) and the percent change. It exits with 0
when the runs are comparable and 2 when it refuses.

The comparison refuses when either run is `failed`, `invalid` or
`interrupted`, or when the runs differ in their `[scenario]` or
`[measurement]` settings. Degraded runs are compared, so you can compare two
builds near their limit.

Everything else produces a warning instead: a degraded run, a different
`lonewolfbench` build or host, a debug driver build, different metrics
settings, a remote server, or the same server binary on both sides.

A typical A/B comparison of a branch against `main`:

```sh
mkdir -p /tmp/ab
git switch main
cargo build --release -p lonewolf -p lonewolfbench --locked
cp target/release/lonewolf /tmp/ab/lonewolf-a
cp target/release/lonewolfbench /tmp/ab/lonewolfbench

git switch my-branch
cargo build --release -p lonewolf --locked
cp target/release/lonewolf /tmp/ab/lonewolf-b

bench=/tmp/ab/lonewolfbench
config=examples/bench/messages.toml
$bench run --config $config --server-binary /tmp/ab/lonewolf-a --output /tmp/ab/a1
$bench run --config $config --server-binary /tmp/ab/lonewolf-b --output /tmp/ab/b1
$bench compare /tmp/ab/a1 /tmp/ab/b1 --output /tmp/ab/a1-b1
```

Keeping a copy of the driver means a rebuild of `lonewolfbench`, including the
one `cargo test --release` performs, cannot change the driver halfway through
a series.

One pair of runs is not enough to trust a small difference. The tool does no
statistics. First compare a few A/A pairs with the same server binary to see
the normal spread. Then alternate A and B runs (A1, B1, A2, B2, A3, B3) and
compare each pair. Never average percentiles across runs.

To find a limit, repeat a workload while raising only `rate_per_second` or
`connections`, and watch where the run turns degraded and why.

To compare two releases, use `scripts/run-baselines.py compare`. It runs the
loads of the table in [`docs/BENCHMARKS.md`](../../docs/BENCHMARKS.md) on two
servers in turns. `scripts/run-baselines.py measure` measures one server and
writes the tables and the charts of that document.

## Remote servers

A remote run measures a server you deployed yourself. The tool never changes
the server's configuration, and a remote run never creates accounts.

1. On the server host, generate the accounts. The output file is created with
   owner-only permissions and must not exist yet. Generate at least as many
   accounts as the workload needs: `connections` for idle, two per pair for
   messages, `accounts` for churn, and `rooms` x `occupants_per_room` for
   rooms.

   ```sh
   lonewolfbench accounts generate --domain example.test --prefix bench \
     --count 2 --output /private/bench/credentials.json
   ```

2. Create the accounts through the server's admin socket. This requires
   `[admin]` to be enabled in the server configuration.

   ```sh
   lonewolfbench accounts provision --socket /path/to/admin.sock \
     --credentials /private/bench/credentials.json
   ```

   Provisioning creates the accounts in file order and stops at the first
   failure, including an account that already exists. It prints
   `confirmed_created=<n>; uncertain_last_create=<bool>`. If the last create
   is uncertain, check that account on the server before you retry. The tool
   never deletes accounts.

3. Copy the credentials file to the driver machine yourself, for example with
   `scp`. It must stay owned by you and readable only by you.

4. Write the run configuration. Start from `examples/bench/remote.toml`.

5. Run the workload:

   ```sh
   lonewolfbench run --config /private/bench/remote.toml \
     --output results/remote-001
   ```

The tool always verifies the server certificate against the bundled Mozilla
root store plus `ca_pem`. There is no option to skip verification. Use
`connect_host` to reach the server through an IP address or a tunnel.
`xmpp_domain` still decides which certificate name is accepted.

For a `rooms` workload, the server must serve rooms at
`conference.<xmpp_domain>` and allow `occupants_per_room` occupants in a room.

## Limits

- **SCRAM key derivation.** Each idle, messages, rooms or pep session, and each
  churn account once, derives SCRAM keys with 100,000 PBKDF2 iterations. Local
  mode also derives each account's server credentials before starting the
  server. The tool runs this work on all CPU cores. On a 24-core desktop, creating 1,000 local accounts takes about 2 s,
  and connecting them at a ramp of 200 sessions per second takes 5 s.
- **Per-sender rate.** Each sender queues one message behind the one it is
  writing. If it is still busy when its next slot comes, the slot is skipped
  and the run is degraded. For example, 50 pairs at 20,000 messages/s (400/s
  per sender) skipped between 0% and 4% of the slots from one run to the next,
  while 500 pairs at the same rate skipped none. Spread a high rate over more
  pairs.
- **Room deliveries and notifications.** The tool reads every copy, so in local
  mode a high delivery rate also loads the CPU that the server needs. When a
  run skips operations, raise `driver_workers` and repeat it.
- **File descriptors.** The tool needs one descriptor per account plus 128.
  In local mode, the server needs the same plus 8 per worker. The tool checks
  `ulimit -n` before it starts.
- **Shared hardware.** In local mode, the tool and the server compete for the
  same CPU, memory and scheduler. The tool can become the bottleneck before
  the server does.
- **Late operations.** An operation that arrives after `operation_timeout_ms`
  still takes a place of `max_in_flight` until the phase ends. When a server is
  far behind, the late operations fill it, the tool stops sending, and the CPU
  figures of that run become too low.
