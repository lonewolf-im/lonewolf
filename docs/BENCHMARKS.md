# Benchmarks

This document keeps one baseline for each workload of [`lonewolfbench`](../crates/lonewolfbench/README.md). It compares v0.4.5 with the `main` branch before v0.5.0. Personal eventing is new in v0.5.0, so its two workloads have figures only for `main`.

## How to read it

- Use the figures to compare versions, not as the capacity of a server. The server and the program that sends the load shared one machine, and the load was fixed and far below its limit.
- Each cell has the median of the runs and, in parentheses, the lowest and the highest run. `p50` and `p99` are percentiles within one run, so the cell of a `p99` has the median of the `p99` of each run.
- **Change** compares the two medians. It shows a figure only when the difference is larger than the spread between the runs of the same server. A `-` means that the runs show no clear difference.
- Latency starts at the time when an operation was due, so it includes the time that a late operation waits. `churn` is different: its latencies start when the login or the stage starts, so they leave out the time that a late login waits.
- Server CPU is the processor time that the server uses in each second. 1,000 ms per second is one busy core.
- Server memory is resident memory. It includes the used part of the stanza pool, whose size depends on the workload.
- `main` still reports version 0.4.5, so the headings of the tables also have the commit.

## Setup

| | |
| --- | --- |
| Date | 2026-12-30 |
| Older version | v0.4.5, commit `7013e92b` |
| Newer version | `main`, commit `9c60f4e1` |
| Rust | 1.101.0, release builds |
| Processor | Intel Core Ultra 9 275HX, 8 performance and 16 efficiency cores, `performance` governor |
| Memory | 32 GB |
| Disk | NVMe SSD, Btrfs with zstd compression on an encrypted volume |
| System | Fedora 44, Linux 7.3.11 |
| Runs | 5 rounds. Each round ran every workload on both servers, and each round changed which server went first. All runs passed. |

Both servers ran with the policy that `lonewolfbench` sets for local servers, with two worker threads. The enabled extensions are the ones that each version turns on by default, plus `muc` for the rooms. The only difference is `pep`: it does not exist in v0.4.5, and `main` turns it on by default. So the figures show what each version does for an operator who keeps the default extensions.

No workload measures the work that `pep` does when a user comes online. The clients of the `pep` workloads come online before the measurement starts, and all other clients never announce that they are online.

## Results

Each workload has the name of its file in [`examples/bench`](../examples/bench).

### churn

Load: `accounts = 64`, `rate_per_second = 20`

These clients log in without sending presence, so the figures leave out the work that `pep` does when a user comes online.

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Clean logins per second | 20.0 (20.0 to 20.0) | 20.0 (20.0 to 20.0) | - |
| Whole login, p50 (ms) | 3.44 (3.31 to 3.49) | 3.43 (3.38 to 3.52) | - |
| Whole login, p99 (ms) | 4.63 (4.54 to 4.86) | 4.59 (4.52 to 4.65) | - |
| STARTTLS, p50 (ms) | 1.53 (1.48 to 1.53) | 1.51 (1.50 to 1.53) | - |
| STARTTLS, p99 (ms) | 1.79 (1.75 to 1.93) | 1.79 (1.74 to 1.80) | - |
| Authentication, p50 (ms) | 1.15 (1.07 to 1.17) | 1.16 (1.14 to 1.19) | - |
| Authentication, p99 (ms) | 1.72 (1.71 to 1.78) | 1.73 (1.72 to 1.74) | - |
| Resource binding, p50 (ms) | 0.58 (0.53 to 0.62) | 0.59 (0.55 to 0.66) | - |
| Resource binding, p99 (ms) | 1.10 (1.09 to 1.14) | 1.07 (1.06 to 1.10) | - |
| Server CPU (ms per second) | 19.7 (19.4 to 20.1) | 20.0 (19.6 to 20.3) | - |
| Server peak memory (MiB) | 19.9 (19.5 to 20.0) | 21.1 (21.1 to 21.4) | +6.3% |

### idle

Load: `connections = 100`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Server memory per connection (KiB) | 105.8 (105.6 to 106.4) | 104.2 (103.6 to 105.0) | -1.5% |
| Server CPU (ms per second) | 0.4 (0.4 to 0.4) | 0.4 (0.4 to 0.5) | - |
| Server peak memory (MiB) | 25.8 (25.4 to 25.9) | 26.9 (26.8 to 27.0) | +4.2% |

### messages

Load: `pairs = 50`, `rate_per_second = 1000`, `body_bytes = 256`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Messages delivered per second | 1,000.0 (1,000.0 to 1,000.0) | 1,000.0 (1,000.0 to 1,000.0) | - |
| Delivery, p50 (ms) | 0.90 (0.83 to 1.04) | 0.89 (0.84 to 1.20) | - |
| Delivery, p99 (ms) | 2.00 (1.75 to 2.32) | 1.94 (1.71 to 2.57) | - |
| Server CPU (ms per second) | 106.1 (94.1 to 108.4) | 107.1 (90.3 to 110.8) | - |
| Server peak memory (MiB) | 26.3 (26.2 to 26.5) | 27.9 (27.7 to 28.1) | +5.8% |

### messages-blocking

Load: `pairs = 200`, `rate_per_second = 20000`, `body_bytes = 256`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Messages delivered per second | 20,000.0 (20,000.0 to 20,000.0) | 20,000.0 (20,000.0 to 20,000.0) | - |
| Delivery, p50 (ms) | 1.11 (1.06 to 1.72) | 1.67 (1.27 to 1.69) | - |
| Delivery, p99 (ms) | 2.33 (2.16 to 3.33) | 3.31 (2.91 to 3.48) | - |
| Server CPU (ms per second) | 419.1 (395.1 to 420.0) | 396.1 (395.8 to 409.8) | - |
| Server peak memory (MiB) | 53.5 (53.0 to 53.6) | 55.1 (54.9 to 55.2) | +2.9% |

### pep

Load: `groups = 10`, `accounts_per_group = 20`, `rate_per_second = 100`, `item_bytes = 256`

|  | 0.4.5 (9c60f4e1) |
| --- | ---: |
| Notifications per second | 2,000.0 (2,000.0 to 2,000.0) |
| Reply to the publisher, p50 (ms) | 2.49 (2.35 to 2.85) |
| Reply to the publisher, p99 (ms) | 4.14 (3.91 to 4.92) |
| Each notification, p50 (ms) | 2.91 (2.77 to 3.14) |
| Each notification, p99 (ms) | 4.80 (4.63 to 5.41) |
| Last notification, p50 (ms) | 3.18 (3.00 to 3.43) |
| Last notification, p99 (ms) | 5.09 (4.93 to 5.67) |
| Server CPU (ms per second) | 136.2 (131.5 to 137.7) |
| Server peak memory (MiB) | 71.0 (70.4 to 71.3) |

### pep-avatars

Load: `groups = 10`, `accounts_per_group = 10`, `rate_per_second = 50`, `item_bytes = 100000`

|  | 0.4.5 (9c60f4e1) |
| --- | ---: |
| Notifications per second | 500.0 (500.0 to 500.0) |
| Reply to the publisher, p50 (ms) | 4.39 (4.02 to 4.50) |
| Reply to the publisher, p99 (ms) | 6.05 (5.93 to 6.52) |
| Each notification, p50 (ms) | 5.72 (5.32 to 6.02) |
| Each notification, p99 (ms) | 8.10 (7.84 to 8.35) |
| Last notification, p50 (ms) | 6.52 (6.11 to 6.93) |
| Last notification, p99 (ms) | 8.55 (8.20 to 8.80) |
| Server CPU (ms per second) | 168.0 (166.5 to 173.8) |
| Server peak memory (MiB) | 113.7 (113.3 to 115.1) |

### rooms

Load: `rooms = 10`, `occupants_per_room = 50`, `rate_per_second = 100`, `body_bytes = 256`, `persistent = false`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Copies delivered per second | 5,000.0 (5,000.0 to 5,000.0) | 5,000.0 (5,000.0 to 5,000.0) | - |
| Delivery to each occupant, p50 (ms) | 1.82 (1.60 to 1.96) | 1.82 (1.59 to 2.06) | - |
| Delivery to each occupant, p99 (ms) | 2.76 (2.40 to 3.04) | 2.81 (2.40 to 3.24) | - |
| Delivery to the last occupant, p50 (ms) | 1.94 (1.70 to 2.06) | 1.93 (1.69 to 2.18) | - |
| Delivery to the last occupant, p99 (ms) | 2.85 (2.48 to 3.13) | 2.89 (2.48 to 3.33) | - |
| Server CPU (ms per second) | 79.0 (78.8 to 79.4) | 79.1 (79.1 to 79.8) | - |
| Server peak memory (MiB) | 87.9 (87.6 to 88.4) | 90.6 (89.7 to 93.8) | - |

### rooms-large

Load: `rooms = 1`, `occupants_per_room = 250`, `rate_per_second = 40`, `body_bytes = 256`, `persistent = false`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Copies delivered per second | 10,000.0 (10,000.0 to 10,000.0) | 10,000.0 (10,000.0 to 10,000.0) | - |
| Delivery to each occupant, p50 (ms) | 2.47 (2.30 to 2.52) | 2.52 (2.16 to 2.74) | - |
| Delivery to each occupant, p99 (ms) | 3.53 (3.21 to 3.77) | 3.73 (3.20 to 4.00) | - |
| Delivery to the last occupant, p50 (ms) | 2.90 (2.70 to 2.98) | 2.96 (2.62 to 3.13) | - |
| Delivery to the last occupant, p99 (ms) | 3.77 (3.40 to 4.01) | 3.97 (3.48 to 4.20) | - |
| Server CPU (ms per second) | 95.7 (95.6 to 96.0) | 95.9 (95.1 to 96.4) | - |
| Server peak memory (MiB) | 78.5 (77.0 to 79.1) | 77.9 (77.4 to 78.5) | - |

### rooms-persistent

Load: `rooms = 10`, `occupants_per_room = 50`, `rate_per_second = 100`, `body_bytes = 256`, `persistent = true`

|  | 0.4.5 (7013e92b) | 0.4.5 (9c60f4e1) | Change |
| --- | ---: | ---: | ---: |
| Copies delivered per second | 5,000.0 (5,000.0 to 5,000.0) | 5,000.0 (5,000.0 to 5,000.0) | - |
| Delivery to each occupant, p50 (ms) | 1.90 (1.81 to 2.02) | 1.82 (1.69 to 2.08) | - |
| Delivery to each occupant, p99 (ms) | 2.93 (2.75 to 3.17) | 2.94 (2.51 to 3.23) | - |
| Delivery to the last occupant, p50 (ms) | 2.00 (1.93 to 2.12) | 1.94 (1.80 to 2.19) | - |
| Delivery to the last occupant, p99 (ms) | 3.02 (2.85 to 3.26) | 3.04 (2.61 to 3.32) | - |
| Server CPU (ms per second) | 79.2 (78.6 to 80.2) | 79.3 (78.8 to 79.8) | - |
| Server peak memory (MiB) | 88.8 (88.0 to 94.0) | 89.7 (89.6 to 95.6) | - |

## What changed

- **Chat, rooms and logins show no slowdown.** No latency and no processor time of the server changed by more than the spread.
- **The server needs 1.1 to 1.6 MiB more memory in `churn`, `idle`, `messages` and `messages-blocking`.** An extra check with `churn` and `idle` shows that this is mostly the program itself. Its file grew by 10%, and about 1.1 MiB more of it is in memory. The data that the server allocates grew by at most 0.3 MiB. `pep` is not the main cause: with `pep` off, `main` still needs about 1 MiB more than v0.4.5.
- **An idle connection needs 1.5% less memory.** The cause is not known.

The delivery times of `messages-blocking` look worse on `main`, but the runs do not show that the server became slower. With either version, the `p50` of a run lands anywhere between 1.0 and 1.8 ms, and about two thirds of that difference is time that passes before `lonewolfbench` sends the message. An extra check of 20 rounds, with 10 seconds of measurement in each run, gave the opposite order: 1.52 ms for v0.4.5 and 1.37 ms for `main`.

## How to repeat it

Use a machine that does nothing else, on mains power. Build both versions with the same Rust version, and the tool from the newer one:

```sh
git worktree add ../lonewolf-old v0.4.5
(cd ../lonewolf-old && cargo build --release -p lonewolf --locked)
cargo build --release -p lonewolf -p lonewolfbench --locked
```

Then run all workloads in turns. Each round takes about 20 minutes:

```sh
python3 scripts/run-baselines.py \
  --bench target/release/lonewolfbench \
  --baseline ../lonewolf-old/target/release/lonewolf \
  --candidate target/release/lonewolf \
  --baseline-lacks pep \
  --rounds 5 \
  --output ~/lonewolf-baselines > tables.md
```

- `--output` must be a new directory on a real disk, because the databases of the servers go there too. In memory, a write would never wait for a disk. Keep its path under 70 characters, because Unix sockets go there and their paths have a limit.
- `--baseline-lacks` names an extension that is on by default and that the older version does not know. The script leaves it out for that server, and skips the workloads that need it. Drop the option when both versions have the same extensions.
- The script repeats a run once when it does not pass. If the second run does not pass either, a line under the table says so, and the table uses the second run.
- Ctrl-C ends the script early, with the tables of the runs that finished.
- The output directory keeps the complete result of each run. To look closer at one pair, use `lonewolfbench compare`.

## When to repeat it

Repeat the baseline before each minor release, and for a change that is meant to make the server faster. The new baseline replaces this one, and Git keeps the history. The complete results stay out of the repository.

A clear slowdown gets its own issue, or a reason under [What changed](#what-changed).
