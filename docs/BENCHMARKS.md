# Benchmarks

This document shows what Lonewolf does under load, in one table and three charts. The figures come from [`lonewolfbench`](../crates/lonewolfbench/README.md).

**Version:** `main` before v0.5.0, commit `8608dedb`, measured on 2026-12-31. These are development figures. Those of v0.5.0 will replace them.

## How to read it

- The server and the program that sends the load, the generator, shared one machine. The figures show how the server behaves, not the capacity of your machine.
- Each cell has the median of three runs and, in parentheses, the lowest and the highest run.
- Half of the measured times are shorter than `p50`, and 99% are shorter than `p99`.
- The time of a message starts when the sender writes it and ends when it arrives. In a room it ends when the last occupant has it, and in personal eventing when the last account has its notification. The time of a login starts with the connection and ends when the client can send.
- A load is delivered in full when the generator skipped nothing and everything arrived within 2 seconds. A run that did not deliver in full was repeated once.
- A curve ends at the first load that was not delivered in full in one of the rounds. That load has no times, because they would leave out what did not arrive. The last point before it is close to the limit, so its times can depend on the length of the run.
- **Delivered** and **Skipped** show the worst round. The generator skips an operation when too many others have not ended yet, so a server that is behind also causes skipped operations.
- CPU is the number of busy cores: 1.00 is one core that never rests.
- Memory is the peak of the resident memory. For idle connections it is the memory that they added, divided by their number.

## Results

These loads are far from the limit of the server, except the highest login rate. The server had two worker threads where the row does not say one.

| Load | p50 (ms) | p99 (ms) | Server CPU (cores) | Server memory |
| --- | ---: | ---: | ---: | ---: |
| Chat: 20,000 messages/s, 1,000 pairs | 0.54 (0.49 to 0.58) | 1.02 (0.93 to 1.08) | 0.57 (0.57 to 0.58) | 184.6 (184.1 to 185.3) MiB |
| One room: 10,000 copies/s, 200 occupants | 1.68 (1.67 to 1.70) | 1.99 (1.99 to 2.00) | 0.10 (0.10 to 0.10) | 71.5 (70.8 to 73.3) MiB |
| Many rooms: 25,000 copies/s, 20 rooms of 50 occupants | 0.93 (0.91 to 0.93) | 1.33 (1.33 to 1.35) | 0.41 (0.40 to 0.41) | 141.4 (140.9 to 143.8) MiB |
| Personal eventing: 400 publishes/s, 8,000 notifications/s | 2.04 (2.03 to 2.13) | 5.83 (4.98 to 7.15) | 0.44 (0.44 to 0.45) | 71.7 (71.6 to 71.8) MiB |
| Avatars: 100 publishes/s of 100,000 bytes, 1,000 notifications/s | 4.44 (4.42 to 4.49) | 6.81 (6.76 to 6.88) | 0.32 (0.32 to 0.32) | 114.4 (112.7 to 115.3) MiB |
| Logins: 1,000 logins/s, one worker thread | 1.17 (1.15 to 1.17) | 2.07 (1.95 to 2.34) | 0.47 (0.47 to 0.47) | 54.9 (54.7 to 55.1) MiB |
| Highest login rate: 2,500 logins/s, one worker thread | 3.26 (2.42 to 3.40) | 4.41 (3.62 to 4.48) | 0.85 (0.84 to 0.89) | 57.8 (57.7 to 58.0) MiB |
| Idle connections: 10,000 connections | - | - | 0.00 (0.00 to 0.01) | 67.3 (67.2 to 67.3) KiB for each connection |

The highest login rate is the last one that was delivered in full. At 3,000 logins/s the server completed 93% to 96% and used 0.97 cores, so its one worker thread was the limit.

### Chat

1,000 pairs of accounts send messages of 256 bytes to each other. **The server was the limit.** At the last load of each curve it used 0.94 of 1 core, 1.84 of 2 and 3.73 of 4. The generator was not: with the same settings it delivered 160,000 messages/s in full to a server with 8 worker threads.

![Latency of chat messages against messages per second. A server with 1, 2 and 4 worker threads stops keeping up at 60,000, 100,000 and 160,000 messages per second.](benchmarks/chat.svg)

<details>
<summary>Numbers of this chart</summary>

| Messages per second | Worker threads | Delivered | Skipped | p50 (ms) | p99 (ms) | Server CPU (cores) | Generator CPU (cores) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | 100.0% | 0.0% | 0.20 (0.17 to 0.21) | 0.50 (0.49 to 0.51) | 0.06 (0.06 to 0.06) | 0.09 (0.09 to 0.09) |
| 3,000 | 1 | 100.0% | 0.0% | 0.23 (0.23 to 0.27) | 0.56 (0.45 to 0.60) | 0.11 (0.10 to 0.11) | 0.15 (0.14 to 0.15) |
| 10,000 | 1 | 100.0% | 0.0% | 0.56 (0.50 to 0.69) | 0.95 (0.84 to 1.00) | 0.26 (0.26 to 0.27) | 0.31 (0.28 to 0.31) |
| 20,000 | 1 | 100.0% | 0.0% | 0.93 (0.74 to 1.09) | 1.87 (1.35 to 1.96) | 0.51 (0.51 to 0.51) | 0.49 (0.48 to 0.50) |
| 30,000 | 1 | 100.0% | 0.0% | 1.03 (0.93 to 1.12) | 2.10 (2.05 to 2.21) | 0.74 (0.74 to 0.75) | 0.68 (0.68 to 0.69) |
| 40,000 | 1 | 100.0% | 0.0% | 221.82 (169.73 to 232.32) | 338.69 (211.58 to 358.91) | 0.94 (0.94 to 0.94) | 0.81 (0.81 to 0.82) |
| 60,000 | 1 | 67.2% | 30.3% | - | - | 0.94 (0.94 to 0.94) | 0.82 (0.81 to 0.82) |
| 1,000 | 2 | 100.0% | 0.0% | 0.36 (0.35 to 0.37) | 0.65 (0.65 to 0.67) | 0.13 (0.12 to 0.13) | 0.10 (0.10 to 0.10) |
| 3,000 | 2 | 100.0% | 0.0% | 0.22 (0.20 to 0.23) | 0.47 (0.46 to 0.50) | 0.14 (0.13 to 0.14) | 0.14 (0.13 to 0.14) |
| 10,000 | 2 | 100.0% | 0.0% | 0.43 (0.37 to 0.45) | 0.71 (0.65 to 0.77) | 0.31 (0.31 to 0.31) | 0.30 (0.29 to 0.30) |
| 20,000 | 2 | 100.0% | 0.0% | 0.54 (0.49 to 0.58) | 1.02 (0.93 to 1.08) | 0.57 (0.57 to 0.58) | 0.51 (0.50 to 0.51) |
| 30,000 | 2 | 100.0% | 0.0% | 0.65 (0.60 to 0.74) | 1.12 (1.12 to 1.52) | 0.83 (0.81 to 0.83) | 0.70 (0.67 to 0.70) |
| 40,000 | 2 | 100.0% | 0.0% | 0.84 (0.84 to 0.89) | 1.89 (1.76 to 2.05) | 1.08 (1.08 to 1.08) | 0.84 (0.83 to 0.84) |
| 60,000 | 2 | 100.0% | 0.0% | 0.96 (0.90 to 1.06) | 2.41 (2.40 to 2.62) | 1.57 (1.57 to 1.58) | 1.16 (1.16 to 1.17) |
| 80,000 | 2 | 100.0% | 0.0% | 57.41 (57.41 to 59.36) | 770.56 (520.19 to 785.92) | 1.87 (1.87 to 1.88) | 1.34 (1.33 to 1.35) |
| 100,000 | 2 | 76.9% | 21.4% | - | - | 1.84 (1.84 to 1.84) | 1.29 (1.29 to 1.29) |
| 1,000 | 4 | 100.0% | 0.0% | 0.44 (0.43 to 0.44) | 0.68 (0.67 to 0.68) | 0.16 (0.16 to 0.16) | 0.09 (0.08 to 0.09) |
| 3,000 | 4 | 100.0% | 0.0% | 0.34 (0.34 to 0.36) | 0.65 (0.65 to 0.68) | 0.27 (0.25 to 0.27) | 0.14 (0.13 to 0.14) |
| 10,000 | 4 | 100.0% | 0.0% | 0.31 (0.28 to 0.31) | 0.60 (0.58 to 0.63) | 0.40 (0.40 to 0.41) | 0.31 (0.31 to 0.31) |
| 20,000 | 4 | 100.0% | 0.0% | 0.37 (0.32 to 0.40) | 0.79 (0.71 to 0.85) | 0.67 (0.66 to 0.69) | 0.49 (0.49 to 0.52) |
| 30,000 | 4 | 100.0% | 0.0% | 0.40 (0.32 to 0.47) | 0.95 (0.72 to 1.04) | 0.96 (0.93 to 0.98) | 0.70 (0.67 to 0.71) |
| 40,000 | 4 | 100.0% | 0.0% | 0.52 (0.49 to 0.62) | 1.17 (1.01 to 1.35) | 1.21 (1.20 to 1.24) | 0.83 (0.83 to 0.85) |
| 60,000 | 4 | 100.0% | 0.0% | 0.75 (0.57 to 0.79) | 1.73 (1.46 to 1.82) | 1.74 (1.73 to 1.75) | 1.15 (1.15 to 1.19) |
| 80,000 | 4 | 100.0% | 0.0% | 0.78 (0.78 to 1.07) | 1.86 (1.82 to 2.43) | 2.26 (2.25 to 2.26) | 1.46 (1.45 to 1.48) |
| 100,000 | 4 | 100.0% | 0.0% | 0.86 (0.84 to 0.90) | 2.27 (2.11 to 2.29) | 2.78 (2.76 to 2.79) | 1.77 (1.75 to 1.77) |
| 120,000 | 4 | 100.0% | 0.0% | 0.80 (0.78 to 0.85) | 2.48 (2.32 to 2.48) | 3.28 (3.27 to 3.28) | 2.03 (2.03 to 2.05) |
| 140,000 | 4 | 100.0% | 0.0% | 17.97 (10.45 to 20.50) | 64.48 (43.52 to 92.09) | 3.64 (3.64 to 3.69) | 2.31 (2.28 to 2.35) |
| 160,000 | 4 | 95.5% | 4.5% | - | - | 3.73 (3.72 to 3.74) | 2.47 (2.43 to 2.50) |

</details>

### One room

The room always sends 10,000 copies per second, so a larger room gets fewer messages. **Neither the server nor the generator reached a limit.** Both used less than a quarter of a core. The time grows because the copies of a message leave one after another. 1,000 occupants is the most that the generator allows.

![Latency of messages in one room against its occupants, always with 10,000 copies per second. The time grows from less than 1 ms with 10 occupants to 8 ms with 1,000.](benchmarks/room.svg)

<details>
<summary>Numbers of this chart</summary>

| Occupants | Worker threads | Delivered | Skipped | p50 (ms) | p99 (ms) | Server CPU (cores) | Generator CPU (cores) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 2 | 100.0% | 0.0% | 0.47 (0.46 to 0.56) | 0.83 (0.82 to 0.84) | 0.20 (0.19 to 0.23) | 0.17 (0.16 to 0.18) |
| 20 | 2 | 100.0% | 0.0% | 0.65 (0.61 to 0.70) | 0.97 (0.93 to 1.02) | 0.18 (0.18 to 0.18) | 0.16 (0.16 to 0.16) |
| 50 | 2 | 100.0% | 0.0% | 0.90 (0.85 to 0.91) | 1.19 (1.18 to 1.20) | 0.13 (0.13 to 0.14) | 0.13 (0.13 to 0.13) |
| 100 | 2 | 100.0% | 0.0% | 1.27 (1.24 to 1.27) | 1.51 (1.50 to 1.51) | 0.11 (0.11 to 0.11) | 0.11 (0.11 to 0.11) |
| 200 | 2 | 100.0% | 0.0% | 1.68 (1.67 to 1.70) | 1.99 (1.99 to 2.00) | 0.10 (0.10 to 0.10) | 0.11 (0.11 to 0.11) |
| 500 | 2 | 100.0% | 0.0% | 3.65 (3.62 to 3.69) | 4.53 (4.47 to 4.55) | 0.11 (0.10 to 0.11) | 0.12 (0.11 to 0.12) |
| 1,000 | 2 | 100.0% | 0.0% | 7.92 (7.78 to 8.07) | 9.24 (8.95 to 9.83) | 0.13 (0.13 to 0.13) | 0.13 (0.13 to 0.13) |

</details>

### Personal eventing

10 groups of 20 accounts publish items of 256 bytes, and each item notifies the 20 accounts of its group. **The server was the limit, but not its processor.** It used 1.0 core and the generator 0.3. The database saves one publish after another, and at 1,200 publishes/s it saved between 900 and 990 in each second while about 195 others waited, as the storage metrics of the server show. So at 1,000 publishes/s the queue already grows, and a longer run would not be delivered in full.

![Latency of notifications against publishes per second. The server stops keeping up at 1,200 publishes per second.](benchmarks/pep.svg)

<details>
<summary>Numbers of this chart</summary>

| Publishes per second | Worker threads | Delivered | Skipped | p50 (ms) | p99 (ms) | Server CPU (cores) | Generator CPU (cores) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50 | 2 | 100.0% | 0.0% | 3.27 (3.22 to 3.71) | 5.39 (5.13 to 5.54) | 0.07 (0.07 to 0.08) | 0.04 (0.04 to 0.04) |
| 100 | 2 | 100.0% | 0.0% | 2.49 (2.48 to 2.50) | 4.28 (4.25 to 4.54) | 0.13 (0.13 to 0.14) | 0.07 (0.06 to 0.07) |
| 200 | 2 | 100.0% | 0.0% | 2.07 (2.03 to 2.08) | 3.12 (3.02 to 3.15) | 0.24 (0.23 to 0.25) | 0.11 (0.09 to 0.11) |
| 400 | 2 | 100.0% | 0.0% | 2.04 (2.03 to 2.13) | 5.83 (4.98 to 7.15) | 0.44 (0.44 to 0.45) | 0.15 (0.15 to 0.15) |
| 600 | 2 | 100.0% | 0.0% | 2.06 (2.03 to 2.08) | 7.23 (7.19 to 7.76) | 0.67 (0.66 to 0.68) | 0.20 (0.19 to 0.20) |
| 800 | 2 | 100.0% | 0.0% | 2.53 (2.48 to 2.92) | 13.71 (13.57 to 16.85) | 0.94 (0.90 to 0.94) | 0.26 (0.25 to 0.26) |
| 1,000 | 2 | 100.0% | 0.0% | 460.54 (95.23 to 500.48) | 1,502.21 (611.84 to 1,770.49) | 1.02 (1.01 to 1.11) | 0.30 (0.29 to 0.31) |
| 1,200 | 2 | 32.6% | 0.0% | - | - | 1.02 (1.00 to 1.14) | 0.30 (0.29 to 0.31) |

</details>

### Not covered

The size of messages and rooms with an archive made little difference so far. No workload measures the work of personal eventing when a user comes online.

## Setup

| | |
| --- | --- |
| Rust | 1.101.0, release builds |
| Processor | Intel Core Ultra 9 275HX, 8 performance and 16 efficiency cores, `performance` governor |
| Memory | 32 GB |
| Disk | NVMe SSD, Btrfs with zstd compression on an encrypted volume |
| System | Fedora 44, Linux 7.3.11 |
| Generator | `lonewolfbench` of the change that added these figures, with four driver threads |
| Runs | 3 rounds of all loads. Each run had 5 seconds of warmup and 20 seconds of measurement. |

The server ran with the policy that `lonewolfbench` sets for local servers. The enabled extensions are the ones that are on by default, plus `muc` for the rooms.

## How to repeat it

Use a machine that does nothing else, on mains power. This measures one server, prints the tables and writes the charts to `docs/benchmarks`. It takes about an hour and a half:

```sh
cargo build --release -p lonewolf -p lonewolfbench --locked
python3 -B scripts/run-baselines.py measure \
  --bench target/release/lonewolfbench \
  --server target/release/lonewolf \
  --output ~/lonewolf-benchmarks > tables.md
```

This runs the loads of the first table on two servers in turns, and shows which differences are larger than the spread between the runs. It takes about 40 minutes:

```sh
git worktree add ../lonewolf-old v0.4.5
(cd ../lonewolf-old && cargo build --release -p lonewolf --locked)
python3 -B scripts/run-baselines.py compare \
  --bench target/release/lonewolfbench \
  --baseline ../lonewolf-old/target/release/lonewolf \
  --candidate target/release/lonewolf \
  --baseline-lacks pep \
  --output ~/lonewolf-comparison > comparison.md
```

- `--output` must be on a real disk, because the databases of the servers go there too. In memory, a write would never wait for a disk. Keep its path under 70 characters, because Unix sockets go there and their paths have a limit.
- `--baseline-lacks` names an extension that is on by default and that the older version does not know. The script leaves it out for that server, and skips the loads that need it. Drop the option when both versions have the same extensions.
- After an interruption, the same command continues where it stopped.
- The output directory keeps the complete result of each run. To look closer at two of them, use `lonewolfbench compare`.

## When to update it

Update the figures, the charts and the limits with each minor release, measured on the commit of the release. A patch release does not need it, so a security fix does not wait for it.

The pull request of a minor release also has the comparison with the release before. Measure both versions on the same day and machine. The figures of an older document are no baseline, because the kernel and the compiler change too. A clear slowdown gets its own issue, or a reason in that pull request.
