# Interoperability tests

The test target `e2e_interop` runs Lonewolf against software from other projects. Its tests need programs that the workspace does not provide, so every one of them is ignored by default. `cargo test --workspace` builds them and does not run them. The workflow [`interop.yml`](../../../.github/workflows/interop.yml) runs them every night and on demand.

## XMPP Interop Testing suite

`interop_suite_passes_for_xep_0045` runs the XEP-0045 tests of the [XMPP Interop Testing](https://xmpp-interop-testing.github.io/) suite, which drives the server with the Smack client library. The test starts Lonewolf with an empty store, creates three accounts with random passwords, and runs the suite over STARTTLS.

You need Java 11 or later and the JAR of the suite release that `interop.yml` pins. Download `smack-sint-server-extensions-<version>-jar-with-dependencies.jar` from the [releases](https://github.com/XMPP-Interop-Testing/smack-sint-server-extensions/releases) and compare its SHA-256 with the one in the workflow. Then run:

```sh
LONEWOLF_INTEROP_SUITE_JAR=/path/to/suite.jar \
  cargo nextest run -p lonewolf --test e2e_interop --run-ignored only -E 'test(interop_suite)' --no-capture
```

| Variable | Meaning |
| --- | --- |
| `LONEWOLF_INTEROP_SUITE_JAR` | Absolute path of the suite's JAR. Required. |
| `LONEWOLF_INTEROP_LOG_DIR` | Absolute path of the directory for the results. Use a new one for each run. By default, the test uses a temporary directory and keeps it only when the run fails. |

The results are:

- `summary.md`: the counts, and every result that makes the run fail
- `test-results.xml`: the JUnit report
- `suite.log`: the output of the suite
- `server.log`: the log of Lonewolf
- `<class>/<test>/log`: the XMPP traffic of one test

The traffic logs hold the SASL exchanges of the test accounts. The accounts end with the run.

The suite fixes two parts of the setup:

- It connects to port 5222 when it gets a server address, so that port must be free on `127.0.0.1`.
- It accepts any certificate. The Smack version of release 1.8.0 drops the pin of `sinttest.serviceTlsPin` before it connects.

### Disabled tests

A failed test and a test that cannot run both fail the run. To disable one, add an entry to [`suite-disabled-tests.toml`](suite-disabled-tests.toml) with its name, an outcome and a reason:

| Outcome | Use it when | Reason |
| --- | --- | --- |
| `defect` | Lonewolf is wrong. | The number of the issue. Remove the entry with the fix. |
| `limit` | Lonewolf departs from the test on purpose. | The sentence of [`STANDARDS.md`](../../../docs/STANDARDS.md) that says so. |
| `suite` | The test asks for something that the XEP does not require. | The section of the XEP that shows it. |

The run also fails when an entry has no reason, names a test that the suite does not have, or names a test that passes. It fails too when the suite does not report as many tests as `SUITE_TESTS` in `interop.yml` says, so that no test goes missing unnoticed.

A disabled test still runs, and only its result is ignored. The harness does not use the suite's own `sinttest.disabledTests`, because release 1.8.0 skips every test of a class when that setting names one of them.

### A new suite version

Change `SUITE_VERSION`, `SUITE_SHA256` and `SUITE_TESTS` in `interop.yml`. `SUITE_TESTS` is the number of XEP-0045 tests in the release, and a local run reads it from there too. Compute the checksum from the downloaded JAR, and compare it with the digest that GitHub shows for the release file. Then run the suite, and check that each entry of the disabled tests still has a true reason.

## Prosody and ejabberd

The tests `prosody_*` and `ejabberd_*` run Lonewolf and the other server side by side, and check rooms across federation in both directions. The other server runs in a container that the harness starts and removes. Both servers trust one test CA, sign in to each other with SASL EXTERNAL, and refuse any other certificate.

You need Docker, or Podman 5.4 or later, and the images that [`peers.toml`](peers.toml) pins. The harness never pulls an image. From the root of the repository, pull both with:

```sh
python3 -c 'import tomllib; [print(p["image"] + "@" + p["digest"]) for p in tomllib.load(open("e2e/server/interop/peers.toml", "rb")).values()]' \
  | xargs -n 1 docker pull
```

Both images are public. If a registry answers `denied`, log out of it, because a stored login that is no longer valid stops the pull.

Then run:

```sh
LONEWOLF_INTEROP_RUNTIME=docker \
  cargo nextest run -p lonewolf --test e2e_interop --run-ignored only -E 'test(prosody_) | test(ejabberd_)'
```

| Variable | Meaning |
| --- | --- |
| `LONEWOLF_INTEROP_RUNTIME` | `docker` or `podman`. Required. |
| `LONEWOLF_INTEROP_LOG_DIR` | Absolute path of the directory for the logs. By default, each test uses a temporary directory and keeps it only when the test fails. |

Each test writes `server.log`, the log of Lonewolf, `peer.log`, the log of the container, and `version.txt`, the version that the peer reports.

The setup uses these ports:

- The peer looks for other servers on port 5269, so Lonewolf listens there, on the address that the container has for this computer. With Docker, this is the address of the default bridge, such as `172.17.0.1`. If the runtime translates that address, as Podman without root does, Lonewolf listens on every address of the computer while a test runs.
- Port 5269 must be free on that address, and a firewall must let the container connect to it. Only one of these tests can run at a time, which `.config/nextest.toml` ensures.
- The client port 5222 and the server port 5269 of the peer are published on free ports of `127.0.0.1`.

The peer gets the names of Lonewolf from its hosts file and has no DNS server. Lonewolf finds the peer through `s2s.routes`.

A test that is killed can leave its container behind. Each one has a name that starts with `lonewolf-interop-`. List them with `docker ps --all --filter name=lonewolf-interop-`, and remove them with `docker rm --force --volumes <name>`. With Podman, write `podman` in place of `docker` in all these commands.

### Differences between the peers

A scenario is one function that both peers share. It accepts a difference only when XEP-0045 allows it, or when it is the peer that breaks the XEP. A comment in the scenario names the section. If Lonewolf is wrong, open an issue and do not change the scenario.

### A new release of a peer

Change `tag` and `digest` in `peers.toml`. To get the digest of a tag, run `docker buildx imagetools inspect <image>:<tag>` and take the first `Digest`, which covers every platform. Pull the image, run the scenarios, and check that each comment about the peer is still true.

## Adding a peer

For another XMPP server, add a variant to `Peer` in [`peer.rs`](peer.rs), an entry to `peers.toml`, a configuration file, and a test for each scenario in [`rooms.rs`](rooms.rs). Then add its name to the matrix in `interop.yml`.

For other software, add a module next to `suite.rs`, declare it in [`interop.rs`](../interop.rs), and give each test an `#[ignore]` reason that names what it needs. Start Lonewolf with the process fixture, take the path of the program from an environment variable, and fail with a message that says how to get it. Add a job to `interop.yml` that runs the tests by name.
