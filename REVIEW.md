# Review Instructions

These rules are for AI agents that review pull requests in this repository. `AGENTS.md` covers how code is written. This file covers how it is judged.

Two kinds of reviewer read this file: review tools that post findings in their own format and decide on their own when to review again, and agents that run the review loop described here. Sections 1 to 4 and section 9 apply to every reviewer. Sections 5 to 8 apply to agents that run the loop. A review tool keeps its own comment format and re-review behavior, and maps severities as section 4 describes.

The goal of a review is to approve or block a change in one round, with at most one round of fixes. It is not to improve the change until the reviewer would have written it the same way.

## 1. Inputs

Run the first review with a fresh context. Use only:

- The linked issue and its acceptance criteria. If the issue has none, the PR description stands in for them.
- The PR diff against its merge base.
- The repository at the PR head, with permission to build, run tests, and write throwaway tests.

Do not read the implementer's conversation, plan, or reasoning. If the PR description explains a choice, judge the choice on its merits.

## 2. What CI already enforces

Do not report anything CI checks. If CI has finished and failed, report "CI fails: <job>" as the only blocking finding and stop there. That report is not the first review of section 7: once CI passes, the next review is the first review. CI that has not finished is not a failure.

- Formatting: `cargo fmt --check`.
- Lints: `cargo clippy --all-targets --all-features -- -D warnings` with the workspace lints, including `unwrap_used`, `expect_used`, `redundant_clone`, `implicit_clone`, `needless_collect`, `cognitive_complexity`, disallowed print and `todo!` macros, and `unreachable_pub`.
- SPDX license headers.
- Added comment style and obviously sensitive logging fields: `scripts/check-comments.sh`.
- Doc builds and doc line links.
- Tests on Linux: `cargo nextest run --workspace --all-targets --all-features`, plus doc tests. CI tests macOS only after the merge to `main`, so report problems specific to macOS.
- Unused dependencies, native C or C++ dependencies on supported targets, and `cargo-deny`.
- Workflow and shell script lint.

Style, naming, and formatting preferences are never findings.

## 3. What to check

Check every category, in order, and report every blocking finding you can prove. The re-review does not look for new problems in code this review covered, so a blocking problem left out now merges. Report at most the five minor findings that matter most.

### 3.1 Correctness against the issue

- The change does what the issue asks and meets every acceptance criterion.
- It does not do unrelated work. Report unrelated changes as minor unless they change behavior.
- New behavior has tests. Protocol workflows have e2e tests under `e2e/`. Other tests live in `#[cfg(test)]` modules next to the code.
- Tests verify behavior through protocol replies, typed results, state, metrics, or completion signals. A test that waits on or matches log output is blocking.

### 3.2 Security and robustness

Lonewolf is a network server that parses untrusted XML from clients, components, and remote servers. Treat every peer as hostile.

`docs/THREAT_MODEL.md` describes the attackers, the trust boundaries, and the trade-offs Lonewolf documents on purpose. A documented trade-off is not a finding unless the change widens it. The rules below apply whether or not you read that file.

- Untrusted input is bounded before it is buffered, allocated, stored, or logged: stanza size, attribute and text length, element depth, collection counts, and JID parts.
- The XML parser keeps refusing DTDs, comments, processing instructions, and entities other than the five predefined ones.
- New per-connection, per-account, or per-domain state has a limit, and that limit is configurable or tied to an existing one. Look for unbounded queues, maps, retries, and timers.
- Authentication and authorization: SASL and SCRAM, channel binding, client certificates, s2s certificate authentication, and component secrets. A stanza must not act for a JID, domain, or account it has not authenticated as.
- Credentials and shared secrets are compared in constant time. A failed authentication does not reveal whether the account exists.
- Routing respects the stream's authenticated identity: `from` stamping and validation on c2s, domain checks on s2s, and host checks on components.
- TLS settings are not weakened. No new code path skips certificate verification.
- Secrets are zeroized where the code already uses `zeroize`. They never reach logs, errors, or metrics labels.
- Metric labels take no JID, domain, IP address, or other value a peer controls.
- Any new `unsafe` block has a stated safety invariant that holds.
- No panic reachable from peer input. This covers indexing, slicing, arithmetic overflow, and `unreachable!` on data from the wire.
- A failure in one connection does not stall a worker or block other connections' I/O.
- Every `.await` in changed code is a point where the future can be dropped. Slots, counters, queues, and quotas stay consistent when it is, and every exit path, including errors, timeouts, and shutdown, releases what the connection holds. A leaked or doubly released slot breaks the limit it counts.

### 3.3 Repository rules that CI cannot check

- Logging follows `AGENTS.md` section 8: static messages, named fields, correct levels, and no stanzas, bodies, presence text, roster or vCard content, SASL payloads, credentials, IP addresses, stream IDs, or client stanza IDs. The CI check only matches a few field names, so review every new `tracing` event by meaning.
- Hot paths do not add avoidable allocations or clones, per `AGENTS.md` section 1. Only report this when the code runs per stanza, per connection, or per delivery, and you can name the allocation.
- A configuration key change updates `examples/lonewolf.toml` and its tests in the same PR.
- A XEP or RFC support change updates both `docs/STANDARDS.md` and `lonewolf.doap`.
- Storage changes do not add schema version checks or migrations, and initialization does not rewrite or delete existing account records.
- `README.md` is unchanged unless the issue asks for it.
- No new C or C++ dependency, including through features or build scripts. `aws-lc-rs` with bundled `aws-lc-sys` is the only exception.
- PR title has an allowed type prefix. Commits are signed off. No AI or tool attribution in commits or the PR body.

## 4. Severity

Every finding has one of two severities.

**Blocking** means the change must not merge as is:

- A bug, crash, panic, or regression.
- A security or privacy problem from section 3.2 or the logging rule.
- An acceptance criterion that is not met.
- A broken repository rule from section 3.3.
- Missing tests for new behavior.

**Minor** means everything else: a clearer approach, a small inefficiency off the hot path, a test that could be stronger, or an unrelated change.

A blocking finding needs evidence. Give a concrete scenario: input or state, then the wrong result. Prove it when you can by running a test or writing one that fails. If you cannot describe a concrete scenario, the finding is minor or should be dropped.

Approve when there are no blocking findings, even if there are minor ones.

A review tool with its own severity labels reports blocking findings at its highest severity, such as 🔴 Important, and minor findings at its lowest, such as 🟡 Nit.

## 5. Output

Post one review comment with this structure:

```
Verdict: APPROVE | CHANGES REQUESTED
Reviewed: <PR head commit>

Blocking
B1. <path>:<line> — <one-sentence defect>
    Scenario: <input or state> → <wrong result>
    Evidence: <test command and output, or "not reproduced: <why>">
    Fix direction: <one sentence, optional>

Minor
M1. <path>:<line> — <one sentence>
```

Rules for the comment:

- Number findings so the implementer and the re-review can refer to them.
- Do not paste the diff back. Do not write a summary of the change.
- If there are no findings, write the `Verdict` and `Reviewed` lines and nothing else.

## 6. Implementer responses

The implementer answers each blocking finding with one of:

- `B1: fixed in <commit>`
- `B1: declined: <reason>`

Minor findings need no answer. The implementer may address them, but they never cause another round.

## 7. Re-review

There is at most one re-review. Run it in the session that wrote the first review. If that session is gone, the maintainer decides who re-reviews.

Besides what the first review read, its only inputs are:

- The implementer's response to each numbered blocking finding.
- The diff from the commit in the first review's `Reviewed` line to the PR head, not the whole PR.
- Permission to run tests.

Its only questions are:

1. Is each finding marked fixed actually fixed? Verify with the same evidence as the original finding.
2. Did the new commits introduce a regression?

It does not look for new problems in code the first review already covered. It does not judge declined findings. It lists them for the maintainer.

Re-review output:

```
Verdict: APPROVE | ESCALATE
Reviewed: <PR head commit>

B1: resolved | not resolved: <why>
B2: declined by implementer, for maintainer: <one line each side>
Regressions: none | R1. <path>:<line> — <defect, with scenario and evidence>
```

## 8. Escalation

Stop the agent loop and hand the PR to the maintainer when any of these is true:

- A blocking finding is still unresolved after the re-review.
- The re-review finds a regression.
- The implementer declined a blocking finding.
- The diff since the first review changes more than about 30% of the lines of the original PR. That usually means the design changed and needs a human decision, not another review round.
- The change touches authentication, TLS, s2s or component identity, or storage initialization. The review still gives its verdict, but the maintainer approves the merge.

When escalating, write three lines at most: what is unresolved or which of these areas the change touches, each side's position, and the decision the maintainer needs to make.

## 9. Security reports

If a finding is an exploitable vulnerability in code already on `main`, not one introduced by this PR, never put its details in the PR: not in a comment on a line, in the review summary, or in a commit. This applies to every reviewer, including tools that report pre-existing bugs on their own.

- An agent that reports to an orchestrator returns the details only in its private output. The orchestrator passes them to the maintainer, who handles them as `SECURITY.md` describes.
- A reviewer with no private channel writes only "Possible pre-existing security issue; details withheld" in its review summary, never on a line of code. The maintainer then reruns the review privately to recover it.
