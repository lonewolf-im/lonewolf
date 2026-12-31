import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from xml.etree import ElementTree

SCRIPTS = Path(__file__).resolve().parents[1]


class RustDiffTest(unittest.TestCase):
    def test_checks_added_comments_and_event_arguments(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            def git(*args):
                subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)

            git("init", "-q")
            source = root / "example file.rs"
            source.write_text('// --- pre-existing\nfn example() {\n    info!(\n    );\n}\n')
            git("add", ".")
            git("-c", "user.name=Test", "-c", "user.email=test@example.org",
                "commit", "--no-gpg-sign", "--signoff", "-qm", "baseline")
            source.write_text('''// --- pre-existing
fn example() {
    info!(
        target: "api",
        safe_field = "{field value}",
        token = %credential,
        r#"request {id}"#,
    );
    let sample = r#"// FIXME — ... "#;
    tracing::debug!(safe = method("body"), "{{escaped}} \\u{2665}");
    /* This function narrates */
    // TODO #901
    // FIXME
    // ===
    /** Avoid an ellipsis… */
    // Now the external constraint holds.
}
#[cfg(test)]
mod unit {
    // Arrange
    // Here we check
    // Heading — detail
    fn run() {
        other_macro! { tracing::warn!(?payload, "failure {}"); }
    }
}
''')
            result = subprocess.run([sys.executable, SCRIPTS / "check-rust-diff.py", "HEAD"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            rows = [(int(line.split(":")[1]), line.split(":")[2].strip())
                    for line in result.stdout.splitlines() if line.startswith("example file.rs:")]
            self.assertEqual(rows, [(6, "warning"), (7, "error"), (11, "error"),
                                    (13, "error"), (14, "error"), (15, "error"),
                                    (20, "error"), (21, "error"), (22, "error"),
                                    (24, "error"), (24, "warning")])

            source.write_text('fn example() { tracing::info!(%token, "request"); }\n')
            result = subprocess.run([sys.executable, SCRIPTS / "check-rust-diff.py", "HEAD"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("warning: review log field token", result.stdout)

    def test_e2e_sources_reject_test_step_comments(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            def git(*args):
                subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)

            git("init", "-q")
            git("-c", "user.name=Test", "-c", "user.email=test@example.org",
                "commit", "--no-gpg-sign", "--signoff", "--allow-empty", "-qm", "baseline")
            for name in ("e2e", "src"):
                (root / name).mkdir()
                (root / name / "flow.rs").write_text("fn flow() {\n    // Now connect\n}\n")
            git("add", ".")
            result = subprocess.run([sys.executable, SCRIPTS / "check-rust-diff.py", "HEAD"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stdout.splitlines(), ["e2e/flow.rs:2: error: test step comment"])


class DocLinksTest(unittest.TestCase):
    def test_rust_line_links_must_land_on_a_function(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "src").mkdir()
            (root / "src" / "flows.rs").write_text("#[test]\nfn flow() {}\n    pub(crate) async fn helper() {}\n")
            (root / "notes.txt").write_text("one\n")
            (root / "docs").mkdir()
            (root / "docs" / "guide.md").write_text(
                "[Flow](../src/flows.rs#L2) [Helper](../src/flows.rs#L3) [Text](../notes.txt#L1)\n"
                "[Attribute](../src/flows.rs#L1) [Past](../src/flows.rs#L9) [Gone](../src/gone.rs#L1)\n"
            )
            result = subprocess.run([sys.executable, SCRIPTS / "check-doc-links.py", "docs/guide.md"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stderr.splitlines(), [
                "docs/guide.md:2: ../src/flows.rs#L1: not a function declaration",
                "docs/guide.md:2: ../src/flows.rs#L9: line out of range",
                "docs/guide.md:2: ../src/gone.rs#L1: missing file",
            ])


class ModulePathsTest(unittest.TestCase):
    def test_path_attributes_fail_but_comments_strings_and_other_attributes_pass(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "lib.rs").write_text(
                '// #[path = "comment.rs"]\n'
                'const TEXT: &str = "#[path = \\"string.rs\\"]";\n'
                '#[cfg(test)]\n'
                '#[path = "tests/lib.rs"]\n'
                'mod tests;\n'
                '#[doc = "path"]\n'
                'mod inline {\n'
                '    #[path="nested.rs"] mod nested;\n'
                '}\n'
            )
            result = subprocess.run([sys.executable, SCRIPTS / "check-module-paths.py", "lib.rs"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual([line.split(": ")[0] for line in result.stderr.splitlines()],
                             ["lib.rs:4", "lib.rs:8"])


class NativeDependenciesTest(unittest.TestCase):
    def test_only_enabled_native_build_edges_and_links_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            def package(name, manifest):
                directory = root / name
                (directory / "src").mkdir(parents=True)
                (directory / "src/lib.rs").touch()
                (directory / "Cargo.toml").write_text(
                    f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2024"\n{manifest}'
                )
                return directory

            package("cc", "")
            package("linked", 'links="fixture"\n').joinpath("build.rs").write_text("fn main() {}")
            package("unused", '[build-dependencies]\ncc={path="../cc"}\n').joinpath("build.rs").touch()
            package("builder", '[target.\'cfg(target_os = "macos")\'.build-dependencies]\n'
                    'compiler={package="cc",path="../cc"}\n').joinpath("build.rs").write_text("fn main() {}")
            optional = package("optional", 'links="optional"\n[features]\nstd=[]\n')
            (optional / "build.rs").touch()
            package("weak", '[dependencies]\nbackend={package="optional",path="../optional",optional=true}\n'
                    '[features]\ndefault=["backend?/std"]\nenable=["dep:backend"]\n')
            app = package("app", '[workspace]\n[dependencies]\nbuilder={path="../builder"}\n'
                          'weak={path="../weak"}\n'
                          'linked={path="../linked"}\n[target.\'cfg(loom)\'.dependencies]\n'
                          'unused={path="../unused"}\n')
            (app / "deny.toml").write_text(
                '[graph]\ntargets=["x86_64-unknown-linux-gnu","aarch64-apple-darwin"]\n')
            subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=app, check=True,
                           capture_output=True)
            result = subprocess.run([sys.executable, SCRIPTS / "check-native-dependencies.py"],
                                    cwd=app, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            lines = result.stderr.splitlines()
            self.assertEqual(len(lines), 3, lines)
            self.assertTrue(any("aarch64-apple-darwin:" in s and "build tools=cc" in s for s in lines))
            self.assertEqual(sum("links='fixture'" in s for s in lines), 2)

            manifest = app / "Cargo.toml"
            manifest.write_text(manifest.read_text().replace('path="../weak"', 'path="../weak",features=["enable"]'))
            result = subprocess.run([sys.executable, SCRIPTS / "check-native-dependencies.py"],
                                    cwd=app, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr.count("links='optional'"), 2, result.stderr)


class PrPolicyTest(unittest.TestCase):
    def test_checks_title_sign_off_and_attribution(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            def git(*args, author="Dev <dev@example.org>", committer=None):
                name, email = author[:-1].split(" <")
                cname, cemail = (committer or author)[:-1].split(" <")
                env = {**os.environ, "GIT_AUTHOR_NAME": name, "GIT_AUTHOR_EMAIL": email,
                       "GIT_COMMITTER_NAME": cname, "GIT_COMMITTER_EMAIL": cemail}
                return subprocess.run(["git", *args], cwd=root, env=env, check=True,
                                      capture_output=True, text=True).stdout.strip()
            def commit(message, **identity):
                git("commit", "--no-gpg-sign", "--allow-empty", "-qm", message, **identity)
                return git("rev-parse", "--short=12", "HEAD")

            git("init", "-q", "-b", "main")
            base = commit("baseline")
            commit("feat: signed\n\nSigned-off-by: Dev <dev@example.org>")
            unsigned = commit("feat: unsigned")
            attributed = commit("feat: assisted\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n"
                                "Signed-off-by: Dev <dev@example.org>")
            commit("feat: paired\n\nCo-Authored-By: Claude Dupont <claude@example.org>\n"
                   "Signed-off-by: Dev <dev@example.org>")
            commit("chore: bump\n\nSigned-off-by: dependabot[bot] <support@github.com>",
                   author="dependabot[bot] <1+dependabot[bot]@users.noreply.github.com>",
                   committer="GitHub <noreply@github.com>")
            commit("fix: web edit\n\nSigned-off-by: Dev <dev@example.org>", committer="GitHub <noreply@github.com>")
            impostor = commit("fix: other\n\nSigned-off-by: Other <other@example.org>")
            git("switch", "-qc", "side", base)
            commit("test: side\n\nSigned-off-by: Dev <dev@example.org>")
            git("switch", "-q", "main")
            git("merge", "--no-ff", "--no-gpg-sign", "-qm", "Merge branch side", "side")

            def run(title, body):
                return subprocess.run([sys.executable, SCRIPTS / "check-pr-policy.py", base, "HEAD"],
                                      cwd=root, capture_output=True, text=True,
                                      env={**os.environ, "PR_TITLE": title, "PR_BODY": body})

            result = run("Add rooms", "Summary.\n\nMade with [Cursor](https://cursor.com)")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stderr.splitlines(), [
                "PR title: start with one of feat, fix, refactor, perf, chore, docs, test, style followed by ': '",
                "PR description: remove AI or tool attribution",
                f"commit {impostor}: add a Signed-off-by trailer that matches its author or committer",
                f"commit {attributed}: remove AI or tool attribution",
                f"commit {unsigned}: add a Signed-off-by trailer that matches its author or committer",
            ])

            git("reset", "-q", "--hard", base)
            commit("feat: rooms\n\nSigned-off-by: Dev <dev@example.org>")
            result = run("feat: add rooms", "Rooms generated by the fixture builder.")
            self.assertEqual(result.returncode, 0, result.stderr)


class StandardsTest(unittest.TestCase):
    def test_doap_must_match_the_standards_reference(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "docs").mkdir()
            (root / "docs/STANDARDS.md").write_text(
                "| Specification | Notes |\n| --- | --- |\n"
                "| [XEP-0001: One, Two, 1.0](https://example.org) | |\n"
                "| [XEP-0002: Second, 2.0 (2024-01-01)](https://example.org) | |\n"
                "| [XEP-0003: Third, 1.1](https://example.org) | |\n"
                "| [XEP-0005: Fifth, 0.1.0](https://example.org) | |\n"
                "| [XEP-0006: Sixth, 1.0](https://example.org) | |\n"
                "| [XEP-0007: Seventh, 1.0](https://example.org) | |\n"
                + "| " + "a" * 196 + " |\n"
                + "| " + "a" * 197 + " |\n"
                + "| [a](https://example.org/" + "a" * 200 + ") | [a][" + "a" * 200 + "] |\n"
                + "\n" + "a" * 300 + "\n"
                + "\n" + "a" * 301 + "\n"
                + "\n[a]: https://example.org/" + "a" * 300 + "\n"
            )
            def xep(number, version, since, note):
                since = f"<xmpp:since>{since}</xmpp:since>" if since else ""
                return (f'<implements><xmpp:SupportedXep><xmpp:xep rdf:resource="https://xmpp.org/extensions/'
                        f'xep-{number}.html"/><xmpp:version>{version}</xmpp:version>{since}'
                        f'<xmpp:note>{note}</xmpp:note></xmpp:SupportedXep></implements>')
            (root / "lonewolf.doap").write_text(
                '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" '
                'xmlns:xmpp="https://linkmauve.fr/ns/xmpp-doap#" xmlns="http://usefulinc.com/ns/doap#">'
                "<Project><release><Version><revision>0.1.0</revision></Version></release>"
                + xep("0001", "1.0", "0.1.0", "Federation is not in a release yet.")
                + xep("0002", "2.1", None, "Partial.")
                + xep("0003", "1.1", "0.2.0", "Not in a release yet.")
                + xep("0004", "1.0", None, "Not in a release yet.")
                + xep("0006", "1.0", "0.1.0", "a\n  " * 249 + "aa")
                + xep("0007", "1.0", "0.1.0", "a\n  " * 249 + "aaa")
                + "</Project></rdf:RDF>"
            )
            result = subprocess.run([sys.executable, SCRIPTS / "check-standards.py"],
                                    cwd=root, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stderr.splitlines(), [
                "docs/STANDARDS.md:10: the table row has 201 characters without link targets, more than 200",
                "docs/STANDARDS.md:15: the line has 301 characters without link targets, more than 300",
                "XEP-0005: listed in docs/STANDARDS.md but not in lonewolf.doap",
                "XEP-0004: listed in lonewolf.doap but not in docs/STANDARDS.md",
                "XEP-0002: version 2.1 in lonewolf.doap differs from 2.0 in docs/STANDARDS.md",
                "XEP-0002: without since, the note in lonewolf.doap must end with 'Not in a release yet.'",
                "XEP-0003: since 0.2.0 contradicts 'Not in a release yet.' in lonewolf.doap",
                "XEP-0003: since 0.2.0 is not a release in lonewolf.doap",
                "XEP-0007: the note in lonewolf.doap has 501 characters, more than 500",
            ])


class BaselinesTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        for server in ("old", "new"):
            (self.root / server).write_text(server)
        self.bench = self.root / "bench"
        self.bench.write_text(f"""#!{sys.executable}
import json, os, sys, tomllib
from pathlib import Path
config, output = map(Path, sys.argv[3::2])
settings = tomllib.loads(config.read_text())
target, scenario = settings["target"], settings["scenario"]
kind, server = scenario["kind"], Path(target["server_binary"]).name
assert "roster" in target["extensions"] and ("pep" in target["extensions"]) == (server == "new"), target
assert ("muc" in target["extensions"]) == (kind == "rooms"), target
assert Path(os.environ["TMPDIR"]) == output.parent
label, _, number = output.name.removesuffix("-repeated").rpartition("-")
number, repeated = int(number), output.name.endswith("-repeated")
rate = scenario.get("rate_per_second", 0)
limits = dict(messages_1=30_000, messages_2=60_000, messages_4=120_000, pep_2=800, churn_1=2_500)
limits.update(json.loads(os.environ["LIMITS"]))
passed = rate <= limits.get(f"{{kind}}_{{target['server_workers']}}", rate) and (repeated or (kind, number) != ("idle", 2))
status, code = ("passed", 0) if passed else ("degraded", 3)
if (output.parent / "stop").exists() and output.name == "pep-100-2":
    status, code = "interrupted", 130
latency = dict(p50_us=1000 * number + (500 if server == "old" else 0), p99_us=9000 if server == "new" else 6000)
output.mkdir()
(output / "result.json").write_text(json.dumps(dict(
    status=status,
    target=dict(server_build=dict(version="1.0", commit=server)),
    counters=dict(planned=100, received_on_time=100 if passed else 90, skipped_scheduler=0, skipped_in_flight=0 if passed else 7),
    latencies=dict() if kind == "idle" else dict(
        login_connect_to_bound=latency if kind == "churn" else dict(p50_us=None, p99_us=None),
        message_write_start_to_receive=dict(p50_us=None, p99_us=None) if kind == "churn" else latency),
    telemetry=dict(
        generator=dict(cpu_average_cores=dict(value=0.5)),
        server=dict(
            incremental_rss_per_connection_bytes=dict(value=2048 if kind == "idle" else None),
            rss_peak_bytes=dict(value=number * 1024 * 1024),
            cpu_average_cores=dict(value=0.25))),
)))
sys.exit(code)
""")
        self.bench.chmod(0o700)

    def run_script(self, command, *options, **limits):
        result = subprocess.run([sys.executable, "-B", SCRIPTS / "run-baselines.py", command, "--bench", self.bench,
                                 "--output", self.root / command, *options], capture_output=True, text=True,
                                env={**os.environ, "LIMITS": json.dumps(limits)})
        return result, result.stderr.replace(":", "").split()

    def measure(self, rounds=2, **limits):
        return self.run_script("measure", "--server", self.root / "new", "--rounds", str(rounds),
                               "--images", self.root / "images", **limits)

    def test_a_measurement_continues_and_each_curve_ends_at_its_limit(self):
        stop = self.root / "measure/stop"
        stop.parent.mkdir()
        stop.touch()
        result, runs = self.measure()
        self.assertEqual((result.returncode, result.stdout), (1, ""))
        self.assertTrue(result.stderr.endswith("pep-100-2: Repeat the command to continue.\n"), result.stderr)
        self.assertEqual(runs[:7], ["chat-1-1000-1", "chat-1-3000-1", "chat-1-10000-1", "chat-1-20000-1", "chat-1-30000-1",
                                    "chat-1-40000-1", "chat-1-40000-1-repeated"])
        self.assertEqual(runs[7], "chat-2-1000-1")

        stop.unlink()
        result, runs = self.measure()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(runs[:2], ["pep-100-2", "pep-200-2"])
        self.assertEqual(runs[-2:], ["idle-10000-2", "idle-10000-2-repeated"])
        for row in (
            "| Load | p50 (ms) | p99 (ms) | Server CPU (cores) | Server memory |",
            "| --- | ---: | ---: | ---: | ---: |",
            "| Chat: 20,000 messages/s, 1,000 pairs | 1.50 (1.00 to 2.00) | 9.00 (9.00 to 9.00) | 0.25 (0.25 to 0.25) "
            "| 1.5 (1.0 to 2.0) MiB |",
            "| Highest login rate: 2,500 logins/s, one worker thread | 1.50 (1.00 to 2.00) | 9.00 (9.00 to 9.00) "
            "| 0.25 (0.25 to 0.25) | 1.5 (1.0 to 2.0) MiB |",
            "| Idle connections: 10,000 connections | - | - | 0.25 (0.25 to 0.25) | 2.0 (2.0 to 2.0) KiB for each connection |",
            "| Messages per second | Worker threads | Delivered | Skipped | p50 (ms) | p99 (ms) | Server CPU (cores) "
            "| Generator CPU (cores) |",
            "| 60,000 | 2 | 100.0% | 0.0% | 1.50 (1.00 to 2.00) | 9.00 (9.00 to 9.00) | 0.25 (0.25 to 0.25) | 0.50 (0.50 to 0.50) |",
            "| 80,000 | 2 | 90.0% | 7.0% | - | - | 0.25 (0.25 to 0.25) | 0.50 (0.50 to 0.50) |",
        ):
            self.assertIn(row, result.stdout.splitlines())
        for name, points, ends in (("chat", 5 + 7 + 10, ["1 thread", "2", "4"]), ("room", 7, []), ("pep", 6, ["1,000"])):
            image = ElementTree.parse(self.root / f"images/{name}.svg").getroot()
            self.assertEqual(len(image.findall(".//{*}circle")), 2 * points, name)
            self.assertEqual([text.text for text in image.findall("{*}text[@class='name']")], [*ends, "p50", "p99"])

        (self.root / "new").write_text("newer")
        result, runs = self.measure()
        self.assertEqual(result.returncode, 1)
        self.assertIn("chat-1-1000.toml is from another program or load.", result.stderr)

    def test_every_curve_has_a_name_inside_the_image(self):
        for one, two, four, strip in (
            (30_000, 60_000, 160_000, "First load not delivered in full, if any:"),
            (160_000, 160_000, 160_000, "Every load was delivered in full."),
            (100_000, 100_000, 100_000, "First load not delivered in full:"),
            (100_000, 120_000, 160_000, "First load not delivered in full, if any:"),
            (10_000, 30_000, 60_000, "First load not delivered in full:"),
        ):
            with self.subTest(one=one, two=two, four=four):
                shutil.rmtree(self.root / "measure", ignore_errors=True)
                result, _ = self.measure(rounds=1, messages_1=one, messages_2=two, messages_4=four)
                self.assertEqual(result.returncode, 0, result.stderr)
                image = ElementTree.parse(self.root / "images/chat.svg").getroot()
                texts = image.findall("{*}text")
                last = max(float(dot.get("cx")) for dot in image.findall(".//{*}circle"))
                self.assertIn(strip, [text.text for text in texts])
                boxes = {}
                for text in texts:
                    width = 7 * len(text.text)
                    left = float(text.get("x")) - width * {"start": 0, "middle": 0.5, "end": 1}[text.get("text-anchor")]
                    self.assertTrue(0 <= left and left + width <= 800, text.text)
                    if text.get("class") == "name":
                        self.assertTrue(left > last or text.get("text-anchor") != "start", text.text)
                        boxes[text.text] = left, left + width, float(text.get("y"))
                self.assertEqual(sorted(boxes), ["1 thread", "2", "4", "p50", "p99"])
                for (name, (left, right, down)), (other, (start, end, height)) in itertools.combinations(boxes.items(), 2):
                    self.assertTrue(right <= start or end <= left or abs(down - height) >= 13, (name, other))

    def test_a_curve_without_a_load_in_full_leaves_no_chart_but_the_tables(self):
        (self.root / "images").mkdir()
        (self.root / "images/pep.svg").write_text("older chart")
        result, _ = self.measure(rounds=1, pep_2=40)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.endswith("""
| 50 | 2 | 90.0% | 7.0% | - | - | 0.25 (0.25 to 0.25) | 0.50 (0.50 to 0.50) |

There is no pep.svg, because a curve has no load that was delivered in full.

"""), result.stdout)
        self.assertEqual(sorted(image.name for image in (self.root / "images").iterdir()), ["chat.svg", "room.svg"])

    def test_two_servers_take_turns_and_only_clear_differences_are_shown(self):
        servers = ["--baseline", self.root / "old", "--candidate", self.root / "new", "--baseline-lacks", "pep"]
        result, runs = self.run_script("compare", *servers, "--rounds", "2")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(runs[:2], ["chat-2-20000-baseline-1", "chat-2-20000-candidate-1"])
        self.assertEqual(runs[-4:], ["idle-10000-candidate-2", "idle-10000-candidate-2-repeated",
                                     "idle-10000-baseline-2", "idle-10000-baseline-2-repeated"])
        self.assertNotIn("Highest login rate", result.stdout)
        chat, *_, eventing, avatars, logins, idle = result.stdout.split("### ")[1:]
        self.assertEqual(chat, """Chat: 20,000 messages/s, 1,000 pairs

|  | 1.0 (old) | 1.0 (new) | Change |
| --- | ---: | ---: | ---: |
| p50 (ms) | 2.00 (1.50 to 2.50) | 1.50 (1.00 to 2.00) | - |
| p99 (ms) | 6.00 (6.00 to 6.00) | 9.00 (9.00 to 9.00) | +50.0% |
| Server CPU (cores) | 0.25 (0.25 to 0.25) | 0.25 (0.25 to 0.25) | - |
| Generator CPU (cores) | 0.50 (0.50 to 0.50) | 0.50 (0.50 to 0.50) | - |
| Peak memory | 1.5 (1.0 to 2.0) MiB | 1.5 (1.0 to 2.0) MiB | - |

""")
        self.assertIn("|  | 1.0 (new) |\n", eventing)
        self.assertNotIn("p50", idle)

        result, _ = self.run_script("compare", *servers, "--rounds", "1")
        self.assertIn("| p99 (ms) | 6.00 (6.00 to 6.00) | 9.00 (9.00 to 9.00) | - |\n", result.stdout)
