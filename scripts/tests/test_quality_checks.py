import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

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
    def test_servers_take_turns_and_only_clear_differences_are_shown(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            examples = root / "examples"
            examples.mkdir()
            local = '[target]\nmode = "local"\n'
            (examples / "idle.toml").write_text(local + '[scenario]\nkind = "idle"\nconnections = 2\n')
            (examples / "pep.toml").write_text(local + 'extensions = ["pep", "muc"]\n[scenario]\nkind = "pep"\n')
            (examples / "remote.toml").write_text('[target]\nmode = "remote"\n')
            bench = root / "bench"
            bench.write_text(f"""#!{sys.executable}
import json, os, sys, tomllib
from pathlib import Path
config, server, output = map(Path, sys.argv[3::2])
extensions = tomllib.loads(config.read_text())["target"]["extensions"]
assert "roster" in extensions and ("pep" in extensions) == (server.name == "new"), extensions
assert ("muc" in extensions) == config.name.startswith("pep"), extensions
assert Path(os.environ["TMPDIR"]) == output.parent
workload, side, number, *repeated = output.name.split("-")
passed = side == "baseline" and number != "2" or workload == "idle" and (side == "candidate" or bool(repeated))
if workload == "pep" and number == "2":
    sys.exit(1)
memory = int(number) ** 2 + (10 if side == "candidate" else 0) + (100 if not passed else 0)
output.mkdir()
(output / "result.json").write_text(json.dumps(dict(
    status="passed" if passed else "degraded",
    target=dict(server_build=dict(version="1.0", commit=server.name)),
    telemetry=dict(server=dict(
        incremental_rss_per_connection_bytes=dict(value=4096 if side == "baseline" else 3072),
        rss_peak_bytes=dict(value=memory * 1024 * 1024),
        cpu_average_cores=dict(value=(int(number) + (0.5 if side == "candidate" else 0)) / 1000),
    )),
)))
sys.exit(0 if passed else 3)
""")
            bench.chmod(0o700)
            def run(rounds, output):
                return subprocess.run([sys.executable, SCRIPTS / "run-baselines.py", "--bench", bench,
                                       "--baseline", root / "old", "--candidate", root / "new",
                                       "--baseline-lacks", "pep", "--rounds", rounds, "--examples", examples,
                                       "--output", root / output], capture_output=True, text=True)

            result = run("3", "results")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr.replace(":", "").split(), [
                "idle-baseline-1", "idle-candidate-1", "pep-candidate-1", "pep-candidate-1-repeated",
                "idle-candidate-2", "idle-baseline-2", "idle-baseline-2-repeated",
                "pep-candidate-2", "pep-candidate-2-repeated",
                "idle-baseline-3", "idle-candidate-3", "pep-candidate-3", "pep-candidate-3-repeated",
            ])
            idle, pep = result.stdout.split("### ")[1:]
            self.assertEqual(idle, """idle

Load: `connections = 2`

|  | 1.0 (old) | 1.0 (new) | Change |
| --- | ---: | ---: | ---: |
| Server memory per connection (KiB) | 4.0 (4.0 to 4.0) | 3.0 (3.0 to 3.0) | -25.0% |
| Server CPU (ms per second) | 2.0 (1.0 to 3.0) | 2.5 (1.5 to 3.5) | - |
| Server peak memory (MiB) | 4.0 (1.0 to 9.0) | 14.0 (11.0 to 19.0) | +250.0% |

""")
            self.assertIn("|  | 1.0 (new) |\n", pep)
            self.assertIn("| Notifications per second | no value |\n", pep)
            self.assertIn("| Server peak memory (MiB) | 115.0 (111.0 to 119.0) |\n", pep)
            self.assertIn("Round 2 of the candidate did not pass in two attempts: no readable result.json.\n", pep)
            self.assertIn("Round 3 of the candidate did not pass in two attempts: degraded.\n", pep)

            result = run("1", "single")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("| 4.0 (4.0 to 4.0) | 3.0 (3.0 to 3.0) | - |\n", result.stdout)

            (examples / "other.toml").write_text(local + '[scenario]\nkind = "other"\n')
            result = run("1", "unknown")
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stderr, f"{examples / 'other.toml'}: the script has no metrics for the kind 'other'\n")
