// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{Read, Write as _};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};

use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use nix::sys::signal::Signal;
use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use super::TestResult;
use super::process::{Server, TIMEOUT};
use super::support::pki::FederationCa;

const JAR_VARIABLE: &str = "LONEWOLF_INTEROP_SUITE_JAR";
const LOG_VARIABLE: &str = "LONEWOLF_INTEROP_LOG_DIR";
const DOMAIN: &str = "interop.test";
const SPECIFICATION: &str = "XEP-0045";
const ADMIN_SOCKET: &str = "private/admin.sock";
const OUTCOMES: [&str; 3] = ["defect", "limit", "suite"];

#[test]
#[ignore = "needs Java and the XMPP Interop Testing JAR; see e2e/server/interop/README.md"]
fn interop_suite_passes_for_xep_0045() -> TestResult {
    let disabled = disabled_tests(include_str!("suite-disabled-tests.toml"))?;
    let expected = pinned_test_count(include_str!("../../../.github/workflows/interop.yml"))?;
    let jar = std::env::var_os(JAR_VARIABLE).ok_or_else(|| {
        format!("set {JAR_VARIABLE} to the path of the suite's JAR; e2e/server/interop/README.md says how to get it")
    })?;
    let jar = fs::canonicalize(&jar)
        .map_err(|error| format!("{JAR_VARIABLE} names {}: {error}", jar.display()))?;
    let mut temporary = tempfile::tempdir()?;
    let logs = match std::env::var_os(LOG_VARIABLE) {
        Some(path) => std::path::absolute(path)?,
        None => {
            temporary.disable_cleanup(true);
            temporary.path().to_owned()
        }
    };
    fs::create_dir_all(&logs)?;
    println!("suite logs: {}", logs.display());

    let files = tempfile::tempdir()?;
    let mut server = start_server(files.path(), &logs)?;
    let accounts = ["One", "Two", "Three"]
        .into_iter()
        .map(|number| Account::create(&server, number))
        .collect::<TestResult<Vec<_>>>()?;
    let output = run_suite(&jar, files.path(), &logs, &accounts)?;
    server.stop(Signal::SIGTERM)?;

    let results = suite_results(&fs::read_to_string(logs.join("test-results.xml"))?)?;
    let report = Report::new(&results, expected, &disabled, &output)?;
    println!("{}", report.summary);
    fs::write(logs.join("summary.md"), &report.summary)?;
    assert!(report.passed, "the run does not match the expected results");
    temporary.disable_cleanup(false);
    Ok(())
}

struct DisabledTest {
    name: String,
    outcome: String,
}

fn disabled_tests(text: &str) -> TestResult<Vec<DisabledTest>> {
    let file: toml::Table = text.parse()?;
    let entries = file.get("test").and_then(toml::Value::as_array);
    entries
        .into_iter()
        .flatten()
        .map(|entry| {
            let field = |key| {
                entry
                    .get(key)
                    .and_then(toml::Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| format!("a disabled test has no {key}: {entry:?}"))
            };
            field("reason")?;
            let outcome = field("outcome")?;
            if !OUTCOMES.contains(&outcome) {
                return Err(format!("{outcome} is not one of {OUTCOMES:?}: {entry:?}").into());
            }
            Ok(DisabledTest {
                name: field("name")?.to_owned(),
                outcome: outcome.to_owned(),
            })
        })
        .collect()
}

fn pinned_test_count(workflow: &str) -> TestResult<usize> {
    let count = workflow
        .lines()
        .find_map(|line| line.trim().strip_prefix("SUITE_TESTS:"))
        .ok_or("interop.yml does not set SUITE_TESTS")?;
    Ok(count.trim().parse()?)
}

fn start_server(files: &Path, logs: &Path) -> TestResult<Server> {
    FederationCa::new(files)?.server(files, "interop", &[DOMAIN])?;
    // With an address to connect to, the suite always uses port 5222.
    let mut server = Server::start_with_log(
        &format!(
            r#"
default_host = "{DOMAIN}"
[hosts."{DOMAIN}"]
federation = false
extensions = ["roster", "offline", "disco", "ping", "vcard", "carbons", "version", "private", "blocking", "muc"]
[hosts."{DOMAIN}".tls]
certificate_chain_path = {:?}
private_key_path = {:?}
[limits.c2s.profiles.interop]
max_stanza_bytes = 1_048_576
incoming_stanzas_per_connection = {{ per_second = 1_000, burst = 1_000 }}
new_recipients_per_connection = {{ per_second = 1_000, burst = 1_000 }}
[[c2s.listeners]]
address = "127.0.0.1:5222"
[admin]
socket_path = "{ADMIN_SOCKET}"
"#,
            files.join("certificate-interop.pem"),
            files.join("private-key-interop.pem"),
        ),
        2,
        Some(logs.join("server.log")),
    )?;
    server.ready()?;
    Ok(server)
}

struct Account {
    number: &'static str,
    username: String,
    password: String,
}

impl Account {
    fn create(server: &Server, number: &'static str) -> TestResult<Self> {
        let mut secret = [0; 16];
        SystemRandom::new().fill(&mut secret)?;
        let account = Self {
            number,
            username: format!("suite-{}", number.to_ascii_lowercase()),
            password: format!("{:032x}", u128::from_ne_bytes(secret)),
        };
        let body = format!(
            r#"{{"jid":"{}@{DOMAIN}","password":"{}"}}"#,
            account.username, account.password
        );
        let mut stream = UnixStream::connect(server.directory.path().join(ADMIN_SOCKET))?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        write!(
            stream,
            "POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        assert!(response.starts_with("HTTP/1.1 201"), "{response}");
        Ok(account)
    }
}

fn run_suite(
    jar: &Path,
    directory: &Path,
    logs: &Path,
    accounts: &[Account],
) -> TestResult<String> {
    let mut java = Command::new("java");
    for (name, value) in [
        ("service", DOMAIN),
        ("host", "127.0.0.1"),
        ("securityMode", "required"),
        ("acceptAllCertificates", "true"),
        ("enabledSpecifications", SPECIFICATION),
        ("replyTimeout", "5000"),
        ("enabledConnections", "tcp"),
        ("dnsResolver", "javax"),
        (
            "testPackages",
            "com,org,net,biz,info,dev,io,uk,ch,fr,de,dk,in",
        ),
        (
            "debugger",
            "org.igniterealtime.smack.inttest.util.ModifiedStandardSinttestDebuggerMetaFactory",
        ),
        (
            "testRunResultProcessors",
            "org.igniterealtime.smack.inttest.util.StdOutTestRunResultProcessor,\
             org.igniterealtime.smack.inttest.util.JUnitXmlTestRunResultProcessor",
        ),
    ] {
        java.arg(format!("-Dsinttest.{name}={value}"));
    }
    for Account {
        number,
        username,
        password,
    } in accounts
    {
        java.arg(format!("-Dsinttest.account{number}Username={username}"))
            .arg(format!("-Dsinttest.account{number}Password={password}"));
    }
    let path = logs.join("suite.log");
    let output = File::create(&path)?;
    let status = java
        .arg(format!("-DlogDir={}", logs.display()))
        // The suite also reads settings from the home directory, which must not change this run.
        .arg(format!("-Duser.home={}", directory.display()))
        .arg("-jar")
        .arg(jar)
        .current_dir(directory)
        .stdin(Stdio::null())
        .stdout(output.try_clone()?)
        .stderr(output)
        .status()
        .map_err(|error| format!("cannot run java: {error}"))?;
    if !matches!(status.code(), Some(0 | 2)) {
        return Err(format!("the suite stopped with {status}; see {}", path.display()).into());
    }
    Ok(String::from_utf8_lossy(&fs::read(&path)?).into_owned())
}

enum SuiteResult {
    Passed,
    Failed(String),
    Impossible(String),
}

fn suite_results(xml: &str) -> TestResult<Vec<(String, SuiteResult)>> {
    let mut results = Vec::new();
    let mut reader = Reader::from_str(xml);
    loop {
        match reader.read_event()? {
            Event::Start(element) | Event::Empty(element) => {
                let result = match element.name().as_ref() {
                    "testcase" => {
                        let name = attribute(&element, "name")?;
                        let name = name.split(' ').next().unwrap_or_default();
                        results.push((name.to_owned(), SuiteResult::Passed));
                        continue;
                    }
                    "failure" => SuiteResult::Failed(attribute(&element, "message")?),
                    "skipped" => SuiteResult::Impossible(attribute(&element, "message")?),
                    _ => continue,
                };
                results.last_mut().ok_or("a result has no test case")?.1 = result;
            }
            Event::Eof => return Ok(results),
            _ => {}
        }
    }
}

fn attribute(element: &BytesStart<'_>, name: &str) -> TestResult<String> {
    Ok(match element.try_get_attribute(name)? {
        Some(value) => value
            .normalized_value(XmlVersion::Implicit1_0)?
            .into_owned(),
        None => String::new(),
    })
}

struct Report {
    passed: bool,
    summary: String,
}

impl Report {
    fn new(
        results: &[(String, SuiteResult)],
        expected: usize,
        disabled: &[DisabledTest],
        output: &str,
    ) -> TestResult<Self> {
        let mut passed = 0;
        let mut failed = 0;
        let mut impossible = 0;
        let mut problems = Vec::new();
        for (name, result) in results {
            let listed = disabled.iter().any(|test| test.name == *name);
            match result {
                SuiteResult::Passed if listed => {
                    problems.push(format!("{name} passed, so its entry is out of date"));
                }
                _ if listed => {}
                SuiteResult::Passed => passed += 1,
                SuiteResult::Failed(message) => {
                    failed += 1;
                    problems.push(format!("{name} failed: {message}"));
                }
                SuiteResult::Impossible(message) => {
                    impossible += 1;
                    problems.push(format!("{name} could not run: {message}"));
                }
            }
        }
        for test in disabled {
            if !results.iter().any(|(name, _)| test.name == *name) {
                problems.push(format!(
                    "{} is disabled, but the suite has no such test",
                    test.name
                ));
            }
        }
        // The XML report leaves out the tests of a class that could not start, and only the output counts them.
        let unreported = impossible_in_output(output)
            .checked_sub(
                results
                    .iter()
                    .filter(|(_, result)| matches!(result, SuiteResult::Impossible(_)))
                    .count(),
            )
            .ok_or("the output of the suite does not count the tests that could not run")?;
        if unreported > 0 {
            impossible += unreported;
            problems.push(format!(
                "{unreported} tests belong to classes that could not start; see suite.log"
            ));
        }
        let total = results.len() + unreported;
        if total != expected {
            problems.push(format!(
                "the suite has {total} tests, but SUITE_TESTS in interop.yml is {expected}"
            ));
        }

        let outcomes = OUTCOMES.map(|outcome| {
            let count = disabled
                .iter()
                .filter(|test| test.outcome == outcome)
                .count();
            format!("{count} {outcome}")
        });
        let mut summary = format!(
            "{SPECIFICATION}: {passed} passed, {failed} failed, {impossible} impossible, {} disabled ({})\n",
            disabled.len(),
            outcomes.join(", "),
        );
        for problem in &problems {
            write!(summary, "\n- {problem}")?;
        }
        Ok(Self {
            passed: problems.is_empty(),
            summary,
        })
    }
}

fn impossible_in_output(output: &str) -> usize {
    let prefix = format!("{SPECIFICATION}: could not run ");
    output
        .lines()
        .filter_map(|line| {
            let (_, rest) = line.split_once(&prefix)?;
            rest.split(' ').next()?.parse::<usize>().ok()
        })
        .sum()
}
