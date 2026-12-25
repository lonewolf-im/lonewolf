// SPDX-License-Identifier: Apache-2.0

#![expect(
    clippy::disallowed_macros,
    reason = "The command reports results and errors on the console."
)]

#[cfg(not(unix))]
compile_error!("Lonewolf supports Unix targets only.");

use std::borrow::Cow;
use std::fmt;
use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::num::NonZeroUsize;
use std::process::ExitCode;

use clap::Parser;
use hyper::{Method, StatusCode};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::runtime::Builder;
use zeroize::Zeroizing;

use crate::cli::{AccountCommand, Cli, Command, NodeCommand, RoomCommand, S2sCommand};
use crate::client::Client;
use crate::escape::{VisibleFormatter, shell_word};

mod cli;
mod client;
mod escape;

const MAX_PASSWORD_BYTES: usize = 8192;
const MAX_DESTROY_REASON_BYTES: usize = 1024;
const MAX_NODE_BYTES: usize = 255;
const PAGE_SIZE: usize = 100;

fn main() -> ExitCode {
    let cli = Cli::parse();
    let json = cli.json;
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if json {
                let mut stderr = io::stderr().lock();
                let _ = serde_json::to_writer(
                    &mut stderr,
                    &serde_json::json!({"error": {"code": error.code}}),
                );
                let _ = stderr.write_all(b"\n");
            } else {
                eprintln!("{error}");
            }
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<(), CtlError> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| {
            CtlError::new("runtime_failed", format!("cannot start client: {error}"))
        })?;
    runtime.block_on(execute(cli))
}

async fn execute(cli: Cli) -> Result<(), CtlError> {
    let client = Client::new(cli.socket);
    match cli.command {
        Command::Account { command } => match command {
            AccountCommand::List { limit } => list_accounts(&client, cli.json, limit).await,
            AccountCommand::Get { jid } => {
                let body = client
                    .request(
                        Method::GET,
                        &resource_path("/v1/accounts", &jid),
                        Vec::new(),
                    )
                    .await?
                    .expect_status(StatusCode::OK)?;
                print_account(&body, cli.json)
            }
            AccountCommand::Create {
                jid,
                password_stdin,
            } => {
                let password = read_password(password_stdin)?;
                let body = serialize(&CreateAccount {
                    jid: &jid,
                    password: &password,
                })?;
                let body = client
                    .request(Method::POST, "/v1/accounts", body)
                    .await?
                    .expect_status(StatusCode::CREATED)?;
                print_account(&body, cli.json)
            }
            AccountCommand::Delete { jid, yes } => {
                if !yes {
                    confirm(&format!("Delete account {jid}?"), "deletion")?;
                }
                client
                    .request(
                        Method::DELETE,
                        &resource_path("/v1/accounts", &jid),
                        Vec::new(),
                    )
                    .await?
                    .expect_status(StatusCode::NO_CONTENT)?;
                print_mutation(cli.json)
            }
            AccountCommand::Password {
                jid,
                password_stdin,
            } => {
                let password = read_password(password_stdin)?;
                let body = serialize(&ChangePassword {
                    password: &password,
                })?;
                let path = format!("{}/password", resource_path("/v1/accounts", &jid));
                client
                    .request(Method::PUT, &path, body)
                    .await?
                    .expect_status(StatusCode::NO_CONTENT)?;
                print_mutation(cli.json)
            }
        },
        Command::S2s {
            command: S2sCommand::List { domain, limit },
        } => list_s2s(&client, cli.json, domain.as_deref(), limit).await,
        Command::Room { command } => match command {
            RoomCommand::List { domain, limit } => {
                list_rooms(&client, cli.json, &domain, limit).await
            }
            RoomCommand::Destroy { jid, reason, yes } => {
                destroy_room(&client, cli.json, &jid, reason.as_deref(), yes).await
            }
        },
        Command::Node { command } => match command {
            NodeCommand::List { jid, limit } => list_nodes(&client, cli.json, &jid, limit).await,
            NodeCommand::Delete { jid, node, yes } => {
                delete_node(&client, cli.json, &jid, &node, yes).await
            }
        },
    }
}

fn resource_path(prefix: &str, jid: &str) -> String {
    format!("{prefix}/{}", utf8_percent_encode(jid, NON_ALPHANUMERIC))
}

#[derive(Deserialize, Serialize)]
struct Account {
    jid: String,
}

#[derive(Deserialize)]
struct AccountPage {
    accounts: Vec<Account>,
    next_cursor: Option<String>,
}

#[derive(Serialize)]
struct CreateAccount<'a> {
    jid: &'a str,
    password: &'a str,
}

#[derive(Serialize)]
struct ChangePassword<'a> {
    password: &'a str,
}

async fn list_accounts(
    client: &Client,
    json: bool,
    limit: Option<NonZeroUsize>,
) -> Result<(), CtlError> {
    let mut output = io::BufWriter::new(io::stdout().lock());
    if json {
        output
            .write_all(b"{\"accounts\":[")
            .map_err(CtlError::output)?;
    }
    let mut count = 0;
    let mut cursor: Option<String> = None;
    loop {
        let remaining = limit.map_or(PAGE_SIZE, |limit| limit.get().saturating_sub(count));
        if remaining == 0 {
            break;
        }
        let page_size = remaining.min(PAGE_SIZE);
        let mut uri = format!("/v1/accounts?limit={page_size}");
        if let Some(cursor) = cursor.as_deref() {
            uri.push_str("&after=");
            uri.extend(utf8_percent_encode(cursor, NON_ALPHANUMERIC));
        }
        let body = client
            .request(Method::GET, &uri, Vec::new())
            .await?
            .expect_status(StatusCode::OK)?;
        let page: AccountPage =
            serde_json::from_slice(&body).map_err(|_| CtlError::invalid_response())?;
        if page.accounts.len() > page_size
            || (page.accounts.is_empty() && page.next_cursor.is_some())
        {
            return Err(CtlError::invalid_response());
        }
        for account in page.accounts {
            if json {
                if count > 0 {
                    output.write_all(b",").map_err(CtlError::output)?;
                }
                serde_json::to_writer(&mut output, &account)
                    .map_err(|_| CtlError::output(io::Error::other("cannot write JSON")))?;
            } else {
                writeln!(output, "{}", account.jid).map_err(CtlError::output)?;
            }
            count += 1;
        }
        output.flush().map_err(CtlError::output)?;
        match page.next_cursor {
            None => break,
            Some(_) if count == limit.map_or(usize::MAX, NonZeroUsize::get) => break,
            Some(next)
                if cursor
                    .as_deref()
                    .is_none_or(|current| next.as_str() > current) =>
            {
                cursor = Some(next);
            }
            Some(_) => return Err(CtlError::invalid_response()),
        }
    }
    if json {
        output.write_all(b"]}\n").map_err(CtlError::output)?;
    }
    output.flush().map_err(CtlError::output)
}

fn print_account(body: &[u8], json: bool) -> Result<(), CtlError> {
    let account: Account =
        serde_json::from_slice(body).map_err(|_| CtlError::invalid_response())?;
    let mut output = io::stdout().lock();
    if json {
        serde_json::to_writer(&mut output, &account)
            .map_err(|_| CtlError::output(io::Error::other("cannot write JSON")))?;
        output.write_all(b"\n").map_err(CtlError::output)?;
    } else {
        writeln!(output, "{}", account.jid).map_err(CtlError::output)?;
    }
    Ok(())
}

fn print_mutation(json: bool) -> Result<(), CtlError> {
    if json {
        io::stdout()
            .lock()
            .write_all(b"{\"ok\":true}\n")
            .map_err(CtlError::output)?;
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct S2sConnection {
    connection_id: u64,
    direction: String,
    bidirectional: bool,
    local_domain: String,
    remote_domain: String,
    remote_address: Option<String>,
    tls_mode: String,
    tls_version: String,
    cipher_suite: String,
    established_at: Option<String>,
    uptime_secs: u64,
    certificate_expires_at: Option<String>,
    bytes_received: u64,
    bytes_sent: u64,
}

#[derive(Deserialize)]
struct S2sConnectionPage {
    connections: Vec<S2sConnection>,
    next_cursor: Option<u64>,
}

#[derive(Serialize)]
struct S2sListing<'a> {
    connections: &'a [S2sConnection],
}

async fn list_s2s(
    client: &Client,
    json: bool,
    domain: Option<&str>,
    limit: Option<NonZeroUsize>,
) -> Result<(), CtlError> {
    const CONNECTIONS_PATH: &str = "/v1/s2s/connections";
    let limit = limit.map_or(usize::MAX, NonZeroUsize::get);
    let mut connections = Vec::new();
    let mut cursor = None;
    while connections.len() < limit {
        let page_size = (limit - connections.len()).min(PAGE_SIZE);
        let mut uri = match cursor {
            Some(after) => format!("{CONNECTIONS_PATH}?limit={page_size}&after={after}"),
            None => format!("{CONNECTIONS_PATH}?limit={page_size}"),
        };
        if let Some(domain) = domain {
            uri.push_str("&remote_domain=");
            uri.extend(utf8_percent_encode(domain, NON_ALPHANUMERIC));
        }
        let body = client
            .request(Method::GET, &uri, Vec::new())
            .await?
            .expect_status(StatusCode::OK)?;
        let page: S2sConnectionPage =
            serde_json::from_slice(&body).map_err(|_| CtlError::invalid_response())?;
        if page.connections.len() > page_size
            || (page.connections.is_empty() && page.next_cursor.is_some())
            || cursor
                .zip(page.next_cursor)
                .is_some_and(|(after, next)| next <= after)
        {
            return Err(CtlError::invalid_response());
        }

        connections.extend(page.connections);
        let Some(next) = page.next_cursor else { break };
        cursor = Some(next);
    }

    let mut output = io::BufWriter::new(io::stdout().lock());
    if json {
        serde_json::to_writer(
            &mut output,
            &S2sListing {
                connections: &connections,
            },
        )
        .map_err(|_| CtlError::output(io::Error::other("cannot write JSON")))?;
        output.write_all(b"\n").map_err(CtlError::output)?;
    } else {
        write_s2s_table(&mut output, &connections).map_err(CtlError::output)?;
    }
    output.flush().map_err(CtlError::output)
}

fn write_s2s_table(output: &mut impl Write, connections: &[S2sConnection]) -> io::Result<()> {
    let rows = connections
        .iter()
        .map(|connection| {
            let tls_mode = table_value(&connection.tls_mode);
            let tls_version = table_value(&connection.tls_version);
            [
                Cow::Owned(connection.connection_id.to_string()),
                table_value(&connection.direction),
                Cow::Borrowed(yes_no(connection.bidirectional)),
                table_value(&connection.local_domain),
                table_value(&connection.remote_domain),
                table_value(connection.remote_address.as_deref().unwrap_or("-")),
                Cow::Owned(format!("{tls_mode} {tls_version}")),
                Cow::Owned(format_uptime(connection.uptime_secs)),
                Cow::Owned(format_bytes(connection.bytes_received)),
                Cow::Owned(format_bytes(connection.bytes_sent)),
            ]
        })
        .collect();
    write_table(
        output,
        [
            "ID",
            "DIRECTION",
            "BIDI",
            "LOCAL",
            "REMOTE",
            "ADDRESS",
            "TLS",
            "UPTIME",
            "RECEIVED",
            "SENT",
        ],
        rows,
    )
}

#[derive(Deserialize, Serialize)]
struct RoomRow {
    jid: String,
    state: String,
    owners: Option<Vec<String>>,
    persistent: bool,
    public: Option<bool>,
    occupants: u64,
}

#[derive(Deserialize)]
struct ConfiguredPage<T> {
    configured: bool,
    #[serde(alias = "rooms", alias = "nodes")]
    rows: Vec<T>,
    next_cursor: Option<String>,
}

/// Reads up to `limit` rows. `target` is ready for one more query parameter. Reports whether the first page came from a
/// configured domain.
async fn fetch_rows<T: DeserializeOwned>(
    client: &Client,
    target: &str,
    limit: Option<NonZeroUsize>,
) -> Result<(bool, Vec<T>), CtlError> {
    let limit = limit.map_or(usize::MAX, NonZeroUsize::get);
    let mut configured = true;
    let mut rows = Vec::new();
    let mut cursor: Option<String> = None;
    while rows.len() < limit {
        let page_size = (limit - rows.len()).min(PAGE_SIZE);
        let mut uri = format!("{target}limit={page_size}");
        if let Some(after) = cursor.as_deref() {
            uri.push_str("&after=");
            uri.extend(utf8_percent_encode(after, NON_ALPHANUMERIC));
        }
        let body = client
            .request(Method::GET, &uri, Vec::new())
            .await?
            .expect_status(StatusCode::OK)?;
        let page: ConfiguredPage<T> =
            serde_json::from_slice(&body).map_err(|_| CtlError::invalid_response())?;
        if page.rows.len() > page_size
            || (page.rows.is_empty() && page.next_cursor.is_some())
            || cursor
                .as_deref()
                .zip(page.next_cursor.as_deref())
                .is_some_and(|(after, next)| next <= after)
        {
            return Err(CtlError::invalid_response());
        }

        if cursor.is_none() {
            configured = page.configured;
        }
        rows.extend(page.rows);
        let Some(next) = page.next_cursor else { break };
        cursor = Some(next);
    }
    Ok((configured, rows))
}

#[derive(Serialize)]
struct RoomListing<'a> {
    configured: bool,
    rooms: &'a [RoomRow],
}

async fn list_rooms(
    client: &Client,
    json: bool,
    domain: &str,
    limit: Option<NonZeroUsize>,
) -> Result<(), CtlError> {
    let target = format!(
        "/v1/rooms?domain={}&",
        utf8_percent_encode(domain, NON_ALPHANUMERIC)
    );
    let (configured, rooms) = fetch_rows::<RoomRow>(client, &target, limit).await?;

    if !json && !configured {
        eprintln!(
            "note: {} is not a configured conference domain; showing stored rooms only",
            table_value(domain)
        );
    }
    let mut output = io::BufWriter::new(io::stdout().lock());
    if json {
        serde_json::to_writer(
            &mut output,
            &RoomListing {
                configured,
                rooms: &rooms,
            },
        )
        .map_err(|_| CtlError::output(io::Error::other("cannot write JSON")))?;
        output.write_all(b"\n").map_err(CtlError::output)?;
    } else {
        write_room_table(&mut output, &rooms).map_err(CtlError::output)?;
    }
    output.flush().map_err(CtlError::output)
}

fn write_room_table(output: &mut impl Write, rooms: &[RoomRow]) -> io::Result<()> {
    let rows = rooms
        .iter()
        .map(|room| {
            [
                table_value(&room.jid),
                table_list(room.owners.as_deref()),
                Cow::Borrowed(yes_no(room.persistent)),
                Cow::Borrowed(room.public.map_or("-", yes_no)),
                Cow::Owned(room.occupants.to_string()),
                table_value(&room.state),
            ]
        })
        .collect();
    write_table(
        output,
        [
            "JID",
            "OWNERS",
            "PERSISTENT",
            "PUBLIC",
            "OCCUPANTS",
            "STATE",
        ],
        rows,
    )
}

#[derive(Serialize)]
struct DestroyRoom<'a> {
    reason: &'a str,
}

async fn destroy_room(
    client: &Client,
    json: bool,
    jid: &str,
    reason: Option<&str>,
    yes: bool,
) -> Result<(), CtlError> {
    if reason.is_some_and(|reason| reason.len() > MAX_DESTROY_REASON_BYTES) {
        return Err(CtlError::new(
            "invalid_reason",
            "destroy reason must contain at most 1024 bytes",
        ));
    }
    if !yes {
        confirm(&format!("Destroy room {jid}?"), "destroy")?;
    }
    let body = match reason {
        Some(reason) => serialize(&DestroyRoom { reason })?,
        None => Vec::new(),
    };
    let (status, _) = client
        .request(Method::DELETE, &resource_path("/v1/rooms", jid), body)
        .await?
        .expect_one_of(&[StatusCode::NO_CONTENT, StatusCode::ACCEPTED])?;
    if status != StatusCode::ACCEPTED {
        return print_mutation(json);
    }
    if json {
        io::stdout()
            .lock()
            .write_all(b"{\"ok\":true,\"pending\":true}\n")
            .map_err(CtlError::output)?;
    } else {
        eprintln!(
            "note: the room's record is deleted and the room ends before it handles anything else"
        );
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct NodeRow {
    node: String,
    access_model: Option<String>,
    items: u64,
    bytes: u64,
}

#[derive(Serialize)]
struct NodeListing<'a> {
    configured: bool,
    nodes: &'a [NodeRow],
}

fn nodes_path(jid: &str) -> String {
    format!("{}/nodes", resource_path("/v1/accounts", jid))
}

async fn list_nodes(
    client: &Client,
    json: bool,
    jid: &str,
    limit: Option<NonZeroUsize>,
) -> Result<(), CtlError> {
    let target = format!("{}?", nodes_path(jid));
    let (configured, nodes) = fetch_rows::<NodeRow>(client, &target, limit).await?;

    if !json && !configured {
        eprintln!(
            "note: the host of {} does not run personal eventing; showing stored nodes only",
            table_value(jid)
        );
    }
    let mut output = io::BufWriter::new(io::stdout().lock());
    if json {
        NodeListing {
            configured,
            nodes: &nodes,
        }
        .serialize(&mut serde_json::Serializer::with_formatter(
            &mut output,
            VisibleFormatter,
        ))
        .map_err(|_| CtlError::output(io::Error::other("cannot write JSON")))?;
        output.write_all(b"\n").map_err(CtlError::output)?;
    } else {
        write_node_table(&mut output, &nodes).map_err(CtlError::output)?;
    }
    output.flush().map_err(CtlError::output)
}

fn write_node_table(output: &mut impl Write, nodes: &[NodeRow]) -> io::Result<()> {
    let rows = nodes
        .iter()
        .map(|node| {
            [
                table_value(node.access_model.as_deref().unwrap_or("-")),
                Cow::Owned(node.items.to_string()),
                Cow::Owned(format_bytes(node.bytes)),
                shell_word(&node.node),
            ]
        })
        .collect();
    // The name comes last, so that a long one does not push the other columns away.
    write_table(output, ["ACCESS", "ITEMS", "SIZE", "NODE"], rows)
}

async fn delete_node(
    client: &Client,
    json: bool,
    jid: &str,
    node: &str,
    yes: bool,
) -> Result<(), CtlError> {
    if !(1..=MAX_NODE_BYTES).contains(&node.len()) {
        return Err(CtlError::api(Some("invalid_node")));
    }
    if !yes {
        confirm(&node_question(jid, node), "deletion")?;
    }
    client
        .request(
            Method::DELETE,
            &resource_path(&nodes_path(jid), node),
            Vec::new(),
        )
        .await?
        .expect_status(StatusCode::NO_CONTENT)?;
    print_mutation(json)
}

fn node_question(jid: &str, node: &str) -> String {
    format!("Delete node {} of {}?", shell_word(node), table_value(jid))
}

fn write_table<'a, const N: usize>(
    output: &mut impl Write,
    headers: [&'a str; N],
    rows: Vec<[Cow<'a, str>; N]>,
) -> io::Result<()> {
    let mut widths = headers.map(str::len);
    for row in &rows {
        for (width, value) in widths.iter_mut().zip(row) {
            *width = (*width).max(value.chars().count());
        }
    }
    for row in std::iter::once(headers.map(Cow::Borrowed)).chain(rows) {
        let Some((last, columns)) = row.split_last() else {
            continue;
        };
        for (value, width) in columns.iter().zip(widths) {
            write!(output, "{value:<width$}  ")?;
        }
        writeln!(output, "{last}")?;
    }
    Ok(())
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn table_list(values: Option<&[String]>) -> Cow<'_, str> {
    match values {
        None | Some([]) => Cow::Borrowed("-"),
        Some([value]) => table_value(value),
        Some(values) => Cow::Owned(
            values
                .iter()
                .map(|value| table_value(value))
                .collect::<Vec<_>>()
                .join(","),
        ),
    }
}

fn table_value(value: &str) -> Cow<'_, str> {
    if value.chars().any(char::is_control) {
        Cow::Owned(
            value
                .chars()
                .map(|c| if c.is_control() { '?' } else { c })
                .collect(),
        )
    } else {
        Cow::Borrowed(value)
    }
}

fn format_uptime(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m{:02}s", seconds / 60, seconds % 60),
        3_600..=86_399 => format!("{}h{:02}m", seconds / 3_600, seconds / 60 % 60),
        _ => format!("{}d{:02}h", seconds / 86_400, seconds / 3_600 % 24),
    }
}

fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes}B");
    }
    let mut amount = bytes as f64;
    for unit in ["KiB", "MiB", "GiB"] {
        amount /= 1024.0;
        if amount < 1024.0 {
            return format!("{amount:.1}{unit}");
        }
    }
    format!("{:.1}TiB", amount / 1024.0)
}

fn serialize(value: &impl Serialize) -> Result<Vec<u8>, CtlError> {
    serde_json::to_vec(value).map_err(|_| CtlError::new("invalid_request", "cannot encode request"))
}

fn read_password(from_stdin: bool) -> Result<Zeroizing<String>, CtlError> {
    let password = if from_stdin {
        let mut password = Zeroizing::new(String::new());
        let stdin = io::stdin();
        let mut input = stdin.lock().take((MAX_PASSWORD_BYTES + 2) as u64);
        let read = input.read_line(&mut password).map_err(CtlError::input)?;
        if read == 0 {
            return Err(CtlError::new(
                "password_required",
                "password input is empty",
            ));
        }
        if password.ends_with('\n') {
            password.pop();
            if password.ends_with('\r') {
                password.pop();
            }
        }
        password
    } else {
        let password = prompt_password("Password: ")?;
        let confirmation = prompt_password("Confirm password: ")?;
        if password.as_str() != confirmation.as_str() {
            return Err(CtlError::new("password_mismatch", "passwords do not match"));
        }
        password
    };
    if password.is_empty() || password.len() > MAX_PASSWORD_BYTES {
        return Err(CtlError::new(
            "invalid_password",
            "password must contain 1 to 8192 bytes",
        ));
    }
    Ok(password)
}

fn prompt_password(prompt: &str) -> Result<Zeroizing<String>, CtlError> {
    rpassword::prompt_password(prompt)
        .map(Zeroizing::new)
        .map_err(|error| {
            CtlError::new(
                "terminal_unavailable",
                format!(
                    "cannot read password from terminal: {error}; use --password-stdin for automation"
                ),
            )
        })
}

fn confirm(question: &str, action: &str) -> Result<(), CtlError> {
    if !io::stdin().is_terminal() {
        return Err(CtlError::new(
            "confirmation_required",
            format!("{action} requires a terminal confirmation or --yes"),
        ));
    }
    eprint!("{question} [y/N] ");
    io::stderr().flush().map_err(CtlError::input)?;
    let mut answer = String::new();
    io::stdin()
        .read_line(&mut answer)
        .map_err(CtlError::input)?;
    if answer.trim().eq_ignore_ascii_case("y") || answer.trim().eq_ignore_ascii_case("yes") {
        Ok(())
    } else {
        Err(CtlError::new("cancelled", format!("{action} cancelled")))
    }
}

struct CtlError {
    code: String,
    message: String,
}

impl CtlError {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    fn api(code: Option<&str>) -> Self {
        let code = code
            .filter(|code| {
                !code.is_empty()
                    && code.len() <= 64
                    && code.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'
                    })
            })
            .unwrap_or("server_error");
        let message = match code {
            "account_exists" => "account already exists",
            "not_found" => "account not found",
            "invalid_jid" => "invalid bare JID",
            "invalid_password" => "invalid password",
            "weak_password" => {
                "password must contain at least 15 characters and 3 distinct characters after SASLprep"
            }
            "storage_unavailable" => "storage is unavailable",
            "commit_unknown" => "change outcome is unknown",
            "invalid_request" => "admin service rejected the request",
            "body_too_large" => "password is too long for the admin service",
            "internal_error" => "admin service failed",
            "s2s_inactive" => "federation is not active on this server",
            "invalid_domain" => "invalid domain name",
            "room_not_found" => "room not found",
            "rooms_inactive" => "room administration is not available on this server",
            "invalid_reason" => "invalid destroy reason",
            "node_not_found" => "node not found",
            "nodes_inactive" => "node administration is not available on this server",
            "invalid_node" => "node name must contain 1 to 255 bytes",
            _ => "admin service returned an error",
        };
        Self::new(code, message)
    }

    fn invalid_response() -> Self {
        Self::new(
            "invalid_response",
            "admin service returned an invalid response",
        )
    }

    fn input(error: io::Error) -> Self {
        Self::new("input_failed", format!("cannot read input: {error}"))
    }

    fn output(error: io::Error) -> Self {
        Self::new("output_failed", format!("cannot write output: {error}"))
    }
}

impl fmt::Display for CtlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uptime_format_boundaries() {
        for (seconds, expected) in [
            (0, "0s"),
            (59, "59s"),
            (60, "1m00s"),
            (3_599, "59m59s"),
            (3_600, "1h00m"),
            (86_399, "23h59m"),
            (86_400, "1d00h"),
            (34_570_800, "400d03h"),
        ] {
            assert_eq!(format_uptime(seconds), expected, "{seconds}");
        }
    }

    #[test]
    fn byte_format_boundaries() {
        for (bytes, expected) in [
            (0, "0B"),
            (1_023, "1023B"),
            (1_024, "1.0KiB"),
            (1_536, "1.5KiB"),
            (1_048_576, "1.0MiB"),
            (u64::MAX, "16777216.0TiB"),
        ] {
            assert_eq!(format_bytes(bytes), expected, "{bytes}");
        }
    }

    #[test]
    fn s2s_error_codes_have_public_messages() {
        for (code, message) in [
            ("s2s_inactive", "federation is not active on this server"),
            ("invalid_domain", "invalid domain name"),
        ] {
            let error = CtlError::api(Some(code));
            assert_eq!(error.code, code);
            assert_eq!(error.message, message);
        }
    }

    #[test]
    fn room_error_codes_have_public_messages() {
        for (code, message) in [
            ("room_not_found", "room not found"),
            (
                "rooms_inactive",
                "room administration is not available on this server",
            ),
            ("invalid_reason", "invalid destroy reason"),
        ] {
            let error = CtlError::api(Some(code));
            assert_eq!(error.code, code);
            assert_eq!(error.message, message);
        }
    }

    #[test]
    fn node_error_codes_have_public_messages() {
        for (code, message) in [
            ("node_not_found", "node not found"),
            (
                "nodes_inactive",
                "node administration is not available on this server",
            ),
            ("invalid_node", "node name must contain 1 to 255 bytes"),
        ] {
            let error = CtlError::api(Some(code));
            assert_eq!(error.code, code);
            assert_eq!(error.message, message);
        }
    }

    #[test]
    fn the_question_about_a_node_escapes_its_name() {
        assert_eq!(
            node_question("alice@example.org", "a\u{1b}[2K\ry"),
            "Delete node $'a\\033[2K\\015y' of alice@example.org?"
        );
    }

    #[test]
    fn weak_password_api_code_has_a_stable_public_message() {
        let error = CtlError::api(Some("weak_password"));
        assert_eq!(error.code, "weak_password");
        assert_eq!(
            error.to_string(),
            "password must contain at least 15 characters and 3 distinct characters after SASLprep"
        );
    }

    #[test]
    fn api_codes_accept_lowercase_ascii_digits_and_underscores_up_to_64_bytes() {
        let longest = "a".repeat(64);
        for code in ["a", "0", "_", "future_error_123", longest.as_str()] {
            let error = CtlError::api(Some(code));
            assert_eq!(error.code, code);
            assert_eq!(error.to_string(), "admin service returned an error");
        }
    }

    #[test]
    fn hostile_api_codes_use_the_bounded_server_error_fallback() {
        let oversized = "a".repeat(65);
        for code in [
            None,
            Some(""),
            Some(oversized.as_str()),
            Some("UPPERCASE"),
            Some("with-dash"),
            Some("with space"),
            Some("é"),
            Some("line\nbreak"),
            Some("carriage\rreturn"),
            Some("escape\u{1b}[31m"),
            Some("nul\0byte"),
            Some("quote\"value"),
        ] {
            let error = CtlError::api(code);
            assert_eq!(error.code, "server_error", "{code:?}");
            assert_eq!(error.to_string(), "admin service returned an error");
        }
    }
}
