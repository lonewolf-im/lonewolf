// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about = "Manage a running Lonewolf XMPP server")]
pub(crate) struct Cli {
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        default_value = "./run/lonewolf/admin.sock",
        help = "Path to the admin Unix socket"
    )]
    pub(crate) socket: PathBuf,

    #[arg(long, global = true, help = "Print JSON results and operation errors")]
    pub(crate) json: bool,

    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Manage accounts")]
    Account {
        #[command(subcommand)]
        command: AccountCommand,
    },
    #[command(about = "Inspect server-to-server connections")]
    S2s {
        #[command(subcommand)]
        command: S2sCommand,
    },
    #[command(about = "Manage conference rooms")]
    Room {
        #[command(subcommand)]
        command: RoomCommand,
    },
    #[command(about = "Manage the personal eventing nodes of accounts")]
    Node {
        #[command(subcommand)]
        command: NodeCommand,
    },
}

#[derive(Subcommand)]
pub(crate) enum AccountCommand {
    #[command(about = "List accounts")]
    List {
        #[arg(long, value_name = "COUNT", help = "Maximum accounts to print")]
        limit: Option<NonZeroUsize>,
    },
    #[command(about = "Show an account")]
    Get { jid: String },
    #[command(about = "Create an account")]
    Create {
        jid: String,
        #[arg(long, help = "Read one password line from standard input")]
        password_stdin: bool,
    },
    #[command(about = "Delete an account")]
    Delete {
        jid: String,
        #[arg(long, help = "Skip deletion confirmation")]
        yes: bool,
    },
    #[command(about = "Change an account password")]
    Password {
        jid: String,
        #[arg(long, help = "Read one password line from standard input")]
        password_stdin: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum S2sCommand {
    #[command(about = "List live server-to-server connections")]
    List {
        #[arg(
            long,
            value_name = "DOMAIN",
            help = "Show only connections to this remote domain"
        )]
        domain: Option<String>,
        #[arg(long, value_name = "COUNT", help = "Maximum connections to print")]
        limit: Option<NonZeroUsize>,
    },
}

#[derive(Subcommand)]
pub(crate) enum RoomCommand {
    #[command(about = "List the rooms of a conference domain")]
    List {
        domain: String,
        #[arg(long, value_name = "COUNT", help = "Maximum rooms to print")]
        limit: Option<NonZeroUsize>,
    },
    #[command(about = "Destroy a room and tell its occupants")]
    Destroy {
        jid: String,
        #[arg(long, value_name = "TEXT", help = "Reason sent to the occupants")]
        reason: Option<String>,
        #[arg(long, help = "Skip deletion confirmation")]
        yes: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum NodeCommand {
    #[command(about = "List the nodes of an account")]
    List {
        jid: String,
        #[arg(long, value_name = "COUNT", help = "Maximum nodes to print")]
        limit: Option<NonZeroUsize>,
    },
    #[command(about = "Delete a node with its items and tell its subscribers")]
    Delete {
        jid: String,
        #[arg(
            allow_hyphen_values = true,
            help = "Name of the node, quoted as the list prints it"
        )]
        node: String,
        #[arg(long, help = "Skip deletion confirmation")]
        yes: bool,
    },
}
