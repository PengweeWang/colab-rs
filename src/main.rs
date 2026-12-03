mod auth;
mod background;
mod config;
mod drive;
mod execution;
mod forward;
mod jupyter;
mod kaggle;
mod mount;
mod runtime;
mod shell;
mod transfer;

use anyhow::Result;
use clap::{Parser, Subcommand};
use config::Context;
use serde_json::json;
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    name = "colab-rs",
    version,
    about = "Interact with Google Colab GPU runtimes from the terminal"
)]
struct Cli {
    /// Print command results as JSON
    #[arg(long, global = true)]
    json: bool,
    /// Print additional diagnostics to stderr
    #[arg(long, global = true)]
    verbose: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Manage authentication
    Auth {
        #[command(subcommand)]
        command: auth::Command,
    },
    /// Manage runtimes
    Runtime {
        #[command(subcommand)]
        command: runtime::Command,
    },
    /// Show subscription and compute-unit usage
    Usage,
    /// Execute code on a runtime
    Exec(execution::Options),
    /// Open an interactive runtime terminal
    Shell(shell::Options),
    /// Forward a runtime HTTP or WebSocket port
    #[command(visible_alias = "pf")]
    PortForward {
        #[command(subcommand)]
        command: forward::Command,
    },
    #[command(hide = true)]
    ForwardWorker { server: uuid::Uuid, id: u64 },
    #[command(hide = true)]
    ShellWorker {
        server: uuid::Uuid,
        id: u64,
        cols: u16,
        rows: u16,
    },
    /// Transfer files to and from a runtime
    Fs {
        #[command(subcommand)]
        command: transfer::Command,
    },
    /// Manage files on Google Drive
    Drive {
        #[command(subcommand)]
        command: drive::Command,
    },
    /// Mount Google Drive on a runtime
    DriveMount(mount::Options),
    #[command(hide = true)]
    ExecWorker { server: uuid::Uuid, id: u64 },
    #[command(hide = true)]
    RuntimeWorker { server: uuid::Uuid },
    #[command(hide = true)]
    AuthWorker {
        url_file: std::path::PathBuf,
        kind: auth::Kind,
    },
}

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    let raw: Vec<_> = std::env::args_os().collect();
    let json = raw
        .iter()
        .skip(1)
        .take_while(|arg| *arg != "--")
        .any(|arg| arg == "--json");
    let result = match Context::new(json) {
        Ok(mut ctx) => match Cli::try_parse_from(raw) {
            Ok(cli) => {
                ctx.json = cli.json;
                ctx.verbose = cli.verbose;
                let result = run(ctx, cli.command).await;
                if cli.verbose
                    && let Err(error) = &result
                {
                    eprintln!("[debug] {error:?}");
                }
                result
            }
            Err(error) if !json || !error.use_stderr() => error.exit(),
            Err(error) => Err(error.into()),
        },
        Err(error) => Err(error),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if json {
                println!("{}", json!({"error": format!("{error:#}")}));
            } else {
                eprintln!("Error: {error:#}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run(ctx: Context, command: Command) -> Result<()> {
    if let Ok(raw) = std::env::var("COLAB_KAGGLE_URL")
        && !raw.is_empty()
    {
        return kaggle::run(&ctx, &raw, command).await;
    }
    match command {
        Command::Auth { command } => auth::run(&ctx, auth::Kind::Colab, command).await,
        Command::Runtime { command } => runtime::run(&ctx, command).await,
        Command::Usage => runtime::usage(&ctx).await,
        Command::Exec(options) => execution::run(&ctx, options).await,
        Command::Shell(options) => shell::run(&ctx, options).await,
        Command::PortForward { command } => forward::run(&ctx, command).await,
        Command::ForwardWorker { server, id } => forward::worker(&ctx, server, id).await,
        Command::ShellWorker {
            server,
            id,
            cols,
            rows,
        } => shell::worker(&ctx, server, id, cols, rows).await,
        Command::Fs { command } => transfer::run(&ctx, command).await,
        Command::Drive { command } => drive::run(&ctx, command).await,
        Command::DriveMount(options) => mount::run(&ctx, options).await,
        Command::ExecWorker { server, id } => execution::worker(&ctx, server, id).await,
        Command::RuntimeWorker { server } => runtime::worker(&ctx, server).await,
        Command::AuthWorker { url_file, kind } => auth::worker(&ctx, kind, &url_file).await,
    }
}
