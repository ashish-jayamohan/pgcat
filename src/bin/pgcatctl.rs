//! Runs the pgcat instances of a deployment as one, through their control
//! planes: see `pgcat::control`.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use pgcat::control::fleet::Fleet;

/// Runs the pgcat instances of a deployment as one
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// The control plane of every instance, as http(s)://host:control_port
    #[arg(long, env = "PGCATCTL_NODES", value_delimiter = ',', required = true)]
    nodes: Vec<String>,

    /// The instances' control_token
    #[arg(long, env = "PGCATCTL_TOKEN", hide_env_values = true)]
    token: String,

    /// A PEM file of the authorities that sign the instances' certificates,
    /// besides the usual ones
    #[arg(long, env = "PGCATCTL_CA_FILE")]
    ca_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// What every instance runs
    Status,
    /// Has every instance run a config file, once all of them accept it
    Push {
        config: PathBuf,
        /// A .wasm file the config names: kept as <control_bundle_dir>/<sha256>.wasm
        #[arg(long = "bundle")]
        bundles: Vec<PathBuf>,
    },
    /// Moves the clients of a database that one instance is resharding to
    /// its new shards, on every instance at once
    Cutover {
        database: String,
        /// The config the instances run from then on: it has the database
        /// on its new shards
        config: PathBuf,
    },
}

async fn run(args: Args) -> Result<(), String> {
    let read =
        |path: &PathBuf| std::fs::read(path).map_err(|err| format!("{}: {err}", path.display()));
    let fleet = Fleet::new(&args.nodes, args.token, args.ca_file.as_deref())?;

    match &args.command {
        Command::Status => {
            for (node, status) in fleet.status().await? {
                println!("{node} {}", serde_json::to_string(&status).unwrap());
            }
            Ok(())
        }
        Command::Push { config, bundles } => {
            let bundles: Result<Vec<_>, _> = bundles.iter().map(read).collect();
            fleet.push(&read(config)?, &bundles?).await
        }
        Command::Cutover { database, config } => fleet.cutover(database, &read(config)?).await,
    }
}

fn main() -> ExitCode {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    match runtime.expect("a runtime").block_on(run(Args::parse())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            eprintln!("{why}");
            ExitCode::FAILURE
        }
    }
}
