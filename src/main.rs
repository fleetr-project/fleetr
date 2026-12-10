//! `fleetr`: the single binary that links the crate repos.

use clap::{Parser, Subcommand};

// Link every crate repo so a broken dependency fails this build.
use fleetr_agent as _;
use fleetr_api as _;
use fleetr_ctl as _;
use fleetr_ctrl as _;
use fleetr_raft as _;
use fleetr_runtime as _;
use fleetr_sched as _;
use fleetr_store as _;

#[derive(Parser)]
#[command(
    name = "fleetr",
    version,
    about = "Fault-tolerant container orchestrator"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a control-plane server.
    Server,
    /// Run a node agent.
    Agent,
    /// Command-line client.
    Ctl,
    /// Local development cluster.
    Dev,
}

fn main() {
    let name = match Cli::parse().command {
        Command::Server => "server",
        Command::Agent => "agent",
        Command::Ctl => "ctl",
        Command::Dev => "dev",
    };
    eprintln!("fleetr {name}: not implemented");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_is_valid() {
        Cli::command().debug_assert();
    }
}
