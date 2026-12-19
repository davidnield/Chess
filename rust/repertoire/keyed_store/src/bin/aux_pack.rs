//! Verify and publish a terminal-outcome pack for an existing edge-only store.
#[path = "../outcome_pack.rs"]
mod outcome_pack;
use clap::Parser;
use std::path::PathBuf;
#[derive(Parser)]
struct Args {
    #[arg(long)]
    store: PathBuf,
    #[arg(long)]
    aux: PathBuf,
    #[arg(long)]
    out: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let Args { store, aux, out } = Args::parse();
    outcome_pack::write(outcome_pack::Pack { store, aux, out })
}
