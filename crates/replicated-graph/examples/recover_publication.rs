//! Recover one pre-verified conditional route publication from the caller's saved intent.
use replicated_graph::managed_gateway as gateway;
#[path = "support/publication_intent.rs"]
mod publication_intent;

use anyhow::{bail, Context};
use std::{io::Write, path::PathBuf};

#[tokio::main(worker_threads = 2)]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = PathBuf::from(
        args.next()
            .context("usage: recover_publication INTENT.json")?,
    );
    if args.next().is_some() {
        bail!("usage: recover_publication INTENT.json");
    }
    let receipt = publication_intent::Intent::load(&path)?.recover().await?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, &receipt)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}
