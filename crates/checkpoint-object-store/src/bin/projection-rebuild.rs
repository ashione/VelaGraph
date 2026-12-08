//! One local timer tick for a bounded, single-partition projection rebuild.
#[cfg(unix)]
#[path = "rebuild/unix.rs"]
mod worker;

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    worker::run().await
}

#[cfg(not(unix))]
fn main() {
    eprintln!("projection-rebuild requires Unix spool locking");
    std::process::exit(1);
}
