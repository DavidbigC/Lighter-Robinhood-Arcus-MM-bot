// musl's default allocator retains freed arenas across repeated snapshot
// rebuilds, causing unbounded RSS growth; mimalloc returns freed memory.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod lighter;
mod mm;

use anyhow::{Context, Result};
use std::path::PathBuf;

fn usage() -> &'static str {
    "usage:\n  \
     arcus-mm run [DATA_DIR]       run the market maker and web console (default: ./data)\n  \
     arcus-mm arcus-smoke          verify Arcus REST connectivity and credentials\n  \
     arcus-mm rh-smoke             verify Robinhood Lighter REST/WS and credentials\n  \
     arcus-mm modify-check         test Arcus post-only place/modify/cancel flow\n  \
     arcus-mm cancel-client-check  test Arcus cancel-by-client-id flow\n  \
     arcus-mm trade-check          test small round-trip fill and hedge\n  \
     arcus-mm trade-close          close a trade-check position\n  \
     arcus-mm unwind <SYMBOL>      unwind an open position for SYMBOL\n  \
     arcus-mm maker-check          check maker order state across markets"
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next() {
        None => {
            println!("{}", usage());
            Ok(())
        }
        Some(cmd) if cmd == "-h" || cmd == "--help" => {
            println!("{}", usage());
            Ok(())
        }
        Some(cmd) if cmd == "run" => {
            let dir = args
                .next()
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("data"));
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm run [DATA_DIR]");
            mm::run(dir).await
        }
        Some(cmd) if cmd == "arcus-smoke" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm arcus-smoke");
            mm::smoke::arcus().await
        }
        Some(cmd) if cmd == "rh-smoke" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm rh-smoke");
            mm::smoke::robinhood().await
        }
        Some(cmd) if cmd == "modify-check" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm modify-check");
            mm::smoke::modify().await
        }
        Some(cmd) if cmd == "cancel-client-check" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm cancel-client-check");
            mm::smoke::cancel_client().await
        }
        Some(cmd) if cmd == "trade-check" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm trade-check");
            mm::smoke::trades().await
        }
        Some(cmd) if cmd == "trade-close" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm trade-close");
            mm::smoke::close().await
        }
        Some(cmd) if cmd == "unwind" => {
            let symbol = args.next().context("usage: arcus-mm unwind <SYMBOL>")?;
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm unwind <SYMBOL>");
            mm::smoke::unwind(&symbol.to_string_lossy()).await
        }
        Some(cmd) if cmd == "maker-check" => {
            anyhow::ensure!(args.next().is_none(), "usage: arcus-mm maker-check");
            mm::smoke::makers().await
        }
        Some(other) => {
            anyhow::bail!("unknown command: {}\n\n{}", other.to_string_lossy(), usage());
        }
    }
}
