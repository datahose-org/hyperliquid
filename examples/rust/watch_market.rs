//! Print the best BTC bid and ask from a live stream, cache, sample or L2 archive.
//!
//! How to build and run it, in a Cargo project of your own with the crates it needs:
//! https://github.com/datahose-org/hyperliquid/blob/main/docs/getting-started.md#rust
//! `cargo run -- sample` replays a recording, no key needed; `cargo run -- live` needs DATAHOSE_TOKEN.
//! It prints one line per block (block number, best bid, best ask) until the source ends or Ctrl-C.

use datahose_hyperliquid::{open_source, Error, Side, SourceOptions};
use futures::StreamExt;

const MARKET: &str = "BTC";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    // the library's warnings (no access, missed blocks, a damaged recording) go to stderr
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let name = std::env::args().nth(1).unwrap_or_else(|| "sample".into());
    let source = open_source(
        &name,
        SourceOptions {
            streams: Some("l2".into()),
            coins: Some(vec![MARKET.into()]),
            ..SourceOptions::default()
        },
    )
    .await?;
    let Some(l2) = source.l2() else {
        return Err(Error::ValueError("this example reads the L2 stream".into()));
    };

    let mut blocks = source.blocks();
    while let Some(block) = blocks.next().await {
        let block = block?;
        let book = l2.book(MARKET);
        let price = |side| {
            book.as_ref()
                .and_then(|book| book.best(side))
                .map_or("-".to_owned(), |level| level.px.to_string())
        };
        println!(
            "{}  bid {}  ask {}",
            block.block(),
            price(Side::Bid),
            price(Side::Ask)
        );
    }
    Ok(())
}
