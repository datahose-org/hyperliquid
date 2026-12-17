//! `datahose`: Datahose market data on your own machine.

fn main() {
    std::process::exit(datahose_hyperliquid_cli::commands::main(
        std::env::args_os().skip(1),
    ));
}
