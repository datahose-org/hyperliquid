//! The `datahose` command (`check`, `record`, `proxy`, `cache`) in Rust: the same commands,
//! flags and exit codes as the Python one, built into one program that needs no Python.
//!
//! This library is the program's own, not a stable interface: for a client library, use the
//! crate [`datahose-hyperliquid`](https://docs.rs/datahose-hyperliquid).

pub mod cache;
pub mod commands;
pub mod logging;
pub mod proxy;
pub mod record;
pub mod tls;
