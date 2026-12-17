//! The command line: parse, set up logging, run one command. Rules for every command, as the
//! Python `datahose` has them:
//!
//! - data on stdout; logs, progress and errors on stderr
//! - errors as one line `datahose: error: ...`
//! - exit codes: 0 OK, 1 failed, 2 usage error, 130 Ctrl-C, 141 output pipe closed (`| head`)
//! - logging: warnings by default, `-v` info, `-vv` debug, `-q` errors only

pub mod cache;
pub mod check;
pub mod common;
pub mod proxy;
pub mod record;

use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

pub const EXIT_OK: i32 = 0;
pub const EXIT_FAILED: i32 = 1;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_INTERRUPTED: i32 = 130;
pub const EXIT_BROKEN_PIPE: i32 = 141;
pub const CHAIN: &str = "hyperliquid";

/// A failure the user can do something about: printed as one line, exit code 1.
#[derive(Debug)]
pub struct CliError(pub String);

impl<T: Into<String>> From<T> for CliError {
    fn from(text: T) -> Self {
        Self(text.into())
    }
}

#[derive(Parser)]
#[command(
    name = "datahose",
    about = "Datahose market data on your own machine.",
    after_help = "Run 'datahose help COMMAND' to see a command's options.",
    version = concat!("hyperliquid ", env!("CARGO_PKG_VERSION"), " (Rust)"),
    disable_version_flag = true,
    infer_long_args = true,
    subcommand_value_name = "COMMAND",
    subcommand_help_heading = "commands"
)]
pub struct Cli {
    /// show the version and exit
    #[arg(long, action = clap::ArgAction::Version)]
    version: Option<bool>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// keep the stream ready and serve it again, so programs start at once
    #[command(long_about = cache::DESCRIPTION, override_usage = "datahose cache [options]",
        args_override_self = true, infer_long_args = true)]
    Cache(cache::CacheArgs),
    /// check that the stream works on this machine
    #[command(long_about = check::DESCRIPTION, override_usage = "datahose check [options]",
        args_override_self = true, infer_long_args = true)]
    Check(check::CheckArgs),
    /// serve the stream to local programs in Hyperliquid's own format
    #[command(long_about = proxy::DESCRIPTION, override_usage = "datahose proxy [options]",
        args_override_self = true, infer_long_args = true,
        mut_arg("streams", |a| a.value_parser(["l2", "l4"])
            .help("which stream: l2 (every price level) or l4 (every order, with its owner) (default: l2; for a replay, what the files hold)")
            .long_help(None::<&str>)),
        mut_arg("url", |a| a.help("address of the live stream (default: wss://l2.datahose.org for l2, wss://l4.datahose.org for l4)")))]
    Proxy(proxy::ProxyArgs),
    /// record a stream into archive files, to play back later
    #[command(long_about = record::DESCRIPTION, override_usage = "datahose record [options]",
        args_override_self = true, infer_long_args = true)]
    Record(record::RecordArgs),
}

/// The general options, after every command.
#[derive(Args)]
#[command(next_help_heading = "general options")]
pub struct General {
    /// which chain's data to use: hyperliquid (default: the only one installed)
    #[arg(long, value_name = "NAME", value_parser = [CHAIN])]
    pub chain: Option<String>,
    /// show more of what is going on (-vv for everything)
    #[arg(short, long, action = clap::ArgAction::Count, conflicts_with = "quiet")]
    pub verbose: u8,
    /// show errors only
    #[arg(short, long)]
    pub quiet: bool,
    /// also write the log to FILE
    #[arg(long, value_name = "FILE")]
    pub log_file: Option<PathBuf>,
    /// show the full details when something goes wrong
    #[arg(long)]
    pub debug: bool,
}

impl Command {
    fn general(&self) -> &General {
        match self {
            Self::Cache(args) => &args.general,
            Self::Check(args) => &args.general,
            Self::Record(args) => &args.general,
            Self::Proxy(args) => &args.general,
        }
    }
}

fn error(text: &str) {
    eprintln!("datahose: error: {text}");
}

/// Run the command line `args` (without the program name); the exit code.
/// The arguments as the system gives them: text that isn't UTF-8 is a usage error, not a crash.
pub fn main<T: Into<std::ffi::OsString>>(args: impl IntoIterator<Item = T>) -> i32 {
    let args = args.into_iter().map(Into::into);
    let cli = match Cli::try_parse_from(std::iter::once("datahose".into()).chain(args)) {
        Ok(cli) => cli,
        Err(e) if e.kind() == clap::error::ErrorKind::ValueValidation => {
            // the value parser's message only, as Python's argparse shows it: clap's adds the value
            // as given, an address's password or signed query too
            let arg = e
                .get(clap::error::ContextKind::InvalidArg)
                .map_or(String::new(), |a| format!("{a}: "));
            let why = std::error::Error::source(&e).map_or(String::new(), |s| s.to_string());
            eprintln!("error: {arg}{why}\n\nFor more information, try '--help'.");
            return EXIT_USAGE;
        }
        Err(e) => {
            let _ = e.print();
            return if e.use_stderr() { EXIT_USAGE } else { EXIT_OK };
        }
    };
    let general = cli.command.general();
    if let Err(e) =
        crate::logging::setup(general.verbose, general.quiet, general.log_file.as_deref())
    {
        error(&e);
        return EXIT_FAILED;
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            error(&format!("can't start: {e}"));
            return EXIT_FAILED;
        }
    };
    let result = runtime.block_on(async {
        match &cli.command {
            Command::Cache(args) => cache::run(args).await,
            Command::Check(args) => check::run(args).await,
            Command::Record(args) => record::run(args).await,
            Command::Proxy(args) => proxy::run(args).await,
        }
    });
    runtime.shutdown_timeout(std::time::Duration::from_secs(1));
    match result {
        Ok(code) => code,
        Err(CliError(text)) => {
            error(&text);
            EXIT_FAILED
        }
    }
}

/// Lines of data on stdout; the exit code: 141 when the reader has gone (`| head`), as the
/// Python command has it; an error for any other failure to write them.
pub fn print(lines: &[String]) -> Result<i32, CliError> {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    let written = lines
        .iter()
        .try_for_each(|line| writeln!(out, "{line}"))
        .and_then(|()| out.flush());
    match written {
        Ok(()) => Ok(EXIT_OK),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(EXIT_BROKEN_PIPE),
        Err(e) => Err(CliError(format!("can't write the output: {e}"))),
    }
}

/// Wait for Ctrl-C or SIGTERM: the normal way to end a command that serves.
pub async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
