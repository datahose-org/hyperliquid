//! Logs on stderr (`-v` info, `-vv` debug, `-q` errors only) and, with `--log-file`, in a file.
//! Only this program's own logs (targets `datahose…`), as the Python command shows its own.

use log::{Level, LevelFilter, Log, Metadata, Record};
use std::{fs::File, io::Write, path::Path, sync::Mutex};

struct Logger {
    console: LevelFilter,
    file: Option<(LevelFilter, Mutex<File>)>,
}

fn name(level: Level) -> &'static str {
    match level {
        Level::Error => "ERROR",
        Level::Warn => "WARNING",
        Level::Info => "INFO",
        Level::Debug | Level::Trace => "DEBUG",
    }
}

impl Log for Logger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        metadata.target().starts_with("datahose")
            && (metadata.level() <= self.console
                || self
                    .file
                    .as_ref()
                    .is_some_and(|(level, _)| metadata.level() <= *level))
    }

    fn log(&self, record: &Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let now = chrono::Local::now();
        if record.level() <= self.console {
            eprintln!(
                "{} {} {}",
                now.format("%H:%M:%S"),
                name(record.level()),
                record.args()
            );
        }
        if let Some((level, file)) = &self.file {
            if record.level() <= *level {
                let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
                let _ = writeln!(
                    file,
                    "{} {} {} {}",
                    now.format("%Y-%m-%d %H:%M:%S,%3f"),
                    name(record.level()),
                    record.target(),
                    record.args()
                );
            }
        }
    }

    fn flush(&self) {}
}

/// Set up logging: warnings by default, `verbose` 1 info, 2 debug, `quiet` errors only; the log
/// file gets at least info.
pub fn setup(verbose: u8, quiet: bool, log_file: Option<&Path>) -> Result<(), String> {
    let console = if quiet {
        LevelFilter::Error
    } else {
        [LevelFilter::Warn, LevelFilter::Info, LevelFilter::Debug][usize::from(verbose.min(2))]
    };
    let file = match log_file {
        None => None,
        Some(path) => {
            let path = &expand_user(path);
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| format!("can't write the log file {}: {e}", path.display()))?;
            Some((console.max(LevelFilter::Info), Mutex::new(file)))
        }
    };
    let max = file
        .as_ref()
        .map_or(console, |(level, _)| console.max(*level));
    log::set_boxed_logger(Box::new(Logger { console, file })).map_err(|e| e.to_string())?;
    log::set_max_level(max);
    Ok(())
}

/// `~` or `~/...` from the home folder, as Python's `expanduser` (a quoted `~` reaches the
/// program as it is).
pub fn expand_user(path: &Path) -> std::path::PathBuf {
    let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" });
    match (path.strip_prefix("~"), home) {
        (Ok(rest), Some(home)) => std::path::PathBuf::from(home).join(rest),
        _ => path.to_owned(),
    }
}
