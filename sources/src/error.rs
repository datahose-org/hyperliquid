//! The errors of spec/api.md section 11, named as the Python package's exceptions.

pub use core::{DecodeError, ProtocolError, Stopped};
use datahose_hyperliquid_core as core;
use std::fmt;

/// Not an archive file this version can read (spec/archive.md), or one that can't be opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveError {
    message: String,
    no_header: bool,
}

impl ArchiveError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            no_header: false,
        }
    }

    /// A file without a readable header record: empty, or cut off inside it.
    pub(crate) fn no_header(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            no_header: true,
        }
    }

    pub(crate) fn is_no_header(&self) -> bool {
        self.no_header
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ArchiveError {}

/// A source that can't be opened: the message says why, for the user.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceError(pub String);

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SourceError {}

/// Every error of the sources. `Stopped` (`ClientTooOld`, `RequestRefused`, `AccessRefused`,
/// `UnknownVersion`): the stream can't go on and reconnecting won't help.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    Stopped(Stopped),
    ProtocolError(ProtocolError),
    DecodeError(DecodeError),
    ArchiveError(ArchiveError),
    SourceError(SourceError),
    /// An argument that can't be used (Python's `ValueError`): the message says why.
    ValueError(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped(stopped) => core::Error::Stopped(stopped.clone()).fmt(f),
            Self::ProtocolError(ProtocolError(s))
            | Self::DecodeError(DecodeError(s))
            | Self::ValueError(s) => f.write_str(s),
            Self::ArchiveError(e) => e.fmt(f),
            Self::SourceError(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

impl From<core::Error> for Error {
    fn from(error: core::Error) -> Self {
        match error {
            core::Error::Stopped(s) => Self::Stopped(s),
            core::Error::ProtocolError(e) => Self::ProtocolError(e),
            core::Error::DecodeError(e) => Self::DecodeError(e),
            core::Error::ChecksumMismatch(s) => Self::DecodeError(DecodeError(s)),
        }
    }
}

impl From<ArchiveError> for Error {
    fn from(error: ArchiveError) -> Self {
        Self::ArchiveError(error)
    }
}

impl From<SourceError> for Error {
    fn from(error: SourceError) -> Self {
        Self::SourceError(error)
    }
}
