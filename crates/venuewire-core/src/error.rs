//! The errors venuewire returns.

use crate::types::Venue;
use std::time::Duration;

/// Everything that can go wrong in venuewire.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A connection could not be opened.
    #[error("cannot connect to {url}: {message}")]
    Connect {
        /// Where venuewire tried to connect.
        url: String,
        /// Why it failed.
        message: String,
    },
    /// The venue sent something venuewire did not expect, or refused a request.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// A message could not be read.
    #[error("cannot decode a message: {0}")]
    Decode(String),
    /// The venue asked venuewire to slow down.
    #[error("rate limited by {venue}")]
    RateLimited {
        /// The venue that sent the limit.
        venue: Venue,
        /// How long to wait, when the venue said.
        retry_after: Option<Duration>,
    },
    /// The venue does not offer what was asked, such as an endpoint or a market.
    #[error("not supported: {0}")]
    Unsupported(String),
    /// The TLS settings could not be built.
    #[error("TLS setup failed: {0}")]
    Tls(String),
    /// A setting is not valid.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The background task behind a stream has stopped.
    #[error("the connection task has stopped")]
    Closed,
}

/// A `Result` whose error is venuewire's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;
