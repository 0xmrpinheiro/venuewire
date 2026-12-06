//! Conformance checks for venuewire, run the same way for every venue and site:
//!
//! - [`replay`]: recorded exchange traffic from `fixtures/` and handmade cases
//!   (gaps, reconnects, unknown symbols), played through local WebSocket and
//!   REST servers. Deterministic; their result is `CONFORMANCE.md`.
//! - [`live`]: read-only checks against the venues' public endpoints, run
//!   nightly.
//!
//! Run them with the `venuewire-conformance` binary:
//!
//! ```sh
//! cargo run -p venuewire-conformance -- replay --write CONFORMANCE.md
//! cargo run -p venuewire-conformance -- live --seconds 60
//! ```
//!
//! Not published.

pub mod fake;
pub mod live;
pub mod matrix;
pub mod reference;
pub mod replay;
pub mod site;

pub use matrix::{Matrix, Outcome};
pub use site::{AnyClient, Site};
