//! Read-only checks against each site's public endpoints.

use crate::matrix::{Matrix, Outcome};
use crate::site::{AnyClient, Site};
use futures_util::StreamExt;
use futures_util::future::join_all;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire::core::{Error, Event, ResyncCause};

/// A gap must be resynced within this long, unless the run ends first.
const RESYNC_WITHIN: Duration = Duration::from_secs(15);

/// One live check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveCheck {
    /// The site's BTC book: it must update, never be crossed, and give no
    /// errors. A gap is allowed if a resync follows.
    Book,
    /// Trades of the site's busiest symbols: at least one must come, with no
    /// errors and no gap.
    Trades,
}

impl LiveCheck {
    /// Every check, in column order.
    pub const ALL: [LiveCheck; 2] = [LiveCheck::Book, LiveCheck::Trades];

    /// The column title.
    pub fn title(self) -> &'static str {
        match self {
            LiveCheck::Book => "Live book",
            LiveCheck::Trades => "Live trades",
        }
    }
}

/// Runs every check on every site at once, each for `duration`.
pub async fn run_all(duration: Duration) -> Matrix {
    let runs = Site::ALL.iter().map(|&site| async move {
        let outcomes =
            join_all(LiveCheck::ALL.iter().map(|&check| run(site, check, duration))).await;
        (site, outcomes)
    });
    Matrix {
        columns: LiveCheck::ALL.iter().map(|c| c.title()).collect(),
        rows: join_all(runs).await,
    }
}

/// Runs one check on one site for `duration`.
pub async fn run(site: Site, check: LiveCheck, duration: Duration) -> Outcome {
    let client = match AnyClient::live(site) {
        Ok(client) => client,
        Err(e) => return Outcome::Fail(format!("client: {e}")),
    };
    match check {
        LiveCheck::Book => book(site, &client, duration).await,
        LiveCheck::Trades => trades(site, &client, duration).await,
    }
}

async fn book(site: Site, client: &AnyClient, duration: Duration) -> Outcome {
    let mut stream = match client.order_book(site.book_symbol(), 10).await {
        Ok(stream) => stream,
        Err(e) => return unreachable_or_failed(e),
    };
    let deadline = Instant::now() + duration;
    let (mut updates, mut crossed, mut gaps, mut resyncs, mut reconnects) = (0u64, 0u64, 0, 0, 0);
    let mut unresynced_gap: Option<Instant> = None;
    let mut errors = Vec::new();

    while let Ok(Some(item)) = timeout_at(deadline, stream.next()).await {
        match item {
            Ok(Event::Book(top)) => {
                updates += 1;
                if let (Some(bid), Some(ask)) = (top.best_bid(), top.best_ask())
                    && bid.price >= ask.price
                {
                    crossed += 1;
                }
            }
            Ok(Event::Gap(_)) => {
                gaps += 1;
                unresynced_gap.get_or_insert_with(Instant::now);
            }
            Ok(Event::Resynced { cause, .. }) => {
                resyncs += 1;
                if matches!(cause, ResyncCause::Desync(_)) {
                    unresynced_gap = None;
                }
            }
            Ok(Event::Reconnected { .. }) => reconnects += 1,
            Ok(_) => {}
            Err(e) if updates == 0 && looks_blocked(&e) => return Outcome::Blocked(e.to_string()),
            Err(e) => errors.push(e.to_string()),
        }
    }

    let seen = format!(
        "{updates} updates, {gaps} gaps, {resyncs} resyncs, {reconnects} reconnects in {}s",
        duration.as_secs()
    );
    if updates == 0 {
        Outcome::Fail(format!("no book updates; {}", first_error(&errors)))
    } else if crossed > 0 {
        Outcome::Fail(format!("{crossed} crossed books; {seen}"))
    } else if !errors.is_empty() {
        Outcome::Fail(format!("{} errors, first: {}; {seen}", errors.len(), errors[0]))
    } else if unresynced_gap.is_some_and(|at| at.elapsed() > RESYNC_WITHIN) {
        Outcome::Fail(format!("a gap was not resynced within {RESYNC_WITHIN:?}; {seen}"))
    } else {
        Outcome::Pass(seen)
    }
}

async fn trades(site: Site, client: &AnyClient, duration: Duration) -> Outcome {
    let symbols = site.live_trade_symbols();
    let mut stream = match client.trades(symbols).await {
        Ok(stream) => stream,
        Err(e) => return unreachable_or_failed(e),
    };
    let deadline = Instant::now() + duration;
    let (mut trades, mut gaps, mut missed, mut reconnects) = (0u64, 0u64, 0u64, 0u64);
    let mut errors = Vec::new();

    while let Ok(Some(item)) = timeout_at(deadline, stream.next()).await {
        match item {
            Ok(Event::Trade(_)) => trades += 1,
            Ok(Event::Gap(gap)) => {
                gaps += 1;
                missed += gap.missing();
            }
            Ok(Event::Reconnected { .. }) => reconnects += 1,
            Ok(_) => {}
            Err(e) if trades == 0 && looks_blocked(&e) => return Outcome::Blocked(e.to_string()),
            Err(e) => errors.push(e.to_string()),
        }
    }

    let seen = format!(
        "{trades} trades of {}, {gaps} gaps, {reconnects} reconnects in {}s",
        symbols.join(", "),
        duration.as_secs()
    );
    if trades == 0 {
        Outcome::Fail(format!("no trades; {}", first_error(&errors)))
    } else if !errors.is_empty() {
        Outcome::Fail(format!("{} errors, first: {}; {seen}", errors.len(), errors[0]))
    } else if gaps > 0 {
        Outcome::Fail(format!("{missed} trades missed; {seen}"))
    } else {
        Outcome::Pass(seen)
    }
}

fn first_error(errors: &[String]) -> String {
    errors.first().map_or_else(|| "no errors".into(), |e| format!("first error: {e}"))
}

fn unreachable_or_failed(error: Error) -> Outcome {
    if looks_blocked(&error) {
        Outcome::Blocked(error.to_string())
    } else {
        Outcome::Fail(error.to_string())
    }
}

/// Whether an error at the start looks like the venue refusing this machine,
/// such as Binance's 451 for restricted countries or a CDN's 403, rather than
/// a fault of venuewire. Bybit answers such requests with 403, which its
/// client reports as a rate limit.
fn looks_blocked(error: &Error) -> bool {
    if matches!(error, Error::RateLimited { .. }) {
        return true;
    }
    let text = error.to_string().to_lowercase();
    ["451", "403", "restricted location", "forbidden"].iter().any(|s| text.contains(s))
}
