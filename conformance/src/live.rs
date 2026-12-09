//! Read-only checks against each site's public endpoints.

use crate::matrix::{Matrix, Outcome};
use crate::site::{AnyClient, Site};
use futures_util::StreamExt;
use futures_util::future::join_all;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use venuewire::core::{Error, Event, EventStream, ResyncCause};

/// A gap must be resynced within this long, unless the run ends first.
const RESYNC_WITHIN: Duration = Duration::from_secs(15);

/// While no trade has come, the trade check listens past the end of the run,
/// until the first trade or until this long after the start. Some sites go
/// minutes without a trade: between 03:41 and 05:41 UTC on the 14 nights to
/// 2026-12-08, Bybit EU's live-check symbols had none in 18% of minutes, for
/// at most 5 minutes in a row.
const FIRST_TRADE_WITHIN: Duration = Duration::from_secs(10 * 60);

/// One live check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveCheck {
    /// The site's BTC book: it must update, never be crossed, and give no
    /// errors. A gap is allowed if a resync follows.
    Book,
    /// Trades of the site's busiest symbols: at least one must come, with no
    /// errors and no gap. A site with no trade by the end of the run gets up
    /// to 10 minutes from the start for its first.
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

/// Runs every check on every site at once, each for `duration`, or longer for
/// the trades of a quiet site: see [`LiveCheck::Trades`].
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

/// Runs one check on one site for `duration`, or longer for the trades of a
/// quiet site: see [`LiveCheck::Trades`].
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
    match client.trades(symbols).await {
        Ok(stream) => watch_trades(stream, symbols, duration).await,
        Err(e) => unreachable_or_failed(e),
    }
}

/// Watches a stream of trades of `symbols` for `duration`. While no trade has
/// come, it listens on past `duration`, until the first trade or until
/// [`FIRST_TRADE_WITHIN`] after the start.
async fn watch_trades(mut stream: EventStream, symbols: &[&str], duration: Duration) -> Outcome {
    let start = Instant::now();
    let end = start + duration;
    let first_trade_by = start + duration.max(FIRST_TRADE_WITHIN);
    let (mut trades, mut gaps, mut missed, mut reconnects) = (0u64, 0u64, 0u64, 0u64);
    let mut errors = Vec::new();

    loop {
        let deadline = if trades == 0 { first_trade_by } else { end };
        let Ok(Some(item)) = timeout_at(deadline, stream.next()).await else {
            break;
        };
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

    let listened = start.elapsed().as_secs();
    let quiet_start = if listened > duration.as_secs() {
        format!("; none came in the first {}s", duration.as_secs())
    } else {
        String::new()
    };
    let seen = format!(
        "{trades} trades of {}, {gaps} gaps, {reconnects} reconnects in {listened}s{quiet_start}",
        symbols.join(", "),
    );
    if trades == 0 {
        Outcome::Fail(format!("no trades in {listened}s; {}", first_error(&errors)))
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;
    use venuewire::core::{Decimal, Market, Result, Side, Symbol, Trade, Venue};

    /// The window of these runs, as in the nightly workflow.
    const WINDOW: Duration = Duration::from_secs(60);

    /// A stream that sends each item the given time after the one before it,
    /// then stays open and sends nothing more, like a quiet venue.
    fn scripted(script: Vec<(Duration, Result<Event>)>) -> EventStream {
        let (tx, rx) = mpsc::channel(16);
        let task = tokio::spawn(async move {
            for (after, item) in script {
                tokio::time::sleep(after).await;
                if tx.send(item).await.is_err() {
                    return;
                }
            }
            std::future::pending::<()>().await;
        });
        EventStream::new(rx, task)
    }

    fn trade() -> Result<Event> {
        Ok(Event::Trade(Trade {
            venue: Venue::Bybit,
            market: Market::Spot,
            symbol: Symbol::new("BTCEUR", "BTC", "EUR"),
            id: "1".to_string(),
            sequence: None,
            price: Decimal::new(80_000, 0),
            qty: Decimal::new(1, 3),
            side: Side::Buy,
            exchange_ts_ms: 0,
            received_ts_ms: 0,
        }))
    }

    /// The check's outcome on `stream`, and how long it listened, on the
    /// paused test clock.
    async fn watch(stream: EventStream) -> (Outcome, Duration) {
        let start = Instant::now();
        let check = watch_trades(stream, &["BTCEUR"], WINDOW);
        let outcome = tokio::time::timeout(Duration::from_secs(60 * 60), check)
            .await
            .expect("the check was still listening after an hour");
        (outcome, start.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_site_is_watched_for_the_whole_window() {
        let script = vec![(Duration::from_secs(1), trade()), (Duration::from_secs(1), trade())];
        let (outcome, listened) = watch(scripted(script)).await;
        assert!(matches!(outcome, Outcome::Pass(_)), "{outcome:?}");
        assert_eq!(listened.as_secs(), 60);
    }

    #[tokio::test(start_paused = true)]
    async fn a_quiet_site_passes_on_a_first_trade_after_the_window() {
        let (outcome, listened) = watch(scripted(vec![(Duration::from_secs(330), trade())])).await;
        assert!(matches!(outcome, Outcome::Pass(_)), "{outcome:?}");
        assert_eq!(listened.as_secs(), 330, "it stops at that first trade");
    }

    #[tokio::test(start_paused = true)]
    async fn a_site_with_no_trades_fails_after_ten_minutes() {
        let (outcome, listened) = watch(scripted(vec![])).await;
        assert!(
            matches!(&outcome, Outcome::Fail(why) if why.starts_with("no trades")),
            "{outcome:?}"
        );
        assert_eq!(listened.as_secs(), 600);
    }
}
