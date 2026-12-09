//! Checks against a fake of each venue: recorded traffic and handmade cases.

use crate::fake::{self, Fake, Reply, Step};
use crate::matrix::{Matrix, Outcome};
use crate::reference;
use crate::site::{AnyClient, Site};
use futures_util::StreamExt;
use futures_util::future::join_all;
use rust_decimal::Decimal;
use std::time::Duration;
use venuewire::core::{Channel, Desync, Error, Event, EventStream, Level, ResyncCause, Venue};

/// How long a check may wait for one event.
const WAIT: Duration = Duration::from_secs(10);
/// How long one check may take in all.
const CHECK_TIMEOUT: Duration = Duration::from_secs(60);
/// Lets the Binance client fetch its snapshot between deltas.
const PAUSE: Duration = Duration::from_millis(300);
/// Levels per side in the book events of the checks.
const DEPTH: usize = 10;

/// One replay check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayCheck {
    /// The recorded order-book traffic builds the book a reference build from
    /// the same messages ends with, and the book is never crossed.
    BookFromRecording,
    /// Every recorded trade comes through, in order, and no gap is reported.
    TradesFromRecording,
    /// A missing book update is reported as a gap, a fresh snapshot is taken,
    /// a resync is reported, and the book is right again.
    BookGap,
    /// A dropped connection is reported, and the book is rebuilt and the
    /// resync reported.
    Reconnect,
    /// A missing trade is reported as a gap before the next trade.
    TradeGap,
    /// A symbol the site does not list is refused before anything connects.
    UnknownSymbol,
}

impl ReplayCheck {
    /// Every check, in column order.
    pub const ALL: [ReplayCheck; 6] = [
        ReplayCheck::BookFromRecording,
        ReplayCheck::TradesFromRecording,
        ReplayCheck::BookGap,
        ReplayCheck::Reconnect,
        ReplayCheck::TradeGap,
        ReplayCheck::UnknownSymbol,
    ];

    /// The column title.
    pub fn title(self) -> &'static str {
        match self {
            ReplayCheck::BookFromRecording => "Book from recording",
            ReplayCheck::TradesFromRecording => "Trades from recording",
            ReplayCheck::BookGap => "Book gap → resync",
            ReplayCheck::Reconnect => "Reconnect → resync",
            ReplayCheck::TradeGap => "Trade gap reported",
            ReplayCheck::UnknownSymbol => "Unknown symbol refused",
        }
    }

    /// What the check does, for `CONFORMANCE.md`.
    pub fn description(self) -> &'static str {
        match self {
            ReplayCheck::BookFromRecording => {
                "The recorded order-book traffic is replayed. The last book event must equal \
                 the top of a book built independently from the same messages, and no book \
                 event may be crossed."
            }
            ReplayCheck::TradesFromRecording => {
                "The recorded trades are replayed. Each must come through, in order, with no \
                 gap reported."
            }
            ReplayCheck::BookGap => {
                "An order-book update goes missing. The stream must report a gap with the \
                 right ids, take a fresh snapshot (REST on Binance, a new subscription on \
                 Bybit and OKX), report the resync, and show the right book."
            }
            ReplayCheck::Reconnect => {
                "The connection drops. The stream must report the reconnect, rebuild the book \
                 from a new snapshot, and report the resync."
            }
            ReplayCheck::TradeGap => {
                "Trades go missing. The stream must report a gap with the right ids before \
                 the next trade."
            }
            ReplayCheck::UnknownSymbol => {
                "A symbol the site does not list must be refused with an error, before any \
                 WebSocket connection is opened."
            }
        }
    }
}

/// Runs every check on every site.
pub async fn run_all() -> Matrix {
    let runs = Site::ALL.iter().map(|&site| async move {
        let outcomes = join_all(ReplayCheck::ALL.iter().map(|&check| run(site, check))).await;
        (site, outcomes)
    });
    Matrix {
        columns: ReplayCheck::ALL.iter().map(|c| c.title()).collect(),
        rows: join_all(runs).await,
    }
}

/// Runs one check on one site.
pub async fn run(site: Site, check: ReplayCheck) -> Outcome {
    let result = tokio::time::timeout(CHECK_TIMEOUT, async {
        match check {
            ReplayCheck::BookFromRecording => book_from_recording(site).await,
            ReplayCheck::TradesFromRecording => trades_from_recording(site).await,
            ReplayCheck::BookGap => book_gap(site).await,
            ReplayCheck::Reconnect => reconnect(site).await,
            ReplayCheck::TradeGap => trade_gap(site).await,
            ReplayCheck::UnknownSymbol => unknown_symbol(site).await,
        }
    })
    .await;
    match result {
        Ok(Ok(Checked::Passed)) => Outcome::Pass(String::new()),
        Ok(Ok(Checked::NotApplicable(why))) => Outcome::NotApplicable(why.into()),
        Ok(Err(why)) => Outcome::Fail(why),
        Err(_) => Outcome::Fail(format!("took longer than {CHECK_TIMEOUT:?}")),
    }
}

enum Checked {
    Passed,
    NotApplicable(&'static str),
}

type CheckResult = Result<Checked, String>;

macro_rules! ensure {
    ($cond:expr, $($why:tt)+) => {
        if !$cond {
            return Err(format!($($why)+));
        }
    };
}

// ---- The checks ----

async fn book_from_recording(site: Site) -> CheckResult {
    let recording = reference::fixture(site, "stream.jsonl").map_err(|e| e.to_string())?;
    let snapshot = match site {
        Site::Binance => reference::fixture(site, "snapshot.json").map_err(|e| e.to_string())?,
        _ => String::new(),
    };
    let expected = reference::expected_book(site).map_err(|e| e.to_string())?;
    let steps = replay_steps(site, &recording);
    let fake = start(site, move |_| steps.clone(), vec![snapshot]).await?;
    let mut stream =
        client(site, &fake)?.order_book(site.book_symbol(), DEPTH).await.map_err(show)?;

    let events = books_until(&mut stream, expected.update_id()).await?;
    for event in &events {
        let Event::Book(top) = event else { return Err(format!("unexpected {event:?}")) };
        if let (Some(bid), Some(ask)) = (top.best_bid(), top.best_ask()) {
            ensure!(bid.price < ask.price, "crossed at update {}", top.update_id);
        }
    }
    let Some(Event::Book(last)) = events.last() else { return Err("no book".into()) };
    ensure!(
        *last == expected.top(DEPTH),
        "the book differs from the reference at {}",
        last.update_id
    );
    Ok(Checked::Passed)
}

async fn trades_from_recording(site: Site) -> CheckResult {
    let recording = reference::fixture(site, "stream.jsonl").map_err(|e| e.to_string())?;
    let ids = reference::trade_ids(site).map_err(|e| e.to_string())?;
    ensure!(!ids.is_empty(), "the recording has no trades");
    let steps = replay_steps(site, &recording);
    let fake = start(site, move |_| steps.clone(), vec![]).await?;
    let mut stream = client(site, &fake)?.trades(&[site.book_symbol()]).await.map_err(show)?;

    for id in ids {
        match next(&mut stream).await? {
            Event::Trade(trade) => {
                ensure!(trade.id == id, "trade {} came where {id} was due", trade.id);
                ensure!(trade.symbol == site.symbol(), "trade {id} has symbol {}", trade.symbol);
                ensure!(trade.price > Decimal::ZERO && trade.qty > Decimal::ZERO, "trade {id}");
            }
            other => return Err(format!("expected trade {id}, got {other:?}")),
        }
    }
    Ok(Checked::Passed)
}

async fn book_gap(site: Site) -> CheckResult {
    let m = Messages::new(site);
    // (steps, REST snapshots, last id before the gap, the gap, the final id)
    let (steps, snapshots, before, gap, last) = match site.venue() {
        Venue::Binance => (
            vec![
                m.binance_depth(95, 101),
                Step::Pause(PAUSE),
                m.binance_depth(102, 103),
                // 104 to 109 never come.
                m.binance_depth(110, 112),
                Step::Pause(PAUSE),
                m.binance_depth(113, 121),
            ],
            vec![m.binance_snapshot(100), m.binance_snapshot(120)],
            103,
            (104, 110),
            121,
        ),
        Venue::Bybit => (
            vec![
                Step::Recv,
                m.bybit_book("snapshot", 10),
                m.bybit_book("delta", 11),
                m.bybit_book("delta", 12),
                // 13 and 14 never come.
                m.bybit_book("delta", 15),
                // Unsubscribe and subscribe; an old delta may still come.
                Step::Recv,
                Step::Recv,
                m.bybit_book("delta", 16),
                m.bybit_book("snapshot", 20),
                m.bybit_book("delta", 21),
            ],
            vec![],
            12,
            (13, 15),
            21,
        ),
        _ => (
            vec![
                Step::Recv,
                m.okx_book("snapshot", -1, 10),
                m.okx_book("update", 10, 15),
                // The update from 15 to 18 never comes.
                m.okx_book("update", 18, 20),
                Step::Recv,
                Step::Recv,
                m.okx_book("update", 20, 22),
                m.okx_book("snapshot", -1, 30),
                m.okx_book("update", 30, 31),
            ],
            vec![],
            15,
            (16, 19),
            31,
        ),
    };
    let fake = start(site, move |_| steps.clone(), snapshots).await?;
    let mut stream =
        client(site, &fake)?.order_book(site.book_symbol(), DEPTH).await.map_err(show)?;

    books_until(&mut stream, before).await?;
    match next(&mut stream).await? {
        Event::Gap(g) if g.channel == Channel::Book && (g.expected, g.received) == gap => {}
        other => return Err(format!("expected a book gap {gap:?}, got {other:?}")),
    }
    match next(&mut stream).await? {
        Event::Resynced { cause: ResyncCause::Desync(Desync::OutOfSequence { .. }), .. } => {}
        other => return Err(format!("expected a resync, got {other:?}")),
    }
    let top = books_until(&mut stream, last).await?.pop();
    let Some(Event::Book(top)) = top else { return Err("no book after the resync".into()) };
    ensure!(top.update_id == last, "the book is at {} instead of {last}", top.update_id);
    let bid = Level::new(Decimal::from(100), Decimal::from(last));
    ensure!(top.best_bid() == Some(bid), "best bid {:?} after the resync", top.best_bid());

    if site.venue() != Venue::Binance {
        let sent = fake.log.sent();
        ensure!(
            sent.len() == 3
                && sent[1].contains("unsubscribe")
                && sent[2].contains(r#""subscribe""#),
            "expected unsubscribe and subscribe after the gap, got {sent:?}"
        );
    }
    Ok(Checked::Passed)
}

async fn reconnect(site: Site) -> CheckResult {
    let m = Messages::new(site);
    let (first, second, snapshots, before, after) = match site.venue() {
        Venue::Binance => (
            vec![
                m.binance_depth(95, 101),
                Step::Pause(PAUSE),
                m.binance_depth(102, 103),
                Step::Pause(PAUSE),
                Step::Close,
            ],
            vec![m.binance_depth(104, 106)],
            vec![m.binance_snapshot(100), m.binance_snapshot(105)],
            103,
            106,
        ),
        Venue::Bybit => (
            vec![Step::Recv, m.bybit_book("snapshot", 10), m.bybit_book("delta", 11), Step::Close],
            vec![Step::Recv, m.bybit_book("snapshot", 50)],
            vec![],
            11,
            50,
        ),
        _ => (
            vec![
                Step::Recv,
                m.okx_book("snapshot", -1, 10),
                m.okx_book("update", 10, 11),
                Step::Close,
            ],
            vec![Step::Recv, m.okx_book("snapshot", -1, 50)],
            vec![],
            11,
            50,
        ),
    };
    let script = move |n| if n == 1 { first.clone() } else { second.clone() };
    let fake = start(site, script, snapshots).await?;
    let mut stream =
        client(site, &fake)?.order_book(site.book_symbol(), DEPTH).await.map_err(show)?;

    books_until(&mut stream, before).await?;
    match next(&mut stream).await? {
        Event::Reconnected { connection: 2, .. } => {}
        other => return Err(format!("expected a reconnect, got {other:?}")),
    }
    match next(&mut stream).await? {
        Event::Resynced { cause: ResyncCause::Reconnect, .. } => {}
        other => return Err(format!("expected a resync, got {other:?}")),
    }
    match next(&mut stream).await? {
        Event::Book(top) if top.update_id == after => Ok(Checked::Passed),
        other => Err(format!("expected the book at {after}, got {other:?}")),
    }
}

async fn trade_gap(site: Site) -> CheckResult {
    let m = Messages::new(site);
    // (steps, ids before the gap, the gap, the id after it)
    let (steps, before, gap, after) = match site.venue() {
        Venue::Binance => {
            ([1, 2, 5, 6].map(|id| m.binance_trade(id)).to_vec(), vec!["1", "2"], (3, 5), "5")
        }
        Venue::Bybit => {
            return Ok(Checked::NotApplicable(
                "Bybit's trade ids do not run one by one per symbol, so a missing trade \
                 cannot be told from the ids.",
            ));
        }
        _ => {
            // Fill 1, fills 2 to 4 in one trade, then fills 7 and 8.
            let mut steps = vec![Step::Recv];
            steps.extend([(1, 1), (4, 3), (8, 2)].map(|(id, count)| m.okx_trade(id, count)));
            (steps, vec!["1", "4"], (5, 7), "8")
        }
    };
    let fake = start(site, move |_| steps.clone(), vec![]).await?;
    let mut stream = client(site, &fake)?.trades(&[site.book_symbol()]).await.map_err(show)?;

    for id in before {
        match next(&mut stream).await? {
            Event::Trade(t) if t.id == id => {}
            other => return Err(format!("expected trade {id}, got {other:?}")),
        }
    }
    match next(&mut stream).await? {
        Event::Gap(g) if g.channel == Channel::Trades && (g.expected, g.received) == gap => {}
        other => return Err(format!("expected a trade gap {gap:?}, got {other:?}")),
    }
    match next(&mut stream).await? {
        Event::Trade(t) if t.id == after => Ok(Checked::Passed),
        other => Err(format!("expected trade {after}, got {other:?}")),
    }
}

async fn unknown_symbol(site: Site) -> CheckResult {
    let fake = start(site, |_| vec![], vec![]).await?;
    let client = client(site, &fake)?;
    match client.order_book(site.unknown_symbol(), DEPTH).await {
        Err(Error::Unsupported(_) | Error::Protocol(_)) => {}
        Err(other) => return Err(format!("refused with an unexpected error: {other}")),
        Ok(_) => return Err(format!("{} was accepted", site.unknown_symbol())),
    }
    ensure!(fake.log.ws().is_empty(), "a WebSocket connection was opened");
    Ok(Checked::Passed)
}

// ---- The fake venue ----

/// Starts a fake of the site's venue. Its REST API lists the recorded
/// symbols, refuses `NOPE` symbols the way the venue does, and answers
/// Binance's depth calls with `snapshots` in turn (the last one repeats).
async fn start<S>(site: Site, script: S, snapshots: Vec<String>) -> Result<Fake, String>
where
    S: Fn(u64) -> Vec<Step> + Send + Sync + 'static,
{
    let instruments = reference::instruments(site).map_err(|e| e.to_string())?;
    let rest = move |target: &str, n: usize| -> Reply {
        let path = target.split('?').next().unwrap_or_default();
        let unknown = target.contains("NOPE");
        match path {
            "/api/v3/exchangeInfo" if unknown => {
                Reply::status(400, r#"{"code":-1121,"msg":"Invalid symbol."}"#)
            }
            "/v5/market/instruments-info" if unknown => Reply::ok(
                r#"{"retCode":0,"retMsg":"OK","result":{"category":"spot","list":[]},"retExtInfo":{},"time":1}"#,
            ),
            "/api/v5/public/instruments" if unknown => Reply::ok(
                r#"{"code":"51001","data":[],"msg":"Instrument ID, Instrument ID code, or Spread ID doesn't exist."}"#,
            ),
            "/api/v3/exchangeInfo"
            | "/v5/market/instruments-info"
            | "/api/v5/public/instruments" => Reply::ok(instruments.clone()),
            "/api/v3/depth" if !snapshots.is_empty() => {
                Reply::ok(snapshots[(n - 1).min(snapshots.len() - 1)].clone())
            }
            _ => Reply::status(404, r#"{"code":-1,"msg":"not found"}"#),
        }
    };
    fake::start(script, rest).await.map_err(|e| format!("starting the fake venue: {e}"))
}

fn client(site: Site, fake: &Fake) -> Result<AnyClient, String> {
    AnyClient::fake(site, &fake.ws_base, &fake.rest_base).map_err(show)
}

/// A recording as steps. Bybit and OKX send nothing before the subscription;
/// Binance subscribes in the URL.
fn replay_steps(site: Site, recording: &str) -> Vec<Step> {
    let mut steps = Vec::new();
    if site.venue() != Venue::Binance {
        steps.push(Step::Recv);
    }
    steps.extend(recording.lines().map(|line| Step::Send(line.to_string())));
    steps
}

/// Handmade messages for the site's book symbol. Each book update sets the
/// bid at 100 to its id and keeps the ask at 101.
struct Messages {
    symbol: &'static str,
}

impl Messages {
    fn new(site: Site) -> Self {
        Self { symbol: site.book_symbol() }
    }

    fn binance_depth(&self, first: u64, last: u64) -> Step {
        let (s, lower) = (self.symbol, self.symbol.to_lowercase());
        Step::Send(format!(
            r#"{{"stream":"{lower}@depth@100ms","data":{{"e":"depthUpdate","E":{last},"s":"{s}","U":{first},"u":{last},"b":[["100.00","{last}"]],"a":[["101.00","1.0"]]}}}}"#
        ))
    }

    fn binance_snapshot(&self, id: u64) -> String {
        format!(r#"{{"lastUpdateId":{id},"bids":[["100.00","1.0"]],"asks":[["101.00","1.0"]]}}"#)
    }

    fn binance_trade(&self, id: u64) -> Step {
        let (s, lower) = (self.symbol, self.symbol.to_lowercase());
        Step::Send(format!(
            r#"{{"stream":"{lower}@trade","data":{{"e":"trade","E":{id},"s":"{s}","t":{id},"p":"100.5","q":"0.25","T":{id},"m":false,"M":true}}}}"#
        ))
    }

    fn bybit_book(&self, kind: &str, u: u64) -> Step {
        let s = self.symbol;
        Step::Send(format!(
            r#"{{"topic":"orderbook.50.{s}","ts":{u},"type":"{kind}","data":{{"s":"{s}","b":[["100","{u}"]],"a":[["101","1"]],"u":{u},"seq":{u}}},"cts":{u}}}"#
        ))
    }

    fn okx_book(&self, action: &str, prev: i64, seq: u64) -> Step {
        let s = self.symbol;
        Step::Send(format!(
            r#"{{"arg":{{"channel":"books","instId":"{s}"}},"action":"{action}","data":[{{"asks":[["101","1","0","1"]],"bids":[["100","{seq}","0","1"]],"ts":"{seq}","checksum":0,"prevSeqId":{prev},"seqId":{seq}}}]}}"#
        ))
    }

    fn okx_trade(&self, id: u64, count: u64) -> Step {
        let s = self.symbol;
        Step::Send(format!(
            r#"{{"arg":{{"channel":"trades","instId":"{s}"}},"data":[{{"instId":"{s}","tradeId":"{id}","px":"100.5","sz":"0.25","side":"buy","ts":"{id}","count":"{count}","source":"0","seqId":{id}}}]}}"#
        ))
    }
}

// ---- Reading the stream ----

fn show(error: Error) -> String {
    error.to_string()
}

async fn next(stream: &mut EventStream) -> Result<Event, String> {
    match tokio::time::timeout(WAIT, stream.next()).await {
        Ok(Some(Ok(event))) => Ok(event),
        Ok(Some(Err(error))) => Err(format!("error item: {error}")),
        Ok(None) => Err("the stream ended".into()),
        Err(_) => Err(format!("nothing came for {WAIT:?}")),
    }
}

/// Book events until one reaches `update_id`.
async fn books_until(stream: &mut EventStream, update_id: u64) -> Result<Vec<Event>, String> {
    let mut seen = Vec::new();
    loop {
        let event = next(stream).await?;
        let done = matches!(&event, Event::Book(top) if top.update_id >= update_id);
        if !matches!(event, Event::Book(_)) {
            return Err(format!("expected book events up to {update_id}, got {event:?}"));
        }
        seen.push(event);
        if done {
            return Ok(seen);
        }
    }
}

/// The whole `CONFORMANCE.md`, from the result of [`run_all`].
pub fn document(matrix: &Matrix) -> String {
    let mut text = String::from(
        "# Conformance\n\n\
         <!-- Generated by `cargo run -p venuewire-conformance -- replay --write CONFORMANCE.md`.\n\
         Do not edit by hand: a test fails when this file is out of date. -->\n\n\
         What each venue client is checked against, the same way for every site. The\n\
         checks live in [`conformance/`](conformance/).\n\n\
         ## Replay checks\n\n\
         Recorded exchange traffic from [`fixtures/`](fixtures/) and handmade cases, played\n\
         through local WebSocket and REST servers that answer like the venue. They run on\n\
         every pull request.\n\n",
    );
    text.push_str(&matrix.to_markdown(false));
    text.push_str("\n### What each check does\n\n");
    for check in ReplayCheck::ALL {
        text.push_str(&format!("- **{}**: {}\n", check.title(), check.description()));
    }
    text.push_str(
        "\n## Live checks\n\n\
         Every night, [`nightly-live.yml`](.github/workflows/nightly-live.yml) runs read-only\n\
         checks against each site's public endpoints, for 60 seconds each:\n\n\
         - **Live book**: the site's BTC order book must update, never be crossed, and give\n  \
         no errors. A gap is allowed when a resync follows within 15 seconds.\n\
         - **Live trades**: trades of the site's busiest symbols must come, with no errors\n  \
         and no gap. A site with no trade in those 60 seconds gets up to 10 minutes for\n  \
         its first, since some are quiet for minutes at a time.\n\n\
         The results are in each run's summary. A failed night opens an issue labelled\n\
         `live-check`. A site that refuses the runner, such as by country, shows as\n\
         `blocked` and does not fail the run.\n\n\
         [![Nightly live checks](https://github.com/0xmrpinheiro/venuewire/actions/workflows/nightly-live.yml/badge.svg)](https://github.com/0xmrpinheiro/venuewire/actions/workflows/nightly-live.yml)\n",
    );
    text
}
