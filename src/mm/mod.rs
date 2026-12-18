//! Arcus market maker hedged on Robinhood Lighter.
//!
//! One engine task owns all trading state. Feed tasks and REST calls send it
//! `Event`s; the web reads a JSON snapshot it publishes and sends `Command`s.

pub mod arcus_api;
pub mod band;
pub mod binance;
pub mod db;
pub mod engine;
pub mod feeds;
pub mod funding;
pub mod ladder;
pub mod refgap;
pub mod live;
mod pnl;
pub mod rh;
pub mod rh_orders;
pub mod smoke;
pub mod store;
pub mod web;

use anyhow::{Context, Result};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use zeroize::Zeroizing;

pub struct MarketDef {
    pub symbol: &'static str,
    pub arcus_name: &'static str,
    pub arcus_id: u16,
    pub rh_id: u16,
    /// The Binance USD-M perp that leads it; None where Binance lists none
    /// (the lead then stays off for that market).
    pub bn_symbol: Option<&'static str>,
    /// rh's funding where it charges a flat rate whatever its premium, bp
    /// per hour; None where the premium sets it. USO: 0.04 in 167 of the 168
    /// settled hours to 11-26 06:00 UTC (the other 0.1), its mark anywhere
    /// from 49 bp under its index to 44 over.
    pub rh_flat_bps_h: Option<f64>,
}

/// Every market is logged, banded and traded in its own lane, started and
/// stopped on its own. A new market is one more row here, appended: the
/// ledger and basis logs name markets by symbol, the page by position.
pub const MARKETS: [MarketDef; 12] = [
    MarketDef { symbol: "NVDA", arcus_name: "NVDA-USD", arcus_id: 28, rh_id: 15, bn_symbol: Some("NVDAUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "SPY", arcus_name: "SPY-USD", arcus_id: 23, rh_id: 26, bn_symbol: Some("SPYUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "QQQ", arcus_name: "QQQ-USD", arcus_id: 24, rh_id: 25, bn_symbol: Some("QQQUSDT"), rh_flat_bps_h: None },
    // 11-19: Arcus is paired with rh only, here; AAPL and GOOGL join (shown, not armed).
    MarketDef { symbol: "AAPL", arcus_name: "AAPL-USD", arcus_id: 30, rh_id: 10, bn_symbol: Some("AAPLUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "GOOGL", arcus_name: "GOOGL-USD", arcus_id: 14, rh_id: 12, bn_symbol: Some("GOOGLUSDT"), rh_flat_bps_h: None },
    // 11-19: every other stock trading over $2M a day on both venues, and
    // TSLA (shown, not armed). No coins: Arcus charges them 1.5 bps maker.
    MarketDef { symbol: "AMZN", arcus_name: "AMZN-USD", arcus_id: 31, rh_id: 11, bn_symbol: Some("AMZNUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "AMD", arcus_name: "AMD-USD", arcus_id: 9, rh_id: 29, bn_symbol: Some("AMDUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "SPCX", arcus_name: "SPCX-USD", arcus_id: 38, rh_id: 18, bn_symbol: Some("SPCXUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "MU", arcus_name: "MU-USD", arcus_id: 16, rh_id: 31, bn_symbol: Some("MUUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "CRCL", arcus_name: "CRCL-USD", arcus_id: 19, rh_id: 24, bn_symbol: Some("CRCLUSDT"), rh_flat_bps_h: None },
    MarketDef { symbol: "USO", arcus_name: "USO-USD", arcus_id: 22, rh_id: 22, bn_symbol: None, rh_flat_bps_h: Some(0.04) },
    MarketDef { symbol: "TSLA", arcus_name: "TSLA-USD", arcus_id: 29, rh_id: 16, bn_symbol: Some("TSLAUSDT"), rh_flat_bps_h: None },
];

/// Wall-clock ms of one Arcus request: when the engine decided it, when its
/// task handed it to the network, and when the reply (or error) came back.
/// The gaps split our own queueing from the network and Arcus. 0 = untimed.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Timing {
    pub decided_ms: u64,
    pub sent_ms: u64,
    pub done_ms: u64,
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug)]
pub enum Event {
    Connected { venue: String, up: bool },
    /// A socket delivered a frame: 0 = Arcus, 1 = rh.
    Alive { venue: usize, at_ms: u64 },
    Note(String),
    ArcusBook { market: usize, touch: ladder::Touch, at_ms: u64 },
    ArcusBookUnavailable { market: usize },
    /// Top levels from Arcus's full-book channel.
    ArcusDepth { market: usize, depth: live::Depth, at_ms: u64 },
    /// Arcus's oracle and mark price for one market.
    ArcusRef { market: usize, oracle: Option<f64>, mark: Option<f64>, at_ms: u64 },
    ArcusAccount { channel: String, snapshot: bool, contents: Value },
    RhBook { market: usize, touch: ladder::Touch, depth: live::Depth, at_ms: u64 },
    RhBookUnavailable { market: usize },
    RhFunding { market: usize, bps_per_hour: f64 },
    /// rh's index and mark price and its published premium for one market.
    RhRef { market: usize, index: Option<f64>, mark: Option<f64>, premium: Option<f64>, at_ms: u64 },
    RhAccount { snapshot: bool, frame: Value },
    /// The first copy of a Binance book update or trade, stamped on arrival.
    Binance { frame: binance::Frame, at_ms: u64 },
    /// One Binance socket came up or went down.
    BnFeed { conn: usize, up: bool },
    /// Reply to an Arcus REST call the engine spawned for one market.
    ArcusReply { market: usize, client_id: String, action: &'static str, result: Result<arcus_api::Reply, String>, timing: Timing },
    /// Outcome of one rh hedge IOC, and the client order index it carried.
    HedgeSent { id: u64, client_order_index: i64, result: Result<rh::Sent, String> },
    /// Orders from rh's private order stream (observe only), stamped on arrival.
    RhOrders { snapshot: bool, orders: Vec<rh_orders::OrderUpdate>, at_ms: u64 },
    ArcusPositionsRest(Result<Value, String>),
    ArcusAccountRest(Result<Value, String>),
    ArcusRateLimit { rtt_ms: u64, result: Result<Value, String> },
    /// Our resting orders in one market.
    ArcusOpenOrders { market: usize, asked_ms: u64, result: Result<Value, String> },
    ArcusMarkets(Result<Value, String>),
    ArcusKeys(Result<Value, String>),
    RhPositionsRest { asked_ms: u64, result: Result<Vec<(u16, f64, Option<f64>)>, String> },
    /// The rh account: collateral and each market's leverage setting.
    RhAccountRest(Result<Value, String>),
    /// Outcome of an rh leverage change.
    LeverageSet { market_index: i16, initial_margin_fraction: u16, result: Result<(), String> },
    RhDetails(Result<Value, String>),
    KeyCheck { venue: &'static str, ok: bool, detail: String },
    /// A week of one market's settled funding on one venue, bps per hour.
    FundingRates { market: usize, venue: funding::Venue, result: Result<Vec<(u64, f64)>, String> },
    /// One market's Arcus funding payments.
    ArcusFundingPayments { market: usize, result: Result<Vec<funding::Payment>, String> },
}

/// Page-state demand, shared by the web handler and the engine. Building the
/// page state costs ~0.6 ms of the engine loop with 17 markets, so the engine
/// builds it only when `/api/state` asked since its last build, not four
/// times a second whether or not anyone is reading.
#[derive(Clone, Debug, Default)]
pub struct StateReads(Arc<std::sync::atomic::AtomicU64>);

impl StateReads {
    /// A reader wants a state built after this call.
    pub fn ask(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// The newest read number, if a reader asked after `served`.
    pub fn pending_since(&self, served: u64) -> Option<u64> {
        let asked = self.0.load(std::sync::atomic::Ordering::Acquire);
        (asked != served).then_some(asked)
    }
}

#[derive(Debug)]
pub enum Command {
    /// Start one market (an index into MARKETS).
    Arm(usize),
    Disarm(usize),
    /// Stop every market: the operator's shutdown.
    DisarmAll,
    Maintenance { paused: bool, reply: oneshot::Sender<Result<Vec<String>, String>> },
    Flatten(usize),
    /// The hedger, shared by every market.
    Hedger(bool),
    Params(usize, ladder::Params),
    PatchParams(usize, serde_json::Map<String, Value>),
    /// The five-minute live tail for a page that just connected.
    LiveSeed(oneshot::Sender<String>),
    /// One market's spread history over the trailing window.
    History { market: usize, window_s: u64, reply: oneshot::Sender<String> },
    /// One market's funding panel: settled rates and payments.
    Funding { market: usize, reply: oneshot::Sender<String> },
}

/// An rh leverage change for the hedge task, which owns the nonce.
/// `initial_margin_fraction` is in hundredths of a percent (500 = 5% = 20x).
#[derive(Debug)]
pub struct RhLeverage {
    pub market_index: i16,
    pub initial_margin_fraction: u16,
}

/// One rh hedge for the hedge task, which owns the nonce.
#[derive(Debug)]
pub struct HedgeOrder {
    pub id: u64,
    pub market_index: i16,
    pub units: rh::Units,
    pub is_ask: bool,
    pub qty: f64,
    pub price: f64,
}

pub struct ArcusCredential {
    pub address: String,
    pub account_index: u8,
    pub public_key: String,
    pub seed: Zeroizing<[u8; 32]>,
}

pub struct RhCredential {
    pub account_index: i64,
    pub api_key_index: u8,
    pub public_key: String,
    pub key: Zeroizing<[u8; 40]>,
}

fn decode<const N: usize>(text: &str) -> Option<Zeroizing<[u8; N]>> {
    let mut out = Zeroizing::new([0u8; N]);
    hex::decode_to_slice(text.trim().trim_start_matches("0x"), &mut out[..]).ok()?;
    Some(out)
}

/// The credential files systemd decrypts into $CREDENTIALS_DIRECTORY. A
/// missing file leaves that venue unarmable; the app still watches.
fn credentials() -> (Option<ArcusCredential>, Option<RhCredential>) {
    let Some(dir) = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from) else {
        return (None, None);
    };
    let read = |name: &str| -> Option<Zeroizing<Vec<u8>>> { std::fs::read(dir.join(name)).ok().map(Zeroizing::new) };
    let arcus = read("arcus").and_then(|bytes| {
        let v: Value = serde_json::from_slice(&bytes).ok()?;
        Some(ArcusCredential {
            address: v["wallet_address"].as_str()?.to_owned(),
            account_index: u8::try_from(v["account_index"].as_u64()?).ok()?,
            public_key: v["public_identifier"].as_str()?.trim_start_matches("0x").to_lowercase(),
            seed: decode::<32>(v["private_key"].as_str()?)?,
        })
    });
    let rh = read("rh-lighter").and_then(|bytes| {
        let v: Value = serde_json::from_slice(&bytes).ok()?;
        Some(RhCredential {
            account_index: v["account_index"].as_i64()?,
            api_key_index: u8::try_from(v["api_key_index"].as_u64()?).ok()?,
            public_key: v["public_identifier"].as_str()?.trim_start_matches("0x").to_lowercase(),
            key: decode::<40>(v["private_key"].as_str()?)?,
        })
    });
    (arcus, rh)
}

/// `ARCUS_ORDERS_HTTP2=on` (or 1/true) sends Arcus orders on their own
/// HTTP/2 client. Off by default: orders share the HTTP/1.1 client as before.
fn orders_http2() -> bool {
    orders_http2_from(std::env::var("ARCUS_ORDERS_HTTP2").ok().as_deref())
}

fn orders_http2_from(value: Option<&str>) -> bool {
    matches!(value.map(|v| v.trim().to_ascii_lowercase()).as_deref(), Some("on" | "1" | "true"))
}

/// Arcus orders on one warm, multiplexed HTTP/2 connection. Over HTTP/1.1,
/// orders that overlap queue for a connection or open a cold one (TCP+TLS
/// to the Cloudflare edge is 15-18 ms). place/cancel p90 was 47 ms alone,
/// 76 ms with 2-3 others in flight, 109 ms with 4-7. Only small order
/// requests ride it: sharing one HTTP/2 connection with large reads can
/// starve orders. Pings keep it open while idle.
fn order_http2_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .user_agent("arcus-mm/0.1")
        .tcp_nodelay(true)
        .pool_idle_timeout(None)
        .http2_keep_alive_interval(Duration::from_secs(15))
        .http2_keep_alive_timeout(Duration::from_secs(5))
        .http2_keep_alive_while_idle(true)
        .build()?)
}

pub async fn run(state_dir: PathBuf) -> Result<()> {
    std::fs::create_dir_all(&state_dir).context("state directory")?;
    // Hedge signatures take a precomputed nonce point instead of computing it.
    crate::lighter::start_nonce_pool();
    let port: u16 = std::env::var("MM_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8792);
    let origin = std::env::var("ARCUS_MM_ORIGIN").unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
    let http = reqwest::Client::builder()
        .user_agent("arcus-mm/0.1")
        .pool_idle_timeout(Duration::from_secs(60))
        .tcp_nodelay(true)
        .http1_only()
        .build()?;

    let (arcus_cred, rh_cred) = credentials();
    let (events_tx, events_rx) = mpsc::channel::<Event>(8192);
    let (replies_tx, replies_rx) = mpsc::channel::<Event>(1024);
    let (commands_tx, commands_rx) = mpsc::channel::<Command>(64);
    let (state_tx, state_rx) = watch::channel(Arc::new(String::from("{}")));
    let (live_tx, live_rx) = watch::channel(Arc::new(String::from("{}")));
    let state_reads = StateReads::default();

    let arcus_client = match &arcus_cred {
        Some(c) => {
            let mut client = arcus_api::Client::new(http.clone(), &c.seed, &c.address, c.account_index)?;
            if orders_http2() {
                eprintln!("arcus-mm: Arcus orders ride their own HTTP/2 connection (ARCUS_ORDERS_HTTP2)");
                client = client.with_order_http(order_http2_client()?);
            }
            anyhow::ensure!(client.api_key() == c.public_key, "the Arcus credential's public key does not match its signing key");
            Some(Arc::new(client))
        }
        None => None,
    };

    // The hedge task owns the rh client and its nonce; hedges run one at a time.
    let (hedge_tx, mut hedge_rx) = mpsc::channel::<HedgeOrder>(16);
    let (leverage_tx, mut leverage_rx) = mpsc::channel::<RhLeverage>(4);
    let rh_account = rh_cred.as_ref().map(|c| c.account_index);
    if let Some(cred) = rh_cred {
        // Observe only: log what rh's order stream says about each hedge.
        let observer = rh_orders::Auth::new(cred.key.clone(), cred.account_index, cred.api_key_index);
        tokio::spawn(rh_orders::run(events_tx.clone(), observer));
        let mut client = rh::Client::new(http.clone(), cred.key, cred.account_index, cred.api_key_index);
        let derived = client.public_key_hex()?;
        anyhow::ensure!(derived == cred.public_key, "the rh credential's public key does not match its private key");
        let tx = replies_tx.clone();
        tokio::spawn(async move {
            let checked = match client.registered_key().await {
                Ok(Some(k)) if k == derived => Ok(format!("slot {} holds this key", client.api_key_index)),
                Ok(Some(k)) => Err(format!("rh slot {} holds {}…, not this key", client.api_key_index, &k[..k.len().min(12)])),
                Ok(None) => Err(format!("rh key slot {} is empty", client.api_key_index)),
                Err(e) => Err(format!("rh key check failed: {e:#}")),
            };
            let ok = checked.is_ok();
            let detail = checked.unwrap_or_else(|e| e);
            let _ = tx.send(Event::KeyCheck { venue: "rh", ok, detail }).await;
            // Hold the next nonce in hand and keep a warm WS for hedge IOCs,
            // falling back to REST with identical signed bytes if WS drops.
            let _ = client.prime_nonce().await;
            let mut ws_sender = rh::WsSender::new();
            ws_sender.connect().await;
            let mut retry = tokio::time::interval(Duration::from_secs(2));
            let mut keep = tokio::time::interval(Duration::from_secs(20));
            // Hedges first; a leverage change waits for any queued hedge.
            loop {
                let mut failed = false;
                tokio::select! {
                    biased;
                    Some(order) = hedge_rx.recv() => {
                        let client_order_index = (now_ms() % 1_000_000_000_000) as i64;
                        let result = ws_sender
                            .send_ioc(&mut client, order.market_index, order.units, order.is_ask, order.qty, order.price, client_order_index)
                            .await
                            .map_err(|e| format!("{e:#}"));
                        failed = result.is_err();
                        let _ = tx.send(Event::HedgeSent { id: order.id, client_order_index, result }).await;
                    }
                    Some(ask) = leverage_rx.recv() => {
                        let result = client
                            .update_leverage(ask.market_index, ask.initial_margin_fraction)
                            .await
                            .map(|_| ())
                            .map_err(|e| format!("{e:#}"));
                        failed = result.is_err();
                        let _ = tx.send(Event::LeverageSet { market_index: ask.market_index,
                            initial_margin_fraction: ask.initial_margin_fraction, result }).await;
                    }
                    _ = ws_sender.next_idle() => {}
                    _ = retry.tick(), if !ws_sender.is_connected() => {
                        ws_sender.connect().await;
                    }
                    _ = keep.tick(), if ws_sender.is_connected() => {
                        ws_sender.ping().await;
                    }
                    else => break,
                }
                if failed {
                    let _ = client.prime_nonce().await;
                }
            }
        });
    }

    let engine = engine::Engine::new(engine::Setup {
        state_dir: state_dir.clone(),
        http: http.clone(),
        arcus: arcus_client,
        arcus_address: arcus_cred.as_ref().map(|c| c.address.to_lowercase()),
        rh_account,
        hedges: hedge_tx,
        leverage: leverage_tx,
        events: events_tx.clone(),
        replies: replies_tx.clone(),
        state: state_tx,
        state_reads: state_reads.clone(),
        live: live_tx,
    })?;
    tokio::spawn(feeds::arcus(
        events_tx.clone(),
        replies_tx.clone(),
        arcus_cred.as_ref().map(|c| c.address.to_lowercase()),
        arcus_cred.as_ref().map(|c| c.account_index).unwrap_or(0),
    ));
    tokio::spawn(feeds::robinhood(events_tx.clone(), replies_tx.clone(), rh_account));
    tokio::spawn(binance::run(events_tx.clone()));
    let engine_task = tokio::spawn(engine.run(events_rx, replies_rx, commands_rx));

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let stop_commands = commands_tx.clone();
    let app = web::router(web::AppState::new(state_rx, state_reads, live_rx, commands_tx, origin, state_dir.join(db::FILE)));
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        // Pull the quotes before exiting; the dead man's switch is the backstop.
        let _ = stop_commands.send(Command::DisarmAll).await;
        tokio::time::sleep(Duration::from_millis(2_500)).await;
    });
    tokio::select! {
        result = server => result?,
        result = engine_task => result?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arcus_orders_take_http2_only_when_switched_on() {
        for on in ["on", "1", "true", " ON "] {
            assert!(orders_http2_from(Some(on)), "{on}");
        }
        for off in [None, Some(""), Some("off"), Some("0"), Some("yes please")] {
            assert!(!orders_http2_from(off), "{off:?}");
        }
    }
    use std::collections::HashSet;

    #[test]
    fn markets_are_appended_after_the_first_five() {
        // The page names a market by its place: the first five keep theirs.
        let first: Vec<&str> = MARKETS.iter().take(5).map(|m| m.symbol).collect();
        assert_eq!(first, ["NVDA", "SPY", "QQQ", "AAPL", "GOOGL"]);
    }

    #[test]
    fn no_two_markets_share_a_symbol_or_a_venue_id() {
        assert_eq!(MARKETS.iter().map(|m| m.symbol).collect::<HashSet<_>>().len(), MARKETS.len());
        assert_eq!(MARKETS.iter().map(|m| m.arcus_id).collect::<HashSet<_>>().len(), MARKETS.len());
        assert_eq!(MARKETS.iter().map(|m| m.rh_id).collect::<HashSet<_>>().len(), MARKETS.len());
        for m in &MARKETS {
            assert_eq!(m.arcus_name, format!("{}-USD", m.symbol));
            assert!(m.bn_symbol.is_none_or(|b| b == format!("{}USDT", m.symbol)), "{}", m.symbol);
        }
    }

    #[test]
    fn lists_the_stocks_that_trade_2m_a_day_on_both_venues() {
        // 11-19, from both venues' markets listings.
        let row = |s: &str| MARKETS.iter().find(|m| m.symbol == s).map(|m| (m.arcus_id, m.rh_id));
        assert_eq!(row("AMZN"), Some((31, 11)));
        assert_eq!(row("AMD"), Some((9, 29)));
        assert_eq!(row("SPCX"), Some((38, 18)));
        assert_eq!(row("MU"), Some((16, 31)));
        assert_eq!(row("CRCL"), Some((19, 24)));
        assert_eq!(row("USO"), Some((22, 22)));
        assert_eq!(row("TSLA"), Some((29, 16)));
        // Arcus charges coins a maker fee: none is listed.
        assert_eq!(["BTC", "ETH", "SOL", "ZEC"].map(row), [None; 4]);
    }
}
