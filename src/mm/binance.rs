//! Binance USD-M futures: the lead price for our markets.
//!
//! Raced across public streams on NVDAUSDT:
//! `bookTicker` and the raw `@trade` stream on the routed `/public` path are
//! the fastest, each first about half the time for the same matching event,
//! up to ~5 ms apart. `aggTrade` (`/market`) runs ~135-150 ms late and
//! `depth@0ms` ~20 ms late; futures have no binary (SBE) feed. So the maker
//! reads both fast streams over several sockets pinned to different gateway
//! IPs, and the first copy of each update wins.

use super::{Event, MARKETS, ladder::Touch, now_ms};
use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpStream, sync::mpsc, time};
use tokio_tungstenite::{client_async_tls, tungstenite::Message};

pub const HOST: &str = "fstream.binance.com";
/// Binance's price tick on our markets.
const TICK: f64 = 0.01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    Book,
    Trade,
}

/// Two sockets per stream, each on its own gateway IP.
pub const SOCKETS: [Stream; 4] = [Stream::Book, Stream::Book, Stream::Trade, Stream::Trade];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Frame {
    /// A `bookTicker`: the touch as of update `u`, which matched at `t_ms`.
    Book { market: usize, u: u64, touch: Touch, t_ms: u64 },
    /// A raw trade; `buy` when the buyer took liquidity.
    Trade { market: usize, id: u64, price: f64, qty: f64, buy: bool, t_ms: u64 },
}

fn number(v: &Value) -> Option<f64> {
    v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_f64()).filter(|x: &f64| x.is_finite())
}

fn price(v: &Value) -> Option<f64> {
    number(v).filter(|x| *x > 0.0)
}

/// One frame from a combined-stream socket (`{"stream":…,"data":{…}}`) or a
/// raw one. None for anything else, such as a market we do not quote.
///
/// Trades count only when they hit the visible book (`X` = MARKET): Binance
/// also prints `RPI` fills against hidden retail-only orders, and `NA`
/// placeholders with price and size 0 (a few an hour on NVDAUSDT).
pub fn parse(text: &str) -> Option<Frame> {
    let v: Value = serde_json::from_str(text).ok()?;
    let d = if v.get("data").is_some() { &v["data"] } else { &v };
    let symbol = d["s"].as_str()?;
    let market = MARKETS.iter().position(|m| m.bn_symbol == Some(symbol))?;
    match d["e"].as_str()? {
        "bookTicker" => Some(Frame::Book {
            market,
            u: d["u"].as_u64()?,
            touch: Touch { bid: price(&d["b"])?, ask: price(&d["a"])?, bid_size: number(&d["B"])?, ask_size: number(&d["A"])? },
            t_ms: d["T"].as_u64()?,
        }),
        "trade" if d["X"].as_str() == Some("MARKET") => Some(Frame::Trade {
            market,
            id: d["t"].as_u64()?,
            price: price(&d["p"])?,
            qty: price(&d["q"])?,
            // m: the buyer was the maker, so the seller took.
            buy: !d["m"].as_bool()?,
            t_ms: d["T"].as_u64()?,
        }),
        _ => None,
    }
}

/// First copy wins: each market's book updates and trades carry rising ids,
/// so any id at or below the highest seen is a later copy from another
/// socket. A stream silent for 10 s starts over, in case Binance restarts
/// its sequence.
#[derive(Default)]
pub struct Dedupe {
    seen: [[(u64, u64); 2]; MARKETS.len()],
}

impl Dedupe {
    pub fn first(&mut self, frame: &Frame, now: u64) -> bool {
        let (market, k, id) = match *frame {
            Frame::Book { market, u, .. } => (market, 0, u),
            Frame::Trade { market, id, .. } => (market, 1, id),
        };
        let (top, at) = &mut self.seen[market][k];
        if id <= *top && now.saturating_sub(*at) < 10_000 {
            return false;
        }
        *top = id;
        *at = now;
        true
    }
}

/// Binance's touch as the earliest of its two streams shows it. A trade
/// print can land before the bookTicker of the same match: an aggressive buy
/// at a price above the known ask means the ask is at least there now (and
/// a sell below the bid, the bid at most). That floor holds until a book
/// update from that match or later arrives.
#[derive(Clone, Copy, Debug, Default)]
pub struct Book {
    pub touch: Option<Touch>,
    /// When we received what we last applied.
    pub at_ms: u64,
    book_t_ms: u64,
    /// (ask at least, bid at most, from the trade that matched at this time).
    floor: Option<(Option<f64>, Option<f64>, u64)>,
}

impl Book {
    pub fn on_book(&mut self, touch: Touch, t_ms: u64, at_ms: u64) {
        let mut touch = touch;
        if let Some((ask_min, bid_max, trade_t)) = self.floor {
            if t_ms >= trade_t {
                self.floor = None;
            } else {
                clamp(&mut touch, ask_min, bid_max);
            }
        }
        self.touch = Some(touch);
        self.book_t_ms = t_ms;
        self.at_ms = at_ms;
    }

    /// Applies a trade; true when it cleared the whole touch level it hit.
    pub fn on_trade(&mut self, price: f64, qty: f64, buy: bool, t_ms: u64, at_ms: u64) -> bool {
        let Some(mut touch) = self.touch else { return false };
        if t_ms < self.book_t_ms {
            return false;
        }
        let cleared;
        if buy {
            cleared = price > touch.ask + TICK / 2.0 || (price > touch.ask - TICK / 2.0 && qty >= touch.ask_size);
            if price > touch.ask + TICK / 2.0 {
                let (_, bid_max, _) = self.floor.unwrap_or((None, None, t_ms));
                self.floor = Some((Some(price), bid_max, t_ms));
                clamp(&mut touch, Some(price), None);
                touch.ask_size = 0.0;
            }
        } else {
            cleared = price < touch.bid - TICK / 2.0 || (price < touch.bid + TICK / 2.0 && qty >= touch.bid_size);
            if price < touch.bid - TICK / 2.0 {
                let (ask_min, _, _) = self.floor.unwrap_or((None, None, t_ms));
                self.floor = Some((ask_min, Some(price), t_ms));
                clamp(&mut touch, None, Some(price));
                touch.bid_size = 0.0;
            }
        }
        if self.touch != Some(touch) {
            self.touch = Some(touch);
            self.at_ms = at_ms;
        }
        cleared
    }
}

fn clamp(touch: &mut Touch, ask_min: Option<f64>, bid_max: Option<f64>) {
    if let Some(a) = ask_min {
        if touch.ask < a {
            touch.ask = a;
        }
        if touch.bid > touch.ask - TICK {
            touch.bid = touch.ask - TICK;
        }
    }
    if let Some(b) = bid_max {
        if touch.bid > b {
            touch.bid = b;
        }
        if touch.ask < touch.bid + TICK {
            touch.ask = touch.bid + TICK;
        }
    }
}

/// The gap rh keeps over Binance, (rh mid / Binance mid - 1) in bps, as a
/// time-weighted average: each reading counts for as long as it stood.
#[derive(Clone, Copy, Debug)]
pub struct Premium {
    pub bps: f64,
    last: f64,
    last_ms: u64,
    since_ms: u64,
}

impl Premium {
    pub fn update(p: &mut Option<Premium>, reading: f64, now: u64, halflife_s: f64) {
        match p {
            None => *p = Some(Premium { bps: reading, last: reading, last_ms: now, since_ms: now }),
            Some(q) => {
                let dt = now.saturating_sub(q.last_ms) as f64 / 1000.0;
                let weight = 1.0 - (-dt * std::f64::consts::LN_2 / halflife_s.max(1.0)).exp();
                q.bps += weight * (q.last - q.bps);
                q.last = reading;
                q.last_ms = q.last_ms.max(now);
            }
        }
    }

    /// Trusted once it has watched half a halflife.
    pub fn warm(&self, now: u64, halflife_s: f64) -> bool {
        now.saturating_sub(self.since_ms) as f64 >= halflife_s * 500.0
    }
}

/// How far rh is behind Binance, in bps: Binance's mid carried over at the
/// usual gap, against rh's. Positive: rh should be higher.
pub fn lead_bps(bn: Touch, rh: Touch, premium_bps: f64) -> f64 {
    (bn.mid() * (1.0 + premium_bps / 1e4) / rh.mid() - 1.0) * 1e4
}

/// A stored push `dt_ms` later, halving every `release_ms`; 0 at release 0.
pub fn released(stored_bps: f64, dt_ms: u64, release_ms: u64) -> f64 {
    if release_ms == 0 {
        return 0.0;
    }
    stored_bps * 0.5_f64.powf(dt_ms as f64 / release_ms as f64)
}

/// The always-on guard's push on one side: up at once with the lead that
/// endangers it, down only as fast as `released` lets the last push ease.
pub fn smooth_push(lead_side_bps: f64, stored_bps: f64, dt_ms: u64, release_ms: u64) -> f64 {
    lead_side_bps.max(0.0).max(released(stored_bps, dt_ms, release_ms))
}

/// `bn_extra_bps` ramped in with the push, whole from `full_at_bps` up, so
/// the always-on guard has no step where the trigger used to be.
pub fn ramped_extra(push_bps: f64, extra_bps: f64, full_at_bps: f64) -> f64 {
    if full_at_bps <= 0.0 {
        return extra_bps;
    }
    extra_bps * (push_bps / full_at_bps).clamp(0.0, 1.0)
}

// ---- Sockets

/// Every socket, until the process ends. Frames go to the engine only once.
pub async fn run(tx: mpsc::Sender<Event>) {
    let dedupe = Arc::new(Mutex::new(Dedupe::default()));
    for (conn, stream) in SOCKETS.into_iter().enumerate() {
        tokio::spawn(socket(conn, stream, tx.clone(), dedupe.clone()));
    }
}

fn path(stream: Stream) -> String {
    let suffix = if stream == Stream::Book { "bookTicker" } else { "trade" };
    let streams: Vec<String> = MARKETS.iter().filter_map(|m| m.bn_symbol).map(|b| format!("{}@{suffix}", b.to_lowercase())).collect();
    format!("/public/stream?streams={}", streams.join("/"))
}

async fn socket(conn: usize, stream: Stream, tx: mpsc::Sender<Event>, dedupe: Arc<Mutex<Dedupe>>) {
    let mut retry = Duration::from_secs(1);
    let mut attempt = 0_usize;
    loop {
        let started = time::Instant::now();
        let result = session(conn, stream, attempt, &tx, &dedupe).await;
        let _ = tx.send(Event::BnFeed { conn, up: false }).await;
        if let Err(error) = result {
            eprintln!("arcus-mm binance socket {conn}: {error:#}");
        }
        if started.elapsed() >= Duration::from_secs(30) {
            retry = Duration::from_secs(1);
        }
        attempt += 1;
        time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(30));
    }
}

async fn session(conn: usize, stream: Stream, attempt: usize, tx: &mpsc::Sender<Event>, dedupe: &Mutex<Dedupe>) -> Result<()> {
    let mut ips: Vec<SocketAddr> = tokio::net::lookup_host((HOST, 443)).await?.filter(|a| a.is_ipv4()).collect();
    ips.sort();
    ips.dedup();
    if ips.is_empty() {
        bail!("{HOST} resolved to no IPv4 address");
    }
    // Each socket on its own gateway; a reconnect moves on to the next one.
    let addr = ips[(conn + attempt) % ips.len()];
    let tcp = time::timeout(Duration::from_secs(5), TcpStream::connect(addr)).await.context("connect timed out")??;
    tcp.set_nodelay(true)?;
    let url = format!("wss://{HOST}{}", path(stream));
    let (mut ws, _) = time::timeout(Duration::from_secs(8), client_async_tls(url.as_str(), tcp)).await.context("handshake timed out")??;
    tx.send(Event::BnFeed { conn, up: true }).await?;
    loop {
        // Binance pings every few minutes; a socket silent for 20 s is gone.
        let frame = time::timeout(Duration::from_secs(20), ws.next()).await.context("no frames for 20s")?;
        let frame = frame.context("Binance socket ended")??;
        let at_ms = now_ms();
        let text = match frame {
            Message::Text(text) => text,
            Message::Ping(_) => {
                ws.flush().await?;
                continue;
            }
            Message::Close(_) => bail!("Binance closed the socket"),
            _ => continue,
        };
        let Some(frame) = parse(&text) else { continue };
        let first = dedupe.lock().map(|mut d| d.first(&frame, at_ms)).unwrap_or(true);
        if first {
            tx.send(Event::Binance { frame, at_ms }).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_push_rises_at_once_and_halves_each_release() {
        assert_eq!(smooth_push(1.6, 0.0, 0, 1000), 1.6);
        assert!((smooth_push(0.0, 1.6, 1000, 1000) - 0.8).abs() < 1e-12);
        assert!((smooth_push(0.5, 1.6, 2000, 1000) - 0.5).abs() < 1e-12); // 0.4 decayed < 0.5 lead
        assert_eq!(smooth_push(0.3, 1.6, 0, 0), 0.3); // release 0: follows the lead
        assert_eq!(smooth_push(-2.0, 0.0, 0, 1000), 0.0); // the other side's lead never pushes this one
        assert_eq!(smooth_push(0.2, 1.6, 0, 1000), 1.6); // dt 0 (mixed clocks): unchanged
    }

    #[test]
    fn the_extra_ramps_in_with_no_step() {
        assert_eq!(ramped_extra(0.0, 0.5, 1.0), 0.0);
        assert!((ramped_extra(0.5, 0.5, 1.0) - 0.25).abs() < 1e-12);
        assert_eq!(ramped_extra(1.0, 0.5, 1.0), 0.5);
        assert_eq!(ramped_extra(3.0, 0.5, 1.0), 0.5);
        assert!((ramped_extra(0.999, 0.5, 1.0) - ramped_extra(1.001, 0.5, 1.0)).abs() < 0.002);
        assert_eq!(ramped_extra(0.2, 0.5, 0.0), 0.5);
    }

    #[test]
    fn smooth_is_never_more_generous_than_the_step_guard() {
        let (trigger, extra) = (1.0, 0.5);
        let step = |l: f64| if l >= trigger { l + extra } else { 0.0 };
        for i in 0..=400 {
            let l = i as f64 * 0.01;
            let p = smooth_push(l, 0.0, 0, 1000);
            assert!(p + ramped_extra(p, extra, trigger) >= step(l) - 1e-12, "lead {l}");
        }
    }

    fn t(bid: f64, ask: f64, bid_size: f64, ask_size: f64) -> Touch {
        Touch { bid, ask, bid_size, ask_size }
    }

    #[test]
    fn reads_a_book_ticker_from_a_combined_stream() {
        let text = r#"{"stream":"nvdausdt@bookTicker","data":{"e":"bookTicker","u":9930451,"s":"NVDAUSDT","b":"159.85000","B":"53.53","a":"159.86000","A":"0.93","T":1794683091040,"E":1794683091041}}"#;
        assert_eq!(parse(text), Some(Frame::Book { market: 0, u: 9930451, touch: t(159.85, 159.86, 53.53, 0.93), t_ms: 1794683091040 }));
    }

    #[test]
    fn subscribes_only_the_markets_binance_lists() {
        // USO has no Binance perp: an unknown stream name would cost the
        // whole subscription, so it is left out.
        for stream in [Stream::Book, Stream::Trade] {
            let p = path(stream);
            let names: Vec<&str> = p.trim_start_matches("/public/stream?streams=").split('/').collect();
            assert_eq!(names.len(), MARKETS.iter().filter(|m| m.bn_symbol.is_some()).count(), "{p}");
            assert!(names.iter().all(|n| !n.starts_with('@') && !n.starts_with("uso")), "{p}");
        }
        assert!(path(Stream::Book).contains("tslausdt@bookTicker") && path(Stream::Trade).contains("nvdausdt@trade"));
        assert_eq!(MARKETS.iter().find(|m| m.symbol == "USO").unwrap().bn_symbol, None);
    }

    #[test]
    fn reads_who_took_a_trade() {
        let text = |m: bool| format!(r#"{{"stream":"spyusdt@trade","data":{{"e":"trade","E":1,"T":7,"s":"SPYUSDT","t":42,"p":"671.50","q":"0.30","X":"MARKET","m":{m}}}}}"#);
        assert_eq!(parse(&text(true)), Some(Frame::Trade { market: 1, id: 42, price: 671.5, qty: 0.3, buy: false, t_ms: 7 }));
        assert_eq!(parse(&text(false)), Some(Frame::Trade { market: 1, id: 42, price: 671.5, qty: 0.3, buy: true, t_ms: 7 }));
    }

    // Live 11-14 19:45 and 19:46: Binance's placeholder print, read as a sale
    // at 0, put the bid at 0 and our bid at half price.
    #[test]
    fn ignores_trades_that_are_not_on_the_visible_book() {
        let placeholder = r#"{"stream":"nvdausdt@trade","data":{"e":"trade","E":1794684218945,"T":1794684218945,"s":"NVDAUSDT","t":61734993,"p":"0","q":"0","X":"NA","m":true,"st":1}}"#;
        assert_eq!(parse(placeholder), None);
        let rpi = r#"{"stream":"nvdausdt@trade","data":{"e":"trade","E":1794684040676,"T":1794684040675,"s":"NVDAUSDT","t":61733073,"p":"159.67000","q":"0.21","X":"RPI","m":false,"st":1}}"#;
        assert_eq!(parse(rpi), None);
        let zero = r#"{"stream":"nvdausdt@trade","data":{"e":"trade","E":1,"T":1,"s":"NVDAUSDT","t":1,"p":"0","q":"0.5","X":"MARKET","m":true}}"#;
        assert_eq!(parse(zero), None);
    }

    #[test]
    fn ignores_a_book_ticker_without_a_price() {
        let text = r#"{"stream":"nvdausdt@bookTicker","data":{"e":"bookTicker","u":1,"s":"NVDAUSDT","b":"0","B":"0","a":"159.86","A":"1","T":1,"E":1}}"#;
        assert_eq!(parse(text), None);
    }

    #[test]
    fn ignores_markets_we_do_not_quote() {
        let text = r#"{"stream":"hypeusdt@bookTicker","data":{"e":"bookTicker","u":1,"s":"HYPEUSDT","b":"1","B":"1","a":"2","A":"1","T":1,"E":1}}"#;
        assert_eq!(parse(text), None);
    }

    #[test]
    fn only_the_first_copy_of_an_update_gets_through() {
        let mut d = Dedupe::default();
        let book = |u| Frame::Book { market: 0, u, touch: t(1.0, 2.0, 1.0, 1.0), t_ms: 0 };
        let trade = |id| Frame::Trade { market: 0, id, price: 1.0, qty: 1.0, buy: true, t_ms: 0 };
        assert!(d.first(&book(10), 0));
        assert!(!d.first(&book(10), 1), "the second socket's copy");
        assert!(!d.first(&book(9), 2), "an older update arriving late");
        assert!(d.first(&trade(10), 3), "trades count separately");
        assert!(d.first(&book(11), 4));
        assert!(d.first(&Frame::Book { market: 1, u: 5, touch: t(1.0, 2.0, 1.0, 1.0), t_ms: 0 }, 5), "markets count separately");
        assert!(d.first(&book(3), 20_000), "a sequence that restarted after a silence");
    }

    #[test]
    fn a_buy_through_the_ask_moves_the_touch_before_its_book_update_lands() {
        let mut b = Book::default();
        b.on_book(t(159.85, 159.86, 50.0, 1.0), 100, 1_000);
        assert!(b.on_trade(159.88, 2.0, true, 105, 1_002));
        let now = b.touch.unwrap();
        assert_eq!((now.bid, now.ask), (159.85, 159.88));
        assert_eq!(b.at_ms, 1_002);
        // A late bookTicker from before that match cannot undo it ...
        b.on_book(t(159.85, 159.86, 50.0, 1.0), 103, 1_003);
        assert_eq!(b.touch.unwrap().ask, 159.88);
        // ... one from that match or later replaces it.
        b.on_book(t(159.87, 159.89, 5.0, 9.0), 105, 1_004);
        assert_eq!(b.touch.unwrap(), t(159.87, 159.89, 5.0, 9.0));
    }

    #[test]
    fn a_sell_through_the_bid_moves_the_touch_down() {
        let mut b = Book::default();
        b.on_book(t(159.85, 159.86, 1.0, 50.0), 100, 1_000);
        assert!(b.on_trade(159.83, 2.0, false, 101, 1_001));
        let now = b.touch.unwrap();
        assert_eq!((now.bid, now.ask), (159.83, 159.86));
    }

    #[test]
    fn a_trade_that_takes_the_whole_touch_is_a_sweep() {
        let mut b = Book::default();
        b.on_book(t(159.85, 159.86, 50.0, 1.0), 100, 1_000);
        assert!(!b.on_trade(159.86, 0.5, true, 101, 1_001), "part of the ask");
        assert!(b.on_trade(159.86, 1.0, true, 102, 1_002), "all of it");
        assert_eq!(b.touch.unwrap().ask, 159.86, "the price is unknown until the book says");
        assert!(!b.on_trade(159.85, 2.0, true, 103, 1_003), "a buy below the ask is old news");
    }

    #[test]
    fn the_premium_learns_a_steady_gap_and_a_brief_jump_barely_moves_it() {
        let mut p = None;
        Premium::update(&mut p, 3.0, 0, 60.0);
        for s in 1..=120 {
            Premium::update(&mut p, 3.0, s * 1000, 60.0);
        }
        assert!((p.unwrap().bps - 3.0).abs() < 1e-9);
        Premium::update(&mut p, -2.0, 120_000, 60.0);
        Premium::update(&mut p, 3.0, 120_300, 60.0);
        assert!((p.unwrap().bps - 3.0).abs() < 0.02, "300 ms at -2 bps moved it {}", p.unwrap().bps);
        let fresh = Premium { bps: 0.0, last: 0.0, last_ms: 0, since_ms: 1_000 };
        assert!(!fresh.warm(30_000, 60.0));
        assert!(fresh.warm(31_000, 60.0));
    }

    #[test]
    fn the_lead_is_how_far_rh_trails_binance_at_the_usual_gap() {
        let rh = t(160.00, 160.02, 1.0, 1.0);
        // Binance usually 3 bps under rh; now level with it.
        let bn = t(159.95, 159.97, 1.0, 1.0);
        let gap = (rh.mid() / bn.mid() - 1.0) * 1e4;
        assert!(lead_bps(bn, rh, gap).abs() < 1e-9);
        let up = t(159.98, 160.00, 1.0, 1.0);
        let lead = lead_bps(up, rh, gap);
        assert!((lead - 1.875).abs() < 0.01, "{lead}");
    }
}
