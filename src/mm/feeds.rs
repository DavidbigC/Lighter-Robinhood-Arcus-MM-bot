//! Venue sockets. Each task owns one WebSocket, reconnects with backoff, and
//! forwards parsed frames to the engine. Nothing here decides anything.

use super::{
    Event, MARKETS,
    ladder::Touch,
    live::{DEPTH_LEVELS, Depth},
    now_ms,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use tokio::{sync::mpsc, time};
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};

const ARCUS_WS: &str = "wss://api.arcus.xyz/v1/ws";

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
    .filter(|x: &f64| x.is_finite())
}

async fn supervise<F, Fut>(name: &str, tx: &mpsc::Sender<Event>, mut session: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut retry = Duration::from_secs(1);
    loop {
        let started = time::Instant::now();
        let result = session().await;
        let _ = tx.send(Event::Connected { venue: name.to_owned(), up: false }).await;
        if let Err(error) = result {
            eprintln!("arcus-mm {name} feed: {error:#}");
        }
        if started.elapsed() >= Duration::from_secs(30) {
            retry = Duration::from_secs(1);
        }
        time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(30));
    }
}

pub async fn arcus(tx: mpsc::Sender<Event>, replies: mpsc::Sender<Event>, address: Option<String>, account_index: u8) {
    supervise("arcus", &tx.clone(), || {
        arcus_session(tx.clone(), replies.clone(), address.clone(), account_index)
    })
    .await
}

fn arcus_subscriptions(address: Option<&str>, account_index: u8) -> Vec<Value> {
    let mut subscriptions = Vec::new();
    for m in &MARKETS {
        subscriptions.push(json!({"type":"subscribe","channel":"bbo","id":m.arcus_name}));
        subscriptions.push(json!({"type":"subscribe","channel":"oraclePrices","id":m.arcus_name}));
        // Full top-of-book every ~200 ms, for the ladder and Auto Maker.
        subscriptions.push(json!({"type":"subscribe","channel":"l2Orderbook","id":m.arcus_name,"nLevels":DEPTH_LEVELS}));
    }
    if let Some(address) = address {
        // Every market, so the traded one can change without a reconnect.
        for m in &MARKETS {
            for channel in ["orders", "userFills"] {
                subscriptions.push(json!({"type":"subscribe","channel":channel,"id":address,
                    "accountIndex":account_index,"market":m.arcus_name}));
            }
        }
        subscriptions.push(json!({"type":"subscribe","channel":"positions","id":address,"accountIndex":account_index}));
        subscriptions.push(json!({"type":"subscribe","channel":"account","id":address,"accountIndex":account_index}));
    }
    subscriptions
}

/// (market, oracle, mark) for each of our markets in an `oraclePrices` frame.
/// A mark of "0" means Arcus has none right now; it is never the oracle.
fn arcus_oracle_entries(contents: &Value) -> Vec<(usize, Option<f64>, Option<f64>)> {
    let price = |v: &Value| number(v).filter(|x| *x > 0.0);
    contents["prices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let i = MARKETS.iter().position(|m| Some(m.arcus_name) == p["marketDisplayName"].as_str())?;
            Some((i, price(&p["price"]), price(&p["markPrice"])))
        })
        .collect()
}

/// (market, index, mark, premium) from an rh `market_stats` frame.
fn rh_refs(stats: &Value) -> Option<(usize, Option<f64>, Option<f64>, Option<f64>)> {
    let i = stats["market_id"].as_u64().and_then(|id| MARKETS.iter().position(|m| u64::from(m.rh_id) == id))?;
    let price = |v: &Value| number(v).filter(|x| *x > 0.0);
    Some((i, price(&stats["index_price"]), price(&stats["mark_price"]), number(&stats["premium"])))
}

/// An explicit invalid update ends the life of the previous touch.
fn arcus_book_event(market: usize, at_ms: u64, bid: Option<(f64, f64)>, ask: Option<(f64, f64)>) -> Event {
    match (bid, ask) {
        (Some((bid, bid_size)), Some((ask, ask_size))) if bid > 0.0 && ask > bid => {
            Event::ArcusBook { market, touch: Touch { bid, ask, bid_size, ask_size }, at_ms }
        }
        _ => Event::ArcusBookUnavailable { market },
    }
}

/// One `l2Orderbook` frame as engine events: always its depth, then a
/// missing touch when a snapshot shows an empty side.
fn arcus_depth_events(market: usize, contents: &Value, at_ms: u64) -> Vec<Event> {
    let depth = Depth::from_arcus(contents, DEPTH_LEVELS);
    // Only a book snapshot can tell us its sides are empty.
    let empty_side = contents["bids"].is_array() && contents["asks"].is_array()
        && (depth.bids.is_empty() || depth.asks.is_empty());
    let mut events = vec![Event::ArcusDepth { market, depth, at_ms }];
    if empty_side {
        events.push(Event::ArcusBookUnavailable { market });
    }
    events
}

async fn arcus_session(
    tx: mpsc::Sender<Event>,
    replies: mpsc::Sender<Event>,
    address: Option<String>,
    account_index: u8,
) -> Result<()> {
    let (mut ws, _) = time::timeout(
        Duration::from_secs(8),
        connect_async_with_config(ARCUS_WS, None, true),
    )
    .await??;
    for s in arcus_subscriptions(address.as_deref(), account_index) {
        ws.send(Message::Text(s.to_string())).await?;
    }
    tx.send(Event::Connected { venue: "arcus".into(), up: true }).await?;
    // bbo only speaks when the touch moves, so a quiet market would look stale.
    // A one-level snapshot per market every 2 s proves the socket is alive and
    // refreshes the touch; request ids must rise strictly per connection.
    let mut poll = time::interval(Duration::from_secs(2));
    let mut request_id = 0_u64;
    let mut pending: BTreeMap<u64, usize> = BTreeMap::new();
    let mut last = time::Instant::now();
    let mut alive = Alive::default();
    loop {
        let frame = tokio::select! {
            _ = poll.tick() => {
                ensure!(last.elapsed() < Duration::from_secs(20), "no frames for 20s");
                for (i, m) in MARKETS.iter().enumerate() {
                    request_id += 1;
                    pending.insert(request_id, i);
                    let get = json!({"type":"get","id":request_id,"request":{"type":"l2orderbook","payload":{"market":m.arcus_name,"nLevels":1}}});
                    ws.send(Message::Text(get.to_string())).await?;
                }
                pending.retain(|&id, _| id + 30 > request_id);
                continue;
            }
            frame = ws.next() => frame.context("Arcus socket ended")??,
        };
        last = time::Instant::now();
        alive.mark(&tx, 0).await?;
        let text = match frame {
            Message::Text(text) => text,
            Message::Ping(_) => {
                ws.flush().await?;
                continue;
            }
            Message::Close(_) => bail!("Arcus closed the socket"),
            _ => continue,
        };
        let received = now_ms();
        let v: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let kind = v["type"].as_str().unwrap_or("");
        let channel = v["channel"].as_str().unwrap_or("");
        if v["method"] == "l2orderbook" {
            let market = v["id"].as_u64().and_then(|id| pending.remove(&id));
            let r = &v["result"];
            if let (Some(i), Some(200)) = (market, v["status"].as_u64()) {
                let level = |side: &str| -> Option<(f64, f64)> {
                    let l = &r[side][0];
                    Some((number(&l[0])?, number(&l[1])?))
                };
                tx.send(arcus_book_event(i, received, level("bids"), level("asks"))).await?;
            }
            continue;
        }
        if kind == "error" {
            tx.send(Event::Note(format!("Arcus feed error: {text}"))).await?;
            continue;
        }
        if kind != "subscribed" && kind != "channel_data" {
            continue;
        }
        let snapshot = kind == "subscribed";
        let contents = v["contents"].clone();
        match channel {
            "bbo" => {
                let Some(i) = MARKETS.iter().position(|m| Some(m.arcus_name) == v["id"].as_str()) else { continue };
                let level = |name: &str| Some((number(&contents[name]["price"])?, number(&contents[name]["size"])?));
                tx.send(arcus_book_event(i, received, level("bestBid"), level("bestAsk"))).await?;
            }
            "l2Orderbook" => {
                let Some(i) = MARKETS.iter().position(|m| Some(m.arcus_name) == v["id"].as_str()) else { continue };
                for event in arcus_depth_events(i, &contents, received) {
                    tx.send(event).await?;
                }
            }
            "oraclePrices" => {
                for (market, oracle, mark) in arcus_oracle_entries(&contents) {
                    tx.send(Event::ArcusRef { market, oracle, mark, at_ms: received }).await?;
                }
            }
            "orders" | "userFills" | "positions" | "account" => {
                replies.send(Event::ArcusAccount { channel: channel.to_owned(), snapshot, contents }).await?;
            }
            _ => {}
        }
    }
}

/// Tells the engine a socket is still delivering, at most twice a second.
#[derive(Default)]
struct Alive {
    sent_ms: u64,
}

impl Alive {
    async fn mark(&mut self, tx: &mpsc::Sender<Event>, venue: usize) -> Result<()> {
        let now = now_ms();
        if now.saturating_sub(self.sent_ms) >= 500 {
            self.sent_ms = now;
            tx.send(Event::Alive { venue, at_ms: now }).await?;
        }
        Ok(())
    }
}

/// One rh order book kept from a snapshot plus contiguous updates.
#[derive(Default)]
pub(crate) struct Book {
    nonce: Option<u64>,
    bids: BTreeMap<u64, f64>,
    asks: BTreeMap<u64, f64>,
}

impl Book {
    pub(crate) fn apply(&mut self, book: &Value, snapshot: bool) -> Result<()> {
        let nonce = book["nonce"].as_u64().context("book nonce")?;
        let begin = book["begin_nonce"].as_u64().unwrap_or(nonce);
        if !snapshot {
            ensure!(self.nonce == Some(begin), "rh book gap: {:?} -> {begin}", self.nonce);
        } else {
            self.bids.clear();
            self.asks.clear();
        }
        for (side, levels) in [(&mut self.bids, &book["bids"]), (&mut self.asks, &book["asks"])] {
            for level in levels.as_array().into_iter().flatten() {
                let (Some(px), Some(sz)) = (number(&level["price"]), number(&level["size"])) else { continue };
                if px <= 0.0 {
                    continue;
                }
                if sz <= 0.0 {
                    side.remove(&px.to_bits());
                } else {
                    side.insert(px.to_bits(), sz);
                }
            }
        }
        self.nonce = Some(nonce);
        Ok(())
    }

    pub(crate) fn touch(&self) -> Option<Touch> {
        let (bid, bid_size) = self.bids.iter().next_back().map(|(p, s)| (f64::from_bits(*p), *s))?;
        let (ask, ask_size) = self.asks.iter().next().map(|(p, s)| (f64::from_bits(*p), *s))?;
        (ask > bid).then_some(Touch { bid, ask, bid_size, ask_size })
    }

    /// True when both sides exist and best bid is at or above best ask.
    pub(crate) fn is_crossed(&self) -> bool {
        let Some(bid) = self.bids.keys().next_back().map(|p| f64::from_bits(*p)) else {
            return false;
        };
        let Some(ask) = self.asks.keys().next().map(|p| f64::from_bits(*p)) else {
            return false;
        };
        bid >= ask
    }

    pub(crate) fn depth(&self, levels: usize) -> Depth {
        let level = |(p, s): (&u64, &f64)| (f64::from_bits(*p), *s);
        Depth {
            bids: self.bids.iter().rev().take(levels).map(level).collect(),
            asks: self.asks.iter().take(levels).map(level).collect(),
        }
    }
}

impl Book {
    /// The top `levels` of each side as exact bits, for comparing two books.
    fn top(&self, levels: usize) -> (Vec<(u64, u64)>, Vec<(u64, u64)>) {
        (
            self.bids.iter().rev().take(levels).map(|(p, s)| (*p, s.to_bits())).collect(),
            self.asks.iter().take(levels).map(|(p, s)| (*p, s.to_bits())).collect(),
        )
    }

    fn best(&self) -> String {
        let px = |p: Option<&u64>| p.map_or("none".to_owned(), |p| f64::from_bits(*p).to_string());
        format!("bid {} ask {}", px(self.bids.keys().next_back()), px(self.asks.keys().next()))
    }
}

/// How the rh session keeps its local books honest. A book that rh's own
/// stream leaves crossed or one-sided, or that differs from a fresh snapshot
/// at the same nonce, is rebuilt from a snapshot; two such proofs on one
/// connection mean the connection itself is bad, and the session reconnects.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RhSyncTiming {
    /// A bad (crossed or one-sided) book lasting this long is resubscribed.
    pub bad_book_resync_ms: u64,
    /// A bad-book episode ends only after the book stays good this long, so a
    /// stale level that flickers the book between crossed and not still counts.
    pub bad_book_clear_ms: u64,
    /// The least time between two resubscribes of one market.
    pub resync_cooldown_ms: u64,
    /// A resubscribe or refresh whose snapshot takes longer means the
    /// subscription is lost or the session is far behind: reconnect.
    pub snapshot_timeout_ms: u64,
    /// Every market gets a fresh snapshot this often, staggered (0 = off).
    pub refresh_every_ms: u64,
    /// No refresh in a connection's first this-many ms: its replies would
    /// queue behind the initial snapshots, which arrive while the process is busiest.
    pub refresh_grace_ms: u64,
    /// A refresh snapshot later than this pulls the market (its book has stopped
    /// updating since the unsubscribe) until the snapshot lands.
    pub refresh_wait_ms: u64,
    /// Two proofs of a bad book inside this window reconnect.
    pub escalate_window_ms: u64,
}

impl Default for RhSyncTiming {
    fn default() -> Self {
        Self {
            bad_book_resync_ms: 3_000,
            bad_book_clear_ms: 10_000,
            resync_cooldown_ms: 15_000,
            snapshot_timeout_ms: 10_000,
            refresh_every_ms: 120_000,
            refresh_grace_ms: 60_000,
            refresh_wait_ms: 500,
            escalate_window_ms: 120_000,
        }
    }
}

/// `RH_BOOK_REFRESH_S`: seconds between fresh snapshots of each market; 0 turns them off.
fn refresh_every_ms(env: Option<&str>) -> u64 {
    env.and_then(|s| s.trim().parse::<u64>().ok()).map_or(RhSyncTiming::default().refresh_every_ms, |s| s * 1_000)
}

impl RhSyncTiming {
    fn from_env() -> Self {
        Self { refresh_every_ms: refresh_every_ms(std::env::var("RH_BOOK_REFRESH_S").ok().as_deref()), ..Self::default() }
    }
}

/// rh reports stream errors as `{"error": {code, message}}` with no `type`.
fn rh_error_note(frame: &Value) -> Option<String> {
    let e = frame.get("error").filter(|e| e.is_object())?;
    Some(format!("rh stream error {}: {}", e["code"], e["message"].as_str().unwrap_or("")))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pending {
    /// The book was thrown away; updates wait for the snapshot.
    Resync,
    /// The book keeps serving until the snapshot replaces it.
    Refresh,
}

#[derive(Clone, Default)]
struct MarketSync {
    bad_since: Option<u64>,
    last_bad_ms: u64,
    last_resub_ms: Option<u64>,
    pending: Option<(Pending, u64)>,
    /// The last snapshot gave a two-sided, uncrossed book.
    snapshot_clean: bool,
    next_refresh_ms: u64,
    /// A late refresh has told the engine this book is unavailable.
    pulled: bool,
}

#[derive(Debug)]
enum RhAction {
    Publish(Event),
    Send(String),
}

/// The rh order books of one connection and the rules that keep them honest.
/// Pure: the session feeds it frames and timer ticks and carries out its actions.
struct RhBookKeeper {
    timing: RhSyncTiming,
    books: Vec<Book>,
    sync: Vec<MarketSync>,
    proofs: std::collections::VecDeque<u64>,
    stats: RhSyncStats,
}

/// What the keeper did since its last summary.
#[derive(Default)]
struct RhSyncStats {
    refreshes: u32,
    /// Refreshes whose snapshot was later than `refresh_wait_ms`.
    late: u32,
    resyncs: u32,
    stale: u32,
    /// Refresh round trips (unsubscribe sent to snapshot in), ms.
    refresh_ms: Vec<u64>,
}

impl RhBookKeeper {
    fn new(timing: RhSyncTiming, now: u64) -> Self {
        let n = MARKETS.len() as u64;
        let sync = (0..n)
            .map(|i| MarketSync {
                next_refresh_ms: now + timing.refresh_grace_ms + timing.refresh_every_ms * i / n,
                ..MarketSync::default()
            })
            .collect();
        Self {
            timing,
            books: MARKETS.iter().map(|_| Book::default()).collect(),
            sync,
            proofs: Default::default(),
            stats: RhSyncStats::default(),
        }
    }

    /// One line on what the keeper did since the last call, or None if nothing.
    fn summary(&mut self) -> Option<String> {
        let mut st = std::mem::take(&mut self.stats);
        if st.refreshes == 0 && st.late == 0 && st.resyncs == 0 && st.stale == 0 {
            return None;
        }
        st.refresh_ms.sort_unstable();
        let times = match st.refresh_ms.as_slice() {
            [] => "no snapshot yet".to_owned(),
            ms => format!("snapshot p50 {} ms, max {} ms", ms[ms.len() / 2], ms[ms.len() - 1]),
        };
        Some(format!(
            "rh books: {} refreshes ({times}), {} late, {} resyncs, {} stale",
            st.refreshes, st.late, st.resyncs, st.stale
        ))
    }

    fn resubscribe(i: usize) -> [RhAction; 2] {
        let ch = format!("order_book/{}", MARKETS[i].rh_id);
        [
            RhAction::Send(json!({"type": "unsubscribe", "channel": ch}).to_string()),
            RhAction::Send(json!({"type": "subscribe", "channel": ch}).to_string()),
        ]
    }

    /// Records proof that this connection's book went bad; the second inside
    /// the window ends the session so the supervisor reconnects.
    fn proof(&mut self, now: u64, what: &str) -> Result<()> {
        let window = self.timing.escalate_window_ms;
        while self.proofs.front().is_some_and(|t| now.saturating_sub(*t) >= window) {
            self.proofs.pop_front();
        }
        self.proofs.push_back(now);
        ensure!(
            self.proofs.len() < 2,
            "rh books went bad {} times in {} s on this connection (last: {what}); reconnecting",
            self.proofs.len(),
            window / 1_000
        );
        Ok(())
    }

    fn on_order_book(&mut self, i: usize, book: &Value, snapshot: bool, now: u64) -> Result<Vec<RhAction>> {
        let t = self.timing;
        let symbol = MARKETS[i].symbol;
        let mut out = Vec::new();
        let pending_since = self.sync[i].pending;
        let pending = pending_since.map(|(p, _)| p);
        if !snapshot && pending == Some(Pending::Resync) {
            return Ok(out);
        }
        if snapshot {
            let mut fresh = Book::default();
            fresh.apply(book, true)?;
            // On one connection the same nonce is the same book: any difference is ours.
            let stale = pending == Some(Pending::Refresh)
                && fresh.nonce == self.books[i].nonce
                && fresh.top(DEPTH_LEVELS) != self.books[i].top(DEPTH_LEVELS);
            if let Some((Pending::Refresh, since)) = pending_since {
                self.stats.refresh_ms.push(now.saturating_sub(since));
            }
            if stale {
                self.stats.stale += 1;
                out.push(RhAction::Publish(Event::Note(format!(
                    "{symbol}: rh book refresh found stale levels (ours {}, fresh {}); replaced",
                    self.books[i].best(),
                    fresh.best()
                ))));
            }
            self.books[i] = fresh;
            let s = &mut self.sync[i];
            if pending == Some(Pending::Resync) {
                s.next_refresh_ms = s.next_refresh_ms.max(now + t.refresh_every_ms);
            }
            s.pending = None;
            s.pulled = false;
            s.bad_since = None;
            s.snapshot_clean = self.books[i].touch().is_some();
            if stale {
                self.proof(now, &format!("{symbol} stale levels"))?;
            }
        } else {
            self.books[i].apply(book, false)?;
        }
        let b = &self.books[i];
        if let Some(touch) = b.touch() {
            let s = &mut self.sync[i];
            if s.bad_since.is_some() && now.saturating_sub(s.last_bad_ms) >= t.bad_book_clear_ms {
                s.bad_since = None;
            }
            out.push(RhAction::Publish(Event::RhBook { market: i, touch, depth: b.depth(DEPTH_LEVELS), at_ms: now }));
            return Ok(out);
        }
        out.push(RhAction::Publish(Event::RhBookUnavailable { market: i }));
        let crossed = b.is_crossed();
        let s = &mut self.sync[i];
        let since = *s.bad_since.get_or_insert(now);
        s.last_bad_ms = now;
        let cooled = s.last_resub_ms.is_none_or(|r| now.saturating_sub(r) >= t.resync_cooldown_ms);
        if s.pending.is_some() || now.saturating_sub(since) < t.bad_book_resync_ms || !cooled {
            return Ok(out);
        }
        // Only a book that came clean from a snapshot and then went bad proves
        // the connection wrong; a bad snapshot may be rh's own book.
        let proves = crossed && s.snapshot_clean;
        s.pending = Some((Pending::Resync, now));
        s.last_resub_ms = Some(now);
        s.bad_since = None;
        self.stats.resyncs += 1;
        let what = if crossed { "crossed" } else { "one-sided" };
        out.push(RhAction::Publish(Event::Note(format!(
            "{symbol}: rh book {what} for {} ms; resubscribing",
            now.saturating_sub(since)
        ))));
        self.books[i] = Book::default();
        if proves {
            self.proof(now, &format!("{symbol} {what}"))?;
        }
        out.extend(Self::resubscribe(i));
        Ok(out)
    }

    fn on_tick(&mut self, now: u64) -> Result<Vec<RhAction>> {
        let t = self.timing;
        let mut out = Vec::new();
        for (i, s) in self.sync.iter_mut().enumerate() {
            let Some((kind, since)) = s.pending else { continue };
            let waited = now.saturating_sub(since);
            ensure!(
                waited < t.snapshot_timeout_ms,
                "rh book {} {:?} snapshot did not arrive in {} ms; reconnecting",
                MARKETS[i].symbol,
                kind,
                t.snapshot_timeout_ms
            );
            if kind == Pending::Refresh && !s.pulled && waited >= t.refresh_wait_ms {
                s.pulled = true;
                self.stats.late += 1;
                out.push(RhAction::Publish(Event::RhBookUnavailable { market: i }));
            }
        }
        // One refresh in flight at a time, so a slow reply never stacks up others.
        if t.refresh_every_ms == 0 || self.sync.iter().any(|s| matches!(s.pending, Some((Pending::Refresh, _)))) {
            return Ok(out);
        }
        let due = (0..self.sync.len()).find(|&i| {
            let s = &self.sync[i];
            s.pending.is_none() && self.books[i].nonce.is_some() && now >= s.next_refresh_ms
        });
        let Some(i) = due else { return Ok(out) };
        let s = &mut self.sync[i];
        s.pending = Some((Pending::Refresh, now));
        s.next_refresh_ms = now + t.refresh_every_ms;
        self.stats.refreshes += 1;
        out.extend(Self::resubscribe(i));
        Ok(out)
    }
}

pub async fn robinhood(tx: mpsc::Sender<Event>, replies: mpsc::Sender<Event>, account_index: Option<i64>) {
    supervise("rh", &tx.clone(), || rh_session(tx.clone(), replies.clone(), account_index)).await
}

/// Carries out one of the book keeper's actions, in order.
async fn rh_act<S>(ws: &mut S, tx: &mpsc::Sender<Event>, action: RhAction) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    match action {
        RhAction::Publish(event) => tx.send(event).await?,
        RhAction::Send(text) => ws.send(Message::Text(text)).await?,
    }
    Ok(())
}

async fn rh_session(tx: mpsc::Sender<Event>, replies: mpsc::Sender<Event>, account_index: Option<i64>) -> Result<()> {
    let (mut ws, _) = time::timeout(
        Duration::from_secs(8),
        connect_async_with_config(super::rh::STREAM, None, true),
    )
    .await??;
    for m in &MARKETS {
        for channel in ["order_book", "market_stats"] {
            ws.send(Message::Text(json!({"type":"subscribe","channel":format!("{channel}/{}", m.rh_id)}).to_string()))
                .await?;
        }
    }
    if let Some(account) = account_index {
        ws.send(Message::Text(json!({"type":"subscribe","channel":format!("account_all/{account}")}).to_string()))
            .await?;
    }
    tx.send(Event::Connected { venue: "rh".into(), up: true }).await?;
    let mut keeper = RhBookKeeper::new(RhSyncTiming::from_env(), now_ms());
    let mut ping = time::interval(Duration::from_secs(20));
    let mut tick = time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let mut last = time::Instant::now();
    let mut summarised = time::Instant::now();
    let mut alive = Alive::default();
    loop {
        let frame = tokio::select! {
            _ = ping.tick() => {
                ensure!(last.elapsed() < Duration::from_secs(45), "heartbeat timed out");
                ws.send(Message::Ping(Vec::new())).await?;
                if summarised.elapsed() >= Duration::from_secs(300) {
                    summarised = time::Instant::now();
                    if let Some(line) = keeper.summary() {
                        eprintln!("arcus-mm {line}");
                    }
                }
                continue;
            }
            _ = tick.tick() => {
                for action in keeper.on_tick(now_ms())? {
                    rh_act(&mut ws, &tx, action).await?;
                }
                continue;
            }
            frame = ws.next() => frame.context("rh stream ended")??,
        };
        last = time::Instant::now();
        alive.mark(&tx, 1).await?;
        let text = match frame {
            Message::Text(text) => text,
            Message::Ping(_) => {
                ws.flush().await?;
                continue;
            }
            Message::Close(_) => bail!("rh closed the stream"),
            _ => continue,
        };
        let received = now_ms();
        let v: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let kind = v["type"].as_str().unwrap_or("");
        let channel = v["channel"].as_str().unwrap_or("");
        let market_of = |channel: &str| {
            let id: u16 = channel.rsplit([':', '/']).next()?.parse().ok()?;
            MARKETS.iter().position(|m| m.rh_id == id)
        };
        if kind.is_empty() {
            if let Some(note) = rh_error_note(&v) {
                tx.send(Event::Note(note)).await?;
            }
            continue;
        }
        match kind {
            "ping" => ws.send(Message::Text(r#"{"type":"pong"}"#.to_owned())).await?,
            "error" => bail!("rh subscription error: {text}"),
            "subscribed/order_book" | "update/order_book" => {
                let Some(i) = market_of(channel) else { continue };
                for action in keeper.on_order_book(i, &v["order_book"], kind.starts_with("subscribed"), received)? {
                    rh_act(&mut ws, &tx, action).await?;
                }
            }
            "subscribed/market_stats" | "update/market_stats" => {
                let stats = &v["market_stats"];
                let Some(i) = stats["market_id"].as_u64().and_then(|id| MARKETS.iter().position(|m| u64::from(m.rh_id) == id))
                else { continue };
                // Lighter quotes funding in percent per hour.
                if let Some(rate) = number(&stats["current_funding_rate"]) {
                    tx.send(Event::RhFunding { market: i, bps_per_hour: rate * 100.0 }).await?;
                }
                if let Some((market, index, mark, premium)) = rh_refs(stats) {
                    tx.send(Event::RhRef { market, index, mark, premium, at_ms: received }).await?;
                }
            }
            "subscribed/account_all" | "update/account_all" => {
                replies.send(Event::RhAccount { snapshot: kind.starts_with("subscribed"), frame: v }).await?;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_arcus_book_side_still_delivers_the_depth_first() {
        let one_sided = json!({"bids": [["159.90", "1.0"]], "asks": []});
        let events = arcus_depth_events(3, &one_sided, 9);
        assert!(matches!(events.as_slice(), [Event::ArcusDepth { market: 3, at_ms: 9, .. }, Event::ArcusBookUnavailable { market: 3 }]));
        let both = json!({"bids": [["159.90", "1.0"]], "asks": [["160.10", "1.0"]]});
        assert!(matches!(arcus_depth_events(3, &both, 9).as_slice(), [Event::ArcusDepth { .. }]));
        let delta = json!({"bids": [["159.90", "1.0"]]});
        assert!(matches!(arcus_depth_events(3, &delta, 9).as_slice(), [Event::ArcusDepth { .. }]));
    }

    #[test]
    fn arcus_publishes_a_missing_touch_when_one_side_disappears() {
        let bid = Some((159.90, 1.0));
        let ask = Some((160.10, 1.0));
        assert!(matches!(arcus_book_event(2, 5, bid, ask), Event::ArcusBook { market: 2, at_ms: 5, .. }));
        assert!(matches!(arcus_book_event(2, 6, bid, None), Event::ArcusBookUnavailable { market: 2 }));
        assert!(matches!(arcus_book_event(2, 7, ask, bid), Event::ArcusBookUnavailable { market: 2 }));
    }

    #[test]
    fn follows_our_orders_and_fills_on_every_market() {
        let subs = arcus_subscriptions(Some("0xabc"), 0);
        for m in &MARKETS {
            for channel in ["orders", "userFills"] {
                assert!(subs.iter().any(|s| s["channel"] == channel && s["market"] == m.arcus_name), "{channel} {}", m.symbol);
            }
        }
        assert!(arcus_subscriptions(None, 0).iter().all(|s| s["channel"] != "userFills"));
    }

    #[test]
    fn subscribes_to_oracle_prices_on_every_market() {
        let subs = arcus_subscriptions(None, 0);
        for m in &MARKETS {
            assert!(subs.iter().any(|s| s["channel"] == "oraclePrices" && s["id"] == m.arcus_name), "{}", m.symbol);
        }
    }

    #[test]
    fn reads_arcus_oracle_and_mark_and_takes_a_zero_mark_as_missing() {
        let contents = json!({"epoch": 1, "prices": [
            {"marketDisplayName": "SPY-USD", "marketId": 23, "price": "747.28", "markPrice": "747.34"},
            {"marketDisplayName": "NVDA-USD", "marketId": 28, "price": "159.25", "markPrice": "0"},
            {"marketDisplayName": "HYPE-USD", "marketId": 6, "price": "41.20", "markPrice": "41.21"}]});
        assert_eq!(arcus_oracle_entries(&contents), vec![(1, Some(747.28), Some(747.34)), (0, Some(159.25), None)]);
    }

    #[test]
    fn reads_rh_index_mark_and_premium_from_market_stats() {
        let stats = json!({"market_id": 26, "index_price": "747.86", "mark_price": "748.04", "premium": "-0.0035",
            "current_funding_rate": "0.0004"});
        assert_eq!(rh_refs(&stats), Some((1, Some(747.86), Some(748.04), Some(-0.0035))));
        assert_eq!(rh_refs(&json!({"market_id": 99, "index_price": "1"})), None);
    }

    #[test]
    fn rh_book_applies_contiguous_updates_and_rejects_a_gap() {
        let mut book = Book::default();
        book.apply(&json!({"nonce": 10, "begin_nonce": 9,
            "bids": [{"price": "160.00", "size": "2"}], "asks": [{"price": "160.10", "size": "3"}]}), true).unwrap();
        book.apply(&json!({"nonce": 12, "begin_nonce": 10,
            "bids": [{"price": "160.05", "size": "1"}], "asks": [{"price": "160.10", "size": "0"}, {"price": "160.12", "size": "4"}]}), false).unwrap();
        let t = book.touch().unwrap();
        assert_eq!((t.bid, t.bid_size, t.ask, t.ask_size), (160.05, 1.0, 160.12, 4.0));
        let depth = book.depth(10);
        assert_eq!(depth.bids, vec![(160.05, 1.0), (160.00, 2.0)]);
        assert_eq!(depth.asks, vec![(160.12, 4.0)]);
        assert!(book.apply(&json!({"nonce": 20, "begin_nonce": 15, "bids": [], "asks": []}), false).is_err());
    }

    #[test]
    fn rh_book_is_crossed_detects_crossed_and_locked_books() {
        let mut book = Book::default();
        assert!(!book.is_crossed());

        // One-sided (bids only)
        book.apply(&json!({"nonce": 1, "bids": [{"price": "100.00", "size": "1"}], "asks": []}), true).unwrap();
        assert!(!book.is_crossed());

        // Uncrossed (bid < ask)
        book.apply(&json!({"nonce": 2, "begin_nonce": 1, "bids": [], "asks": [{"price": "100.10", "size": "1"}]}), false)
            .unwrap();
        assert!(!book.is_crossed());
        assert!(book.touch().is_some());

        // Locked (bid == ask)
        book.apply(&json!({"nonce": 3, "begin_nonce": 2, "bids": [{"price": "100.10", "size": "1"}], "asks": []}), false)
            .unwrap();
        assert!(book.is_crossed());
        assert!(book.touch().is_none());

        // Crossed (bid > ask)
        book.apply(&json!({"nonce": 4, "begin_nonce": 3, "bids": [{"price": "100.20", "size": "1"}], "asks": []}), false)
            .unwrap();
        assert!(book.is_crossed());
        assert!(book.touch().is_none());
    }

    // ---- RhBookKeeper: keeping the rh books honest -------------------------------------------

    type Levels<'a> = &'a [(&'a str, &'a str)];
    const CLEAN_BIDS: Levels<'static> = &[("100.00", "1")];
    const CLEAN_ASKS: Levels<'static> = &[("100.10", "1")];

    fn ob(nonce: u64, begin: u64, bids: Levels, asks: Levels) -> Value {
        let side = |l: Levels| l.iter().map(|(p, s)| json!({"price": p, "size": s})).collect::<Vec<_>>();
        json!({"nonce": nonce, "begin_nonce": begin, "bids": side(bids), "asks": side(asks)})
    }

    fn no_refresh() -> RhSyncTiming {
        RhSyncTiming { refresh_every_ms: 0, ..RhSyncTiming::default() }
    }

    fn sends(actions: &[RhAction]) -> Vec<String> {
        actions.iter().filter_map(|a| match a { RhAction::Send(t) => Some(t.clone()), _ => None }).collect()
    }

    fn notes(actions: &[RhAction]) -> Vec<String> {
        actions.iter().filter_map(|a| match a { RhAction::Publish(Event::Note(t)) => Some(t.clone()), _ => None }).collect()
    }

    fn touches(actions: &[RhAction]) -> Vec<(f64, f64)> {
        actions
            .iter()
            .filter_map(|a| match a { RhAction::Publish(Event::RhBook { touch, .. }) => Some((touch.bid, touch.ask)), _ => None })
            .collect()
    }

    fn unavailable(actions: &[RhAction]) -> usize {
        actions.iter().filter(|a| matches!(a, RhAction::Publish(Event::RhBookUnavailable { .. }))).count()
    }

    fn is_resubscribe(sent: &[String], market: usize) -> bool {
        let ch = format!("\"order_book/{}\"", MARKETS[market].rh_id);
        sent.len() == 2
            && sent[0].contains("\"unsubscribe\"") && sent[0].contains(&ch)
            && sent[1].contains("\"subscribe\"") && sent[1].contains(&ch)
    }

    /// Drives one keeper with contiguous nonces per market, as one connection would.
    struct Feed {
        k: RhBookKeeper,
        nonce: Vec<u64>,
    }

    impl Feed {
        fn new(timing: RhSyncTiming) -> Self {
            Self { k: RhBookKeeper::new(timing, 0), nonce: vec![0; MARKETS.len()] }
        }

        fn snap(&mut self, m: usize, bids: Levels, asks: Levels, at: u64) -> Result<Vec<RhAction>> {
            self.nonce[m] += 10;
            self.k.on_order_book(m, &ob(self.nonce[m], 0, bids, asks), true, at)
        }

        fn upd(&mut self, m: usize, bids: Levels, asks: Levels, at: u64) -> Result<Vec<RhAction>> {
            let begin = self.nonce[m];
            self.nonce[m] += 1;
            self.k.on_order_book(m, &ob(self.nonce[m], begin, bids, asks), false, at)
        }
    }

    #[test]
    fn rh_keeper_publishes_a_clean_book_and_sends_nothing() {
        let mut f = Feed::new(no_refresh());
        assert_eq!(touches(&f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 1_000).unwrap()), vec![(100.00, 100.10)]);
        let a = f.upd(0, &[("100.05", "2")], &[], 1_100).unwrap();
        assert_eq!(touches(&a), vec![(100.05, 100.10)]);
        assert!(sends(&a).is_empty() && notes(&a).is_empty());
        assert!(f.k.on_tick(600_000).unwrap().is_empty(), "no scheduled refresh when it is off");
    }

    #[test]
    fn rh_keeper_resubscribes_a_book_crossed_for_3s_and_drops_updates_until_the_snapshot() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        let a = f.upd(0, &[("100.20", "1")], &[], 1_000).unwrap();
        assert_eq!(unavailable(&a), 1);
        assert!(sends(&f.upd(0, &[("100.21", "1")], &[], 3_999).unwrap()).is_empty());
        let a = f.upd(0, &[("100.22", "1")], &[], 4_000).unwrap();
        assert!(is_resubscribe(&sends(&a), 0), "{a:?}");
        assert!(notes(&a)[0].contains("crossed"), "{a:?}");
        assert!(f.upd(0, &[("100.23", "1")], &[], 4_010).unwrap().is_empty(), "updates before the snapshot are dropped");
        assert_eq!(touches(&f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 4_050).unwrap()), vec![(100.00, 100.10)]);
        assert!(f.k.on_tick(60_000).unwrap().is_empty());
    }

    #[test]
    fn rh_keeper_flicker_does_not_restart_the_bad_book_clock() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        // A stale bid at 100.12 crosses the 100.10 ask.
        assert_eq!(unavailable(&f.upd(0, &[("100.12", "1")], &[], 1_000).unwrap()), 1);
        // The real ask lifts above it: the book looks valid, with the stale bid on top.
        let a = f.upd(0, &[], &[("100.10", "0"), ("100.15", "1")], 2_000).unwrap();
        assert_eq!(touches(&a), vec![(100.12, 100.15)]);
        // The ask drops back under it 3 s after the first cross: resubscribe now.
        let a = f.upd(0, &[], &[("100.11", "1")], 4_000).unwrap();
        assert!(is_resubscribe(&sends(&a), 0), "{a:?}");
    }

    #[test]
    fn rh_keeper_ends_a_bad_book_episode_after_10s_clean() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        f.upd(0, &[("100.12", "1")], &[], 1_000).unwrap();
        f.upd(0, &[], &[("100.10", "0"), ("100.15", "1")], 1_500).unwrap();
        f.upd(0, &[], &[("100.15", "2")], 11_500).unwrap();
        // A new episode starts at 12 s and needs its own 3 s.
        f.upd(0, &[], &[("100.11", "1")], 12_000).unwrap();
        assert!(sends(&f.upd(0, &[("100.12", "2")], &[], 14_999).unwrap()).is_empty());
        assert!(is_resubscribe(&sends(&f.upd(0, &[("100.12", "3")], &[], 15_000).unwrap()), 0));
    }

    #[test]
    fn rh_keeper_resubscribes_a_one_sided_book_but_never_reconnects_for_it() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        f.upd(0, &[], &[("100.10", "0")], 1_000).unwrap();
        let (mut at, mut resubs) = (1_000, 0);
        while resubs < 4 {
            at += 500;
            let a = f.upd(0, &[("100.00", "2")], &[], at).unwrap();
            if !sends(&a).is_empty() {
                assert!(is_resubscribe(&sends(&a), 0) && notes(&a)[0].contains("one-sided"), "{a:?}");
                resubs += 1;
                // Lighter's own book is one-sided too: the fresh snapshot is no better.
                assert_eq!(unavailable(&f.snap(0, CLEAN_BIDS, &[], at + 50).unwrap()), 1);
            }
        }
    }

    #[test]
    fn rh_keeper_reconnects_when_a_second_book_goes_bad_within_2_minutes() {
        let mut f = Feed::new(no_refresh());
        for m in [0, 1] {
            f.snap(m, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        }
        f.upd(0, &[("100.20", "1")], &[], 1_000).unwrap();
        assert!(is_resubscribe(&sends(&f.upd(0, &[("100.21", "1")], &[], 4_000).unwrap()), 0));
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 4_100).unwrap();
        f.upd(1, &[("100.20", "1")], &[], 50_000).unwrap();
        let err = f.upd(1, &[("100.21", "1")], &[], 53_000).unwrap_err().to_string();
        assert!(err.contains("reconnecting"), "{err}");
    }

    #[test]
    fn rh_keeper_reconnects_when_a_resynced_book_goes_bad_again() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        f.upd(0, &[("100.20", "1")], &[], 1_000).unwrap();
        assert!(is_resubscribe(&sends(&f.upd(0, &[("100.21", "1")], &[], 4_000).unwrap()), 0));
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 4_100).unwrap();
        f.upd(0, &[("100.20", "1")], &[], 5_000).unwrap();
        // Inside the 15 s cooldown nothing happens; after it the second bad book reconnects.
        assert!(f.upd(0, &[("100.21", "1")], &[], 18_999).unwrap().iter().all(|a| !matches!(a, RhAction::Send(_))));
        assert!(f.upd(0, &[("100.22", "1")], &[], 19_000).is_err());
    }

    #[test]
    fn rh_keeper_bad_books_more_than_2_minutes_apart_do_not_add_up() {
        let mut f = Feed::new(no_refresh());
        for m in [0, 1] {
            f.snap(m, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        }
        f.upd(0, &[("100.20", "1")], &[], 1_000).unwrap();
        assert!(is_resubscribe(&sends(&f.upd(0, &[("100.21", "1")], &[], 4_000).unwrap()), 0));
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 4_100).unwrap();
        f.upd(1, &[("100.20", "1")], &[], 125_000).unwrap();
        assert!(is_resubscribe(&sends(&f.upd(1, &[("100.21", "1")], &[], 128_000).unwrap()), 1));
    }

    /// When market `i` first refreshes on a connection opened at 0, with the live timing.
    fn refresh_due(i: usize) -> u64 {
        let t = RhSyncTiming::default();
        t.refresh_grace_ms + t.refresh_every_ms * i as u64 / MARKETS.len() as u64
    }

    /// A keeper whose every market got the same clean snapshot (nonce 10) at 0.
    fn all_clean(timing: RhSyncTiming) -> RhBookKeeper {
        let mut k = RhBookKeeper::new(timing, 0);
        for m in 0..MARKETS.len() {
            k.on_order_book(m, &ob(10, 0, CLEAN_BIDS, CLEAN_ASKS), true, 0).unwrap();
        }
        k
    }

    #[test]
    fn rh_keeper_waits_60s_after_connecting_before_any_refresh() {
        let mut k = all_clean(RhSyncTiming::default());
        for at in (0..60_000).step_by(250) {
            assert!(k.on_tick(at).unwrap().is_empty(), "the initial snapshots may still be arriving at {at}");
        }
        assert!(is_resubscribe(&sends(&k.on_tick(60_000).unwrap()), 0));
    }

    #[test]
    fn rh_keeper_refreshes_each_market_on_a_staggered_schedule_and_keeps_serving_meanwhile() {
        let mut f = Feed::new(RhSyncTiming::default());
        for m in 0..MARKETS.len() {
            f.snap(m, CLEAN_BIDS, CLEAN_ASKS, 10).unwrap();
        }
        assert!(f.k.on_tick(refresh_due(0) - 1).unwrap().is_empty());
        assert!(is_resubscribe(&sends(&f.k.on_tick(refresh_due(0)).unwrap()), 0));
        // Market 0 keeps its book and keeps applying updates while the snapshot is on the way.
        let a = f.upd(0, &[("100.01", "1")], &[], refresh_due(0) + 5).unwrap();
        assert_eq!((touches(&a), unavailable(&a)), (vec![(100.01, 100.10)], 0));
        let a = f.snap(0, &[("100.02", "1")], CLEAN_ASKS, refresh_due(0) + 30).unwrap();
        assert_eq!(touches(&a), vec![(100.02, 100.10)]);
        assert!(notes(&a).is_empty(), "a newer snapshot proves nothing: {a:?}");
        assert!(f.k.on_tick(refresh_due(1) - 1).unwrap().is_empty(), "market 1 waits for its own slot");
        for m in 1..MARKETS.len() {
            assert!(is_resubscribe(&sends(&f.k.on_tick(refresh_due(m)).unwrap()), m), "market {m}");
            f.snap(m, CLEAN_BIDS, CLEAN_ASKS, refresh_due(m) + 30).unwrap();
        }
        assert!(f.k.on_tick(refresh_due(0) + 120_000 - 1).unwrap().is_empty());
        assert!(is_resubscribe(&sends(&f.k.on_tick(refresh_due(0) + 120_000).unwrap()), 0), "market 0 a period later");
    }

    #[test]
    fn rh_keeper_pulls_a_market_whose_refresh_is_late_and_holds_the_next_refresh() {
        // A snapshot limit past the next market's slot, whatever the market count
        // (12 markets put the next slot exactly on the default 10 s limit).
        let mut k = all_clean(RhSyncTiming { snapshot_timeout_ms: 60_000, ..RhSyncTiming::default() });
        let t0 = refresh_due(0);
        k.on_tick(t0).unwrap();
        assert!(k.on_tick(t0 + 499).unwrap().is_empty());
        let a = k.on_tick(t0 + 500).unwrap();
        assert_eq!(unavailable(&a), 1, "a book that stopped updating is not quoted on: {a:?}");
        assert!(sends(&a).is_empty(), "late is not lost: no reconnect, no resend");
        assert!(k.on_tick(t0 + 750).unwrap().is_empty(), "pulled once");
        assert!(k.on_tick(refresh_due(1)).unwrap().is_empty(), "one refresh at a time");
        let a = k.on_order_book(0, &ob(12, 0, CLEAN_BIDS, CLEAN_ASKS), true, refresh_due(1) + 10).unwrap();
        assert_eq!(touches(&a), vec![(100.00, 100.10)], "the snapshot brings the market back");
        assert!(is_resubscribe(&sends(&k.on_tick(refresh_due(1) + 250).unwrap()), 1), "then market 1 goes");
        let late = refresh_due(1) + 10 - t0;
        assert_eq!(
            k.summary(),
            Some(format!("rh books: 2 refreshes (snapshot p50 {late} ms, max {late} ms), 1 late, 0 resyncs, 0 stale"))
        );
    }

    #[test]
    fn rh_keeper_refresh_proves_stale_levels_when_the_snapshot_has_our_nonce() {
        let mut k = all_clean(RhSyncTiming::default());
        // Markets 0 and 1 hold a bid that does not cross the book but that Lighter no longer has.
        for m in [0, 1] {
            k.on_order_book(m, &ob(11, 10, &[("100.05", "1")], &[]), false, 100).unwrap();
        }
        k.on_tick(refresh_due(0)).unwrap();
        let a = k.on_order_book(0, &ob(11, 0, CLEAN_BIDS, CLEAN_ASKS), true, refresh_due(0) + 20).unwrap();
        assert!(notes(&a).iter().any(|n| n.contains("stale")), "{a:?}");
        assert_eq!(touches(&a), vec![(100.00, 100.10)], "the fresh snapshot replaces the stale book");
        // A second proof inside 2 minutes reconnects.
        k.on_tick(refresh_due(1)).unwrap();
        assert!(k.on_order_book(1, &ob(11, 0, CLEAN_BIDS, CLEAN_ASKS), true, refresh_due(1) + 20).is_err());
    }

    #[test]
    fn rh_keeper_refresh_is_silent_when_the_snapshot_matches_our_book() {
        let mut k = all_clean(RhSyncTiming::default());
        k.on_tick(refresh_due(0)).unwrap();
        let a = k.on_order_book(0, &ob(10, 0, CLEAN_BIDS, CLEAN_ASKS), true, refresh_due(0) + 20).unwrap();
        assert_eq!((touches(&a), notes(&a).len()), (vec![(100.00, 100.10)], 0));
    }

    #[test]
    fn rh_keeper_reconnects_when_a_snapshot_does_not_arrive_in_10s() {
        let mut f = Feed::new(no_refresh());
        f.snap(0, CLEAN_BIDS, CLEAN_ASKS, 0).unwrap();
        f.upd(0, &[("100.20", "1")], &[], 1_000).unwrap();
        assert!(is_resubscribe(&sends(&f.upd(0, &[("100.21", "1")], &[], 4_000).unwrap()), 0));
        assert!(f.k.on_tick(13_999).is_ok());
        assert!(f.k.on_tick(14_000).unwrap_err().to_string().contains("snapshot"));

        let mut k = all_clean(RhSyncTiming::default());
        let t0 = refresh_due(0);
        k.on_tick(t0).unwrap();
        assert!(k.on_tick(t0 + 9_999).is_ok());
        assert!(k.on_tick(t0 + 10_000).is_err(), "a subscription that never answers is lost");
    }

    #[test]
    fn rh_keeper_summarises_refreshes_resyncs_and_snapshot_times_then_resets() {
        let mut k = RhBookKeeper::new(RhSyncTiming::default(), 0);
        assert_eq!(k.summary(), None, "nothing happened yet");
        for m in 0..MARKETS.len() {
            k.on_order_book(m, &ob(10, 0, CLEAN_BIDS, CLEAN_ASKS), true, 0).unwrap();
        }
        let t0 = refresh_due(0);
        k.on_tick(t0).unwrap();
        k.on_order_book(0, &ob(12, 0, CLEAN_BIDS, CLEAN_ASKS), true, t0 + 24).unwrap();
        k.on_order_book(1, &ob(11, 10, &[("100.20", "1")], &[]), false, t0 + 100).unwrap();
        k.on_order_book(1, &ob(12, 11, &[("100.21", "1")], &[]), false, t0 + 3_100).unwrap();
        assert_eq!(
            k.summary().as_deref(),
            Some("rh books: 1 refreshes (snapshot p50 24 ms, max 24 ms), 0 late, 1 resyncs, 0 stale")
        );
        assert_eq!(k.summary(), None, "the counts reset after each summary");
    }

    #[test]
    fn rh_error_frames_without_a_type_become_notes() {
        let frame = json!({"error": {"code": 30003, "message": "Already Subscribed to : order_book:15"}});
        assert_eq!(rh_error_note(&frame).as_deref(), Some("rh stream error 30003: Already Subscribed to : order_book:15"));
        assert_eq!(rh_error_note(&json!({"type": "connected"})), None);
    }

    #[test]
    fn rh_refresh_period_reads_seconds_and_0_turns_it_off() {
        assert_eq!(refresh_every_ms(None), 120_000);
        assert_eq!(refresh_every_ms(Some("300")), 300_000);
        assert_eq!(refresh_every_ms(Some("0")), 0);
        assert_eq!(refresh_every_ms(Some("junk")), 120_000);
    }
}
