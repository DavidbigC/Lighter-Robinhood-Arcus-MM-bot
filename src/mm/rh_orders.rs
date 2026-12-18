//! rh's order stream, observed (phase 1 of missed-hedge detection).
//!
//! A hedge IOC that does not trade is found today only by its absence: no
//! trade within 3 s, then a REST re-read. rh's private channel
//! `account_all_orders/{account}` carries each order's status as rh decides
//! it (filled, canceled-*), so it could answer at about the 300 ms delay.
//! Lighter's docs do not say whether an IOC cancelled with no fill is pushed
//! there, so this phase only listens: the engine logs each update against
//! the hedge it belongs to and changes nothing.
//!
//! It runs on its own socket so an auth or subscription error can never take
//! the market-data feed down, and it reports only through `Event::RhOrders`
//! and notes: never `Event::Connected`, which the engine reads as the rh
//! market feed. `ARCUS_RH_ORDERS=off` turns it off.

use super::{Event, now_ms, rh};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{sync::mpsc, time};
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};
use zeroize::Zeroizing;

/// How far ahead a token's deadline is set; Lighter allows at most 8 hours.
const TOKEN_LIFE_S: i64 = 6 * 3_600;
/// Reconnect with a fresh token well before the old one lapses.
const SESSION_MAX: Duration = Duration::from_secs(5 * 3_600 + 30 * 60);

/// One order's state as rh's order stream reports it.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderUpdate {
    pub market_index: u16,
    pub client_order_index: i64,
    pub order_index: i64,
    pub status: String,
    pub time_in_force: String,
    pub is_ask: bool,
    pub initial: Option<f64>,
    pub filled: Option<f64>,
    pub remaining: Option<f64>,
    /// rh's stamp of the change, unix microseconds.
    pub transaction_time_us: Option<i64>,
}

/// Every order in a frame: `"orders": {"{market_index}": [Order, ...]}`.
pub fn parse(frame: &Value) -> Vec<OrderUpdate> {
    let Some(markets) = frame["orders"].as_object() else { return Vec::new() };
    let amount = |v: &Value| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64());
    markets
        .values()
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(|o| {
            Some(OrderUpdate {
                market_index: u16::try_from(o["market_index"].as_u64()?).ok()?,
                client_order_index: o["client_order_index"].as_i64()?,
                order_index: o["order_index"].as_i64().unwrap_or(-1),
                status: o["status"].as_str().unwrap_or("").to_owned(),
                time_in_force: o["time_in_force"].as_str().unwrap_or("").to_owned(),
                is_ask: o["is_ask"].as_bool().unwrap_or(false),
                initial: amount(&o["initial_base_amount"]),
                filled: amount(&o["filled_base_amount"]),
                remaining: amount(&o["remaining_base_amount"]),
                transaction_time_us: o["transaction_time"].as_i64(),
            })
        })
        .collect()
}

/// The subscribe message for one account's order stream.
pub fn subscription(account: i64, token: &str) -> String {
    json!({"type": "subscribe", "channel": format!("account_all_orders/{account}"), "auth": token}).to_string()
}

/// A server message fit for the journal: never the token, at most 300 chars.
fn redact(text: &str, token: &str) -> String {
    text.replace(token, "<token>").chars().take(300).collect()
}

/// The rh key that mints this socket's auth tokens.
pub struct Auth {
    key: Zeroizing<[u8; 40]>,
    account: i64,
    api_key_index: u8,
}

impl Auth {
    pub fn new(key: Zeroizing<[u8; 40]>, account: i64, api_key_index: u8) -> Self {
        Self { key, account, api_key_index }
    }

    fn token(&self, now_s: i64) -> Result<String> {
        crate::lighter::auth_token(&self.key, self.account, self.api_key_index, now_s + TOKEN_LIFE_S)
    }
}

/// Listen to the account's order stream for good, reconnecting with
/// backoff (5 s doubling to 5 min) and renewing the token every 5.5 h.
pub async fn run(tx: mpsc::Sender<Event>, auth: Auth) {
    if std::env::var("ARCUS_RH_ORDERS").is_ok_and(|v| v.eq_ignore_ascii_case("off")) {
        return;
    }
    let mut retry = Duration::from_secs(5);
    loop {
        let started = time::Instant::now();
        let now_s = i64::try_from(now_ms() / 1_000).unwrap_or(i64::MAX / 2);
        match session_at(rh::STREAM, &tx, &auth, now_s).await {
            Ok(()) => {
                retry = Duration::from_secs(5);
                continue;
            }
            Err(e) => {
                if tx.send(Event::Note(format!("rh order stream: {e:#}"))).await.is_err() {
                    return;
                }
            }
        }
        if started.elapsed() >= Duration::from_secs(60) {
            retry = Duration::from_secs(5);
        }
        time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(300));
    }
}

/// One connection: subscribe with a fresh token, forward every order frame
/// stamped on arrival, end Ok when the token is due for renewal.
async fn session_at(url: &str, tx: &mpsc::Sender<Event>, auth: &Auth, now_s: i64) -> Result<()> {
    let token = auth.token(now_s)?;
    let (mut ws, _) = time::timeout(Duration::from_secs(8), connect_async_with_config(url, None, true))
        .await
        .context("connect timed out")??;
    ws.send(Message::Text(subscription(auth.account, &token))).await?;
    let renew = time::sleep(SESSION_MAX);
    tokio::pin!(renew);
    let mut ping = time::interval(Duration::from_secs(20));
    let mut last = time::Instant::now();
    loop {
        let frame = tokio::select! {
            _ = &mut renew => {
                let _ = ws.close(None).await;
                return Ok(());
            }
            _ = ping.tick() => {
                ensure!(last.elapsed() < Duration::from_secs(45), "heartbeat timed out");
                ws.send(Message::Ping(Vec::new())).await?;
                continue;
            }
            frame = ws.next() => frame.context("stream ended")??,
        };
        last = time::Instant::now();
        let text = match frame {
            Message::Text(text) => text,
            Message::Ping(_) => {
                ws.flush().await?;
                continue;
            }
            Message::Close(_) => bail!("rh closed the stream"),
            _ => continue,
        };
        let at_ms = now_ms();
        let Ok(v) = serde_json::from_str::<Value>(&text) else { continue };
        // rh refuses as {"error": {"code", "message"}} with no "type" (an
        // invalid token: code 20013). Without this the socket would sit
        // subscribed to nothing and look like a stream with no cancels.
        if v.get("error").is_some() {
            bail!("rh refused: {}", redact(&text, &token));
        }
        let snapshot = match v["type"].as_str().unwrap_or("") {
            "ping" => {
                ws.send(Message::Text(r#"{"type":"pong"}"#.to_owned())).await?;
                continue;
            }
            "error" => bail!("rh refused: {}", redact(&text, &token)),
            "subscribed/account_all_orders" => true,
            "update/account_all_orders" => false,
            _ => continue,
        };
        tx.send(Event::RhOrders { snapshot, orders: parse(&v), at_ms }).await.context("engine gone")?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio_tungstenite::tungstenite::Message;

    fn auth(account: i64) -> Auth {
        Auth::new(Zeroizing::new(crate::lighter::crypto::ScalarField::sample_crypto().to_bytes_le()), account, 4)
    }

    fn ioc(market: u16, coi: i64, status: &str, filled: &str) -> serde_json::Value {
        json!({"order_index": 9001, "client_order_index": coi, "market_index": market, "status": status,
            "time_in_force": "immediate-or-cancel", "is_ask": true, "initial_base_amount": "0.0750",
            "filled_base_amount": filled, "remaining_base_amount": "0.0000", "transaction_time": 1_796_730_000_123_456_i64})
    }

    #[test]
    fn reads_every_order_in_a_frame() {
        let frame = json!({"channel": "account_all_orders:7", "type": "update/account_all_orders",
            "orders": {"15": [ioc(15, 41, "canceled-not-enough-liquidity", "0.0000")], "10": [ioc(10, 42, "filled", "0.0750")]}});
        let mut got = parse(&frame);
        got.sort_by_key(|o| o.client_order_index);
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].market_index, got[0].client_order_index, got[0].order_index), (15, 41, 9001));
        assert_eq!(got[0].status, "canceled-not-enough-liquidity");
        assert_eq!(got[0].time_in_force, "immediate-or-cancel");
        assert!(got[0].is_ask);
        assert_eq!((got[0].initial, got[0].filled, got[0].remaining), (Some(0.075), Some(0.0), Some(0.0)));
        assert_eq!(got[0].transaction_time_us, Some(1_796_730_000_123_456));
        assert_eq!((got[1].market_index, got[1].status.as_str(), got[1].filled), (10, "filled", Some(0.075)));
    }

    #[test]
    fn a_frame_without_usable_orders_reads_as_none() {
        assert!(parse(&json!({"type": "update/account_all_orders"})).is_empty());
        assert!(parse(&json!({"orders": {"15": [{"status": "open"}]}})).is_empty(), "no client order index");
        assert!(parse(&json!({"orders": {"x": "nonsense"}})).is_empty());
    }

    #[test]
    fn subscribes_on_the_orders_channel_with_the_token() {
        let sub: serde_json::Value = serde_json::from_str(&subscription(1000, "tok")).unwrap();
        assert_eq!(sub, json!({"type": "subscribe", "channel": "account_all_orders/1000", "auth": "tok"}));
    }

    #[test]
    fn a_refusal_never_carries_the_token_and_stays_short() {
        let text = format!("{{\"type\":\"error\",\"echo\":\"secret-token-123\"}}{}", "x".repeat(2_000));
        let shown = redact(&text, "secret-token-123");
        assert!(!shown.contains("secret-token-123"));
        assert!(shown.contains("<token>"));
        assert!(shown.chars().count() <= 300);
    }

    #[tokio::test]
    async fn the_socket_subscribes_forwards_order_frames_and_ends_on_a_refusal() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let asked: serde_json::Value = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
            let token = asked["auth"].as_str().unwrap().to_owned();
            for frame in [
                json!({"type": "subscribed/account_all_orders", "channel": "account_all_orders:7", "orders": {}}),
                json!({"type": "update/account_all_orders", "channel": "account_all_orders:7", "orders": {"15": [ioc(15, 41, "canceled", "0")]}}),
                // rh's refusal as it arrives (probed 12-08): no "type" field.
                json!({"error": {"code": 20013, "message": format!("invalid auth: {token}: account_all_orders:7")}}),
            ] {
                ws.send(Message::Text(frame.to_string())).await.unwrap();
            }
            asked
        });
        let (tx, mut rx) = mpsc::channel(8);
        let error = session_at(&url, &tx, &auth(7), 1_796_730_000).await.unwrap_err();
        let asked = server.await.unwrap();
        assert_eq!(asked["channel"], "account_all_orders/7");
        let token = asked["auth"].as_str().unwrap();
        assert!(token.starts_with(&format!("{}:7:4:", 1_796_730_000 + TOKEN_LIFE_S)), "{token}");
        let shown = format!("{error:#}");
        assert!(shown.contains("invalid auth") && !shown.contains(token), "{shown}");
        match rx.try_recv().unwrap() {
            Event::RhOrders { snapshot: true, orders, .. } => assert!(orders.is_empty()),
            other => panic!("{other:?}"),
        }
        match rx.try_recv().unwrap() {
            Event::RhOrders { snapshot: false, orders, at_ms } => {
                assert_eq!((orders.len(), orders[0].client_order_index), (1, 41));
                assert!(at_ms > 0);
            }
            other => panic!("{other:?}"),
        }
        assert!(rx.try_recv().is_err(), "nothing else: never a feed up/down event");
    }
}
