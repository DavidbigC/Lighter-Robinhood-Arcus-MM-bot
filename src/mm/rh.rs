//! Robinhood Lighter REST: nonce, signed limit IOC (createOrder tx 14) and
//! account reads. Signing is the vendored `crate::lighter`.

use crate::lighter::{self, RH_CHAIN_ID};
use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config, tungstenite::Message};
use zeroize::Zeroizing;

pub const HOST: &str = "https://api.rh.lighter.xyz";
pub const STREAM: &str = "wss://api.rh.lighter.xyz/stream";
/// sendTx's code for a nonce the account already used.
const INVALID_NONCE: i64 = 21104;
/// sendTx's code when rh's price protection finds the limit too far from its
/// own reference: "order price flagged as an accidental price".
const PRICE_GUARD: i64 = 21733;

/// The hedge task's error text says rh's price protection refused the order.
pub fn refused_by_price_guard(error: &str) -> bool {
    error.contains(&format!("\"code\":{PRICE_GUARD}"))
}

pub struct Client {
    http: reqwest::Client,
    host: String,
    key: Zeroizing<[u8; 40]>,
    pub account_index: i64,
    pub api_key_index: u8,
    nonce: Option<i64>,
}

/// A signed tx not yet sent: `tx_info` is the JSON string rh signs over.
#[derive(Clone, Debug)]
pub struct SignedTx {
    pub tx_type: u8,
    pub tx_info: String,
}

#[derive(Debug)]
pub struct Sent {
    pub tx_hash: String,
}

/// Size and price as Lighter's integer units for one market.
#[derive(Clone, Copy, Debug)]
pub struct Units {
    pub size_decimals: u32,
    pub price_decimals: u32,
}

impl Units {
    pub fn base(&self, qty: f64) -> i64 {
        (qty * 10f64.powi(self.size_decimals as i32)).round() as i64
    }

    pub fn price(&self, price: f64) -> u32 {
        (price * 10f64.powi(self.price_decimals as i32)).round() as u32
    }
}

impl Client {
    pub fn new(http: reqwest::Client, key: Zeroizing<[u8; 40]>, account_index: i64, api_key_index: u8) -> Self {
        Self { http, host: HOST.to_owned(), key, account_index, api_key_index, nonce: None }
    }

    #[cfg(test)]
    pub(crate) fn with_host(mut self, host: &str) -> Self {
        self.host = host.to_owned();
        self
    }

    pub fn public_key_hex(&self) -> Result<String> {
        Ok(hex::encode(lighter::public_key(&self.key)?))
    }

    async fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Value> {
        let response = self
            .http
            .get(format!("{}{path}", self.host))
            .query(query)
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        let status = response.status();
        let body: Value = response.json().await.with_context(|| format!("{path}: {status}"))?;
        if !status.is_success() {
            bail!("{path}: {status} {body}");
        }
        Ok(body)
    }

    /// The public key Lighter has registered for this account's key slot.
    pub async fn registered_key(&self) -> Result<Option<String>> {
        let body = self
            .get(
                "/api/v1/apikeys",
                &[
                    ("account_index", self.account_index.to_string()),
                    ("api_key_index", self.api_key_index.to_string()),
                ],
            )
            .await?;
        Ok(body["api_keys"].as_array().and_then(|keys| {
            keys.iter()
                .find(|k| k["api_key_index"].as_u64() == Some(self.api_key_index.into()))
                .and_then(|k| k["public_key"].as_str())
                .map(|k| k.trim_start_matches("0x").to_lowercase())
        }))
    }

    async fn next_nonce(&mut self) -> Result<i64> {
        if let Some(n) = self.nonce {
            self.nonce = Some(n + 1);
            return Ok(n);
        }
        let body = self
            .get(
                "/api/v1/nextNonce",
                &[
                    ("account_index", self.account_index.to_string()),
                    ("api_key_index", self.api_key_index.to_string()),
                ],
            )
            .await?;
        let n = body["nonce"].as_i64().context("no nonce")?;
        self.nonce = Some(n + 1);
        Ok(n)
    }

    /// Read the next nonce ahead of the next order, so a hedge does not wait
    /// for it. A no-op while one is cached.
    pub async fn prime_nonce(&mut self) -> Result<()> {
        if self.nonce.is_none() {
            let n = self.next_nonce().await?;
            self.nonce = Some(n);
        }
        Ok(())
    }

    /// Sign one limit IOC with the next nonce, without sending it, so the
    /// caller can send it over a WebSocket and, if that goes quiet, resend
    /// the identical bytes over REST (a nonce executes once).
    pub async fn sign_ioc(&mut self, market_index: i16, units: Units, is_ask: bool, qty: f64, price: f64,
        client_order_index: i64) -> Result<SignedTx> {
        let order = order(market_index, units, is_ask, qty, price, client_order_index);
        let nonce = self.next_nonce().await?;
        let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis() as i64;
        let tx_info = lighter::sign_limit_ioc(&self.key, RH_CHAIN_ID, self.account_index, self.api_key_index, nonce, now_ms, &order)?;
        Ok(SignedTx { tx_type: 14, tx_info })
    }

    /// Send already-signed bytes over REST: `Ok(Err(body))` when rh refused them.
    pub async fn send_signed(&self, tx: &SignedTx) -> Result<Result<Sent, Value>> {
        self.send(&tx.tx_type.to_string(), &tx.tx_info).await
    }

    /// Forget the cached nonce: after a refusal or an unknown outcome it is
    /// unknown whether rh consumed it.
    pub fn drop_nonce(&mut self) {
        self.nonce = None;
    }

    /// Send one limit IOC; [`Self::signed`] says how a refusal is handled.
    pub async fn ioc(&mut self, market_index: i16, units: Units, is_ask: bool, qty: f64, price: f64,
        client_order_index: i64) -> Result<Sent> {
        let order = order(market_index, units, is_ask, qty, price, client_order_index);
        self.signed("14", |key, account, slot, nonce, now_ms| {
            lighter::sign_limit_ioc(key, RH_CHAIN_ID, account, slot, nonce, now_ms, &order)
        })
        .await
    }

    /// Rest one post-only limit until `order_expiry_ms` or a cancel.
    #[allow(clippy::too_many_arguments)]
    pub async fn post_only(&mut self, market_index: i16, units: Units, is_ask: bool, qty: f64, price: f64,
        client_order_index: i64, order_expiry_ms: i64) -> Result<Sent> {
        let order = order(market_index, units, is_ask, qty, price, client_order_index);
        self.signed("14", |key, account, slot, nonce, now_ms| {
            lighter::sign_post_only(key, RH_CHAIN_ID, account, slot, nonce, now_ms, order_expiry_ms, &order)
        })
        .await
    }

    /// Set one market's leverage, in cross margin. `initial_margin_fraction`
    /// is in hundredths of a percent (500 = 5% = 20x).
    pub async fn update_leverage(&mut self, market_index: i16, initial_margin_fraction: u16) -> Result<Sent> {
        self.signed("20", |key, account, slot, nonce, now_ms| {
            lighter::sign_update_leverage(key, RH_CHAIN_ID, account, slot, nonce, now_ms, market_index, initial_margin_fraction)
        })
        .await
    }

    /// Cancel every resting order on the account at once.
    pub async fn cancel_all(&mut self) -> Result<Sent> {
        self.signed("16", |key, account, slot, nonce, now_ms| {
            lighter::sign_cancel_all(key, RH_CHAIN_ID, account, slot, nonce, now_ms)
        })
        .await
    }

    /// Sign with the next nonce and send. A venue "invalid nonce" means the
    /// tx was refused, not consumed, and that something else used this key
    /// slot (a check run on the box): read the nonce again and send once more
    /// at once. Any other failure drops the cached nonce, because it is
    /// unknown whether the venue consumed it.
    async fn signed(&mut self, tx_type: &str,
        sign: impl Fn(&[u8; 40], i64, u8, i64, i64) -> Result<String>) -> Result<Sent> {
        let mut resent = false;
        loop {
            let nonce = self.next_nonce().await?;
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis() as i64;
            let result = match sign(&self.key, self.account_index, self.api_key_index, nonce, now_ms) {
                Ok(tx_info) => self.send(tx_type, &tx_info).await,
                Err(e) => Err(e),
            };
            let rejection = match result {
                Ok(Ok(sent)) => return Ok(sent),
                Ok(Err(body)) => body,
                Err(e) => {
                    self.nonce = None;
                    return Err(e);
                }
            };
            self.nonce = None;
            if rejection["code"].as_i64() == Some(INVALID_NONCE) && !resent {
                resent = true;
                continue;
            }
            bail!("rh rejected the tx: {rejection}");
        }
    }

    /// The venue's verdict: `Ok(Err(body))` when it refused the tx.
    async fn send(&self, tx_type: &str, tx_info: &str) -> Result<Result<Sent, Value>> {
        let response = self
            .http
            .post(format!("{}/api/v1/sendTx", self.host))
            .form(&[("tx_type", tx_type), ("tx_info", tx_info), ("price_protection", "true")])
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        let body: Value = response.json().await?;
        if body["code"].as_i64() != Some(200) {
            return Ok(Err(body));
        }
        Ok(Ok(Sent { tx_hash: body["tx_hash"].as_str().unwrap_or_default().to_owned() }))
    }
}

fn order(market_index: i16, units: Units, is_ask: bool, qty: f64, price: f64, client_order_index: i64) -> lighter::Order {
    lighter::Order {
        market_index,
        client_order_index,
        base_amount: units.base(qty),
        price: units.price(price),
        is_ask,
        reduce_only: false,
    }
}

/// The REST-shaped reply (`code`, `message`, `tx_hash`) of an RH WS frame that
/// answers `jsonapi/sendtx`, or `None` for non-reply frames (hello, ping).
pub fn answer_of(v: &Value) -> Option<Value> {
    let code_of = |v: Option<&Value>| match v? {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    };
    if let Some(err) = v.get("error").filter(|e| e.is_object()) {
        return Some(serde_json::json!({
            "code": code_of(err.get("code")).unwrap_or(-1),
            "message": err.get("message").and_then(Value::as_str).unwrap_or("unknown"),
        }));
    }
    let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
    if kind != "jsonapi/sendtx" && kind != "error" {
        return None;
    }
    let field = |k: &str| v.get(k).or_else(|| v.get("data").and_then(|d| d.get(k)));
    let tx_hash = field("tx_hash").and_then(Value::as_str);
    let code = code_of(field("code")).or(tx_hash.map(|_| 200))?;
    let mut out = serde_json::json!({
        "code": code,
        "message": field("message").and_then(Value::as_str).unwrap_or(""),
    });
    if let Some(h) = tx_hash {
        out["tx_hash"] = h.into();
    }
    Some(out)
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

enum WsResult {
    Answer(Value),
    /// Frame went out (or may have) and no answer arrived in time.
    NoAnswer,
    /// Socket was not connected: nothing went out over WS.
    NotConnected,
}

/// Warm WebSocket sender for Robinhood Lighter `jsonapi/sendtx` IOCs, falling back
/// cleanly to REST with identical signed bytes (same nonce) if WS drops or times out.
pub struct WsSender {
    url: String,
    answer_timeout: Duration,
    ws: Option<Ws>,
}

impl Default for WsSender {
    fn default() -> Self {
        Self::new()
    }
}

impl WsSender {
    pub fn new() -> Self {
        Self {
            url: STREAM.to_owned(),
            answer_timeout: Duration::from_millis(2_000),
            ws: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    #[cfg(test)]
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.answer_timeout = timeout;
        self
    }

    pub fn is_connected(&self) -> bool {
        self.ws.is_some()
    }

    pub async fn connect(&mut self) -> bool {
        let Ok(Ok((sock, _))) = tokio::time::timeout(
            Duration::from_secs(5),
            connect_async_with_config(self.url.as_str(), None, true),
        )
        .await
        else {
            self.ws = None;
            return false;
        };
        self.ws = Some(sock);
        true
    }

    pub fn drop_ws(&mut self) {
        self.ws = None;
    }

    pub async fn ping(&mut self) {
        if let Some(sock) = self.ws.as_mut() {
            if sock.send(Message::Ping(Vec::new())).await.is_err() {
                self.drop_ws();
            }
        }
    }

    /// Keep an idle socket drained and respond to RH application/WS pings.
    pub async fn next_idle(&mut self) {
        let frame = match self.ws.as_mut() {
            Some(sock) => sock.next().await,
            None => std::future::pending().await,
        };
        match frame {
            Some(Ok(Message::Text(text))) if text.contains("\"ping\"") => {
                if let Some(sock) = self.ws.as_mut() {
                    if sock.send(Message::Text(r#"{"type":"pong"}"#.to_owned())).await.is_err() {
                        self.drop_ws();
                    }
                }
            }
            Some(Ok(Message::Ping(_))) => {
                if let Some(sock) = self.ws.as_mut() {
                    if sock.flush().await.is_err() {
                        self.drop_ws();
                    }
                }
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => self.drop_ws(),
        }
    }

    async fn ws_send(&mut self, signed: &SignedTx) -> WsResult {
        let Some(sock) = self.ws.as_mut() else {
            return WsResult::NotConnected;
        };
        let info: Value = serde_json::from_str(&signed.tx_info).unwrap_or(Value::Null);
        let frame = serde_json::json!({
            "type": "jsonapi/sendtx",
            "data": {"tx_type": signed.tx_type, "tx_info": info},
        });
        if sock.send(Message::Text(frame.to_string())).await.is_err() {
            self.drop_ws();
            return WsResult::NoAnswer;
        }
        let deadline = tokio::time::Instant::now() + self.answer_timeout;
        loop {
            let Some(sock) = self.ws.as_mut() else {
                return WsResult::NoAnswer;
            };
            let frame = match tokio::time::timeout_at(deadline, sock.next()).await {
                Err(_) => return WsResult::NoAnswer,
                Ok(Some(Ok(f))) => f,
                Ok(_) => {
                    self.drop_ws();
                    return WsResult::NoAnswer;
                }
            };
            match frame {
                Message::Text(text) => {
                    let Ok(v) = serde_json::from_str::<Value>(&text) else {
                        continue;
                    };
                    if v["type"] == "ping" {
                        if sock.send(Message::Text(r#"{"type":"pong"}"#.to_owned())).await.is_err() {
                            self.drop_ws();
                            return WsResult::NoAnswer;
                        }
                        continue;
                    }
                    if let Some(answer) = answer_of(&v) {
                        return WsResult::Answer(answer);
                    }
                }
                Message::Ping(_) => {
                    if sock.flush().await.is_err() {
                        self.drop_ws();
                        return WsResult::NoAnswer;
                    }
                }
                Message::Close(_) => {
                    self.drop_ws();
                    return WsResult::NoAnswer;
                }
                _ => {}
            }
        }
    }

    /// Sign and send an IOC hedge over the warm WS (`jsonapi/sendtx`), falling back
    /// to REST with the identical signed tx if the WS is down or goes quiet.
    #[allow(clippy::too_many_arguments)]
    pub async fn send_ioc(
        &mut self,
        client: &mut Client,
        market_index: i16,
        units: Units,
        is_ask: bool,
        qty: f64,
        price: f64,
        client_order_index: i64,
    ) -> Result<Sent> {
        let mut signed = match client
            .sign_ioc(market_index, units, is_ask, qty, price, client_order_index)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                client.drop_nonce();
                return Err(e);
            }
        };
        let mut resent = false;
        loop {
            let answer = if self.ws.is_some() {
                match self.ws_send(&signed).await {
                    WsResult::Answer(a) => a,
                    WsResult::NoAnswer => {
                        // The WS send may have reached RH: resend identical signed bytes
                        // over REST so the nonce guarantees at-most-once execution.
                        self.drop_ws();
                        client.drop_nonce();
                        match client.send_signed(&signed).await {
                            Ok(Ok(sent)) => return Ok(sent),
                            Ok(Err(body)) if body["code"].as_i64() == Some(INVALID_NONCE) => {
                                return Ok(Sent { tx_hash: String::new() });
                            }
                            Ok(Err(body)) => bail!("rh rejected the tx: {body}"),
                            Err(e) => return Err(e),
                        }
                    }
                    WsResult::NotConnected => unreachable!(),
                }
            } else {
                match client.send_signed(&signed).await {
                    Ok(Ok(sent)) => return Ok(sent),
                    Ok(Err(body)) => body,
                    Err(e) => {
                        client.drop_nonce();
                        return Err(e);
                    }
                }
            };
            if answer["code"].as_i64() == Some(200) {
                return Ok(Sent {
                    tx_hash: answer["tx_hash"].as_str().unwrap_or_default().to_owned(),
                });
            }
            client.drop_nonce();
            if answer["code"].as_i64() == Some(INVALID_NONCE) && !resent {
                resent = true;
                signed = match client
                    .sign_ioc(market_index, units, is_ask, qty, price, client_order_index)
                    .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        client.drop_nonce();
                        return Err(e);
                    }
                };
                continue;
            }
            bail!("rh rejected the tx: {answer}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_to_lighter_integer_units() {
        let nvda = Units { size_decimals: 4, price_decimals: 2 };
        assert_eq!(nvda.base(0.075), 750);
        assert_eq!(nvda.base(0.0001), 1);
        assert_eq!(nvda.price(159.76), 15_976);
        assert_eq!(nvda.price(160.35), 16_035);
    }

    use axum::{Form, Json, Router, extract::State, routing::{get, post}};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// A stand-in rh: nextNonce hands out `nonces` in turn, sendTx answers
    /// with `replies` in turn and records each tx's nonce.
    #[derive(Clone, Default)]
    struct Venue {
        nonces: Arc<Mutex<Vec<i64>>>,
        replies: Arc<Mutex<Vec<Value>>>,
        sent_nonces: Arc<Mutex<Vec<i64>>>,
    }

    async fn venue(nonces: Vec<i64>, replies: Vec<Value>) -> (String, Venue) {
        let v = Venue { nonces: Arc::new(Mutex::new(nonces)), replies: Arc::new(Mutex::new(replies)), ..Venue::default() };
        let app = Router::new()
            .route("/api/v1/nextNonce", get(|State(v): State<Venue>| async move {
                Json(serde_json::json!({"code": 200, "nonce": v.nonces.lock().unwrap().remove(0)}))
            }))
            .route("/api/v1/sendTx", post(|State(v): State<Venue>, Form(f): Form<HashMap<String, String>>| async move {
                let tx: Value = serde_json::from_str(&f["tx_info"]).unwrap();
                v.sent_nonces.lock().unwrap().push(tx["Nonce"].as_i64().unwrap());
                Json(v.replies.lock().unwrap().remove(0))
            }))
            .with_state(v.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (host, v)
    }

    fn client(host: &str) -> Client {
        let key = Zeroizing::new(crate::lighter::crypto::ScalarField::sample_crypto().to_bytes_le());
        Client::new(reqwest::Client::new(), key, 1000, 4).with_host(host)
    }

    const NVDA: Units = Units { size_decimals: 4, price_decimals: 2 };

    #[tokio::test]
    async fn a_nonce_used_elsewhere_is_read_again_and_the_order_resent_at_once() {
        let stale = serde_json::json!({"code": 21104, "message": "invalid nonce"});
        let ok = serde_json::json!({"code": 200, "tx_hash": "abc"});
        let (host, v) = venue(vec![5, 9], vec![stale, ok]).await;
        let mut c = client(&host);
        let sent = c.ioc(15, NVDA, true, 0.075, 160.0, 1).await.unwrap();
        assert_eq!(sent.tx_hash, "abc");
        assert_eq!(*v.sent_nonces.lock().unwrap(), vec![5, 9]);
        // The next order follows on from the fresh nonce without another read.
        let (host2, v2) = venue(vec![], vec![serde_json::json!({"code": 200, "tx_hash": "def"})]).await;
        c.host = host2;
        c.ioc(15, NVDA, false, 0.075, 160.0, 2).await.unwrap();
        assert_eq!(*v2.sent_nonces.lock().unwrap(), vec![10]);
    }

    #[tokio::test]
    async fn a_primed_nonce_lets_the_first_order_go_without_reading_it() {
        let (host, _) = venue(vec![5], vec![]).await;
        let mut c = client(&host);
        c.prime_nonce().await.unwrap();
        c.prime_nonce().await.unwrap();
        // This venue has no nonce to give: the order must use the primed one.
        let (host2, v2) = venue(vec![], vec![serde_json::json!({"code": 200, "tx_hash": "abc"})]).await;
        c.host = host2;
        c.ioc(15, NVDA, true, 0.075, 160.0, 1).await.unwrap();
        assert_eq!(*v2.sent_nonces.lock().unwrap(), vec![5]);
    }

    #[tokio::test]
    async fn any_other_rejection_is_not_resent() {
        let bad = serde_json::json!({"code": 21120, "message": "invalid signature"});
        let (host, v) = venue(vec![5, 9], vec![bad]).await;
        let mut c = client(&host);
        let err = c.ioc(15, NVDA, true, 0.075, 160.0, 1).await.unwrap_err();
        assert!(format!("{err:#}").contains("21120"), "{err:#}");
        assert_eq!(*v.sent_nonces.lock().unwrap(), vec![5]);
    }

    #[tokio::test]
    async fn the_hedge_task_reports_rhs_price_guard_so_the_engine_can_tell_it_apart() {
        // rh's reply on 11-23 13:55:51, word for word.
        let guard = serde_json::json!({"code": 21733, "message": "order price flagged as an accidental price"});
        let (host, _) = venue(vec![5], vec![guard]).await;
        let err = client(&host).ioc(15, NVDA, false, 0.6929, 144.62, 1).await.unwrap_err();
        // The hedge task passes the error on as `{e:#}`.
        assert!(refused_by_price_guard(&format!("{err:#}")), "{err:#}");
        assert!(!refused_by_price_guard("rh rejected the tx: {\"code\":21120,\"message\":\"invalid signature\"}"));
    }

    #[tokio::test]
    async fn a_nonce_that_stays_stale_is_resent_only_once() {
        let stale = serde_json::json!({"code": 21104, "message": "invalid nonce"});
        let (host, v) = venue(vec![5, 9, 12], vec![stale.clone(), stale.clone(), stale]).await;
        let mut c = client(&host);
        assert!(c.ioc(15, NVDA, true, 0.075, 160.0, 1).await.is_err());
        assert_eq!(*v.sent_nonces.lock().unwrap(), vec![5, 9]);
    }

    async fn ws_venue<F, Fut>(handler: F) -> String
    where
        F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Vec<Value>> + Send,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let h = handler.clone();
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    let _ = ws.send(Message::Text(r#"{"type":"connected"}"#.to_owned())).await;
                    let mut seen = Vec::new();
                    while let Some(Ok(msg)) = ws.next().await {
                        if let Message::Text(t) = msg {
                            let v: Value = serde_json::from_str(&t).unwrap();
                            seen.push(v);
                            let idx = seen.len() - 1;
                            let replies = h(seen.clone()).await;
                            if let Some(reply) = replies.get(idx) {
                                if !reply.is_null() {
                                    let _ = ws.send(Message::Text(reply.to_string())).await;
                                }
                            }
                        }
                    }
                });
            }
        });
        format!("ws://{addr}")
    }

    #[tokio::test]
    async fn ws_send_ioc_succeeds_over_warm_ws() {
        let (host, v) = venue(vec![5], vec![]).await;
        let ws_url = ws_venue(|_| async {
            vec![serde_json::json!({"type": "jsonapi/sendtx", "code": 200, "tx_hash": "0xws1"})]
        })
        .await;
        let mut c = client(&host);
        let mut sender = WsSender::new().with_url(ws_url);
        assert!(sender.connect().await);
        let sent = sender.send_ioc(&mut c, 15, NVDA, true, 0.075, 160.0, 1).await.unwrap();
        assert_eq!(sent.tx_hash, "0xws1");
        assert!(v.sent_nonces.lock().unwrap().is_empty(), "did not touch REST sendTx");
    }

    #[tokio::test]
    async fn ws_send_ioc_retries_once_on_invalid_nonce() {
        let (host, _) = venue(vec![5, 9], vec![]).await;
        let seen_nonces = Arc::new(Mutex::new(Vec::new()));
        let seen_ref = seen_nonces.clone();
        let ws_url = ws_venue(move |frames| {
            let seen_ref = seen_ref.clone();
            async move {
                let n = frames.last().unwrap()["data"]["tx_info"]["Nonce"].as_i64().unwrap();
                seen_ref.lock().unwrap().push(n);
                vec![
                    serde_json::json!({"type": "jsonapi/sendtx", "code": 21104, "message": "invalid nonce"}),
                    serde_json::json!({"type": "jsonapi/sendtx", "code": 200, "tx_hash": "0xws2"}),
                ]
            }
        })
        .await;
        let mut c = client(&host);
        let mut sender = WsSender::new().with_url(ws_url);
        assert!(sender.connect().await);
        let sent = sender.send_ioc(&mut c, 15, NVDA, false, 0.075, 160.0, 2).await.unwrap();
        assert_eq!(sent.tx_hash, "0xws2");
        assert_eq!(*seen_nonces.lock().unwrap(), vec![5, 9]);
    }

    #[tokio::test]
    async fn ws_send_ioc_preserves_price_guard_code_for_engine() {
        let (host, _) = venue(vec![5], vec![]).await;
        let ws_url = ws_venue(|_| async {
            vec![serde_json::json!({"type": "jsonapi/sendtx", "code": 21733, "message": "order price flagged as an accidental price"})]
        })
        .await;
        let mut c = client(&host);
        let mut sender = WsSender::new().with_url(ws_url);
        assert!(sender.connect().await);
        let err = sender.send_ioc(&mut c, 15, NVDA, false, 0.6929, 144.62, 3).await.unwrap_err();
        assert!(refused_by_price_guard(&format!("{err:#}")), "{err:#}");
    }

    #[tokio::test]
    async fn ws_send_ioc_timeout_resends_identical_nonce_over_rest() {
        let ok = serde_json::json!({"code": 200, "tx_hash": "0xrest_fallback"});
        let (host, v) = venue(vec![7], vec![ok]).await;
        // WS accepts frame but never sends a reply -> timeout triggers REST resend with nonce 7.
        let ws_url = ws_venue(|_| async { vec![Value::Null] }).await;
        let mut c = client(&host);
        let mut sender = WsSender::new().with_url(ws_url).with_timeout(Duration::from_millis(50));
        assert!(sender.connect().await);
        let sent = sender.send_ioc(&mut c, 15, NVDA, true, 0.075, 160.0, 4).await.unwrap();
        assert_eq!(sent.tx_hash, "0xrest_fallback");
        assert_eq!(*v.sent_nonces.lock().unwrap(), vec![7]);
        assert!(!sender.is_connected(), "dropped quiet WS");
    }
}
