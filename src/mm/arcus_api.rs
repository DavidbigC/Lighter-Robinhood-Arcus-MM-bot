//! Arcus request signing (docs.arcus.xyz/api-reference/authentication).
//!
//! Scheme 1 (place, modify, cancel) signs a compact, key-sorted payload of
//! engine-native integers whose `ct` equals the X-Timestamp header. Scheme 2
//! (scheduleCancel, cancelAllOrders) signs timestamp + action + the
//! canonical JSON body. Both are Ed25519 over the raw bytes.

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tif {
    Ioc,
    Alo,
}

pub struct PlaceFields<'a> {
    pub address_lower: &'a str,
    pub account_index: u8,
    pub client_id: &'a str,
    pub ct_ns: u128,
    pub good_til_us: u64,
    pub market_id: u16,
    pub price_ticks: u64,
    pub qty_steps: u64,
    pub reduce_only: bool,
    pub sell: bool,
    pub tif: Tif,
}

pub fn place_payload(f: &PlaceFields) -> String {
    order_payload(f, 1)
}

/// A modify signs the place payload as op 3, naming the order by its client id.
pub fn modify_payload(f: &PlaceFields) -> String {
    order_payload(f, 3)
}

fn order_payload(f: &PlaceFields, op: u8) -> String {
    let client = if f.client_id.is_empty() { String::new() } else { format!(r#","c":"{}""#, f.client_id) };
    let tif = match f.tif {
        Tif::Ioc => 2,
        Tif::Alo => 3,
    };
    format!(
        r#"{{"ad":"{}","ai":{}{client},"ct":{},"g":{},"m":{},"op":{op},"p":{},"q":{},"r":{},"s":{},"t":{tif},"v":1}}"#,
        f.address_lower,
        f.account_index,
        f.ct_ns,
        u128::from(f.good_til_us) * 1000,
        f.market_id,
        f.price_ticks,
        f.qty_steps,
        u8::from(f.reduce_only),
        u8::from(f.sell),
    )
}

/// The modifyOrder body. Its schema refuses unknown fields, so unlike a
/// place it carries `side` and `clientTime` and no `orderType`/`timestamp`.
pub fn modify_body(f: &PlaceFields, price: &str, quantity: &str) -> Value {
    serde_json::json!({
        "address": f.address_lower,
        "accountIndex": f.account_index,
        "marketId": f.market_id,
        "clientId": f.client_id,
        "side": if f.sell { "SELL" } else { "BUY" },
        "price": price,
        "quantity": quantity,
        "timeInForce": match f.tif { Tif::Ioc => "IOC", Tif::Alo => "ALO" },
        "reduceOnly": f.reduce_only,
        "goodTilTime": f.good_til_us.to_string(),
        "clientTime": f.ct_ns.to_string(),
    })
}

pub fn cancel_payload(address_lower: &str, account_index: u8, ct_ns: u128, order_id: &str, market_id: u16) -> String {
    format!(r#"{{"ad":"{address_lower}","ai":{account_index},"ct":{ct_ns},"id":"{order_id}","m":{market_id},"op":2,"v":1}}"#)
}

/// A cancel named by our client id: Arcus resolves it to whichever order
/// holds the id, a modify's replacement included, and it needs no order id
/// back from the place first.
pub fn cancel_client_payload(address_lower: &str, account_index: u8, ct_ns: u128, client_id: &str, market_id: u16) -> String {
    format!(r#"{{"ad":"{address_lower}","ai":{account_index},"c":"{client_id}","ct":{ct_ns},"m":{market_id},"op":2,"v":1}}"#)
}

/// timestamp + action + canonical JSON (sorted keys, no whitespace).
/// serde_json's default map is a BTreeMap, so `to_string` is already sorted.
pub fn scheme2_message(ct_ns: u128, action: &str, body: &Value) -> String {
    format!("{ct_ns}{action}{body}")
}

/// `value` as a decimal string with `decimals` places, the form the request
/// body carries next to the signed integer.
pub fn decimal(value: f64, decimals: usize) -> String {
    format!("{value:.decimals$}")
}

/// Exact integer count of `unit` in `value` (ticks or quantums).
pub fn units(value: f64, unit: f64) -> u64 {
    (value / unit).round() as u64
}

/// Decimal places of a tick or step: the first power of ten that makes it a
/// whole number of at least one.
pub fn decimals_of(unit: f64) -> usize {
    (0..=12)
        .find(|&d| {
            let scaled = unit * 10f64.powi(d as i32);
            scaled >= 0.5 && (scaled - scaled.round()).abs() < 1e-6 * scaled
        })
        .unwrap_or(12)
}

pub const HOST: &str = "https://api.arcus.xyz";

/// One signing key on one subaccount.
pub struct Client {
    http: reqwest::Client,
    /// Carries place, modify and cancel; `http` unless `with_order_http` set one.
    orders: reqwest::Client,
    key: ring::signature::Ed25519KeyPair,
    api_key: String,
    pub address_lower: String,
    pub account_index: u8,
}

/// An Arcus reply: HTTP status plus the JSON body (an `error` object on failure).
#[derive(Debug)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
}

impl Reply {
    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }

    pub fn error_text(&self) -> String {
        let e = &self.body["error"];
        if e.is_object() {
            format!("{} {}: {}", self.status, e["type"].as_str().unwrap_or(""), e["message"].as_str().unwrap_or(""))
        } else {
            format!("{} {}", self.status, self.body)
        }
    }
}

pub struct Order<'a> {
    pub client_id: &'a str,
    pub market_id: u16,
    pub sell: bool,
    pub price: f64,
    pub qty: f64,
    pub tick: f64,
    pub step: f64,
    pub tif: Tif,
    pub reduce_only: bool,
}

fn now_ns() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos()
}

impl Client {
    pub fn new(http: reqwest::Client, seed: &[u8; 32], address: &str, account_index: u8) -> anyhow::Result<Self> {
        use ring::signature::KeyPair;
        let key = ring::signature::Ed25519KeyPair::from_seed_unchecked(seed)
            .map_err(|_| anyhow::anyhow!("invalid Arcus signing key"))?;
        let api_key = hex::encode(key.public_key().as_ref());
        Ok(Self { orders: http.clone(), http, key, api_key, address_lower: address.to_lowercase(), account_index })
    }

    /// Send orders (place, modify, cancel, scheduleCancel) on their own
    /// client, so bulk reads never share their connection.
    pub fn with_order_http(mut self, orders: reqwest::Client) -> Self {
        self.orders = orders;
        self
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    fn sign(&self, message: &str) -> String {
        hex::encode(self.key.sign(message.as_bytes()).as_ref())
    }

    async fn post(&self, action: &str, ct: u128, signature: String, body: &Value) -> anyhow::Result<Reply> {
        let response = self
            .orders
            .post(format!("{HOST}/v1/{action}"))
            .header("X-API-Key", &self.api_key)
            .header("X-Timestamp", ct.to_string())
            .header("X-Signature", signature)
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await?;
        let status = response.status().as_u16();
        let text = response.text().await?;
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok(Reply { status, body })
    }

    pub async fn place(&self, order: &Order<'_>) -> anyhow::Result<Reply> {
        let ct = now_ns();
        // goodTilTime must be at least a month out on every order, IOC included.
        let good_til_us = (ct / 1000) as u64 + 40 * 86_400 * 1_000_000;
        let fields = PlaceFields {
            address_lower: &self.address_lower,
            account_index: self.account_index,
            client_id: order.client_id,
            ct_ns: ct,
            good_til_us,
            market_id: order.market_id,
            price_ticks: units(order.price, order.tick),
            qty_steps: units(order.qty, order.step),
            reduce_only: order.reduce_only,
            sell: order.sell,
            tif: order.tif,
        };
        let signature = self.sign(&place_payload(&fields));
        let mut body = serde_json::json!({
            "address": self.address_lower,
            "accountIndex": self.account_index,
            "marketId": order.market_id,
            "orderSide": if order.sell { "SELL" } else { "BUY" },
            "orderType": "LIMIT",
            "quantity": decimal(order.qty, decimals_of(order.step)),
            "price": decimal(order.price, decimals_of(order.tick)),
            "timeInForce": match order.tif { Tif::Ioc => "IOC", Tif::Alo => "ALO" },
            "goodTilTime": good_til_us.to_string(),
            "reduceOnly": order.reduce_only,
            "timestamp": ct,
        });
        if !order.client_id.is_empty() {
            body["clientId"] = Value::String(order.client_id.to_owned());
        }
        self.post("placeOrder", ct, signature, &body).await
    }

    /// Reprice a resting order named by its client id. `order.qty` is the new
    /// TOTAL size, filled part included. An ALO modify rides the cancel lane.
    pub async fn modify(&self, order: &Order<'_>) -> anyhow::Result<Reply> {
        let ct = now_ns();
        let fields = PlaceFields {
            address_lower: &self.address_lower,
            account_index: self.account_index,
            client_id: order.client_id,
            ct_ns: ct,
            good_til_us: (ct / 1000) as u64 + 40 * 86_400 * 1_000_000,
            market_id: order.market_id,
            price_ticks: units(order.price, order.tick),
            qty_steps: units(order.qty, order.step),
            reduce_only: order.reduce_only,
            sell: order.sell,
            tif: order.tif,
        };
        let signature = self.sign(&modify_payload(&fields));
        let body = modify_body(&fields, &decimal(order.price, decimals_of(order.tick)), &decimal(order.qty, decimals_of(order.step)));
        self.post("modifyOrder", ct, signature, &body).await
    }

    pub async fn cancel(&self, order_id: &str, market_id: u16) -> anyhow::Result<Reply> {
        let ct = now_ns();
        let signature = self.sign(&cancel_payload(&self.address_lower, self.account_index, ct, order_id, market_id));
        let body = serde_json::json!({
            "address": self.address_lower,
            "accountIndex": self.account_index,
            "marketId": market_id,
            "kind": "orderId",
            "orderId": order_id,
            "timestamp": ct,
        });
        self.post("cancelOrder", ct, signature, &body).await
    }

    /// Cancel by client id. An id Arcus has not indexed yet (a place still
    /// on its way) answers ORDER_NOT_FOUND.
    pub async fn cancel_client(&self, client_id: &str, market_id: u16) -> anyhow::Result<Reply> {
        let ct = now_ns();
        let signature = self.sign(&cancel_client_payload(&self.address_lower, self.account_index, ct, client_id, market_id));
        let body = serde_json::json!({
            "address": self.address_lower,
            "accountIndex": self.account_index,
            "marketId": market_id,
            "kind": "clientId",
            "clientId": client_id,
            "timestamp": ct,
        });
        self.post("cancelOrder", ct, signature, &body).await
    }

    /// Arm or refresh (Some deadline in epoch microseconds) or disarm (None)
    /// the per-market dead man's switch.
    pub async fn schedule_cancel(&self, market_id: u16, deadline_us: Option<u64>) -> anyhow::Result<Reply> {
        let ct = now_ns();
        let mut body = serde_json::json!({
            "address": self.address_lower,
            "accountIndex": self.account_index,
            "marketId": market_id,
        });
        if let Some(t) = deadline_us {
            body["time"] = t.into();
        }
        let signature = self.sign(&scheme2_message(ct, "scheduleCancel", &body));
        self.post("scheduleCancel", ct, signature, &body).await
    }

    async fn get(&self, path: &str, query: &[(&str, String)]) -> anyhow::Result<Reply> {
        let response = self
            .http
            .get(format!("{HOST}/v1/{path}"))
            .query(query)
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await?;
        let status = response.status().as_u16();
        let body = response.json().await.unwrap_or(Value::Null);
        Ok(Reply { status, body })
    }

    fn account_query(&self) -> Vec<(&'static str, String)> {
        vec![("address", self.address_lower.clone()), ("accountIndex", self.account_index.to_string())]
    }

    pub async fn positions(&self) -> anyhow::Result<Reply> {
        self.get("positions", &self.account_query()).await
    }

    pub async fn open_orders(&self, market_id: u16) -> anyhow::Result<Reply> {
        let mut q = self.account_query();
        q.push(("market", market_id.to_string()));
        self.get("openOrders", &q).await
    }

    /// The account's recent orders include terminal IOCs that openOrders omits.
    pub async fn order_status(&self, market: u16, order_id: Option<&str>, sent_ms: u64) -> anyhow::Result<Reply> {
        let mut query = self.account_query();
        if let Some(id) = order_id {
            let reply = self.get(&format!("order/{id}"), &query).await?;
            if reply.status != 404 {
                return Ok(reply);
            }
        }
        query.push(("market", market.to_string()));
        query.push(("from", (sent_ms.saturating_sub(60_000) * 1000).to_string()));
        self.get("orders", &query).await
    }

    pub async fn account(&self) -> anyhow::Result<Reply> {
        self.get("account", &self.account_query()).await
    }

    pub async fn rate_limit(&self) -> anyhow::Result<Reply> {
        self.get("rateLimit", &self.account_query()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ADDR: &str = "0x0000000000000000000000000000000000000001";

    #[test]
    fn place_payload_is_key_sorted_with_the_client_id_between_ai_and_ct() {
        let p = place_payload(&PlaceFields {
            address_lower: ADDR,
            account_index: 0,
            client_id: "m17946500000001",
            ct_ns: 1_794_650_000_123_456_789,
            good_til_us: 1_798_106_000_000_000,
            market_id: 28,
            price_ticks: 15_993,
            qty_steps: 750_000,
            reduce_only: false,
            sell: false,
            tif: Tif::Alo,
        });
        assert_eq!(
            p,
            r#"{"ad":"0x0000000000000000000000000000000000000001","ai":0,"c":"m17946500000001","ct":1794650000123456789,"g":1798106000000000000,"m":28,"op":1,"p":15993,"q":750000,"r":0,"s":0,"t":3,"v":1}"#
        );
    }

    #[test]
    fn ioc_reduce_only_sell_sets_its_flags() {
        let p = place_payload(&PlaceFields {
            address_lower: ADDR,
            account_index: 0,
            client_id: "",
            ct_ns: 5,
            good_til_us: 7,
            market_id: 28,
            price_ticks: 1,
            qty_steps: 2,
            reduce_only: true,
            sell: true,
            tif: Tif::Ioc,
        });
        assert_eq!(
            p,
            r#"{"ad":"0x0000000000000000000000000000000000000001","ai":0,"ct":5,"g":7000,"m":28,"op":1,"p":1,"q":2,"r":1,"s":1,"t":2,"v":1}"#
        );
    }

    fn alo_bid() -> PlaceFields<'static> {
        PlaceFields {
            address_lower: ADDR,
            account_index: 0,
            client_id: "q1794680439-161",
            ct_ns: 1_794_650_000_123_456_789,
            good_til_us: 1_798_106_000_000_000,
            market_id: 28,
            price_ticks: 15_990,
            qty_steps: 750_000,
            reduce_only: true,
            sell: false,
            tif: Tif::Alo,
        }
    }

    #[test]
    fn a_modify_signs_the_place_payload_as_op_3() {
        let f = alo_bid();
        assert_eq!(modify_payload(&f), place_payload(&f).replace(r#""op":1"#, r#""op":3"#));
        assert!(modify_payload(&f).contains(r#""c":"q1794680439-161","ct":"#), "named by client id");
    }

    #[test]
    fn a_modify_body_carries_only_the_schema_fields() {
        let body = modify_body(&alo_bid(), "159.90", "0.0750000");
        let mut keys: Vec<&str> = body.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["accountIndex", "address", "clientId", "clientTime", "goodTilTime", "marketId", "price",
            "quantity", "reduceOnly", "side", "timeInForce"]);
        assert_eq!(body["side"], "BUY");
        assert_eq!(body["timeInForce"], "ALO");
        assert_eq!(body["reduceOnly"], true);
        assert_eq!(body["goodTilTime"], "1798106000000000");
        assert_eq!(body["clientTime"], "1794650000123456789");
        assert_eq!((body["price"].as_str(), body["quantity"].as_str()), (Some("159.90"), Some("0.0750000")));
    }

    #[test]
    fn cancel_by_order_id_omits_the_client_id() {
        assert_eq!(
            cancel_payload(ADDR, 0, 9, "ord-abc", 28),
            r#"{"ad":"0x0000000000000000000000000000000000000001","ai":0,"ct":9,"id":"ord-abc","m":28,"op":2,"v":1}"#
        );
    }

    #[test]
    fn cancel_by_client_id_signs_c_in_place_of_id() {
        assert_eq!(
            cancel_client_payload(ADDR, 0, 9, "q1795614327-7883", 28),
            r#"{"ad":"0x0000000000000000000000000000000000000001","ai":0,"c":"q1795614327-7883","ct":9,"m":28,"op":2,"v":1}"#
        );
    }

    #[test]
    fn scheme2_prefixes_timestamp_and_action_to_the_sorted_body() {
        let body = json!({"time": 1_794_650_030_000_000_u64, "address": ADDR, "marketId": 28, "accountIndex": 0});
        assert_eq!(
            scheme2_message(1_794_650_000_000_000_000, "scheduleCancel", &body),
            format!(r#"1794650000000000000scheduleCancel{{"accountIndex":0,"address":"{ADDR}","marketId":28,"time":1794650030000000}}"#)
        );
    }

    #[test]
    fn signatures_verify_under_the_api_key() {
        let client = Client::new(reqwest::Client::new(), &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap();
        assert_eq!(client.address_lower, ADDR);
        let message = cancel_payload(ADDR, 0, 9, "ord-abc", 28);
        let signature = hex::decode(client.sign(&message)).unwrap();
        let public = hex::decode(client.api_key()).unwrap();
        ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, public)
            .verify(message.as_bytes(), &signature)
            .unwrap();
        assert_eq!(client.sign(&message).len(), 128);
    }

    #[test]
    fn decimals_and_units_agree_exactly() {
        assert_eq!(decimals_of(0.01), 2);
        assert_eq!(decimals_of(0.000_000_1), 7);
        assert_eq!(decimal(0.075, 7), "0.0750000");
        assert_eq!(decimal(159.93, 2), "159.93");
        assert_eq!(units(159.93, 0.01), 15_993);
        assert_eq!(units(0.075, 0.000_000_1), 750_000);
        assert_eq!(units(162.57, 0.01), 16_257);
    }

    /// A proxy that records the first request line of each connection and
    /// hangs up: nothing it carries reaches Arcus.
    async fn recording_proxy() -> (reqwest::Client, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let mut line = String::new();
                let _ = BufReader::new(tcp).read_line(&mut line).await;
                log.lock().unwrap().push(line.trim().to_owned());
            }
        });
        (reqwest::Client::builder().proxy(reqwest::Proxy::all(url).unwrap()).build().unwrap(), seen)
    }

    #[tokio::test]
    async fn orders_ride_the_order_client_and_reads_the_shared_one() {
        let (shared, reads) = recording_proxy().await;
        let (orders, sent) = recording_proxy().await;
        let client = Client::new(shared, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap().with_order_http(orders);
        let order = Order { client_id: "t1", market_id: 28, sell: true, price: 150.0, qty: 0.1, tick: 0.01, step: 0.001,
            tif: Tif::Ioc, reduce_only: false };
        assert!(client.place(&order).await.is_err(), "the proxy hangs up");
        assert!(client.cancel("123", 28).await.is_err());
        assert!(client.positions().await.is_err());
        let connect = "CONNECT api.arcus.xyz:443 HTTP/1.1";
        assert_eq!(*sent.lock().unwrap(), [connect, connect], "place and cancel go through the order client");
        assert_eq!(*reads.lock().unwrap(), [connect], "reads stay on the shared client");
    }

    #[tokio::test]
    async fn without_an_order_client_orders_use_the_shared_one() {
        let (shared, seen) = recording_proxy().await;
        let client = Client::new(shared, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap();
        assert!(client.cancel("123", 28).await.is_err());
        assert_eq!(seen.lock().unwrap().len(), 1);
    }
}

