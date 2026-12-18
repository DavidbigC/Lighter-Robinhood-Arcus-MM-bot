//! Order-path checks that cannot fill, run once by hand under systemd-run
//! with the same encrypted credentials the maker loads:
//!
//! - `arcus-smoke`: a post-only NVDA buy 5% under the bid, read back, cancelled;
//!   then the dead man's switch armed and disarmed.
//! - `rh-smoke`: a limit IOC NVDA buy 5% under the bid, which expires unfilled.
//! - `modify-check`: an Arcus post-only QQQ buy repriced by `modifyOrder`.
//! - `cancel-client-check`: AMZN post-only buys cancelled by client id, plain,
//!   racing their own place, and racing a modify.
//!
//! `trade-check` and `maker-check` trade about $12 of NVDA for real: see
//! [`trades`] and [`makers`]. `unwind SYMBOL` closes an Arcus position
//! held against rh, on both venues: see [`unwind`].

use super::{MARKETS, MarketDef, arcus_api, credentials, engine::{items, signed_arcus_size}, live::number, rh};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::future::Future;
use std::time::Duration;

fn maker_state_url() -> String {
    let port: u16 = std::env::var("MM_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8792);
    format!("http://127.0.0.1:{port}/arcus/api/state")
}
/// About $12 of NVDA: over rh's $10 minimum and a whole number of its 0.0001 lots.
const TRADE_QTY: f64 = 0.075;
/// How long each venue's maker order waits at the touch for a fill.
const MAKER_WAIT: Duration = Duration::from_secs(240);

fn http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder().user_agent("arcus-mm/smoke").http1_only().build()?)
}

pub async fn arcus() -> Result<()> {
    let (cred, _) = credentials();
    let cred = cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let client = arcus_api::Client::new(http.clone(), &cred.seed, &cred.address, cred.account_index)?;
    ensure!(client.api_key() == cred.public_key, "credential public key mismatch");
    let m = &MARKETS[0];
    let markets: Value = http.get(format!("{}/v1/markets", arcus_api::HOST)).send().await?.json().await?;
    let market = markets["markets"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["marketId"].as_u64() == Some(m.arcus_id.into())))
        .context("NVDA missing")?;
    let num = |v: &Value| v.as_str().and_then(|s| s.parse::<f64>().ok()).context("number");
    let (tick, step) = (num(&market["tickSize"])?, num(&market["stepSize"])?);
    let bbo: Value = http.get(format!("{}/v1/bbo/{}", arcus_api::HOST, m.arcus_name)).send().await?.json().await?;
    let bid = bbo["bestBid"]["price"]
        .as_str()
        .or(bbo["bids"][0][0].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .or_else(|| num(&market["markPrice"]).ok())
        .context("no NVDA bid")?;
    let price = ((bid * 0.95) / tick).floor() * tick;
    let qty = ((6.0 / price) / step).ceil() * step;
    println!("placing ALO buy {qty:.7} NVDA @ {price:.2} (bid {bid:.2}, ${:.2})", qty * price);
    let client_id = format!("smoke-{}", super::now_ms());
    let order = arcus_api::Order {
        client_id: &client_id,
        market_id: m.arcus_id,
        sell: false,
        price,
        qty,
        tick,
        step,
        tif: arcus_api::Tif::Alo,
        reduce_only: false,
    };
    let reply = client.place(&order).await?;
    println!("place -> {} {}", reply.status, reply.body);
    ensure!(reply.ok(), "place failed: {}", reply.error_text());
    let order_id = reply.body["orderId"].as_str().context("no orderId")?.to_owned();
    tokio::time::sleep(Duration::from_millis(800)).await;
    let open = client.open_orders(m.arcus_id).await?;
    let resting = open.body["orders"].as_array().is_some_and(|a| a.iter().any(|o| o["orderId"] == order_id.as_str()));
    println!("resting on the book: {resting}");
    let reply = client.cancel(&order_id, m.arcus_id).await?;
    println!("cancel -> {} {}", reply.status, reply.body);
    tokio::time::sleep(Duration::from_millis(800)).await;
    let open = client.open_orders(m.arcus_id).await?;
    let still = open.body["orders"].as_array().is_some_and(|a| a.iter().any(|o| o["orderId"] == order_id.as_str()));
    println!("still resting after cancel: {still}");
    let deadline = super::now_ms() * 1000 + 30_000_000;
    let reply = client.schedule_cancel(m.arcus_id, Some(deadline)).await?;
    println!("dead man's switch arm -> {} {}", reply.status, reply.body);
    let reply = client.schedule_cancel(m.arcus_id, None).await?;
    println!("dead man's switch disarm -> {} {}", reply.status, reply.body);
    let budget = client.rate_limit().await?;
    println!("rate limit -> {}", budget.body);
    if still || !resting {
        bail!("order path check did not behave as expected");
    }
    Ok(())
}

/// `modify-check`: the reprice path on QQQ, a market the running maker does
/// not trade, so it can run beside an armed NVDA maker. A post-only buy 5%
/// under the bid is placed, moved one tick down by `modifyOrder` (away from
/// the book: it cannot cross), read back at its new price, and cancelled.
pub async fn modify() -> Result<()> {
    let (cred, _) = credentials();
    let cred = cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let client = arcus_api::Client::new(http.clone(), &cred.seed, &cred.address, cred.account_index)?;
    ensure!(client.api_key() == cred.public_key, "credential public key mismatch");
    let m = MARKETS.iter().find(|m| m.symbol == "QQQ").context("QQQ missing")?;
    let markets: Value = http.get(format!("{}/v1/markets", arcus_api::HOST)).send().await?.json().await?;
    let market = markets["markets"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["marketId"].as_u64() == Some(m.arcus_id.into())))
        .context("QQQ missing")?;
    let num = |v: &Value| v.as_str().and_then(|s| s.parse::<f64>().ok()).context("number");
    let (tick, step) = (num(&market["tickSize"])?, num(&market["stepSize"])?);
    let bbo: Value = http.get(format!("{}/v1/bbo/{}", arcus_api::HOST, m.arcus_name)).send().await?.json().await?;
    let bid = bbo["bestBid"]["price"]
        .as_str()
        .or(bbo["bids"][0][0].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .or_else(|| num(&market["markPrice"]).ok())
        .context("no QQQ bid")?;
    let price = ((bid * 0.95) / tick).floor() * tick;
    let qty = ((6.0 / price) / step).ceil() * step;
    let client_id = format!("check-mod-{}", super::now_ms());
    let mut order = arcus_api::Order {
        client_id: &client_id,
        market_id: m.arcus_id,
        sell: false,
        price,
        qty,
        tick,
        step,
        tif: arcus_api::Tif::Alo,
        reduce_only: false,
    };
    println!("placing ALO buy {qty:.7} QQQ @ {price:.2} (bid {bid:.2}, ${:.2})", qty * price);
    let reply = client.place(&order).await?;
    println!("place -> {} {}", reply.status, reply.body);
    ensure!(reply.ok(), "place failed: {}", reply.error_text());
    let order_id = reply.body["orderId"].as_str().context("no orderId")?.to_owned();
    tokio::time::sleep(Duration::from_millis(800)).await;
    order.price = ((price - tick) / tick).round() * tick;
    let started = std::time::Instant::now();
    let reply = client.modify(&order).await?;
    println!("modify to {:.2} -> {} {} ({} ms)", order.price, reply.status, reply.body, started.elapsed().as_millis());
    tokio::time::sleep(Duration::from_millis(800)).await;
    let open = client.open_orders(m.arcus_id).await?;
    let now_at = open.body["orders"].as_array().and_then(|a| {
        a.iter().find(|o| o["clientId"] == client_id.as_str()).and_then(|o| number(&o["price"]))
    });
    println!("resting at {now_at:?}");
    let ids: Vec<String> = open.body["orders"].as_array().map(|a| {
        a.iter().filter(|o| o["clientId"] == client_id.as_str()).filter_map(|o| o["orderId"].as_str().map(str::to_owned)).collect()
    }).unwrap_or_default();
    for id in ids.iter().chain(std::iter::once(&order_id)) {
        let reply = client.cancel(id, m.arcus_id).await?;
        println!("cancel {id} -> {} {}", reply.status, reply.body);
    }
    tokio::time::sleep(Duration::from_millis(800)).await;
    let open = client.open_orders(m.arcus_id).await?;
    let still = open.body["orders"].as_array().is_some_and(|a| a.iter().any(|o| o["clientId"] == client_id.as_str()));
    println!("still resting after cancel: {still}");
    let budget = client.rate_limit().await?;
    println!("rate limit -> {}", budget.body);
    ensure!(!still, "the check order is still resting: cancel it by hand");
    ensure!(now_at.is_some_and(|p| (p - order.price).abs() < tick / 2.0), "the modify did not move the order");
    Ok(())
}

/// `cancel-client-check`: cancels named by client id, on AMZN, a market the
/// running maker must not have armed. Post-only buys 5% under the bid (about
/// $6 each, cannot fill): a plain cancel; cancels sent 0-20 ms after the
/// place, before its reply; and cancels sent 0-3 ms after a modify, before
/// its replacement is known. After each, nothing may rest under the id.
/// Never cancels all, never touches the dead man's switch.
pub async fn cancel_client() -> Result<()> {
    let (cred, _) = credentials();
    let cred = cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let client = arcus_api::Client::new(http.clone(), &cred.seed, &cred.address, cred.account_index)?;
    ensure!(client.api_key() == cred.public_key, "credential public key mismatch");
    let m = MARKETS.iter().find(|m| m.symbol == "AMZN").context("AMZN missing")?;
    let state: Value = http.get(maker_state_url()).send().await?.json().await?;
    let armed = state["armed_markets"].as_array().is_some_and(|a| a.iter().any(|s| s == m.symbol));
    ensure!(!armed, "{} is armed on the running maker: pick a market it does not trade", m.symbol);
    let markets: Value = http.get(format!("{}/v1/markets", arcus_api::HOST)).send().await?.json().await?;
    let market = markets["markets"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["marketId"].as_u64() == Some(m.arcus_id.into())))
        .context("AMZN missing")?;
    let num = |v: &Value| v.as_str().and_then(|s| s.parse::<f64>().ok()).context("number");
    let (tick, step) = (num(&market["tickSize"])?, num(&market["stepSize"])?);
    let bbo: Value = http.get(format!("{}/v1/bbo/{}", arcus_api::HOST, m.arcus_name)).send().await?.json().await?;
    let bid = bbo["bestBid"]["price"]
        .as_str()
        .or(bbo["bids"][0][0].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .or_else(|| num(&market["markPrice"]).ok())
        .context("no AMZN bid")?;
    let price = ((bid * 0.95) / tick).floor() * tick;
    let qty = ((6.0 / price) / step).ceil() * step;
    println!("AMZN bid {bid:.2}: ALO buys {qty:.7} @ {price:.2} (${:.2})", qty * price);
    let boot = super::now_ms();
    let mut failures = Vec::new();
    let resting = |open: &Value, cid: &str| -> Vec<String> {
        open["orders"].as_array().map(|a| {
            a.iter().filter(|o| o["clientId"] == cid).filter_map(|o| o["orderId"].as_str().map(str::to_owned)).collect()
        }).unwrap_or_default()
    };
    let show = |r: &Result<arcus_api::Reply>| match r {
        Ok(r) => format!("{} {}/{}", r.status, r.body["status"].as_str().unwrap_or("-"),
            r.body["rejectionReason"].as_str().or(r.body["error"]["message"].as_str()).unwrap_or("-")),
        Err(e) => format!("error {e:#}"),
    };
    let cases: Vec<(&str, u64)> = vec![("plain", 0), ("after-place", 0), ("after-place", 2), ("after-place", 5),
        ("after-place", 10), ("after-place", 20), ("after-modify", 0), ("after-modify", 3)];
    for (n, (case, delay)) in cases.into_iter().enumerate() {
        let cid = format!("x{boot}-{n}");
        let mut order = arcus_api::Order { client_id: &cid, market_id: m.arcus_id, sell: false, price, qty, tick, step,
            tif: arcus_api::Tif::Alo, reduce_only: false };
        let started = std::time::Instant::now();
        let cancel_late = async {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            let at = started.elapsed().as_millis();
            let r = client.cancel_client(&cid, m.arcus_id).await;
            (at, started.elapsed().as_millis(), r)
        };
        let (first, (sent_at, done_at, cancel)) = match case {
            "plain" => {
                let placed = client.place(&order).await;
                tokio::time::sleep(Duration::from_millis(600)).await;
                (placed, cancel_late.await)
            }
            "after-place" => tokio::join!(client.place(&order), cancel_late),
            _ => {
                let placed = client.place(&order).await;
                ensure!(placed.as_ref().is_ok_and(|r| r.ok()), "place for the modify case failed: {}", show(&placed));
                tokio::time::sleep(Duration::from_millis(600)).await;
                order.price = ((price - tick) / tick).round() * tick;
                tokio::join!(client.modify(&order), cancel_late)
            }
        };
        tokio::time::sleep(Duration::from_millis(800)).await;
        let open = client.open_orders(m.arcus_id).await?;
        let left = resting(&open.body, &cid);
        println!("{case:12} +{delay:2} ms | {} | cancel sent +{sent_at} ms, reply +{done_at} ms: {} | resting after: {}",
            show(&first), show(&cancel), left.len());
        if let Ok(r) = &cancel { println!("    cancel body {}", r.body); }
        for id in &left {
            let r = client.cancel(id, m.arcus_id).await;
            println!("    cleanup cancel {id} -> {}", show(&r));
            failures.push(format!("{case} +{delay} ms left {id} resting"));
        }
    }
    tokio::time::sleep(Duration::from_millis(800)).await;
    let open = client.open_orders(m.arcus_id).await?;
    let stray: Vec<String> = open.body["orders"].as_array().map(|a| {
        a.iter().filter(|o| o["clientId"].as_str().is_some_and(|c| c.starts_with(&format!("x{boot}-"))))
            .filter_map(|o| o["orderId"].as_str().map(str::to_owned)).collect()
    }).unwrap_or_default();
    for id in &stray {
        let r = client.cancel(id, m.arcus_id).await;
        println!("final sweep cancel {id} -> {}", show(&r));
    }
    ensure!(stray.is_empty(), "check orders were still resting at the end: {stray:?}");
    println!("rate limit -> {}", client.rate_limit().await?.body);
    if !failures.is_empty() {
        bail!("cancel by client id left orders resting: {failures:?}");
    }
    Ok(())
}

pub async fn robinhood() -> Result<()> {
    let (_, cred) = credentials();
    let cred = cred.context("no rh-lighter credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let mut client = rh::Client::new(http.clone(), cred.key, cred.account_index, cred.api_key_index);
    let derived = client.public_key_hex()?;
    ensure!(derived == cred.public_key, "credential public key mismatch");
    let registered = client.registered_key().await?;
    println!("slot {} registered key matches: {}", cred.api_key_index, registered.as_deref() == Some(derived.as_str()));
    let m = &MARKETS[0];
    let details: Value = http
        .get(format!("{}/api/v1/orderBookDetails", rh::HOST))
        .query(&[("market_id", m.rh_id.to_string())])
        .send()
        .await?
        .json()
        .await?;
    let d = &details["order_book_details"][0];
    let units = rh::Units {
        size_decimals: d["size_decimals"].as_u64().context("size_decimals")? as u32,
        price_decimals: d["price_decimals"].as_u64().context("price_decimals")? as u32,
    };
    let last = d["last_trade_price"].as_f64().context("last_trade_price")?;
    let tick = 10f64.powi(-(units.price_decimals as i32));
    let price = ((last * 0.95) / tick).floor() * tick;
    let lot = 10f64.powi(-(units.size_decimals as i32));
    let qty = ((11.0 / price) / lot).ceil() * lot;
    println!("sending IOC buy {qty} NVDA @ {price:.2} (last {last:.2}); it should expire unfilled");
    let sent = client.ioc(m.rh_id as i16, units, false, qty, price, (super::now_ms() % 1_000_000_000) as i64).await?;
    println!("accepted, tx {}", sent.tx_hash);
    Ok(())
}

/// `trade-check`: every order type the maker uses, on NVDA, with real fills.
///
/// 1. Arcus maker: a post-only buy 1% under the bid rests, then is cancelled.
/// 2. rh maker: a post-only buy 1% under the bid rests, then a cancel-all clears it.
/// 3. Arcus taker: an IOC buy of [`TRADE_QTY`] fills; the running maker's
///    hedger sells it on rh with its own IOC.
/// 4. Arcus taker: a reduce-only IOC sell closes it; the hedger buys rh back.
///
/// The hedges are the maker's, so it refuses unless the maker is up,
/// disarmed, hedging, flat and fresh. Arcus is closed whatever goes wrong.
pub async fn trades() -> Result<()> {
    let (arcus_cred, rh_cred) = credentials();
    let arcus_cred = arcus_cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let rh_cred = rh_cred.context("no rh-lighter credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let m = &MARKETS[0];
    let arcus = arcus_api::Client::new(http.clone(), &arcus_cred.seed, &arcus_cred.address, arcus_cred.account_index)?;
    ensure!(arcus.api_key() == arcus_cred.public_key, "arcus credential public key mismatch");
    let mut rh = rh::Client::new(http.clone(), rh_cred.key, rh_cred.account_index, rh_cred.api_key_index);
    ensure!(rh.public_key_hex()? == rh_cred.public_key, "rh credential public key mismatch");

    preflight(&arcus, &http, m, rh.account_index).await?;

    let spec = arcus_spec(&http, m).await?;
    arcus_maker(&arcus, &http, m, spec).await?;
    rh_maker(&mut rh, &http, m).await?;
    // The maker signs its hedges with the same rh key slot and reads the nonce
    // fresh on its first hedge; give the cancel-all time to be sequenced.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let opened = round_trip_open(&arcus, &http, m, spec).await;
    let closed = round_trip_close(&arcus, &http, m, spec).await;
    let flat = report(&arcus, &http, m, rh.account_index).await;
    opened?;
    closed?;
    flat?;
    println!("trade check passed");
    Ok(())
}

/// `maker-check`: a post-only order on each venue waits at the touch until
/// someone trades against it, so each venue has filled us as a maker.
///
/// 1. Arcus: an ALO on the thinner side of the touch, one tick inside when
///    the spread allows, follows the touch for up to [`MAKER_WAIT`]. The
///    maker's hedger takes the other side on rh; a reduce-only IOC then
///    closes Arcus and the hedger closes rh.
/// 2. rh: a post-only order does the same. With Arcus flat, the hedger
///    trades it straight back on rh with an IOC.
///
/// The check signs with the maker's rh key slot, so the maker must resend a
/// hedge whose nonce went stale (41fb561).
pub async fn makers() -> Result<()> {
    let (arcus_cred, rh_cred) = credentials();
    let arcus_cred = arcus_cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let rh_cred = rh_cred.context("no rh-lighter credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    let m = &MARKETS[0];
    let arcus = arcus_api::Client::new(http.clone(), &arcus_cred.seed, &arcus_cred.address, arcus_cred.account_index)?;
    ensure!(arcus.api_key() == arcus_cred.public_key, "arcus credential public key mismatch");
    let mut rh = rh::Client::new(http.clone(), rh_cred.key, rh_cred.account_index, rh_cred.api_key_index);
    ensure!(rh.public_key_hex()? == rh_cred.public_key, "rh credential public key mismatch");
    preflight(&arcus, &http, m, rh.account_index).await?;
    let spec = arcus_spec(&http, m).await?;

    let arcus_filled = arcus_maker_fill(&arcus, &http, m, spec).await;
    let arcus_cleared = arcus_clear(&arcus, m).await;
    let closed = round_trip_close(&arcus, &http, m, spec).await;
    let rh_filled = match (&arcus_filled, &arcus_cleared, &closed) {
        (Ok(_), Ok(()), Ok(())) => {
            let filled = rh_maker_fill(&mut rh, &http, m).await;
            let cleared = rh_clear(&mut rh, &http, m).await;
            cleared.and(filled)
        }
        _ => Err(anyhow::anyhow!("skipped after the Arcus leg failed")),
    };
    let flat = report(&arcus, &http, m, rh.account_index).await;
    let state = maker_state(&http, m).await?;
    for t in state["rh_trades"].as_array().into_iter().flatten().take(4) {
        println!("  rh trade {t}");
    }
    let arcus_verdict = match &arcus_filled {
        Ok(true) => "filled".to_owned(),
        Ok(false) => format!("no fill within {}s", MAKER_WAIT.as_secs()),
        Err(e) => format!("failed: {e:#}"),
    };
    let rh_verdict = match &rh_filled {
        Ok(Some(t)) if t["maker"] == true => "filled as maker".to_owned(),
        Ok(Some(t)) => format!("filled, but rh reports maker = {}", t["maker"]),
        Ok(None) => format!("no fill within {}s", MAKER_WAIT.as_secs()),
        Err(e) => format!("failed: {e:#}"),
    };
    println!("Arcus maker fill: {arcus_verdict}");
    println!("rh maker fill: {rh_verdict}");
    arcus_cleared?;
    closed?;
    flat?;
    let (arcus_filled, rh_filled) = (arcus_filled?, rh_filled?);
    ensure!(arcus_filled && rh_filled.is_some_and(|t| t["maker"] == true), "a maker order did not fill as maker within the wait");
    println!("maker check passed");
    Ok(())
}

/// The hedges are the running maker's: it must be up, disarmed, hedging,
/// flat and fresh, and both venues flat.
async fn preflight(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, rh_account_index: i64) -> Result<()> {
    let state = maker_state(http, m).await?;
    hedges_market(&state, m)?;
    let fresh = |venue: &str| state["feed_age_ms"][venue].as_f64().is_some_and(|ms| ms < 3_000.0);
    ensure!(state["armed"] == false && state["hedger"] == true && state["flattening"] == false
        && state["halt"].is_null(), "the maker must be running disarmed with its hedger on and no halt");
    ensure!(state["credentials"]["rh_key"]["ok"] == true, "the maker's rh key check is not ok");
    ensure!(fresh("arcus") && fresh("rh"), "the maker's feeds are stale: {}", state["feed_age_ms"]);
    ensure!(maker_position(&state) == Some((0.0, 0.0)) && state["position"]["in_flight"].is_null(),
        "the maker must be flat: {}", state["position"]);
    let start_arcus = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    let start_rh = rh_position(&rh_account(http, rh_account_index).await?, m.rh_id);
    ensure!(start_arcus == 0.0 && start_rh == 0.0, "venues not flat: Arcus {start_arcus}, rh {start_rh}");
    println!("maker up, disarmed, hedger on, flat; feeds {}", state["feed_age_ms"]);
    Ok(())
}

/// One venue's touch as the maker sees it: (bid, ask, bid size, ask size).
fn touch(state: &Value, venue: &str) -> Option<(f64, f64, f64, f64)> {
    let t = &state["markets"][0][venue];
    Some((t["bid"].as_f64()?, t["ask"].as_f64()?, t["bid_size"].as_f64()?, t["ask_size"].as_f64()?))
}

/// Rest an Arcus ALO at the touch until it fills; true once Arcus holds a
/// position. The dead man's switch is armed while it runs, and [`makers`]
/// cancels whatever is left open however this ends.
async fn arcus_maker_fill(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, spec: Spec) -> Result<bool> {
    let state = maker_state(http, m).await?;
    let (_, _, bid_size, ask_size) = touch(&state, "arcus").context("no Arcus touch")?;
    let sell = ask_size <= bid_size;
    println!("1. Arcus maker fill: ALO {} {TRADE_QTY} at the touch (queues: bid {bid_size:.1}, ask {ask_size:.1})",
        if sell { "sell" } else { "buy" });
    let until = tokio::time::Instant::now() + MAKER_WAIT;
    let mut resting: Option<(String, f64, tokio::time::Instant)> = None;
    let mut dms_at: Option<tokio::time::Instant> = None;
    let (mut placed, mut misses, mut filled) = (0, 0, false);
    while tokio::time::Instant::now() < until {
        if dms_at.is_none_or(|t| t.elapsed() >= Duration::from_secs(20)) {
            let reply = arcus.schedule_cancel(m.arcus_id, Some(super::now_ms() * 1000 + 90_000_000)).await?;
            ensure!(reply.ok(), "Arcus dead man's switch: {}", reply.error_text());
            dms_at = Some(tokio::time::Instant::now());
        }
        let state = maker_state(http, m).await?;
        if maker_position(&state).is_some_and(|(a, _)| a != 0.0) {
            filled = true;
            break;
        }
        let Some((bid, ask, _, _)) = touch(&state, "arcus") else {
            tokio::time::sleep(Duration::from_millis(400)).await;
            continue;
        };
        match &resting {
            None => {
                let price = maker_price(bid, ask, spec.tick, sell);
                let client_id = format!("check-make-{}", super::now_ms());
                let order = arcus_api::Order { client_id: &client_id, market_id: m.arcus_id, sell, price, qty: TRADE_QTY,
                    tick: spec.tick, step: spec.step, tif: arcus_api::Tif::Alo, reduce_only: false };
                let reply = arcus.place(&order).await?;
                placed += 1;
                match (reply.ok(), reply.body["status"].as_str(), reply.body["orderId"].as_str()) {
                    (true, Some("OPEN"), Some(id)) => {
                        misses = 0;
                        println!("   resting @ {price:.2} (bid {bid:.2} ask {ask:.2})");
                        resting = Some((id.to_owned(), price, tokio::time::Instant::now()));
                    }
                    _ => {
                        misses += 1;
                        println!("   not resting @ {price:.2}: {} {}", reply.status, reply.body["status"]);
                        ensure!(misses < 5, "Arcus refused five placements in a row: {}", reply.error_text());
                    }
                }
            }
            Some((id, price, at)) if outbid(bid, ask, *price, spec.tick, sell) && at.elapsed() >= Duration::from_secs(5) => {
                let reply = arcus.cancel(id, m.arcus_id).await?;
                if reply.body["status"] != "CANCELED" {
                    // Gone already: filled, or about to show as filled.
                    println!("   cancel @ {price:.2} -> {} {}", reply.status, reply.body);
                }
                resting = None;
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    if let Some((id, _, _)) = &resting {
        arcus.cancel(id, m.arcus_id).await?;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let state = maker_state(http, m).await?;
    filled |= maker_position(&state).is_some_and(|(a, _)| a != 0.0);
    println!("   {} after {placed} placements; maker sees {}", if filled { "FILLED" } else { "no fill" }, state["position"]);
    if let Some(f) = state["fills"].as_array().and_then(|a| a.first()).filter(|_| filled) {
        println!("   fill {f}");
    }
    if filled {
        let hedged = wait_for(Duration::from_secs(15), || async {
            Ok(maker_position(&maker_state(http, m).await?).is_some_and(|(a, r)| a != 0.0 && (a + r).abs() < 1e-9))
        })
        .await?;
        println!("   hedged on rh {hedged}");
        ensure!(hedged, "the maker did not hedge the Arcus maker fill within 15s");
    }
    Ok(filled)
}

/// Cancel every open Arcus order of ours on the market, then disarm the
/// dead man's switch.
async fn arcus_clear(arcus: &arcus_api::Client, m: &MarketDef) -> Result<()> {
    for _ in 0..3 {
        let open = arcus.open_orders(m.arcus_id).await?;
        let ids: Vec<String> = items(&open.body, "orders").iter().filter_map(|o| o["orderId"].as_str().map(str::to_owned)).collect();
        if ids.is_empty() {
            arcus.schedule_cancel(m.arcus_id, None).await?;
            return Ok(());
        }
        for id in ids {
            let reply = arcus.cancel(&id, m.arcus_id).await?;
            println!("   cancel leftover {id} -> {}", reply.body["status"]);
        }
        tokio::time::sleep(Duration::from_millis(800)).await;
    }
    bail!("an Arcus order of ours is STILL OPEN; the dead man's switch fires within 90s")
}

/// Rest an rh post-only at the touch until it trades; the hedger then trades
/// it straight back. Returns our first new rh trade. [`rh_clear`] cancels
/// whatever is left however this ends.
async fn rh_maker_fill(rh: &mut rh::Client, http: &reqwest::Client, m: &MarketDef) -> Result<Option<Value>> {
    let units = rh_units(http, m).await?;
    let tick = 10f64.powi(-(units.price_decimals as i32));
    let state = maker_state(http, m).await?;
    let (_, _, bid_size, ask_size) = touch(&state, "rh").context("no rh touch")?;
    let sell = ask_size <= bid_size;
    let seen: Vec<Value> = state["rh_trades"].as_array().into_iter().flatten().map(|t| t["trade_id"].clone()).collect();
    println!("2. rh maker fill: post-only {} {TRADE_QTY} at the touch (queues: bid {bid_size:.1}, ask {ask_size:.1})",
        if sell { "sell" } else { "buy" });
    let account = rh.account_index;
    let until = tokio::time::Instant::now() + MAKER_WAIT;
    let mut resting: Option<(f64, tokio::time::Instant)> = None;
    let mut placed = 0;
    while tokio::time::Instant::now() < until {
        let state = maker_state(http, m).await?;
        // We send nothing but this order, so our first new trade is its fill.
        let new: Vec<&Value> = state["rh_trades"].as_array().into_iter().flatten().filter(|t| !seen.contains(&t["trade_id"])).collect();
        if let Some(first) = new.last() {
            let first = (*first).clone();
            println!("   FILLED after {placed} placements: {first}");
            return Ok(Some(first));
        }
        let Some((bid, ask, _, _)) = touch(&state, "rh") else {
            tokio::time::sleep(Duration::from_millis(400)).await;
            continue;
        };
        match resting {
            None => {
                if placed > 0 {
                    // The last placement never showed: make sure it is not resting unseen.
                    rh.cancel_all().await?;
                }
                let price = maker_price(bid, ask, tick, sell);
                let expiry = super::now_ms() as i64 + 28 * 86_400_000;
                let sent = rh.post_only(m.rh_id as i16, units, sell, TRADE_QTY, price, (super::now_ms() % 1_000_000_000) as i64, expiry).await?;
                placed += 1;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                if rh_resting(&rh_book(http, m, 50).await?, account, price) {
                    println!("   resting @ {price:.2} (bid {bid:.2} ask {ask:.2}), tx {}", &sent.tx_hash[..16.min(sent.tx_hash.len())]);
                    resting = Some((price, tokio::time::Instant::now()));
                } else {
                    println!("   not on the book after placing @ {price:.2}");
                }
            }
            Some((price, at)) if outbid(bid, ask, price, tick, sell) && at.elapsed() >= Duration::from_secs(10) => {
                rh.cancel_all().await?;
                resting = None;
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    println!("   no fill after {placed} placements");
    Ok(None)
}

/// After the rh maker leg, however it ended: let the hedger trade any fill
/// back first (the two share the key slot's nonces), cancel everything
/// resting, and check the book and the position.
async fn rh_clear(rh: &mut rh::Client, http: &reqwest::Client, m: &MarketDef) -> Result<()> {
    let account = rh.account_index;
    let flat = || async { Ok(maker_position(&maker_state(http, m).await?).is_some_and(|(a, r)| a == 0.0 && r.abs() < 1e-9)) };
    wait_for(Duration::from_secs(15), flat).await?;
    let mut gone = false;
    for _ in 0..3 {
        rh.cancel_all().await?;
        gone = wait_for(Duration::from_secs(6), || async {
            let book = rh_book(http, m, 250).await?;
            Ok(!["bids", "asks"].iter().any(|side| {
                book[side].as_array().into_iter().flatten().any(|o| o["owner_account_index"].as_i64() == Some(account))
            }))
        })
        .await?;
        if gone {
            break;
        }
    }
    ensure!(gone, "an rh order of ours is STILL RESTING after three cancel-alls");
    ensure!(wait_for(Duration::from_secs(15), flat).await?, "not flat after the rh maker leg: {}", maker_state(http, m).await?["position"]);
    Ok(())
}

async fn rh_units(http: &reqwest::Client, m: &MarketDef) -> Result<rh::Units> {
    let details: Value = http.get(format!("{}/api/v1/orderBookDetails", rh::HOST))
        .query(&[("market_id", m.rh_id.to_string())]).send().await?.json().await?;
    let d = &details["order_book_details"][0];
    ensure!(d["status"] == "active", "rh {} is {}", m.symbol, d["status"]);
    Ok(rh::Units {
        size_decimals: d["size_decimals"].as_u64().context("size_decimals")? as u32,
        price_decimals: d["price_decimals"].as_u64().context("price_decimals")? as u32,
    })
}

/// rh's smallest order for a market: (base, quote in USD).
async fn rh_minimums(http: &reqwest::Client, m: &MarketDef) -> Result<(f64, f64)> {
    let details: Value = http.get(format!("{}/api/v1/orderBookDetails", rh::HOST))
        .query(&[("market_id", m.rh_id.to_string())]).send().await?.json().await?;
    let d = &details["order_book_details"][0];
    Ok((number(&d["min_base_amount"]).context("min_base_amount")?, number(&d["min_quote_amount"]).context("min_quote_amount")?))
}

/// `arcus-unwind SYMBOL`: close an Arcus position that rh hedges, on both
/// Close an Arcus position held against rh, on both venues.
/// A reduce-only Arcus IOC closes Arcus, then rh trades the same amount back
/// with this (the maker's) key, in two legs when that amount is under rh's
/// minimum order.
///
/// Refuses while the maker runs (it shares the rh key and hedges its markets),
/// and unless rh holds at least the Arcus leg the other way.
pub async fn unwind(symbol: &str) -> Result<()> {
    let m = MARKETS.iter().find(|m| m.symbol == symbol).with_context(|| format!("{symbol} is not a maker market"))?;
    let (arcus_cred, rh_cred) = credentials();
    let arcus_cred = arcus_cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let rh_cred = rh_cred.context("no rh-lighter credential in $CREDENTIALS_DIRECTORY")?;
    let http = http()?;
    ensure!(http.get(maker_state_url()).timeout(Duration::from_secs(2)).send().await.is_err(),
        "the maker is running: it shares this rh key and hedges its markets; stop it first");
    let arcus = arcus_api::Client::new(http.clone(), &arcus_cred.seed, &arcus_cred.address, arcus_cred.account_index)?;
    ensure!(arcus.api_key() == arcus_cred.public_key, "arcus credential public key mismatch");
    let mut rh = rh::Client::new(http.clone(), rh_cred.key, rh_cred.account_index, rh_cred.api_key_index);
    ensure!(rh.public_key_hex()? == rh_cred.public_key, "rh credential public key mismatch");
    let start_arcus = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    let start_rh = rh_position(&rh_account(&http, rh_cred.account_index).await?, m.rh_id);
    println!("{symbol}: Arcus {start_arcus:+}, rh {start_rh:+}");
    let units = rh_units(&http, m).await?;
    let (lot, tick) = (10f64.powi(-(units.size_decimals as i32)), 10f64.powi(-(units.price_decimals as i32)));
    hedged_on_rh(start_arcus, start_rh, lot)?;
    let spec = arcus_spec(&http, m).await?;
    let closed = arcus_close(&arcus, &http, m, spec).await;
    let end_arcus = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    let traded = start_arcus - end_arcus;
    println!("Arcus now {end_arcus:+}: rh trades {traded:+}");
    let (min_base, min_quote) = rh_minimums(&http, m).await?;
    let mut expect = start_rh;
    let book = rh_book(&http, m, 1).await?;
    let mid = (rh_touch(&book, "bids")? + rh_touch(&book, "asks")?) / 2.0;
    for leg in rh_close_legs(traded, mid, min_base, min_quote, lot) {
        let book = rh_book(&http, m, 1).await?;
        let buy = leg > 0.0;
        let touch = rh_touch(&book, if buy { "asks" } else { "bids" })?;
        let price = through(touch, 15.0, tick, buy);
        let sent = rh.ioc(m.rh_id as i16, units, !buy, leg.abs(), price, (super::now_ms() % 1_000_000_000) as i64).await?;
        expect = round_to(expect + leg, lot);
        println!("rh IOC {} {} limit {price:.2} (touch {touch:.2}), tx {}", if buy { "buy" } else { "sell" }, leg.abs(),
            &sent.tx_hash[..16.min(sent.tx_hash.len())]);
        let reached = wait_for(Duration::from_secs(10), || async {
            Ok((rh_position(&rh_account(&http, rh_cred.account_index).await?, m.rh_id) - expect).abs() < lot / 2.0)
        })
        .await?;
        ensure!(reached, "rh did not reach {expect:+} {symbol} within 10 s: check rh by hand");
    }
    let end_rh = rh_position(&rh_account(&http, rh_cred.account_index).await?, m.rh_id);
    println!("end: Arcus {end_arcus:+}, rh {end_rh:+} (was {start_arcus:+} / {start_rh:+})");
    closed?;
    ensure!((end_rh - (start_rh + traded)).abs() < lot / 2.0, "rh ended at {end_rh:+}, not {:+}", start_rh + traded);
    Ok(())
}

/// An Arcus position that rh hedges: rh holds as much the other way, to
/// within one rh `lot` (Arcus sizes finer: QQQ 11-19 was -0.0082097 against
/// rh's +0.0082).
fn hedged_on_rh(arcus: f64, rh: f64, lot: f64) -> Result<()> {
    ensure!(arcus != 0.0, "Arcus holds nothing: nothing to unwind");
    ensure!(arcus * rh < 0.0 && rh.abs() >= arcus.abs() - lot,
        "rh {rh:+} does not hedge Arcus {arcus:+}: closing Arcus against it would leave rh naked");
    Ok(())
}

/// The rh trades that move rh by `traded` shares: one order when it clears
/// rh's minimum (base, and quote with 2% to spare at `px`), else past the
/// target by the smallest order that clears it and back.
fn rh_close_legs(traded: f64, px: f64, min_base: f64, min_quote: f64, lot: f64) -> Vec<f64> {
    let q = round_to(traded, lot);
    if q == 0.0 {
        return Vec::new();
    }
    if q.abs() >= min_base - lot / 2.0 && q.abs() * px >= min_quote * 1.02 {
        return vec![q];
    }
    let k = round_to(((min_base.max(min_quote * 1.05 / px)) / lot).ceil() * lot, lot);
    vec![round_to(q + q.signum() * k, lot), -q.signum() * k]
}

fn round_to(x: f64, lot: f64) -> f64 {
    ((x / lot).round() * lot * 1e8).round() / 1e8
}

/// The first price on one side of an rh `orderBookOrders` answer: its touch.
fn rh_touch(book: &Value, side: &str) -> Result<f64> {
    book[side].as_array().and_then(|a| a.first()).and_then(|o| number(&o["price"])).with_context(|| format!("rh shows no {side}"))
}

/// `trade-close`: close a position `trade-check` left on Arcus with a
/// reduce-only IOC and let the running maker's hedger flatten rh.
pub async fn close() -> Result<()> {
    let (arcus_cred, rh_cred) = credentials();
    let arcus_cred = arcus_cred.context("no arcus credential in $CREDENTIALS_DIRECTORY")?;
    let rh_account_index = rh_cred.context("no rh-lighter credential in $CREDENTIALS_DIRECTORY")?.account_index;
    let http = http()?;
    let m = &MARKETS[0];
    let arcus = arcus_api::Client::new(http.clone(), &arcus_cred.seed, &arcus_cred.address, arcus_cred.account_index)?;
    ensure!(arcus.api_key() == arcus_cred.public_key, "arcus credential public key mismatch");
    let state = maker_state(&http, m).await?;
    hedges_market(&state, m)?;
    ensure!(state["armed"] == false && state["hedger"] == true && state["flattening"] == false,
        "the maker must be running disarmed with its hedger on");
    println!("before: maker sees {}", state["position"]);
    let spec = arcus_spec(&http, m).await?;
    let closed = round_trip_close(&arcus, &http, m, spec).await;
    let flat = report(&arcus, &http, m, rh_account_index).await;
    closed?;
    flat?;
    println!("closed and flat");
    Ok(())
}

/// Both venues' own reads of the position, the maker's view and its P&L.
async fn report(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, rh_account_index: i64) -> Result<()> {
    let state = maker_state(http, m).await?;
    let end_arcus = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    let end_rh = rh_position(&rh_account(http, rh_account_index).await?, m.rh_id);
    println!("end: Arcus {end_arcus}, rh {end_rh}; maker sees {}", state["position"]);
    for f in state["fills"].as_array().into_iter().flatten().take(2) {
        println!("  fill {f}");
    }
    println!("  pnl {}", state["pnl"]);
    ensure!(end_arcus == 0.0 && end_rh.abs() < 1e-9, "not flat at the end: Arcus {end_arcus}, rh {end_rh}");
    Ok(())
}

#[derive(Clone, Copy)]
struct Spec {
    tick: f64,
    step: f64,
}

async fn arcus_spec(http: &reqwest::Client, m: &MarketDef) -> Result<Spec> {
    let markets: Value = http.get(format!("{}/v1/markets", arcus_api::HOST)).send().await?.json().await?;
    let market = markets["markets"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["marketId"].as_u64() == Some(m.arcus_id.into())))
        .with_context(|| format!("Arcus lists no {}", m.symbol))?;
    ensure!(market["status"] == "ONLINE", "Arcus {} is {}", m.symbol, market["status"]);
    Ok(Spec { tick: number(&market["tickSize"]).context("tickSize")?, step: number(&market["stepSize"]).context("stepSize")? })
}

async fn arcus_touch(http: &reqwest::Client, m: &MarketDef) -> Result<(f64, f64)> {
    let bbo: Value = http.get(format!("{}/v1/bbo/{}", arcus_api::HOST, m.arcus_name)).send().await?.json().await?;
    Ok((number(&bbo["bestBid"]["price"]).context("no Arcus bid")?, number(&bbo["bestAsk"]["price"]).context("no Arcus ask")?))
}

async fn arcus_maker(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, spec: Spec) -> Result<()> {
    let (bid, _) = arcus_touch(http, m).await?;
    let price = under(bid, 0.01, spec.tick);
    let client_id = format!("check-alo-{}", super::now_ms());
    let order = arcus_api::Order { client_id: &client_id, market_id: m.arcus_id, sell: false, price, qty: TRADE_QTY,
        tick: spec.tick, step: spec.step, tif: arcus_api::Tif::Alo, reduce_only: false };
    let reply = arcus.place(&order).await?;
    println!("1. Arcus maker: ALO buy {TRADE_QTY} @ {price:.2} (bid {bid:.2}) -> {} {}", reply.status, reply.body);
    ensure!(reply.ok(), "Arcus ALO failed: {}", reply.error_text());
    let order_id = reply.body["orderId"].as_str().context("no orderId")?.to_owned();
    let resting = wait_for(Duration::from_secs(4), || async {
        Ok(arcus.open_orders(m.arcus_id).await?.body["orders"].as_array().is_some_and(|a| a.iter().any(|o| o["orderId"] == order_id.as_str())))
    })
    .await?;
    let reply = arcus.cancel(&order_id, m.arcus_id).await?;
    println!("   resting {resting}; cancel -> {} {}", reply.status, reply.body);
    let gone = wait_for(Duration::from_secs(4), || async {
        Ok(!arcus.open_orders(m.arcus_id).await?.body["orders"].as_array().is_some_and(|a| a.iter().any(|o| o["orderId"] == order_id.as_str())))
    })
    .await?;
    println!("   gone after cancel {gone}");
    ensure!(resting && gone, "Arcus maker order did not rest and cancel as expected");
    Ok(())
}

async fn rh_maker(rh: &mut rh::Client, http: &reqwest::Client, m: &MarketDef) -> Result<()> {
    let units = rh_units(http, m).await?;
    let tick = 10f64.powi(-(units.price_decimals as i32));
    let bid = number(&rh_book(http, m, 1).await?["bids"][0]["price"]).context("no rh bid")?;
    let price = under(bid, 0.01, tick);
    // Lighter's own default for a resting order; the cancel below is what ends it.
    let expiry = super::now_ms() as i64 + 28 * 86_400_000;
    let sent = rh.post_only(m.rh_id as i16, units, false, TRADE_QTY, price, (super::now_ms() % 1_000_000_000) as i64, expiry).await?;
    println!("2. rh maker: post-only buy {TRADE_QTY} @ {price:.2} (bid {bid:.2}) accepted, tx {}", sent.tx_hash);
    let account = rh.account_index;
    let resting = wait_for(Duration::from_secs(6), || async { Ok(rh_resting(&rh_book(http, m, 250).await?, account, price)) }).await?;
    println!("   resting on the public book {resting}");
    let mut gone = false;
    for attempt in 1..=3 {
        let sent = rh.cancel_all().await?;
        println!("   cancel-all #{attempt} accepted, tx {}", sent.tx_hash);
        gone = wait_for(Duration::from_secs(6), || async { Ok(!rh_resting(&rh_book(http, m, 250).await?, account, price)) }).await?;
        if gone {
            break;
        }
    }
    println!("   gone after cancel {gone}");
    ensure!(gone, "rh post-only buy {TRADE_QTY} @ {price:.2} is STILL RESTING after three cancel-alls");
    ensure!(resting, "rh post-only order never showed on the book");
    Ok(())
}

/// Arcus taker buy; the maker's hedger should sell rh.
async fn round_trip_open(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, spec: Spec) -> Result<()> {
    let (_, ask) = arcus_touch(http, m).await?;
    let price = through(ask, 20.0, spec.tick, true);
    let client_id = format!("check-ioc-{}", super::now_ms());
    let order = arcus_api::Order { client_id: &client_id, market_id: m.arcus_id, sell: false, price, qty: TRADE_QTY,
        tick: spec.tick, step: spec.step, tif: arcus_api::Tif::Ioc, reduce_only: false };
    let reply = arcus.place(&order).await?;
    println!("3. Arcus taker: IOC buy {TRADE_QTY} limit {price:.2} (ask {ask:.2}) -> {} {}", reply.status, reply.body);
    ensure!(reply.ok(), "Arcus IOC buy failed: {}", reply.error_text());
    let filled = wait_for(Duration::from_secs(5), || async {
        Ok(maker_position(&maker_state(http, m).await?).is_some_and(|(a, _)| (a - TRADE_QTY).abs() < 1e-9))
    })
    .await?;
    ensure!(filled, "the maker never saw the Arcus buy fill");
    let hedged = wait_for(Duration::from_secs(15), || async {
        Ok(maker_position(&maker_state(http, m).await?).is_some_and(|(_, r)| (r + TRADE_QTY).abs() < 1e-9))
    })
    .await?;
    let state = maker_state(http, m).await?;
    println!("   filled; hedged on rh {hedged}; maker sees {}", state["position"]);
    ensure!(hedged, "the maker did not hedge the Arcus buy on rh within 15s");
    Ok(())
}

/// Close whatever Arcus holds with a reduce-only IOC; the hedger should flatten rh.
async fn round_trip_close(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, spec: Spec) -> Result<()> {
    arcus_close(arcus, http, m, spec).await?;
    let flat = wait_for(Duration::from_secs(15), || async {
        Ok(maker_position(&maker_state(http, m).await?).is_some_and(|(a, r)| a == 0.0 && r.abs() < 1e-9))
    })
    .await?;
    let state = maker_state(http, m).await?;
    println!("   Arcus flat; rh hedged back {flat}; maker sees {}", state["position"]);
    ensure!(flat, "the maker did not flatten rh within 15s of the Arcus close");
    Ok(())
}

/// Close whatever Arcus holds on `m` with reduce-only IOCs, up to three.
async fn arcus_close(arcus: &arcus_api::Client, http: &reqwest::Client, m: &MarketDef, spec: Spec) -> Result<()> {
    let mut pos = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    for attempt in 1..=3 {
        if pos == 0.0 {
            break;
        }
        let (bid, ask) = arcus_touch(http, m).await?;
        let sell = pos > 0.0;
        let price = if sell { through(bid, 20.0, spec.tick, false) } else { through(ask, 20.0, spec.tick, true) };
        let client_id = format!("check-close-{}", super::now_ms());
        let order = arcus_api::Order { client_id: &client_id, market_id: m.arcus_id, sell, price, qty: pos.abs(),
            tick: spec.tick, step: spec.step, tif: arcus_api::Tif::Ioc, reduce_only: true };
        let reply = arcus.place(&order).await?;
        println!("   Arcus taker close #{attempt}: IOC {} {} limit {price:.2} -> {} {}",
            if sell { "sell" } else { "buy" }, pos.abs(), reply.status, reply.body);
        wait_for(Duration::from_secs(5), || async { Ok(arcus_position(&arcus.positions().await?.body, m.arcus_id) == 0.0) }).await?;
        pos = arcus_position(&arcus.positions().await?.body, m.arcus_id);
    }
    ensure!(pos == 0.0, "ARCUS STILL HOLDS {pos} {} after three closes", m.symbol);
    Ok(())
}

/// The maker's state with market `m`'s own fields (position, fills, P&L,
/// armed...) lifted beside the shared ones, as these checks read them.
async fn maker_state(http: &reqwest::Client, m: &MarketDef) -> Result<Value> {
    let response = http.get(maker_state_url()).timeout(Duration::from_secs(3)).send().await.context("the maker is not answering")?;
    Ok(market_view(response.json().await?, m))
}

fn market_view(mut state: Value, m: &MarketDef) -> Value {
    let lane = state["markets"].as_array().and_then(|all| all.iter().find(|x| x["symbol"] == m.symbol)).cloned();
    if let (Some(Value::Object(lane)), Value::Object(top)) = (lane, &mut state) {
        for (k, v) in lane {
            top.entry(k).or_insert(v);
        }
    }
    state
}

/// The checks trade with the maker's own rh key, so no market may be
/// trading beside them: every hedge would race theirs for the nonce.
fn hedges_market(state: &Value, m: &MarketDef) -> Result<()> {
    ensure!(state["markets"].as_array().is_some_and(|all| all.iter().any(|x| x["symbol"] == m.symbol)),
        "the maker does not list {}", m.symbol);
    let armed = state["armed_markets"].as_array().context("the maker's state has no armed_markets")?;
    ensure!(armed.is_empty(), "the maker is trading {}; stop every market before these checks", Value::Array(armed.clone()));
    Ok(())
}

fn maker_position(state: &Value) -> Option<(f64, f64)> {
    Some((state["position"]["arcus"].as_f64()?, state["position"]["rh"].as_f64()?))
}

async fn rh_account(http: &reqwest::Client, account: i64) -> Result<Value> {
    Ok(http.get(format!("{}/api/v1/account", rh::HOST))
        .query(&[("by", "index".to_owned()), ("value", account.to_string())])
        .timeout(Duration::from_secs(5)).send().await?.json().await?)
}

async fn rh_book(http: &reqwest::Client, m: &MarketDef, limit: u32) -> Result<Value> {
    Ok(http.get(format!("{}/api/v1/orderBookOrders", rh::HOST))
        .query(&[("market_id", m.rh_id.to_string()), ("limit", limit.to_string())])
        .timeout(Duration::from_secs(5)).send().await?.json().await?)
}

/// Poll every 500 ms until `check` holds or `limit` passes.
async fn wait_for<F, Fut>(limit: Duration, mut check: F) -> Result<bool>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let until = tokio::time::Instant::now() + limit;
    loop {
        if check().await? {
            return Ok(true);
        }
        if tokio::time::Instant::now() >= until {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn rh_position(account: &Value, market: u16) -> f64 {
    account["accounts"][0]["positions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["market_id"].as_u64() == Some(market.into()))
        .and_then(|p| Some(number(&p["position"])? * p["sign"].as_f64().unwrap_or(1.0)))
        .unwrap_or(0.0)
}

fn rh_resting(book: &Value, account: i64, price: f64) -> bool {
    ["bids", "asks"].iter().flat_map(|side| book[side].as_array().into_iter().flatten()).any(|o| {
        o["owner_account_index"].as_i64() == Some(account) && number(&o["price"]).is_some_and(|p| (p - price).abs() < 1e-6)
    })
}

/// GET /v1/positions keys its rows by market id; `items` reads either shape.
fn arcus_position(body: &Value, market: u16) -> f64 {
    items(body, "positions")
        .iter()
        .find(|p| p["marketId"].as_u64() == Some(market.into()))
        .map(signed_arcus_size)
        .unwrap_or(0.0)
}

/// Where a post-only order rests: one tick inside a spread of two ticks or
/// more, else joining the touch.
fn maker_price(bid: f64, ask: f64, tick: f64, sell: bool) -> f64 {
    let wide = ask - bid > 1.5 * tick;
    let px = match (sell, wide) {
        (true, true) => ask - tick,
        (true, false) => ask,
        (false, true) => bid + tick,
        (false, false) => bid,
    };
    (px / tick).round() * tick
}

/// Someone now rests ahead of our order at `px`.
fn outbid(bid: f64, ask: f64, px: f64, tick: f64, sell: bool) -> bool {
    if sell { ask < px - tick / 2.0 } else { bid > px + tick / 2.0 }
}

/// `frac` under `px`, floored to the tick.
fn under(px: f64, frac: f64, tick: f64) -> f64 {
    ((px * (1.0 - frac) / tick).floor() * tick * 1e8).round() / 1e8
}

/// `bps` through `px`, up for a buy and down for a sell, rounded away from the touch.
fn through(px: f64, bps: f64, tick: f64, up: bool) -> f64 {
    let raw = if up { px * (1.0 + bps / 1e4) / tick } else { px * (1.0 - bps / 1e4) / tick };
    ((if up { raw.ceil() } else { raw.floor() }) * tick * 1e8).round() / 1e8
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_rh_trade_over_the_minimum_is_one_order() {
        assert_eq!(rh_close_legs(0.155, 152.0, 0.04, 10.0, 0.0001), vec![0.155], "NVDA: $23.6");
    }

    /// QQQ's 0.0082 ($5.4) is under rh's 0.01 and $10: sell 0.0242, buy 0.016 back.
    #[test]
    fn an_rh_trade_under_the_minimum_goes_past_and_back() {
        let legs = rh_close_legs(-0.0082, 660.0, 0.01, 10.0, 0.0001);
        assert_eq!(legs, vec![-0.0242, 0.016]);
        assert!((legs.iter().sum::<f64>() + 0.0082).abs() < 1e-9);
        assert!(legs.iter().all(|q| q.abs() >= 0.01 && q.abs() * 660.0 >= 10.0), "{legs:?}");
        assert!(rh_close_legs(0.0, 660.0, 0.01, 10.0, 0.0001).is_empty());
    }

    #[test]
    fn unwinds_only_an_arcus_leg_rh_hedges() {
        assert!(hedged_on_rh(0.155, -0.63, 0.0001).is_ok(), "NVDA 11-19");
        assert!(hedged_on_rh(-0.0082097, 0.0082, 0.0001).is_ok(), "QQQ 11-19: Arcus sizes finer than rh's lot");
        assert!(hedged_on_rh(0.155, 0.63, 0.0001).is_err(), "same side");
        assert!(hedged_on_rh(0.155, -0.1, 0.0001).is_err(), "rh short of the Arcus leg");
        assert!(hedged_on_rh(-0.0084, 0.0082, 0.0001).is_err(), "rh short by more than a lot");
        assert!(hedged_on_rh(0.0, -0.1, 0.0001).is_err(), "nothing on Arcus");
    }

    #[test]
    fn the_checks_need_every_market_stopped() {
        let state = |armed: Value| json!({"armed_markets": armed, "markets": [{"symbol": "NVDA"}, {"symbol": "SPY"}]});
        assert!(hedges_market(&state(json!([])), &MARKETS[0]).is_ok());
        let err = hedges_market(&state(json!(["SPY"])), &MARKETS[0]).unwrap_err().to_string();
        assert!(err.contains("SPY") && err.contains("stop every market"), "{err}");
        assert!(hedges_market(&json!({}), &MARKETS[0]).is_err());
    }

    #[test]
    fn reads_the_checked_markets_own_fields_beside_the_shared_ones() {
        let state = json!({"hedger": true, "markets": [{"symbol": "NVDA", "armed": false, "position": {"arcus": 0.0, "rh": 0.0}},
            {"symbol": "SPY", "armed": true, "position": {"arcus": 1.0, "rh": -1.0}}]});
        let v = market_view(state, &MARKETS[0]);
        assert_eq!((v["hedger"].clone(), v["armed"].clone()), (json!(true), json!(false)));
        assert_eq!(maker_position(&v), Some((0.0, 0.0)));
    }

    #[test]
    fn reads_a_signed_rh_position_for_one_market() {
        let account = json!({"accounts": [{"index": 1000, "positions": [
            {"market_id": 26, "sign": 1, "position": "0.5000"},
            {"market_id": 15, "sign": -1, "position": "0.0750"}]}]});
        assert!((rh_position(&account, 15) + 0.075).abs() < 1e-12);
        assert_eq!(rh_position(&account, 25), 0.0);
        assert_eq!(rh_position(&json!({"accounts": [{"index": 1000}]}), 15), 0.0);
    }

    #[test]
    fn finds_our_resting_rh_order_by_owner_and_price() {
        let book = json!({"bids": [
            {"owner_account_index": 8556, "price": "159.62", "remaining_base_amount": "1.0"},
            {"owner_account_index": 1000, "price": "159.61", "remaining_base_amount": "0.0700"}], "asks": []});
        assert!(rh_resting(&book, 1000, 159.61));
        assert!(!rh_resting(&book, 1000, 159.62));
        assert!(!rh_resting(&book, 39, 159.61));
    }

    #[test]
    fn reads_a_short_arcus_position_as_negative() {
        let body = json!({"positions": [{"marketId": 23, "side": "LONG", "size": "1"},
            {"marketId": 28, "side": "SHORT", "size": "0.075"}]});
        assert!((arcus_position(&body, 28) + 0.075).abs() < 1e-12);
        assert_eq!(arcus_position(&body, 24), 0.0);
        // What GET /v1/positions actually returns: rows keyed by market id.
        let rest = json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075",
            "averageEntryPrice": "160.62"}}, "total": 1});
        assert!((arcus_position(&rest, 28) - 0.075).abs() < 1e-12);
        assert_eq!(arcus_position(&json!({"positions": {}, "total": 0}), 28), 0.0);
    }

    #[test]
    fn a_maker_order_steps_inside_a_wide_spread_and_joins_a_one_tick_one() {
        assert!((maker_price(161.24, 161.28, 0.01, false) - 161.25).abs() < 1e-9);
        assert!((maker_price(161.24, 161.28, 0.01, true) - 161.27).abs() < 1e-9);
        assert!((maker_price(160.10, 160.11, 0.01, true) - 160.11).abs() < 1e-9);
        assert!((maker_price(160.10, 160.11, 0.01, false) - 160.10).abs() < 1e-9);
    }

    #[test]
    fn a_resting_order_is_outbid_only_when_someone_steps_ahead() {
        // Our bid at 161.25 is the touch: not outbid.
        assert!(!outbid(161.25, 161.28, 161.25, 0.01, false));
        assert!(outbid(161.26, 161.28, 161.25, 0.01, false));
        assert!(!outbid(161.24, 161.27, 161.27, 0.01, true));
        assert!(outbid(161.24, 161.26, 161.27, 0.01, true));
    }

    #[test]
    fn prices_rest_under_the_bid_and_take_through_the_touch() {
        assert!((under(161.24, 0.01, 0.01) - 159.62).abs() < 1e-9);
        assert!((through(161.06, 20.0, 0.01, true) - 161.39).abs() < 1e-9);
        assert!((through(161.05, 20.0, 0.01, false) - 160.72).abs() < 1e-9);
    }
}
