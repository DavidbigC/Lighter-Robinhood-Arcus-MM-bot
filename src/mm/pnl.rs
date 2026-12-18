//! Spread attribution from the execution ledger, kept off the trading loop.

use anyhow::Result;
use chrono::DateTime;
use rusqlite::{Connection, OpenFlags, Row, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::Path,
};

const DAY_MS: u64 = 86_400_000;
const HISTORY_DAYS: u64 = 14;
const MAX_TRADES: usize = 200;
const QTY_EPS: f64 = 1e-9;
const LEGACY_HEDGE_MS: u64 = 3_000;
const MATCH_LOOKBACK_MS: u64 = 60_000;

struct Fill {
    id: String,
    ts: u64,
    client_id: Option<String>,
    signed: f64,
    price: f64,
    fee: Option<f64>,
    role: Option<String>,
    lead_bps: Option<f64>,
    matched: f64,
    hedge_notional: f64,
    rh_fee: f64,
    estimated: bool,
}

impl Fill {
    fn gross(&self) -> f64 {
        -self.signed.signum() * (self.price * self.matched - self.hedge_notional)
    }

    fn fees(&self) -> Option<f64> {
        self.fee
            .map(|fee| fee * (self.matched / self.signed.abs()) + self.rh_fee)
    }
}

struct Send {
    ts: u64,
    signed: f64,
    price: f64,
    left: f64,
    tracked: bool,
    hash: Option<String>,
}

struct Execution {
    signed: f64,
    price: f64,
    fee: f64,
    estimated: bool,
}

#[derive(Default)]
struct Day {
    fills: usize,
    estimated: usize,
    arcus_notional: f64,
    matched_arcus_notional: f64,
    hedge_notional: f64,
    gross: f64,
    fees: f64,
    missing_fees: bool,
}

fn bps(cash: f64, notional: f64) -> Option<f64> {
    (notional > 0.0).then(|| cash / notional * 1e4)
}

fn query<T>(
    conn: &Connection,
    sql: &str,
    symbol: &str,
    since: u64,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    conn.prepare(sql)?
        .query_map(params![symbol, since], map)?
        .collect()
}

fn executions(
    conn: &Connection,
    symbol: &str,
    since: u64,
) -> rusqlite::Result<BTreeMap<u64, Vec<Execution>>> {
    let mut sends = query(
        conn,
        "SELECT ts_ms, signed_qty, price, COALESCE(json_extract(extra, '$.pnl_tracked'), 0)
         FROM hedges WHERE symbol = ?1 AND ts_ms >= ?2 AND signed_qty != 0 AND price > 0
         ORDER BY ts_ms, id",
        symbol,
        since,
        |r| {
            let signed = r.get::<_, f64>(1)?;
            Ok(Send {
                ts: r.get(0)?,
                signed,
                price: r.get(2)?,
                left: signed.abs(),
                tracked: r.get(3)?,
                hash: None,
            })
        },
    )?;
    let acks: HashMap<String, u64> = query(
        conn,
        "SELECT json_extract(extra, '$.tx_hash'), json_extract(extra, '$.sent_ms')
         FROM other_events WHERE kind = 'hedge_ack' AND symbol = ?1 AND ts_ms >= ?2",
        symbol,
        since,
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?
    .into_iter()
    .collect();
    let trades = query(conn,
        "SELECT ts_ms, trade_id, tx_hash, signed_qty, price, COALESCE(json_extract(extra, '$.fee_usd'), 0)
         FROM rh_trades WHERE symbol = ?1 AND ts_ms >= ?2 AND trade_id IS NOT NULL
         AND tx_hash <> '' AND signed_qty != 0 AND price > 0 AND maker IS NOT 1
         ORDER BY ts_ms, id",
        symbol, since, |r| Ok((r.get::<_, u64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
            r.get::<_, f64>(3)?, r.get::<_, f64>(4)?, r.get::<_, f64>(5)?)))?;
    // An IOC that sweeps several rh levels comes back as one trade per level,
    // all in the same ms: our tx hash on one, 0000000…-hashes on the rest. Each
    // of those takes the acknowledged hash of a same-ms, same-side leg.
    let synthetic = |hash: &str| hash.len() > 16 && hash.starts_with("0000000");
    let swept: HashMap<(u64, bool), String> = trades.iter()
        .filter(|(_, _, hash, ..)| !synthetic(hash) && acks.contains_key(hash))
        .map(|(ts, _, hash, signed, ..)| ((*ts, *signed > 0.0), hash.clone()))
        .collect();
    let trades = trades.into_iter().map(|(ts, id, hash, signed, price, fee)| {
        let hash = if synthetic(&hash) { swept.get(&(ts, signed > 0.0)).cloned().unwrap_or(hash) } else { hash };
        (ts, id, hash, signed, price, fee)
    });

    let mut seen = HashSet::new();
    let mut executions: BTreeMap<u64, Vec<Execution>> = BTreeMap::new();
    for (ts, id, hash, signed, price, fee) in trades {
        if !seen.insert(id) {
            continue;
        }
        let ack = acks.get(&hash).copied();
        let from = ack.unwrap_or_else(|| ts.saturating_sub(LEGACY_HEDGE_MS));
        let to = ack.unwrap_or(ts);
        let first = sends.partition_point(|s| s.ts < from);
        let end = sends.partition_point(|s| s.ts <= to);
        let mut candidates = sends[first..end].iter_mut().filter(|s| {
            s.tracked == ack.is_some()
                && s.signed.signum() == signed.signum()
                && s.left + QTY_EPS >= signed.abs()
                && s.hash.as_deref().is_none_or(|h| h == hash)
                && if signed > 0.0 {
                    price <= s.price + QTY_EPS
                } else {
                    price >= s.price - QTY_EPS
                }
        });
        // Legacy sends lack an acknowledgement hash. Only infer a match if
        // there is a single compatible send on this lane inside its IOC window.
        let Some(send) = candidates.next() else {
            continue;
        };
        if candidates.next().is_some() {
            continue;
        }
        send.left -= signed.abs();
        send.hash = Some(hash);
        executions.entry(send.ts).or_default().push(Execution {
            signed,
            price,
            fee,
            estimated: ack.is_none(),
        });
    }
    Ok(executions)
}

/// FIFO among the remaining Arcus fills, up to the reason for the hedge at
/// send time. Opposite Arcus fills net off before a later hedge is sent. Any
/// part of that delta with no observed hedge receives no spread attribution.
fn attribute(fills: &mut [Fill], executions: BTreeMap<u64, Vec<Execution>>) {
    let mut pending: VecDeque<(usize, f64)> = VecDeque::new();
    let mut next = 0;
    for (sent, parts) in executions {
        let earliest = sent.saturating_sub(MATCH_LOOKBACK_MS);
        pending.retain(|(i, _)| fills[*i].ts >= earliest);
        while next < fills.len() && fills[next].ts <= sent {
            let i = next;
            next += 1;
            if fills[i].ts < earliest {
                continue;
            }
            let mut left = fills[i].signed.abs();
            while let Some((j, qty)) = pending.front_mut() {
                if fills[*j].signed.signum() == fills[i].signed.signum() || left <= QTY_EPS {
                    break;
                }
                let net = left.min(*qty);
                left -= net;
                *qty -= net;
                if *qty <= QTY_EPS {
                    pending.pop_front();
                }
            }
            if left > QTY_EPS {
                pending.push_back((i, left));
            }
        }
        for part in parts {
            let mut left = part.signed.abs();
            while let Some((i, qty)) = pending.front_mut() {
                let fill = &mut fills[*i];
                if fill.signed.signum() == part.signed.signum() || left <= QTY_EPS {
                    break;
                }
                let matched = left.min(*qty);
                left -= matched;
                *qty -= matched;
                fill.matched += matched;
                fill.hedge_notional += matched * part.price;
                fill.rh_fee += part.fee * matched / part.signed.abs();
                fill.estimated |= part.estimated;
                if *qty <= QTY_EPS {
                    pending.pop_front();
                }
            }
        }
    }
}

fn plan(
    conn: &Connection,
    symbol: &str,
    fill: &Fill,
) -> rusqlite::Result<(Option<String>, Option<f64>, Option<f64>)> {
    use rusqlite::OptionalExtension;
    let Some(id) = &fill.client_id else {
        return Ok((None, None, None));
    };
    let mut order = conn.prepare_cached(
        "SELECT role, tier_pct, ioc, ts_ms, price, json_extract(extra, '$.ewp_pct'),
                json_extract(extra, '$.intended_bps')
         FROM orders WHERE symbol = ?1 AND client_id = ?2 AND ts_ms <= ?3 ORDER BY ts_ms DESC, id DESC LIMIT 1")?;
    let Some((role, tier, ioc, placed, price, ewp, intended)) = order
        .query_row(params![symbol, id, fill.ts], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<f64>>(1)?,
                r.get::<_, Option<bool>>(2)?,
                r.get::<_, u64>(3)?,
                r.get::<_, Option<f64>>(4)?,
                r.get::<_, Option<f64>>(5)?,
                r.get::<_, Option<f64>>(6)?,
            ))
        })
        .optional()?
    else {
        return Ok((None, None, None));
    };
    let legacy_tier = tier.map(|pct| if fill.signed > 0.0 { 100.0 - pct } else { pct });
    if ioc == Some(true) {
        return Ok((role, ewp.or(legacy_tier), intended));
    }
    // A resting order can fill while an amendment is in flight. Its fill
    // price identifies the revision, including a fill at the original limit.
    let mut modify = conn.prepare_cached(
        "SELECT json_extract(extra, '$.ewp_pct'), json_extract(extra, '$.intended_bps')
         FROM modifies WHERE symbol = ?1 AND client_id = ?2 AND ts_ms BETWEEN ?3 AND ?4
         AND ABS(price - ?5) < 0.0000001 ORDER BY ts_ms DESC, id DESC LIMIT 1",
    )?;
    if let Some((p, bps)) = modify
        .query_row(params![symbol, id, placed, fill.ts, fill.price], |r| {
            Ok((r.get::<_, Option<f64>>(0)?, r.get(1)?))
        })
        .optional()?
    {
        Ok((role, p.or(legacy_tier), bps))
    } else if price.is_some_and(|px| (px - fill.price).abs() < 1e-7) {
        Ok((role, ewp.or(legacy_tier), intended))
    } else {
        Ok((role, legacy_tier, None))
    }
}

pub fn report(path: &Path, symbol: &str, now: u64) -> Result<Value> {
    let mut conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let conn = conn.transaction()?;
    let start = (now / DAY_MS).saturating_sub(HISTORY_DAYS - 1) * DAY_MS;
    let buffer = start.saturating_sub(MATCH_LOOKBACK_MS);
    let mut fills = query(
        &conn,
        "SELECT trade_id, COALESCE(NULLIF(created_us / 1000, 0), ts_ms) AS fill_ms,
                client_id, signed_qty, price, fee, role, lead_bps
         FROM arcus_fills WHERE symbol = ?1 AND ts_ms >= ?2 AND trade_id IS NOT NULL
         AND signed_qty != 0 AND price > 0 ORDER BY fill_ms, id",
        symbol,
        buffer,
        |r| {
            Ok(Fill {
                id: r.get(0)?,
                ts: r.get(1)?,
                client_id: r.get(2)?,
                signed: r.get(3)?,
                price: r.get(4)?,
                fee: r.get(5)?,
                role: r.get(6)?,
                lead_bps: r.get(7)?,
                matched: 0.0,
                hedge_notional: 0.0,
                rh_fee: 0.0,
                estimated: false,
            })
        },
    )?;
    let mut seen = HashSet::new();
    fills.retain(|f| f.ts >= buffer && seen.insert(f.id.clone()));
    attribute(&mut fills, executions(&conn, symbol, buffer)?);

    let mut days: BTreeMap<u64, Day> = BTreeMap::new();
    let mut trades = Vec::new();
    for f in fills.iter().rev().filter(|f| f.ts >= start) {
        let day = days.entry(f.ts / DAY_MS).or_default();
        day.fills += 1;
        day.estimated += usize::from(f.estimated);
        day.arcus_notional += f.signed.abs() * f.price;
        day.matched_arcus_notional += f.matched * f.price;
        day.hedge_notional += f.hedge_notional;
        day.gross += f.gross();
        let paired = f.matched > QTY_EPS;
        let fees = f.fees();
        if paired {
            day.fees += fees.unwrap_or_default();
            day.missing_fees |= fees.is_none();
        }
        if trades.len() < MAX_TRADES {
            let (strategy_role, ewp, intended) = plan(&conn, symbol, f)?;
            let net = fees.map(|fee| f.gross() - fee).filter(|_| paired);
            trades.push(json!({
                "trade_id": f.id, "ts": f.ts, "qty": f.signed.abs(), "side": if f.signed > 0.0 { "bid" } else { "ask" },
                "price": f.price, "role": f.role, "arcus_fee": f.fee, "lead_bps": f.lead_bps,
                "strategy_role": strategy_role, "ewp_pct": ewp, "intended_bps": intended,
                "hedged_qty": f.matched, "hedge_price": paired.then(|| f.hedge_notional / f.matched),
                "gross_usd": paired.then(|| f.gross()), "gross_bps": bps(f.gross(), f.hedge_notional),
                "fees_usd": fees.filter(|_| paired), "net_usd": net,
                "net_bps": net.and_then(|v| bps(v, f.hedge_notional)), "estimated_match": f.estimated,
            }));
        }
    }
    let days: Vec<_> = days.into_iter().rev().map(|(day, d)| {
        let paired = d.hedge_notional > 0.0;
        let net = (paired && !d.missing_fees).then(|| d.gross - d.fees);
        json!({
            "day": DateTime::from_timestamp_millis((day * DAY_MS) as i64).map(|ts| ts.date_naive().to_string()),
            "fills": d.fills, "estimated_matches": d.estimated, "arcus_notional": d.arcus_notional,
            "matched_arcus_notional": d.matched_arcus_notional,
            "fees_usd": net.map(|_| d.fees), "gross_usd": paired.then_some(d.gross),
            "gross_bps": bps(d.gross, d.hedge_notional), "net_usd": net,
            "net_bps": net.and_then(|v| bps(v, d.hedge_notional)),
        })
    }).collect();
    Ok(json!({"symbol": symbol, "trades": trades, "days": days}))
}

/// The newest fills over several markets, each its market's own report row
/// with the symbol added, newest first.
pub fn recent(path: &Path, symbols: &[&str], now: u64, limit: usize) -> Result<Value> {
    let mut trades = Vec::new();
    for symbol in symbols {
        let mut market = report(path, symbol, now)?;
        if let Some(rows) = market["trades"].as_array_mut() {
            for mut row in rows.drain(..) {
                row["symbol"] = json!(symbol);
                trades.push(row);
            }
        }
    }
    trades.sort_by_key(|t| std::cmp::Reverse(t["ts"].as_u64().unwrap_or(0)));
    trades.truncate(limit);
    Ok(json!({"trades": trades}))
}

/// A maker fill is Binance-led when rh trailed Binance against it by this
/// much at the fill: a sell while rh lagged a rise, a buy while it lagged a fall.
pub const PICKOFF_LEAD_BPS: f64 = 1.0;

/// Each market's Binance-led maker fills, today (UTC) and over 7 days.
pub fn pickoffs(path: &Path, symbols: &[&str], now: u64) -> Result<Value> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    let empty = || json!({"today": {"fills": 0, "usd": 0.0}, "d7": {"fills": 0, "usd": 0.0}});
    let mut markets: serde_json::Map<String, Value> = symbols.iter().map(|s| (s.to_string(), empty())).collect();
    let mut stmt = conn.prepare(
        "SELECT symbol, ts_ms >= ?1, abs(signed_qty) * price FROM arcus_fills
         WHERE ts_ms >= ?2 AND role = 'MAKER' AND signed_qty != 0 AND price > 0 AND lead_bps IS NOT NULL
         AND (CASE WHEN signed_qty < 0 THEN lead_bps ELSE -lead_bps END) >= ?3",
    )?;
    let today = now / DAY_MS * DAY_MS;
    let mut rows = stmt.query(params![today as i64, now.saturating_sub(7 * DAY_MS) as i64, PICKOFF_LEAD_BPS])?;
    while let Some(r) = rows.next()? {
        let (symbol, is_today, usd): (String, bool, f64) = (r.get(0)?, r.get(1)?, r.get(2)?);
        let Some(market) = markets.get_mut(&symbol) else { continue };
        for window in if is_today { &["today", "d7"][..] } else { &["d7"][..] } {
            let w = &mut market[*window];
            w["fills"] = json!(w["fills"].as_u64().unwrap_or(0) + 1);
            w["usd"] = json!(w["usd"].as_f64().unwrap_or(0.0) + usd);
        }
    }
    Ok(json!({"min_lead_bps": PICKOFF_LEAD_BPS, "markets": markets}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mm::db::{Db, FILE};

    const DAY: u64 = 86_400_000;
    const T: u64 = 20_777 * DAY;

    fn event(db: &Db, ts: u64, mut v: Value) {
        if v["symbol"].is_null() {
            v["symbol"] = json!("SPY");
        }
        db.event(ts, v);
    }

    fn near(v: &Value, expected: f64) {
        assert!(
            (v.as_f64().unwrap() - expected).abs() < 1e-9,
            "{v} != {expected}"
        );
    }

    #[test]
    fn pickoffs_count_maker_fills_led_against_us_by_a_bp_or_more() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let now = T + 3_600_000; // 01:00 UTC
        let fill = |id: &str, qty: f64, price: f64, role: &str, lead: Value| {
            json!({"kind":"arcus_fill","symbol":"NVDA","trade_id":id,"signed_qty":qty,
                "price":price,"fee":0.0,"role":role,"lead_bps":lead})
        };
        for (id, qty, price, role, lead) in [
            ("a", -0.5, 150.0, "MAKER", json!(1.2)),  // sold while rh trailed up: counts
            ("b", -0.5, 150.0, "MAKER", json!(0.9)),  // under 1 bp
            ("c", 0.2, 150.0, "MAKER", json!(-1.5)),  // bought while rh trailed down: counts
            ("d", 0.2, 150.0, "MAKER", json!(2.0)),   // a lead in our favour
            ("e", -0.5, 150.0, "TAKER", json!(3.0)),  // our own take
            ("f", -0.5, 150.0, "MAKER", Value::Null), // no lead known
            ("g", -0.5, 0.0, "MAKER", json!(4.0)),    // no price
        ] {
            event(&db, now - 60_000, fill(id, qty, price, role, lead));
        }
        event(&db, now - 2 * DAY, fill("h", -1.0, 150.0, "MAKER", json!(1.0)));
        event(&db, now - 8 * DAY, fill("i", -1.0, 150.0, "MAKER", json!(5.0)));
        db.flush();
        let v = pickoffs(&dir.path().join(FILE), &["NVDA", "SPY"], now).unwrap();
        assert_eq!(v["min_lead_bps"], 1.0);
        let n = &v["markets"]["NVDA"];
        assert_eq!(n["today"]["fills"], 2, "{v}");
        near(&n["today"]["usd"], 75.0 + 30.0);
        assert_eq!(n["d7"]["fills"], 3, "{v}");
        near(&n["d7"]["usd"], 75.0 + 30.0 + 150.0);
        assert_eq!(v["markets"]["SPY"]["today"]["fills"], 0);
        near(&v["markets"]["SPY"]["d7"]["usd"], 0.0);
    }

    #[test]
    fn reports_order_decisions_and_weighted_net_capture_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        event(
            &db,
            T - 120_000,
            json!({"kind":"order","client_id":"legacy","role":{"kind":"entry","pct":95}}),
        );
        event(
            &db,
            T - 500,
            json!({"kind":"arcus_fill","trade_id":"a","client_id":"legacy",
            "created_us":(T - 500)*1000,"signed_qty":-1.0,"price":101.0,"fee":0.1,"role":"MAKER"}),
        );
        event(
            &db,
            T - 400,
            json!({"kind":"hedge_sent","price":100.5,"signed_qty":1.0}),
        );
        event(
            &db,
            T + 20,
            json!({"kind":"rh_trade","trade_id":"h0","tx_hash":"old",
            "signed_qty":1.0,"price":100.0,"maker":false}),
        );
        event(
            &db,
            T + 100,
            json!({"kind":"order","client_id":"q1","role":{"kind":"exit"},"price":102,
            "ewp_pct":10,"intended_bps":-100.0}),
        );
        event(
            &db,
            T + 200,
            json!({"kind":"modify","client_id":"q1","price":99,
            "ewp_pct":20,"intended_bps":100.0}),
        );
        event(
            &db,
            T + 300,
            json!({"kind":"arcus_fill","trade_id":"b","client_id":"q1",
            "signed_qty":3.0,"price":99.0,"fee":0.3,"role":"MAKER"}),
        );
        event(
            &db,
            T + 350,
            json!({"kind":"hedge_sent","signed_qty":-3.0,"price":99.5,"pnl_tracked":true}),
        );
        event(
            &db,
            T + 375,
            json!({"kind":"rh_trade","trade_id":"external","tx_hash":"manual",
            "signed_qty":-1.0,"price":104.0,"maker":false}),
        );
        event(
            &db,
            T + 390,
            json!({"kind":"rh_trade","trade_id":"h1","tx_hash":"ours",
            "signed_qty":-1.0,"price":100.0,"fee_usd":0.02,"maker":false}),
        );
        event(
            &db,
            T + 400,
            json!({"kind":"hedge_ack","tx_hash":"ours","sent_ms":T+350}),
        );
        event(
            &db,
            T + 410,
            json!({"kind":"rh_trade","trade_id":"h2","tx_hash":"ours",
            "signed_qty":-1.0,"price":101.0,"fee_usd":0.03,"maker":false}),
        );
        event(
            &db,
            T + 411,
            json!({"kind":"rh_trade","trade_id":"h2","tx_hash":"ours",
            "signed_qty":-1.0,"price":101.0,"fee_usd":0.03,"maker":false}),
        );
        event(
            &db,
            T + 500,
            json!({"kind":"arcus_fill","symbol":"QQQ","trade_id":"other",
            "signed_qty":4.0,"price":99.0,"fee":1.0,"role":"TAKER"}),
        );
        drop(db);

        let result = report(&dir.path().join(FILE), "SPY", T + 1000).unwrap();
        let rows = result["trades"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["trade_id"], "b");
        assert_eq!(rows[0]["strategy_role"], "exit");
        near(&rows[0]["ewp_pct"], 20.0);
        near(&rows[0]["intended_bps"], 100.0);
        near(&rows[0]["hedged_qty"], 2.0);
        near(&rows[0]["hedge_price"], 100.5);
        near(&rows[0]["gross_usd"], 3.0);
        near(&rows[0]["net_usd"], 2.75);
        near(&rows[0]["net_bps"], 2.75 / 201.0 * 1e4);
        near(&rows[1]["ewp_pct"], 95.0);
        assert!(rows[1]["intended_bps"].is_null());
        assert_eq!(rows[1]["estimated_match"], true);
        let days = result["days"].as_array().unwrap();
        assert_eq!(days.len(), 2);
        near(&days[0]["arcus_notional"], 297.0);
        near(&days[0]["matched_arcus_notional"], 198.0);
        near(&days[0]["fees_usd"], 0.25);
        near(&days[0]["net_usd"], 2.75);
        near(&days[0]["net_bps"], 2.75 / 201.0 * 1e4);
        near(&days[1]["net_usd"], 0.9);
    }

    #[test]
    fn recent_lists_every_markets_fills_newest_first_with_its_symbol() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        event(&db, T + 100, json!({"kind":"arcus_fill","trade_id":"s1",
            "signed_qty":-1.0,"price":101.0,"fee":0.0,"role":"MAKER"}));
        event(&db, T + 200, json!({"kind":"arcus_fill","symbol":"QQQ","trade_id":"q1",
            "signed_qty":2.0,"price":99.0,"fee":0.1,"role":"TAKER"}));
        event(&db, T + 300, json!({"kind":"arcus_fill","trade_id":"s2",
            "signed_qty":1.0,"price":100.0,"fee":0.0,"role":"MAKER"}));
        event(&db, T + 400, json!({"kind":"arcus_fill","symbol":"NVDA","trade_id":"n1",
            "signed_qty":-3.0,"price":150.0,"fee":0.0,"role":"MAKER"}));
        drop(db);

        let path = dir.path().join(FILE);
        let result = recent(&path, &["SPY", "QQQ", "NVDA"], T + 1000, 3).unwrap();
        let rows = result["trades"].as_array().unwrap();
        let ids: Vec<_> = rows.iter().map(|r| (r["symbol"].as_str().unwrap(), r["trade_id"].as_str().unwrap())).collect();
        assert_eq!(ids, [("NVDA", "n1"), ("SPY", "s2"), ("QQQ", "q1")]);
        // Each row is the market's own spread-report row, symbol added.
        let spy = report(&path, "SPY", T + 1000).unwrap();
        let mut expected = spy["trades"][0].clone();
        expected["symbol"] = json!("SPY");
        assert_eq!(rows[1], expected);
    }

    /// When one rh IOC sweeps four levels, rh puts the tx hash on one leg
    /// and 0000000...-hashes on the other three, all in the same ms.
    #[test]
    fn an_ioc_swept_over_several_rh_levels_counts_every_leg_for_its_own_hedge() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let zero = |n: u8| format!("000000000000000{n}0000000000000000000000000000000000000000000000000000000000000000");
        event(&db, T, json!({"symbol":"GOOGL","kind":"arcus_fill","trade_id":"a","signed_qty":-0.1955,"price":264.14,"fee":0.0,"role":"MAKER"}));
        event(&db, T + 63, json!({"symbol":"GOOGL","kind":"hedge_sent","signed_qty":0.1955,"price":264.6,"pnl_tracked":true}));
        event(&db, T + 113, json!({"symbol":"GOOGL","kind":"hedge_ack","tx_hash":"a1a1a1a1","sent_ms":T+63}));
        for (id, hash, qty, px) in [("h1", "a1a1a1a1".to_owned(), 0.05, 264.40), ("h2", zero(2), 0.05, 264.45),
            ("h3", zero(3), 0.05, 264.50), ("h4", zero(4), 0.0455, 264.51)] {
            event(&db, T + 659, json!({"symbol":"GOOGL","kind":"rh_trade","trade_id":id,"tx_hash":hash,
                "signed_qty":qty,"price":px,"fee_usd":0.0,"maker":false}));
        }
        // The next sell and its own one-level hedge, 26 s later: none of the first one's legs belong to it.
        event(&db, T + 26_000, json!({"symbol":"GOOGL","kind":"arcus_fill","trade_id":"b","signed_qty":-0.3774,"price":264.92,"fee":0.0,"role":"MAKER"}));
        event(&db, T + 26_050, json!({"symbol":"GOOGL","kind":"hedge_sent","signed_qty":0.3774,"price":265.3,"pnl_tracked":true}));
        event(&db, T + 26_100, json!({"symbol":"GOOGL","kind":"hedge_ack","tx_hash":"b2b2","sent_ms":T+26_050}));
        event(&db, T + 26_400, json!({"symbol":"GOOGL","kind":"rh_trade","trade_id":"h5","tx_hash":"b2b2",
            "signed_qty":0.3774,"price":265.0,"fee_usd":0.0,"maker":false}));
        drop(db);

        let result = report(&dir.path().join(FILE), "GOOGL", T + 60_000).unwrap();
        let rows = result["trades"].as_array().unwrap();
        let row = |id: &str| rows.iter().find(|r| r["trade_id"] == id).unwrap();
        near(&row("a")["hedged_qty"], 0.1955);
        let avg = (0.05 * 264.40 + 0.05 * 264.45 + 0.05 * 264.50 + 0.0455 * 264.51) / 0.1955;
        near(&row("a")["hedge_price"], avg);
        near(&row("b")["hedged_qty"], 0.3774);
        near(&row("b")["hedge_price"], 265.0);
    }

    #[test]
    fn leaves_unattributed_fills_and_missing_fees_blank() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        event(
            &db,
            T + 100,
            json!({"kind":"arcus_fill","trade_id":"a",
            "signed_qty":-1.0,"price":101.0,"role":"TAKER"}),
        );
        event(
            &db,
            T + 180,
            json!({"kind":"rh_trade","trade_id":"manual","tx_hash":"manual",
            "signed_qty":1.0,"price":100.0,"maker":false}),
        );
        event(
            &db,
            T + 200,
            json!({"kind":"hedge_sent","price":100.5,"signed_qty":1.0}),
        );
        event(
            &db,
            T + 210,
            json!({"kind":"rh_trade","trade_id":"h1","tx_hash":"ours",
            "signed_qty":1.0,"price":100.0,"maker":false}),
        );
        event(
            &db,
            T + 220,
            json!({"kind":"arcus_fill","trade_id":"b",
            "signed_qty":-1.0,"price":103.0,"fee":0.0,"role":"MAKER"}),
        );
        drop(db);

        let result = report(&dir.path().join(FILE), "SPY", T + 1000).unwrap();
        assert!(result["trades"][0]["gross_usd"].is_null());
        near(&result["trades"][1]["gross_usd"], 1.0);
        assert!(result["trades"][1]["net_usd"].is_null());
        near(&result["days"][0]["gross_usd"], 1.0);
        assert!(result["days"][0]["net_usd"].is_null());
    }
}
