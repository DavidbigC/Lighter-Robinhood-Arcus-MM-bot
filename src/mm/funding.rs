//! Funding on both venues, for the page's funding panel. Both settle hourly on
//! the hour. The engine keeps a week of settled rates per market and venue,
//! and the payments on the traded market.
//!
//! Arcus payments are the venue's own records (`GET /v1/funding`). rh lists
//! payments only behind a login token this maker does not mint, so an rh
//! payment is computed: our rh position at the settlement, times the rh mid
//! then, times the settled rate.

use super::live::number;
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub const HOUR_MS: u64 = 3_600_000;
pub const WEEK_MS: u64 = 7 * 24 * HOUR_MS;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Venue {
    Arcus,
    Rh,
}

fn hour_of(at_ms: u64) -> u64 {
    at_ms / HOUR_MS * HOUR_MS
}

/// Arcus `GET /v1/fundingRates`: the hourly rate as a fraction, time in µs.
pub fn arcus_rates(body: &Value) -> Vec<(u64, f64)> {
    body["fundingRates"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| Some((hour_of(r["time"].as_u64()? / 1000), number(&r["fundingRate"])? * 1e4)))
        .collect()
}

/// rh `GET /api/v1/fundings`: `rate` is unsigned, in percent per hour, and
/// `direction` names the side that pays, so a `short` row is a negative rate.
pub fn rh_rates(body: &Value) -> Vec<(u64, f64)> {
    body["fundings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| {
            let sign = match r["direction"].as_str()? {
                "long" => 1.0,
                "short" => -1.0,
                _ => return None,
            };
            Some((hour_of(r["timestamp"].as_u64()? * 1000), sign * number(&r["rate"])? * 100.0))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Payment {
    pub at_ms: u64,
    pub venue: Venue,
    /// Signed position the payment was charged on.
    pub size: f64,
    pub rate_bps: f64,
    /// Received is positive, paid is negative.
    pub usd: f64,
}

/// Arcus `GET /v1/funding`: `payment` is what the account received, negative
/// when it paid.
pub fn arcus_payments(body: &Value) -> Vec<Payment> {
    body["fundingPayments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            Some(Payment {
                at_ms: hour_of(p["time"].as_u64()? / 1000),
                venue: Venue::Arcus,
                size: number(&p["size"])?,
                rate_bps: number(&p["fundingRate"])? * 1e4,
                usd: number(&p["payment"])?,
            })
        })
        .collect()
}

/// What a position held through a settlement receives: longs pay a positive rate.
pub fn rh_payment(pos: f64, px: f64, rate_bps: f64) -> f64 {
    -pos * px * rate_bps / 1e4
}

/// One market's settled rates in bps per hour, keyed by settlement time.
#[derive(Default)]
pub struct Rates {
    arcus: BTreeMap<u64, f64>,
    rh: BTreeMap<u64, f64>,
}

impl Rates {
    pub fn merge(&mut self, venue: Venue, points: Vec<(u64, f64)>, now_ms: u64) {
        let series = match venue {
            Venue::Arcus => &mut self.arcus,
            Venue::Rh => &mut self.rh,
        };
        series.extend(points);
        let cutoff = now_ms.saturating_sub(WEEK_MS);
        series.retain(|&at, _| at >= cutoff);
    }

    /// Column-major for the chart, one row per settlement either venue has.
    fn json(&self) -> Value {
        let mut hours: Vec<u64> = self.arcus.keys().chain(self.rh.keys()).copied().collect();
        hours.sort_unstable();
        hours.dedup();
        json!({
            "t": hours.iter().map(|h| h / 1000).collect::<Vec<_>>(),
            "arcus": hours.iter().map(|h| self.arcus.get(h)).collect::<Vec<_>>(),
            "rh": hours.iter().map(|h| self.rh.get(h)).collect::<Vec<_>>(),
        })
    }
}

/// The traded market's payments: Arcus as recorded, rh from our marks.
#[derive(Default)]
pub struct Ledger {
    arcus: BTreeMap<u64, Payment>,
    /// Our rh position and the rh mid at each settlement we held through.
    rh_marks: BTreeMap<u64, (f64, f64)>,
}

impl Ledger {
    pub fn record_arcus(&mut self, payments: Vec<Payment>) {
        for p in payments {
            self.arcus.insert(p.at_ms, p);
        }
    }

    pub fn mark_rh(&mut self, at_ms: u64, pos: f64, px: f64) {
        self.rh_marks.insert(hour_of(at_ms), (pos, px));
    }

    #[cfg(test)]
    pub fn rh_marks(&self) -> Vec<(u64, f64, f64)> {
        self.rh_marks.iter().map(|(&h, &(pos, px))| (h, pos, px)).collect()
    }

    /// Every payment, oldest first. An rh mark waits for its settled rate.
    pub fn payments(&self, rates: &Rates) -> Vec<Payment> {
        let rh = self.rh_marks.iter().filter_map(|(&at_ms, &(size, px))| {
            let rate_bps = *rates.rh.get(&at_ms)?;
            Some(Payment { at_ms, venue: Venue::Rh, size, rate_bps, usd: rh_payment(size, px, rate_bps) })
        });
        let mut all: Vec<Payment> = self.arcus.values().copied().chain(rh).collect();
        all.sort_by_key(|p| (p.at_ms, p.venue == Venue::Rh));
        all
    }

    /// Received less paid on each venue, in dollars.
    pub fn totals(&self, rates: &Rates) -> (f64, f64) {
        self.payments(rates).iter().fold((0.0, 0.0), |(a, r), p| match p.venue {
            Venue::Arcus => (a + p.usd, r),
            Venue::Rh => (a, r + p.usd),
        })
    }
}

/// The page's funding panel for one market. Payments only exist on the
/// traded one.
pub fn view(symbol: &str, rates: &Rates, ledger: Option<&Ledger>, now_ms: u64) -> Value {
    let payments = ledger.map(|l| {
        let mut cumulative = 0.0;
        let mut rows: Vec<Value> = l
            .payments(rates)
            .into_iter()
            .map(|p| {
                cumulative += p.usd;
                json!({"t": p.at_ms / 1000, "venue": if p.venue == Venue::Arcus { "arcus" } else { "rh" },
                    "size": p.size, "rate_bps": p.rate_bps, "usd": p.usd, "cumulative": cumulative,
                    "computed": p.venue == Venue::Rh})
            })
            .collect();
        rows.reverse();
        rows
    });
    let totals = ledger.map(|l| {
        let (arcus, rh) = l.totals(rates);
        json!({"arcus": arcus, "rh": rh})
    });
    json!({"symbol": symbol, "now": now_ms, "next_ms": hour_of(now_ms) + HOUR_MS,
        "rates": rates.json(), "payments": payments, "totals": totals})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_arcus_rates_as_bps_per_settlement_hour() {
        let body = json!({"fundingRates": [
            {"marketId": 28, "fundingRate": "0.000005092592592592", "time": 1_794_657_600_000_000_u64},
            {"marketId": 28, "fundingRate": "-0.00002", "time": 1_794_654_000_000_123_u64}]});
        let rates = arcus_rates(&body);
        assert_eq!(rates[0].0, 1_794_657_600_000);
        assert!((rates[0].1 - 0.050_925_925).abs() < 1e-6);
        assert_eq!(rates[1], (1_794_654_000_000, -0.2));
    }

    #[test]
    fn signs_an_rh_rate_by_the_side_that_pays() {
        // The 12:00 UTC NVDA settlement on 2026-11-14, when the rate just
        // before had read -0.16 bp/h.
        let body = json!({"code": 200, "fundings": [
            {"timestamp": 1_794_654_000_u64, "value": "0.00065088", "rate": "0.0004", "direction": "long"},
            {"timestamp": 1_794_657_600_u64, "value": "0.00243645", "rate": "0.0015", "direction": "short"},
            {"timestamp": 1_794_661_200_u64, "value": "0", "rate": "0.0001", "direction": "?"}]});
        let rates = rh_rates(&body);
        assert_eq!(rates.len(), 2);
        assert_eq!(rates[0].0, 1_794_654_000_000);
        assert!((rates[0].1 - 0.04).abs() < 1e-9);
        assert!((rates[1].1 + 0.15).abs() < 1e-9);
    }

    #[test]
    fn a_long_pays_a_positive_rate_and_a_short_receives_it() {
        assert!((rh_payment(0.5, 160.0, 2.0) + 0.016).abs() < 1e-12);
        assert!((rh_payment(-0.5, 160.0, 2.0) - 0.016).abs() < 1e-12);
        assert!((rh_payment(-0.5, 160.0, -2.0) + 0.016).abs() < 1e-12);
    }

    #[test]
    fn the_ledger_books_arcus_as_recorded_and_rh_once_its_rate_settles() {
        let h = 1_794_657_600_000;
        let mut rates = Rates::default();
        rates.merge(Venue::Rh, vec![(h, -0.15)], h + 60_000);
        let mut ledger = Ledger::default();
        ledger.record_arcus(arcus_payments(&json!({"fundingPayments": [
            {"marketId": 28, "fundingRate": "0.0000051", "size": "-0.25", "payment": "0.0002", "time": h * 1000}]})));
        // Short 0.25 on Arcus, long 0.25 on rh, through this hour and the next.
        ledger.mark_rh(h + 40, 0.25, 160.0);
        ledger.mark_rh(h + HOUR_MS, 0.25, 161.0);
        let payments = ledger.payments(&rates);
        assert_eq!(payments.len(), 2, "the next hour waits for its rate");
        assert_eq!(payments[0].venue, Venue::Arcus);
        assert_eq!(payments[1].venue, Venue::Rh);
        // A long receives a negative rate.
        assert!((payments[1].usd - 0.25 * 160.0 * 0.15 / 1e4).abs() < 1e-12);
        let (arcus, rh) = ledger.totals(&rates);
        assert!((arcus - 0.0002).abs() < 1e-12);
        assert!((rh - 0.0006).abs() < 1e-12);
    }

    #[test]
    fn the_view_lines_up_both_venues_and_keeps_a_running_total() {
        let h = 1_794_657_600_000;
        let mut rates = Rates::default();
        rates.merge(Venue::Arcus, vec![(h - HOUR_MS, 0.05), (h, 0.05)], h);
        rates.merge(Venue::Rh, vec![(h, -0.15), (h - 8 * 24 * HOUR_MS, 9.0)], h);
        let mut ledger = Ledger::default();
        ledger.mark_rh(h, 1.0, 100.0);
        ledger.record_arcus(vec![Payment { at_ms: h - HOUR_MS, venue: Venue::Arcus, size: -1.0, rate_bps: 0.05, usd: 0.0005 }]);
        let v = view("NVDA", &rates, Some(&ledger), h + 5 * 60_000);
        assert_eq!(v["next_ms"], h + HOUR_MS);
        // The rh point older than a week is gone.
        assert_eq!(v["rates"]["t"], json!([(h - HOUR_MS) / 1000, h / 1000]));
        assert_eq!(v["rates"]["rh"], json!([null, -0.15]));
        let rows = v["payments"].as_array().unwrap();
        assert_eq!(rows[0]["venue"], "rh");
        assert_eq!(rows[0]["computed"], true);
        assert!((rows[0]["cumulative"].as_f64().unwrap() - (0.0005 + 0.0015)).abs() < 1e-12);
        let untraded = view("SPY", &rates, None, h);
        assert_eq!(untraded["payments"], Value::Null);
    }
}
