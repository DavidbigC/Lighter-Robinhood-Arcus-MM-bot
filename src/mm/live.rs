//! What the page draws, kept per market by the engine: the depth ladders, the
//! five-minute live tail behind the live spread chart, and the spread history
//! (1 Hz for four hours, one-minute means for seven days).

use super::store::Refs;
use serde_json::{Value, json};
use std::collections::VecDeque;

pub const LIVE_WINDOW_MS: u64 = 300_000;
pub const DEPTH_LEVELS: usize = 10;
const SECOND_RING: usize = 4 * 3600;
const MINUTE_RING: usize = 7 * 1440;

pub(super) fn number(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
    .filter(|x: &f64| x.is_finite())
}

fn round(v: f64, places: i32) -> f64 {
    let f = 10f64.powi(places);
    (v * f).round() / f
}

/// Top of one venue's book, best level first on each side.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Depth {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

impl Depth {
    /// An Arcus `l2Orderbook` frame's contents: `[price, size]` string pairs.
    pub fn from_arcus(contents: &Value, levels: usize) -> Self {
        let side = |key: &str| -> Vec<(f64, f64)> {
            contents[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|l| Some((number(&l[0])?, number(&l[1])?)))
                .filter(|&(p, q)| p > 0.0 && q > 0.0)
                .take(levels)
                .collect()
        };
        Self { bids: side("bids"), asks: side("asks") }
    }

    pub fn json(&self) -> Value {
        let side = |s: &[(f64, f64)]| s.iter().map(|&(p, q)| json!([p, q])).collect::<Vec<_>>();
        json!({"bids": side(&self.bids), "asks": side(&self.asks)})
    }
}

/// One live-chart point: both touches and our resting Arcus prices.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LivePoint {
    pub ts_ms: u64,
    pub arcus: Option<(f64, f64)>,
    pub rh: Option<(f64, f64)>,
    pub ours: (Option<f64>, Option<f64>),
    /// Buy and sell gaps, post and pull distances (bps), then the quote prices.
    pub auto_maker: Option<[Option<f64>; 6]>,
}

impl LivePoint {
    /// `[t_s, arcus_bid, arcus_ask, rh_bid, rh_ask, our_bid, our_ask]`.
    /// Auto Maker appends its values when enabled for the market.
    pub fn json(&self) -> Value {
        let mut values = vec![Some(self.ts_ms as f64 / 1000.0), self.arcus.map(|a| a.0), self.arcus.map(|a| a.1),
            self.rh.map(|r| r.0), self.rh.map(|r| r.1), self.ours.0, self.ours.1];
        values.extend(self.auto_maker.into_iter().flatten());
        json!(values)
    }
}

/// The last five minutes of live points.
#[derive(Default)]
pub struct LiveTail {
    points: VecDeque<LivePoint>,
}

impl LiveTail {
    pub fn push(&mut self, point: LivePoint) {
        self.points.push_back(point);
        while self.points.front().is_some_and(|p| p.ts_ms + LIVE_WINDOW_MS < point.ts_ms) {
            self.points.pop_front();
        }
    }

    pub fn json(&self) -> Vec<Value> {
        self.points.iter().map(LivePoint::json).collect()
    }
}

/// Columns of the spread charts, all in bps: Arcus spread, rh spread, basis
/// (mid over mid), and the Arcus bid and ask against the rh mid; then each
/// venue's mark and book mid against its own reference (Arcus oracle, rh
/// index) and the reference basis (Arcus oracle over rh index).
pub const SPREAD_COLUMNS: [&str; 10] = ["arcus_spread", "rh_spread", "basis", "arcus_bid", "arcus_ask",
    "arcus_mark_oracle", "arcus_book_oracle", "rh_mark_index", "rh_book_index", "ref_basis"];
const COLS: usize = SPREAD_COLUMNS.len();
/// The first five come from the books and must all be there; a reference
/// column is NaN while its stream is missing.
const BOOK_COLS: usize = 5;

pub type SpreadRow = [f64; COLS];

pub fn spread_row(arcus: (f64, f64), rh: (f64, f64), refs: &Refs) -> SpreadRow {
    let a_mid = (arcus.0 + arcus.1) / 2.0;
    let rh_mid = (rh.0 + rh.1) / 2.0;
    let bp = |a: Option<f64>, b: Option<f64>| match (a, b) {
        (Some(a), Some(b)) if b > 0.0 => (a / b - 1.0) * 1e4,
        _ => f64::NAN,
    };
    [
        (arcus.1 - arcus.0) / a_mid * 1e4,
        (rh.1 - rh.0) / rh_mid * 1e4,
        (a_mid / rh_mid - 1.0) * 1e4,
        (arcus.0 / rh_mid - 1.0) * 1e4,
        (arcus.1 / rh_mid - 1.0) * 1e4,
        bp(refs.arcus_mark, refs.arcus_oracle),
        bp(Some(a_mid), refs.arcus_oracle),
        bp(refs.rh_mark, refs.rh_index),
        bp(Some(rh_mid), refs.rh_index),
        bp(refs.arcus_oracle, refs.rh_index),
    ]
}

/// Per-column sums and counts that skip NaN, for means over a bucket.
#[derive(Clone, Copy)]
struct Sums([f64; COLS], [u32; COLS]);

impl Sums {
    fn of(row: &[f32; COLS]) -> Self {
        let mut s = Self([0.0; COLS], [0; COLS]);
        s.add(row);
        s
    }

    fn add(&mut self, row: &[f32; COLS]) {
        for (k, v) in row.iter().enumerate() {
            if v.is_finite() {
                self.0[k] += f64::from(*v);
                self.1[k] += 1;
            }
        }
    }

    fn means(&self) -> [f64; COLS] {
        std::array::from_fn(|k| if self.1[k] > 0 { self.0[k] / f64::from(self.1[k]) } else { f64::NAN })
    }
}

/// Spread history at 1 Hz for four hours and as one-minute means for a week.
#[derive(Default)]
pub struct SpreadHistory {
    seconds: VecDeque<(u64, [f32; COLS])>,
    minutes: VecDeque<(u64, [f32; COLS])>,
    /// The minute being averaged.
    open: Option<(u64, Sums)>,
}

impl SpreadHistory {
    pub fn push(&mut self, ts_s: u64, row: SpreadRow) {
        if self.seconds.back().is_some_and(|(t, _)| *t >= ts_s) || row[..BOOK_COLS].iter().any(|v| !v.is_finite()) {
            return;
        }
        let row = row.map(|v| v as f32);
        self.seconds.push_back((ts_s, row));
        if self.seconds.len() > SECOND_RING {
            self.seconds.pop_front();
        }
        let minute = ts_s - ts_s % 60;
        match &mut self.open {
            Some((m, sums)) if *m == minute => sums.add(&row),
            _ => {
                if let Some((m, sums)) = self.open.take() {
                    self.minutes.push_back((m, sums.means().map(|v| v as f32)));
                    if self.minutes.len() > MINUTE_RING {
                        self.minutes.pop_front();
                    }
                }
                self.open = Some((minute, Sums::of(&row)));
            }
        }
    }

    /// The trailing `window_s` as bucket means, column-major for the chart. A
    /// missing bucket becomes a null so the line breaks instead of bridging.
    pub fn window(&self, window_s: u64, now_s: u64) -> Value {
        let (rows, step) = match window_s {
            ..=3_600 => (&self.seconds, 2),
            ..=14_400 => (&self.seconds, 10),
            ..=86_400 => (&self.minutes, 60),
            _ => (&self.minutes, 300),
        };
        let since = now_s.saturating_sub(window_s);
        let mut t: Vec<u64> = Vec::new();
        let mut cols: Vec<Vec<Value>> = vec![Vec::new(); COLS];
        let mut emit = |start: u64, sums: Sums, t: &mut Vec<u64>| {
            if t.last().is_some_and(|&last| start > last + step) {
                t.push(t.last().unwrap() + step);
                cols.iter_mut().for_each(|c| c.push(Value::Null));
            }
            t.push(start);
            for (c, m) in cols.iter_mut().zip(sums.means()) {
                c.push(if m.is_finite() { round(m, 3).into() } else { Value::Null });
            }
        };
        let mut bucket: Option<(u64, Sums)> = None;
        for (ts, row) in rows.iter().filter(|(ts, _)| *ts >= since) {
            let start = ts - ts % step;
            match &mut bucket {
                Some((b, sums)) if *b == start => sums.add(row),
                _ => {
                    if let Some((b, sums)) = bucket.take() {
                        emit(b, sums, &mut t);
                    }
                    bucket = Some((start, Sums::of(row)));
                }
            }
        }
        if let Some((b, sums)) = bucket {
            emit(b, sums, &mut t);
        }
        json!({"step_s": step, "t": t, "cols": cols})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mm::store::Refs;

    #[test]
    fn reads_an_arcus_book_frame_best_first_and_caps_the_levels() {
        let bids: Vec<Value> = (0..12).map(|i| json!([format!("{:.2}", 161.96 - i as f64 * 0.01), "2.5"])).collect();
        let asks = json!([["161.97", "0.75"], ["161.98", "0"], ["161.99", "4"]]);
        let depth = Depth::from_arcus(&json!({"bids": bids, "asks": asks, "lastSequenceId": 1}), 10);
        assert_eq!(depth.bids.len(), 10);
        assert_eq!(depth.bids[0], (161.96, 2.5));
        assert!(depth.bids.windows(2).all(|w| w[0].0 > w[1].0));
        // A zero size is no level.
        assert_eq!(depth.asks, vec![(161.97, 0.75), (161.99, 4.0)]);
    }

    #[test]
    fn spread_row_measures_each_book_and_mark_against_its_own_reference() {
        let refs = Refs { arcus_oracle: Some(99.95), arcus_mark: Some(100.02), rh_index: Some(100.05), rh_mark: None,
            ..Refs::default() };
        let row = spread_row((99.9, 100.1), (100.0, 100.2), &refs);
        let bp = |a: f64, b: f64| (a / b - 1.0) * 1e4;
        let col = |name: &str| row[SPREAD_COLUMNS.iter().position(|c| *c == name).unwrap()];
        assert!((col("arcus_mark_oracle") - bp(100.02, 99.95)).abs() < 1e-9);
        assert!((col("arcus_book_oracle") - bp(100.0, 99.95)).abs() < 1e-9);
        assert!((col("rh_book_index") - bp(100.1, 100.05)).abs() < 1e-9);
        assert!((col("ref_basis") - bp(99.95, 100.05)).abs() < 1e-9);
        assert!(col("rh_mark_index").is_nan(), "no rh mark, no point");
    }

    #[test]
    fn a_second_without_references_keeps_its_book_columns() {
        let mut h = SpreadHistory::default();
        let start = 1_800_000_000_u64;
        let with = Refs { arcus_oracle: Some(100.0), arcus_mark: Some(100.1), ..Refs::default() };
        for t in start..start + 4 {
            let refs = if t < start + 2 { with } else { Refs::default() };
            h.push(t, spread_row((99.9, 100.1), (100.0, 100.2), &refs));
        }
        h.push(start + 4, spread_row((99.9, 100.1), (100.0, 100.2), &Refs::default()));
        let w = h.window(3_600, start + 6);
        assert_eq!(column(&w, "basis").iter().flatten().count(), 3, "every second's book is kept");
        // The first bucket averages the two seconds that had a mark; the rest have none.
        assert_eq!(column(&w, "arcus_mark_oracle"), vec![Some(10.0), None, None]);
    }

    #[test]
    fn spread_row_measures_both_spreads_and_the_arcus_touch_against_the_rh_mid() {
        let row = spread_row((99.9, 100.1), (100.0, 100.2), &Refs::default());
        let rh_mid = 100.1;
        assert!((row[0] - 0.2 / 100.0 * 1e4).abs() < 1e-9);
        assert!((row[1] - 0.2 / rh_mid * 1e4).abs() < 1e-9);
        assert!((row[2] - (100.0 / rh_mid - 1.0) * 1e4).abs() < 1e-9);
        assert!((row[3] - (99.9 / rh_mid - 1.0) * 1e4).abs() < 1e-9);
        assert!((row[4] - (100.1 / rh_mid - 1.0) * 1e4).abs() < 1e-9);
    }

    #[test]
    fn the_live_tail_keeps_five_minutes() {
        let mut tail = LiveTail::default();
        for i in 0..2_000_u64 {
            tail.push(LivePoint { ts_ms: i * 200, arcus: Some((1.0, 2.0)), rh: None, ours: (None, None), auto_maker: None });
        }
        let points = tail.json();
        let first = points[0][0].as_f64().unwrap();
        let last = points[points.len() - 1][0].as_f64().unwrap();
        assert!(last - first <= 300.0 && last - first > 299.0, "{first}..{last}");
        assert_eq!(points[0][3], Value::Null);
    }

    fn column(v: &Value, name: &str) -> Vec<Option<f64>> {
        let i = SPREAD_COLUMNS.iter().position(|c| *c == name).unwrap();
        v["cols"][i].as_array().unwrap().iter().map(Value::as_f64).collect()
    }

    #[test]
    fn the_hour_window_averages_two_second_buckets_and_breaks_at_a_gap() {
        let mut h = SpreadHistory::default();
        let start = 1_800_000_000_u64;
        for t in start..start + 3_600 {
            // A one-minute hole a third of the way in.
            if (start + 1_200..start + 1_260).contains(&t) {
                continue;
            }
            let v = if t % 2 == 0 { 1.0 } else { 3.0 };
            h.push(t, [v; SPREAD_COLUMNS.len()]);
        }
        let w = h.window(3_600, start + 3_600);
        assert_eq!(w["step_s"], 2);
        let basis = column(&w, "basis");
        let t = w["t"].as_array().unwrap();
        assert_eq!(t.len(), basis.len());
        assert!(basis.iter().flatten().all(|&v| (v - 2.0).abs() < 1e-6));
        // One null marks the hole; the rest are real buckets.
        assert_eq!(basis.iter().filter(|v| v.is_none()).count(), 1);
        assert_eq!(basis.iter().flatten().count(), 1_800 - 30);
    }

    #[test]
    fn the_day_window_reads_one_minute_means() {
        let mut h = SpreadHistory::default();
        let start = 1_800_000_000_u64 - 1_800_000_000 % 60;
        for t in start..start + 3 * 3_600 {
            h.push(t, [(t / 60 % 2) as f64 * 10.0; SPREAD_COLUMNS.len()]);
        }
        let w = h.window(86_400, start + 3 * 3_600);
        assert_eq!(w["step_s"], 60);
        let basis = column(&w, "basis");
        // 180 minutes, the last still open and not yet averaged.
        assert_eq!(basis.len(), 179);
        assert_eq!(basis[0], Some(0.0));
        assert_eq!(basis[1], Some(10.0));
        // The week window folds five minutes into each point.
        let week = h.window(7 * 86_400, start + 3 * 3_600);
        assert_eq!(week["step_s"], 300);
        assert_eq!(column(&week, "basis")[0], Some(4.0));
    }
}
