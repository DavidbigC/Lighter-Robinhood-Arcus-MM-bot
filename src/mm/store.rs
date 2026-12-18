//! Files in the state directory. params.json holds each market's settings,
//! keyed by its symbol. The 1 Hz basis log (one CSV per symbol per UTC day)
//! and the JSONL ledger (one file per UTC day) are what the maker wrote
//! before `mm.sqlite`: `db` reads them once, on its first open, and they stay
//! for a rollback. Writing them is left to tests that seed that import.
//!
//! A basis log row, no header: `ts_ms, arcus_bid, arcus_ask, rh_bid, rh_ask`,
//! then (from 11-14) `arcus_oracle, arcus_mark, rh_index, rh_mark, rh_premium,
//! arcus_funding_bps_h, rh_funding_bps_h`, each blank when unknown. Rows from
//! before the reference columns have the first five only.

use super::ladder::Touch;
use super::{MARKETS, ladder::Params};
use chrono::{DateTime, Utc};
use serde_json::Value;
#[cfg(test)]
use std::{fs::OpenOptions, io::Write};
use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader},
    path::{Path, PathBuf},
};

fn day(ts_ms: u64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ts_ms as i64)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "1970-01-01".into())
}

pub struct BasisLog {
    dir: PathBuf,
}

/// Reference prices and funding logged beside the books, so both share an
/// instant: what each venue's funding is measured against.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Refs {
    pub arcus_oracle: Option<f64>,
    pub arcus_mark: Option<f64>,
    pub rh_index: Option<f64>,
    pub rh_mark: Option<f64>,
    /// rh's `premium` field as published.
    pub rh_premium: Option<f64>,
    /// Bps per hour: Arcus predicted for the hour, rh current.
    pub arcus_funding: Option<f64>,
    pub rh_funding: Option<f64>,
}

impl Refs {
    pub(crate) fn fields(&self) -> [Option<f64>; 7] {
        [self.arcus_oracle, self.arcus_mark, self.rh_index, self.rh_mark, self.rh_premium, self.arcus_funding, self.rh_funding]
    }

    pub(crate) fn from_fields(f: [Option<f64>; 7]) -> Self {
        let [arcus_oracle, arcus_mark, rh_index, rh_mark, rh_premium, arcus_funding, rh_funding] = f;
        Self { arcus_oracle, arcus_mark, rh_index, rh_mark, rh_premium, arcus_funding, rh_funding }
    }
}

/// One logged second: Arcus and rh touches.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Row {
    pub ts_ms: u64,
    pub arcus_bid: f64,
    pub arcus_ask: f64,
    pub rh_bid: f64,
    pub rh_ask: f64,
    pub refs: Refs,
}

impl Row {
    pub fn from_books(ts_ms: u64, arcus: Touch, rh: Touch, refs: Refs) -> Self {
        Self { ts_ms, arcus_bid: arcus.bid, arcus_ask: arcus.ask, rh_bid: rh.bid, rh_ask: rh.ask, refs }
    }

    pub fn basis(&self) -> f64 {
        ((self.arcus_bid + self.arcus_ask) / (self.rh_bid + self.rh_ask) - 1.0) * 1e4
    }
}

impl BasisLog {
    pub fn new(state: &Path) -> Self {
        Self { dir: state.join("basis") }
    }

    #[cfg(test)]
    pub fn append(&mut self, symbol: &str, ts_ms: u64, arcus: Touch, rh: Touch, refs: &Refs) -> io::Result<()> {
        let dir = self.dir.join(symbol);
        fs::create_dir_all(&dir)?;
        let mut file = OpenOptions::new().create(true).append(true).open(dir.join(format!("{}.csv", day(ts_ms))))?;
        let refs: String = refs.fields().iter().map(|v| v.map_or_else(|| ",".to_owned(), |x| format!(",{x}"))).collect();
        writeln!(file, "{ts_ms},{},{},{},{}{refs}", arcus.bid, arcus.ask, rh.bid, rh.ask)
    }

    /// Rows for `symbol` at or after `since_ms`, oldest first.
    #[cfg(test)]
    pub fn load(&self, symbol: &str, since_ms: u64) -> Vec<Row> {
        let mut rows = Vec::new();
        self.each(symbol, since_ms, |r| rows.push(*r));
        rows
    }

    /// Rows for `symbol` at or after `since_ms`, oldest first, handed to `f`
    /// one day's file at a time (a row's file is its own day), so a replay
    /// never holds a week of seconds.
    pub fn each(&self, symbol: &str, since_ms: u64, mut f: impl FnMut(&Row)) {
        let dir = self.dir.join(symbol);
        let first = day(since_ms);
        let mut names: Vec<_> = fs::read_dir(&dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| n.ends_with(".csv") && n.as_str() >= format!("{first}.csv").as_str())
            .collect();
        names.sort();
        for name in names {
            let Ok(file) = File::open(dir.join(&name)) else { continue };
            let mut rows: Vec<Row> = BufReader::new(file).lines().map_while(Result::ok)
                .filter_map(|line| parse_row(&line)).filter(|row| row.ts_ms >= since_ms).collect();
            rows.sort_by_key(|r| r.ts_ms);
            rows.iter().for_each(&mut f);
        }
    }

}

fn parse_row(line: &str) -> Option<Row> {
    let mut parts = line.split(',');
    let mut row = Row {
        ts_ms: parts.next()?.parse().ok()?,
        arcus_bid: parts.next()?.parse().ok()?,
        arcus_ask: parts.next()?.parse().ok()?,
        rh_bid: parts.next()?.parse().ok()?,
        rh_ask: parts.next()?.parse().ok()?,
        refs: Refs::default(),
    };
    let mut fields = [None; 7];
    for (slot, text) in fields.iter_mut().zip(parts) {
        *slot = text.parse().ok().filter(|x: &f64| x.is_finite());
    }
    row.refs = Refs::from_fields(fields);
    (row.arcus_bid > 0.0 && row.arcus_ask > 0.0 && row.rh_bid > 0.0 && row.rh_ask > 0.0).then_some(row)
}

pub struct Ledger {
    dir: PathBuf,
}

impl Ledger {
    pub fn new(state: &Path) -> Self {
        Self { dir: state.join("ledger") }
    }

    #[cfg(test)]
    pub fn append(&mut self, ts_ms: u64, mut event: Value) {
        event["ts"] = ts_ms.into();
        fs::create_dir_all(&self.dir).unwrap();
        let mut file = OpenOptions::new().create(true).append(true).open(self.dir.join(format!("{}.jsonl", day(ts_ms)))).unwrap();
        writeln!(file, "{event}").unwrap();
    }

    /// Every ledger event, oldest first.
    #[cfg(test)]
    pub fn load(&self) -> Vec<Value> {
        let mut events = Vec::new();
        self.each(|e| events.push(e));
        events
    }

    /// Every ledger event, oldest first, handed to `f` one line at a time:
    /// the start-up replay never holds the whole ledger.
    pub fn each(&self, mut f: impl FnMut(Value)) {
        let mut names: Vec<_> = fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
            .collect();
        names.sort();
        for file in names.iter().filter_map(|p| File::open(p).ok()) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str(&line) {
                    f(event);
                }
            }
        }
    }
}

/// Each market's settings, in MARKETS order. A file from before markets
/// traded side by side holds one set (it has `tiers` at the top): every
/// market starts from it. A market the file does not name starts on defaults.
pub fn load_params(state: &Path) -> Vec<Params> {
    let file: Option<Value> = fs::read(state.join("params.json")).ok().and_then(|b| serde_json::from_slice(&b).ok());
    let read = |v: &Value| serde_json::from_value::<Params>(v.clone()).ok();
    match file {
        Some(v) if v.get("tiers").is_some() => {
            let one = read(&v).unwrap_or_default();
            vec![one; MARKETS.len()]
        }
        Some(v) => MARKETS.iter().map(|m| v.get(m.symbol).and_then(read).unwrap_or_default()).collect(),
        None => vec![Params::default(); MARKETS.len()],
    }
}

pub fn save_params(state: &Path, params: &[Params]) -> io::Result<()> {
    let by_symbol: serde_json::Map<String, Value> = MARKETS
        .iter()
        .zip(params)
        .map(|(m, p)| Ok((m.symbol.to_owned(), serde_json::to_value(p)?)))
        .collect::<serde_json::Result<_>>()?;
    let tmp = state.join("params.json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(&by_symbol)?)?;
    fs::rename(tmp, state.join("params.json"))
}

pub fn load_maintenance(state: &Path) -> io::Result<Option<Vec<String>>> {
    match fs::read(state.join("maintenance.json")) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub fn save_maintenance(state: &Path, markets: Option<&[String]>) -> io::Result<()> {
    let path = state.join("maintenance.json");
    if let Some(markets) = markets {
        let tmp = state.join("maintenance.json.tmp");
        fs::write(&tmp, serde_json::to_vec(markets)?)?;
        fs::rename(tmp, path)
    } else {
        match fs::remove_file(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch(bid: f64, ask: f64) -> Touch {
        Touch { bid, ask, bid_size: 1.0, ask_size: 1.0 }
    }

    #[test]
    fn basis_log_round_trips_across_days_and_filters_by_time() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = BasisLog::new(dir.path());
        let day1 = 1_794_614_399_000; // 2026-11-13 23:59:59 UTC
        log.append("NVDA", day1, touch(160.0, 160.1), touch(160.02, 160.08), &Refs::default()).unwrap();
        log.append("NVDA", day1 + 2_000, touch(161.0, 161.1), touch(161.02, 161.08), &Refs::default()).unwrap();
        let rows = log.load("NVDA", 0);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].ts_ms, day1 + 2_000);
        assert!((rows[0].basis() - ((160.05 / 160.05) - 1.0) * 1e4).abs() < 1e-9);
        assert_eq!(log.load("NVDA", day1 + 1).len(), 1);
        assert!(dir.path().join("basis/NVDA/2026-11-14.csv").exists());
    }

    #[test]
    fn reference_columns_round_trip_and_rows_without_them_still_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = BasisLog::new(dir.path());
        let day1 = 1_794_614_399_000;
        let refs = Refs {
            arcus_oracle: Some(159.25),
            arcus_mark: Some(159.36),
            rh_index: Some(159.69),
            rh_mark: None,
            rh_premium: Some(-0.0109),
            arcus_funding: Some(0.051),
            rh_funding: Some(-0.45),
        };
        log.append("NVDA", day1, touch(160.0, 160.1), touch(160.02, 160.08), &refs).unwrap();
        assert_eq!(log.load("NVDA", 0)[0].refs, refs);
        let text = fs::read_to_string(dir.path().join("basis/NVDA/2026-11-13.csv")).unwrap();
        assert_eq!(text.trim_end(), "1794614399000,160,160.1,160.02,160.08,159.25,159.36,159.69,,-0.0109,0.051,-0.45");
        // Logged before the reference columns existed.
        assert_eq!(parse_row("1794614399000,160,160.1,160.02,160.08").unwrap().refs, Refs::default());
    }

    /// The replay reads a week of seconds one day's file at a time, oldest
    /// first, sorted within the day: the same rows `load` returns.
    #[test]
    fn basis_streams_a_day_at_a_time_in_time_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = BasisLog::new(dir.path());
        let day1 = 1_794_614_399_000; // 2026-11-13 23:59:59
        for ts in [day1 - 2_000, day1, day1 + 1_000, day1 + 3_000] {
            log.append("NVDA", ts, touch(160.0, 160.1), touch(160.02, 160.08), &Refs::default()).unwrap();
        }
        // A second written late, out of order within its day.
        log.append("NVDA", day1 + 2_000, touch(161.0, 161.1), touch(161.02, 161.08), &Refs::default()).unwrap();
        let mut got = Vec::new();
        log.each("NVDA", day1 - 1_000, |r| got.push(r.ts_ms));
        assert_eq!(got, [day1, day1 + 1_000, day1 + 2_000, day1 + 3_000]);
        assert_eq!(got, log.load("NVDA", day1 - 1_000).iter().map(|r| r.ts_ms).collect::<Vec<_>>());
    }

    /// The replay reads the ledger a line at a time, never all of it at once
    /// (44 MB by 11-19, 70% Binance-lead rows): the same events `load` returns.
    #[test]
    fn ledger_streams_every_event_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = Ledger::new(dir.path());
        ledger.append(1_794_614_399_000, serde_json::json!({"kind": "a"}));
        ledger.append(1_794_614_401_000, serde_json::json!({"kind": "b"}));
        ledger.append(1_794_614_402_000, serde_json::json!({"kind": "c"}));
        let mut got = Vec::new();
        Ledger::new(dir.path()).each(|e| got.push(e));
        assert_eq!(got.iter().map(|e| e["kind"].as_str().unwrap()).collect::<Vec<_>>(), ["a", "b", "c"]);
        assert_eq!(got, Ledger::new(dir.path()).load());
    }

    #[test]
    fn ledger_appends_and_reloads_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = Ledger::new(dir.path());
        ledger.append(1, serde_json::json!({"kind": "a"}));
        ledger.append(2, serde_json::json!({"kind": "b"}));
        let events = Ledger::new(dir.path()).load();
        assert_eq!(events.iter().map(|e| e["kind"].as_str().unwrap()).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(events[1]["ts"], 2);
    }

    #[test]
    fn each_market_keeps_its_own_params() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load_params(dir.path()), vec![Params::default(); MARKETS.len()]);
        let mut all = vec![Params::default(); MARKETS.len()];
        all[1].max_position_usd = 300.0;
        save_params(dir.path(), &all).unwrap();
        assert_eq!(load_params(dir.path()), all);
        let file: Value = serde_json::from_slice(&fs::read(dir.path().join("params.json")).unwrap()).unwrap();
        assert_eq!(file["SPY"]["max_position_usd"], 300.0, "keyed by symbol: {file}");
    }

    #[test]
    fn a_params_file_from_before_markets_traded_side_by_side_seeds_every_market() {
        let dir = tempfile::tempdir().unwrap();
        let p = Params { exit_pct: 70.0, taker_only: true, ..Params::default() };
        fs::write(dir.path().join("params.json"), serde_json::to_vec(&p).unwrap()).unwrap();
        assert_eq!(load_params(dir.path()), vec![p; MARKETS.len()]);
    }

    #[test]
    fn a_market_missing_from_the_file_starts_on_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let p = Params { exit_pct: 70.0, ..Params::default() };
        fs::write(dir.path().join("params.json"), serde_json::to_vec(&serde_json::json!({"NVDA": p})).unwrap()).unwrap();
        let all = load_params(dir.path());
        assert_eq!((&all[0], &all[1], &all[2]), (&p, &Params::default(), &Params::default()));
    }
}
