//! The maker's hot store: `mm.sqlite` in the state directory (schema in
//! `schema.sql`). One thread owns the writes, so the engine hands it rows and
//! never waits on disk; each batch it drains is one transaction, committed
//! with `synchronous=FULL` (a fill is on disk within milliseconds, as the old
//! fsynced JSONL line was). Reads open their own read-only connection: WAL
//! lets them, and other processes such as the warehouse sync, run beside the
//! writer.
//!
//! The engine logs events as JSON, as it did to the JSONL ledger. `TABLES`
//! maps each kind to its table and each field to its column; a field the map
//! does not list, or of an unexpected type, is kept in `extra`, and a kind it
//! does not know goes to `other_events`, so nothing is dropped. Reading back
//! gives the same JSON (a null field comes back absent).

use super::{
    MARKETS,
    store::{BasisLog, Ledger, Refs, Row},
};
use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, Transaction, params, params_from_iter, types::Value as Sql};
use serde_json::{Map, Value, json};
use std::{
    path::{Path, PathBuf},
    sync::mpsc,
    thread::JoinHandle,
};

pub const FILE: &str = "mm.sqlite";
/// Days the books and the busy telemetry stay on the box. The money and lane
/// tables are kept in full; the Mac's warehouse keeps everything.
pub const KEEP_DAYS: u64 = 14;
/// The compact per-request Arcus timing rows outlive the full replies.
const TIMING_KEEP_DAYS: u64 = 90;
const BUSY: [&str; 5] = ["book_1s", "modifies", "bn_leads", "bn_sweeps", "rh_thin"];
/// Rows from before markets carried a symbol were NVDA's.
const NO_SYMBOL: &str = "NVDA";

#[derive(Clone, Copy)]
enum Ty {
    Text,
    Real,
    Int,
    Bool,
    Json,
}

/// A field of the logged JSON (a path into it) and the column it lands in.
struct Col {
    path: &'static [&'static str],
    column: &'static str,
    ty: Ty,
}

struct Table {
    name: &'static str,
    kinds: &'static [&'static str],
    /// The table has a `kind` column (it holds several kinds, or any).
    kind_column: bool,
    cols: &'static [Col],
}

macro_rules! col {
    ($c:literal, $t:ident) => {
        Col { path: &[$c], column: $c, ty: Ty::$t }
    };
    ([$($p:literal),+] => $c:literal, $t:ident) => {
        Col { path: &[$($p),+], column: $c, ty: Ty::$t }
    };
}

const TABLES: &[Table] = &[
    Table { name: "arcus_fills", kinds: &["arcus_fill"], kind_column: false, cols: &[
        col!("trade_id", Text), col!("order_id", Text), col!("client_id", Text), col!("signed_qty", Real),
        col!("price", Real), col!("fee", Real), col!("role", Text), col!("created_us", Int), col!("lead_bps", Real),
        col!("bn_bid", Real), col!("bn_ask", Real), col!("bn_bid_size", Real), col!("bn_ask_size", Real),
        col!("bn_age_ms", Int)] },
    Table { name: "rh_trades", kinds: &["rh_trade"], kind_column: false, cols: &[
        col!("trade_id", Text), col!("signed_qty", Real), col!("price", Real), col!("maker", Bool), col!("tx_hash", Text)] },
    Table { name: "hedges", kinds: &["hedge_sent"], kind_column: false, cols: &[
        col!(["id"] => "hedge_id", Int), col!("signed_qty", Real), col!("price", Real)] },
    Table { name: "orders", kinds: &["order"], kind_column: false, cols: &[
        col!("client_id", Text), col!("side", Text), col!(["role", "kind"] => "role", Text),
        col!(["role", "pct"] => "tier_pct", Real), col!("price", Real), col!("qty", Real), col!("ioc", Bool),
        col!("reduce_only", Bool)] },
    Table { name: "rh_funding_marks", kinds: &["rh_funding_mark"], kind_column: false, cols: &[
        col!(["at_ms"] => "hour_ms", Int), col!("pos", Real), col!("px", Real)] },
    Table { name: "params_changes", kinds: &["params"], kind_column: false, cols: &[col!("params", Json)] },
    Table { name: "lane_events", kinds: &["arm", "disarm", "halt", "flatten", "unhedged"], kind_column: true, cols: &[col!("reason", Text)] },
    Table { name: "modifies", kinds: &["modify"], kind_column: false, cols: &[
        col!("client_id", Text), col!("side", Text), col!(["from"] => "from_price", Real), col!("price", Real),
        col!("against_us", Bool), col!("lead_bps", Real), col!("bn_mid", Real)] },
    Table { name: "bn_leads", kinds: &["bn_lead"], kind_column: false, cols: &[
        col!("side", Text), col!("on", Bool), col!("lead_bps", Real), col!("bn_bid", Real), col!("bn_ask", Real),
        col!("rh_bid", Real), col!("rh_ask", Real)] },
    Table { name: "bn_sweeps", kinds: &["bn_sweep"], kind_column: false, cols: &[
        col!("side", Text), col!("price", Real), col!("qty", Real), col!(["t_ms"] => "bn_ts_ms", Int), col!("lead_bps", Real)] },
    Table { name: "rh_thin", kinds: &["rh_thin"], kind_column: false, cols: &[
        col!("side", Text), col!("on", Bool), col!("depth_mult", Real), col!("rh_bid", Real), col!("rh_ask", Real),
        col!("anchor_bid", Real), col!("anchor_ask", Real)] },
];
const OTHER: Table = Table { name: "other_events", kinds: &[], kind_column: true, cols: &[] };

fn table_for(kind: &str) -> &'static Table {
    TABLES.iter().find(|t| t.kinds.contains(&kind)).unwrap_or(&OTHER)
}

fn get<'a>(v: &'a Value, path: &[&str]) -> &'a Value {
    path.iter().fold(v, |v, k| &v[*k])
}

fn remove(v: &mut Value, path: &[&str]) {
    let Some((last, parents)) = path.split_last() else { return };
    let mut at = v;
    for k in parents {
        match at.get_mut(*k) {
            Some(next) => at = next,
            None => return,
        }
    }
    if let Some(o) = at.as_object_mut() {
        o.remove(*last);
    }
}

fn set(v: &mut Value, path: &[&str], value: Value) {
    let Some((last, parents)) = path.split_last() else { return };
    let mut at = v;
    for k in parents {
        if !at[*k].is_object() {
            at[*k] = json!({});
        }
        at = &mut at[*k];
    }
    at[*last] = value;
}

/// Drops objects left empty once their mapped leaves are taken out.
fn drop_empty(v: &mut Value) {
    if let Some(o) = v.as_object_mut() {
        o.values_mut().for_each(drop_empty);
        o.retain(|_, x| !x.as_object().is_some_and(Map::is_empty));
    }
}

/// `b`'s fields laid over `a`, objects merged key by key.
fn merge(a: &mut Value, b: Value) {
    match (a.as_object_mut(), b) {
        (Some(ao), Value::Object(bo)) => {
            for (k, v) in bo {
                match ao.get_mut(&k) {
                    Some(x) if x.is_object() && v.is_object() => merge(x, v),
                    _ => {
                        ao.insert(k, v);
                    }
                }
            }
        }
        (_, b) => *a = b,
    }
}

fn to_sql(ty: Ty, v: &Value) -> Option<Sql> {
    match ty {
        Ty::Text => v.as_str().map(|s| Sql::Text(s.to_owned())),
        Ty::Real => v.as_f64().filter(|x| x.is_finite()).map(Sql::Real),
        Ty::Int => v.as_i64().map(Sql::Integer),
        Ty::Bool => v.as_bool().map(|b| Sql::Integer(b.into())),
        Ty::Json => (!v.is_null()).then(|| Sql::Text(v.to_string())),
    }
}

fn to_json(ty: Ty, v: Sql) -> Option<Value> {
    match (ty, v) {
        (_, Sql::Null) => None,
        (Ty::Bool, Sql::Integer(i)) => Some(json!(i != 0)),
        (Ty::Json, Sql::Text(s)) => serde_json::from_str(&s).ok(),
        (_, Sql::Integer(i)) => Some(json!(i)),
        (_, Sql::Real(x)) => Some(json!(x)),
        (_, Sql::Text(s)) => Some(json!(s)),
        (_, Sql::Blob(_)) => None,
    }
}

/// An event's column values and what is left of it for `extra`.
fn split(t: &Table, event: &Value) -> (Vec<Sql>, Option<String>) {
    let mut rest = event.clone();
    for k in ["kind", "ts", "symbol"] {
        remove(&mut rest, &[k]);
    }
    let values = t.cols.iter().map(|c| {
        let v = get(event, c.path);
        let bound = to_sql(c.ty, v);
        if bound.is_some() || v.is_null() {
            remove(&mut rest, c.path);
        }
        bound.unwrap_or(Sql::Null)
    }).collect();
    drop_empty(&mut rest);
    let extra = rest.as_object().is_none_or(|o| !o.is_empty()).then(|| rest.to_string());
    (values, extra)
}

fn insert_event(tx: &Transaction, ts_ms: u64, event: &Value) -> rusqlite::Result<()> {
    let kind = event["kind"].as_str().unwrap_or("");
    let t = table_for(kind);
    let (values, extra) = split(t, event);
    let symbol = event["symbol"].as_str().unwrap_or(NO_SYMBOL);
    let mut names = vec!["ts_ms", "symbol"];
    let mut row = vec![Sql::Integer(ts_ms as i64), Sql::Text(symbol.to_owned())];
    if t.kind_column {
        names.push("kind");
        row.push(Sql::Text(kind.to_owned()));
    }
    names.extend(t.cols.iter().map(|c| c.column));
    row.extend(values);
    names.push("extra");
    row.push(extra.map_or(Sql::Null, Sql::Text));
    let columns: Vec<String> = names.iter().map(|n| format!("\"{n}\"")).collect();
    let marks: Vec<String> = (1..=row.len()).map(|i| format!("?{i}")).collect();
    let sql = format!("INSERT INTO {} ({}) VALUES ({})", t.name, columns.join(", "), marks.join(", "));
    tx.prepare_cached(&sql)?.execute(params_from_iter(row))?;
    Ok(())
}

fn insert_book(tx: &Transaction, symbol: &str, row: &Row) -> rusqlite::Result<()> {
    let [a, b, c, d, e, f, g] = row.refs.fields();
    tx.prepare_cached("INSERT OR REPLACE INTO book_1s VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)")?
        .execute(params![row.ts_ms as i64, symbol, row.arcus_bid, row.arcus_ask, row.rh_bid, row.rh_ask, a, b, c, d, e, f, g])?;
    Ok(())
}

fn prune_before(tx: &Transaction, now_ms: u64) -> rusqlite::Result<()> {
    let cutoff = now_ms.saturating_sub(KEEP_DAYS * 86_400_000) as i64;
    for t in BUSY {
        tx.execute(&format!("DELETE FROM {t} WHERE ts_ms < ?1"), [cutoff])?;
    }
    let timing_cutoff = now_ms.saturating_sub(TIMING_KEEP_DAYS * 86_400_000) as i64;
    tx.execute("DELETE FROM other_events WHERE (kind IN ('arcus_place_reply', 'arcus_cancel', 'arcus_cancel_reply') \
        AND ts_ms < ?1) OR (kind = 'arcus_timing' AND ts_ms < ?2)", [cutoff, timing_cutoff])?;
    Ok(())
}

/// One table's rows in logged-JSON shape, oldest id first, as (ts_ms, event).
fn read_table(conn: &Connection, t: &Table, kind: Option<&str>, since_ms: Option<u64>) -> rusqlite::Result<Vec<(u64, Value)>> {
    let mut cols = vec!["ts_ms".to_owned(), "symbol".to_owned(), if t.kind_column { "kind".into() } else { "NULL".into() }];
    cols.extend(t.cols.iter().map(|c| format!("\"{}\"", c.column)));
    cols.push("extra".into());
    let mut sql = format!("SELECT {} FROM {} WHERE ts_ms >= ?1", cols.join(", "), t.name);
    if kind.is_some() && t.kind_column {
        sql.push_str(" AND kind = ?2");
    }
    sql.push_str(" ORDER BY id");
    let mut stmt = conn.prepare(&sql)?;
    let since = since_ms.unwrap_or(0) as i64;
    let map = |r: &rusqlite::Row| -> rusqlite::Result<(u64, Value)> {
        let ts: i64 = r.get(0)?;
        let symbol: String = r.get(1)?;
        let kind = r.get::<_, Option<String>>(2)?.unwrap_or_else(|| t.kinds.first().copied().unwrap_or("").to_owned());
        let mut v = json!({"kind": kind, "ts": ts as u64, "symbol": symbol});
        for (i, c) in t.cols.iter().enumerate() {
            if let Some(x) = to_json(c.ty, r.get::<_, Sql>(3 + i)?) {
                set(&mut v, c.path, x);
            }
        }
        if let Some(extra) = r.get::<_, Option<String>>(3 + t.cols.len())?.and_then(|s| serde_json::from_str(&s).ok()) {
            merge(&mut v, extra);
        }
        Ok((ts as u64, v))
    };
    let rows = match (kind, t.kind_column) {
        (Some(k), true) => stmt.query_map(params![since, k], map)?.collect(),
        _ => stmt.query_map(params![since], map)?.collect(),
    };
    rows
}

enum Msg {
    Book(String, Row),
    Event(u64, Value),
    Prune(u64),
    Flush(mpsc::Sender<()>),
}

/// Drains the channel a batch at a time, each batch one transaction.
fn writer(mut conn: Connection, rx: mpsc::Receiver<Msg>) {
    while let Ok(first) = rx.recv() {
        let tx = match conn.transaction() {
            Ok(t) => t,
            Err(e) => {
                eprintln!("arcus-mm db: {e}");
                continue;
            }
        };
        let mut acks = Vec::new();
        let mut next = Some(first);
        let mut n = 0;
        while let Some(msg) = next {
            let done = match msg {
                Msg::Book(symbol, row) => insert_book(&tx, &symbol, &row),
                Msg::Event(ts_ms, event) => insert_event(&tx, ts_ms, &event),
                Msg::Prune(now_ms) => prune_before(&tx, now_ms),
                Msg::Flush(ack) => {
                    acks.push(ack);
                    Ok(())
                }
            };
            if let Err(e) = done {
                eprintln!("arcus-mm db: {e}");
            }
            n += 1;
            next = if n < 10_000 { rx.try_recv().ok() } else { None };
        }
        if let Err(e) = tx.commit() {
            eprintln!("arcus-mm db commit: {e}");
        }
        for ack in acks {
            let _ = ack.send(());
        }
    }
}

pub struct Db {
    path: PathBuf,
    tx: Option<mpsc::Sender<Msg>>,
    writer: Option<JoinHandle<()>>,
}

impl Db {
    /// Opens (or creates) the store, lists the markets, imports the old CSV
    /// and JSONL files on the first open, and starts the writer.
    pub fn open(state_dir: &Path) -> Result<Db> {
        std::fs::create_dir_all(state_dir).context("state directory")?;
        let path = state_dir.join(FILE);
        let mut conn = Connection::open(&path).with_context(|| format!("open {}", path.display()))?;
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        anyhow::ensure!(mode.eq_ignore_ascii_case("wal"), "journal mode {mode}, not WAL");
        // WAL mode never shrinks its log on its own: cap what a checkpoint
        // leaves behind.
        conn.execute_batch("PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000; PRAGMA journal_size_limit = 16777216;")?;
        conn.execute_batch(include_str!("schema.sql")).context("schema")?;
        {
            let tx = conn.transaction()?;
            for m in &MARKETS {
                tx.execute("INSERT OR REPLACE INTO markets VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![m.symbol, m.arcus_id, m.arcus_name, m.rh_id, m.bn_symbol])?;
            }
            tx.commit()?;
        }
        import_legacy(&mut conn, state_dir)?;
        // The import is one big transaction: fold it into the file and empty the log.
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        let (tx, rx) = mpsc::channel();
        let writer = std::thread::Builder::new().name("mm-db".into()).spawn(move || writer(conn, rx))?;
        Ok(Db { path, tx: Some(tx), writer: Some(writer) })
    }

    fn send(&self, msg: Msg) {
        if let Some(tx) = &self.tx {
            if tx.send(msg).is_err() {
                eprintln!("arcus-mm db: the writer is gone");
            }
        }
    }

    /// One logged second of a market.
    pub fn book(&self, symbol: &str, row: Row) {
        self.send(Msg::Book(symbol.to_owned(), row));
    }

    /// One logged event, routed to its table by its `kind`.
    pub fn event(&self, ts_ms: u64, event: Value) {
        self.send(Msg::Event(ts_ms, event));
    }

    /// Deletes books and busy telemetry older than `KEEP_DAYS`.
    pub fn prune(&self, now_ms: u64) {
        self.send(Msg::Prune(now_ms));
    }

    /// Returns once everything sent so far is committed.
    pub fn flush(&self) {
        let (ack, done) = mpsc::channel();
        self.send(Msg::Flush(ack));
        let _ = done.recv();
    }

    fn reader(&self) -> Result<Connection> {
        self.flush();
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        Ok(Connection::open_with_flags(&self.path, flags)?)
    }

    /// A market's logged seconds at or after `since_ms`, oldest first,
    /// streamed: a replay never holds a week of them.
    pub fn each_book(&self, symbol: &str, since_ms: u64, mut f: impl FnMut(&Row)) {
        let mut read = || -> Result<()> {
            let conn = self.reader()?;
            let mut stmt = conn.prepare(
                "SELECT ts_ms, arcus_bid, arcus_ask, rh_bid, rh_ask, arcus_oracle, arcus_mark, rh_index, rh_mark, \
                 rh_premium, arcus_funding_bps_h, rh_funding_bps_h FROM book_1s WHERE symbol = ?1 AND ts_ms >= ?2 ORDER BY ts_ms")?;
            let mut rows = stmt.query(params![symbol, since_ms as i64])?;
            while let Some(r) = rows.next()? {
                let mut refs = [None; 7];
                for (i, slot) in refs.iter_mut().enumerate() {
                    *slot = r.get(5 + i)?;
                }
                f(&Row { ts_ms: r.get::<_, i64>(0)? as u64, arcus_bid: r.get(1)?, arcus_ask: r.get(2)?, rh_bid: r.get(3)?,
                    rh_ask: r.get(4)?, refs: Refs::from_fields(refs) });
            }
            Ok(())
        };
        if let Err(e) = read() {
            eprintln!("arcus-mm db: reading {symbol} books: {e:#}");
        }
    }

    /// What the start-up replay needs, oldest first: every Arcus fill, rh
    /// trade and rh funding mark, and the orders and modifies since
    /// `units_since_ms` (they spend order units).
    pub fn each_replay_event(&self, units_since_ms: u64, mut f: impl FnMut(Value)) {
        let read = || -> Result<Vec<(u64, Value)>> {
            let conn = self.reader()?;
            let mut all = Vec::new();
            for kind in ["arcus_fill", "rh_trade", "rh_funding_mark"] {
                all.extend(read_table(&conn, table_for(kind), None, None)?);
            }
            for kind in ["order", "modify"] {
                all.extend(read_table(&conn, table_for(kind), None, Some(units_since_ms))?);
            }
            all.sort_by_key(|(ts, _)| *ts);
            Ok(all)
        };
        match read() {
            Ok(all) => all.into_iter().for_each(|(_, v)| f(v)),
            Err(e) => eprintln!("arcus-mm db: reading the replay: {e:#}"),
        }
    }

    /// Every row of one kind, in logged-JSON shape, oldest first.
    #[cfg(test)]
    pub fn rows(&self, kind: &str) -> Vec<Value> {
        let conn = self.reader().unwrap();
        read_table(&conn, table_for(kind), Some(kind), None).unwrap().into_iter().map(|(_, v)| v).collect()
    }
}

impl Drop for Db {
    /// Lets the writer commit what is queued before the process goes.
    fn drop(&mut self) {
        self.tx.take();
        if let Some(w) = self.writer.take() {
            let _ = w.join();
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Makes the next import on this thread fail after its book rows.
    static FAIL_IMPORT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The basis CSVs and JSONL ledger from before the store, once: one
/// transaction holding every row and the `meta` row that says it ran, so a
/// failed import leaves nothing and the next open tries again. The files stay
/// where they are.
fn import_legacy(conn: &mut Connection, state_dir: &Path) -> Result<()> {
    let done: bool = conn.query_row("SELECT EXISTS (SELECT 1 FROM meta WHERE key = 'legacy_import')", [], |r| r.get(0))?;
    if done {
        return Ok(());
    }
    let tx = conn.transaction()?;
    let mut failed: Option<rusqlite::Error> = None;
    let (mut books, mut events) = (0_u64, 0_u64);
    let basis = BasisLog::new(state_dir);
    let mut symbols: Vec<String> = std::fs::read_dir(state_dir.join("basis")).into_iter().flatten().flatten()
        .filter(|e| e.path().is_dir()).filter_map(|e| e.file_name().into_string().ok()).collect();
    symbols.sort();
    for symbol in &symbols {
        basis.each(symbol, 0, |row| match insert_book(&tx, symbol, row) {
            Ok(()) => books += 1,
            Err(e) => {
                failed.get_or_insert(e);
            }
        });
    }
    #[cfg(test)]
    anyhow::ensure!(!FAIL_IMPORT.with(|f| f.get()), "import failed on purpose");
    Ledger::new(state_dir).each(|event| match insert_event(&tx, event["ts"].as_u64().unwrap_or(0), &event) {
        Ok(()) => events += 1,
        Err(e) => {
            failed.get_or_insert(e);
        }
    });
    if let Some(e) = failed {
        return Err(e).context("importing the old basis and ledger files");
    }
    tx.execute("INSERT INTO meta VALUES ('legacy_import', ?1)", [json!({"books": books, "events": events}).to_string()])?;
    tx.commit()?;
    if books + events > 0 {
        eprintln!("arcus-mm db: imported {books} basis rows and {events} ledger rows");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mm::{ladder::Touch, store::Refs};
    use serde_json::json;

    const T: u64 = 1_795_097_000_000;

    fn touch(bid: f64, ask: f64) -> Touch {
        Touch { bid, ask, bid_size: 1.0, ask_size: 1.0 }
    }

    /// One row of each kind, as the engine logs it.
    fn every_kind() -> Vec<Value> {
        vec![
            json!({"kind": "arcus_fill", "symbol": "SPY", "trade_id": "1001", "order_id": "ord1", "client_id": "q1-1",
                "signed_qty": 0.02, "price": 747.1, "fee": 0.0, "role": "MAKER", "created_us": 1_795_097_000_000_123_u64,
                "lead_bps": -0.4, "bn_bid": 747.0, "bn_ask": 747.1, "bn_bid_size": 3.0, "bn_ask_size": 2.0, "bn_age_ms": 12}),
            json!({"kind": "rh_trade", "symbol": "SPY", "trade_id": "2001", "signed_qty": -0.02, "price": 747.4, "maker": false, "tx_hash": "tx1"}),
            json!({"kind": "hedge_sent", "symbol": "SPY", "id": 5, "signed_qty": -0.02, "price": 747.3}),
            json!({"kind": "order", "symbol": "NVDA", "client_id": "q2-1", "side": "bid", "role": {"kind": "entry", "pct": 80.0},
                "price": 153.1, "qty": 0.08, "ioc": false, "reduce_only": false}),
            json!({"kind": "order", "symbol": "NVDA", "client_id": "q2-2", "side": "ask", "role": {"kind": "exit"},
                "price": 153.3, "qty": 0.08, "ioc": true, "reduce_only": true}),
            json!({"kind": "modify", "symbol": "NVDA", "client_id": "q2-1", "side": "bid", "from": 153.1, "price": 153.12,
                "against_us": true, "lead_bps": 0.6, "bn_mid": 153.4}),
            json!({"kind": "bn_lead", "symbol": "NVDA", "side": "ask", "on": true, "lead_bps": 1.3, "bn_bid": 160.08,
                "bn_ask": 160.09, "rh_bid": 160.04, "rh_ask": 160.05}),
            json!({"kind": "bn_sweep", "symbol": "NVDA", "side": "bid", "price": 160.05, "qty": 1.77, "t_ms": 1_794_685_235_040_u64, "lead_bps": -0.34}),
            json!({"kind": "rh_thin", "symbol": "NVDA", "side": "bid", "on": true, "depth_mult": 2.0, "rh_bid": 160.0,
                "rh_ask": 160.1, "anchor_bid": 159.98, "anchor_ask": 160.12}),
            json!({"kind": "rh_funding_mark", "symbol": "SPY", "at_ms": 1_795_096_800_000_u64, "pos": -0.054, "px": 738.6}),
            json!({"kind": "params", "symbol": "SPY", "params": {"exit_pct": 50.0, "tiers": [{"pct": 90.0, "size_usd": 12.0, "buy": true, "sell": true}]}}),
            json!({"kind": "arm", "symbol": "SPY"}),
            json!({"kind": "disarm", "symbol": "SPY"}),
            json!({"kind": "halt", "symbol": "SPY", "reason": "unhedged -0.7872 NVDA for over 10s"}),
            json!({"kind": "flatten", "symbol": "SPY"}),
        ]
    }

    /// The state directory as the old maker left it: a 5-column and a
    /// 12-column basis row, and three ledger lines, one without a symbol.
    fn legacy(dir: &std::path::Path) {
        std::fs::create_dir_all(dir.join("basis/NVDA")).unwrap();
        std::fs::write(dir.join("basis/NVDA/2026-11-14.csv"),
            format!("{T},160,160.1,160.2,160.3\n{},160,160.1,160.2,160.3,159.9,160.05,160.1,160.25,-0.001,0.06,0.4\n", T + 1000)).unwrap();
        std::fs::create_dir_all(dir.join("ledger")).unwrap();
        let lines = [json!({"kind": "arcus_fill", "trade_id": "1", "signed_qty": 0.1, "price": 160.0, "fee": 0.01, "ts": T}),
            json!({"kind": "rh_trade", "symbol": "SPY", "trade_id": "2", "signed_qty": -0.1, "price": 747.0, "ts": T + 1}),
            json!({"kind": "bn_lead", "symbol": "NVDA", "on": true, "ts": T + 2})];
        std::fs::write(dir.join("ledger/2026-11-14.jsonl"), lines.iter().map(|l| format!("{l}\n")).collect::<String>()).unwrap();
    }

    fn event_count(db: &Db) -> usize {
        ["arcus_fill", "rh_trade", "bn_lead"].iter().map(|k| db.rows(k).len()).sum()
    }

    fn book_count(db: &Db) -> usize {
        let mut n = 0;
        db.each_book("NVDA", 0, |_| n += 1);
        n
    }

    #[test]
    fn first_open_imports_csv_rows_of_both_widths_and_every_ledger_line() {
        let dir = tempfile::tempdir().unwrap();
        legacy(dir.path());
        let db = Db::open(dir.path()).unwrap();
        let mut rows = Vec::new();
        db.each_book("NVDA", 0, |r| rows.push(*r));
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].refs, rows[1].refs.rh_funding), (Refs::default(), Some(0.4)));
        assert_eq!(db.rows("arcus_fill")[0]["symbol"], "NVDA", "a row without a symbol was NVDA's");
        assert_eq!(db.rows("arcus_fill")[0]["ts"], T);
        assert_eq!(event_count(&db), 3);
    }

    #[test]
    fn a_second_open_imports_nothing() {
        let dir = tempfile::tempdir().unwrap();
        legacy(dir.path());
        drop(Db::open(dir.path()).unwrap());
        let mut more = std::fs::OpenOptions::new().append(true).open(dir.path().join("ledger/2026-11-14.jsonl")).unwrap();
        std::io::Write::write_all(&mut more, b"{\"kind\": \"bn_lead\", \"ts\": 5}\n").unwrap();
        let db = Db::open(dir.path()).unwrap();
        assert_eq!((event_count(&db), book_count(&db)), (3, 2));
    }

    #[test]
    fn an_import_that_fails_leaves_no_rows() {
        let dir = tempfile::tempdir().unwrap();
        legacy(dir.path());
        FAIL_IMPORT.with(|f| f.set(true));
        assert!(Db::open(dir.path()).is_err());
        FAIL_IMPORT.with(|f| f.set(false));
        let db = Db::open(dir.path()).unwrap();
        assert_eq!((event_count(&db), book_count(&db)), (3, 2), "imported once, whole");
    }

    #[test]
    fn a_big_import_leaves_no_big_write_ahead_log() {
        // 11-19: the box's 1M-row import left a 147 MB mm.sqlite-wal that WAL
        // mode never shrinks on its own.
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("basis/NVDA")).unwrap();
        let rows: String = (0..20_000).map(|i| format!("{},160,160.1,160.2,160.3\n", T + i * 1000)).collect();
        std::fs::write(dir.path().join("basis/NVDA/2026-11-14.csv"), rows).unwrap();
        let db = Db::open(dir.path()).unwrap();
        let wal = std::fs::metadata(dir.path().join("mm.sqlite-wal")).map(|m| m.len()).unwrap_or(0);
        assert!(wal < 1_000_000, "wal {wal} bytes");
        assert_eq!(book_count(&db), 20_000);
    }

    #[test]
    fn every_kind_round_trips_in_ledger_shape() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        for (i, e) in every_kind().into_iter().enumerate() {
            db.event(T + i as u64, e);
        }
        for (i, mut e) in every_kind().into_iter().enumerate() {
            let kind = e["kind"].as_str().unwrap().to_owned();
            e["ts"] = json!(T + i as u64);
            let rows = db.rows(&kind);
            assert!(rows.contains(&e), "{kind}: {rows:?} lacks {e}");
        }
        assert_eq!(db.rows("order").len(), 2);
    }

    #[test]
    fn an_unmapped_field_and_an_unknown_kind_survive() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.event(T, json!({"kind": "arcus_fill", "symbol": "SPY", "trade_id": "1", "new_field": 3, "role": {"odd": true}}));
        db.event(T + 1, json!({"kind": "mystery", "symbol": "SPY", "x": 1}));
        // A legacy row with no symbol was NVDA's; a null field reads back absent.
        db.event(T + 2, json!({"kind": "rh_trade", "trade_id": "2", "maker": null}));
        assert_eq!(db.rows("arcus_fill"), [json!({"kind": "arcus_fill", "symbol": "SPY", "ts": T, "trade_id": "1", "new_field": 3, "role": {"odd": true}})]);
        assert_eq!(db.rows("mystery"), [json!({"kind": "mystery", "symbol": "SPY", "ts": T + 1, "x": 1})]);
        assert_eq!(db.rows("rh_trade"), [json!({"kind": "rh_trade", "symbol": "NVDA", "ts": T + 2, "trade_id": "2"})]);
    }

    #[test]
    fn the_same_second_twice_is_one_book_row() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let refs = Refs { arcus_oracle: Some(160.0), rh_funding: Some(0.4), ..Refs::default() };
        db.book("NVDA", Row::from_books(T, touch(160.0, 160.1), touch(160.2, 160.3), refs));
        db.book("NVDA", Row::from_books(T, touch(161.0, 161.1), touch(161.2, 161.3), refs));
        db.book("SPY", Row::from_books(T, touch(747.0, 747.1), touch(747.2, 747.3), Refs::default()));
        let mut rows = Vec::new();
        db.each_book("NVDA", 0, |r| rows.push(*r));
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].ts_ms, rows[0].arcus_bid, rows[0].rh_ask, rows[0].refs), (T, 161.0, 161.3, refs));
    }

    #[test]
    fn prune_drops_old_busy_rows_and_keeps_money_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let old = T - 15 * 86_400_000;
        db.book("NVDA", Row::from_books(old, touch(160.0, 160.1), touch(160.2, 160.3), Refs::default()));
        db.book("NVDA", Row::from_books(T, touch(160.0, 160.1), touch(160.2, 160.3), Refs::default()));
        db.event(old, json!({"kind": "bn_lead", "symbol": "NVDA", "on": true}));
        db.event(old, json!({"kind": "arcus_fill", "symbol": "NVDA", "trade_id": "9"}));
        db.prune(T);
        let mut books = Vec::new();
        db.each_book("NVDA", 0, |r| books.push(r.ts_ms));
        assert_eq!(books, [T]);
        assert!(db.rows("bn_lead").is_empty());
        assert_eq!(db.rows("arcus_fill").len(), 1);
    }

    #[test]
    fn prune_drops_old_order_replies_and_cancel_records() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let old = T - 15 * 86_400_000;
        for kind in ["arcus_place_reply", "arcus_cancel", "arcus_cancel_reply"] {
            db.event(old, json!({"kind": kind, "symbol": "NVDA", "client_id": "old"}));
            db.event(T, json!({"kind": kind, "symbol": "NVDA", "client_id": "new"}));
        }
        db.event(old, json!({"kind": "hedge_dropped", "symbol": "NVDA", "id": 29}));
        db.prune(T);
        for kind in ["arcus_place_reply", "arcus_cancel", "arcus_cancel_reply"] {
            let left: Vec<Value> = db.rows(kind).into_iter().map(|r| r["client_id"].clone()).collect();
            assert_eq!(left, [json!("new")], "{kind}");
        }
        assert_eq!(db.rows("hedge_dropped").len(), 1, "a dropped hedge is kept");
    }

    #[test]
    fn replay_events_come_in_time_order_with_old_orders_left_out() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.event(T + 3, json!({"kind": "rh_trade", "symbol": "SPY", "trade_id": "2"}));
        db.event(T + 1, json!({"kind": "arcus_fill", "symbol": "SPY", "trade_id": "1"}));
        db.event(T - 3_700_000, json!({"kind": "order", "symbol": "SPY", "client_id": "old"}));
        db.event(T - 60_000, json!({"kind": "modify", "symbol": "SPY"}));
        db.event(T - 86_400_000, json!({"kind": "rh_funding_mark", "symbol": "SPY", "at_ms": T - 86_400_000}));
        db.event(T, json!({"kind": "bn_lead", "symbol": "SPY"}));
        let mut got = Vec::new();
        db.each_replay_event(T - 3_600_000, |e| got.push((e["kind"].as_str().unwrap().to_owned(), e["ts"].as_u64().unwrap())));
        assert_eq!(got, [("rh_funding_mark".into(), T - 86_400_000), ("modify".into(), T - 60_000),
            ("arcus_fill".into(), T + 1), ("rh_trade".into(), T + 3)]);
    }

    #[test]
    fn arcus_request_timings_are_kept_90_days() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        for (age_days, id) in [(91, "old"), (15, "kept")] {
            db.event(T - age_days * 86_400_000, json!({"kind": "arcus_timing", "symbol": "NVDA", "client_id": id}));
        }
        db.prune(T);
        let left: Vec<Value> = db.rows("arcus_timing").into_iter().map(|r| r["client_id"].clone()).collect();
        assert_eq!(left, [json!("kept")]);
    }
}
