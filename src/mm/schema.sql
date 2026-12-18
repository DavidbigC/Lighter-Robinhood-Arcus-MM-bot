-- The maker's hot store (mm.sqlite). Every table leads with ts_ms (Unix ms) and
-- symbol. Event ids never repeat (AUTOINCREMENT), even after a prune empties a
-- table: the warehouse sync moves rows by id. Event tables keep any field the
-- map in db.rs does not list in `extra`
-- (JSON), so nothing the engine logs is dropped. tools/warehouse/sync.py mirrors
-- these tables into the Mac's DuckDB warehouse.

CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;

CREATE TABLE IF NOT EXISTS markets (
    symbol TEXT PRIMARY KEY, arcus_id INTEGER NOT NULL, arcus_name TEXT NOT NULL,
    rh_id INTEGER NOT NULL, bn_symbol TEXT
) STRICT;

-- One row a second per market: both venues' touches and their references.
-- Kept 14 days.
CREATE TABLE IF NOT EXISTS book_1s (
    ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    arcus_bid REAL NOT NULL, arcus_ask REAL NOT NULL, rh_bid REAL NOT NULL, rh_ask REAL NOT NULL,
    arcus_oracle REAL, arcus_mark REAL, rh_index REAL, rh_mark REAL, rh_premium REAL,
    arcus_funding_bps_h REAL, rh_funding_bps_h REAL,
    PRIMARY KEY (symbol, ts_ms)
) STRICT, WITHOUT ROWID;

-- Money and lane rows: kept in full (the start-up replay reads them).
CREATE TABLE IF NOT EXISTS arcus_fills (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    trade_id TEXT, order_id TEXT, client_id TEXT, signed_qty REAL, price REAL, fee REAL, role TEXT,
    created_us INTEGER, lead_bps REAL, bn_bid REAL, bn_ask REAL, bn_bid_size REAL, bn_ask_size REAL,
    bn_age_ms INTEGER, extra TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS rh_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    trade_id TEXT, signed_qty REAL, price REAL, maker INTEGER, tx_hash TEXT, extra TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS hedges (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    hedge_id INTEGER, signed_qty REAL, price REAL, extra TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    client_id TEXT, side TEXT, role TEXT, tier_pct REAL, price REAL, qty REAL, ioc INTEGER,
    reduce_only INTEGER, extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS orders_ts ON orders (ts_ms);

CREATE TABLE IF NOT EXISTS rh_funding_marks (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    hour_ms INTEGER, pos REAL, px REAL, extra TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS params_changes (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    params TEXT, extra TEXT
) STRICT;

-- arm, disarm, halt, flatten and disarmed delta alerts.
CREATE TABLE IF NOT EXISTS lane_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    kind TEXT NOT NULL, reason TEXT, extra TEXT
) STRICT;

-- Any kind the map does not know, whole, in `extra`.
CREATE TABLE IF NOT EXISTS other_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    kind TEXT NOT NULL, extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS arcus_place_reply_ts ON other_events (ts_ms) WHERE kind = 'arcus_place_reply';

-- Busy telemetry: kept 14 days.
CREATE TABLE IF NOT EXISTS modifies (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    client_id TEXT, side TEXT, from_price REAL, price REAL, against_us INTEGER, lead_bps REAL,
    bn_mid REAL, extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS modifies_ts ON modifies (ts_ms);

CREATE TABLE IF NOT EXISTS bn_leads (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    side TEXT, "on" INTEGER, lead_bps REAL, bn_bid REAL, bn_ask REAL, rh_bid REAL, rh_ask REAL, extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS bn_leads_ts ON bn_leads (ts_ms);

CREATE TABLE IF NOT EXISTS bn_sweeps (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    side TEXT, price REAL, qty REAL, bn_ts_ms INTEGER, lead_bps REAL, extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS bn_sweeps_ts ON bn_sweeps (ts_ms);

CREATE TABLE IF NOT EXISTS rh_thin (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL,
    side TEXT, "on" INTEGER, depth_mult REAL, rh_bid REAL, rh_ask REAL, anchor_bid REAL, anchor_ask REAL,
    extra TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS rh_thin_ts ON rh_thin (ts_ms);

-- The spread report reads a recent window for one lane and looks up each order.
CREATE INDEX IF NOT EXISTS arcus_fills_report ON arcus_fills (symbol, ts_ms);
CREATE INDEX IF NOT EXISTS rh_trades_report ON rh_trades (symbol, ts_ms);
CREATE INDEX IF NOT EXISTS hedges_report ON hedges (symbol, ts_ms);
CREATE INDEX IF NOT EXISTS hedge_ack_report ON other_events (symbol, ts_ms) WHERE kind = 'hedge_ack';
CREATE INDEX IF NOT EXISTS orders_client ON orders (symbol, client_id, ts_ms);
CREATE INDEX IF NOT EXISTS modifies_client ON modifies (symbol, client_id, ts_ms);
