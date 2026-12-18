# Lighter Robinhood <> Arcus MM bot

Post-only market maker on **Arcus** (`api.arcus.xyz`) hedged immediately via IOC takers on **Robinhood Lighter** (`api.rh.lighter.xyz`), across 12 US equity/ETF/commodity perpetuals (`NVDA`, `SPY`, `QQQ`, `AAPL`, `GOOGL`, `AMZN`, `AMD`, `SPCX`, `MU`, `CRCL`, `USO`, `TSLA`).

Built as a single Rust binary (`arcus-mm`) with an embedded web console (`/arcus/`), SQLite persistence, and Binance USD-M lead feeds.

---

## Architecture & Key Design Choices

- **Single-engine, multi-lane actor + serialized hedge task.** `Engine` (`src/mm/engine.rs`) owns all trading state in one Tokio task. Each of the 12 markets runs in an isolated `Lane` (its own parameters, EWP band, resting orders, position cap, P&L, halt state, and dead man's switch). All Robinhood Lighter orders and leverage updates funnel sequentially through a dedicated hedge task because Lighter nonces are strictly per-API-key-slot — serializing sends prevents nonce collisions across simultaneously filling markets.
- **Fill-to-position sync before requoting.** Private `positions` updates can lag `orders` fill frames by a few milliseconds. Requoting immediately after a close fill before the position frame arrives causes a second close to flip the position. The engine tracks fill deltas against `positions` sequence numbers and blocks new places/takes until the position catches up (re-reading REST after 2 s if still out of sync). Closes are also sent `reduce_only = true`.
- **Execution latency path.**
  - **Arcus:** Optional dedicated, idle-pinged HTTP/2 client for order/modify/cancel requests (`ARCUS_ORDERS_HTTP2=on`) so large REST reads never head-of-line-block order updates, while keeping reads on HTTP/1.1.
  - **Robinhood Lighter:** Background pool of precomputed Schnorr nonce points (`src/lighter/mod.rs`) paired with a warm `wss://api.rh.lighter.xyz/stream` (`jsonapi/sendtx`) connection and automatic REST fallback using identical signed bytes.
  - **Allocator:** Global `mimalloc` allocator (`src/main.rs`) because musl's default allocator retains freed arenas across repeated JSON snapshot rebuilds.
- **Auto-enforced max leverage on Lighter.** Lighter defaults new markets to 2x (50% IMF). The engine reads account leverage settings and submits `update_leverage` to each market's minimum initial margin fraction before allowing `arm`.

---

## EWP (Exponentially Weighted Percentile) Band & Ladder

### Basis & Executable Pricing
Basis is measured in bps relative to the executable Robinhood Lighter hedge price:

$$\text{basis}_{\text{bps}} = \left(\frac{\text{Arcus}}{\text{rh}} - 1\right) \times 10^4$$

Bids price off `rh.bid` (hedged by selling rh's bid); asks price off `rh.ask` (hedged by buying rh's ask). When `depth_mult > 0`, `rh` is anchored at the worst price level in rh's top-10 book needed to fill `depth_mult × max_clip` shares, holding entries on a side that lacks depth (`src/mm/ladder.rs`).

### Why an Exp-Inflated Histogram (`src/mm/band.rs`)
Streaming quantile SGD collapses toward spot when the basis is strongly autocorrelated. Instead, `EwHistogram` maintains fixed `0.25` bps bins across `[-150, +150]` bps with a `600`-sample (10 min at 1 Hz) warmup:

- Five memory horizons run in parallel: `1h` (`3600`), `4h` (`14400`), `8h` (`28800`), `1d` (`86400`), `3d` (`259200`).
- Updates are $O(1)$ via exponential weight inflation: a sample at time $t$ adds $w = e^{\lambda(t - t_0)}$ (renormalized whenever $\lambda(t - t_0) > 30$).
- On startup, up to 7 days of 1 Hz rows from SQLite (`book_1s`) are replayed so bands are warm immediately.

### Tiers & Modes
- **Entry tiers (`tiers`):** 1–4 percentile levels (`pct` in `[50, 100)`), each with `size_usd` (`$10–$2,000`) and `buy`/`sell` flags. Each side splits `max_position_usd` evenly across its active tiers; tier $i$ only quotes while held side exposure is below tier $i$'s cumulative cap.
- **Exit (`exit_pct`):** Single percentile (`1–99`) used to price reduce-only closes across the opposite tail.
- **Modes (`src/mm/ladder.rs`):**
  - *Resting quotes* (default): post-only ALO quotes at the EWP tier/exit prices, plus optional `take_open` / `take_close` IOC sweeps.
  - *Auto Maker (`auto_maker`)*: runs taker-only IOC gates while resting quotes only when the EWP price is within `auto_maker_post_bps` of Arcus's best external quote on that side, pulling if it drifts past `auto_maker_pull_bps`.
  - *Taker only (`taker_only`)*: rests nothing; sends IOCs only when the book clears the band level by `take_bps` (inclusive of Arcus taker fees), optionally requiring `take_persistence` (2 s / ≥ 8 consecutive 200 ms samples).

---

## Arcus Credit (Budget) System

Arcus rate-limits accounts with **volume-earned rolling credit pools** rather than fixed per-second windows (`GET /v1/rateLimit` returns `order` and `cancel` `{used, cap}`):

- **Spending:** Every `place` or `modify` consumes `1` unit from the `order` pool. Every `cancel` and every dead-man's-switch refresh (`scheduleCancel` every 20 s) consumes `1` unit from the `cancel` pool.
- **Earning:** Filled notional replenishes the `order` pool at `1` unit per `$0.10` filled (`UNIT_USD = 0.10`; tracked over trailing 1 h in the UI as `order_units_1h`). The pools do not passively time-refill.
- **Effective budget:** Because cancel credits are scarcer and a `retreat_cancel` cycle spends both a cancel and a place, the engine computes:
  $$\text{order\_budget} = \min\left(\text{order}_{\text{left}},\ \frac{\text{cancel}_{\text{left}}}{2}\right)$$

### Automatic Credit Thresholds (`src/mm/engine.rs`)

| `order_budget` | Behavior |
|---|---|
| `>= 50,000` | Full operation. If `retreat_cancel = true`, adverse moves cancel by order ID (~27 ms engine confirmation) and repost a fresh ALO. |
| `< 50,000` (`RETREAT_CANCEL_MIN_BUDGET`) | `retreat_cancel` automatically falls back to in-place `modify` to preserve cancel credits. |
| `< bn_min_budget` (default `5,000`) | Binance lead & speed-trigger repricing stop so fast ticks cannot burn the remaining order credits. |
| `< 1,000` (`MIN_ORDER_BUDGET`) | **Global halt:** every armed market halts (`"Arcus order budget nearly used up"`). |

### Credit-Conserving Quote Hygiene
- `requote_bps` + `min_requote_ms`: minimum price move and cooldown for normal updates.
- `toward_hold_ms` (default `500` ms): delays moving a quote *toward* the touch (adverse retreats are never delayed), cutting round-trip churn on fleeting ticks.
- `calm_pullback_bps`: deadband for non-urgent pull-backs so 1-tick moves do not occupy the single in-flight `modify` slot when an adverse move arrives behind them.

---

## Pickoff Protection & Safety Guards

- **Binance Lead & Speed Guard (`src/mm/binance.rs`, `src/mm/engine.rs`):** Races `bookTicker` and `@trade` over multiple sockets pinned to distinct gateway IPs. Tracks an EWMA of the `rh - Binance` gap (`bn_halflife_s`). When Binance leads rh adversely (`bn_lead`), endangered quotes are pushed ahead by the lead plus `bn_extra_bps` (`bn_smooth` ramps smoothly and decays with `bn_release_ms`; `guard_keep` keeps resting quotes from being pulled off-book by the push alone). `bn_speed_bps` / `bn_speed_ms` triggers immediate adverse retreat on sharp Binance bursts.
- **Retreat Mechanics:** `retreat_bps` pads adverse modifies so one round trip clears a fast move; `retreat_cancel` uses cancel + repost when `order_budget >= 50,000` because Arcus `modify` acks are gateway receipts while by-id `cancel` replies come from the matching engine.
- **US Equity Auction Pauses (`open_pause_min`):** Weekday `09:25`–`09:30 + open_pause_min` NY and `15:49:30`–`15:52:00` NY MOC window pull all quotes and halt taking on Arcus while keeping Lighter hedging active. Probes (`1` minimum ALO order 2% off-book every 2 s) keep measuring Arcus latency during the open.
- **Arcus RTT Lag Breaker (`arcus_max_rtt_ms`):** Pauses Arcus quoting/taking (while Lighter hedging continues) on errors, single replies `>= 300 ms`, two consecutive replies `>= 2 × thr`, or 10 s `p50 >= thr`. HTTP `429` responses back off probing by 5 s without tripping the latency breaker. Optional `arcus_rtt_by_action` normalizes places (`-23 ms`), cancels (`-23 ms`), and IOCs (`-60 ms`) against modify latency.
- **Other Protections:** Per-market dead man's switch (`DMS_LEAD_US = 60s`, refreshed every `20s`), `max_unhedged_s` halt, `oracle_stall_move_bps` taker pause, `hedge_overlap` (up to 3 concurrent hedges), `hedge_cancel_settles` (immediate re-hedge after Lighter cancel), and `hedge_bn_lead` (extra hedge slippage room up to 25 bps).

---

## Reference-Gap Funding Filter & Hold (`src/mm/refgap.rs`)

Models hourly funding differentials (`implied Arcus rate - implied rh rate` in bp/h; positive = short Arcus / long rh earns funding) over a trailing 30-minute window (600 s warmup):

- **Arcus implied rate:** RTH (`!isOutsideRth`): `0.2438 + 0.1071 * a`; off-hours: flat `0.052` bp/h, where `a` is Arcus touch outside its oracle in bps.
- **Robinhood Lighter implied rate:** `0.0675 * r + clamp(0.04 - 0.0675 * r, -0.387, 0.387)` (`r = (mark/index - 1) * 1e4`), yielding a flat `0.04` bp/h dead zone inside roughly `[-5.1, +6.3]` bps. `USO` uses a fixed `0.04` bp/h flat rate.
- **Controls:**
  - `ref_gap_filter`: gates entries (asks require `gap >= ref_gap_min` or `ref_gap_min_off_hours` outside RTH; bids require `gap <= -min`). Exits and flattens are never gated.
  - `ref_gap_hold`: defers band-triggered closes while the open position still earns at least `ref_gap_hold_min` bp/h (bypassed if over `max_position_usd` or flattening).
  - Shadow fields (`ref_gap_bph`, `ref_gap_ok`, `ref_gap_would_hold`) are logged on fills even when switches are off.

---

## Quick Start

### 1. Credentials
Set `CREDENTIALS_DIRECTORY` to a directory containing two JSON files (`chmod 600`):

`arcus`:
```json
{
  "wallet_address": "0x...",
  "account_index": 0,
  "public_identifier": "<hex ed25519 pubkey>",
  "private_key": "<32-byte hex seed>"
}
```

`rh-lighter`:
```json
{
  "account_index": 12345,
  "api_key_index": 4,
  "public_identifier": "<hex lighter pubkey>",
  "private_key": "<40-byte hex lighter api key>"
}
```

### 2. Build & Run Locally
```sh
cargo test
cargo build --release

export CREDENTIALS_DIRECTORY=/path/to/creds
export MM_PORT=8792
export ARCUS_MM_ORIGIN=http://127.0.0.1:8792
export ARCUS_ORDERS_HTTP2=on

./target/release/arcus-mm run ./data
```
Open `http://127.0.0.1:8792/arcus/`. Every market starts **disarmed** and persists per-market settings in `./data/params.json` and history/ledger in `./data/mm.sqlite`.

### 3. Smoke Checks
Run with markets disarmed (shares the Lighter API key slot):
```sh
CREDENTIALS_DIRECTORY=/path/to/creds ./target/release/arcus-mm arcus-smoke
CREDENTIALS_DIRECTORY=/path/to/creds ./target/release/arcus-mm rh-smoke
```
Other subcommands: `modify-check`, `cancel-client-check`, `trade-check`, `trade-close`, `unwind <SYMBOL>`, `maker-check`.

---

## Production Deployment

- **Static Linux binary (from macOS):** `./scripts/build_musl.sh` (requires `zig`, `cargo-zigbuild`, `x86_64-unknown-linux-musl`).
- **Systemd + Nginx:** Templates are in [`deploy/arcus-mm.service`](deploy/arcus-mm.service) and [`deploy/nginx.conf.example`](deploy/nginx.conf.example). All `POST` routes enforce an exact `Origin` match against `ARCUS_MM_ORIGIN`, so put the console behind HTTPS + basic auth in production.

See [`docs/PARAMETERS.md`](docs/PARAMETERS.md) for the complete parameter reference.
