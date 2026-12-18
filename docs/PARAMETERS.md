# Parameter Reference

Per-market `Params` (`src/mm/ladder.rs`), persisted in `<DATA_DIR>/params.json` keyed by symbol and editable live from the `/arcus/` UI or `POST /arcus/api/params`.

## Band & Ladder

| Field | Default | Range / Values | Effect |
|---|---|---|---|
| `halflife_s` | `14400` | `3600`, `14400`, `28800`, `86400`, `259200` | EWP band decay half-life in seconds (`1h`, `4h`, `8h`, `1d`, `3d`). |
| `tiers` | `[{pct: 90, size_usd: 12, buy: true, sell: true}]` | 1–4 items; `pct` in `[50, 100)`, `size_usd` in `[$10, $2000]` | Entry percentile tiers. `max_position_usd` is split evenly across each side's enabled tiers. |
| `exit_pct` | `50.0` | `1`–`99` | Opposite-tail percentile target for reduce-only closes. |
| `max_position_usd` | `40.0` | `$10`–`$20,000` | Per-market absolute inventory cap on Arcus. Over-cap arms in `exit_only`. |
| `depth_mult` | `0.0` | `0`–`20` | Price basis from rh's top-10 depth at `depth_mult × max_clip`; holds entries if rh depth is thinner. `0` = raw touch. |

## Quoting & Credit Hygiene

| Field | Default | Range | Effect |
|---|---|---|---|
| `requote_bps` | `1.5` | `0.3`–`50` | Minimum price drift (bps) before replacing a resting quote. |
| `min_requote_ms` | `1000` | `200`–`60000` ms | Minimum interval between non-retreat quote modifications. |
| `toward_hold_ms` | `500` | `0`–`10000` ms | Delay before improving a quote toward the touch (adverse retreats are immediate). |
| `retreat_bps` | `10.0` | `0`–`50` | Extra bps pushed away on an adverse move so one update clears fast moves. |
| `calm_pullback_bps` | `0.0` | `0`–`5` | Deadband for non-urgent pull-backs (avoids locking the modify slot on 1-tick noise). `0` = off. |
| `retreat_cancel` | `false` | bool | When `order_budget >= 50,000`, retreat by cancelling and reposting instead of modifying. |
| `maker_buy` | `true` | bool | Allow resting buy orders (entries and closes) on Arcus. |
| `maker_sell` | `true` | bool | Allow resting sell orders (entries and closes) on Arcus. |

## Taker & Auto Maker

| Field | Default | Range | Effect |
|---|---|---|---|
| `taker_only` | `false` | bool | Rest nothing on Arcus; execute entries and closes solely via IOC past `take_bps`. Mutually exclusive with `auto_maker`. |
| `take_bps` | `2.25` | `0`–`50` | Total bps past the band level required for `taker_only` / `auto_maker` IOCs (includes Arcus taker fee). |
| `auto_maker` | `false` | bool | Use `taker_only` IOC rules and rest maker quotes only near Arcus's best external price. |
| `auto_maker_post_bps` | `1.0` | `0`–`50` | Post resting quote when EWP price is within this many bps of Arcus's best external price (`< auto_maker_pull_bps`). |
| `auto_maker_pull_bps` | `2.0` | `0`–`50` | Pull resting quote when EWP price moves farther than this from Arcus's best external price. |
| `take_open` | `false` | bool | Allow IOC entries in resting-maker mode when Arcus crosses the entry tier by `take_open_extra_bps`. |
| `take_open_extra_bps` | `1.0` | `-5`–`50` | Extra bps past the entry tier required for `take_open` IOCs. |
| `take_close` | `true` | bool | Allow IOC closes in resting-maker mode when Arcus crosses `exit_pct` by `take_close_extra_bps`. |
| `take_close_extra_bps` | `0.0` | `-5`–`50` | Extra bps past `exit_pct` required for `take_close` IOCs. |
| `take_persistence` | `false` | bool | Require strategy IOCs to stay continuously executable for 2 s (`>= 8` samples at 200 ms) before firing. |
| `oracle_stall_move_bps` | `0.0` | `>= 0` | Pause strategy IOCs if Arcus oracle is unchanged for 5 s while rh or Binance moved this many bps (`0` = off). |

## Binance Lead & Pickoff Defense

| Field | Default | Range | Effect |
|---|---|---|---|
| `bn_lead` | `true` | bool | Reprice endangered quotes ahead of rh using Binance USD-M lead. |
| `bn_smooth` | `true` | bool | Continuous lead carry with exponential release instead of binary step trigger. |
| `bn_trigger_bps` | `1.0` | `0.3`–`20` | Lead threshold (bps) where step triggers or `bn_extra_bps` ramps to full weight. |
| `bn_extra_bps` | `1.0` | `0`–`20` | Additional protective push (bps) applied on top of the Binance lead. |
| `bn_halflife_s` | `60` | `10`–`3600` s | EWMA half-life for the baseline `rh - Binance` gap. |
| `bn_release_ms` | `1000` | `0`–`10000` ms | Half-life for easing smooth lead/speed pushes back toward zero. |
| `bn_min_budget` | `5000.0` | `1000`–`1000000` | Pause Binance lead/speed repricing when `order_budget` drops below this floor. |
| `bn_speed_bps` | `0.0` | `0`–`20` | Fast-move burst trigger (`0` = off) when Binance mid moves this far inside `bn_speed_ms`. |
| `bn_speed_ms` | `25` | `5`–`1000` ms | Lookback window for `bn_speed_bps`. |
| `guard_keep` | `false` | bool | Evaluate `auto_maker` post/pull against the raw band price so lead pushes modify instead of pulling. |
| `bn_lead_required` | `false` | bool | Hold Arcus quoting/taking while `bn_lead` is enabled and the Binance feed is cold or stale. |

## Reference-Gap Funding Filter

| Field | Default | Range | Effect |
|---|---|---|---|
| `ref_gap_filter` | `false` | bool | Gate entries on 30 m implied funding differential (`ask >= min`, `bid <= -min`; cold gap blocks entries). |
| `ref_gap_min` | `0.1` | `-5`–`5` bp/h | Minimum favorable implied funding gap during RTH (`!isOutsideRth`). |
| `ref_gap_min_off_hours` | `-0.2` | `-5`–`5` bp/h | Minimum favorable implied funding gap outside RTH. |
| `ref_gap_hold` | `false` | bool | Defer band closes while the open position earns at least `ref_gap_hold_min` bp/h. |
| `ref_gap_hold_min` | `0.2` | `0`–`5` bp/h | Minimum favorable gap required to hold a position past an exit signal. |

## Session, Latency & Hedge Controls

| Field | Default | Range | Effect |
|---|---|---|---|
| `stale_ms` | `3000` | `500`–`30000` ms | Maximum feed age before quoting/taking stops. |
| `max_unhedged_s` | `10.0` | `2`–`120` s | Halt market if a net delta persists unhedged longer than this. |
| `open_pause_min` | `0` | `0`–`120` min | Pause Arcus quoting/taking during `09:25`–`09:30 + N` NY and `15:49:30`–`15:52:00` NY MOC window. |
| `arcus_max_rtt_ms` | `40` | `0`–`5000` ms | Pause Arcus quoting/taking when 10 s RTT p50 hits threshold (`0` = off; 300 ms single-reply instant trip). |
| `arcus_rtt_by_action` | `false` | bool | Subtract normal action overhead (place `23 ms`, cancel `23 ms`, IOC `60 ms`) before comparing RTT to `arcus_max_rtt_ms`. |
| `hedge_slippage_bps` | `15.0` | `1`–`100` | Limit price allowance past rh's touch on hedge IOCs. |
| `hedge_overlap` | `false` | bool | Dispatch a new fill's rh hedge immediately while up to 3 total hedges are in flight. |
| `hedge_cancel_settles` | `false` | bool | Re-hedge immediately when rh's order stream reports a hedge IOC cancelled with zero fill (up to 2 in a row). |
| `hedge_bn_lead` | `false` | bool | Widen hedge IOC limit by adverse Binance lead (capped at `+25` bps). |
