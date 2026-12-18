//! The trading actor. Owns every piece of trading state; the only writer.
//!
//! Every market in MARKETS trades in its own lane: its own settings, orders,
//! positions, hedge, P&L, halt and dead man's switch, started and stopped
//! one by one. The Arcus subaccount (order budget, equity), the rh account
//! (key, nonce, collateral), the feeds and the hedger switch are shared.
//!
//! Positions: Arcus from the `positions` channel (absolute, sequence-ordered)
//! and rh from `account_all` (snapshot + deduped trades), both reconciled to
//! REST when quiet. Fills feed only the ledger and P&L, never the position, so
//! one fill can never be counted twice.

use super::{
    Command, Event, HedgeOrder, MARKETS, RhLeverage, StateReads, Timing, arcus_api,
    band::{Band, HALFLIVES},
    binance,
    funding,
    ladder::{self, Params, Quote, Role, Side, Spec, Touch},
    refgap::{self, RefGap},
    live::{Depth, LivePoint, LiveTail, SpreadHistory, spread_row},
    now_ms, rh,
    db::Db,
    store::{Refs, Row, load_maintenance, load_params, save_maintenance, save_params},
};
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    time::{self, MissedTickBehavior},
};

/// How long Binance mids are kept for the speed trigger: past its widest window (1,000 ms).
const BN_MIDS_KEEP_MS: u64 = 2_000;
/// Minimum Binance mid move (in USD, 1.5 Binance ticks) required for the speed
/// trigger, so single $0.01 flickers on lower-priced tickers (e.g. NVDA) do
/// not fire when `bn_speed_bps` is tight (0.5 bps).
const BN_SPEED_MIN_MOVE: f64 = 0.015;
/// A speed push eased under this counts as gone, so a long-faded push
/// cannot move a price by a rounding hair.
const BN_SPEED_FLOOR_BPS: f64 = 0.05;

// Every refresh spends one unit of the lifetime cancel pool (40,000 to start).
const DMS_LEAD_US: u64 = 60_000_000;
const DMS_REFRESH_MS: u64 = 20_000;
/// On a transient HTTP/network error, retry the dead man's switch promptly
/// instead of waiting a full refresh interval or halting on one dropped socket.
const DMS_RETRY_MS: u64 = 1_500;
const DMS_MAX_FAILURES: u8 = 3;
const DMS_MIN_REMAINING_US: u64 = 10_000_000;
const HEDGE_SETTLE_MS: u64 = 3_000;
/// Hedges in a row that rh's order stream may settle as cancelled with
/// nothing traded (`hedge_cancel_settles`); the next miss waits for the 3 s check.
const FAST_MISSES: u32 = 2;
/// A hedge rh's price guard refused goes again after this, or sooner once
/// rh's mark or index moves: the same flat second every time, no strike.
const PRICE_GUARD_RETRY_MS: u64 = 1_000;
/// rh's mark moves about once a second (NVDA 11-23: 2,753 of 3,600 s), so a
/// move retries no sooner than this after the refusal.
const PRICE_GUARD_MIN_MS: u64 = 250;
/// Quick tries in a row before a refusal counts as an ordinary hedge error
/// again (strike, growing backoff), so a guard that never clears cannot send
/// one tx a second for ever.
const PRICE_GUARD_TRIES: u32 = 10;
/// How long our own fill may go unseen in the position before it is re-read.
const FILL_CONFIRM_MS: u64 = 2_000;
/// How long a persistent lane holds a maker fill the position has not shown.
const MAKER_FILL_GIVE_UP_MS: u64 = 10_000;
const TAKE_COOLDOWN_MS: u64 = 3_000;
const TAKE_PERSIST_MS: u64 = 2_000;
const TAKE_PERSIST_SAMPLE_MS: u64 = 200;
const TAKE_PERSIST_MIN_SAMPLES: u8 = 8;
/// Two Arcus depth intervals plus slack for a public update already in flight.
const MAKER_BOOK_SYNC_MS: u64 = 500;
const ORDER_CHECK_DELAY_MS: u64 = 8_000;
const ORDER_CHECK_INTERVAL_MS: u64 = 12_000;
const CANCEL_CHECK_DELAY_MS: u64 = 500;
/// Consecutive clean `GET /orders` status reads without seeing an
/// unconfirmed place (no `order_id` ever received) before retiring it.
const UNCONFIRMED_PLACE_MISSES: u8 = 3;
/// Minimum age (ms since `sent_ms`) before retiring an unconfirmed place
/// that never appeared in Arcus's order history.
const UNCONFIRMED_PLACE_MIN_AGE_MS: u64 = 30_000;
/// A `retreat_cancel` pull whose cancel took longer than this to resolve
/// leaves its side to the usual requote rules.
const RETREAT_REPLACE_MS: u64 = 5_000;
/// Under this many order units left (`order_budget`, which counts half the
/// cancel pool), `retreat_cancel` retreats by modify again: the cancel pool
/// is kept well clear of `bn_min_budget`, where Binance repricing stops.
const RETREAT_CANCEL_MIN_BUDGET: f64 = 50_000.0;
const CANCEL_CHECK_INTERVAL_MS: u64 = 1_000;
/// Order ids per market Arcus last reported done: minutes of quoting, where
/// the orders channel has lagged REST by 3 s at most (11-25/26).
const DONE_IDS_KEPT: usize = 256;
const ORACLE_STALL_MS: u64 = 5_000;
const MIN_ORDER_BUDGET: f64 = 1_000.0;
/// Largest order clip a tier may set.
const MAX_CLIP_USD: f64 = 2_000.0;
/// Most rh hedges one market may have in flight with `hedge_overlap`.
const MAX_FLIGHTS: usize = 3;
/// Most extra room `hedge_bn_lead` gives a hedge past `hedge_slippage_bps`.
const HEDGE_LEAD_MAX_BPS: f64 = 25.0;
/// One opening-pause probe per market this often: an order and a cancel unit each.
const PROBE_EVERY_MS: u64 = 2_000;

const PRE_OPEN_PAUSE_S: i64 = 5 * 60;
const MOC_PAUSE_START_S: i64 = 15 * 3600 + 49 * 60 + 30;
const MOC_PAUSE_END_S: i64 = 15 * 3600 + 52 * 60;
const HUNG_MODIFY_CANCEL_MS: u64 = 200;

/// Whether `now_ms` falls in the weekday US auction imbalance/open windows
/// (`09:25`–`09:30 + minutes` NY time, plus the `15:49:30`–`15:52:00` NY MOC
/// imbalance publication window). 0 minutes disables both.
fn in_opening_minutes(now_ms: u64, minutes: u32) -> bool {
    use chrono::{Datelike, TimeZone, Timelike, Weekday};
    if minutes == 0 {
        return false;
    }
    let Some(t) = chrono::Utc.timestamp_millis_opt(now_ms as i64).single() else { return false };
    let ny = t.with_timezone(&chrono_tz::America::New_York);
    if matches!(ny.weekday(), Weekday::Sat | Weekday::Sun) {
        return false;
    }
    let ny_s = i64::from(ny.num_seconds_from_midnight());
    let since_open_s = ny_s - (9 * 3600 + 30 * 60);
    (-PRE_OPEN_PAUSE_S..i64::from(minutes) * 60).contains(&since_open_s)
        || (MOC_PAUSE_START_S..MOC_PAUSE_END_S).contains(&ny_s)
}
/// Fill notional that earns one Arcus order-pool unit.
const UNIT_USD: f64 = 0.10;
const FLATTEN_SLIP_BPS: f64 = 20.0;
/// Oracle, index and mark prices are step functions pushed on change, so a
/// value stands until replaced; only one this old means a dead stream.
const REF_MAX_AGE_MS: u64 = 60_000;
/// Wait this long for rh to show a leverage change before asking again.
const LEVERAGE_RETRY_MS: u64 = 30_000;
/// How often a market that is trading re-reads its off-hours bounds.
const BOUNDS_POLL_MS: u64 = 10_000;
/// Refresh Arcus's published next funding rate even for disarmed markets.
const ARCUS_MARKETS_POLL_MS: u64 = 30_000;
const MAINTENANCE_ORDER_POLL_MS: u64 = 5_000;
const RH_POSITION_POLL_MS: u64 = 10_000;
const RH_POSITION_MAX_AGE_MS: u64 = 15_000;
const ARCUS_PROBE_INTERVAL_MS: u64 = 1_000;
const ARCUS_RTT_WINDOW_MS: u64 = 10_000;
const ARCUS_RTT_MAX_SAMPLES: usize = 20;
const ARCUS_INSTANT_TRIP_RTT_MS: u64 = 300;
const ARCUS_RECOVER_STREAK: u8 = 5;
/// How much slower than a modify each kind of Arcus reply normally is
/// (`arcus_rtt_by_action`; p50s 11-27..29: modify 16 ms, by-id cancel 39,
/// post-only place 38-44, IOC ~77 behind the taker speed bump).
const RTT_EXTRA_PLACE_MS: u64 = 23;
const RTT_EXTRA_CANCEL_MS: u64 = 23;
const RTT_EXTRA_IOC_MS: u64 = 60;

/// The normal extra for one request: a by-id cancel answered 200 waited for
/// the engine; a 202 (client id) is a receipt like a modify's.
fn rtt_extra(action: &str, client_id: &str, http: Option<u16>) -> u64 {
    match action {
        "place" if client_id.starts_with('t') => RTT_EXTRA_IOC_MS,
        "place" => RTT_EXTRA_PLACE_MS,
        "cancel" if http == Some(200) => RTT_EXTRA_CANCEL_MS,
        _ => 0,
    }
}
const _: () = assert!(MARKETS.len() < 16);
const ALL_LANES: u16 = (1 << MARKETS.len()) - 1;
const EVENT_BATCH_MAX: usize = 256;
const REPLY_BATCH_MAX: usize = 64;

pub struct Setup {
    pub state_dir: PathBuf,
    pub http: reqwest::Client,
    pub arcus: Option<Arc<arcus_api::Client>>,
    pub arcus_address: Option<String>,
    pub rh_account: Option<i64>,
    pub hedges: mpsc::Sender<HedgeOrder>,
    pub leverage: mpsc::Sender<RhLeverage>,
    pub events: mpsc::Sender<Event>,
    /// High-priority execution and account frames (`ArcusReply`, `HedgeSent`,
    /// `ArcusAccount`, `RhAccount`), drained ahead of market-data bursts.
    pub replies: mpsc::Sender<Event>,
    pub state: watch::Sender<Arc<String>>,
    /// Bumped by each `/api/state` read; the state is built only when it moved.
    pub state_reads: StateReads,
    /// The page's live frame: both ladders and the newest chart point per market.
    pub live: watch::Sender<Arc<String>>,
}

struct OracleAnchor {
    price: f64,
    changed_ms: u64,
    rh: Option<f64>,
    bn: Option<f64>,
}

#[derive(Default)]
struct Market {
    arcus: Option<(Touch, u64)>,
    rh: Option<(Touch, u64)>,
    /// (bp per hour, next settlement time in Unix milliseconds).
    next_arcus_funding: Option<(f64, u64)>,
    rh_funding: Option<f64>,
    band: Band,
    exit_bands: [Band; 2],
    basis: Option<f64>,
    arcus_depth: Option<(Depth, u64)>,
    rh_depth: Option<(Depth, u64)>,
    tail: LiveTail,
    spreads: SpreadHistory,
    rates: funding::Rates,
    /// Arcus prices this market off-hours: funding is flat SOFR + 0.5%.
    off_hours: Option<bool>,
    /// What we hold here on (Arcus, rh), from the 10 s REST reads.
    held: (Option<f64>, Option<f64>),
    /// Arcus (oracle, mark) and rh (index, mark, premium), with arrival times.
    arcus_ref: Option<((Option<f64>, Option<f64>), u64)>,
    oracle_anchor: Option<OracleAnchor>,
    rh_ref: Option<((Option<f64>, Option<f64>, Option<f64>), u64)>,
    /// Binance's touch, first of its book and trade streams.
    bn: binance::Book,
    /// Binance's mid each time it changed, with arrival time, kept
    /// `BN_MIDS_KEEP_MS` plus the one standing before, for the speed trigger.
    bn_mids: VecDeque<(u64, f64)>,
    /// The usual rh-over-Binance gap.
    bn_premium: Option<binance::Premium>,
    /// Each book against its own reference, as an implied funding difference.
    ref_gap: RefGap,
    /// The last logged (warm, [bid, ask] admitted) of that gap.
    ref_gap_logged: Option<(bool, [bool; 2])>,
    /// The last logged would-hold state of the position against that gap.
    ref_gap_hold_logged: Option<bool>,
}

impl Market {
    /// One logged second, live or replayed: the bands and the reference gap.
    fn update_bands(&mut self, row: &Row) -> f64 {
        self.ref_gap.push(row);
        let ts_s = row.ts_ms as f64 / 1000.0;
        let basis = row.basis();
        self.band.update(basis, ts_s);
        // Each exit ranks its own gross edge. The historical Arcus quote
        // uses the same side as the RH touch its hedge would cross.
        self.exit_bands[side_index(Side::Bid)].update((1.0 - row.arcus_bid / row.rh_bid) * 1e4, ts_s);
        self.exit_bands[side_index(Side::Ask)].update((row.arcus_ask / row.rh_ask - 1.0) * 1e4, ts_s);
        basis
    }

    fn exit_edge(&self, side: Side, hl: u32, pct: f64) -> Option<f64> {
        self.exit_bands[side_index(side)].level(hl, pct)
    }

    /// The reference prices no older than [`REF_MAX_AGE_MS`], and the funding rates.
    fn refs(&self, now: u64) -> Refs {
        let fresh = |at: u64| now.saturating_sub(at) <= REF_MAX_AGE_MS;
        let a = self.arcus_ref.filter(|(_, at)| fresh(*at)).map(|(r, _)| r);
        let r = self.rh_ref.filter(|(_, at)| fresh(*at)).map(|(r, _)| r);
        Refs {
            arcus_oracle: a.and_then(|a| a.0),
            arcus_mark: a.and_then(|a| a.1),
            rh_index: r.and_then(|r| r.0),
            rh_mark: r.and_then(|r| r.1),
            rh_premium: r.and_then(|r| r.2),
            arcus_funding: self.arcus_funding(now).map(micro),
            rh_funding: self.rh_funding.map(micro),
        }
    }

    fn arcus_funding(&self, now: u64) -> Option<f64> {
        self.next_arcus_funding.filter(|(_, settles_at)| now < *settles_at).map(|(bps, _)| bps)
    }

    fn position_mid(&self) -> Option<f64> {
        self.rh.or(self.arcus).map(|(touch, _)| touch.mid())
    }

    fn binance_mid(&self, now: u64, stale_ms: u64) -> Option<f64> {
        self.bn.touch.filter(|_| now.saturating_sub(self.bn.at_ms) <= stale_ms).map(|touch| touch.mid())
    }

    fn update_oracle(&mut self, oracle: Option<f64>, mark: Option<f64>, now: u64, stale_ms: u64, rh_alive_ms: u64) {
        self.arcus_ref = Some(((oracle, mark), now));
        let Some(price) = oracle.filter(|p| p.is_finite() && *p > 0.0) else { return };
        let rh = self.rh.filter(|_| now.saturating_sub(rh_alive_ms) <= stale_ms).map(|(touch, _)| touch.mid());
        let bn = self.binance_mid(now, stale_ms);
        match &mut self.oracle_anchor {
            Some(anchor) if anchor.price == price => {
                anchor.rh = anchor.rh.or(rh);
                anchor.bn = anchor.bn.or(bn);
            }
            _ => self.oracle_anchor = Some(OracleAnchor { price, changed_ms: now, rh, bn }),
        }
    }

    fn oracle_stalled(&self, now: u64, params: &Params) -> bool {
        if params.oracle_stall_move_bps == 0.0 {
            return false;
        }
        let Some(anchor) = &self.oracle_anchor else { return false };
        if now.saturating_sub(anchor.changed_ms) < ORACLE_STALL_MS {
            return false;
        }
        let rh = self.rh.map(|(touch, _)| touch.mid());
        let bn = self.binance_mid(now, params.stale_ms);
        [anchor.rh.zip(rh), anchor.bn.zip(bn)].into_iter().flatten()
            .any(|(then, current)| (current / then - 1.0).abs() * 1e4 >= params.oracle_stall_move_bps)
    }

    /// Both touches, when each venue's socket has delivered within `stale_ms`.
    /// A touch stands until it changes (bbo is silent while the touch holds),
    /// so freshness is the socket's, not the price's.
    fn fresh(&self, now: u64, stale_ms: u64, alive: [u64; 2]) -> Option<(Touch, Touch)> {
        let (a, _) = self.arcus?;
        let (r, _) = self.rh?;
        (now.saturating_sub(alive[0]) <= stale_ms && now.saturating_sub(alive[1]) <= stale_ms).then_some((a, r))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LiveState {
    Placing,
    Open,
    Cancelling,
}

#[derive(Clone, Debug)]
struct Live {
    client_id: String,
    order_id: Option<String>,
    side: Side,
    role: Role,
    price: f64,
    qty: f64,
    state: LiveState,
    ioc: bool,
    /// When the order was placed or last repriced.
    sent_ms: u64,
    cancel_ms: Option<u64>,
    next_order_check_ms: u64,
    /// Total size as placed, filled part included: what a modify must restate.
    size: f64,
    reduce_only: bool,
    /// A modify sent and not yet confirmed: (new price, sent at).
    modifying: Option<(f64, u64)>,
    /// Since when the wanted price has stayed `requote_bps` toward the market.
    toward_since: Option<u64>,
    /// The cancel in flight names our client id, so it also reaches an order
    /// whose place is still on its way or a modify's replacement (live check
    /// 11-25 on AMZN: sent 1-20 ms after the place, and after a modify,
    /// nothing was left resting).
    cancel_by_client: bool,
    /// Arcus `updateTime` (us) from a 202 CANCEL_ACKNOWLEDGED reply to a
    /// client-id cancel: if the order opened at or after this time, that cancel
    /// arrived before the order and missed it.
    cancel_ack_us: Option<u64>,
    /// Arcus `createdAt` (or update time, us) when the order was seen open.
    opened_us: Option<u64>,
    /// A client-id cancel failed: later cancels wait for the order id.
    client_cancel_failed: bool,
    /// Consecutive clean `order_status` list reads that did not contain this
    /// order while its `order_id` was still unknown.
    status_misses: u8,
}

impl Live {
    /// An opening-pause speed probe, not a quote.
    fn probe(&self) -> bool {
        self.client_id.starts_with('p')
    }

    /// A cancel by our client id can reach it: one of our own ids, and no
    /// client-id cancel of it has failed yet.
    fn client_cancellable(&self) -> bool {
        maker_client_id(&self.client_id) && !self.client_cancel_failed
    }

    /// A maker order a pull can take down now: resting, or still on its way
    /// and reachable by client id. Never a probe on its way: its place is
    /// the timing it exists for.
    fn pullable(&self) -> bool {
        !self.ioc && (self.state == LiveState::Open
            || (self.state == LiveState::Placing && !self.probe() && self.client_cancellable()))
    }

    fn maker_pending(&self) -> bool {
        !self.ioc && (self.state != LiveState::Open || self.modifying.is_some() || self.order_id.is_none())
    }

    fn pending_since(&self) -> u64 {
        self.cancel_ms.or(self.modifying.map(|(_, at)| at)).unwrap_or(self.sent_ms)
    }

    fn at_amendment_price(&self, price: Option<f64>) -> bool {
        self.modifying.is_some_and(|(target, _)| price.is_some_and(|p| (p - target).abs() < 1e-8))
    }
}

/// A resting quote `retreat_cancel` pulled: where it rested and what it was.
/// Its replacement goes up without the `min_requote_ms` wait, but only on the
/// far side of `from`; once the market is back, the usual rules apply.
#[derive(Clone, Copy, Debug)]
struct Retreat {
    from: f64,
    role: Role,
    at_ms: u64,
}

#[derive(Clone, Copy)]
struct MakerBookChange {
    price: f64,
    pending_price: Option<f64>,
    qty: f64,
    at_ms: u64,
}

impl MakerBookChange {
    fn from_order(order: &Live, at_ms: u64) -> Self {
        Self { price: order.price, pending_price: order.modifying.map(|(price, _)| price), qty: order.qty, at_ms }
    }
}

#[derive(serde::Serialize)]
struct AutoMakerGate {
    gap_bps: f64,
    limit_bps: f64,
    quote_px: f64,
    book_px: f64,
    role: Role,
}

impl AutoMakerGate {
    fn within_limit(&self) -> bool {
        self.gap_bps <= self.limit_bps + 1e-9
    }
}

/// rh's (index, mark) when its price guard refused a hedge, and when.
#[derive(Clone, Copy)]
struct GuardRefusal {
    reference: (Option<f64>, Option<f64>),
    at_ms: u64,
}

struct InFlight {
    id: u64,
    signed_qty: f64,
    sent_ms: u64,
    tx_hash: Option<String>,
    /// The IOC's client order index, once the hedger has sent it.
    client_order_index: Option<i64>,
}

/// An Arcus fill waiting for its rh hedge, for the captured-bps column.
#[derive(Clone)]
struct FillRow {
    trade_id: String,
    ts: u64,
    side: Side,
    qty: f64,
    price: f64,
    fee: f64,
    maker: bool,
    hedged_qty: f64,
    hedge_notional: f64,
    /// How far rh trailed Binance when the fill arrived.
    lead_bps: Option<f64>,
}

impl FillRow {
    fn json(&self) -> Value {
        let hedge_px = (self.hedged_qty > 0.0).then(|| self.hedge_notional / self.hedged_qty);
        // Captured basis: sold Arcus above the rh buy, or bought Arcus below the rh sell.
        let edge = hedge_px.map(|h| {
            let sign = if self.side == Side::Ask { 1.0 } else { -1.0 };
            sign * (self.price / h - 1.0) * 1e4
        });
        json!({"trade_id": self.trade_id, "ts": self.ts, "side": self.side, "qty": self.qty,
            "price": self.price, "fee": self.fee, "maker": self.maker,
            "hedged_qty": self.hedged_qty, "hedge_price": hedge_px, "edge_bps": edge, "lead_bps": self.lead_bps})
    }
}

/// Average-cost accounting for the Arcus fills still in inventory.
/// Reductions release opening cost and fees pro rata; a flip opens only the excess.
#[derive(Default)]
struct OpenArcusCosts {
    qty: f64,
    notional: f64,
    fee: Option<f64>,
    taker_qty: Option<f64>,
}

impl OpenArcusCosts {
    fn fill(&mut self, qty: f64, price: f64, fee: Option<f64>, taker: Option<bool>) {
        let next = self.qty + qty;
        if next.abs() <= 1e-9 {
            *self = Self::default();
        } else if self.qty.abs() <= 1e-9 || self.qty.signum() != next.signum() {
            *self = Self {
                qty: next,
                notional: next.abs() * price,
                fee: fee.map(|f| f * (next / qty).abs()),
                taker_qty: taker.map(|t| if t { next.abs() } else { 0.0 }),
            };
        } else if self.qty.signum() == qty.signum() {
            self.qty = next;
            self.notional += qty.abs() * price;
            self.fee = self.fee.zip(fee).map(|(a, b)| a + b);
            self.taker_qty = self.taker_qty.zip(taker).map(|(q, t)| if t { q + qty.abs() } else { q });
        } else {
            let keep = (next / self.qty).abs();
            self.qty = next;
            self.notional *= keep;
            self.fee = self.fee.map(|f| f * keep);
            self.taker_qty = self.taker_qty.map(|q| q * keep);
        }
    }
}

/// Consecutive executable observations of one side's current IOC gate.
#[derive(Clone, Copy)]
struct TakeStreak {
    role: Role,
    since_ms: u64,
    checked_ms: u64,
    sampled_ms: u64,
    samples: u8,
}

impl TakeStreak {
    fn observe(streak: &mut Option<Self>, candidate: Option<ladder::Take>, now: u64) -> bool {
        let Some(take) = candidate else {
            *streak = None;
            return false;
        };
        let running = streak.as_mut().filter(|s| {
            // A gap of more than two sample periods is missing evidence.
            s.role == take.role && now.checked_sub(s.checked_ms)
                .is_some_and(|gap| gap <= 2 * TAKE_PERSIST_SAMPLE_MS)
        });
        let Some(s) = running else {
            *streak = Some(Self { role: take.role, since_ms: now, checked_ms: now, sampled_ms: now, samples: 1 });
            return false;
        };
        s.checked_ms = now;
        if now - s.sampled_ms >= TAKE_PERSIST_SAMPLE_MS {
            s.sampled_ms = now;
            s.samples = s.samples.saturating_add(1);
        }
        now - s.since_ms >= TAKE_PERSIST_MS && s.samples >= TAKE_PERSIST_MIN_SAMPLES
    }
}

/// One market's trading: its settings, its Arcus orders and position, its
/// rh hedge, its P&L. Each lane arms, stops and halts on its own.
struct Lane {
    params: Params,
    spec: Option<Spec>,
    rh_units: Option<rh::Units>,
    taker_fee_bps: f64,
    maker_fee_bps: f64,
    armed: bool,
    /// While the Arcus position exceeds the cap, the lane may work it down.
    exit_only: bool,
    flattening: bool,
    halt: Option<String>,
    orders: Vec<Live>,
    /// Order ids Arcus reported cancelled, filled or expired, and when. Such
    /// an id never rests again, so a later OPEN for it is a stale frame, not
    /// an order we lost: 11-26 SPY 01:46, the orders channel ran ~185 ms
    /// behind REST, and re-cancelling those frames disarmed the lane.
    done_ids: VecDeque<(String, u64)>,
    orders_clear_ms: Option<u64>,
    last_place_ms: [u64; 2],
    /// A `retreat_cancel` pull on each side, until its replacement goes up.
    retreats: [Option<Retreat>; 2],
    /// An acknowledged cancel or modify may still show the previous maker price.
    last_maker_change: [Option<MakerBookChange>; 2],
    last_take_ms: [u64; 2],
    take_streaks: [Option<TakeStreak>; 2],
    /// The pending open-orders read before persistent taking can begin.
    take_orders_sync_ms: Option<u64>,
    /// Opening pause: inside the window now, the earliest next probe, the
    /// side it goes on, and no more probes before this after Arcus refused one.
    opening: bool,
    probe_at_ms: u64,
    probe_side: Side,
    probe_off_until_ms: u64,
    rejects: u32,
    hedge_errors: u32,
    arcus_pos: Option<f64>,
    /// Order fills and the live position agreed on this change.
    arcus_pos_confirmed: bool,
    arcus_pos_from_ws: bool,
    arcus_pos_seq: u64,
    /// Our fills as order updates reported them, less the position changes
    /// seen since. Non-zero means `arcus_pos` and our orders disagree (one
    /// stream is behind), so nothing new is sent until they match again.
    unconfirmed: f64,
    unconfirmed_since: Option<u64>,
    /// A reported IOC fill still needs to appear in the absolute position.
    awaiting_ioc_position: bool,
    awaiting_maker_position: bool,
    arcus_entry: Option<f64>,
    open_arcus_costs: OpenArcusCosts,
    arcus_last_fill_ms: u64,
    arcus_mismatch: u8,
    rh_pos: Option<f64>,
    rh_entry: Option<f64>,
    rh_mismatch: u8,
    /// rh initial margin here, in hundredths of a percent: the lowest
    /// allowed (highest leverage), rh's default, and the account's own
    /// setting (`Some(None)`: read, never set, so the default).
    rh_imf_min: Option<u16>,
    rh_imf_default: Option<u16>,
    rh_imf_read: Option<Option<u16>>,
    leverage_asked_ms: u64,
    rh_last_trade_ms: u64,
    /// rh hedges sent and not yet traded or given up on, oldest first. More
    /// than one only with `hedge_overlap`, each covering its own Arcus fill.
    flights: Vec<InFlight>,
    hedge_retry_at: u64,
    /// rh's price guard refused the last hedge: the retry goes soon after
    /// rh's reference moves.
    price_guard: Option<GuardRefusal>,
    /// Price-guard refusals since the last hedge that traded.
    price_guard_refusals: u32,
    /// Hedges settled from rh's order stream as cancelled unfilled since the
    /// last hedge that traded (`hedge_cancel_settles`).
    fast_misses: u32,
    unhedged_since: Option<u64>,
    unhedged_alerted: bool,
    fills: VecDeque<FillRow>,
    /// Our rh trades, newest first, with whether we made or took each.
    rh_trades: VecDeque<Value>,
    cash_arcus: f64,
    cash_rh: f64,
    fees_arcus: f64,
    funding: funding::Ledger,
    dms_until_us: Option<u64>,
    dms_sent_ms: u64,
    dms_armed: bool,
    dms_failures: u8,
    /// When the off-hours trading bounds were last asked for.
    bounds_ms: u64,
    /// Whether the Binance lead is moving each side's price (bid, ask), and
    /// when a sweep on each was last logged.
    bn_side_on: [bool; 2],
    bn_sweep_ms: [u64; 2],
    /// The always-on guard's last push on each side (bid, ask), in bps, and
    /// when it was taken: `guard_push` eases it from there.
    bn_env: [(f64, u64); 2],
    /// The speed trigger's last push on each side (bid, ask), in bps, and
    /// when it was taken: `speed_push` eases it from there.
    bn_speed_env: [(f64, u64); 2],
    /// Whether rh's top levels are too thin to hedge a clip on each side (bid, ask).
    thin_on: [bool; 2],
    /// Paused due to degraded Arcus REST latency, and consecutive fast probes since tripping.
    arcus_lag_paused: bool,
    arcus_lag_ok_streak: u8,
    /// When this market's last rh hedge went out (0: never).
    last_hedge_ms: u64,
}

impl Lane {
    fn hedging(&self) -> bool {
        !self.flights.is_empty()
    }

    /// The signed rh size of every hedge in flight.
    fn in_flight_qty(&self) -> f64 {
        self.flights.iter().map(|f| f.signed_qty).sum()
    }

    fn new(params: Params) -> Self {
        let take_orders_sync_ms = params.take_persistence.then(now_ms);
        Self {
            params,
            spec: None,
            rh_units: None,
            taker_fee_bps: 2.25,
            maker_fee_bps: 0.0,
            armed: false,
            exit_only: false,
            flattening: false,
            halt: None,
            orders: Vec::new(),
            done_ids: VecDeque::new(),
            orders_clear_ms: None,
            last_place_ms: [0; 2],
            retreats: [None; 2],
            last_maker_change: [None; 2],
            last_take_ms: [0; 2],
            take_streaks: [None; 2],
            take_orders_sync_ms,
            opening: false,
            probe_at_ms: 0,
            probe_side: Side::Bid,
            probe_off_until_ms: 0,
            rejects: 0,
            hedge_errors: 0,
            arcus_pos: None,
            arcus_pos_confirmed: false,
            arcus_pos_from_ws: false,
            arcus_pos_seq: 0,
            unconfirmed: 0.0,
            unconfirmed_since: None,
            awaiting_ioc_position: false,
            awaiting_maker_position: false,
            arcus_entry: None,
            open_arcus_costs: OpenArcusCosts::default(),
            arcus_last_fill_ms: 0,
            arcus_mismatch: 0,
            rh_pos: None,
            rh_entry: None,
            rh_mismatch: 0,
            rh_imf_min: None,
            rh_imf_default: None,
            rh_imf_read: None,
            leverage_asked_ms: 0,
            rh_last_trade_ms: 0,
            flights: Vec::new(),
            hedge_retry_at: 0,
            price_guard: None,
            price_guard_refusals: 0,
            fast_misses: 0,
            unhedged_since: None,
            unhedged_alerted: false,
            fills: VecDeque::new(),
            rh_trades: VecDeque::new(),
            cash_arcus: 0.0,
            cash_rh: 0.0,
            fees_arcus: 0.0,
            funding: funding::Ledger::default(),
            dms_until_us: None,
            dms_sent_ms: 0,
            dms_armed: false,
            dms_failures: 0,
            bounds_ms: 0,
            bn_side_on: [false; 2],
            bn_sweep_ms: [0; 2],
            bn_env: [(0.0, 0); 2],
            bn_speed_env: [(0.0, 0); 2],
            thin_on: [false; 2],
            arcus_lag_paused: false,
            arcus_lag_ok_streak: 0,
            last_hedge_ms: 0,
        }
    }

    fn spec(&self) -> Option<Spec> {
        self.spec.filter(|s| s.lot > 0.0 && s.rh_tick > 0.0)
    }

    fn over_cap(&self, mid: Option<f64>) -> Option<bool> {
        self.arcus_pos.zip(mid).map(|(pos, mid)| pos.abs() * mid > self.params.max_position_usd)
    }

    /// The largest tier clip, in dollars.
    fn clip(&self) -> f64 {
        self.params.tiers.iter().map(|t| t.size_usd).fold(0.0, f64::max)
    }

    /// The account's rh initial margin here, once read.
    fn rh_imf(&self) -> Option<u16> {
        self.rh_imf_read?.or(self.rh_imf_default)
    }

    /// Armed, flattening or with an order on Arcus: what the dead man's
    /// switch and the bounds reads must cover.
    fn active(&self) -> bool {
        self.armed || self.flattening || !self.orders.is_empty()
    }

    fn order_at(&self, client_id: &str, order_id: &str) -> Option<usize> {
        self.orders
            .iter()
            .position(|l| (!client_id.is_empty() && l.client_id == client_id) || (!order_id.is_empty() && l.order_id.as_deref() == Some(order_id)))
    }

    /// When Arcus reported this exact order id done, if among the last few.
    fn done_at(&self, order_id: &str) -> Option<u64> {
        if order_id.is_empty() {
            return None;
        }
        self.done_ids.iter().rev().find(|(id, _)| id == order_id).map(|&(_, at)| at)
    }
}

struct Maintenance {
    markets: Vec<String>,
    since_ms: u64,
    last_check_ms: u64,
}

pub struct Engine {
    setup: Setup,
    /// The read number the last page-state build answered.
    state_served: u64,
    markets: Vec<Market>,
    /// One per market, in MARKETS order.
    lanes: Vec<Lane>,
    maintenance: Option<Maintenance>,
    hedger: bool,
    feeds_up: [bool; 2],
    alive_ms: [u64; 2],
    arcus_key_ok: Option<bool>,
    rh_key: Option<(bool, String)>,
    rh_trade_ids: HashSet<String>,
    hedge_seq: u64,
    fill_ids: HashSet<String>,
    /// Arcus order-pool units over the last hour, (at, spent, earned) per
    /// order, modify or fill: one pool for the subaccount, every market.
    units: VecDeque<(u64, f64, f64)>,
    arcus_equity: Option<f64>,
    rh_collateral: Option<f64>,
    rate_limit: Option<Value>,
    order_budget: Option<f64>,
    notes: VecDeque<(u64, String)>,
    /// Books, fills, orders and the rest, in `mm.sqlite`.
    db: Db,
    next_client: u64,
    boot_s: u64,
    last_sample_s: u64,
    /// Arcus positions, Arcus rate limit and account, rh positions, rh account.
    last_poll: [u64; 4],
    rh_position_read: (u64, bool),
    arcus_markets_poll_ms: u64,
    funding_poll_ms: u64,
    funding_hour: u64,
    /// Recent Arcus REST round-trip samples: `(at_ms, rtt_ms, ok)`.
    /// (at, round trip, ok, its kind's normal extra over a modify).
    arcus_rtt: VecDeque<(u64, u64, bool, u64)>,
    arcus_probe_inflight: bool,
    last_arcus_rtt_ms: u64,
    last_rate_limit_ms: u64,
    /// Each Binance socket's state, and when any last delivered.
    bn_up: [bool; binance::SOCKETS.len()],
    bn_alive_ms: u64,
}

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
    .filter(|x: &f64| x.is_finite())
}

fn arcus_us(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// Items of an Arcus account frame: a bare object, an array, or a wrapper
/// holding either under `key` (as an array or a map keyed by market).
pub(super) fn items(contents: &Value, key: &str) -> Vec<Value> {
    let inner = if contents.get(key).is_some() { &contents[key] } else { contents };
    match inner {
        Value::Array(a) => a.clone(),
        Value::Object(m) if m.values().all(Value::is_object) && !m.is_empty() => m.values().cloned().collect(),
        Value::Object(_) => vec![inner.clone()],
        _ => Vec::new(),
    }
}

fn side_index(side: Side) -> usize {
    if side == Side::Bid { 0 } else { 1 }
}

/// An entry waits while rh's levels on its hedge side (an Arcus bid sells rh's
/// bids) cannot fill a clip; a close still goes, priced at the deepest level.
fn hedgeable(thin: [bool; 2], side: Side, role: Role) -> bool {
    !(thin[side_index(side)] && matches!(role, Role::Entry { .. }))
}

/// The market an Arcus market id belongs to.
fn arcus_market(id: Option<u64>) -> Option<usize> {
    MARKETS.iter().position(|m| Some(u64::from(m.arcus_id)) == id)
}

/// rh's touch for a hedge with `hedge_bn_lead`: the side the IOC hits is
/// carried by a Binance lead against it (bid down when Binance is under rh,
/// ask up when over), up to HEDGE_LEAD_MAX_BPS. A lead in our favour, or
/// none, leaves the touch as it is.
fn hedge_touch(rh: Touch, lead: Option<f64>) -> Touch {
    let Some(lead) = lead else { return rh };
    let carry = |bps: f64| bps.clamp(0.0, HEDGE_LEAD_MAX_BPS) / 1e4;
    Touch { bid: rh.bid * (1.0 - carry(-lead)), ask: rh.ask * (1.0 + carry(lead)), ..rh }
}

fn maker_client_id(id: &str) -> bool {
    matches!(id.as_bytes().first(), Some(b'q' | b't' | b'p'))
        && id.get(1..).and_then(|id| id.split_once('-')).is_some_and(|(boot, seq)| {
            boot.parse::<u64>().is_ok() && seq.parse::<u64>().is_ok()
        })
}

/// The market an rh market id belongs to.
fn rh_market(id: Option<u64>) -> Option<usize> {
    MARKETS.iter().position(|m| Some(u64::from(m.rh_id)) == id)
}

impl Engine {
    pub fn new(setup: Setup) -> anyhow::Result<Self> {
        let db = Db::open(&setup.state_dir)?;
        let lanes = load_params(&setup.state_dir).into_iter().map(Lane::new).collect();
        let maintenance = load_maintenance(&setup.state_dir).unwrap_or_else(|e| {
            eprintln!("arcus-mm: could not read saved maintenance state: {e}");
            Some(Vec::new())
        });
        let mut engine = Self {
            state_served: 0,
            markets: MARKETS.iter().map(|d| Market { ref_gap: RefGap::with_rh_flat(d.rh_flat_bps_h), ..Market::default() }).collect(),
            lanes,
            maintenance: maintenance.map(|markets| Maintenance { markets, since_ms: now_ms(), last_check_ms: 0 }),
            hedger: true,
            feeds_up: [false; 2],
            alive_ms: [0; 2],
            arcus_key_ok: None,
            rh_key: None,
            rh_trade_ids: HashSet::new(),
            hedge_seq: 0,
            fill_ids: HashSet::new(),
            units: VecDeque::new(),
            arcus_equity: None,
            rh_collateral: None,
            rate_limit: None,
            order_budget: None,
            notes: VecDeque::new(),
            db,
            next_client: 0,
            boot_s: now_ms() / 1000,
            last_sample_s: 0,
            last_poll: [0; 4],
            rh_position_read: (0, false),
            arcus_markets_poll_ms: 0,
            funding_poll_ms: 0,
            funding_hour: 0,
            arcus_rtt: VecDeque::new(),
            arcus_probe_inflight: false,
            last_arcus_rtt_ms: 0,
            last_rate_limit_ms: 0,
            bn_up: [false; binance::SOCKETS.len()],
            bn_alive_ms: 0,
            setup,
        };
        engine.replay();
        Ok(engine)
    }

    /// Rebuild the bands and chart from the logged seconds, and cash from the fills and trades.
    fn replay(&mut self) {
        let now = now_ms();
        self.db.prune(now);
        for (i, m) in MARKETS.iter().enumerate() {
            let market = &mut self.markets[i];
            self.db.each_book(m.symbol, now.saturating_sub(7 * 86_400_000), |row| {
                market.update_bands(row);
                market.spreads.push(row.ts_ms / 1000, spread_row((row.arcus_bid, row.arcus_ask), (row.rh_bid, row.rh_ask), &row.refs));
            });
        }
        self.replay_ledger();
    }

    /// Each market's cash, fees and rh funding marks, from the store's fills,
    /// trades and marks, and the last hour's order units. Rows from before
    /// markets carried a symbol were NVDA's (the store says so).
    fn replay_ledger(&mut self) {
        self.units.clear();
        let hour_ago = now_ms().saturating_sub(funding::HOUR_MS);
        let mut events = Vec::new();
        self.db.each_replay_event(hour_ago, |e| events.push(e));
        for event in events {
            if let Some(at) = event["ts"].as_u64().filter(|t| *t >= hour_ago) {
                self.count_units(at, &event);
            }
            // Trade ids stay known for every market, so none is booked twice.
            let id = event["trade_id"].as_str().map(str::to_owned);
            match (event["kind"].as_str(), id) {
                (Some("arcus_fill"), Some(id)) => {
                    self.fill_ids.insert(id);
                }
                (Some("rh_trade"), Some(id)) => {
                    self.rh_trade_ids.insert(id);
                }
                _ => {}
            }
            let symbol = event["symbol"].as_str().unwrap_or(MARKETS[0].symbol);
            let Some(i) = MARKETS.iter().position(|m| m.symbol == symbol) else { continue };
            let lane = &mut self.lanes[i];
            match event["kind"].as_str() {
                Some("arcus_fill") => {
                    let signed = number(&event["signed_qty"]).unwrap_or(0.0);
                    let price = number(&event["price"]).unwrap_or(0.0);
                    let paid = number(&event["fee"]);
                    let fee = paid.unwrap_or(0.0);
                    lane.cash_arcus -= signed * price + fee;
                    lane.fees_arcus += fee;
                    if signed != 0.0 && price > 0.0 {
                        lane.open_arcus_costs.fill(signed, price, paid, arcus_taker(&event));
                    }
                }
                Some("rh_trade") => {
                    let signed = number(&event["signed_qty"]).unwrap_or(0.0);
                    let price = number(&event["price"]).unwrap_or(0.0);
                    lane.cash_rh -= signed * price;
                }
                Some("rh_funding_mark") => {
                    if let (Some(at), Some(pos), Some(px)) = (event["at_ms"].as_u64(), number(&event["pos"]), number(&event["px"])) {
                        lane.funding.mark_rh(at, pos, px);
                    }
                }
                _ => {}
            }
        }
    }

    fn note(&mut self, text: impl Into<String>) {
        let text = text.into();
        eprintln!("arcus-mm: {text}");
        self.notes.push_front((now_ms(), text));
        self.notes.truncate(60);
    }

    /// A note about one market, led by its symbol.
    fn note_on(&mut self, lane: usize, text: impl std::fmt::Display) {
        self.note(format!("{}: {text}", MARKETS[lane].symbol));
    }

    /// A logged event, stamped with the market it belongs to.
    fn log(&mut self, lane: usize, now: u64, mut event: Value) {
        event["symbol"] = json!(MARKETS[lane].symbol);
        self.count_units(now, &event);
        self.db.event(now, event);
    }

    /// A place or modify spends one Arcus order unit; a fill earns one per
    /// $0.10 of notional. The pool never refills otherwise.
    fn count_units(&mut self, at: u64, event: &Value) {
        let (spent, earned) = match event["kind"].as_str() {
            Some("order" | "modify") => (1.0, 0.0),
            Some("arcus_fill") => (0.0, (number(&event["signed_qty"]).unwrap_or(0.0) * number(&event["price"]).unwrap_or(0.0)).abs() / UNIT_USD),
            _ => return,
        };
        self.units.push_back((at, spent, earned));
        while self.units.front().is_some_and(|u| u.0 + funding::HOUR_MS < at) {
            self.units.pop_front();
        }
    }

    /// Stop one market. The others keep trading.
    fn halt(&mut self, lane: usize, reason: impl Into<String>) {
        let reason = reason.into();
        if self.lanes[lane].armed {
            self.note_on(lane, format!("disarmed: {reason}"));
            self.log(lane, now_ms(), json!({"kind": "halt", "reason": reason}));
        }
        self.lanes[lane].armed = false;
        self.lanes[lane].exit_only = false;
        self.lanes[lane].halt = Some(reason);
    }

    pub async fn run(
        mut self,
        mut events: mpsc::Receiver<Event>,
        mut replies: mpsc::Receiver<Event>,
        mut commands: mpsc::Receiver<Command>,
    ) {
        self.spawn_static_reads();
        self.arcus_markets_poll_ms = now_ms();
        let mut tick = time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Cheap when nobody reads: one atomic load. A read waits at most this
        // long (plus loop work) for its build.
        let mut publish = time::interval(Duration::from_millis(100));
        publish.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut live = time::interval(Duration::from_millis(200));
        live.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                Some(command) = commands.recv() => {
                    self.on_command(command);
                    self.decide(now_ms());
                }
                Some(reply) = replies.recv() => {
                    self.drain_replies(reply, &mut replies, now_ms());
                }
                _ = tick.tick() => self.tick(now_ms()),
                Some(event) = events.recv() => {
                    self.drain_events(event, &mut events, &mut replies, now_ms());
                }
                _ = live.tick() => {
                    let frame = self.live_tick(now_ms());
                    let _ = self.setup.live.send(Arc::new(frame.to_string()));
                }
                _ = publish.tick() => {
                    self.publish_if_asked();
                }
            }
        }
    }

    /// Build and publish the page state if a reader asked since the last
    /// build. One build answers every reader waiting on it.
    fn publish_if_asked(&mut self) -> bool {
        let Some(asked) = self.setup.state_reads.pending_since(self.state_served) else {
            return false;
        };
        self.state_served = asked;
        self.publish_state();
        true
    }

    fn publish_state(&self) {
        self.setup.state.send_replace(Arc::new(self.snapshot().to_string()));
    }

    fn drain_replies(&mut self, first: Event, replies: &mut mpsc::Receiver<Event>, now: u64) {
        let mut dirty = self.on_event(first);
        for _ in 1..REPLY_BATCH_MAX {
            let Ok(ev) = replies.try_recv() else { break };
            dirty |= self.on_event(ev);
        }
        self.decide_dirty(dirty, now);
    }

    /// Coalesce ready market-data frames and decide once per dirtied lane, so
    /// bursts on unarmed or other markets never starve an armed lane's quotes.
    /// Any order or account reply that arrives mid-batch interrupts the drain
    /// and is folded into the immediate decision pass.
    fn drain_events(
        &mut self,
        first: Event,
        events: &mut mpsc::Receiver<Event>,
        replies: &mut mpsc::Receiver<Event>,
        now: u64,
    ) {
        let mut dirty = self.on_event(first);
        for _ in 1..EVENT_BATCH_MAX {
            if let Ok(reply) = replies.try_recv() {
                dirty |= self.on_event(reply);
                for _ in 1..REPLY_BATCH_MAX {
                    let Ok(more) = replies.try_recv() else { break };
                    dirty |= self.on_event(more);
                }
                break;
            }
            let Ok(ev) = events.try_recv() else { break };
            dirty |= self.on_event(ev);
        }
        self.decide_dirty(dirty, now);
    }

    // ---- I/O helpers: every venue call runs in its own task and reports back.

    fn spawn<F>(&self, fut: F)
    where
        F: std::future::Future<Output = Event> + Send + 'static,
    {
        let tx = self.setup.events.clone();
        tokio::spawn(async move {
            let _ = tx.send(fut.await).await;
        });
    }

    fn spawn_reply<F>(&self, fut: F)
    where
        F: std::future::Future<Output = Event> + Send + 'static,
    {
        let tx = self.setup.replies.clone();
        tokio::spawn(async move {
            let _ = tx.send(fut.await).await;
        });
    }

    fn spawn_static_reads(&self) {
        self.spawn_market_reads();
        if let (Some(_), Some(address)) = (&self.setup.arcus, self.setup.arcus_address.clone()) {
            let http = self.setup.http.clone();
            self.spawn(async move {
                let r = async {
                    let v: Value = http
                        .get(format!("{}/v1/apiKeys", arcus_api::HOST))
                        .query(&[("address", address.as_str())])
                        .send()
                        .await?
                        .json()
                        .await?;
                    anyhow::Ok(v)
                }
                .await;
                Event::ArcusKeys(r.map_err(|e| format!("{e:#}")))
            });
        }
    }

    /// Every market's order sizes on both venues, and any order a previous
    /// run left resting in it.
    fn spawn_market_reads(&self) {
        self.spawn_arcus_market_read(None);
        // One answer lists every rh market: one read, not one per market, to
        // avoid exhausting rh's per-IP rate limit.
        let http = self.setup.http.clone();
        self.spawn(async move {
            let r = async {
                let v: Value = http.get(format!("{}/api/v1/orderBookDetails", rh::HOST)).send().await?.json().await?;
                anyhow::Ok(v)
            }
            .await;
            Event::RhDetails(r.map_err(|e| format!("{e:#}")))
        });
        for lane in 0..MARKETS.len() {
            self.spawn_open_orders(lane);
        }
    }

    fn spawn_arcus_market_read(&self, market: Option<&'static str>) {
        let http = self.setup.http.clone();
        self.spawn(async move {
            let result = async {
                let mut request = http.get(format!("{}/v1/markets", arcus_api::HOST));
                if let Some(name) = market {
                    request = request.query(&[("market", name)]);
                }
                anyhow::Ok(request.timeout(Duration::from_secs(10)).send().await?.error_for_status()?.json().await?)
            }.await;
            Event::ArcusMarkets(result.map_err(|e| format!("{e:#}")))
        });
    }

    /// Re-read our resting orders in one market; any we do not know is
    /// cancelled when the answer arrives.
    fn spawn_open_orders(&self, lane: usize) {
        let Some(client) = self.setup.arcus.clone() else { return };
        let id = MARKETS[lane].arcus_id;
        let asked_ms = now_ms();
        self.spawn(async move {
            let result = async {
                let reply = client.open_orders(id).await?;
                anyhow::ensure!(reply.ok(), "Arcus open orders HTTP {}", reply.status);
                let orders = reply.body.get("orders").unwrap_or(&reply.body);
                anyhow::ensure!(orders.is_array() || reply.body.get("orders").is_some_and(Value::is_object),
                    "Arcus open orders reply has no order list");
                anyhow::Ok(reply.body)
            }.await;
            Event::ArcusOpenOrders { market: lane, asked_ms, result: result.map_err(|e| format!("{e:#}")) }
        });
    }

    fn poll(&mut self, now: u64) {
        let due = |last: &mut u64, every: u64| {
            if now.saturating_sub(*last) >= every {
                *last = now;
                true
            } else {
                false
            }
        };
        if let Some(client) = self.setup.arcus.clone() {
            if due(&mut self.last_poll[0], 10_000) {
                let c = client.clone();
                self.spawn(async move {
                    let result = async {
                        let reply = c.positions().await?;
                        anyhow::ensure!(reply.ok(), "Arcus positions HTTP {}", reply.status);
                        let rows = &reply.body["positions"];
                        anyhow::ensure!(rows.is_object() || rows.is_array(), "Arcus positions reply has no position list");
                        anyhow::Ok(reply.body)
                    }.await;
                    Event::ArcusPositionsRest(result.map_err(|e| format!("{e:#}")))
                });
            }
            if due(&mut self.last_poll[1], 30_000) {
                let c = client.clone();
                self.spawn(async move {
                    Event::ArcusAccountRest(c.account().await.map(|r| r.body).map_err(|e| format!("{e:#}")))
                });
            }
            if !self.arcus_probe_inflight
                && (now.saturating_sub(self.last_arcus_rtt_ms) >= ARCUS_PROBE_INTERVAL_MS
                    || now.saturating_sub(self.last_rate_limit_ms) >= 30_000)
            {
                self.arcus_probe_inflight = true;
                let c = client.clone();
                self.spawn(async move {
                    let sent = now_ms();
                    let res = c.rate_limit().await;
                    let done = now_ms();
                    let result = match res {
                        Ok(reply) if reply.ok() => Ok(reply.body),
                        Ok(reply) => Err(format!("Arcus rateLimit HTTP {}", reply.status)),
                        Err(e) => Err(format!("{e:#}")),
                    };
                    Event::ArcusRateLimit { rtt_ms: done.saturating_sub(sent), result }
                });
            }
        }
        if due(&mut self.arcus_markets_poll_ms, ARCUS_MARKETS_POLL_MS) {
            self.spawn_arcus_market_read(None);
        }
        // A trading market's off-hours bounds move as a side expands.
        for (lane, def) in MARKETS.iter().enumerate() {
            if self.lanes[lane].active() && due(&mut self.lanes[lane].bounds_ms, BOUNDS_POLL_MS) {
                self.spawn_arcus_market_read(Some(def.arcus_name));
            }
        }
        if let Some(account) = self.setup.rh_account {
            if due(&mut self.last_poll[2], RH_POSITION_POLL_MS) {
                let http = self.setup.http.clone();
                self.spawn(async move {
                    let r = rh_positions(&http, account).await;
                    Event::RhPositionsRest { asked_ms: now, result: r.map_err(|e| format!("{e:#}")) }
                });
            }
            if due(&mut self.last_poll[3], 30_000) {
                let http = self.setup.http.clone();
                self.spawn(async move {
                    let r = rh_account(&http, account).await;
                    Event::RhAccountRest(r.map_err(|e| format!("{e:#}")))
                });
            }
        }
    }

    /// Notes each market's rh position at each top of the hour, which is
    /// what that settlement charges. Arcus keeps its own payment record;
    /// rh's sits behind a login, so ours is this.
    fn mark_funding(&mut self, now: u64) {
        let hour = now / funding::HOUR_MS * funding::HOUR_MS;
        if hour == self.funding_hour {
            return;
        }
        // The first look after a start: no settlement passed while we watched.
        let crossed = self.funding_hour != 0;
        self.funding_hour = hour;
        for lane in 0..self.lanes.len() {
            let mid = self.markets[lane].rh.map(|(t, _)| t.mid());
            if let (true, Some(pos), Some(px)) = (crossed, self.lanes[lane].rh_pos, mid) {
                if pos.abs() > 1e-12 {
                    self.lanes[lane].funding.mark_rh(hour, pos, px);
                    self.log(lane, now, json!({"kind": "rh_funding_mark", "at_ms": hour, "pos": pos, "px": px}));
                }
            }
        }
    }

    /// Settled rates every five minutes and again just after each settlement,
    /// with each market's Arcus payments and the off-hours flags.
    fn poll_funding(&mut self, now: u64) {
        let settled = now / funding::HOUR_MS * funding::HOUR_MS + 40_000;
        let stale = now.saturating_sub(self.funding_poll_ms) >= 300_000;
        if !stale && !(self.funding_poll_ms < settled && now >= settled) {
            return;
        }
        self.funding_poll_ms = now;
        let since = now.saturating_sub(funding::WEEK_MS);
        for (i, def) in MARKETS.iter().enumerate() {
            let http = self.setup.http.clone();
            let name = def.arcus_name;
            self.spawn(async move {
                let r = async {
                    let v: Value = http
                        .get(format!("{}/v1/fundingRates", arcus_api::HOST))
                        .query(&[("market", name.to_owned()), ("limit", "200".to_owned()),
                            ("from", (since * 1000).to_string()), ("to", (now * 1000).to_string())])
                        .timeout(Duration::from_secs(10))
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    anyhow::Ok(funding::arcus_rates(&v))
                }
                .await;
                Event::FundingRates { market: i, venue: funding::Venue::Arcus, result: r.map_err(|e| format!("Arcus {name}: {e:#}")) }
            });
            let http = self.setup.http.clone();
            let rh_id = def.rh_id;
            self.spawn(async move {
                let r = async {
                    let v: Value = http
                        .get(format!("{}/api/v1/fundings", rh::HOST))
                        .query(&[("market_id", rh_id.to_string()), ("resolution", "1h".to_owned()),
                            ("start_timestamp", (since / 1000).to_string()), ("end_timestamp", (now / 1000).to_string()),
                            ("count_back", "200".to_owned())])
                        .timeout(Duration::from_secs(10))
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    anyhow::Ok(funding::rh_rates(&v))
                }
                .await;
                Event::FundingRates { market: i, venue: funding::Venue::Rh, result: r.map_err(|e| format!("rh {rh_id}: {e:#}")) }
            });
            if let (Some(address), Some(client)) = (self.setup.arcus_address.clone(), self.setup.arcus.as_ref()) {
                let http = self.setup.http.clone();
                let account = client.account_index;
                self.spawn(async move {
                    let r = async {
                        let v: Value = http
                            .get(format!("{}/v1/funding", arcus_api::HOST))
                            .query(&[("address", address), ("accountIndex", account.to_string()), ("market", name.to_owned()),
                                ("limit", "500".to_owned())])
                            .timeout(Duration::from_secs(10))
                            .send()
                            .await?
                            .error_for_status()?
                            .json()
                            .await?;
                        anyhow::Ok(funding::arcus_payments(&v))
                    }
                    .await;
                    Event::ArcusFundingPayments { market: i, result: r.map_err(|e| format!("Arcus payments: {e:#}")) }
                });
            }
        }
    }

    // ---- Events

    /// An event, then the trading decisions at once: a fill is hedged and a
    /// moved book requoted the moment the news arrives, not on the next tick.
    #[cfg(test)]
    pub fn handle(&mut self, event: Event) {
        let dirty = self.on_event(event);
        self.decide_dirty(dirty, now_ms());
    }

    fn on_event(&mut self, event: Event) -> u16 {
        let now = now_ms();
        let mut dirty = event_lanes(&event, self.bn_alive_ms);
        if let Event::RhPositionsRest { asked_ms, result } = &event {
            if *asked_ms < self.rh_position_read.0 {
                return 0;
            }
            self.rh_position_read = (*asked_ms, result.is_ok());
        }
        match event {
            Event::Connected { venue, up } => {
                let i = if venue == "arcus" { 0 } else { 1 };
                if self.feeds_up[i] != up {
                    self.note(format!("{venue} feed {}", if up { "connected" } else { "down" }));
                }
                self.feeds_up[i] = up;
                if !up {
                    for m in &mut self.markets {
                        if i == 0 {
                            m.arcus = None;
                            m.arcus_depth = None;
                            m.arcus_ref = None;
                        } else {
                            m.rh = None;
                            m.rh_depth = None;
                            m.rh_ref = None;
                            m.bn_premium = None;
                        }
                    }
                }
            }
            Event::Alive { venue, at_ms } => self.alive_ms[venue] = at_ms,
            Event::Note(text) => self.note(text),
            Event::ArcusBook { market, touch, at_ms } => self.markets[market].arcus = Some((touch, at_ms)),
            // A persistent take needs proof the touch still stands. Without
            // persistence the last touch holds until the next one, as before.
            Event::ArcusBookUnavailable { market } if self.lanes[market].params.take_persistence => {
                let m = &mut self.markets[market];
                m.arcus = None;
                m.arcus_depth = None;
            }
            Event::ArcusBookUnavailable { .. } => {}
            Event::ArcusDepth { market, depth, at_ms } => self.markets[market].arcus_depth = Some((depth, at_ms)),
            Event::RhBook { market, touch, depth, at_ms } => {
                let m = &mut self.markets[market];
                m.rh = Some((touch, at_ms));
                m.rh_depth = Some((depth, at_ms));
                if let Some(anchor) = &mut m.oracle_anchor {
                    anchor.rh.get_or_insert_with(|| touch.mid());
                }
                self.bn_premium_update(market, at_ms);
            }
            Event::RhBookUnavailable { market } if self.lanes[market].params.take_persistence => {
                let m = &mut self.markets[market];
                m.rh = None;
                m.rh_depth = None;
            }
            Event::RhBookUnavailable { .. } => {}
            Event::RhFunding { market, bps_per_hour } => self.markets[market].rh_funding = Some(bps_per_hour),
            Event::ArcusRef { market, oracle, mark, at_ms } => {
                self.markets[market].update_oracle(oracle, mark, at_ms, self.lanes[market].params.stale_ms, self.alive_ms[1]);
            }
            Event::RhRef { market, index, mark, premium, at_ms } => {
                self.markets[market].rh_ref = Some(((index, mark, premium), at_ms));
                let l = &mut self.lanes[market];
                if let Some(refused) = l.price_guard.filter(|g| g.reference != (index, mark)) {
                    l.price_guard = None;
                    l.hedge_retry_at = l.hedge_retry_at.min(refused.at_ms + PRICE_GUARD_MIN_MS);
                }
            }
            Event::Binance { frame, at_ms } => self.on_binance(frame, at_ms),
            Event::BnFeed { conn, up } => {
                let was = self.bn_up.iter().any(|u| *u);
                self.bn_up[conn] = up;
                let any = self.bn_up.iter().any(|u| *u);
                if was != any {
                    self.note(format!("binance feed {}", if any { "connected" } else { "down" }));
                    if !any {
                        for m in &mut self.markets {
                            m.bn = binance::Book::default();
                            m.bn_mids.clear();
                            m.bn_premium = None;
                        }
                    }
                }
            }
            Event::ArcusAccount { channel, snapshot, contents } => self.on_arcus_account(&channel, snapshot, &contents, now),
            Event::RhAccount { snapshot, frame } => self.on_rh_account(snapshot, &frame, now),
            Event::ArcusReply { market, client_id, action, result, timing } => {
                let lag_changed = self.log_timing(market, &client_id, action, &result, timing, now);
                if lag_changed {
                    dirty = ALL_LANES;
                }
                let l = &self.lanes[market];
                if l.params.take_persistence && timing.decided_ms != 0 && matches!(action, "cancel" | "modify" | "maker_status") {
                    let current = l.order_at(&client_id, &client_id).is_some_and(|i| {
                        let o = &l.orders[i];
                        match action {
                            "modify" => o.modifying.is_some_and(|(_, at)| at == timing.decided_ms),
                            "cancel" => o.cancel_ms == Some(timing.decided_ms),
                            _ => o.maker_pending() && o.pending_since() <= timing.decided_ms,
                        }
                    });
                    if !current {
                        return if lag_changed { ALL_LANES } else { 0 };
                    }
                }
                self.on_arcus_reply(market, &client_id, action, result, now);
            }
            Event::HedgeSent { id, client_order_index, result } => return self.on_hedge_sent(id, client_order_index, result, now),
            Event::RhOrders { snapshot, orders, at_ms } => dirty |= self.on_rh_orders(snapshot, &orders, at_ms, now),
            Event::ArcusPositionsRest(Ok(body)) => {
                let rows = items(&body, "positions");
                let row_of = |id: u16| rows.iter().find(|p| p["marketId"].as_u64() == Some(id.into()));
                for (def, m) in MARKETS.iter().zip(&mut self.markets) {
                    m.held.0 = Some(row_of(def.arcus_id).map(signed_arcus_size).unwrap_or(0.0));
                }
                for (lane, def) in MARKETS.iter().enumerate() {
                    let row = row_of(def.arcus_id);
                    let pos = row.map(signed_arcus_size).unwrap_or(0.0);
                    let seq = row.and_then(|r| r["sequenceNumber"].as_u64());
                    self.reconcile_arcus(lane, pos, row.and_then(arcus_entry_price), seq, now);
                }
            }
            Event::ArcusAccountRest(Ok(body)) => self.arcus_equity = number(&body["equity"]).or(self.arcus_equity),
            Event::ArcusRateLimit { rtt_ms, result } => {
                self.arcus_probe_inflight = false;
                self.last_rate_limit_ms = now;
                let ok = result.is_ok();
                let throttled = result.as_ref().is_err_and(|e| e.contains("HTTP 429"));
                match result {
                    Ok(body) => {
                        self.order_budget = pool_left(&body, "order").zip(pool_left(&body, "cancel")).map(|(o, c)| o.min(c / 2.0));
                        self.rate_limit = Some(body);
                    }
                    Err(e) => self.note(format!("read failed: {e}")),
                }
                // A 429 is our read quota, not Arcus latency: no sample, back off 5 s.
                if throttled {
                    self.last_arcus_rtt_ms = now + 4_000;
                    dirty = 0;
                } else if !self.record_arcus_rtt(now, rtt_ms, ok, 0) {
                    dirty = 0;
                }
            }
            Event::ArcusOpenOrders { market: lane, asked_ms, result: Ok(body) } => {
                let rows = body.get("orders").unwrap_or(&body);
                let empty = rows.as_array().is_some_and(Vec::is_empty)
                    || rows.as_object().is_some_and(serde_json::Map::is_empty);
                if empty && self.lanes[lane].orders.is_empty() {
                    let last = &mut self.lanes[lane].orders_clear_ms;
                    *last = Some(last.unwrap_or(0).max(asked_ms));
                } else if !empty {
                    self.lanes[lane].orders_clear_ms = None;
                }
                let orders = items(&body, "orders");
                let mut all_tracked = empty || !orders.is_empty();
                for order in orders {
                    let l = &self.lanes[lane];
                    let cid = order["clientId"].as_str().unwrap_or_default();
                    let oid = order["orderId"].as_str().unwrap_or_default();
                    if l.done_at(oid).is_some_and(|at| at >= asked_ms) {
                        // Asked before Arcus reported it done: the read can predate that.
                        continue;
                    }
                    if l.params.take_persistence && self.maintenance.is_none()
                        && (oid.is_empty() || (!maker_client_id(cid) && l.order_at(cid, oid).is_none())) {
                        // An order from outside this engine blocks the IOC but belongs to its submitter.
                        all_tracked = false;
                        continue;
                    }
                    self.recover_arcus_order(lane, &order, now);
                }
                let l = &mut self.lanes[lane];
                let sync = &mut l.take_orders_sync_ms;
                if all_tracked && sync.is_some_and(|since| asked_ms >= since) {
                    *sync = None;
                } else if !all_tracked && l.params.take_persistence && sync.is_none() {
                    *sync = Some(now);
                }
            }
            Event::ArcusMarkets(Ok(body)) => self.on_markets(&body),
            Event::FundingRates { market, venue, result: Ok(points) } => {
                self.markets[market].rates.merge(venue, points, now);
            }
            Event::ArcusFundingPayments { market, result: Ok(payments) } => self.lanes[market].funding.record_arcus(payments),
            Event::FundingRates { result: Err(e), .. } | Event::ArcusFundingPayments { result: Err(e), .. } => {
                self.note(format!("funding read failed: {e}"));
            }
            Event::ArcusKeys(Ok(body)) => {
                let ours = self.setup.arcus.as_ref().map(|c| c.api_key().to_owned());
                let ok = items(&body, "apiKeys").iter().any(|k| {
                    k["apiKey"].as_str().map(str::to_lowercase) == ours && k["status"] == "ACTIVE"
                        && k["validUntil"].as_u64().is_none_or(|t| t == 0 || t > now)
                });
                self.arcus_key_ok = Some(ok);
                self.note(if ok { "Arcus key is registered and active" } else { "Arcus key is NOT active for this wallet" });
            }
            Event::RhPositionsRest { asked_ms, result: Ok(positions) } => {
                let pos_of = |id: u16| positions.iter().find(|(m, _, _)| *m == id)
                    .map(|(_, qty, entry)| (*qty, *entry)).unwrap_or((0.0, None));
                for (def, m) in MARKETS.iter().zip(&mut self.markets) {
                    m.held.1 = Some(pos_of(def.rh_id).0);
                }
                for (lane, def) in MARKETS.iter().enumerate() {
                    let (pos, entry) = pos_of(def.rh_id);
                    let l = &mut self.lanes[lane];
                    let quiet = !l.hedging() && l.rh_last_trade_ms < asked_ms;
                    match l.rh_pos {
                        None if quiet => {
                            l.rh_pos = Some(pos);
                            l.rh_entry = entry;
                        }
                        Some(old) if (old - pos).abs() <= 1e-9 => {
                            l.rh_mismatch = 0;
                            if quiet {
                                l.rh_entry = entry.or(l.rh_entry);
                            }
                        }
                        Some(old) if quiet => {
                            l.rh_mismatch += 1;
                            if l.rh_mismatch >= 2 {
                                l.rh_pos = Some(pos);
                                l.rh_entry = entry;
                                l.rh_mismatch = 0;
                                self.note_on(lane, format!("rh position reconciled {old} -> {pos}"));
                            }
                        }
                        _ => {}
                    }
                }
            }
            Event::RhAccountRest(Ok(a)) => {
                self.rh_collateral = number(&a["total_asset_value"]).or(self.rh_collateral);
                // `initial_margin_fraction` is a percent here ("5.00"); a market
                // the account never set is absent and runs at rh's default.
                for (lane, def) in MARKETS.iter().enumerate() {
                    self.lanes[lane].rh_imf_read = Some(
                        a["positions"].as_array().into_iter().flatten()
                            .find(|p| p["market_id"].as_u64() == Some(def.rh_id.into()))
                            .and_then(|p| number(&p["initial_margin_fraction"]))
                            .map(|pct| (pct * 100.0).round() as u16),
                    );
                }
            }
            Event::LeverageSet { market_index, initial_margin_fraction, result } => {
                let symbol = MARKETS.iter().find(|m| m.rh_id as i16 == market_index).map_or("?", |m| m.symbol);
                match result {
                    Ok(()) => {
                        self.note(format!("rh {symbol} leverage set to {}", leverage_text(initial_margin_fraction)));
                        // Read the account back in a second to confirm it.
                        self.last_poll[3] = now.saturating_sub(29_000);
                    }
                    Err(e) => self.note(format!("rh {symbol} leverage change failed: {e}")),
                }
            }
            Event::RhDetails(Ok(body)) => {
                for d in items(&body, "order_book_details") {
                    let Some(lane) = rh_market(d["market_id"].as_u64()) else { continue };
                    let imf = |key: &str| number(&d[key]).and_then(|v| u16::try_from(v.round() as i64).ok());
                    let l = &mut self.lanes[lane];
                    l.rh_imf_min = imf("min_initial_margin_fraction");
                    l.rh_imf_default = imf("default_initial_margin_fraction");
                    if let (Some(size), Some(price)) = (d["size_decimals"].as_u64(), d["price_decimals"].as_u64()) {
                        l.rh_units = Some(rh::Units { size_decimals: size as u32, price_decimals: price as u32 });
                        self.refresh_spec(lane);
                    }
                }
            }
            Event::KeyCheck { venue, ok, detail } => {
                self.note(format!("{venue} key check: {detail}"));
                if venue == "rh" {
                    self.rh_key = Some((ok, detail));
                }
            }
            Event::ArcusPositionsRest(Err(e)) | Event::ArcusAccountRest(Err(e))
            | Event::ArcusOpenOrders { result: Err(e), .. } | Event::ArcusMarkets(Err(e)) | Event::ArcusKeys(Err(e))
            | Event::RhAccountRest(Err(e)) | Event::RhDetails(Err(e)) => self.note(format!("read failed: {e}")),
            Event::RhPositionsRest { result: Err(e), .. } => self.note(format!("rh positions read failed: {e}")),
        }
        dirty
    }

    /// An Arcus position read over REST. REST can be older than the live
    /// channel: a row with a newer sequence number wins at once; otherwise a
    /// disagreement is adopted only when seen on two reads in a row, while quiet.
    fn reconcile_arcus(&mut self, lane: usize, pos: f64, entry: Option<f64>, seq: Option<u64>, now: u64) {
        let l = &self.lanes[lane];
        let quiet = now.saturating_sub(l.arcus_last_fill_ms) > 3_000 && !l.orders.iter().any(|o| o.ioc);
        match l.arcus_pos {
            None => {
                self.set_arcus_pos(lane, pos, entry, now, false);
                if let Some(q) = seq {
                    self.lanes[lane].arcus_pos_seq = q;
                }
            }
            Some(old) if (old - pos).abs() <= 1e-9 => {
                let l = &mut self.lanes[lane];
                l.arcus_mismatch = 0;
                l.arcus_pos_confirmed |= l.arcus_pos_from_ws && seq.is_none_or(|q| q >= l.arcus_pos_seq);
                if pos.abs() > 1e-9 && seq.map_or(l.arcus_entry.is_none(), |q| q >= l.arcus_pos_seq) {
                    l.arcus_entry = entry.or(l.arcus_entry);
                }
            }
            Some(old) => {
                self.lanes[lane].arcus_mismatch += 1;
                let l = &self.lanes[lane];
                if seq.is_some_and(|q| q > l.arcus_pos_seq) || (quiet && l.arcus_mismatch >= 2) {
                    self.note_on(lane, format!("Arcus position reconciled {old} -> {pos}"));
                    self.set_arcus_pos(lane, pos, entry, now, false);
                    let l = &mut self.lanes[lane];
                    l.arcus_mismatch = 0;
                    if let Some(q) = seq {
                        l.arcus_pos_seq = q;
                    }
                }
            }
        }
    }

    fn on_markets(&mut self, body: &Value) {
        let listed = items(body, "markets");
        for (lane, def) in MARKETS.iter().enumerate() {
            let Some(m) = listed.iter().find(|r| r["marketId"].as_u64() == Some(def.arcus_id.into())) else { continue };
            let market = &mut self.markets[lane];
            market.off_hours = m["isOutsideRth"].as_bool();
            // Arcus includes the off-hours financing override in this forecast.
            market.next_arcus_funding = number(&m["nextFundingRate"])
                .map(|rate| rate * 1e4)
                .zip(m["nextFundingAt"].as_u64().and_then(|time| time.checked_mul(1000)));
            let l = &mut self.lanes[lane];
            l.taker_fee_bps = m["effectiveTakerFeePpm"].as_f64().map(|p| p / 100.0).unwrap_or(l.taker_fee_bps);
            l.maker_fee_bps = m["effectiveMakerFeePpm"].as_f64().map(|p| p / 100.0).unwrap_or(l.maker_fee_bps);
            let tick = number(&m["tickSize"]);
            let step = number(&m["stepSize"]);
            let min = number(&m["minOrderNotional"]);
            // Off-hours only; the keys read null in regular hours.
            let outside = m["isOutsideRth"].as_bool() == Some(true);
            let bound = |key: &str| number(&m[key]).filter(|v| outside && *v > 0.0);
            if let (Some(tick), Some(step)) = (tick, step) {
                l.spec = Some(Spec {
                    tick,
                    step,
                    lot: 0.0,
                    rh_tick: 0.0,
                    min_entry_usd: 10.0,
                    min_order_usd: min.unwrap_or(5.0),
                    lower_bound: bound("lowerTradingBound"),
                    upper_bound: bound("upperTradingBound"),
                });
                self.refresh_spec(lane);
            }
        }
    }

    fn refresh_spec(&mut self, lane: usize) {
        let l = &mut self.lanes[lane];
        if let (Some(spec), Some(units)) = (&mut l.spec, l.rh_units) {
            spec.lot = 10f64.powi(-(units.size_decimals as i32)).max(spec.step);
            spec.rh_tick = 10f64.powi(-(units.price_decimals as i32));
        }
    }

    fn on_arcus_account(&mut self, channel: &str, snapshot: bool, contents: &Value, now: u64) {
        match channel {
            "positions" => {
                let rows = items(contents, "positions");
                let last = contents["lastSequenceId"].as_u64().unwrap_or(0);
                for (lane, def) in MARKETS.iter().enumerate() {
                    let id = u64::from(def.arcus_id);
                    let mut mine = rows.iter().filter(|p| p["marketId"].as_u64() == Some(id));
                    if snapshot {
                        let row = mine.next();
                        self.set_arcus_pos(lane, row.map(signed_arcus_size).unwrap_or(0.0),
                            row.and_then(arcus_entry_price), now, true);
                        self.lanes[lane].arcus_pos_seq = last;
                    } else {
                        for p in mine {
                            let seq = p["sequenceNumber"].as_u64().unwrap_or(u64::MAX);
                            if seq != u64::MAX && seq < self.lanes[lane].arcus_pos_seq {
                                continue;
                            }
                            if seq != u64::MAX {
                                self.lanes[lane].arcus_pos_seq = seq;
                            }
                            self.set_arcus_pos(lane, signed_arcus_size(p), arcus_entry_price(p), now, true);
                        }
                    }
                }
            }
            "orders" => {
                for o in items(contents, "orders") {
                    self.on_order_update(&o, now);
                }
            }
            "userFills" => {
                // The snapshot re-lists history; only live frames are new fills,
                // and the ledger's trade ids keep a reconnect from double-booking.
                for f in items(contents, "fills") {
                    self.on_fill(&f, now, snapshot);
                }
            }
            "account" => {
                if let Some(e) = number(&contents["equity"]) {
                    self.arcus_equity = Some(e);
                }
            }
            _ => {}
        }
    }

    fn on_order_update(&mut self, o: &Value, now: u64) {
        let cid = o["clientId"].as_str().unwrap_or_default();
        let oid = o["orderId"].as_str().unwrap_or_default();
        if let Some((lane, i)) = self.lanes.iter().enumerate().find_map(|(lane, l)| l.order_at(cid, oid).map(|i| (lane, i))) {
            self.apply_arcus_order(lane, i, o, now);
        } else if matches!(o["state"].as_str().or(o["status"].as_str()), Some("OPEN" | "PARTIALLY_FILLED"))
            && let Some(lane) = arcus_market(o["marketId"].as_u64()) {
            if self.lanes[lane].done_at(oid).is_some() {
                self.log(lane, now, json!({"kind": "arcus_stale_order", "client_id": cid, "order_id": oid, "price": o["price"]}));
                return;
            }
            let l = &mut self.lanes[lane];
            if self.maintenance.is_some() || (l.params.take_persistence && maker_client_id(cid)) {
                // A place or modify may land after an empty open-orders response.
                self.recover_arcus_order(lane, o, now);
            } else if l.params.take_persistence {
                let start_read = l.armed && l.take_orders_sync_ms.is_none();
                l.take_orders_sync_ms = Some(now);
                if start_read {
                    self.spawn_open_orders(lane);
                }
            }
        }
    }

    fn recover_arcus_order(&mut self, lane: usize, order: &Value, now: u64) {
        let Some(id) = order["orderId"].as_str().filter(|id| !id.is_empty()) else { return };
        let cid = order["clientId"].as_str().unwrap_or_default();
        if let Some(i) = self.lanes[lane].order_at(cid, id) {
            self.lanes[lane].orders[i].order_id.get_or_insert_with(|| id.to_owned());
            return;
        }
        self.note_on(lane, format!("cancelling leftover Arcus order {id}"));
        let l = &mut self.lanes[lane];
        l.orders_clear_ms = None;
        let i = l.orders.len();
        l.orders.push(Live {
            client_id: cid.to_owned(),
            order_id: Some(id.to_owned()),
            side: if order["side"] == "SELL" { Side::Ask } else { Side::Bid },
            role: Role::Exit,
            price: number(&order["price"]).unwrap_or(0.0),
            qty: number(&order["remainingSize"]).unwrap_or(0.0),
            state: LiveState::Open,
            ioc: false,
            sent_ms: now,
            cancel_ms: None,
            next_order_check_ms: 0,
            size: number(&order["originalSize"]).unwrap_or(0.0),
            reduce_only: order["reduceOnly"].as_bool().unwrap_or(false),
            modifying: None,
            toward_since: None,
            cancel_by_client: false,
            cancel_ack_us: None,
            opened_us: arcus_us(&order["createdAt"]).or_else(|| arcus_us(&order["updatedAt"])),
            client_cancel_failed: false,
            status_misses: 0,
        });
        self.cancel(lane, i, now);
    }

    fn apply_arcus_order(&mut self, lane: usize, i: usize, o: &Value, now: u64) {
        let oid = o["orderId"].as_str().unwrap_or_default();
        let state = o["state"].as_str().or(o["status"].as_str()).unwrap_or("");
        let l = &self.lanes[lane];
        let live = &l.orders[i];
        let ioc = live.ioc;
        let protected_maker = l.params.take_persistence && !ioc;
        let old_id = live.order_id.as_deref();
        // A modify's first leg: CANCELED at the old price, re-placed by the
        // next update. Its remaining size is not evidence of a fill.
        if o["cancelReason"] == "MODIFY_CANCELED" {
            if protected_maker && old_id == Some(oid) && let Some(filled) = number(&o["filledSize"]) {
                let remaining = (number(&o["originalSize"]).unwrap_or(live.size) - filled).clamp(0.0, live.qty);
                self.order_filled_to(lane, i, remaining, now);
            } else if !protected_maker && !oid.is_empty() {
                self.lanes[lane].orders[i].order_id = Some(oid.to_owned());
            }
            return;
        }
        let price = number(&o["price"]).filter(|p| *p > 0.0);
        let amended = protected_maker && !oid.is_empty() && live.at_amendment_price(price);
        let replaced = amended && old_id != Some(oid);
        // A terminal non-modify event for the original order leaves nothing to amend.
        let original_gone = old_id.is_some_and(|id| id == oid)
            && matches!(state, "FILLED" | "CANCELED" | "CANCELLED" | "EXPIRED");
        let awaiting_amendment = protected_maker && live.modifying.is_some() && !amended && !original_gone;
        if protected_maker && old_id.is_some() && old_id != Some(oid) && !oid.is_empty()
            && (live.modifying.is_none() || awaiting_amendment) {
            return;
        }
        let remaining = match (ioc, state) {
            (true, "FILLED" | "OPEN" | "PARTIALLY_FILLED" | "CANCELED" | "CANCELLED" | "EXPIRED") => {
                number(&o["filledSize"]).map(|filled| live.size - filled)
                    .or_else(|| number(&o["remainingSize"]))
                    .or((state == "FILLED").then_some(0.0))
            }
            (true, _) => None,
            (false, "FILLED") => Some(0.0),
            (false, "REJECTED") if protected_maker => None,
            (false, _) if protected_maker => number(&o["remainingSize"])
                .or_else(|| number(&o["filledSize"]).map(|filled| number(&o["originalSize"]).unwrap_or(live.size) - filled))
                .map(|remaining| remaining.clamp(0.0, live.qty)),
            (false, _) => number(&o["remainingSize"]),
        };
        if !oid.is_empty() && !awaiting_amendment {
            self.lanes[lane].orders[i].order_id = Some(oid.to_owned());
        }
        if (ioc || protected_maker) && remaining.is_none() && matches!(state, "CANCELED" | "CANCELLED" | "EXPIRED") {
            // Query the order for the filled total before releasing its reservation.
            let live = &mut self.lanes[lane].orders[i];
            if protected_maker && !awaiting_amendment && live.state != LiveState::Cancelling {
                live.state = LiveState::Cancelling;
                live.cancel_ms = Some(now);
                live.next_order_check_ms = now;
            }
            return;
        }
        if let Some(rem) = remaining {
            self.order_filled_to(lane, i, rem, now);
        }
        if awaiting_amendment {
            return;
        }
        match state {
            "OPEN" | "PARTIALLY_FILLED" => {
                let open_us = arcus_us(&o["createdAt"])
                    .or_else(|| arcus_us(&o["updatedAt"]))
                    .or_else(|| arcus_us(&o["updateTime"]));
                let l = &mut self.lanes[lane];
                let live = &mut l.orders[i];
                if replaced {
                    live.opened_us = open_us;
                } else {
                    live.opened_us = live.opened_us.or(open_us);
                }
                // A cancel by client id already covers the replacement: it stays Cancelling.
                if live.state == LiveState::Placing || (replaced && !live.cancel_by_client) {
                    live.state = LiveState::Open;
                    live.cancel_ms = None;
                }
                if let Some(price) = price {
                    if !live.ioc && price != live.price {
                        let side = side_index(live.side);
                        l.last_maker_change[side] = Some(MakerBookChange { pending_price: None, ..MakerBookChange::from_order(live, now) });
                    }
                    live.price = price;
                }
                if live.modifying.take().is_some() {
                    live.sent_ms = now;
                }
                let re_cancel = live.state == LiveState::Cancelling
                    && live.cancel_by_client
                    && live.order_id.is_some()
                    && live.modifying.is_none()
                    && live.cancel_ack_us.is_some_and(|ack_us| open_us.is_none_or(|t| t >= ack_us));
                if re_cancel {
                    self.retry_cancel_by_id(lane, i, now, "opened after client-id cancel ack");
                }
            }
            "FILLED" | "CANCELED" | "CANCELLED" | "REJECTED" | "EXPIRED" => {
                let was_cancelling = self.lanes[lane].orders[i].state == LiveState::Cancelling;
                let known_oid = if oid.is_empty() {
                    self.lanes[lane].orders[i].order_id.clone().unwrap_or_default()
                } else {
                    oid.to_owned()
                };
                let reason = o["rejectionReason"].as_str().unwrap_or("").to_owned();
                let cancel_not_found = state == "REJECTED" && was_cancelling && reason.to_uppercase().contains("ORDER_NOT_FOUND");
                let live = if state == "REJECTED" && !cancel_not_found {
                    self.retire_order(lane, i, now)
                } else {
                    self.retire_done(lane, i, &known_oid, now)
                };
                if state == "REJECTED" {
                    let crossing = reason.to_uppercase().contains("POST") || reason.to_uppercase().contains("ALO")
                        || reason.to_uppercase().contains("CROSS") || reason.to_uppercase().contains("LIQUIDITY");
                    self.note_on(lane, format!("Arcus rejected {} {:?}: {reason}", live.client_id, live.side));
                    if protected_maker && live.probe() {
                        self.probe_failed(lane, now, true);
                    } else if !cancel_not_found && !crossing && !self.bound_reject(lane, &reason) {
                        self.count_reject(lane);
                    }
                } else if state == "FILLED" || live.ioc {
                    self.lanes[lane].rejects = 0;
                }
            }
            _ => {}
        }
    }

    /// Order `i` has `remaining` left. A drop since the last update is a
    /// fill the position must still show.
    fn order_filled_to(&mut self, lane: usize, i: usize, remaining: f64, now: u64) {
        let l = &mut self.lanes[lane];
        let o = &mut l.orders[i];
        // REST and websocket IOC snapshots can arrive out of order.
        let remaining = if o.ioc { remaining.clamp(0.0, o.qty) } else { remaining };
        let filled = o.qty - remaining;
        o.qty = remaining;
        if filled > 1e-12 {
            l.awaiting_ioc_position |= o.ioc;
            l.awaiting_maker_position |= !o.ioc && l.params.take_persistence;
            l.unconfirmed += if o.side == Side::Bid { filled } else { -filled };
            self.settle_unconfirmed(lane, now);
        }
    }

    /// A change in the Arcus position, matched against our reported fills.
    fn set_arcus_pos(&mut self, lane: usize, pos: f64, entry: Option<f64>, now: u64, from_ws: bool) {
        let l = &mut self.lanes[lane];
        if let Some(old) = l.arcus_pos {
            l.unconfirmed -= pos - old;
        }
        if l.arcus_pos != Some(pos) {
            l.arcus_pos_confirmed = false;
            l.arcus_pos_from_ws = false;
            l.arcus_entry = None;
        }
        l.arcus_entry = if pos.abs() > 1e-9 { entry.or(l.arcus_entry) } else { None };
        l.arcus_pos_from_ws |= from_ws;
        l.arcus_pos = Some(pos);
        self.settle_unconfirmed(lane, now);
    }

    fn settle_unconfirmed(&mut self, lane: usize, now: u64) {
        let l = &mut self.lanes[lane];
        if l.unconfirmed.abs() < 1e-9 {
            l.unconfirmed = 0.0;
            l.awaiting_ioc_position = false;
            l.awaiting_maker_position = false;
            if l.unconfirmed_since.take().is_some() {
                l.arcus_pos_confirmed = true;
            }
        } else {
            l.unconfirmed_since.get_or_insert(now);
        }
    }

    /// An off-hours trading-bound reject: the market sits on its band, which
    /// is no fault of ours, so it is no strike toward the halt. The bounds are
    /// read again at once in case they moved.
    fn bound_reject(&mut self, lane: usize, reason: &str) -> bool {
        let hit = reason.to_uppercase().contains("TRADING_BOUND");
        if hit {
            self.lanes[lane].bounds_ms = 0;
        }
        hit
    }

    fn count_reject(&mut self, lane: usize) {
        self.lanes[lane].rejects += 1;
        if self.lanes[lane].rejects >= 3 {
            if self.lanes[lane].flattening {
                self.lanes[lane].flattening = false;
                self.note_on(lane, "flatten stopped after three Arcus rejections");
            }
            self.halt(lane, "three Arcus order rejections in a row");
        }
    }

    fn on_fill(&mut self, f: &Value, now: u64, snapshot: bool) {
        let Some(trade_id) = f["tradeId"].as_str().map(str::to_owned) else { return };
        let Some(lane) = arcus_market(f["marketId"].as_u64()) else { return };
        if self.fill_ids.contains(&trade_id) {
            return;
        }
        if snapshot {
            // History from before this process: book it if the ledger never saw it.
            let created_ms = f["createdAt"].as_u64().map(|us| us / 1000).unwrap_or(0);
            if created_ms + 86_400_000 < now {
                return;
            }
        }
        let (Some(qty), Some(price)) = (number(&f["size"]), number(&f["price"])) else { return };
        let side = if f["side"] == "SELL" { Side::Ask } else { Side::Bid };
        let signed = if side == Side::Bid { qty } else { -qty };
        let paid = number(&f["fee"]);
        let fee = paid.unwrap_or(0.0);
        let maker = f["role"] == "MAKER";
        self.fill_ids.insert(trade_id.clone());
        let l = &mut self.lanes[lane];
        // A fill on the side ends a `retreat_cancel` shortcut: the usual rules decide what goes up next.
        l.retreats[side_index(side)] = None;
        l.cash_arcus -= signed * price + fee;
        l.fees_arcus += fee;
        // The fill ledger's position before this fill: a fill against it shrinks it.
        let before = l.open_arcus_costs.qty;
        if signed != 0.0 && price > 0.0 {
            l.open_arcus_costs.fill(signed, price, paid, arcus_taker(f));
        }
        l.arcus_last_fill_ms = now;
        let lead = self.lead(lane, now);
        let bn = self.markets[lane].bn;
        let gap = self.markets[lane].ref_gap.gap();
        let gap_min = self.effective_ref_gap_min(lane);
        let p = &self.lanes[lane].params;
        let (gap_on, hold_on) = (p.ref_gap_filter, p.ref_gap_hold);
        let would_hold = before * signed < 0.0 && refgap::holds(before, gap, p.ref_gap_hold_min);
        self.log(lane, now, json!({"kind": "arcus_fill", "trade_id": trade_id, "order_id": f["orderId"],
            "client_id": f["clientId"], "signed_qty": signed, "price": price, "fee": paid, "role": f["role"],
            "created_us": f["createdAt"], "lead_bps": lead,
            "ref_gap_bph": gap, "ref_gap_ok": refgap::allows(side, gap, gap_min), "ref_gap_filter": gap_on,
            "ref_gap_would_hold": would_hold, "ref_gap_hold": hold_on,
            "bn_bid": bn.touch.map(|t| t.bid), "bn_ask": bn.touch.map(|t| t.ask),
            "bn_bid_size": bn.touch.map(|t| t.bid_size), "bn_ask_size": bn.touch.map(|t| t.ask_size),
            "bn_age_ms": bn.touch.map(|_| now.saturating_sub(bn.at_ms))}));
        self.note_on(lane, format!("Arcus {} {qty} @ {price} ({})", if signed > 0.0 { "bought" } else { "sold" },
            if maker { "maker" } else { "taker" }));
        let l = &mut self.lanes[lane];
        l.fills.push_front(FillRow { trade_id, ts: now, side, qty, price, fee, maker, hedged_qty: 0.0, hedge_notional: 0.0, lead_bps: lead });
        l.fills.truncate(100);
    }

    fn on_rh_account(&mut self, snapshot: bool, frame: &Value, now: u64) {
        let Some(account) = self.setup.rh_account else { return };
        if snapshot {
            let positions = &frame["positions"];
            let entries: Vec<&Value> = match positions {
                Value::Object(m) => m.values().collect(),
                Value::Array(a) => a.iter().collect(),
                _ => Vec::new(),
            };
            for (lane, def) in MARKETS.iter().enumerate() {
                let (pos, entry) = entries
                    .iter()
                    .find(|p| p["market_id"].as_u64() == Some(def.rh_id.into()))
                    .and_then(|p| rh_position(p))
                    .unwrap_or((0.0, None));
                self.lanes[lane].rh_pos = Some(pos);
                self.lanes[lane].rh_entry = entry;
            }
        }
        let mut matched_hedge: Vec<Vec<u64>> = vec![Vec::new(); MARKETS.len()];
        let trades = frame["trades"].as_object().map(|m| m.values().cloned().collect::<Vec<_>>()).unwrap_or_default();
        for list in trades {
            for t in list.as_array().into_iter().flatten() {
                let Some(lane) = rh_market(t["market_id"].as_u64()) else { continue };
                let id = t["trade_id"].to_string();
                if self.rh_trade_ids.contains(&id) {
                    continue;
                }
                let sign = if t["bid_account_id"].as_i64() == Some(account) {
                    1.0
                } else if t["ask_account_id"].as_i64() == Some(account) {
                    -1.0
                } else {
                    continue;
                };
                self.rh_trade_ids.insert(id.clone());
                // The snapshot's own positions already include its listed trades.
                if snapshot {
                    continue;
                }
                let (Some(size), Some(price)) = (number(&t["size"]), number(&t["price"])) else { continue };
                let signed = sign * size;
                let l = &mut self.lanes[lane];
                if let Some(p) = &mut l.rh_pos {
                    l.rh_entry = entry_after_trade(*p, l.rh_entry, signed, price);
                    *p += signed;
                }
                l.rh_last_trade_ms = now;
                l.cash_rh -= signed * price;
                if let Some(flight) = l.flights.iter().find(|f| f.tx_hash.as_deref().is_some_and(|h| t["tx_hash"].as_str() == Some(h))) {
                    matched_hedge[lane].push(flight.id);
                }
                // `is_maker_ask`: the ask side made the trade.
                let maker = t["is_maker_ask"].as_bool().map(|ask_made| ask_made == (sign < 0.0));
                // The account trade feed reports the fee rate in parts per
                // million and omits zero. Use this account's side of the fill.
                let fee_field = if maker == Some(true) { "maker_fee" } else { "taker_fee" };
                let fee_usd = size * price * number(&t[fee_field]).unwrap_or(0.0) / 1e6;
                self.log(lane, now, json!({"kind": "rh_trade", "trade_id": id, "signed_qty": signed,
                    "price": price, "maker": maker, "tx_hash": t["tx_hash"], "fee_usd": fee_usd}));
                let l = &mut self.lanes[lane];
                l.rh_trades.push_front(json!({"ts": now, "trade_id": id, "signed_qty": signed, "price": price, "maker": maker}));
                l.rh_trades.truncate(40);
                self.attribute_hedge(lane, signed, price);
            }
        }
        for (lane, matched) in matched_hedge.into_iter().enumerate() {
            if !matched.is_empty() {
                self.lanes[lane].flights.retain(|f| !matched.contains(&f.id));
                self.lanes[lane].hedge_errors = 0;
                self.lanes[lane].price_guard_refusals = 0;
                self.lanes[lane].fast_misses = 0;
            }
        }
    }

    /// Credit an rh trade to the oldest Arcus fill of the opposite sign still unhedged.
    fn attribute_hedge(&mut self, lane: usize, signed: f64, price: f64) {
        let mut left = signed.abs();
        for row in self.lanes[lane].fills.iter_mut().rev() {
            let opposite = (row.side == Side::Bid) == (signed < 0.0);
            let open = row.qty - row.hedged_qty;
            if !opposite || open <= 1e-12 || left <= 1e-12 {
                continue;
            }
            let take = open.min(left);
            row.hedged_qty += take;
            row.hedge_notional += take * price;
            left -= take;
        }
    }

    fn on_arcus_reply(&mut self, lane: usize, client_id: &str, action: &'static str, result: Result<arcus_api::Reply, String>, now: u64) {
        let persist = self.lanes[lane].params.take_persistence;
        let i = self.lanes[lane].order_at(client_id, if matches!(action, "cancel" | "maker_status") { client_id } else { "" });
        if action == "place" || action == "cancel" {
            let kind = if action == "place" { "arcus_place_reply" } else { "arcus_cancel_reply" };
            let mut event = json!({"kind": kind, "client_id": client_id});
            match &result {
                Ok(reply) => {
                    event["http_status"] = json!(reply.status);
                    event["body"] = reply.body.clone();
                }
                Err(error) => event["error"] = json!(error),
            }
            self.log(lane, now, event);
        }
        match (action, result) {
            ("ioc_status" | "maker_status", Ok(reply)) if reply.ok() => {
                let Some(i) = i else { return };
                let live = &self.lanes[lane].orders[i];
                let oid = live.order_id.as_deref();
                let key = if reply.body.get("orders").is_some() { "orders" } else { "order" };
                let orders = items(&reply.body, key);
                let order = orders.iter().filter(|row| row["cancelReason"] != "MODIFY_CANCELED").find(|row| {
                    let row_id = row["orderId"].as_str();
                    if action == "maker_status" && live.modifying.is_some() {
                        return row_id.is_some() && row["clientId"].as_str() == Some(client_id)
                            && live.at_amendment_price(number(&row["price"]));
                    }
                    oid.is_some_and(|id| row_id == Some(id))
                        || (oid.is_none_or(|_| action == "ioc_status") && row["clientId"].as_str() == Some(client_id))
                }).or_else(|| {
                    orders.iter().find(|row| oid.is_some_and(|id| row["orderId"].as_str() == Some(id))
                        && row["cancelReason"] != "MODIFY_CANCELED")
                });
                if let Some(order) = order {
                    let original_still_open = live.modifying.is_some() && !live.at_amendment_price(number(&order["price"]));
                    let check_delay = if live.state == LiveState::Cancelling { CANCEL_CHECK_DELAY_MS } else { ORDER_CHECK_DELAY_MS };
                    let row_oid = order["orderId"].as_str().filter(|id| !id.is_empty());
                    let retry_cancel = action == "maker_status" && (live.state == LiveState::Cancelling || original_still_open)
                        && matches!(order["state"].as_str().or(order["status"].as_str()), Some("OPEN" | "PARTIALLY_FILLED"))
                        && now.saturating_sub(live.pending_since()) >= check_delay
                        && row_oid.is_some() && (oid.is_none() || oid == row_oid);
                    self.lanes[lane].orders[i].status_misses = 0;
                    self.apply_arcus_order(lane, i, order, now);
                    if retry_cancel && self.lanes[lane].orders.get(i).is_some_and(|o| o.client_id == client_id && (o.state == LiveState::Cancelling || original_still_open)) {
                        let live = &mut self.lanes[lane].orders[i];
                        live.state = LiveState::Open;
                        live.cancel_ms = None;
                        live.cancel_by_client = false;
                        live.cancel_ack_us = None;
                        // A fresh read still sees the original resting. Try canceling it by ID,
                        // while keeping the amendment pending in case the replacement won.
                        self.send_cancel(lane, i, now);
                    }
                } else if reply.body.get("orders").is_some()
                    && live.order_id.is_none()
                    && live.modifying.is_none()
                {
                    let (misses, age_ms, kind) = {
                        let o = &mut self.lanes[lane].orders[i];
                        o.status_misses = o.status_misses.saturating_add(1);
                        (o.status_misses, now.saturating_sub(o.sent_ms), if o.ioc { "IOC" } else { "maker" })
                    };
                    if misses >= UNCONFIRMED_PLACE_MISSES && age_ms >= UNCONFIRMED_PLACE_MIN_AGE_MS {
                        self.note_on(lane, format!("Arcus {kind} {client_id} absent from {misses} order-status reads after {age_ms}ms; retiring unconfirmed place"));
                        self.retire_order(lane, i, now);
                        self.spawn_open_orders(lane);
                    }
                }
            }
            ("ioc_status" | "maker_status", _) => {
                // A failed read or missing row cannot prove the request didn't reach Arcus.
            }
            ("place", Ok(reply)) if reply.ok() => {
                let Some(i) = i else { return };
                let live = &self.lanes[lane].orders[i];
                if live.ioc || (persist && !live.probe()) {
                    if !live.ioc && live.state != LiveState::Placing && !(live.state == LiveState::Cancelling && live.order_id.is_none()) {
                        // A websocket update already resolved the place and may have started an amendment.
                        return;
                    }
                    self.apply_arcus_order(lane, i, &reply.body, now);
                    return;
                }
                if let Some(id) = reply.body["orderId"].as_str() {
                    self.lanes[lane].orders[i].order_id = Some(id.to_owned());
                }
                // The REST reply already carries the order's status (OPEN on a
                // rest, REJECTED when ALO would have crossed).
                let status = reply.body["status"].as_str().unwrap_or("");
                let remaining = if status == "FILLED" { Some(0.0) } else { number(&reply.body["remainingSize"]) };
                if let (Some(rem), false) = (remaining, status == "REJECTED") {
                    self.order_filled_to(lane, i, rem, now);
                }
                match status {
                    "REJECTED" => {
                        let probe = self.lanes[lane].orders.remove(i).probe();
                        let reason = reply.body["rejectionReason"].as_str().unwrap_or("").to_uppercase();
                        self.note_on(lane, format!("Arcus rejected {client_id}: {reason}"));
                        let crossing = reason.contains("POST") || reason.contains("ALO") || reason.contains("CROSS") || reason.contains("LIQUIDITY");
                        if probe {
                            self.probe_failed(lane, now, true);
                        } else if !crossing && !self.bound_reject(lane, &reason) {
                            self.count_reject(lane);
                        }
                    }
                    "FILLED" | "CANCELED" | "CANCELLED" | "EXPIRED" => {
                        self.retire_done(lane, i, reply.body["orderId"].as_str().unwrap_or_default(), now);
                    }
                    _ => {
                        let open_us = arcus_us(&reply.body["createdAt"])
                            .or_else(|| arcus_us(&reply.body["updatedAt"]))
                            .or_else(|| arcus_us(&reply.body["updateTime"]));
                        let l = &mut self.lanes[lane];
                        if l.orders[i].state == LiveState::Placing {
                            l.orders[i].state = LiveState::Open;
                        }
                        l.orders[i].opened_us = l.orders[i].opened_us.or(open_us);
                        let re_cancel = l.orders[i].state == LiveState::Cancelling
                            && l.orders[i].cancel_by_client
                            && l.orders[i].order_id.is_some()
                            && l.orders[i].modifying.is_none()
                            && l.orders[i].cancel_ack_us.is_some_and(|ack_us| open_us.is_none_or(|t| t >= ack_us));
                        if re_cancel {
                            self.retry_cancel_by_id(lane, i, now, "opened after client-id cancel ack");
                        }
                    }
                }
            }
            ("place", outcome) => {
                // An orders event can resolve an IOC before the HTTP task replies.
                if i.is_none() && (persist || client_id.starts_with('t')) {
                    return;
                }
                let uncertain = match &outcome {
                    Ok(reply) => matches!(reply.status, 408 | 409 | 500..=599),
                    Err(_) => true,
                };
                if uncertain && i.is_some_and(|i| self.lanes[lane].orders[i].ioc) {
                    self.note_on(lane, format!("Arcus IOC {client_id} has an uncertain place outcome; awaiting order status"));
                    return;
                }
                if persist && i.is_some_and(|i| {
                    let o = &self.lanes[lane].orders[i];
                    o.state != LiveState::Placing && !(o.state == LiveState::Cancelling && o.order_id.is_none())
                }) {
                    return;
                }
                if uncertain && persist && i.is_some() {
                    self.note_on(lane, format!("Arcus maker {client_id} has an uncertain place outcome; awaiting order status"));
                    return;
                }
                if uncertain && self.maintenance.is_some() && i.is_some() {
                    self.note_on(lane, format!("Arcus order {client_id} has an uncertain place outcome; checking before maintenance is clear"));
                    return;
                }
                let text = match outcome {
                    Ok(reply) => reply.error_text(),
                    Err(e) => e,
                };
                if let Some(i) = i {
                    self.lanes[lane].orders.remove(i);
                }
                let upper = text.to_uppercase();
                let crossing = upper.contains("ALO") || upper.contains("POST") || upper.contains("CROSS") || upper.contains("TAKE LIQUIDITY");
                self.note_on(lane, format!("Arcus place {client_id} failed: {text}"));
                if client_id.starts_with('p') {
                    self.probe_failed(lane, now, !uncertain);
                } else if !crossing && !self.bound_reject(lane, &text) {
                    self.count_reject(lane);
                }
            }
            ("modify", Ok(reply)) if reply.ok() => {
                // 202 ACK: the orders channel carries the outcome. A 200 already has it.
                let Some(i) = i else { return };
                if persist {
                    let Some((target, _)) = self.lanes[lane].orders[i].modifying else { return };
                    let mut order = reply.body;
                    if !matches!(order["status"].as_str(), Some("OPEN" | "PARTIALLY_FILLED" | "FILLED" | "CANCELED" | "CANCELLED" | "REJECTED" | "EXPIRED")) {
                        return;
                    }
                    if order["orderId"].as_str().is_some() && order.get("price").is_none() {
                        order["price"] = json!(target);
                    }
                    self.apply_arcus_order(lane, i, &order, now);
                    return;
                }
                let l = &mut self.lanes[lane];
                match reply.body["status"].as_str().unwrap_or("") {
                    "OPEN" | "PARTIALLY_FILLED" => {
                        let order = &mut l.orders[i];
                        if let Some((price, _)) = order.modifying.take() {
                            if let Some(id) = reply.body["orderId"].as_str().filter(|id| !id.is_empty()) {
                                order.order_id = Some(id.to_owned());
                            }
                            l.last_maker_change[side_index(order.side)] = Some(MakerBookChange::from_order(order, now));
                            order.price = price;
                            order.sent_ms = now;
                        }
                    }
                    "REJECTED" | "CANCELED" | "CANCELLED" | "FILLED" => {
                        // The engine refused the new order and dropped the old one; the
                        // orders channel reports any fill.
                        self.retire_order(lane, i, now);
                    }
                    _ => {}
                }
            }
            ("modify", outcome) => {
                if persist && i.is_some() && match &outcome {
                    Ok(reply) => matches!(reply.status, 408 | 409 | 500..=599),
                    Err(_) => true,
                } {
                    self.note_on(lane, format!("Arcus maker {client_id} has an uncertain amendment; awaiting order status"));
                    return;
                }
                let text = match outcome {
                    Ok(reply) => reply.error_text(),
                    Err(e) => e,
                };
                // A refused request leaves the original resting where it was.
                if let Some(i) = i {
                    self.lanes[lane].orders[i].modifying = None;
                }
                self.note_on(lane, format!("Arcus modify {client_id} failed: {text}"));
                let upper = text.to_uppercase();
                if !(upper.contains("ALO") || upper.contains("POST") || upper.contains("CROSS") || upper.contains("ORDER_NOT_FOUND")) && !self.bound_reject(lane, &upper) {
                    self.count_reject(lane);
                }
            }
            ("cancel", Ok(reply)) if reply.ok() => {
                if let Some(i) = i {
                    let live = &self.lanes[lane].orders[i];
                    if live.cancel_by_client && reply.body["status"] == "CANCEL_ACKNOWLEDGED" {
                        let ack_us = arcus_us(&reply.body["updateTime"]).unwrap_or(0);
                        self.lanes[lane].orders[i].cancel_ack_us = Some(ack_us);
                        let live = &self.lanes[lane].orders[i];
                        if live.state == LiveState::Cancelling
                            && live.order_id.is_some()
                            && live.modifying.is_none()
                            && live.opened_us.is_some_and(|open_us| open_us >= ack_us)
                        {
                            self.retry_cancel_by_id(lane, i, now, "opened after client-id cancel ack");
                        }
                        return;
                    }
                    // A client-id cancel of an order not yet seen open, or of one a modify
                    // may have replaced: the reply can name an order the orders channel has
                    // not shown us yet. That channel (or the status read) settles it, in
                    // order, so a late OPEN cannot outlive the order it belongs to.
                    if live.cancel_by_client && (live.order_id.is_none() || live.modifying.is_some()) {
                        if reply.body["status"] == "REJECTED" {
                            let why = reply.body["rejectionReason"].as_str().unwrap_or("REJECTED").to_owned();
                            self.client_cancel_failed(lane, i, &why);
                        }
                    } else if persist {
                        self.apply_arcus_order(lane, i, &reply.body, now);
                    } else if matches!(reply.body["status"].as_str(), Some("CANCELED" | "CANCELLED")) {
                        self.retire_done(lane, i, reply.body["orderId"].as_str().unwrap_or_default(), now);
                    }
                }
            }
            ("cancel", outcome) => {
                let text = match outcome {
                    Ok(reply) => reply.error_text(),
                    Err(e) => e,
                };
                self.note_on(lane, format!("Arcus cancel {client_id} failed: {text}"));
                if let Some(i) = i {
                    // Try again by order id once Arcus shows it.
                    self.client_cancel_failed(lane, i, &text);
                }
                // Otherwise leave it Cancelling; the stuck-cancel check re-reads open orders.
            }
            ("dms", Ok(reply)) if reply.ok() => {
                let l = &mut self.lanes[lane];
                l.dms_until_us = reply.body["time"].as_u64();
                l.dms_armed = reply.body["status"] == "scheduled";
                l.dms_failures = 0;
            }
            ("dms", outcome) => {
                let text = match outcome {
                    Ok(reply) => reply.error_text(),
                    Err(e) => e,
                };
                self.note_on(lane, format!("Arcus dead man's switch failed: {text}"));
                let l = &mut self.lanes[lane];
                if l.armed {
                    l.dms_failures = l.dms_failures.saturating_add(1);
                    // Retry promptly on a transient error instead of waiting a full DMS_REFRESH_MS.
                    l.dms_sent_ms = now.saturating_sub(DMS_REFRESH_MS.saturating_sub(DMS_RETRY_MS));
                    let expiring = l.dms_until_us.is_some_and(|u| u <= now.saturating_mul(1000).saturating_add(DMS_MIN_REMAINING_US));
                    if l.dms_failures >= DMS_MAX_FAILURES || expiring {
                        self.halt(lane, "Arcus dead man's switch could not be armed");
                    }
                }
            }
            _ => {}
        }
    }

    fn on_hedge_sent(&mut self, id: u64, client_order_index: i64, result: Result<rh::Sent, String>, now: u64) -> u16 {
        let Some(lane) = self.lanes.iter().position(|l| l.flights.iter().any(|f| f.id == id)) else { return 0 };
        match result {
            Ok(sent) => {
                let flight = self.lanes[lane].flights.iter_mut().find(|f| f.id == id).unwrap();
                let sent_ms = flight.sent_ms;
                flight.tx_hash = Some(sent.tx_hash.clone());
                flight.sent_ms = now;
                flight.client_order_index = Some(client_order_index);
                if !sent.tx_hash.is_empty() {
                    self.log(lane, now, json!({"kind": "hedge_ack", "sent_ms": sent_ms, "tx_hash": sent.tx_hash,
                        "coi": client_order_index}));
                }
            }
            Err(e) if rh::refused_by_price_guard(&e) && self.lanes[lane].price_guard_refusals < PRICE_GUARD_TRIES => {
                // 11-23 13:55:46-52 NVDA: rh's index sat 5% under its own book,
                // so its guard refused a hedge priced at the touch. Our price is
                // not the fault and backing off cannot fix it: go again once rh's
                // reference moves, or in a second. Not an error strike.
                let reference = self.markets[lane].rh_ref.map(|((index, mark, _), _)| (index, mark));
                let l = &mut self.lanes[lane];
                l.flights.retain(|f| f.id != id);
                l.hedge_retry_at = now + PRICE_GUARD_RETRY_MS;
                l.price_guard = Some(GuardRefusal { reference: reference.unwrap_or((None, None)), at_ms: now });
                l.price_guard_refusals += 1;
                self.note_on(lane, "rh's price guard refused the hedge; again when rh's mark moves");
            }
            Err(e) => {
                let l = &mut self.lanes[lane];
                l.flights.retain(|f| f.id != id);
                l.hedge_errors += 1;
                // Back off 1s, 2s, 4s... to 30s, so a key or size problem cannot hammer rh.
                let wait = (1_000u64 << (l.hedge_errors - 1).min(5)).min(30_000);
                l.hedge_retry_at = now + wait;
                let errors = l.hedge_errors;
                self.note_on(lane, format!("rh hedge failed: {e}"));
                if errors >= 3 {
                    self.halt(lane, "three rh hedge errors in a row");
                }
            }
        }
        1 << lane
    }

    /// rh's order stream (missed-hedge detection). Each update is logged
    /// against the hedge it belongs to, with how long after the hedge's ack it
    /// came; a snapshot (each reconnect) is noted, not logged per order. With
    /// the market's `hedge_cancel_settles`, a hedge IOC rh cancelled with
    /// nothing traded is done at once: rh's position stands (it did not
    /// trade) and the market decides again, so the next hedge goes at rh's
    /// ~300 ms delay instead of after the 3 s check and a re-read. Any other
    /// update changes nothing: a fill settles its hedge through its trade.
    fn on_rh_orders(&mut self, snapshot: bool, orders: &[super::rh_orders::OrderUpdate], at_ms: u64, now: u64) -> u16 {
        if snapshot {
            self.note(format!("rh order stream subscribed ({} orders in its snapshot)", orders.len()));
            return 0;
        }
        let mut dirty = 0;
        for o in orders {
            let Some(lane) = MARKETS.iter().position(|m| m.rh_id == o.market_index) else { continue };
            let l = &self.lanes[lane];
            let flight = l.flights.iter().find(|f| f.client_order_index == Some(o.client_order_index));
            let (hedge_id, since_ack_ms) = (flight.map(|f| f.id), flight.map(|f| at_ms.saturating_sub(f.sent_ms)));
            let missed = o.status.starts_with("canceled") && o.filled.is_some_and(|f| f.abs() < 1e-12);
            let settled = hedge_id.is_some() && missed && l.params.hedge_cancel_settles && l.fast_misses < FAST_MISSES;
            self.log(lane, now, json!({"kind": "rh_order", "coi": o.client_order_index, "order_index": o.order_index,
                "status": o.status, "tif": o.time_in_force, "is_ask": o.is_ask, "initial": o.initial,
                "filled": o.filled, "remaining": o.remaining, "rh_tx_us": o.transaction_time_us, "at_ms": at_ms,
                "in_flight": hedge_id.is_some(), "hedge_id": hedge_id, "since_ack_ms": since_ack_ms, "settled": settled}));
            if let (true, Some(id)) = (settled, hedge_id) {
                let l = &mut self.lanes[lane];
                l.flights.retain(|f| f.id != id);
                l.fast_misses += 1;
                self.note_on(lane, format!("rh cancelled the hedge with nothing traded ({}) {} ms after its ack; hedging again",
                    o.status, since_ack_ms.unwrap_or(0)));
                dirty |= 1 << lane;
            }
        }
        dirty
    }

    // ---- Commands

    fn can_arm(&self, lane: usize) -> Result<(), String> {
        if self.setup.arcus.is_none() {
            return Err("no Arcus credential loaded".into());
        }
        if self.setup.rh_account.is_none() {
            return Err("no Robinhood Lighter credential loaded".into());
        }
        if self.arcus_key_ok != Some(true) {
            return Err("Arcus key not confirmed active".into());
        }
        if self.rh_key.as_ref().map(|k| k.0) != Some(true) {
            return Err("rh key not confirmed registered".into());
        }
        let l = &self.lanes[lane];
        if l.spec().is_none() {
            return Err("market sizes not loaded yet".into());
        }
        if l.arcus_pos.is_none() || l.rh_pos.is_none() {
            return Err("positions not known yet".into());
        }
        if l.arcus_pos.is_some_and(|pos| pos != 0.0) && self.markets[lane].position_mid().is_none() {
            return Err("market price not known yet".into());
        }
        if let Some(why) = self.leverage_block(lane) {
            return Err(why);
        }
        Ok(())
    }

    /// Why rh leverage on a market is not yet its highest. A lower one (rh's
    /// default is 2x) drains margin and stops hedges early: on 11-14 rh
    /// dropped every hedge past 2x the collateral.
    fn leverage_block(&self, lane: usize) -> Option<String> {
        self.setup.rh_account?;
        let l = &self.lanes[lane];
        let symbol = MARKETS[lane].symbol;
        match (l.rh_imf(), l.rh_imf_min) {
            (Some(now), Some(min)) if now <= min => None,
            (Some(now), Some(min)) => Some(format!("rh {symbol} leverage is {}, not its highest {} yet",
                leverage_text(now), leverage_text(min))),
            _ => Some(format!("rh {symbol} leverage not read yet")),
        }
    }

    /// Put every market on its highest rh leverage, in cross margin.
    fn ensure_leverage(&mut self, now: u64) {
        if self.setup.rh_account.is_none() {
            return;
        }
        for (lane, def) in MARKETS.iter().enumerate() {
            let l = &self.lanes[lane];
            let (Some(current), Some(min)) = (l.rh_imf(), l.rh_imf_min) else { continue };
            if current <= min || now.saturating_sub(l.leverage_asked_ms) < LEVERAGE_RETRY_MS {
                continue;
            }
            self.lanes[lane].leverage_asked_ms = now;
            self.note(format!("rh {}: leverage {} -> {}", def.symbol, leverage_text(current), leverage_text(min)));
            let ask = RhLeverage { market_index: def.rh_id as i16, initial_margin_fraction: min };
            if self.setup.leverage.try_send(ask).is_err() {
                self.note("rh leverage queue unavailable");
            }
        }
    }

    fn disarm(&mut self, lane: usize, now: u64) {
        if self.lanes[lane].armed {
            self.note_on(lane, "disarmed by operator");
            self.log(lane, now, json!({"kind": "disarm"}));
        }
        self.lanes[lane].armed = false;
        self.lanes[lane].exit_only = false;
    }

    fn arm(&mut self, lane: usize, now: u64) {
        let l = &mut self.lanes[lane];
        l.armed = true;
        l.exit_only = l.over_cap(self.markets[lane].position_mid()).unwrap_or(false);
        l.flattening = false;
        l.halt = None;
        l.rejects = 0;
        l.hedge_errors = 0;
        l.price_guard_refusals = 0;
        // The off-hours bounds may be minutes old: read them now.
        l.bounds_ms = 0;
        let exit_only = l.exit_only;
        self.note_on(lane, if exit_only { "armed exit-only: Arcus position over the cap" } else { "armed by operator" });
        self.log(lane, now, json!({"kind": "arm", "exit_only": exit_only}));
    }

    fn maintenance_orders_pending(&self, lane: usize, since_ms: u64) -> bool {
        let l = &self.lanes[lane];
        !l.orders.is_empty() || (self.setup.arcus.is_some()
            && l.orders_clear_ms.is_none_or(|checked| checked < since_ms))
    }

    fn check_maintenance_orders(&mut self, now: u64) {
        let Some(m) = &mut self.maintenance else { return };
        if now.saturating_sub(m.last_check_ms) < MAINTENANCE_ORDER_POLL_MS {
            return;
        }
        m.last_check_ms = now;
        let since = m.since_ms;
        for lane in 0..self.lanes.len() {
            if self.lanes[lane].orders.is_empty() && self.maintenance_orders_pending(lane, since)
            {
                self.spawn_open_orders(lane);
            }
        }
    }

    fn maintenance_arm_check(&self, lane: usize, now: u64) -> Result<(), String> {
        self.can_arm(lane)?;
        let l = &self.lanes[lane];
        if let Some(reason) = &l.halt {
            return Err(reason.clone());
        }
        let Some((_, rh)) = self.markets[lane].fresh(now, l.params.stale_ms, self.alive_ms) else {
            return Err("market books are stale".into());
        };
        let delta = l.arcus_pos.unwrap_or_default() + l.rh_pos.unwrap_or_default();
        if l.hedging() || l.unconfirmed_since.is_some() || l.rh_mismatch > 0 || l.arcus_mismatch > 0
            || l.spec().is_some_and(|spec| delta.abs() * rh.mid() >= spec.min_order_usd)
        {
            return Err("position or hedge still needs reconciliation".into());
        }
        Ok(())
    }

    fn set_maintenance(&mut self, paused: bool, now: u64) -> Result<Vec<String>, String> {
        if paused {
            if self.maintenance.is_none() {
                let markets = MARKETS.iter().zip(&self.lanes)
                    .filter(|(_, lane)| lane.armed)
                    .map(|(def, _)| def.symbol.to_owned()).collect();
                self.maintenance = Some(Maintenance { markets, since_ms: now, last_check_ms: 0 });
                for lane in 0..self.lanes.len() {
                    self.disarm(lane, now);
                    self.lanes[lane].flattening = false;
                    self.lanes[lane].orders_clear_ms = None;
                }
                self.last_poll[2] = 0;
                self.note("maintenance on: disarmed all markets");
            }
            let markets = &self.maintenance.as_ref().unwrap().markets;
            save_maintenance(&self.setup.state_dir, Some(markets))
                .map_err(|e| format!("Markets stopped, but could not save maintenance state: {e}"))?;
            return Ok(Vec::new());
        }

        let Some(m) = &self.maintenance else { return Ok(Vec::new()) };
        if (0..self.lanes.len()).any(|lane| self.maintenance_orders_pending(lane, m.since_ms)) {
            return Err("Waiting for Arcus to confirm all orders are gone.".into());
        }
        let (checked, ok) = self.rh_position_read;
        if !m.markets.is_empty() && (!self.hedger || self.setup.hedges.is_closed() || !self.feeds_up[1]
            || self.rh_key.as_ref().map(|k| k.0) != Some(true) || !ok || checked < m.since_ms
            || now.saturating_sub(checked) > RH_POSITION_MAX_AGE_MS
            || now.saturating_sub(self.alive_ms[1]) > ladder::Params::default().stale_ms)
        {
            return Err("Waiting for Robinhood Lighter and the hedger to be ready.".into());
        }
        save_maintenance(&self.setup.state_dir, None)
            .map_err(|e| format!("Could not clear saved maintenance state: {e}"))?;
        let markets = self.maintenance.take().unwrap().markets;
        self.note("maintenance off: rearming previously armed markets");
        let mut blocked = Vec::new();
        for symbol in markets {
            let result = MARKETS.iter().position(|def| def.symbol == symbol)
                .ok_or_else(|| "market is no longer configured".to_owned())
                .and_then(|lane| self.maintenance_arm_check(lane, now).map(|()| lane));
            match result {
                Ok(lane) => self.arm(lane, now),
                Err(why) => {
                    self.note(format!("maintenance rearm skipped {symbol}: {why}"));
                    blocked.push(format!("{symbol}: {why}"));
                }
            }
        }
        Ok(blocked)
    }

    fn on_command(&mut self, command: Command) {
        let now = now_ms();
        match command {
            Command::Arm(lane) | Command::Flatten(lane) if self.maintenance.is_some() => {
                self.note_on(lane, "trading blocked while maintenance is active");
            }
            Command::Arm(lane) => match self.can_arm(lane) {
                Ok(()) => self.arm(lane, now),
                Err(why) => self.note_on(lane, format!("cannot arm: {why}")),
            },
            Command::Disarm(lane) => self.disarm(lane, now),
            Command::DisarmAll => {
                for lane in 0..self.lanes.len() {
                    self.disarm(lane, now);
                }
            }
            Command::Maintenance { paused, reply } => {
                let result = self.set_maintenance(paused, now);
                self.publish_state();
                let _ = reply.send(result);
            }
            Command::Flatten(lane) => {
                let l = &mut self.lanes[lane];
                l.armed = false;
                l.exit_only = false;
                l.flattening = true;
                self.hedger = true;
                self.note_on(lane, "flatten requested");
                self.log(lane, now, json!({"kind": "flatten"}));
            }
            Command::Hedger(on) => {
                self.hedger = on;
                self.note(format!("hedger {}", if on { "on" } else { "OFF" }));
            }
            Command::Params(lane, p) => self.apply_params(lane, now, Ok(p)),
            Command::PatchParams(lane, changes) => {
                let params = patch_params(&self.lanes[lane].params, changes);
                self.apply_params(lane, now, params);
            }
            Command::LiveSeed(reply) => {
                let _ = reply.send(self.live_seed().to_string());
            }
            Command::History { market, window_s, reply } => {
                let _ = reply.send(self.spread_window(market, window_s, now / 1000).to_string());
            }
            Command::Funding { market, reply } => {
                let i = market.min(MARKETS.len() - 1);
                let view = funding::view(MARKETS[i].symbol, &self.markets[i].rates, Some(&self.lanes[i].funding), now);
                let _ = reply.send(view.to_string());
            }
        }
    }

    fn apply_params(&mut self, lane: usize, now: u64, params: Result<Params, String>) {
        let result = params.and_then(|p| {
            validate(&p)?;
            Ok(p)
        });
        match result {
            Ok(p) => {
                self.log(lane, now, json!({"kind": "params", "params": p}));
                let l = &mut self.lanes[lane];
                let take_enabled = p.take_persistence && !l.params.take_persistence;
                if p.take_persistence != l.params.take_persistence {
                    l.take_orders_sync_ms = take_enabled.then_some(now);
                }
                if p.arcus_max_rtt_ms == 0 {
                    l.arcus_lag_paused = false;
                    l.arcus_lag_ok_streak = 0;
                }
                if l.params != p {
                    l.take_streaks = [None; 2];
                }
                l.params = p;
                if take_enabled {
                    self.spawn_open_orders(lane);
                }
                let all: Vec<Params> = self.lanes.iter().map(|l| l.params.clone()).collect();
                if let Err(e) = save_params(&self.setup.state_dir, &all) {
                    self.note(format!("could not save params: {e}"));
                }
                self.note_on(lane, "params applied");
            }
            Err(why) => self.note_on(lane, format!("params rejected: {why}")),
        }
    }

    // ---- Binance, rh depth and the prices each market is quoted from

    fn on_binance(&mut self, frame: binance::Frame, at_ms: u64) {
        self.bn_alive_ms = self.bn_alive_ms.max(at_ms);
        match frame {
            binance::Frame::Book { market, touch, t_ms, .. } => {
                let m = &mut self.markets[market];
                m.bn.on_book(touch, t_ms, at_ms);
                if let Some(anchor) = &mut m.oracle_anchor {
                    anchor.bn.get_or_insert_with(|| touch.mid());
                }
                self.bn_premium_update(market, at_ms);
                self.note_bn_mid(market, at_ms);
            }
            binance::Frame::Trade { market, price, qty, buy, t_ms, .. } => {
                let before = self.markets[market].bn.touch;
                let cleared = self.markets[market].bn.on_trade(price, qty, buy, t_ms, at_ms);
                if self.markets[market].bn.touch != before {
                    self.bn_premium_update(market, at_ms);
                    self.note_bn_mid(market, at_ms);
                }
                // A buy that takes the whole Binance ask is what lifts our ask next.
                // Logged only, to study before it moves a price.
                let side = if buy { Side::Ask } else { Side::Bid };
                let k = side_index(side);
                let l = &mut self.lanes[market];
                if cleared && l.armed && at_ms.saturating_sub(l.bn_sweep_ms[k]) >= 1_000 {
                    l.bn_sweep_ms[k] = at_ms;
                    let lead = self.lead(market, at_ms);
                    self.log(market, at_ms, json!({"kind": "bn_sweep", "side": side, "price": price, "qty": qty,
                        "t_ms": t_ms, "lead_bps": lead}));
                }
            }
        }
    }

    /// Keeps Binance's mid for the speed trigger each time it changes, and
    /// drops what is past `BN_MIDS_KEEP_MS`, all but the one standing before.
    fn note_bn_mid(&mut self, market: usize, at_ms: u64) {
        let m = &mut self.markets[market];
        let Some(touch) = m.bn.touch else { return };
        let mid = touch.mid();
        if m.bn_mids.back().is_none_or(|&(_, last)| last != mid) {
            m.bn_mids.push_back((at_ms, mid));
        }
        while m.bn_mids.len() > 1 && m.bn_mids[1].0 + BN_MIDS_KEEP_MS < at_ms {
            m.bn_mids.pop_front();
        }
    }

    fn bn_premium_update(&mut self, market: usize, at_ms: u64) {
        let halflife = self.lanes[market].params.bn_halflife_s as f64;
        let m = &mut self.markets[market];
        if let (Some(bn), Some((rh, _))) = (m.bn.touch, m.rh) {
            binance::Premium::update(&mut m.bn_premium, (rh.mid() / bn.mid() - 1.0) * 1e4, at_ms, halflife);
        }
    }

    /// The rh touch walked to `depth_mult` of the largest clip on rh's top
    /// levels, and the sides (bid, ask) those levels cannot fill. Off at 0:
    /// the raw touch and nothing thin.
    fn anchored(&self, lane: usize, rh: Touch) -> (Touch, [bool; 2]) {
        let l = &self.lanes[lane];
        let mult = l.params.depth_mult;
        if mult <= 0.0 {
            return (rh, [false; 2]);
        }
        match &self.markets[lane].rh_depth {
            Some((d, _)) => ladder::depth_anchor(rh, &d.bids, &d.asks, l.clip() * mult / rh.mid()),
            None => (rh, [true; 2]),
        }
    }

    /// The rh level each side of the band is priced from, for the page's book:
    /// the touch walked to `depth_mult` of the clip, and that price after any
    /// Binance lead. Null while the feeds are stale and nothing is priced.
    fn reference(&self, lane: usize, now: u64) -> Value {
        let l = &self.lanes[lane];
        let Some((_, rh)) = self.markets[lane].fresh(now, l.params.stale_ms, self.alive_ms) else { return Value::Null };
        let (anchored, thin) = self.anchored(lane, rh);
        let (led, _) = self.led(lane, anchored, now);
        let side = |px: f64, touch: f64, thin: bool, led: f64| json!({"px": px, "touch": touch, "thin": thin, "led": led});
        json!({"mult": l.params.depth_mult, "qty": l.clip() * l.params.depth_mult.max(0.0) / rh.mid(),
            "bid": side(anchored.bid, rh.bid, thin[0], led.bid), "ask": side(anchored.ask, rh.ask, thin[1], led.ask)})
    }

    /// One ledger row each time a side turns thin or has size again.
    fn mark_thin(&mut self, lane: usize, now: u64, rh: Touch, anchored: Touch, thin: [bool; 2]) {
        for side in [Side::Bid, Side::Ask] {
            let k = side_index(side);
            let l = &mut self.lanes[lane];
            if l.thin_on[k] != thin[k] {
                l.thin_on[k] = thin[k];
                let mult = l.params.depth_mult;
                self.log(lane, now, json!({"kind": "rh_thin", "side": side, "on": thin[k], "depth_mult": mult,
                    "rh_bid": rh.bid, "rh_ask": rh.ask, "anchor_bid": anchored.bid, "anchor_ask": anchored.ask}));
            }
        }
    }

    /// How far rh trails Binance on a market, in bps, while a Binance socket
    /// is delivering and the usual gap between them is known.
    fn lead(&self, market: usize, now: u64) -> Option<f64> {
        let m = &self.markets[market];
        let p = &self.lanes[market].params;
        let (bn, (rh, _), premium) = (m.bn.touch?, m.rh?, m.bn_premium?);
        let live = now.saturating_sub(self.bn_alive_ms) <= p.stale_ms;
        (live && premium.warm(now, p.bn_halflife_s as f64)).then(|| binance::lead_bps(bn, rh, premium.bps))
    }

    /// Whether trading on `lane` must wait for Binance lead to be live and
    /// warm: `bn_lead` and `bn_lead_required` are enabled on a market that
    /// has a Binance feed, and `lead()` is not yet available (e.g. post-restart
    /// warmup or Binance feed stale/disconnected).
    fn bn_lead_waiting(&self, lane: usize, now: u64) -> bool {
        let p = &self.lanes[lane].params;
        p.bn_lead && p.bn_lead_required && MARKETS[lane].bn_symbol.is_some() && self.lead(lane, now).is_none()
    }

    /// The rh touch a market is priced from: rh's own, except that the side
    /// rh's lag on Binance puts at risk (Binance up: our ask; down: our bid)
    /// is carried by the lead plus `bn_extra_bps`. Only ever away from the
    /// market, so it can make no quote or taker gate more generous.
    fn led(&self, lane: usize, rh: Touch, now: u64) -> (Touch, Option<f64>) {
        let p = &self.lanes[lane].params;
        let lead = self.lead(lane, now);
        let mut t = rh;
        if p.bn_smooth {
            let [bid, ask] = self.guard_push(lane, now);
            let carried = |push: f64| push + binance::ramped_extra(push, p.bn_extra_bps, p.bn_trigger_bps);
            t.ask = rh.ask * (1.0 + carried(ask) / 1e4);
            t.bid = rh.bid * (1.0 - carried(bid) / 1e4);
            return (t, lead);
        }
        let budget_ok = !self.order_budget.is_some_and(|b| b < p.bn_min_budget);
        if let (true, true, Some(l)) = (p.bn_lead, budget_ok, lead) {
            if l >= p.bn_trigger_bps {
                t.ask = rh.ask * (1.0 + (l + p.bn_extra_bps) / 1e4);
            }
            if l <= -p.bn_trigger_bps {
                t.bid = rh.bid * (1.0 + (l - p.bn_extra_bps) / 1e4);
            }
        }
        (t, lead)
    }

    /// The always-on guard's push on each side (bid, ask), in bps: the lead
    /// that endangers the side, or the last push eased by `bn_release_ms`,
    /// whichever is more. No new push while the lead is unknown or the order
    /// budget is under `bn_min_budget`; none at all with `bn_lead` off.
    fn guard_push(&self, lane: usize, now: u64) -> [f64; 2] {
        let l = &self.lanes[lane];
        let p = &l.params;
        if !p.bn_lead {
            return [0.0; 2];
        }
        let budget_ok = !self.order_budget.is_some_and(|b| b < p.bn_min_budget);
        let lead = self.lead(lane, now).filter(|_| budget_ok).unwrap_or(0.0);
        let side = |k: usize, endangering: f64| {
            let (stored, at) = l.bn_env[k];
            binance::smooth_push(endangering, stored, now.saturating_sub(at), p.bn_release_ms)
        };
        [side(0, -lead), side(1, lead)]
    }

    /// Keeps the always-on guard's push, for `guard_push` to ease from.
    fn update_guard(&mut self, lane: usize, now: u64) {
        let push = self.guard_push(lane, now);
        let l = &mut self.lanes[lane];
        for k in 0..2 {
            l.bn_env[k] = (push[k], now.max(l.bn_env[k].1));
        }
    }

    /// How far Binance's mid has run against each side (bid: down, ask: up)
    /// over the last `bn_speed_ms`, the mid standing when that window opened
    /// included, in bps; a side counts only once its run reaches
    /// `bn_speed_bps`. Nothing with the trigger off, `bn_lead` off, Binance
    /// stale or the order budget under `bn_min_budget`.
    fn bn_run(&self, lane: usize, now: u64) -> [f64; 2] {
        let p = &self.lanes[lane].params;
        let budget_ok = !self.order_budget.is_some_and(|b| b < p.bn_min_budget);
        if p.bn_speed_bps <= 0.0 || !p.bn_lead || !budget_ok || now.saturating_sub(self.bn_alive_ms) > p.stale_ms {
            return [0.0; 2];
        }
        let mids = &self.markets[lane].bn_mids;
        let Some(&(_, now_mid)) = mids.back() else { return [0.0; 2] };
        let opened = now.saturating_sub(p.bn_speed_ms);
        let (mut high, mut low) = (now_mid, now_mid);
        for &(at, mid) in mids.iter().rev() {
            high = high.max(mid);
            low = low.min(mid);
            if at <= opened {
                break;
            }
        }
        let fall = (high - now_mid) / high * 1e4;
        let rise = (now_mid - low) / low * 1e4;
        let counted = |run: f64, delta: f64| {
            if run >= p.bn_speed_bps - 1e-9 && delta >= BN_SPEED_MIN_MOVE - 1e-9 { run } else { 0.0 }
        };
        [counted(fall, high - now_mid), counted(rise, now_mid - low)]
    }

    /// The speed trigger's push on each side (bid, ask), in bps: Binance's
    /// run against the side, or the last push eased by `bn_release_ms`,
    /// whichever is more; nothing under `BN_SPEED_FLOOR_BPS` or with the trigger off.
    fn speed_push(&self, lane: usize, now: u64) -> [f64; 2] {
        let l = &self.lanes[lane];
        if l.params.bn_speed_bps <= 0.0 {
            return [0.0; 2];
        }
        let run = self.bn_run(lane, now);
        let side = |k: usize| {
            let (stored, at) = l.bn_speed_env[k];
            let push = binance::smooth_push(run[k], stored, now.saturating_sub(at), l.params.bn_release_ms);
            if push < BN_SPEED_FLOOR_BPS { 0.0 } else { push }
        };
        [side(0), side(1)]
    }

    /// Keeps the speed trigger's push, for `speed_push` to ease from, and logs
    /// one `bn_speed` row each time a run sets it off afresh on a side.
    fn update_speed(&mut self, lane: usize, now: u64) {
        let push = self.speed_push(lane, now);
        let run = self.bn_run(lane, now);
        let p = &self.lanes[lane].params;
        let (trigger, release) = (p.bn_speed_bps, p.bn_release_ms);
        for (k, side) in [(0, Side::Bid), (1, Side::Ask)] {
            let (stored, at) = self.lanes[lane].bn_speed_env[k];
            let fresh = run[k] > 0.0 && binance::released(stored, now.saturating_sub(at), release) < trigger - 1e-9;
            self.lanes[lane].bn_speed_env[k] = (push[k], now.max(at));
            if fresh && self.lanes[lane].active() {
                let mid = self.markets[lane].bn.touch.map(|t| t.mid());
                let lead = self.lead(lane, now);
                let window = self.lanes[lane].params.bn_speed_ms;
                self.log(lane, now, json!({"kind": "bn_speed", "side": side, "run_bps": run[k], "window_ms": window,
                    "bn_mid": mid, "lead_bps": lead}));
            }
        }
    }

    /// The rh touch maker quotes are priced from: `led`, with each side
    /// carried further by the speed push (plus `bn_extra_bps`, ramped in as
    /// the guard does) wherever that reaches past the guard. Only ever away
    /// from the market. Takers keep `led`.
    fn quoted(&self, lane: usize, base: Touch, led: Touch, now: u64) -> Touch {
        let [bid, ask] = self.speed_push(lane, now);
        if bid == 0.0 && ask == 0.0 {
            return led;
        }
        let p = &self.lanes[lane].params;
        let carried = |push: f64| push + binance::ramped_extra(push, p.bn_extra_bps, p.bn_trigger_bps);
        let mut t = led;
        if bid > 0.0 {
            t.bid = t.bid.min(base.bid * (1.0 - carried(bid) / 1e4));
        }
        if ask > 0.0 {
            t.ask = t.ask.max(base.ask * (1.0 + carried(ask) / 1e4));
        }
        t
    }

    /// One ledger row each time the lead starts or stops moving a side.
    fn mark_lead(&mut self, lane: usize, now: u64, rh: Touch, base: Touch, led: Touch, lead: Option<f64>) {
        // The always-on guard is never exactly off: a side counts once it is
        // carried 0.05 bp, so the ledger logs real moves, not every tick.
        let smooth = self.lanes[lane].params.bn_smooth;
        let moved = |led: f64, base: f64| if smooth { (led / base - 1.0).abs() * 1e4 >= 0.05 } else { led != base };
        for (side, on) in [(Side::Bid, moved(led.bid, base.bid)), (Side::Ask, moved(led.ask, base.ask))] {
            let k = side_index(side);
            if self.lanes[lane].bn_side_on[k] != on {
                self.lanes[lane].bn_side_on[k] = on;
                let bn = self.markets[lane].bn.touch;
                self.log(lane, now, json!({"kind": "bn_lead", "side": side, "on": on, "lead_bps": lead,
                    "bn_bid": bn.map(|t| t.bid), "bn_ask": bn.map(|t| t.ask), "rh_bid": rh.bid, "rh_ask": rh.ask}));
            }
        }
    }

    // ---- The 100 ms loop

    /// Housekeeping on the 100 ms timer, then the decisions again for what
    /// only time changes: stale books, the dead man's switch, stuck cancels.
    fn tick(&mut self, now: u64) {
        self.mark_funding(now);
        self.sample(now);
        self.poll(now);
        self.check_maintenance_orders(now);
        self.ensure_leverage(now);
        self.poll_funding(now);
        for lane in 0..self.lanes.len() {
            let l = &mut self.lanes[lane];
            if l.armed && l.take_orders_sync_ms.is_some_and(|sent| now.saturating_sub(sent) >= ORDER_CHECK_DELAY_MS) {
                l.take_orders_sync_ms = Some(now);
                self.spawn_open_orders(lane);
            }
            self.check_pending_order(lane, now);
        }
        self.decide(now);
    }

    /// Every market's decisions, one after another.
    fn decide(&mut self, now: u64) {
        self.decide_dirty(ALL_LANES, now);
    }

    fn decide_dirty(&mut self, dirty: u16, now: u64) {
        if dirty == 0 {
            return;
        }
        for lane in 0..self.lanes.len() {
            if (dirty & (1 << lane)) != 0 {
                self.decide_lane(lane, now);
            }
        }
    }

    /// Safety, hedge, then quote or take, for one market. Runs after every
    /// event and command and on every tick; the requote and in-flight guards
    /// keep it from sending more orders just because it runs more often.
    fn decide_lane(&mut self, lane: usize, now: u64) {
        self.update_guard(lane, now);
        self.update_speed(lane, now);
        let Some(spec) = self.lanes[lane].spec() else {
            self.lanes[lane].take_streaks = [None; 2];
            return;
        };
        let l = &mut self.lanes[lane];
        if let Some(held) = l.unconfirmed_since.map(|t| now.saturating_sub(t)).filter(|&held| held > FILL_CONFIRM_MS) {
            let ioc_hold = l.awaiting_ioc_position || l.orders.iter().any(|o| o.ioc);
            let maker_hold = l.awaiting_maker_position && held <= MAKER_FILL_GIVE_UP_MS;
            if ioc_hold || maker_hold {
                // Keep the expected fill reserved until the account position shows it.
                if now.saturating_sub(self.last_poll[0]) > FILL_CONFIRM_MS {
                    self.last_poll[0] = 0;
                }
                // Nothing is repriced while held, so nothing may stay up.
                if !ioc_hold && l.orders.iter().any(Live::pullable) {
                    let gap = l.unconfirmed;
                    self.note_on(lane, format!("Arcus position does not show our maker fill of {gap:+.4} after 2s; pulling quotes"));
                    self.cancel_all(lane, now);
                }
            } else {
                let gap = l.unconfirmed;
                l.unconfirmed = 0.0;
                l.unconfirmed_since = None;
                l.awaiting_maker_position = false;
                l.arcus_pos = None;
                l.arcus_pos_confirmed = false;
                l.arcus_pos_from_ws = false;
                self.last_poll[0] = 0;
                self.note_on(lane, format!("Arcus position and our fills still differ by {gap:.4} after {}s; re-reading the position",
                    held / 1000));
            }
        }
        let m = &self.markets[lane];
        let stale_ms = self.lanes[lane].params.stale_ms;
        let fresh = m.fresh(now, stale_ms, self.alive_ms);
        let mid = m.position_mid();
        let l = &mut self.lanes[lane];
        if let Some(over_cap) = l.over_cap(mid) {
            l.exit_only = l.armed && over_cap;
        }
        let hedge_touch = m.rh.filter(|_| now.saturating_sub(self.alive_ms[1]) <= stale_ms)
            .map(|(touch, _)| touch);
        self.safety(lane, now, mid, &spec);
        self.hedge(lane, now, hedge_touch, &spec);
        self.dead_mans_switch(lane, now);
        self.stuck_cancels(lane, now);
        if self.lanes[lane].flattening {
            self.lanes[lane].take_streaks = [None; 2];
            self.flatten(lane, now, fresh, &spec);
            return;
        }
        if self.opening_pause(lane, now, fresh, &spec) {
            self.lanes[lane].take_streaks = [None; 2];
            return;
        }
        if self.lanes[lane].exit_only {
            let mut waiting = false;
            for i in 0..self.lanes[lane].orders.len() {
                let order = &self.lanes[lane].orders[i];
                if !order.reduce_only {
                    waiting = true;
                    if order.pullable() {
                        self.cancel(lane, i, now);
                    }
                }
            }
            if waiting {
                self.lanes[lane].take_streaks = [None; 2];
                return;
            }
        }
        let l = &self.lanes[lane];
        let bn_wait = self.bn_lead_waiting(lane, now);
        match fresh {
            Some((arcus, rh)) if l.armed && l.arcus_pos.is_some() && !bn_wait && !l.arcus_lag_paused => {
                // Until the position shows our last fill it is stale: send nothing new.
                // (17:18 11-14: a close re-placed 4 ms after it filled flipped the position.)
                if l.unconfirmed_since.is_none() {
                    let (anchored, thin) = self.anchored(lane, rh);
                    self.mark_thin(lane, now, rh, anchored, thin);
                    let (led, lead) = self.led(lane, anchored, now);
                    self.mark_lead(lane, now, rh, anchored, led, lead);
                    if let Some(taking) = self.take(lane, now, arcus, led, thin, &spec) {
                        // The speed trigger moves maker quotes only: the taker gates above keep `led`.
                        let quoted = self.quoted(lane, anchored, led, now);
                        self.quote(lane, now, arcus, anchored, quoted, thin, &spec, taking);
                    }
                } else {
                    self.lanes[lane].take_streaks = [None; 2];
                }
            }
            _ => {
                self.lanes[lane].take_streaks = [None; 2];
                self.cancel_all(lane, now);
            }
        }
    }

    /// The opening pause (`open_pause_min` from 9:30 New York): pull every
    /// resting order and put up nothing but probes, one each PROBE_EVERY_MS,
    /// each pulled the moment Arcus shows it, so their places and cancels
    /// time Arcus while we stand aside. Safety and rh hedging ran already.
    /// After the window the last probe comes down before anything goes up.
    /// Returns whether it took the lane this time.
    fn opening_pause(&mut self, lane: usize, now: u64, fresh: Option<(Touch, Touch)>, spec: &Spec) -> bool {
        let minutes = self.lanes[lane].params.open_pause_min;
        let inside = in_opening_minutes(now, minutes);
        if inside != self.lanes[lane].opening {
            self.lanes[lane].opening = inside;
            self.note_on(lane, if inside {
                format!("auction pause: nothing on Arcus (09:25–09:30+{minutes}m & 15:49:30–15:52 NY), probing its speed")
            } else {
                "auction pause over".to_owned()
            });
        }
        let probe_up = self.lanes[lane].orders.iter().any(Live::probe);
        if !inside && !probe_up {
            return false;
        }
        for i in 0..self.lanes[lane].orders.len() {
            let o = &self.lanes[lane].orders[i];
            if !o.ioc && o.state == LiveState::Open && (inside || o.probe()) {
                self.cancel(lane, i, now);
            }
        }
        let l = &self.lanes[lane];
        if let (true, false, Some((arcus, _))) = (inside, probe_up, fresh)
            && l.armed && l.arcus_pos.is_some() && l.unconfirmed_since.is_none()
            && now >= l.probe_at_ms && now >= l.probe_off_until_ms {
            self.place_probe(lane, now, arcus, spec);
        }
        true
    }

    /// Arcus refused or failed a probe: no strike, as it is not trading. A
    /// definite refusal ends probing for this window.
    fn probe_failed(&mut self, lane: usize, now: u64, definite: bool) {
        if definite {
            let l = &mut self.lanes[lane];
            l.probe_off_until_ms = now + u64::from(l.params.open_pause_min) * 60_000;
            self.note_on(lane, "no more speed probes this opening pause");
        }
    }

    fn arcus_rtt_p50(&self, now: u64) -> Option<u64> {
        self.arcus_rtt_p50_of(now, false)
    }

    /// p50 of the last five round trips in the window; `by_action` reads
    /// each less its kind's normal extra.
    fn arcus_rtt_p50_of(&self, now: u64, by_action: bool) -> Option<u64> {
        let mut recent: Vec<u64> = self
            .arcus_rtt
            .iter()
            .rev()
            .filter(|&&(at, _, _, _)| now.saturating_sub(at) <= ARCUS_RTT_WINDOW_MS)
            .take(5)
            .map(|&(_, rtt, _, extra)| if by_action { rtt.saturating_sub(extra) } else { rtt })
            .collect();
        if recent.is_empty() {
            return None;
        }
        recent.sort_unstable();
        Some(recent[recent.len() / 2])
    }

    /// Records one Arcus REST round-trip measurement and updates each lane's
    /// latency circuit breaker. Returns true when any lane flips pause state.
    /// `extra`: how much slower than a modify this kind of reply normally is
    /// (`rtt_extra`); a lane with `arcus_rtt_by_action` judges it less that.
    fn record_arcus_rtt(&mut self, now: u64, rtt_ms: u64, ok: bool, extra: u64) -> bool {
        while self.arcus_rtt.front().is_some_and(|&(at, _, _, _)| now.saturating_sub(at) > 15_000) {
            self.arcus_rtt.pop_front();
        }
        self.arcus_rtt.push_back((now, rtt_ms, ok, extra));
        while self.arcus_rtt.len() > ARCUS_RTT_MAX_SAMPLES {
            self.arcus_rtt.pop_front();
        }
        self.last_arcus_rtt_ms = now;

        // The same window read two ways: as replied, and each less its kind's normal extra.
        let stats = |by_action: bool| {
            let recent: Vec<u64> = self
                .arcus_rtt
                .iter()
                .filter(|&&(at, _, _, _)| now.saturating_sub(at) <= ARCUS_RTT_WINDOW_MS)
                .map(|&(_, rtt, _, extra)| if by_action { rtt.saturating_sub(extra) } else { rtt })
                .collect();
            let count = recent.len();
            let last2_min = (count >= 2).then(|| recent[count - 2].min(recent[count - 1]));
            (count, self.arcus_rtt_p50_of(now, by_action), last2_min)
        };
        let views = [stats(false), stats(true)];
        let rtt_by_action = rtt_ms.saturating_sub(extra);

        let mut changed = false;
        let mut tripped_msg = None;
        let mut recovered_msg = false;
        for i in 0..self.lanes.len() {
            let thr = self.lanes[i].params.arcus_max_rtt_ms;
            if thr == 0 {
                if self.lanes[i].arcus_lag_paused {
                    self.lanes[i].arcus_lag_paused = false;
                    self.lanes[i].arcus_lag_ok_streak = 0;
                    changed = true;
                }
                continue;
            }
            let by_action = self.lanes[i].params.arcus_rtt_by_action;
            let (recent_count, p50_recent, last2_min) = views[usize::from(by_action)];
            let rtt_judged = if by_action { rtt_by_action } else { rtt_ms };
            let read = if by_action { " by action" } else { "" };
            if !self.lanes[i].arcus_lag_paused {
                // Errors and the instant trip read the raw reply either way.
                let why = if !ok {
                    Some(format!("error after {rtt_ms}ms"))
                } else if rtt_ms >= ARCUS_INSTANT_TRIP_RTT_MS {
                    Some(format!("rtt {rtt_ms}ms >= {ARCUS_INSTANT_TRIP_RTT_MS}ms"))
                } else if let Some(m) = last2_min.filter(|&m| m >= thr.saturating_mul(2)) {
                    Some(format!("two in a row >= {m}ms{read} (2x {thr}ms)"))
                } else if let Some(p) = p50_recent.filter(|&p| recent_count >= 3 && p >= thr) {
                    Some(format!("p50 {p}ms{read} >= {thr}ms"))
                } else {
                    None
                };
                if let Some(why) = why {
                    self.lanes[i].arcus_lag_paused = true;
                    self.lanes[i].arcus_lag_ok_streak = 0;
                    changed = true;
                    if self.lanes[i].active() {
                        self.log(i, now, json!({
                            "kind": "arcus_lag", "paused": true, "rtt_ms": rtt_ms,
                            "p50_ms": p50_recent, "ok": ok, "max_rtt_ms": thr,
                            "by_action": by_action, "extra_ms": extra
                        }));
                    }
                    tripped_msg.get_or_insert(why);
                }
            } else if ok && rtt_judged < thr {
                self.lanes[i].arcus_lag_ok_streak = self.lanes[i].arcus_lag_ok_streak.saturating_add(1);
                if self.lanes[i].arcus_lag_ok_streak >= ARCUS_RECOVER_STREAK {
                    self.lanes[i].arcus_lag_paused = false;
                    self.lanes[i].arcus_lag_ok_streak = 0;
                    changed = true;
                    if self.lanes[i].active() {
                        self.log(i, now, json!({
                            "kind": "arcus_lag", "paused": false, "rtt_ms": rtt_ms,
                            "p50_ms": p50_recent, "ok": ok, "max_rtt_ms": thr,
                            "by_action": by_action, "extra_ms": extra
                        }));
                    }
                    recovered_msg = true;
                }
            } else {
                self.lanes[i].arcus_lag_ok_streak = 0;
            }
        }
        if let Some(detail) = tripped_msg {
            self.note(format!("Arcus REST lag ({detail}); pausing maker orders"));
        } else if recovered_msg {
            self.note(format!("Arcus REST latency recovered ({rtt_ms}ms); resuming quoting"));
        }
        changed
    }

    /// One compact row per Arcus order request, kept 90 days (the full
    /// replies 14): when it was decided, handed to the network and answered,
    /// and Arcus's own time on the order (updateTime) when the reply has it.
    fn log_timing(&mut self, lane: usize, client_id: &str, action: &str, result: &Result<arcus_api::Reply, String>, timing: Timing, now: u64) -> bool {
        if timing.sent_ms == 0 || !matches!(action, "place" | "modify" | "cancel") {
            return false;
        }
        let (http_status, status, arcus_ms) = match result {
            Ok(reply) => {
                let update = &reply.body["updateTime"];
                let us = update.as_u64().or_else(|| update.as_str().and_then(|v| v.parse().ok()));
                (Some(reply.status), reply.body["status"].as_str().map(str::to_owned), us.map(|us| us / 1000))
            }
            Err(_) => (None, None, None),
        };
        self.log(lane, now, json!({"kind": "arcus_timing", "client_id": client_id, "action": action,
            "decided_ms": timing.decided_ms, "sent_ms": timing.sent_ms, "done_ms": timing.done_ms,
            "http_status": http_status, "status": status, "arcus_ms": arcus_ms}));
        // A 429 is the order budget, not latency (that has its own guards): no sample.
        if result.as_ref().is_ok_and(|r| r.status == 429) {
            return false;
        }
        let ok = result.as_ref().is_ok_and(|r| r.status < 500 && r.status != 408);
        let extra = rtt_extra(action, client_id, result.as_ref().ok().map(|r| r.status));
        self.record_arcus_rtt(now, timing.done_ms.saturating_sub(timing.sent_ms), ok, extra)
    }

    fn sample(&mut self, now: u64) {
        let s = now / 1000;
        if s == self.last_sample_s {
            return;
        }
        self.last_sample_s = s;
        let alive = self.alive_ms;
        let mut gap_changes = Vec::new();
        for (i, def) in MARKETS.iter().enumerate() {
            let m = &mut self.markets[i];
            // Before this second joins it: the gap is of the seconds before.
            if m.ref_gap.tick(s, m.off_hours.map(|off| !off)) {
                let min = if m.off_hours == Some(true) {
                    self.lanes[i].params.ref_gap_min_off_hours
                } else {
                    self.lanes[i].params.ref_gap_min
                };
                let state = (m.ref_gap.gap().is_some(), [Side::Bid, Side::Ask].map(|side| refgap::allows(side, m.ref_gap.gap(), min)));
                if m.ref_gap_logged != Some(state) {
                    // A start is cold everywhere: only a change from there is news.
                    let first_cold = m.ref_gap_logged.is_none() && !state.0;
                    m.ref_gap_logged = Some(state);
                    if !first_cold {
                        gap_changes.push(i);
                    }
                }
            }
            let Some((a, r)) = m.fresh(now, 3_000, alive) else {
                m.basis = None;
                continue;
            };
            let refs = m.refs(now);
            let row = Row::from_books(s * 1000, a, r, refs);
            m.basis = Some(m.update_bands(&row));
            m.spreads.push(s, spread_row((a.bid, a.ask), (r.bid, r.ask), &refs));
            self.db.book(def.symbol, row);
        }
        for i in gap_changes {
            let event = self.ref_gap_json(i);
            let min = self.effective_ref_gap_min(i);
            self.log(i, now, json!({"kind": "ref_gap", "gap_bph": event["gap_bph"], "rth": event["rth"],
                "arcus_bps": event["arcus_bps"], "rh_bps": event["rh_bps"], "samples": event["samples"],
                "allow_bid": event["allow"]["bid"], "allow_ask": event["allow"]["ask"],
                "min": min, "filter": self.lanes[i].params.ref_gap_filter}));
        }
        for i in 0..MARKETS.len() {
            let holds = self.ref_gap_would_hold(i);
            let m = &mut self.markets[i];
            if m.ref_gap_hold_logged == Some(holds) {
                continue;
            }
            // A start holds nothing: only a change from there is news.
            let first_idle = m.ref_gap_hold_logged.is_none() && !holds;
            m.ref_gap_hold_logged = Some(holds);
            if !first_idle {
                let (l, gap) = (&self.lanes[i], self.markets[i].ref_gap.gap());
                let event = json!({"kind": "ref_gap_hold", "holding": holds, "hold": l.params.ref_gap_hold,
                    "pos": l.arcus_pos, "gap_bph": gap, "min": l.params.ref_gap_hold_min, "exit_only": l.exit_only});
                self.log(i, now, event);
            }
        }
        if s % 86_400 == 0 {
            self.db.prune(now);
        }
    }

    fn safety(&mut self, lane: usize, now: u64, mid: Option<f64>, spec: &Spec) {
        let l = &mut self.lanes[lane];
        let (Some(a), Some(r), Some(mid)) = (l.arcus_pos, l.rh_pos, mid) else { return };
        let delta = a + r;
        if delta.abs() * mid >= spec.min_order_usd && !l.hedging() {
            let since = *l.unhedged_since.get_or_insert(now);
            if now.saturating_sub(since) as f64 > l.params.max_unhedged_s * 1000.0 && (l.armed || !l.unhedged_alerted) {
                let reason = format!("unhedged {:.4} {} for over {}s", delta, MARKETS[lane].symbol, l.params.max_unhedged_s);
                l.unhedged_alerted = true;
                if l.armed {
                    self.halt(lane, reason);
                } else {
                    self.note_on(lane, &reason);
                    self.log(lane, now, json!({"kind": "unhedged", "reason": reason, "delta": delta}));
                }
            }
        } else if delta.abs() * mid < spec.min_order_usd {
            l.unhedged_since = None;
            l.unhedged_alerted = false;
        }
        if self.lanes[lane].armed && self.order_budget.is_some_and(|b| b < MIN_ORDER_BUDGET) {
            self.halt(lane, "Arcus order budget nearly used up");
        }
    }

    fn hedge(&mut self, lane: usize, now: u64, rh: Option<Touch>, spec: &Spec) {
        let lead = self.lead(lane, now).filter(|_| self.lanes[lane].params.hedge_bn_lead);
        let l = &mut self.lanes[lane];
        if l.flights.iter().any(|f| now.saturating_sub(f.sent_ms) >= HEDGE_SETTLE_MS) {
            // No trade arrived: re-read the rh position before hedging again.
            l.flights.clear();
            l.rh_pos = None;
            l.rh_entry = None;
            self.last_poll[2] = 0;
            self.note_on(lane, "rh hedge produced no trade in 3s; re-reading the position");
            return;
        }
        if l.hedging() && (!l.params.hedge_overlap || l.flights.len() >= MAX_FLIGHTS) {
            return;
        }
        if now < l.hedge_retry_at {
            return;
        }
        let (true, Some(a), Some(r), Some(rh), Some(units)) = (self.hedger, l.arcus_pos, l.rh_pos, rh, l.rh_units) else {
            return;
        };
        let rh = hedge_touch(rh, lead);
        let mut cap_qty = (l.params.max_position_usd + 2.0 * l.clip()) / rh.mid();
        // A matching order update or an independent account read can confirm
        // a real position above the entry cap. Keep the old bound for a lone reading.
        if l.arcus_pos_confirmed {
            cap_qty = cap_qty.max(a.abs() + spec.lot / 2.0);
        }
        let pending = l.in_flight_qty();
        let Some(order) = ladder::hedge(a, r, pending, rh, &l.params, spec, cap_qty) else { return };
        // An overlapping hedge only adds to the ones out; a reversal waits for
        // them to trade or settle rather than trading against them on rh.
        if l.hedging() && order.is_ask != (pending < 0.0) {
            return;
        }
        // A residual under rh's minimum quote waits for more delta rather than spamming rejects.
        if order.qty * rh.mid() < 1.0 {
            return;
        }
        self.hedge_seq += 1;
        let id = self.hedge_seq;
        let signed = if order.is_ask { -order.qty } else { order.qty };
        self.lanes[lane].flights.push(InFlight { id, signed_qty: signed, sent_ms: now, tx_hash: None, client_order_index: None });
        self.lanes[lane].last_hedge_ms = now;
        self.lanes[lane].price_guard = None;
        self.log(lane, now, json!({"kind": "hedge_sent", "id": id, "signed_qty": signed, "price": order.price, "pnl_tracked": true,
            "bn_lead_bps": lead}));
        let request = HedgeOrder {
            id,
            market_index: MARKETS[lane].rh_id as i16,
            units,
            is_ask: order.is_ask,
            qty: order.qty,
            price: order.price,
        };
        if self.setup.hedges.try_send(request).is_err() {
            self.lanes[lane].flights.retain(|f| f.id != id);
            self.note_on(lane, "hedge queue unavailable");
        }
    }

    /// Each market's own switch: Arcus schedules a cancel per market.
    fn dead_mans_switch(&mut self, lane: usize, now: u64) {
        // Leave the venue's scheduled cancel in place until the order check passes.
        if self.maintenance.as_ref().is_some_and(|m| self.maintenance_orders_pending(lane, m.since_ms)) {
            return;
        }
        let Some(client) = self.setup.arcus.clone() else { return };
        let market = MARKETS[lane].arcus_id;
        let l = &mut self.lanes[lane];
        let needed = l.active();
        if needed && now.saturating_sub(l.dms_sent_ms) >= DMS_REFRESH_MS {
            l.dms_sent_ms = now;
            let deadline = now * 1000 + DMS_LEAD_US;
            self.spawn_reply(async move {
                let result = client.schedule_cancel(market, Some(deadline)).await.map_err(|e| format!("{e:#}"));
                Event::ArcusReply { market: lane, client_id: String::new(), action: "dms", result, timing: Timing::default() }
            });
        } else if !needed && l.dms_armed && now.saturating_sub(l.dms_sent_ms) >= 2_000 {
            l.dms_sent_ms = now;
            l.dms_armed = false;
            l.dms_failures = 0;
            self.spawn_reply(async move {
                let result = client.schedule_cancel(market, None).await.map_err(|e| format!("{e:#}"));
                Event::ArcusReply { market: lane, client_id: String::new(), action: "dms", result, timing: Timing::default() }
            });
        }
    }

    fn check_pending_order(&mut self, lane: usize, now: u64) {
        let Some(client) = self.setup.arcus.clone() else { return };
        let l = &mut self.lanes[lane];
        let persist = l.params.take_persistence;
        let Some(o) = l.orders.iter_mut().find(|o| now >= o.next_order_check_ms && (o.ioc || (persist && o.maker_pending()))) else { return };
        let cancelling = !o.ioc && o.state == LiveState::Cancelling;
        let delay = if cancelling { CANCEL_CHECK_DELAY_MS } else { ORDER_CHECK_DELAY_MS };
        let interval = if cancelling { CANCEL_CHECK_INTERVAL_MS } else { ORDER_CHECK_INTERVAL_MS };
        let sent_ms = o.pending_since();
        let first_read = o.next_order_check_ms == sent_ms + delay;
        o.next_order_check_ms = now + interval;
        let client_id = if o.client_id.is_empty() { o.order_id.clone().unwrap_or_default() } else { o.client_id.clone() };
        // A replacement can have a new order ID. Look it up by client ID and price.
        let order_id = o.order_id.clone().filter(|_| o.modifying.is_none());
        let (kind, action) = if o.ioc { ("IOC", "ioc_status") } else { ("maker", "maker_status") };
        if (!cancelling && first_read) || (cancelling && now.saturating_sub(sent_ms) >= ORDER_CHECK_DELAY_MS && now.saturating_sub(sent_ms) < ORDER_CHECK_DELAY_MS + CANCEL_CHECK_INTERVAL_MS) {
            self.note_on(lane, format!("Arcus {kind} {client_id} still pending after {}ms; checking order status", if cancelling { ORDER_CHECK_DELAY_MS } else { delay }));
        }
        let market = MARKETS[lane].arcus_id;
        self.spawn_reply(async move {
            let result = client.order_status(market, order_id.as_deref(), sent_ms).await.map_err(|e| format!("{e:#}"));
            let timing = Timing { decided_ms: now, ..Timing::default() };
            Event::ArcusReply { market: lane, client_id, action, result, timing }
        });
    }

    fn stuck_cancels(&mut self, lane: usize, now: u64) {
        if self.lanes[lane].params.take_persistence {
            // A persistent IOC must keep waiting until every maker is accounted for.
            return;
        }
        let orders = &self.lanes[lane].orders;
        let stuck = orders.iter().filter(|o| !o.ioc).any(|o| {
            (o.state == LiveState::Cancelling && o.cancel_ms.is_some_and(|t| now.saturating_sub(t) > 5_000))
                || (o.state == LiveState::Placing && now.saturating_sub(o.sent_ms) > 10_000)
                || o.modifying.is_some_and(|(_, t)| now.saturating_sub(t) > 5_000)
        });
        if stuck {
            // Forget them and let the open-orders read re-adopt and cancel anything still resting.
            self.note_on(lane, "Arcus order state unclear after 5s; re-reading open orders");
            self.lanes[lane].orders_clear_ms = None;
            self.lanes[lane].orders.retain(|o| o.ioc || !(o.state == LiveState::Cancelling || o.state == LiveState::Placing || o.modifying.is_some()));
            self.spawn_open_orders(lane);
        }
    }

    fn client_id(&mut self, prefix: char) -> String {
        self.next_client += 1;
        format!("{prefix}{}-{}", self.boot_s, self.next_client)
    }

    /// The percentile and the directional gross spread at the submitted limit
    /// against the same RH depth anchor used to price the decision.
    fn spread_plan(&self, lane: usize, side: Side, role: Role, price: f64, rh: Touch) -> (f64, f64) {
        let pct = match role {
            Role::Entry { pct } if side == Side::Bid => 100.0 - pct,
            Role::Entry { pct } => pct,
            Role::Exit => self.lanes[lane].params.exit_pct,
        };
        match side {
            Side::Ask => (pct, (price / rh.ask - 1.0) * 1e4),
            Side::Bid => (pct, (1.0 - price / rh.bid) * 1e4),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn place(&mut self, lane: usize, now: u64, side: Side, role: Role, price: f64, qty: f64, ioc: bool, reduce_only: bool, spec: &Spec, plan: Option<(f64, f64)>) {
        let client_id = self.client_id(if ioc { 't' } else { 'q' });
        self.send_place(client_id, lane, now, side, role, price, qty, ioc, reduce_only, spec, plan);
    }

    /// One opening-pause probe on the lane's next side: the minimum post-only
    /// order `ladder::PROBE_AWAY` off Arcus's touch. Its place and cancel
    /// replies time Arcus; `opening_pause` pulls it the moment it shows.
    fn place_probe(&mut self, lane: usize, now: u64, arcus: Touch, spec: &Spec) {
        let l = &mut self.lanes[lane];
        let side = l.probe_side;
        l.probe_side = if side == Side::Bid { Side::Ask } else { Side::Bid };
        l.probe_at_ms = now + PROBE_EVERY_MS;
        let (price, qty) = ladder::probe(side, arcus, spec);
        let client_id = self.client_id('p');
        self.send_place(client_id, lane, now, side, Role::Exit, price, qty, false, false, spec, None);
    }

    #[allow(clippy::too_many_arguments)]
    fn send_place(&mut self, client_id: String, lane: usize, now: u64, side: Side, role: Role, price: f64, qty: f64, ioc: bool, reduce_only: bool, spec: &Spec, plan: Option<(f64, f64)>) {
        let l = &mut self.lanes[lane];
        l.orders.push(Live {
            client_id: client_id.clone(),
            order_id: None,
            side,
            role,
            price,
            qty,
            state: LiveState::Placing,
            ioc,
            sent_ms: now,
            cancel_ms: None,
            next_order_check_ms: now + ORDER_CHECK_DELAY_MS,
            size: qty,
            reduce_only,
            modifying: None,
            toward_since: None,
            cancel_by_client: false,
            cancel_ack_us: None,
            opened_us: None,
            client_cancel_failed: false,
            status_misses: 0,
        });
        l.last_place_ms[side_index(side)] = now;
        l.retreats[side_index(side)] = None;
        self.log(lane, now, json!({"kind": "order", "client_id": client_id, "side": side, "role": role,
            "price": price, "qty": qty, "ioc": ioc, "reduce_only": reduce_only,
            "ewp_pct": plan.map(|(pct, _)| pct), "intended_bps": plan.map(|(_, bps)| bps)}));
        let Some(client) = self.setup.arcus.clone() else { return };
        let (tick, step, market) = (spec.tick, spec.step, MARKETS[lane].arcus_id);
        self.spawn_reply(async move {
            let order = arcus_api::Order {
                client_id: &client_id,
                market_id: market,
                sell: side == Side::Ask,
                price,
                qty,
                tick,
                step,
                tif: if ioc { arcus_api::Tif::Ioc } else { arcus_api::Tif::Alo },
                reduce_only,
            };
            let sent_ms = now_ms();
            let result = client.place(&order).await.map_err(|e| format!("{e:#}"));
            let timing = Timing { decided_ms: now, sent_ms, done_ms: now_ms() };
            Event::ArcusReply { market: lane, client_id, action: "place", result, timing }
        });
    }

    /// Reprice a resting ALO: one request, one order-pool unit. Arcus replaces
    /// the order under a new order id; its OPEN is the gateway's receipt and
    /// the book changes 18-32 ms later (fills since 11-26), so the old price
    /// stays hittable ~30-45 ms after the send (see `retreat_cancel`). Its size
    /// is restated as placed, so only fills ever change what remains.
    fn modify(&mut self, lane: usize, i: usize, price: f64, against_us: bool, now: u64, spec: &Spec, plan: (f64, f64)) {
        let o = &mut self.lanes[lane].orders[i];
        o.modifying = Some((price, now));
        o.next_order_check_ms = now + ORDER_CHECK_DELAY_MS;
        o.toward_since = None;
        let (client_id, side, size, reduce_only, from) = (o.client_id.clone(), o.side, o.size, o.reduce_only, o.price);
        let lead = self.lead(lane, now);
        let bn_mid = self.markets[lane].bn.touch.map(|t| t.mid());
        self.log(lane, now, json!({"kind": "modify", "client_id": client_id, "side": side, "from": from,
            "price": price, "against_us": against_us, "lead_bps": lead, "bn_mid": bn_mid,
            "ewp_pct": plan.0, "intended_bps": plan.1}));
        let Some(client) = self.setup.arcus.clone() else { return };
        let (tick, step, market) = (spec.tick, spec.step, MARKETS[lane].arcus_id);
        self.spawn_reply(async move {
            let order = arcus_api::Order {
                client_id: &client_id,
                market_id: market,
                sell: side == Side::Ask,
                price,
                qty: size,
                tick,
                step,
                tif: arcus_api::Tif::Alo,
                reduce_only,
            };
            let sent_ms = now_ms();
            let result = client.modify(&order).await.map_err(|e| format!("{e:#}"));
            let timing = Timing { decided_ms: now, sent_ms, done_ms: now_ms() };
            Event::ArcusReply { market: lane, client_id, action: "modify", result, timing }
        });
    }

    /// Move a resting quote away from the market, to `price`. With
    /// `retreat_cancel` an order Arcus has acknowledged, with nothing in flight
    /// on it, is cancelled by its order id instead: Arcus answers that cancel
    /// from the engine, while a modify's OPEN is the gateway's and the book
    /// changes 18-32 ms later. With `replace`, `quote` puts the replacement up
    /// once the side is clear (`Retreat`); without, the cancel is the pull.
    /// Anything else still modifies, and never a second request at one order:
    /// a modify's replacement takes a new order id. Under
    /// `RETREAT_CANCEL_MIN_BUDGET` it modifies too.
    #[allow(clippy::too_many_arguments)]
    fn retreat(&mut self, lane: usize, i: usize, price: f64, replace: bool, now: u64, spec: &Spec, plan: (f64, f64)) {
        let l = &self.lanes[lane];
        let o = &l.orders[i];
        let budget_ok = !self.order_budget.is_some_and(|b| b < RETREAT_CANCEL_MIN_BUDGET);
        if !(l.params.retreat_cancel && budget_ok && o.state == LiveState::Open && o.order_id.is_some() && o.modifying.is_none()) {
            self.modify(lane, i, price, true, now, spec, plan);
            return;
        }
        let (client_id, side, from, role) = (o.client_id.clone(), o.side, o.price, o.role);
        if replace {
            self.lanes[lane].retreats[side_index(side)] = Some(Retreat { from, role, at_ms: now });
        }
        let lead = self.lead(lane, now);
        let bn_mid = self.markets[lane].bn.touch.map(|t| t.mid());
        self.log(lane, now, json!({"kind": "retreat_cancel", "client_id": client_id, "side": side, "from": from,
            "price": price, "replace": replace, "lead_bps": lead, "bn_mid": bn_mid, "ewp_pct": plan.0, "intended_bps": plan.1}));
        self.send_cancel(lane, i, now);
    }

    fn cancel(&mut self, lane: usize, i: usize, now: u64) {
        let l = &self.lanes[lane];
        let o = &l.orders[i];
        // A cancel by order id can miss a modify's replacement, which comes
        // back under a new id; one by our client id reaches it. 11-25 GOOGL
        // 14:25:00: the pull waited 73 ms behind a modify and lost by 0.8 ms.
        if l.params.take_persistence && o.modifying.is_some() && !o.client_cancellable() {
            return;
        }
        self.send_cancel(lane, i, now);
    }

    fn send_cancel(&mut self, lane: usize, i: usize, now: u64) {
        let Some(client) = self.setup.arcus.clone() else { return };
        let l = &mut self.lanes[lane];
        let persist = l.params.take_persistence;
        let live = &mut l.orders[i];
        if live.state == LiveState::Cancelling {
            return;
        }
        // By client id while the order id is unknown (the place on its way)
        // or may change (a modify in flight); by order id otherwise.
        let by_client = (live.order_id.is_none() || live.modifying.is_some()) && live.client_cancellable();
        let target = if by_client {
            live.client_id.clone()
        } else {
            let Some(order_id) = live.order_id.clone() else { return };
            order_id
        };
        live.state = LiveState::Cancelling;
        live.cancel_ms = Some(now);
        live.cancel_by_client = by_client;
        live.cancel_ack_us = None;
        live.next_order_check_ms = now + CANCEL_CHECK_DELAY_MS;
        let client_id = if live.client_id.is_empty() { target.clone() } else { live.client_id.clone() };
        let event = json!({"kind": "arcus_cancel", "client_id": client_id, "order_id": live.order_id,
            "by": if by_client { "client_id" } else { "order_id" }, "side": live.side, "role": live.role, "price": live.price});
        self.log(lane, now, event);
        let market = MARKETS[lane].arcus_id;
        self.spawn_reply(async move {
            let sent_ms = now_ms();
            let reply = if by_client { client.cancel_client(&target, market).await } else { client.cancel(&target, market).await };
            let result = reply.map(|mut reply| {
                // Correlate an ID-less acknowledgment with the exact cancellation target.
                if persist && !by_client && let Some(body) = reply.body.as_object_mut() {
                    body.entry("orderId").or_insert(Value::String(target));
                }
                reply
            }).map_err(|e| format!("{e:#}"));
            let timing = Timing { decided_ms: now, sent_ms, done_ms: now_ms() };
            Event::ArcusReply { market: lane, client_id, action: "cancel", result, timing }
        });
    }

    fn cancel_all(&mut self, lane: usize, now: u64) {
        for i in 0..self.lanes[lane].orders.len() {
            if self.lanes[lane].orders[i].pullable() {
                self.cancel(lane, i, now);
            }
        }
    }

    fn retry_cancel_by_id(&mut self, lane: usize, i: usize, now: u64, why: &str) {
        let live = &mut self.lanes[lane].orders[i];
        if live.order_id.is_none() {
            return;
        }
        let cid = live.client_id.clone();
        let oid = live.order_id.clone().unwrap_or_default();
        live.state = LiveState::Open;
        live.cancel_ms = None;
        live.cancel_by_client = false;
        live.cancel_ack_us = None;
        live.modifying = None;
        self.note_on(lane, format!("Arcus {cid} ({oid}) {why}; cancelling by order id"));
        self.send_cancel(lane, i, now);
    }

    /// A client-id cancel came back refused or failed: the order goes back to
    /// what it was, and later cancels name its order id once Arcus shows it.
    fn client_cancel_failed(&mut self, lane: usize, i: usize, why: &str) {
        let live = &mut self.lanes[lane].orders[i];
        if !live.cancel_by_client || live.state != LiveState::Cancelling {
            return;
        }
        live.client_cancel_failed = true;
        live.cancel_by_client = false;
        live.cancel_ack_us = None;
        live.cancel_ms = None;
        live.state = if live.order_id.is_some() { LiveState::Open } else { LiveState::Placing };
        let cid = live.client_id.clone();
        self.note_on(lane, format!("Arcus cancel of {cid} by client id failed ({why}); cancelling by order id once Arcus shows it"));
    }

    /// Retire order `i`, which Arcus reported done (cancelled, filled or
    /// expired) under `order_id`. Not for a REJECTED: whether a refused
    /// modify left the original resting is unclear.
    fn retire_done(&mut self, lane: usize, i: usize, order_id: &str, now: u64) -> Live {
        let done = &mut self.lanes[lane].done_ids;
        if !order_id.is_empty() {
            if done.len() >= DONE_IDS_KEPT {
                done.pop_front();
            }
            done.push_back((order_id.to_owned(), now));
        }
        self.retire_order(lane, i, now)
    }

    fn retire_order(&mut self, lane: usize, i: usize, now: u64) -> Live {
        let l = &mut self.lanes[lane];
        let order = l.orders.remove(i);
        if !order.ioc && order.state != LiveState::Placing {
            let mut previous = MakerBookChange::from_order(&order, now);
            if previous.qty <= 0.0 {
                previous.qty = order.size;
            }
            l.last_maker_change[side_index(order.side)] = Some(previous);
        }
        order
    }

    fn band_level(&self, lane: usize) -> impl Fn(Side, Role) -> Option<f64> + '_ {
        let params = &self.lanes[lane].params;
        let market = &self.markets[lane];
        let hl = params.halflife_s;
        move |side, role| match role {
            Role::Entry { pct } => market.band.level(hl, if side == Side::Bid { 100.0 - pct } else { pct }),
            Role::Exit => market.exit_edge(side, hl, params.exit_pct).map(|edge| side.price_offset_bps(edge)),
        }
    }

    fn take_gates(&self, lane: usize, arcus: Touch, rh: Touch, thin: [bool; 2], spec: &Spec) -> Vec<ladder::Take> {
        let l = &self.lanes[lane];
        let pos = l.arcus_pos.unwrap_or(0.0);
        let mark = arcus.mid().max(self.markets[lane].position_mid().unwrap_or(rh.mid()));
        let mut gates = ladder::take_gates(&self.band_level(lane), rh, pos, &l.params, spec, l.taker_fee_bps);
        let level = !self.awaiting_hedge(lane, spec);
        let hold = self.ref_gap_holding(lane);
        gates.retain_mut(|g| (!l.exit_only || g.role == Role::Exit) && hedgeable(thin, g.side, g.role)
            && (level || g.role == Role::Exit) && self.ref_gap_admits(lane, g.side, g.role)
            && !(hold && g.role == Role::Exit)
            && ladder::cap_take_entry(g, pos, mark, &l.params, spec));
        gates
    }

    /// Returns no quote plan while a persistent take is clearing the lane.
    #[allow(clippy::too_many_arguments)]
    fn take(&mut self, lane: usize, now: u64, arcus: Touch, rh: Touch, thin: [bool; 2], spec: &Spec) -> Option<[Option<f64>; 2]> {
        let l = &self.lanes[lane];
        let mut taking = [None; 2];
        let auto = l.params.auto_maker;
        let persist = l.params.take_persistence;
        if l.take_orders_sync_ms.is_some() || l.orders.iter().any(|o| o.ioc) || self.markets[lane].oracle_stalled(now, &l.params)
            || ((!auto || persist) && l.hedging()) {
            self.lanes[lane].take_streaks = [None; 2];
            return Some(taking);
        }
        let mut gates = self.take_gates(lane, arcus, rh, thin, spec);
        let external_only = auto || persist;
        let take = if external_only {
            gates.retain_mut(|gate| {
                let size = self.external_take_size(lane, now, arcus, *gate, spec);
                if size < spec.step / 2.0 {
                    return false;
                }
                let external = match gate.side {
                    Side::Bid => Touch { bid: 0.0, ask: gate.price, bid_size: 0.0, ask_size: size },
                    Side::Ask => Touch { bid: gate.price, ask: f64::INFINITY, bid_size: size, ask_size: 0.0 },
                };
                let Some(executable) = ladder::executable_take(*gate, external, spec) else { return false };
                *gate = executable;
                true
            });
            let mut candidates = [None; 2];
            for &gate in &gates {
                candidates[side_index(gate.side)] = Some(gate);
            }
            let streaks = &mut self.lanes[lane].take_streaks;
            let ready = if persist {
                std::array::from_fn(|i| TakeStreak::observe(&mut streaks[i], candidates[i], now))
            } else {
                [true; 2]
            };
            if auto {
                taking = std::array::from_fn(|i| candidates[i].filter(|_| ready[i]).map(|g| g.price));
            }
            // The gates are ordered with closes first. Only ready gates compete.
            gates.into_iter().find(|g| ready[side_index(g.side)])
        } else {
            ladder::taker_among(gates, arcus, spec)
        };
        let Some(take) = take else { return Some(taking) };
        let s = side_index(take.side);
        let l = &mut self.lanes[lane];
        if l.hedging() || now.saturating_sub(l.last_take_ms[s]) < TAKE_COOLDOWN_MS {
            return Some(taking);
        }
        if persist && !l.orders.is_empty() {
            // Either maker side can fill and change the position the IOC was sized from.
            self.cancel_all(lane, now);
            return None;
        }
        // Pull our own resting order on that side first so the two cannot both fill.
        // With an external-touch gate, also pull an opposing quote the IOC could trade against.
        let crosses = |price: f64| Self::crosses_take(take.side, take.price, price);
        if let Some(i) = l.orders.iter().position(|o| o.side == take.side
            || (external_only && (crosses(o.price) || o.modifying.is_some_and(|(price, _)| crosses(price))))) {
            self.cancel(lane, i, now);
            return Some(taking);
        }
        l.last_take_ms[s] = now;
        l.take_streaks = [None; 2];
        self.note_on(lane, format!("taking {:?} {:?} {} @ {}", take.side, take.role, take.qty, take.price));
        let plan = self.spread_plan(lane, take.side, take.role, take.price, rh);
        self.place(lane, now, take.side, take.role, take.price, take.qty, true, take.role == Role::Exit, spec, Some(plan));
        Some(taking)
    }

    fn crosses_take(side: Side, limit: f64, maker_price: f64) -> bool {
        match side {
            Side::Bid => maker_price <= limit,
            Side::Ask => maker_price >= limit,
        }
    }

    fn external_size_at(&self, lane: usize, side: Side, price: f64, size: f64, book_ms: u64, spec: &Spec) -> f64 {
        let l = &self.lanes[lane];
        let at_price = |p: f64| (p - price).abs() < spec.tick / 2.0;
        let live: f64 = l.orders.iter().filter(|o| !o.ioc && o.side == side && o.sent_ms <= book_ms
            && (at_price(o.price) || o.modifying.is_some_and(|(p, _)| at_price(p))))
            .map(|o| o.qty).sum();
        let previous = l.last_maker_change[side_index(side)].filter(|o| {
            book_ms <= o.at_ms + MAKER_BOOK_SYNC_MS && (at_price(o.price) || o.pending_price.is_some_and(at_price))
        }).map_or(0.0, |o| o.qty);
        let available = size - live.max(previous);
        if available >= spec.step / 2.0 { available } else { 0.0 }
    }

    /// Total Arcus size from other traders at prices that satisfy `gate`,
    /// walking `arcus_depth` past top-of-book dust when needed.
    fn external_take_size(&self, lane: usize, now: u64, arcus: Touch, gate: ladder::Take, spec: &Spec) -> f64 {
        let l = &self.lanes[lane];
        let m = &self.markets[lane];
        let book_side = if gate.side == Side::Bid { Side::Ask } else { Side::Bid };
        let crosses = |p: f64| match gate.side {
            Side::Bid => p <= gate.price + 1e-9,
            Side::Ask => p >= gate.price - 1e-9,
        };
        let (touch_px, touch_sz) = match book_side {
            Side::Bid => (arcus.bid, arcus.bid_size),
            Side::Ask => (arcus.ask, arcus.ask_size),
        };
        if !crosses(touch_px) {
            return 0.0;
        }
        let mut total = self.external_size_at(lane, book_side, touch_px, touch_sz, m.arcus.map_or(0, |(_, at_ms)| at_ms), spec);
        if total < gate.qty - spec.step / 2.0
            && let Some((depth, at_ms)) = m.arcus_depth.as_ref()
            && now.saturating_sub(*at_ms) <= l.params.stale_ms
        {
            let levels = if book_side == Side::Bid { &depth.bids } else { &depth.asks };
            for &(p, q) in levels {
                let behind = if book_side == Side::Bid { touch_px - p } else { p - touch_px };
                if behind <= spec.tick / 2.0 {
                    continue;
                }
                if !crosses(p) {
                    break;
                }
                total += self.external_size_at(lane, book_side, p, q, *at_ms, spec);
                if total >= gate.qty {
                    break;
                }
            }
        }
        total
    }

    /// Best Arcus price on this side with size from another trader. Use the
    /// fast touch when it has external size. If we are the whole level, look
    /// behind it in the depth feed we already subscribe to.
    fn external_touch(&self, lane: usize, now: u64, arcus: Touch, side: Side, spec: &Spec) -> Option<(f64, f64)> {
        let l = &self.lanes[lane];
        let m = &self.markets[lane];
        let level_at = |price: f64, size: f64, book_ms: u64| {
            let available = self.external_size_at(lane, side, price, size, book_ms, spec);
            (available > 0.0).then_some((price, available))
        };
        let (price, size) = match side {
            Side::Bid => (arcus.bid, arcus.bid_size),
            Side::Ask => (arcus.ask, arcus.ask_size),
        };
        if let Some(level) = level_at(price, size, m.arcus.map_or(0, |(_, at_ms)| at_ms)) {
            return Some(level);
        }
        let (depth, at_ms) = m.arcus_depth.as_ref()?;
        if now.saturating_sub(*at_ms) > l.params.stale_ms {
            return None;
        }
        let levels = if side == Side::Bid { &depth.bids } else { &depth.asks };
        levels.iter().copied().find_map(|(p, q)| {
            let behind = if side == Side::Bid { price - p } else { p - price };
            if behind <= spec.tick / 2.0 { return None; }
            level_at(p, q, *at_ms)
        })
    }

    fn maker_candidates(&self, lane: usize, arcus: Touch, rh: Touch, thin: [bool; 2], spec: &Spec) -> Vec<Quote> {
        let l = &self.lanes[lane];
        let pos = l.arcus_pos.unwrap_or(0.0);
        let mut want = ladder::quotes(&self.band_level(lane), arcus, rh, pos, &l.params, spec);
        let level = !self.awaiting_hedge(lane, spec);
        let hold = self.ref_gap_holding(lane);
        want.retain(|q| (!l.exit_only || q.role == Role::Exit) && hedgeable(thin, q.side, q.role)
            && (level || q.role == Role::Exit) && self.ref_gap_admits(lane, q.side, q.role)
            && !(hold && q.role == Role::Exit));
        want
    }

    /// Whether the reference gap pays this lane's position by
    /// `ref_gap_hold_min`, switch aside: a position worth a close (the
    /// ladder's working position) on the side the gap earns.
    fn ref_gap_would_hold(&self, lane: usize) -> bool {
        let l = &self.lanes[lane];
        let m = &self.markets[lane];
        let pos = l.arcus_pos.unwrap_or(0.0);
        let pos = match (l.spec(), m.position_mid()) {
            (Some(spec), Some(mid)) => ladder::working_position(pos, mid, &spec),
            _ => pos,
        };
        refgap::holds(pos, m.ref_gap.gap(), l.params.ref_gap_hold_min)
    }

    /// With `ref_gap_hold` on, the band's close waits while the gap pays the
    /// position. Over the cap (exit-only) it never waits; flatten and the
    /// probes place their own orders and never come here.
    fn ref_gap_holding(&self, lane: usize) -> bool {
        let l = &self.lanes[lane];
        l.params.ref_gap_hold && !l.exit_only && self.ref_gap_would_hold(lane)
    }

    fn effective_ref_gap_min(&self, lane: usize) -> f64 {
        let p = &self.lanes[lane].params;
        if self.markets[lane].off_hours == Some(true) {
            p.ref_gap_min_off_hours
        } else {
            p.ref_gap_min
        }
    }

    /// An entry on `side` with `ref_gap_filter` on waits for the reference
    /// gap to pay that side; a close never waits.
    fn ref_gap_admits(&self, lane: usize, side: Side, role: Role) -> bool {
        let p = &self.lanes[lane].params;
        role == Role::Exit || !p.ref_gap_filter || refgap::allows(side, self.markets[lane].ref_gap.gap(), self.effective_ref_gap_min(lane))
    }

    /// The reference gap as the page and the ledger show it.
    fn ref_gap_json(&self, lane: usize) -> Value {
        let m = &self.markets[lane];
        let min = self.effective_ref_gap_min(lane);
        let gap = m.ref_gap.gap();
        let means = m.ref_gap.means();
        json!({"gap_bph": gap, "rth": m.off_hours.map(|off| !off), "min": min, "arcus_bps": means.map(|x| x.0),
            "rh_bps": means.map(|x| x.1), "samples": means.map_or(0, |x| x.2),
            "allow": {"bid": refgap::allows(Side::Bid, gap, min), "ask": refgap::allows(Side::Ask, gap, min)},
            "would_hold": self.ref_gap_would_hold(lane), "holding": self.ref_gap_holding(lane)})
    }

    /// The last fill is not yet covered on rh: a hedge is out, or the rh leg
    /// still differs by a lot the hedger would send, or either position is
    /// unknown. Nothing then adds to the position, resting or taken; closes
    /// still go. 11-23 13:55:51 NVDA: rh refused the first sell's hedge twice
    /// and then dropped two, while the lane put up three more sells.
    fn awaiting_hedge(&self, lane: usize, spec: &Spec) -> bool {
        let l = &self.lanes[lane];
        let (Some(a), Some(r)) = (l.arcus_pos, l.rh_pos) else { return true };
        let delta = (a + r).abs();
        l.hedging() || (delta >= spec.lot / 2.0
            && self.markets[lane].position_mid().is_none_or(|mid| delta * mid >= 1.0))
    }

    /// A quote of this side and role rests (or is on its way), or a
    /// `retreat_cancel` pull is moving one: to the auto-maker that is the same
    /// quote, kept on the pull rule (and, with `guard_keep`, on the band's
    /// price before the push), as a modify would have kept it. Judged as a new
    /// quote instead, a pushed retreat fails the post rule and the side stays
    /// empty through the push (live shape 11-29; 11-25's pull regime).
    fn working(&self, lane: usize, now: u64, side: Side, role: Role) -> bool {
        let l = &self.lanes[lane];
        l.orders.iter().any(|o| !o.ioc && o.side == side && o.role == role && o.state != LiveState::Cancelling)
            || l.retreats[side_index(side)].is_some_and(|r| r.role == role && now.saturating_sub(r.at_ms) <= RETREAT_REPLACE_MS)
    }

    fn auto_maker_gate(&self, lane: usize, now: u64, arcus: Touch, rh: Touch, spec: &Spec, quote: &Quote) -> Option<AutoMakerGate> {
        let l = &self.lanes[lane];
        let (book_px, _) = self.external_touch(lane, now, arcus, quote.side, spec)?;
        let anchor = if quote.side == Side::Bid { rh.bid } else { rh.ask };
        let working = self.working(lane, now, quote.side, quote.role);
        let limit_bps = if working { l.params.auto_maker_pull_bps } else { l.params.auto_maker_post_bps };
        Some(AutoMakerGate { gap_bps: (quote.price - book_px).abs() / anchor * 1e4, limit_bps,
            quote_px: quote.price, book_px, role: quote.role })
    }

    /// The band's own quotes, before the always-on guard's push, when
    /// `guard_keep` judges resting quotes on them; otherwise none.
    fn unpushed(&self, lane: usize, arcus: Touch, base: Touch, thin: [bool; 2], spec: &Spec) -> Vec<Quote> {
        let p = &self.lanes[lane].params;
        if p.guard_keep && p.bn_smooth && p.auto_maker {
            self.maker_candidates(lane, arcus, base, thin, spec)
        } else {
            Vec::new()
        }
    }

    /// The auto-maker gate a quote answers to: a new one on its own price; a
    /// resting one, with `guard_keep`, on the band's price before the push,
    /// so the push moves it and only the band leaving the book pulls it.
    /// 11-25 15:18-17:19: 20-58% of modifies were a quote moved out of reach
    /// and pulled within 300 ms; 57-90% of those sides were up again in 10 s.
    #[allow(clippy::too_many_arguments)]
    fn gate_of(&self, lane: usize, now: u64, arcus: Touch, base: Touch, led: Touch, spec: &Spec, quote: &Quote,
        unpushed: &[Quote]) -> Option<AutoMakerGate> {
        if let Some(own) = unpushed.iter().find(|b| b.side == quote.side && b.role == quote.role)
            && self.working(lane, now, quote.side, quote.role) {
            return self.auto_maker_gate(lane, now, arcus, base, spec, own);
        }
        self.auto_maker_gate(lane, now, arcus, led, spec, quote)
    }

    /// `base` is the rh touch before the guard's push, `rh` after it.
    #[allow(clippy::too_many_arguments)]
    fn wanted_quotes(&self, lane: usize, now: u64, arcus: Touch, base: Touch, rh: Touch, thin: [bool; 2], spec: &Spec) -> Vec<Quote> {
        let mut want = self.maker_candidates(lane, arcus, rh, thin, spec);
        if self.lanes[lane].params.auto_maker {
            let unpushed = self.unpushed(lane, arcus, base, thin, spec);
            want.retain(|q| {
                self.gate_of(lane, now, arcus, base, rh, spec, q, &unpushed).is_some_and(|gate| gate.within_limit())
            });
        }
        want
    }

    fn auto_maker_gates(&self, lane: usize, now: u64) -> [Option<AutoMakerGate>; 2] {
        let l = &self.lanes[lane];
        let m = &self.markets[lane];
        let mut gates = [None, None];
        if let (Some((arcus, rh)), Some(spec), Some(_)) = (m.fresh(now, l.params.stale_ms, self.alive_ms), l.spec(), l.arcus_pos) {
            let (base, thin) = self.anchored(lane, rh);
            let (led, _) = self.led(lane, base, now);
            let rh = self.quoted(lane, base, led, now);
            let unpushed = self.unpushed(lane, arcus, base, thin, &spec);
            for quote in self.maker_candidates(lane, arcus, rh, thin, &spec) {
                gates[side_index(quote.side)] = self.gate_of(lane, now, arcus, base, rh, &spec, &quote, &unpushed);
            }
        }
        gates
    }

    #[allow(clippy::too_many_arguments)]
    fn quote(&mut self, lane: usize, now: u64, arcus: Touch, base: Touch, rh: Touch, thin: [bool; 2], spec: &Spec, taking: [Option<f64>; 2]) {
        let l = &self.lanes[lane];
        // A taker IOC in flight changes the position: quote again once it is done.
        if l.orders.iter().any(|o| o.ioc) {
            return;
        }
        let pos = l.arcus_pos.unwrap_or(0.0);
        let want = self.wanted_quotes(lane, now, arcus, base, rh, thin, spec);
        // With the always-on guard, a quote the push carried out of the
        // auto-maker's reach is first moved there by modify (~15 ms to Arcus,
        // a cancel ~30): the pull follows on a later pass.
        let pushed = if l.params.bn_smooth && l.params.auto_maker {
            self.maker_candidates(lane, arcus, rh, thin, spec)
        } else {
            Vec::new()
        };
        let (min_requote_ms, requote_bps, retreat_bps, toward_hold_ms, calm_band) = (
            l.params.min_requote_ms,
            l.params.requote_bps,
            l.params.retreat_bps,
            l.params.toward_hold_ms,
            l.params.calm_pullback_bps,
        );
        // The cushion is for a real adverse move only: Binance leading against
        // the side by `bn_trigger_bps`, or the wanted price itself jumping
        // `requote_bps` or more. Live 11-26 08:01-08:20: applied to every calm
        // 1-cent tick it bounced SPY 10 bp out and back each second (4.5 -> 17.8
        // modifies/min); 200 of 500 retreats had no lead behind them. A speed
        // trigger run counts too, from its first modify, until it eases under
        // the lower of its own threshold and the guard's.
        let push = self.guard_push(lane, now);
        let trigger = l.params.bn_trigger_bps;
        let cushion_trigger = if calm_band > 0.0 { trigger.min(calm_band) } else { trigger };
        let speed = self.speed_push(lane, now);
        let speed_floor = l.params.bn_speed_bps.min(trigger);
        let running = [speed[0] > 0.0 && speed[0] >= speed_floor - 1e-9, speed[1] > 0.0 && speed[1] >= speed_floor - 1e-9];
        let bn_guarded = |side: Side| {
            let k = side_index(side);
            push[k] >= cushion_trigger - 1e-9 || running[k]
        };
        let adverse = |side: Side, from: f64, to: f64| {
            bn_guarded(side) || (to - from).abs() / from * 1e4 >= requote_bps - 1e-9
        };
        let cushion = |side: Side, from: f64, to: f64| if adverse(side, from, to) { retreat_bps } else { 0.0 };
        for side in [Side::Bid, Side::Ask] {
            let desired = want.iter().find(|q| q.side == side).copied();
            let deep_dislocation = desired.is_some_and(|q| {
                self.band_level(lane)(q.side, q.role).is_some_and(|level_bps| {
                    let touch = if q.side == Side::Bid { rh.bid } else { rh.ask };
                    let actual_bps = (q.price / touch - 1.0) * 1e4;
                    let extra_margin = if q.side == Side::Bid { level_bps - actual_bps } else { actual_bps - level_bps };
                    extra_margin >= retreat_bps + push[side_index(q.side)]
                })
            });
            let orders = &self.lanes[lane].orders;
            let resting: Vec<usize> = (0..orders.len()).filter(|&i| orders[i].side == side && !orders[i].ioc).collect();
            if resting.iter().any(|&i| orders[i].state == LiveState::Cancelling) {
                continue;
            }
            let placing: Vec<usize> = resting.iter().copied().filter(|&i| orders[i].state == LiveState::Placing).collect();
            if !placing.is_empty() {
                // Still on its way to Arcus, so no order id yet, but a client-id cancel
                // reaches it: pull it now if the quote it was is no longer wanted or the
                // wanted price moved against us. 11-25 NVDA 13:34:54: placed .841, the
                // guard came on .842, the cancel waited for the id until .881 and lost.
                for i in placing {
                    let o = &self.lanes[lane].orders[i];
                    let against_us = |q: &Quote| if side == Side::Ask { q.price > o.price + spec.tick / 2.0 } else { q.price < o.price - spec.tick / 2.0 };
                    if o.pullable() && desired.is_none_or(|q| q.role != o.role || against_us(&q)) {
                        self.cancel(lane, i, now);
                    }
                }
                continue;
            }
            match (desired, resting.as_slice()) {
                (None, list) => {
                    let away = match list {
                        [i] => {
                            let o = &self.lanes[lane].orders[*i];
                            // Only an order still in the auto-maker's reach is moved: once
                            // out of it, a still-rising lead pulls it, never chases it.
                            let anchor = if side == Side::Bid { rh.bid } else { rh.ask };
                            let reach = self.lanes[lane].params.auto_maker_pull_bps;
                            let in_reach = self.external_touch(lane, now, arcus, side, spec)
                                .is_some_and(|(book, _)| (o.price - book).abs() / anchor * 1e4 <= reach);
                            pushed.iter().copied().find(|q| {
                                let out = if side == Side::Ask { q.price - o.price } else { o.price - q.price };
                                in_reach && q.side == side && q.role == o.role && o.modifying.is_none() && out >= spec.tick / 2.0
                            })
                        }
                        _ => None,
                    };
                    if let (Some(q), [i]) = (away, list) {
                        let from = self.lanes[lane].orders[*i].price;
                        let target = ladder::retreat_price(side, q.price, cushion(side, from, q.price), arcus, spec);
                        let plan = self.spread_plan(lane, q.side, q.role, target, rh);
                        // With `retreat_cancel` this is the pull itself, one pass early: no
                        // replacement, and the side is judged as a new quote at once, as
                        // after the pull that follows this modify.
                        self.retreat(lane, *i, target, false, now, spec, plan);
                    } else {
                        for &i in list {
                            self.cancel(lane, i, now);
                        }
                    }
                }
                (Some(q), []) => {
                    let s = side_index(side);
                    let opposite = if side == Side::Bid { Side::Ask } else { Side::Bid };
                    let taking_here = taking[s].is_some() || taking[side_index(opposite)]
                        .is_some_and(|limit| Self::crosses_take(opposite, limit, q.price));
                    // After a `retreat_cancel` pull its replacement goes up at once, on
                    // the far side of where the pulled quote rested and with the cushion
                    // its modify would have taken. A market already back waits as usual,
                    // so a flicker never re-posts the cheap price early (11-25: lifted
                    // 91 and 119 ms after such re-posts).
                    let quick = self.lanes[lane].retreats[s]
                        .filter(|r| r.role == q.role && now.saturating_sub(r.at_ms) <= RETREAT_REPLACE_MS)
                        .filter(|r| if side == Side::Ask { q.price > r.from + spec.tick / 2.0 } else { q.price < r.from - spec.tick / 2.0 })
                        .map(|r| ladder::retreat_price(side, q.price, cushion(side, r.from, q.price), arcus, spec));
                    if !taking_here && (quick.is_some() || now.saturating_sub(self.lanes[lane].last_place_ms[s]) >= min_requote_ms) {
                        // A close is reduce-only: even a duplicate can never flip the position.
                        let price = quick.unwrap_or_else(|| {
                            if bn_guarded(side) && !deep_dislocation && retreat_bps > 0.0 {
                                ladder::retreat_price(side, q.price, retreat_bps, arcus, spec)
                            } else {
                                q.price
                            }
                        });
                        let plan = self.spread_plan(lane, q.side, q.role, price, rh);
                        self.place(lane, now, q.side, q.role, price, q.qty, false, q.role == Role::Exit, spec, Some(plan));
                    }
                }
                (Some(q), [i]) => {
                    let i = *i;
                    let o = &self.lanes[lane].orders[i];
                    let aged = now.saturating_sub(o.sent_ms) >= min_requote_ms;
                    let resized = !ladder::size_holds(o.qty, &q, pos, spec);
                    if o.role != q.role || (aged && resized) {
                        self.cancel(lane, i, now);
                    } else if let Some((_, sent_at)) = o.modifying {
                        // Keep strictly one request in flight during normal 15-50 ms amends,
                        // but if an adverse amend hangs past HUNG_MODIFY_CANCEL_MS (e.g. 12-01
                        // 01:00:14 NVDA 1,029 ms hang), pull immediately by client id.
                        let against_us = if side == Side::Ask {
                            q.price > o.price + spec.tick / 2.0
                        } else {
                            q.price < o.price - spec.tick / 2.0
                        };
                        if against_us && now.saturating_sub(sent_at) >= HUNG_MODIFY_CANCEL_MS && o.pullable() {
                            self.cancel(lane, i, now);
                        }
                    } else {
                        let guarded_target = (bn_guarded(side) && !deep_dislocation && retreat_bps > 0.0)
                            .then(|| ladder::retreat_price(side, q.price, retreat_bps, arcus, spec));
                        let guarded_against = guarded_target.is_some_and(|t| {
                            if side == Side::Ask { t > o.price + spec.tick / 2.0 } else { t < o.price - spec.tick / 2.0 }
                        });
                        if (o.price - q.price).abs() >= spec.tick / 2.0 || guarded_against {
                            // A quote the rh move made too generous is fixed on the next
                            // tick, with no wait and no dead band, plus `retreat_bps` so one
                            // modify clears a fast move. One clamped at Arcus's touch so
                            // `q.price` didn't move also retreats by `retreat_bps` once
                            // `bn_guarded(side)` turns on. One left merely too far away chases
                            // on the requote rules, once the better price has held for toward_hold_ms.
                            let against_us = if side == Side::Ask { q.price > o.price } else { q.price < o.price };
                            if guarded_against && !against_us {
                                let target = guarded_target.unwrap();
                                let plan = self.spread_plan(lane, q.side, q.role, target, rh);
                                self.retreat(lane, i, target, true, now, spec, plan);
                            } else {
                                let from = o.price;
                                let toward = !against_us && (!bn_guarded(side) || deep_dislocation)
                                    && ladder::needs_replace(o.price, &q, requote_bps);
                                let since = toward.then(|| o.toward_since.unwrap_or(now));
                                self.lanes[lane].orders[i].toward_since = since;
                                let held = since.is_some_and(|t| now.saturating_sub(t) >= toward_hold_ms);
                                // A calm pull-back under the band rests until the drift adds up,
                                // keeping the slot free for the retreat a real move needs.
                                let resting_calm = against_us
                                    && !adverse(side, from, q.price)
                                    && (q.price - from).abs() / from * 1e4 < calm_band - 1e-9;
                                if (against_us && !resting_calm) || (aged && held) {
                                    let target = if against_us {
                                        ladder::retreat_price(side, q.price, cushion(side, from, q.price), arcus, spec)
                                    } else {
                                        q.price
                                    };
                                    let plan = self.spread_plan(lane, q.side, q.role, target, rh);
                                    if against_us {
                                        self.retreat(lane, i, target, true, now, spec, plan);
                                    } else {
                                        self.modify(lane, i, target, false, now, spec, plan);
                                    }
                                }
                            }
                        } else {
                            self.lanes[lane].orders[i].toward_since = None;
                        }
                    }
                }
                (Some(_), list) => {
                    for &i in &list[1..] {
                        self.cancel(lane, i, now);
                    }
                }
            }
        }
    }

    fn flatten(&mut self, lane: usize, now: u64, fresh: Option<(Touch, Touch)>, spec: &Spec) {
        if self.lanes[lane].orders.iter().any(|o| !o.ioc) {
            self.cancel_all(lane, now);
            return;
        }
        let l = &self.lanes[lane];
        if l.orders.iter().any(|o| o.ioc) {
            return;
        }
        let (Some(pos), Some((arcus, rh)), None) = (l.arcus_pos, fresh, l.unconfirmed_since) else { return };
        let mid = rh.mid();
        if pos.abs() * mid < spec.min_order_usd {
            let rh_flat = l.rh_pos.is_some_and(|r| (r + pos).abs() < spec.lot);
            if rh_flat && !l.hedging() {
                self.lanes[lane].flattening = false;
                self.note_on(lane, "flat");
            }
            return;
        }
        if now.saturating_sub(l.last_take_ms[0].max(l.last_take_ms[1])) < TAKE_COOLDOWN_MS {
            return;
        }
        let (side, price) = if pos > 0.0 {
            (Side::Ask, ((arcus.bid * (1.0 - FLATTEN_SLIP_BPS / 1e4)) / spec.tick).floor() * spec.tick)
        } else {
            (Side::Bid, ((arcus.ask * (1.0 + FLATTEN_SLIP_BPS / 1e4)) / spec.tick).ceil() * spec.tick)
        };
        let price = ladder::within_bounds(side, (price / spec.tick).round() * spec.tick, spec);
        let qty = ladder::exit_qty(pos, price, &l.params, spec);
        self.lanes[lane].last_take_ms[side_index(side)] = now;
        self.place(lane, now, side, Role::Exit, price, qty, true, true, spec, None);
    }

    // ---- Snapshot for the page

    fn display_pcts(params: &Params) -> Vec<f64> {
        let mut pcts: Vec<f64> = vec![1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 80.0, 90.0, 95.0, 98.0, 99.0];
        for t in &params.tiers {
            pcts.push(t.pct);
            pcts.push(100.0 - t.pct);
        }
        pcts.sort_by(f64::total_cmp);
        pcts.dedup_by(|a, b| (*a - *b).abs() < 1e-9);
        pcts
    }

    /// One market's trading for the page: its state, settings, position,
    /// P&L, orders and what its band wants.
    fn lane_json(&self, lane: usize, now: u64) -> Value {
        let (l, m) = (&self.lanes[lane], &self.markets[lane]);
        let mid_a = m.arcus.map(|(t, _)| t.mid());
        let mid_r = m.rh.map(|(t, _)| t.mid());
        let mark = match (l.arcus_pos, mid_a, l.rh_pos, mid_r) {
            (Some(a), Some(ma), Some(r), Some(mr)) => Some(a * ma + r * mr),
            _ => None,
        };
        let carry = match (l.arcus_pos, l.rh_pos, mid_r, m.arcus_funding(now), m.rh_funding) {
            // Positive funding is paid by longs.
            (Some(a), Some(r), Some(mid), Some(fa), Some(fr)) => Some(-(a * mid * fa + r * mid * fr) / 1e4),
            _ => None,
        };
        let (funding_arcus, funding_rh) = l.funding.totals(&m.rates);
        let orders: Vec<Value> = l
            .orders
            .iter()
            .map(|o| json!({"client_id": o.client_id, "order_id": o.order_id, "side": o.side, "role": o.role,
                "price": o.price, "qty": o.qty, "state": format!("{:?}", o.state), "ioc": o.ioc,
                "age_ms": now.saturating_sub(o.sent_ms)}))
            .collect();
        let mut rh_depth = Value::Null;
        // The tiers read off the touch the ladder prices from, or rh's last one while the feeds are stale.
        let mut tier_mid = mid_r;
        let (want, take_at): (Vec<Quote>, Vec<ladder::Take>) = match (m.fresh(now, l.params.stale_ms, self.alive_ms), l.spec()) {
            (Some((a, r)), Some(spec)) => {
                let (anchored, thin) = self.anchored(lane, r);
                rh_depth = json!({"mult": l.params.depth_mult, "bid": anchored.bid, "ask": anchored.ask,
                    "thin": {"bid": thin[0], "ask": thin[1]}});
                let (led, _) = self.led(lane, anchored, now);
                tier_mid = Some(led.mid());
                let quoted = self.quoted(lane, anchored, led, now);
                (self.wanted_quotes(lane, now, a, anchored, quoted, thin, &spec), self.take_gates(lane, a, led, thin, &spec))
            }
            _ => (Vec::new(), Vec::new()),
        };
        let tiers = match (l.arcus_pos, tier_mid, l.spec()) {
            (Some(pos), Some(mid), Some(spec)) => {
                let [bid, ask] = ladder::tier_fills(pos, mid, &l.params, &spec);
                json!({"bid": bid, "ask": ask})
            }
            _ => Value::Null,
        };
        json!({
            "armed": l.armed,
            "exit_only": l.exit_only,
            "ioc_reconciling": l.orders.iter().any(|o| o.ioc && now.saturating_sub(o.sent_ms) >= ORDER_CHECK_DELAY_MS)
                || (l.awaiting_ioc_position && l.unconfirmed_since.is_some_and(|t| now.saturating_sub(t) > FILL_CONFIRM_MS)),
            "take_orders_sync": l.take_orders_sync_ms.is_some(),
            "take_streaks": {
                "bid": l.take_streaks[0].as_ref().map(|s| json!({"ms": now.saturating_sub(s.since_ms), "samples": s.samples})),
                "ask": l.take_streaks[1].as_ref().map(|s| json!({"ms": now.saturating_sub(s.since_ms), "samples": s.samples})),
            },
            "over_cap": l.over_cap(m.position_mid()).unwrap_or(false),
            "oracle_take_blocked": m.fresh(now, l.params.stale_ms, self.alive_ms).is_some() && m.oracle_stalled(now, &l.params),
            "last_hedge_ms": (l.last_hedge_ms > 0).then_some(l.last_hedge_ms),
            "halt": l.halt,
            "flattening": l.flattening,
            "opening_pause": l.opening,
            "can_arm": self.can_arm(lane).err(),
            "rh_leverage": l.rh_imf().zip(l.rh_imf_min)
                .map(|(now, max)| json!({"now": leverage_of(now), "max": leverage_of(max)})),
            "bn_lead_on": {"bid": l.bn_side_on[0], "ask": l.bn_side_on[1]},
            "bn_lead_waiting": self.bn_lead_waiting(lane, now),
            "arcus_lag_paused": l.arcus_lag_paused,
            "ref_gap": self.ref_gap_json(lane),
            "rh_depth": rh_depth,
            "fees": {"arcus_taker_bps": l.taker_fee_bps, "arcus_maker_bps": l.maker_fee_bps},
            "spec": l.spec().map(|s| json!({"tick": s.tick, "step": s.step, "lot": s.lot,
                "min_entry_usd": s.min_entry_usd, "min_order_usd": s.min_order_usd})),
            "params": l.params,
            "tiers": tiers,
            "position": {"arcus": l.arcus_pos, "arcus_entry": l.arcus_entry,
                "rh": l.rh_pos, "rh_entry": l.rh_entry, "holding_spread": holding_spread(l),
                "delta": l.arcus_pos.zip(l.rh_pos).map(|(a, r)| a + r),
                "in_flight": l.hedging().then(|| l.in_flight_qty()),
                "unhedged_s": l.unhedged_since.map(|t| now.saturating_sub(t) as f64 / 1000.0)},
            "pnl": {"cash_arcus": l.cash_arcus, "cash_rh": l.cash_rh, "fees_arcus": l.fees_arcus,
                "mark": mark, "total": mark.map(|m| m + l.cash_arcus + l.cash_rh + funding_arcus + funding_rh),
                "funding_arcus": funding_arcus, "funding_rh": funding_rh, "carry_usd_h": carry},
            "orders": orders,
            "wanted": want,
            "take_at": take_at,
            "fills": l.fills.iter().take(40).map(FillRow::json).collect::<Vec<_>>(),
            "rh_trades": l.rh_trades,
            "dms": {"armed": l.dms_armed, "until_us": l.dms_until_us},
        })
    }

    fn snapshot(&self) -> Value {
        let now = now_ms();
        let markets: Vec<Value> = MARKETS
            .iter()
            .zip(&self.markets)
            .enumerate()
            .map(|(i, (def, m))| {
                let params = &self.lanes[i].params;
                let touch = |t: &Option<(Touch, u64)>| {
                    t.map(|(t, at)| json!({"bid": t.bid, "ask": t.ask, "bid_size": t.bid_size, "ask_size": t.ask_size, "age_ms": now.saturating_sub(at)}))
                };
                // Where the basis sits in the live memory, as a percentile.
                let basis_pct = m.basis.and_then(|b| m.band.hist(params.halflife_s).percentile_of(b));
                let bn = m.bn.touch.map(|t| json!({"bid": t.bid, "ask": t.ask, "bid_size": t.bid_size, "ask_size": t.ask_size,
                    "age_ms": now.saturating_sub(m.bn.at_ms), "premium_bps": m.bn_premium.map(|p| p.bps),
                    "lead_bps": self.lead(i, now)}));
                let exit_band: serde_json::Map<String, Value> = HALFLIVES.into_iter().map(|hl| (
                    hl.to_string(), json!({"bid": m.exit_edge(Side::Bid, hl, params.exit_pct),
                        "ask": m.exit_edge(Side::Ask, hl, params.exit_pct)}),
                )).collect();
                let mut v = json!({"symbol": def.symbol, "arcus": touch(&m.arcus), "rh": touch(&m.rh), "bn": bn,
                    "held": {"arcus": m.held.0, "rh": m.held.1},
                    "refs": refs_json(&m.refs(now)),
                    "basis": m.basis, "basis_pct": basis_pct,
                    "arcus_funding_bps_h": m.arcus_funding(now), "rh_funding_bps_h": m.rh_funding, "off_hours": m.off_hours,
                    "band": m.band.snapshot(&Self::display_pcts(params)), "exit_band": exit_band});
                if let (Value::Object(out), Value::Object(lane)) = (&mut v, self.lane_json(i, now)) {
                    out.extend(lane);
                }
                v
            })
            .collect();
        let armed: Vec<&str> = MARKETS.iter().zip(&self.lanes).filter(|(_, l)| l.armed || l.flattening).map(|(d, _)| d.symbol).collect();
        let maintenance = self.maintenance.as_ref().map(|m| json!({
            "markets": m.markets,
            "stopping": (0..self.lanes.len()).any(|lane| self.maintenance_orders_pending(lane, m.since_ms)),
        }));
        json!({
            "now": now,
            "armed_markets": armed,
            "maintenance": maintenance,
            "hedger": self.hedger,
            "credentials": {"arcus": self.setup.arcus.is_some(), "arcus_key_ok": self.arcus_key_ok,
                "rh": self.setup.rh_account.is_some(), "rh_key": self.rh_key.as_ref().map(|k| json!({"ok": k.0, "detail": k.1})),
                "arcus_address": self.setup.arcus_address, "rh_account": self.setup.rh_account},
            "feeds": {"arcus": self.feeds_up[0], "rh": self.feeds_up[1],
                "binance": self.bn_up.iter().filter(|u| **u).count(), "binance_sockets": self.bn_up.len()},
            "feed_age_ms": {"arcus": (self.alive_ms[0] > 0).then(|| now.saturating_sub(self.alive_ms[0])),
                "rh": (self.alive_ms[1] > 0).then(|| now.saturating_sub(self.alive_ms[1])),
                "binance": (self.bn_alive_ms > 0).then(|| now.saturating_sub(self.bn_alive_ms))},
            "arcus_rtt_ms": {
                "last": self.arcus_rtt.back().map(|s| s.1),
                "p50": self.arcus_rtt_p50(now),
                "p50_by_action": self.arcus_rtt_p50_of(now, true),
                "paused_any": self.lanes.iter().any(|l| l.arcus_lag_paused),
            },
            "halflives": HALFLIVES,
            "markets": markets,
            "balances": {"arcus_equity": self.arcus_equity, "rh_collateral": self.rh_collateral},
            "notes": self.notes.iter().take(40).map(|(t, s)| json!({"ts": t, "text": s})).collect::<Vec<_>>(),
            "order_budget": self.order_budget,
            "order_units_1h": {
                "spent": self.units.iter().filter(|u| u.0 + funding::HOUR_MS >= now).map(|u| u.1).sum::<f64>(),
                "earned": self.units.iter().filter(|u| u.0 + funding::HOUR_MS >= now).map(|u| u.2).sum::<f64>()},
            "rate_limit": self.rate_limit,
        })
    }

    // ---- The page's live chart and ladders

    /// Record one live point per market and build the frame the page streams.
    fn live_tick(&mut self, now: u64) -> Value {
        // Each venue's touch counts while its own socket is delivering, so one
        // dead feed leaves a gap in its own lines only.
        let alive = |venue: usize| now.saturating_sub(self.alive_ms[venue]) <= 3_000;
        let (arcus_alive, rh_alive) = (alive(0), alive(1));
        let mut markets = Vec::with_capacity(MARKETS.len());
        for (i, def) in MARKETS.iter().enumerate() {
            let l = &self.lanes[i];
            let orders = &l.orders;
            // A probe sits 2% off the touch: drawn, it stretched the chart to ±200 bp.
            let resting = |side: Side| orders.iter().filter(move |o| !o.ioc && !o.probe() && o.side == side).map(|o| o.price);
            let ours = (resting(Side::Bid).reduce(f64::max), resting(Side::Ask).reduce(f64::min));
            let orders: Vec<Value> = orders
                .iter()
                .map(|o| json!({"side": o.side, "role": o.role, "price": o.price, "qty": o.qty, "ioc": o.ioc,
                    "state": format!("{:?}", o.state)}))
                .collect();
            let auto = l.params.auto_maker.then(|| self.auto_maker_gates(i, now));
            let reference = self.reference(i, now);
            let m = &mut self.markets[i];
            let point = LivePoint {
                ts_ms: now,
                arcus: m.arcus.filter(|_| arcus_alive).map(|(t, _)| (t.bid, t.ask)),
                rh: m.rh.filter(|_| rh_alive).map(|(t, _)| (t.bid, t.ask)),
                ours,
                auto_maker: auto.as_ref().map(|[bid, ask]| [bid.as_ref().map(|g| g.gap_bps), ask.as_ref().map(|g| g.gap_bps),
                    Some(l.params.auto_maker_post_bps), Some(l.params.auto_maker_pull_bps),
                    bid.as_ref().map(|g| g.quote_px), ask.as_ref().map(|g| g.quote_px)]),
            };
            m.tail.push(point);
            let depth = |d: &Option<(Depth, u64)>| {
                d.as_ref().map(|(depth, at)| {
                    let mut v = depth.json();
                    v["age_ms"] = json!(now.saturating_sub(*at));
                    v
                })
            };
            let mut market = json!({"symbol": def.symbol, "pt": point.json(),
                "arcus": depth(&m.arcus_depth), "rh": depth(&m.rh_depth), "ref": reference, "orders": orders});
            if let Some([buy, sell]) = auto {
                market["auto_maker"] = json!({"bid": buy, "ask": sell});
            }
            markets.push(market);
        }
        json!({"type": "frame", "ts": now, "markets": markets})
    }

    /// The five-minute tail of every market, sent when a page connects.
    fn live_seed(&self) -> Value {
        let markets: Vec<Value> = MARKETS
            .iter()
            .zip(&self.markets)
            .map(|(def, m)| json!({"symbol": def.symbol, "points": m.tail.json()}))
            .collect();
        json!({"type": "seed", "markets": markets})
    }

    fn spread_window(&self, market: usize, window_s: u64, now_s: u64) -> Value {
        let Some((def, m)) = MARKETS.iter().zip(&self.markets).nth(market) else { return json!({}) };
        let mut out = m.spreads.window(window_s, now_s);
        out["symbol"] = json!(def.symbol);
        out["window_s"] = json!(window_s);
        out
    }
}

fn event_lanes(event: &Event, prev_bn_alive_ms: u64) -> u16 {
    match event {
        Event::Note(_)
        | Event::RhOrders { .. }
        | Event::FundingRates { .. }
        | Event::ArcusFundingPayments { .. } => 0,
        Event::ArcusBook { market, .. }
        | Event::ArcusBookUnavailable { market }
        | Event::ArcusDepth { market, .. }
        | Event::ArcusRef { market, .. }
        | Event::RhBook { market, .. }
        | Event::RhBookUnavailable { market }
        | Event::RhFunding { market, .. }
        | Event::RhRef { market, .. }
        | Event::ArcusReply { market, .. }
        | Event::ArcusOpenOrders { market, .. } => 1 << *market,
        Event::Binance { frame, at_ms } => {
            if at_ms.saturating_sub(prev_bn_alive_ms) > 500 {
                ALL_LANES
            } else {
                let market = match frame {
                    binance::Frame::Book { market, .. } | binance::Frame::Trade { market, .. } => *market,
                };
                1 << market
            }
        }
        _ => ALL_LANES,
    }
}

/// Leverage from an rh initial margin fraction in hundredths of a percent.
fn leverage_of(imf: u16) -> f64 {
    10_000.0 / f64::from(imf.max(1))
}

fn leverage_text(imf: u16) -> String {
    format!("{:.0}x", leverage_of(imf))
}

/// To a millionth: funding in bp is derived by float arithmetic and would
/// otherwise log as 0.050925925925920004.
fn micro(x: f64) -> f64 {
    (x * 1e6).round() / 1e6
}

fn refs_json(r: &Refs) -> Value {
    json!({"arcus_oracle": r.arcus_oracle, "arcus_mark": r.arcus_mark, "rh_index": r.rh_index,
        "rh_mark": r.rh_mark, "rh_premium": r.rh_premium})
}

pub(super) fn signed_arcus_size(p: &Value) -> f64 {
    let size = number(&p["size"]).unwrap_or(0.0).abs();
    if p["side"] == "SHORT" { -size } else { size }
}

fn arcus_entry_price(row: &Value) -> Option<f64> {
    number(&row["averageEntryPrice"]).filter(|p| *p > 0.0)
}

fn arcus_taker(fill: &Value) -> Option<bool> {
    match fill["role"].as_str()? {
        "MAKER" => Some(false),
        "TAKER" => Some(true),
        _ => None,
    }
}

fn rh_position(row: &Value) -> Option<(f64, Option<f64>)> {
    let qty = number(&row["position"])? * row["sign"].as_f64().unwrap_or(1.0);
    let entry = number(&row["avg_entry_price"]).filter(|p| qty.abs() > 1e-9 && *p > 0.0);
    Some((qty, entry))
}

fn entry_after_trade(qty: f64, entry: Option<f64>, trade_qty: f64, price: f64) -> Option<f64> {
    let next = qty + trade_qty;
    if next.abs() <= 1e-9 {
        None
    } else if qty.abs() <= 1e-9 || qty.signum() != next.signum() {
        Some(price)
    } else if qty.signum() == trade_qty.signum() {
        entry.map(|e| (qty.abs() * e + trade_qty.abs() * price) / next.abs())
    } else {
        entry
    }
}

fn holding_spread(lane: &Lane) -> Option<Value> {
    let (arcus_qty, rh_qty) = lane.arcus_pos.zip(lane.rh_pos)?;
    if arcus_qty.abs() <= 1e-9 || rh_qty.abs() <= 1e-9 || arcus_qty.signum() == rh_qty.signum() {
        return None;
    }
    let (arcus, rh) = lane.arcus_entry.zip(lane.rh_entry)?;
    let raw = (arcus / rh - 1.0) * 1e4;
    let costs = &lane.open_arcus_costs;
    // Venue entry prices can be rounded to the market tick. Show the fee
    // adjustment only when the fill ledger agrees with the position and cost.
    let covered = (costs.qty - arcus_qty).abs() <= 1e-9
        && lane.spec.as_ref().is_some_and(|spec| (costs.notional / arcus_qty.abs() - arcus).abs() <= spec.tick + 1e-9);
    let fee = costs.fee.filter(|_| covered).map(|usd| usd / arcus_qty.abs() / rh * 1e4);
    let taker = costs.taker_qty.filter(|_| covered).map(|q| (q / arcus_qty.abs()).clamp(0.0, 1.0));
    Some(json!({"raw_bps": raw, "net_bps": fee.map(|f| raw + arcus_qty.signum() * f),
        "arcus_fee_bps": fee, "arcus_taker_share": taker}))
}

/// Units left in a pool from GET /v1/rateLimit: {"order": {"used", "cap"}, "cancel": {...}}.
fn pool_left(body: &Value, pool: &str) -> Option<f64> {
    Some(number(&body[pool]["cap"])? - number(&body[pool]["used"])?)
}

async fn rh_account(http: &reqwest::Client, account: i64) -> anyhow::Result<Value> {
    let body: Value = http
        .get(format!("{}/api/v1/account", rh::HOST))
        .query(&[("by", "index".to_owned()), ("value", account.to_string())])
        .timeout(Duration::from_secs(5))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(body["accounts"][0].clone())
}

async fn rh_positions(http: &reqwest::Client, account: i64) -> anyhow::Result<Vec<(u16, f64, Option<f64>)>> {
    let a = rh_account(http, account).await?;
    let positions = a["positions"].as_array().ok_or_else(|| anyhow::anyhow!("no rh position list for account {account}"))?;
    Ok(positions.iter()
        .filter_map(|p| {
            let (qty, entry) = rh_position(p)?;
            Some((p["market_id"].as_u64()? as u16, qty, entry))
        })
        .collect())
}

fn patch_params(current: &Params, changes: serde_json::Map<String, Value>) -> Result<Params, String> {
    let mut next = serde_json::to_value(current).map_err(|e| e.to_string())?;
    for (key, value) in changes {
        let slot = next.get_mut(&key).ok_or_else(|| format!("unknown parameter {key}"))?;
        *slot = value;
    }
    serde_json::from_value(next).map_err(|e| e.to_string())
}

fn validate(p: &Params) -> Result<(), String> {
    if !HALFLIVES.contains(&p.halflife_s) {
        return Err("unknown band memory".into());
    }
    if p.tiers.is_empty() || p.tiers.len() > 4 {
        return Err("use one to four tiers".into());
    }
    for t in &p.tiers {
        if !(50.0..100.0).contains(&t.pct) {
            return Err("tier percentiles must be in 50-99.x".into());
        }
        // rh quotes $10 at the least. rh's NVDA book held $8k-32k within 2 bps of
        // mid on 11-15, so the clip is bounded by margin and the cap, not depth.
        if !(10.0..=MAX_CLIP_USD).contains(&t.size_usd) || t.size_usd > p.max_position_usd {
            return Err("tier size must be $10-$2,000 and no more than max position".into());
        }
    }
    if !(1.0..=99.0).contains(&p.exit_pct) {
        return Err("exit percentile must be 1-99".into());
    }
    if !(10.0..=20_000.0).contains(&p.max_position_usd) {
        return Err("max position must be $10-$20,000".into());
    }
    if !(0.3..=50.0).contains(&p.requote_bps)
        || !(0.0..=50.0).contains(&p.retreat_bps)
        || !(0.0..=5.0).contains(&p.calm_pullback_bps)
        || !(200..=60_000).contains(&p.min_requote_ms)
        || p.toward_hold_ms > 10_000
    {
        return Err("requote bounds".into());
    }
    if !(1.0..=100.0).contains(&p.hedge_slippage_bps) {
        return Err("hedge slippage must be 1-100 bps".into());
    }
    if !(2.0..=120.0).contains(&p.max_unhedged_s) || !(500..=30_000).contains(&p.stale_ms) || p.arcus_max_rtt_ms > 5_000 {
        return Err("safety bounds".into());
    }
    if !(-5.0..=50.0).contains(&p.take_close_extra_bps) || !(-5.0..=50.0).contains(&p.take_open_extra_bps) {
        return Err("taker extra bps must be -5 to 50".into());
    }
    if !p.oracle_stall_move_bps.is_finite() || p.oracle_stall_move_bps < 0.0 {
        return Err("oracle stall move must be nonnegative bps, or 0 to disable".into());
    }
    if !(0.0..=50.0).contains(&p.take_bps) {
        return Err("taker-only bps must be 0 to 50".into());
    }
    if p.auto_maker && p.taker_only {
        return Err("choose either Auto Maker or Taker only".into());
    }
    if !(0.0..=50.0).contains(&p.auto_maker_post_bps) || !(0.0..=50.0).contains(&p.auto_maker_pull_bps)
        || p.auto_maker_pull_bps <= p.auto_maker_post_bps {
        return Err("Auto Maker distances must be 0 to 50 bps, with pull greater than post".into());
    }
    if !(0.3..=20.0).contains(&p.bn_trigger_bps) || !(0.0..=20.0).contains(&p.bn_extra_bps) {
        return Err("Binance trigger must be 0.3-20 bps and its extra 0-20".into());
    }
    if !(10..=3_600).contains(&p.bn_halflife_s) || !(1_000.0..=1_000_000.0).contains(&p.bn_min_budget) {
        return Err("Binance gap memory must be 10-3600 s and its budget floor 1,000+".into());
    }
    if p.bn_release_ms > 10_000 {
        return Err("Binance guard release must be 0-10,000 ms".into());
    }
    if !(0.0..=20.0).contains(&p.bn_speed_bps) || !(5..=BN_MIDS_KEEP_MS / 2).contains(&p.bn_speed_ms) {
        return Err("Binance speed trigger must be 0-20 bps (0 = off) over 5-500 ms".into());
    }
    if !(0.0..=20.0).contains(&p.depth_mult) {
        return Err("rh depth multiple must be 0-20 clips".into());
    }
    if p.open_pause_min > 120 {
        return Err("opening pause must be 0-120 minutes".into());
    }
    if !(-5.0..=5.0).contains(&p.ref_gap_min) {
        return Err("reference gap minimum must be -5 to 5 bp per hour".into());
    }
    if !(-5.0..=5.0).contains(&p.ref_gap_min_off_hours) {
        return Err("off-hours reference gap minimum must be -5 to 5 bp per hour".into());
    }
    if !(0.0..=5.0).contains(&p.ref_gap_hold_min) {
        return Err("reference gap hold minimum must be 0-5 bp per hour".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mm::store::Ledger;

    #[test]
    fn reads_account_frames_in_each_shape() {
        assert_eq!(items(&json!({"orderId": "a"}), "orders").len(), 1);
        assert_eq!(items(&json!({"orders": [{"orderId": "a"}, {"orderId": "b"}]}), "orders").len(), 2);
        assert_eq!(items(&json!({"positions": {"28": {"marketId": 28}, "9": {"marketId": 9}}}), "positions").len(), 2);
        assert_eq!(items(&json!([{"tradeId": "1"}]), "fills").len(), 1);
    }

    #[test]
    fn arcus_short_positions_are_negative_whatever_the_size_sign() {
        assert_eq!(signed_arcus_size(&json!({"side": "SHORT", "size": "0.075"})), -0.075);
        assert_eq!(signed_arcus_size(&json!({"side": "SHORT", "size": "-0.075"})), -0.075);
        assert_eq!(signed_arcus_size(&json!({"side": "LONG", "size": "0.075"})), 0.075);
    }

    #[tokio::test]
    async fn holding_spread_replays_opening_fees_and_excludes_fees_on_closed_size() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = Ledger::new(dir.path());
        let start = now_ms() - 10_000;
        for (id, (qty, price, fee, role)) in [
            (2.0, 98.0, 0.0, "MAKER"), (2.0, 100.0, 0.04, "TAKER"), (-1.0, 103.0, 0.03, "TAKER"),
        ].into_iter().enumerate() {
            ledger.append(start + id as u64, json!({"kind": "arcus_fill", "trade_id": id.to_string(),
                "signed_qty": qty, "price": price, "fee": fee, "role": role}));
        }
        let (mut e, _) = engine(dir.path());
        e.on_event(Event::ArcusPositionsRest(Ok(json!({"positions": [{
            "marketId": 28, "side": "LONG", "size": "3", "averageEntryPrice": "99.00", "sequenceNumber": 10
        }]}))));
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {"15": {
            "market_id": 15, "position": "3", "sign": -1, "avg_entry_price": "100.00"
        }}}) });
        let p = e.snapshot()["markets"][0]["position"].clone();
        assert_eq!(p["rh_entry"], json!(100.0));
        for (field, want) in [("raw_bps", -100.0), ("net_bps", -99.0), ("arcus_fee_bps", 1.0), ("arcus_taker_share", 0.5)] {
            let got = p["holding_spread"][field].as_f64().unwrap();
            assert!((got - want).abs() < 1e-8, "{field}: got {got}, expected {want}");
        }
    }

    #[tokio::test]
    async fn holding_spread_uses_latest_venue_entries_and_requires_opposite_legs() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _) = engine(dir.path());
        let arcus = |seq, px, qty| Event::ArcusAccount {
            channel: "positions".into(), snapshot: false, contents: json!({"positions": [{
                "marketId": 28, "side": "SHORT", "size": qty, "averageEntryPrice": px, "sequenceNumber": seq
            }]}),
        };
        e.on_event(arcus(10, "101", "2"));
        e.on_event(arcus(9, "999", "2"));
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": [{
            "market_id": 15, "position": "1", "sign": 1, "avg_entry_price": "99.00"
        }]}) });
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [{
            "market_id": 15, "trade_id": "1", "bid_account_id": 1000, "size": "1", "price": "101.00"
        }]}}) });
        let p = e.snapshot()["markets"][0]["position"].clone();
        assert_eq!(p["arcus_entry"], json!(101.0));
        assert_eq!(p["rh_entry"], json!(100.0));
        assert!((p["holding_spread"]["raw_bps"].as_f64().unwrap() - 100.0).abs() < 1e-8);
        assert!(p["holding_spread"]["net_bps"].is_null(), "no fee estimate from an incomplete ledger");
        e.on_event(arcus(11, "101", "0"));
        let p = e.snapshot()["markets"][0]["position"].clone();
        assert!(p["arcus_entry"].is_null());
        assert!(p["holding_spread"].is_null());
    }

    #[tokio::test]
    async fn holding_spread_adjusts_short_basis_on_a_live_position_flip() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _) = engine(dir.path());
        e.on_event(Event::ArcusAccount { channel: "userFills".into(), snapshot: false,
            contents: json!({"fills": [
                {"marketId": 28, "tradeId": "1", "side": "BUY", "size": "1", "price": "99", "fee": "0", "role": "MAKER"},
                {"marketId": 28, "tradeId": "2", "side": "SELL", "size": "3", "price": "102", "fee": "0.06", "role": "TAKER"}
            ]}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": [{"marketId": 28, "side": "SHORT", "size": "2", "averageEntryPrice": "102"}]}) });
        e.on_event(Event::RhPositionsRest { asked_ms: now_ms(), result: Ok(vec![(15, 2.0, Some(100.0))]) });
        let spread = e.snapshot()["markets"][0]["position"]["holding_spread"].clone();
        for (field, want) in [("raw_bps", 200.0), ("net_bps", 198.0), ("arcus_fee_bps", 2.0), ("arcus_taker_share", 1.0)] {
            let got = spread[field].as_f64().unwrap();
            assert!((got - want).abs() < 1e-8, "{field}: got {got}, expected {want}");
        }
    }

    #[test]
    fn reads_pool_headroom_from_the_rate_limit_reply() {
        let body = json!({"order": {"used": 500, "cap": 20_000, "nextAvailableMs": 0}, "cancel": {"used": 0, "cap": 40_000}});
        assert_eq!(pool_left(&body, "order"), Some(19_500.0));
        assert_eq!(pool_left(&body, "cancel"), Some(40_000.0));
    }

    fn engine(dir: &std::path::Path) -> (Engine, mpsc::Receiver<HedgeOrder>) {
        let (e, hedges, _) = engine_with_leverage(dir);
        (e, hedges)
    }

    fn engine_with_leverage(dir: &std::path::Path) -> (Engine, mpsc::Receiver<HedgeOrder>, mpsc::Receiver<RhLeverage>) {
        let (hedges, hedge_rx) = mpsc::channel(8);
        let (leverage, leverage_rx) = mpsc::channel(8);
        let (events, _) = mpsc::channel(8);
        let (replies, _) = mpsc::channel(8);
        let (state, _) = watch::channel(Arc::new(String::new()));
        let (live, _) = watch::channel(Arc::new(String::new()));
        let mut e = Engine::new(Setup {
            state_dir: dir.to_path_buf(),
            http: reqwest::Client::new(),
            arcus: None,
            arcus_address: None,
            rh_account: Some(1000),
            hedges,
            leverage,
            events,
            replies,
            state,
            state_reads: StateReads::default(),
            live,
        })
        .unwrap();
        e.last_poll = [u64::MAX / 2; 4];
        e.arcus_markets_poll_ms = u64::MAX / 2;
        e.funding_poll_ms = u64::MAX / 2;
        for l in &mut e.lanes {
            l.spec = Some(Spec { tick: 0.01, step: 1e-7, lot: 0.0001, rh_tick: 0.01, min_entry_usd: 10.0, min_order_usd: 5.0, lower_bound: None, upper_bound: None });
            l.rh_units = Some(rh::Units { size_decimals: 4, price_decimals: 2 });
            l.bounds_ms = u64::MAX / 2;
        }
        (e, hedge_rx, leverage_rx)
    }

    fn books(e: &mut Engine, now: u64) {
        let t = |bid, ask| Touch { bid, ask, bid_size: 10.0, ask_size: 10.0 };
        e.on_event(Event::ArcusBook { market: 0, touch: t(159.90, 160.00), at_ms: now });
        e.on_event(Event::RhBook {
            market: 0,
            touch: t(160.00, 160.10),
            depth: Depth { bids: vec![(160.00, 10.0)], asks: vec![(160.10, 10.0)] },
            at_ms: now,
        });
        e.on_event(Event::Alive { venue: 0, at_ms: now });
        e.on_event(Event::Alive { venue: 1, at_ms: now });
    }

    fn warm_test_bands(m: &mut Market, signed_basis: f64, ts_s: f64) {
        m.band.update(signed_basis, ts_s);
        m.exit_bands[side_index(Side::Bid)].update(-signed_basis, ts_s);
        m.exit_bands[side_index(Side::Ask)].update(signed_basis, ts_s);
    }

    #[tokio::test]
    async fn an_rh_position_held_through_the_hour_is_charged_at_the_settled_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let hour = now_ms() / funding::HOUR_MS * funding::HOUR_MS;
        books(&mut e, hour - 1_000);
        e.lanes[0].rh_pos = Some(0.25);
        // The first look after a start has seen no settlement.
        e.mark_funding(hour - 500);
        assert!(e.lanes[0].funding.payments(&e.markets[0].rates).is_empty());
        e.mark_funding(hour + 50);
        e.mark_funding(hour + 150);
        e.on_event(Event::FundingRates { market: 0, venue: funding::Venue::Rh, result: Ok(vec![(hour, -0.15)]) });
        // Long rh into a negative rate receives; the mid was 160.05.
        let received = 0.25 * 160.05 * 0.15 / 1e4;
        let (_, rh) = e.lanes[0].funding.totals(&e.markets[0].rates);
        assert!((rh - received).abs() < 1e-12, "{rh}");
        assert!((e.snapshot()["markets"][0]["pnl"]["funding_rh"].as_f64().unwrap() - received).abs() < 1e-12);
        let (tx, rx) = tokio::sync::oneshot::channel();
        e.on_command(Command::Funding { market: 0, reply: tx });
        let view: Value = serde_json::from_str(&rx.await.unwrap()).unwrap();
        assert_eq!(view["payments"].as_array().unwrap().len(), 1);
        assert_eq!(view["payments"][0]["computed"], true);
        // A restart reads the mark back from the ledger.
        let (mut again, _h) = engine(dir.path());
        again.on_event(Event::FundingRates { market: 0, venue: funding::Venue::Rh, result: Ok(vec![(hour, -0.15)]) });
        assert!((again.lanes[0].funding.totals(&again.markets[0].rates).1 - received).abs() < 1e-12);
    }

    #[tokio::test]
    async fn a_flat_book_marks_nothing_at_the_hour() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let hour = now_ms() / funding::HOUR_MS * funding::HOUR_MS;
        books(&mut e, hour - 1_000);
        e.lanes[0].rh_pos = Some(0.0);
        e.mark_funding(hour - 500);
        e.mark_funding(hour + 50);
        e.on_event(Event::FundingRates { market: 0, venue: funding::Venue::Rh, result: Ok(vec![(hour, -0.15)]) });
        assert!(e.lanes[0].funding.payments(&e.markets[0].rates).is_empty());
    }

    #[tokio::test]
    async fn the_live_frame_carries_both_ladders_and_our_resting_prices() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        let depth = Depth { bids: vec![(159.90, 3.0), (159.89, 1.0)], asks: vec![(160.00, 2.0)] };
        e.on_event(Event::ArcusDepth { market: 0, depth, at_ms: now });
        e.lanes[0].orders.push(Live {
            client_id: "b1".into(),
            order_id: Some("1".into()),
            side: Side::Bid,
            role: Role::Entry { pct: 90.0 },
            price: 159.85,
            qty: 0.07,
            state: LiveState::Open,
            ioc: false,
            sent_ms: now,
            cancel_ms: None,
            next_order_check_ms: 0,
            size: 0.0,
            reduce_only: false,
            modifying: None,
            toward_since: None,
            cancel_by_client: false,
            cancel_ack_us: None,
            opened_us: None,
            client_cancel_failed: false,
            status_misses: 0,
        });
        let frame = e.live_tick(now);
        let nvda = &frame["markets"][0];
        assert_eq!(nvda["symbol"], "NVDA");
        assert_eq!(nvda["arcus"]["bids"][1], json!([159.89, 1.0]));
        assert_eq!(nvda["rh"]["asks"][0], json!([160.10, 10.0]));
        assert_eq!(nvda["pt"], json!([now as f64 / 1000.0, 159.90, 160.00, 160.00, 160.10, 159.85, null]));
        assert_eq!(frame["markets"][0]["orders"][0]["price"], json!(159.85));
        // SPY has no books: its point is all gaps and its ladders are absent.
        assert_eq!(frame["markets"][1]["pt"][1], Value::Null);
        assert_eq!(frame["markets"][1]["arcus"], Value::Null);
        e.live_tick(now + 200);
        assert_eq!(e.live_seed()["markets"][0]["points"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn sampled_seconds_feed_the_spread_history() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms() / 1000 * 1000;
        for i in 0..4 {
            books(&mut e, now + i * 1000);
            e.sample(now + i * 1000);
        }
        let w = e.spread_window(0, 3_600, now / 1000 + 4);
        let basis = w["cols"][2].as_array().unwrap();
        assert!(!basis.is_empty());
        let expected = ((159.95 / 160.05 - 1.0) * 1e4 * 1000.0_f64).round() / 1000.0;
        assert_eq!(basis[0].as_f64(), Some(expected));
        assert!(e.spread_window(1, 3_600, now / 1000 + 4)["t"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn exits_use_the_configured_percentile_of_the_action_side() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms() / 1000 * 1000;
        let rh = (100.00, 100.10);
        for i in 0..700 {
            let at = now - (700 - i) * 1000;
            let arcus = if i % 2 == 0 { (99.988, 100.201) } else { (99.936, 100.120) };
            books_for(&mut e, 0, at, arcus, rh);
            e.sample(at);
        }
        e.db.flush();
        let check = |e: &mut Engine| {
            books_for(e, 0, now, (99.80, 100.40), rh);
            e.lanes[0].params.exit_pct = 70.0;
            e.lanes[0].taker_fee_bps = 2.25;
            for (position, side, label, maker_px, ioc_px) in [
                (-0.2, Side::Bid, "bid", 99.93, 99.91),
                (0.2, Side::Ask, "ask", 100.21, 100.23),
            ] {
                e.lanes[0].arcus_pos = Some(position);
                let lane = e.lane_json(0, now);
                for (field, price) in [("wanted", maker_px), ("take_at", ioc_px)] {
                    let exit = lane[field].as_array().unwrap().iter()
                        .find(|order| order["role"]["kind"] == "exit").unwrap();
                    assert_eq!(exit["side"], label);
                    let got = exit["price"].as_f64().unwrap();
                    assert!((got - price).abs() < 1e-9, "{label} {field}: {got} != {price}");
                }
                let rh = e.markets[0].rh.unwrap().0;
                assert_eq!(e.spread_plan(0, side, Role::Exit, maker_px, rh).0, 70.0);
            }
        };
        check(&mut e);
        drop(e);
        let (mut replayed, _hedges) = engine(dir.path());
        check(&mut replayed);
    }

    #[tokio::test]
    async fn a_fill_is_hedged_the_moment_it_arrives_without_waiting_for_the_timer() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        books(&mut e, now_ms());
        e.handle(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        assert!(hedges.try_recv().is_err(), "flat: nothing to hedge yet");
        e.handle(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}, "lastSequenceId": 5}) });
        let h = hedges.try_recv().expect("the hedge goes out on the fill event itself");
        assert!(h.is_ask && (h.qty - 0.075).abs() < 1e-9, "{h:?}");
    }

    #[tokio::test]
    async fn an_arcus_fill_is_hedged_once_and_cleared_by_its_rh_trade() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}, "lastSequenceId": 5}) });
        e.tick(now);
        let h = hedges.try_recv().expect("a hedge");
        assert!(h.is_ask && (h.qty - 0.075).abs() < 1e-9 && (h.price - 159.76).abs() < 1e-9, "{h:?}");
        // In flight: the next tick must not send a second hedge.
        e.tick(now + 100);
        assert!(hedges.try_recv().is_err());
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Ok(rh::Sent { tx_hash: "0xabc".into() }) });
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": 77, "market_id": 15, "size": "0.0750", "price": "159.99", "tx_hash": "0xabc",
             "ask_account_id": 1000, "bid_account_id": 5}]}}) });
        assert!(e.lanes[0].flights.is_empty());
        assert!((e.lanes[0].rh_pos.unwrap() + 0.075).abs() < 1e-9);
        e.tick(now + 200);
        assert!(hedges.try_recv().is_err(), "flat after the hedge");
        // The same trade replayed (reconnect snapshot) is not counted twice.
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": 77, "market_id": 15, "size": "0.0750", "price": "159.99", "tx_hash": "0xabc",
             "ask_account_id": 1000, "bid_account_id": 5}]}}) });
        assert!((e.lanes[0].rh_pos.unwrap() + 0.075).abs() < 1e-9);
    }

    #[tokio::test]
    async fn an_rh_trade_records_whether_we_made_or_took_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        // Our resting bid was hit (the bid made it), then our IOC sell hit someone's bid.
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": 81, "market_id": 15, "size": "0.0750", "price": "160.70", "tx_hash": "0x1",
             "ask_account_id": 5, "bid_account_id": 1000, "is_maker_ask": false},
            {"trade_id": 82, "market_id": 15, "size": "0.0750", "price": "160.69", "tx_hash": "0x2",
             "ask_account_id": 1000, "bid_account_id": 6, "is_maker_ask": false},
            {"trade_id": 83, "market_id": 15, "size": "0.0100", "price": "160.69", "tx_hash": "0x3",
             "ask_account_id": 1000, "bid_account_id": 6}]}}) });
        let rows = e.snapshot()["markets"][0]["rh_trades"].clone();
        assert_eq!(rows.as_array().unwrap().len(), 3);
        assert_eq!((rows[0]["trade_id"].clone(), rows[0]["maker"].clone()), (json!("83"), Value::Null));
        assert_eq!((rows[1]["trade_id"].clone(), rows[1]["maker"].clone()), (json!("82"), json!(false)));
        assert_eq!((rows[2]["trade_id"].clone(), rows[2]["maker"].clone()), (json!("81"), json!(true)));
        assert!((rows[2]["signed_qty"].as_f64().unwrap() - 0.075).abs() < 1e-12);
        let booked: Vec<Value> = e.db.rows("rh_trade");
        assert_eq!(booked[0]["maker"], true);
    }

    #[tokio::test]
    async fn a_hedge_with_no_trade_forces_a_position_reread_before_retrying() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "SHORT", "size": "0.075"}}}) });
        e.tick(now);
        let h = hedges.try_recv().expect("a hedge");
        assert!(!h.is_ask);
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Ok(rh::Sent { tx_hash: "0xdef".into() }) });
        let later = now_ms() + HEDGE_SETTLE_MS + 10;
        books(&mut e, later);
        e.tick(later);
        assert!(e.lanes[0].flights.is_empty() && e.lanes[0].rh_pos.is_none(), "unknown until re-read");
        e.tick(later + 100);
        assert!(hedges.try_recv().is_err(), "no blind retry");
        // The REST read says the IOC did fill after all: nothing left to hedge.
        e.on_event(Event::RhPositionsRest { asked_ms: later, result: Ok(vec![(15, 0.075, None)]) });
        books(&mut e, later + 200);
        e.tick(later + 200);
        assert!(hedges.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_failed_hedge_waits_before_retrying() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}}) });
        e.tick(now);
        let h = hedges.try_recv().expect("a hedge");
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err("code 21706".into()) });
        e.tick(now + 100);
        assert!(hedges.try_recv().is_err(), "no retry on the next tick");
        let later = now + 2_100;
        books(&mut e, later);
        e.tick(later);
        assert!(hedges.try_recv().is_ok(), "retries after the backoff");
    }

    #[tokio::test]
    async fn three_failed_hedges_disarm() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].armed = true;
        let now = now_ms();
        books(&mut e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}}) });
        for k in 0..3 {
            let at = now + k * 31_000;
            books(&mut e, at);
            e.tick(at);
            let h = hedges.try_recv().expect("a hedge");
            e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err("code 21706".into()) });
        }
        assert!(!e.lanes[0].armed);
        assert!(e.lanes[0].halt.as_deref().unwrap().contains("hedge"));
    }

    /// Every request dies at a closed local port: nothing leaves the test.
    fn dead_port_http() -> reqwest::Client {
        reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap()
    }

    fn dead_port_arcus(e: &mut Engine) {
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(dead_port_http(), &[7; 32],
            "0x0000000000000000000000000000000000000001", 0).unwrap()));
    }

    fn entries_placed(e: &Engine, from: usize) -> Vec<Value> {
        placed(e).into_iter().skip(from).filter(|o| o["role"]["kind"] == "entry").collect()
    }

    const PRICE_GUARD: &str = r#"rh rejected the tx: {"code":21733,"message":"order price flagged as an accidental price"}"#;

    /// 11-23 13:55:51-13:56:00 NVDA: the first sell's rh hedge was refused twice
    /// and then dropped twice, and meanwhile the lane put up three more sells:
    /// 2.04 NVDA naked for 11 s through a 3% move.
    #[tokio::test]
    async fn no_new_entry_goes_up_until_the_last_fill_is_hedged() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.max_position_usd = 100.0;
        e.lanes[0].params.tiers = vec![
            ladder::Tier { pct: 90.0, size_usd: 12.0, buy: true, sell: true },
            ladder::Tier { pct: 95.0, size_usd: 12.0, buy: true, sell: true },
        ];
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        // Our ask is lifted; the hedge goes out and rh refuses it.
        let (price, qty) = (resting(&e, &ask).price, resting(&e, &ask).qty);
        e.on_event(order_update(&ask, "FILLED", price, 0.0));
        e.set_arcus_pos(0, -qty, None, now, true);
        e.decide(now);
        let h = hedges.try_recv().expect("the hedge goes out");
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err(PRICE_GUARD.into()) });
        let before = placed(&e).len();
        // The next tier's sell would go up once the side has rested min_requote_ms;
        // the retried hedge is acknowledged and still settling.
        for k in 1..=2 {
            let t = now + k * e.lanes[0].params.min_requote_ms + 10;
            books(&mut e, t);
            e.decide(t);
            if let Ok(h) = hedges.try_recv() {
                e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Ok(rh::Sent { tx_hash: format!("0xh{k}") }) });
            }
            assert!(entries_placed(&e, before).is_empty(), "no entry while unhedged: {:?}", entries_placed(&e, before));
        }
        // The hedge trades: the lane is level and quotes entries again.
        let tx = e.lanes[0].flights.first().and_then(|f| f.tx_hash.clone()).expect("a hedge in flight");
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": 91, "market_id": 15, "size": format!("{qty:.4}"), "price": "160.10", "tx_hash": tx,
             "ask_account_id": 5, "bid_account_id": 1000}]}}) });
        let t = now + 6 * e.lanes[0].params.min_requote_ms;
        books(&mut e, t);
        e.decide(t);
        assert!(!entries_placed(&e, before).is_empty(), "entries come back once hedged");
    }

    /// Long 0.075 on Arcus, flat on rh: the hedge is a 0.075 sell.
    fn nvda_to_hedge(e: &mut Engine, now: u64) {
        books(e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}}) });
    }

    fn rh_ref(e: &mut Engine, mark: f64) {
        e.on_event(Event::RhRef { market: 0, index: Some(mark), mark: Some(mark), premium: None, at_ms: now_ms() });
    }

    /// 11-23 13:55:46-52: rh's index sat at 137.23 while its book traded 144,
    /// so its price guard refused the hedge at the touch. Waiting cannot fix
    /// our price; rh's reference catching up does.
    #[tokio::test]
    async fn a_hedge_rhs_price_guard_refused_goes_again_once_rhs_mark_moves() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        rh_ref(&mut e, 137.23);
        e.tick(now);
        let h = hedges.try_recv().expect("a hedge");
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err(PRICE_GUARD.into()) });
        rh_ref(&mut e, 137.23);
        e.tick(now_ms());
        assert!(hedges.try_recv().is_err(), "the same mark: rh would refuse it again");
        rh_ref(&mut e, 144.31);
        let moved = now_ms();
        e.tick(moved);
        assert!(hedges.try_recv().is_err(), "rh's mark moves about every second: not a send per tick of it");
        e.tick(moved + PRICE_GUARD_MIN_MS);
        assert!(hedges.try_recv().is_ok(), "rh's mark moved: within a quarter second, not after a backoff");
    }

    #[tokio::test]
    async fn rhs_price_guard_gets_ten_quick_tries_then_counts_as_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].armed = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        let mut t = now;
        e.tick(t);
        for k in 0..PRICE_GUARD_TRIES + 3 {
            let h = hedges.try_recv().unwrap_or_else(|_| panic!("hedge {k}"));
            e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err(PRICE_GUARD.into()) });
            if k + 1 < PRICE_GUARD_TRIES + 3 {
                // Past any backoff, but well inside the 10 s unhedged limit.
                t = now_ms() + 31_000;
                e.lanes[0].unhedged_since = None;
                books(&mut e, t);
                e.tick(t);
            }
        }
        assert!(!e.lanes[0].armed, "three ordinary strikes after the quick tries");
        assert!(e.lanes[0].halt.as_deref().unwrap().contains("three rh hedge errors"), "{:?}", e.lanes[0].halt);
    }

    #[tokio::test]
    async fn rhs_price_guard_is_retried_every_second_and_is_no_error_strike() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].armed = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        for k in 0..4 {
            let h = hedges.try_recv().unwrap_or_else(|_| panic!("hedge {k}"));
            e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err(PRICE_GUARD.into()) });
            let sent = now_ms();
            e.tick(sent + 900);
            assert!(hedges.try_recv().is_err(), "not before a second");
            books(&mut e, sent + PRICE_GUARD_RETRY_MS);
            e.tick(sent + PRICE_GUARD_RETRY_MS);
        }
        assert!(hedges.try_recv().is_ok(), "a fifth try, a second after the fourth: no growing backoff");
        assert!(e.lanes[0].armed && e.lanes[0].halt.is_none(), "{:?}", e.lanes[0].halt);
    }

    #[tokio::test]
    async fn an_unhedged_lane_pulls_the_entries_it_has_resting() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        // An rh leftover the hedge has to work off.
        e.lanes[0].rh_pos = Some(0.075);
        e.decide(now);
        assert!(hedges.try_recv().is_ok(), "the leftover is hedged");
        assert_eq!(resting(&e, &bid).state, LiveState::Cancelling);
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn no_entry_is_taken_while_a_failed_hedge_waits_to_retry() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 4.9);
        // 0.1 of the Arcus long is not yet covered on rh.
        e.lanes[0].rh_pos = Some(-4.8);
        e.decide(now);
        let h = hedges.try_recv().expect("the hedge goes out");
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Err("code 21706".into()) });
        e.decide(now + 100);
        assert!(entries_placed(&e, 0).is_empty(), "{:?}", placed(&e));
    }

    fn books_for(e: &mut Engine, market: usize, now: u64, arcus: (f64, f64), rh: (f64, f64)) {
        let t = |(bid, ask): (f64, f64)| Touch { bid, ask, bid_size: 10.0, ask_size: 10.0 };
        e.on_event(Event::ArcusBook { market, touch: t(arcus), at_ms: now });
        e.on_event(Event::RhBook { market, touch: t(rh), depth: Depth { bids: vec![(rh.0, 10.0)], asks: vec![(rh.1, 10.0)] }, at_ms: now });
        e.on_event(Event::Alive { venue: 0, at_ms: now });
        e.on_event(Event::Alive { venue: 1, at_ms: now });
    }

    /// NVDA held long on Arcus and short on rh by the same amount.
    fn hedged_nvda(e: &mut Engine, qty: f64) {
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {
            "15": {"market_id": 15, "position": qty.to_string(), "sign": -1}}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true, contents: json!({"positions": {
            "28": {"marketId": 28, "side": "LONG", "size": qty.to_string()}}, "lastSequenceId": 5}) });
    }

    #[tokio::test]
    async fn the_page_shows_what_is_held_in_every_market() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.on_event(Event::ArcusPositionsRest(Ok(json!({"positions": {
            "28": {"marketId": 28, "side": "LONG", "size": "0.188"},
            "23": {"marketId": 23, "side": "SHORT", "size": "0.02"}}}))));
        e.on_event(Event::RhPositionsRest { asked_ms: 0, result: Ok(vec![(15, -0.188, None), (26, 0.02, None)]) });
        let m = e.snapshot()["markets"].clone();
        assert_eq!(m[0]["held"], json!({"arcus": 0.188, "rh": -0.188}));
        assert_eq!(m[1]["held"], json!({"arcus": -0.02, "rh": 0.02}));
        assert_eq!(m[2]["held"], json!({"arcus": 0.0, "rh": 0.0}));
    }

    #[tokio::test]
    async fn the_page_shows_what_each_tier_holds_and_which_one_enters_next() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        let tier = |pct| ladder::Tier { pct, size_usd: 12.0, buy: true, sell: true };
        e.lanes[0].params.tiers = vec![tier(70.0), tier(80.0), tier(95.0)];
        e.lanes[0].params.max_position_usd = 200.0;
        // Short 0.9 NVDA at rh mid 160.05: $144.05, past P70's and P80's $66.67 each.
        positions(&mut e, &[(28, 15, -0.9)]);
        let m = e.snapshot()["markets"].clone();
        let row = |t: &Value| (t["pct"].as_f64().unwrap(), (t["held_usd"].as_f64().unwrap() * 100.0).round() / 100.0,
            t["next"].as_bool().unwrap());
        let ask: Vec<_> = m[0]["tiers"]["ask"].as_array().expect("ask tiers").iter().map(row).collect();
        assert_eq!(ask, [(70.0, 66.67, false), (80.0, 66.67, false), (95.0, 10.71, true)], "{}", m[0]["tiers"]);
        assert!(m[0]["tiers"]["bid"].as_array().unwrap().iter().all(|t| t["next"] == json!(false)), "the buy side closes");
        // SPY is flat on its own single P90 tier.
        assert_eq!(m[SPY]["tiers"]["bid"].as_array().unwrap().iter().map(row).collect::<Vec<_>>(), [(90.0, 0.0, true)]);
    }

    const SPY: usize = 1;

    /// Arcus and rh positions frames for (market id on Arcus, rh id, signed qty) rows.
    fn positions(e: &mut Engine, rows: &[(u16, u16, f64)]) {
        let rh: serde_json::Map<String, Value> = rows.iter().map(|&(_, r, q)| (r.to_string(), json!({"market_id": r,
            "position": (-q).abs().to_string(), "sign": if q > 0.0 { -1 } else { 1 }}))).collect();
        let arcus: serde_json::Map<String, Value> = rows.iter().map(|&(a, _, q)| (a.to_string(), json!({"marketId": a,
            "side": if q < 0.0 { "SHORT" } else { "LONG" }, "size": q.abs().to_string()}))).collect();
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": rh, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": arcus, "lastSequenceId": 5}) });
    }

    /// Both NVDA and SPY on a warm band each, with books.
    fn warm_two(e: &mut Engine, now: u64) {
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
            e.markets[SPY].band.update(-9.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(e, now);
        books_for(e, SPY, now, (746.70, 746.74), (747.40, 747.44));
    }

    #[tokio::test]
    async fn two_markets_trade_at_once_each_hedged_on_its_own_rh_market() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        positions(&mut e, &[]);
        assert!(hedges.try_recv().is_err(), "flat everywhere");
        // An NVDA fill and a SPY fill land together.
        e.handle(Event::ArcusAccount { channel: "positions".into(), snapshot: false, contents: json!({"positions": {
            "28": {"marketId": 28, "side": "LONG", "size": "0.075", "sequenceNumber": 6},
            "23": {"marketId": 23, "side": "SHORT", "size": "0.016", "sequenceNumber": 7}}}) });
        let mut sent = vec![hedges.try_recv().expect("one hedge"), hedges.try_recv().expect("and the other")];
        sent.sort_by_key(|h| h.market_index);
        assert_eq!((sent[0].market_index, sent[0].is_ask), (15, true), "{sent:?}");
        assert_eq!((sent[1].market_index, sent[1].is_ask), (26, false), "{sent:?}");
        assert!((sent[1].qty - 0.016).abs() < 1e-9);
        assert!(e.lanes[0].hedging() && e.lanes[SPY].hedging(), "both in flight at once");
        // Each hedge's trade clears its own market only.
        e.on_event(Event::HedgeSent { client_order_index: 0, id: sent[1].id, result: Ok(rh::Sent { tx_hash: "0xspy".into() }) });
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"26": [
            {"trade_id": 90, "market_id": 26, "size": "0.0160", "price": "747.41", "tx_hash": "0xspy",
             "ask_account_id": 5, "bid_account_id": 1000}]}}) });
        assert!(e.lanes[SPY].flights.is_empty() && e.lanes[0].hedging());
        assert!((e.lanes[SPY].rh_pos.unwrap() - 0.016).abs() < 1e-9 && e.lanes[0].rh_pos == Some(0.0));
    }

    #[tokio::test]
    async fn a_failed_hedge_backs_off_only_its_own_market() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        positions(&mut e, &[]);
        e.handle(Event::ArcusAccount { channel: "positions".into(), snapshot: false, contents: json!({"positions": {
            "28": {"marketId": 28, "side": "LONG", "size": "0.075", "sequenceNumber": 6},
            "23": {"marketId": 23, "side": "SHORT", "size": "0.016", "sequenceNumber": 7}}}) });
        let (a, b) = (hedges.try_recv().unwrap(), hedges.try_recv().unwrap());
        let spy = if a.market_index == 26 { a.id } else { b.id };
        e.handle(Event::HedgeSent { client_order_index: 0, id: spy, result: Err("code 21706".into()) });
        assert!(e.lanes[SPY].flights.is_empty() && e.lanes[SPY].hedge_retry_at > now);
        assert!(e.lanes[0].hedging() && e.lanes[0].hedge_retry_at == 0, "NVDA's hedge is untouched");
    }

    #[tokio::test]
    async fn each_running_market_enters_exit_only_at_its_own_cap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        // SPY holds about $60 against a $40 cap. NVDA is within its $200 cap.
        e.lanes[0].params.max_position_usd = 200.0;
        e.lanes[SPY].params.max_position_usd = 40.0;
        positions(&mut e, &[(28, 15, 0.33), (23, 26, 0.08)]);
        e.lanes[0].armed = true;
        e.lanes[SPY].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        assert!(e.lanes[SPY].armed && e.lanes[SPY].exit_only, "SPY should keep trading exits: {:?}", e.lanes[SPY].halt);
        assert!(e.lanes[0].armed && !e.lanes[0].exit_only, "NVDA should keep trading normally");
        let s = e.snapshot();
        assert_eq!(s["armed_markets"], json!(["NVDA", "SPY"]));
        assert_eq!(s["markets"][SPY]["exit_only"], true);
        assert_eq!(s["markets"][SPY]["params"]["max_position_usd"], json!(40.0));

        positions(&mut e, &[(28, 15, 0.33), (23, 26, 0.04)]);
        e.decide(now);
        assert!(e.lanes[SPY].armed && !e.lanes[SPY].exit_only, "SPY resumes ordinary trading below the cap");
    }

    #[tokio::test]
    async fn stopping_one_market_leaves_the_other_quoting() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        positions(&mut e, &[]);
        e.lanes[0].armed = true;
        e.lanes[SPY].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let markets: HashSet<String> = placed(&e).iter().map(|o| o["symbol"].as_str().unwrap().to_owned()).collect();
        assert_eq!(markets, HashSet::from(["NVDA".to_owned(), "SPY".to_owned()]), "{:?}", placed(&e));
        e.on_command(Command::Disarm(SPY));
        // Both books' quotes gone: only the market still armed quotes again.
        let before = placed(&e).len();
        for lane in [0, SPY] {
            e.lanes[lane].orders.clear();
            e.lanes[lane].last_place_ms = [0; 2];
        }
        e.decide(now + 2_000);
        let after: Vec<Value> = placed(&e).into_iter().skip(before).collect();
        assert!(!after.is_empty() && after.iter().all(|o| o["symbol"] == "NVDA"), "{after:?}");
        assert!(e.lanes[0].armed && !e.lanes[SPY].armed);
        e.on_command(Command::DisarmAll);
        assert!(e.lanes.iter().all(|l| !l.armed));
    }

    fn maintenance(e: &mut Engine, paused: bool) -> Result<Vec<String>, String> {
        let (reply, mut result) = tokio::sync::oneshot::channel();
        e.on_command(Command::Maintenance { paused, reply });
        result.try_recv().unwrap()
    }

    fn maintenance_ready(e: &mut Engine, now: u64) {
        let http = reqwest::Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(
            http, &[7; 32], "0x0000000000000000000000000000000000000001", 0,
        ).unwrap()));
        e.arcus_key_ok = Some(true);
        e.rh_key = Some((true, String::new()));
        e.on_event(Event::Connected { venue: "rh".into(), up: true });
        warm_two(e, now);
        positions(e, &[(28, 15, 0.25)]);
        for l in &mut e.lanes {
            l.rh_imf_min = Some(500);
            l.rh_imf_read = Some(Some(500));
        }
    }

    fn confirm_maintenance_orders(e: &mut Engine, asked_ms: u64) {
        for market in 0..MARKETS.len() {
            e.on_event(Event::ArcusOpenOrders { market, asked_ms, result: Ok(json!({"orders": []})) });
        }
    }

    #[tokio::test]
    async fn maintenance_restores_only_markets_armed_before_stop_even_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        maintenance_ready(&mut e, now);
        e.on_command(Command::Arm(0));
        e.on_command(Command::Arm(SPY));
        assert_eq!(e.snapshot()["armed_markets"], json!(["NVDA", "SPY"]));

        assert_eq!(maintenance(&mut e, true), Ok(vec![]));
        assert_eq!(e.snapshot()["armed_markets"], json!([]));
        assert_eq!(e.lanes[0].arcus_pos, Some(0.25));
        e.on_command(Command::Arm(0));
        e.on_command(Command::Flatten(SPY));
        assert_eq!(e.snapshot()["armed_markets"], json!([]));
        assert_eq!(maintenance(&mut e, true), Ok(vec![]));
        drop(e);

        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        maintenance_ready(&mut e, now);
        assert_eq!(e.snapshot()["maintenance"]["markets"], json!(["NVDA", "SPY"]));
        assert_eq!(e.snapshot()["armed_markets"], json!([]));
        confirm_maintenance_orders(&mut e, now_ms());
        e.on_event(Event::RhPositionsRest { asked_ms: now_ms(), result: Ok(vec![(15, -0.25, None)]) });
        assert_eq!(maintenance(&mut e, false), Ok(vec![]));
        assert_eq!(e.snapshot()["armed_markets"], json!(["NVDA", "SPY"]));
        assert!(e.snapshot()["maintenance"].is_null());
    }

    #[tokio::test]
    async fn maintenance_waits_for_order_confirmation_and_lighter_before_rearming() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        maintenance_ready(&mut e, now_ms());
        e.on_command(Command::Arm(0));
        e.on_command(Command::Arm(SPY));
        maintenance(&mut e, true).unwrap();

        confirm_maintenance_orders(&mut e, now_ms().saturating_sub(60_000));
        assert_eq!(e.snapshot()["maintenance"]["stopping"], true);
        assert!(maintenance(&mut e, false).is_err());
        confirm_maintenance_orders(&mut e, now_ms());
        assert_eq!(e.snapshot()["maintenance"]["stopping"], false);
        assert!(maintenance(&mut e, false).is_err());
        assert_eq!(e.snapshot()["armed_markets"], json!([]));

        e.on_event(Event::RhPositionsRest { asked_ms: now_ms(), result: Ok(vec![(15, -0.25, None)]) });
        e.halt(SPY, "test fault");
        assert_eq!(maintenance(&mut e, false), Ok(vec!["SPY: test fault".into()]));
        assert_eq!(e.snapshot()["armed_markets"], json!(["NVDA"]));
        assert_eq!(e.lanes[SPY].halt.as_deref(), Some("test fault"));
    }

    #[tokio::test]
    async fn maintenance_cancels_an_order_reported_after_the_books_were_clear() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        maintenance_ready(&mut e, now_ms());
        e.on_command(Command::Arm(0));
        maintenance(&mut e, true).unwrap();
        confirm_maintenance_orders(&mut e, now_ms());
        assert_eq!(e.snapshot()["maintenance"]["stopping"], false);

        e.handle(Event::ArcusAccount { channel: "orders".into(), snapshot: false,
            contents: json!({"orders": [{
                "marketId": 28, "clientId": "q-late", "orderId": "late", "state": "OPEN",
                "side": "BUY", "price": "160.00", "originalSize": "0.25", "remainingSize": "0.25"
            }]}) });
        assert_eq!(e.snapshot()["maintenance"]["stopping"], true);
        assert_eq!(e.lanes[0].orders[0].state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn maintenance_ignores_an_older_lighter_read_that_would_hide_a_position_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        maintenance_ready(&mut e, now_ms());
        e.on_command(Command::Arm(0));
        maintenance(&mut e, true).unwrap();
        let now = now_ms();
        confirm_maintenance_orders(&mut e, now);
        e.on_event(Event::RhPositionsRest { asked_ms: now + 1, result: Ok(vec![(15, -0.5, None)]) });
        e.on_event(Event::RhPositionsRest { asked_ms: now, result: Ok(vec![(15, -0.25, None)]) });

        let blocked = maintenance(&mut e, false).unwrap();
        assert_eq!(blocked, ["NVDA: position or hedge still needs reconciliation"]);
        assert_eq!(e.snapshot()["armed_markets"], json!([]));
    }

    #[tokio::test]
    async fn leverage_and_the_start_check_are_judged_per_market() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.arcus_key_ok = Some(true);
        e.rh_key = Some((true, "slot 4 holds this key".into()));
        e.on_event(Event::RhDetails(Ok(json!({"order_book_details": [{"market_id": 26, "size_decimals": 4,
            "price_decimals": 2, "default_initial_margin_fraction": 5000, "min_initial_margin_fraction": 200}]}))));
        e.on_event(Event::RhAccountRest(Ok(json!({"total_asset_value": "50", "positions": [
            {"market_id": 26, "initial_margin_fraction": "2.00", "position": "0"}]}))));
        // No Arcus credential in tests, so arming is refused; the reason is SPY's own.
        let why = e.can_arm(SPY).unwrap_err();
        assert!(why.contains("Arcus credential"), "{why}");
        assert!(e.leverage_block(SPY).is_none(), "SPY at 50x");
        assert!(e.leverage_block(0).is_some(), "NVDA's leverage is not read yet");
    }

    #[tokio::test]
    async fn one_rh_details_answer_sets_every_market_it_lists() {
        // rh lists every market in one answer: one read at start, not one per market.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let crcl = MARKETS.iter().position(|m| m.symbol == "CRCL").unwrap();
        e.lanes[crcl].rh_units = None;
        e.on_event(Event::RhDetails(Ok(json!({"order_book_details": [
            {"market_id": 15, "size_decimals": 4, "price_decimals": 2, "default_initial_margin_fraction": 5000, "min_initial_margin_fraction": 500},
            {"market_id": 99, "size_decimals": 1, "price_decimals": 1},
            {"market_id": 24, "size_decimals": 3, "price_decimals": 3, "default_initial_margin_fraction": 5000, "min_initial_margin_fraction": 200}]}))));
        assert_eq!(e.lanes[crcl].rh_units.map(|u| (u.size_decimals, u.price_decimals)), Some((3, 3)));
        assert_eq!((e.lanes[crcl].rh_imf_min, e.lanes[0].rh_imf_min), (Some(200), Some(500)));
    }

    #[tokio::test]
    async fn every_market_is_put_on_its_highest_rh_leverage() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges, mut leverage) = engine_with_leverage(dir.path());
        for (id, min) in [(15, 500), (26, 200)] {
            e.on_event(Event::RhDetails(Ok(json!({"order_book_details": [{"market_id": id, "size_decimals": 4,
                "price_decimals": 2, "default_initial_margin_fraction": 5000, "min_initial_margin_fraction": min}]}))));
        }
        // NVDA already at 20x; SPY never set, so rh's 2x.
        e.on_event(Event::RhAccountRest(Ok(json!({"total_asset_value": "50", "positions": [
            {"market_id": 15, "initial_margin_fraction": "5.00", "position": "0"}]}))));
        e.tick(now_ms());
        let ask = leverage.try_recv().expect("SPY to 50x");
        assert_eq!((ask.market_index, ask.initial_margin_fraction), (26, 200));
        assert!(leverage.try_recv().is_err(), "NVDA is already at its most");
        assert_eq!(e.snapshot()["markets"][SPY]["rh_leverage"], json!({"now": 2.0, "max": 50.0}));
    }

    /// Equivalence check on real data, run by hand: the replayed state of
    /// `$MM_REPLAY_DIR` (a copy of the box's state directory) to `replay.json`.
    #[tokio::test]
    #[ignore]
    async fn replay_dump() {
        let dir = std::path::PathBuf::from(std::env::var("MM_REPLAY_DIR").expect("MM_REPLAY_DIR"));
        let (e, _hedges) = engine(&dir);
        let snap = e.snapshot();
        let now_s = now_ms() / 1000;
        let markets: Vec<Value> = MARKETS.iter().enumerate().map(|(i, m)| {
            let l = &e.lanes[i];
            let spreads = serde_json::to_string(&e.markets[i].spreads.window(30 * 86_400, now_s)).unwrap();
            json!({"symbol": m.symbol, "cash_arcus": l.cash_arcus, "cash_rh": l.cash_rh, "fees_arcus": l.fees_arcus,
                "rh_marks": l.funding.rh_marks(), "band": snap["markets"][i]["band"],
                "spreads_len": spreads.len(), "spreads_sum": spreads.bytes().map(u64::from).sum::<u64>()})
        }).collect();
        let mut fills: Vec<&String> = e.fill_ids.iter().collect();
        fills.sort();
        let mut trades: Vec<&String> = e.rh_trade_ids.iter().collect();
        trades.sort();
        let out = json!({"markets": markets, "fill_ids": fills, "rh_trade_ids": trades});
        std::fs::write(dir.join("replay.json"), serde_json::to_vec_pretty(&out).unwrap()).unwrap();
    }

    #[tokio::test]
    async fn cash_and_fees_are_kept_per_market() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = Ledger::new(dir.path());
        let t = now_ms();
        // Rows from before markets carried a symbol were NVDA's.
        ledger.append(t, json!({"kind": "arcus_fill", "trade_id": "1", "signed_qty": 0.1, "price": 160.0, "fee": 0.01}));
        ledger.append(t, json!({"kind": "rh_trade", "trade_id": "2", "signed_qty": -0.1, "price": 160.5}));
        ledger.append(t, json!({"kind": "arcus_fill", "symbol": "SPY", "trade_id": "3", "signed_qty": 0.02, "price": 747.0, "fee": 0.0}));
        let (mut e, _hedges) = engine(dir.path());
        assert!((e.lanes[0].cash_arcus + 16.01).abs() < 1e-9 && (e.lanes[0].cash_rh - 16.05).abs() < 1e-9);
        assert!((e.lanes[SPY].cash_arcus + 14.94).abs() < 1e-9 && e.lanes[SPY].cash_rh == 0.0 && e.lanes[SPY].fees_arcus == 0.0);
        // New fills are booked under their own market.
        e.on_event(Event::ArcusAccount { channel: "userFills".into(), snapshot: false, contents: json!({"fills": [
            {"tradeId": "4", "marketId": 23, "size": "0.016", "price": "746.7", "side": "BUY", "role": "MAKER", "fee": "0"},
            {"tradeId": "5", "marketId": 28, "size": "0.1", "price": "160", "side": "BUY", "role": "MAKER", "fee": "0"},
            {"tradeId": "3", "marketId": 23, "size": "0.02", "price": "747", "side": "BUY", "role": "MAKER", "fee": "0"}]}) });
        let fills: Vec<Value> = e.db.rows("arcus_fill");
        assert_eq!(fills.iter().skip(2).map(|r| r["symbol"].as_str().unwrap()).collect::<Vec<_>>(), ["SPY", "NVDA"], "trade 3 not twice");
        assert_eq!((e.lanes[0].fills.len(), e.lanes[SPY].fills.len()), (1, 1));
        let s = e.snapshot();
        assert!((s["markets"][1]["pnl"]["cash_arcus"].as_f64().unwrap() + 14.94 + 0.016 * 746.7).abs() < 1e-9);
    }

    #[tokio::test]
    async fn params_apply_to_one_market_and_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut e, _hedges) = engine(dir.path());
            let p = Params { max_position_usd: 300.0, taker_only: true, ..Params::default() };
            e.on_command(Command::Params(SPY, p));
            assert_eq!(e.lanes[SPY].params.max_position_usd, 300.0);
            assert_eq!(e.lanes[0].params, Params::default(), "NVDA's untouched");
            e.on_command(Command::Params(0, Params { max_position_usd: 5.0, ..Params::default() }));
            assert_eq!(e.lanes[0].params, Params::default(), "an invalid set is refused");
        }
        let (e, _hedges) = engine(dir.path());
        assert!(e.lanes[SPY].params.taker_only && e.lanes[SPY].params.max_position_usd == 300.0);
        assert_eq!(e.lanes[0].params, Params::default());
        let rows: Vec<Value> = e.db.rows("params");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["symbol"], "SPY");
    }

    #[tokio::test]
    async fn each_market_reads_its_own_rh_sizes_and_arcus_payments() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[SPY].rh_units = None;
        e.on_event(Event::RhDetails(Ok(json!({"order_book_details": [{"market_id": 26, "size_decimals": 2, "price_decimals": 2}]}))));
        assert_eq!(e.lanes[SPY].rh_units.map(|u| u.size_decimals), Some(2));
        assert_eq!(e.lanes[0].rh_units.map(|u| u.size_decimals), Some(4));
        let paid = funding::Payment { at_ms: 3_600_000, venue: funding::Venue::Arcus, size: 0.188, rate_bps: 0.05, usd: -0.0002 };
        e.on_event(Event::ArcusFundingPayments { market: 0, result: Ok(vec![paid]) });
        assert_eq!(e.lanes[0].funding.payments(&e.markets[0].rates).len(), 1);
        assert!(e.lanes[SPY].funding.payments(&e.markets[SPY].rates).is_empty());
    }

    #[tokio::test]
    async fn an_arcus_reply_reaches_the_market_that_sent_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let reply = || arcus_api::Reply { status: 400, body: json!({"error": {"type": "InvalidRequest", "message": "bad field"}}) };
        e.lanes[SPY].armed = true;
        for _ in 0..3 {
            e.on_event(Event::ArcusReply { market: SPY, client_id: "q-gone".into(), action: "place", result: Ok(reply()), timing: Timing::default() });
        }
        assert!(!e.lanes[SPY].armed && e.lanes[SPY].rejects == 3);
        assert_eq!(e.lanes[0].rejects, 0);
        let dms = arcus_api::Reply { status: 200, body: json!({"status": "scheduled", "time": 7}) };
        e.on_event(Event::ArcusReply { market: SPY, client_id: String::new(), action: "dms", result: Ok(dms), timing: Timing::default() });
        assert!(e.lanes[SPY].dms_armed && !e.lanes[0].dms_armed);
    }

    #[tokio::test]
    async fn the_live_frame_carries_each_markets_own_orders() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_two(&mut e, now);
        positions(&mut e, &[]);
        e.lanes[SPY].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let frame = e.live_tick(now);
        assert!(frame["markets"][0]["orders"].as_array().unwrap().is_empty());
        assert!(!frame["markets"][1]["orders"].as_array().unwrap().is_empty());
        assert!(frame["markets"][1]["pt"][5].is_number() || frame["markets"][1]["pt"][6].is_number(), "{}", frame["markets"][1]["pt"]);
    }

    fn placed(e: &Engine) -> Vec<Value> {
        e.db.rows("order")
    }

    fn order_frame(cid: &str, state: &str, remaining: &str) -> Event {
        Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": cid, "orderId": "o1", "state": state, "originalSize": "0.8515129", "remainingSize": remaining}]}) }
    }

    fn arcus_position(size: &str, seq: u64) -> Event {
        Event::ArcusAccount { channel: "positions".into(), snapshot: false, contents: json!({"positions": {
            "28": {"marketId": 28, "side": "LONG", "size": size, "sequenceNumber": seq}}}) }
    }

    /// Armed on a warm band holding the 17:18 long, hedged, before any quote.
    fn long_and_full(e: &mut Engine, now: u64) {
        for k in 0..700u64 {
            warm_test_bands(&mut e.markets[0], -14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(e, now);
        hedged_nvda(e, 0.8515129);
        // Full while long ($136 of $140), so only the close rests; flat, it buys.
        e.lanes[0].params.max_position_usd = 140.0;
        e.lanes[0].armed = true;
    }

    /// Armed on a warm band holding the 17:18 long: its close rests on the
    /// book and has done for a while. Returns the close's client id.
    fn resting_close(e: &mut Engine) -> String {
        let now = now_ms();
        long_and_full(e, now);
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let closes: Vec<Value> = placed(e).into_iter().filter(|o| o["role"]["kind"] == "exit").collect();
        assert_eq!(closes.len(), 1, "one close resting");
        assert_eq!(closes[0]["reduce_only"], true, "a close can only shrink the position");
        let cid = closes[0]["client_id"].as_str().unwrap().to_owned();
        e.handle(order_frame(&cid, "OPEN", "0.8515129"));
        e.lanes[0].last_place_ms = [0; 2];
        cid
    }

    #[tokio::test]
    async fn a_filled_close_is_not_placed_again_before_the_position_shows_the_fill() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let cid = resting_close(&mut e);
        // 17:18:29: a taker lifts the whole close. The order update lands; the position has not.
        let before = placed(&e).len();
        e.handle(order_frame(&cid, "FILLED", "0"));
        e.handle(Event::Alive { venue: 0, at_ms: now_ms() });
        assert_eq!(placed(&e).len(), before, "no second close while the position still reads long");
        // The position lands flat; rh's short still has to be bought back.
        e.handle(arcus_position("0", 9));
        assert_eq!(placed(&e).len(), before, "nothing new before the rh leg is closed too");
        // Hedged: quoting resumes, with entries only.
        hedge_lands(&mut e, &mut hedges, 71);
        let after: Vec<Value> = placed(&e).into_iter().skip(before).collect();
        assert!(!after.is_empty() && after.iter().all(|o| o["role"]["kind"] == "entry"), "{after:?}");
    }

    #[tokio::test]
    async fn a_position_that_lands_before_its_order_update_also_waits_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let cid = resting_close(&mut e);
        let before = placed(&e).len();
        e.handle(arcus_position("0", 9));
        e.handle(Event::Alive { venue: 0, at_ms: now_ms() });
        assert_eq!(placed(&e).len(), before, "the fill behind that change has not been reported");
        e.handle(order_frame(&cid, "FILLED", "0"));
        assert_eq!(placed(&e).len(), before, "both sides agree; the rh leg is still open");
        hedge_lands(&mut e, &mut hedges, 72);
        assert!(placed(&e).len() > before, "agreed and hedged");
    }

    /// The hedge in flight is acknowledged and trades in full on rh.
    fn hedge_lands(e: &mut Engine, hedges: &mut mpsc::Receiver<HedgeOrder>, trade_id: u64) {
        let h = hedges.try_recv().expect("a hedge went out");
        let tx = format!("0xland{trade_id}");
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Ok(rh::Sent { tx_hash: tx.clone() }) });
        let (bid, ask) = if h.is_ask { (5, 1000) } else { (1000, 5) };
        e.handle(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": trade_id, "market_id": 15, "size": format!("{:.4}", h.qty), "price": format!("{:.2}", h.price),
             "tx_hash": tx, "bid_account_id": bid, "ask_account_id": ask}]}}) });
    }

    /// With persistence a counted maker fill stays reserved past 2 s, but its
    /// quotes come down at once and the reservation ends after 10 s.
    #[tokio::test]
    async fn a_persistent_maker_fill_the_position_never_shows_pulls_quotes_then_rereads() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].params.take_persistence = true;
        e.lanes[0].take_orders_sync_ms = None;
        let (bid, ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let (px, qty) = (resting(&e, &bid).price, resting(&e, &bid).qty);
        e.on_event(order_update(&bid, "PARTIALLY_FILLED", px, qty / 2.0));
        let held = now + FILL_CONFIRM_MS + 10;
        books(&mut e, held);
        e.tick(held);
        assert!(e.lanes[0].arcus_pos.is_some(), "still reserved for a persistent take");
        assert_eq!(resting(&e, &bid).state, LiveState::Cancelling, "a held lane cannot leave its quotes up");
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);

        let late = now + MAKER_FILL_GIVE_UP_MS + 10;
        books(&mut e, late);
        e.tick(late);
        let l = &e.lanes[0];
        assert!(l.arcus_pos.is_none() && l.unconfirmed_since.is_none() && !l.awaiting_maker_position,
            "the reservation ends and the position is read again");
        assert_eq!(e.last_poll[0], 0, "the REST read is due at once");
    }

    #[tokio::test]
    async fn a_missing_book_side_keeps_the_last_touch_without_persistence() {
        for event in [Event::ArcusBookUnavailable { market: 0 }, Event::RhBookUnavailable { market: 0 }] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _hedges) = engine(dir.path());
            let now = now_ms();
            let (bid, _ask) = resting_entries(&mut e, now);
            dead_port_arcus(&mut e);
            e.on_event(event);
            assert!(e.markets[0].arcus.is_some() && e.markets[0].rh.is_some(), "the last touch stands");
            e.decide_lane(0, now + 1);
            assert_eq!(resting(&e, &bid).state, LiveState::Open, "no pull on a one-sided frame");
        }
    }

    #[tokio::test]
    async fn a_fill_the_position_never_shows_forces_a_reread() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let cid = resting_close(&mut e);
        e.handle(order_frame(&cid, "PARTIALLY_FILLED", "0.5"));
        let later = now_ms() + FILL_CONFIRM_MS + 10;
        books(&mut e, later);
        e.tick(later);
        assert!(e.lanes[0].arcus_pos.is_none(), "unknown until re-read");
        assert_eq!(e.last_poll[0], 0, "the REST read is due at once");
    }

    #[tokio::test]
    async fn flatten_closes_one_clip_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        hedged_nvda(&mut e, 0.8318);
        e.on_command(Command::Flatten(0));
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let sent = placed(&e);
        assert_eq!(sent.len(), 1, "{sent:?}");
        // 20 bps through the 159.90 bid = 159.58; $12 there in whole lots = 0.0751
        assert_eq!((sent[0]["side"].clone(), sent[0]["ioc"].clone()), (json!("ask"), json!(true)));
        assert!((sent[0]["qty"].as_f64().unwrap() - 0.0751).abs() < 1e-9, "{sent:?}");
    }

    #[tokio::test]
    async fn arcus_funding_uses_the_venues_next_payment_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _) = engine(dir.path());
        let qqq = MARKETS.iter().position(|m| m.symbol == "QQQ").unwrap();
        let now = now_ms();
        let next = (now / funding::HOUR_MS + 2) * funding::HOUR_MS;
        let quote = |outside, rate: Value| Event::ArcusMarkets(Ok(json!({"markets": [{
            "marketId": MARKETS[qqq].arcus_id, "isOutsideRth": outside,
            "fundingRate": "0.000005104166666666", "nextFundingRate": rate,
            "nextFundingAt": next / 1000
        }]})));
        e.markets[qqq].rh = Some((Touch { bid: 626.99, ask: 627.01, bid_size: 1.0, ask_size: 1.0 }, now));
        e.lanes[qqq].arcus_pos = Some(1.0);
        e.lanes[qqq].rh_pos = Some(-1.0);
        e.on_event(Event::RhFunding { market: qqq, bps_per_hour: 0.04 });
        // Captured QQQ REST snapshot during the off-hours discrepancy.
        e.on_event(quote(true, json!("0.00000474537037037")));
        let want = 0.00000474537037037 * 1e4;
        let snapshot = &e.snapshot()["markets"][qqq];
        assert_eq!(snapshot["arcus_funding_bps_h"], json!(want));
        assert_eq!(snapshot["off_hours"], json!(true));
        assert_eq!(e.markets[qqq].refs(now).arcus_funding, Some(0.047454));
        let carry = snapshot["pnl"]["carry_usd_h"].as_f64().unwrap();
        assert!((carry + 627.0 * (want - 0.04) / 1e4).abs() < 1e-12);

        e.on_event(quote(false, json!("-0.00002")));
        assert_eq!(e.snapshot()["markets"][qqq]["arcus_funding_bps_h"], json!(-0.2));
        assert!(e.lane_json(qqq, next)["pnl"]["carry_usd_h"].is_null());
        e.on_event(quote(false, Value::Null));
        assert!(e.snapshot()["markets"][qqq]["arcus_funding_bps_h"].is_null());
    }

    #[tokio::test]
    async fn each_logged_second_carries_both_venues_reference_prices() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms() / 1000 * 1000;
        books(&mut e, now);
        e.on_event(Event::ArcusRef { market: 0, oracle: Some(159.25), mark: Some(159.36), at_ms: now });
        e.on_event(Event::RhRef { market: 0, index: Some(159.69), mark: Some(159.54), premium: Some(-0.0109), at_ms: now - 61_000 });
        // Funding arrives as float arithmetic on the venue's string; it is logged to 1e-6 bp.
        e.on_event(Event::ArcusMarkets(Ok(json!({"markets": [{
            "marketId": MARKETS[0].arcus_id, "nextFundingRate": "0.000005092592592592",
            "nextFundingAt": now / 1000 + 3600
        }]}))));
        e.sample(now);
        let mut last = None;
        e.db.each_book("NVDA", 0, |row| last = Some(*row));
        let r = last.unwrap().refs;
        assert_eq!((r.arcus_oracle, r.arcus_mark, r.arcus_funding), (Some(159.25), Some(159.36), Some(0.050926)));
        assert_eq!((r.rh_index, r.rh_mark, r.rh_premium), (None, None, None), "over a minute old");
        let refs = e.snapshot()["markets"][0]["refs"].clone();
        assert_eq!(refs["arcus_oracle"], json!(159.25));
        assert!(refs["rh_index"].is_null());
        // A dropped Arcus socket forgets its references along with its book.
        e.on_event(Event::Connected { venue: "arcus".into(), up: false });
        assert!(e.snapshot()["markets"][0]["refs"]["arcus_oracle"].is_null());
    }

    #[tokio::test]
    async fn the_traded_market_is_put_on_its_highest_rh_leverage_before_start() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges, mut leverage) = engine_with_leverage(dir.path());
        let now = now_ms();
        e.on_event(Event::RhDetails(Ok(json!({"order_book_details": [{"market_id": 15, "size_decimals": 4,
            "price_decimals": 2, "default_initial_margin_fraction": 5000, "min_initial_margin_fraction": 500}]}))));
        // The account has never set NVDA: rh's default, 50% margin (2x).
        e.on_event(Event::RhAccountRest(Ok(json!({"total_asset_value": "50.73", "positions": [
            {"market_id": 1, "initial_margin_fraction": "50.00", "position": "0"}]}))));
        assert!(e.leverage_block(0).is_some_and(|why| why.contains("2x") && why.contains("20x")), "{:?}", e.leverage_block(0));
        e.tick(now);
        let ask = leverage.try_recv().expect("set NVDA to 20x");
        assert_eq!((ask.market_index, ask.initial_margin_fraction), (15, 500));
        e.tick(now + 100);
        assert!(leverage.try_recv().is_err(), "one request, then wait for rh");
        e.on_event(Event::LeverageSet { market_index: 15, initial_margin_fraction: 500, result: Ok(()) });
        e.on_event(Event::RhAccountRest(Ok(json!({"total_asset_value": "50.73", "positions": [
            {"market_id": 15, "initial_margin_fraction": "5.00", "position": "0"}]}))));
        assert_eq!(e.leverage_block(0), None);
        assert_eq!(e.snapshot()["markets"][0]["rh_leverage"], json!({"now": 20.0, "max": 20.0}));
        e.tick(now + 40_000);
        assert!(leverage.try_recv().is_err(), "already at the most");
    }

    fn modifies(e: &Engine) -> Vec<Value> {
        e.db.rows("modify")
    }

    fn order_update(cid: &str, state: &str, price: f64, remaining: f64) -> Event {
        Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": cid, "orderId": format!("o-{cid}"), "state": state, "price": format!("{price:.2}"),
                "originalSize": format!("{remaining:.7}"), "remainingSize": format!("{remaining:.7}")}]}) }
    }

    /// Armed and flat on a warm band, one entry resting each side and acknowledged.
    /// Returns (bid, ask) client ids.
    fn resting_entries(e: &mut Engine, now: u64) -> (String, String) {
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(e, now);
        hedged_nvda(e, 0.0);
        e.lanes[0].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let entries = placed(e);
        let cid = |side: &str| entries.iter().find(|o| o["side"] == side).unwrap()["client_id"].as_str().unwrap().to_owned();
        let (bid, ask) = (cid("bid"), cid("ask"));
        for o in &entries {
            e.on_event(order_update(o["client_id"].as_str().unwrap(), "OPEN", o["price"].as_f64().unwrap(), o["qty"].as_f64().unwrap()));
        }
        (bid, ask)
    }

    fn resting(e: &Engine, cid: &str) -> Live {
        e.lanes[0].orders.iter().find(|o| o.client_id == cid).cloned().expect("still resting")
    }

    #[tokio::test]
    async fn a_quote_an_rh_tick_made_too_cheap_is_repriced_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_bps = 0.0;
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        let was = resting(&e, &ask).price;
        let orders = placed(&e).len();
        // 18:37:28: rh's ask ticks up 3 cents; our ask, just placed, now sells too cheap.
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.13));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "no one-second wait and no dead band against us: {m:?}");
        assert_eq!(m[0]["client_id"], ask.as_str());
        assert!((m[0]["price"].as_f64().unwrap() - (was + 0.03)).abs() < 1e-9, "{m:?}");
        assert_eq!(placed(&e).len(), orders, "repriced in place, not cancelled and re-placed");
        assert_eq!(resting(&e, &ask).state, LiveState::Open);
        // Another tick before Arcus confirms: one modify in flight per order.
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.15));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        assert_eq!(modifies(&e).len(), 1);
    }

    #[tokio::test]
    async fn a_quote_left_too_far_away_follows_the_requote_rules() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        // Both books drop 10 cents: our bid now pays too much, our ask merely sits too high.
        books_for(&mut e, 0, now, (159.80, 159.90), (159.90, 160.00));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        let m = modifies(&e);
        assert_eq!(m.iter().map(|r| r["client_id"].as_str().unwrap()).collect::<Vec<_>>(), [bid.as_str()], "{m:?}");
        // Once the ask has rested min_requote_ms, the 6 bp gap is past requote_bps: chase it.
        // It was placed on the engine's own clock, a moment after `now`.
        let later = now_ms() + e.lanes[0].params.min_requote_ms;
        books_for(&mut e, 0, later, (159.80, 159.90), (159.90, 160.00));
        e.handle(Event::Alive { venue: 1, at_ms: later });
        e.decide(later);
        let m = modifies(&e);
        assert!(m.iter().any(|r| r["client_id"] == ask.as_str()), "{m:?}");
    }

    #[tokio::test]
    async fn a_quote_moves_toward_the_market_only_once_the_better_price_has_held() {
        // 11-14/15: 38% of the moves toward the market were undone by a move away
        // within a second, two order units each.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        let hold = e.lanes[0].params.toward_hold_ms;
        let at = |e: &mut Engine, t: u64, shift: f64| {
            books_for(e, 0, t, (159.90 + shift, 160.00 + shift), (160.00 + shift, 160.10 + shift));
            e.decide(t);
        };
        let ask_moves = |e: &Engine| modifies(e).iter().filter(|r| r["client_id"] == ask.as_str()).count();
        // Both books drop 10 cents once the quotes have aged: the bid moves away at once.
        let t = now + e.lanes[0].params.min_requote_ms;
        at(&mut e, t, -0.10);
        assert!(modifies(&e).iter().any(|r| r["client_id"] == bid.as_str()), "away is never held");
        assert_eq!(ask_moves(&e), 0, "the ask waits for the lower price to hold");
        // The books come back before the hold is up: the wait starts over.
        at(&mut e, t + hold / 2, 0.0);
        at(&mut e, t + hold - 1, -0.10);
        at(&mut e, t + hold, -0.10);
        assert_eq!(ask_moves(&e), 0, "{:?}", modifies(&e));
        at(&mut e, t + hold - 1 + hold, -0.10);
        assert_eq!(ask_moves(&e), 1, "held for toward_hold_ms: chase it");
    }

    #[tokio::test]
    async fn counts_the_order_units_spent_and_earned_over_the_last_hour() {
        let dir = tempfile::tempdir().unwrap();
        let t = now_ms();
        {
            let mut ledger = Ledger::new(dir.path());
            ledger.append(t - 3_700_000, json!({"kind": "modify"}));
            ledger.append(t - 60_000, json!({"kind": "modify"}));
            ledger.append(t - 50_000, json!({"kind": "modify"}));
            ledger.append(t - 40_000, json!({"kind": "arcus_fill", "symbol": "SPY", "trade_id": "1", "signed_qty": -0.075, "price": 160.0, "fee": 0.0}));
        }
        let (mut e, _hedges) = engine(dir.path());
        let units = |e: &Engine| {
            let u = &e.snapshot()["order_units_1h"];
            (u["spent"].as_f64().unwrap(), u["earned"].as_f64().unwrap())
        };
        // One pool per subaccount: $12 traded on any market earns 10 units a dollar.
        let (spent, earned) = units(&e);
        assert!(spent == 2.0 && (earned - 120.0).abs() < 1e-6, "{spent} {earned}");
        // What the engine sends counts as it goes.
        resting_entries(&mut e, now_ms());
        assert_eq!(units(&e).0, 4.0);
    }

    #[tokio::test]
    async fn a_clip_one_lot_off_is_repriced_in_place_not_re_placed() {
        // 11-14/15: 2,777 of 3,103 resting orders were a cancel and re-place
        // because $12 came out 0.0750 one side of a cent and 0.0749 the other.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        let (bid_qty, ask_qty) = (resting(&e, &bid).qty, resting(&e, &ask).qty);
        let orders = placed(&e).len();
        // 30 cents down: each clip comes out one lot bigger.
        let t = now + e.lanes[0].params.min_requote_ms;
        books_for(&mut e, 0, t, (159.60, 159.70), (159.70, 159.80));
        e.decide(t);
        e.decide(t + e.lanes[0].params.toward_hold_ms);
        let m = modifies(&e);
        assert!(m.iter().any(|r| r["client_id"] == bid.as_str()) && m.iter().any(|r| r["client_id"] == ask.as_str()), "{m:?}");
        assert_eq!(placed(&e).len(), orders, "repriced in place, not cancelled and re-placed");
        assert_eq!((resting(&e, &bid).qty, resting(&e, &ask).qty), (bid_qty, ask_qty));
    }

    #[tokio::test]
    async fn maker_sells_off_pulls_the_resting_ask_and_leaves_the_bid_quoting() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        // A cancel is marked only with a client to send it. This one's every
        // request dies at a closed local port: nothing reaches Arcus.
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        e.on_command(Command::Params(0, Params { maker_sell: false, ..e.lanes[0].params.clone() }));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        assert!(resting(&e, &ask).state == LiveState::Cancelling, "the ask is pulled");
        assert!(resting(&e, &bid).state == LiveState::Open, "the bid stays");
        assert!(e.lanes[0].armed, "the market keeps quoting");
        let asks = placed(&e).into_iter().filter(|o| o["side"] == "ask").count();
        assert_eq!(asks, 1, "no new ask goes up");
    }

    /// 11-23 13:55:50: nothing showed whether the ask lifted a second after it
    /// went up had a cancel on the way.
    #[tokio::test]
    async fn every_cancel_and_its_reply_is_on_record() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        let price = resting(&e, &ask).price;
        dead_port_arcus(&mut e);
        e.on_command(Command::Params(0, Params { maker_sell: false, ..e.lanes[0].params.clone() }));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        let sent = rows(&e, "arcus_cancel");
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!((sent[0]["client_id"].as_str(), sent[0]["side"].as_str()), (Some(ask.as_str()), Some("ask")));
        assert_eq!((sent[0]["price"].as_f64(), sent[0]["role"]["kind"].as_str()), (Some(price), Some("entry")));
        assert_eq!(sent[0]["order_id"].as_str(), Some(format!("o-{ask}").as_str()));
        let canceled = arcus_api::Reply { status: 200, body: json!({"status": "CANCELED"}) };
        e.on_arcus_reply(0, &ask, "cancel", Ok(canceled), now + 40);
        e.on_arcus_reply(0, &ask, "cancel", Err("connection refused".into()), now + 50);
        let replies = rows(&e, "arcus_cancel_reply");
        assert_eq!(replies.len(), 2, "{replies:?}");
        assert_eq!((replies[0]["http_status"].as_u64(), replies[0]["body"]["status"].as_str()), (Some(200), Some("CANCELED")));
        assert_eq!(replies[1]["error"].as_str(), Some("connection refused"));
    }

    #[tokio::test]
    async fn a_modify_arrives_as_a_cancel_then_the_order_at_its_new_price() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_bps = 0.0;
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        let qty = resting(&e, &ask).qty;
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.13));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        let target = modifies(&e)[0]["price"].as_f64().unwrap();
        // The first leg: CANCELED, stamped MODIFY_CANCELED. Not gone, and no fill.
        e.handle(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": ask, "orderId": format!("o-{ask}"), "state": "CANCELED", "cancelReason": "MODIFY_CANCELED",
                "price": "159.92", "originalSize": "0.0750000", "remainingSize": "0"}]}) });
        assert_eq!(resting(&e, &ask).qty, qty);
        assert_eq!(e.lanes[0].unconfirmed, 0.0, "a modify's cancel leg is not a fill");
        // The second leg: the same order resting at its new price.
        e.handle(order_update(&ask, "OPEN", target, qty));
        let o = resting(&e, &ask);
        assert!((o.price - target).abs() < 1e-9 && o.modifying.is_none());
        // Free to move again on the next tick against us.
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.17));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        assert_eq!(modifies(&e).len(), 2);
    }

    #[tokio::test]
    async fn a_modify_arcus_refuses_leaves_the_order_where_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        let was = resting(&e, &ask).price;
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.13));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        let reply = arcus_api::Reply { status: 400, body: json!({"error": {"type": "InvalidRequest", "message": "bad field"}}) };
        e.handle(Event::ArcusReply { market: 0, client_id: ask.clone(), action: "modify", result: Ok(reply), timing: Timing::default() });
        let o = resting(&e, &ask);
        assert!((o.price - was).abs() < 1e-9, "a 400 leaves the original untouched");
        assert_eq!(e.lanes[0].rejects, 1, "counts toward the three-strike halt");
        // It is tried again (the books still want it higher).
        assert_eq!(modifies(&e).len(), 2);
    }

    #[tokio::test]
    async fn an_off_hours_bound_reject_is_no_strike_and_re_reads_the_bounds() {
        // 11-14 20:54: three of these in a row disarmed the maker while NVDA sat on the floor.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        let bound = |cid: &str| Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": cid, "orderId": format!("o-{cid}"), "state": "REJECTED", "rejectionReason": "FILL_WILL_EXCEED_TRADING_BOUND",
                "price": "157.10", "originalSize": "0.0750000", "remainingSize": "0.0750000"}]}) };
        // Once on the orders channel, once in the place reply.
        e.handle(bound(&ask));
        let reply = arcus_api::Reply { status: 200, body: json!({"status": "REJECTED", "rejectionReason": "FILL_WILL_EXCEED_TRADING_BOUND"}) };
        e.handle(Event::ArcusReply { market: 0, client_id: bid, action: "place", result: Ok(reply), timing: Timing::default() });
        assert_eq!(e.lanes[0].rejects, 0, "the band, not a fault: no strike toward the halt");
        assert!(e.lanes[0].armed && e.lanes[0].halt.is_none());
        assert_eq!(e.lanes[0].bounds_ms, 0, "the bounds are read again at once");
    }

    #[tokio::test]
    async fn reads_the_off_hours_bounds_of_the_traded_market() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let id = MARKETS[0].arcus_id;
        let row = |outside: bool, lower: Value, upper: Value| Event::ArcusMarkets(Ok(json!({"markets": [{
            "marketId": id, "tickSize": "0.01", "stepSize": "0.0000001", "minOrderNotional": "5",
            "isOutsideRth": outside, "lowerTradingBound": lower, "upperTradingBound": upper}]})));
        e.handle(row(true, json!("157.11"), json!("165.15")));
        let s = e.lanes[0].spec().unwrap();
        assert_eq!((s.lower_bound, s.upper_bound), (Some(157.11), Some(165.15)));
        // In regular hours the fields read null and nothing bounds the quotes.
        e.handle(row(false, Value::Null, Value::Null));
        let s = e.lanes[0].spec().unwrap();
        assert_eq!((s.lower_bound, s.upper_bound), (None, None));
    }

    #[tokio::test]
    async fn a_modify_never_confirmed_is_re_read_from_arcus() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        books_for(&mut e, 0, now, (159.90, 160.00), (160.00, 160.13));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        e.decide(now_ms() + 6_000);
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != ask), "forgotten, for the open-orders read to settle");
    }

    fn bn_book(at: u64, bid: f64, ask: f64) -> Event {
        let touch = Touch { bid, ask, bid_size: 50.0, ask_size: 1.0 };
        Event::Binance { frame: binance::Frame::Book { market: 0, u: at, touch, t_ms: at }, at_ms: at }
    }

    /// Binance a steady 3.1 bps under rh (mid 160.05) for a minute, as it usually sits.
    fn binance_warm(e: &mut Engine, now: u64) {
        for at in [now - 60_000, now - 30_000, now] {
            e.handle(bn_book(at, 159.99, 160.01));
        }
    }

    #[tokio::test]
    async fn trading_holds_while_binance_lead_is_cold_or_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(
            dead_port_http(), &[7; 32], "0x0000000000000000000000000000000000000001", 0,
        ).unwrap()));
        let now = now_ms();
        e.lanes[0].params.bn_lead_required = true;
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(&mut e, now);
        hedged_nvda(&mut e, 0.0);
        e.lanes[0].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        assert!(e.bn_lead_waiting(0, now));
        assert!(placed(&e).is_empty(), "cold bn_lead must hold trading");

        // Once Binance warms, quotes go up.
        binance_warm(&mut e, now);
        assert!(!e.bn_lead_waiting(0, now));
        assert_eq!(placed(&e).len(), 2, "warm bn_lead opens quoting");
        for o in placed(&e) {
            e.on_event(order_update(o["client_id"].as_str().unwrap(), "OPEN", o["price"].as_f64().unwrap(), o["qty"].as_f64().unwrap()));
        }

        // If Binance goes stale, resting quotes are pulled immediately.
        e.bn_alive_ms = 0;
        e.decide_lane(0, now + 10);
        assert!(e.bn_lead_waiting(0, now + 10));
        assert_eq!(rows(&e, "arcus_cancel").len(), 2, "stale bn_lead must cancel both resting quotes");
        assert!(e.lanes[0].orders.iter().all(|o| o.state == LiveState::Cancelling));

        // Disabling bn_lead_required, bn_lead, or trading USO (no Binance feed) never waits.
        let uso = MARKETS.iter().position(|m| m.symbol == "USO").unwrap();
        e.lanes[uso].params.bn_lead_required = true;
        assert!(!e.bn_lead_waiting(uso, now + 10));
        e.lanes[0].params.bn_lead_required = false;
        assert!(!e.bn_lead_waiting(0, now + 10));
    }

    fn rows(e: &Engine, kind: &str) -> Vec<Value> {
        e.db.rows(kind)
    }

    #[tokio::test]
    async fn a_binance_move_rh_has_not_made_yet_lifts_the_ask_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_bps = 0.0;
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        assert!(modifies(&e).is_empty(), "Binance where it usually sits changes nothing");
        let was = resting(&e, &ask).price;
        // Binance's mid up 1.9 bps, rh not yet: our ask would sell too cheap.
        e.handle(bn_book(now + 1, 160.02, 160.04));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0]["client_id"], ask.as_str());
        // rh's ask carried up by the lead plus bn_extra_bps: 160.10 x (1 + 2.375 bps) = 160.138.
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price >= was + 0.03 && price <= was + 0.05, "{was} -> {price}");
        assert!((m[0]["lead_bps"].as_f64().unwrap() - 1.875).abs() < 0.01, "{m:?}");
        let lead = rows(&e, "bn_lead");
        assert_eq!(lead.len(), 1, "{lead:?}");
        assert_eq!((lead[0]["side"].as_str(), lead[0]["on"].as_bool()), (Some("ask"), Some(true)));
    }

    #[tokio::test]
    async fn the_bid_is_lowered_when_binance_drops_first() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, _) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        let was = resting(&e, &bid).price;
        e.handle(bn_book(now + 1, 159.96, 159.98));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0]["client_id"], bid.as_str());
        assert!(m[0]["price"].as_f64().unwrap() <= was - 0.03, "{m:?}");
    }

    #[tokio::test]
    async fn the_live_frame_shows_the_binance_lead_moving_a_reference_side_off_the_book() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 159.96, 159.98));
        let r = &e.live_tick(now + 1)["markets"][0]["ref"];
        let (bid, ask) = (&r["bid"], &r["ask"]);
        assert!(bid["led"].as_f64().unwrap() <= bid["px"].as_f64().unwrap() - 0.03, "{r}");
        assert_eq!(ask["led"], ask["px"], "{r}");
    }

    #[tokio::test]
    async fn a_binance_move_under_the_trigger_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        // The step guard: under the trigger it adds nothing.
        e.lanes[0].params.bn_smooth = false;
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 160.00, 160.02));
        assert!(modifies(&e).is_empty(), "0.6 bps is under bn_trigger_bps");
    }

    #[tokio::test]
    async fn smooth_guard_moves_the_ask_for_a_lead_under_the_old_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].params.bn_smooth = true;
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        assert!(modifies(&e).is_empty(), "Binance where it usually sits changes nothing");
        let was = resting(&e, &ask).price;
        e.handle(bn_book(now + 1, 160.00, 160.02));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0]["client_id"], ask.as_str());
        assert!(m[0]["price"].as_f64().unwrap() > was, "{was} -> {m:?}");
        let lead = rows(&e, "bn_lead");
        assert_eq!(lead.len(), 1, "{lead:?}");
        assert_eq!((lead[0]["side"].as_str(), lead[0]["on"].as_bool()), (Some("ask"), Some(true)));
    }

    #[tokio::test]
    async fn smooth_guard_matches_the_step_price_above_the_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_bps = 0.0;
        let now = now_ms();
        e.lanes[0].params.bn_smooth = true;
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        let was = resting(&e, &ask).price;
        e.handle(bn_book(now + 1, 160.02, 160.04));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        // The step guard's price: 160.10 x (1 + (1.875 + 0.5) bps) = 160.138.
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price >= was + 0.03 && price <= was + 0.05, "{was} -> {price}");
    }

    #[tokio::test]
    async fn smooth_guard_lowers_the_bid_when_binance_drops_first() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].params.bn_smooth = true;
        let (bid, _) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        let was = resting(&e, &bid).price;
        e.handle(bn_book(now + 1, 159.96, 159.98));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0]["client_id"], bid.as_str());
        assert!(m[0]["price"].as_f64().unwrap() <= was - 0.03, "{m:?}");
    }

    #[tokio::test]
    async fn smooth_guard_holds_the_ask_through_a_brief_dip() {
        for (release_ms, held) in [(1000, true), (0, false)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _hedges) = engine(dir.path());
            let now = now_ms();
            e.lanes[0].params.bn_smooth = true;
            e.lanes[0].params.bn_release_ms = release_ms;
            resting_entries(&mut e, now);
            binance_warm(&mut e, now);
            e.handle(bn_book(now + 1, 160.02, 160.04));
            e.handle(bn_book(now + 200, 159.99, 160.01));
            let r = &e.live_tick(now + 200)["markets"][0]["ref"]["ask"];
            let (px, led) = (r["px"].as_f64().unwrap(), r["led"].as_f64().unwrap());
            if held {
                // 1.875 x 2^-0.2 = 1.63 bps still pushed, plus the whole extra.
                assert!(led >= px * (1.0 + 1.5 / 1e4), "{r}");
            } else {
                assert!((led - px).abs() < px * 0.05 / 1e4, "{r}");
            }
        }
    }

    #[tokio::test]
    async fn smooth_guard_decays_when_binance_goes_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].params.bn_smooth = true;
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 160.02, 160.04));
        let pushed = e.guard_push(0, now + 1)[1];
        assert!((pushed - 1.875).abs() < 0.01, "{pushed}");
        e.bn_alive_ms = 0;
        let half = e.guard_push(0, now + 1 + 1000)[1];
        assert!((half - pushed / 2.0).abs() < 0.01, "{half}");
        assert!(e.guard_push(0, now + 1 + 10_000)[1] < 0.002);
    }

    #[tokio::test]
    async fn smooth_guard_pushes_nothing_with_bn_lead_off_and_only_decays_below_the_budget_floor() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].params.bn_smooth = true;
        e.lanes[0].params.bn_lead = false;
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 160.02, 160.04));
        assert!(modifies(&e).is_empty(), "bn_lead off: no push in smooth mode either");
        assert_eq!(e.guard_push(0, now + 1), [0.0; 2]);

        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_smooth = true;
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 160.02, 160.04));
        assert_eq!(modifies(&e).len(), 1);
        e.order_budget = Some(e.lanes[0].params.bn_min_budget - 1.0);
        e.handle(bn_book(now + 2, 160.05, 160.07));
        let push = e.guard_push(0, now + 2)[1];
        assert!(push > 1.8 && push < 1.9, "no new attack below the floor, only the old push easing: {push}");
        assert_eq!(modifies(&e).len(), 1);
    }

    #[test]
    fn bn_release_ms_validates_and_params_without_the_switch_load_with_smooth_on() {
        assert!(validate(&Params { bn_release_ms: 10_000, ..Params::default() }).is_ok());
        assert!(validate(&Params { bn_release_ms: 10_001, ..Params::default() }).is_err());
        let p: Params = serde_json::from_value(json!({})).unwrap();
        // Operator 11-25: every market defaults to the always-on guard.
        assert_eq!((p.bn_smooth, p.bn_release_ms), (true, 1000));
        assert!(!p.guard_keep, "inert until a market turns it on");
    }

    #[tokio::test]
    async fn a_binance_trade_through_the_ask_reprices_before_its_book_update() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(Event::Binance { frame: binance::Frame::Trade { market: 0, id: 1, price: 160.06, qty: 3.0, buy: true,
            t_ms: now + 1 }, at_ms: now + 1 });
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0]["client_id"], ask.as_str());
        let sweep = rows(&e, "bn_sweep");
        assert_eq!(sweep.len(), 1, "a buy that took the whole ask is logged for study: {sweep:?}");
        assert_eq!(sweep[0]["side"], "ask");
    }

    #[tokio::test]
    async fn binance_repricing_is_off_when_switched_off_low_on_budget_cold_or_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.lanes[0].params.bn_lead = false;
        e.handle(bn_book(now + 1, 160.02, 160.04));
        assert!(modifies(&e).is_empty(), "switched off");
        e.lanes[0].params.bn_lead = true;
        e.order_budget = Some(e.lanes[0].params.bn_min_budget - 1.0);
        e.handle(bn_book(now + 2, 160.02, 160.05));
        assert!(modifies(&e).is_empty(), "under the order-budget floor");
        e.order_budget = Some(e.lanes[0].params.bn_min_budget + 1.0);
        e.handle(bn_book(now + 3, 160.02, 160.04));
        assert_eq!(modifies(&e).len(), 1, "back on above it");

        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        resting_entries(&mut e, now);
        e.handle(bn_book(now - 10_000, 159.99, 160.01));
        e.handle(bn_book(now, 160.02, 160.04));
        assert!(modifies(&e).is_empty(), "10 s of Binance is too little to know the usual gap");

        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        resting_entries(&mut e, now);
        e.handle(bn_book(now - 60_000, 159.99, 160.01));
        e.handle(bn_book(now - e.lanes[0].params.stale_ms - 1, 160.02, 160.04));
        e.handle(Event::Alive { venue: 1, at_ms: now });
        assert!(modifies(&e).is_empty(), "a Binance socket silent past stale_ms is not trusted");
    }

    #[tokio::test]
    async fn a_fill_records_what_binance_showed() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        e.handle(bn_book(now + 1, 160.02, 160.04));
        e.handle(Event::ArcusAccount { channel: "userFills".into(), snapshot: false, contents: json!({"fills": [
            {"tradeId": "t1", "marketId": 28, "side": "SELL", "size": "0.0750", "price": "160.12", "fee": "0",
                "role": "MAKER", "orderId": "o", "clientId": "c", "createdAt": now * 1000}]}) });
        let f = &rows(&e, "arcus_fill")[0];
        assert_eq!((f["bn_bid"].as_f64(), f["bn_ask"].as_f64()), (Some(160.02), Some(160.04)), "{f}");
        assert!((f["lead_bps"].as_f64().unwrap() - 1.875).abs() < 0.01, "{f}");
        assert!((e.lanes[0].fills[0].lead_bps.unwrap() - 1.875).abs() < 0.01);
    }

    #[tokio::test]
    async fn taker_only_rests_nothing_and_takes_once_the_touch_clears_the_gate() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(&mut e, now);
        hedged_nvda(&mut e, 0.0);
        e.lanes[0].params.taker_only = true;
        e.lanes[0].armed = true;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        assert!(placed(&e).is_empty(), "nothing rests: {:?}", placed(&e));
        // The page shows where each side would be taken.
        let s = e.snapshot();
        let gates = s["markets"][0]["take_at"].as_array().expect("take_at");
        assert_eq!(gates.iter().map(|g| g["side"].as_str().unwrap()).collect::<Vec<_>>(), ["bid", "ask"], "{gates:?}");
        assert!(gates[1]["price"].as_f64().unwrap() < 160.05, "{gates:?}");
        // Arcus's bid jumps to 160.05, past the sell gate: L90 (about -11.5) + 2.25 bps off the rh ask.
        books_for(&mut e, 0, now, (160.05, 160.15), (160.00, 160.10));
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let o = placed(&e);
        assert_eq!(o.len(), 1, "{o:?}");
        assert_eq!((o[0]["side"].as_str(), o[0]["ioc"].as_bool(), o[0]["role"]["kind"].as_str()),
            (Some("ask"), Some(true), Some("entry")), "{o:?}");
    }

    fn enable_take_persistence(e: &mut Engine) {
        let changes = json!({"take_persistence": true}).as_object().unwrap().clone();
        e.on_command(Command::PatchParams(0, changes));
        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now_ms(), result: Ok(json!({"orders": []})) });
    }

    fn decide_at_sell_touch(e: &mut Engine, now: u64, arcus: (f64, f64)) {
        books_for(e, 0, now, arcus, (160.00, 160.10));
        e.decide_lane(0, now);
    }

    #[tokio::test]
    async fn taker_persistence_holds_entries_and_auto_maker_exits_for_two_seconds() {
        for (qty, auto, role) in [(0.0, false, "entry"), (0.1, true, "exit")] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _hedges) = engine(dir.path());
            let now = now_ms();
            warm_nvda_for_takes(&mut e, now, qty);
            e.lanes[0].params.taker_only = !auto;
            e.lanes[0].params.auto_maker = auto;
            e.lanes[0].params.maker_buy = false;
            e.lanes[0].params.maker_sell = false;
            enable_take_persistence(&mut e);

            for dt in (0..2_000).step_by(100) {
                decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
                assert!(placed(&e).is_empty(), "{role} sent at {dt} ms");
            }
            decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
            let orders = placed(&e);
            assert_eq!(orders.len(), 1, "{orders:?}");
            assert_eq!(orders[0]["ioc"], true);
            assert_eq!(orders[0]["role"]["kind"], role);
            assert_eq!(orders[0]["reduce_only"], role == "exit");
        }
    }

    #[tokio::test]
    async fn taker_persistence_resets_on_a_flicker_between_samples() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        enable_take_persistence(&mut e);

        for dt in (0..=800).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        decide_at_sell_touch(&mut e, now + 801, (159.99, 160.30));
        for dt in (802..2_802).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert!(placed(&e).is_empty(), "old streak carried over at {dt} ms");
        }
        decide_at_sell_touch(&mut e, now + 2_802, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 1);
    }

    #[tokio::test]
    async fn taker_persistence_needs_eight_samples_even_after_two_seconds() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        enable_take_persistence(&mut e);

        for dt in (0..=2_400).step_by(400) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert!(placed(&e).is_empty(), "fewer than eight samples at {dt} ms");
        }
        decide_at_sell_touch(&mut e, now + 2_600, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 1);
    }

    #[tokio::test]
    async fn taker_persistence_restarts_after_a_feed_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        enable_take_persistence(&mut e);

        for dt in (0..=1_800).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        e.on_event(Event::Connected { venue: "rh".into(), up: false });
        e.decide_lane(0, now + 1_801);
        for dt in (1_802..3_802).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert!(placed(&e).is_empty(), "feed gap was ignored at {dt} ms");
        }
        decide_at_sell_touch(&mut e, now + 3_802, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 1);
    }

    #[tokio::test]
    async fn taker_persistence_rejects_a_missing_market_book_on_an_alive_socket() {
        for event in [Event::ArcusBookUnavailable { market: 0 }, Event::RhBookUnavailable { market: 0 }] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _hedges) = engine(dir.path());
            let now = now_ms();
            warm_nvda_for_takes(&mut e, now, 0.0);
            enable_take_persistence(&mut e);

            for dt in (0..=1_800).step_by(200) {
                decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            }
            e.on_event(event);
            e.decide_lane(0, now + 1_801);
            for venue in [0, 1] {
                e.on_event(Event::Alive { venue, at_ms: now + 2_000 });
            }
            e.decide_lane(0, now + 2_000);
            assert!(placed(&e).is_empty(), "a heartbeat cannot restore a missing market book");

            for dt in (2_001..4_001).step_by(200) {
                decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
                assert!(placed(&e).is_empty(), "invalid book left the streak intact");
            }
            decide_at_sell_touch(&mut e, now + 4_001, (160.40, 160.41));
            assert_eq!(placed(&e).len(), 1);
        }
    }

    #[tokio::test]
    async fn taker_persistence_keeps_entry_and_exit_holds_separate() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        enable_take_persistence(&mut e);

        for dt in (0..=1_800).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        e.lanes[0].arcus_pos = Some(0.1);
        e.lanes[0].rh_pos = Some(-0.1);
        for dt in (2_000..4_000).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert!(placed(&e).is_empty(), "exit inherited an entry hold at {dt} ms");
        }
        decide_at_sell_touch(&mut e, now + 4_000, (160.40, 160.41));
        let orders = placed(&e);
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0]["reduce_only"], true);
    }

    #[tokio::test]
    async fn taker_persistence_selects_a_ready_entry_when_the_close_is_still_warming() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.1);
        let ask = side_index(Side::Ask);
        e.markets[0].exit_bands[ask] = Band::default();
        for k in 0..700 {
            e.markets[0].exit_bands[ask].update(-20.0, (now / 1000 - 700 + k) as f64);
        }
        enable_take_persistence(&mut e);

        for dt in (0..2_000).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (159.79, 159.81));
            assert!(placed(&e).is_empty());
        }
        decide_at_sell_touch(&mut e, now + 2_000, (159.86, 159.87));
        let orders = placed(&e);
        assert_eq!(orders.len(), 1, "{orders:?}");
        assert_eq!(orders[0]["role"]["kind"], "entry");
        assert_eq!(orders[0]["side"], "bid");
    }

    fn warm_persistent_sell(e: &mut Engine, now: u64) {
        warm_nvda_for_takes(e, now, 0.0);
        enable_take_persistence(e);
        for dt in (0..2_000).step_by(200) {
            decide_at_sell_touch(e, now + dt, (160.40, 160.41));
        }
    }

    fn pending_maker(e: &mut Engine, side: Side, price: f64, now: u64) -> String {
        let spec = e.lanes[0].spec().unwrap();
        e.place(0, now, side, Role::Entry { pct: 90.0 }, price, 0.075, false, false, &spec, None);
        e.lanes[0].orders.last().unwrap().client_id.clone()
    }

    #[tokio::test]
    async fn persistent_ioc_allows_makers_during_the_hold_and_drops_a_fading_signal() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.lanes[0].params.taker_only = false;
        e.lanes[0].params.take_open = true;
        enable_take_persistence(&mut e);
        decide_at_sell_touch(&mut e, now, (160.40, 160.41));
        let makers = placed(&e);
        assert!(!makers.is_empty() && makers.iter().all(|o| o["ioc"] == false));
        for maker in &makers {
            e.on_event(order_update(maker["client_id"].as_str().unwrap(), "OPEN",
                maker["price"].as_f64().unwrap(), maker["qty"].as_f64().unwrap()));
        }
        dead_port_arcus(&mut e);
        for dt in (200..=1_800).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        assert!(rows(&e, "arcus_cancel").is_empty());
        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        assert_eq!(rows(&e, "arcus_cancel").len(), makers.len());

        decide_at_sell_touch(&mut e, now + 2_001, (159.99, 160.41));
        for maker in &makers {
            e.on_event(order_update(maker["client_id"].as_str().unwrap(), "CANCELED",
                maker["price"].as_f64().unwrap(), maker["qty"].as_f64().unwrap()));
        }
        decide_at_sell_touch(&mut e, now + 2_010, (160.40, 160.41));
        assert!(placed(&e).iter().all(|o| o["ioc"] == false), "the signal must qualify again");
    }

    #[tokio::test]
    async fn persistent_ioc_drains_both_maker_sides_and_waits_for_terminal_quantity() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let bid = pending_maker(&mut e, Side::Bid, 159.80, now + 1_800);
        let ask = pending_maker(&mut e, Side::Ask, 160.45, now + 1_800);
        e.on_event(order_update(&bid, "OPEN", 159.80, 0.075));
        e.on_event(order_update(&ask, "OPEN", 160.45, 0.075));
        dead_port_arcus(&mut e);

        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 2, "the IOC must wait for both makers");
        assert_eq!(resting(&e, &bid).state, LiveState::Cancelling);
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);

        let ack = arcus_api::Reply { status: 200, body: json!({"status": "CANCELED"}) };
        e.on_arcus_reply(0, &bid, "cancel", Ok(ack), now + 2_001);
        e.on_event(order_update(&ask, "CANCELED", 160.45, 0.075));
        decide_at_sell_touch(&mut e, now + 2_001, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 2, "a bare cancel acknowledgment did not report fills");

        e.on_event(order_update(&bid, "CANCELED", 159.80, 0.075));
        decide_at_sell_touch(&mut e, now + 2_002, (160.40, 160.41));
        let orders = placed(&e);
        assert_eq!((orders.len(), orders[2]["ioc"].as_bool()), (3, Some(true)));
        decide_at_sell_touch(&mut e, now + 2_003, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 3, "no maker or duplicate IOC while it is in flight");
    }

    #[tokio::test]
    async fn persistent_ioc_pulls_a_maker_mid_amendment_by_client_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let ask = pending_maker(&mut e, Side::Ask, 160.44, now + 1_800);
        e.on_event(order_update(&ask, "OPEN", 160.44, 0.075));
        e.lanes[0].orders[0].modifying = Some((160.45, now + 1_900));
        dead_port_arcus(&mut e);

        // The amendment can replace the old order id, so the pull names the client id at once.
        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 1, "{cancels:?}");
        assert_eq!((cancels[0]["client_id"].as_str(), cancels[0]["by"].as_str()), (Some(ask.as_str()), Some("client_id")));
        assert_eq!(placed(&e).len(), 1, "the IOC waits for the maker to settle");

        // The replacement shows up: that client-id cancel already covers it.
        e.on_event(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": ask, "orderId": "amended", "state": "OPEN", "price": "160.45", "remainingSize": "0.075"}
        ]}) });
        decide_at_sell_touch(&mut e, now + 2_100, (160.40, 160.41));
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1, "no second cancel for the replacement");
        assert_eq!(placed(&e).len(), 1);

        e.on_event(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": ask, "orderId": "amended", "state": "CANCELED", "price": "160.45", "remainingSize": "0.075"}
        ]}) });
        assert!(e.lanes[0].orders.is_empty());
        decide_at_sell_touch(&mut e, now + 2_200, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 2);
        assert_eq!(placed(&e)[1]["ioc"], true);
    }

    #[tokio::test]
    async fn persistent_maker_mid_amendment_waits_when_its_client_id_cancel_failed() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let ask = pending_maker(&mut e, Side::Ask, 160.44, now + 1_800);
        e.on_event(order_update(&ask, "OPEN", 160.44, 0.075));
        e.lanes[0].orders[0].modifying = Some((160.45, now + 1_900));
        dead_port_arcus(&mut e);
        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        let refused = arcus_api::Reply { status: 200, body: json!({"clientId": ask, "status": "REJECTED", "rejectionReason": "ORDER_NOT_FOUND"}) };
        e.on_arcus_reply(0, &ask, "cancel", Ok(refused), now + 2_030);
        let live = resting(&e, &ask);
        assert_eq!((live.state, live.client_cancel_failed), (LiveState::Open, true), "back to resting, amendment still pending");
        assert!(live.modifying.is_some());

        decide_at_sell_touch(&mut e, now + 2_050, (160.40, 160.41));
        assert_eq!(rows(&e, "arcus_cancel").len(), 1, "an order-id cancel could miss the replacement: wait for it");
        e.on_event(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": ask, "orderId": "amended", "state": "OPEN", "price": "160.45", "remainingSize": "0.075"}
        ]}) });
        decide_at_sell_touch(&mut e, now + 2_100, (160.40, 160.41));
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!((cancels[1]["order_id"].as_str(), cancels[1]["by"].as_str()), (Some("amended"), Some("order_id")));
    }

    #[tokio::test]
    async fn persistent_ioc_blocks_on_an_uncertain_maker_place_until_status_resolves() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let bid = pending_maker(&mut e, Side::Bid, 159.80, now + 1_800);
        e.on_arcus_reply(0, &bid, "place", Err("timed out".into()), now + 1_900);
        for dt in (2_000..=13_000).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert_eq!(placed(&e).len(), 1, "unresolved maker place disappeared at {dt} ms");
        }
        let reply = arcus_api::Reply { status: 200, body: json!({"orders": [
            {"clientId": bid, "orderId": "rejected", "status": "REJECTED"}
        ]}) };
        e.on_arcus_reply(0, &bid, "maker_status", Ok(reply), now + 13_010);
        decide_at_sell_touch(&mut e, now + 13_010, (160.40, 160.41));
        assert_eq!(placed(&e).len(), 2);
        assert_eq!(placed(&e)[1]["ioc"], true);
    }

    #[tokio::test]
    async fn persistent_ioc_waits_for_a_maker_fill_and_its_rh_hedge() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let bid = pending_maker(&mut e, Side::Bid, 159.80, now + 1_800);
        e.on_event(order_update(&bid, "OPEN", 159.80, 0.075));
        dead_port_arcus(&mut e);
        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        let cancel = arcus_api::Reply { status: 200, body: json!({"status": "CANCELED", "filledSize": "0.025"}) };
        e.on_arcus_reply(0, &bid, "cancel", Ok(cancel), now + 2_010);
        for dt in (2_200..=5_000).step_by(200) {
            e.reconcile_arcus(0, 0.0, None, None, now + dt);
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert_eq!(placed(&e).len(), 1, "the maker's fill is still missing from position");
        }
        assert!(e.lanes[0].awaiting_maker_position);

        e.set_arcus_pos(0, 0.025, None, now + 5_001, true);
        for dt in (5_200..=8_000).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
            assert_eq!(placed(&e).len(), 1, "the rh hedge is still in flight");
        }
        let hedge = hedges.try_recv().expect("hedge the maker's fill immediately");
        assert!(hedge.is_ask && (hedge.qty - 0.025).abs() < 1e-9);
    }

    /// A persistent bid resting as `o-{cid}`, pulled by order id, and Arcus's
    /// CANCELED for it handled: the engine no longer tracks it.
    fn cancelled_bid(e: &mut Engine, now: u64) -> String {
        warm_persistent_sell(e, now);
        let bid = pending_maker(e, Side::Bid, 160.30, now + 1_800);
        e.on_event(order_update(&bid, "OPEN", 160.30, 0.075));
        dead_port_arcus(e);
        let i = e.lanes[0].order_at(&bid, "").unwrap();
        e.send_cancel(0, i, now + 1_900);
        let done = json!({"clientId": bid, "orderId": format!("o-{bid}"), "status": "CANCELED", "filledSize": "0", "remainingSize": "0.075"});
        e.on_arcus_reply(0, &bid, "cancel", Ok(arcus_api::Reply { status: 200, body: done }), now + 1_930);
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != bid));
        bid
    }

    fn open_frame(cid: &str, oid: &str, price: &str) -> Value {
        json!({"marketId": MARKETS[0].arcus_id, "clientId": cid, "orderId": oid, "state": "OPEN", "side": "BUY",
            "price": price, "originalSize": "0.075", "remainingSize": "0.075"})
    }

    /// 11-26 SPY 01:46:00: a bid modified a cent at a time was pulled and
    /// Arcus confirmed the cancel in 28 ms. The orders channel, ~185 ms behind
    /// REST, then delivered the earlier modifies' OPEN frames. Each was taken
    /// for a lost order and cancelled again, each ORDER_NOT_FOUND counted as a
    /// rejection, and the third disarmed SPY.
    #[tokio::test]
    async fn a_late_open_frame_for_an_order_arcus_already_cancelled_is_stale_not_a_leftover() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let bid = cancelled_bid(&mut e, now);
        let cancels = rows(&e, "arcus_cancel").len();
        let oid = format!("o-{bid}");
        for (k, px) in ["160.29", "160.28", "160.27", "160.26"].into_iter().enumerate() {
            e.on_order_update(&open_frame(&bid, &oid, px), now + 1_960 + 25 * k as u64);
        }
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != bid), "not taken back as a leftover");
        assert_eq!(rows(&e, "arcus_cancel").len(), cancels, "no cancel of an order already cancelled");
        assert!(!e.notes.iter().any(|(_, n)| n.contains("leftover")));
        assert_eq!(rows(&e, "arcus_stale_order").len(), 4, "each stale frame is on record");
    }

    /// The safety net stays: a modify's replacement under a new order id can
    /// outlive a cancel of the original (11-25 GOOGL 14:25:00), and it is
    /// still taken and cancelled.
    #[tokio::test]
    async fn an_open_order_under_a_new_id_after_the_cancel_is_still_taken_and_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let bid = cancelled_bid(&mut e, now);
        e.on_order_update(&open_frame(&bid, "o-replacement", "160.29"), now + 1_960);
        assert!(e.notes.iter().any(|(_, n)| n.contains("leftover Arcus order o-replacement")));
        let last = rows(&e, "arcus_cancel").pop().unwrap();
        assert_eq!(last["order_id"], "o-replacement");
    }

    /// An open-orders read asked before Arcus confirmed the cancel can still
    /// list the order; one asked after that still lists it is believed.
    #[tokio::test]
    async fn an_open_orders_read_older_than_the_cancel_does_not_revive_the_order() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let bid = cancelled_bid(&mut e, now);
        let oid = format!("o-{bid}");
        let cancels = rows(&e, "arcus_cancel").len();
        let listed = || Ok(json!({"orders": [open_frame(&bid, &oid, "160.30")]}));
        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now + 1_920, result: listed() });
        assert_eq!(rows(&e, "arcus_cancel").len(), cancels, "asked before the cancel landed: stale");
        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now + 1_940, result: listed() });
        let last = rows(&e, "arcus_cancel");
        assert_eq!(last.len(), cancels + 1, "asked after: Arcus says it rests, so cancel it");
        assert_eq!(last[cancels]["order_id"], oid.as_str());
    }

    /// A refused modify is not proof the original is gone, so a later OPEN
    /// for that id is still taken and cancelled.
    #[tokio::test]
    async fn an_order_whose_modify_arcus_refused_is_not_counted_done() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let bid = pending_maker(&mut e, Side::Bid, 160.30, now + 1_800);
        e.on_event(order_update(&bid, "OPEN", 160.30, 0.075));
        dead_port_arcus(&mut e);
        let oid = format!("o-{bid}");
        e.lanes[0].orders[0].modifying = Some((160.29, now + 1_900));
        let refused = json!({"clientId": bid, "orderId": oid, "status": "REJECTED", "rejectionReason": "INVALID"});
        e.on_arcus_reply(0, &bid, "modify", Ok(arcus_api::Reply { status: 200, body: refused }), now + 1_920);
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != bid));
        e.on_order_update(&open_frame(&bid, &oid, "160.30"), now + 1_960);
        assert!(e.notes.iter().any(|(_, n)| n.contains(&format!("leftover Arcus order {oid}"))));
        assert_eq!(rows(&e, "arcus_cancel").pop().unwrap()["order_id"], oid.as_str());
    }

    #[tokio::test]
    async fn persistent_ioc_reconciles_a_late_replacement_when_original_cancel_is_pending() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let ask = pending_maker(&mut e, Side::Ask, 160.44, now + 1_800);
        e.on_event(order_update(&ask, "OPEN", 160.44, 0.075));
        e.lanes[0].orders[0].modifying = Some((160.45, now + 1_900));
        e.on_arcus_reply(0, &ask, "modify", Err("timed out".into()), now + 2_000);
        dead_port_arcus(&mut e);
        let oid = format!("o-{ask}");
        let reply = arcus_api::Reply { status: 200, body: json!({"orders": [
            {"clientId": ask, "orderId": oid, "status": "OPEN", "price": "160.44", "remainingSize": "0.075"}
        ]}) };
        let later = now + 1_900 + ORDER_CHECK_DELAY_MS;
        e.on_arcus_reply(0, &ask, "maker_status", Ok(reply), later);
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);
        assert!(resting(&e, &ask).modifying.is_some());
        e.on_order_update(&json!({"clientId": ask, "orderId": oid, "status": "CANCELED", "cancelReason": "MODIFY_CANCELED",
            "filledSize": "0.025", "remainingSize": "0"}), later + 1);
        assert!((e.lanes[0].unconfirmed + 0.025).abs() < 1e-9);
        e.on_order_update(&json!({"clientId": ask, "orderId": "new", "state": "OPEN", "price": "160.45",
            "originalSize": "0.050", "filledSize": "0.010"}), later + 2);
        let live = resting(&e, &ask);
        assert_eq!(live.order_id.as_deref(), Some("new"));
        // The retried cancel named the client id, so it reaches the replacement too.
        assert_eq!(rows(&e, "arcus_cancel").last().unwrap()["by"], "client_id");
        assert_eq!(live.state, LiveState::Cancelling);
        assert!((e.lanes[0].unconfirmed + 0.035).abs() < 1e-9);
        e.on_arcus_reply(0, &ask, "cancel", Ok(arcus_api::Reply { status: 200,
            body: json!({"status": "CANCELED", "orderId": oid, "remainingSize": "0.05"}) }), later + 3);
        assert_eq!(resting(&e, &ask).order_id.as_deref(), Some("new"));
        assert_eq!(placed(&e).len(), 1);
        e.on_order_update(&json!({"clientId": ask, "orderId": "new", "state": "CANCELED", "price": "160.45",
            "originalSize": "0.050", "filledSize": "0.010"}), later + 4);
        assert!(e.lanes[0].orders.is_empty());
        assert!((e.lanes[0].unconfirmed + 0.035).abs() < 1e-9, "the replacement's cancel adds no fill");
    }

    #[tokio::test]
    async fn persistent_ioc_waits_for_open_order_sync_and_leaves_manual_orders_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        dead_port_arcus(&mut e);
        let manual = json!({"marketId": MARKETS[0].arcus_id, "orderId": "manual", "state": "OPEN", "side": "BUY"});
        e.on_order_update(&manual, now + 1_900);
        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now + 1_899, result: Ok(json!({"orders": []})) });
        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now + 1_901, result: Ok(json!({"orders": [manual]})) });
        for dt in (2_000..=4_200).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        assert!(placed(&e).is_empty());
        assert!(rows(&e, "arcus_cancel").is_empty());

        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now + 4_201, result: Ok(json!({"orders": []})) });
        for dt in (4_401..=6_401).step_by(200) {
            decide_at_sell_touch(&mut e, now + dt, (160.40, 160.41));
        }
        assert_eq!(placed(&e).len(), 1);
        assert_eq!(placed(&e)[0]["ioc"], true);
    }

    #[tokio::test]
    async fn taker_persistence_is_saved_per_market_and_defaults_off() {
        let dir = tempfile::tempdir().unwrap();
        let legacy = json!({"NVDA": {"taker_only": true}});
        std::fs::write(dir.path().join("params.json"), legacy.to_string()).unwrap();
        let (mut e, _hedges) = engine(dir.path());
        assert!(!e.lanes[0].params.take_persistence);
        enable_take_persistence(&mut e);
        let params = load_params(dir.path());
        assert!(params[0].take_persistence);
        assert!(params[0].taker_only);
        assert!(params[1..].iter().all(|p| !p.take_persistence));
        assert_eq!(e.snapshot()["markets"][0]["params"]["take_persistence"], true);
    }

    #[tokio::test]
    async fn auto_maker_gates_both_maker_entries_and_exits_by_distance_to_the_book() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        for k in (1..=700u64).rev() {
            warm_test_bands(&mut e.markets[0], 0.0, (now / 1000 - k) as f64);
        }
        hedged_nvda(&mut e, 0.1);
        e.on_command(Command::Params(0, serde_json::from_value(json!({"auto_maker": true})).unwrap()));
        e.lanes[0].armed = true;
        let rh = (159.90, 160.10);
        books_for(&mut e, 0, now, (159.98, 160.02), rh);
        e.decide_lane(0, now);
        assert!(placed(&e).is_empty(), "far entry and exit: {:?}", placed(&e));
        let frame = e.live_tick(now);
        let market = &frame["markets"][0];
        let gates = &market["auto_maker"];
        assert_eq!(gates["bid"]["quote_px"], 159.90);
        assert_eq!(gates["ask"]["quote_px"], 160.11);
        assert_eq!(gates["bid"]["limit_bps"], 1.0);
        assert_eq!(gates["ask"]["limit_bps"], 1.0);
        let point = &market["pt"];
        assert!((point[7].as_f64().unwrap() - 5.003).abs() < 0.01);
        assert!((point[8].as_f64().unwrap() - 5.621).abs() < 0.01);
        assert_eq!(&point.as_array().unwrap()[9..], &[json!(1.0), json!(2.0), json!(159.90), json!(160.11)]);
        assert_eq!(e.live_seed()["markets"][0]["points"][0], *point);

        books_for(&mut e, 0, now, (159.91, 160.02), rh);
        e.decide_lane(0, now);
        let entry = placed(&e).pop().unwrap();
        assert_eq!(placed(&e).len(), 1);
        assert_eq!(entry["side"], "bid");
        assert_eq!(entry["role"]["kind"], "entry");
        assert_eq!(entry["ioc"], false);

        books_for(&mut e, 0, now, (159.91, 160.10), rh);
        e.decide_lane(0, now);
        let exit = placed(&e).pop().unwrap();
        assert_eq!(placed(&e).len(), 2);
        assert_eq!(exit["side"], "ask");
        assert_eq!(exit["role"]["kind"], "exit");
        assert_eq!(exit["ioc"], false);
        assert_eq!(exit["reduce_only"], true);

        let cid = exit["client_id"].as_str().unwrap();
        let price = exit["price"].as_f64().unwrap();
        let qty = exit["qty"].as_f64().unwrap();
        e.on_event(order_update(cid, "OPEN", price, qty));
        assert_eq!(e.live_tick(now + 1)["markets"][0]["auto_maker"]["ask"]["limit_bps"], 2.0);
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));

        books_for(&mut e, 0, now, (159.91, 160.08), rh);
        e.decide_lane(0, now);
        assert_eq!(resting(&e, cid).state, LiveState::Open, "inside the pull threshold");

        let touch = Touch { bid: 159.91, ask: price, bid_size: 10.0, ask_size: qty };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth {
            bids: vec![(159.91, 10.0)], asks: vec![(price, qty), (160.16, 10.0)],
        }, at_ms: now });
        e.decide_lane(0, now);
        assert_eq!(resting(&e, cid).state, LiveState::Cancelling, "our own ask cannot keep the quote eligible");

        let later = now + 1_001;
        e.on_arcus_reply(0, cid, "cancel", Ok(arcus_api::Reply { status: 200,
            body: json!({"status": "CANCELED"}) }), later);
        e.decide_lane(0, later);
        assert_eq!(placed(&e).len(), 2, "a stale touch still showing the canceled order cannot trigger a repost");

        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: later + 1 });
        e.decide_lane(0, later + 1);
        assert_eq!(placed(&e).len(), 2, "another snapshot can still show our canceled order");

        books_for(&mut e, 0, later + 2, (159.91, 160.10), rh);
        e.decide_lane(0, later + 2);
        assert_eq!(placed(&e).len(), 3, "the next fresh book can trigger an eligible repost");
    }

    #[tokio::test]
    async fn auto_maker_keeps_taker_entry_and_exit_gates_live() {
        for (qty, role) in [(0.0, "entry"), (0.1, "exit")] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _hedges) = engine(dir.path());
            let now = now_ms();
            warm_nvda_for_takes(&mut e, now, qty);
            e.lanes[0].params.take_close = false;
            let taker_only_gates = e.lane_json(0, now)["take_at"].clone();
            let mut params = serde_json::to_value(&e.lanes[0].params).unwrap();
            params["taker_only"] = json!(false);
            params["auto_maker"] = json!(true);
            e.on_command(Command::Params(0, serde_json::from_value(params).unwrap()));
            assert_eq!(e.lane_json(0, now)["take_at"], taker_only_gates);

            books_for(&mut e, 0, now, (160.40, 160.41), (160.00, 160.10));
            e.decide_lane(0, now);
            let orders = placed(&e);
            assert_eq!(orders.len(), 1, "{orders:?}");
            assert_eq!(orders[0]["ioc"], true);
            assert_eq!(orders[0]["side"], "ask");
            assert_eq!(orders[0]["role"]["kind"], role);
            assert_eq!(orders[0]["reduce_only"], role == "exit");
        }
    }

    #[tokio::test]
    async fn auto_maker_avoids_posting_on_a_live_ioc_gate_during_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.lanes[0].params.taker_only = false;
        e.lanes[0].params.auto_maker = true;
        e.lanes[0].last_take_ms[side_index(Side::Ask)] = now;

        let rh = (160.00, 160.10);
        books_for(&mut e, 0, now, (160.40, 160.41), rh);
        e.decide_lane(0, now);
        assert!(placed(&e).is_empty(), "do not post a maker that the next IOC would need to cancel");

        let later = now + TAKE_COOLDOWN_MS;
        books_for(&mut e, 0, later, (160.40, 160.41), rh);
        e.decide_lane(0, later);
        let order = placed(&e).pop().unwrap();
        assert_eq!(order["side"], "ask");
        assert_eq!(order["ioc"], true);
    }

    #[tokio::test]
    async fn auto_maker_does_not_pull_a_repriced_quote_based_on_its_old_public_price() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_bps = 0.0;
        let now = now_ms();
        for k in (1..=700u64).rev() {
            warm_test_bands(&mut e.markets[0], 0.0, (now / 1000 - k) as f64);
        }
        hedged_nvda(&mut e, 0.1);
        e.lanes[0].params.auto_maker = true;
        e.lanes[0].params.maker_buy = false;
        e.lanes[0].armed = true;
        let spec = e.lanes[0].spec().unwrap();
        e.place(0, now, Side::Ask, Role::Exit, 160.06, 0.1, false, true, &spec, None);
        let cid = e.lanes[0].orders[0].client_id.clone();
        e.on_event(order_update(&cid, "OPEN", 160.06, 0.1));
        books_for(&mut e, 0, now, (159.90, 160.06), (159.90, 160.10));
        let touch = Touch { bid: 159.90, ask: 160.06, bid_size: 10.0, ask_size: 0.1 };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth { bids: vec![(159.90, 10.0)],
            asks: vec![(160.06, 0.1), (160.12, 10.0)] }, at_ms: now });
        e.decide_lane(0, now);
        assert_eq!(modifies(&e)[0]["price"], 160.11);
        e.on_arcus_reply(0, &cid, "modify", Ok(arcus_api::Reply { status: 200,
            body: json!({"status": "OPEN"}) }), now + 1);
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        e.decide_lane(0, now + 1);
        assert_eq!(resting(&e, &cid).state, LiveState::Open);
    }

    /// An auto-maker ask resting at 160.11, 0.6 bp under the external 160.12,
    /// on a warm Binance level with rh's mid (premium 0). `held` is the
    /// position (0.1 long: the ask is the exit). Cancels show as Cancelling.
    fn auto_maker_ask_resting(dir: &std::path::Path, smooth: bool, held: f64, role: Role) -> (Engine, String, u64) {
        let (mut e, _hedges) = engine(dir);
        let now = now_ms();
        for k in (1..=700u64).rev() {
            warm_test_bands(&mut e.markets[0], 0.0, (now / 1000 - k) as f64);
        }
        hedged_nvda(&mut e, held);
        e.lanes[0].params.auto_maker = true;
        e.lanes[0].params.maker_buy = false;
        e.lanes[0].params.bn_smooth = smooth;
        e.lanes[0].armed = true;
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        let spec = e.lanes[0].spec().unwrap();
        e.place(0, now, Side::Ask, role, 160.11, 0.1, false, role == Role::Exit, &spec, None);
        let cid = e.lanes[0].orders[0].client_id.clone();
        e.on_event(order_update(&cid, "OPEN", 160.11, 0.1));
        books_for(&mut e, 0, now, (159.90, 160.11), (159.90, 160.10));
        let touch = Touch { bid: 159.90, ask: 160.11, bid_size: 10.0, ask_size: 0.1 };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth { bids: vec![(159.90, 10.0)],
            asks: vec![(160.11, 0.1), (160.12, 10.0)] }, at_ms: now });
        // The usual gap is learned against rh's book, so Binance comes after it.
        for at in [now - 60_000, now - 30_000, now] {
            e.on_event(bn_book(at, 159.99, 160.01));
        }
        (e, cid, now)
    }

    fn modifies_of(e: &Engine, cid: &str) -> Vec<Value> {
        modifies(e).into_iter().filter(|m| m["client_id"] == cid).collect()
    }

    #[tokio::test]
    async fn smooth_auto_maker_modifies_a_pushed_quote_away_before_pulling_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.decide_lane(0, now);
        assert_eq!(resting(&e, &cid).state, LiveState::Open, "unpushed, within reach: it stays");
        let before = modifies_of(&e, &cid).len();
        // Binance's mid 3.1 bps over rh's: the ask is carried ~3.6 bps, past auto_maker_pull_bps.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let m = modifies_of(&e, &cid);
        assert_eq!(m.len(), before + 1, "moved away first: {m:?}");
        assert!(m.last().unwrap()["price"].as_f64().unwrap() > 160.11, "{m:?}");
        assert_ne!(resting(&e, &cid).state, LiveState::Cancelling);
        e.on_arcus_reply(0, &cid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN"}) }), now + 3);
        e.decide_lane(0, now + 3);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling, "then the auto-maker's pull");
    }

    #[tokio::test]
    async fn smooth_auto_maker_pulls_rather_than_chases_a_still_rising_lead() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.decide_lane(0, now);
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let moved = modifies_of(&e, &cid).len();
        e.on_arcus_reply(0, &cid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN"}) }), now + 3);
        // Binance keeps rising: the order is already out of the auto-maker's reach, so it comes down.
        e.on_event(bn_book(now + 4, 160.08, 160.10));
        e.decide_lane(0, now + 4);
        assert_eq!(modifies_of(&e, &cid).len(), moved, "no chase");
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn step_auto_maker_still_cancels_a_pushed_quote_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), false, 0.1, Role::Exit);
        e.decide_lane(0, now);
        let before = modifies_of(&e, &cid).len();
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert_eq!(modifies_of(&e, &cid).len(), before);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn smooth_auto_maker_cancels_when_the_pushed_candidate_has_another_role() {
        let dir = tempfile::tempdir().unwrap();
        // Flat: an ask can only be an entry, so the resting exit is not moved.
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.0, Role::Exit);
        let before = modifies_of(&e, &cid).len();
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert_eq!(modifies_of(&e, &cid).len(), before);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn guard_keep_moves_a_pushed_quote_out_and_never_pulls_it_for_the_push() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.lanes[0].params.retreat_bps = 0.0;
        e.lanes[0].params.guard_keep = true;
        e.decide_lane(0, now);
        let before = modifies_of(&e, &cid).len();
        // Binance's mid 3.1 bps over rh's: the ask is carried ~3.6 bps, past auto_maker_pull_bps.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let m = modifies_of(&e, &cid);
        assert_eq!(m.len(), before + 1, "moved away: {m:?}");
        let first = m.last().unwrap()["price"].as_f64().unwrap();
        assert!(first > 160.11, "{m:?}");
        e.on_arcus_reply(0, &cid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN"}) }), now + 3);
        e.decide_lane(0, now + 3);
        assert_eq!(resting(&e, &cid).state, LiveState::Open, "kept: the band itself is still by the book");
        // Binance keeps rising: the quote follows it out, by modify again.
        e.on_event(bn_book(now + 4, 160.08, 160.10));
        e.decide_lane(0, now + 4);
        let m = modifies_of(&e, &cid);
        assert_eq!(m.len(), before + 2, "{m:?}");
        assert!(m.last().unwrap()["price"].as_f64().unwrap() > first, "{m:?}");
        assert_ne!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn guard_keep_still_pulls_a_quote_once_the_band_is_away_from_the_book() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.lanes[0].params.guard_keep = true;
        e.decide_lane(0, now);
        assert_eq!(resting(&e, &cid).state, LiveState::Open);
        // The others' ask goes to 160.20, 5.6 bps past the band's 160.11: no lead, still pulled.
        let touch = Touch { bid: 159.90, ask: 160.11, bid_size: 10.0, ask_size: 0.1 };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now + 2 });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth { bids: vec![(159.90, 10.0)],
            asks: vec![(160.11, 0.1), (160.20, 10.0)] }, at_ms: now + 2 });
        e.decide_lane(0, now + 2);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn guard_keep_posts_a_new_quote_on_its_pushed_price() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.lanes[0].params.guard_keep = true;
        e.lanes[0].orders.clear();
        e.lanes[0].last_place_ms = [0, 0];
        // Pushed ~3.6 bps, past auto_maker_post_bps: nothing goes up, though the band is by the book.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert!(e.lanes[0].orders.is_empty(), "{:?}", e.lanes[0].orders.iter().map(|o| o.price).collect::<Vec<_>>());
    }

    /// The ask from `auto_maker_ask_resting`, as if Arcus had not answered its place yet.
    fn auto_maker_ask_on_its_way(dir: &std::path::Path) -> (Engine, String, u64) {
        let (mut e, cid, now) = auto_maker_ask_resting(dir, false, 0.1, Role::Exit);
        e.lanes[0].orders[0].state = LiveState::Placing;
        e.lanes[0].orders[0].order_id = None;
        (e, cid, now)
    }

    #[tokio::test]
    async fn a_quote_still_on_its_way_is_pulled_by_client_id_when_the_guard_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.decide_lane(0, now);
        assert!(rows(&e, "arcus_cancel").is_empty(), "still wanted: it stays");
        // 11-25 NVDA 13:34:54: the guard came on 1 ms after the place went out.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 1, "pulled before Arcus answers the place");
        assert_eq!((cancels[0]["client_id"].as_str(), cancels[0]["by"].as_str()), (Some(cid.as_str()), Some("client_id")));
        assert!(cancels[0]["order_id"].is_null());
        // The place lands after: the late OPEN does not revive it, and nothing is cancelled twice.
        e.on_event(order_update(&cid, "OPEN", 160.11, 0.1));
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        e.decide_lane(0, now + 3);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1);
        e.on_event(order_update(&cid, "CANCELED", 160.11, 0.1));
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != cid));
        assert_eq!(e.lanes[0].unconfirmed, 0.0, "no fill");
    }

    #[tokio::test]
    async fn a_client_id_cancel_reply_for_an_order_not_yet_seen_waits_for_the_orders_channel() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let done = arcus_api::Reply { status: 200, body: json!({"clientId": cid, "orderId": "o-late", "status": "CANCELED",
            "filledSize": "0", "remainingSize": "0.1"}) };
        e.on_arcus_reply(0, &cid, "cancel", Ok(done), now + 3);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling, "a later OPEN on the orders channel must still find it");
        e.on_event(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": cid, "orderId": "o-late", "state": "OPEN", "price": "160.11", "remainingSize": "0.1"}]}) });
        assert!(!e.notes.iter().any(|(_, n)| n.contains("leftover")), "not taken for a stranger's order");
        e.on_event(Event::ArcusAccount { channel: "orders".into(), snapshot: false, contents: json!({"orders": [
            {"clientId": cid, "orderId": "o-late", "state": "CANCELED", "price": "160.11", "remainingSize": "0.1"}]}) });
        assert!(e.lanes[0].orders.is_empty());
    }

    #[tokio::test]
    async fn a_refused_client_id_cancel_falls_back_to_the_order_id_once_arcus_shows_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let refused = arcus_api::Reply { status: 200, body: json!({"clientId": cid, "status": "REJECTED", "rejectionReason": "ORDER_NOT_FOUND"}) };
        e.on_arcus_reply(0, &cid, "cancel", Ok(refused), now + 3);
        let live = resting(&e, &cid);
        assert_eq!((live.state, live.client_cancel_failed), (LiveState::Placing, true));
        e.decide_lane(0, now + 4);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1, "no second client-id try");
        e.on_event(order_update(&cid, "OPEN", 160.11, 0.1));
        assert_eq!(resting(&e, &cid).state, LiveState::Open);
        e.decide_lane(0, now + 5);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 2);
        assert_eq!((cancels[1]["by"].as_str(), cancels[1]["order_id"].as_str()), (Some("order_id"), Some(format!("o-{cid}").as_str())));
    }

    #[tokio::test]
    async fn disarming_pulls_a_quote_still_on_its_way_by_client_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.lanes[0].armed = false;
        e.decide_lane(0, now);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!((cancels.len(), cancels[0]["by"].as_str()), (1, Some("client_id")));
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn auto_maker_takes_only_against_external_liquidity_and_pulls_a_crossing_own_quote() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.lanes[0].params.taker_only = false;
        e.lanes[0].params.auto_maker = true;
        e.lanes[0].params.maker_sell = false;
        let spec = e.lanes[0].spec().unwrap();
        e.place(0, now, Side::Bid, Role::Entry { pct: 90.0 }, 160.40, 0.1, false, false, &spec, None);
        let cid = e.lanes[0].orders[0].client_id.clone();
        e.on_event(order_update(&cid, "OPEN", 160.40, 0.1));
        let rh = (160.00, 160.10);
        books_for(&mut e, 0, now, (160.40, 160.41), rh);
        let touch = Touch { bid: 160.40, ask: 160.41, bid_size: 0.1, ask_size: 10.0 };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth { bids: vec![(160.40, 0.1), (160.20, 10.0)],
            asks: vec![(160.41, 10.0)] }, at_ms: now });
        e.decide_lane(0, now);
        assert_eq!(placed(&e).len(), 1, "our own bid cannot trigger a sell IOC");

        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        e.on_event(Event::ArcusBook { market: 0, touch: Touch { bid_size: 10.1, ..touch }, at_ms: now + 1 });
        e.decide_lane(0, now + 1);
        assert_eq!(placed(&e).len(), 1, "wait for the crossing bid to cancel");
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn enabling_auto_maker_preserves_a_just_disabled_maker_side() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.taker_only = true;
        let changes = |v: Value| v.as_object().unwrap().clone();
        e.on_command(Command::PatchParams(0, changes(json!({"maker_sell": false}))));
        e.on_command(Command::PatchParams(0, changes(json!({"taker_only": false, "auto_maker": true}))));
        let params = &e.lanes[0].params;
        assert!(params.auto_maker);
        assert!(!params.taker_only);
        assert!(!params.maker_sell);
        e.on_command(Command::PatchParams(0, changes(json!({"auto_maker_pull_bps": 0.5}))));
        assert_eq!(e.lanes[0].params.auto_maker_pull_bps, 2.0, "reject inverted thresholds");
    }

    fn warm_nvda_for_takes(e: &mut Engine, now: u64, qty: f64) {
        for k in 0..700u64 {
            warm_test_bands(&mut e.markets[0], 10.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(e, now);
        hedged_nvda(e, qty);
        e.lanes[0].params.taker_only = true;
        e.lanes[0].params.max_position_usd = 1_000.0;
        e.lanes[0].params.tiers[0].size_usd = 100.0;
        e.lanes[0].armed = true;
    }

    #[tokio::test]
    async fn nvda_incident_ack_does_not_release_the_ioc_before_its_late_fill() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 4.9);
        e.decide(now);
        let order = placed(&e).pop().expect("first NVDA entry");
        let cid = order["client_id"].as_str().unwrap();
        e.on_arcus_reply(0, cid, "place", Ok(arcus_api::Reply {
            status: 202, body: json!({"orderId": format!("o-{cid}"), "status": "ACCEPTED"}),
        }), now + 80);

        for k in 1..=7 {
            let at = now + TAKE_COOLDOWN_MS * k;
            books(&mut e, at);
            e.decide(at);
            assert_eq!(placed(&e).len(), 1, "accepted IOC must occupy the lane");
        }

        let at = now + 33_000;
        books(&mut e, at);
        e.on_event(order_update(cid, "FILLED", 160.00, 0.0));
        e.decide(at);
        assert_eq!(placed(&e).len(), 1, "the position has yet to reflect the fill");
        e.set_arcus_pos(0, 4.9 + order["qty"].as_f64().unwrap(), None, at, true);
        assert!(e.lanes[0].orders.is_empty() && e.lanes[0].unconfirmed_since.is_none());
    }

    #[tokio::test]
    async fn nvda_ioc_timeout_keeps_its_reservation_until_matching_terminal_history() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 4.9);
        e.decide(now);
        let order = placed(&e).pop().unwrap();
        let cid = order["client_id"].as_str().unwrap();

        e.on_arcus_reply(0, cid, "place", Err("request timed out".into()), now + 5_000);
        e.on_arcus_reply(0, cid, "ioc_status", Ok(arcus_api::Reply { status: 404, body: Value::Null }), now + 8_000);
        e.stuck_cancels(0, now + 15_000);
        assert_eq!(e.lanes[0].orders.len(), 1, "a timeout and 404 cannot prove the order is gone");

        let history = |id| Ok(arcus_api::Reply { status: 200, body: json!({"orders": [
            {"clientId": id, "status": "CANCELED", "filledSize": "0.2", "remainingSize": "0"}
        ]}) });
        e.on_arcus_reply(0, cid, "ioc_status", history("another-order"), now + 18_000);
        assert_eq!(e.lanes[0].orders.len(), 1, "a different order cannot release our reservation");
        e.on_arcus_reply(0, cid, "ioc_status", history(cid), now + 28_000);
        assert!(e.lanes[0].orders.is_empty());
        assert!((e.lanes[0].unconfirmed - 0.2).abs() < 1e-9, "only the partial fill is pending confirmation");
        e.set_arcus_pos(0, 5.1, None, now + 28_010, true);
        assert!(e.lanes[0].unconfirmed_since.is_none());
        assert!(e.lanes[0].arcus_pos_confirmed);
    }

    #[tokio::test]
    async fn nvda_position_reconciliation_rejects_stale_pre_fill_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 4.9);
        e.decide(now);
        let order = placed(&e).pop().unwrap();
        let cid = order["client_id"].as_str().unwrap();
        e.on_event(order_update(cid, "FILLED", 160.00, 0.0));
        let at = now + TAKE_COOLDOWN_MS + 100;
        books(&mut e, at);
        e.decide(at);
        e.reconcile_arcus(0, 4.9, None, Some(5), at);
        e.decide(at);
        assert_eq!(placed(&e).len(), 1, "an old position cannot release the filled IOC");
        e.reconcile_arcus(0, 4.9 + order["qty"].as_f64().unwrap(), None, Some(6), at);
        assert!(e.lanes[0].unconfirmed_since.is_none());
    }

    #[tokio::test]
    async fn nvda_flatten_waits_for_a_pending_entry_even_when_currently_flat() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.decide(now);
        let order = placed(&e).pop().unwrap();
        let cid = order["client_id"].as_str().unwrap();
        e.on_command(Command::Flatten(0));
        e.decide(now);
        assert!(e.lanes[0].flattening, "the unresolved entry can still fill");
        e.on_event(order_update(cid, "EXPIRED", 160.00, order["qty"].as_f64().unwrap()));
        e.decide(now);
        assert!(!e.lanes[0].flattening);
    }

    #[tokio::test]
    async fn nvda_entry_respects_cap_at_the_arcus_touch_even_when_rh_is_lower() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.lanes[0].arcus_pos = Some(-6.0);
        e.lanes[0].rh_pos = Some(6.0);
        books_for(&mut e, 0, now, (162.00, 162.10), (160.00, 160.10));
        e.decide(now);
        let order = placed(&e).pop().expect("a smaller opening clip still fits");
        assert_eq!(order["side"], "ask");
        let qty = order["qty"].as_f64().unwrap();
        assert!((6.0 + qty) * 162.05 <= 1_000.0 + 1e-8, "oversized IOC: {qty}");
    }

    #[tokio::test]
    async fn nvda_start_above_cap_works_down_the_position_then_leaves_exit_only() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 10.0139);
        e.lanes[0].armed = false;
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        e.arcus_key_ok = Some(true);
        e.rh_key = Some((true, String::new()));
        e.lanes[0].rh_imf_min = Some(500);
        e.lanes[0].rh_imf_read = Some(Some(500));

        e.on_command(Command::Arm(0));
        e.decide(now);
        assert!(e.lanes[0].armed, "Start halted: {:?}", e.lanes[0].halt);
        assert_eq!(e.snapshot()["markets"][0]["exit_only"], true);
        assert!(placed(&e).is_empty(), "the bid must not add inventory");
        books_for(&mut e, 0, now, (160.50, 160.60), (160.00, 160.10));
        e.decide(now);
        let order = placed(&e).pop().expect("a close that reaches the exit level");
        assert_eq!((order["side"].as_str(), order["reduce_only"].as_bool()), (Some("ask"), Some(true)));
        e.on_event(order_update(order["client_id"].as_str().unwrap(), "CANCELED", 160.5, order["qty"].as_f64().unwrap()));
        e.lanes[0].arcus_pos = Some(6.0);
        e.lanes[0].rh_pos = Some(-6.0);
        e.decide(now);
        assert_eq!(e.snapshot()["markets"][0]["exit_only"], false);
    }

    #[tokio::test]
    async fn a_lowered_cap_cancels_resting_entries_and_keeps_reduce_only_exits() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 6.28);
        e.lanes[0].params.taker_only = false;
        e.lanes[0].params.max_position_usd = 1_200.0;
        e.decide(now);
        let orders = placed(&e);
        let entry = orders.iter().find(|o| o["role"]["kind"] == "entry").unwrap();
        let exit = orders.iter().find(|o| o["role"]["kind"] == "exit").unwrap();
        let entry_id = entry["client_id"].as_str().unwrap();
        let exit_id = exit["client_id"].as_str().unwrap();
        for (cid, order) in [(entry_id, entry), (exit_id, exit)] {
            e.on_event(order_update(cid, "OPEN", order["price"].as_f64().unwrap(), order["qty"].as_f64().unwrap()));
        }
        let http = reqwest::Client::builder().proxy(reqwest::Proxy::all("http://127.0.0.1:9").unwrap()).build().unwrap();
        e.setup.arcus = Some(Arc::new(arcus_api::Client::new(http, &[7; 32], "0x0000000000000000000000000000000000000001", 0).unwrap()));
        e.lanes[0].rh_pos = None;
        let params = Params { max_position_usd: 1_000.0, ..e.lanes[0].params.clone() };
        e.on_command(Command::Params(0, params));
        e.decide(now);

        assert!(e.lanes[0].armed && e.lanes[0].exit_only, "the Arcus cap applies before the hedge position is known");
        assert_eq!(resting(&e, entry_id).state, LiveState::Cancelling);
        let remaining_exit = resting(&e, exit_id);
        assert!(remaining_exit.reduce_only && remaining_exit.state == LiveState::Open);
        assert_eq!(placed(&e).len(), 2);
    }

    #[tokio::test]
    async fn nvda_confirmed_over_cap_position_is_fully_hedged_while_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 8.7434);
        books_for(&mut e, 0, now, (137.00, 137.02), (137.23, 137.25));
        e.lanes[0].armed = false;
        e.lanes[0].arcus_pos = None;
        e.markets[0].arcus = None;
        let rest = || Event::ArcusPositionsRest(Ok(json!({"positions": {"28": {
            "marketId": 28, "size": "10.0139", "side": "LONG", "sequenceNumber": 6,
        }}})));
        e.on_event(rest());
        e.decide(now);
        assert!(hedges.try_recv().is_err(), "a single REST snapshot cannot lift the hedge cap");
        e.on_event(arcus_position("10.0139", 6));
        e.on_event(rest());
        e.decide(now);
        let hedge = hedges.try_recv().expect("hedge the remaining 1.2705 NVDA even without an Arcus public book");
        assert!(hedge.is_ask && (hedge.qty - 1.2705).abs() < 1e-8, "hedged {}", hedge.qty);
    }

    #[tokio::test]
    async fn nvda_disarmed_delta_warns_once_without_changing_the_existing_halt() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 10.0139);
        e.lanes[0].armed = false;
        e.lanes[0].halt = Some("Arcus position is over the cap".into());
        e.lanes[0].rh_pos = Some(-8.7434);
        let spec = e.lanes[0].spec().unwrap();
        e.safety(0, now, Some(137.24), &spec);
        e.safety(0, now + 10_001, Some(137.24), &spec);
        e.safety(0, now + 15_001, Some(137.24), &spec);
        assert_eq!(e.db.rows("unhedged").len(), 1);
        assert_eq!(e.lanes[0].halt.as_deref(), Some("Arcus position is over the cap"));
    }

    #[tokio::test]
    async fn nvda_oracle_stall_blocks_takes_only_until_the_oracle_moves() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        let mut cfg = serde_json::to_value(&e.lanes[0].params).unwrap();
        cfg["oracle_stall_move_bps"] = json!(10.0);
        e.lanes[0].params = serde_json::from_value(cfg).unwrap();
        books_for(&mut e, 0, now, (160.20, 160.30), (160.00, 160.10));
        e.on_event(Event::ArcusRef { market: 0, oracle: Some(160.00), mark: Some(160.20), at_ms: now });
        let later = now + 5_001;
        books_for(&mut e, 0, later, (160.20, 160.30), (160.31, 160.42));
        e.on_event(Event::ArcusRef { market: 0, oracle: Some(160.00), mark: Some(160.25), at_ms: later });
        e.decide(later);
        assert!(placed(&e).is_empty(), "take sent against a frozen oracle");
        e.on_event(Event::ArcusRef { market: 0, oracle: Some(160.31), mark: Some(160.25), at_ms: later + 1 });
        e.decide(later + 1);
        assert_eq!(placed(&e).len(), 1);
    }

    #[test]
    fn rejects_out_of_range_params() {
        assert!(validate(&Params::default()).is_ok());
        assert!(validate(&Params { halflife_s: 999, ..Params::default() }).is_err());
        assert!(validate(&Params { max_position_usd: 20_000.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { max_position_usd: 20_001.0, ..Params::default() }).is_err());
        assert!(validate(&Params { tiers: vec![], ..Params::default() }).is_err());
        // Clips past $100 for the topped-up account (11-15), up to $2,000 and never past the cap.
        let clip = |usd: f64, max: f64| Params {
            tiers: vec![ladder::Tier { pct: 90.0, size_usd: usd, buy: true, sell: true }], max_position_usd: max, ..Params::default() };
        assert!(validate(&clip(500.0, 1_000.0)).is_ok());
        assert!(validate(&clip(2_000.0, 20_000.0)).is_ok());
        assert!(validate(&clip(2_001.0, 20_000.0)).is_err());
        assert!(validate(&clip(600.0, 500.0)).is_err(), "a clip over the position cap");
        assert!(validate(&clip(9.0, 1_000.0)).is_err(), "rh's $10 minimum");
        assert!(validate(&Params { bn_trigger_bps: 0.1, ..Params::default() }).is_err());
        assert!(validate(&Params { bn_halflife_s: 5, ..Params::default() }).is_err());
        assert!(validate(&Params { bn_min_budget: 500.0, ..Params::default() }).is_err());
        assert!(validate(&Params { toward_hold_ms: 20_000, ..Params::default() }).is_err());
        assert!(validate(&Params { take_bps: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { take_bps: -0.1, ..Params::default() }).is_err());
        assert!(validate(&Params { take_bps: 50.1, ..Params::default() }).is_err());
    }

    /// The engine armed and flat on a warm NVDA band, with rh's book given level by level.
    fn armed_on_depth(e: &mut Engine, now: u64, bids: Vec<(f64, f64)>, asks: Vec<(f64, f64)>) {
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(e, now);
        let t = Touch { bid: bids[0].0, ask: asks[0].0, bid_size: bids[0].1, ask_size: asks[0].1 };
        e.on_event(Event::RhBook { market: 0, touch: t, depth: Depth { bids, asks }, at_ms: now });
        hedged_nvda(e, 0.0);
        e.lanes[0].armed = true;
    }

    fn placed_price(e: &Engine, side: &str) -> Option<f64> {
        placed(e).iter().find(|o| o["side"] == side).and_then(|o| o["price"].as_f64())
    }

    #[tokio::test]
    async fn with_depth_on_quotes_are_priced_past_a_sliver_at_the_rh_touch() {
        // 0.03 NVDA (~$5) at rh's bid, real size 5 cents under it; the clip is $12.
        let bids = vec![(160.00, 0.03), (159.95, 10.0)];
        let asks = vec![(160.10, 10.0)];
        let now = now_ms();
        let dir = tempfile::tempdir().unwrap();
        let (mut raw, _h) = engine(dir.path());
        armed_on_depth(&mut raw, now, bids.clone(), asks.clone());
        raw.handle(Event::Alive { venue: 0, at_ms: now });
        let dir2 = tempfile::tempdir().unwrap();
        let (mut deep, _h2) = engine(dir2.path());
        armed_on_depth(&mut deep, now, bids, asks);
        deep.lanes[0].params.depth_mult = 1.0;
        deep.handle(Event::Alive { venue: 0, at_ms: now });
        let (r, d) = (placed_price(&raw, "bid").unwrap(), placed_price(&deep, "bid").unwrap());
        assert!((r - d - 0.05).abs() < 0.011, "bid {r} -> {d}");
        assert_eq!(placed_price(&raw, "ask"), placed_price(&deep, "ask"), "the ask side had the size");
        let s = deep.snapshot();
        assert_eq!(s["markets"][0]["rh_depth"]["bid"].as_f64(), Some(159.95), "{}", s["markets"][0]["rh_depth"]);
        assert_eq!(s["markets"][0]["rh_depth"]["thin"], json!({"bid": false, "ask": false}));
    }

    #[tokio::test]
    async fn the_live_frame_marks_the_rh_level_the_band_is_priced_from() {
        let bids = vec![(160.00, 0.03), (159.95, 10.0)];
        let asks = vec![(160.10, 10.0)];
        let now = now_ms();
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        armed_on_depth(&mut e, now, bids, asks);
        e.lanes[0].params.depth_mult = 1.0;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let frame = e.live_tick(now);
        let r = &frame["markets"][0]["ref"];
        assert_eq!(r["bid"], json!({"px": 159.95, "touch": 160.00, "thin": false, "led": 159.95}), "{r}");
        assert_eq!(r["ask"], json!({"px": 160.10, "touch": 160.10, "thin": false, "led": 160.10}), "{r}");
        assert_eq!(r["mult"], json!(1.0));
        let qty = e.lanes[0].clip() / 160.05;
        assert!((r["qty"].as_f64().unwrap() - qty).abs() < 1e-9, "{r}");
        // The same level the state reports and the quotes were priced from.
        assert_eq!(e.snapshot()["markets"][0]["rh_depth"]["bid"], r["bid"]["px"]);
        // SPY has no books, so nothing is priced and nothing is marked.
        assert_eq!(frame["markets"][1]["ref"], Value::Null);
    }

    #[tokio::test]
    async fn an_entry_waits_while_rh_cannot_hedge_its_clip_but_the_other_side_quotes() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        let now = now_ms();
        // rh's bids hold 0.05 NVDA in all: a $12 bid entry could not be sold there.
        armed_on_depth(&mut e, now, vec![(160.00, 0.03), (159.99, 0.02)], vec![(160.10, 10.0)]);
        e.lanes[0].params.depth_mult = 1.0;
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let sides: Vec<String> = placed(&e).iter().map(|o| o["side"].as_str().unwrap().to_owned()).collect();
        assert_eq!(sides, ["ask"], "{:?}", placed(&e));
        let s = e.snapshot();
        assert_eq!(s["markets"][0]["rh_depth"]["thin"], json!({"bid": true, "ask": false}));
        assert!(s["markets"][0]["wanted"].as_array().unwrap().iter().all(|q| q["side"] == "ask"), "{}", s["markets"][0]["wanted"]);
        let thin: Vec<Value> = e.db.rows("rh_thin");
        assert_eq!(thin.len(), 1, "{thin:?}");
        assert_eq!((thin[0]["side"].as_str(), thin[0]["on"].as_bool()), (Some("bid"), Some(true)));
    }

    #[tokio::test]
    async fn a_taker_entry_waits_while_rh_cannot_hedge_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        let now = now_ms();
        // Selling on Arcus hedges by buying rh's asks, which hold 0.02 NVDA.
        armed_on_depth(&mut e, now, vec![(160.00, 10.0)], vec![(160.10, 0.02)]);
        e.lanes[0].params.taker_only = true;
        e.lanes[0].params.depth_mult = 1.0;
        // Arcus's bid at 160.05 clears the sell gate (see the taker_only test above).
        books_for(&mut e, 0, now, (160.05, 160.15), (160.00, 160.10));
        e.on_event(Event::RhBook { market: 0, touch: Touch { bid: 160.00, ask: 160.10, bid_size: 10.0, ask_size: 0.02 },
            depth: Depth { bids: vec![(160.00, 10.0)], asks: vec![(160.10, 0.02)] }, at_ms: now });
        e.handle(Event::Alive { venue: 0, at_ms: now });
        assert!(placed(&e).is_empty(), "{:?}", placed(&e));
        // Size back on rh's ask: the same take goes.
        e.on_event(Event::RhBook { market: 0, touch: Touch { bid: 160.00, ask: 160.10, bid_size: 10.0, ask_size: 10.0 },
            depth: Depth { bids: vec![(160.00, 10.0)], asks: vec![(160.10, 10.0)] }, at_ms: now });
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let o = placed(&e);
        assert_eq!(o.len(), 1, "{o:?}");
        assert_eq!((o[0]["side"].as_str(), o[0]["ioc"].as_bool()), (Some("ask"), Some(true)));
    }

    #[test]
    fn rh_depth_multiple_is_0_to_20() {
        assert!(validate(&Params { depth_mult: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { depth_mult: 20.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { depth_mult: 20.5, ..Params::default() }).is_err());
        assert!(validate(&Params { depth_mult: -1.0, ..Params::default() }).is_err());
    }

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32, sec: u32) -> u64 {
        use chrono::TimeZone;
        chrono::Utc.with_ymd_and_hms(y, mo, d, h, mi, sec).unwrap().timestamp_millis() as u64
    }

    #[test]
    fn the_opening_minutes_count_from_930_in_new_york() {
        assert!(!in_opening_minutes(utc(2026, 11, 24, 14, 35, 0), 0), "0 = off");
        assert!(!in_opening_minutes(utc(2026, 11, 24, 20, 50, 0), 0), "0 = off even at MOC");
        assert!(!in_opening_minutes(utc(2026, 11, 24, 14, 24, 59), 30));
        assert!(in_opening_minutes(utc(2026, 11, 24, 14, 25, 0), 30), "9:25 EST pre-open");
        assert!(in_opening_minutes(utc(2026, 11, 24, 14, 29, 59), 30), "9:29:59 EST pre-open");
        assert!(in_opening_minutes(utc(2026, 11, 24, 14, 30, 0), 30), "9:30 EST is 14:30 UTC");
        assert!(in_opening_minutes(utc(2026, 11, 24, 14, 59, 59), 30));
        assert!(!in_opening_minutes(utc(2026, 11, 24, 15, 0, 0), 30));
        assert!(in_opening_minutes(utc(2026, 6, 16, 13, 30, 0), 30), "9:30 EDT is 13:30 UTC");
        assert!(!in_opening_minutes(utc(2026, 6, 16, 14, 30, 0), 30));
        assert!(!in_opening_minutes(utc(2026, 11, 28, 14, 35, 0), 30), "Saturday: no open");
    }

    #[test]
    fn the_opening_pause_is_0_to_120_minutes() {
        assert!(validate(&Params { open_pause_min: 0, ..Params::default() }).is_ok());
        assert!(validate(&Params { open_pause_min: 120, ..Params::default() }).is_ok());
        assert!(validate(&Params { open_pause_min: 121, ..Params::default() }).is_err());
    }

    /// Armed and flat on a warm band at `t`, entries resting and acknowledged,
    /// all on the given clock (handle() would decide on the wall clock).
    fn quoting_at(e: &mut Engine, t: u64) -> Vec<String> {
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (t / 1000 - 700 + k) as f64);
        }
        books(e, t);
        hedged_nvda(e, 0.0);
        e.lanes[0].armed = true;
        e.decide_lane(0, t);
        let entries = placed(e);
        assert!(!entries.is_empty(), "quotes go up before the pause");
        for o in &entries {
            e.on_event(order_update(o["client_id"].as_str().unwrap(), "OPEN", o["price"].as_f64().unwrap(), o["qty"].as_f64().unwrap()));
        }
        entries.iter().map(|o| o["client_id"].as_str().unwrap().to_owned()).collect()
    }

    fn probes(e: &Engine) -> Vec<Value> {
        placed(e).into_iter().filter(|o| o["client_id"].as_str().unwrap().starts_with('p')).collect()
    }

    #[tokio::test]
    async fn the_opening_pause_pulls_our_quotes_and_puts_up_nothing_but_a_probe() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let quotes = quoting_at(&mut e, utc(2026, 11, 24, 14, 29, 0));
        e.lanes[0].params.open_pause_min = 30;
        dead_port_arcus(&mut e);
        let at = utc(2026, 11, 24, 14, 35, 0);
        books(&mut e, at);
        let before = placed(&e).len();
        e.decide_lane(0, at);
        for q in &quotes {
            assert_eq!(resting(&e, q).state, LiveState::Cancelling, "{q} is pulled");
        }
        let new: Vec<Value> = placed(&e).into_iter().skip(before).collect();
        assert_eq!(new.len(), 1, "{new:?}");
        assert!(new[0]["client_id"].as_str().unwrap().starts_with('p'), "only a probe: {new:?}");
    }

    #[tokio::test]
    async fn the_opening_pause_still_hedges() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let at = utc(2026, 11, 24, 14, 35, 0);
        nvda_to_hedge(&mut e, at);
        e.lanes[0].armed = true;
        e.lanes[0].params.open_pause_min = 30;
        e.tick(at);
        assert!(hedges.try_recv().is_ok(), "an unhedged fill is still hedged on rh");
    }

    /// The probe times Arcus without risk: a minimum post-only order 2% off
    /// the touch, pulled the moment Arcus shows it, one every PROBE_EVERY_MS,
    /// alternating sides.
    #[tokio::test]
    async fn the_opening_pause_times_arcus_with_a_probe_pulled_as_soon_as_it_shows() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        quoting_at(&mut e, utc(2026, 11, 24, 14, 29, 0));
        e.lanes[0].params.open_pause_min = 30;
        dead_port_arcus(&mut e);
        let at = utc(2026, 11, 24, 14, 35, 0);
        books(&mut e, at);
        e.decide_lane(0, at);
        let p = probes(&e).pop().expect("a probe");
        let (cid, price, qty) = (p["client_id"].as_str().unwrap().to_owned(), p["price"].as_f64().unwrap(), p["qty"].as_f64().unwrap());
        assert_eq!(p["ioc"], false, "post-only, never a taker");
        assert!(price <= 159.90 * 0.98 || price >= 160.00 * 1.02, "2% off the 159.90/160.00 touch: {price}");
        assert!((5.0..6.0).contains(&(price * qty)), "the minimum order: {}", price * qty);

        e.on_event(order_update(&cid, "OPEN", price, qty));
        books(&mut e, at + 50);
        e.decide_lane(0, at + 50);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling, "pulled as soon as it shows");

        e.on_event(order_update(&cid, "CANCELED", price, qty));
        books(&mut e, at + 100);
        e.decide_lane(0, at + 100);
        assert_eq!(probes(&e).len(), 1, "the next waits PROBE_EVERY_MS");
        books(&mut e, at + PROBE_EVERY_MS);
        e.decide_lane(0, at + PROBE_EVERY_MS);
        let all = probes(&e);
        assert_eq!(all.len(), 2);
        assert_ne!(all[0]["side"], all[1]["side"], "sides alternate");
    }

    #[tokio::test]
    async fn a_probe_is_not_drawn_as_our_quote_on_the_live_chart() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        quoting_at(&mut e, utc(2026, 11, 24, 14, 29, 0));
        e.lanes[0].params.open_pause_min = 30;
        dead_port_arcus(&mut e);
        let at = utc(2026, 11, 24, 14, 35, 0);
        books(&mut e, at);
        e.decide_lane(0, at);
        let p = probes(&e).pop().expect("a probe");
        // The quotes from before the pause come down first.
        let pulled: Vec<Live> = e.lanes[0].orders.iter().filter(|o| !o.probe()).cloned().collect();
        assert!(!pulled.is_empty() && pulled.iter().all(|o| o.state == LiveState::Cancelling));
        for o in pulled {
            e.on_event(order_update(&o.client_id, "CANCELED", o.price, o.qty));
        }
        e.on_event(order_update(p["client_id"].as_str().unwrap(), "OPEN", p["price"].as_f64().unwrap(), p["qty"].as_f64().unwrap()));
        // 11-25 14:30-14:55: probes 2% off the touch stretched the chart to ±200 bp.
        let frame = e.live_tick(at + 10);
        let pt = &frame["markets"][0]["pt"];
        assert!(pt[5].is_null() && pt[6].is_null(), "{pt}");
        assert_eq!(frame["markets"][0]["orders"].as_array().unwrap().len(), 1, "the ladders still show it");
    }

    #[tokio::test]
    async fn after_the_opening_pause_its_last_probe_comes_down_before_any_quote() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let quotes = quoting_at(&mut e, utc(2026, 11, 24, 14, 29, 0));
        e.lanes[0].params.open_pause_min = 30;
        dead_port_arcus(&mut e);
        let last = utc(2026, 11, 24, 14, 59, 59);
        books(&mut e, last);
        e.decide_lane(0, last);
        for q in &quotes {
            let o = resting(&e, q);
            e.on_event(order_update(q, "CANCELED", o.price, o.qty));
        }
        let p = probes(&e).pop().expect("a probe");
        let cid = p["client_id"].as_str().unwrap().to_owned();

        let after = utc(2026, 11, 24, 15, 0, 1);
        books(&mut e, after);
        let n = placed(&e).len();
        e.decide_lane(0, after);
        assert_eq!(placed(&e).len(), n, "nothing new while the probe is still up");
        e.on_event(order_update(&cid, "OPEN", p["price"].as_f64().unwrap(), p["qty"].as_f64().unwrap()));
        books(&mut e, after + 10);
        e.decide_lane(0, after + 10);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        assert_eq!(placed(&e).len(), n);

        e.on_event(order_update(&cid, "CANCELED", p["price"].as_f64().unwrap(), p["qty"].as_f64().unwrap()));
        books(&mut e, after + 2_000);
        e.decide_lane(0, after + 2_000);
        let back: Vec<Value> = placed(&e).into_iter().skip(n).collect();
        assert!(!back.is_empty() && back.iter().all(|o| o["client_id"].as_str().unwrap().starts_with('q')), "quotes return: {back:?}");
    }

    #[tokio::test]
    async fn a_refused_probe_is_no_strike_and_ends_probing_for_that_window() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        quoting_at(&mut e, utc(2026, 11, 24, 14, 29, 0));
        e.lanes[0].params.open_pause_min = 30;
        let at = utc(2026, 11, 24, 14, 35, 0);
        books(&mut e, at);
        e.decide_lane(0, at);
        let cid = probes(&e).pop().expect("a probe")["client_id"].as_str().unwrap().to_owned();
        e.on_arcus_reply(0, &cid, "place", Ok(arcus_api::Reply { status: 200,
            body: json!({"status": "REJECTED", "rejectionReason": "PRICE_OUT_OF_BAND"}) }), at + 40);
        assert_eq!(e.lanes[0].rejects, 0, "a probe is no strike");
        assert!(e.lanes[0].armed);
        for k in 1..=3 {
            books(&mut e, at + k * PROBE_EVERY_MS);
            e.decide_lane(0, at + k * PROBE_EVERY_MS);
        }
        assert_eq!(probes(&e).len(), 1, "no more probes this window");
    }

    #[tokio::test]
    async fn every_arcus_order_request_logs_when_it_was_decided_sent_and_answered() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, _) = resting_entries(&mut e, now);
        e.on_event(Event::ArcusReply { market: 0, client_id: bid.clone(), action: "cancel",
            result: Ok(arcus_api::Reply { status: 200, body: json!({"status": "CANCELED", "updateTime": (now + 30) * 1000}) }),
            timing: Timing { decided_ms: now, sent_ms: now + 2, done_ms: now + 45 } });
        e.on_event(Event::ArcusReply { market: 0, client_id: "q-lost".into(), action: "place",
            result: Err("timed out".into()), timing: Timing { decided_ms: now, sent_ms: now + 1, done_ms: now + 5_001 } });
        let rows = e.db.rows("arcus_timing");
        assert_eq!(rows.len(), 2, "{rows:?}");
        let c = &rows[0];
        assert_eq!((c["action"].as_str(), c["client_id"].as_str()), (Some("cancel"), Some(bid.as_str())));
        assert_eq!((c["decided_ms"].as_u64(), c["sent_ms"].as_u64(), c["done_ms"].as_u64()), (Some(now), Some(now + 2), Some(now + 45)));
        assert_eq!((c["arcus_ms"].as_u64(), c["http_status"].as_u64()), (Some(now + 30), Some(200)));
        assert_eq!(c["status"], "CANCELED");
        assert!(rows[1]["http_status"].is_null() && rows[1]["done_ms"].as_u64() == Some(now + 5_001));
    }

    /// Arcus long `qty` NVDA (a fresh snapshot), rh as it stands.
    fn arcus_long(e: &mut Engine, qty: f64) {
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": format!("{qty}")}}}) });
    }

    fn acked(e: &mut Engine, h: &HedgeOrder, tx: &str) {
        e.on_event(Event::HedgeSent { client_order_index: 0, id: h.id, result: Ok(rh::Sent { tx_hash: tx.into() }) });
    }

    /// Our rh sell of `qty` traded in the tx `tx`.
    fn rh_sold(e: &mut Engine, id: u64, qty: f64, tx: &str) {
        e.on_event(Event::RhAccount { snapshot: false, frame: json!({"trades": {"15": [
            {"trade_id": id, "market_id": 15, "size": format!("{qty:.4}"), "price": "160.00", "tx_hash": tx,
             "ask_account_id": 1000, "bid_account_id": 5}]}}) });
    }

    /// The sell hedge of a 0.075 NVDA Arcus long, sent after Binance's book
    /// moves to `bn` (rh 160.00/160.10, Binance usually ~3.1 bp under it).
    fn hedge_after_binance(on: bool, bn: (f64, f64)) -> (HedgeOrder, f64) {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_bn_lead = on;
        let now = now_ms();
        books(&mut e, now);
        binance_warm(&mut e, now);
        e.on_event(bn_book(now + 1, bn.0, bn.1));
        let lead = e.lead(0, now + 1).unwrap();
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}}) });
        e.tick(now + 1);
        (hedges.try_recv().expect("the hedge"), lead)
    }

    /// 11-25 NVDA 14:25:00: rh's bid sat ~24 bp over the market through its
    /// 300 ms bump. Both sell IOCs at the touch less 15 bp missed, and the
    /// retry 3.4 s later sold 5.5 bp under plan.
    #[tokio::test]
    async fn a_hedge_carries_a_binance_lead_rh_has_not_caught_up_with() {
        let (off, _) = hedge_after_binance(false, (159.60, 159.62));
        assert!(off.is_ask && (off.price - 159.76).abs() < 0.011, "off: the touch less 15 bp: {}", off.price);
        let (on, lead) = hedge_after_binance(true, (159.60, 159.62));
        assert!(lead < -20.0, "{lead}");
        let room = 160.00 * (1.0 - (15.0 - lead) / 1e4);
        assert!(on.price <= room + 0.011 && on.price >= room - 0.011, "carried by the lead: {} vs {room}", on.price);
        // Capped at HEDGE_LEAD_MAX_BPS past the slippage.
        let (far, _) = hedge_after_binance(true, (150.00, 150.02));
        assert!((far.price - 160.00 * (1.0 - 40.0 / 1e4)).abs() < 0.011, "{}", far.price);
        // A lead in our favour adds nothing.
        let (up, lead) = hedge_after_binance(true, (160.40, 160.42));
        assert!(lead > 20.0 && (up.price - off.price).abs() < 1e-9, "{} vs {}", up.price, off.price);
    }

    /// 11-24 15:45:11 QQQ: our sell filled as two trades in one millisecond,
    /// reported 24 ms apart; the second's hedge waited 1.6 s for rh's late
    /// notice of the first and paid 14 bp more. With `hedge_overlap` the
    /// second fill gets its own hedge at once, for its own size only.
    #[tokio::test]
    async fn with_hedge_overlap_a_second_fill_is_hedged_while_the_first_hedge_is_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_overlap = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().expect("the first hedge");
        assert!(h1.is_ask && (h1.qty - 0.075).abs() < 1e-9);
        acked(&mut e, &h1, "0xh1");
        arcus_long(&mut e, 0.15);
        books(&mut e, now + 30);
        e.tick(now + 30);
        let h2 = hedges.try_recv().expect("the second fill's own hedge, not after the first trades");
        assert!(h2.is_ask && (h2.qty - 0.075).abs() < 1e-9, "only the new 0.075: {}", h2.qty);
        assert_eq!(e.lanes[0].flights.len(), 2);
    }

    #[tokio::test]
    async fn without_hedge_overlap_the_second_fill_waits_for_the_first_hedge() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().expect("the first hedge");
        acked(&mut e, &h1, "0xh1");
        arcus_long(&mut e, 0.15);
        books(&mut e, now + 30);
        e.tick(now + 30);
        assert!(hedges.try_recv().is_err(), "one hedge at a time");
    }

    /// A fill the other way while a hedge is out must not trade against it on
    /// rh: it waits for that hedge to trade or settle.
    #[tokio::test]
    async fn an_overlapping_hedge_never_works_against_one_in_flight() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_overlap = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().expect("the first hedge");
        acked(&mut e, &h1, "0xh1");
        arcus_long(&mut e, 0.0);
        books(&mut e, now + 30);
        e.tick(now + 30);
        assert!(hedges.try_recv().is_err(), "no rh buy against our own rh sell in flight");
    }

    #[tokio::test]
    async fn each_overlapping_hedge_is_retired_by_its_own_trade() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_overlap = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().unwrap();
        acked(&mut e, &h1, "0xh1");
        arcus_long(&mut e, 0.15);
        books(&mut e, now + 30);
        e.tick(now + 30);
        let h2 = hedges.try_recv().unwrap();
        acked(&mut e, &h2, "0xh2");
        // rh reports the second hedge's trade first.
        rh_sold(&mut e, 91, 0.075, "0xh2");
        assert_eq!(e.lanes[0].flights.iter().map(|f| f.id).collect::<Vec<_>>(), [h1.id]);
        books(&mut e, now + 60);
        e.tick(now + 60);
        assert!(hedges.try_recv().is_err(), "the first is still covering its fill");
        rh_sold(&mut e, 92, 0.075, "0xh1");
        assert!(e.lanes[0].flights.is_empty());
        books(&mut e, now + 90);
        e.tick(now + 90);
        assert!(hedges.try_recv().is_err(), "level: nothing more to send");
    }

    #[tokio::test]
    async fn at_most_three_hedges_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_overlap = true;
        e.lanes[0].params.max_position_usd = 200.0;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        for k in 0..5u64 {
            arcus_long(&mut e, 0.075 * (k + 1) as f64);
            books(&mut e, now + k * 10);
            e.tick(now + k * 10);
            if let Ok(h) = hedges.try_recv() {
                acked(&mut e, &h, &format!("0xh{k}"));
            }
        }
        assert_eq!(e.lanes[0].flights.len(), 3);
    }

    /// The 3 s fallback is unchanged: any hedge without a trade by then
    /// clears every one in flight and re-reads rh's position.
    #[tokio::test]
    async fn overlapping_hedges_without_trades_reread_rh() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_overlap = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().unwrap();
        acked(&mut e, &h1, "0xh1");
        arcus_long(&mut e, 0.15);
        books(&mut e, now + 30);
        e.tick(now + 30);
        let h2 = hedges.try_recv().unwrap();
        acked(&mut e, &h2, "0xh2");
        let late = e.lanes[0].flights[0].sent_ms + HEDGE_SETTLE_MS;
        books(&mut e, late);
        e.tick(late);
        assert!(e.lanes[0].flights.is_empty());
        assert!(e.lanes[0].rh_pos.is_none(), "rh re-read before any more hedging");
        assert!(hedges.try_recv().is_err());
    }

    // ---- rh's order stream settles a hedge that traded nothing (missed-hedge detection, phase 2)

    /// rh's order stream reports the IOC sent as client order `coi` as
    /// `status`, with `filled` of it traded.
    fn rh_order(e: &mut Engine, coi: i64, status: &str, filled: f64) -> u16 {
        use super::super::rh_orders::OrderUpdate;
        e.on_event(Event::RhOrders { snapshot: false, at_ms: now_ms(), orders: vec![OrderUpdate {
            market_index: MARKETS[0].rh_id, client_order_index: coi, order_index: 9001, status: status.into(),
            time_in_force: "immediate-or-cancel".into(), is_ask: true, initial: Some(0.075), filled: Some(filled),
            remaining: Some(0.0), transaction_time_us: None }] })
    }

    fn acked_as(e: &mut Engine, h: &HedgeOrder, tx: &str, coi: i64) {
        e.on_event(Event::HedgeSent { client_order_index: coi, id: h.id, result: Ok(rh::Sent { tx_hash: tx.into() }) });
    }

    /// 12-08: a hedge IOC that traded nothing was found only by its absence, a
    /// 3 s wait and then a REST re-read. rh's order stream says so at its
    /// ~300 ms delay: with `hedge_cancel_settles` that one hedge is done, rh's
    /// position stands (it did not trade), and the next hedge goes at once.
    #[tokio::test]
    async fn a_hedge_cancelled_with_nothing_filled_is_hedged_again_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_cancel_settles = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().expect("the first hedge");
        acked_as(&mut e, &h1, "0xh1", 4242);
        let rh_before = e.lanes[0].rh_pos;
        assert!(rh_before.is_some());
        let dirty = rh_order(&mut e, 4242, "canceled-not-enough-liquidity", 0.0);
        assert_eq!(dirty & 1, 1, "the market decides again");
        assert!(e.lanes[0].flights.is_empty(), "that hedge is done");
        assert_eq!(e.lanes[0].rh_pos, rh_before, "it did not trade: rh's position stands, no re-read");
        books(&mut e, now + 310);
        e.tick(now + 310);
        let h2 = hedges.try_recv().expect("hedged again at once");
        assert_eq!((h2.is_ask, h2.qty), (h1.is_ask, h1.qty));
        let rows = e.db.rows("rh_order");
        assert_eq!(rows.last().unwrap()["settled"], true, "{rows:?}");
    }

    /// Off (the default), the stream only logs: the hedge waits for its trade
    /// or the 3 s check, as before.
    #[tokio::test]
    async fn without_the_switch_a_cancelled_hedge_waits_for_the_3s_check() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().unwrap();
        acked_as(&mut e, &h1, "0xh1", 4242);
        assert_eq!(rh_order(&mut e, 4242, "canceled", 0.0), 0);
        assert_eq!(e.lanes[0].flights.len(), 1);
        books(&mut e, now + 310);
        e.tick(now + 310);
        assert!(hedges.try_recv().is_err());
        assert_eq!(e.db.rows("rh_order").last().unwrap()["settled"], false);
    }

    /// Only a cancel with nothing traded settles a hedge here. Part filled, the
    /// part's trade settles it; any other status is rh still deciding.
    #[tokio::test]
    async fn only_a_cancel_with_nothing_filled_settles_a_hedge() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_cancel_settles = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let h1 = hedges.try_recv().unwrap();
        acked_as(&mut e, &h1, "0xh1", 4242);
        for (status, filled) in [("canceled", 0.03), ("open", 0.0), ("pending", 0.0), ("filled", 0.075)] {
            assert_eq!(rh_order(&mut e, 4242, status, filled), 0, "{status} {filled}");
            assert_eq!(e.lanes[0].flights.len(), 1, "{status} {filled}");
        }
        assert_eq!(rh_order(&mut e, 4243, "canceled", 0.0), 0, "another order: not ours to settle");
        assert_eq!(e.lanes[0].flights.len(), 1);
        books(&mut e, now + 310);
        e.tick(now + 310);
        assert!(hedges.try_recv().is_err());
    }

    /// rh refusing every hedge (a margin or price problem) must not become a
    /// stream of sends: two fast re-hedges in a row, then the 3 s check and
    /// position re-read as before.
    #[tokio::test]
    async fn fast_re_hedges_stop_after_two_in_a_row() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_cancel_settles = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let mut h = hedges.try_recv().unwrap();
        for k in 1..=2 {
            acked_as(&mut e, &h, &format!("0xh{k}"), k);
            assert_eq!(rh_order(&mut e, k, "canceled", 0.0) & 1, 1, "fast re-hedge {k}");
            books(&mut e, now + 310 * k as u64);
            e.tick(now + 310 * k as u64);
            h = hedges.try_recv().unwrap_or_else(|_| panic!("re-hedge {k}"));
        }
        acked_as(&mut e, &h, "0xh3", 3);
        assert_eq!(rh_order(&mut e, 3, "canceled", 0.0), 0, "a third miss in a row waits");
        assert_eq!(e.lanes[0].flights.len(), 1);
        books(&mut e, now + 1_000);
        e.tick(now + 1_000);
        assert!(hedges.try_recv().is_err());
        let late = e.lanes[0].flights[0].sent_ms + HEDGE_SETTLE_MS;
        books(&mut e, late);
        e.tick(late);
        assert!(e.lanes[0].flights.is_empty() && e.lanes[0].rh_pos.is_none(), "the 3 s check, as before");
    }

    /// A hedge that trades ends a run of misses: the next miss is fast again.
    #[tokio::test]
    async fn a_hedge_that_trades_makes_the_next_miss_fast_again() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        e.lanes[0].params.hedge_cancel_settles = true;
        let now = now_ms();
        nvda_to_hedge(&mut e, now);
        e.tick(now);
        let mut h = hedges.try_recv().unwrap();
        for k in 1..=2 {
            acked_as(&mut e, &h, &format!("0xh{k}"), k);
            rh_order(&mut e, k, "canceled", 0.0);
            books(&mut e, now + 310 * k as u64);
            e.tick(now + 310 * k as u64);
            h = hedges.try_recv().unwrap();
        }
        acked_as(&mut e, &h, "0xh3", 3);
        rh_sold(&mut e, 93, 0.075, "0xh3");
        assert!(e.lanes[0].flights.is_empty());
        arcus_long(&mut e, 0.15);
        books(&mut e, now + 1_000);
        e.tick(now + 1_000);
        let h4 = hedges.try_recv().expect("the next fill's hedge");
        acked_as(&mut e, &h4, "0xh4", 4);
        assert_eq!(rh_order(&mut e, 4, "canceled", 0.0) & 1, 1, "fast again after a trade");
        assert!(e.lanes[0].flights.is_empty());
    }

    // ---- Reference-gap entry filter

    /// NVDA's gap as of now, set directly (sample() recomputes it once a minute).
    fn gap_now(e: &mut Engine, gap: Option<f64>) {
        e.markets[0].ref_gap.value = gap;
    }

    fn placed_sides(e: &Engine) -> Vec<String> {
        let mut sides: Vec<String> = placed(e).iter().map(|o| o["side"].as_str().unwrap().to_owned()).collect();
        sides.sort();
        sides
    }

    fn flat_armed(e: &mut Engine, now: u64) {
        armed_on_depth(e, now, vec![(160.00, 10.0)], vec![(160.10, 10.0)]);
    }

    #[tokio::test]
    async fn with_the_reference_gap_filter_on_only_the_entry_the_gap_pays_rests() {
        let now = now_ms();
        for (gap, want) in [(Some(0.25), vec!["ask"]), (Some(-0.25), vec!["bid"]), (Some(0.05), vec![]), (None, vec![])] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _h) = engine(dir.path());
            flat_armed(&mut e, now);
            e.lanes[0].params.ref_gap_filter = true;
            e.lanes[0].params.ref_gap_min = 0.1;
            gap_now(&mut e, gap);
            e.handle(Event::Alive { venue: 0, at_ms: now });
            assert_eq!(placed_sides(&e), want, "gap {gap:?}");
            let wanted = e.snapshot()["markets"][0]["wanted"].as_array().unwrap().len();
            assert_eq!(wanted, want.len(), "the page shows what the filter lets through");
        }
    }

    #[tokio::test]
    async fn with_the_reference_gap_filter_off_both_entries_rest_whatever_the_gap() {
        let now = now_ms();
        for gap in [None, Some(-0.4), Some(0.4)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _h) = engine(dir.path());
            flat_armed(&mut e, now);
            assert!(!e.lanes[0].params.ref_gap_filter, "ships off");
            gap_now(&mut e, gap);
            e.handle(Event::Alive { venue: 0, at_ms: now });
            assert_eq!(placed_sides(&e), ["ask", "bid"], "gap {gap:?}");
        }
    }

    #[tokio::test]
    async fn the_reference_gap_filter_never_holds_a_close() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        e.lanes[0].params.ref_gap_filter = true;
        // Cold: no entry passes, the close still rests (resting_close asserts it).
        gap_now(&mut e, None);
        resting_close(&mut e);
        assert!(placed(&e).iter().all(|o| o["role"]["kind"] == "exit"), "{:?}", placed(&e));
    }

    #[tokio::test]
    async fn a_taker_entry_waits_for_the_reference_gap() {
        let now = now_ms();
        for (gap, fires) in [(Some(-0.3), false), (None, false), (Some(0.3), true)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _h) = engine(dir.path());
            flat_armed(&mut e, now);
            e.lanes[0].params.taker_only = true;
            e.lanes[0].params.ref_gap_filter = true;
            gap_now(&mut e, gap);
            // Arcus's bid at 160.05 clears the sell gate (a_taker_entry_waits_while_rh_cannot_hedge_it).
            books_for(&mut e, 0, now, (160.05, 160.15), (160.00, 160.10));
            e.handle(Event::Alive { venue: 0, at_ms: now });
            let o = placed(&e);
            assert_eq!(!o.is_empty(), fires, "gap {gap:?}: {o:?}");
            if fires {
                assert_eq!((o[0]["side"].as_str(), o[0]["ioc"].as_bool()), (Some("ask"), Some(true)));
            }
        }
    }

    #[tokio::test]
    async fn every_arcus_fill_logs_the_reference_gap_and_whether_an_entry_there_would_pass() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        books(&mut e, now_ms());
        gap_now(&mut e, Some(0.25));
        e.on_event(Event::ArcusAccount { channel: "userFills".into(), snapshot: false, contents: json!({"fills": [
            {"marketId": 28, "tradeId": "s1", "side": "SELL", "size": "0.075", "price": "160.1", "fee": "0", "role": "MAKER"},
            {"marketId": 28, "tradeId": "b1", "side": "BUY", "size": "0.075", "price": "159.9", "fee": "0", "role": "MAKER"}]}) });
        let rows = e.db.rows("arcus_fill");
        let by = |id: &str| rows.iter().find(|r| r["trade_id"] == id).unwrap().clone();
        let (sell, buy) = (by("s1"), by("b1"));
        assert_eq!((sell["ref_gap_bph"].as_f64(), sell["ref_gap_ok"].as_bool()), (Some(0.25), Some(true)));
        assert_eq!((buy["ref_gap_bph"].as_f64(), buy["ref_gap_ok"].as_bool()), (Some(0.25), Some(false)));
        assert_eq!(sell["ref_gap_filter"], json!(false), "logged with the switch off too");
    }

    /// One logged NVDA second at `at` with both references: Arcus touch
    /// straddling its oracle and rh mark `rh_bps` over its index.
    fn ref_second(e: &mut Engine, at: u64, rh_bps: f64) {
        books(e, at);
        e.on_event(Event::ArcusRef { market: 0, oracle: Some(159.95), mark: Some(159.95), at_ms: at });
        e.on_event(Event::RhRef { market: 0, index: Some(160.0), mark: Some(160.0 * (1.0 + rh_bps / 1e4)), premium: None, at_ms: at });
        e.sample(at);
    }

    #[tokio::test]
    async fn logged_seconds_warm_the_reference_gap_and_each_change_is_logged_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        e.markets[0].off_hours = Some(false);
        let start = now_ms() / 60_000 * 60_000;
        for k in 0..(refgap::WARM_SAMPLES as u64 + 120) {
            ref_second(&mut e, start + k * 1000, 0.0);
        }
        // RTH, Arcus premium 0, rh 0 (inside its dead zone): 0.2438 - 0.04.
        let g = e.snapshot()["markets"][0]["ref_gap"].clone();
        assert!((g["gap_bph"].as_f64().unwrap() - 0.2038).abs() < 1e-9, "{g}");
        assert_eq!(g["allow"], json!({"bid": false, "ask": true}));
        assert_eq!(g["rth"], json!(true));
        // Starting cold logs nothing (no market has a row); warming up with
        // sells allowed is one row, not one a minute.
        let logged = e.db.rows("ref_gap");
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!((logged[0]["symbol"].as_str(), logged[0]["allow_ask"].as_bool()), (Some("NVDA"), Some(true)));
        // The session unread again: cold at the next second, and that is logged.
        e.markets[0].off_hours = None;
        ref_second(&mut e, start + (refgap::WARM_SAMPLES as u64 + 120) * 1000, 0.0);
        let logged = e.db.rows("ref_gap");
        assert_eq!(logged.len(), 2, "{logged:?}");
        assert_eq!((logged[1]["gap_bph"].clone(), logged[1]["allow_ask"].as_bool()), (Value::Null, Some(false)));
    }

    #[tokio::test]
    async fn a_restart_reads_the_reference_gap_back_from_the_logged_seconds() {
        let dir = tempfile::tempdir().unwrap();
        let start = now_ms() / 1000 * 1000 - 900_000;
        {
            let (mut e, _h) = engine(dir.path());
            for k in 0..900u64 {
                ref_second(&mut e, start + k * 1000, 30.0);
            }
            e.db.flush();
        }
        let (mut again, _h) = engine(dir.path());
        again.markets[0].off_hours = Some(false);
        again.sample(now_ms());
        // rh 30 bp over its index: 0.2438 - (0.0675 * 30 - 0.387).
        let gap = again.markets[0].ref_gap.gap().unwrap();
        assert!((gap - (0.2438 - 1.638)).abs() < 1e-9, "{gap}");
    }

    #[tokio::test]
    async fn only_usos_gap_pins_rh_at_a_flat_rate() {
        let dir = tempfile::tempdir().unwrap();
        let (e, _h) = engine(dir.path());
        for (d, m) in MARKETS.iter().zip(&e.markets) {
            assert_eq!(m.ref_gap.rh_flat, (d.symbol == "USO").then_some(0.04), "{}", d.symbol);
        }
    }

    #[test]
    fn the_reference_gap_minimum_is_minus_5_to_5_bp_an_hour() {
        assert!(validate(&Params { ref_gap_min: -5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min: -0.5, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min: 5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min: 5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_min: -5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_min: f64::NAN, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_min_off_hours: -5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min_off_hours: -0.2, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min_off_hours: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min_off_hours: 5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_min_off_hours: 5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_min_off_hours: -5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_min_off_hours: f64::NAN, ..Params::default() }).is_err());
        let p = Params::default();
        assert_eq!((p.ref_gap_filter, p.ref_gap_min, p.ref_gap_min_off_hours), (false, 0.1, -0.2));
    }

    #[tokio::test]
    async fn off_hours_uses_the_off_hours_reference_gap_minimum() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        e.lanes[0].params.ref_gap_filter = true;
        e.lanes[0].params.ref_gap_min = -0.5;
        e.lanes[0].params.ref_gap_min_off_hours = -0.2;
        e.markets[0].ref_gap.value = Some(-0.3);

        e.markets[0].off_hours = Some(false);
        let rth = e.snapshot()["markets"][0]["ref_gap"].clone();
        assert_eq!(rth["min"], json!(-0.5));
        assert_eq!(rth["allow"], json!({"bid": true, "ask": true}));
        assert!(e.ref_gap_admits(0, Side::Bid, Role::Entry { pct: 90.0 }));
        assert!(e.ref_gap_admits(0, Side::Ask, Role::Entry { pct: 90.0 }));

        e.markets[0].off_hours = Some(true);
        let off = e.snapshot()["markets"][0]["ref_gap"].clone();
        assert_eq!(off["min"], json!(-0.2));
        assert_eq!(off["allow"], json!({"bid": true, "ask": false}));
        assert!(e.ref_gap_admits(0, Side::Bid, Role::Entry { pct: 90.0 }));
        assert!(!e.ref_gap_admits(0, Side::Ask, Role::Entry { pct: 90.0 }));
    }

    // ---- Hold while the reference gap pays

    fn closes(e: &Engine) -> Vec<Value> {
        placed(e).into_iter().filter(|o| o["role"]["kind"] == "exit").collect()
    }

    #[tokio::test]
    async fn with_the_hold_on_a_long_keeps_its_close_down_while_the_gap_pays_it() {
        // The long is paid by a negative gap; the hold needs 0.2 by default.
        for (hold, gap, close_rests) in [(true, Some(-0.3), false), (true, Some(-0.1), true), (true, Some(0.3), true),
            (true, None, true), (false, Some(-0.3), true)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _h) = engine(dir.path());
            let now = now_ms();
            long_and_full(&mut e, now);
            e.lanes[0].params.ref_gap_hold = hold;
            gap_now(&mut e, gap);
            e.handle(Event::Alive { venue: 0, at_ms: now });
            assert_eq!(closes(&e).len(), close_rests as usize, "hold {hold} gap {gap:?}: {:?}", placed(&e));
            let wanted = e.snapshot()["markets"][0]["wanted"].as_array().unwrap().len();
            assert_eq!(wanted, close_rests as usize, "the page shows the close held back");
            assert_eq!(e.snapshot()["markets"][0]["ref_gap"]["would_hold"], json!(gap == Some(-0.3)), "hold {hold} gap {gap:?}");
        }
    }

    #[tokio::test]
    async fn a_resting_close_comes_down_when_the_gap_starts_paying_the_position() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        let cid = resting_close(&mut e);
        dead_port_arcus(&mut e);
        e.lanes[0].params.ref_gap_hold = true;
        gap_now(&mut e, Some(-0.3));
        e.handle(Event::Alive { venue: 0, at_ms: now_ms() });
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        assert_eq!(closes(&e).len(), 1, "and nothing goes up in its place");
    }

    #[tokio::test]
    async fn the_hold_keeps_a_taker_close_too() {
        for (hold, fires) in [(false, true), (true, false)] {
            let dir = tempfile::tempdir().unwrap();
            let (mut e, _h) = engine(dir.path());
            let now = now_ms();
            // Long 4 ($640 of a $1,000 cap) with Arcus's bid far over rh: the close gate is met.
            warm_nvda_for_takes(&mut e, now, 4.0);
            e.lanes[0].params.ref_gap_hold = hold;
            gap_now(&mut e, Some(-0.3));
            books_for(&mut e, 0, now, (160.50, 160.60), (160.00, 160.10));
            e.decide(now);
            let o = placed(&e);
            assert_eq!(!o.is_empty(), fires, "hold {hold}: {o:?}");
            if fires {
                assert_eq!((o[0]["side"].as_str(), o[0]["ioc"].as_bool(), o[0]["reduce_only"].as_bool()),
                    (Some("ask"), Some(true), Some(true)));
            }
        }
    }

    #[tokio::test]
    async fn over_the_cap_the_close_goes_whatever_the_gap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        let now = now_ms();
        // Long 10.0139 over a $1,000 cap: exit-only (nvda_start_above_cap_works_down_the_position).
        warm_nvda_for_takes(&mut e, now, 10.0139);
        e.lanes[0].params.ref_gap_hold = true;
        gap_now(&mut e, Some(-0.3));
        books_for(&mut e, 0, now, (160.50, 160.60), (160.00, 160.10));
        e.decide(now);
        assert_eq!(e.snapshot()["markets"][0]["exit_only"], true);
        let order = placed(&e).pop().expect("the close goes over the cap");
        assert_eq!((order["side"].as_str(), order["reduce_only"].as_bool()), (Some("ask"), Some(true)));
    }

    #[tokio::test]
    async fn the_hold_never_holds_an_entry_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        let now = now_ms();
        long_and_full(&mut e, now);
        // Room to add: the long's bid entry rests beside its held close.
        e.lanes[0].params.max_position_usd = 1_000.0;
        e.lanes[0].params.ref_gap_hold = true;
        gap_now(&mut e, Some(-0.3));
        e.handle(Event::Alive { venue: 0, at_ms: now });
        let o = placed(&e);
        assert_eq!(o.len(), 1, "{o:?}");
        assert_eq!((o[0]["side"].as_str(), o[0]["role"]["kind"].as_str()), (Some("bid"), Some("entry")));
    }

    #[tokio::test]
    async fn every_arcus_fill_logs_whether_the_hold_would_have_kept_the_position_it_shrinks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        books(&mut e, now_ms());
        gap_now(&mut e, Some(-0.3));
        // The buys open and add to a long the gap pays; the sell then shrinks it.
        e.on_event(Event::ArcusAccount { channel: "userFills".into(), snapshot: false, contents: json!({"fills": [
            {"marketId": 28, "tradeId": "b1", "side": "BUY", "size": "0.075", "price": "159.9", "fee": "0", "role": "MAKER"},
            {"marketId": 28, "tradeId": "b3", "side": "BUY", "size": "0.075", "price": "159.9", "fee": "0", "role": "MAKER"},
            {"marketId": 28, "tradeId": "s1", "side": "SELL", "size": "0.075", "price": "160.1", "fee": "0", "role": "MAKER"}]}) });
        gap_now(&mut e, Some(-0.1));
        e.on_event(Event::ArcusAccount { channel: "userFills".into(), snapshot: false, contents: json!({"fills": [
            {"marketId": 28, "tradeId": "b2", "side": "BUY", "size": "0.075", "price": "159.9", "fee": "0", "role": "MAKER"},
            {"marketId": 28, "tradeId": "s2", "side": "SELL", "size": "0.075", "price": "160.1", "fee": "0", "role": "MAKER"}]}) });
        let rows = e.db.rows("arcus_fill");
        let would = |id: &str| rows.iter().find(|r| r["trade_id"] == id).unwrap()["ref_gap_would_hold"].as_bool();
        assert_eq!(would("b1"), Some(false), "an opening fill has nothing to hold");
        assert_eq!(would("b3"), Some(false), "adding to the long is no close");
        assert_eq!(would("s1"), Some(true), "the gap at -0.3 still paid the long it closed");
        assert_eq!(would("s2"), Some(false), "-0.1 is under the 0.2 hold minimum");
        assert!(rows.iter().all(|r| r["ref_gap_hold"] == json!(false)), "logged with the switch off too");
    }

    #[tokio::test]
    async fn each_flip_of_would_hold_is_logged_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _h) = engine(dir.path());
        e.markets[0].off_hours = Some(false);
        e.lanes[0].arcus_pos = Some(0.5);
        let start = now_ms() / 60_000 * 60_000;
        // rh 30 bp over its index: gap 0.2438 - (0.0675 * 30 - 0.387) = -1.394, paying the long.
        let warm = refgap::WARM_SAMPLES as u64 + 120;
        for k in 0..warm {
            ref_second(&mut e, start + k * 1000, 30.0);
        }
        let logged = e.db.rows("ref_gap_hold");
        assert_eq!(logged.len(), 1, "a start holding nothing is not news; warming into a hold is: {logged:?}");
        assert_eq!((logged[0]["holding"].as_bool(), logged[0]["hold"].as_bool()), (Some(true), Some(false)));
        assert_eq!(logged[0]["pos"].as_f64(), Some(0.5));
        // Closed: the next second logs the end of it, and only once.
        e.lanes[0].arcus_pos = Some(0.0);
        for k in warm..warm + 5 {
            ref_second(&mut e, start + k * 1000, 30.0);
        }
        let logged = e.db.rows("ref_gap_hold");
        assert_eq!(logged.len(), 2, "{logged:?}");
        assert_eq!(logged[1]["holding"].as_bool(), Some(false));
    }

    #[test]
    fn the_hold_ships_off_at_0_2_and_its_minimum_is_0_to_5_bp_an_hour() {
        let p = Params::default();
        assert_eq!((p.ref_gap_hold, p.ref_gap_hold_min), (false, 0.2));
        assert!(validate(&Params { ref_gap_hold_min: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_hold_min: 5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { ref_gap_hold_min: 5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_hold_min: -0.1, ..Params::default() }).is_err());
        assert!(validate(&Params { ref_gap_hold_min: f64::NAN, ..Params::default() }).is_err());
        let old: Params = serde_json::from_str(r#"{"ref_gap_filter": true}"#).unwrap();
        assert!(!old.ref_gap_hold, "a params.json from before the hold reads it off");
    }

    #[test]
    fn retreat_bps_and_bn_extra_bps_defaults_and_bounds() {
        let p = Params::default();
        assert_eq!((p.bn_extra_bps, p.retreat_bps), (1.0, 10.0));
        let upgraded: Params = serde_json::from_str(r#"{"requote_bps": 1.5}"#).unwrap();
        assert_eq!((upgraded.bn_extra_bps, upgraded.retreat_bps), (1.0, 10.0));
        assert!(validate(&Params { retreat_bps: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { retreat_bps: 50.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { retreat_bps: -0.1, ..Params::default() }).is_err());
        assert!(validate(&Params { retreat_bps: 50.1, ..Params::default() }).is_err());
        assert!(validate(&Params { retreat_bps: f64::NAN, ..Params::default() }).is_err());
    }

    #[tokio::test]
    async fn retreat_cushion_jumps_past_the_move_holds_inside_it_and_returns_on_hold() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        let was = resting(&e, &bid).price;
        // 3 cent drop on RH bid (1.9 bp, past requote_bps): the 10 bps retreat jumps ~16c below the new wanted bid.
        books_for(&mut e, 0, now + 5, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, now + 5);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        let retreated = m[0]["price"].as_f64().unwrap();
        assert!(retreated <= was - 0.18, "jumped 10 bps clear in one shot: {was} -> {retreated}");
        e.on_arcus_reply(0, &bid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN", "orderId": "o-r1"}) }), now + 18);
        assert_eq!(resting(&e, &bid).order_id.as_deref(), Some("o-r1"));
        // Further drops that stay above `retreated` spend zero extra modifies, even past toward_hold_ms while unaged.
        books_for(&mut e, 0, now + 30, (159.84, 159.94), (159.94, 160.10));
        e.decide_lane(0, now + 30);
        e.decide_lane(0, now + 600);
        assert_eq!(modifies_of(&e, &bid).len(), 1, "cushion absorbs follow-on drops and waits for min_requote_ms");
        // Once aged (min_requote_ms) with the better price held toward_hold_ms, it steps back without the pad.
        let t_age = now + 18 + e.lanes[0].params.min_requote_ms;
        e.decide_lane(0, t_age);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 2, "{m:?}");
        let returned = m[1]["price"].as_f64().unwrap();
        assert!(returned > retreated + 0.08, "steps back toward the market without retreat pad: {retreated} -> {returned}");
    }

    #[tokio::test]
    async fn a_calm_one_cent_tick_moves_exactly_with_no_cushion_and_no_mid_modify_cancel() {
        // Live 11-26 08:01-08:20: a 10 bp cushion on every calm cent bounced SPY out and back each second.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let was = resting(&e, &bid).price;
        books_for(&mut e, 0, now + 5, (159.89, 159.99), (159.99, 160.10));
        e.decide_lane(0, now + 5);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!((m[0]["price"].as_f64().unwrap() - (was - 0.01)).abs() < 1e-9, "no cushion on a calm cent: {m:?}");
        // Another calm cent while that modify is in flight: let it land, no pull.
        books_for(&mut e, 0, now + 8, (159.88, 159.98), (159.98, 160.10));
        e.decide_lane(0, now + 8);
        assert!(rows(&e, "arcus_cancel").is_empty(), "{:?}", rows(&e, "arcus_cancel"));
        assert_eq!(modifies_of(&e, &bid).len(), 1);
    }

    // ---- The calm pull-back band

    #[tokio::test]
    async fn the_calm_band_lets_a_one_cent_pull_back_rest_until_the_drift_adds_up() {
        // Live 11-27 SPY 11:00:00, 14:58:53, 18:06:39: a calm 1-cent pull-back held the
        // order's one request slot 57-100 ms, and the big retreat behind it lost.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.calm_pullback_bps = 1.0;
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let was = resting(&e, &bid).price;
        // One calm cent, 0.6 bp at 160: under the band, the bid rests where it is.
        books_for(&mut e, 0, now + 5, (159.89, 159.99), (159.99, 160.10));
        e.decide_lane(0, now + 5);
        assert!(modifies_of(&e, &bid).is_empty(), "{:?}", modifies_of(&e, &bid));
        assert!(rows(&e, "arcus_cancel").is_empty());
        // A second calm cent: 1.25 bp from where it rests, past the band: one modify
        // to the exact wanted price, no cushion.
        books_for(&mut e, 0, now + 8, (159.88, 159.98), (159.98, 160.10));
        e.decide_lane(0, now + 8);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!((m[0]["price"].as_f64().unwrap() - (was - 0.02)).abs() < 1e-9, "{was} -> {m:?}");
    }

    #[tokio::test]
    async fn the_calm_band_never_holds_back_an_adverse_move() {
        // A 3-cent drop (1.9 bp) is past requote_bps: adverse, so it goes at once with
        // its cushion even with a band wider than the move.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.calm_pullback_bps = 2.5;
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let was = resting(&e, &bid).price;
        books_for(&mut e, 0, now + 5, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, now + 5);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0]["price"].as_f64().unwrap() <= was - 0.18, "{was} -> {m:?}");
    }

    #[tokio::test]
    async fn the_calm_band_never_holds_back_a_speed_run() {
        // The 11-27 16:17:45 shape: the lead alone is under the trigger, so the guard's
        // step is calm, but the speed trigger's run makes it adverse.
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, was, _) = fall_with(dir.path(), 2.0, |p| p.calm_pullback_bps = 5.0);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0]["price"].as_f64().unwrap() <= was - 0.18, "{was} -> {m:?}");
        // Without the run, the same calm guard step rests under a 5 bp band.
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, _, _) = fall_with(dir.path(), 0.0, |p| p.calm_pullback_bps = 5.0);
        assert!(modifies_of(&e, &bid).is_empty(), "{:?}", modifies_of(&e, &bid));
    }

    #[tokio::test]
    async fn the_calm_band_leaves_moves_toward_the_market_on_their_own_rules() {
        // Both books drop 3 cents once the quotes have aged: the ask merely sits too
        // high by 1.9 bp, under a 5 bp band; it still chases once the price has held.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.calm_pullback_bps = 5.0;
        let now = now_ms();
        let (_bid, ask) = resting_entries(&mut e, now);
        let was = resting(&e, &ask).price;
        let t = now + e.lanes[0].params.min_requote_ms;
        let hold = e.lanes[0].params.toward_hold_ms;
        for at in [t, t + hold] {
            books_for(&mut e, 0, at, (159.87, 159.97), (159.97, 160.07));
            e.decide_lane(0, at);
        }
        let m = modifies_of(&e, &ask);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0]["price"].as_f64().unwrap() < was - 0.02, "{was} -> {m:?}");
    }

    #[test]
    fn calm_pullback_bps_defaults_off_and_bounds() {
        assert_eq!(Params::default().calm_pullback_bps, 0.0);
        let old: Params = serde_json::from_str(r#"{"requote_bps": 1.5}"#).unwrap();
        assert_eq!(old.calm_pullback_bps, 0.0, "a params.json from before the band reads it off");
        assert!(validate(&Params { calm_pullback_bps: 0.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { calm_pullback_bps: 5.0, ..Params::default() }).is_ok());
        assert!(validate(&Params { calm_pullback_bps: -0.1, ..Params::default() }).is_err());
        assert!(validate(&Params { calm_pullback_bps: 5.1, ..Params::default() }).is_err());
        assert!(validate(&Params { calm_pullback_bps: f64::NAN, ..Params::default() }).is_err());
    }

    // ---- Lag breaker: each request type on its own normal

    /// One Arcus order request answered `http` / `status` after `rtt` ms, as the HTTP task reports it.
    fn reply_after(e: &mut Engine, action: &'static str, cid: &str, http: u16, status: &str, rtt: u64) {
        let t = now_ms();
        e.handle(Event::ArcusReply { market: 0, client_id: cid.to_owned(), action,
            result: Ok(arcus_api::Reply { status: http, body: json!({"status": status}) }),
            timing: Timing { decided_ms: t, sent_ms: t, done_ms: t + rtt } });
    }

    fn by_action_engine(dir: &std::path::Path) -> Engine {
        let (mut e, _hedges) = engine(dir);
        e.lanes[0].params.arcus_rtt_by_action = true;
        e
    }

    #[test]
    fn arcus_rtt_by_action_defaults_off_and_each_kind_has_its_normal_extra() {
        assert!(!Params::default().arcus_rtt_by_action);
        let old: Params = serde_json::from_str(r#"{"arcus_max_rtt_ms": 40}"#).unwrap();
        assert!(!old.arcus_rtt_by_action, "a params.json from before the switch reads it off");
        assert_eq!(rtt_extra("modify", "q1-1", Some(200)), 0);
        assert_eq!(rtt_extra("cancel", "q1-1", Some(200)), 23, "a by-id cancel waits for the engine");
        assert_eq!(rtt_extra("cancel", "q1-1", Some(202)), 0, "a client-id cancel's 202 is a receipt");
        assert_eq!(rtt_extra("place", "q1-1", Some(200)), 23);
        assert_eq!(rtt_extra("place", "p1-1", Some(200)), 23, "a probe is a post-only place");
        assert_eq!(rtt_extra("place", "t1-1", Some(200)), 60, "an IOC sits out the taker speed bump");
    }

    #[tokio::test]
    async fn as_now_normal_cancels_trip_the_breaker() {
        // 11-27..29: 59 of 250 real trips were a cancel at its usual ~47 ms.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        for rtt in [45, 47, 46] {
            reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused);
    }

    #[tokio::test]
    async fn judged_by_action_normal_cancels_places_and_iocs_do_not_trip_and_other_lanes_keep_their_reading() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for (action, cid, rtt) in [("cancel", "q1-1", 45), ("place", "q1-2", 49), ("cancel", "q1-3", 47),
            ("place", "t1-4", 85), ("cancel", "q1-5", 52), ("place", "q1-6", 44)] {
            let status = if action == "cancel" { "CANCELED" } else { "OPEN" };
            reply_after(&mut e, action, cid, 200, status, rtt);
            assert!(!e.lanes[0].arcus_lag_paused, "{action} {rtt} ms is that kind's normal");
        }
        assert!(e.lanes[1].arcus_lag_paused, "a lane without the switch reads the same replies as now");
    }

    #[tokio::test]
    async fn judged_by_action_slow_modifies_still_trip() {
        // 11-27 16:17:45: modifies took 116-190 ms; the breaker exists for that.
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for rtt in [45, 48, 46] {
            reply_after(&mut e, "modify", "q1-1", 200, "OPEN", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused);
    }

    #[tokio::test]
    async fn judged_by_action_cancels_well_past_their_normal_still_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for rtt in [70, 72, 75] {
            reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused, "47-52 ms over a modify's normal");
    }

    #[tokio::test]
    async fn judged_by_action_a_client_id_cancel_receipt_gets_no_allowance() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for rtt in [45, 47, 46] {
            reply_after(&mut e, "cancel", "q1-1", 202, "CANCEL_ACKNOWLEDGED", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused);
    }

    #[tokio::test]
    async fn judged_by_action_the_instant_trip_and_errors_read_the_raw_reply() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", 310);
        assert!(e.lanes[0].arcus_lag_paused, "310 ms raw, though 287 judged");
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        let t = now_ms();
        e.handle(Event::ArcusReply { market: 0, client_id: "q1-1".into(), action: "cancel",
            result: Err("timeout".into()), timing: Timing { decided_ms: t, sent_ms: t, done_ms: t + 20 } });
        assert!(e.lanes[0].arcus_lag_paused, "an error trips at once");
    }

    #[tokio::test]
    async fn judged_by_action_normal_cancels_count_toward_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for rtt in [50, 52, 51] {
            reply_after(&mut e, "modify", "q1-1", 200, "OPEN", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused);
        for k in 0..4 {
            reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", 45);
            assert!(e.lanes[0].arcus_lag_paused, "needs five ({k})");
        }
        reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", 45);
        assert!(!e.lanes[0].arcus_lag_paused, "five cancels at their normal speed");
    }

    #[tokio::test]
    async fn judged_by_action_two_in_a_row_reads_each_less_its_normal() {
        // Two by-id cancels at 85 ms: 2x the 40 ms threshold as replied, but
        // 62 ms each judged, where two modifies would not trip either.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        for rtt in [85, 85] {
            reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", rtt);
        }
        assert!(e.lanes[0].arcus_lag_paused, "as now: two in a row >= 80 ms");
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        for rtt in [85, 85] {
            reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", rtt);
            assert!(!e.lanes[0].arcus_lag_paused, "62 ms judged");
        }
        let dir = tempfile::tempdir().unwrap();
        let mut e = by_action_engine(dir.path());
        reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", 105);
        assert!(!e.lanes[0].arcus_lag_paused, "one alone is not two in a row");
        reply_after(&mut e, "cancel", "q1-1", 200, "CANCELED", 105);
        assert!(e.lanes[0].arcus_lag_paused, "82 ms judged, twice: still 2x the threshold");
    }

    // ---- Retreat by cancel

    /// Armed with entries resting, then rh's 3-cent drop (1.9 bp, past
    /// requote_bps: adverse), decided at +5. Returns (engine, bid, was, now).
    fn dropped_bid(dir: &std::path::Path, tweak: impl Fn(&mut Params)) -> (Engine, String, f64, u64) {
        let (mut e, _hedges) = engine(dir);
        tweak(&mut e.lanes[0].params);
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let was = resting(&e, &bid).price;
        books_for(&mut e, 0, now + 5, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, now + 5);
        (e, bid, was, now)
    }

    fn cancelled(e: &mut Engine, cid: &str, at: u64) {
        let o = e.lanes[0].orders.iter().find(|o| o.client_id == cid).cloned().unwrap();
        e.on_arcus_reply(0, cid, "cancel", Ok(arcus_api::Reply { status: 200, body: json!({"status": "CANCELED",
            "orderId": o.order_id, "filledSize": "0", "remainingSize": format!("{:.7}", o.qty)}) }), at);
    }

    fn bids_placed(e: &Engine) -> Vec<Value> {
        placed(e).into_iter().filter(|o| o["side"] == "bid").collect()
    }

    #[test]
    fn retreat_cancel_defaults_off() {
        assert!(!Params::default().retreat_cancel);
        let old: Params = serde_json::from_str(r#"{"requote_bps": 1.5}"#).unwrap();
        assert!(!old.retreat_cancel, "a params.json from before the switch reads it off");
        assert!(validate(&Params { retreat_cancel: true, ..Params::default() }).is_ok());
    }

    #[tokio::test]
    async fn retreat_cancel_pulls_by_order_id_and_reposts_at_once_where_the_modify_would_have_gone() {
        for persist in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (off, bid_off, _, _) = dropped_bid(dir.path(), |p| p.take_persistence = persist);
            let modify_px = modifies_of(&off, &bid_off)[0]["price"].as_f64().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let (mut e, bid, was, now) = dropped_bid(dir.path(), |p| {
                p.take_persistence = persist;
                p.retreat_cancel = true;
            });
            assert!(modifies_of(&e, &bid).is_empty(), "persist {persist}: {:?}", modifies_of(&e, &bid));
            let c = rows(&e, "arcus_cancel");
            assert_eq!(c.len(), 1, "{c:?}");
            assert_eq!((c[0]["client_id"].as_str(), c[0]["by"].as_str()), (Some(bid.as_str()), Some("order_id")));
            assert_eq!(c[0]["order_id"].as_str(), Some(format!("o-{bid}").as_str()));
            let r = rows(&e, "retreat_cancel");
            assert_eq!(r.len(), 1, "{r:?}");
            assert!((r[0]["from"].as_f64().unwrap() - was).abs() < 1e-9 && (r[0]["price"].as_f64().unwrap() - modify_px).abs() < 1e-9, "{r:?}");
            // Nothing new on the side while the cancel is out: one order at a time.
            let before = bids_placed(&e).len();
            e.decide_lane(0, now + 20);
            assert_eq!(bids_placed(&e).len(), before);
            // Arcus confirms it gone 27 ms later: the replacement goes up at once,
            // well inside min_requote_ms, on the price the modify would have taken.
            cancelled(&mut e, &bid, now + 32);
            assert!(e.lanes[0].orders.iter().all(|o| o.client_id != bid), "persist {persist}: retired");
            e.decide_lane(0, now + 33);
            let b = bids_placed(&e);
            assert_eq!(b.len(), before + 1, "persist {persist}: {b:?}");
            let px = b.last().unwrap()["price"].as_f64().unwrap();
            assert!((px - modify_px).abs() < 1e-9, "persist {persist}: {px} vs the modify's {modify_px}");
            assert!(px <= was - 0.18, "the cushion too: {was} -> {px}");
            assert!(e.lanes[0].retreats[0].is_none(), "used once");
        }
    }

    #[tokio::test]
    async fn retreat_cancel_takes_the_calm_step_too_the_goog_01_24_08_shape() {
        // 11-29 01:24:08 GOOGL: a 2-cent step at lead 0.92, under the 1 bp trigger,
        // went as a modify and held the slot; the taker matched the old price. The
        // same calm guard step here (11-27 16:17:45 NVDA shape) goes as a cancel.
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, _was, _) = fall_with(dir.path(), 0.0, |p| p.retreat_cancel = true);
        assert!(modifies_of(&e, &bid).is_empty(), "{:?}", modifies_of(&e, &bid));
        assert_eq!(resting(&e, &bid).state, LiveState::Cancelling);
        assert_eq!(rows(&e, "arcus_cancel").last().unwrap()["by"], "order_id");
    }

    #[tokio::test]
    async fn retreat_cancel_waits_for_a_modify_in_flight_then_cancels_its_replacement_by_the_new_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_cancel = true;
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let i = e.lanes[0].orders.iter().position(|o| o.client_id == bid).unwrap();
        let was = e.lanes[0].orders[i].price;
        e.lanes[0].orders[i].modifying = Some((was - 0.01, now + 1));
        books_for(&mut e, 0, now + 5, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, now + 5);
        assert!(rows(&e, "arcus_cancel").is_empty(), "never a second request at one order");
        assert!(modifies_of(&e, &bid).is_empty());
        e.on_arcus_reply(0, &bid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN", "orderId": "o-r1"}) }), now + 18);
        assert_eq!(resting(&e, &bid).order_id.as_deref(), Some("o-r1"));
        e.decide_lane(0, now + 18);
        let c = rows(&e, "arcus_cancel");
        assert_eq!(c.len(), 1, "{c:?}");
        assert_eq!((c[0]["by"].as_str(), c[0]["order_id"].as_str()), (Some("order_id"), Some("o-r1")));
    }

    #[tokio::test]
    async fn retreat_cancel_leaves_moves_toward_the_market_to_modify() {
        // Both books drop 3 cents once the quotes have aged: the bid retreats (cancel),
        // the ask merely sits too high and chases by modify once the price has held.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_cancel = true;
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        let was = resting(&e, &ask).price;
        let t = now + e.lanes[0].params.min_requote_ms;
        let hold = e.lanes[0].params.toward_hold_ms;
        for at in [t, t + hold] {
            books_for(&mut e, 0, at, (159.87, 159.97), (159.97, 160.07));
            e.decide_lane(0, at);
        }
        let m = modifies_of(&e, &ask);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0]["price"].as_f64().unwrap() < was - 0.02, "{was} -> {m:?}");
        let c = rows(&e, "arcus_cancel");
        assert!(c.iter().all(|r| r["client_id"] == bid.as_str()), "only the bid is pulled: {c:?}");
        assert_eq!(c.len(), 1, "{c:?}");
    }

    #[tokio::test]
    async fn a_retreat_cancel_replacement_waits_as_usual_once_the_market_is_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, bid, was, now) = dropped_bid(dir.path(), |p| p.retreat_cancel = true);
        // rh comes straight back before Arcus confirms the cancel.
        books_for(&mut e, 0, now + 20, (159.90, 160.00), (160.00, 160.10));
        cancelled(&mut e, &bid, now + 32);
        let before = bids_placed(&e).len();
        e.decide_lane(0, now + 33);
        assert_eq!(bids_placed(&e).len(), before, "no early re-post of the old price");
        // The entries went up on the real clock, a hair after `now`.
        let t = e.lanes[0].last_place_ms[0] + e.lanes[0].params.min_requote_ms;
        books_for(&mut e, 0, t, (159.90, 160.00), (160.00, 160.10));
        e.decide_lane(0, t);
        let b = bids_placed(&e);
        assert_eq!(b.len(), before + 1, "{b:?}");
        assert!((b.last().unwrap()["price"].as_f64().unwrap() - was).abs() < 1e-9, "back on the usual rules: {b:?}");
    }

    #[tokio::test]
    async fn a_fill_ends_the_retreat_cancel_shortcut() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, bid, _was, now) = dropped_bid(dir.path(), |p| p.retreat_cancel = true);
        assert!(e.lanes[0].retreats[0].is_some());
        // The taker beat the cancel: the bid filled first.
        e.on_fill(&json!({"tradeId": "t-1", "marketId": 28, "side": "BUY", "size": "0.0625", "price": "159.90",
            "role": "MAKER", "clientId": bid, "orderId": format!("o-{bid}"), "createdAt": now * 1000 + 20_000}), now + 20, false);
        assert!(e.lanes[0].retreats[0].is_none());
    }

    #[tokio::test]
    async fn a_stale_retreat_cancel_shortcut_is_not_used() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, bid, _was, now) = dropped_bid(dir.path(), |p| {
            p.retreat_cancel = true;
            p.min_requote_ms = 60_000;
        });
        cancelled(&mut e, &bid, now + 32);
        let before = bids_placed(&e).len();
        let late = now + 5 + RETREAT_REPLACE_MS + 1;
        books_for(&mut e, 0, late, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, late);
        assert_eq!(bids_placed(&e).len(), before, "past RETREAT_REPLACE_MS the usual wait applies");
    }

    #[tokio::test]
    async fn the_retreat_cancel_shortcut_is_only_for_the_role_it_pulled() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, bid, _was, now) = dropped_bid(dir.path(), |p| p.retreat_cancel = true);
        // Say the position moved meanwhile and the side's quote is a close now.
        e.lanes[0].retreats[0].as_mut().unwrap().role = Role::Exit;
        cancelled(&mut e, &bid, now + 32);
        let before = bids_placed(&e).len();
        e.decide_lane(0, now + 33);
        assert_eq!(bids_placed(&e).len(), before, "another role waits as usual");
    }

    /// The five live markets (11-29): auto_maker + guard_keep + always-on guard +
    /// IOC persistence. The ask rests, then Binance runs 3.1 bp over rh.
    fn live_shape_ask_pushed(dir: &std::path::Path, retreat_cancel: bool) -> (Engine, String, u64) {
        let (mut e, cid, now) = auto_maker_ask_resting(dir, true, 0.1, Role::Exit);
        let p = &mut e.lanes[0].params;
        p.guard_keep = true;
        p.take_persistence = true;
        p.retreat_cancel = retreat_cancel;
        e.decide_lane(0, now);
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        (e, cid, now)
    }

    #[tokio::test]
    async fn on_the_live_shape_a_retreat_cancel_reposts_where_guard_keep_would_have_kept_the_quote() {
        // guard_keep keeps a pushed resting quote, judged on the band's price before the
        // push; a cancel must not turn it into a new quote judged on the pushed price
        // against auto_maker_post_bps (the 11-25 pull regime: no fills for 47 min).
        let dir = tempfile::tempdir().unwrap();
        let (off, cid_off, _) = live_shape_ask_pushed(dir.path(), false);
        let m = modifies_of(&off, &cid_off);
        let kept_px = m.last().expect("guard_keep moves it by modify")["price"].as_f64().unwrap();
        assert_eq!(resting(&off, &cid_off).state, LiveState::Open);
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = live_shape_ask_pushed(dir.path(), true);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        let asks = |e: &Engine| placed(e).into_iter().filter(|o| o["side"] == "ask").count();
        let before = asks(&e);
        e.on_arcus_reply(0, &cid, "cancel", Ok(arcus_api::Reply { status: 200, body: json!({"status": "CANCELED",
            "orderId": format!("o-{cid}"), "filledSize": "0", "remainingSize": "0.1000000"}) }), now + 30);
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != cid));
        e.decide_lane(0, now + 31);
        let a: Vec<Value> = placed(&e).into_iter().filter(|o| o["side"] == "ask").collect();
        assert_eq!(a.len(), before + 1, "re-posted at once: {a:?}");
        let px = a.last().unwrap()["price"].as_f64().unwrap();
        assert!((px - kept_px).abs() < 1e-9, "where guard_keep's modify put it: {px} vs {kept_px}");
    }

    #[tokio::test]
    async fn on_the_live_shape_a_stale_retreat_no_longer_counts_as_a_working_quote() {
        // Past RETREAT_REPLACE_MS the side is judged as a new quote again: the
        // pushed price against auto_maker_post_bps, which it fails.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = live_shape_ask_pushed(dir.path(), true);
        e.on_arcus_reply(0, &cid, "cancel", Ok(arcus_api::Reply { status: 200, body: json!({"status": "CANCELED",
            "orderId": format!("o-{cid}"), "filledSize": "0", "remainingSize": "0.1000000"}) }), now + 30);
        let asks = |e: &Engine| placed(e).into_iter().filter(|o| o["side"] == "ask").count();
        let before = asks(&e);
        let late = now + 2 + RETREAT_REPLACE_MS + 10;
        books_for(&mut e, 0, late, (159.90, 160.11), (159.90, 160.10));
        let touch = Touch { bid: 159.90, ask: 160.11, bid_size: 10.0, ask_size: 0.1 };
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: late });
        e.on_event(Event::ArcusDepth { market: 0, depth: Depth { bids: vec![(159.90, 10.0)],
            asks: vec![(160.11, 0.1), (160.12, 10.0)] }, at_ms: late });
        e.on_event(bn_book(late, 160.04, 160.06));
        e.decide_lane(0, late);
        assert_eq!(asks(&e), before, "stale: a new quote on its pushed price fails the post rule");
    }

    #[tokio::test]
    async fn retreat_cancel_makes_the_auto_makers_away_move_the_pull_itself() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.lanes[0].params.retreat_cancel = true;
        e.decide_lane(0, now);
        let before = modifies_of(&e, &cid).len();
        // Binance's mid 3.1 bps over rh's: the ask is carried ~3.6 bps, past auto_maker_pull_bps.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert_eq!(modifies_of(&e, &cid).len(), before, "no modify");
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        assert_eq!(rows(&e, "arcus_cancel").last().unwrap()["by"], "order_id");
        assert!(e.lanes[0].retreats[1].is_none(), "a pull: no replacement shortcut, no lingering working side");
        assert_eq!(rows(&e, "retreat_cancel").last().unwrap()["replace"], false);
    }

    #[tokio::test]
    async fn retreat_cancel_modifies_again_when_the_budget_runs_low() {
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, _was, _) = dropped_bid(dir.path(), |p| p.retreat_cancel = true);
        assert!(modifies_of(&e, &bid).is_empty());
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.retreat_cancel = true;
        e.order_budget = Some(RETREAT_CANCEL_MIN_BUDGET - 1.0);
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        books_for(&mut e, 0, now + 5, (159.87, 159.97), (159.97, 160.10));
        e.decide_lane(0, now + 5);
        assert_eq!(modifies_of(&e, &bid).len(), 1, "the cancel pool is kept for pulls");
        assert!(rows(&e, "arcus_cancel").is_empty());
    }

    #[tokio::test]
    async fn a_further_drop_past_an_in_flight_modify_waits_for_reply_then_modifies() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), true, 0.1, Role::Exit);
        e.lanes[0].params.guard_keep = true;
        e.lanes[0].params.retreat_bps = 10.0;
        e.decide_lane(0, now);
        // First adverse Binance tick sends Modify #1 with the +10 bps retreat cushion.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(now_lane(0), now + 2);
        let m = modifies_of(&e, &cid);
        assert_eq!(m.len(), 1, "{m:?}");
        let target = m[0]["price"].as_f64().unwrap();
        assert!(resting(&e, &cid).modifying.is_some());
        // Even a crash past `target` while Modify #1 is in flight does NOT fire a slower
        // DELETE or a racing concurrent modifyOrder: wait for Modify #1's reply.
        e.on_event(bn_book(now + 6, 160.35, 160.37));
        e.decide_lane(0, now + 6);
        assert!(rows(&e, "arcus_cancel").is_empty(), "never fires slow mid-modify DELETE");
        assert_eq!(resting(&e, &cid).state, LiveState::Open);
        assert_eq!(modifies_of(&e, &cid).len(), 1, "never sends a racing concurrent modifyOrder: {target}");
        // As soon as Modify #1 returns OPEN, immediately fire Modify #2 to the new retreated price.
        e.on_arcus_reply(0, &cid, "modify", Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN", "orderId": "o-m1"}) }), now + 15);
        e.decide_lane(0, now + 15);
        let m = modifies_of(&e, &cid);
        assert_eq!(m.len(), 2, "immediately fires retreat Modify #2 once Modify #1 lands: {m:?}");
        assert!(m[1]["price"].as_f64().unwrap() > target, "Modify #2 retreats further: {target} -> {:?}", m[1]["price"]);
        assert!(rows(&e, "arcus_cancel").is_empty(), "stayed modify-only with zero cancels");
    }

    // ---- The speed trigger

    /// One event, then the market's decisions at the event's own time, as live
    /// (where both are the wall clock): `handle` decides at the test's real now.
    fn at(e: &mut Engine, event: Event, now: u64) {
        e.on_event(event);
        e.decide_lane(0, now);
    }

    /// NVDA resting both sides, Binance warm 3.1 bps under rh; then the 11-27
    /// 16:17:45 shape: Binance up 1.5 bps (an up-lead), then down 2.1 bps in
    /// 3 ms, which nets the lead to only -0.6, under the 1.0 trigger.
    /// Returns (engine, bid client id, the bid's price before, when the fall landed).
    fn fall_that_cancels_an_up_lead(dir: &std::path::Path, speed_bps: f64) -> (Engine, String, f64, u64) {
        fall_with(dir, speed_bps, |_| {})
    }

    fn fall_with(dir: &std::path::Path, speed_bps: f64, tweak: impl Fn(&mut Params)) -> (Engine, String, f64, u64) {
        let (mut e, _hedges) = engine(dir);
        e.lanes[0].params.bn_speed_bps = speed_bps;
        e.lanes[0].params.bn_speed_ms = 25;
        tweak(&mut e.lanes[0].params);
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        binance_warm(&mut e, now);
        let was = resting(&e, &bid).price;
        at(&mut e, bn_book(now + 1, 160.014, 160.034), now + 1);
        assert!(modifies_of(&e, &bid).is_empty(), "an up-lead leaves the bid alone");
        at(&mut e, bn_book(now + 4, 159.9804, 160.0004), now + 4);
        (e, bid, was, now + 4)
    }

    #[tokio::test]
    async fn without_the_speed_trigger_a_fall_that_cancels_an_up_lead_steps_the_bid_a_cent_or_two() {
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, was, _) = fall_that_cancels_an_up_lead(dir.path(), 0.0);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price < was && price >= was - 0.03, "a small step and no cushion, as live today: {was} -> {price}");
        assert!(rows(&e, "bn_speed").is_empty());
    }

    #[tokio::test]
    async fn the_speed_trigger_makes_the_first_modify_carry_the_run_and_the_cushion() {
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, was, _) = fall_that_cancels_an_up_lead(dir.path(), 2.0);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "one modify, not a step and a second one: {m:?}");
        // rh's bid carried 2.1 + 1.0 extra = 3.1 bps (~5c), then the 10 bps cushion (~16c).
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price <= was - 0.18, "jumped clear of the run in one modify: {was} -> {price}");
        let fired = rows(&e, "bn_speed");
        assert_eq!(fired.len(), 1, "{fired:?}");
        assert_eq!(fired[0]["side"].as_str(), Some("bid"), "a fall endangers the bid only: {fired:?}");
        assert!((fired[0]["run_bps"].as_f64().unwrap() - 2.1).abs() < 0.05, "{fired:?}");
        assert!(fired[0]["lead_bps"].as_f64().unwrap() > -1.0, "the lead alone was under the trigger: {fired:?}");
    }

    #[tokio::test]
    async fn a_run_logs_one_bn_speed_row_however_many_passes_see_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _bid, _was, t) = fall_that_cancels_an_up_lead(dir.path(), 2.0);
        // The run is still inside its 25 ms window on each of these passes.
        for dt in [2u64, 5, 10, 20] {
            e.decide_lane(0, t + dt);
        }
        assert_eq!(rows(&e, "bn_speed").len(), 1, "{:?}", rows(&e, "bn_speed"));
        // Once the push has eased under the trigger, a new run is news again.
        let later = t + 3 * e.lanes[0].params.bn_release_ms;
        at(&mut e, bn_book(later, 159.9452, 159.9652), later);
        let fired = rows(&e, "bn_speed");
        assert_eq!(fired.len(), 2, "{fired:?}");
        assert!((fired[1]["run_bps"].as_f64().unwrap() - 2.2).abs() < 0.05, "{fired:?}");
    }

    #[tokio::test]
    async fn the_speed_trigger_prices_the_bid_off_the_whole_run_even_with_no_cushion() {
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, was, _) = fall_with(dir.path(), 2.0, |p| p.retreat_bps = 0.0);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        // rh's bid carried 2.1 + 1.0 extra = 3.1 bps: 160.00 -> 159.950, ~5c, where the lead alone gave ~2c.
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price <= was - 0.04 && price >= was - 0.07, "{was} -> {price}");
    }

    #[tokio::test]
    async fn a_speed_run_takes_the_cushion_even_when_the_move_is_under_requote_bps() {
        let dir = tempfile::tempdir().unwrap();
        let (e, bid, was, _) = fall_with(dir.path(), 2.0, |p| p.requote_bps = 5.0);
        let m = modifies_of(&e, &bid);
        assert_eq!(m.len(), 1, "{m:?}");
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price <= was - 0.18, "the 3.1 bps move is under requote_bps, the run still brings the cushion: {was} -> {price}");
    }

    #[tokio::test]
    async fn the_speed_trigger_ignores_the_same_fall_spread_over_longer_than_its_window() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_speed_bps = 2.0;
        e.lanes[0].params.bn_speed_ms = 25;
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        binance_warm(&mut e, now);
        let was = resting(&e, &bid).price;
        at(&mut e, bn_book(now + 1, 160.014, 160.034), now + 1);
        // The same 2.1 bps down, in ten steps 30 ms apart: never 2 bps inside 25 ms.
        for i in 1..=10u64 {
            let mid = 160.024 - 0.00336 * i as f64;
            at(&mut e, bn_book(now + 1 + 30 * i, mid - 0.01, mid + 0.01), now + 1 + 30 * i);
        }
        assert!(rows(&e, "bn_speed").is_empty(), "{:?}", rows(&e, "bn_speed"));
        for m in modifies_of(&e, &bid) {
            assert!(m["price"].as_f64().unwrap() >= was - 0.03, "no cushion jump on a slow drift: {was} -> {m:?}");
        }
    }

    #[tokio::test]
    async fn one_binance_jump_after_a_quiet_spell_counts_from_the_mid_standing_before_it() {
        // Nothing ticked inside the window but the jump itself: the run is
        // measured from the mid that stood when the window opened.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_speed_bps = 2.0;
        let now = now_ms();
        let (bid, _ask) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        binance_warm(&mut e, now);
        at(&mut e, bn_book(now + 900, 159.955, 159.975), now + 900);
        let fired = rows(&e, "bn_speed");
        assert_eq!(fired.len(), 1, "{fired:?}");
        assert!((fired[0]["run_bps"].as_f64().unwrap() - 2.1875).abs() < 0.01, "{fired:?}");
        assert_eq!(modifies_of(&e, &bid).len(), 1);
    }

    #[tokio::test]
    async fn the_speed_push_only_ever_carries_a_side_further_than_the_guard_did() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_speed_bps = 2.0;
        let now = now_ms();
        e.lanes[0].bn_speed_env = [(2.0, now), (0.0, 0)];
        let base = Touch { bid: 160.00, ask: 160.10, bid_size: 10.0, ask_size: 10.0 };
        // 2.0 bps run + 1.0 extra: the bid carried to 160.00 x (1 - 3 bps) = 159.952.
        let shallow = Touch { bid: 159.99, ..base };
        assert!((e.quoted(0, base, shallow, now).bid - 159.952).abs() < 1e-9, "past a shallower guard");
        let deep = Touch { bid: 159.90, ..base };
        assert_eq!(e.quoted(0, base, deep, now).bid, 159.90, "never back toward the market from a deeper guard");
        assert_eq!(e.quoted(0, base, deep, now).ask, 160.10, "the other side untouched");
    }

    #[tokio::test]
    async fn the_speed_push_eases_back_with_the_release_half_life() {
        let dir = tempfile::tempdir().unwrap();
        let (e, _bid, _was, at) = fall_that_cancels_an_up_lead(dir.path(), 2.0);
        let [bid, ask] = e.speed_push(0, at);
        assert!((bid - 2.1).abs() < 0.05 && ask == 0.0, "{bid} {ask}");
        let [half, _] = e.speed_push(0, at + e.lanes[0].params.bn_release_ms);
        assert!((half - bid / 2.0).abs() < 0.01, "halves over bn_release_ms: {bid} -> {half}");
        assert_eq!(e.speed_push(0, at + 6 * e.lanes[0].params.bn_release_ms), [0.0, 0.0], "gone once under the floor");
    }

    #[tokio::test]
    async fn the_speed_trigger_leaves_takers_exactly_as_they_were() {
        // Binance down 1.5 bps, then up 2.1 bps in 3 ms: a run against our sells
        // that nets the lead to only +0.6. Arcus's bid then sits between the sell
        // gate off today's touch and the one the speed push would give: the IOC
        // goes, as it would with the trigger off.
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        for k in 0..700u64 {
            e.markets[0].band.update(-14.0 + (k % 7) as f64 * 0.5, (now / 1000 - 700 + k) as f64);
        }
        books(&mut e, now);
        hedged_nvda(&mut e, 0.0);
        e.lanes[0].params.taker_only = true;
        e.lanes[0].params.bn_speed_bps = 2.0;
        e.lanes[0].armed = true;
        binance_warm(&mut e, now);
        at(&mut e, bn_book(now + 1, 159.966, 159.986), now + 1);
        at(&mut e, bn_book(now + 4, 159.9996, 160.0196), now + 4);
        let fired = rows(&e, "bn_speed");
        assert_eq!(fired.len(), 1, "{fired:?}");
        assert_eq!(fired[0]["side"].as_str(), Some("ask"));
        let rh = Touch { bid: 160.00, ask: 160.10, bid_size: 10.0, ask_size: 10.0 };
        let arcus = Touch { bid: 159.90, ask: 160.00, bid_size: 10.0, ask_size: 10.0 };
        let spec = e.lanes[0].spec().unwrap();
        let (base, thin) = e.anchored(0, rh);
        let (led, _) = e.led(0, base, now + 4);
        let quoted = e.quoted(0, base, led, now + 4);
        let sell = |t: Touch| e.take_gates(0, arcus, t, thin, &spec).into_iter().find(|g| g.side == Side::Ask).expect("a sell gate").price;
        let (today, pushed) = (sell(led), sell(quoted));
        let bid = (today / spec.tick - 1e-9).ceil() * spec.tick;
        assert!(bid < pushed - 1e-9, "room for a bid between the gates: {today} {bid} {pushed}");
        books_for(&mut e, 0, now + 5, (bid, bid + 0.10), (160.00, 160.10));
        e.decide_lane(0, now + 5);
        let iocs: Vec<Value> = placed(&e).into_iter().filter(|o| o["ioc"].as_bool() == Some(true)).collect();
        assert_eq!(iocs.len(), 1, "the sell IOC goes on today's gate, not the pushed one: {iocs:?}");
        assert_eq!(iocs[0]["side"].as_str(), Some("ask"), "{iocs:?}");
    }

    #[test]
    fn bn_speed_defaults_off_and_bounds() {
        let p = Params::default();
        assert_eq!((p.bn_speed_bps, p.bn_speed_ms), (0.0, 25), "ships off");
        let old: Params = serde_json::from_str(r#"{"bn_extra_bps": 1.0}"#).unwrap();
        assert_eq!((old.bn_speed_bps, old.bn_speed_ms), (0.0, 25), "a params.json from before reads it off");
        for (bps, ms, ok) in [(0.0, 25, true), (2.0, 5, true), (20.0, 1_000, true), (20.1, 25, false), (-0.1, 25, false),
                              (f64::NAN, 25, false), (2.0, 4, false), (2.0, 1_001, false)] {
            assert_eq!(validate(&Params { bn_speed_bps: bps, bn_speed_ms: ms, ..Params::default() }).is_ok(), ok, "{bps} {ms}");
        }
    }

    #[test]
    fn binance_mids_keep_the_one_standing_before_the_window_and_clear_when_the_feed_drops() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.handle(bn_book(now, 159.99, 160.01));
        e.handle(bn_book(now + 5_000, 160.00, 160.02));
        e.handle(bn_book(now + 5_010, 160.01, 160.03));
        let mids: Vec<u64> = e.markets[0].bn_mids.iter().map(|&(at, _)| at).collect();
        assert_eq!(mids, [now, now + 5_000, now + 5_010], "the mid standing since `now` is kept for the window's start");
        e.handle(bn_book(now + 8_000, 160.02, 160.04));
        let mids: Vec<u64> = e.markets[0].bn_mids.iter().map(|&(at, _)| at).collect();
        assert_eq!(mids, [now + 5_010, now + 8_000], "{mids:?}");
        for conn in 0..e.bn_up.len() {
            e.bn_up[conn] = true;
        }
        for conn in 0..e.bn_up.len() {
            e.handle(Event::BnFeed { conn, up: false });
        }
        assert!(e.markets[0].bn_mids.is_empty());
    }

    fn now_lane(lane: usize) -> usize {
        lane
    }

    #[tokio::test]
    async fn priority_replies_and_per_lane_batching_prevent_cross_market_starvation() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        let (bid, _) = resting_entries(&mut e, now);
        dead_port_arcus(&mut e);
        binance_warm(&mut e, now);
        let (mut ev_tx, mut ev_rx) = mpsc::channel::<Event>(1024);
        let (rep_tx, mut rep_rx) = mpsc::channel::<Event>(64);
        let _ = &mut ev_tx;
        // Start an in-flight modify on NVDA (lane 0).
        e.handle(bn_book(now + 1, 159.96, 159.98));
        assert!(resting(&e, &bid).modifying.is_some());
        // Flood `events` with 200 unarmed TSLA (market 11) ticks, plus a crash on NVDA at the tail,
        // while NVDA's Modify #1 reply sits in `replies`.
        for k in 0..200 {
            let touch = Touch { bid: 300.0 + k as f64 * 0.01, ask: 300.1 + k as f64 * 0.01, bid_size: 10.0, ask_size: 10.0 };
            ev_tx.try_send(Event::Binance {
                frame: binance::Frame::Book { market: 11, u: now + 2 + k, touch, t_ms: now + 2 + k },
                at_ms: now + 2,
            }).unwrap();
        }
        rep_tx.try_send(Event::ArcusReply {
            market: 0,
            client_id: bid.clone(),
            action: "modify",
            result: Ok(arcus_api::Reply { status: 200, body: json!({"status": "OPEN", "orderId": "o-m1"}) }),
            timing: Timing { decided_ms: 0, sent_ms: now + 1, done_ms: now + 12 },
        }).unwrap();
        // 1) A mid-drain reply interrupts the TSLA flood and clears NVDA's `modifying` immediately!
        let first = ev_rx.try_recv().unwrap();
        e.drain_events(first, &mut ev_rx, &mut rep_rx, now + 12);
        assert!(resting(&e, &bid).modifying.is_none(), "reply jumped ahead of the remaining TSLA backlog");
        assert!(ev_rx.len() > 190, "stopped market-data drain as soon as reply arrived");
        // 2) Draining pure unarmed TSLA ticks only dirties lane 11 (bit 11), never lane 0!
        let mut dirty = 0;
        while let Ok(ev) = ev_rx.try_recv() {
            dirty |= e.on_event(ev);
        }
        assert_eq!(dirty, 1 << 11, "unarmed TSLA ticks never dirty NVDA: {dirty:#b}");
    }

    #[tokio::test]
    async fn cancel_by_client_ack_before_place_open_immediately_recancels_by_order_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        // Speculative client-id cancel while place is in flight -> 202 CANCEL_ACKNOWLEDGED at t=1_000_000us.
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        let ack = arcus_api::Reply { status: 202, body: json!({
            "clientId": cid, "status": "CANCEL_ACKNOWLEDGED", "updateTime": 1_000_000u64,
        }) };
        e.on_arcus_reply(0, &cid, "cancel", Ok(ack), now + 15);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1);
        // Place returns 200 OPEN with createdAt=1_063_000us (after the cancel ack): must immediately cancel by order_id!
        let opened = arcus_api::Reply { status: 200, body: json!({
            "clientId": cid, "orderId": "o-1", "status": "OPEN",
            "price": "160.11", "remainingSize": "0.1", "createdAt": 1_063_000u64,
        }) };
        e.on_arcus_reply(0, &cid, "place", Ok(opened), now + 100);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 2, "must immediately follow up with order_id cancel: {cancels:?}");
        assert_eq!((cancels[1]["by"].as_str(), cancels[1]["order_id"].as_str()), (Some("order_id"), Some("o-1")));
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        assert!(!resting(&e, &cid).cancel_by_client);
    }

    #[tokio::test]
    async fn place_open_before_late_cancel_by_client_ack_with_earlier_timestamp_recancels_by_order_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        // Place reply (createdAt=1_063_000us) arrives before the cancel 202 reply (updateTime=1_000_000us).
        let opened = arcus_api::Reply { status: 200, body: json!({
            "clientId": cid, "orderId": "o-1", "status": "OPEN",
            "price": "160.11", "remainingSize": "0.1", "createdAt": 1_063_000u64,
        }) };
        e.on_arcus_reply(0, &cid, "place", Ok(opened), now + 12);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1);
        let ack = arcus_api::Reply { status: 202, body: json!({
            "clientId": cid, "status": "CANCEL_ACKNOWLEDGED", "updateTime": 1_000_000u64,
        }) };
        e.on_arcus_reply(0, &cid, "cancel", Ok(ack), now + 20);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 2, "late 202 ack before createdAt must trigger order_id cancel: {cancels:?}");
        assert_eq!((cancels[1]["by"].as_str(), cancels[1]["order_id"].as_str()), (Some("order_id"), Some("o-1")));
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
    }

    #[tokio::test]
    async fn definite_place_failure_retires_speculatively_cancelling_order() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        let crossed = arcus_api::Reply { status: 400, body: json!({"error": "ALO_WOULD_CROSS"}) };
        e.on_arcus_reply(0, &cid, "place", Ok(crossed), now + 15);
        assert!(e.lanes[0].orders.iter().all(|o| o.client_id != cid), "4xx place failure must retire the cancelling order");
    }

    #[tokio::test]
    async fn stuck_cancelling_order_retries_by_order_id_after_cancel_check_delay() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.on_event(bn_book(now + 2, 160.04, 160.06));
        e.decide_lane(0, now + 2);
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        let status_reply = arcus_api::Reply { status: 200, body: json!({"orders": [
            {"clientId": cid, "orderId": "o-stuck", "status": "OPEN", "price": "160.11", "remainingSize": "0.1"}
        ]}) };
        e.on_arcus_reply(0, &cid, "maker_status", Ok(status_reply), now + 2 + CANCEL_CHECK_DELAY_MS);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 2, "maker_status after CANCEL_CHECK_DELAY_MS must retry by order_id: {cancels:?}");
        assert_eq!((cancels[1]["by"].as_str(), cancels[1]["order_id"].as_str()), (Some("order_id"), Some("o-stuck")));
        assert_eq!(resting(&e, &cid).state, LiveState::Cancelling);
        assert!(!resting(&e, &cid).cancel_by_client);
    }

    #[tokio::test]
    async fn arcus_lag_trips_on_high_median_pulls_quotes_and_recovers_after_five_healthy_probes() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        dead_port_arcus(&mut e);
        let now = now_ms();
        let (bid, ask) = resting_entries(&mut e, now);
        assert_eq!(placed(&e).len(), 2, "resting quotes posted while healthy");

        for k in 0..3u64 {
            e.handle(Event::ArcusRateLimit { rtt_ms: 42 + k, result: Ok(json!({})) });
        }
        assert!(e.lanes[0].arcus_lag_paused, "p50 >= 40ms across 3 samples must trip");
        assert_eq!(rows(&e, "arcus_cancel").len(), 2, "must cancel both resting quotes immediately");
        let (bp, bq) = (resting(&e, &bid).price, resting(&e, &bid).qty);
        let (ap, aq) = (resting(&e, &ask).price, resting(&e, &ask).qty);
        e.on_event(order_update(&bid, "CANCELED", bp, bq));
        e.on_event(order_update(&ask, "CANCELED", ap, aq));

        let before = placed(&e).len();
        e.lanes[0].last_place_ms = [0; 2];
        e.decide(now + 200);
        assert_eq!(placed(&e).len(), before, "must not place quotes while paused");

        for k in 0..4u64 {
            e.handle(Event::ArcusRateLimit { rtt_ms: 15 + k, result: Ok(json!({})) });
            assert!(e.lanes[0].arcus_lag_paused, "needs 5 consecutive healthy probes before resuming");
        }
        e.handle(Event::ArcusRateLimit { rtt_ms: 14, result: Ok(json!({})) });
        assert!(!e.lanes[0].arcus_lag_paused, "resumes after 5 consecutive fast probes");
        assert!(placed(&e).len() > before, "re-quotes immediately upon recovery");
    }

    #[tokio::test]
    async fn arcus_lag_trips_immediately_on_timeout_or_error_and_still_hedges() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        dead_port_arcus(&mut e);
        let now = now_ms();
        let _ = resting_entries(&mut e, now);
        assert_eq!(placed(&e).len(), 2);

        e.handle(Event::ArcusRateLimit { rtt_ms: 3_000, result: Err("timeout".into()) });
        assert!(e.lanes[0].arcus_lag_paused, "error probe must trip immediately");
        assert_eq!(rows(&e, "arcus_cancel").len(), 2, "resting quotes pulled immediately");

        // An in-flight Arcus fill arriving while lag-paused must still hedge on RH.
        e.on_event(Event::ArcusAccount {
            channel: "positions".into(),
            snapshot: true,
            contents: json!({"positions": [{"marketId": 28, "side": "LONG", "size": "0.1"}]}),
        });
        e.decide(now + 10);
        let h = hedges.try_recv().expect("RH hedge must still run while Arcus lag-paused");
        assert!(h.is_ask && (h.qty - 0.1).abs() < 1e-9);
    }

    #[tokio::test]
    async fn arcus_lag_ignores_single_isolated_blip_and_respects_zero_disable() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        e.lanes[0].armed = true;
        e.lanes[0].arcus_pos = Some(0.0);
        e.lanes[0].rh_pos = Some(0.0);

        for rtt in [12u64, 14, 13, 85, 15] {
            e.handle(Event::ArcusRateLimit { rtt_ms: rtt, result: Ok(json!({})) });
            assert!(!e.lanes[0].arcus_lag_paused, "single isolated 85ms blip must not trip (rtt={rtt})");
        }

        // Trip with two consecutive >= 2*thr samples, then disable via arcus_max_rtt_ms = 0.
        e.handle(Event::ArcusRateLimit { rtt_ms: 82, result: Ok(json!({})) });
        e.handle(Event::ArcusRateLimit { rtt_ms: 84, result: Ok(json!({})) });
        assert!(e.lanes[0].arcus_lag_paused);
        let mut patch = serde_json::Map::new();
        patch.insert("arcus_max_rtt_ms".into(), json!(0));
        e.on_command(Command::PatchParams(0, patch));
        assert!(!e.lanes[0].arcus_lag_paused, "setting arcus_max_rtt_ms=0 clears lag pause");
        e.handle(Event::ArcusRateLimit { rtt_ms: 500, result: Err("err".into()) });
        assert!(!e.lanes[0].arcus_lag_paused, "arcus_max_rtt_ms=0 disables lag trips");
    }

    #[tokio::test]
    async fn arcus_lag_ignores_a_throttled_probe() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        // Live 11-27 16:45:59: rateLimit answered 429 in 13 ms and the old code paused every market.
        e.handle(Event::ArcusRateLimit { rtt_ms: 13, result: Err("Arcus rateLimit HTTP 429".into()) });
        assert!(!e.lanes[0].arcus_lag_paused, "a 429 is quota, not latency");
        assert!(e.arcus_rtt.is_empty(), "a throttled probe is no sample");
        assert!(e.last_arcus_rtt_ms > now_ms() + 3_000, "the probe backs off after a 429");
    }

    #[tokio::test]
    async fn binance_push_past_calm_pullback_bps_retreats_with_cushion_in_one_shot() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.calm_pullback_bps = 0.5;
        e.lanes[0].params.bn_trigger_bps = 1.0;
        e.lanes[0].params.retreat_bps = 5.0;
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        let was = resting(&e, &ask).price;
        // +0.625 bp Binance push lies inside [calm_pullback_bps=0.5, bn_trigger_bps=1.0):
        // must immediately retreat with retreat_bps (5 bp) instead of locking with a 0-cushion 2c modify.
        e.handle(bn_book(now + 1, 160.00, 160.02));
        let m = modifies(&e);
        assert_eq!(m.len(), 1, "expected immediate cushioned retreat: {m:?}");
        assert_eq!(m[0]["client_id"], ask.as_str());
        let price = m[0]["price"].as_f64().unwrap();
        assert!(price >= was + 0.08, "must include 5 bp retreat cushion on first modify: {was} -> {price}");
    }

    #[test]
    fn auction_pause_covers_pre_open_0925_and_moc_1550_ny() {
        // EST (UTC-5): 09:24:59 = 14:24:59 UTC, 09:25:00 = 14:25:00 UTC, 15:49:30 = 20:49:30 UTC.
        assert!(!in_opening_minutes(utc(2026, 11, 30, 14, 24, 59), 20));
        assert!(in_opening_minutes(utc(2026, 11, 30, 14, 25, 0), 20));
        assert!(in_opening_minutes(utc(2026, 11, 30, 14, 27, 50), 20), "09:27:50 pre-open");
        assert!(!in_opening_minutes(utc(2026, 11, 30, 20, 49, 29), 20));
        assert!(in_opening_minutes(utc(2026, 11, 30, 20, 49, 30), 20), "15:49:30 EST MOC start");
        assert!(in_opening_minutes(utc(2026, 11, 30, 20, 50, 0), 20), "15:50:00 EST MOC imbalance");
        assert!(in_opening_minutes(utc(2026, 11, 30, 20, 51, 59), 20));
        assert!(!in_opening_minutes(utc(2026, 11, 30, 20, 52, 0), 20));
        // EDT (UTC-4): 15:50:00 EDT = 19:50:00 UTC.
        assert!(in_opening_minutes(utc(2026, 6, 16, 19, 50, 0), 20), "15:50:00 EDT MOC imbalance");
        // Weekend and 0 minutes remain off.
        assert!(!in_opening_minutes(utc(2026, 11, 29, 20, 50, 0), 20));
        assert!(!in_opening_minutes(utc(2026, 11, 30, 20, 50, 0), 0));
    }

    #[tokio::test]
    async fn hung_adverse_modify_past_200ms_triggers_fallback_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        dead_port_arcus(&mut e);
        let now = now_ms();
        let (_, ask) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);
        // Start an adverse modify on ask at t = now + 1.
        e.on_event(bn_book(now + 1, 160.02, 160.04));
        e.decide_lane(0, now + 1);
        assert!(resting(&e, &ask).modifying.is_some());
        assert!(rows(&e, "arcus_cancel").is_empty(), "must not cancel at t=0");

        // Before 200 ms: keep single in-flight modify with no redundant cancel.
        books(&mut e, now + 150);
        e.decide_lane(0, now + 150);
        assert!(rows(&e, "arcus_cancel").is_empty(), "still < 200 ms: no fallback cancel yet");

        // At >= 200 ms while still against us: must pull by client id immediately.
        books(&mut e, now + 201);
        e.on_event(bn_book(now + 201, 160.03, 160.05));
        e.decide_lane(0, now + 201);
        let cancels = rows(&e, "arcus_cancel");
        assert_eq!(cancels.len(), 1, "hung adverse modify >= 200ms must trigger fallback cancel");
        assert_eq!(cancels[0]["client_id"], ask.as_str());
        assert_eq!(cancels[0]["by"], "client_id");
    }

    #[tokio::test]
    async fn cancel_order_not_found_records_done_id_and_does_not_count_as_reject() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_persistent_sell(&mut e, now);
        let ask = pending_maker(&mut e, Side::Ask, 160.44, now + 1_800);
        let oid = format!("o-{ask}");
        e.on_event(order_update(&ask, "OPEN", 160.44, 0.075));
        dead_port_arcus(&mut e);
        decide_at_sell_touch(&mut e, now + 2_000, (160.40, 160.41));
        assert_eq!(resting(&e, &ask).state, LiveState::Cancelling);
        assert_eq!(rows(&e, "arcus_cancel").len(), 1);

        let refused = arcus_api::Reply {
            status: 200,
            body: json!({"clientId": ask, "orderId": oid, "status": "REJECTED", "rejectionReason": "ORDER_NOT_FOUND"}),
        };
        e.on_arcus_reply(0, &ask, "cancel", Ok(refused), now + 2_030);
        assert!(e.lanes[0].armed, "lane must stay armed");
        assert_eq!(e.lanes[0].rejects, 0, "cancel ORDER_NOT_FOUND must not count as a reject");
        assert!(e.lanes[0].orders.is_empty(), "order must be retired");
        assert!(e.lanes[0].done_at(&oid).is_some(), "order id must be recorded in done_ids");

        // A late WS OPEN frame for that same orderId must be treated as stale, not spin-cancelled as a leftover.
        e.on_order_update(&open_frame(&ask, &oid, "160.44"), now + 2_060);
        assert!(e.lanes[0].orders.is_empty());
        assert_eq!(rows(&e, "arcus_cancel").len(), 1, "no repeat cancel for already-gone order");
        assert!(!e.notes.iter().any(|(_, n)| n.contains("leftover")));
        assert_eq!(rows(&e, "arcus_stale_order").len(), 1);
    }

    #[tokio::test]
    async fn dms_retries_transient_failure_and_only_halts_after_three_failures() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        e.lanes[0].armed = true;
        e.lanes[0].dms_armed = true;
        e.lanes[0].dms_until_us = Some((now + 40_000) * 1000);
        e.lanes[0].dms_sent_ms = now;

        // First two transient network errors keep the lane armed and schedule a fast retry in DMS_RETRY_MS.
        e.on_arcus_reply(0, "", "dms", Err("connection closed before message completed".into()), now + 50);
        assert!(e.lanes[0].armed);
        assert_eq!(e.lanes[0].dms_failures, 1);
        assert_eq!(e.lanes[0].dms_sent_ms, now + 50 - (DMS_REFRESH_MS - DMS_RETRY_MS));

        e.on_arcus_reply(0, "", "dms", Err("connection closed before message completed".into()), now + 1_600);
        assert!(e.lanes[0].armed);
        assert_eq!(e.lanes[0].dms_failures, 2);

        // A successful refresh resets the failure counter.
        let ok = arcus_api::Reply {
            status: 200,
            body: json!({"status": "scheduled", "time": (now + 61_600) * 1000}),
        };
        e.on_arcus_reply(0, "", "dms", Ok(ok), now + 1_650);
        assert!(e.lanes[0].armed);
        assert_eq!(e.lanes[0].dms_failures, 0);

        // Three consecutive failures do halt the lane.
        for k in 1..=3u64 {
            e.on_arcus_reply(0, "", "dms", Err("connection closed before message completed".into()), now + 20_000 + k * 1_600);
        }
        assert!(!e.lanes[0].armed, "three consecutive DMS failures must halt");
        assert!(e.notes.iter().any(|(_, n)| n.contains("Arcus dead man's switch could not be armed")));
    }

    #[tokio::test]
    async fn toward_modify_waits_while_bn_guard_is_active() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_smooth = true;
        e.lanes[0].params.bn_lead = true;
        e.lanes[0].params.bn_trigger_bps = 0.5;
        e.lanes[0].params.calm_pullback_bps = 0.3;
        e.lanes[0].params.retreat_bps = 5.0;
        e.lanes[0].params.min_requote_ms = 1_000;
        e.lanes[0].params.toward_hold_ms = 500;
        e.lanes[0].params.bn_release_ms = 1_000;
        e.lanes[0].params.retreat_cancel = false;
        let now = now_ms();
        let (bid, _) = resting_entries(&mut e, now);
        binance_warm(&mut e, now);

        // Adverse -1.25 bp Binance move retreats the bid with retreat_bps cushion.
        e.on_event(bn_book(now + 1, 159.97, 159.99));
        e.decide(now + 1);
        let retreats = modifies(&e);
        assert_eq!(retreats.len(), 1, "expected initial retreat modify");
        let retreated_px = retreats[0]["price"].as_f64().unwrap();
        let bq = resting(&e, &bid).size;
        e.on_event(order_update(&bid, "OPEN", retreated_px, bq));
        assert!(resting(&e, &bid).modifying.is_none());

        // Even past min_requote_ms + toward_hold_ms, do not step back toward touch while BN guard is active.
        for dt in [1_200, 1_800] {
            books(&mut e, now + dt);
            e.on_event(bn_book(now + dt, 159.97, 159.99));
            e.decide(now + dt);
        }
        assert_eq!(modifies(&e).len(), 1, "must hold retreated bid while BN lead is still against us");

        // Once BN lead clears and the smooth guard decays (< 0.3 bp half-life >2.1s), wait toward_hold_ms then step back toward touch.
        for dt in [1_900, 2_900, 3_900, 4_500, 5_100] {
            books(&mut e, now + dt);
            e.on_event(bn_book(now + dt, 159.99, 160.01));
            e.decide(now + dt);
        }
        let ms = modifies(&e);
        assert!(ms.len() >= 2, "expected toward modify once BN guard cleared: {ms:?}");
        let last = ms.last().unwrap();
        assert_eq!(last["client_id"], bid.as_str());
        assert_eq!(last["against_us"], false);
        assert!(last["price"].as_f64().unwrap() > retreated_px);
    }

    #[tokio::test]
    async fn take_walks_depth_past_top_of_book_dust() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);
        e.lanes[0].params.take_persistence = false;
        e.lanes[0].params.taker_only = false;
        e.lanes[0].params.auto_maker = true;
        e.lanes[0].params.maker_buy = false;
        e.lanes[0].params.maker_sell = false;

        // Top-of-book ask is dust ($1.58 < $5 min_order_usd); behind it sits liquidity outside gate.price.
        let touch = Touch { bid: 157.99, ask: 158.00, bid_size: 10.0, ask_size: 0.01 };
        books_for(&mut e, 0, now, (157.99, 158.00), (160.00, 160.10));
        e.on_event(Event::ArcusBook { market: 0, touch, at_ms: now });
        e.on_event(Event::ArcusDepth {
            market: 0,
            depth: Depth { bids: vec![(157.99, 10.0)], asks: vec![(158.00, 0.01), (160.50, 5.0)] },
            at_ms: now,
        });
        e.decide_lane(0, now);
        assert!(placed(&e).is_empty(), "must not fire IOC when only dust is inside gate.price");

        // Now add real ask depth inside gate.price (~160.12 for +10 bp gate, capped well below 158.05? No: gate > 158.05):
        e.on_event(Event::ArcusDepth {
            market: 0,
            depth: Depth { bids: vec![(157.99, 10.0)], asks: vec![(158.00, 0.01), (158.05, 5.0)] },
            at_ms: now + 1,
        });
        e.decide_lane(0, now + 1);
        let orders = placed(&e);
        assert_eq!(orders.len(), 1, "expected IOC sweeping past top-of-book dust: {orders:?}");
        assert_eq!(orders[0]["side"], "bid");
        assert_eq!(orders[0]["ioc"], true);
        assert!(orders[0]["qty"].as_f64().unwrap() >= 0.5);
    }

    #[tokio::test]
    async fn toward_modify_allowed_during_deep_dislocation_even_when_bn_guarded() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_smooth = true;
        e.lanes[0].params.bn_lead = true;
        e.lanes[0].params.bn_trigger_bps = 0.5;
        e.lanes[0].params.calm_pullback_bps = 0.3;
        e.lanes[0].params.retreat_bps = 5.0;
        e.lanes[0].params.min_requote_ms = 1_000;
        e.lanes[0].params.toward_hold_ms = 500;
        e.lanes[0].params.bn_release_ms = 1_000;
        e.lanes[0].params.retreat_cancel = false;
        let now = now_ms();
        let (bid, _) = resting_entries(&mut e, now);
        let initial_px = resting(&e, &bid).price;
        binance_warm(&mut e, now);

        // RH + BN jump +125 bp while Arcus ask lags far below RH, capping our wanted bid well past the band + retreat cushion,
        // and BN still leads negatively against the bid so bn_guarded(Bid) stays active.
        for dt in [1_100, 1_700] {
            books_for(&mut e, 0, now + dt, (160.35, 160.40), (162.00, 162.10));
            e.on_event(bn_book(now + dt, 161.97, 161.99));
            e.decide(now + dt);
        }
        let ms = modifies(&e);
        let bid_mod = ms.iter().rfind(|m| m["client_id"] == bid.as_str()).expect("expected toward modify during deep dislocation");
        assert_eq!(bid_mod["against_us"], false);
        assert!(bid_mod["price"].as_f64().unwrap() > initial_px, "{bid_mod:?}");
    }

    #[tokio::test]
    async fn lane_json_exposes_take_orders_sync_and_streaks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let now = now_ms();
        warm_nvda_for_takes(&mut e, now, 0.0);

        let changes = json!({"take_persistence": true}).as_object().unwrap().clone();
        e.on_command(Command::PatchParams(0, changes));
        let m0 = &e.snapshot()["markets"][0];
        assert_eq!(m0["take_orders_sync"], json!(true));
        assert_eq!(m0["take_streaks"]["bid"], Value::Null);
        assert_eq!(m0["take_streaks"]["ask"], Value::Null);

        e.on_event(Event::ArcusOpenOrders { market: 0, asked_ms: now_ms(), result: Ok(json!({"orders": []})) });
        let m1 = &e.snapshot()["markets"][0];
        assert_eq!(m1["take_orders_sync"], json!(false));

        books_for(&mut e, 0, now, (160.40, 160.41), (160.00, 160.10));
        e.decide_lane(0, now);
        let ask_streak = &e.snapshot()["markets"][0]["take_streaks"]["ask"];
        assert_eq!(ask_streak["samples"], json!(1), "{ask_streak:?}");
    }

    #[tokio::test]
    async fn clamped_quote_retreats_when_bn_guarded_even_if_q_price_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_smooth = true;
        e.lanes[0].params.bn_lead = true;
        e.lanes[0].params.bn_trigger_bps = 0.5;
        e.lanes[0].params.calm_pullback_bps = 0.3;
        e.lanes[0].params.retreat_bps = 5.0;
        e.lanes[0].params.bn_extra_bps = 1.0;
        e.lanes[0].params.bn_release_ms = 1_000;
        e.lanes[0].params.retreat_cancel = false;
        let now = now_ms();
        for k in 0..700u64 {
            e.markets[0].band.update(2.0, (now / 1000 - 700 + k) as f64);
        }
        // Arcus ask is low (160.00) so the bid rests clamped at arcus.ask - tick = 159.99,
        // ~3.87 bp below the un-clamped band level (~160.05), less than retreat_bps (5.0).
        books_for(&mut e, 0, now, (159.98, 160.00), (160.02, 160.06));
        hedged_nvda(&mut e, 0.0);
        e.lanes[0].armed = true;
        e.decide(now);
        let bid_order = placed(&e).into_iter().find(|o| o["side"] == "bid").expect("bid placed");
        let bid = bid_order["client_id"].as_str().unwrap().to_string();
        let qty = bid_order["qty"].as_f64().unwrap();
        e.on_event(order_update(&bid, "OPEN", 159.99, qty));
        let was = resting(&e, &bid).price;
        assert_eq!(was, 159.99);
        dead_port_arcus(&mut e);
        // Warm bn_premium at bn_mid = 160.04 == rh_mid = 160.04 (premium ~ 0).
        for at_t in [now - 60_000, now - 30_000, now] {
            e.handle(bn_book(at_t, 160.03, 160.05));
        }

        // Binance dips by ~0.62 bp to trigger bn_guarded(Bid) (0.62 >= calm_band 0.3),
        // while wanted raw price (~160.026) STILL clamps to q.price = 159.99 == o.price!
        e.on_event(bn_book(now + 10, 160.02, 160.04)); // bn_mid = 160.03 vs rh_mid 160.04 -> lead = -0.62 bp
        e.decide(now + 10);
        let ms = modifies(&e);
        assert_eq!(ms.len(), 1, "clamped bid must retreat once when bn_guarded turns on: {ms:?}");
        let retreated_px = ms[0]["price"].as_f64().unwrap();
        assert!(retreated_px <= was - 0.08, "expected ~5 bps retreat from {was}: {retreated_px}");

        // Settle the modify, then tick again with bn_guarded still active: must not double-retreat.
        let oid = resting(&e, &bid).order_id.clone().unwrap();
        e.on_event(Event::ArcusReply {
            market: 0,
            client_id: bid.clone(),
            action: "modify",
            result: Ok(arcus_api::Reply {
                status: 200,
                body: json!({"orderId": oid, "price": retreated_px.to_string(), "status": "OPEN"}),
            }),
            timing: Timing { decided_ms: now + 10, sent_ms: now + 10, done_ms: now + 12 },
        });
        e.decide(now + 20);
        assert_eq!(modifies(&e).len(), 1, "must not retreat a second time while bn_guarded remains active");
    }

    #[tokio::test]
    async fn bn_speed_catches_multi_tick_slide_within_1000ms_and_ignores_single_tick_flicker() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_lead = true;
        e.lanes[0].params.bn_speed_bps = 0.5;
        e.lanes[0].params.bn_speed_ms = 1_000;
        let now = now_ms();

        // Single $0.01 flicker at ~$160 (~0.625 bp >= 0.5 bp, but < $0.015 min move) is ignored.
        e.on_event(bn_book(now, 160.00, 160.01));
        e.on_event(bn_book(now + 100, 159.99, 160.00));
        assert_eq!(e.bn_run(0, now + 100), [0.0, 0.0], "single $0.01 tick must not fire speed trigger");

        // Multi-tick $0.05 slide over 800 ms (~0.76 bp >= 0.5 bp and >= $0.015) triggers bid run cleanly.
        let t2 = now + 5_000;
        e.on_event(bn_book(t2 - 1_100, 655.05, 655.06));
        e.on_event(bn_book(t2, 655.05, 655.06));
        e.on_event(bn_book(t2 + 400, 655.02, 655.03));
        e.on_event(bn_book(t2 + 800, 655.00, 655.01)); // 0.76 bp drop over 800 ms inside 1000 ms window
        let run = e.bn_run(0, t2 + 800);
        assert!(run[0] >= 0.75, "expected multi-tick slide inside 1000ms window to fire: {run:?}");
        assert_eq!(run[1], 0.0);
    }

    #[tokio::test]
    async fn new_quote_while_bn_guarded_places_at_retreat_price_unless_deep_dislocation() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        e.lanes[0].params.bn_smooth = true;
        e.lanes[0].params.bn_lead = true;
        e.lanes[0].params.bn_trigger_bps = 0.5;
        e.lanes[0].params.calm_pullback_bps = 0.3;
        e.lanes[0].params.retreat_bps = 5.0;
        e.lanes[0].params.bn_extra_bps = 1.0;
        let now = now_ms();
        for k in 0..700u64 {
            e.markets[0].band.update(2.0, (now / 1000 - 700 + k) as f64);
        }
        // Warm market & Binance without resting orders yet.
        books_for(&mut e, 0, now, (159.98, 160.00), (160.02, 160.06));
        hedged_nvda(&mut e, 0.0);
        e.lanes[0].armed = true;
        e.lanes[0].params.maker_buy = false;
        e.lanes[0].params.maker_sell = false;
        e.decide(now);
        for at_t in [now - 60_000, now - 30_000, now] {
            e.handle(bn_book(at_t, 160.03, 160.05));
        }

        // Enable maker_buy while bn_guarded(Bid) is active and q.price is near touch (not deep dislocation).
        e.on_event(bn_book(now + 10, 160.02, 160.04)); // negative lead on bid -> bn_guarded(Bid)
        e.lanes[0].params.maker_buy = true;
        e.decide(now + 10);
        let p = placed(&e);
        assert_eq!(p.len(), 1, "expected one bid placed: {p:?}");
        let px = p[0]["price"].as_f64().unwrap();
        assert!(px <= 159.92, "new bid placed while bn_guarded must include retreat_bps cushion: {px}");
    }

    #[tokio::test]
    async fn unconfirmed_maker_place_retires_after_three_missing_status_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_on_its_way(dir.path());
        e.lanes[0].params.take_persistence = true;

        // Uncertain TCP reset on place + TCP reset on follow-up client-id cancel leaves it Placing without an order_id.
        e.on_arcus_reply(0, &cid, "place", Err("connection reset by peer".into()), now + 3);
        e.lanes[0].orders[0].state = LiveState::Cancelling;
        e.lanes[0].orders[0].cancel_by_client = true;
        e.on_arcus_reply(0, &cid, "cancel", Err("connection reset by peer".into()), now + 5);
        assert_eq!((e.lanes[0].orders[0].state, e.lanes[0].orders[0].order_id.as_deref()), (LiveState::Placing, None));

        let empty = || Ok(arcus_api::Reply { status: 200, body: json!({"orders": []}) });
        // First 2 misses and 3rd miss before UNCONFIRMED_PLACE_MIN_AGE_MS (30s) keep the order.
        e.on_arcus_reply(0, &cid, "maker_status", empty(), now + 8_000);
        assert_eq!(e.lanes[0].orders.len(), 1);
        e.on_arcus_reply(0, &cid, "maker_status", empty(), now + 20_000);
        assert_eq!(e.lanes[0].orders.len(), 1);
        e.on_arcus_reply(0, &cid, "maker_status", empty(), now + 25_000);
        assert_eq!(e.lanes[0].orders.len(), 1, "must wait for min age before retiring");

        // Next miss at >= 30s retires the unconfirmed place cleanly.
        e.on_arcus_reply(0, &cid, "maker_status", empty(), now + 32_000);
        assert!(e.lanes[0].orders.is_empty(), "unconfirmed place must retire after missing status reads");
        assert!(e.notes.iter().any(|(_, n)| n.contains("retiring unconfirmed place")), "{:?}", e.notes);
    }

    #[tokio::test]
    async fn confirmed_order_never_retires_on_missing_status_reads() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, cid, now) = auto_maker_ask_resting(dir.path(), false, 0.1, Role::Exit);
        e.lanes[0].params.take_persistence = true;
        assert!(e.lanes[0].orders[0].order_id.is_some());

        let empty = || Ok(arcus_api::Reply { status: 200, body: json!({"orders": []}) });
        for dt in [10_000, 22_000, 34_000, 46_000, 65_000] {
            e.on_arcus_reply(0, &cid, "maker_status", empty(), now + dt);
        }
        assert_eq!(e.lanes[0].orders.len(), 1, "order with a confirmed order_id must never retire on empty orders reads");
    }

    #[test]
    fn the_page_state_is_built_only_after_a_reader_asks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut e, _hedges) = engine(dir.path());
        let page = e.setup.state.subscribe();
        let reads = e.setup.state_reads.clone();
        assert!(!e.publish_if_asked(), "nobody asked: nothing is built");
        assert_eq!(page.borrow().as_str(), "");
        reads.ask();
        reads.ask();
        assert!(e.publish_if_asked(), "one build answers every reader that asked");
        let built: Value = serde_json::from_str(page.borrow().as_str()).unwrap();
        assert_eq!(built["markets"].as_array().unwrap().len(), MARKETS.len());
        assert!(!e.publish_if_asked(), "no reader since: no rebuild");
        reads.ask();
        assert!(e.publish_if_asked(), "a later reader gets a later build");
    }

    #[tokio::test]
    async fn rh_order_updates_are_logged_against_the_hedge_and_change_nothing() {
        use super::super::rh_orders::OrderUpdate;
        let dir = tempfile::tempdir().unwrap();
        let (mut e, mut hedges) = engine(dir.path());
        let now = now_ms();
        books(&mut e, now);
        e.on_event(Event::RhAccount { snapshot: true, frame: json!({"positions": {}, "trades": {}}) });
        e.on_event(Event::ArcusAccount { channel: "positions".into(), snapshot: true,
            contents: json!({"positions": {"28": {"marketId": 28, "side": "LONG", "size": "0.075"}}, "lastSequenceId": 5}) });
        e.tick(now);
        let h = hedges.try_recv().expect("a hedge");
        e.on_event(Event::HedgeSent { client_order_index: 4242, id: h.id, result: Ok(rh::Sent { tx_hash: "0xabc".into() }) });
        let acked_ms = e.lanes[0].flights[0].sent_ms;
        let update = |coi: i64, status: &str| OrderUpdate {
            market_index: MARKETS[0].rh_id, client_order_index: coi, order_index: 9001, status: status.into(),
            time_in_force: "immediate-or-cancel".into(), is_ask: true, initial: Some(0.075), filled: Some(0.0),
            remaining: Some(0.0), transaction_time_us: Some(1_796_730_000_123_456) };
        let dirty = e.on_event(Event::RhOrders { snapshot: false, orders: vec![update(4242, "canceled-not-enough-liquidity")], at_ms: acked_ms + 305 });
        assert_eq!(dirty, 0, "observe only: nothing to decide");
        assert_eq!(e.lanes[0].flights.len(), 1, "observe only: the flight stays until its trade or the 3 s check");
        e.tick(now + 400);
        assert!(hedges.try_recv().is_err(), "observe only: no re-hedge");
        e.on_event(Event::RhOrders { snapshot: false, orders: vec![update(777, "filled")], at_ms: acked_ms + 310 });
        e.on_event(Event::RhOrders { snapshot: true, orders: vec![update(1, "open")], at_ms: acked_ms + 320 });

        let rows = e.db.rows("rh_order");
        assert_eq!(rows.len(), 2, "updates are logged, a snapshot is not: {rows:?}");
        assert_eq!(rows[0]["symbol"], MARKETS[0].symbol);
        assert_eq!(rows[0]["coi"], 4242);
        assert_eq!(rows[0]["status"], "canceled-not-enough-liquidity");
        assert_eq!(rows[0]["in_flight"], true);
        assert_eq!(rows[0]["hedge_id"], h.id);
        assert_eq!(rows[0]["since_ack_ms"], 305);
        assert_eq!(rows[0]["filled"], 0.0);
        assert_eq!(rows[1]["coi"], 777);
        assert_eq!(rows[1]["in_flight"], false, "an order no flight knows is still logged");
        assert!(rows[1]["since_ack_ms"].is_null());
        let acks = e.db.rows("hedge_ack");
        assert_eq!(acks[0]["coi"], 4242, "the ack carries the order's client index for offline joins");
    }
}
