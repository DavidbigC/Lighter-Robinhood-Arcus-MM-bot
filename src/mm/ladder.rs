//! Pure quoting decisions: band levels + books + position -> Arcus quotes,
//! taker actions and rh hedges. No I/O and no clock.
//!
//! Basis convention: (Arcus / rh - 1) * 1e4 bps. Every price is computed off
//! the rh touch the hedge will cross (a bid hedges by selling rh at its bid,
//! an ask by buying rh at its ask).

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Bid,
    Ask,
}

impl Side {
    /// A favorable edge lowers the bid or raises the ask.
    pub fn price_offset_bps(self, edge_bps: f64) -> f64 {
        match self {
            Self::Bid => -edge_bps,
            Self::Ask => edge_bps,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "lowercase", tag = "kind")]
pub enum Role {
    Entry { pct: f64 },
    Exit,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Tier {
    pub pct: f64,
    /// Order clip. A tier's cap is `max_position_usd` split over the side's tiers.
    pub size_usd: f64,
    pub buy: bool,
    pub sell: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Params {
    pub halflife_s: u32,
    pub tiers: Vec<Tier>,
    pub exit_pct: f64,
    pub max_position_usd: f64,
    pub requote_bps: f64,
    pub min_requote_ms: u64,
    /// A quote left too far from the market moves toward it only once the
    /// wanted price has stayed `requote_bps` better this long. Moves away are
    /// never held. On 11-14/15, 29% of the moves toward were undone by a move
    /// away within 500 ms: two order units each, and exposure in between.
    pub toward_hold_ms: u64,
    /// Extra distance, in bps, added when a resting quote modifies away from
    /// the market (`against_us`), so one modify clears a fast move instead of
    /// stepping a cent and waiting an HTTP round trip locked behind `modifying`.
    /// The quote returns on the normal `min_requote_ms` + `toward_hold_ms` hold.
    /// 0 = modify to the exact wanted price.
    pub retreat_bps: f64,
    /// A calm pull-back (no lead, speed run or `requote_bps` jump behind it)
    /// waits until the quote rests this many bps too generous, so it does not
    /// hold the order's one request slot for a tick. 11-27 SPY 11:00:00,
    /// 14:58:53, 18:06:39: a 1-cent step held it 57-100 ms and the big retreat
    /// behind it lost. Adverse moves and moves toward the market are untouched.
    /// 0 = off: every tick that makes the quote too generous is fixed at once.
    pub calm_pullback_bps: f64,
    /// Retreat by cancel, not modify (off by default). A resting quote the
    /// market moved against is cancelled by its order id, and the side posts a
    /// fresh ALO at the retreat price as soon as Arcus confirms the order gone,
    /// without waiting `min_requote_ms`. Moves toward the market still modify.
    /// Measured 11-29: a modify's OPEN is the gateway's receipt and the book
    /// changes 18-32 ms after it (30-45 ms after send); a by-id cancel's reply
    /// is the engine's, done ~27 ms after send, and stays so when modifies
    /// stall (since 11-27, cancels within 0.5 s of a modify that took 60+ ms
    /// to Arcus took a median 27 ms; 4 of 133 were slow too).
    pub retreat_cancel: bool,
    pub take_close: bool,
    pub take_close_extra_bps: f64,
    pub take_open: bool,
    pub take_open_extra_bps: f64,
    /// Rest nothing on Arcus, entry or exit: trade only by IOC, entries past
    /// the entry tier and closes past the exit level by `take_bps`. Takes both
    /// kinds whatever `take_open` and `take_close` say, or the mode would be a
    /// pause.
    pub taker_only: bool,
    /// Keep the taker-only IOC rules and rest eligible quotes near the Arcus book.
    pub auto_maker: bool,
    pub auto_maker_post_bps: f64,
    pub auto_maker_pull_bps: f64,
    /// Rest buy (sell) orders on Arcus, entry and close alike. Off pulls that
    /// side's resting orders and posts none, like `taker_only` for one side;
    /// that side's taker entries and closes still follow their own switches.
    pub maker_buy: bool,
    pub maker_sell: bool,
    /// The whole edge past the band level a taker-only IOC must clear, entry
    /// and exit alike, with the Arcus taker fee inside it, not added on top. At
    /// the fee it breaks even on the level.
    pub take_bps: f64,
    /// Require strategy IOCs to stay executable at the same entry tier or exit gate.
    pub take_persistence: bool,
    /// Pause strategy IOCs after 5s of unchanged Arcus oracle and this much
    /// movement on rh or Binance. Zero disables the guard.
    pub oracle_stall_move_bps: f64,
    pub hedge_slippage_bps: f64,
    pub max_unhedged_s: f64,
    pub stale_ms: u64,
    /// Price off Binance too. When rh trails Binance's move by
    /// `bn_trigger_bps`, the side that move endangers is priced off rh's
    /// touch carried that far plus `bn_extra_bps`, ahead of rh.
    pub bn_lead: bool,
    pub bn_trigger_bps: f64,
    pub bn_extra_bps: f64,
    /// Memory of the usual rh-over-Binance gap.
    pub bn_halflife_s: u32,
    /// Below this many Arcus orders left, stop repricing on Binance.
    pub bn_min_budget: f64,
    /// The always-on guard. Off: the step above. On: the endangered side is
    /// carried by the lead itself, up at once and easing back with half-life
    /// `bn_release_ms`, plus `bn_extra_bps` ramped in to whole at
    /// `bn_trigger_bps`. 11-25: the step flickered at 1.0 bp and each flick
    /// off re-posted the cheap price, lifted 91 and 119 ms later.
    /// On by default since 11-25 (operator: every market).
    pub bn_smooth: bool,
    pub bn_release_ms: u64,
    /// The speed trigger, off at 0: when Binance's mid runs this many bps
    /// against a side within `bn_speed_ms`, that side's maker quote is
    /// carried by the whole run (plus `bn_extra_bps`, easing back like the
    /// guard) and its first modify takes `retreat_bps` at once. The guard
    /// reads the lead net of where rh sat, so a fall that first cancels an
    /// up-lead moves the bid a cent: 11-27 16:17:45 NVDA, Binance down 2 bp in
    /// 5 ms read as a -0.52 lead; the 2c step landed in 37 ms and the real
    /// retreat went second, into a 190 ms Arcus jam, 56 ms behind the taker.
    /// Maker quotes only: takers, hedges and the page's lead are unchanged.
    pub bn_speed_bps: f64,
    pub bn_speed_ms: u64,
    /// With the always-on guard: a quote already resting is held or pulled
    /// on the band's own price, before the push. The push only moves it, by
    /// modify (~11 ms to Arcus, a cancel ~25), however far the lead goes; the
    /// auto-maker pulls it once the band itself is past `auto_maker_pull_bps`
    /// from the Arcus book. Off: a push past that reach pulls it.
    pub guard_keep: bool,
    /// Hold Arcus quoting and taking (and pull resting quotes) while `bn_lead`
    /// is enabled on a market with a Binance feed and the Binance lead is still
    /// cold (e.g. ~30s post-restart warmup) or stale/disconnected. rh hedging
    /// still runs.
    pub bn_lead_required: bool,
    /// Price off where this many of the largest clip would fill on rh's top
    /// levels, not rh's raw touch, and hold an entry on a side those levels
    /// cannot fill. 0 = the raw touch.
    pub depth_mult: f64,
    /// Minutes from 9:30 New York (the US cash open) in which this market
    /// rests and takes nothing on Arcus, only timing it with probes. rh
    /// hedging goes on. 0 = off. 11-23/24: the first 15 minutes moved 2-3x a
    /// quiet midday and Arcus cancels slowed to a 250 ms p99.
    pub open_pause_min: u32,
    /// Hedge a new Arcus fill at once even while an earlier rh hedge is in
    /// flight, sized for the new fill only and never against the ones out.
    /// Off: one hedge at a time, the next after rh reports the last traded.
    pub hedge_overlap: bool,
    /// When rh's order stream reports this market's hedge IOC cancelled with
    /// nothing traded, that hedge is done at once (rh's ~300 ms delay) and the
    /// next goes, instead of after the 3 s check and a position re-read. At
    /// most two such re-hedges in a row; a hedge that trades resets the count.
    pub hedge_cancel_settles: bool,
    /// Give the rh hedge IOC the room a Binance lead says rh still owes: the
    /// side it hits carried by the lead against it, up to 25 bp past
    /// `hedge_slippage_bps`. 11-25 NVDA 14:25:00: rh repriced 24 bp inside
    /// its 300 ms bump and both IOCs at the touch less 15 bp missed.
    pub hedge_bn_lead: bool,
    /// Enter only when the reference gap pays the side: an Arcus sell needs
    /// the 30-min implied funding difference (Arcus book vs its oracle, rh
    /// mark vs its index; refgap.rs) at `ref_gap_min` bp/h or more, a buy at
    /// minus that or less. A cold gap admits no entry. Closes never wait.
    /// 11-25 study: on the logged books the band with gap >= 0.1 kept 203 bp
    /// after a 2.4 bp round trip against 155 for the band alone.
    pub ref_gap_filter: bool,
    pub ref_gap_min: f64,
    /// Entry minimum used while Arcus reports `isOutsideRth == true` (overnight,
    /// US holidays, weekends). Same sign convention as `ref_gap_min`.
    pub ref_gap_min_off_hours: f64,
    /// Hold the position while the reference gap still pays it: the band's
    /// close, resting or taken, waits while a long has the gap at
    /// -`ref_gap_hold_min` or less, a short at +min or more. A cold gap holds
    /// nothing; over the cap (exit-only) and a flatten never wait. 11-25 study
    /// (the sim's hold_gap at 0.2): entries at gap >= 0.1 kept 215 bp after a
    /// 2.4 bp round trip with the hold, 203 without; holds 5.1 h vs 3.9 h.
    pub ref_gap_hold: bool,
    pub ref_gap_hold_min: f64,
    /// Pause Arcus quoting and taking when recent Arcus REST RTT reaches this
    /// threshold in milliseconds. 0 disables the guard.
    pub arcus_max_rtt_ms: u64,
    /// Judge each round trip against its own normal (off by default): the
    /// breaker reads a reply less how much slower than a modify that kind
    /// normally is (a confirmed cancel or a post-only place +23 ms, an IOC
    /// +60). 11-27..29: modify p50 16 ms, by-id cancel 39, place 38-44; of 250
    /// real trips, 164 were tripped by a place (rtt p50 49) and 59 by a cancel
    /// (47), 10 by a modify (70). Replay of the 37 h since the breaker went
    /// live: 283 trips / 169 min paused as now, 18 / 4 min judged this way.
    /// The 300 ms instant trip and errors stay on the raw reply.
    pub arcus_rtt_by_action: bool,
}

impl Default for Params {
    fn default() -> Self {
        Self {
            halflife_s: 14_400,
            tiers: vec![Tier { pct: 90.0, size_usd: 12.0, buy: true, sell: true }],
            exit_pct: 50.0,
            max_position_usd: 40.0,
            requote_bps: 1.5,
            min_requote_ms: 1_000,
            toward_hold_ms: 500,
            retreat_bps: 10.0,
            calm_pullback_bps: 0.0,
            retreat_cancel: false,
            take_close: true,
            take_close_extra_bps: 0.0,
            take_open: false,
            take_open_extra_bps: 1.0,
            taker_only: false,
            auto_maker: false,
            auto_maker_post_bps: 1.0,
            auto_maker_pull_bps: 2.0,
            maker_buy: true,
            maker_sell: true,
            take_bps: 2.25,
            take_persistence: false,
            oracle_stall_move_bps: 0.0,
            hedge_slippage_bps: 15.0,
            max_unhedged_s: 10.0,
            stale_ms: 3_000,
            bn_lead: true,
            bn_trigger_bps: 1.0,
            bn_extra_bps: 1.0,
            bn_halflife_s: 60,
            bn_min_budget: 5_000.0,
            bn_smooth: true,
            bn_release_ms: 1_000,
            bn_speed_bps: 0.0,
            bn_speed_ms: 25,
            depth_mult: 0.0,
            open_pause_min: 0,
            hedge_overlap: false,
            hedge_cancel_settles: false,
            hedge_bn_lead: false,
            guard_keep: false,
            bn_lead_required: false,
            ref_gap_filter: false,
            ref_gap_min: 0.1,
            ref_gap_min_off_hours: -0.2,
            ref_gap_hold: false,
            ref_gap_hold_min: 0.2,
            arcus_max_rtt_ms: 40,
            arcus_rtt_by_action: false,
        }
    }
}

/// Price and size grids for one traded market.
#[derive(Clone, Copy, Debug)]
pub struct Spec {
    /// Arcus price tick.
    pub tick: f64,
    /// Arcus size step.
    pub step: f64,
    /// rh size lot; Arcus entry sizes are whole lots so a full fill hedges exactly.
    pub lot: f64,
    /// rh price tick.
    pub rh_tick: f64,
    /// Smallest entry worth resting (rh's $10 minimum quote).
    pub min_entry_usd: f64,
    /// Arcus minimum order notional; a smaller position is dust.
    pub min_order_usd: f64,
    /// Arcus's off-hours trading bounds, None in regular hours. Arcus rejects
    /// a sell at or below `lower_bound` and a buy at or above `upper_bound`
    /// (FILL_WILL_EXCEED_TRADING_BOUND).
    pub lower_bound: Option<f64>,
    pub upper_bound: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Touch {
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

impl Touch {
    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Quote {
    pub side: Side,
    pub role: Role,
    pub price: f64,
    pub qty: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Take {
    pub side: Side,
    pub role: Role,
    /// IOC limit: the worst price that still clears the gate.
    pub price: f64,
    pub qty: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Hedge {
    pub is_ask: bool,
    pub qty: f64,
    pub price: f64,
}

/// Band level lookup: action side and role -> signed price offset from the
/// hedge touch in bps, None while that band is cold.
pub type Levels<'a> = &'a dyn Fn(Side, Role) -> Option<f64>;

// Grid snapping. The epsilon keeps an exact multiple (159.93 / 0.01) from
// landing one step short through float error.
fn floor_to(x: f64, step: f64) -> f64 {
    (x / step + 1e-7).floor() * step
}

fn ceil_to(x: f64, step: f64) -> f64 {
    (x / step - 1e-7).ceil() * step
}

fn round_to(x: f64, step: f64) -> f64 {
    (x / step).round() * step
}

/// How far off Arcus's touch an opening-pause probe rests.
pub const PROBE_AWAY: f64 = 0.02;

/// An opening-pause speed probe on `side`: the minimum order, `PROBE_AWAY`
/// off Arcus's touch, as (price, qty). It lives about 100 ms, place to pull.
pub fn probe(side: Side, arcus: Touch, spec: &Spec) -> (f64, f64) {
    let price = match side {
        Side::Bid => floor_to(arcus.bid * (1.0 - PROBE_AWAY), spec.tick),
        Side::Ask => ceil_to(arcus.ask * (1.0 + PROBE_AWAY), spec.tick),
    };
    let price = round_to(price, spec.tick);
    (price, round_to(ceil_to(spec.min_order_usd / price, spec.lot), spec.lot))
}

/// `price` pulled inside Arcus's off-hours bounds: a sell one tick over the
/// floor at the lowest, a buy one tick under the ceiling at the highest.
pub fn within_bounds(side: Side, price: f64, spec: &Spec) -> f64 {
    match (side, spec.lower_bound, spec.upper_bound) {
        (Side::Ask, Some(lower), _) => price.max(round_to(floor_to(lower, spec.tick) + spec.tick, spec.tick)),
        (Side::Bid, _, Some(upper)) => price.min(round_to(ceil_to(upper, spec.tick) - spec.tick, spec.tick)),
        _ => price,
    }
}

fn at(price: f64, bps: f64) -> f64 {
    price * (1.0 + bps / 1e4)
}

/// Push `wanted_price` further away from the market by `retreat_bps` when
/// moving a resting quote out of harm's way, snapped to `spec.tick`, kept
/// non-crossing for ALO and inside off-hours bounds. 0 leaves it as-is.
pub fn retreat_price(side: Side, wanted_price: f64, retreat_bps: f64, arcus: Touch, spec: &Spec) -> f64 {
    if retreat_bps <= 0.0 {
        return wanted_price;
    }
    let price = match side {
        Side::Bid => floor_to(at(wanted_price, -retreat_bps), spec.tick).min(arcus.ask - spec.tick),
        Side::Ask => ceil_to(at(wanted_price, retreat_bps), spec.tick).max(arcus.bid + spec.tick),
    };
    let snapped = within_bounds(side, round_to(price, spec.tick), spec);
    match side {
        Side::Bid => snapped.min(wanted_price),
        Side::Ask => snapped.max(wanted_price),
    }
}

/// The worst price an order for `qty` reaches on `levels`, best first; None
/// when they hold less.
fn depth_price(levels: &[(f64, f64)], qty: f64) -> Option<f64> {
    let mut held = 0.0;
    for &(price, size) in levels {
        held += size;
        if held >= qty - 1e-9 {
            return Some(price);
        }
    }
    None
}

/// rh's touch as a hedge of `qty` would meet it: each side at the worst level
/// that hedge crosses (depth-weighted anchor), so a small order at the top
/// cannot price a clip many times its size. A side whose levels hold less
/// than `qty` is thin, `[bid, ask]`, and priced at its deepest level. Only
/// ever away from the market.
pub fn depth_anchor(rh: Touch, bids: &[(f64, f64)], asks: &[(f64, f64)], qty: f64) -> (Touch, [bool; 2]) {
    let deepest = |levels: &[(f64, f64)]| levels.last().map(|l| l.0);
    let bid = depth_price(bids, qty);
    let ask = depth_price(asks, qty);
    let t = Touch {
        bid: bid.or(deepest(bids)).map_or(rh.bid, |p| p.min(rh.bid)),
        ask: ask.or(deepest(asks)).map_or(rh.ask, |p| p.max(rh.ask)),
        ..rh
    };
    (t, [bid.is_none(), ask.is_none()])
}

/// The position the ladder acts on: a holding under Arcus's minimum order is
/// dust that no exit can carry, so it counts as flat.
pub(crate) fn working_position(position: f64, mid: f64, spec: &Spec) -> f64 {
    if position.abs() * mid < spec.min_order_usd { 0.0 } else { position }
}

/// One tier's share of a side's position: the dollars `from_usd..to_usd` of
/// it, how much of that is held, and whether the side's next entry is this
/// tier's.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TierFill {
    pub pct: f64,
    pub from_usd: f64,
    pub to_usd: f64,
    pub held_usd: f64,
    pub next: bool,
}

/// A side's tiers, shallowest first, with what `held_usd` of that side fills.
/// Each side splits `max_position_usd` evenly over its own tiers, so tier i
/// covers caps i..i + 1 and is open while the side holds less than (i + 1) caps. A tier with less room than one entry counts full.
fn side_fills<'a>(side: Side, held_usd: f64, params: &'a Params, spec: &Spec) -> Vec<(&'a Tier, TierFill)> {
    let mut tiers: Vec<&Tier> = params
        .tiers
        .iter()
        .filter(|t| if side == Side::Bid { t.buy } else { t.sell })
        .collect();
    tiers.sort_by(|a, b| a.pct.total_cmp(&b.pct));
    let side_cap = params.max_position_usd / tiers.len().max(1) as f64;
    let mut found = false;
    tiers
        .into_iter()
        .enumerate()
        .map(|(i, tier)| {
            let from = (i as f64 * side_cap).min(params.max_position_usd);
            let to = ((i + 1) as f64 * side_cap).min(params.max_position_usd);
            let next = !found && to - held_usd >= spec.min_entry_usd;
            found |= next;
            (tier, TierFill { pct: tier.pct, from_usd: from, to_usd: to, held_usd: (held_usd - from).clamp(0.0, to - from), next })
        })
        .collect()
}

/// The dollars of `position` that sit on `side`: what that side's entries
/// have added up to.
fn held_on(side: Side, position: f64, mid: f64) -> f64 {
    if (side == Side::Bid) == (position > 0.0) { position.abs() * mid } else { 0.0 }
}

/// Where `position` sits in each side's tiers, [bid, ask], as the ladder
/// reads them. The closing side enters nothing while a position is held.
pub fn tier_fills(position: f64, mid: f64, params: &Params, spec: &Spec) -> [Vec<TierFill>; 2] {
    let pos = working_position(position, mid, spec);
    [Side::Bid, Side::Ask].map(|side| {
        let closing = (side == Side::Ask && pos > 0.0) || (side == Side::Bid && pos < 0.0);
        side_fills(side, held_on(side, pos, mid), params, spec)
            .into_iter()
            .map(|(_, f)| TierFill { next: f.next && !closing, ..f })
            .collect()
    })
}

/// The entry rung this side would rest: the side's next tier, at its band
/// level; `size_usd` is the order clip.
fn entry(levels: Levels, side: Side, held_usd: f64, params: &Params, spec: &Spec)
    -> Option<(f64, f64, f64)> {
    let (tier, fill) = side_fills(side, held_usd, params, spec).into_iter().find(|(_, f)| f.next)?;
    let level = levels(side, Role::Entry { pct: tier.pct })?;
    Some((tier.pct, level, tier.size_usd.min(fill.to_usd - held_usd)))
}

/// One clip of the close of `position` at `price`: the largest tier clip, in
/// whole rh lots so its hedge is exact. A position is never closed in one
/// order; there is no liquidity for it. The last clip also carries a remainder
/// too small for Arcus to take on its own.
pub fn exit_qty(position: f64, price: f64, params: &Params, spec: &Spec) -> f64 {
    let held = floor_to(position.abs(), spec.step);
    let clip_usd = params.tiers.iter().map(|t| t.size_usd).fold(0.0, f64::max);
    let clip = floor_to(clip_usd / price, spec.lot);
    if clip <= 0.0 || (held - clip) * price < spec.min_order_usd { held } else { clip }
}

/// Resting Arcus quotes: one entry rung per side while it has room, and while
/// a position is held, the closing side carries only the exit, one clip of it.
/// None at all under `taker_only`, and none on a side whose maker switch is off.
pub fn quotes(levels: Levels, arcus: Touch, rh: Touch, position: f64, params: &Params, spec: &Spec)
    -> Vec<Quote> {
    if params.taker_only {
        return Vec::new();
    }
    let mid = rh.mid();
    let pos = working_position(position, mid, spec);
    let mut out = Vec::new();
    for side in [Side::Bid, Side::Ask] {
        if !(if side == Side::Bid { params.maker_buy } else { params.maker_sell }) {
            continue;
        }
        let closing = (side == Side::Ask && pos > 0.0) || (side == Side::Bid && pos < 0.0);
        let (role, raw, qty) = if closing {
            let Some(level) = levels(side, Role::Exit) else { continue };
            let touch = if side == Side::Ask { rh.ask } else { rh.bid };
            (Role::Exit, at(touch, level), floor_to(pos.abs(), spec.step))
        } else {
            let held = held_on(side, pos, mid);
            let Some((pct, level, usd)) = entry(levels, side, held, params, spec) else { continue };
            let touch = if side == Side::Bid { rh.bid } else { rh.ask };
            let raw = at(touch, level);
            (Role::Entry { pct }, raw, floor_to(usd / raw, spec.lot))
        };
        // ALO rejects a crossing order, so post one tick inside the touch instead.
        let price = match side {
            Side::Bid => floor_to(raw, spec.tick).min(arcus.ask - spec.tick),
            Side::Ask => ceil_to(raw, spec.tick).max(arcus.bid + spec.tick),
        };
        let price = within_bounds(side, round_to(price, spec.tick), spec);
        let qty = if role == Role::Exit { exit_qty(pos, price, params, spec) } else { qty };
        let min_usd = if role == Role::Exit { spec.min_order_usd } else { spec.min_entry_usd };
        if qty > 0.0 && price > 0.0 && qty * price >= min_usd - 1e-9 {
            out.push(Quote { side, role, price, qty });
        }
    }
    out
}

/// The IOC limit of each taker action that is on, closes first, whether or
/// not the Arcus touch reaches it yet: what `taker` fires at and what the page
/// shows. A close is on with `take_close`, an entry with `take_open`, each past
/// its level by the taker fee plus its extra. Taker only and Auto Maker both
/// keep these IOCs eligible at `take_bps`, with the fee inside it. Sizes are
/// the wanted ones, before the touch caps them.
pub fn take_gates(levels: Levels, rh: Touch, position: f64, params: &Params, spec: &Spec, fee_bps: f64)
    -> Vec<Take> {
    let mid = rh.mid();
    let pos = working_position(position, mid, spec);
    let take_both = params.taker_only || params.auto_maker;
    let past = |extra_bps: f64| if take_both { params.take_bps } else { fee_bps + extra_bps };
    let limit = |side: Side, gate_bps: f64| within_bounds(side, match side {
        Side::Ask => round_to(ceil_to(at(rh.ask, gate_bps), spec.tick), spec.tick),
        Side::Bid => round_to(floor_to(at(rh.bid, gate_bps), spec.tick), spec.tick),
    }, spec);
    let mut out = Vec::new();
    if (params.take_close || take_both) && pos != 0.0 {
        let side = if pos > 0.0 { Side::Ask } else { Side::Bid };
        if let Some(level) = levels(side, Role::Exit) {
            let gate = level + side.price_offset_bps(past(params.take_close_extra_bps));
            let price = limit(side, gate);
            out.push(Take { side, role: Role::Exit, price, qty: exit_qty(pos, price, params, spec) });
        }
    }
    if params.take_open || take_both {
        for side in [Side::Bid, Side::Ask] {
            if (side == Side::Ask && pos > 0.0) || (side == Side::Bid && pos < 0.0) {
                continue;
            }
            let held = held_on(side, pos, mid);
            let Some((pct, level, usd)) = entry(levels, side, held, params, spec) else { continue };
            let extra = past(params.take_open_extra_bps);
            let gate = if side == Side::Ask { level + extra } else { level - extra };
            let touch = if side == Side::Bid { rh.bid } else { rh.ask };
            let qty = floor_to(usd / at(touch, gate), spec.lot);
            out.push(Take { side, role: Role::Entry { pct }, price: limit(side, gate), qty });
        }
    }
    out
}

/// Size an opening IOC at the higher of the risk mark and the limit. The
/// lane reserves an unresolved IOC by admitting only one at a time.
pub fn cap_take_entry(gate: &mut Take, pos: f64, mark: f64, params: &Params, spec: &Spec) -> bool {
    if gate.role == Role::Exit {
        return true;
    }
    let price = mark.max(gate.price);
    let room = (params.max_position_usd / price - pos.abs()).max(0.0);
    gate.qty = gate.qty.min(floor_to(room, spec.lot));
    gate.qty > 0.0 && gate.qty * gate.price >= spec.min_order_usd - 1e-9
}

/// The first of `take_gates` the Arcus touch already reaches, sized to what
/// that touch shows, or None.
pub fn taker(levels: Levels, arcus: Touch, rh: Touch, position: f64, params: &Params, spec: &Spec,
    fee_bps: f64) -> Option<Take> {
    taker_among(take_gates(levels, rh, position, params, spec, fee_bps), arcus, spec)
}

/// The first of `gates` the Arcus touch reaches, sized to what it shows.
pub fn taker_among(gates: Vec<Take>, arcus: Touch, spec: &Spec) -> Option<Take> {
    gates.into_iter().find_map(|g| executable_take(g, arcus, spec))
}

pub fn executable_take(gate: Take, arcus: Touch, spec: &Spec) -> Option<Take> {
    let (hit, size) = match gate.side {
        Side::Ask => (arcus.bid >= gate.price - 1e-9, arcus.bid_size),
        Side::Bid => (arcus.ask <= gate.price + 1e-9, arcus.ask_size),
    };
    let qty = floor_to(gate.qty.min(size), spec.step);
    (hit && qty * gate.price >= spec.min_order_usd - 1e-9).then_some(Take { qty, ..gate })
}

/// True when a resting order should be cancelled and replaced by `want`.
pub fn needs_replace(resting_price: f64, want: &Quote, requote_bps: f64) -> bool {
    let moved_bps = (resting_price - want.price).abs() / want.price * 1e4;
    moved_bps >= requote_bps - 1e-9
}

/// How far a resting size may sit from the wanted one and still be kept.
const RESIZE_TOL: f64 = 0.02;

/// True when a resting order's size can stay as `want`'s. A clip recomputed a
/// cent away comes out a lot different ($12 / 159.99 = 0.0750, / 160.01 =
/// 0.0749), and cancelling and re-placing for that was 2,777 of 3,103 resting
/// orders on 11-14/15: an order and a cancel unit each, and a moment with
/// nothing resting. A size within `RESIZE_TOL` of the want stays; a close
/// also may not hold more than `position`, nor leave a remainder under
/// Arcus's minimum that no later close could carry.
pub fn size_holds(resting_qty: f64, want: &Quote, position: f64, spec: &Spec) -> bool {
    let off = (resting_qty - want.qty).abs();
    if off <= spec.step / 2.0 {
        return true;
    }
    if off > RESIZE_TOL * want.qty {
        return false;
    }
    match want.role {
        Role::Entry { .. } => true,
        Role::Exit => {
            let left = position.abs() - resting_qty;
            left > -spec.step / 2.0 && (left < spec.step / 2.0 || left * want.price >= spec.min_order_usd)
        }
    }
}

/// The rh IOC that brings delta = arcus + rh + in-flight back to zero, or
/// None when the delta rounds to less than one rh lot. It never takes the rh
/// position past `cap_qty` in either direction, so a phantom Arcus reading
/// cannot open an unbounded naked rh leg.
pub fn hedge(arcus_pos: f64, rh_pos: f64, in_flight: f64, rh: Touch, params: &Params, spec: &Spec,
    cap_qty: f64) -> Option<Hedge> {
    let delta = arcus_pos + rh_pos + in_flight;
    let is_ask = delta > 0.0;
    let room = if is_ask { rh_pos + in_flight + cap_qty } else { cap_qty - rh_pos - in_flight };
    let qty = round_to(delta.abs(), spec.lot).min(floor_to(room.max(0.0), spec.lot));
    if qty < spec.lot / 2.0 {
        return None;
    }
    let price = if is_ask {
        floor_to(at(rh.bid, -params.hedge_slippage_bps), spec.rh_tick)
    } else {
        ceil_to(at(rh.ask, params.hedge_slippage_bps), spec.rh_tick)
    };
    Some(Hedge { is_ask, qty: round_to(qty, spec.lot), price: round_to(price, spec.rh_tick) })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPEC: Spec = Spec {
        tick: 0.01,
        step: 0.000_000_1,
        lot: 0.0001,
        rh_tick: 0.01,
        min_entry_usd: 10.0,
        min_order_usd: 5.0,
        lower_bound: None,
        upper_bound: None,
    };

    // A band whose percentile P sits at (P - 50) / 10 bps: L10 = -4, L50 = 0, L90 = +4.
    fn band(side: Side, role: Role) -> Option<f64> {
        Some(match role {
            Role::Entry { pct } => side.price_offset_bps((pct - 50.0) / 10.0),
            Role::Exit => 0.0,
        })
    }

    fn cold(_: Side, _: Role) -> Option<f64> {
        None
    }

    fn touch(bid: f64, ask: f64) -> Touch {
        Touch { bid, ask, bid_size: 100.0, ask_size: 100.0 }
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn flat_quotes_both_entry_tails_off_the_hedge_touch() {
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0, &Params::default(), &SPEC);
        let bid = q.iter().find(|q| q.side == Side::Bid).unwrap();
        let ask = q.iter().find(|q| q.side == Side::Ask).unwrap();
        // bid = 160.00 * (1 - 4bps) = 159.936 -> floored to 159.93
        assert!(close(bid.price, 159.93), "{bid:?}");
        // ask = 160.10 * (1 + 4bps) = 160.16404 -> ceiled to 160.17
        assert!(close(ask.price, 160.17), "{ask:?}");
        assert_eq!(bid.role, Role::Entry { pct: 90.0 });
        // $12 of NVDA in whole rh lots: 12 / 159.93 = 0.07503 -> 0.0750
        assert!(close(bid.qty, 0.0750), "{bid:?}");
        assert_eq!(q.len(), 2);
    }

    #[test]
    fn a_long_rests_its_exit_on_the_ask_and_keeps_adding_on_the_bid() {
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0750, &Params::default(), &SPEC);
        let ask = q.iter().find(|q| q.side == Side::Ask).unwrap();
        assert_eq!(ask.role, Role::Exit);
        // exit at L50 = 0 bps off the rh ask, for the whole position: it is one clip
        assert!(close(ask.price, 160.10) && close(ask.qty, 0.0750), "{ask:?}");
        assert!(q.iter().any(|q| q.side == Side::Bid && q.role == Role::Entry { pct: 90.0 }));
        assert_eq!(q.len(), 2);
    }

    // 11-14 21:17: the whole 0.8318 short ($132) was closed in one order, rh
    // hedge and all. A close goes out one clip at a time.
    #[test]
    fn a_held_position_rests_its_exit_one_clip_at_a_time() {
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.8318, &Params::default(), &SPEC);
        let ask = q.iter().find(|q| q.side == Side::Ask).unwrap();
        assert_eq!(ask.role, Role::Exit);
        // $12 at 160.10 in whole rh lots: 12 / 160.10 = 0.07495 -> 0.0749
        assert!(close(ask.price, 160.10) && close(ask.qty, 0.0749), "{ask:?}");
    }

    #[test]
    fn the_last_clip_carries_a_remainder_too_small_to_exit_alone() {
        let ask = |pos: f64| {
            let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), pos, &Params::default(), &SPEC);
            q.into_iter().find(|q| q.side == Side::Ask).unwrap()
        };
        // 0.1 less one clip leaves 0.0251 = $4.02, under Arcus's $5 minimum: all of it.
        assert!(close(ask(0.1).qty, 0.1), "{:?}", ask(0.1));
        // 0.11 leaves $5.62, enough to go on its own: one clip.
        assert!(close(ask(0.11).qty, 0.0749), "{:?}", ask(0.11));
    }

    #[test]
    fn a_taker_close_takes_one_clip_at_a_time() {
        let p = Params::default();
        let rh = touch(160.00, 160.10);
        let gate = take_gates(&band, rh, -0.8318, &p, &SPEC, 2.25);
        // 12 / 159.96 = 0.07502 -> 0.0750, on the page as on the wire
        assert!(close(gate[0].qty, 0.0750), "{gate:?}");
        let t = taker(&band, touch(159.80, 159.96), rh, -0.8318, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Bid, Role::Exit));
        assert!(close(t.price, 159.96) && close(t.qty, 0.0750), "{t:?}");
    }

    #[test]
    fn stops_adding_once_the_side_reaches_its_cap() {
        let params = Params { max_position_usd: 20.0, ..Params::default() };
        // $12 held, $8 of room left: under the $10 minimum entry.
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0750, &params, &SPEC);
        assert!(q.iter().all(|q| q.side == Side::Ask), "{q:?}");
    }

    #[test]
    fn tiers_fill_shallowest_first_as_sequential_gates() {
        let params = Params {
            tiers: vec![
                Tier { pct: 95.0, size_usd: 12.0, buy: true, sell: true },
                Tier { pct: 90.0, size_usd: 12.0, buy: true, sell: true },
            ],
            ..Params::default()
        };
        let flat = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0, &params, &SPEC);
        assert!(flat.iter().any(|q| q.side == Side::Bid && q.role == Role::Entry { pct: 90.0 }));
        let long = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0750, &params, &SPEC);
        let bid = long.iter().find(|q| q.side == Side::Bid).unwrap();
        assert_eq!(bid.role, Role::Entry { pct: 95.0 });
        // L5 = -4.5 bps: 160.00 * (1 - 4.5bps) = 159.928 -> 159.92
        assert!(close(bid.price, 159.92), "{bid:?}");
    }

    fn three_tiers() -> Params {
        let tier = |pct| Tier { pct, size_usd: 12.0, buy: true, sell: true };
        Params { tiers: vec![tier(70.0), tier(80.0), tier(95.0)], max_position_usd: 200.0, ..Params::default() }
    }

    fn fills_of(f: &[TierFill]) -> Vec<(f64, f64, bool)> {
        f.iter().map(|f| (f.pct, (f.held_usd * 100.0).round() / 100.0, f.next)).collect()
    }

    // NVDA on 11-16: short 0.9342 at rh mid 162.245, $151.57 on a $200 cap over P70/80/95.
    #[test]
    fn a_short_fills_the_sell_tiers_in_order_and_enters_next_from_the_one_with_room() {
        let params = three_tiers();
        let [bid, ask] = tier_fills(-0.9342, 162.245, &params, &SPEC);
        assert_eq!(fills_of(&ask), [(70.0, 66.67, false), (80.0, 66.67, false), (95.0, 18.24, true)]);
        assert!(close(ask[2].from_usd, 400.0 / 3.0) && close(ask[2].to_usd, 200.0), "{ask:?}");
        // The buy side closes the short: it enters nothing.
        assert_eq!(fills_of(&bid), [(70.0, 0.0, false), (80.0, 0.0, false), (95.0, 0.0, false)]);
        // The quote the ladder rests is that tier's.
        let q = quotes(&band, touch(161.0, 163.5), touch(162.20, 162.29), -0.9342, &params, &SPEC);
        assert_eq!(q.iter().find(|q| q.side == Side::Ask).unwrap().role, Role::Entry { pct: 95.0 }, "{q:?}");
    }

    #[test]
    fn flat_or_dust_enters_both_sides_from_their_shallowest_tier() {
        let params = three_tiers();
        for pos in [0.0, 0.02] {
            // 0.02 at 160 is $3.20, under Arcus's $5 minimum order: it counts as flat.
            for side in tier_fills(pos, 160.0, &params, &SPEC) {
                assert_eq!(fills_of(&side), [(70.0, 0.0, true), (80.0, 0.0, false), (95.0, 0.0, false)], "{pos}");
            }
        }
    }

    #[test]
    fn a_tier_with_less_room_than_one_entry_counts_full() {
        // Long $60: P70 has $6.67 left, under the $10 minimum entry, so P80 enters next.
        let [bid, _] = tier_fills(0.375, 160.0, &three_tiers(), &SPEC);
        assert_eq!(fills_of(&bid), [(70.0, 60.0, false), (80.0, 0.0, true), (95.0, 0.0, false)]);
    }

    #[test]
    fn past_the_cap_every_tier_is_full_and_none_enters() {
        // Long $250 on a $200 cap, as a carried position can be.
        let [bid, _] = tier_fills(1.5625, 160.0, &three_tiers(), &SPEC);
        assert_eq!(fills_of(&bid), [(70.0, 66.67, false), (80.0, 66.67, false), (95.0, 66.67, false)]);
    }

    #[test]
    fn each_side_splits_the_cap_over_its_own_tiers() {
        let params = Params {
            tiers: vec![
                Tier { pct: 70.0, size_usd: 12.0, buy: true, sell: false },
                Tier { pct: 95.0, size_usd: 12.0, buy: true, sell: true },
            ],
            max_position_usd: 200.0,
            ..Params::default()
        };
        let [bid, ask] = tier_fills(0.0, 160.0, &params, &SPEC);
        let ranges = |f: &[TierFill]| f.iter().map(|f| (f.pct, f.from_usd, f.to_usd)).collect::<Vec<_>>();
        assert_eq!(ranges(&bid), [(70.0, 0.0, 100.0), (95.0, 100.0, 200.0)]);
        assert_eq!(ranges(&ask), [(95.0, 0.0, 200.0)]);
    }

    #[test]
    fn a_tier_switched_off_for_a_direction_does_not_quote_it() {
        let params = Params {
            tiers: vec![Tier { pct: 90.0, size_usd: 12.0, buy: true, sell: false }],
            ..Params::default()
        };
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0, &params, &SPEC);
        assert!(q.iter().all(|q| q.side == Side::Bid), "{q:?}");
    }

    #[test]
    fn never_prices_through_the_arcus_touch() {
        // Arcus is offered at 159.90, under our 159.93 bid: post one tick inside.
        let q = quotes(&band, touch(159.80, 159.90), touch(160.00, 160.10), 0.0, &Params::default(), &SPEC);
        let bid = q.iter().find(|q| q.side == Side::Bid).unwrap();
        assert!(close(bid.price, 159.89), "{bid:?}");
    }

    // 11-14 20:55 off-hours: NVDA ran down into Arcus's 157.11 floor. Sellers
    // queued at 157.12 while the 157.09 bid could not be sold to, and rh fell
    // on to 156.15.
    const FLOORED: Spec = Spec { lower_bound: Some(157.11), upper_bound: Some(165.15), ..SPEC };
    const CAPPED: Spec = Spec { lower_bound: Some(150.00), upper_bound: Some(165.15), ..SPEC };

    #[test]
    fn an_ask_never_goes_at_or_under_the_off_hours_floor() {
        // One tick over the bid would be 157.10, which Arcus rejects: join 157.12.
        let q = quotes(&band, touch(157.09, 157.12), touch(156.15, 156.22), 0.0, &Params::default(), &FLOORED);
        let ask = q.iter().find(|q| q.side == Side::Ask).unwrap();
        assert!(close(ask.price, 157.12), "{ask:?}");
        // A bid under the floor is legal and stays where the band puts it.
        let bid = q.iter().find(|q| q.side == Side::Bid).unwrap();
        assert!(close(bid.price, 156.08), "{bid:?}");
    }

    #[test]
    fn a_bid_never_goes_at_or_over_the_off_hours_ceiling() {
        let q = quotes(&band, touch(165.14, 165.17), touch(166.00, 166.10), 0.0, &Params::default(), &CAPPED);
        let bid = q.iter().find(|q| q.side == Side::Bid).unwrap();
        assert!(close(bid.price, 165.14), "{bid:?}");
    }

    #[test]
    fn a_sell_take_waits_while_the_bid_sits_under_the_floor() {
        let on = Params { take_open: true, ..Params::default() };
        let rh = touch(156.15, 156.22);
        // Far past the sell gate, but a sell at 157.09 would be rejected.
        assert_eq!(taker(&band, touch(157.09, 157.12), rh, 0.0, &on, &FLOORED, 2.25), None);
        // Once the bid is over the floor the IOC goes, its limit no lower than 157.12.
        let t = taker(&band, touch(157.13, 157.15), rh, 0.0, &on, &FLOORED, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Ask, Role::Entry { pct: 90.0 }));
        assert!(close(t.price, 157.12), "{t:?}");
    }

    #[test]
    fn a_buy_take_waits_while_the_ask_sits_over_the_ceiling() {
        let on = Params { take_open: true, ..Params::default() };
        let rh = touch(166.00, 166.10);
        assert_eq!(taker(&band, touch(165.14, 165.17), rh, 0.0, &on, &CAPPED, 2.25), None);
        let t = taker(&band, touch(165.10, 165.13), rh, 0.0, &on, &CAPPED, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Bid, Role::Entry { pct: 90.0 }));
        assert!(close(t.price, 165.14), "{t:?}");
    }

    #[test]
    fn a_cold_band_quotes_nothing() {
        assert!(quotes(&cold, touch(159.0, 161.0), touch(160.0, 160.1), 0.0, &Params::default(), &SPEC).is_empty());
    }

    #[test]
    fn dust_is_treated_as_flat() {
        // 0.01 NVDA is $1.60, under Arcus's $5 minimum: no exit, both entries.
        let q = quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.01, &Params::default(), &SPEC);
        assert!(q.iter().all(|q| matches!(q.role, Role::Entry { .. })) && q.len() == 2, "{q:?}");
    }

    #[test]
    fn takes_the_close_only_when_the_touch_clears_exit_plus_fee() {
        // Long 0.075. Exit L50 = 0 bps, fee 2.25: gate = 160.10 * (1 + 2.25bps) = 160.136.
        let p = Params::default();
        let rh = touch(160.00, 160.10);
        assert_eq!(taker(&band, touch(160.13, 160.30), rh, 0.075, &p, &SPEC, 2.25), None);
        let t = taker(&band, touch(160.14, 160.30), rh, 0.075, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Ask, Role::Exit));
        assert!(close(t.price, 160.14) && close(t.qty, 0.075), "{t:?}");
    }

    #[test]
    fn takes_a_short_close_against_the_rh_bid() {
        // Short 0.075. Close buys at L50 = 0 bps off the rh bid, minus the fee:
        // gate = 160.00 * (1 - 2.25bps) = 159.964.
        let p = Params::default();
        let rh = touch(160.00, 160.10);
        assert_eq!(taker(&band, touch(159.80, 159.97), rh, -0.075, &p, &SPEC, 2.25), None);
        let t = taker(&band, touch(159.80, 159.96), rh, -0.075, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Bid, Role::Exit));
        assert!(close(t.price, 159.96) && close(t.qty, 0.075), "{t:?}");
    }

    #[test]
    fn a_taker_close_is_capped_by_the_touch_size() {
        let p = Params::default();
        let arcus = Touch { bid: 160.20, ask: 160.30, bid_size: 0.04, ask_size: 1.0 };
        let t = taker(&band, arcus, touch(160.00, 160.10), 0.075, &p, &SPEC, 2.25).unwrap();
        assert!(close(t.qty, 0.04), "{t:?}");
        // Under Arcus's $5 minimum the remainder waits rather than firing dust.
        let thin = Touch { bid_size: 0.03, ..arcus };
        assert_eq!(taker(&band, thin, touch(160.00, 160.10), 0.075, &p, &SPEC, 2.25), None);
    }

    #[test]
    fn taker_open_is_off_unless_switched_on() {
        // Arcus offered at 159.80 is far under the P90 bid gate.
        let arcus = touch(159.70, 159.80);
        let rh = touch(160.00, 160.10);
        assert_eq!(taker(&band, arcus, rh, 0.0, &Params::default(), &SPEC, 2.25), None);
        let on = Params { take_open: true, ..Params::default() };
        // gate = 160.00 * (1 + (-4 - 2.25 - 1) bps) = 159.884
        let t = taker(&band, arcus, rh, 0.0, &on, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Bid, Role::Entry { pct: 90.0 }));
        assert!(close(t.price, 159.88) && close(t.qty, 0.0750), "{t:?}");
        assert_eq!(taker(&band, touch(159.70, 159.89), rh, 0.0, &on, &SPEC, 2.25), None);
    }

    #[test]
    fn a_side_with_maker_off_rests_nothing_entry_or_close() {
        let (arcus, rh) = (touch(159.0, 161.0), touch(160.00, 160.10));
        let kinds = |q: Vec<Quote>| q.iter().map(|q| (q.side, q.role)).collect::<Vec<_>>();
        // Flat, maker buys off: only the sell entry rests.
        let p = Params { maker_buy: false, ..Params::default() };
        assert_eq!(kinds(quotes(&band, arcus, rh, 0.0, &p, &SPEC)), [(Side::Ask, Role::Entry { pct: 90.0 })]);
        // Long 0.075, maker sells off: the close is a sell, so only the buy entry rests.
        let p = Params { maker_sell: false, ..Params::default() };
        assert_eq!(kinds(quotes(&band, arcus, rh, 0.075, &p, &SPEC)), [(Side::Bid, Role::Entry { pct: 90.0 })]);
        let p = Params { maker_buy: false, maker_sell: false, ..Params::default() };
        assert!(quotes(&band, arcus, rh, 0.075, &p, &SPEC).is_empty());
    }

    #[test]
    fn maker_off_leaves_that_sides_taker_gates_as_they_were() {
        let rh = touch(160.00, 160.10);
        let on = Params { take_open: true, ..Params::default() };
        let off = Params { maker_buy: false, maker_sell: false, ..on.clone() };
        for pos in [0.0, 0.075, -0.075] {
            assert_eq!(take_gates(&band, rh, pos, &off, &SPEC, 2.25), take_gates(&band, rh, pos, &on, &SPEC, 2.25));
        }
    }

    #[test]
    fn saved_params_from_before_the_maker_switches_rest_both_sides() {
        let p: Params = serde_json::from_str(r#"{"exit_pct": 70.0}"#).unwrap();
        assert!(p.maker_buy && p.maker_sell && p.exit_pct == 70.0);
    }

    #[test]
    fn taker_only_rests_nothing() {
        let p = Params { taker_only: true, ..Params::default() };
        assert!(quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0, &p, &SPEC).is_empty());
        assert!(quotes(&band, touch(159.0, 161.0), touch(160.00, 160.10), 0.0750, &p, &SPEC).is_empty());
    }

    #[test]
    fn taker_only_enters_past_the_tier_by_take_bps_with_the_fee_inside_it() {
        // Entries go even with take_open off. Buy gate = L10 - 3 bps and no fee
        // on top: 160.00 * (1 - 7bps) = 159.888 -> 159.88.
        let p = Params { taker_only: true, take_open: false, take_bps: 3.0, ..Params::default() };
        let rh = touch(160.00, 160.10);
        let t = taker(&band, touch(159.70, 159.88), rh, 0.0, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Bid, Role::Entry { pct: 90.0 }));
        assert!(close(t.price, 159.88) && close(t.qty, 0.0750), "{t:?}");
        assert_eq!(taker(&band, touch(159.70, 159.89), rh, 0.0, &p, &SPEC, 2.25), None);
        // Sell gate = L90 + 3 bps off the rh ask: 160.10 * (1 + 7bps) = 160.21207 -> 160.22.
        let t = taker(&band, touch(160.22, 160.40), rh, 0.0, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Ask, Role::Entry { pct: 90.0 }));
        assert!(close(t.price, 160.22), "{t:?}");
        assert_eq!(taker(&band, touch(160.21, 160.40), rh, 0.0, &p, &SPEC, 2.25), None);
    }

    #[test]
    fn taker_only_closes_past_the_exit_by_take_bps_with_take_close_off() {
        // Long 0.075. Exit L50 = 0 bps off the rh ask, + 3 bps: 160.10 * 1.0003 = 160.14803 -> 160.15.
        let p = Params { taker_only: true, take_close: false, take_bps: 3.0, ..Params::default() };
        let rh = touch(160.00, 160.10);
        assert_eq!(taker(&band, touch(160.14, 160.30), rh, 0.075, &p, &SPEC, 2.25), None);
        let t = taker(&band, touch(160.15, 160.30), rh, 0.075, &p, &SPEC, 2.25).unwrap();
        assert_eq!((t.side, t.role), (Side::Ask, Role::Exit));
        assert!(close(t.price, 160.15) && close(t.qty, 0.075), "{t:?}");
    }

    #[test]
    fn take_gates_are_the_ioc_limits_whether_or_not_the_touch_reaches_them() {
        let p = Params { taker_only: true, take_bps: 3.0, ..Params::default() };
        let rh = touch(160.00, 160.10);
        let g = take_gates(&band, rh, 0.0, &p, &SPEC, 2.25);
        let kinds: Vec<(Side, Role)> = g.iter().map(|t| (t.side, t.role)).collect();
        assert_eq!(kinds, [(Side::Bid, Role::Entry { pct: 90.0 }), (Side::Ask, Role::Entry { pct: 90.0 })]);
        assert!(close(g[0].price, 159.88) && close(g[1].price, 160.22), "{g:?}");
        // Long: the close comes first, and the ask carries no entry.
        let g = take_gates(&band, rh, 0.075, &p, &SPEC, 2.25);
        assert_eq!((g[0].side, g[0].role), (Side::Ask, Role::Exit));
        assert!(close(g[0].price, 160.15) && g.len() == 2 && g[1].side == Side::Bid, "{g:?}");
        // Resting mode with taker entries off: only a close, so none while flat.
        assert!(take_gates(&band, rh, 0.0, &Params::default(), &SPEC, 2.25).is_empty());
    }

    #[test]
    fn replaces_only_past_the_requote_threshold() {
        let want = Quote { side: Side::Bid, role: Role::Entry { pct: 90.0 }, price: 160.00, qty: 0.075 };
        // 1 tick = 0.625 bps: inside a 1.5 bps threshold.
        assert!(!needs_replace(160.01, &want, 1.5));
        // 3 ticks = 1.875 bps.
        assert!(needs_replace(160.03, &want, 1.5));
    }

    #[test]
    fn an_entry_one_lot_off_its_clip_keeps_its_size() {
        // 12 / 159.99 = 0.0750 but 12 / 160.01 = 0.0749: the same $12 either side of 160.
        let want = Quote { side: Side::Bid, role: Role::Entry { pct: 90.0 }, price: 160.01, qty: 0.0749 };
        assert!(size_holds(0.0750, &want, 0.0, &SPEC));
        assert!(size_holds(0.0749, &want, 0.0, &SPEC));
        // A cap with $11 of room left wants 0.0687: that is a real resize.
        assert!(!size_holds(0.0750, &Quote { qty: 0.0687, ..want }, 0.0, &SPEC));
    }

    #[test]
    fn a_close_keeps_a_near_size_only_while_it_leaves_no_dust() {
        let want = Quote { side: Side::Ask, role: Role::Exit, price: 160.01, qty: 0.0749 };
        // Two clips held: the clip resting one lot over still leaves $12 to close.
        assert!(size_holds(0.0750, &want, 0.1499, &SPEC));
        // 0.0751 held is one last clip; 0.0749 of it would strand 0.0002, under Arcus's $5.
        assert!(!size_holds(0.0749, &Quote { qty: 0.0751, ..want }, 0.0751, &SPEC));
        // Never more than is held.
        assert!(!size_holds(0.0750, &want, -0.0749, &SPEC));
    }

    #[test]
    fn hedges_the_delta_against_the_rh_touch_with_slippage() {
        let p = Params::default();
        let rh = touch(160.00, 160.10);
        // Bought 0.075 on Arcus: sell rh, no worse than 160.00 * (1 - 15bps) = 159.76.
        let h = hedge(0.075, 0.0, 0.0, rh, &p, &SPEC, 1.0).unwrap();
        assert!(h.is_ask && close(h.qty, 0.075) && close(h.price, 159.76), "{h:?}");
        // Sold on Arcus: buy rh, no worse than 160.10 * (1 + 15bps) = 160.34015 -> 160.35.
        let h = hedge(-0.075, 0.0, 0.0, rh, &p, &SPEC, 1.0).unwrap();
        assert!(!h.is_ask && close(h.qty, 0.075) && close(h.price, 160.35), "{h:?}");
    }

    #[test]
    fn counts_an_in_flight_hedge_and_ignores_sub_lot_residue() {
        let p = Params::default();
        let rh = touch(160.00, 160.10);
        assert_eq!(hedge(0.075, 0.0, -0.075, rh, &p, &SPEC, 1.0), None);
        assert_eq!(hedge(0.075, -0.07496, 0.0, rh, &p, &SPEC, 1.0), None);
        let h = hedge(0.075, -0.05, 0.0, rh, &p, &SPEC, 1.0).unwrap();
        assert!(close(h.qty, 0.025), "{h:?}");
    }

    #[test]
    fn never_hedges_rh_past_its_cap() {
        let p = Params::default();
        // A phantom +1.0 Arcus reading must not open more than the cap on rh.
        let h = hedge(1.0, -0.20, 0.0, touch(160.00, 160.10), &p, &SPEC, 0.25).unwrap();
        assert!(h.is_ask && close(h.qty, 0.05), "{h:?}");
        assert_eq!(hedge(1.0, -0.25, 0.0, touch(160.00, 160.10), &p, &SPEC, 0.25), None);
    }

    #[test]
    fn a_clip_is_priced_where_its_hedge_fills_not_at_a_sliver_on_the_touch() {
        // $10 sits at rh's bid; a $2,000 clip (12.5 NVDA) sells down to 159.98.
        let rh = touch(160.00, 160.10);
        let bids = [(160.00, 0.0625), (159.99, 5.0), (159.98, 30.0)];
        let asks = [(160.10, 20.0), (160.11, 5.0)];
        let (t, thin) = depth_anchor(rh, &bids, &asks, 12.5);
        assert_eq!((t.bid, t.ask), (159.98, 160.10));
        assert_eq!(thin, [false, false]);
    }

    #[test]
    fn a_side_whose_levels_cannot_fill_the_clip_is_thin_at_its_deepest_level() {
        let rh = touch(160.00, 160.10);
        let (t, thin) = depth_anchor(rh, &[(160.00, 1.0), (159.99, 1.0)], &[], 5.0);
        assert_eq!((t.bid, t.ask), (159.99, 160.10));
        assert_eq!(thin, [true, true]);
    }

    #[test]
    fn the_depth_anchor_never_prices_inside_the_touch() {
        let rh = touch(160.00, 160.10);
        let (t, _) = depth_anchor(rh, &[(160.05, 50.0)], &[(160.05, 50.0)], 1.0);
        assert_eq!((t.bid, t.ask), (160.00, 160.10));
    }

    /// The opening-pause speed probe: a minimum order 2% off Arcus's touch,
    /// on the grid, which no move inside its ~100 ms life can reach.
    #[test]
    fn a_probe_is_the_minimum_order_two_percent_off_the_touch() {
        let arcus = touch(159.90, 160.00);
        let close = |a: f64, b: f64| (a - b).abs() < 1e-9;
        let (bid, bid_qty) = probe(Side::Bid, arcus, &SPEC);
        assert!(close(bid, 156.70) && close(bid_qty, 0.0320), "{bid} {bid_qty}");
        assert!(bid * bid_qty >= SPEC.min_order_usd);
        let (ask, ask_qty) = probe(Side::Ask, arcus, &SPEC);
        assert!(close(ask, 163.20) && close(ask_qty, 0.0307), "{ask} {ask_qty}");
        assert!(ask * ask_qty >= SPEC.min_order_usd);
    }

    #[test]
    fn retreat_price_pads_away_from_market_and_respects_bounds() {
        let arcus = touch(148.35, 148.45);
        assert!(close(retreat_price(Side::Bid, 148.33, 0.0, arcus, &SPEC), 148.33));
        assert!(close(retreat_price(Side::Ask, 148.46, 0.0, arcus, &SPEC), 148.46));
        // 148.33 * (1 - 10 bps) = 148.18167 -> floor 148.18
        assert!(close(retreat_price(Side::Bid, 148.33, 10.0, arcus, &SPEC), 148.18));
        // 160.14 * (1 + 10 bps) = 160.30014 -> ceil 160.31
        assert!(close(retreat_price(Side::Ask, 160.14, 10.0, touch(159.90, 160.10), &SPEC), 160.31));
        let bounded = Spec { lower_bound: Some(150.00), upper_bound: Some(148.15), ..SPEC };
        assert!(close(retreat_price(Side::Bid, 148.33, 10.0, arcus, &bounded), 148.14));
        assert!(close(retreat_price(Side::Ask, 149.80, 10.0, arcus, &bounded), 150.01));
    }
}
