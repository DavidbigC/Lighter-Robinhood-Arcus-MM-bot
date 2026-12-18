//! The reference gap: each venue's book against its own reference price,
//! weighted by how hard that venue turns the gap into funding, as the implied
//! Arcus rate minus the implied rh rate in bp per hour. Positive pays a short
//! Arcus / long rh pair. No I/O and no clock.

use super::ladder::Side;
use super::store::Row;
use std::collections::VecDeque;

/// Trailing window of the means, in seconds.
pub const WINDOW_S: u64 = 1_800;
/// Seconds of samples the window needs before the gap counts (10 minutes).
pub const WARM_SAMPLES: usize = 600;

/// Arcus touch outside its oracle in bp: how far the bid sits over it, or
/// the ask under it; 0 while the touch straddles it.
pub fn arcus_premium_bps(bid: f64, ask: f64, oracle: f64) -> Option<f64> {
    (oracle > 0.0 && oracle.is_finite()).then(|| ((bid - oracle).max(0.0) - (oracle - ask).max(0.0)) / oracle * 1e4)
}

/// rh mark over its index in bp.
pub fn rh_premium_bps(mark: f64, index: f64) -> Option<f64> {
    (index > 0.0 && index.is_finite() && mark.is_finite()).then(|| (mark / index - 1.0) * 1e4)
}

/// rh's interest rate, bp per hour: what it charges with no premium.
const RH_INTEREST: f64 = 0.04;
/// rh's rate per bp of mark over index, outside the dead zone.
const RH_PER_BP: f64 = 0.0675;
/// How far rh's interest term may offset the premium term, bp per hour.
const RH_CLAMP: f64 = 0.387;

/// Implied Arcus rate, bp per hour, from its touch outside its oracle in bp.
/// Off-hours Arcus charges a flat rate.
pub fn arcus_rate(arcus_bps: f64, rth: bool) -> f64 {
    if rth { 0.2438 + 0.1071 * arcus_bps } else { 0.052 }
}

/// Implied rh rate, bp per hour, from its mark over its index in bp, the same
/// in both sessions. A flat 0.04 while the mark sits within about -5.1..+6.3
/// bp of the index (60-69% of logged hours), the premium outside it. Fit on
/// 1,771 settled market-hours to 11-26 05:00 UTC, mean miss 0.015 bp/h.
pub fn rh_rate(rh_bps: f64) -> f64 {
    let premium = RH_PER_BP * rh_bps;
    premium + (RH_INTEREST - premium).clamp(-RH_CLAMP, RH_CLAMP)
}

/// Implied Arcus rate minus implied rh rate, bp per hour, from the two
/// premiums in bp.
pub fn implied_gap(arcus_bps: f64, rh_bps: f64, rth: bool) -> f64 {
    arcus_rate(arcus_bps, rth) - rh_rate(rh_bps)
}

/// Whether an entry on `side` agrees with `gap` by at least `min`: an Arcus
/// sell (ask) is the short Arcus leg, paid by a positive gap. A cold gap
/// admits nothing.
pub fn allows(side: Side, gap: Option<f64>, min: f64) -> bool {
    gap.is_some_and(|g| match side {
        Side::Ask => g >= min,
        Side::Bid => g <= -min,
    })
}

/// Whether `gap` still pays a held Arcus `position` by at least `min`: a
/// long Arcus (short rh) is the bid side's trade, a short the ask's. Flat or
/// cold holds nothing.
pub fn holds(position: f64, gap: Option<f64>, min: f64) -> bool {
    position != 0.0 && allows(if position > 0.0 { Side::Bid } else { Side::Ask }, gap, min)
}

#[derive(Default)]
pub struct RefGap {
    samples: VecDeque<(u64, f64, f64)>,
    sum: (f64, f64),
    /// The minute and session the value was last computed for.
    at: Option<(u64, Option<bool>)>,
    pub(crate) value: Option<f64>,
    /// rh's rate where it charges a flat one whatever the premium.
    pub(crate) rh_flat: Option<f64>,
}

impl RefGap {
    /// A market where rh charges `rh_flat` bp per hour (None: its premium sets it).
    pub fn with_rh_flat(rh_flat: Option<f64>) -> Self {
        Self { rh_flat, ..Self::default() }
    }

    /// One logged second; skipped unless both references are in it.
    pub fn push(&mut self, row: &Row) {
        let r = &row.refs;
        let a = r.arcus_oracle.and_then(|o| arcus_premium_bps(row.arcus_bid, row.arcus_ask, o));
        let m = r.rh_mark.zip(r.rh_index).and_then(|(mark, index)| rh_premium_bps(mark, index));
        let (Some(a), Some(m)) = (a, m) else { return };
        let ts_s = row.ts_ms / 1000;
        self.samples.push_back((ts_s, a, m));
        self.sum.0 += a;
        self.sum.1 += m;
        self.prune(ts_s.saturating_sub(WINDOW_S));
    }

    fn prune(&mut self, oldest_s: u64) {
        while self.samples.front().is_some_and(|(t, _, _)| *t < oldest_s) {
            let (_, a, m) = self.samples.pop_front().unwrap();
            self.sum.0 -= a;
            self.sum.1 -= m;
        }
        if self.samples.is_empty() {
            self.sum = (0.0, 0.0);
        }
    }

    /// Recompute at a new minute or session, over the window before `now_s`.
    /// `rth` None (session not yet read) leaves the gap cold. Returns true
    /// when the value was recomputed.
    pub fn tick(&mut self, now_s: u64, rth: Option<bool>) -> bool {
        self.prune(now_s.saturating_sub(WINDOW_S));
        let at = (now_s / 60, rth);
        if self.at == Some(at) {
            return false;
        }
        self.at = Some(at);
        self.value = match (self.means(), rth) {
            (Some((a, m, n)), Some(rth)) if n >= WARM_SAMPLES => {
                Some(arcus_rate(a, rth) - self.rh_flat.unwrap_or_else(|| rh_rate(m)))
            }
            _ => None,
        };
        true
    }

    pub fn gap(&self) -> Option<f64> {
        self.value
    }

    /// The window's means (Arcus premium, rh premium) and sample count.
    pub fn means(&self) -> Option<(f64, f64, usize)> {
        let n = self.samples.len();
        (n > 0).then(|| (self.sum.0 / n as f64, self.sum.1 / n as f64, n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mm::store::Refs;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    fn row(ts_s: u64, bid: f64, ask: f64, oracle: Option<f64>, mark: Option<f64>, index: Option<f64>) -> Row {
        Row { ts_ms: ts_s * 1000, arcus_bid: bid, arcus_ask: ask, rh_bid: 100.0, rh_ask: 100.1,
            refs: Refs { arcus_oracle: oracle, rh_mark: mark, rh_index: index, ..Refs::default() } }
    }

    /// `n` seconds ending just before `end_s`, Arcus bid 2 bp over its
    /// oracle and rh mark 5 bp over its index.
    fn fill(g: &mut RefGap, end_s: u64, n: u64) {
        for s in end_s - n..end_s {
            g.push(&row(s, 100.02, 100.04, Some(100.0), Some(100.05), Some(100.0)));
        }
    }

    #[test]
    fn arcus_premium_counts_only_the_touch_outside_the_oracle() {
        assert!(close(arcus_premium_bps(100.02, 100.04, 100.0).unwrap(), 2.0));
        assert!(close(arcus_premium_bps(99.96, 99.98, 100.0).unwrap(), -2.0));
        assert_eq!(arcus_premium_bps(99.99, 100.01, 100.0), Some(0.0));
        assert_eq!(arcus_premium_bps(99.99, 100.01, 0.0), None);
    }

    #[test]
    fn rh_premium_is_mark_over_index() {
        assert!(close(rh_premium_bps(100.05, 100.0).unwrap(), 5.0));
        assert_eq!(rh_premium_bps(100.05, 0.0), None);
    }

    #[test]
    fn the_fits_are_the_studys() {
        // RTH: Arcus 0.2438 + 0.1071 * 2; rh 5 bp over is inside its dead zone: 0.04.
        assert!(close(implied_gap(2.0, 5.0, true), 0.4580 - 0.04));
        // Off-hours Arcus is flat 0.052; the Arcus premium is ignored.
        assert!(close(implied_gap(9.0, 5.0, false), 0.052 - 0.04));
        // Outside the dead zone rh follows its premium, the same in both sessions.
        assert!(close(implied_gap(0.0, 30.0, true), 0.2438 - (2.025 - 0.387)));
        assert!(close(implied_gap(0.0, -40.0, false), 0.052 - (-2.7 + 0.387)));
    }

    #[test]
    fn rh_charges_its_interest_inside_the_dead_zone_and_follows_the_premium_outside() {
        for r in [-5.0, 0.0, 5.0, 6.3] {
            assert!(close(rh_rate(r), 0.04), "{r} bp: {}", rh_rate(r));
        }
        assert!(close(rh_rate(20.0), 1.35 - 0.387));
        assert!(close(rh_rate(-40.0), -2.7 + 0.387));
        // No step at either edge of the zone.
        for edge in [(0.04 + 0.387) / 0.0675, (0.04 - 0.387) / 0.0675] {
            assert!((rh_rate(edge + 1e-6) - rh_rate(edge - 1e-6)).abs() < 1e-6);
        }
        // 11-26 05:00 UTC, NVDA: mark 39.7 bp under its index for the hour, rh settled -2.42.
        assert!((rh_rate(-39.7) + 2.42).abs() < 0.15);
    }

    #[test]
    fn a_market_where_rh_charges_a_flat_rate_ignores_the_rh_premium() {
        let pushed = |g: &mut RefGap| {
            for s in 5_100..6_000 {
                g.push(&row(s, 100.02, 100.04, Some(100.0), Some(100.30), Some(100.0)));
            }
        };
        let mut flat = RefGap::with_rh_flat(Some(0.04));
        pushed(&mut flat);
        assert!(flat.tick(6_000, Some(true)));
        assert!(close(flat.gap().unwrap(), 0.4580 - 0.04));
        assert!(flat.tick(6_001, Some(false)));
        assert!(close(flat.gap().unwrap(), 0.052 - 0.04));
        // The same seconds without the pin: rh 30 bp over is well out of its zone.
        let mut free = RefGap::default();
        pushed(&mut free);
        assert!(free.tick(6_000, Some(true)));
        assert!(close(free.gap().unwrap(), 0.4580 - (2.025 - 0.387)));
    }

    #[test]
    fn a_sell_needs_a_positive_gap_a_buy_a_negative_one() {
        assert!(allows(Side::Ask, Some(0.10), 0.10));
        assert!(!allows(Side::Ask, Some(0.09), 0.10));
        assert!(!allows(Side::Ask, Some(-0.30), 0.10));
        assert!(allows(Side::Bid, Some(-0.10), 0.10));
        assert!(!allows(Side::Bid, Some(0.30), 0.10));
        assert!(!allows(Side::Ask, None, 0.0));
        assert!(!allows(Side::Bid, None, 0.0));
    }

    #[test]
    fn a_long_is_held_by_a_negative_gap_a_short_by_a_positive_one() {
        assert!(holds(0.5, Some(-0.20), 0.20), "long Arcus / short rh earns a negative gap");
        assert!(!holds(0.5, Some(-0.19), 0.20));
        assert!(!holds(0.5, Some(0.40), 0.20));
        assert!(holds(-0.5, Some(0.20), 0.20));
        assert!(!holds(-0.5, Some(-0.40), 0.20));
        assert!(!holds(0.0, Some(0.40), 0.20), "flat holds nothing");
        assert!(!holds(0.0, Some(-0.40), 0.20));
        assert!(!holds(0.5, None, 0.0), "a cold gap holds nothing");
        assert!(!holds(-0.5, None, 0.0));
    }

    #[test]
    fn cold_until_ten_minutes_of_samples() {
        let mut g = RefGap::default();
        fill(&mut g, 10_000, WARM_SAMPLES as u64 - 1);
        assert!(g.tick(10_020, Some(true)));
        assert_eq!(g.gap(), None);
        g.push(&row(10_000, 100.02, 100.04, Some(100.0), Some(100.05), Some(100.0)));
        assert!(g.tick(10_080, Some(true)), "a new minute recomputes");
        assert!(close(g.gap().unwrap(), 0.4580 - 0.04));
        let (a, r, n) = g.means().unwrap();
        assert!(close(a, 2.0) && close(r, 5.0));
        assert_eq!(n, WARM_SAMPLES);
    }

    #[test]
    fn a_second_missing_either_reference_is_not_a_sample() {
        let mut g = RefGap::default();
        g.push(&row(1, 100.02, 100.04, None, Some(100.05), Some(100.0)));
        g.push(&row(2, 100.02, 100.04, Some(100.0), None, Some(100.0)));
        g.push(&row(3, 100.02, 100.04, Some(100.0), Some(100.05), None));
        assert_eq!(g.means(), None);
    }

    #[test]
    fn holds_for_the_minute_and_recomputes_at_the_next() {
        let mut g = RefGap::default();
        // rh 10 bp over its index, out of its dead zone, so a move shows.
        for s in 5_100..6_000 {
            g.push(&row(s, 100.02, 100.04, Some(100.0), Some(100.10), Some(100.0)));
        }
        assert!(g.tick(6_000, Some(true)));
        let first = g.gap().unwrap();
        // The rh mark falls 10 bp under its index: within the minute nothing moves.
        for s in 6_000..6_030 {
            g.push(&row(s, 100.02, 100.04, Some(100.0), Some(99.90), Some(100.0)));
        }
        assert!(!g.tick(6_030, Some(true)));
        assert_eq!(g.gap(), Some(first));
        assert!(g.tick(6_060, Some(true)));
        assert!(g.gap().unwrap() > first, "a cheaper rh mark lowers the rh rate");
    }

    #[test]
    fn a_session_change_recomputes_at_once_and_unknown_is_cold() {
        let mut g = RefGap::default();
        fill(&mut g, 6_000, 900);
        assert!(g.tick(6_000, Some(true)));
        assert!(g.tick(6_001, Some(false)));
        assert!(close(g.gap().unwrap(), 0.052 - 0.04));
        assert!(g.tick(6_002, None));
        assert_eq!(g.gap(), None);
    }

    #[test]
    fn the_start_up_replay_of_a_week_keeps_only_the_window() {
        let mut g = RefGap::default();
        fill(&mut g, 7 * 86_400, 7 * 86_400 - 1);
        assert_eq!(g.samples.len(), WINDOW_S as usize + 1);
    }

    #[test]
    fn seconds_older_than_the_window_drop_out() {
        let mut g = RefGap::default();
        fill(&mut g, 2_000, 900);
        // Half an hour on, every sample is past the window: cold again.
        assert!(g.tick(2_000 + WINDOW_S + 60, Some(true)));
        assert_eq!(g.gap(), None);
        assert_eq!(g.means(), None);
    }

    #[test]
    fn negative_min_allows_small_adverse_gap_and_blocks_beyond_it() {
        // min = -0.5: allow up to 0.5 bp/h against the entry side.
        assert!(allows(Side::Bid, Some(0.012), -0.5));
        assert!(allows(Side::Ask, Some(0.012), -0.5));
        assert!(allows(Side::Bid, Some(0.5), -0.5));
        assert!(allows(Side::Ask, Some(-0.5), -0.5));
        assert!(!allows(Side::Bid, Some(0.51), -0.5));
        assert!(allows(Side::Ask, Some(0.51), -0.5));
        assert!(allows(Side::Bid, Some(-0.51), -0.5));
        assert!(!allows(Side::Ask, Some(-0.51), -0.5));
        assert!(!allows(Side::Bid, None, -0.5));
        assert!(!allows(Side::Ask, None, -0.5));
    }
}
