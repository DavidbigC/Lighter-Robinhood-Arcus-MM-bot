//! Exponentially weighted percentile band over the Arcus/rh basis.

/// Memory horizons tracked side by side; the operator picks one for trading.
pub const HALFLIVES: [u32; 5] = [3600, 14400, 28800, 86400, 259200];

const LO: f64 = -150.0;
const HI: f64 = 150.0;
const WIDTH: f64 = 0.25;
/// Ten minutes of 1 Hz samples before a histogram reports anything.
const MIN_SAMPLES: u64 = 600;

/// Exponentially weighted percentiles over a fixed basis grid in bps.
///
/// Each sample adds weight to its bin and older weight decays with the
/// half-life, so recent basis dominates while the whole distribution is kept.
/// A histogram rather than streaming quantile SGD because the basis is heavily
/// autocorrelated: streaming quantile SGD tends to collapse onto spot.
///
/// O(1) per sample by exp-inflation: a sample at `t` adds `exp(lam*(t-t0))`
/// instead of decaying every bin. Percentiles are ratios of cumulative
/// weight, so the common factor cancels; bins are rescaled only to keep the
/// weights finite.
pub struct EwHistogram {
    lam: f64,
    bins: Vec<f64>,
    total: f64,
    sumsq: f64,
    t0: Option<f64>,
    n: u64,
}

impl EwHistogram {
    pub fn new(halflife_s: f64) -> Self {
        Self {
            lam: std::f64::consts::LN_2 / halflife_s,
            bins: vec![0.0; ((HI - LO) / WIDTH).round() as usize],
            total: 0.0,
            sumsq: 0.0,
            t0: None,
            n: 0,
        }
    }

    pub fn update(&mut self, basis_bps: f64, ts_s: f64) {
        if !basis_bps.is_finite() {
            return;
        }
        let t0 = *self.t0.get_or_insert(ts_s);
        let w = (self.lam * (ts_s - t0)).exp();
        let last = self.bins.len() - 1;
        let i = ((basis_bps - LO) / WIDTH).floor().clamp(0.0, last as f64) as usize;
        self.bins[i] += w;
        self.total += w;
        self.sumsq += w * w;
        self.n += 1;
        if self.lam * (ts_s - t0) > 30.0 {
            let f = (-self.lam * (ts_s - t0)).exp();
            self.bins.iter_mut().for_each(|b| *b *= f);
            self.total *= f;
            self.sumsq *= f * f;
            self.t0 = Some(ts_s);
        }
    }

    fn warm(&self) -> bool {
        self.n >= MIN_SAMPLES && self.total > 0.0
    }

    /// The basis below which `tau` of the decayed weight lies, interpolated
    /// linearly inside the covering bin. None until warm.
    pub fn quantile(&self, tau: f64) -> Option<f64> {
        if !self.warm() {
            return None;
        }
        let target = tau.clamp(0.0, 1.0) * self.total;
        let mut cum = 0.0;
        for (i, &b) in self.bins.iter().enumerate() {
            if b <= 0.0 {
                continue;
            }
            if cum + b >= target {
                return Some(LO + (i as f64 + (target - cum) / b) * WIDTH);
            }
            cum += b;
        }
        Some(HI)
    }

    /// Kish effective sample size, (Σw)² / Σw². A percentile p rests on about
    /// ess × (1 − p/100) samples, which says whether a deep tail means anything.
    pub fn ess(&self) -> Option<f64> {
        (self.warm() && self.sumsq > 0.0).then(|| self.total * self.total / self.sumsq)
    }

    pub fn samples(&self) -> u64 {
        self.n
    }

    /// The share of decayed weight below `basis_bps`: where today's basis sits
    /// in this memory, as a percentile 0-100. None until warm.
    pub fn percentile_of(&self, basis_bps: f64) -> Option<f64> {
        if !self.warm() {
            return None;
        }
        let pos = ((basis_bps - LO) / WIDTH).clamp(0.0, self.bins.len() as f64);
        let i = pos.floor() as usize;
        if i >= self.bins.len() {
            return Some(100.0);
        }
        let below: f64 = self.bins[..i].iter().sum();
        let inside = self.bins.get(i).map_or(0.0, |b| b * (pos - i as f64));
        Some(((below + inside) / self.total * 100.0).clamp(0.0, 100.0))
    }
}

/// One histogram per memory horizon over the same 1 Hz basis stream.
pub struct Band {
    hists: Vec<(u32, EwHistogram)>,
}

impl Default for Band {
    fn default() -> Self {
        Self { hists: HALFLIVES.iter().map(|&h| (h, EwHistogram::new(f64::from(h)))).collect() }
    }
}

impl Band {
    pub fn update(&mut self, basis_bps: f64, ts_s: f64) {
        self.hists.iter_mut().for_each(|(_, h)| h.update(basis_bps, ts_s));
    }

    pub fn hist(&self, halflife_s: u32) -> &EwHistogram {
        self.hists
            .iter()
            .find(|(h, _)| *h == halflife_s)
            .map(|(_, h)| h)
            .unwrap_or(&self.hists[1].1)
    }

    /// The basis at percentile `pct` (0-100) of one memory, None while cold.
    pub fn level(&self, halflife_s: u32, pct: f64) -> Option<f64> {
        self.hist(halflife_s).quantile(pct / 100.0)
    }

    pub fn snapshot(&self, pcts: &[f64]) -> serde_json::Value {
        let variants: serde_json::Map<String, serde_json::Value> = self
            .hists
            .iter()
            .map(|(hl, h)| {
                let levels: serde_json::Map<String, serde_json::Value> = pcts
                    .iter()
                    .map(|&p| (format!("{p}"), h.quantile(p / 100.0).map(|v| (v * 1000.0).round() / 1000.0).into()))
                    .collect();
                (hl.to_string(), serde_json::json!({"samples": h.samples(), "ess": h.ess(), "levels": levels}))
            })
            .collect();
        serde_json::Value::Object(variants)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn band_reads_the_selected_memory() {
        let mut band = Band::default();
        for t in 0..36_000 {
            band.update(-20.0, t as f64);
        }
        for t in 36_000..43_200 {
            band.update(20.0, t as f64);
        }
        // The 1h memory has moved to +20; the 3-day memory still sits mostly at -20.
        assert!((band.level(3600, 50.0).unwrap() - 20.0).abs() < 0.5);
        assert!((band.level(259_200, 50.0).unwrap() + 20.0).abs() < 0.5);
        let snap = band.snapshot(&[50.0]);
        assert!(snap["3600"]["levels"]["50"].as_f64().is_some());
    }

    fn feed(h: &mut EwHistogram, from_s: u64, seconds: u64, value: impl Fn(u64) -> f64) {
        for t in from_s..from_s + seconds {
            h.update(value(t), t as f64);
        }
    }

    #[test]
    fn reads_percentiles_of_a_uniform_basis() {
        let mut h = EwHistogram::new(1e9);
        feed(&mut h, 0, 20_000, |t| (t % 200) as f64 / 10.0 - 10.0);
        assert!(h.quantile(0.5).unwrap().abs() < 0.3);
        assert!((h.quantile(0.9).unwrap() - 8.0).abs() < 0.3);
        assert!((h.quantile(0.1).unwrap() + 8.0).abs() < 0.3);
    }

    #[test]
    fn recent_basis_outweighs_older_basis_by_its_half_life() {
        // Ten hours at -20 then two hours at +20 with a one-hour half-life:
        // the newest two hours carry 1 - 2^-2 = 75% of the weight.
        let mut h = EwHistogram::new(3600.0);
        feed(&mut h, 0, 36_000, |_| -20.0);
        feed(&mut h, 36_000, 7_200, |_| 20.0);
        assert!((h.quantile(0.5).unwrap() - 20.0).abs() < 0.5);
        assert!((h.quantile(0.2).unwrap() + 20.0).abs() < 0.5);
    }

    #[test]
    fn places_a_basis_within_the_distribution() {
        let mut h = EwHistogram::new(1e9);
        assert_eq!(h.percentile_of(0.0), None);
        feed(&mut h, 0, 20_000, |t| (t % 200) as f64 / 10.0 - 10.0);
        assert!((h.percentile_of(0.0).unwrap() - 50.0).abs() < 1.0);
        assert!((h.percentile_of(8.0).unwrap() - 90.0).abs() < 1.0);
        assert_eq!(h.percentile_of(-500.0), Some(0.0));
        assert_eq!(h.percentile_of(500.0), Some(100.0));
    }

    #[test]
    fn stays_cold_until_ten_minutes_of_samples() {
        let mut h = EwHistogram::new(3600.0);
        feed(&mut h, 0, 599, |_| 1.0);
        assert_eq!(h.quantile(0.5), None);
        h.update(1.0, 600.0);
        assert!(h.quantile(0.5).is_some());
    }

    #[test]
    fn clamps_out_of_range_basis_into_the_edge_bins() {
        let mut h = EwHistogram::new(1e9);
        feed(&mut h, 0, 1_000, |_| 1_000.0);
        assert!(h.quantile(0.5).unwrap() <= 150.0);
        assert!(h.quantile(0.5).unwrap() > 149.0);
    }

    #[test]
    fn rescaling_for_overflow_leaves_percentiles_unchanged() {
        // 60 hours at a one-hour half-life forces several rescales.
        let mut h = EwHistogram::new(3600.0);
        feed(&mut h, 0, 216_000, |t| if t % 10 < 3 { -5.0 } else { 5.0 });
        let q = h.quantile(0.25).unwrap();
        assert!((q + 5.0).abs() < 0.5, "{q}");
        assert!(h.quantile(0.9).unwrap().is_finite());
    }

    #[test]
    fn effective_sample_size_tracks_the_half_life() {
        let mut long = EwHistogram::new(1e9);
        let mut short = EwHistogram::new(3600.0);
        for t in 0..20_000 {
            long.update(0.0, t as f64);
            short.update(0.0, t as f64);
        }
        assert!((long.ess().unwrap() - 20_000.0).abs() < 1.0);
        // An exponential window holds about 2 * halflife / ln 2 effective samples.
        let expected = 2.0 * 3600.0 / std::f64::consts::LN_2;
        assert!((short.ess().unwrap() / expected - 1.0).abs() < 0.1);
    }
}
