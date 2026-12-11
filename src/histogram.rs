//! How long things took: a count, a sum and where the times fell.
//!
//! Two sets of buckets. `within` counts the times up to each of [`BOUNDS`]
//! since the tube was created, for Prometheus and to read a promise off ("started
//! within 30 s"). The finer ones behind the percentiles and the mean keep only
//! recent times, so that yesterday's outage doesn't hide today's.

use std::fmt::Write;
use std::ops::Range;
use std::time::{Duration, Instant};

/// The bounds `within` counts up to, in seconds, as they're written.
pub const BOUNDS: [(f64, &str); 16] = [
    (0.001, "0.001"),
    (0.005, "0.005"),
    (0.01, "0.01"),
    (0.05, "0.05"),
    (0.1, "0.1"),
    (0.5, "0.5"),
    (1.0, "1"),
    (5.0, "5"),
    (10.0, "10"),
    (30.0, "30"),
    (60.0, "60"),
    (300.0, "300"),
    (1800.0, "1800"),
    (3600.0, "3600"),
    (21600.0, "21600"),
    (86400.0, "86400"),
];

/// A window takes times for at least this long, and at least this many of
/// them, before the next one starts. "Recent" is the one taking them and the
/// one before it.
const WINDOW_TIME: Duration = Duration::from_secs(300);
const WINDOW_SAMPLES: u64 = 1000;

/// Four buckets to each doubling of the microseconds, up to 2^40 (12 days).
const FINE: usize = 156;

fn fine_index(micros: u64) -> usize {
    if micros < 4 {
        return micros as usize;
    }
    let exp = 63 - micros.leading_zeros() as usize;
    let quarter = (micros >> (exp - 2)) as usize & 3;
    ((exp - 1) * 4 + quarter).min(FINE - 1)
}

/// The microseconds a fine bucket starts at, and how many it spans.
fn fine_range(index: usize) -> (u64, u64) {
    if index < 4 {
        return (index as u64, 1);
    }
    let (exp, quarter) = (index / 4 + 1, index as u64 % 4);
    ((4 + quarter) << (exp - 2), 1 << (exp - 2))
}

/// What each fine bucket's neighbours, and it, count for in smoothing it. It's
/// an average of four twice over, as the four in a doubling aren't evenly
/// spaced on a log scale: they make a ripple four long, which that cancels.
const SMOOTHING: [u64; 7] = [1, 2, 3, 4, 3, 2, 1];

/// The ranges of fine buckets that `counts` has separate groups of times in.
///
/// It's the peaks of the smoothed counts, cut apart at the lowest point between
/// each two, less the cuts that don't hold up, weakest first. One does if it
/// dips to half the lower peak beside it or less, by more than chance would,
/// and each side has 10 times and 1 in 200 of them all. So it finds groups of
/// times 5 to 8 or more times apart, by how widely each is spread.
fn groups(counts: &[u64; FINE]) -> Vec<Range<usize>> {
    let smooth: [u64; FINE] = std::array::from_fn(|i| {
        let near = SMOOTHING.iter().enumerate();
        near.filter_map(|(j, weight)| Some(weight * counts.get((i + j).checked_sub(3)?)?))
            .sum()
    });
    let peaks: Vec<usize> = (0..FINE)
        .filter(|&i| smooth[i] > 0 && (i == 0 || smooth[i] >= smooth[i - 1]))
        .filter(|&i| i + 1 == FINE || smooth[i] > smooth[i + 1])
        .collect();
    if peaks.is_empty() {
        return vec![];
    }
    let lowest = |a, b| (a..=b).min_by_key(|&i| smooth[i]).unwrap_or(a);
    let cuts = peaks.windows(2).map(|p| lowest(p[0], p[1]));
    let mut edges: Vec<usize> = [0].into_iter().chain(cuts).chain([FINE]).collect();

    let need = counts.iter().sum::<u64>().div_ceil(200).max(10);
    // Greater is weaker.
    let weakness = |edges: &[usize], cut: usize| {
        let (left, right) = (edges[cut - 1]..edges[cut], edges[cut]..edges[cut + 1]);
        let few = [&left, &right].iter().any(|r| counts[(*r).clone()].iter().sum::<u64>() < need);
        let peak = |r: Range<usize>| smooth[r].iter().copied().max().unwrap_or(0);
        let (dip, peak) = (smooth[edges[cut]], peak(left).min(peak(right)).max(1));
        // Two standard deviations of the difference. (Of a smoothed count, the
        // variance is the sum of the weights' squares over their sum, 44/16.)
        let gap = peak.saturating_sub(dip) as f64;
        let chance = gap * gap <= 11.0 * (peak + dip) as f64;
        (few, chance, dip * 1000 / peak)
    };
    while let Some((weakest, cut)) = (1..edges.len() - 1).map(|c| (weakness(&edges, c), c)).max()
        && weakest > (false, false, 500)
    {
        edges.remove(cut);
    }
    edges.windows(2).map(|e| e[0]..e[1]).collect()
}

/// The time `share` of those `counts` has in `range` took no more than, in
/// seconds. 0 if there are none.
fn quantile(counts: &[u64; FINE], range: Range<usize>, share: f64) -> f64 {
    let samples: u64 = counts[range.clone()].iter().sum();
    let rank = (share * samples as f64).ceil().max(1.0);
    let mut below = 0.0;
    for i in range {
        let count = counts[i] as f64;
        if below + count >= rank {
            // As if the bucket's times were spread evenly across it.
            let (start, span) = fine_range(i);
            let into = (rank - below - 0.5) / count;
            return (start as f64 + span as f64 * into) / 1e6;
        }
        below += count;
    }
    0.0
}

/// `secs` to three figures, or to the microsecond.
fn three_figures(secs: f64) -> f64 {
    let places = (2.0 - secs.log10().floor()).clamp(0.0, 6.0);
    let scale = 10f64.powi(places as i32);
    (secs * scale).round() / scale
}

#[derive(Debug, Clone)]
struct Window {
    counts: [u32; FINE],
    samples: u64,
    sum: f64,
}

impl Window {
    fn new() -> Self {
        Window {
            counts: [0; FINE],
            samples: 0,
            sum: 0.0,
        }
    }
}

#[derive(Debug, Clone)]
struct Inner {
    within: [u64; BOUNDS.len()],
    samples: u64,
    sum: f64,
    window_started: Instant,
    window: Window,
    last_window: Window,
}

/// Takes no more than a pointer until something is recorded: most tubes on a
/// server with many never see a job finish.
#[derive(Debug, Clone, Default)]
pub struct Histogram(Option<Box<Inner>>);

impl Histogram {
    pub fn record(&mut self, took: Duration, now: Instant) {
        let h = self.0.get_or_insert_with(|| {
            Box::new(Inner {
                within: [0; BOUNDS.len()],
                samples: 0,
                sum: 0.0,
                window_started: now,
                window: Window::new(),
                last_window: Window::new(),
            })
        });
        let secs = took.as_secs_f64();
        for (count, (bound, _)) in h.within.iter_mut().zip(BOUNDS) {
            *count += (secs <= bound) as u64;
        }
        h.samples += 1;
        h.sum += secs;

        if h.window.samples >= WINDOW_SAMPLES
            && now.saturating_duration_since(h.window_started) >= WINDOW_TIME
        {
            h.last_window = std::mem::replace(&mut h.window, Window::new());
            h.window_started = now;
        }
        let count = &mut h.window.counts[fine_index(took.as_micros().min(u64::MAX as u128) as u64)];
        *count = count.saturating_add(1);
        h.window.samples += 1;
        h.window.sum += secs;
    }

    /// How many have been recorded.
    pub fn samples(&self) -> u64 {
        self.0.as_ref().map_or(0, |h| h.samples)
    }

    /// The mean of the recent ones, in seconds. 0 if there are none.
    pub fn recent_mean(&self) -> f64 {
        self.0.as_ref().map_or(0.0, |h| {
            (h.window.sum + h.last_window.sum) / (h.window.samples + h.last_window.samples) as f64
        })
    }

    /// How many of the recent ones are in each fine bucket.
    fn recent_counts(&self) -> [u64; FINE] {
        std::array::from_fn(|i| {
            self.0.as_ref().map_or(0, |h| {
                h.window.counts[i] as u64 + h.last_window.counts[i] as u64
            })
        })
    }

    /// The time `share` of the recent ones took no more than, in seconds, to
    /// within an eighth. 0 if there are none.
    pub fn recent_quantile(&self, share: f64) -> f64 {
        quantile(&self.recent_counts(), 0..FINE, share)
    }

    /// The fields `stats-tube` shows it as, each a line starting with `name`.
    pub fn yaml(&self, name: &str) -> String {
        let (sum, within) = match &self.0 {
            Some(h) => (h.sum, h.within),
            None => (0.0, [0; BOUNDS.len()]),
        };
        let mut yaml = String::with_capacity(512);
        let _ = writeln!(yaml, "{name}-mean: {:.6}", self.recent_mean());
        for (share, percent) in [(0.5, 50), (0.95, 95), (0.99, 99)] {
            let _ = writeln!(yaml, "{name}-p{percent}: {:.6}", self.recent_quantile(share));
        }
        let _ = writeln!(yaml, "{name}-sum: {sum:.6}\n{name}-samples: {}", self.samples());
        let _ = write!(yaml, "{name}-within: {{");
        for (i, (count, (_, bound))) in within.iter().zip(BOUNDS).enumerate() {
            let comma = if i == 0 { "" } else { ", " };
            let _ = write!(yaml, "{comma}{bound}: {count}");
        }
        yaml.push_str("}\n");
        yaml
    }

    /// Two more, for what a tube's jobs may be two or three kinds of: the
    /// median of each group the recent times fall into and its share of them,
    /// and how many there are up to the end of each fine bucket. Those go from
    /// the first with any to the last, gaps and all, so that each starts where
    /// the one before it ends, after an empty one for where the first starts.
    pub fn groups_yaml(&self, name: &str) -> String {
        let counts = self.recent_counts();
        let samples = counts.iter().sum::<u64>() as f64;
        let groups = groups(&counts).into_iter().map(|group| {
            let share = counts[group.clone()].iter().sum::<u64>() as f64 / samples;
            let median = three_figures(quantile(&counts, group, 0.5));
            format!("{median}: {}", (share * 1000.0).round() / 1000.0)
        });
        let any = |count: &u64| *count > 0;
        let first = counts.iter().position(any).unwrap_or(FINE).saturating_sub(1);
        let last = counts.iter().rposition(any).unwrap_or(0);
        let recent = (first..=last).map(|i| {
            let (start, span) = fine_range(i);
            format!("{}: {}", (start + span) as f64 / 1e6, counts[i])
        });
        let map = |fields: Vec<String>| format!("{{{}}}", fields.join(", "));
        format!(
            "{name}-groups: {}\n{name}-recent: {}\n",
            map(groups.collect()),
            map(recent.collect())
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn millis(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    #[test]
    fn every_time_falls_in_its_bucket() {
        for i in 0..FINE - 1 {
            let (start, span) = fine_range(i);
            assert_eq!(fine_index(start), i);
            assert_eq!(fine_index(start + span - 1), i);
            assert_eq!(fine_range(i + 1).0, start + span, "a gap after bucket {i}");
        }
        assert_eq!(fine_index(u64::MAX), FINE - 1);
    }

    #[test]
    fn nothing_recorded_is_all_zeros() {
        let h = Histogram::default();
        assert_eq!((h.samples(), h.recent_mean(), h.recent_quantile(0.5)), (0, 0.0, 0.0));
        assert!(h.yaml("t").starts_with("t-mean: 0.000000\nt-p50: 0.000000\n"));
    }

    #[test]
    fn quantiles_are_within_an_eighth() {
        // From 10 us to 10 s, as many in each tenth of a decade.
        let mut h = Histogram::default();
        let mut times: Vec<f64> = (0..6000).map(|i| 1e-5 * 10f64.powf(i as f64 / 1000.0)).collect();
        for &t in &times {
            h.record(Duration::from_secs_f64(t), Instant::now());
        }
        times.sort_by(f64::total_cmp);
        for share in [0.01, 0.1, 0.5, 0.9, 0.95, 0.99, 1.0] {
            let exact = times[(share * 6000.0) as usize - 1];
            let got = h.recent_quantile(share);
            assert!((got / exact - 1.0).abs() < 0.125, "{share}: {got}, not {exact}");
        }
    }

    /// `within` counts up to each bound and including it.
    #[test]
    fn within_counts_up_to_each_bound() {
        let mut h = Histogram::default();
        for ms in [1, 1000, 30_000, 30_001, 100_000_000] {
            h.record(millis(ms), Instant::now());
        }
        let yaml = h.yaml("time-ready");
        assert!(
            yaml.ends_with(
                "time-ready-samples: 5\n\
                 time-ready-within: {0.001: 1, 0.005: 1, 0.01: 1, 0.05: 1, 0.1: 1, 0.5: 1, \
                 1: 2, 5: 2, 10: 2, 30: 3, 60: 4, 300: 4, 1800: 4, 3600: 4, 21600: 4, 86400: 4}\n"
            ),
            "{yaml}"
        );
    }

    /// The percentiles and mean forget old times; the totals don't.
    #[test]
    fn recent_is_the_last_two_windows() {
        let mut h = Histogram::default();
        let t0 = Instant::now();
        let mins = |m: u64| t0 + Duration::from_secs(m * 60);
        (0..2000).for_each(|_| h.record(millis(10_000), mins(0)));
        assert!(h.recent_mean() > 9.0);

        // Too few since to be a window, however long it's been.
        (0..500).for_each(|_| h.record(millis(10), mins(6)));
        assert!(h.recent_quantile(0.75) > 8.0);
        // Enough to be one, and the next pushes the slow ones out.
        (0..501).for_each(|_| h.record(millis(10), mins(60)));
        assert!(h.recent_quantile(0.99) < 0.012, "{}", h.recent_quantile(0.99));
        assert!((h.recent_mean() - 0.01).abs() < 1e-6);

        assert_eq!(h.samples(), 3001);
        assert!(h.0.as_ref().unwrap().sum > 2000.0);
    }

    /// `n` times evenly about `middle`, on a log scale, from a quarter of it
    /// to four times it and mostly near it.
    fn hump(h: &mut Histogram, middle: f64, n: usize) {
        for i in 0..n {
            let at = (i as f64 + 0.5) / n as f64;
            let x = if at < 0.5 { (2.0 * at).sqrt() - 1.0 } else { 1.0 - (2.0 - 2.0 * at).sqrt() };
            h.record(Duration::from_secs_f64(middle * 4f64.powf(x)), Instant::now());
        }
    }

    /// The median and the size of each group of `humps`.
    fn found(humps: &[(f64, usize)]) -> Vec<(f64, u64)> {
        let mut h = Histogram::default();
        humps.iter().for_each(|&(middle, n)| hump(&mut h, middle, n));
        let counts = h.recent_counts();
        groups(&counts)
            .into_iter()
            .map(|g| (quantile(&counts, g.clone(), 0.5), counts[g].iter().sum()))
            .collect()
    }

    #[test]
    fn groups_are_told_apart() {
        for humps in [
            &[(0.035, 680), (6.0, 320)][..],
            &[(0.02, 920), (3.0, 80)],
            &[(0.035, 600), (2.0, 350), (60.0, 50)],
            &[(0.000_1, 500), (0.01, 500), (1.0, 500), (100.0, 500)],
        ] {
            let found = found(humps);
            assert_eq!(found.len(), humps.len(), "{humps:?} are {found:?}");
            for (&(median, n), &(middle, size)) in found.iter().zip(humps) {
                assert!((median / middle - 1.0).abs() < 0.1, "{humps:?} are {found:?}");
                assert!(n.abs_diff(size as u64) <= 5, "{humps:?} are {found:?}");
            }
        }
    }

    #[test]
    fn one_group_is_one_group() {
        for n in [1, 2, 10, 30, 100, 1000, 100_000] {
            for middle in [0.000_001, 0.000_05, 0.03, 5.0, 1e7] {
                assert_eq!(found(&[(middle, n)]).len(), 1, "{n} around {middle} s");
            }
        }
        // All at one time, and two groups too near each other to tell apart.
        let mut h = Histogram::default();
        (0..1000).for_each(|_| h.record(millis(25), Instant::now()));
        assert_eq!(groups(&h.recent_counts()).len(), 1);
        assert_eq!(found(&[(1.0, 500), (2.0, 500)]).len(), 1);
    }

    /// A few stragglers aren't a group: under 10, or under 1 in 200.
    #[test]
    fn a_group_is_more_than_a_few() {
        assert_eq!(found(&[(0.03, 100), (60.0, 9)]).len(), 1);
        assert_eq!(found(&[(0.03, 100), (60.0, 10)]).len(), 2);
        assert_eq!(found(&[(0.03, 10_000), (60.0, 45)]).len(), 1);
        assert_eq!(found(&[(0.03, 10_000), (60.0, 55)]).len(), 2);
    }

    #[test]
    fn groups_as_stats_tube_shows_them() {
        let mut h = Histogram::default();
        assert_eq!(h.groups_yaml("t"), "t-groups: {}\nt-recent: {}\n");
        (0..30).for_each(|_| h.record(millis(1), Instant::now()));
        assert_eq!(
            h.groups_yaml("t"),
            "t-groups: {0.000958: 1}\nt-recent: {0.000896: 0, 0.001024: 30}\n"
        );
        (0..10).for_each(|_| h.record(millis(8), Instant::now()));
        assert_eq!(
            h.groups_yaml("t"),
            "t-groups: {0.000958: 0.75, 0.00763: 0.25}\n\
             t-recent: {0.000896: 0, 0.001024: 30, 0.00128: 0, 0.001536: 0, 0.001792: 0, \
             0.002048: 0, 0.00256: 0, 0.003072: 0, 0.003584: 0, 0.004096: 0, 0.00512: 0, \
             0.006144: 0, 0.007168: 0, 0.008192: 10}\n"
        );
    }

    #[test]
    fn three_figures_is_three_figures() {
        for (secs, shown) in [
            (0.0, "0"),
            (0.000_001_4, "0.000001"),
            (0.035_18, "0.0352"),
            (5.821, "5.82"),
            (60.04, "60"),
            (86_399.6, "86400"),
        ] {
            assert_eq!(three_figures(secs).to_string(), shown);
        }
    }
}
