//! Open-loop arrivals: a Poisson process at a rate, its gaps exponential, drawn from a seed so a step repeats exactly.

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// The seed of one step's arrivals, from the design's seed and the step's place: no two steps share a stream.
pub fn stream_seed(seed: u64, curve: char, sweep: u32, k: u32) -> u64 {
    let mut x = seed ^ ((curve as u64) << 48) ^ ((sweep as u64) << 32) ^ k as u64;
    // splitmix64's finalizer: neighbouring places give unrelated seeds.
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Arrival times in seconds from the step's start, at `rate` per second on average.
pub struct Arrivals {
    rng: ChaCha8Rng,
    rate: f64,
    t: f64,
}

impl Arrivals {
    pub fn new(seed: u64, rate: f64) -> Self {
        Self { rng: ChaCha8Rng::seed_from_u64(seed), rate, t: 0.0 }
    }
}

impl Iterator for Arrivals {
    type Item = f64;

    fn next(&mut self) -> Option<f64> {
        // 1 - U lies in (0, 1]: its logarithm is finite.
        let u: f64 = self.rng.r#gen();
        self.t += -(1.0 - u).ln() / self.rate;
        Some(self.t)
    }
}

/// The offered rate of step k: 25 x 1.5^k per second.
pub fn ladder(start: f64, factor: f64, k: u32) -> f64 {
    start * factor.powi(k as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_repeats_its_arrivals() {
        let a: Vec<f64> = Arrivals::new(7, 100.0).take(1000).collect();
        let b: Vec<f64> = Arrivals::new(7, 100.0).take(1000).collect();
        assert_eq!(a, b);
        let c: Vec<f64> = Arrivals::new(8, 100.0).take(1000).collect();
        assert_ne!(a, c);
    }

    #[test]
    fn steps_draw_unrelated_streams() {
        let s = stream_seed(20261207, 'B', 1, 3);
        assert_ne!(s, stream_seed(20261207, 'B', 1, 4));
        assert_ne!(s, stream_seed(20261207, 'B', 2, 3));
        assert_ne!(s, stream_seed(20261207, 'C', 1, 3));
    }

    #[test]
    fn the_rate_and_the_gaps_are_poissons() {
        let rate = 400.0;
        let times: Vec<f64> = Arrivals::new(stream_seed(20261207, 'A', 0, 0), rate).take_while(|t| *t < 1000.0).collect();
        // 400,000 expected; Poisson's sd is its root, 632: within 5 sd.
        let n = times.len() as f64;
        assert!((n - 400_000.0).abs() < 5.0 * 400_000f64.sqrt(), "{n} arrivals");
        let gaps: Vec<f64> = times.windows(2).map(|w| w[1] - w[0]).collect();
        let mean = gaps.iter().sum::<f64>() / gaps.len() as f64;
        let sd = (gaps.iter().map(|g| (g - mean).powi(2)).sum::<f64>() / gaps.len() as f64).sqrt();
        // An exponential's coefficient of variation is 1.
        assert!((sd / mean - 1.0).abs() < 0.01, "cv {}", sd / mean);
        assert!(times.windows(2).all(|w| w[1] > w[0]));
    }

    #[test]
    fn the_ladder_is_the_preregistrations() {
        assert_eq!(ladder(25.0, 1.5, 0), 25.0);
        assert_eq!(ladder(25.0, 1.5, 2), 56.25);
        assert!(ladder(25.0, 1.5, 17) > 1.5e4 && ladder(25.0, 1.5, 21) > 5e4);
    }
}
