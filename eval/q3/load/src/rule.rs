//! The ceiling's rule, as the pre-registration's [design.ceiling] states it. The sweep applies it only to know when to
//! stop; the analyzer decides the ceiling again from the steps' numbers.

#[derive(Debug, Clone, Copy)]
pub struct Step {
    pub scheduled: u64,
    pub served: u64,
    pub errors: u64,
    pub p99_us: u64,
}

/// Served at least 99 % of what was offered, p99 within the budget, and nothing failed.
pub fn passes(step: &Step, slo_ms: u64) -> bool {
    step.scheduled > 0
        && step.served as f64 >= 0.99 * step.scheduled as f64
        && step.p99_us <= slo_ms * 1000
        && step.errors == 0
}

/// Two failing steps in a row end a sweep, as does a rate past the cap.
pub fn stop(passed: &[bool], rate: f64, cap: f64) -> Option<&'static str> {
    if passed.len() >= 2 && !passed[passed.len() - 1] && !passed[passed.len() - 2] {
        Some("two failing steps")
    } else if rate > cap {
        Some("rate cap")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(scheduled: u64, served: u64, errors: u64, p99_ms: u64) -> Step {
        Step { scheduled, served, errors, p99_us: p99_ms * 1000 }
    }

    #[test]
    fn a_step_passes_only_on_all_three() {
        assert!(passes(&step(10_000, 9_900, 0, 100), 100));
        assert!(!passes(&step(10_000, 9_899, 0, 50), 100));
        assert!(!passes(&step(10_000, 10_000, 0, 101), 100));
        assert!(!passes(&step(10_000, 10_000, 1, 5), 100));
        assert!(!passes(&step(0, 0, 0, 0), 100));
    }

    #[test]
    fn a_sweep_stops_after_two_failures_in_a_row() {
        assert_eq!(stop(&[true, false], 100.0, 5e4), None);
        assert_eq!(stop(&[true, false, true, false], 100.0, 5e4), None);
        assert_eq!(stop(&[true, false, false], 100.0, 5e4), Some("two failing steps"));
        assert_eq!(stop(&[true], 6e4, 5e4), Some("rate cap"));
    }
}
