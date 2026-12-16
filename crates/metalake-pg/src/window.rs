//! How long a caller outlasts a Postgres that does not answer, as while a managed one fails over.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::{Duration, Instant};

/// The first wait between two tries, doubled at each one up to [`LONGEST`].
const FIRST: Duration = Duration::from_millis(50);
const LONGEST: Duration = Duration::from_secs(2);

/// The time a call has to be tried again after Postgres stopped answering: it starts at the first failure, so that a
/// call that ran for long before it has the whole of it.
#[derive(Debug)]
pub struct Window {
    length: Duration,
    ends: Option<Instant>,
    pause: Duration,
}

impl Window {
    pub fn new(length: Duration) -> Self {
        Self {
            length,
            ends: None,
            pause: FIRST,
        }
    }

    /// What is left of it: all of it until something fails.
    pub fn left(&self) -> Duration {
        match self.ends {
            None => self.length,
            Some(ends) => ends.saturating_duration_since(Instant::now()),
        }
    }

    /// Whether a call whose connection was lost is tried again: once whatever the window, since one connection may be
    /// cut with its server up; then as [`Window::wait`] says. That first try waits too, for the pool to see which of
    /// its connections closed.
    pub async fn again(&mut self) -> bool {
        if self.ends.is_none() {
            self.ends = Some(Instant::now() + self.length);
            tokio::time::sleep(spread(FIRST)).await;
            return true;
        }
        self.wait().await
    }

    /// Waits before the next try, and answers whether there is one: not once the window would be over.
    pub async fn wait(&mut self) -> bool {
        let now = Instant::now();
        let ends = *self.ends.get_or_insert(now + self.length);
        let pause = spread(self.pause);
        if now + pause >= ends {
            return false;
        }
        tokio::time::sleep(pause).await;
        self.pause = (self.pause * 2).min(LONGEST);
        true
    }
}

/// Between half of `pause` and all of it, at random: the clients a failover cut off do not come back all at once.
fn spread(pause: Duration) -> Duration {
    let random = RandomState::new().build_hasher().finish();
    pause.mul_f64(0.5 + 0.5 * (random as f64 / u64::MAX as f64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_window_of_nothing_has_no_second_try() {
        assert!(!Window::new(Duration::ZERO).wait().await);
    }

    #[tokio::test]
    async fn a_lost_connection_has_a_second_try_whatever_the_window() {
        let mut window = Window::new(Duration::ZERO);
        assert!(window.again().await);
        assert!(!window.again().await);
    }

    #[tokio::test]
    async fn a_window_starts_at_the_first_failure_and_ends() {
        let mut window = Window::new(Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(window.left(), Duration::from_millis(300));
        let from = Instant::now();
        let mut tries = 0;
        while window.wait().await {
            tries += 1;
        }
        assert!(
            tries >= 2 && from.elapsed() < Duration::from_millis(300),
            "{tries} tries"
        );
    }

    #[test]
    fn a_pause_is_spread_over_its_second_half() {
        for _ in 0..100 {
            let pause = spread(LONGEST);
            assert!(pause >= LONGEST / 2 && pause <= LONGEST, "{pause:?}");
        }
    }
}
