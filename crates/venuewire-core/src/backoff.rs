//! Delays between reconnect attempts: doubling up to a maximum, with jitter so
//! that many clients do not all reconnect at the same moment.

use std::time::Duration;

/// Exponential backoff with "equal jitter": each delay is between half and all
/// of `base * 2^attempts`, capped at `max`.
#[derive(Debug, Clone)]
pub struct Backoff {
    base: Duration,
    max: Duration,
    attempts: u32,
    jitter: bool,
    rng: fastrand::Rng,
}

impl Backoff {
    /// Delays that start near `base` and grow to at most `max`.
    pub fn new(base: Duration, max: Duration) -> Self {
        Self { base, max, attempts: 0, jitter: true, rng: fastrand::Rng::new() }
    }

    /// Exact delays, without jitter: `base`, `2 * base`, `4 * base`, ... up to `max`.
    pub fn without_jitter(mut self) -> Self {
        self.jitter = false;
        self
    }

    /// Jitter from a fixed seed, so that tests get the same delays every run.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.rng = fastrand::Rng::with_seed(seed);
        self
    }

    /// The delay before the next attempt. Each call counts one attempt.
    pub fn next_delay(&mut self) -> Duration {
        let shift = self.attempts.min(32);
        self.attempts = self.attempts.saturating_add(1);
        let base = u64::try_from(self.base.as_millis()).unwrap_or(u64::MAX);
        let max = u64::try_from(self.max.as_millis()).unwrap_or(u64::MAX);
        let delay = base.saturating_mul(1u64 << shift).min(max);
        if !self.jitter || delay < 2 {
            return Duration::from_millis(delay);
        }
        let half = delay / 2;
        Duration::from_millis(half + self.rng.u64(0..=delay - half))
    }

    /// Start again from `base`, such as after a connection that stayed up.
    pub fn reset(&mut self) {
        self.attempts = 0;
    }

    /// The attempts counted since the last reset.
    pub fn attempts(&self) -> u32 {
        self.attempts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(backoff: &mut Backoff) -> u64 {
        backoff.next_delay().as_secs()
    }

    #[test]
    fn doubles_up_to_the_maximum_and_resets() {
        let mut backoff =
            Backoff::new(Duration::from_secs(1), Duration::from_secs(5)).without_jitter();
        let delays: Vec<_> = (0..5).map(|_| secs(&mut backoff)).collect();
        assert_eq!(delays, [1, 2, 4, 5, 5]);
        assert_eq!(backoff.attempts(), 5);

        backoff.reset();
        assert_eq!(secs(&mut backoff), 1);
    }

    #[test]
    fn jitter_stays_between_half_and_all_of_the_delay() {
        let mut backoff =
            Backoff::new(Duration::from_millis(1000), Duration::from_secs(60)).with_seed(7);
        for attempt in 0..8u32 {
            let full = (1000u64 << attempt).min(60_000);
            let delay = u64::try_from(backoff.next_delay().as_millis()).unwrap();
            assert!((full / 2..=full).contains(&delay), "{delay} not in {}..={full}", full / 2);
        }
    }

    #[test]
    fn never_overflows() {
        let mut backoff =
            Backoff::new(Duration::from_secs(u64::MAX / 1000), Duration::MAX).without_jitter();
        for _ in 0..100 {
            backoff.next_delay();
        }
        assert_eq!(backoff.attempts(), 100);
    }
}
