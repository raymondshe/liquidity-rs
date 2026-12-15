use std::time::{Duration, Instant};

/// Bounded exponential backoff for automatic venue recovery.
///
/// Failures while idle arm a retry deadline and double the next delay up to
/// `max`. Repeated failures during the same outage do not extend the deadline
/// or increase the delay again. Callers poll with [`Self::poll`] on their timer
/// and call [`Self::record_success`] once a venue operation succeeds, which
/// resets the state back to the initial delay.
#[derive(Clone, Debug)]
pub struct RecoveryBackoff {
    initial: Duration,
    max: Duration,
    delay: Duration,
    resume_at: Option<Instant>,
    attempts: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryGate {
    /// No active backoff, or the deadline elapsed and a retry is due.
    Ready { retried: bool },
    /// Still waiting for the current backoff deadline.
    Wait { remaining: Duration },
}

impl RecoveryBackoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        let initial = initial.max(Duration::from_millis(1));
        let max = max.max(initial);
        Self {
            initial,
            max,
            delay: initial,
            resume_at: None,
            attempts: 0,
        }
    }

    pub fn initial(&self) -> Duration {
        self.initial
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn delay(&self) -> Duration {
        self.delay
    }

    pub fn is_waiting(&self) -> bool {
        self.resume_at.is_some()
    }

    /// Returns whether a retry may run at `now`. When an armed deadline
    /// elapses this clears the deadline while preserving the next delay and
    /// attempt count until a success resets them.
    pub fn poll(&mut self, now: Instant) -> RecoveryGate {
        let Some(deadline) = self.resume_at else {
            return RecoveryGate::Ready { retried: false };
        };
        if now >= deadline {
            self.resume_at = None;
            RecoveryGate::Ready { retried: true }
        } else {
            RecoveryGate::Wait {
                remaining: deadline.saturating_duration_since(now),
            }
        }
    }

    /// Records a failed attempt at `now`.
    ///
    /// Returns the armed/remaining backoff and whether this call newly entered
    /// (or extended into) recovery, so callers can avoid duplicate cleanup
    /// work for a burst of rejections from the same requote cycle.
    pub fn record_failure(&mut self, now: Instant) -> (Duration, bool) {
        if let Some(deadline) = self.resume_at {
            return (deadline.saturating_duration_since(now), false);
        }
        let backoff = self.delay;
        self.attempts = self.attempts.saturating_add(1);
        self.resume_at = Some(now + backoff);
        self.delay = self.delay.saturating_mul(2).min(self.max);
        (backoff, true)
    }

    /// Resets all recovery state after a venue operation succeeds.
    pub fn record_success(&mut self) {
        self.delay = self.initial;
        self.resume_at = None;
        self.attempts = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_to_the_cap_and_resets_on_success() {
        let start = Instant::now();
        let mut backoff =
            RecoveryBackoff::new(Duration::from_millis(100), Duration::from_millis(350));
        assert_eq!(backoff.poll(start), RecoveryGate::Ready { retried: false });

        assert_eq!(
            backoff.record_failure(start),
            (Duration::from_millis(100), true)
        );
        assert_eq!(backoff.attempts(), 1);
        assert_eq!(
            backoff.poll(start + Duration::from_millis(50)),
            RecoveryGate::Wait {
                remaining: Duration::from_millis(50)
            }
        );
        // A burst of failures inside one window does not extend the deadline.
        assert_eq!(
            backoff.record_failure(start + Duration::from_millis(50)),
            (Duration::from_millis(50), false)
        );
        assert_eq!(backoff.attempts(), 1);

        assert_eq!(
            backoff.poll(start + Duration::from_millis(100)),
            RecoveryGate::Ready { retried: true }
        );
        assert_eq!(
            backoff.record_failure(start + Duration::from_millis(100)),
            (Duration::from_millis(200), true)
        );
        assert_eq!(backoff.attempts(), 2);
        assert_eq!(
            backoff.poll(start + Duration::from_millis(300)),
            RecoveryGate::Ready { retried: true }
        );
        assert_eq!(
            backoff.record_failure(start + Duration::from_millis(300)),
            (Duration::from_millis(350), true)
        );
        assert_eq!(backoff.attempts(), 3);
        assert_eq!(
            backoff.poll(start + Duration::from_millis(650)),
            RecoveryGate::Ready { retried: true }
        );
        assert_eq!(
            backoff.record_failure(start + Duration::from_millis(650)),
            (Duration::from_millis(350), true)
        );

        backoff.record_success();
        assert_eq!(backoff.attempts(), 0);
        assert_eq!(backoff.delay(), Duration::from_millis(100));
        assert!(!backoff.is_waiting());
        assert_eq!(
            backoff.poll(start + Duration::from_millis(650)),
            RecoveryGate::Ready { retried: false }
        );
    }

    #[test]
    fn backoff_caps_after_many_failures() {
        let start = Instant::now();
        let mut backoff =
            RecoveryBackoff::new(Duration::from_millis(50), Duration::from_millis(120));
        let mut now = start;
        for _ in 0..8 {
            let (delay, fresh) = backoff.record_failure(now);
            assert!(fresh);
            assert!(delay <= Duration::from_millis(120));
            now += delay;
            let _ = backoff.poll(now);
        }
        assert_eq!(backoff.delay(), Duration::from_millis(120));
    }
}
