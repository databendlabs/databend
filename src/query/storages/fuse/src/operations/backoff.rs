// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;
use std::time::Instant;

use rand::Rng;

const OCC_DEFAULT_BACKOFF_INIT_DELAY: Duration = Duration::from_millis(5);
const OCC_DEFAULT_BACKOFF_MAX_DELAY: Duration = Duration::from_millis(20 * 1000);
const OCC_DEFAULT_BACKOFF_MAX_ELAPSED: Duration = Duration::from_millis(120 * 1000);
const OCC_BACKOFF_RANDOMIZATION_FACTOR: f64 = 0.5;
const OCC_BACKOFF_MULTIPLIER: f64 = 2.0;

/// Wall-clock deadline-bounded exponential backoff with uniform jitter (`±50%`).
#[derive(Clone, Debug)]
pub struct ExponentialBackoff {
    pub start_time: Instant,
    current_interval: Duration,
    max_interval: Duration,
    max_elapsed_time: Duration,
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        set_backoff(None, None, None)
    }
}

impl ExponentialBackoff {
    pub fn next_backoff(&mut self) -> Option<Duration> {
        let elapsed = self.start_time.elapsed();
        if elapsed > self.max_elapsed_time {
            return None;
        }

        let current_secs = self.current_interval.as_secs_f64();
        let delta = OCC_BACKOFF_RANDOMIZATION_FACTOR * current_secs;
        let min_secs = (current_secs - delta).max(0.0);
        let max_secs = current_secs + delta;
        let jittered_secs = if max_secs > min_secs {
            rand::thread_rng().gen_range(min_secs..=max_secs)
        } else {
            min_secs
        };
        let randomized = Duration::from_secs_f64(jittered_secs);

        let next_secs = current_secs * OCC_BACKOFF_MULTIPLIER;
        self.current_interval =
            Duration::from_secs_f64(next_secs.min(self.max_interval.as_secs_f64()));

        if elapsed.saturating_add(randomized) > self.max_elapsed_time {
            return None;
        }

        Some(randomized)
    }
}

#[inline]
pub fn set_backoff(
    init_retry_delay: Option<Duration>,
    max_retry_delay: Option<Duration>,
    max_retry_elapsed: Option<Duration>,
) -> ExponentialBackoff {
    let init_delay = init_retry_delay.unwrap_or(OCC_DEFAULT_BACKOFF_INIT_DELAY);
    let max_delay = max_retry_delay
        .unwrap_or(OCC_DEFAULT_BACKOFF_MAX_DELAY)
        .max(init_delay);
    let max_elapsed = max_retry_elapsed.unwrap_or(OCC_DEFAULT_BACKOFF_MAX_ELAPSED);

    ExponentialBackoff {
        start_time: Instant::now(),
        current_interval: init_delay,
        max_interval: max_delay,
        max_elapsed_time: max_elapsed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_backoff_grows_with_jitter_and_caps_at_max() {
        let mut b = set_backoff(
            Some(Duration::from_millis(10)),
            Some(Duration::from_millis(25)),
            Some(Duration::from_secs(10)),
        );

        let d1 = b.next_backoff().unwrap();
        assert!(
            d1 >= Duration::from_millis(5) && d1 <= Duration::from_millis(15),
            "first jittered delay {d1:?} outside [5ms, 15ms]"
        );

        let d2 = b.next_backoff().unwrap();
        assert!(
            d2 >= Duration::from_millis(10) && d2 <= Duration::from_millis(30),
            "second jittered delay {d2:?} outside [10ms, 30ms]"
        );

        // Capped at 25ms -> jittered range [12.5ms, 37.5ms].
        let d3 = b.next_backoff().unwrap();
        assert!(
            d3 >= Duration::from_micros(12_499) && d3 <= Duration::from_micros(37_501),
            "capped jittered delay {d3:?} outside [12.5ms, 37.5ms]"
        );
    }

    #[test]
    fn exponential_backoff_stops_when_next_delay_would_exceed_deadline() {
        // Elapsed is < 15ms, but minimum jittered delay is 20ms (0.5 * 40ms),
        // so sleeping would overshoot max_elapsed_time (15ms).
        let mut b = set_backoff(
            Some(Duration::from_millis(40)),
            Some(Duration::from_millis(40)),
            Some(Duration::from_millis(15)),
        );
        assert_eq!(b.next_backoff(), None);
    }

    #[test]
    fn exponential_backoff_expires_after_wall_clock_deadline() {
        let mut b = set_backoff(
            Some(Duration::from_millis(1)),
            Some(Duration::from_millis(1)),
            Some(Duration::from_millis(1)),
        );
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(b.next_backoff(), None);
    }
}
