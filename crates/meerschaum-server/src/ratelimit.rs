//! Per-route-group rate limits (`api:permissions:rate_limits`, new in v5, §7.1): a token bucket
//! per `(route group, client)` that refills `requests` tokens every `seconds`.
//!
//! ```yaml
//! api:
//!   permissions:
//!     rate_limits:
//!       login: {requests: 10, seconds: 60}
//!       '*': {requests: 1000, seconds: 1}
//! ```
//!
//! A limited request gets `429 {"detail": "Rate limit exceeded."}` with `Retry-After`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::config::{RateLimit, ServerConfig};

/// Maximum tracked `(group, client)` buckets before pruning and bounded eviction run.
const MAX_BUCKETS: usize = 16_384;
/// Target size after a hard-cap eviction pass so subsequent requests do not O(N)-scan.
const EVICT_TARGET_BUCKETS: usize = (MAX_BUCKETS * 3) / 4;
/// Minimum interval between opportunistic full-bucket sweeps below the hard cap.
const PRUNE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    last: Instant,
    rate: f64,
    capacity: f64,
}

impl Bucket {
    fn refilled_tokens(&self, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        (self.tokens + elapsed * self.rate).min(self.capacity)
    }

    fn is_full(&self, now: Instant) -> bool {
        self.refilled_tokens(now) >= self.capacity
    }

    /// Seconds until this bucket refills back to full capacity under its own rate.
    fn remaining_refill_seconds(&self, now: Instant) -> f64 {
        let deficit = (self.capacity - self.refilled_tokens(now)).max(0.0);
        if deficit == 0.0 {
            0.0
        } else if self.rate > 0.0 {
            deficit / self.rate
        } else {
            f64::INFINITY
        }
    }
}

#[derive(Debug, Default)]
struct LimiterState {
    buckets: HashMap<(String, String), Bucket>,
    last_prune: Option<Instant>,
}

/// The rate limiter shared by all requests.
#[derive(Debug, Default)]
pub struct RateLimiter {
    state: Mutex<LimiterState>,
}

impl RateLimiter {
    /// A limiter for a configuration.
    pub fn new(_cfg: &ServerConfig) -> RateLimiter {
        RateLimiter::default()
    }

    /// Take one token for `client` in `group`; `Err(retry_after)` when the bucket is empty.
    pub fn check(&self, group: &str, client: &str, limit: RateLimit) -> Result<(), Duration> {
        self.check_at(group, client, limit, Instant::now(), MAX_BUCKETS)
    }

    fn check_at(
        &self,
        group: &str,
        client: &str,
        limit: RateLimit,
        now: Instant,
        max_buckets: usize,
    ) -> Result<(), Duration> {
        let capacity = f64::from(limit.requests);
        let rate = capacity / limit.per.as_secs_f64().max(f64::EPSILON);
        let key = (group.to_string(), client.to_string());
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let cap = max_buckets.max(1);
        let evict_target = if cap == MAX_BUCKETS {
            EVICT_TARGET_BUCKETS
        } else {
            ((cap * 3) / 4).max(1)
        };

        if !state.buckets.contains_key(&key) && state.buckets.len() >= cap {
            // Always evaluate each bucket against its own `(rate, capacity)` so high-rate groups
            // cannot evict throttled low-rate buckets (such as `login`).
            let due_for_sweep = state
                .last_prune
                .is_none_or(|last| now.saturating_duration_since(last) >= PRUNE_INTERVAL);
            if due_for_sweep || state.buckets.len() >= cap {
                state.buckets.retain(|_, b| !b.is_full(now));
                state.last_prune = Some(now);
            }
            if state.buckets.len() >= cap {
                // Evict down to `evict_target` so the next `cap - evict_target` insertions stay
                // O(1), shedding buckets closest to full (least constrained) first and oldest on
                // ties so throttled low-rate buckets remain protected.
                let drop_count = state.buckets.len().saturating_sub(evict_target).max(1);
                let mut scored: Vec<((String, String), f64, Instant)> = state
                    .buckets
                    .iter()
                    .map(|(k, b)| (k.clone(), b.remaining_refill_seconds(now), b.last))
                    .collect();
                let pivot = drop_count.min(scored.len()).saturating_sub(1);
                scored.select_nth_unstable_by(pivot, |a, b| {
                    a.1.total_cmp(&b.1).then_with(|| a.2.cmp(&b.2))
                });
                for (victim, _, _) in scored.into_iter().take(drop_count) {
                    state.buckets.remove(&victim);
                }
            }
        }

        let b = state.buckets.entry(key).or_insert(Bucket {
            tokens: capacity,
            last: now,
            rate,
            capacity,
        });
        let elapsed = now.saturating_duration_since(b.last).as_secs_f64();
        b.rate = rate;
        b.capacity = capacity;
        b.tokens = (b.tokens + elapsed * rate).min(capacity);
        b.last = now;
        if b.tokens >= 1.0 {
            b.tokens -= 1.0;
            Ok(())
        } else {
            let wait = if rate > 0.0 {
                Duration::try_from_secs_f64((1.0 - b.tokens) / rate).unwrap_or(limit.per)
            } else {
                limit.per
            };
            Err(wait)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_per_client() {
        let l = RateLimiter::default();
        let limit = RateLimit {
            requests: 2,
            per: Duration::from_secs(60),
        };
        assert!(l.check("login", "a", limit).is_ok());
        assert!(l.check("login", "a", limit).is_ok());
        assert!(l.check("login", "a", limit).is_err());
        assert!(l.check("login", "b", limit).is_ok());
        assert!(l.check("pipes", "a", limit).is_ok());
    }

    #[test]
    fn high_rate_group_traffic_cannot_evict_throttled_login_bucket_and_map_stays_bounded() {
        let l = RateLimiter::default();
        let login = RateLimit {
            requests: 2,
            per: Duration::from_secs(60),
        };
        let high_rate = RateLimit {
            requests: 1000,
            per: Duration::from_secs(1),
        };
        let t0 = Instant::now();
        // Exhaust `login` for client `attacker`.
        assert!(l.check_at("login", "attacker", login, t0, 64).is_ok());
        assert!(l.check_at("login", "attacker", login, t0, 64).is_ok());
        assert!(l.check_at("login", "attacker", login, t0, 64).is_err());

        // Flood unique clients on the high-rate group shortly afterward (enough to refill
        // high-rate buckets or trigger cap eviction, but nowhere near refilling `login`).
        let t1 = t0 + Duration::from_millis(50);
        for i in 0..200 {
            let client = format!("flood-{i}");
            assert!(l.check_at("*", &client, high_rate, t1, 64).is_ok());
        }
        let len = l.state.lock().unwrap().buckets.len();
        assert!(len <= 64, "bucket map exceeded cap: {len}");

        // Even under simultaneous flood without time passing (none of the high-rate buckets full),
        // the throttled `login` bucket must survive eviction and still reject `attacker`.
        for i in 0..200 {
            let client = format!("burst-{i}");
            assert!(l.check_at("*", &client, high_rate, t1, 64).is_ok());
        }
        let len = l.state.lock().unwrap().buckets.len();
        assert!(len <= 64, "bucket map exceeded cap after burst: {len}");
        assert!(
            l.check_at("login", "attacker", login, t1, 64).is_err(),
            "throttled login bucket must not be evicted by high-rate group traffic"
        );
    }

    #[test]
    fn default_cap_bounds_map_at_16384() {
        let l = RateLimiter::default();
        let limit = RateLimit {
            requests: 10,
            per: Duration::from_secs(60),
        };
        let t0 = Instant::now();
        for i in 0..(MAX_BUCKETS + 500) {
            let client = format!("c-{i}");
            assert!(l.check_at("*", &client, limit, t0, MAX_BUCKETS).is_ok());
        }
        let len = l.state.lock().unwrap().buckets.len();
        assert!(len <= MAX_BUCKETS, "bucket map grew to {len}");
    }
}
