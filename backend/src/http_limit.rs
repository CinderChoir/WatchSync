//! Per-IP rate limiting for the plain HTTP routes. The WebSocket path has its
//! own per-connection token buckets; the HTTP routes (room creation, and the
//! resolver-backed resolve/subtitles endpoints that each kick off a heavy yt-dlp
//! extraction) had none, so an unauthenticated loop could exhaust the resolver
//! for everyone. This is a small in-memory keyed limiter, sized so a legitimate
//! (even NAT-shared) client is never affected while trivial floods are refused.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::rate_limit::TokenBucket;
use crate::ws::SharedState;

/// Forget keys untouched for this long. The privacy policy promises that IP
/// addresses are gone at most ten minutes after the last request, so this plus
/// SWEEP_INTERVAL has to stay within that.
const IDLE_TTL: Duration = Duration::from_secs(9 * 60);
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);
/// Hard cap on tracked IPs; a sweep of idle entries runs before this is exceeded.
const MAX_ENTRIES: usize = 100_000;

pub struct IpRateLimiter {
    inner: Mutex<HashMap<String, (TokenBucket, Instant)>>,
    capacity: f64,
    refill_per_sec: f64,
}

impl IpRateLimiter {
    pub fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            capacity: capacity.max(1.0),
            refill_per_sec: refill_per_sec.max(0.0),
        }
    }

    /// Drop every key not used within `max_idle`.
    async fn forget_idle(&self, max_idle: Duration) {
        let now = Instant::now();
        self.inner.lock().await.retain(|_, (_, last)| now.duration_since(*last) < max_idle);
    }

    /// Spend one token for `key` (a client IP). `true` when the action is allowed.
    pub async fn allow(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut map = self.inner.lock().await;
        if map.len() >= MAX_ENTRIES {
            map.retain(|_, (_, last)| now.duration_since(*last) < IDLE_TTL);
        }
        let entry = map
            .entry(key.to_string())
            .or_insert_with(|| (TokenBucket::new(self.capacity, self.refill_per_sec), now));
        entry.1 = now;
        entry.0.take(1.0)
    }
}

/// Expire idle keys in every limiter. This used to happen only once a map held
/// 100,000 entries, which in practice kept each visitor's IP until a restart.
pub fn spawn_sweep(state: SharedState) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(SWEEP_INTERVAL).await;
            for limiter in
                [&state.room_limiter, &state.resolve_limiter, &state.auth_limiter, &state.login_limiter]
            {
                limiter.forget_idle(IDLE_TTL).await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn idle_addresses_are_forgotten() {
        let limiter = IpRateLimiter::new(1.0, 0.0);
        assert!(limiter.allow("203.0.113.7").await);
        assert!(!limiter.allow("203.0.113.7").await, "bucket spent");
        limiter.forget_idle(IDLE_TTL).await;
        assert_eq!(limiter.inner.lock().await.len(), 1, "still in use");
        limiter.forget_idle(Duration::ZERO).await;
        assert!(limiter.inner.lock().await.is_empty());
    }

    #[test]
    fn expiry_keeps_the_privacy_promise() {
        assert!(IDLE_TTL + SWEEP_INTERVAL <= Duration::from_secs(600));
    }
}
