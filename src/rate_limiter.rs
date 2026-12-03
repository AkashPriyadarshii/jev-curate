use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// Adaptive GCRA / next-free-slot rate limiter supporting dual RPS and TPS limits.
///
/// Uses a `std::sync::Mutex` held only for O(1) slot arithmetic (never across `.await`)
/// so concurrent workers queue fairly in FIFO reservation order with zero polling starvation.
#[derive(Clone)]
pub struct RateLimiter {
    state: Arc<Mutex<RateLimiterState>>,
}

struct RateLimiterState {
    base_rps: Option<f64>,
    current_rps: Option<f64>,
    min_rps: Option<f64>,
    next_req_slot: Option<Instant>,

    base_tps: Option<f64>,
    current_tps: Option<f64>,
    min_tps: Option<f64>,
    next_token_slot: Option<Instant>,

    backoff_until: Option<Instant>,
    backoff_epoch: u64,
}

fn sanitize_rate(rate: f64) -> Option<f64> {
    if rate.is_finite() && rate > 0.0 {
        Some(rate)
    } else {
        None
    }
}

fn safe_duration_secs(secs: f64) -> Duration {
    if !secs.is_finite() || secs <= 0.0 {
        Duration::ZERO
    } else {
        Duration::from_secs_f64(secs.min(3600.0))
    }
}

impl RateLimiter {
    /// Creates a rate limiter with `max_req_per_sec` (default 20.0 = 1,200 req/min;
    /// `0.0` or non-positive = uncapped for local mocks) and no token-per-sec limit.
    pub fn new(max_req_per_sec: f64) -> Self {
        Self::with_limits(max_req_per_sec, None)
    }

    /// Creates a rate limiter with dual request-per-second (`rps`, `0.0` = uncapped)
    /// and optional token-per-second (`tps`) limits.
    pub fn with_limits(rps: f64, tps: Option<f64>) -> Self {
        let base_rps = sanitize_rate(rps);
        let min_rps = base_rps.map(|r| (r * 0.1).max(0.25).min(r));

        let base_tps = tps.and_then(sanitize_rate);
        let min_tps = base_tps.map(|t| (t * 0.1).max(1.0).min(t));

        Self {
            state: Arc::new(Mutex::new(RateLimiterState {
                base_rps,
                current_rps: base_rps,
                min_rps,
                next_req_slot: None,
                base_tps,
                current_tps: base_tps,
                min_tps,
                next_token_slot: None,
                backoff_until: None,
                backoff_epoch: 0,
            })),
        }
    }

    /// Acquires a request slot without token accounting (delegates to `acquire_with_tokens(0)`).
    pub async fn acquire(&self) {
        self.acquire_with_tokens(0).await;
    }

    /// Reserves the next free slot satisfying both RPS and TPS constraints (plus any active backoff),
    /// releases the mutex immediately, and sleeps until the reserved slot.
    pub async fn acquire_with_tokens(&self, estimated_tokens: u64) {
        let mut reserved_epoch: Option<u64> = None;

        loop {
            let now = Instant::now();
            let (slot, epoch) = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

                // If we already slept to our reserved slot and no backoff occurred while waiting, proceed.
                if let Some(prev_ep) = reserved_epoch {
                    if prev_ep == state.backoff_epoch {
                        if let Some(b) = state.backoff_until {
                            if now >= b {
                                state.backoff_until = None;
                            }
                        }
                        return;
                    }
                }

                let base_floor = match state.backoff_until {
                    Some(b) if b > now => b,
                    Some(_) => {
                        state.backoff_until = None;
                        now
                    }
                    None => now,
                };

                let req_interval = state
                    .current_rps
                    .map(|r| safe_duration_secs(1.0 / r))
                    .unwrap_or(Duration::ZERO);
                let req_slot = if state.current_rps.is_some() {
                    state
                        .next_req_slot
                        .map_or(base_floor, |s| s.max(base_floor))
                } else {
                    base_floor
                };

                let tok_interval = if estimated_tokens > 0 {
                    state
                        .current_tps
                        .map(|t| safe_duration_secs(estimated_tokens as f64 / t))
                        .unwrap_or(Duration::ZERO)
                } else {
                    Duration::ZERO
                };
                let tok_slot = if estimated_tokens > 0 && state.current_tps.is_some() {
                    state
                        .next_token_slot
                        .map_or(base_floor, |s| s.max(base_floor))
                } else {
                    base_floor
                };

                let slot = req_slot.max(tok_slot);

                if state.current_rps.is_some() {
                    let next = slot.checked_add(req_interval).unwrap_or(slot);
                    state.next_req_slot = Some(next);
                } else {
                    state.next_req_slot = Some(base_floor);
                }

                if estimated_tokens > 0 && state.current_tps.is_some() {
                    let next = slot.checked_add(tok_interval).unwrap_or(slot);
                    state.next_token_slot = Some(next);
                }

                (slot, state.backoff_epoch)
            };

            if slot <= now {
                return;
            }
            reserved_epoch = Some(epoch);
            sleep_until(slot).await;
        }
    }

    /// Registers an HTTP 429/5xx backoff: pushes `next_slot` past `backoff_until` to prevent
    /// thundering-herd bursts on recovery, and applies AIMD multiplicative rate decrease.
    pub async fn trigger_backoff(&self, delay: Option<Duration>) {
        let now = Instant::now();
        let d = delay
            .unwrap_or_else(|| Duration::from_millis(1500))
            .min(Duration::from_secs(60));
        let target = now.checked_add(d).unwrap_or(now);

        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let backoff_until = state
            .backoff_until
            .map_or(target, |existing| existing.max(target));
        state.backoff_until = Some(backoff_until);
        state.backoff_epoch = state.backoff_epoch.wrapping_add(1);

        // Advance both cursors past backoff_until so waiting tasks stagger smoothly on recovery.
        state.next_req_slot = Some(
            state
                .next_req_slot
                .map_or(backoff_until, |s| s.max(backoff_until)),
        );
        state.next_token_slot = Some(
            state
                .next_token_slot
                .map_or(backoff_until, |s| s.max(backoff_until)),
        );

        // AIMD multiplicative decrease.
        if let (Some(curr), Some(min_r)) = (state.current_rps, state.min_rps) {
            state.current_rps = Some((curr * 0.5).max(min_r));
        }
        if let (Some(curr), Some(min_t)) = (state.current_tps, state.min_tps) {
            state.current_tps = Some((curr * 0.5).max(min_t));
        }
    }

    /// Legacy compat: seconds-based backoff trigger.
    pub async fn trigger_backoff_secs(&self, secs: Option<u64>) {
        self.trigger_backoff(secs.map(Duration::from_secs)).await;
    }

    /// Records a successful request for AIMD gradual additive recovery toward configured limits.
    pub fn record_success(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let (Some(curr), Some(base)) = (state.current_rps, state.base_rps) {
            if curr < base {
                let step = (base * 0.05).max(0.05);
                state.current_rps = Some((curr + step).min(base));
            }
        }
        if let (Some(curr), Some(base)) = (state.current_tps, state.base_tps) {
            if curr < base {
                let step = (base * 0.05).max(1.0);
                state.current_tps = Some((curr + step).min(base));
            }
        }
    }

    /// Returns the effective current RPS (or `None` if uncapped).
    pub fn current_rps(&self) -> Option<f64> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_rps
    }

    /// Returns the effective current TPS (or `None` if uncapped).
    pub fn current_tps(&self) -> Option<f64> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_tps
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex as StdMutex};

    #[tokio::test]
    async fn test_rate_limiter_acquires_tokens() {
        let limiter = RateLimiter::new(10.0);
        limiter.acquire().await;
        limiter.acquire().await;
    }

    #[tokio::test]
    async fn test_uncapped_limiter_does_not_block() {
        let limiter = RateLimiter::with_limits(0.0, None);
        assert_eq!(limiter.current_rps(), None);
        assert_eq!(limiter.current_tps(), None);

        let start = std::time::Instant::now();
        for _ in 0..50 {
            limiter.acquire_with_tokens(10_000).await;
        }
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "Uncapped limiter should complete immediately"
        );
    }

    #[tokio::test]
    async fn test_concurrent_tasks_queue_fairly_without_burst_starvation() {
        // 40 req/s => 25ms slot spacing. 16 concurrent tasks => ~375ms expected total,
        // bounded well below multi-second tail starvation.
        let limiter = RateLimiter::new(40.0);
        let completion_times: Arc<StdMutex<Vec<(usize, Duration)>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let t0 = std::time::Instant::now();

        let mut handles = Vec::new();
        for id in 0..16 {
            let lim = limiter.clone();
            let times = completion_times.clone();
            handles.push(tokio::spawn(async move {
                lim.acquire().await;
                let elapsed = t0.elapsed();
                times.lock().unwrap().push((id, elapsed));
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        let mut recorded = completion_times.lock().unwrap().clone();
        assert_eq!(recorded.len(), 16);
        recorded.sort_by_key(|&(_, d)| d);

        let total = recorded.last().unwrap().1;
        // 15 intervals * 25ms = 375ms minimum pacing (allow modest OS timer slack)
        assert!(
            total >= Duration::from_millis(320),
            "Tasks bursted instead of pacing smoothly: total={:?}",
            total
        );
        // Zero tail-latency starvation (old polling loop hit 4,590ms p95)
        assert!(
            total < Duration::from_millis(1500),
            "Tail latency starvation detected: total={:?}",
            total
        );

        // First slot executes promptly, not stalled behind later slots
        assert!(
            recorded[0].1 < Duration::from_millis(100),
            "First task took too long: {:?}",
            recorded[0].1
        );
    }

    #[tokio::test]
    async fn test_reserved_slots_pace_fairly_without_burst() {
        let lim_fast = RateLimiter::new(100.0); // 10ms slot spacing
        let times = Arc::new(StdMutex::new(Vec::new()));
        let start = std::time::Instant::now();

        let mut handles = Vec::new();
        for _ in 0..10 {
            let lim = lim_fast.clone();
            let times_c = times.clone();
            handles.push(tokio::spawn(async move {
                lim.acquire().await;
                times_c.lock().unwrap().push(start.elapsed());
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let mut got = times.lock().unwrap().clone();
        got.sort();
        assert_eq!(got.len(), 10);
        // 9 intervals at 10ms = 90ms; verify they paced rather than all firing at t=0
        assert!(
            got[9] >= Duration::from_millis(75),
            "Tasks bursted without pacing: {:?}",
            got
        );
    }

    #[tokio::test]
    async fn test_trigger_backoff_prevents_immediate_burst_on_recovery() {
        let limiter = RateLimiter::new(20.0); // 50ms interval
        assert_eq!(limiter.current_rps(), Some(20.0));

        // First call succeeds immediately and sets next_req_slot = t0 + 50ms
        limiter.acquire().await;

        let t0 = std::time::Instant::now();
        let lim_pre = limiter.clone();
        let pre_queued = tokio::spawn(async move {
            lim_pre.acquire().await;
            t0.elapsed()
        });

        // Wait briefly so `pre_queued` reserves its 50ms slot and starts sleeping before backoff triggers.
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Trigger a 200ms backoff (halves 20 rps -> 10 rps, i.e. 100ms spacing!)
        limiter
            .trigger_backoff(Some(Duration::from_millis(200)))
            .await;
        assert_eq!(limiter.current_rps(), Some(10.0));

        // Verify next_req_slot was pushed past backoff_until
        {
            let st = limiter.state.lock().unwrap();
            let backoff = st.backoff_until.expect("backoff_until set");
            let next_slot = st.next_req_slot.expect("next_req_slot set");
            assert!(
                next_slot >= backoff,
                "next_req_slot must advance past backoff_until"
            );
        }

        // Spawn 3 more tasks during the backoff window
        let mut post_handles = Vec::new();
        for _ in 0..3 {
            let lim = limiter.clone();
            post_handles.push(tokio::spawn(async move {
                lim.acquire().await;
                t0.elapsed()
            }));
        }

        let mut all_times = vec![pre_queued.await.unwrap()];
        for h in post_handles {
            all_times.push(h.await.unwrap());
        }
        all_times.sort();

        // None may fire before ~200ms backoff expires (allow 25ms OS timer tolerance),
        // and spread from first to last recovery (4 tasks => 3 * 100ms = 300ms) proves no immediate burst!
        assert!(
            all_times[0] >= Duration::from_millis(180),
            "Task fired before backoff expired: {:?}",
            all_times
        );
        let recovery_spread = all_times[3].saturating_sub(all_times[0]);
        assert!(
            recovery_spread >= Duration::from_millis(240),
            "Immediate burst on recovery! spread={:?}, times={:?}",
            recovery_spread,
            all_times
        );
    }

    #[tokio::test]
    async fn test_aimd_decrease_and_additive_recovery() {
        let limiter = RateLimiter::with_limits(20.0, Some(10_000.0));
        limiter
            .trigger_backoff(Some(Duration::from_millis(100)))
            .await;
        assert_eq!(limiter.current_rps(), Some(10.0));
        assert_eq!(limiter.current_tps(), Some(5_000.0));

        // Second backoff halves again
        limiter
            .trigger_backoff(Some(Duration::from_millis(100)))
            .await;
        assert_eq!(limiter.current_rps(), Some(5.0));
        assert_eq!(limiter.current_tps(), Some(2_500.0));

        // Successes gradually recover (+5% of base per success)
        for _ in 0..10 {
            limiter.record_success();
        }
        let rps_mid = limiter.current_rps().unwrap();
        assert!(rps_mid > 5.0 && rps_mid < 20.0);

        for _ in 0..30 {
            limiter.record_success();
        }
        assert_eq!(limiter.current_rps(), Some(20.0));
        assert_eq!(limiter.current_tps(), Some(10_000.0));
    }

    #[tokio::test]
    async fn test_dual_rps_and_tps_enforces_token_ceiling() {
        // High RPS (200/s => 5ms) but tight TPS (5000 tokens/s => 1000 tok = 200ms)
        let limiter = RateLimiter::with_limits(200.0, Some(5000.0));
        let t0 = std::time::Instant::now();

        limiter.acquire_with_tokens(1000).await; // fires at ~0ms, next_token_slot = +200ms
        assert!(t0.elapsed() < Duration::from_millis(80));

        limiter.acquire_with_tokens(1000).await; // fires at ~200ms, next_token_slot = +400ms
        assert!(
            t0.elapsed() >= Duration::from_millis(170),
            "2nd call did not respect TPS ceiling: {:?}",
            t0.elapsed()
        );

        limiter.acquire_with_tokens(500).await; // fires at ~400ms
        assert!(
            t0.elapsed() >= Duration::from_millis(360),
            "3rd call did not respect TPS ceiling: {:?}",
            t0.elapsed()
        );
    }
}
