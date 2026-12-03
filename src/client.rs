use crate::presets::JevQuestionConfig;
use crate::rate_limiter::RateLimiter;
use anyhow::{Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time::Instant;

static JITTER_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Generates per-call jitter mixing wall-clock subsecond nanoseconds with an atomic
/// sequence counter so concurrent workers waking on the same tick never collide.
fn rand_jitter() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let seq = JITTER_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut x = nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Shared exponential retry delay with per-task jitter (500ms * 2^(attempt-1) + [0..250)ms, cap 5s).
fn compute_retry_delay(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(10);
    let base = 500u64.saturating_mul(1u64 << shift);
    let jitter = rand_jitter() % 250;
    Duration::from_millis(base.saturating_add(jitter).min(5_000))
}

fn month_from_abbrev(mon: &str) -> Option<u32> {
    if mon.eq_ignore_ascii_case("Jan") {
        Some(1)
    } else if mon.eq_ignore_ascii_case("Feb") {
        Some(2)
    } else if mon.eq_ignore_ascii_case("Mar") {
        Some(3)
    } else if mon.eq_ignore_ascii_case("Apr") {
        Some(4)
    } else if mon.eq_ignore_ascii_case("May") {
        Some(5)
    } else if mon.eq_ignore_ascii_case("Jun") {
        Some(6)
    } else if mon.eq_ignore_ascii_case("Jul") {
        Some(7)
    } else if mon.eq_ignore_ascii_case("Aug") {
        Some(8)
    } else if mon.eq_ignore_ascii_case("Sep") {
        Some(9)
    } else if mon.eq_ignore_ascii_case("Oct") {
        Some(10)
    } else if mon.eq_ignore_ascii_case("Nov") {
        Some(11)
    } else if mon.eq_ignore_ascii_case("Dec") {
        Some(12)
    } else {
        None
    }
}

fn days_from_civil(y: i64, m: u32, d: u32) -> Option<i64> {
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let is_leap = (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0);
    let max_day = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => return None,
    };
    if d > max_day {
        return None;
    }
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m_adj = m as i64 + if m > 2 { -3 } else { 9 };
    let doy = (153 * m_adj + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn parse_hms(s: &str) -> Option<(u64, u64, u64)> {
    let mut it = s.split(':');
    let h: u64 = it.next()?.parse().ok()?;
    let m: u64 = it.next()?.parse().ok()?;
    let sec: u64 = it.next()?.parse().ok()?;
    if it.next().is_some() || h >= 24 || m >= 60 || sec > 60 {
        return None;
    }
    Some((h, m, sec.min(59)))
}

/// Parses an RFC 9110 HTTP-date (IMF-fixdate, RFC 850, or ANSI C asctime) into a UTC `SystemTime`.
fn parse_http_date(raw: &str) -> Option<SystemTime> {
    let s = raw.trim();
    let (year, month, day, hms) = if let Some((weekday, rest)) = s.split_once(',') {
        if weekday.trim().is_empty() {
            return None;
        }
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.len() == 5 && parts[4].eq_ignore_ascii_case("GMT") {
            // IMF-fixdate: "21 Oct 2015 07:28:00 GMT"
            let d: u32 = parts[0].parse().ok()?;
            let m = month_from_abbrev(parts[1])?;
            let y: i64 = parts[2].parse().ok()?;
            (y, m, d, parts[3])
        } else if parts.len() == 3 && parts[2].eq_ignore_ascii_case("GMT") {
            // RFC 850: "06-Nov-94 08:49:37 GMT"
            let mut date_it = parts[0].split('-');
            let d: u32 = date_it.next()?.parse().ok()?;
            let m = month_from_abbrev(date_it.next()?)?;
            let yy: i64 = date_it.next()?.parse().ok()?;
            if date_it.next().is_some() || !(0..=99).contains(&yy) {
                return None;
            }
            let y = if yy >= 70 { 1900 + yy } else { 2000 + yy };
            (y, m, d, parts[1])
        } else {
            return None;
        }
    } else {
        // ANSI C asctime: "Sun Nov  6 08:49:37 1994"
        let parts: Vec<&str> = s.split_whitespace().collect();
        if parts.len() != 5 {
            return None;
        }
        let m = month_from_abbrev(parts[1])?;
        let d: u32 = parts[2].parse().ok()?;
        let y: i64 = parts[4].parse().ok()?;
        (y, m, d, parts[3])
    };

    let (hour, min, sec) = parse_hms(hms)?;
    let days = days_from_civil(year, month, day)?;
    let secs = days * 86_400 + (hour * 3600 + min * 60 + sec) as i64;
    if secs < 0 {
        return None;
    }
    Some(UNIX_EPOCH + Duration::from_secs(secs as u64))
}

fn parse_retry_delay_from_str(s: &str, now: SystemTime) -> Option<Duration> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(v) = trimmed.parse::<f64>() {
        if v.is_finite() && v >= 0.0 {
            let ms = (v * 1000.0).min(60_000.0) as u64;
            return Some(Duration::from_millis(ms));
        }
        return None;
    }
    if let Some(target) = parse_http_date(trimmed) {
        let dur = target.duration_since(now).unwrap_or(Duration::ZERO);
        return Some(dur.min(Duration::from_secs(60)));
    }
    None
}

fn parse_retry_delay_secs(s: &str) -> Option<Duration> {
    parse_retry_delay_from_str(s, SystemTime::now())
}

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    bare.parse::<IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

fn truncate_error_body(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut cut = max_bytes;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}...(truncated)", &s[..cut])
}

/// Typed client errors enabling callers to distinguish fatal vs. transient failures.
#[derive(Debug, Clone, thiserror::Error)]
pub enum JevClientError {
    #[error("Authentication failed (HTTP {status}): {message}")]
    FatalAuth { status: u16, message: String },

    #[error("Billing/quota failure (HTTP {status}): {message}")]
    FatalBilling { status: u16, message: String },

    #[error("Validation error (HTTP {status}): {message}")]
    FatalValidation { status: u16, message: String },

    #[error("Transient API error{}: {message}", status.map(|s| format!(" (HTTP {})", s)).unwrap_or_default())]
    Transient {
        status: Option<u16>,
        message: String,
    },

    #[error("Transport error: {message}")]
    Transport { message: String },

    #[error("Request cancelled")]
    Cancelled,
}

impl JevClientError {
    /// Returns true if the error is non-retryable and should not be retried.
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Self::FatalAuth { .. }
                | Self::FatalBilling { .. }
                | Self::FatalValidation { .. }
                | Self::Cancelled
        )
    }
}

/// Detailed evaluation output returned by `JevClient::evaluate_detailed` and `evaluate_cancellable`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JevEvalOutput {
    pub answers: HashMap<String, JevQuestionResult>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub model: String,
}

/// Result for an individual question returned by Jev.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JevQuestionResult {
    #[serde(default)]
    pub noul: Option<f64>,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub choice: Option<String>,
    #[serde(default)]
    pub confidence: Option<f64>,
    #[serde(default)]
    pub probabilities: Option<HashMap<String, f64>>,
}

/// Request payload sent to TypeSafe AI System One endpoint.
#[derive(Debug, Serialize)]
struct JevRequest<'a> {
    model: &'a str,
    state: serde_json::Value,
    questions: &'a HashMap<String, JevQuestionConfig>,
}

#[derive(Debug, Deserialize)]
struct JevUsage {
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
}

/// Response payload received from TypeSafe AI.
#[derive(Debug, Deserialize)]
struct JevResponse {
    answers: HashMap<String, JevQuestionResult>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    usage: Option<JevUsage>,
    #[serde(default)]
    model: Option<String>,
}

struct CircuitBreakerState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
    half_open_probe_in_flight: bool,
}

struct CircuitBreaker {
    failure_threshold: u32,
    cooldown: Duration,
    state: Mutex<CircuitBreakerState>,
}

impl CircuitBreaker {
    fn new(failure_threshold: u32, cooldown: Duration) -> Self {
        Self {
            failure_threshold,
            cooldown,
            state: Mutex::new(CircuitBreakerState {
                consecutive_failures: 0,
                open_until: None,
                half_open_probe_in_flight: false,
            }),
        }
    }

    fn try_acquire(self: &Arc<Self>) -> std::result::Result<ProbeGuard, JevClientError> {
        if self.failure_threshold == 0 {
            return Ok(ProbeGuard {
                cb: Arc::clone(self),
                is_probe: false,
                completed: true,
            });
        }

        let now = Instant::now();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(until) = st.open_until {
            if now < until {
                return Err(JevClientError::Transient {
                    status: None,
                    message: "Circuit breaker open after consecutive failures".to_string(),
                });
            }
            if st.half_open_probe_in_flight {
                return Err(JevClientError::Transient {
                    status: None,
                    message: "Circuit breaker half-open; recovery probe already in flight"
                        .to_string(),
                });
            }
            st.half_open_probe_in_flight = true;
            return Ok(ProbeGuard {
                cb: Arc::clone(self),
                is_probe: true,
                completed: false,
            });
        }

        Ok(ProbeGuard {
            cb: Arc::clone(self),
            is_probe: false,
            completed: false,
        })
    }

    fn record_success(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.consecutive_failures = 0;
        st.open_until = None;
        st.half_open_probe_in_flight = false;
    }

    fn record_failure(&self) {
        if self.failure_threshold == 0 {
            return;
        }
        let now = Instant::now();
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.half_open_probe_in_flight = false;
        st.consecutive_failures = st.consecutive_failures.saturating_add(1);
        if st.consecutive_failures >= self.failure_threshold {
            st.open_until = Some(now.checked_add(self.cooldown).unwrap_or(now));
        }
    }

    fn release_probe(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.half_open_probe_in_flight = false;
    }
}

struct ProbeGuard {
    cb: Arc<CircuitBreaker>,
    is_probe: bool,
    completed: bool,
}

impl ProbeGuard {
    fn record_success(mut self) {
        self.completed = true;
        self.cb.record_success();
    }

    fn record_failure(mut self) {
        self.completed = true;
        self.cb.record_failure();
    }
}

impl Drop for ProbeGuard {
    fn drop(&mut self) {
        if self.is_probe && !self.completed {
            self.cb.release_probe();
        }
    }
}

async fn wait_for_single_cancel(rx: &mut Option<watch::Receiver<bool>>) {
    match rx {
        Some(r) => {
            if *r.borrow() {
                return;
            }
            loop {
                if r.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
                if *r.borrow() {
                    return;
                }
            }
        }
        None => std::future::pending::<()>().await,
    }
}

async fn wait_for_any_cancel(
    rx1: &mut Option<watch::Receiver<bool>>,
    rx2: &mut Option<watch::Receiver<bool>>,
) {
    tokio::select! {
        _ = wait_for_single_cancel(rx1) => {}
        _ = wait_for_single_cancel(rx2) => {}
    }
}

fn is_already_cancelled(
    rx1: &Option<watch::Receiver<bool>>,
    rx2: &Option<watch::Receiver<bool>>,
) -> bool {
    let c1 = rx1.as_ref().is_some_and(|r| *r.borrow());
    let c2 = rx2.as_ref().is_some_and(|r| *r.borrow());
    c1 || c2
}

/// TypeSafe AI System One Client with speculative fan-out batching.
#[derive(Clone)]
pub struct JevClient {
    http: Client,
    api_key: String,
    endpoint: String,
    send_auth: bool,
    allow_custom_endpoint_auth: bool,
    rate_limiter: RateLimiter,
    model: String,
    cancel_rx: Option<watch::Receiver<bool>>,
    circuit_breaker: Arc<CircuitBreaker>,
}

impl JevClient {
    pub fn new(api_key: String) -> Self {
        Self::new_with_model(api_key, "jev-latest".to_string())
    }

    pub fn new_with_model(api_key: String, model: String) -> Self {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(90))
            .build()
            .unwrap_or_else(|_| Client::new());

        Self {
            http,
            api_key,
            endpoint: "https://api.typesafe.ai/v1/systemone".to_string(),
            send_auth: true,
            allow_custom_endpoint_auth: false,
            rate_limiter: RateLimiter::new(20.0), // 1,200 req/min
            model,
            cancel_rx: None,
            circuit_breaker: Arc::new(CircuitBreaker::new(5, Duration::from_secs(15))),
        }
    }

    fn recompute_send_auth(&mut self) {
        self.send_auth = if self.allow_custom_endpoint_auth {
            true
        } else if let Ok(parsed) = reqwest::Url::parse(&self.endpoint) {
            let host = parsed.host_str().unwrap_or("");
            host.eq_ignore_ascii_case("api.typesafe.ai") || is_loopback_host(host)
        } else {
            false
        };
    }

    /// Overrides the endpoint (used for proxies or in-process offline mock tests).
    /// Rejects unparseable URLs and non-HTTPS endpoints unless the host is loopback
    /// (`localhost`, `127.0.0.1`, `::1`, `[::1]`). Never panics.
    pub fn with_endpoint(mut self, endpoint: String) -> Result<Self> {
        let parsed = reqwest::Url::parse(&endpoint)
            .with_context(|| format!("Invalid endpoint URL '{}'", endpoint))?;

        let host = parsed.host_str().unwrap_or("");
        if host.is_empty() {
            anyhow::bail!("Invalid endpoint URL '{}': missing host", endpoint);
        }

        let scheme = parsed.scheme();
        if scheme == "https" {
            // Allowed
        } else if scheme == "http" {
            if !is_loopback_host(host) {
                anyhow::bail!(
                    "Refusing non-HTTPS endpoint '{}' (only https:// or loopback localhost/127.0.0.1/[::1] allowed)",
                    endpoint
                );
            }
        } else {
            anyhow::bail!(
                "Refusing unsupported scheme '{}' in endpoint '{}' (only https:// or loopback http:// allowed)",
                scheme,
                endpoint
            );
        }

        self.endpoint = endpoint;
        self.recompute_send_auth();
        Ok(self)
    }

    /// Explicitly allows or disallows sending `Authorization: Bearer` to custom third-party
    /// non-loopback endpoints. Disabled by default to prevent credential leakage.
    pub fn with_allow_custom_endpoint_auth(mut self, allow: bool) -> Self {
        self.allow_custom_endpoint_auth = allow;
        self.recompute_send_auth();
        self
    }

    /// Returns whether this client will attach the `Authorization: Bearer` header for its endpoint.
    pub fn sends_auth(&self) -> bool {
        self.send_auth
    }

    pub fn with_model(mut self, model: String) -> Self {
        self.model = model;
        self
    }

    /// Configures dual request-per-second (`rps`, `0.0` = uncapped) and optional token-per-second (`tps`) limits.
    pub fn with_rate_limits(mut self, rps: f64, tps: Option<f64>) -> Self {
        self.rate_limiter = RateLimiter::with_limits(rps, tps);
        self
    }

    /// Attaches a watch-channel cancellation signal honored across rate-limit waits, retries, and HTTP calls.
    pub fn with_cancellation(mut self, cancel: watch::Receiver<bool>) -> Self {
        self.cancel_rx = Some(cancel);
        self
    }

    /// Configures the consecutive-failure circuit breaker (`0` threshold disables the breaker).
    pub fn with_circuit_breaker(mut self, failure_threshold: u32, cooldown: Duration) -> Self {
        self.circuit_breaker = Arc::new(CircuitBreaker::new(failure_threshold, cooldown));
        self
    }

    fn parse_retry_delay(res: &reqwest::Response) -> Option<Duration> {
        if let Some(v) = res
            .headers()
            .get("retry-after-ms")
            .and_then(|h| h.to_str().ok())
        {
            let trimmed = v.trim();
            if let Ok(ms) = trimmed.parse::<u64>() {
                return Some(Duration::from_millis(ms.min(60_000)));
            }
            if let Ok(ms_f) = trimmed.parse::<f64>() {
                if ms_f.is_finite() && ms_f >= 0.0 {
                    return Some(Duration::from_millis((ms_f.min(60_000.0)) as u64));
                }
            }
        }
        if let Some(v) = res
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
        {
            if let Some(d) = parse_retry_delay_secs(v) {
                return Some(d);
            }
        }
        None
    }

    async fn read_body_cancellable(
        res: reqwest::Response,
        rx1: &mut Option<watch::Receiver<bool>>,
        rx2: &mut Option<watch::Receiver<bool>>,
    ) -> std::result::Result<String, JevClientError> {
        tokio::select! {
            biased;
            _ = wait_for_any_cancel(rx1, rx2) => Err(JevClientError::Cancelled),
            body = res.text() => match body {
                Ok(s) => Ok(truncate_error_body(&s, 4096)),
                Err(_) => Ok(String::new()),
            }
        }
    }

    /// Evaluates a state payload against multiple questions in a single speculative fan-out request.
    /// Returns `(answers, input_tokens)` for cost tracking (backwards-compatible Wave 1 API).
    pub async fn evaluate(
        &self,
        state: serde_json::Value,
        questions: &HashMap<String, JevQuestionConfig>,
    ) -> Result<(HashMap<String, JevQuestionResult>, u64)> {
        let out = self.evaluate_detailed(state, questions).await?;
        Ok((out.answers, out.input_tokens))
    }

    /// Evaluates a state payload and returns full output (`answers`, `input_tokens`, `output_tokens`, `model`).
    /// Callers can downcast errors to `JevClientError`.
    pub async fn evaluate_detailed(
        &self,
        state: serde_json::Value,
        questions: &HashMap<String, JevQuestionConfig>,
    ) -> Result<JevEvalOutput> {
        self.evaluate_internal(state, questions, None).await
    }

    /// Evaluates a state payload with an explicit per-call cancellation watch receiver.
    pub async fn evaluate_cancellable(
        &self,
        state: serde_json::Value,
        questions: &HashMap<String, JevQuestionConfig>,
        cancel: watch::Receiver<bool>,
    ) -> Result<JevEvalOutput> {
        self.evaluate_internal(state, questions, Some(cancel)).await
    }

    async fn evaluate_internal(
        &self,
        state: serde_json::Value,
        questions: &HashMap<String, JevQuestionConfig>,
        call_cancel: Option<watch::Receiver<bool>>,
    ) -> Result<JevEvalOutput> {
        let mut rx1 = self.cancel_rx.clone();
        let mut rx2 = call_cancel;

        if is_already_cancelled(&rx1, &rx2) {
            return Err(JevClientError::Cancelled.into());
        }

        let probe_guard = self
            .circuit_breaker
            .try_acquire()
            .map_err(anyhow::Error::new)?;

        let req_body = JevRequest {
            model: &self.model,
            state,
            questions,
        };
        let body_bytes = serde_json::to_vec(&req_body).map_err(|e| {
            anyhow::Error::new(JevClientError::FatalValidation {
                status: 0,
                message: format!("Failed to serialize Jev request: {}", e),
            })
        })?;
        let est_tokens = ((body_bytes.len() as u64) / 4).max(1);

        let max_attempts: u32 = 3;
        let mut attempts: u32 = 0;

        loop {
            if is_already_cancelled(&rx1, &rx2) {
                return Err(JevClientError::Cancelled.into());
            }

            tokio::select! {
                biased;
                _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                    return Err(JevClientError::Cancelled.into());
                }
                _ = self.rate_limiter.acquire_with_tokens(est_tokens) => {}
            }

            attempts += 1;

            let mut req_builder = self
                .http
                .post(&self.endpoint)
                .header("Content-Type", "application/json")
                .body(body_bytes.clone());
            if self.send_auth {
                req_builder =
                    req_builder.header("Authorization", format!("Bearer {}", self.api_key));
            }

            let response_or_cancel = tokio::select! {
                biased;
                _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                    return Err(JevClientError::Cancelled.into());
                }
                res = tokio::time::timeout(Duration::from_secs(90), req_builder.send()) => res,
            };

            let response = match response_or_cancel {
                Ok(r) => r,
                Err(_) => {
                    if attempts >= max_attempts {
                        probe_guard.record_failure();
                        return Err(JevClientError::Transport {
                            message: "TypeSafe AI request timed out after 90s".to_string(),
                        }
                        .into());
                    }
                    let delay = compute_retry_delay(attempts);
                    tokio::select! {
                        biased;
                        _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                            return Err(JevClientError::Cancelled.into());
                        }
                        _ = tokio::time::sleep(delay) => {}
                    }
                    continue;
                }
            };

            match response {
                Ok(res) if res.status().is_success() => {
                    let status_code = res.status().as_u16();
                    let parsed = tokio::select! {
                        biased;
                        _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                            return Err(JevClientError::Cancelled.into());
                        }
                        r = res.json::<JevResponse>() => r,
                    };
                    let jev_res = match parsed {
                        Ok(j) => j,
                        Err(e) => {
                            if e.is_decode() {
                                return Err(JevClientError::FatalValidation {
                                    status: status_code,
                                    message: format!("Failed to parse Jev response JSON: {}", e),
                                }
                                .into());
                            }
                            if attempts >= max_attempts {
                                probe_guard.record_failure();
                                return Err(JevClientError::Transport {
                                    message: format!("Failed to read Jev response body: {}", e),
                                }
                                .into());
                            }
                            let delay = compute_retry_delay(attempts);
                            tokio::select! {
                                biased;
                                _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                                    return Err(JevClientError::Cancelled.into());
                                }
                                _ = tokio::time::sleep(delay) => {}
                            }
                            continue;
                        }
                    };

                    if let Some(err) = jev_res.error {
                        return Err(JevClientError::FatalValidation {
                            status: status_code,
                            message: format!("Jev returned error: {}", err),
                        }
                        .into());
                    }
                    for key in questions.keys() {
                        if !jev_res.answers.contains_key(key) {
                            return Err(JevClientError::FatalValidation {
                                status: status_code,
                                message: format!("Jev response missing answer for '{}'", key),
                            }
                            .into());
                        }
                    }

                    let (input_tokens, output_tokens) = match jev_res.usage {
                        Some(u) => (u.input_tokens, u.output_tokens),
                        None => (0, 0),
                    };
                    let model = jev_res.model.unwrap_or_else(|| self.model.clone());

                    probe_guard.record_success();
                    self.rate_limiter.record_success();

                    return Ok(JevEvalOutput {
                        answers: jev_res.answers,
                        input_tokens,
                        output_tokens,
                        model,
                    });
                }
                Ok(res)
                    if res.status() == reqwest::StatusCode::UNAUTHORIZED
                        || res.status() == reqwest::StatusCode::FORBIDDEN =>
                {
                    let status_code = res.status().as_u16();
                    let text = Self::read_body_cancellable(res, &mut rx1, &mut rx2).await?;
                    return Err(JevClientError::FatalAuth {
                        status: status_code,
                        message: text,
                    }
                    .into());
                }
                Ok(res) if res.status() == reqwest::StatusCode::PAYMENT_REQUIRED => {
                    let status_code = res.status().as_u16();
                    let text = Self::read_body_cancellable(res, &mut rx1, &mut rx2).await?;
                    return Err(JevClientError::FatalBilling {
                        status: status_code,
                        message: text,
                    }
                    .into());
                }
                Ok(res) if res.status() == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                    let header_delay = Self::parse_retry_delay(&res);
                    let backoff = header_delay.unwrap_or_else(|| compute_retry_delay(attempts));
                    self.rate_limiter.trigger_backoff(Some(backoff)).await;

                    if attempts >= max_attempts {
                        probe_guard.record_failure();
                        let retries = attempts.saturating_sub(1);
                        return Err(JevClientError::Transient {
                            status: Some(429),
                            message: format!(
                                "TypeSafe AI rate limit exceeded (HTTP 429) after {} attempts ({} retries)",
                                attempts, retries
                            ),
                        }
                        .into());
                    }
                    continue;
                }
                Ok(res)
                    if res.status().is_server_error()
                        || res.status() == reqwest::StatusCode::REQUEST_TIMEOUT =>
                {
                    let status = res.status();
                    let header_delay = Self::parse_retry_delay(&res);
                    let backoff = header_delay.unwrap_or_else(|| compute_retry_delay(attempts));
                    let text = Self::read_body_cancellable(res, &mut rx1, &mut rx2).await?;
                    self.rate_limiter.trigger_backoff(Some(backoff)).await;

                    if attempts >= max_attempts {
                        probe_guard.record_failure();
                        return Err(JevClientError::Transient {
                            status: Some(status.as_u16()),
                            message: format!("TypeSafe AI API error: HTTP {} - {}", status, text),
                        }
                        .into());
                    }
                    continue;
                }
                Ok(res) => {
                    let status = res.status();
                    let text = Self::read_body_cancellable(res, &mut rx1, &mut rx2).await?;
                    return Err(JevClientError::FatalValidation {
                        status: status.as_u16(),
                        message: format!("TypeSafe AI API error: HTTP {} - {}", status, text),
                    }
                    .into());
                }
                Err(e) => {
                    if attempts >= max_attempts {
                        probe_guard.record_failure();
                        return Err(JevClientError::Transport {
                            message: format!("Failed to connect to TypeSafe AI API: {}", e),
                        }
                        .into());
                    }
                    let delay = compute_retry_delay(attempts);
                    tokio::select! {
                        biased;
                        _ = wait_for_any_cancel(&mut rx1, &mut rx2) => {
                            return Err(JevClientError::Cancelled.into());
                        }
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicUsize;
    use wiremock::matchers::{header_exists, method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    fn sample_questions() -> HashMap<String, JevQuestionConfig> {
        let mut q = HashMap::new();
        q.insert(
            "quality".to_string(),
            JevQuestionConfig {
                question_type: "score".to_string(),
                instructions: "Rate quality".to_string(),
                criteria: None,
            },
        );
        q
    }

    #[test]
    fn test_with_endpoint_validation_no_panic() {
        // Reject unparseable URLs
        assert!(
            JevClient::new("k".into())
                .with_endpoint("not a valid url".into())
                .is_err()
        );
        assert!(
            JevClient::new("k".into())
                .with_endpoint(String::new())
                .is_err()
        );

        // Reject non-HTTPS non-loopback
        for bad in [
            "http://api.typesafe.ai/v1/systemone",
            "http://example.com/v1",
            "http://192.168.1.10:8080/v1",
            "http://0.0.0.0:8080/v1",
            "ftp://localhost/v1",
            "file:///etc/passwd",
        ] {
            assert!(
                JevClient::new("k".into())
                    .with_endpoint(bad.to_string())
                    .is_err(),
                "Expected error for endpoint {}",
                bad
            );
        }

        // Allow HTTPS and loopback HTTP
        for good in [
            "https://api.typesafe.ai/v1/systemone",
            "https://proxy.example.com/v1/systemone",
            "http://localhost:8080/v1",
            "http://LOCALHOST:8080/v1",
            "http://127.0.0.1:8080/v1",
            "http://127.0.1.1:8080/v1",
            "http://[::1]:8080/v1",
            "http://[0:0:0:0:0:0:0:1]:8080/v1",
        ] {
            assert!(
                JevClient::new("k".into())
                    .with_endpoint(good.to_string())
                    .is_ok(),
                "Expected Ok for endpoint {}",
                good
            );
        }
    }

    #[test]
    fn test_credential_safety_send_auth() {
        let default_c = JevClient::new("secret".into());
        assert!(default_c.sends_auth());

        let loopback_c = JevClient::new("secret".into())
            .with_endpoint("http://127.0.0.1:9000/v1".into())
            .unwrap();
        assert!(loopback_c.sends_auth());

        let ipv6_loopback_c = JevClient::new("secret".into())
            .with_endpoint("http://[::1]:9000/v1".into())
            .unwrap();
        assert!(ipv6_loopback_c.sends_auth());

        // Arbitrary third-party host MUST NOT receive Authorization by default
        let third_party = JevClient::new("secret".into())
            .with_endpoint("https://attacker.example.com/v1".into())
            .unwrap();
        assert!(!third_party.sends_auth());

        // Lookalike suffix spoofing MUST NOT receive Authorization
        let lookalike = JevClient::new("secret".into())
            .with_endpoint("https://api.typesafe.ai.attacker.com/v1".into())
            .unwrap();
        assert!(!lookalike.sends_auth());

        // Explicit opt-in works regardless of call order
        let opt_after = third_party.clone().with_allow_custom_endpoint_auth(true);
        assert!(opt_after.sends_auth());
        let opt_before = JevClient::new("secret".into())
            .with_allow_custom_endpoint_auth(true)
            .with_endpoint("https://proxy.corp.internal/v1".into())
            .unwrap();
        assert!(opt_before.sends_auth());
        let opt_off = opt_before.with_allow_custom_endpoint_auth(false);
        assert!(!opt_off.sends_auth());
    }

    #[tokio::test]
    async fn test_non_auth_client_omits_authorization_header_on_wire() {
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "answers": { "quality": { "score": 4.0, "confidence": 0.9 } }
            })))
            .mount(&mock)
            .await;

        let mut client = JevClient::new("top-secret-token".into())
            .with_endpoint(format!("{}/v1/systemone", mock.uri()))
            .unwrap()
            .with_rate_limits(0.0, None);
        // Simulate third-party non-loopback endpoint credential suppression on wire
        client.send_auth = false;

        client
            .evaluate_detailed(serde_json::json!({"text": "hello"}), &sample_questions())
            .await
            .unwrap();

        let reqs = mock.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 1);
        assert!(
            !reqs[0].headers.contains_key("authorization"),
            "Authorization header must not be sent when send_auth is false"
        );
    }

    #[tokio::test]
    async fn test_loopback_sends_auth_header_and_parses_usage_output_tokens() {
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .and(header_exists("authorization"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "model": "jev-1.13.0",
                "answers": {
                    "quality": { "score": 4.5, "confidence": 0.9 }
                },
                "usage": {
                    "input_tokens": 120,
                    "output_tokens": 37
                }
            })))
            .mount(&mock)
            .await;

        let client = JevClient::new("my-api-key".into())
            .with_endpoint(format!("{}/v1/systemone", mock.uri()))
            .unwrap()
            .with_rate_limits(0.0, None);

        let detailed = client
            .evaluate_detailed(
                serde_json::json!({"text": "hello world"}),
                &sample_questions(),
            )
            .await
            .unwrap();
        assert_eq!(detailed.input_tokens, 120);
        assert_eq!(detailed.output_tokens, 37);
        assert_eq!(detailed.model, "jev-1.13.0");
        assert_eq!(detailed.answers.get("quality").unwrap().score, Some(4.5));

        // Backwards-compat evaluate()
        let (answers, in_tok) = client
            .evaluate(
                serde_json::json!({"text": "hello world"}),
                &sample_questions(),
            )
            .await
            .unwrap();
        assert_eq!(in_tok, 120);
        assert_eq!(answers.get("quality").unwrap().score, Some(4.5));
    }

    #[tokio::test]
    async fn test_fatal_errors_surface_immediately_without_retrying() {
        for (status, expected) in [
            (401u16, "auth"),
            (403, "auth"),
            (402, "billing"),
            (400, "validation"),
            (422, "validation"),
        ] {
            let mock = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_string("denied"))
                .expect(1)
                .mount(&mock)
                .await;

            let client = JevClient::new("k".into())
                .with_endpoint(mock.uri())
                .unwrap()
                .with_rate_limits(0.0, None);

            let err = client
                .evaluate_detailed(serde_json::json!({"text": "x"}), &sample_questions())
                .await
                .unwrap_err();
            let typed = err.downcast_ref::<JevClientError>().expect("typed error");
            assert!(typed.is_fatal());
            match (expected, typed) {
                ("auth", JevClientError::FatalAuth { status: s, .. }) => assert_eq!(*s, status),
                ("billing", JevClientError::FatalBilling { status: s, .. }) => {
                    assert_eq!(*s, status)
                }
                ("validation", JevClientError::FatalValidation { status: s, .. }) => {
                    assert_eq!(*s, status)
                }
                other => panic!("Unexpected error classification: {:?}", other),
            }
        }
    }

    #[tokio::test]
    async fn test_transient_429_exhaustion_error_message_and_recovery() {
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after-ms", "10"))
            .expect(3)
            .mount(&mock)
            .await;

        let client = JevClient::new("k".into())
            .with_endpoint(mock.uri())
            .unwrap()
            .with_rate_limits(0.0, None);

        let err = client
            .evaluate_detailed(serde_json::json!({"text": "x"}), &sample_questions())
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("after 3 attempts (2 retries)"),
            "Unexpected 429 message: {}",
            msg
        );
        assert!(matches!(
            err.downcast_ref::<JevClientError>(),
            Some(JevClientError::Transient {
                status: Some(429),
                ..
            })
        ));
    }

    struct FailNTimesThenOk {
        fail_count: usize,
        seen: Arc<AtomicUsize>,
    }

    impl Respond for FailNTimesThenOk {
        fn respond(&self, _req: &Request) -> ResponseTemplate {
            let n = self.seen.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_count {
                ResponseTemplate::new(503)
                    .insert_header("retry-after-ms", "5")
                    .set_body_string("overloaded")
            } else {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "answers": { "quality": { "score": 5.0, "confidence": 1.0 } },
                    "usage": { "input_tokens": 10, "output_tokens": 2 }
                }))
            }
        }
    }

    #[tokio::test]
    async fn test_circuit_breaker_opens_and_recovers() {
        let mock = MockServer::start().await;
        let seen = Arc::new(AtomicUsize::new(0));
        let responder = FailNTimesThenOk {
            fail_count: 6, // 2 failed evaluate calls * 3 attempts = 6 requests
            seen: Arc::clone(&seen),
        };
        Mock::given(method("POST"))
            .respond_with(responder)
            .mount(&mock)
            .await;

        let client = JevClient::new("k".into())
            .with_endpoint(mock.uri())
            .unwrap()
            .with_rate_limits(0.0, None)
            .with_circuit_breaker(2, Duration::from_millis(80));

        // First 2 failures exhaust attempts and trip the circuit
        assert!(
            client
                .evaluate_detailed(serde_json::json!({"text": "1"}), &sample_questions())
                .await
                .is_err()
        );
        assert!(
            client
                .evaluate_detailed(serde_json::json!({"text": "2"}), &sample_questions())
                .await
                .is_err()
        );
        assert_eq!(seen.load(Ordering::SeqCst), 6);

        // 3rd call must fast-fail without hitting server
        let open_err = client
            .evaluate_detailed(serde_json::json!({"text": "3"}), &sample_questions())
            .await
            .unwrap_err();
        assert_eq!(seen.load(Ordering::SeqCst), 6);
        assert!(
            open_err.to_string().contains("Circuit breaker open"),
            "Unexpected error: {}",
            open_err
        );

        // After cooldown, probe succeeds and closes the circuit
        tokio::time::sleep(Duration::from_millis(100)).await;
        let recovered = client
            .evaluate_detailed(serde_json::json!({"text": "4"}), &sample_questions())
            .await
            .unwrap();
        assert_eq!(recovered.output_tokens, 2);
        assert_eq!(seen.load(Ordering::SeqCst), 7);
    }

    #[tokio::test]
    async fn test_cancellation_aborts_immediately() {
        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(5))
                    .set_body_json(serde_json::json!({
                        "answers": { "quality": { "score": 5.0, "confidence": 1.0 } }
                    })),
            )
            .mount(&mock)
            .await;

        // Pre-cancelled
        let (_tx1, rx1) = watch::channel(true);
        let client = JevClient::new("k".into())
            .with_endpoint(mock.uri())
            .unwrap()
            .with_rate_limits(0.0, None);
        let err = client
            .evaluate_cancellable(serde_json::json!({"text": "x"}), &sample_questions(), rx1)
            .await
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<JevClientError>(),
            Some(JevClientError::Cancelled)
        ));

        // Mid-flight cancellation
        let (tx2, rx2) = watch::channel(false);
        let client2 = client.with_cancellation(rx2);
        let start = std::time::Instant::now();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let _ = tx2.send(true);
        });
        let err2 = client2
            .evaluate_detailed(serde_json::json!({"text": "x"}), &sample_questions())
            .await
            .unwrap_err();
        cancel_task.await.unwrap();
        assert!(matches!(
            err2.downcast_ref::<JevClientError>(),
            Some(JevClientError::Cancelled)
        ));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn test_http_date_and_numeric_retry_after_and_jitter() {
        let now = parse_http_date("Wed, 21 Oct 2015 07:28:00 GMT").unwrap();
        assert_eq!(
            parse_retry_delay_from_str("Wed, 21 Oct 2015 07:28:05 GMT", now),
            Some(Duration::from_secs(5))
        );
        // Past HTTP-date -> 0s
        assert_eq!(
            parse_retry_delay_from_str("Wed, 21 Oct 2015 07:27:55 GMT", now),
            Some(Duration::ZERO)
        );
        // RFC 850 and asctime formats
        assert_eq!(
            parse_retry_delay_from_str("Wednesday, 21-Oct-15 07:28:03 GMT", now),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            parse_retry_delay_from_str("Wed Oct 21 07:28:04 2015", now),
            Some(Duration::from_secs(4))
        );
        // Numeric and capped at 60s
        assert_eq!(
            parse_retry_delay_from_str("1.5", now),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(
            parse_retry_delay_from_str("120", now),
            Some(Duration::from_secs(60))
        );
        // Invalid inputs
        assert_eq!(parse_retry_delay_from_str("-5", now), None);
        assert_eq!(parse_retry_delay_from_str("NaN", now), None);
        assert_eq!(parse_retry_delay_from_str("garbage", now), None);

        // Jitter diversity under tight loop
        let vals: HashSet<u64> = (0..32).map(|_| rand_jitter() % 250).collect();
        assert!(
            vals.len() >= 10,
            "Expected diverse jitter values, got {:?}",
            vals
        );
    }
}
