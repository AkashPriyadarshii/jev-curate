pub mod client;
pub mod filter;
pub mod parquet_io;
pub mod presets;
pub mod rate_limiter;

pub use client::JevClient;
pub use filter::{CurateFilter, CurateVerdict, RowOutcome};
pub use presets::PresetConfig;
pub use rate_limiter::RateLimiter;

pub mod pipeline {
    use crate::client::JevClient;
    use crate::filter::{CurateFilter, CurateVerdict, RowOutcome};
    use crate::parquet_io::{DatasetReader, ParquetWriter};
    use crate::presets::PresetConfig;
    use anyhow::{Context, Result};
    use indicatif::{ProgressBar, ProgressStyle};
    use sha2::{Digest, Sha256};
    use std::collections::HashSet;
    use std::fs::{File, OpenOptions};
    use std::io::{BufRead, BufReader, BufWriter, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    const MAX_REMOTE_LINE_BYTES: usize = 16 * 1024 * 1024;

    /// Output file format for curated passing records.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum OutputFormat {
        Jsonl,
        Parquet,
    }

    impl OutputFormat {
        pub fn as_str(&self) -> &'static str {
            match self {
                Self::Jsonl => "jsonl",
                Self::Parquet => "parquet",
            }
        }
    }

    /// Input source for [`CuratePipeline`].
    #[derive(Debug, Clone)]
    pub enum InputSource {
        File(PathBuf),
        Stdin,
        RemoteUrl(String),
    }

    /// Configuration for running [`CuratePipeline`].
    #[derive(Debug, Clone)]
    pub struct PipelineConfig {
        pub input: InputSource,
        pub input_display: String,
        pub out_dir: PathBuf,
        pub preset_name: String,
        pub preset: PresetConfig,
        pub model: String,
        pub api_key: String,
        pub endpoint: Option<String>,
        pub allow_custom_endpoint_auth: bool,
        pub concurrency: usize,
        pub rps: f64,
        pub tps: Option<f64>,
        pub dry_run: bool,
        pub format: OutputFormat,
        pub resume: bool,
        pub skip_errors: bool,
        pub stdout: bool,
        pub columns: Option<Vec<String>>,
        pub show_progress: bool,
        pub listen_ctrl_c: bool,
    }

    /// Summary statistics returned by [`run_pipeline`].
    #[derive(Debug, Clone, Default)]
    pub struct PipelineSummary {
        pub passed: usize,
        pub rejected: usize,
        pub errors: usize,
        pub skipped: usize,
        pub total: usize,
        pub input_tokens: u64,
        pub output_tokens: u64,
        pub interrupted: bool,
    }

    /// Shared bounded-streaming curation pipeline used by both the CLI and Python bindings.
    pub struct CuratePipeline;

    impl CuratePipeline {
        pub async fn run(config: PipelineConfig) -> Result<PipelineSummary> {
            run_pipeline(config).await
        }
    }

    /// Resolves `hf://datasets/<owner>/<repo>/<path>` or `https://...` into an HTTPS URL.
    pub fn resolve_remote_url(input: &str) -> Option<String> {
        if let Some(rest) = input.strip_prefix("hf://datasets/") {
            let parts: Vec<&str> = rest.splitn(3, '/').collect();
            if parts.len() == 3
                && !parts[0].is_empty()
                && !parts[1].is_empty()
                && !parts[2].is_empty()
            {
                return Some(format!(
                    "https://huggingface.co/datasets/{}/{}/resolve/main/{}",
                    parts[0], parts[1], parts[2]
                ));
            }
        } else if input.starts_with("https://") {
            return Some(input.to_string());
        }
        None
    }

    /// Returns `true` if a URL path (ignoring query string / fragment) ends with `.parquet`.
    pub fn is_remote_parquet_url(url: &str) -> bool {
        let path_part = url.split(['?', '#']).next().unwrap_or(url);
        path_part.to_ascii_lowercase().ends_with(".parquet")
    }

    fn remote_http_client() -> Result<&'static reqwest::Client> {
        static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
        if let Some(c) = CLIENT.get() {
            return Ok(c);
        }
        let built = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .build()
            .context("Failed to build HTTP client for remote streaming")?;
        let _ = CLIENT.set(built);
        CLIENT
            .get()
            .ok_or_else(|| anyhow::anyhow!("Failed to initialize shared HTTP client"))
    }

    fn sha256_bytes(data: &[u8]) -> [u8; 32] {
        let digest = Sha256::digest(data);
        let mut out = [0u8; 32];
        out.copy_from_slice(&digest);
        out
    }

    fn hex_encode(bytes: &[u8; 32]) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(64);
        for &b in bytes {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0x0f) as usize] as char);
        }
        s
    }

    fn hex_decode_32(hex: &str) -> Option<[u8; 32]> {
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return None;
        }
        let mut out = [0u8; 32];
        for (i, chunk) in bytes.chunks_exact(2).enumerate() {
            let hi = (chunk[0] as char).to_digit(16)? as u8;
            let lo = (chunk[1] as char).to_digit(16)? as u8;
            out[i] = (hi << 4) | lo;
        }
        Some(out)
    }

    /// Byte-buffered newline framer for streaming UTF-8 JSONL across arbitrary TCP chunk boundaries.
    pub(crate) struct ByteLineFramer {
        buf: Vec<u8>,
        max_line_bytes: usize,
    }

    impl ByteLineFramer {
        pub(crate) fn new(max_line_bytes: usize) -> Self {
            Self {
                buf: Vec::new(),
                max_line_bytes,
            }
        }

        fn decode_line(bytes: &[u8]) -> String {
            let trimmed = if bytes.ends_with(b"\r") {
                &bytes[..bytes.len() - 1]
            } else {
                bytes
            };
            match std::str::from_utf8(trimmed) {
                Ok(s) => s.to_string(),
                Err(_) => String::from_utf8_lossy(trimmed).into_owned(),
            }
        }

        pub(crate) fn push_chunk(&mut self, chunk: &[u8]) -> Result<Vec<String>> {
            let mut lines = Vec::new();
            let mut rest = chunk;
            while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
                let segment = &rest[..nl_pos];
                if self.buf.is_empty() {
                    if segment.len() > self.max_line_bytes {
                        anyhow::bail!(
                            "Remote JSONL line exceeded maximum length of {} bytes",
                            self.max_line_bytes
                        );
                    }
                    let line = Self::decode_line(segment);
                    if !line.trim().is_empty() {
                        lines.push(line);
                    }
                } else {
                    if self.buf.len().saturating_add(segment.len()) > self.max_line_bytes {
                        anyhow::bail!(
                            "Remote JSONL line exceeded maximum length of {} bytes",
                            self.max_line_bytes
                        );
                    }
                    self.buf.extend_from_slice(segment);
                    let line = Self::decode_line(&self.buf);
                    self.buf.clear();
                    if !line.trim().is_empty() {
                        lines.push(line);
                    }
                }
                rest = &rest[nl_pos + 1..];
            }
            if !rest.is_empty() {
                if self.buf.len().saturating_add(rest.len()) > self.max_line_bytes {
                    anyhow::bail!(
                        "Remote JSONL line exceeded maximum length of {} bytes",
                        self.max_line_bytes
                    );
                }
                self.buf.extend_from_slice(rest);
            }
            Ok(lines)
        }

        pub(crate) fn finish(self) -> Result<Option<String>> {
            if self.buf.is_empty() {
                return Ok(None);
            }
            let line = Self::decode_line(&self.buf);
            if line.trim().is_empty() {
                Ok(None)
            } else {
                Ok(Some(line))
            }
        }
    }

    struct OutputWriters {
        clean: Option<BufWriter<File>>,
        rejected: BufWriter<File>,
        errors: BufWriter<File>,
    }

    impl OutputWriters {
        fn open(out_dir: &Path, append: bool, create_clean_jsonl: bool) -> Result<Self> {
            let open_file = |path: &Path| -> Result<File> {
                if append {
                    OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .with_context(|| format!("Failed to open {} for append", path.display()))
                } else {
                    File::create(path)
                        .with_context(|| format!("Failed to create {}", path.display()))
                }
            };

            let clean = if create_clean_jsonl {
                Some(BufWriter::new(open_file(&out_dir.join("clean.jsonl"))?))
            } else {
                None
            };
            let rejected = BufWriter::new(open_file(&out_dir.join("rejected.jsonl"))?);
            let errors = BufWriter::new(open_file(&out_dir.join("errors.jsonl"))?);

            Ok(Self {
                clean,
                rejected,
                errors,
            })
        }

        fn write_clean_record(&mut self, record: &str) -> Result<()> {
            let clean = self.clean.as_mut().ok_or_else(|| {
                anyhow::anyhow!("Internal error: clean.jsonl writer was not initialized")
            })?;
            writeln!(clean, "{}", record)?;
            Ok(())
        }

        fn write_rejected_record(&mut self, record: &str, reasons: &[String]) -> Result<()> {
            let obj = serde_json::json!({
                "record": record,
                "rejection_reasons": reasons
            });
            writeln!(self.rejected, "{}", obj)?;
            Ok(())
        }

        fn write_error_record(&mut self, record: &str, error: &str) -> Result<()> {
            let obj = serde_json::json!({
                "record": record,
                "error": error
            });
            writeln!(self.errors, "{}", obj)?;
            Ok(())
        }

        fn flush(&mut self) -> Result<()> {
            if let Some(clean) = self.clean.as_mut() {
                clean.flush()?;
            }
            self.rejected.flush()?;
            self.errors.flush()?;
            Ok(())
        }
    }

    fn load_clean_jsonl_hashes(path: &Path, seen: &mut HashSet<[u8; 32]>) -> Result<()> {
        if !path.exists() {
            return Ok(());
        }
        let file = File::open(path)
            .with_context(|| format!("Failed to open {} for resume", path.display()))?;
        let reader = BufReader::new(file);
        for line_res in reader.lines() {
            let line = line_res?;
            if line.trim().is_empty() {
                continue;
            }
            seen.insert(sha256_bytes(line.as_bytes()));
        }
        Ok(())
    }

    fn load_wrapped_jsonl_hashes(path: &Path, seen: &mut HashSet<[u8; 32]>) -> Result<()> {
        if !path.exists() {
            return Ok(());
        }
        let file = File::open(path)
            .with_context(|| format!("Failed to open {} for resume", path.display()))?;
        let reader = BufReader::new(file);
        for line_res in reader.lines() {
            let line = line_res?;
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) {
                if let Some(rec) = v.get("record").and_then(|x| x.as_str()) {
                    seen.insert(sha256_bytes(rec.as_bytes()));
                    continue;
                }
            }
            seen.insert(sha256_bytes(line.as_bytes()));
        }
        Ok(())
    }

    fn build_resume_set(config: &PipelineConfig) -> Result<HashSet<[u8; 32]>> {
        let mut seen = HashSet::new();
        if !config.resume {
            return Ok(seen);
        }

        if config.format == OutputFormat::Parquet {
            let pq_hashes = DatasetReader::parquet_row_hashes(&config.out_dir)?;
            for hex in pq_hashes {
                if let Some(decoded) = hex_decode_32(&hex) {
                    seen.insert(decoded);
                }
            }
        } else {
            load_clean_jsonl_hashes(&config.out_dir.join("clean.jsonl"), &mut seen)?;
        }

        load_wrapped_jsonl_hashes(&config.out_dir.join("rejected.jsonl"), &mut seen)?;
        if config.skip_errors {
            load_wrapped_jsonl_hashes(&config.out_dir.join("errors.jsonl"), &mut seen)?;
        }
        Ok(seen)
    }

    async fn wait_for_cancel(rx: &mut watch::Receiver<bool>) {
        if *rx.borrow() {
            return;
        }
        loop {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            if *rx.borrow() {
                return;
            }
        }
    }

    struct RawRecord {
        text: String,
        raw: String,
        batch: Option<arrow::record_batch::RecordBatch>,
    }

    struct WorkItem {
        text: String,
        raw: String,
        hash: [u8; 32],
        batch: Option<arrow::record_batch::RecordBatch>,
    }

    struct WriterItem {
        verdict: CurateVerdict,
        raw: String,
        hash: [u8; 32],
        batch: Option<arrow::record_batch::RecordBatch>,
    }

    #[derive(serde::Serialize)]
    struct ManifestPayload<'a> {
        tool_version: &'static str,
        model: &'a str,
        preset: &'a str,
        format: &'static str,
        input: &'a str,
        concurrency: usize,
        rps: f64,
        tps: Option<f64>,
        resume: bool,
        skip_errors: bool,
        dry_run: bool,
        column: Option<&'a [String]>,
        input_rows: usize,
        skipped_rows: usize,
        clean_rows: usize,
        rejected_rows: usize,
        errors: usize,
        input_tokens: u64,
        output_tokens: u64,
        interrupted: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        estimated_cost_usd: Option<f64>,
    }

    fn update_progress(pb: &ProgressBar, passed: usize, rejected: usize, errors: usize) {
        let done = passed + rejected + errors;
        let pct = if done > 0 {
            (passed as f64 / done as f64) * 100.0
        } else {
            0.0
        };
        pb.set_message(format!(
            "{:.1}% ({} clean, {} rejected, {} errors)",
            pct, passed, rejected, errors
        ));
        pb.inc(1);
    }

    fn record_verdict_counters(
        verdict: &CurateVerdict,
        passed_cnt: &AtomicUsize,
        rejected_cnt: &AtomicUsize,
        error_cnt: &AtomicUsize,
        in_tok_cnt: &AtomicU64,
        out_tok_cnt: &AtomicU64,
        pb: &ProgressBar,
    ) {
        if verdict.input_tokens > 0 {
            in_tok_cnt.fetch_add(verdict.input_tokens, Ordering::Relaxed);
        }
        if verdict.output_tokens > 0 {
            out_tok_cnt.fetch_add(verdict.output_tokens, Ordering::Relaxed);
        }
        match verdict.outcome {
            RowOutcome::Keep => {
                passed_cnt.fetch_add(1, Ordering::Relaxed);
            }
            RowOutcome::Reject => {
                rejected_cnt.fetch_add(1, Ordering::Relaxed);
            }
            RowOutcome::Error => {
                error_cnt.fetch_add(1, Ordering::Relaxed);
            }
        }
        update_progress(
            pb,
            passed_cnt.load(Ordering::Relaxed),
            rejected_cnt.load(Ordering::Relaxed),
            error_cnt.load(Ordering::Relaxed),
        );
    }

    /// Runs the bounded-streaming curation pipeline with O(concurrency) memory.
    pub async fn run_pipeline(config: PipelineConfig) -> Result<PipelineSummary> {
        if config.concurrency == 0 {
            anyhow::bail!("--concurrency must be at least 1");
        }
        if !config.rps.is_finite() || config.rps < 0.0 {
            anyhow::bail!("--rps must be >= 0.0 (got {})", config.rps);
        }
        if let Some(tps_val) = config.tps {
            if !tps_val.is_finite() || tps_val <= 0.0 {
                anyhow::bail!("--tps must be > 0.0 (got {})", tps_val);
            }
        }
        if config.stdout && config.format == OutputFormat::Parquet {
            anyhow::bail!("--stdout is only supported with --format jsonl");
        }

        let is_parquet_input = match &config.input {
            InputSource::File(p) => {
                if !p.exists() {
                    anyhow::bail!(
                        "Input not found: {}. Check path and try again.",
                        p.display()
                    );
                }
                p.extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
            }
            InputSource::Stdin => false,
            InputSource::RemoteUrl(url) => {
                if is_remote_parquet_url(url) {
                    anyhow::bail!(
                        "Remote .parquet streaming is not supported directly ({}); please download the .parquet file locally first.",
                        url
                    );
                }
                false
            }
        };

        if config.format == OutputFormat::Parquet && !is_parquet_input {
            anyhow::bail!(
                "--format parquet is only supported for .parquet inputs (got {})",
                config.input_display
            );
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);

        let mut client = JevClient::new_with_model(config.api_key.clone(), config.model.clone())
            .with_allow_custom_endpoint_auth(config.allow_custom_endpoint_auth)
            .with_rate_limits(config.rps, config.tps)
            .with_cancellation(cancel_rx.clone());
        if let Some(ref ep) = config.endpoint {
            client = client.with_endpoint(ep.clone())?;
        }
        let filter = Arc::new(CurateFilter::new(client, config.preset.clone()));

        std::fs::create_dir_all(&config.out_dir).with_context(|| {
            format!(
                "Failed to create output directory {}",
                config.out_dir.display()
            )
        })?;

        let seen = build_resume_set(&config)?;
        let create_clean_jsonl = config.format == OutputFormat::Jsonl && !config.stdout;
        let mut output_writers =
            OutputWriters::open(&config.out_dir, config.resume, create_clean_jsonl)?;

        let parquet_writer = if config.format == OutputFormat::Parquet {
            let InputSource::File(ref input_path) = config.input else {
                anyhow::bail!("--format parquet requires a local .parquet file");
            };
            let schema = DatasetReader::parquet_schema(input_path)?;
            let pw = if config.resume {
                ParquetWriter::next_part(&config.out_dir, schema)?
            } else {
                ParquetWriter::new(&config.out_dir, schema, "clean.parquet")?
            };
            Some(pw)
        } else {
            None
        };

        let audit_raw_file = if config.resume {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(config.out_dir.join("audit.jsonl"))?
        } else {
            File::create(config.out_dir.join("audit.jsonl"))?
        };
        let mut audit_file = BufWriter::new(audit_raw_file);

        let cap = config.concurrency.saturating_mul(2).max(2);
        let (record_tx, mut record_rx) = mpsc::channel::<RawRecord>(cap);
        let (work_tx, work_rx) = mpsc::channel::<WorkItem>(cap);
        let (result_tx, mut result_rx) = mpsc::channel::<WriterItem>(cap);

        let interrupted_flag = Arc::new(AtomicBool::new(false));
        let ctrl_c_handle = if config.listen_ctrl_c {
            let flag = interrupted_flag.clone();
            let tx = cancel_tx.clone();
            Some(tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    flag.store(true, Ordering::SeqCst);
                    let _ = tx.send(true);
                }
            }))
        } else {
            None
        };

        let is_stdin = matches!(config.input, InputSource::Stdin);
        let cols_for_producer = config.columns.clone();
        let format_for_producer = config.format;
        let input_for_producer = config.input.clone();
        let mut cancel_for_producer = cancel_rx.clone();

        let producer = tokio::spawn(async move {
            match input_for_producer {
                InputSource::RemoteUrl(url) => {
                    let http = remote_http_client()?;
                    let mut req = http.get(&url);
                    if url.starts_with("https://huggingface.co/") {
                        if let Ok(token) = std::env::var("HF_TOKEN") {
                            if !token.trim().is_empty() {
                                req = req.bearer_auth(token);
                            }
                        }
                    }
                    let res_opt = tokio::select! {
                        biased;
                        _ = wait_for_cancel(&mut cancel_for_producer) => return Ok(()),
                        r = req.send() => r?,
                    };
                    let mut res = res_opt.error_for_status()?;
                    let mut framer = ByteLineFramer::new(MAX_REMOTE_LINE_BYTES);
                    loop {
                        let chunk_opt = tokio::select! {
                            biased;
                            _ = wait_for_cancel(&mut cancel_for_producer) => return Ok(()),
                            c = res.chunk() => c?,
                        };
                        let Some(chunk) = chunk_opt else {
                            break;
                        };
                        for line in framer.push_chunk(&chunk)? {
                            let text = DatasetReader::extract_jsonl_text(
                                &line,
                                cols_for_producer.as_deref(),
                            );
                            let sent = tokio::select! {
                                biased;
                                _ = wait_for_cancel(&mut cancel_for_producer) => return Ok(()),
                                s = record_tx.send(RawRecord { text, raw: line, batch: None }) => s,
                            };
                            if sent.is_err() {
                                return Ok(());
                            }
                        }
                    }
                    if let Some(line) = framer.finish()? {
                        let text =
                            DatasetReader::extract_jsonl_text(&line, cols_for_producer.as_deref());
                        let _ = tokio::select! {
                            biased;
                            _ = wait_for_cancel(&mut cancel_for_producer) => return Ok(()),
                            s = record_tx.send(RawRecord { text, raw: line, batch: None }) => s,
                        };
                    }
                    Ok(())
                }
                InputSource::Stdin => tokio::task::spawn_blocking(move || {
                    let stdin = std::io::stdin();
                    DatasetReader::stream_jsonl_reader(
                        stdin.lock(),
                        cols_for_producer.as_deref(),
                        |text, raw| {
                            record_tx
                                .blocking_send(RawRecord {
                                    text,
                                    raw,
                                    batch: None,
                                })
                                .map_err(|_| anyhow::anyhow!("record channel closed"))?;
                            Ok(())
                        },
                    )
                })
                .await
                .map_err(|e| anyhow::anyhow!("Reader task failed: {}", e))?,
                InputSource::File(path) => tokio::task::spawn_blocking(move || {
                    if format_for_producer == OutputFormat::Parquet {
                        DatasetReader::stream_parquet_rows_with_cols(
                            &path,
                            cols_for_producer.as_deref(),
                            |text, raw, batch| {
                                record_tx
                                    .blocking_send(RawRecord {
                                        text,
                                        raw,
                                        batch: Some(batch),
                                    })
                                    .map_err(|_| anyhow::anyhow!("record channel closed"))?;
                                Ok(())
                            },
                        )
                    } else if is_parquet_input {
                        DatasetReader::stream_parquet_with_cols(
                            &path,
                            cols_for_producer.as_deref(),
                            |text, raw| {
                                record_tx
                                    .blocking_send(RawRecord {
                                        text,
                                        raw,
                                        batch: None,
                                    })
                                    .map_err(|_| anyhow::anyhow!("record channel closed"))?;
                                Ok(())
                            },
                        )
                    } else {
                        DatasetReader::stream_jsonl_with_cols(
                            &path,
                            cols_for_producer.as_deref(),
                            |text, raw| {
                                record_tx
                                    .blocking_send(RawRecord {
                                        text,
                                        raw,
                                        batch: None,
                                    })
                                    .map_err(|_| anyhow::anyhow!("record channel closed"))?;
                                Ok(())
                            },
                        )
                    }
                })
                .await
                .map_err(|e| anyhow::anyhow!("Reader task failed: {}", e))?,
            }
        });

        let model_for_audit = config.model.clone();
        let stdout_enabled = config.stdout;
        let mut pw_opt = parquet_writer;
        let writer_handle = tokio::task::spawn_blocking(move || -> Result<()> {
            let mut stdout_lock = if stdout_enabled {
                Some(BufWriter::new(std::io::stdout().lock()))
            } else {
                None
            };
            let mut row_number: u64 = 0;
            while let Some(item) = result_rx.blocking_recv() {
                row_number += 1;
                let decision = match item.verdict.outcome {
                    RowOutcome::Keep => {
                        if let Some(out_w) = stdout_lock.as_mut() {
                            writeln!(out_w, "{}", item.raw)?;
                        } else if let (Some(pw), Some(batch)) =
                            (pw_opt.as_mut(), item.batch.as_ref())
                        {
                            pw.write_batch(batch)?;
                        } else {
                            output_writers.write_clean_record(&item.raw)?;
                        }
                        "keep"
                    }
                    RowOutcome::Reject => {
                        output_writers
                            .write_rejected_record(&item.raw, &item.verdict.rejection_reasons)?;
                        "reject"
                    }
                    RowOutcome::Error => {
                        output_writers.write_error_record(
                            &item.raw,
                            &item.verdict.rejection_reasons.join("; "),
                        )?;
                        "error"
                    }
                };
                let audit = serde_json::json!({
                    "row_id": hex_encode(&item.hash),
                    "row_number": row_number,
                    "decision": decision,
                    "rejection_reasons": &item.verdict.rejection_reasons,
                    "scores": &item.verdict.scores,
                    "nouls": &item.verdict.nouls,
                    "choices": &item.verdict.choices,
                    "probabilities": &item.verdict.probabilities,
                    "input_tokens": item.verdict.input_tokens,
                    "output_tokens": item.verdict.output_tokens,
                    "truncated": item.verdict.truncated,
                    "model": &model_for_audit,
                });
                writeln!(audit_file, "{}", audit)?;
            }
            if let Some(mut out_w) = stdout_lock {
                out_w.flush()?;
            }
            output_writers.flush()?;
            audit_file.flush()?;
            if let Some(mut pw) = pw_opt {
                pw.close()?;
            }
            Ok(())
        });

        let pb = if config.show_progress {
            let pb = ProgressBar::new_spinner();
            let style = ProgressStyle::default_spinner()
                .template("{spinner:.green} [{elapsed_precise}] {pos} rows | Pass: {msg}")
                .unwrap_or_else(|_| ProgressStyle::default_spinner());
            pb.set_style(style);
            pb.enable_steady_tick(Duration::from_millis(100));
            pb
        } else {
            ProgressBar::hidden()
        };

        let passed_count = Arc::new(AtomicUsize::new(0));
        let rejected_count = Arc::new(AtomicUsize::new(0));
        let error_count = Arc::new(AtomicUsize::new(0));
        let skipped_count = Arc::new(AtomicUsize::new(0));
        let in_tokens_total = Arc::new(AtomicU64::new(0));
        let out_tokens_total = Arc::new(AtomicU64::new(0));
        let fatal_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let worker_handles: Vec<tokio::task::JoinHandle<()>> = if config.dry_run {
            drop(work_rx);
            Vec::new()
        } else {
            let shared_rx = Arc::new(tokio::sync::Mutex::new(work_rx));
            let mut handles = Vec::with_capacity(config.concurrency);
            for _ in 0..config.concurrency {
                let rx_lock = shared_rx.clone();
                let filter_w = filter.clone();
                let tx_w = result_tx.clone();
                let cancel_tx_w = cancel_tx.clone();
                let mut cancel_rx_w = cancel_rx.clone();
                let passed_w = passed_count.clone();
                let rejected_w = rejected_count.clone();
                let error_w = error_count.clone();
                let in_tok_w = in_tokens_total.clone();
                let out_tok_w = out_tokens_total.clone();
                let fatal_w = fatal_error.clone();
                let pb_w = pb.clone();

                handles.push(tokio::spawn(async move {
                    loop {
                        if *cancel_rx_w.borrow() {
                            break;
                        }
                        let item_opt = tokio::select! {
                            biased;
                            _ = wait_for_cancel(&mut cancel_rx_w) => break,
                            msg = async {
                                let mut guard = rx_lock.lock().await;
                                guard.recv().await
                            } => msg,
                        };
                        let Some(work) = item_opt else {
                            break;
                        };

                        let verdict = match filter_w.evaluate_record(&work.text).await {
                            Ok(v) => v,
                            Err(e) => CurateVerdict {
                                passed: false,
                                rejection_reasons: vec![format!("API Error: {}", e)],
                                outcome: RowOutcome::Error,
                                is_fatal_error: false,
                                ..Default::default()
                            },
                        };

                        if verdict.is_fatal_error {
                            let already_cancelled = *cancel_rx_w.borrow();
                            let is_cancel_err = verdict
                                .rejection_reasons
                                .iter()
                                .any(|r| r.contains("Request cancelled"));
                            if already_cancelled && is_cancel_err {
                                break;
                            }
                            let msg = if verdict.rejection_reasons.is_empty() {
                                "Fatal API error".to_string()
                            } else {
                                verdict.rejection_reasons.join("; ")
                            };
                            {
                                let mut guard = fatal_w.lock().unwrap_or_else(|e| e.into_inner());
                                if guard.is_none() {
                                    *guard = Some(msg);
                                }
                            }
                            let _ = cancel_tx_w.send(true);
                            record_verdict_counters(
                                &verdict,
                                &passed_w,
                                &rejected_w,
                                &error_w,
                                &in_tok_w,
                                &out_tok_w,
                                &pb_w,
                            );
                            let _ = tx_w
                                .send(WriterItem {
                                    verdict,
                                    raw: work.raw,
                                    hash: work.hash,
                                    batch: work.batch,
                                })
                                .await;
                            break;
                        }

                        record_verdict_counters(
                            &verdict,
                            &passed_w,
                            &rejected_w,
                            &error_w,
                            &in_tok_w,
                            &out_tok_w,
                            &pb_w,
                        );

                        if tx_w
                            .send(WriterItem {
                                verdict,
                                raw: work.raw,
                                hash: work.hash,
                                batch: work.batch,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }));
            }
            handles
        };

        let mut cancel_coord = cancel_rx.clone();
        loop {
            if *cancel_coord.borrow() {
                break;
            }
            let item = tokio::select! {
                biased;
                _ = wait_for_cancel(&mut cancel_coord) => break,
                msg = record_rx.recv() => msg,
            };
            let Some(rec) = item else {
                break;
            };

            let hash = sha256_bytes(rec.raw.as_bytes());
            if seen.contains(&hash) {
                skipped_count.fetch_add(1, Ordering::Relaxed);
                continue;
            }

            // Inversion: run secret_scan + pre_filter_sanity_ex BEFORE dispatching to API workers / rate limiter.
            let pre_verdict = filter.evaluate_dry_run(&rec.text);
            if !pre_verdict.passed || config.dry_run {
                record_verdict_counters(
                    &pre_verdict,
                    &passed_count,
                    &rejected_count,
                    &error_count,
                    &in_tokens_total,
                    &out_tokens_total,
                    &pb,
                );
                let send_res = tokio::select! {
                    biased;
                    _ = wait_for_cancel(&mut cancel_coord) => break,
                    s = result_tx.send(WriterItem {
                        verdict: pre_verdict,
                        raw: rec.raw,
                        hash,
                        batch: rec.batch,
                    }) => s,
                };
                if send_res.is_err() {
                    break;
                }
                continue;
            }

            let work_res = tokio::select! {
                biased;
                _ = wait_for_cancel(&mut cancel_coord) => break,
                s = work_tx.send(WorkItem {
                    text: rec.text,
                    raw: rec.raw,
                    hash,
                    batch: rec.batch,
                }) => s,
            };
            if work_res.is_err() {
                break;
            }
        }

        drop(record_rx);
        drop(work_tx);

        for h in worker_handles {
            let _ = h.await;
        }
        drop(result_tx);

        if let Some(h) = ctrl_c_handle {
            h.abort();
        }

        let cancelled = *cancel_rx.borrow();
        let interrupted = interrupted_flag.load(Ordering::SeqCst);
        let fatal_msg = fatal_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        let producer_res = if (cancelled || interrupted) && is_stdin {
            None
        } else {
            Some(producer.await)
        };

        match writer_handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => anyhow::bail!("Writer failed: {}", e),
            Err(e) => anyhow::bail!("Writer task failed: {}", e),
        }

        if let Some(p_res) = producer_res {
            if !cancelled && !interrupted {
                match p_res {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => anyhow::bail!("Failed to read dataset: {}", e),
                    Err(e) => anyhow::bail!("Reader task failed: {}", e),
                }
            }
        }

        let passed = passed_count.load(Ordering::Relaxed);
        let rejected = rejected_count.load(Ordering::Relaxed);
        let errors = error_count.load(Ordering::Relaxed);
        let skipped = skipped_count.load(Ordering::Relaxed);
        let total = passed + rejected + errors;
        let input_tokens = in_tokens_total.load(Ordering::Relaxed);
        let output_tokens = out_tokens_total.load(Ordering::Relaxed);

        pb.finish_with_message(if fatal_msg.is_some() {
            "Aborted (fatal API error)!"
        } else if interrupted {
            "Interrupted (partial progress flushed)!"
        } else {
            "Done!"
        });

        let estimated_cost_usd = if config.dry_run {
            None
        } else if input_tokens > 0 {
            Some(input_tokens as f64 * 0.042 / 1_000_000.0)
        } else if total > 0 {
            Some((total as f64 * 350.0 / 1_000_000.0) * 0.042)
        } else {
            Some(0.0)
        };

        let manifest = ManifestPayload {
            tool_version: env!("CARGO_PKG_VERSION"),
            model: &config.model,
            preset: &config.preset_name,
            format: config.format.as_str(),
            input: &config.input_display,
            concurrency: config.concurrency,
            rps: config.rps,
            tps: config.tps,
            resume: config.resume,
            skip_errors: config.skip_errors,
            dry_run: config.dry_run,
            column: config.columns.as_deref(),
            input_rows: total,
            skipped_rows: skipped,
            clean_rows: passed,
            rejected_rows: rejected,
            errors,
            input_tokens,
            output_tokens,
            interrupted,
            estimated_cost_usd,
        };
        let manifest_json =
            serde_json::to_string_pretty(&manifest).context("Failed to serialize manifest.json")?;
        std::fs::write(config.out_dir.join("manifest.json"), manifest_json).with_context(|| {
            format!(
                "Failed to write {}",
                config.out_dir.join("manifest.json").display()
            )
        })?;

        if let Some(msg) = fatal_msg {
            anyhow::bail!("Fatal API error: {}", msg);
        }

        Ok(PipelineSummary {
            passed,
            rejected,
            errors,
            skipped,
            total,
            input_tokens,
            output_tokens,
            interrupted,
        })
    }
}

pub use pipeline::{
    CuratePipeline, InputSource, OutputFormat, PipelineConfig, PipelineSummary,
    is_remote_parquet_url, resolve_remote_url, run_pipeline,
};

#[cfg(feature = "python")]
use pyo3::prelude::*;

#[cfg(feature = "python")]
#[pyclass]
pub struct PyJevCurator {
    api_key: String,
    preset_name: String,
    preset_cfg: PresetConfig,
    model: String,
    endpoint: Option<String>,
    filter: filter::CurateFilter,
    runtime: tokio::runtime::Runtime,
}

#[cfg(feature = "python")]
#[pymethods]
impl PyJevCurator {
    #[new]
    #[pyo3(signature = (api_key, preset, model=None, endpoint=None))]
    pub fn new(
        api_key: String,
        preset: String,
        model: Option<String>,
        endpoint: Option<String>,
    ) -> PyResult<Self> {
        let preset_cfg = presets::PresetConfig::load(&preset)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        let effective_model = model
            .filter(|m| !m.trim().is_empty())
            .unwrap_or_else(|| "jev-latest".to_string());
        let mut client =
            client::JevClient::new_with_model(api_key.clone(), effective_model.clone());
        if let Some(ref ep) = endpoint {
            client = client
                .with_endpoint(ep.clone())
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        Ok(Self {
            api_key,
            preset_name: preset,
            preset_cfg: preset_cfg.clone(),
            model: effective_model,
            endpoint,
            filter: filter::CurateFilter::new(client, preset_cfg),
            runtime,
        })
    }

    fn filter_text(&self, py: Python<'_>, text: String) -> PyResult<Py<PyAny>> {
        let verdict = py
            .detach(|| self.runtime.block_on(self.filter.evaluate_record(&text)))
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        let d = pyo3::types::PyDict::new(py);
        d.set_item("passed", verdict.passed)?;
        d.set_item("rejection_reasons", verdict.rejection_reasons)?;
        d.set_item("scores", verdict.scores)?;
        d.set_item("nouls", verdict.nouls)?;
        Ok(d.into_any().unbind())
    }

    #[pyo3(signature = (input, out="./curated", dry_run=false, concurrency=32))]
    fn filter_file(
        &self,
        py: Python<'_>,
        input: &str,
        out: &str,
        dry_run: bool,
        concurrency: usize,
    ) -> PyResult<Py<PyAny>> {
        if concurrency == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "concurrency must be at least 1",
            ));
        }

        let input_source = if let Some(url) = resolve_remote_url(input) {
            if is_remote_parquet_url(&url) {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "Remote .parquet streaming is not supported directly ({}); download the file locally first",
                    url
                )));
            }
            InputSource::RemoteUrl(url)
        } else if input.starts_with("hf://") {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "Invalid hf:// URI '{}'. Expected hf://datasets/<owner>/<repo>/<path>",
                input
            )));
        } else {
            let p = std::path::PathBuf::from(input);
            if !p.exists() {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "Input not found: {}",
                    p.display()
                )));
            }
            InputSource::File(p)
        };

        let cfg = PipelineConfig {
            input: input_source,
            input_display: input.to_string(),
            out_dir: std::path::PathBuf::from(out),
            preset_name: self.preset_name.clone(),
            preset: self.preset_cfg.clone(),
            model: self.model.clone(),
            api_key: self.api_key.clone(),
            endpoint: self.endpoint.clone(),
            allow_custom_endpoint_auth: false,
            concurrency,
            rps: 20.0,
            tps: None,
            dry_run,
            format: OutputFormat::Jsonl,
            resume: false,
            skip_errors: false,
            stdout: false,
            columns: None,
            show_progress: false,
            listen_ctrl_c: false,
        };

        let summary = py
            .detach(|| self.runtime.block_on(run_pipeline(cfg)))
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;

        let d = pyo3::types::PyDict::new(py);
        d.set_item("passed", summary.passed)?;
        d.set_item("rejected", summary.rejected)?;
        d.set_item("errors", summary.errors)?;
        d.set_item("total", summary.total)?;
        Ok(d.into_any().unbind())
    }
}

#[cfg(feature = "python")]
#[pymodule]
fn jev_curate(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyJevCurator>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::ByteLineFramer;
    use arrow::array::{ArrayRef, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::arrow_writer::ArrowWriter;
    use std::fs::File;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn base_config(input: InputSource, input_display: String, out_dir: PathBuf) -> PipelineConfig {
        PipelineConfig {
            input,
            input_display,
            out_dir,
            preset_name: "reasoning-math".to_string(),
            preset: PresetConfig::reasoning_math(),
            model: "jev-latest".to_string(),
            api_key: "test-key".to_string(),
            endpoint: None,
            allow_custom_endpoint_auth: false,
            concurrency: 4,
            rps: 0.0,
            tps: None,
            dry_run: true,
            format: OutputFormat::Jsonl,
            resume: false,
            skip_errors: false,
            stdout: false,
            columns: None,
            show_progress: false,
            listen_ctrl_c: false,
        }
    }

    #[tokio::test]
    async fn test_pipeline_dry_run_audit_12_fields_and_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let out = dir.path().join("out");

        {
            let mut f = File::create(&input).unwrap();
            writeln!(
                f,
                "{{\"text\": \"Valid derivation: x^2 - 1 = (x - 1)(x + 1).\"}}"
            )
            .unwrap();
            writeln!(f, "{{\"text\": \"short\"}}").unwrap();
            writeln!(
                f,
                "{{\"text\": \"Leaked hf_1234567890abcdefghijklmnop token\"}}"
            )
            .unwrap();
        }

        let mut cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg.tps = Some(1000.0);

        let summary = run_pipeline(cfg).await.unwrap();
        assert_eq!(summary.passed, 1);
        assert_eq!(summary.rejected, 2);
        assert_eq!(summary.errors, 0);
        assert_eq!(summary.skipped, 0);
        assert_eq!(summary.total, 3);

        let audit_text = std::fs::read_to_string(out.join("audit.jsonl")).unwrap();
        let audit_lines: Vec<&str> = audit_text.lines().collect();
        assert_eq!(audit_lines.len(), 3);
        let first: serde_json::Value = serde_json::from_str(audit_lines[0]).unwrap();
        for key in [
            "row_id",
            "row_number",
            "decision",
            "rejection_reasons",
            "scores",
            "nouls",
            "choices",
            "probabilities",
            "input_tokens",
            "output_tokens",
            "truncated",
            "model",
        ] {
            assert!(first.get(key).is_some(), "audit missing field '{}'", key);
        }

        let manifest: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(out.join("manifest.json")).unwrap())
                .unwrap();
        assert_eq!(manifest["dry_run"], true);
        assert_eq!(manifest["concurrency"], 4);
        assert_eq!(manifest["rps"], 0.0);
        assert_eq!(manifest["tps"], 1000.0);
        assert_eq!(manifest["format"], "jsonl");
        assert_eq!(manifest["resume"], false);
        assert!(
            manifest.get("estimated_cost_usd").is_none(),
            "dry_run must skip API cost estimate"
        );
    }

    #[tokio::test]
    async fn test_pipeline_inversion_skips_api_for_secrets_and_sanity() {
        let mock_server = MockServer::start().await;
        let ok_resp = serde_json::json!({
            "answers": {
                "has_circular_reasoning": { "noul": 0.05 },
                "reasoning_depth": { "score": 4.2, "confidence": 0.92 }
            },
            "usage": { "input_tokens": 50, "output_tokens": 10 }
        });
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&ok_resp))
            .expect(1)
            .mount(&mock_server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let out = dir.path().join("out");
        std::fs::write(
            &input,
            concat!(
                "{\"text\": \"Valid mathematical proof: 2 + 2 = 4 by Peano axioms.\"}\n",
                "{\"text\": \"Secret sk-proj-abcdefghijklmnopqrstuvwxyz123456\"}\n",
                "{\"text\": \"tiny\"}\n"
            ),
        )
        .unwrap();

        let mut cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg.dry_run = false;
        cfg.endpoint = Some(format!("{}/v1/systemone", mock_server.uri()));

        let summary = run_pipeline(cfg).await.unwrap();
        assert_eq!(summary.passed, 1);
        assert_eq!(summary.rejected, 2);
        assert_eq!(summary.errors, 0);
        assert_eq!(summary.input_tokens, 50);
        assert_eq!(summary.output_tokens, 10);
    }

    #[tokio::test]
    async fn test_pipeline_fatal_error_triggers_cancellation() {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
            .mount(&mock_server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let out = dir.path().join("out");
        {
            let mut f = File::create(&input).unwrap();
            for i in 0..10 {
                writeln!(
                    f,
                    "{{\"text\": \"Valid math equation step number {}.\"}}",
                    i
                )
                .unwrap();
            }
        }

        let mut cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg.dry_run = false;
        cfg.endpoint = Some(format!("{}/v1/systemone", mock_server.uri()));

        let err = run_pipeline(cfg).await.unwrap_err();
        assert!(err.to_string().contains("401"), "got err: {}", err);
        assert!(out.join("manifest.json").exists());
    }

    #[tokio::test]
    async fn test_pipeline_nonfatal_error_recorded() {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after-ms", "1"))
            .mount(&mock_server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let out = dir.path().join("out");
        std::fs::write(
            &input,
            "{\"text\": \"Valid mathematical reasoning step to test transient 429.\"}\n",
        )
        .unwrap();

        let mut cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg.dry_run = false;
        cfg.concurrency = 1;
        cfg.endpoint = Some(format!("{}/v1/systemone", mock_server.uri()));

        let summary = run_pipeline(cfg).await.unwrap();
        assert_eq!(summary.errors, 1);
        assert_eq!(summary.passed, 0);
        let errors_txt = std::fs::read_to_string(out.join("errors.jsonl")).unwrap();
        assert_eq!(errors_txt.lines().count(), 1);
    }

    #[tokio::test]
    async fn test_pipeline_resume_clean_with_record_key_and_skip_errors() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let out = dir.path().join("out");
        std::fs::create_dir_all(&out).unwrap();

        // User's clean row intentionally has a `"record"` field!
        let clean_row = "{\"text\":\"Valid clean record with enough length\",\"record\":\"decoy\"}";
        let err_row = "{\"text\":\"Errored record that should be retried by default\"}";
        std::fs::write(&input, format!("{}\n{}\n", clean_row, err_row)).unwrap();
        std::fs::write(out.join("clean.jsonl"), format!("{}\n", clean_row)).unwrap();
        std::fs::write(
            out.join("errors.jsonl"),
            format!(
                "{}\n",
                serde_json::json!({"record": err_row, "error": "HTTP 500"})
            ),
        )
        .unwrap();

        // Default resume (`skip_errors = false`) skips clean_row, re-evaluates err_row
        let mut cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg.resume = true;
        cfg.skip_errors = false;

        let s1 = run_pipeline(cfg).await.unwrap();
        assert_eq!(s1.skipped, 1, "clean row with 'record' key must be skipped");
        assert_eq!(s1.total, 1, "only err_row should be re-evaluated");
        assert_eq!(s1.passed, 1);

        let clean_lines: Vec<String> = std::fs::read_to_string(out.join("clean.jsonl"))
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(clean_lines.len(), 2);

        // Now test `skip_errors = true` skips prior errors.jsonl
        let mut cfg2 = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        cfg2.resume = true;
        cfg2.skip_errors = true;
        // Write another error entry to verify it gets skipped
        let extra_err = "{\"text\":\"Second errored record with enough text length\"}";
        std::fs::write(&input, format!("{}\n{}\n", clean_row, extra_err)).unwrap();
        std::fs::write(
            out.join("errors.jsonl"),
            format!(
                "{}\n",
                serde_json::json!({"record": extra_err, "error": "timeout"})
            ),
        )
        .unwrap();

        let s2 = run_pipeline(cfg2).await.unwrap();
        assert_eq!(s2.skipped, 2);
        assert_eq!(s2.total, 0);
    }

    #[tokio::test]
    async fn test_pipeline_parquet_resume_parts_and_no_clean_jsonl() {
        let dir = tempfile::tempdir().unwrap();
        let pq_in = dir.path().join("in.parquet");
        let out = dir.path().join("out");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        let write_pq = |ids: Vec<i32>, bodies: Vec<&str>| {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(bodies)) as ArrayRef,
                ],
            )
            .unwrap();
            let file = File::create(&pq_in).unwrap();
            let mut w = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        };

        write_pq(vec![1, 2], vec!["First valid parquet record here", "bad"]);

        let mut cfg = base_config(
            InputSource::File(pq_in.clone()),
            pq_in.display().to_string(),
            out.clone(),
        );
        cfg.format = OutputFormat::Parquet;
        cfg.columns = Some(vec!["body".to_string()]);

        let s1 = run_pipeline(cfg.clone()).await.unwrap();
        assert_eq!(s1.passed, 1);
        assert_eq!(s1.rejected, 1);
        assert!(
            !out.join("clean.jsonl").exists(),
            "clean.jsonl must NOT be created for --format parquet"
        );
        assert!(out.join("clean.parquet").exists());

        // Append a new passing row and resume
        write_pq(
            vec![1, 2, 3],
            vec![
                "First valid parquet record here",
                "bad",
                "Second valid parquet record here",
            ],
        );
        cfg.resume = true;
        let s2 = run_pipeline(cfg).await.unwrap();
        assert_eq!(s2.skipped, 2);
        assert_eq!(s2.passed, 1);
        assert_eq!(s2.total, 1);
        assert!(out.join("clean.parquet").exists());
        assert!(out.join("clean.part-00000.parquet").exists());

        let count_rows = |p: &Path| -> usize {
            let r = ParquetRecordBatchReaderBuilder::try_new(File::open(p).unwrap())
                .unwrap()
                .build()
                .unwrap();
            r.map(|b| b.unwrap().num_rows()).sum()
        };
        assert_eq!(count_rows(&out.join("clean.parquet")), 1);
        assert_eq!(count_rows(&out.join("clean.part-00000.parquet")), 1);
    }

    #[tokio::test]
    async fn test_pipeline_empty_input_writes_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("empty.jsonl");
        let out = dir.path().join("out");
        std::fs::write(&input, "").unwrap();

        let cfg = base_config(
            InputSource::File(input.clone()),
            input.display().to_string(),
            out.clone(),
        );
        let summary = run_pipeline(cfg).await.unwrap();
        assert_eq!(summary.total, 0);
        assert!(out.join("manifest.json").exists());
    }

    #[test]
    fn test_byte_line_framer_splits_multibyte_utf8_cleanly_and_enforces_cap() {
        let mut framer = ByteLineFramer::new(1024);
        let line1 = "{\"text\":\"Hello αβγ 🚀\"}\n{\"text\":\"Second";
        let bytes = line1.as_bytes();
        // Split right inside the 4-byte rocket emoji!
        let rocket_pos = line1.find('🚀').unwrap();
        let split_at = rocket_pos + 2;

        let out1 = framer.push_chunk(&bytes[..split_at]).unwrap();
        assert!(out1.is_empty());

        let out2 = framer.push_chunk(&bytes[split_at..]).unwrap();
        assert_eq!(out2, vec!["{\"text\":\"Hello αβγ 🚀\"}"]);

        let tail = framer.push_chunk(b" line\"}\r\n").unwrap();
        assert_eq!(tail, vec!["{\"text\":\"Second line\"}"]);
        assert_eq!(framer.finish().unwrap(), None);

        // Max line cap check
        let mut small_framer = ByteLineFramer::new(16);
        assert!(small_framer.push_chunk(b"0123456789abcdefg").is_err());
    }

    #[test]
    fn test_remote_url_and_parquet_detection() {
        assert_eq!(
            resolve_remote_url("hf://datasets/org/repo/sub/train.jsonl"),
            Some(
                "https://huggingface.co/datasets/org/repo/resolve/main/sub/train.jsonl".to_string()
            )
        );
        assert_eq!(resolve_remote_url("hf://datasets/org/repo"), None);
        assert!(is_remote_parquet_url(
            "https://huggingface.co/datasets/org/repo/resolve/main/train.parquet?download=true"
        ));
        assert!(!is_remote_parquet_url(
            "https://huggingface.co/datasets/org/repo/resolve/main/train.jsonl"
        ));
    }
}
