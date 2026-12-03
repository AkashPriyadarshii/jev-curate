# AGENTS.md — jev-curate

## Architecture & Project Directives
`jev-curate` is a high-throughput synthetic and pretraining dataset sifter powered by TypeSafe AI's Jev model (`jev-1.13.0` / `jev-latest` at `https://api.typesafe.ai/v1/systemone`).

- **Target Speed:** 20 req/sec client limiter default per worker node (`23.97`/`24.0 rows/sec` in rate-limiter-clamped local `wiremock` bench); 1,500+ records/sec cluster target (subject to TypeSafe org quota: `80 req/s`, `100k tok/s` default).
- **Cost:** ~$0.042 per million input tokens; output unmetered.
- **Core Engine:** Pure Rust multi-threaded streaming core with Arrow/Parquet integration + PyO3 Python bindings.
- **I/O Formats:** Parquet (`.parquet`) and JSON Lines (`.jsonl`).

## Build & Test Pipeline
```bash
# Rust core
cargo build --release
cargo test

# Python bindings (via maturin)
maturin develop
python -m unittest tests/test_python.py
```

## Key Files
| File | Purpose |
|---|---|
| `src/lib.rs` | PyO3 module interface and public Rust crate entrypoint |
| `src/main.rs` | Standalone CLI binary (`jev-curate`) — streaming pipeline, outputs, `--dry-run`/`--format`/`--model`/`--resume`/`--stdout`/`--column` |
| `src/client.rs` | TypeSafe AI HTTP client (fan-out, retry, timeouts) |
| `src/filter.rs` | Host sanity + secret scan + Jev evaluation pipeline |
| `src/parquet_io.rs` | Parquet/JSONL reader (batch + streaming) + JSONL/Parquet writer |
| `src/rate_limiter.rs` | Token-bucket rate limiter (20 req/sec) |
| `src/presets.rs` | Evaluation rubrics (3 presets + YAML/JSON file) |

## Constraints & Rules
- **One record, one request:** All questions for a row run together via speculative fan-out.
- **Context guard:** Enforce 32k-char (~8k-token) ceiling; drop blank and padding lines before API.
- **Fail-closed:** Missing answer or `Score`/`Choice` confidence below `min_confidence` → reject (`Noul` skips `min_confidence` because its `[0.0, 1.0]` probability encodes certainty directly). Secrets are scanned before any call and never sent.
- **Bounded streaming:** Records stream incrementally; never materialize the full dataset.
- **Outputs:** Five files in `--out`: `clean.jsonl` (or `clean.part-*.parquet` / `clean.parquet` with `--format parquet`) + `rejected.jsonl` + `errors.jsonl` + `audit.jsonl` (`row_id`, `row_number`, `decision`, `rejection_reasons`, `scores`, `nouls`, `choices`, `probabilities`, `input_tokens`, `output_tokens`, `truncated`, `model`) + `manifest.json`.
- **Exit codes:** `0` = success, `1` = fatal CLI/auth/validation/IO error, `2` = completed with row-level `errors.jsonl` failures, `130` = Ctrl+C interrupt.
- **Tests are offline:** `cargo test` uses an in-process `wiremock` server, no API credits needed.
