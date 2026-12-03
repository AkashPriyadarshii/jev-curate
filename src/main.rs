use clap::{Parser, Subcommand};
use jev_curate::{
    InputSource, OutputFormat, PipelineConfig, PresetConfig, is_remote_parquet_url,
    resolve_remote_url, run_pipeline,
};
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    name = "jev-curate",
    author = "Akash Priyadarshi",
    version = env!("CARGO_PKG_VERSION"),
    about = "High-Throughput Synthetic & Pretraining Dataset Sifter Powered by TypeSafe AI (Jev)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Stream and sift a dataset using TypeSafe AI Jev evaluation rubrics
    Filter {
        /// Path to input .parquet/.jsonl dataset, '-' for stdin, or hf://datasets/... / https://...
        input: String,

        /// Pre-built evaluation preset (reasoning-math, anti-sycophancy, code-correctness) or path to .yaml/.json
        #[arg(short, long, default_value = "reasoning-math")]
        preset: String,

        /// Output directory for clean, rejected, errors, audit, and manifest files
        #[arg(short, long, default_value = "./curated/")]
        out: PathBuf,

        /// Worker concurrency
        #[arg(short, long, default_value_t = 32)]
        concurrency: usize,

        /// Dry-run mode: host pre-filters only, no API calls
        #[arg(long)]
        dry_run: bool,

        /// Model name (or set JEV_MODEL env)
        #[arg(long, env = "JEV_MODEL", default_value = "jev-latest")]
        model: String,

        /// Custom API endpoint URL (or set TYPESAFE_ENDPOINT env)
        #[arg(long, env = "TYPESAFE_ENDPOINT")]
        endpoint: Option<String>,

        /// Output format: jsonl (default) or parquet
        #[arg(long, default_value = "jsonl")]
        format: String,

        /// Resume from existing outputs without truncating
        #[arg(long)]
        resume: bool,

        /// When used with --resume, also skip records recorded in errors.jsonl
        #[arg(long)]
        skip_errors: bool,

        /// Emit clean rows to stdout (for Unix pipe streaming)
        #[arg(long)]
        stdout: bool,

        /// Column name(s) to extract text from (single or comma-separated)
        #[arg(long)]
        column: Option<String>,

        /// Request rate limit in requests/sec (0.0 = uncapped)
        #[arg(long, default_value_t = 20.0)]
        rps: f64,

        /// Optional token rate limit in tokens/sec
        #[arg(long)]
        tps: Option<f64>,

        /// Allow sending Authorization: Bearer header to custom non-loopback endpoints
        #[arg(long)]
        allow_custom_endpoint_auth: bool,
    },
}

async fn run_cli() -> anyhow::Result<u8> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Filter {
            input,
            preset,
            out,
            concurrency,
            dry_run,
            model,
            endpoint,
            format,
            resume,
            skip_errors,
            stdout,
            column,
            rps,
            tps,
            allow_custom_endpoint_auth,
        } => {
            let effective_endpoint = endpoint
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let effective_model = if model.trim().is_empty() {
                "jev-latest".to_string()
            } else {
                model
            };
            let api_key = match std::env::var("TYPESAFE_API_KEY") {
                Ok(k) if !k.trim().is_empty() => k,
                _ if dry_run || effective_endpoint.is_some() => "dummy".to_string(),
                _ => {
                    anyhow::bail!(
                        "TYPESAFE_API_KEY not set. Refusing non-dry-run without a key. Set TYPESAFE_API_KEY or use --dry-run."
                    );
                }
            };

            let output_format = match format.as_str() {
                "jsonl" => OutputFormat::Jsonl,
                "parquet" => OutputFormat::Parquet,
                other => {
                    anyhow::bail!("Unsupported format '{}'. Use 'jsonl' or 'parquet'.", other);
                }
            };

            if stdout && output_format == OutputFormat::Parquet {
                anyhow::bail!("--stdout is only supported with --format jsonl");
            }

            let columns: Option<Vec<String>> = match column.as_deref() {
                Some(c) => {
                    let parsed: Vec<String> = c
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if parsed.is_empty() {
                        anyhow::bail!("--column cannot be empty");
                    }
                    Some(parsed)
                }
                None => None,
            };

            let input_source = if input == "-" {
                InputSource::Stdin
            } else if let Some(url) = resolve_remote_url(&input) {
                if is_remote_parquet_url(&url) {
                    anyhow::bail!(
                        "Remote .parquet streaming is not supported directly ({}); please download the .parquet file locally first.",
                        url
                    );
                }
                InputSource::RemoteUrl(url)
            } else if input.starts_with("hf://") {
                anyhow::bail!(
                    "Invalid hf:// URI '{}'. Expected hf://datasets/<owner>/<repo>/<path>",
                    input
                );
            } else {
                let p = PathBuf::from(&input);
                if !p.exists() {
                    anyhow::bail!(
                        "Input not found: {}. Check path and try again.",
                        p.display()
                    );
                }
                InputSource::File(p)
            };

            let preset_cfg = PresetConfig::load(&preset)?;

            let use_color =
                std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none();
            let version = env!("CARGO_PKG_VERSION");
            if use_color {
                eprintln!("\x1b[1;36m=== jev-curate v{} (beta) ===\x1b[0m", version);
            } else {
                eprintln!("=== jev-curate v{} (beta) ===", version);
            }
            eprintln!("Input:       {}", input);
            eprintln!(
                "Preset:      {} ({})",
                preset_cfg.name, preset_cfg.description
            );
            eprintln!("Model:       {}", effective_model);
            eprintln!("Output Dir:  {}", out.display());
            eprintln!("Format:      {}", output_format.as_str());
            eprintln!("Concurrency: {}", concurrency);
            if let Some(ref ep) = effective_endpoint {
                eprintln!("Endpoint:    {}", ep);
            }
            if dry_run {
                eprintln!("Mode:        dry-run (host-only, no Jev calls)");
            }

            let cfg = PipelineConfig {
                input: input_source,
                input_display: input,
                out_dir: out.clone(),
                preset_name: preset,
                preset: preset_cfg,
                model: effective_model.clone(),
                api_key,
                endpoint: effective_endpoint,
                allow_custom_endpoint_auth,
                concurrency,
                rps,
                tps,
                dry_run,
                format: output_format,
                resume,
                skip_errors,
                stdout,
                columns,
                show_progress: true,
                listen_ctrl_c: true,
            };

            let summary = run_pipeline(cfg).await?;

            if summary.total == 0 {
                if summary.skipped > 0 {
                    eprintln!(
                        "No new records to filter ({} skipped via --resume).",
                        summary.skipped
                    );
                } else {
                    eprintln!("No records found to filter.");
                }
                if summary.interrupted {
                    return Ok(130);
                }
                return Ok(0);
            }

            if use_color {
                eprintln!("\n\x1b[1;32m=== Sift Complete ===\x1b[0m");
            } else {
                eprintln!("\n=== Sift Complete ===");
            }
            let clean_label = if stdout {
                "(stdout)".to_string()
            } else if output_format == OutputFormat::Parquet {
                if resume {
                    out.join("clean.part-*.parquet").display().to_string()
                } else {
                    out.join("clean.parquet").display().to_string()
                }
            } else {
                out.join("clean.jsonl").display().to_string()
            };
            eprintln!("Clean Output:    {} ({} rows)", clean_label, summary.passed);
            eprintln!(
                "Rejected Log:    {} ({} rows)",
                out.join("rejected.jsonl").display(),
                summary.rejected
            );
            eprintln!(
                "Errors Log:      {} ({} rows)",
                out.join("errors.jsonl").display(),
                summary.errors
            );
            if summary.skipped > 0 {
                eprintln!("Skipped (resume): {} rows", summary.skipped);
            }
            eprintln!("Model:           {}", effective_model);
            eprintln!(
                "Pass Rate:       {:.2}%",
                (summary.passed as f64 / summary.total as f64) * 100.0
            );
            if !dry_run {
                if summary.input_tokens > 0 {
                    eprintln!(
                        "Input Tokens:    {} (actual from API)",
                        summary.input_tokens
                    );
                    eprintln!(
                        "Estimated Cost:  ${:.5} (at $0.042/Mtok)",
                        summary.input_tokens as f64 * 0.042 / 1_000_000.0
                    );
                } else {
                    eprintln!(
                        "Estimated Cost:  ${:.5} (at $0.042/Mtok, 350 tok/row est.)",
                        (summary.total as f64 * 350.0 / 1_000_000.0) * 0.042
                    );
                }
            }

            if summary.interrupted {
                Ok(130)
            } else if summary.errors > 0 {
                Ok(2)
            } else {
                Ok(0)
            }
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run_cli().await {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("Error: {:#}", e);
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_parses_wave2_flags_and_defaults() {
        let cli = Cli::try_parse_from([
            "jev-curate",
            "filter",
            "data.jsonl",
            "--dry-run",
            "--rps",
            "0.0",
            "--tps",
            "50000",
            "--skip-errors",
            "--allow-custom-endpoint-auth",
            "--column",
            "prompt,response",
        ])
        .unwrap();

        let Commands::Filter {
            input,
            rps,
            tps,
            skip_errors,
            allow_custom_endpoint_auth,
            column,
            model,
            concurrency,
            ..
        } = cli.command;

        assert_eq!(input, "data.jsonl");
        assert_eq!(rps, 0.0);
        assert_eq!(tps, Some(50000.0));
        assert!(skip_errors);
        assert!(allow_custom_endpoint_auth);
        assert_eq!(column.as_deref(), Some("prompt,response"));
        assert_eq!(concurrency, 32);
        assert!(!model.is_empty());
    }
}
