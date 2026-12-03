use arrow::array::{ArrayRef, Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;
use std::collections::HashSet;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_jev-curate"))
}

fn write_parquet(path_out: &Path, schema: Arc<Schema>, batch: &RecordBatch) {
    let file = File::create(path_out).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn read_parquet_ids_from_file(pq_file: &Path) -> Vec<i32> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(pq_file).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut ids = Vec::new();
    for batch_res in reader {
        let batch = batch_res.unwrap();
        let col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for idx in 0..col.len() {
            ids.push(col.value(idx));
        }
    }
    ids
}

fn collect_clean_parquet_files(out_dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(out_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|x| x.path()))
        .filter(|p| {
            p.is_file()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("clean") && n.ends_with(".parquet"))
        })
        .collect();
    files.sort();
    files
}

fn read_manifest(out_dir: &Path) -> serde_json::Value {
    let raw = std::fs::read_to_string(out_dir.join("manifest.json")).unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn passing_mock_body() -> serde_json::Value {
    serde_json::json!({
        "answers": {
            "has_circular_reasoning": { "noul": 0.05 },
            "reasoning_depth": { "score": 4.8, "confidence": 0.95 }
        },
        "usage": { "input_tokens": 12, "output_tokens": 6 }
    })
}

fn rejecting_mock_body() -> serde_json::Value {
    serde_json::json!({
        "answers": {
            "has_circular_reasoning": { "noul": 0.95 },
            "reasoning_depth": { "score": 4.0, "confidence": 0.90 }
        },
        "usage": { "input_tokens": 12, "output_tokens": 6 }
    })
}

async fn run_cli_async(args: Vec<String>) -> Output {
    tokio::task::spawn_blocking(move || bin().args(&args).output().unwrap())
        .await
        .unwrap()
}

#[test]
fn test_cli_dry_run_streaming_over_300_rows_and_secret_scan() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.jsonl");
    let out = dir.path().join("out");

    {
        let mut f = File::create(&input).unwrap();
        for i in 0..310 {
            writeln!(
                f,
                "{{\"text\": \"Valid reasoning step {} with task-1234567890123456 and disk-cache and flask-app\"}}",
                i
            )
            .unwrap();
        }
        writeln!(
            f,
            "{{\"text\": \"Leaked key sk-proj-abcdefghijklmnopqrstuvwxyz123456 should be rejected\"}}"
        )
        .unwrap();
    }

    let output = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--concurrency",
            "8",
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let clean = std::fs::read_to_string(out.join("clean.jsonl")).unwrap();
    let rejected = std::fs::read_to_string(out.join("rejected.jsonl")).unwrap();
    let audit = std::fs::read_to_string(out.join("audit.jsonl")).unwrap();

    assert_eq!(clean.lines().count(), 310);
    assert_eq!(rejected.lines().count(), 1);
    assert!(rejected.contains("Secret scan"));
    assert_eq!(audit.lines().count(), 311);
}

#[test]
fn test_cli_resume_non_destructive() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.jsonl");
    let out = dir.path().join("out");

    {
        let mut f = File::create(&input).unwrap();
        for i in 0..3 {
            writeln!(f, "{{\"text\": \"Valid resume record number {}\"}}", i).unwrap();
        }
    }

    let status1 = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--out",
            out.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status1.success());
    assert_eq!(
        std::fs::read_to_string(out.join("clean.jsonl"))
            .unwrap()
            .lines()
            .count(),
        3
    );

    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap();
        for i in 3..5 {
            writeln!(f, "{{\"text\": \"Valid resume record number {}\"}}", i).unwrap();
        }
    }

    let status2 = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--resume",
            "--out",
            out.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(status2.success());

    let clean = std::fs::read_to_string(out.join("clean.jsonl")).unwrap();
    assert_eq!(clean.lines().count(), 5);
}

#[test]
fn test_cli_format_parquet_preserves_schema_and_rejects_jsonl() {
    let dir = tempfile::tempdir().unwrap();
    let pq_in = dir.path().join("input.parquet");
    let out = dir.path().join("out");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "Valid parquet record with enough length",
                "bad",
            ])) as ArrayRef,
        ],
    )
    .unwrap();

    {
        let file = File::create(&pq_in).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let output = bin()
        .args([
            "filter",
            pq_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "parquet",
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let pq_out = out.join("clean.parquet");
    assert!(pq_out.exists());
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&pq_out).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut total_rows = 0;
    for b in reader {
        let b = b.unwrap();
        assert_eq!(b.schema().fields().len(), 2);
        assert_eq!(b.schema().field(0).name(), "id");
        assert_eq!(b.schema().field(1).name(), "text");
        total_rows += b.num_rows();
    }
    assert_eq!(total_rows, 1);

    // JSONL input with --format parquet must return a clear error
    let jsonl_in = dir.path().join("input.jsonl");
    std::fs::write(&jsonl_in, "{\"text\": \"Valid jsonl record here\"}\n").unwrap();
    let err_out = bin()
        .args([
            "filter",
            jsonl_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "parquet",
            "--out",
            dir.path().join("out2").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!err_out.status.success());
    let stderr = String::from_utf8_lossy(&err_out.stderr);
    assert!(stderr.contains("--format parquet"));
}

#[test]
fn test_cli_custom_yaml_preset_and_parse_error() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.jsonl");
    let valid_yaml = dir.path().join("rubric.yaml");
    let invalid_yaml = dir.path().join("bad.yaml");
    let out = dir.path().join("out");

    std::fs::write(
        &input,
        "{\"text\": \"Valid record for custom yaml preset\"}\n",
    )
    .unwrap();
    std::fs::write(
        &valid_yaml,
        concat!(
            "name: custom-rubric\n",
            "description: Custom test rubric\n",
            "questions:\n",
            "  is_junk:\n",
            "    type: noul\n",
            "    instructions: Detect junk text\n",
            "min_scores: {}\n",
            "reject_nouls:\n",
            "  is_junk: 0.7\n",
            "min_confidence: 0.5\n"
        ),
    )
    .unwrap();
    std::fs::write(&invalid_yaml, "name: [unclosed\n").unwrap();

    let ok_out = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--preset",
            valid_yaml.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        ok_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    let bad_out = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--preset",
            invalid_yaml.to_str().unwrap(),
            "--out",
            dir.path().join("out2").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(stderr.contains("invalid rubric yaml"));
}

#[test]
fn test_cli_stdin_stdout_pipe_and_column_selector() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");

    let mut child = bin()
        .args([
            "filter",
            "-",
            "--dry-run",
            "--stdout",
            "--column",
            "body",
            "--out",
            out.to_str().unwrap(),
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "{{\"body\": \"Valid stdin pipe record with enough characters\", \"other\": \"x\"}}"
        )
        .unwrap();
        writeln!(
            stdin,
            "{{\"body\": \"short\", \"other\": \"long enough ignored\"}}"
        )
        .unwrap();
    }

    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout_str = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout_str.lines().count(), 1);
    assert!(stdout_str.contains("Valid stdin pipe record"));
}

#[test]
fn test_cli_column_selects_non_default_parquet_column() {
    let dir = tempfile::tempdir().unwrap();
    let pq_in = dir.path().join("multi_col.parquet");
    let out_pq = dir.path().join("out_pq");
    let out_jsonl = dir.path().join("out_jsonl");

    // Planted defect check: if `cols` were shadowed to `None`, ParquetTextPlan would pick `text`
    // instead of `alt_text`, flipping which row passes (row 1 would fail, row 2 would pass).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("alt_text", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "bad",
                "Valid default text column that must be ignored when --column alt_text is passed",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "Valid non-default alt_text payload with enough characters",
                "tiny",
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet(&pq_in, schema, &batch);

    let out1 = bin()
        .args([
            "filter",
            pq_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "parquet",
            "--column",
            "alt_text",
            "--out",
            out_pq.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out1.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out1.stderr)
    );

    assert_eq!(
        read_parquet_ids_from_file(&out_pq.join("clean.parquet")),
        vec![1]
    );
    let rejected_pq = std::fs::read_to_string(out_pq.join("rejected.jsonl")).unwrap();
    let rejected_lines: Vec<&str> = rejected_pq.lines().collect();
    assert_eq!(rejected_lines.len(), 1);
    let rej_entry: serde_json::Value = serde_json::from_str(rejected_lines[0]).unwrap();
    let rej_rec: serde_json::Value =
        serde_json::from_str(rej_entry["record"].as_str().unwrap()).unwrap();
    assert_eq!(rej_rec["id"], 2);
    let manifest = read_manifest(&out_pq);
    assert_eq!(manifest["column"], serde_json::json!(["alt_text"]));

    // Also verify Parquet -> JSONL output path honors --column alt_text.
    let out2 = bin()
        .args([
            "filter",
            pq_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "jsonl",
            "--column",
            "alt_text",
            "--out",
            out_jsonl.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out2.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let clean_jsonl = std::fs::read_to_string(out_jsonl.join("clean.jsonl")).unwrap();
    assert_eq!(clean_jsonl.lines().count(), 1);
    assert!(clean_jsonl.contains("\"id\":1"));
}

#[test]
fn test_cli_parquet_resume_preserves_parts_without_clean_jsonl() {
    let dir = tempfile::tempdir().unwrap();
    let pq_in = dir.path().join("input.parquet");
    let out = dir.path().join("out");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));

    let batch1 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "First clean parquet record with enough length",
                "Second clean parquet record with enough length",
                "bad",
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet(&pq_in, schema.clone(), &batch1);

    let run1 = bin()
        .args([
            "filter",
            pq_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "parquet",
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        run1.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&run1.stderr)
    );
    assert!(
        !out.join("clean.jsonl").exists(),
        "clean.jsonl must not be created in --format parquet mode"
    );
    assert_eq!(
        read_parquet_ids_from_file(&out.join("clean.parquet")),
        vec![1, 2]
    );

    // Append two new valid rows alongside the existing 3 rows and resume.
    let batch2 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "First clean parquet record with enough length",
                "Second clean parquet record with enough length",
                "bad",
                "Fourth clean parquet record with enough length",
                "Fifth clean parquet record with enough length",
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet(&pq_in, schema, &batch2);

    let run2 = bin()
        .args([
            "filter",
            pq_in.to_str().unwrap(),
            "--dry-run",
            "--format",
            "parquet",
            "--resume",
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        run2.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&run2.stderr)
    );
    assert!(
        !out.join("clean.jsonl").exists(),
        "clean.jsonl must not be created on --format parquet --resume"
    );

    // Original clean.parquet must remain untouched (2 rows), while new part adds 4 and 5.
    assert_eq!(
        read_parquet_ids_from_file(&out.join("clean.parquet")),
        vec![1, 2]
    );
    let part_files = collect_clean_parquet_files(&out);
    assert_eq!(part_files.len(), 2);
    let mut all_ids = Vec::new();
    for f in &part_files {
        all_ids.extend(read_parquet_ids_from_file(f));
    }
    all_ids.sort();
    assert_eq!(all_ids, vec![1, 2, 4, 5]);

    let rejected = std::fs::read_to_string(out.join("rejected.jsonl")).unwrap();
    assert_eq!(rejected.lines().count(), 1);
    let manifest = read_manifest(&out);
    assert_eq!(manifest["skipped_rows"], 3);
    assert_eq!(manifest["input_rows"], 2);
    assert_eq!(manifest["clean_rows"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_resume_retries_errors_by_default_and_skips_with_flag() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(body_string_contains("Alpha"))
        .respond_with(ResponseTemplate::new(200).set_body_json(passing_mock_body()))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(body_string_contains("Beta"))
        .respond_with(
            ResponseTemplate::new(500)
                .insert_header("retry-after-ms", "1")
                .set_body_string("temporary outage"),
        )
        .mount(&mock_server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.jsonl");
    let out = dir.path().join("out");
    std::fs::write(
        &input,
        concat!(
            "{\"text\": \"Alpha valid record that passes evaluation cleanly\"}\n",
            "{\"text\": \"Beta transient error record for resume testing\"}\n"
        ),
    )
    .unwrap();

    let endpoint = format!("{}/v1/systemone", mock_server.uri());
    let run1 = run_cli_async(vec![
        "filter".into(),
        input.to_str().unwrap().into(),
        "--endpoint".into(),
        endpoint.clone(),
        "--rps".into(),
        "0.0".into(),
        "--concurrency".into(),
        "1".into(),
        "--out".into(),
        out.to_str().unwrap().into(),
    ])
    .await;
    assert_eq!(run1.status.code(), Some(2));
    assert_eq!(
        std::fs::read_to_string(out.join("clean.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(
        std::fs::read_to_string(out.join("errors.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );

    // Server recovers: subsequent requests return 200 passing.
    mock_server.reset().await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .respond_with(ResponseTemplate::new(200).set_body_json(passing_mock_body()))
        .mount(&mock_server)
        .await;

    // With --resume --skip-errors, the errored Beta row must be skipped.
    let run2_skip = run_cli_async(vec![
        "filter".into(),
        input.to_str().unwrap().into(),
        "--resume".into(),
        "--skip-errors".into(),
        "--endpoint".into(),
        endpoint.clone(),
        "--rps".into(),
        "0.0".into(),
        "--concurrency".into(),
        "1".into(),
        "--out".into(),
        out.to_str().unwrap().into(),
    ])
    .await;
    assert_eq!(run2_skip.status.code(), Some(0));
    assert_eq!(
        std::fs::read_to_string(out.join("clean.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    let m_skip = read_manifest(&out);
    assert_eq!(m_skip["skipped_rows"], 2);
    assert_eq!(m_skip["input_rows"], 0);

    // Without --skip-errors, --resume must retry Beta from errors.jsonl and promote it to clean.jsonl.
    let run2_retry = run_cli_async(vec![
        "filter".into(),
        input.to_str().unwrap().into(),
        "--resume".into(),
        "--endpoint".into(),
        endpoint,
        "--rps".into(),
        "0.0".into(),
        "--concurrency".into(),
        "1".into(),
        "--out".into(),
        out.to_str().unwrap().into(),
    ])
    .await;
    assert_eq!(run2_retry.status.code(), Some(0));
    let clean_after = std::fs::read_to_string(out.join("clean.jsonl")).unwrap();
    assert_eq!(clean_after.lines().count(), 2);
    assert!(clean_after.contains("Alpha"));
    assert!(clean_after.contains("Beta"));
    let m_retry = read_manifest(&out);
    assert_eq!(m_retry["skipped_rows"], 1);
    assert_eq!(m_retry["input_rows"], 1);
    assert_eq!(m_retry["clean_rows"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_row_conservation_including_null_parquet_cells() {
    let mock_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(body_string_contains("KeepOne"))
        .respond_with(ResponseTemplate::new(200).set_body_json(passing_mock_body()))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(body_string_contains("RejectTwo"))
        .respond_with(ResponseTemplate::new(200).set_body_json(rejecting_mock_body()))
        .mount(&mock_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/systemone"))
        .and(body_string_contains("ErrorFive"))
        .respond_with(
            ResponseTemplate::new(500)
                .insert_header("retry-after-ms", "1")
                .set_body_string("row 5 error"),
        )
        .mount(&mock_server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let pq_in = dir.path().join("conservation.parquet");
    let out = dir.path().join("out");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("KeepOne valid mathematical derivation with sufficient detail"),
                Some("RejectTwo circular argument rejected by judge rubric"),
                None,
                Some("bad"),
                Some("ErrorFive transient failure record with valid text"),
            ])) as ArrayRef,
        ],
    )
    .unwrap();
    write_parquet(&pq_in, schema, &batch);

    let endpoint = format!("{}/v1/systemone", mock_server.uri());
    let output = run_cli_async(vec![
        "filter".into(),
        pq_in.to_str().unwrap().into(),
        "--format".into(),
        "parquet".into(),
        "--endpoint".into(),
        endpoint,
        "--rps".into(),
        "0.0".into(),
        "--concurrency".into(),
        "1".into(),
        "--out".into(),
        out.to_str().unwrap().into(),
    ])
    .await;
    assert_eq!(output.status.code(), Some(2));

    let manifest = read_manifest(&out);
    let total = manifest["input_rows"].as_u64().unwrap();
    let clean = manifest["clean_rows"].as_u64().unwrap();
    let rejected = manifest["rejected_rows"].as_u64().unwrap();
    let errors = manifest["errors"].as_u64().unwrap();
    assert_eq!(total, 5);
    assert_eq!(clean, 1);
    assert_eq!(rejected, 3);
    assert_eq!(errors, 1);
    assert_eq!(clean + rejected + errors, total);

    assert_eq!(
        read_parquet_ids_from_file(&out.join("clean.parquet")),
        vec![1]
    );
    let rejected_raw = std::fs::read_to_string(out.join("rejected.jsonl")).unwrap();
    let rejected_lines: Vec<&str> = rejected_raw.lines().collect();
    assert_eq!(rejected_lines.len(), 3);
    let mut rejected_ids = HashSet::new();
    let mut saw_null_reason = false;
    for line in rejected_lines {
        let entry: serde_json::Value = serde_json::from_str(line).unwrap();
        let rec: serde_json::Value =
            serde_json::from_str(entry["record"].as_str().unwrap()).unwrap();
        let id = rec["id"].as_i64().unwrap();
        rejected_ids.insert(id);
        if id == 3 {
            let reasons = entry["rejection_reasons"].as_array().unwrap();
            saw_null_reason = reasons.iter().any(|r| {
                r.as_str()
                    .is_some_and(|s| s.contains("Empty or whitespace-only record"))
            });
        }
    }
    assert_eq!(rejected_ids, HashSet::from([2, 3, 4]));
    assert!(saw_null_reason);
    assert_eq!(
        std::fs::read_to_string(out.join("errors.jsonl"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(
        std::fs::read_to_string(out.join("audit.jsonl"))
            .unwrap()
            .lines()
            .count(),
        5
    );
}

#[test]
fn test_cli_audit_12_field_schema_and_zero_row_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.jsonl");
    let out = dir.path().join("out");
    std::fs::write(
        &input,
        concat!(
            "{\"text\": \"Valid reasoning record with enough length for audit check\"}\n",
            "{\"text\": \"short\"}\n",
            "{\"text\": \"Leaked token ghp_1234567890abcdef123456 should be rejected\"}\n"
        ),
    )
    .unwrap();

    let out_run = bin()
        .args([
            "filter",
            input.to_str().unwrap(),
            "--dry-run",
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out_run.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out_run.stderr)
    );

    let audit_raw = std::fs::read_to_string(out.join("audit.jsonl")).unwrap();
    let lines: Vec<&str> = audit_raw.lines().collect();
    assert_eq!(lines.len(), 3);

    let expected_keys: HashSet<&str> = [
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
    ]
    .into_iter()
    .collect();

    for line in lines {
        let val: serde_json::Value = serde_json::from_str(line).unwrap();
        let obj = val.as_object().unwrap();
        assert_eq!(obj.len(), 12);
        let actual_keys: HashSet<&str> = obj.keys().map(String::as_str).collect();
        assert_eq!(actual_keys, expected_keys);

        let row_id = obj["row_id"].as_str().unwrap();
        assert_eq!(row_id.len(), 64);
        assert!(row_id.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(obj["row_number"].as_u64().unwrap() >= 1);
        assert!(matches!(
            obj["decision"].as_str().unwrap(),
            "keep" | "reject" | "error"
        ));
        assert!(obj["rejection_reasons"].is_array());
        assert!(obj["scores"].is_object());
        assert!(obj["nouls"].is_object());
        assert!(obj["choices"].is_object());
        assert!(obj["probabilities"].is_object());
        assert!(obj["input_tokens"].is_u64());
        assert!(obj["output_tokens"].is_u64());
        assert!(obj["truncated"].is_boolean());
        assert!(obj["model"].is_string());
    }

    // Zero-row input must exit 0 and still write manifest.json and audit.jsonl.
    let empty_in = dir.path().join("empty.jsonl");
    let empty_out = dir.path().join("empty_out");
    std::fs::write(&empty_in, "").unwrap();
    let zero_run = bin()
        .args([
            "filter",
            empty_in.to_str().unwrap(),
            "--dry-run",
            "--out",
            empty_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        zero_run.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&zero_run.stderr)
    );
    assert!(empty_out.join("manifest.json").exists());
    assert!(empty_out.join("audit.jsonl").exists());
    let empty_manifest = read_manifest(&empty_out);
    assert_eq!(empty_manifest["input_rows"], 0);
    assert_eq!(empty_manifest["skipped_rows"], 0);
    assert_eq!(empty_manifest["clean_rows"], 0);
    assert_eq!(empty_manifest["rejected_rows"], 0);
    assert_eq!(empty_manifest["errors"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cli_exit_codes_fatal_401_422_and_transient_429_5xx() {
    for fatal_status in [401u16, 422u16] {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(fatal_status).set_body_string("fatal api error"))
            .expect(1)
            .mount(&mock_server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.jsonl");
        let out = dir.path().join("out");
        std::fs::write(
            &input,
            "{\"text\": \"Valid payload triggering fatal API response check\"}\n",
        )
        .unwrap();

        let output = run_cli_async(vec![
            "filter".into(),
            input.to_str().unwrap().into(),
            "--endpoint".into(),
            format!("{}/v1/systemone", mock_server.uri()),
            "--rps".into(),
            "0.0".into(),
            "--concurrency".into(),
            "1".into(),
            "--out".into(),
            out.to_str().unwrap().into(),
        ])
        .await;
        assert_eq!(
            output.status.code(),
            Some(1),
            "HTTP {} must abort CLI with exit code 1; stderr: {}",
            fatal_status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(out.join("manifest.json").exists());
    }

    for transient_status in [429u16, 503u16] {
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(
                ResponseTemplate::new(transient_status)
                    .insert_header("retry-after-ms", "1")
                    .set_body_string("transient api error"),
            )
            .expect(3)
            .mount(&mock_server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.jsonl");
        let out = dir.path().join("out");
        std::fs::write(
            &input,
            "{\"text\": \"Valid payload triggering transient API response check\"}\n",
        )
        .unwrap();

        let output = run_cli_async(vec![
            "filter".into(),
            input.to_str().unwrap().into(),
            "--endpoint".into(),
            format!("{}/v1/systemone", mock_server.uri()),
            "--rps".into(),
            "0.0".into(),
            "--concurrency".into(),
            "1".into(),
            "--out".into(),
            out.to_str().unwrap().into(),
        ])
        .await;
        assert_eq!(
            output.status.code(),
            Some(2),
            "HTTP {} must complete with row errors and exit code 2; stderr: {}",
            transient_status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read_to_string(out.join("errors.jsonl"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        let manifest = read_manifest(&out);
        assert_eq!(manifest["errors"], 1);
    }
}
