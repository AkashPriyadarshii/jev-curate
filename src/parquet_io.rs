use anyhow::{Context, Result};
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

const DEFAULT_PARQUET_COALESCE_ROWS: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParquetReadMode {
    /// Decode all columns, serialize full-row JSON, and slice 1-row RecordBatches.
    RowsWithBatch,
    /// Decode all columns and serialize full-row JSON without slicing RecordBatches.
    FullRowJson,
    /// Project only the selected text column(s) via `ProjectionMask` without decoding unused columns.
    TextOnlyProjected,
}

#[derive(Debug, Clone)]
struct ResolvedCol {
    display_name: String,
    field_name: String,
    root_idx: usize,
}

#[derive(Debug, Clone)]
enum ParquetTextPlan {
    ExplicitCols(Vec<ResolvedCol>),
    InstructionResponse {
        inst: ResolvedCol,
        resp: ResolvedCol,
    },
    SingleCol(ResolvedCol),
}

enum StringColRef<'a> {
    Utf8(&'a arrow::array::StringArray),
    LargeUtf8(&'a arrow::array::LargeStringArray),
    Utf8View(&'a arrow::array::StringViewArray),
    NullOnly,
    OwnedUtf8(arrow::array::StringArray),
    OwnedLargeUtf8(arrow::array::LargeStringArray),
}

impl<'a> StringColRef<'a> {
    fn from_array(col: &'a dyn arrow::array::Array, col_name: &str) -> Result<Self> {
        use arrow::array::AsArray;
        use arrow::datatypes::DataType;

        if let Some(arr) = col.as_string_opt::<i32>() {
            Ok(Self::Utf8(arr))
        } else if let Some(arr) = col.as_string_opt::<i64>() {
            Ok(Self::LargeUtf8(arr))
        } else if let Some(arr) = col.as_string_view_opt() {
            Ok(Self::Utf8View(arr))
        } else if matches!(col.data_type(), DataType::Null) {
            Ok(Self::NullOnly)
        } else if let DataType::Dictionary(_, val_type) = col.data_type() {
            match val_type.as_ref() {
                DataType::Utf8 | DataType::Utf8View => {
                    let casted = arrow::compute::cast(col, &DataType::Utf8).with_context(|| {
                        format!("Failed to cast dictionary column '{}' to Utf8", col_name)
                    })?;
                    let arr = casted
                        .as_string_opt::<i32>()
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "Unexpected array type after Utf8 cast for column '{}'",
                                col_name
                            )
                        })?
                        .clone();
                    Ok(Self::OwnedUtf8(arr))
                }
                DataType::LargeUtf8 => {
                    let casted =
                        arrow::compute::cast(col, &DataType::LargeUtf8).with_context(|| {
                            format!(
                                "Failed to cast dictionary column '{}' to LargeUtf8",
                                col_name
                            )
                        })?;
                    let arr = casted
                        .as_string_opt::<i64>()
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "Unexpected array type after LargeUtf8 cast for column '{}'",
                                col_name
                            )
                        })?
                        .clone();
                    Ok(Self::OwnedLargeUtf8(arr))
                }
                other => anyhow::bail!(
                    "Column '{}' has unsupported dictionary value type {:?}",
                    col_name,
                    other
                ),
            }
        } else {
            anyhow::bail!(
                "Column '{}' has unsupported type {:?} (expected Utf8, LargeUtf8, or Utf8View)",
                col_name,
                col.data_type()
            )
        }
    }

    #[inline]
    fn get(&self, idx: usize) -> Option<&str> {
        use arrow::array::Array;
        match self {
            Self::Utf8(arr) => (!arr.is_null(idx)).then(|| arr.value(idx)),
            Self::LargeUtf8(arr) => (!arr.is_null(idx)).then(|| arr.value(idx)),
            Self::Utf8View(arr) => (!arr.is_null(idx)).then(|| arr.value(idx)),
            Self::NullOnly => None,
            Self::OwnedUtf8(arr) => (!arr.is_null(idx)).then(|| arr.value(idx)),
            Self::OwnedLargeUtf8(arr) => (!arr.is_null(idx)).then(|| arr.value(idx)),
        }
    }
}

fn is_parquet_path(path: &Path) -> bool {
    path.extension()
        .and_then(|s| s.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
}

fn is_supported_text_type(dt: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType;
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => true,
        DataType::Dictionary(_, val_type) => matches!(
            val_type.as_ref(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ),
        _ => false,
    }
}

fn find_field_index(schema: &arrow::datatypes::Schema, name: &str) -> Option<usize> {
    schema
        .fields()
        .iter()
        .position(|f| f.name() == name)
        .or_else(|| {
            schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
        })
}

fn available_column_names(schema: &arrow::datatypes::Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

impl ParquetTextPlan {
    fn resolve(schema: &arrow::datatypes::Schema, cols: Option<&[String]>) -> Result<Self> {
        if let Some(wanted) = cols {
            if !wanted.is_empty() {
                let mut resolved = Vec::with_capacity(wanted.len());
                for req in wanted {
                    let idx = find_field_index(schema, req).ok_or_else(|| {
                        anyhow::anyhow!(
                            "Requested column '{}' not found in Parquet schema (available columns: {:?})",
                            req,
                            available_column_names(schema)
                        )
                    })?;
                    let field = schema.field(idx);
                    if !is_supported_text_type(field.data_type()) {
                        anyhow::bail!(
                            "Requested column '{}' has unsupported type {:?} (expected Utf8, LargeUtf8, or Utf8View)",
                            field.name(),
                            field.data_type()
                        );
                    }
                    resolved.push(ResolvedCol {
                        display_name: req.clone(),
                        field_name: field.name().clone(),
                        root_idx: idx,
                    });
                }
                return Ok(Self::ExplicitCols(resolved));
            }
        }

        let make_col = |idx: usize| -> ResolvedCol {
            let name = schema.field(idx).name().clone();
            ResolvedCol {
                display_name: name.clone(),
                field_name: name,
                root_idx: idx,
            }
        };

        let find_text_col = |candidates: &[&str]| -> Option<ResolvedCol> {
            for candidate in candidates {
                if let Some(idx) = find_field_index(schema, candidate) {
                    if is_supported_text_type(schema.field(idx).data_type()) {
                        return Some(make_col(idx));
                    }
                }
            }
            None
        };

        if let Some(primary) = find_text_col(&["text", "content"]) {
            return Ok(Self::SingleCol(primary));
        }

        if let (Some(inst), Some(resp)) = (
            find_text_col(&["instruction", "prompt"]),
            find_text_col(&["response", "output"]),
        ) {
            return Ok(Self::InstructionResponse { inst, resp });
        }

        if let Some(fallback_named) =
            find_text_col(&["response", "output", "instruction", "prompt"])
        {
            return Ok(Self::SingleCol(fallback_named));
        }

        if let Some((idx, _)) = schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, f)| is_supported_text_type(f.data_type()))
        {
            return Ok(Self::SingleCol(make_col(idx)));
        }

        anyhow::bail!(
            "No string/text column found in Parquet schema (available columns: {:?}); pass --column to select",
            available_column_names(schema)
        )
    }

    fn cols(&self) -> Vec<&ResolvedCol> {
        match self {
            Self::ExplicitCols(cols) => cols.iter().collect(),
            Self::InstructionResponse { inst, resp } => vec![inst, resp],
            Self::SingleCol(col) => vec![col],
        }
    }

    fn extract_row(&self, col_refs: &[StringColRef<'_>], row_idx: usize) -> String {
        match self {
            Self::ExplicitCols(cols) => {
                if cols.len() == 1 {
                    col_refs[0].get(row_idx).unwrap_or("").to_string()
                } else {
                    let mut parts = Vec::with_capacity(cols.len());
                    for (meta, col_ref) in cols.iter().zip(col_refs.iter()) {
                        if let Some(val) = col_ref.get(row_idx) {
                            parts.push(format!("{}: {}", meta.display_name, val));
                        }
                    }
                    parts.join("\n\n")
                }
            }
            Self::InstructionResponse { .. } => {
                match (col_refs[0].get(row_idx), col_refs[1].get(row_idx)) {
                    (Some(i), Some(r)) => format!("Instruction:\n{}\n\nResponse:\n{}", i, r),
                    (Some(i), None) => i.to_string(),
                    (None, Some(r)) => r.to_string(),
                    (None, None) => String::new(),
                }
            }
            Self::SingleCol(_) => col_refs[0].get(row_idx).unwrap_or("").to_string(),
        }
    }
}

fn batch_to_json_lines(batch: &arrow::record_batch::RecordBatch) -> Result<Vec<String>> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(Vec::new());
    }
    let mut buf = Vec::with_capacity(num_rows.saturating_mul(128));
    {
        let mut writer = arrow::json::LineDelimitedWriter::new(&mut buf);
        writer.write(batch)?;
        writer.finish()?;
    }
    let text = String::from_utf8(buf)
        .context("Arrow LineDelimitedWriter produced invalid UTF-8 output")?;
    let stripped = text.strip_suffix('\n').unwrap_or(&text);
    let lines: Vec<String> = stripped.split('\n').map(str::to_string).collect();
    if lines.len() != num_rows {
        anyhow::bail!(
            "JSONL serialization row count mismatch: expected {} rows, got {}",
            num_rows,
            lines.len()
        );
    }
    Ok(lines)
}

/// Reader yielding row texts and original lines/JSON strings.
///
/// Batch-oriented Parquet decoding + line-buffered JSONL. For large datasets
/// prefer the `stream_*` methods which avoid materializing the full `Vec`.
pub struct DatasetReader;

impl DatasetReader {
    /// Reads records from a JSONL or Parquet file.
    /// Auto-detects format from file extension.
    pub fn read_dataset<P: AsRef<Path>>(path: P) -> Result<Vec<(String, String)>> {
        let p = path.as_ref();
        if is_parquet_path(p) {
            return Self::read_parquet(p);
        }
        Self::read_jsonl(p)
    }

    /// Streams records via callback without materializing the full `Vec`.
    /// Auto-detects format from file extension. Bounded memory: only
    /// current batch/line is held plus worker queue.
    pub fn stream_dataset<P: AsRef<Path>, F>(path: P, f: F) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        let p = path.as_ref();
        if is_parquet_path(p) {
            return Self::stream_parquet(p, f);
        }
        Self::stream_jsonl(p, f)
    }

    /// Returns the Arrow schema of a Parquet file.
    pub fn parquet_schema<P: AsRef<Path>>(path: P) -> Result<arrow::datatypes::SchemaRef> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let file = File::open(path.as_ref())
            .with_context(|| format!("Failed to open parquet file {}", path.as_ref().display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        Ok(builder.schema().clone())
    }

    fn stream_parquet_inner<P: AsRef<Path>, F>(
        path: P,
        cols: Option<&[String]>,
        mode: ParquetReadMode,
        mut on_row: F,
    ) -> Result<()>
    where
        F: FnMut(String, String, Option<arrow::record_batch::RecordBatch>) -> Result<()>,
    {
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let file = File::open(path.as_ref())
            .with_context(|| format!("Failed to open parquet file {}", path.as_ref().display()))?;
        let mut builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = builder.schema().clone();

        if schema.fields().is_empty() && builder.metadata().file_metadata().num_rows() == 0 {
            if let Some(wanted) = cols {
                if !wanted.is_empty() {
                    anyhow::bail!(
                        "Requested column '{}' not found in empty Parquet schema",
                        wanted[0]
                    );
                }
            }
            return Ok(());
        }

        let plan = ParquetTextPlan::resolve(&schema, cols)?;
        let target_cols = plan.cols();

        if mode == ParquetReadMode::TextOnlyProjected {
            let pq_schema = builder.parquet_schema();
            let root_fields = pq_schema.root_schema().get_fields();
            let root_indices: Vec<usize> = target_cols
                .iter()
                .map(|c| {
                    root_fields
                        .iter()
                        .position(|f| f.name() == c.field_name.as_str())
                        .unwrap_or(c.root_idx)
                })
                .collect();
            let mask = ProjectionMask::roots(pq_schema, root_indices);
            builder = builder.with_projection(mask);
        }

        let reader = builder.build()?;
        for batch_res in reader {
            let batch = batch_res?;
            if batch.num_columns() == 0 || batch.num_rows() == 0 {
                continue;
            }

            let batch_schema = batch.schema();
            let mut col_refs = Vec::with_capacity(target_cols.len());
            for meta in &target_cols {
                let col_idx = batch_schema.index_of(&meta.field_name).with_context(|| {
                    format!(
                        "Resolved column '{}' missing in decoded Parquet batch",
                        meta.field_name
                    )
                })?;
                col_refs.push(StringColRef::from_array(
                    batch.column(col_idx).as_ref(),
                    &meta.field_name,
                )?);
            }

            let mut raw_lines = if mode == ParquetReadMode::TextOnlyProjected {
                None
            } else {
                Some(batch_to_json_lines(&batch)?)
            };

            for row_idx in 0..batch.num_rows() {
                let text = plan.extract_row(&col_refs, row_idx);
                let raw = match raw_lines.as_mut() {
                    Some(lines) => std::mem::take(&mut lines[row_idx]),
                    None => String::new(),
                };
                let row_batch = if mode == ParquetReadMode::RowsWithBatch {
                    Some(batch.slice(row_idx, 1))
                } else {
                    None
                };
                on_row(text, raw, row_batch)?;
            }
        }
        Ok(())
    }

    /// Streams Parquet records via callback, also yielding the 1-row `RecordBatch` slice for schema-preserving output.
    pub fn stream_parquet_rows<P: AsRef<Path>, F>(path: P, on_row: F) -> Result<()>
    where
        F: FnMut(String, String, arrow::record_batch::RecordBatch) -> Result<()>,
    {
        Self::stream_parquet_rows_with_cols(path, None, on_row)
    }

    /// Streams Parquet records with optional column selector, yielding the 1-row `RecordBatch` slice.
    pub fn stream_parquet_rows_with_cols<P: AsRef<Path>, F>(
        path: P,
        cols: Option<&[String]>,
        mut on_row: F,
    ) -> Result<()>
    where
        F: FnMut(String, String, arrow::record_batch::RecordBatch) -> Result<()>,
    {
        Self::stream_parquet_inner(
            path,
            cols,
            ParquetReadMode::RowsWithBatch,
            |text, raw, batch| {
                let b = batch.ok_or_else(|| {
                    anyhow::anyhow!(
                        "Internal error: missing RecordBatch slice in RowsWithBatch mode"
                    )
                })?;
                on_row(text, raw, b)
            },
        )
    }

    /// Streams Parquet records via callback (batch-decoded, full-row JSONL, no per-row batch slice).
    pub fn stream_parquet<P: AsRef<Path>, F>(path: P, on_record: F) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        Self::stream_parquet_with_cols(path, None, on_record)
    }

    /// Streams Parquet records with optional column selector, yielding `(text, full_row_json)`.
    pub fn stream_parquet_with_cols<P: AsRef<Path>, F>(
        path: P,
        cols: Option<&[String]>,
        mut on_record: F,
    ) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        Self::stream_parquet_inner(path, cols, ParquetReadMode::FullRowJson, |text, raw, _| {
            on_record(text, raw)
        })
    }

    /// Streams only the extracted text from a Parquet file using `ProjectionMask` to skip decoding unused columns.
    pub fn stream_parquet_text_with_cols<P: AsRef<Path>, F>(
        path: P,
        cols: Option<&[String]>,
        mut on_text: F,
    ) -> Result<()>
    where
        F: FnMut(String) -> Result<()>,
    {
        Self::stream_parquet_inner(
            path,
            cols,
            ParquetReadMode::TextOnlyProjected,
            |text, _, _| on_text(text),
        )
    }

    /// Streams SHA-256 hex digests of full-row JSONL representations for each row in a Parquet file.
    pub fn stream_parquet_raw_hashes<P: AsRef<Path>, F>(path: P, mut on_hash: F) -> Result<()>
    where
        F: FnMut(String) -> Result<()>,
    {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use sha2::{Digest, Sha256};

        let file = File::open(path.as_ref())
            .with_context(|| format!("Failed to open parquet file {}", path.as_ref().display()))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let reader = builder.build()?;
        for batch_res in reader {
            let batch = batch_res?;
            for raw in batch_to_json_lines(&batch)? {
                let hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
                on_hash(hash)?;
            }
        }
        Ok(())
    }

    /// Collects SHA-256 row hashes from a Parquet file or all `clean*.parquet` files in a directory.
    pub fn parquet_row_hashes<P: AsRef<Path>>(path: P) -> Result<HashSet<String>> {
        let p = path.as_ref();
        let mut hashes = HashSet::new();
        if !p.exists() {
            return Ok(hashes);
        }
        if p.is_file() {
            Self::stream_parquet_raw_hashes(p, |h| {
                hashes.insert(h);
                Ok(())
            })?;
            return Ok(hashes);
        }

        let mut part_files: Vec<PathBuf> = Vec::new();
        for entry in std::fs::read_dir(p)
            .with_context(|| format!("Failed to read directory {}", p.display()))?
        {
            let entry = entry?;
            let entry_path = entry.path();
            if !entry_path.is_file() {
                continue;
            }
            let Some(name) = entry_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with("clean") && name.ends_with(".parquet") {
                part_files.push(entry_path);
            }
        }
        part_files.sort();
        for pq_file in part_files {
            Self::stream_parquet_raw_hashes(&pq_file, |h| {
                hashes.insert(h);
                Ok(())
            })?;
        }
        Ok(hashes)
    }

    /// Streams JSONL records via callback (line-buffered, not Vec).
    pub fn stream_jsonl<P: AsRef<Path>, F>(path: P, on_record: F) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        Self::stream_jsonl_with_cols(path, None, on_record)
    }

    /// Streams JSONL records via callback with optional column selector.
    pub fn stream_jsonl_with_cols<P: AsRef<Path>, F>(
        path: P,
        cols: Option<&[String]>,
        on_record: F,
    ) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        let file = File::open(path.as_ref())
            .with_context(|| format!("Failed to open file {}", path.as_ref().display()))?;
        Self::stream_jsonl_reader(BufReader::new(file), cols, on_record)
    }

    /// Extracts text from a single JSONL line using optional column names or default heuristics.
    pub fn extract_jsonl_text(line: &str, cols: Option<&[String]>) -> String {
        let trimmed = line.trim();
        if let Ok(json) = serde_json::from_str::<serde_json::Value>(trimmed) {
            if let Some(wanted) = cols {
                if !wanted.is_empty() {
                    let parts: Vec<String> = wanted
                        .iter()
                        .filter_map(|c| {
                            json.get(c).and_then(|v| v.as_str()).map(|s| {
                                if wanted.len() > 1 {
                                    format!("{}: {}", c, s)
                                } else {
                                    s.to_string()
                                }
                            })
                        })
                        .collect();
                    if !parts.is_empty() {
                        return parts.join("\n\n");
                    }
                }
            }
            if let (Some(inst), Some(resp)) = (
                json.get("instruction")
                    .or_else(|| json.get("prompt"))
                    .and_then(|v| v.as_str()),
                json.get("response")
                    .or_else(|| json.get("output"))
                    .and_then(|v| v.as_str()),
            ) {
                format!("Instruction:\n{}\n\nResponse:\n{}", inst, resp)
            } else {
                json.get("text")
                    .or_else(|| json.get("content"))
                    .or_else(|| json.get("response"))
                    .or_else(|| json.get("output"))
                    .or_else(|| json.get("instruction"))
                    .or_else(|| json.get("prompt"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(trimmed)
                    .to_string()
            }
        } else {
            trimmed.to_string()
        }
    }

    /// Streams JSONL records from any `BufRead` (file, stdin, etc.).
    pub fn stream_jsonl_reader<R: BufRead, F>(
        reader: R,
        cols: Option<&[String]>,
        mut on_record: F,
    ) -> Result<()>
    where
        F: FnMut(String, String) -> Result<()>,
    {
        for line in reader.lines() {
            let line_str = line?;
            let trimmed = line_str.trim();
            if trimmed.is_empty() {
                continue;
            }
            let text = Self::extract_jsonl_text(&line_str, cols);
            on_record(text, line_str)?;
        }
        Ok(())
    }

    /// Reads records from a Parquet file, extracting text columns and full-row JSON strings.
    pub fn read_parquet<P: AsRef<Path>>(path: P) -> Result<Vec<(String, String)>> {
        Self::read_parquet_with_cols(path, None)
    }

    /// Reads records from a Parquet file with optional column selector.
    pub fn read_parquet_with_cols<P: AsRef<Path>>(
        path: P,
        cols: Option<&[String]>,
    ) -> Result<Vec<(String, String)>> {
        let mut records = Vec::new();
        Self::stream_parquet_with_cols(path, cols, |text, raw| {
            records.push((text, raw));
            Ok(())
        })?;
        Ok(records)
    }

    /// Reads records from a JSONL file line-by-line into a `Vec`.
    pub fn read_jsonl<P: AsRef<Path>>(path: P) -> Result<Vec<(String, String)>> {
        let mut records = Vec::new();
        Self::stream_jsonl(path, |text, raw| {
            records.push((text, raw));
            Ok(())
        })?;
        Ok(records)
    }

    /// Writes passed records to clean output file.
    pub fn write_clean_jsonl<P: AsRef<Path>>(path: P, records: &[String]) -> Result<()> {
        let mut file = File::create(path)?;
        for rec in records {
            writeln!(file, "{}", rec)?;
        }
        Ok(())
    }

    /// Writes rejected records with reasons to rejection log file.
    pub fn write_rejected_jsonl<P: AsRef<Path>>(
        path: P,
        records: &[(String, Vec<String>)],
    ) -> Result<()> {
        let mut file = File::create(path)?;
        for (raw_line, reasons) in records {
            let obj = serde_json::json!({
                "record": raw_line,
                "rejection_reasons": reasons
            });
            writeln!(file, "{}", obj)?;
        }
        Ok(())
    }
}

/// Parquet writer: schema-preserving, batch-coalescing, Zstd-compressed, with atomic `.tmp` commit on close.
pub struct ParquetWriter {
    writer: Option<parquet::arrow::arrow_writer::ArrowWriter<File>>,
    schema: arrow::datatypes::SchemaRef,
    path: PathBuf,
    tmp_path: PathBuf,
    buffer: Vec<arrow::record_batch::RecordBatch>,
    buffered_rows: usize,
    coalesce_rows: usize,
    flushed_batches: usize,
    written_rows: usize,
}

impl ParquetWriter {
    pub fn new<P: AsRef<Path>>(
        out_dir: P,
        schema: arrow::datatypes::SchemaRef,
        name: &str,
    ) -> Result<Self> {
        Self::with_coalesce_rows(out_dir, schema, name, DEFAULT_PARQUET_COALESCE_ROWS)
    }

    pub fn with_coalesce_rows<P: AsRef<Path>>(
        out_dir: P,
        schema: arrow::datatypes::SchemaRef,
        name: &str,
        coalesce_rows: usize,
    ) -> Result<Self> {
        let path = out_dir.as_ref().join(name);
        let tmp_path = out_dir.as_ref().join(format!("{}.tmp", name));
        if let Some(parent) = tmp_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).with_context(|| {
                    format!("Failed to create output directory {}", parent.display())
                })?;
            }
        }
        let file = File::create(&tmp_path)
            .with_context(|| format!("Failed to create {}", tmp_path.display()))?;
        let props = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .build();
        let writer =
            parquet::arrow::arrow_writer::ArrowWriter::try_new(file, schema.clone(), Some(props))?;
        Ok(Self {
            writer: Some(writer),
            schema,
            path,
            tmp_path,
            buffer: Vec::new(),
            buffered_rows: 0,
            coalesce_rows: coalesce_rows.max(1),
            flushed_batches: 0,
            written_rows: 0,
        })
    }

    /// Creates a segmented part writer named `clean.part-NNNNN.parquet`.
    pub fn new_part<P: AsRef<Path>>(
        out_dir: P,
        schema: arrow::datatypes::SchemaRef,
        part_index: usize,
    ) -> Result<Self> {
        let name = format!("clean.part-{:05}.parquet", part_index);
        Self::new(out_dir, schema, &name)
    }

    /// Scans `out_dir` for existing `clean.part-*.parquet` (or `.tmp`) files and opens the next sequential part writer.
    pub fn next_part<P: AsRef<Path>>(
        out_dir: P,
        schema: arrow::datatypes::SchemaRef,
    ) -> Result<Self> {
        let next_idx = Self::next_part_index(&out_dir)?;
        Self::new_part(out_dir, schema, next_idx)
    }

    /// Returns the next unused part index for `clean.part-NNNNN.parquet` in `out_dir`.
    pub fn next_part_index<P: AsRef<Path>>(out_dir: P) -> Result<usize> {
        let dir = out_dir.as_ref();
        if !dir.exists() {
            return Ok(0);
        }
        let mut max_idx: Option<usize> = None;
        for entry in std::fs::read_dir(dir)
            .with_context(|| format!("Failed to read output directory {}", dir.display()))?
        {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            let trimmed = name.strip_suffix(".tmp").unwrap_or(name);
            if let Some(rest) = trimmed.strip_prefix("clean.part-") {
                if let Some(num_str) = rest.strip_suffix(".parquet") {
                    if let Ok(idx) = num_str.parse::<usize>() {
                        max_idx = Some(match max_idx {
                            Some(cur) => cur.max(idx),
                            None => idx,
                        });
                    }
                }
            }
        }
        Ok(max_idx.map_or(0, |m| m + 1))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn buffered_rows(&self) -> usize {
        self.buffered_rows
    }

    pub fn flushed_batches(&self) -> usize {
        self.flushed_batches
    }

    pub fn written_rows(&self) -> usize {
        self.written_rows
    }

    pub fn write_batch(&mut self, batch: &arrow::record_batch::RecordBatch) -> Result<()> {
        if self.writer.is_none() {
            anyhow::bail!(
                "Cannot write to closed ParquetWriter ({})",
                self.path.display()
            );
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.buffered_rows += batch.num_rows();
        self.buffer.push(batch.clone());
        if self.buffered_rows >= self.coalesce_rows {
            self.flush_buffer()?;
        }
        Ok(())
    }

    pub fn flush_buffer(&mut self) -> Result<()> {
        if self.buffer.is_empty() || self.buffered_rows == 0 {
            return Ok(());
        }
        let w = self
            .writer
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("Cannot flush closed ParquetWriter"))?;
        let coalesced = if self.buffer.len() == 1 {
            self.buffer
                .pop()
                .ok_or_else(|| anyhow::anyhow!("Unexpected empty RecordBatch buffer"))?
        } else {
            let batch = arrow::compute::concat_batches(&self.schema, &self.buffer)
                .context("Failed to coalesce Parquet RecordBatches")?;
            self.buffer.clear();
            batch
        };
        let rows = coalesced.num_rows();
        w.write(&coalesced)?;
        self.buffered_rows = 0;
        self.flushed_batches += 1;
        self.written_rows += rows;
        Ok(())
    }

    pub fn close(&mut self) -> Result<()> {
        if self.writer.is_none() {
            return Ok(());
        }
        self.flush_buffer()?;
        if let Some(w) = self.writer.take() {
            w.close()?;
            std::fs::rename(&self.tmp_path, &self.path).with_context(|| {
                format!(
                    "Failed to commit Parquet output from {} to {}",
                    self.tmp_path.display(),
                    self.path.display()
                )
            })?;
        }
        Ok(())
    }
}

/// Streaming dataset writer that writes directly to disk with buffered I/O, avoiding in-memory Vec accumulation.
pub struct DatasetWriter {
    clean: std::io::BufWriter<File>,
    rejected: std::io::BufWriter<File>,
    errors: std::io::BufWriter<File>,
}

impl DatasetWriter {
    pub fn new<P: AsRef<Path>>(out_dir: P) -> Result<Self> {
        Self::open(out_dir, false)
    }

    pub fn open<P: AsRef<Path>>(out_dir: P, append: bool) -> Result<Self> {
        let clean_path = out_dir.as_ref().join("clean.jsonl");
        let rejected_path = out_dir.as_ref().join("rejected.jsonl");
        let errors_path = out_dir.as_ref().join("errors.jsonl");

        let open_file = |path: &Path| -> Result<File> {
            if append {
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .with_context(|| format!("Failed to open {} for append", path.display()))
            } else {
                File::create(path).with_context(|| format!("Failed to create {}", path.display()))
            }
        };

        let clean_file = open_file(&clean_path)?;
        let rejected_file = open_file(&rejected_path)?;
        let errors_file = open_file(&errors_path)?;

        Ok(Self {
            clean: std::io::BufWriter::new(clean_file),
            rejected: std::io::BufWriter::new(rejected_file),
            errors: std::io::BufWriter::new(errors_file),
        })
    }

    pub fn write_clean_record(&mut self, record: &str) -> Result<()> {
        writeln!(self.clean, "{}", record)?;
        Ok(())
    }

    pub fn write_rejected_record(&mut self, record: &str, reasons: &[String]) -> Result<()> {
        let obj = serde_json::json!({
            "record": record,
            "rejection_reasons": reasons
        });
        writeln!(self.rejected, "{}", obj)?;
        Ok(())
    }

    pub fn write_error_record(&mut self, record: &str, error: &str) -> Result<()> {
        let obj = serde_json::json!({
            "record": record,
            "error": error
        });
        writeln!(self.errors, "{}", obj)?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.clean.flush()?;
        self.rejected.flush()?;
        self.errors.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int32Array, LargeStringArray, StringArray,
        StringViewArray,
    };
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::arrow_writer::ArrowWriter;
    use parquet::basic::Compression;
    use std::sync::Arc;

    fn write_test_parquet(path: &Path, schema: Arc<Schema>, columns: Vec<ArrayRef>) {
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn test_dataset_writer_streams_clean_and_rejected_to_disk() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut writer = DatasetWriter::new(temp_dir.path()).unwrap();

        writer
            .write_clean_record("{\"text\": \"valid clean record\"}")
            .unwrap();
        writer
            .write_rejected_record(
                "{\"text\": \"corrupt record\"}",
                &["Reason 1".to_string(), "Reason 2".to_string()],
            )
            .unwrap();
        writer.flush().unwrap();

        let clean_records = DatasetReader::read_jsonl(temp_dir.path().join("clean.jsonl")).unwrap();
        assert_eq!(clean_records.len(), 1);
        assert_eq!(clean_records[0].0, "valid clean record");

        let rej_content = std::fs::read_to_string(temp_dir.path().join("rejected.jsonl")).unwrap();
        assert!(rej_content.contains("Reason 1"));
        assert!(rej_content.contains("Reason 2"));
    }

    #[test]
    fn test_parquet_column_selection_single_and_multi_column() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("multi.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("prompt", DataType::Utf8, true),
            Field::new("response", DataType::Utf8, true),
            Field::new("notes", DataType::Utf8, true),
        ]));
        write_test_parquet(
            &pq_path,
            schema,
            vec![
                Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("Q1"), Some("Q2")])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("A1"), Some("A2")])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("n1"), Some("n2")])) as ArrayRef,
            ],
        );

        // Single explicit column
        let mut single = Vec::new();
        let cols_single = vec!["notes".to_string()];
        DatasetReader::stream_parquet_rows_with_cols(
            &pq_path,
            Some(&cols_single),
            |text, _raw, _batch| {
                single.push(text);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(single, vec!["n1", "n2"]);

        // Multi-column in custom order
        let cols_multi = vec!["response".to_string(), "prompt".to_string()];
        let multi = DatasetReader::read_parquet_with_cols(&pq_path, Some(&cols_multi)).unwrap();
        assert_eq!(multi.len(), 2);
        assert_eq!(multi[0].0, "response: A1\n\nprompt: Q1");
        assert_eq!(multi[1].0, "response: A2\n\nprompt: Q2");

        // Default heuristic (no --column) combines prompt + response
        let default_rows = DatasetReader::read_parquet(&pq_path).unwrap();
        assert_eq!(default_rows[0].0, "Instruction:\nQ1\n\nResponse:\nA1");
    }

    #[test]
    fn test_parquet_missing_column_returns_explicit_error() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("data.parquet");
        let empty_pq_path = dir.path().join("empty.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("body", DataType::Utf8, false),
        ]));
        write_test_parquet(
            &pq_path,
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
                Arc::new(StringArray::from(vec!["hello"])) as ArrayRef,
            ],
        );

        // 0-row Parquet file with valid schema
        {
            let file = File::create(&empty_pq_path).unwrap();
            let writer = ArrowWriter::try_new(file, schema, None).unwrap();
            writer.close().unwrap();
        }

        let missing = vec!["nonexistent".to_string()];
        let err = DatasetReader::stream_parquet_rows_with_cols(
            &pq_path,
            Some(&missing),
            |_, _, _| Ok(()),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("nonexistent"), "unexpected error: {}", msg);
        assert!(msg.contains("body"), "should list available cols: {}", msg);

        // Even 0-row Parquet must error on missing --column, never silently return Ok(0 rows)
        let err_empty =
            DatasetReader::read_parquet_with_cols(&empty_pq_path, Some(&missing)).unwrap_err();
        assert!(err_empty.to_string().contains("nonexistent"));
    }

    #[test]
    fn test_parquet_null_cells_not_silently_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("nulls.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("col1", DataType::Utf8, true),
            Field::new("col2", DataType::Utf8, true),
        ]));
        write_test_parquet(
            &pq_path,
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("beta"), None, None])) as ArrayRef,
            ],
        );

        // Single column with NULL at row 1
        let col1_only = vec!["col1".to_string()];
        let rows_single =
            DatasetReader::read_parquet_with_cols(&pq_path, Some(&col1_only)).unwrap();
        assert_eq!(rows_single.len(), 3, "NULL row must not be dropped");
        assert_eq!(rows_single[0].0, "alpha");
        assert_eq!(rows_single[1].0, "");
        assert_eq!(rows_single[2].0, "gamma");
        let row1_json: serde_json::Value = serde_json::from_str(&rows_single[1].1).unwrap();
        assert_eq!(row1_json["id"], 2);

        // Multi-column with all-NULL at row 1 and partial-NULL at row 2
        let multi = vec!["col1".to_string(), "col2".to_string()];
        let rows_multi = DatasetReader::read_parquet_with_cols(&pq_path, Some(&multi)).unwrap();
        assert_eq!(rows_multi.len(), 3, "All-NULL row must not be dropped");
        assert_eq!(rows_multi[0].0, "col1: alpha\n\ncol2: beta");
        assert_eq!(
            rows_multi[1].0, "",
            "all-NULL multi-col must emit empty string"
        );
        assert_eq!(rows_multi[2].0, "col1: gamma");
    }

    #[test]
    fn test_parquet_utf8_view_and_large_utf8_support() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("views.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("view_text", DataType::Utf8View, true),
            Field::new("large_text", DataType::LargeUtf8, true),
        ]));
        write_test_parquet(
            &pq_path,
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringViewArray::from(vec![
                    Some("short view"),
                    None,
                    Some("a significantly longer string view beyond twelve inline bytes"),
                ])) as ArrayRef,
                Arc::new(LargeStringArray::from(vec![
                    Some("large one"),
                    Some("large two"),
                    None,
                ])) as ArrayRef,
            ],
        );

        let view_col = vec!["view_text".to_string()];
        let view_rows = DatasetReader::read_parquet_with_cols(&pq_path, Some(&view_col)).unwrap();
        assert_eq!(view_rows.len(), 3);
        assert_eq!(view_rows[0].0, "short view");
        assert_eq!(view_rows[1].0, "");
        assert_eq!(
            view_rows[2].0,
            "a significantly longer string view beyond twelve inline bytes"
        );

        let large_col = vec!["large_text".to_string()];
        let large_rows = DatasetReader::read_parquet_with_cols(&pq_path, Some(&large_col)).unwrap();
        assert_eq!(large_rows.len(), 3);
        assert_eq!(large_rows[0].0, "large one");
        assert_eq!(large_rows[1].0, "large two");
        assert_eq!(large_rows[2].0, "");

        // ProjectionMask text-only streaming also supports Utf8View
        let mut projected_texts = Vec::new();
        DatasetReader::stream_parquet_text_with_cols(&pq_path, Some(&view_col), |t| {
            projected_texts.push(t);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            projected_texts,
            vec![
                "short view",
                "",
                "a significantly longer string view beyond twelve inline bytes"
            ]
        );
    }

    #[test]
    fn test_parquet_full_row_jsonl_serialization() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("full_row.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
            Field::new("score", DataType::Float64, false),
            Field::new("verified", DataType::Boolean, false),
            Field::new("tag", DataType::Utf8View, true),
        ]));
        write_test_parquet(
            &pq_path,
            schema,
            vec![
                Arc::new(Int32Array::from(vec![42, 99])) as ArrayRef,
                Arc::new(StringArray::from(vec!["line1\nline2", "plain"])) as ArrayRef,
                Arc::new(Float64Array::from(vec![4.5, 1.25])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
                Arc::new(StringViewArray::from(vec![Some("math"), None])) as ArrayRef,
            ],
        );

        // Both stream_parquet_rows_with_cols and read_parquet preserve ALL non-text columns in JSONL
        let mut streamed_raw = Vec::new();
        DatasetReader::stream_parquet_rows_with_cols(&pq_path, None, |text, raw, batch| {
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.num_columns(), 5);
            streamed_raw.push((text, raw));
            Ok(())
        })
        .unwrap();

        let read_rows = DatasetReader::read_parquet(&pq_path).unwrap();
        assert_eq!(streamed_raw, read_rows);
        assert_eq!(read_rows.len(), 2);

        let obj0: serde_json::Value = serde_json::from_str(&read_rows[0].1).unwrap();
        assert_eq!(obj0["id"], 42);
        assert_eq!(obj0["text"], "line1\nline2");
        assert_eq!(obj0["score"], 4.5);
        assert_eq!(obj0["verified"], true);
        assert_eq!(obj0["tag"], "math");

        let obj1: serde_json::Value = serde_json::from_str(&read_rows[1].1).unwrap();
        assert_eq!(obj1["id"], 99);
        assert_eq!(obj1["text"], "plain");
        assert_eq!(obj1["score"], 1.25);
        assert_eq!(obj1["verified"], false);
    }

    #[test]
    fn test_parquet_writer_batch_coalescing_and_zstd_atomic_commit() {
        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
        ]));

        let mut writer = ParquetWriter::new(dir.path(), schema.clone(), "clean.parquet").unwrap();
        assert!(!dir.path().join("clean.parquet").exists());
        assert!(dir.path().join("clean.parquet.tmp").exists());

        for i in 0..1500i32 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![i])) as ArrayRef,
                    Arc::new(StringArray::from(vec![format!("record {}", i)])) as ArrayRef,
                ],
            )
            .unwrap();
            writer.write_batch(&batch).unwrap();
            if i == 500 {
                assert_eq!(writer.buffered_rows(), 501);
                assert_eq!(writer.flushed_batches(), 0);
            } else if i == 1023 {
                assert_eq!(writer.buffered_rows(), 0);
                assert_eq!(writer.flushed_batches(), 1);
                assert_eq!(writer.written_rows(), 1024);
            }
        }
        assert_eq!(writer.buffered_rows(), 476);
        assert_eq!(writer.flushed_batches(), 1);
        assert!(!dir.path().join("clean.parquet").exists());

        writer.close().unwrap();
        assert_eq!(writer.buffered_rows(), 0);
        assert_eq!(writer.flushed_batches(), 2);
        assert_eq!(writer.written_rows(), 1500);
        assert!(dir.path().join("clean.parquet").exists());
        assert!(!dir.path().join("clean.parquet.tmp").exists());

        // Verify Zstd compression and all 1,500 rows round-trip
        let file = File::open(dir.path().join("clean.parquet")).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let compression = builder.metadata().row_group(0).column(0).compression();
        assert!(matches!(compression, Compression::ZSTD(_)));

        let reader = builder.build().unwrap();
        let total: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(total, 1500);
    }

    #[test]
    fn test_parquet_writer_parts_and_row_hashes_for_resume() {
        let dir = tempfile::tempdir().unwrap();
        let input_path = dir.path().join("input.parquet");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        write_test_parquet(
            &input_path,
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec!["row one", "row two", "row three"])) as ArrayRef,
            ],
        );

        let mut rows = Vec::new();
        DatasetReader::stream_parquet_rows_with_cols(&input_path, None, |_, raw, batch| {
            rows.push((raw, batch));
            Ok(())
        })
        .unwrap();

        // First run writes part 0 with rows 0 and 1
        assert_eq!(ParquetWriter::next_part_index(dir.path()).unwrap(), 0);
        let mut part0 = ParquetWriter::new_part(dir.path(), schema.clone(), 0).unwrap();
        part0.write_batch(&rows[0].1).unwrap();
        part0.write_batch(&rows[1].1).unwrap();
        part0.close().unwrap();

        // Resumed run sees part 0 and opens part 1 for row 2 without truncating part 0
        assert_eq!(ParquetWriter::next_part_index(dir.path()).unwrap(), 1);
        let mut part1 = ParquetWriter::next_part(dir.path(), schema).unwrap();
        assert_eq!(part1.path(), dir.path().join("clean.part-00001.parquet"));
        part1.write_batch(&rows[2].1).unwrap();
        part1.close().unwrap();
        assert_eq!(ParquetWriter::next_part_index(dir.path()).unwrap(), 2);

        let hashes = DatasetReader::parquet_row_hashes(dir.path()).unwrap();
        assert_eq!(hashes.len(), 3);

        use sha2::{Digest, Sha256};
        for (raw, _) in &rows {
            let expected_hash = format!("{:x}", Sha256::digest(raw.as_bytes()));
            assert!(hashes.contains(&expected_hash));
        }
    }
}
