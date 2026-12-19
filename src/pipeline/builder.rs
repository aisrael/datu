//! [`PipelineBuilder`] and planning validation for CLI and REPL pipelines.

use std::path::Path;

use indicatif::ProgressBar;

use super::run::Pipeline;
use crate::Error;
use crate::FileType;
use crate::Result;
use crate::cli::AvroCompression;
use crate::cli::DisplayOutputFormat;
use crate::cli::ParquetCompression;
use crate::errors::PipelinePlanningError;
use crate::pipeline::dataframe::DataFramePipeline;
use crate::pipeline::dataframe::DataFrameSink;
use crate::pipeline::metadata::FileMetadata;
use crate::pipeline::metadata::MetadataOptions;
use crate::pipeline::record_batch::RecordBatchPipeline;
use crate::pipeline::record_batch::RecordBatchSink;
use crate::pipeline::spec::ColumnSpec;
use crate::pipeline::spec::DisplaySlice;
use crate::pipeline::spec::FilterSpec;
use crate::pipeline::spec::SelectItem;
use crate::pipeline::spec::SelectSpec;
use crate::resolve_file_type;

/// Fluent builder for a [`Pipeline`] (file conversion or stdout display: head/tail/sample, schema, or row count).
pub struct PipelineBuilder {
    read: Option<String>,
    /// REPL: SQL predicate applied before `select` (WHERE-like on input rows when aggregating).
    filter_before_select: Option<FilterSpec>,
    /// REPL: SQL predicate applied after `select` (post-projection or HAVING-like after `group_by` aggregates).
    filter_after_select: Option<FilterSpec>,
    select: Option<SelectSpec>,
    head: Option<usize>,
    tail: Option<usize>,
    sample: Option<usize>,
    display_row_count: bool,
    write: Option<String>,
    schema: bool,
    input_type_override: Option<FileType>,
    output_type_override: Option<FileType>,
    csv_has_header: Option<bool>,
    sparse: bool,
    json_pretty: bool,
    avro_compression: AvroCompression,
    parquet_compression: ParquetCompression,
    metadata: MetadataOptions,
    progress: Option<ProgressBar>,
    display_output_format: Option<DisplayOutputFormat>,
    display_csv_headers: Option<bool>,
}

impl Default for PipelineBuilder {
    fn default() -> Self {
        Self {
            read: None,
            filter_before_select: None,
            filter_after_select: None,
            select: None,
            head: None,
            tail: None,
            sample: None,
            display_row_count: false,
            write: None,
            schema: false,
            input_type_override: None,
            output_type_override: None,
            csv_has_header: None,
            sparse: true,
            json_pretty: false,
            avro_compression: AvroCompression::None,
            parquet_compression: ParquetCompression::None,
            metadata: MetadataOptions::default(),
            progress: None,
            display_output_format: None,
            display_csv_headers: None,
        }
    }
}

impl PipelineBuilder {
    /// Returns a builder with default options (no paths set).
    pub fn new() -> Self {
        Self::default()
    }
}

impl PipelineBuilder {
    /// Sets the input file path (required before [`build`](PipelineBuilder::build)).
    pub fn read(&mut self, path: &str) -> &mut Self {
        self.read = Some(path.to_string());
        self
    }

    /// SQL predicate for DataFusion `parse_sql_expr` + `filter`, applied **before** the pipeline `select` step (input rows / WHERE-like).
    pub fn filter_before_select(&mut self, sql: &str) -> &mut Self {
        self.filter_before_select = Some(FilterSpec::new(sql));
        self
    }

    /// SQL predicate applied **after** the pipeline `select` step (post-projection or HAVING-like when `group_by` + aggregates are present).
    pub fn filter_after_select(&mut self, sql: &str) -> &mut Self {
        self.filter_after_select = Some(FilterSpec::new(sql));
        self
    }

    /// Sets column selection as exact name matches.
    pub fn select(&mut self, columns: &[&str]) -> &mut Self {
        self.select = Some(SelectSpec {
            columns: columns
                .iter()
                .map(|c| SelectItem::column(ColumnSpec::Exact(c.to_string())))
                .collect(),
            group_by: None,
        });
        self
    }

    /// Sets column selection from a pre-built spec (e.g. from CLI conversion).
    pub fn select_spec(&mut self, spec: SelectSpec) -> &mut Self {
        self.select = Some(spec);
        self
    }
    /// Sets the output path for conversion (mutually exclusive with display-only mode).
    pub fn write<P: AsRef<Path>>(&mut self, path: P) -> &mut Self {
        self.write = Some(path.as_ref().to_string_lossy().to_string());
        self
    }
    /// Keeps the first `n` rows (with write or stdout display).
    pub fn head(&mut self, n: usize) -> &mut Self {
        self.head = Some(n);
        self
    }
    /// Keeps the last `n` rows (with write or stdout display).
    pub fn tail(&mut self, n: usize) -> &mut Self {
        self.tail = Some(n);
        self
    }
    /// Random sample of `n` rows (with write or stdout display).
    pub fn sample(&mut self, n: usize) -> &mut Self {
        self.sample = Some(n);
        self
    }
    /// Display pipeline: print total row count for the read path (and optional [`select`](PipelineBuilder::select_spec)).
    pub fn row_count(&mut self) -> &mut Self {
        self.display_row_count = true;
        self
    }
    /// Display pipeline: print schema for the read path (and optional column selection).
    pub fn schema(&mut self) -> &mut Self {
        self.schema = true;
        self
    }

    /// Override input format (e.g. from CLI `-I`); otherwise inferred from the read path extension.
    pub fn input_type(&mut self, file_type: Option<FileType>) -> &mut Self {
        self.input_type_override = file_type;
        self
    }

    /// Override output format (e.g. from CLI `-O`); otherwise inferred from the write path extension.
    pub fn output_type(&mut self, file_type: Option<FileType>) -> &mut Self {
        self.output_type_override = file_type;
        self
    }

    /// When reading CSV: whether the first row is a header (`None` means default true).
    pub fn csv_has_header(&mut self, has_header: Option<bool>) -> &mut Self {
        self.csv_has_header = has_header;
        self
    }

    /// For JSON/YAML and similar writers: omit null keys when true.
    pub fn sparse(&mut self, sparse: bool) -> &mut Self {
        self.sparse = sparse;
        self
    }

    /// When writing JSON: pretty-print when true.
    pub fn json_pretty(&mut self, json_pretty: bool) -> &mut Self {
        self.json_pretty = json_pretty;
        self
    }

    /// When writing Avro: compression codec (none/null, deflate, snappy). Ignored for other output formats.
    pub fn avro_compression(&mut self, avro_compression: AvroCompression) -> &mut Self {
        self.avro_compression = avro_compression;
        self
    }

    /// When writing Parquet: compression codec (none/null, snappy, gzip, zstd, brotli, lz4, lz4_raw). Ignored for other output formats.
    pub fn parquet_compression(&mut self, parquet_compression: ParquetCompression) -> &mut Self {
        self.parquet_compression = parquet_compression;
        self
    }

    /// Metadata from `--metadata` / `--metadata-file`. It is combined with the metadata of the
    /// input file when the pipeline is built. Only Parquet output accepts it.
    pub fn metadata(&mut self, metadata: MetadataOptions) -> &mut Self {
        self.metadata = metadata;
        self
    }

    /// Optional progress bar updated while writing from collected batches.
    pub fn progress(&mut self, progress: Option<ProgressBar>) -> &mut Self {
        self.progress = progress;
        self
    }

    /// When building a display pipeline (no `write`): stdout format (defaults to CSV if unset).
    pub fn display_format(&mut self, format: DisplayOutputFormat) -> &mut Self {
        self.display_output_format = Some(format);
        self
    }

    /// When building a display pipeline (no `write`): whether CSV output includes a header row
    /// (defaults to true if unset).
    pub fn display_csv_headers(&mut self, headers: bool) -> &mut Self {
        self.display_csv_headers = Some(headers);
        self
    }

    /// Builds a write pipeline from the builder's configuration.
    fn build_write_pipeline(
        &self,
        input_path: &str,
        output_path: &str,
        select: Option<SelectSpec>,
    ) -> Result<Pipeline> {
        ensure_at_most_one_of_head_tail_sample(self.head, self.tail, self.sample)?;
        let input_file_type = resolve_file_type(self.input_type_override, input_path)?;
        let output_file_type = resolve_file_type(self.output_type_override, output_path)?;

        if !input_file_type.supports_pipeline_conversion_input() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedInputFileType(input_file_type.to_string()),
            ));
        }
        if !output_file_type.supports_pipeline_conversion_output() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedOutputFileType(output_file_type.to_string()),
            ));
        }

        reject_orc_with_aggregates(input_file_type, &select)?;
        reject_orc_with_filters(
            input_file_type,
            &self.filter_before_select,
            &self.filter_after_select,
        )?;

        let metadata = self
            .metadata
            .resolve_for(input_path, input_file_type, output_file_type)?;

        let slice = slice_from_head_tail_sample(self.head, self.tail, self.sample);
        Ok(dispatch_pipeline(
            input_path.to_string(),
            input_file_type,
            select,
            slice,
            self.sparse,
            self.csv_has_header,
            self.filter_before_select.clone(),
            self.filter_after_select.clone(),
            UnifiedSink::Write {
                output_path: output_path.to_string(),
                output_file_type,
                json_pretty: self.json_pretty,
                avro_compression: self.avro_compression,
                parquet_compression: self.parquet_compression,
                metadata,
                progress: self.progress.clone(),
            },
        ))
    }

    fn build_schema_display_pipeline(
        &self,
        input_path: &str,
        select: Option<SelectSpec>,
    ) -> Result<Pipeline> {
        let input_file_type = resolve_file_type(self.input_type_override, input_path)?;
        if !input_file_type.supports_pipeline_display_input() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedInputFileType(input_file_type.to_string()),
            ));
        }

        let output_format = self
            .display_output_format
            .unwrap_or(DisplayOutputFormat::Csv);
        let sparse = self.sparse;
        let input_path = input_path.to_string();
        let csv_has_header = self.csv_has_header;

        reject_orc_with_aggregates(input_file_type, &select)?;
        reject_orc_with_filters(
            input_file_type,
            &self.filter_before_select,
            &self.filter_after_select,
        )?;

        Ok(dispatch_pipeline(
            input_path,
            input_file_type,
            select,
            None,
            sparse,
            csv_has_header,
            self.filter_before_select.clone(),
            self.filter_after_select.clone(),
            UnifiedSink::Schema {
                output_format,
                sparse,
            },
        ))
    }

    fn build_row_count_display_pipeline(
        &self,
        input_path: &str,
        select: Option<SelectSpec>,
    ) -> Result<Pipeline> {
        let input_file_type = resolve_file_type(self.input_type_override, input_path)?;
        if !input_file_type.supports_pipeline_display_input() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedInputFileType(input_file_type.to_string()),
            ));
        }

        let input_path = input_path.to_string();
        let csv_has_header = self.csv_has_header;
        let sparse = self.sparse;

        reject_orc_with_aggregates(input_file_type, &select)?;
        reject_orc_with_filters(
            input_file_type,
            &self.filter_before_select,
            &self.filter_after_select,
        )?;

        Ok(dispatch_pipeline(
            input_path,
            input_file_type,
            select,
            None,
            sparse,
            csv_has_header,
            self.filter_before_select.clone(),
            self.filter_after_select.clone(),
            UnifiedSink::Count,
        ))
    }

    /// Builds a display pipeline from the builder's configuration.
    fn build_display_pipeline(
        &self,
        input_path: &str,
        select: Option<SelectSpec>,
    ) -> Result<Pipeline> {
        let slice =
            slice_from_head_tail_sample(self.head, self.tail, self.sample).ok_or_else(|| {
                Error::PipelinePlanningError(PipelinePlanningError::MissingRequiredStage(
                    "head(n), tail(n), or sample(n)".to_string(),
                ))
            })?;
        let input_file_type = resolve_file_type(self.input_type_override, input_path)?;
        if !input_file_type.supports_pipeline_display_input() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedInputFileType(input_file_type.to_string()),
            ));
        }

        let output_format = self
            .display_output_format
            .unwrap_or(DisplayOutputFormat::Csv);
        let csv_stdout_headers = self.display_csv_headers.unwrap_or(true);

        let input_path = input_path.to_string();
        let csv_has_header = self.csv_has_header;
        let sparse = self.sparse;

        reject_orc_with_aggregates(input_file_type, &select)?;
        reject_orc_with_filters(
            input_file_type,
            &self.filter_before_select,
            &self.filter_after_select,
        )?;

        Ok(dispatch_pipeline(
            input_path,
            input_file_type,
            select,
            Some(slice),
            sparse,
            csv_has_header,
            self.filter_before_select.clone(),
            self.filter_after_select.clone(),
            UnifiedSink::Display {
                output_format,
                csv_stdout_headers,
            },
        ))
    }

    /// Display pipeline: global aggregate `select(sum(...), avg(...), min(...), max(...), count(...), count_distinct(...), ...)` with full result (one row) to stdout.
    fn build_aggregate_display_pipeline(
        &self,
        input_path: &str,
        select: Option<SelectSpec>,
    ) -> Result<Pipeline> {
        let input_file_type = resolve_file_type(self.input_type_override, input_path)?;
        if !input_file_type.supports_pipeline_display_input() {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::UnsupportedInputFileType(input_file_type.to_string()),
            ));
        }
        if input_file_type == FileType::Orc
            && select.as_ref().is_some_and(SelectSpec::has_aggregates)
        {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::AggregatesNotSupportedForOrc,
            ));
        }
        reject_orc_with_filters(
            input_file_type,
            &self.filter_before_select,
            &self.filter_after_select,
        )?;
        let output_format = self
            .display_output_format
            .unwrap_or(DisplayOutputFormat::Csv);
        let csv_stdout_headers = self.display_csv_headers.unwrap_or(true);
        let input_path = input_path.to_string();
        let csv_has_header = self.csv_has_header;
        let sparse = self.sparse;
        Ok(Pipeline::DataFrame(DataFramePipeline {
            input_path,
            input_file_type,
            select,
            filter_before_select: self.filter_before_select.clone(),
            filter_after_select: self.filter_after_select.clone(),
            slice: None,
            csv_has_header,
            sparse,
            sink: DataFrameSink::Display {
                output_format,
                csv_stdout_headers,
            },
        }))
    }

    /// Consumes configuration and returns a [`Pipeline`] or a planning error.
    pub fn build(&mut self) -> Result<Pipeline> {
        let input_path = self.read.as_ref().ok_or_else(|| {
            Error::PipelinePlanningError(PipelinePlanningError::MissingRequiredStage(
                "read(path)".to_string(),
            ))
        })?;

        if self.write.is_some() && (self.schema || self.display_row_count) {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::ConflictingOptions(
                    "schema and row count are not supported with write(path)".to_string(),
                ),
            ));
        }

        ensure_display_stage_exclusivity(
            self.head,
            self.tail,
            self.sample,
            self.schema,
            self.display_row_count,
        )?;

        let select = self.select.clone();
        if let Some(spec) = &select
            && spec.is_empty()
        {
            return Err(Error::PipelinePlanningError(
                PipelinePlanningError::SelectEmpty,
            ));
        }

        if let Some(output_path) = &self.write {
            self.build_write_pipeline(input_path, output_path, select)
        } else if self.schema {
            self.build_schema_display_pipeline(input_path, select)
        } else if self.display_row_count {
            self.build_row_count_display_pipeline(input_path, select)
        } else if self.head.is_none()
            && self.tail.is_none()
            && self.sample.is_none()
            && select.as_ref().is_some_and(|spec| {
                spec.is_aggregate_only() || (spec.has_group_by() && !spec.is_empty())
            })
        {
            self.build_aggregate_display_pipeline(input_path, select)
        } else {
            self.build_display_pipeline(input_path, select)
        }
    }
}

/// Sink description shared by dataframe and record-batch sinks (isomorphic variants) for dispatch.
enum UnifiedSink {
    Write {
        output_path: String,
        output_file_type: FileType,
        json_pretty: bool,
        avro_compression: AvroCompression,
        parquet_compression: ParquetCompression,
        metadata: FileMetadata,
        progress: Option<ProgressBar>,
    },
    Display {
        output_format: DisplayOutputFormat,
        csv_stdout_headers: bool,
    },
    Schema {
        output_format: DisplayOutputFormat,
        sparse: bool,
    },
    Count,
}

#[allow(clippy::too_many_arguments)]
fn dispatch_pipeline(
    input_path: String,
    input_file_type: FileType,
    select: Option<SelectSpec>,
    slice: Option<DisplaySlice>,
    sparse: bool,
    csv_has_header: Option<bool>,
    filter_before_select: Option<FilterSpec>,
    filter_after_select: Option<FilterSpec>,
    sink: UnifiedSink,
) -> Pipeline {
    if input_file_type == FileType::Orc {
        Pipeline::RecordBatch(RecordBatchPipeline {
            input_path,
            input_file_type,
            select,
            slice,
            sparse,
            sink: unified_to_record_batch_sink(sink),
        })
    } else {
        Pipeline::DataFrame(DataFramePipeline {
            input_path,
            input_file_type,
            select,
            filter_before_select,
            filter_after_select,
            slice,
            csv_has_header,
            sparse,
            sink: unified_to_dataframe_sink(sink),
        })
    }
}

fn unified_to_dataframe_sink(sink: UnifiedSink) -> DataFrameSink {
    match sink {
        UnifiedSink::Write {
            output_path,
            output_file_type,
            json_pretty,
            avro_compression,
            parquet_compression,
            metadata,
            progress,
        } => DataFrameSink::Write {
            output_path,
            output_file_type,
            json_pretty,
            avro_compression,
            parquet_compression,
            metadata,
            progress,
        },
        UnifiedSink::Display {
            output_format,
            csv_stdout_headers,
        } => DataFrameSink::Display {
            output_format,
            csv_stdout_headers,
        },
        UnifiedSink::Schema {
            output_format,
            sparse,
        } => DataFrameSink::Schema {
            output_format,
            sparse,
        },
        UnifiedSink::Count => DataFrameSink::Count,
    }
}

fn unified_to_record_batch_sink(sink: UnifiedSink) -> RecordBatchSink {
    match sink {
        UnifiedSink::Write {
            output_path,
            output_file_type,
            json_pretty,
            avro_compression,
            parquet_compression,
            metadata,
            progress,
        } => RecordBatchSink::Write {
            output_path,
            output_file_type,
            json_pretty,
            avro_compression,
            parquet_compression,
            metadata,
            progress,
        },
        UnifiedSink::Display {
            output_format,
            csv_stdout_headers,
        } => RecordBatchSink::Display {
            output_format,
            csv_stdout_headers,
        },
        UnifiedSink::Schema {
            output_format,
            sparse,
        } => RecordBatchSink::Schema {
            output_format,
            sparse,
        },
        UnifiedSink::Count => RecordBatchSink::Count,
    }
}

fn reject_orc_with_aggregates(
    input_file_type: FileType,
    select: &Option<SelectSpec>,
) -> Result<()> {
    if input_file_type == FileType::Orc && select.as_ref().is_some_and(SelectSpec::has_aggregates) {
        return Err(Error::PipelinePlanningError(
            PipelinePlanningError::AggregatesNotSupportedForOrc,
        ));
    }
    Ok(())
}

fn reject_orc_with_filters(
    input_file_type: FileType,
    filter_before_select: &Option<FilterSpec>,
    filter_after_select: &Option<FilterSpec>,
) -> Result<()> {
    if input_file_type == FileType::Orc
        && (filter_before_select.is_some() || filter_after_select.is_some())
    {
        return Err(Error::PipelinePlanningError(
            PipelinePlanningError::FilterNotSupportedForOrc,
        ));
    }
    Ok(())
}

fn slice_from_head_tail_sample(
    head: Option<usize>,
    tail: Option<usize>,
    sample: Option<usize>,
) -> Option<DisplaySlice> {
    sample
        .map(DisplaySlice::Sample)
        .or_else(|| tail.map(DisplaySlice::Tail))
        .or_else(|| head.map(DisplaySlice::Head))
}

fn ensure_at_most_one_of_head_tail_sample(
    head: Option<usize>,
    tail: Option<usize>,
    sample: Option<usize>,
) -> Result<()> {
    let slice_count =
        usize::from(head.is_some()) + usize::from(tail.is_some()) + usize::from(sample.is_some());
    if slice_count > 1 {
        return Err(Error::PipelinePlanningError(
            PipelinePlanningError::ConflictingOptions(
                "only one of head(n), tail(n), or sample(n) may be set".to_string(),
            ),
        ));
    }
    Ok(())
}

/// Ensures slice operations (head/tail/sample) are not combined with each other or with
/// `schema` / row-count display, and that at most one of schema vs row-count is set.
fn ensure_display_stage_exclusivity(
    head: Option<usize>,
    tail: Option<usize>,
    sample: Option<usize>,
    schema: bool,
    display_row_count: bool,
) -> Result<()> {
    ensure_at_most_one_of_head_tail_sample(head, tail, sample)?;
    let has_slice = head.is_some() || tail.is_some() || sample.is_some();
    let meta_stages = usize::from(schema) + usize::from(display_row_count);
    if meta_stages > 1 {
        return Err(Error::PipelinePlanningError(
            PipelinePlanningError::ConflictingOptions(
                "only one of schema(), head(n), tail(n), sample(n), or row count may be set"
                    .to_string(),
            ),
        ));
    }
    if has_slice && meta_stages > 0 {
        return Err(Error::PipelinePlanningError(
            PipelinePlanningError::ConflictingOptions(
                "schema and row count cannot be combined with head(n), tail(n), or sample(n)"
                    .to_string(),
            ),
        ));
    }
    Ok(())
}
