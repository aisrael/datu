use std::fs::File;
use std::path::Path;

use async_trait::async_trait;
use datafusion::execution::options::JsonReadOptions;
use datafusion::prelude::AvroReadOptions;
use datafusion::prelude::CsvReadOptions;
use datafusion::prelude::DataFrame;
use datafusion::prelude::ParquetReadOptions;
use datafusion::prelude::SessionContext;
use orc_rust::ArrowReaderBuilder;

use crate::Error;
use crate::FileType;
use crate::Result;
use crate::errors::PipelineExecutionError;
use crate::errors::PipelinePlanningError;
use crate::pipeline::Producer;
use crate::pipeline::Step;
use crate::pipeline::dataframe::DataFrameSource;

/// Arguments for reading a file (all formats).
///
/// ## Record-batch `offset` / `limit`
///
/// For [`crate::pipeline::build_reader`], [`read_parquet`](crate::pipeline::parquet::read_parquet),
/// [`read_avro`](crate::pipeline::avro::read_avro), [`read_orc`](crate::pipeline::orc::read_orc), and
/// the CSV record-batch step, **`offset`** skips that many rows from the start of the file (default
/// `0` when unset) and **`limit`** caps how many rows are returned after that (`None` = no cap). This
/// matches SQL-style `OFFSET` / `LIMIT`. Parquet and ORC may apply these via native row selection or
/// pushdown; other formats use the same semantics with streaming adapters in
/// [`crate::pipeline::record_batch`].
///
/// In the record-batch **pipeline** [`crate::pipeline::RecordBatchHead`] applies a row cap from the
/// current reader position; [`crate::pipeline::RecordBatchTail`] keeps the **last** `n` rows only
/// and is not the same as `offset`/`limit` from the start of the file.
///
/// [`read`](read) and [`read_to_dataframe`] do **not** apply [`ReadArgs::limit`] or [`ReadArgs::offset`].
#[derive(Clone)]
pub struct ReadArgs {
    pub path: String,
    pub file_type: FileType,
    /// When reading CSV: has_header for CsvReadOptions. None is treated as true.
    pub csv_has_header: Option<bool>,
    /// Maximum rows for record-batch reads. None means read all.
    pub limit: Option<usize>,
    /// Rows to skip for record-batch reads (see struct-level docs).
    pub offset: Option<usize>,
}

impl ReadArgs {
    /// Builds read arguments with no CSV override and no row slice.
    pub fn new(path: impl Into<String>, file_type: FileType) -> Self {
        Self {
            path: path.into(),
            file_type,
            csv_has_header: None,
            limit: None,
            offset: None,
        }
    }
}

pub(crate) fn expect_file_type(args: &ReadArgs, expected: FileType) -> Result<()> {
    if args.file_type != expected {
        return Err(Error::GenericError(format!(
            "read args file type mismatch: expected {expected}, got {}",
            args.file_type
        )));
    }
    Ok(())
}

/// Outcome of [`read`](read): a DataFusion source or an ORC reader builder.
#[allow(clippy::large_enum_variant)]
pub enum ReadResult {
    DataFrame(DataFrameSource),
    OrcReaderBuilder(ArrowReaderBuilder<File>),
}

impl std::fmt::Debug for ReadResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadResult::DataFrame(source) => write!(f, "DataFrame({:?})", source),
            ReadResult::OrcReaderBuilder(builder) => write!(f, "OrcReaderBuilder({:p})", &builder),
        }
    }
}

/// Read a file and return a [ReadResult].
///
/// Does not apply [`ReadArgs::limit`] or [`ReadArgs::offset`]; use record-batch APIs for slicing.
pub async fn read(args: &ReadArgs) -> Result<ReadResult> {
    if args.file_type.supports_datafusion_file_read() {
        read_to_dataframe(&args.path, args.file_type, args.csv_has_header).await
    } else if args.file_type == FileType::Orc {
        read_to_record_batches(args)
    } else {
        Err(Error::PipelinePlanningError(
            PipelinePlanningError::UnsupportedInputFileType(args.file_type.to_string()),
        ))
    }
}

/// Tells whether a `.json` file holds a JSON array (first non-white-space byte is `[`).
///
/// Older files hold newline-delimited JSON under the `.json` name, so the layout is detected
/// from the content instead of assumed.
fn json_file_is_array(path: &str) -> Result<bool> {
    use std::io::BufReader;
    use std::io::Read;

    let file = File::open(path).map_err(Error::IoError)?;
    for byte in BufReader::new(file).bytes() {
        let byte = byte.map_err(Error::IoError)?;
        if !byte.is_ascii_whitespace() {
            return Ok(byte == b'[');
        }
    }
    Ok(false)
}

/// Loads supported formats into a [`DataFrameSource`] via DataFusion (not ORC).
///
/// Supported: [`FileType::Parquet`], [`FileType::Avro`], [`FileType::Csv`], [`FileType::Json`] (array or newline-delimited), [`FileType::Jsonl`].
/// For CSV, `csv_has_header` defaults to `true` when `None`.
///
/// Does not apply [`ReadArgs::limit`] or [`ReadArgs::offset`].
pub async fn read_to_dataframe(
    input_path: &str,
    file_type: FileType,
    csv_has_header: Option<bool>,
) -> Result<ReadResult> {
    let ctx = SessionContext::new();
    let df = match file_type {
        FileType::Parquet => {
            ctx.read_parquet(input_path, ParquetReadOptions::default())
                .await?
        }
        FileType::Avro => {
            ctx.read_avro(input_path, AvroReadOptions::default())
                .await?
        }
        FileType::Json => {
            let options = if json_file_is_array(input_path)? {
                JsonReadOptions::default().newline_delimited(false)
            } else {
                JsonReadOptions::default()
            };
            ctx.read_json(input_path, options).await?
        }
        FileType::Jsonl => {
            // DataFusion rejects files whose extension differs from the option, and JSON Lines
            // files may be named `.jsonl`, `.ndjson`, or anything when `--input` is given.
            let extension = Path::new(input_path)
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| format!(".{e}"))
                .unwrap_or_default();
            ctx.read_json(
                input_path,
                JsonReadOptions::default().file_extension(&extension),
            )
            .await?
        }
        FileType::Csv => {
            let csv_options = CsvReadOptions::new().has_header(csv_has_header.unwrap_or(true));
            ctx.read_csv(input_path, csv_options).await?
        }
        _ => {
            return Err(Error::PipelineExecutionError(
                PipelineExecutionError::UnsupportedInputFileType(file_type),
            ));
        }
    };
    let table_provider = df.into_temporary_view();
    let basename = Path::new(input_path)
        .file_stem()
        .unwrap()
        .to_string_lossy()
        .to_string();
    ctx.register_table(&basename, table_provider)?;
    let registered_df = ctx.table(&basename).await?;
    Ok(ReadResult::DataFrame(DataFrameSource::new(registered_df)))
}

/// Pipeline step that reads a file into a DataFusion [`DataFrame`] via [`read_to_dataframe`].
///
/// [`ReadArgs::file_type`] selects the format (Parquet, Avro, CSV, JSON). [`ReadArgs::offset`] and
/// [`ReadArgs::limit`] are not applied; use record-batch readers for row slicing.
pub struct DataframeFormatReader {
    pub args: ReadArgs,
}

#[async_trait(?Send)]
impl Step for DataframeFormatReader {
    type Input = ();
    type Output = DataFrameSource;

    async fn execute(self, _input: Self::Input) -> Result<Self::Output> {
        let result = read_to_dataframe(
            &self.args.path,
            self.args.file_type,
            self.args.csv_has_header,
        )
        .await?;
        let ReadResult::DataFrame(source) = result else {
            unreachable!()
        };
        Ok(source)
    }
}

#[async_trait(?Send)]
impl Producer<DataFrame> for DataframeFormatReader {
    async fn get(&mut self) -> Result<Box<DataFrame>> {
        let result = read_to_dataframe(
            &self.args.path,
            self.args.file_type,
            self.args.csv_has_header,
        )
        .await?;
        let ReadResult::DataFrame(mut source) = result else {
            unreachable!()
        };
        source.get().await
    }
}

/// Opens ORC for record-batch reading; errors for other file types.
pub fn read_to_record_batches(args: &ReadArgs) -> Result<ReadResult> {
    match args.file_type {
        FileType::Orc => {
            let file = std::fs::File::open(&args.path).map_err(Error::IoError)?;
            let builder = ArrowReaderBuilder::try_new(file).map_err(Error::OrcError)?;
            Ok(ReadResult::OrcReaderBuilder(builder))
        }
        _ => Err(Error::PipelineExecutionError(
            PipelineExecutionError::UnsupportedInputFileType(args.file_type),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_json_file_is_array() {
        assert!(json_file_is_array("fixtures/table.json").unwrap());
        assert!(!json_file_is_array("fixtures/table_lines.json").unwrap());
        let dir = std::env::temp_dir().join("datu_json_sniff_test");
        std::fs::create_dir_all(&dir).unwrap();
        let padded = dir.join("padded.json");
        std::fs::write(&padded, "\n  \t[{\"a\":1}]").unwrap();
        assert!(json_file_is_array(padded.to_str().unwrap()).unwrap());
        let empty = dir.join("empty.json");
        std::fs::write(&empty, "").unwrap();
        assert!(!json_file_is_array(empty.to_str().unwrap()).unwrap());
    }

    #[tokio::test]
    async fn test_read_datafusion_formats_yield_dataframe() {
        let cases = [
            ("fixtures/table.parquet", FileType::Parquet),
            ("fixtures/userdata5.avro", FileType::Avro),
            ("fixtures/table.csv", FileType::Csv),
            ("fixtures/table.json", FileType::Json),
            ("fixtures/table.jsonl", FileType::Jsonl),
            ("fixtures/table_lines.json", FileType::Json),
        ];
        for (path, file_type) in cases {
            let args = ReadArgs::new(path, file_type);
            let result = read(&args)
                .await
                .unwrap_or_else(|e| panic!("read {path} ({file_type}): {e}"));
            let ReadResult::DataFrame(mut source) = result else {
                panic!("expected DataFrame for {path}, got {result:?}");
            };
            source
                .get()
                .await
                .unwrap_or_else(|e| panic!("get DataFrame {path}: {e}"));
        }
    }

    #[tokio::test]
    async fn test_read_orc() {
        let args = ReadArgs::new("fixtures/userdata.orc", FileType::Orc);
        let result = read(&args).await.expect("read ORC");
        assert!(matches!(result, ReadResult::OrcReaderBuilder(_)));
    }
}
