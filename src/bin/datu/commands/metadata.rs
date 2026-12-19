use std::path::PathBuf;

use clap::Args;
use datu::pipeline::metadata::MetadataOptions;

/// Options that add key/value metadata to the output file. Shared by `convert`, `concat` and
/// `split`.
#[derive(Args, Debug, Clone, Default)]
pub struct MetadataArgs {
    #[arg(
        long = "metadata",
        value_name = "KEY:VALUE",
        help = "Add a metadata entry to the output file, as KEY:VALUE or KEY=VALUE (the first : or = ends the key). Can be repeated. Only applies to Parquet output."
    )]
    pub metadata: Vec<String>,
    #[arg(
        long = "metadata-file",
        value_name = "PATH",
        help = "Read metadata from a flat JSON, YAML (.yaml/.yml) or .properties file. Replaces all metadata of the input file. Can be repeated. Only applies to Parquet output."
    )]
    pub metadata_file: Vec<PathBuf>,
}

impl MetadataArgs {
    /// Converts the command-line values to pipeline options.
    pub fn to_options(&self) -> MetadataOptions {
        MetadataOptions {
            files: self.metadata_file.clone(),
            pairs: self.metadata.clone(),
        }
    }
}
