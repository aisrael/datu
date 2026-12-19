//! Key/value metadata that can be written into output files (currently Parquet).
//!
//! Metadata comes from three places. Lowest priority first: metadata inherited from the input
//! file, `--metadata-file` entries, and `--metadata` entries.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use saphyr::LoadableYamlNode;
use saphyr::Scalar;
use saphyr::Yaml;

use crate::Error;
use crate::FileType;
use crate::Result;

/// File-level key/value metadata. Keys are kept sorted so output is stable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileMetadata(BTreeMap<String, String>);

fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::InvalidMetadata(message.into()))
}

impl FileMetadata {
    /// Creates empty metadata.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true when there are no entries.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the number of entries.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Adds an entry. An existing entry with the same key is replaced.
    pub fn insert<K: Into<String>, V: Into<String>>(&mut self, key: K, value: V) {
        self.0.insert(key.into(), value.into());
    }

    /// Returns the value for `key`, if any.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    /// Iterates over entries in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Adds all entries of `other`. Entries of `other` win on duplicate keys.
    pub fn extend(&mut self, other: FileMetadata) {
        self.0.extend(other.0);
    }

    /// Parses one `--metadata` argument. The key ends at the first `:` or `=`.
    ///
    /// The shell has already removed quotes and escapes, so the value may hold any character.
    pub fn parse_pair(arg: &str) -> Result<(String, String)> {
        let Some(index) = arg.find([':', '=']) else {
            return invalid(format!("'{arg}' must have the form KEY:VALUE or KEY=VALUE"));
        };
        let (key, rest) = arg.split_at(index);
        if key.is_empty() {
            return invalid(format!("'{arg}' has an empty key"));
        }
        // Skip the one-byte separator.
        Ok((key.to_string(), rest[1..].to_string()))
    }

    /// Reads a metadata file. The format comes from the file extension: `.json`, `.yaml`,
    /// `.yml` or `.properties`.
    pub fn from_file(path: &Path) -> Result<Self> {
        let extension = path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        let parse: fn(&str) -> Result<Self> = match extension.as_str() {
            "json" => Self::from_json_str,
            "yaml" | "yml" => Self::from_yaml_str,
            "properties" => Self::from_properties_str,
            _ => {
                return invalid(format!(
                    "'{}': unknown metadata file type (use .json, .yaml, .yml or .properties)",
                    path.display()
                ));
            }
        };
        let text = std::fs::read_to_string(path).map_err(|e| {
            Error::InvalidMetadata(format!("cannot read '{}': {e}", path.display()))
        })?;
        parse(&text).map_err(|e| match e {
            Error::InvalidMetadata(m) => {
                Error::InvalidMetadata(format!("'{}': {m}", path.display()))
            }
            other => other,
        })
    }

    /// Parses a JSON object whose values are all scalars.
    pub fn from_json_str(text: &str) -> Result<Self> {
        let value: serde_json::Value = serde_json::from_str(text)
            .map_err(|e| Error::InvalidMetadata(format!("invalid JSON: {e}")))?;
        let serde_json::Value::Object(map) = value else {
            return invalid("JSON metadata must be an object of key/value pairs");
        };
        let mut metadata = Self::new();
        for (key, value) in map {
            let text = match value {
                serde_json::Value::String(s) => s,
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::Bool(b) => b.to_string(),
                serde_json::Value::Null => {
                    return invalid(format!(
                        "key '{key}' is null; only single-level values are allowed"
                    ));
                }
                serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
                    return invalid(format!(
                        "key '{key}' has a nested value; only single-level key/value pairs are allowed"
                    ));
                }
            };
            metadata.insert(key, text);
        }
        Ok(metadata)
    }

    /// Parses a YAML mapping whose values are all scalars.
    pub fn from_yaml_str(text: &str) -> Result<Self> {
        let documents = Yaml::load_from_str(text)
            .map_err(|e| Error::InvalidMetadata(format!("invalid YAML: {e}")))?;
        let Some(Yaml::Mapping(map)) = documents.into_iter().next() else {
            return invalid("YAML metadata must be a mapping of key/value pairs");
        };
        let mut metadata = Self::new();
        for (key, value) in &map {
            let Some(key) = yaml_scalar_to_string(key) else {
                return invalid("YAML metadata keys must be scalars");
            };
            match value {
                Yaml::Value(Scalar::Null) => {
                    return invalid(format!(
                        "key '{key}' is null; only single-level values are allowed"
                    ));
                }
                Yaml::Mapping(_) | Yaml::Sequence(_) => {
                    return invalid(format!(
                        "key '{key}' has a nested value; only single-level key/value pairs are allowed"
                    ));
                }
                other => match yaml_scalar_to_string(other) {
                    Some(v) => metadata.insert(key, v),
                    None => return invalid(format!("key '{key}' has an unsupported value")),
                },
            }
        }
        Ok(metadata)
    }

    /// Parses Java-style `.properties` text.
    ///
    /// Supports `key=value`, `key:value` and `key value`; `#` and `!` comment lines; a trailing
    /// `\` to continue a line; and the escapes `\n`, `\t`, `\r`, `\f`, `\\` and `\uXXXX`.
    pub fn from_properties_str(text: &str) -> Result<Self> {
        let mut metadata = Self::new();
        for line in properties_logical_lines(text) {
            let (key, value) = split_properties_line(&line);
            let key = unescape_properties(key)?;
            if key.is_empty() {
                return invalid(format!("empty key in properties line '{line}'"));
            }
            metadata.insert(key, unescape_properties(value)?);
        }
        Ok(metadata)
    }

    /// Reads the metadata stored in an input file. Formats without metadata give none.
    pub fn from_input_file(path: &str, file_type: FileType) -> Result<Self> {
        match file_type {
            FileType::Parquet => crate::pipeline::parquet::read_file_metadata(path),
            FileType::Avro => crate::pipeline::avro_header::read_user_metadata(path),
            _ => Ok(Self::new()),
        }
    }

    /// Combines inherited, file and command-line metadata.
    ///
    /// If any file is given, it replaces all inherited metadata. Command-line pairs then add to
    /// or override single keys.
    pub fn resolve(
        inherited: FileMetadata,
        files: &[PathBuf],
        pairs: &[String],
    ) -> Result<FileMetadata> {
        let mut result = if files.is_empty() {
            inherited
        } else {
            let mut from_files = Self::new();
            for file in files {
                from_files.extend(Self::from_file(file)?);
            }
            from_files
        };
        for pair in pairs {
            let (key, value) = Self::parse_pair(pair)?;
            result.insert(key, value);
        }
        Ok(result)
    }
}

/// Metadata options as given on the command line, before they are combined with the metadata
/// of the input file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataOptions {
    /// Paths given with `--metadata-file`.
    pub files: Vec<PathBuf>,
    /// Arguments given with `--metadata`.
    pub pairs: Vec<String>,
}

impl MetadataOptions {
    /// Returns true when neither `--metadata` nor `--metadata-file` was given.
    pub fn is_empty(&self) -> bool {
        self.files.is_empty() && self.pairs.is_empty()
    }

    /// Computes the metadata to write for a conversion.
    ///
    /// Metadata of the input file is kept, then changed by the options. Options given for an
    /// output format that cannot hold metadata are an error; metadata of the input file is
    /// silently dropped for such formats.
    pub fn resolve_for(
        &self,
        input_path: &str,
        input_file_type: FileType,
        output_file_type: FileType,
    ) -> Result<FileMetadata> {
        if !output_file_type.supports_file_metadata() {
            if self.is_empty() {
                return Ok(FileMetadata::new());
            }
            return invalid(format!(
                "--metadata and --metadata-file are not supported for {output_file_type} output"
            ));
        }
        // Planning must not fail on an input that is missing or unreadable: reading the input
        // reports that error with better context, so inherited metadata is just empty here.
        let inherited =
            FileMetadata::from_input_file(input_path, input_file_type).unwrap_or_default();
        let metadata = FileMetadata::resolve(inherited, &self.files, &self.pairs)?;
        if output_file_type == FileType::Avro
            && let Some((key, _)) = metadata
                .iter()
                .find(|(key, _)| key.starts_with(crate::pipeline::avro_header::RESERVED_PREFIX))
        {
            return invalid(format!(
                "metadata key '{key}' is reserved for Avro files: keys that start with 'avro.' are not allowed"
            ));
        }
        Ok(metadata)
    }
}

fn yaml_scalar_to_string(yaml: &Yaml) -> Option<String> {
    match yaml {
        Yaml::Value(Scalar::String(s)) => Some(s.to_string()),
        Yaml::Value(Scalar::Integer(i)) => Some(i.to_string()),
        Yaml::Value(Scalar::FloatingPoint(f)) => Some(f.to_string()),
        Yaml::Value(Scalar::Boolean(b)) => Some(b.to_string()),
        Yaml::Representation(s, _, _) => Some(s.to_string()),
        _ => None,
    }
}

/// Joins continuation lines and drops comments and blank lines.
fn properties_logical_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current: Option<String> = None;
    for raw in text.lines() {
        let line = match current.take() {
            // A continuation line loses its leading whitespace.
            Some(mut previous) => {
                previous.push_str(raw.trim_start());
                previous
            }
            None => {
                let trimmed = raw.trim_start();
                if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
                    continue;
                }
                trimmed.to_string()
            }
        };
        let backslashes = line.chars().rev().take_while(|c| *c == '\\').count();
        if backslashes % 2 == 1 {
            let mut joined = line;
            joined.pop();
            current = Some(joined);
        } else {
            lines.push(line);
        }
    }
    if let Some(rest) = current {
        lines.push(rest);
    }
    lines
}

/// Splits a logical line into the raw key and raw value.
fn split_properties_line(line: &str) -> (&str, &str) {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'=' | b':' | b' ' | b'\t' => break,
            _ => i += 1,
        }
    }
    let i = i.min(bytes.len());
    let key = &line[..i];
    let mut rest = line[i..].trim_start_matches([' ', '\t']);
    if rest.starts_with(['=', ':']) {
        rest = rest[1..].trim_start_matches([' ', '\t']);
    }
    (key, rest)
}

fn unescape_properties(raw: &str) -> Result<String> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\u{000c}'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let code = u32::from_str_radix(&hex, 16)
                    .ok()
                    .filter(|_| hex.len() == 4)
                    .and_then(char::from_u32)
                    .ok_or_else(|| {
                        Error::InvalidMetadata(format!("invalid unicode escape '\\u{hex}'"))
                    })?;
                out.push(code);
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::Builder;

    use super::*;

    fn pair(arg: &str) -> (String, String) {
        FileMetadata::parse_pair(arg).expect("valid pair")
    }

    #[test]
    fn test_parse_pair_colon_and_equals() {
        assert_eq!(pair("a:b"), ("a".into(), "b".into()));
        assert_eq!(pair("a=b"), ("a".into(), "b".into()));
    }

    #[test]
    fn test_parse_pair_first_separator_wins() {
        assert_eq!(pair("a:b:c"), ("a".into(), "b:c".into()));
        assert_eq!(pair("a=b:c"), ("a".into(), "b:c".into()));
        assert_eq!(pair("a:b=c"), ("a".into(), "b=c".into()));
    }

    #[test]
    fn test_parse_pair_quote_value() {
        assert_eq!(pair("quote:\""), ("quote".into(), "\"".into()));
    }

    #[test]
    fn test_parse_pair_empty_value_is_allowed() {
        assert_eq!(pair("a:"), ("a".into(), String::new()));
    }

    #[test]
    fn test_parse_pair_errors() {
        assert!(FileMetadata::parse_pair("novalue").is_err());
        assert!(FileMetadata::parse_pair(":v").is_err());
        assert!(FileMetadata::parse_pair("=v").is_err());
    }

    #[test]
    fn test_json_flat_object() {
        let m = FileMetadata::from_json_str(r#"{"a":"x","n":3,"b":true}"#).unwrap();
        assert_eq!(m.get("a"), Some("x"));
        assert_eq!(m.get("n"), Some("3"));
        assert_eq!(m.get("b"), Some("true"));
    }

    #[test]
    fn test_json_rejects_nested_and_non_object() {
        let err = FileMetadata::from_json_str(r#"{"a":{"b":1}}"#).unwrap_err();
        assert!(err.to_string().contains("'a'"), "{err}");
        assert!(FileMetadata::from_json_str(r#"{"a":[1]}"#).is_err());
        assert!(FileMetadata::from_json_str(r#"{"a":null}"#).is_err());
        assert!(FileMetadata::from_json_str("[1]").is_err());
        assert!(FileMetadata::from_json_str("nope").is_err());
    }

    #[test]
    fn test_yaml_flat_mapping() {
        let m = FileMetadata::from_yaml_str("a: x\nn: 3\nb: true\n").unwrap();
        assert_eq!(m.get("a"), Some("x"));
        assert_eq!(m.get("n"), Some("3"));
        assert_eq!(m.get("b"), Some("true"));
    }

    #[test]
    fn test_yaml_rejects_nested_and_non_mapping() {
        let err = FileMetadata::from_yaml_str("a:\n  b: 1\n").unwrap_err();
        assert!(err.to_string().contains("'a'"), "{err}");
        assert!(FileMetadata::from_yaml_str("a: [1, 2]\n").is_err());
        assert!(FileMetadata::from_yaml_str("a: null\n").is_err());
        assert!(FileMetadata::from_yaml_str("- a\n- b\n").is_err());
    }

    #[test]
    fn test_properties_basic() {
        let text = "# comment\n! another\n\na=1\nb: two\nc three\n  d = four \n";
        let m = FileMetadata::from_properties_str(text).unwrap();
        assert_eq!(m.get("a"), Some("1"));
        assert_eq!(m.get("b"), Some("two"));
        assert_eq!(m.get("c"), Some("three"));
        assert_eq!(m.get("d"), Some("four "));
    }

    #[test]
    fn test_properties_escapes_and_continuation() {
        let text = "k=line1\\nline2\\ttab\\\\ \\u0041\nlong=one \\\n    two\n";
        let m = FileMetadata::from_properties_str(text).unwrap();
        assert_eq!(m.get("k"), Some("line1\nline2\ttab\\ A"));
        assert_eq!(m.get("long"), Some("one two"));
    }

    #[test]
    fn test_properties_escaped_separator_in_key() {
        let m = FileMetadata::from_properties_str("a\\:b=c\n").unwrap();
        assert_eq!(m.get("a:b"), Some("c"));
    }

    #[test]
    fn test_properties_bad_unicode_escape() {
        assert!(FileMetadata::from_properties_str("a=\\u00zz\n").is_err());
    }

    fn temp_file(suffix: &str, content: &str) -> tempfile::NamedTempFile {
        let mut file = Builder::new().suffix(suffix).tempfile().unwrap();
        file.write_all(content.as_bytes()).unwrap();
        file
    }

    #[test]
    fn test_from_file_by_extension() {
        let json = temp_file(".json", r#"{"a":"1"}"#);
        let yaml = temp_file(".yml", "a: 1\n");
        let props = temp_file(".properties", "a=1\n");
        for file in [&json, &yaml, &props] {
            let m = FileMetadata::from_file(file.path()).unwrap();
            assert_eq!(m.get("a"), Some("1"));
        }
    }

    #[test]
    fn test_from_file_unknown_extension_and_missing() {
        let txt = temp_file(".txt", "a=1\n");
        assert!(FileMetadata::from_file(txt.path()).is_err());
        assert!(FileMetadata::from_file(Path::new("/no/such/file.json")).is_err());
    }

    #[test]
    fn test_from_file_error_names_the_file() {
        let json = temp_file(".json", r#"{"a":{"b":1}}"#);
        let err = FileMetadata::from_file(json.path())
            .unwrap_err()
            .to_string();
        assert!(err.contains(&json.path().display().to_string()), "{err}");
    }

    fn inherited() -> FileMetadata {
        let mut m = FileMetadata::new();
        m.insert("old", "1");
        m.insert("keep", "2");
        m
    }

    #[test]
    fn test_resolve_pairs_override_single_keys() {
        let m =
            FileMetadata::resolve(inherited(), &[], &["old:new".into(), "extra=3".into()]).unwrap();
        assert_eq!(m.get("old"), Some("new"));
        assert_eq!(m.get("keep"), Some("2"));
        assert_eq!(m.get("extra"), Some("3"));
    }

    #[test]
    fn test_resolve_file_replaces_all_inherited() {
        let file = temp_file(".json", r#"{"fresh":"x","old":"from-file"}"#);
        let m = FileMetadata::resolve(inherited(), &[file.path().to_path_buf()], &[]).unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(m.get("old"), Some("from-file"));
        assert_eq!(m.get("fresh"), Some("x"));
        assert_eq!(m.get("keep"), None);
    }

    #[test]
    fn test_resolve_pairs_win_over_file_and_files_merge_in_order() {
        let first = temp_file(".json", r#"{"a":"1","b":"1"}"#);
        let second = temp_file(".properties", "b=2\n");
        let files = vec![first.path().to_path_buf(), second.path().to_path_buf()];
        let m = FileMetadata::resolve(inherited(), &files, &["a:cli".into()]).unwrap();
        assert_eq!(m.get("a"), Some("cli"));
        assert_eq!(m.get("b"), Some("2"));
        assert_eq!(m.len(), 2);
    }
}
