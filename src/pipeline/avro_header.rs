//! Reads and rewrites the header of an Avro object container file.
//!
//! The header holds a map of metadata entries. `arrow-avro` writes only `avro.schema` and
//! `avro.codec` to it and cannot add other entries. Datu adds user metadata by rewriting the
//! header and copying the rest of the file (sync marker and data blocks) without change. See
//! `docs/adrs/0002-avro-metadata-header-patch.md`.
//!
//! File layout: the magic `Obj\x01`, a map of byte-string entries, a 16-byte sync marker, and
//! data blocks. The map is a series of blocks. Each block starts with an entry count and the
//! series ends with a count of zero. A negative count means that the block byte size follows.

use std::fs::File;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;

use crate::Error;
use crate::Result;
use crate::pipeline::metadata::FileMetadata;

const MAGIC: &[u8; 4] = b"Obj\x01";

/// The Avro specification reserves this key prefix for the library.
pub(crate) const RESERVED_PREFIX: &str = "avro.";

type Entry = (Vec<u8>, Vec<u8>);

fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::InvalidMetadata(message.into()))
}

/// Reads one zigzag-encoded variable-length integer.
fn read_long(reader: &mut impl Read) -> Result<i64> {
    let mut value: u64 = 0;
    for shift in (0..70).step_by(7) {
        let mut byte = [0u8; 1];
        reader.read_exact(&mut byte).map_err(Error::IoError)?;
        value |= u64::from(byte[0] & 0x7f)
            .checked_shl(shift)
            .ok_or_else(|| Error::InvalidMetadata("invalid Avro header: long too large".into()))?;
        if byte[0] & 0x80 == 0 {
            return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
        }
    }
    invalid("invalid Avro header: long too large")
}

fn write_long(writer: &mut impl Write, value: i64) -> Result<()> {
    let mut v = ((value << 1) ^ (value >> 63)) as u64;
    while v >= 0x80 {
        writer
            .write_all(&[(v as u8 & 0x7f) | 0x80])
            .map_err(Error::IoError)?;
        v >>= 7;
    }
    writer.write_all(&[v as u8]).map_err(Error::IoError)
}

fn read_bytes(reader: &mut impl Read) -> Result<Vec<u8>> {
    let length = u64::try_from(read_long(reader)?)
        .or_else(|_| invalid("invalid Avro header: negative length"))?;
    // `take` avoids a huge allocation when the length of a damaged file is wrong.
    let mut bytes = Vec::new();
    reader
        .take(length)
        .read_to_end(&mut bytes)
        .map_err(Error::IoError)?;
    if bytes.len() as u64 != length {
        return invalid("invalid Avro header: unexpected end of file");
    }
    Ok(bytes)
}

fn write_bytes(writer: &mut impl Write, bytes: &[u8]) -> Result<()> {
    write_long(writer, bytes.len() as i64)?;
    writer.write_all(bytes).map_err(Error::IoError)
}

/// Reads the magic and the header map. The reader is left at the sync marker.
fn read_header(reader: &mut impl Read) -> Result<Vec<Entry>> {
    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic).map_err(Error::IoError)?;
    if &magic != MAGIC {
        return invalid("not an Avro object container file");
    }
    let mut entries = Vec::new();
    loop {
        let mut count = read_long(reader)?;
        if count == 0 {
            return Ok(entries);
        }
        if count < 0 {
            count = count.checked_neg().unwrap_or(0);
            // The byte size of the block is not needed.
            read_long(reader)?;
        }
        for _ in 0..count {
            let key = read_bytes(reader)?;
            let value = read_bytes(reader)?;
            entries.push((key, value));
        }
    }
}

/// Reads the user metadata of an Avro file. Entries that the library owns (`avro.*`) are
/// skipped, and so are values that are not valid UTF-8.
pub(crate) fn read_user_metadata(path: &str) -> Result<FileMetadata> {
    let mut reader = BufReader::new(File::open(path).map_err(Error::IoError)?);
    let mut metadata = FileMetadata::new();
    for (key, value) in read_header(&mut reader)? {
        let (Ok(key), Ok(value)) = (String::from_utf8(key), String::from_utf8(value)) else {
            log::warn!("Skipping Avro metadata entry that is not valid UTF-8 in {path}");
            continue;
        };
        if !key.starts_with(RESERVED_PREFIX) {
            metadata.insert(key, value);
        }
    }
    Ok(metadata)
}

/// Adds `metadata` to the header of the Avro file at `path`. An entry with the same key is
/// replaced. The data blocks are copied without change.
///
/// The new file is written next to the old one and then renamed, so a failure never leaves a
/// half-written output file.
pub(crate) fn add_user_metadata(path: &str, metadata: &FileMetadata) -> Result<()> {
    if metadata.is_empty() {
        return Ok(());
    }
    if let Some((key, _)) = metadata
        .iter()
        .find(|(key, _)| key.starts_with(RESERVED_PREFIX))
    {
        return invalid(format!(
            "metadata key '{key}' is reserved: keys that start with '{RESERVED_PREFIX}' are not allowed"
        ));
    }

    let temp_path = format!("{path}.metadata.tmp");
    let result = rewrite_header(path, &temp_path, metadata);
    match result {
        Ok(()) => std::fs::rename(&temp_path, path).map_err(Error::IoError),
        Err(e) => {
            // The original file is untouched; only the temporary file needs to go.
            let _ = std::fs::remove_file(&temp_path);
            Err(e)
        }
    }
}

fn rewrite_header(path: &str, temp_path: &str, metadata: &FileMetadata) -> Result<()> {
    let mut reader = BufReader::new(File::open(path).map_err(Error::IoError)?);
    let mut entries = read_header(&mut reader)?;
    for (key, value) in metadata.iter() {
        entries.retain(|(existing, _)| existing != key.as_bytes());
        entries.push((key.as_bytes().to_vec(), value.as_bytes().to_vec()));
    }

    let mut writer = BufWriter::new(File::create(temp_path).map_err(Error::IoError)?);
    writer.write_all(MAGIC).map_err(Error::IoError)?;
    write_long(&mut writer, entries.len() as i64)?;
    for (key, value) in &entries {
        write_bytes(&mut writer, key)?;
        write_bytes(&mut writer, value)?;
    }
    write_long(&mut writer, 0)?;
    std::io::copy(&mut reader, &mut writer).map_err(Error::IoError)?;
    writer.flush().map_err(Error::IoError)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use apache_avro::Reader as ApacheReader;
    use tempfile::tempdir;

    use super::*;

    fn long_bytes(value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        write_long(&mut out, value).unwrap();
        out
    }

    #[test]
    fn test_long_round_trip() {
        for value in [0, 1, -1, 63, 64, -64, 300, -300, i64::MAX, i64::MIN + 1] {
            let bytes = long_bytes(value);
            assert_eq!(read_long(&mut Cursor::new(bytes)).unwrap(), value);
        }
    }

    #[test]
    fn test_read_long_rejects_overlong_input() {
        let bytes = vec![0xff; 12];
        assert!(read_long(&mut Cursor::new(bytes)).is_err());
    }

    #[test]
    fn test_read_header_with_negative_block_count() {
        let mut bytes = MAGIC.to_vec();
        // One block of two entries, written with a negative count and a byte size.
        bytes.extend(long_bytes(-2));
        bytes.extend(long_bytes(0));
        for part in [&b"k1"[..], b"v1", b"k2", b"v2"] {
            bytes.extend(long_bytes(part.len() as i64));
            bytes.extend(part);
        }
        bytes.extend(long_bytes(0));
        bytes.extend(b"SYNC");
        let mut cursor = Cursor::new(bytes);
        let entries = read_header(&mut cursor).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1], (b"k2".to_vec(), b"v2".to_vec()));
        let mut rest = Vec::new();
        cursor.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"SYNC");
    }

    #[test]
    fn test_read_header_rejects_other_files() {
        assert!(read_header(&mut Cursor::new(b"PAR1....".to_vec())).is_err());
        assert!(read_header(&mut Cursor::new(b"Obj".to_vec())).is_err());
    }

    #[test]
    fn test_read_header_rejects_truncated_entry() {
        let mut bytes = MAGIC.to_vec();
        bytes.extend(long_bytes(1));
        bytes.extend(long_bytes(50));
        bytes.extend(b"short");
        assert!(read_header(&mut Cursor::new(bytes)).is_err());
    }

    fn sample_metadata() -> FileMetadata {
        let mut metadata = FileMetadata::new();
        metadata.insert("source", "unit-test");
        metadata.insert("quote", "\"");
        metadata
    }

    fn copy_fixture(dir: &std::path::Path) -> String {
        let path = dir.join("copy.avro");
        std::fs::copy("fixtures/userdata5.avro", &path).unwrap();
        path.to_str().unwrap().to_string()
    }

    fn record_count(path: &str) -> usize {
        ApacheReader::new(BufReader::new(File::open(path).unwrap()))
            .unwrap()
            .count()
    }

    #[test]
    fn test_add_user_metadata_keeps_records_and_can_be_read_back() {
        let dir = tempdir().unwrap();
        let path = copy_fixture(dir.path());
        let before = record_count(&path);
        add_user_metadata(&path, &sample_metadata()).unwrap();

        assert_eq!(record_count(&path), before);
        assert_eq!(read_user_metadata(&path).unwrap(), sample_metadata());
        // The independent apache-avro reader sees the same entries.
        let reader = ApacheReader::new(BufReader::new(File::open(&path).unwrap())).unwrap();
        assert_eq!(
            reader.user_metadata().get("source").map(Vec::as_slice),
            Some(&b"unit-test"[..])
        );
        assert!(!std::path::Path::new(&format!("{path}.metadata.tmp")).exists());
    }

    #[test]
    fn test_add_user_metadata_replaces_existing_key() {
        let dir = tempdir().unwrap();
        let path = copy_fixture(dir.path());
        add_user_metadata(&path, &sample_metadata()).unwrap();
        let mut update = FileMetadata::new();
        update.insert("source", "changed");
        add_user_metadata(&path, &update).unwrap();
        let read_back = read_user_metadata(&path).unwrap();
        assert_eq!(read_back.get("source"), Some("changed"));
        assert_eq!(read_back.get("quote"), Some("\""));
    }

    #[test]
    fn test_add_user_metadata_rejects_reserved_keys() {
        let dir = tempdir().unwrap();
        let path = copy_fixture(dir.path());
        let mut metadata = FileMetadata::new();
        metadata.insert("avro.schema", "{}");
        let err = add_user_metadata(&path, &metadata).unwrap_err().to_string();
        assert!(err.contains("avro.schema"), "{err}");
        assert_eq!(read_user_metadata(&path).unwrap(), FileMetadata::new());
    }

    #[test]
    fn test_add_user_metadata_with_empty_metadata_changes_nothing() {
        let dir = tempdir().unwrap();
        let path = copy_fixture(dir.path());
        let before = std::fs::read(&path).unwrap();
        add_user_metadata(&path, &FileMetadata::new()).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn test_add_user_metadata_failure_leaves_original_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("not_avro.avro");
        std::fs::write(&path, b"not an avro file").unwrap();
        let path = path.to_str().unwrap();
        assert!(add_user_metadata(path, &sample_metadata()).is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"not an avro file");
        assert!(!std::path::Path::new(&format!("{path}.metadata.tmp")).exists());
    }
}
