//! Compares ways to write an Avro file that carries user metadata in its header.
//!
//! - `arrow_avro_only`: baseline, no metadata (what datu does today).
//! - `arrow_avro_then_apache_rewrite` (A): write with arrow-avro, then read every record and
//!   write it again with apache-avro, adding the metadata.
//! - `arrow_avro_then_header_patch` (A'): write with arrow-avro, then rewrite only the header
//!   map and copy the data blocks unchanged.
//! - `apache_avro_only` (B): convert Arrow batches to Avro values and write everything with
//!   apache-avro, metadata included.
//!
//! The data is `fixtures/userdata.parquet` repeated to reach each row count. The converter in B
//! handles only the Arrow types in that file; a real implementation needs all types.

use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use apache_avro::Codec;
use apache_avro::DeflateSettings;
use apache_avro::Reader as ApacheReader;
use apache_avro::Schema as ApacheSchema;
use apache_avro::Writer as ApacheWriter;
use apache_avro::types::Value;
use arrow::array::Array;
use arrow::array::AsArray;
use arrow::compute::concat_batches;
use arrow::datatypes::DataType;
use arrow::datatypes::Float64Type;
use arrow::datatypes::Int32Type;
use arrow::datatypes::SchemaRef;
use arrow::datatypes::TimeUnit;
use arrow::datatypes::TimestampNanosecondType;
use arrow::record_batch::RecordBatch;
use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::AvroSchema;
use arrow_avro::writer::WriterBuilder;
use criterion::BenchmarkId;
use criterion::Criterion;
use criterion::criterion_group;
use criterion::criterion_main;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

#[derive(Clone, Copy)]
enum CodecChoice {
    None,
    Snappy,
    Deflate,
}

impl CodecChoice {
    fn name(self) -> &'static str {
        match self {
            CodecChoice::None => "none",
            CodecChoice::Snappy => "snappy",
            CodecChoice::Deflate => "deflate",
        }
    }

    fn arrow(self) -> Option<CompressionCodec> {
        match self {
            CodecChoice::None => None,
            CodecChoice::Snappy => Some(CompressionCodec::Snappy),
            CodecChoice::Deflate => Some(CompressionCodec::Deflate),
        }
    }

    fn apache(self) -> Codec {
        match self {
            CodecChoice::None => Codec::Null,
            CodecChoice::Snappy => Codec::Snappy,
            CodecChoice::Deflate => Codec::Deflate(DeflateSettings::default()),
        }
    }
}

fn metadata() -> Vec<(String, String)> {
    vec![
        ("source".to_string(), "benchmark".to_string()),
        ("version".to_string(), "1".to_string()),
    ]
}

/// Reads the fixture and repeats it until it has at least `rows` rows.
fn load_batches(rows: usize) -> (SchemaRef, Vec<RecordBatch>) {
    let file = File::open("fixtures/userdata.parquet").expect("fixture");
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("parquet")
        .build()
        .expect("reader");
    let base: Vec<RecordBatch> = reader.map(|b| b.expect("batch")).collect();
    let schema = base[0].schema();
    let one = concat_batches(&schema, &base).expect("concat");
    let mut batches = Vec::new();
    let mut total = 0;
    while total < rows {
        total += one.num_rows();
        batches.push(one.clone());
    }
    (schema, batches)
}

fn write_arrow_avro(path: &Path, schema: &SchemaRef, batches: &[RecordBatch], codec: CodecChoice) {
    let file = File::create(path).expect("create");
    let mut writer = WriterBuilder::new((**schema).clone())
        .with_compression(codec.arrow())
        .build::<_, arrow_avro::writer::format::AvroOcfFormat>(file)
        .expect("writer");
    for batch in batches {
        writer.write(batch).expect("write");
    }
    writer.finish().expect("finish");
}

/// A: read every record with apache-avro and write it again, adding the metadata.
fn apache_rewrite(input: &Path, output: &Path, codec: CodecChoice) {
    let reader =
        ApacheReader::new(BufReader::new(File::open(input).expect("open"))).expect("reader");
    let schema = reader.writer_schema().clone();
    let mut writer = ApacheWriter::builder()
        .schema(&schema)
        .writer(File::create(output).expect("create"))
        .codec(codec.apache())
        .build()
        .expect("writer");
    for (key, value) in metadata() {
        writer.add_user_metadata(key, value).expect("metadata");
    }
    for value in reader {
        writer.append_value(value.expect("value")).expect("append");
    }
    writer.flush().expect("flush");
}

fn read_zigzag(bytes: &[u8], pos: &mut usize) -> i64 {
    let mut value: u64 = 0;
    let mut shift = 0;
    loop {
        let byte = bytes[*pos];
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

fn write_zigzag(out: &mut Vec<u8>, value: i64) {
    let mut v = ((value << 1) ^ (value >> 63)) as u64;
    while v >= 0x80 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// A': copy the file but add entries to the header map. Data blocks are copied unchanged.
fn header_patch(input: &Path, output: &Path) {
    let bytes = std::fs::read(input).expect("read");
    assert_eq!(&bytes[..4], b"Obj\x01");
    let mut pos = 4;
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    loop {
        let mut count = read_zigzag(&bytes, &mut pos);
        if count == 0 {
            break;
        }
        if count < 0 {
            count = -count;
            let _block_size = read_zigzag(&bytes, &mut pos);
        }
        for _ in 0..count {
            let key_len = read_zigzag(&bytes, &mut pos) as usize;
            let key = bytes[pos..pos + key_len].to_vec();
            pos += key_len;
            let value_len = read_zigzag(&bytes, &mut pos) as usize;
            let value = bytes[pos..pos + value_len].to_vec();
            pos += value_len;
            entries.push((key, value));
        }
    }
    for (key, value) in metadata() {
        entries.retain(|(k, _)| k != key.as_bytes());
        entries.push((key.into_bytes(), value.into_bytes()));
    }
    let mut out = Vec::with_capacity(bytes.len() + 128);
    out.extend_from_slice(b"Obj\x01");
    write_zigzag(&mut out, entries.len() as i64);
    for (key, value) in &entries {
        write_zigzag(&mut out, key.len() as i64);
        out.extend_from_slice(key);
        write_zigzag(&mut out, value.len() as i64);
        out.extend_from_slice(value);
    }
    write_zigzag(&mut out, 0);
    out.extend_from_slice(&bytes[pos..]);
    File::create(output)
        .expect("create")
        .write_all(&out)
        .expect("write");
}

fn nullable(value: Value) -> Value {
    Value::Union(1, Box::new(value))
}

fn null() -> Value {
    Value::Union(0, Box::new(Value::Null))
}

fn column_value(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return null();
    }
    match array.data_type() {
        DataType::Int32 => nullable(Value::Int(array.as_primitive::<Int32Type>().value(row))),
        DataType::Float64 => nullable(Value::Double(
            array.as_primitive::<Float64Type>().value(row),
        )),
        DataType::Utf8 => nullable(Value::String(
            array.as_string::<i32>().value(row).to_string(),
        )),
        // arrow-avro maps timestamps without a time zone to `local-timestamp-nanos`.
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let nanos = array.as_primitive::<TimestampNanosecondType>().value(row);
            nullable(if tz.is_some() {
                Value::TimestampNanos(nanos)
            } else {
                Value::LocalTimestampNanos(nanos)
            })
        }
        other => panic!("benchmark converter does not support {other}"),
    }
}

/// B: convert Arrow rows to Avro values and write everything with apache-avro.
fn apache_only(output: &Path, schema: &SchemaRef, batches: &[RecordBatch], codec: CodecChoice) {
    let avro_json = AvroSchema::try_from(schema.as_ref())
        .expect("avro schema")
        .json_string;
    let avro_schema = ApacheSchema::parse_str(&avro_json).expect("parse schema");
    let mut writer = ApacheWriter::builder()
        .schema(&avro_schema)
        .writer(File::create(output).expect("create"))
        .codec(codec.apache())
        .build()
        .expect("writer");
    for (key, value) in metadata() {
        writer.add_user_metadata(key, value).expect("metadata");
    }
    for batch in batches {
        for row in 0..batch.num_rows() {
            let fields = batch
                .schema()
                .fields()
                .iter()
                .zip(batch.columns())
                .map(|(field, column)| (field.name().clone(), column_value(column.as_ref(), row)))
                .collect();
            writer.append_value(Value::Record(fields)).expect("append");
        }
    }
    writer.flush().expect("flush");
}

/// Checks that a file has the metadata and the expected number of records.
fn verify(path: &Path, rows: usize) {
    let reader =
        ApacheReader::new(BufReader::new(File::open(path).expect("open"))).expect("reader");
    let found: HashMap<String, String> = reader
        .user_metadata()
        .iter()
        .filter(|(k, _)| !k.starts_with("avro."))
        .map(|(k, v)| (k.clone(), String::from_utf8_lossy(v).into_owned()))
        .collect();
    for (key, value) in metadata() {
        assert_eq!(found.get(&key), Some(&value), "metadata {key} in {path:?}");
    }
    assert_eq!(reader.count(), rows, "row count in {path:?}");
}

fn avro_metadata_benchmark(c: &mut Criterion) {
    let temp = tempfile::tempdir().expect("tempdir");
    let mut group = c.benchmark_group("avro_metadata");
    group.sample_size(10);
    for rows in [10_000usize, 100_000, 1_000_000] {
        let (schema, batches) = load_batches(rows);
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        for codec in [CodecChoice::None, CodecChoice::Snappy, CodecChoice::Deflate] {
            let label = format!("{total}rows/{}", codec.name());
            let plain = temp.path().join("plain.avro");
            let out = temp.path().join("out.avro");

            // Correctness first: every approach must give a file with the metadata and all rows.
            write_arrow_avro(&plain, &schema, &batches, codec);
            apache_rewrite(&plain, &out, codec);
            verify(&out, total);
            header_patch(&plain, &out);
            verify(&out, total);
            apache_only(&out, &schema, &batches, codec);
            verify(&out, total);

            group.bench_with_input(BenchmarkId::new("arrow_avro_only", &label), &(), |b, _| {
                b.iter(|| write_arrow_avro(&plain, &Arc::clone(&schema), &batches, codec))
            });
            group.bench_with_input(
                BenchmarkId::new("arrow_avro_then_apache_rewrite", &label),
                &(),
                |b, _| {
                    b.iter(|| {
                        write_arrow_avro(&plain, &schema, &batches, codec);
                        apache_rewrite(&plain, &out, codec);
                    })
                },
            );
            group.bench_with_input(
                BenchmarkId::new("arrow_avro_then_header_patch", &label),
                &(),
                |b, _| {
                    b.iter(|| {
                        write_arrow_avro(&plain, &schema, &batches, codec);
                        header_patch(&plain, &out);
                    })
                },
            );
            group.bench_with_input(BenchmarkId::new("apache_avro_only", &label), &(), |b, _| {
                b.iter(|| apache_only(&out, &schema, &batches, codec))
            });
        }
    }
    group.finish();
}

criterion_group!(benches, avro_metadata_benchmark);
criterion_main!(benches);
