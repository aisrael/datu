# 2. Write Avro metadata by patching the file header

## Status

Accepted

## Context

Datu can write key/value metadata to Parquet files with `--metadata` and `--metadata-file`. We want the same for Avro files, and we want Avro input to keep its metadata when it is converted.

Avro files store user metadata in the header map. The map also holds `avro.schema` and `avro.codec`. The `arrow-avro` crate reads this map, but its writer writes only `avro.schema` and `avro.codec`. It has no option to add other entries. The `apache-avro` crate can read and write user metadata (`Reader::user_metadata`, `Writer::add_user_metadata`).

We compared three ways to write an Avro file with metadata. We used `benches/avro_metadata.rs` with 1,000,000 rows of `fixtures/userdata.parquet`. Times are for the whole write.

| Approach | none | snappy | deflate |
|---|---|---|---|
| Baseline: `arrow-avro`, no metadata | 0.13 s | 0.50 s | 1.23 s |
| A: `arrow-avro`, then rewrite all records with `apache-avro` | 2.26 s | 2.57 s | 5.06 s |
| B: `apache-avro` writes everything | 1.67 s | 1.74 s | 3.22 s |
| A': `arrow-avro`, then rewrite only the header | 0.21 s | 0.50 s | 1.31 s |

B needs a converter from every Arrow type to an Avro value. It must also match each choice that `arrow-avro` makes for the Avro schema. The benchmark already found one mismatch: `arrow-avro` writes a timestamp without a time zone as `local-timestamp-nanos`. A' is about 90 lines and does not depend on the data types. B is shorter in the benchmark only because it handles four types.

## Decision

- Write the Avro file with `arrow-avro` as before. If there is metadata to write, then patch the header: parse the header map, add the user entries, write the new header to a temporary file next to the output, copy the rest of the file (sync marker and data blocks) without change, and rename the temporary file over the output.
- Read Avro metadata with the same header parser. Skip keys that start with `avro.`. We do not use `apache-avro` for this: its reader needs the `snappy` feature to open a snappy file, and the header parser is already needed for the patch.
- Reject user keys that start with `avro.`. They are reserved by the Avro specification, and a change to `avro.schema` or `avro.codec` would corrupt the file.
- Files without metadata do not take the patch step, so their cost does not change.

## Consequences

- Writing Avro with metadata costs about the same as writing it without metadata. The extra work is one more pass over the file.
- Datu has its own small parser for the Avro header. It needs unit tests, including a header with a negative block count, and a round-trip check with `apache-avro`.
- `apache-avro` is a development dependency only. Tests and the benchmark use it as an independent reader.
- Only Avro object container files are handled. This matches the files that `arrow-avro` writes in datu.
- If `arrow-avro` adds support for user metadata in its writer, replace the patch step with that option. Add a new ADR that supersedes this one.
