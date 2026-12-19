# datu Version Notes

## Unreleased

### Breaking changes

- **REPL**: bare identifiers are no longer column names. `select(foo)` is now an error; use
  `select(:foo)` (case-insensitive) or `select("foo")` (exact), here and in aggregates such as
  `sum(:foo)`. The flt interpreter reads a bare identifier as a variable.

- **JSON**: `.json` output is now always a JSON array. It was one object per line before. Use
  `.jsonl` for one object per line. Reading a `.json` file still accepts both layouts. See
  `docs/adrs/0001-jsonl-file-type.md`.

### Highlights

- **Parquet and Avro metadata**: `datu convert`, `concat` and `split` accept
  `--metadata KEY:VALUE` and `--metadata-file PATH` (JSON, YAML or `.properties`, flat only) to
  write key/value metadata to Parquet and Avro output. Parquet and Avro input keep their
  metadata. `--metadata-file` replaces it; `--metadata` overrides single keys. See
  `docs/adrs/0002-avro-metadata-header-patch.md`.

- **JSON Lines**: New `jsonl` file type (`.jsonl`, `.ndjson`) for input and output.

- **`datu-wasm` crate**: New workspace member compiling schema-inspection, metadata-inspection,
  and format-conversion (Parquet/Avro/CSV/JSON) to `wasm32-unknown-unknown`, for use in the
  browser via `wasm-bindgen`.

### Improvements

- **REPL**
  - Every REPL statement is evaluated by the flt interpreter, which calls back into datu for each
    function (`read`, `filter`, `group_by`, `select`, the aggregates, `head`, `tail`, `sample`,
    `count`, `schema` and `write`). datu's own Expr planner is gone. Output is unchanged, except
    that invalid arguments now get flt's errors (`tail("x")` reports "Argument n of tail expects
    Number, found String") and the `Pipeline:` line no longer shows the implicit `|> print()`
    after `head`, `tail` or `sample`. `typeof(head)` and friends show each function's signatures.
  - `select`, `group_by` and the aggregates declare their column types, so a non-column such as
    `select(1)` or `group_by(sum(:a))` gets flt's type error, and `typeof(select)` shows what
    each one accepts.
  - `head` takes a path as well as a plan: `head("x.parquet", 5)` is shorthand for
    `read("x.parquet") |> head(5)`. Its count defaults to 10 and can be passed as a keyword, so
    `head("x.parquet")`, `read("x.parquet") |> head()` and `head("x.parquet", n: 50)` work too.
  - `sample`'s count can be passed as a keyword too, `sample(n: 5)`, and `typeof(sample)` shows
    its default.
  - Row counts are flt `Integer`s: `head`, `tail` and `sample` reject a non-integer count such as
    `head(2.5)` or `head(2.0)`, and `count()` returns an `Integer`.
  - The `Pipeline:` line quotes aliases that start with `_` (`select("_tmp": :a)`), so it parses
    back as flt; it used to print `_tmp:` bare, which flt rejects.

- **CLI**
  - `convert`, `concat`, and `split` gain `--output-avro-compression <CODEC>` (`none`, `null`,
    `deflate`, or `snappy`, case-insensitive) to control the compression codec used when writing
    Avro output. Defaults to `none` (uncompressed), matching prior behavior.
  - `convert`, `concat`, and `split` gain `--output-parquet-compression <CODEC>` (`none`, `null`,
    `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, or `lz4_raw`, case-insensitive) to control the
    compression codec used when writing Parquet output. Defaults to `none` (uncompressed),
    matching prior behavior.

- **WASM bindings**
  - `inspectSchema`, `inspectMetadata`, and `convert` exported for Parquet, Avro, CSV, and JSON.
  - Pure-Rust codec/feature selection (no C toolchain needed) so the crate builds cleanly for
    `wasm32-unknown-unknown` via `wasm-pack`.

- **Examples**
  - `examples/verification/` — smoke-tests a `pkg/` build against a fixed fixture file.
  - `examples/conversion/` — drop in a `.parquet`/`.avro` file and inspect it via a tabbed
    Metadata / Schema / Preview viewer, with paginated preview rows, entirely client-side.

- **Docs**
  - README documents the WASM bindings API and both browser examples.

## v0.3.6

### Highlights

- **Concat and split commands**: New `datu concat` merges multiple input files; `datu split` partitions a file into multiple outputs.
- **Diff command**: Renamed `--max-diffs` to `--limit` for consistency with other commands (`--max-diffs` remains supported but deprecated). Added `--json` and `--output json` for structured diff output.
- **REPL aliasing**: `select()` and `group_by()` support `name: value` keyword syntax for column and aggregate aliases.

### Improvements

- **CLI**
  - `datu concat` and `datu split` with Cucumber coverage and pipeline support.
  - `datu diff` uses `--limit` instead of `--max-diffs`; the old flag prints a deprecation warning.
  - `datu diff` accepts `--json` and `--output json` for machine-readable output.

- **REPL**
  - `select()` supports column/aggregate aliasing via `name: value` (and quoted `"name with space": value`) keyword syntax, e.g. `select(:foo, foo_bar: :bar, total: sum(:qty))`. Works for plain projections, global aggregates, and grouped aggregates (including `group_by` keys), and for ORC's plain-column select path.
  - `group_by()` keys can also carry their own alias (e.g. `group_by(key: :foo)`), which becomes the default output name for that key; a matching `select()` alias still takes precedence when present. `select()` may refer to the key by its underlying column or by the `group_by()` alias itself (e.g. `group_by(key: :foo) |> select(:key, total: sum(:qty))`).

- **Docs**
  - README expanded for concat, split, diff JSON output, and REPL aliasing.

- **Tooling**
  - Claude Code GitHub workflow added.
  - Dependency updates (`rand` 0.8.6).

### Changelog Stats

- 10 commits
- 36 files changed
- 3516 insertions
- 499 deletions

## v0.3.5

### Highlights

- **Diff command**: New `datu diff` compares two files with `--max-diffs` early exit.
- **Head/tail/sample output**: `head`, `tail`, and `sample` can write results to an output file.
- **REPL aggregates**: Added `count` and `count_distinct`; SQL `filter()` with `WHERE`/`HAVING`, `FilterSpec`, and dual straddling filters.
- **Docs**: README and REPL documentation expanded for new commands and filtering.

### Improvements

- **CLI**
  - Diff command with Cucumber coverage and Avro fixtures.
  - Head, tail, and sample commands accept an output path.

- **REPL**
  - Filter planning and stage execution for SQL-style predicates.
  - Aggregate test coverage extended.

- **Tooling**
  - CI workflow permissions tightened.
  - Dependency updates (`rand` 0.9).

### Changelog Stats

- 7 commits
- 31 files changed
- 1555 insertions
- 98 deletions

## v0.3.4

### Highlights

- **REPL and pipeline**: Aggregate functions (`avg`, `min`, `max`) with validation and clearer selection and error handling.
- **XLSX**: Refactored writing to use newer Arrow array APIs.
- **Quality**: Parquet validation helper; REPL and conversion tests refactored for clarity.
- **Docs**: Pipeline diagram and documentation layout updates.

### Improvements

- **Pipeline**
  - Unified dispatch for construction; continued modularization after the v0.3.3 pipeline work.

- **REPL**
  - Aggregate support and incremental test cleanup.

- **Tooling**
  - Release workflow docs updated so `make-release` can run on `release/*` branches.

### Changelog Stats

- 18 commits
- 53 files changed
- 5528 insertions
- 5252 deletions

## v0.3.3

### Highlights

- **Pipeline**: Large refactor toward a unified CLI and REPL pipeline—shared `ReadArgs`, consolidated readers, and `heads_or_tails` handling.
- **Writes**: Replaced per-format write markers with a single `WriteResult` type for clearer sink outcomes.
- **Planning errors**: Added `PipelinePlanningError::ConflictingOptions` when pipeline options are mutually exclusive.

### Improvements

- **CLI and REPL**
  - Shared read path and arguments between interactive and command-line use.

- **Pipeline internals**
  - Unified write completion signaling via `WriteResult`.
  - Stricter validation for conflicting pipeline options.

### Changelog Stats

- 4 commits
- 46 files changed
- 4714 insertions
- 2643 deletions

## v0.3.2

### Highlights

- **Convert command** now uses the DataFrame API for streamlined file processing; internal `resolve_input_file_type` renamed to `resolve_file_type`.
- **Avro**: Added compatibility for Int16 fields in record batches.
- **Error handling**: Replaced `anyhow` with `eyre`.
- **REPL**: Refactored evaluation to use `exec_*` naming and improved test structure; feature files updated with REPL equivalents.
- **Docs**: README updates for JSON support and REPL usage.
- **CI**: Switched to `actions-rust-lang/setup-rust-toolchain@v1`, Rust 1.94.0, no nightly.

### Improvements

- **Convert**
  - Implemented DataFrame API support for file processing in the convert command.

- **Avro pipeline**
  - Int16 fields in record batches are now handled correctly when writing Avro.

- **REPL**
  - Evaluation methods refactored to `exec_*` naming convention.
  - Test structure and REPL feature scenarios updated.

- **Project**
  - Added `.clocignore`.
  - Dependency and version updates in Cargo files.
  - CI workflow and toolchain adjustments.

### Changelog Stats

- 16 commits
- 28 files changed
- 754 insertions
- 610 deletions

## v0.3.1

### Highlights

- Added a `sample` CLI command and REPL function for randomly sampling rows from data files.
- Replaced the `spinoff` spinner with an `indicatif` progress bar in the `convert` command, showing row-level progress for Parquet and ORC inputs.
- Improved REPL with incremental execution and persistent history across sessions.
- Internal refactoring of record-batch writing and tail slicing into shared pipeline helpers.

### New Features

- **`sample` command (CLI and REPL)**
  - `datu sample <FILE> [-n N]` — print N random rows from a Parquet, Avro, CSV, or ORC file (default: 10).
  - Uses index-based sampling for Parquet and ORC (metadata-aware); reservoir sampling for Avro and CSV.
  - Supports `--select`, `--output`, `--sparse`, and `--has-headers` options (same as `head`/`tail`).
  - REPL: `read("file") |> sample(5)` — samples 5 random rows from the pipeline.

- **Progress bar for `convert`**
  - Parquet and ORC inputs show a row-level progress bar (using file metadata for total row count).
  - Avro and CSV inputs show an animated spinner (total row count not available upfront).

### Improvements

- **REPL enhancements**
  - Incremental pipeline execution: stages are evaluated as they are parsed.
  - Command history is now persisted across sessions.

- **Internal refactoring**
  - Extracted record-batch writing into a shared sink harness (`batch_write` module).
  - Extracted tail batch slicing into a shared pipeline helper.

### Changelog Stats

- 7 commits
- 20 files changed
- 1317 insertions
- 157 deletions

## v0.3.0

### Highlights

- Added an interactive REPL mode: running `datu` without a subcommand now starts an interactive pipeline shell.
- Added CSV input support across key commands: `convert`, `count`, `schema`, `head`, and `tail`.
- Refactored the pipeline engine toward an async/DataFusion DataFrame-based architecture for cleaner composition and execution.
- Expanded test coverage with new REPL feature tests and reorganized CLI feature tests.

### New Features

- **Interactive REPL**
  - New REPL entrypoint and parser/evaluator flow.
  - Supports pipeline-style expressions (for example: `read("input.parquet") |> select(:id, :email) |> write("output.csv")`).
  - Added REPL integration tests and feature scenarios.

- **CSV as a first-class input format**
  - CSV can now be read by:
    - `datu convert`
    - `datu count`
    - `datu schema`
    - `datu head`
    - `datu tail`
  - Added `--has-headers[=bool]` to control CSV header handling.

### Improvements

- **Pipeline refactor**
  - Introduced and reworked modules for datasource and I/O concerns (`dataframe`, `datasource`, `read`, `write`, `select`).
  - Async pipeline execution improvements and clearer separation of responsibilities.

- **Documentation**
  - README expanded with command usage updates, CSV examples/options, and REPL usage examples.

- **Project metadata**
  - Added MIT `LICENSE`.
  - Updated CI/config and dependencies for new runtime/testing capabilities.

### Breaking / Behavioral Changes

- Running `datu` with no subcommand now launches the REPL.
- Commands that now accept CSV input may behave differently based on `--has-headers` (defaults to `true` when omitted).

### Testing

- CLI feature scenarios reorganized under `features/cli/*`.
- New REPL feature files and integration tests (`tests/repl.rs`).

### Changelog Stats

- 10 commits
- 46 files changed
- 5374 insertions
- 698 deletions
