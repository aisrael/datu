# 1. Add the JSON Lines file type

## Status

Accepted

## Context

Datu had one JSON file type, `json`. In practice it was newline-delimited JSON (one object per line). The reader and the default writer used that layout. Only the pretty-print and non-sparse path wrote a JSON array. So the output of `.json` files was not consistent.

Many tools use the `.jsonl` or `.ndjson` extension for newline-delimited JSON. Users also expect `.json` to be a standard JSON document.

## Decision

- Add a new file type, `jsonl`. It uses the extensions `.jsonl` and `.ndjson`, and the type names `jsonl` and `ndjson`. It is always newline-delimited JSON.
- `.json` is a JSON array of objects.
- JSON input accepts both layouts. The reader looks at the first byte that is not white space. If it is `[`, the reader parses a JSON array. If not, it parses newline-delimited JSON. This keeps old newline-delimited `.json` files readable, and `--input json` still works for both.
- JSON output is always an array, for all options (`--sparse`, `--json-pretty`).
- JSONL output is always one object per line. `--json-pretty` does not apply to JSONL.

## Consequences

- Breaking change: `datu convert` to a `.json` file now writes an array. Before, it wrote one object per line. Users who need the old output must use `.jsonl`.
- The reader reads a small part of the file to choose the layout. The cost is small.
- The `table.json` test fixture becomes an array. The old content moves to `table.jsonl`.
