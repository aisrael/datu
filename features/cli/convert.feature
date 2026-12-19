Feature: Convert
  Convert between Parquet, Avro, ORC, CSV, JSON, YAML, and XLSX file formats.

  Scenario: Parquet to Avro
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.avro`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.avro"
    And the file "$TEMPDIR/table.avro" should exist

  Scenario: Avro to Parquet
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.parquet`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.parquet"
    And the file "$TEMPDIR/userdata5.parquet" should exist

  Scenario: Avro to ORC
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.orc"
    And the file "$TEMPDIR/userdata5.orc" should exist

  Scenario: ORC to Parquet
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5.parquet`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5.parquet"
    And the file "$TEMPDIR/userdata5.parquet" should exist

  Scenario: Parquet to ORC
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/table.orc --select id,first_name --limit 10`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/table.orc"
    And the file "$TEMPDIR/table.orc" should exist

  Scenario: Parquet to CSV
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.csv`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.csv"
    And the file "$TEMPDIR/table.csv" should exist
    And the first line of that file should contain "one,two"
    And that file should have 4 lines

  Scenario: CSV to Parquet
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/table_from_csv.parquet`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.csv to $TEMPDIR/table_from_csv.parquet"
    And the file "$TEMPDIR/table_from_csv.parquet" should exist

  Scenario: CSV to JSON
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/table_from_csv.json`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.csv to $TEMPDIR/table_from_csv.json"
    And the file "$TEMPDIR/table_from_csv.json" should exist
    And the file "$TEMPDIR/table_from_csv.json" should be valid JSON
    And the file "$TEMPDIR/table_from_csv.json" should contain "one"
    And the file "$TEMPDIR/table_from_csv.json" should contain "two"

  Scenario: CSV to Parquet with --input-headers=false
    Given a file "fixtures/no_header.csv"
    When I run `datu convert fixtures/no_header.csv $TEMPDIR/no_header.parquet --input-headers=false`
    Then the command should succeed
    And the output should contain "Converted fixtures/no_header.csv to $TEMPDIR/no_header.parquet"
    And the file "$TEMPDIR/no_header.parquet" should exist
    And that file should be a valid Parquet file
    And that file should have 3 records

  Scenario: Avro to CSV
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.csv`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.csv"
    And the file "$TEMPDIR/userdata5.csv" should exist
    And the first line of that file should contain "id,first_name"
    And that file should have 1001 lines

  Scenario: ORC to CSV
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5.csv`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5.csv"
    And the file "$TEMPDIR/userdata5.csv" should exist
    And the first line of that file should contain "id,first_name"

  Scenario: Parquet to CSV with --select
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_select.csv --select two,four`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_select.csv"
    And the file "$TEMPDIR/table_select.csv" should exist
    And the first line of that file should contain "two,four"
    And that file should have 4 lines

  Scenario: Avro to CSV with --select
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5_select.csv --select id,first_name,email`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5_select.csv"
    And the file "$TEMPDIR/userdata5_select.csv" should exist
    And the first line of that file should contain "id,first_name,email"
    And that file should have 1001 lines

  Scenario: Parquet to Avro with --output-avro-compression deflate
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_deflate.avro --output-avro-compression deflate`
    Then the command should succeed
    And the file "$TEMPDIR/table_deflate.avro" should exist
    And the file "$TEMPDIR/table_deflate.avro" should be a valid Avro file with codec "deflate"

  Scenario: Parquet to Avro with --output-avro-compression snappy
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_snappy.avro --output-avro-compression snappy`
    Then the command should succeed
    And the file "$TEMPDIR/table_snappy.avro" should exist
    And the file "$TEMPDIR/table_snappy.avro" should be a valid Avro file with codec "snappy"

  Scenario: Parquet to Avro with --output-avro-compression NULL (case-insensitive alias for none)
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_null.avro --output-avro-compression NULL`
    Then the command should succeed
    And the file "$TEMPDIR/table_null.avro" should exist
    And the file "$TEMPDIR/table_null.avro" should be a valid Avro file with codec "none"

  Scenario: Parquet to Avro with an unknown --output-avro-compression value fails
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_bogus.avro --output-avro-compression bogus`
    Then the command should fail

  Scenario: Parquet to Parquet with --output-parquet-compression snappy
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_snappy.parquet --output-parquet-compression snappy`
    Then the command should succeed
    And the file "$TEMPDIR/table_snappy.parquet" should exist
    And the file "$TEMPDIR/table_snappy.parquet" should be a valid Parquet file with codec "snappy"

  Scenario: Parquet to Parquet with --output-parquet-compression gzip
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_gzip.parquet --output-parquet-compression gzip`
    Then the command should succeed
    And the file "$TEMPDIR/table_gzip.parquet" should exist
    And the file "$TEMPDIR/table_gzip.parquet" should be a valid Parquet file with codec "gzip"

  Scenario: Parquet to Parquet with --output-parquet-compression ZSTD (case-insensitive)
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_zstd.parquet --output-parquet-compression ZSTD`
    Then the command should succeed
    And the file "$TEMPDIR/table_zstd.parquet" should exist
    And the file "$TEMPDIR/table_zstd.parquet" should be a valid Parquet file with codec "zstd"

  Scenario: Avro to Parquet with --output-parquet-compression brotli (record-batch write path)
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5_brotli.parquet --output-parquet-compression brotli`
    Then the command should succeed
    And the file "$TEMPDIR/userdata5_brotli.parquet" should exist
    And the file "$TEMPDIR/userdata5_brotli.parquet" should be a valid Parquet file with codec "brotli"

  Scenario: Parquet to Parquet with --output-parquet-compression NULL (case-insensitive alias for none)
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_null.parquet --output-parquet-compression NULL`
    Then the command should succeed
    And the file "$TEMPDIR/table_null.parquet" should exist
    And the file "$TEMPDIR/table_null.parquet" should be a valid Parquet file with codec "none"

  Scenario: Parquet to Parquet with an unknown --output-parquet-compression value fails
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_bogus.parquet --output-parquet-compression bogus`
    Then the command should fail

  Scenario: Parquet to Avro with --limit
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_limit.avro --limit 2`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_limit.avro"
    And the file "$TEMPDIR/table_limit.avro" should exist

  Scenario: Avro to CSV with --limit and --select
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5_limit_select.csv --limit 3 --select id,email`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5_limit_select.csv"
    And the file "$TEMPDIR/userdata5_limit_select.csv" should exist
    And the first line of that file should contain "id,email"
    And that file should have 4 lines

  Scenario: Parquet to JSON
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.json`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.json"
    And the file "$TEMPDIR/table.json" should exist
    And the file "$TEMPDIR/table.json" should be valid JSON
    And the file "$TEMPDIR/table.json" should contain:
      ```
      [{"one":-1.0,"two":"foo","three":true,"four":"2022-12-23T00:00:00Z","five":"2022-12-23T11:43:49","__index_level_0__":"a"},{"two":"bar","three":false,"four":"2021-12-23T00:00:00Z","five":"2021-12-23T12:44:50","__index_level_0__":"b"},{"one":2.5,"two":"baz","four":"2020-12-23T00:00:00Z","five":"2020-12-23T13:45:51","__index_level_0__":"c"}]
      ```

  Scenario: Parquet to JSON Lines
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.jsonl`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.jsonl"
    And the file "$TEMPDIR/table.jsonl" should exist
    And the file "$TEMPDIR/table.jsonl" should contain:
      ```
      {"one":-1.0,"two":"foo","three":true,"four":"2022-12-23T00:00:00Z","five":"2022-12-23T11:43:49","__index_level_0__":"a"}
      {"two":"bar","three":false,"four":"2021-12-23T00:00:00Z","five":"2021-12-23T12:44:50","__index_level_0__":"b"}
      {"one":2.5,"two":"baz","four":"2020-12-23T00:00:00Z","five":"2020-12-23T13:45:51","__index_level_0__":"c"}
      ```

  Scenario: JSON Lines to Parquet
    When I run `datu convert fixtures/table.jsonl $TEMPDIR/table_from_jsonl.parquet`
    Then the command should succeed
    And the file "$TEMPDIR/table_from_jsonl.parquet" should exist

  Scenario: Newline-delimited file named .json to Parquet
    When I run `datu convert fixtures/table_lines.json $TEMPDIR/table_from_lines.parquet`
    Then the command should succeed
    And the file "$TEMPDIR/table_from_lines.parquet" should exist

  Scenario: Parquet to JSON (with `--json-pretty`)
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_sparse.json --json-pretty`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_sparse.json"
    And the file "$TEMPDIR/table_sparse.json" should exist
    And the file "$TEMPDIR/table_sparse.json" should be valid JSON
    And the file "$TEMPDIR/table_sparse.json" should contain:
      ```
      [
        {
          "one": -1.0,
          "two": "foo",
          "three": true,
          "four": "2022-12-23T00:00:00Z",
          "five": "2022-12-23T11:43:49",
          "__index_level_0__": "a"
        },
        {
          "two": "bar",
          "three": false,
          "four": "2021-12-23T00:00:00Z",
          "five": "2021-12-23T12:44:50",
          "__index_level_0__": "b"
        },
        {
          "one": 2.5,
          "two": "baz",
          "four": "2020-12-23T00:00:00Z",
          "five": "2020-12-23T13:45:51",
          "__index_level_0__": "c"
        }
      ]
      ```

  Scenario: Avro to JSON
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.json --json-pretty`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.json"
    And the file "$TEMPDIR/userdata5.json" should exist
    And the file "$TEMPDIR/userdata5.json" should be valid JSON

  Scenario: Parquet to YAML (default sparse)
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.yaml`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.yaml"
    And the file "$TEMPDIR/table.yaml" should exist
    And the file "$TEMPDIR/table.yaml" should be valid YAML
    And the file "$TEMPDIR/table.yaml" should contain:
      ```
      - one: -1.0
        two: foo
        three: true
        four: "2022-12-23T00:00:00Z"
        five: "2022-12-23T11:43:49"
        __index_level_0__: a
      - two: bar
        three: false
        four: "2021-12-23T00:00:00Z"
        five: "2021-12-23T12:44:50"
        __index_level_0__: b
      - one: 2.5
        two: baz
        four: "2020-12-23T00:00:00Z"
        five: "2020-12-23T13:45:51"
        __index_level_0__: c
      ```

  Scenario: Parquet to JSON with sparse=false
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_no_sparse.json --sparse=false`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_no_sparse.json"
    And the file "$TEMPDIR/table_no_sparse.json" should exist
    And that file should be valid JSON
    And that file should contain "one"
    And that file should contain "null"

  Scenario: Parquet to YAML with sparse=false
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_no_sparse.yaml --sparse=false`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_no_sparse.yaml"
    And the file "$TEMPDIR/table_no_sparse.yaml" should exist
    And that file should be valid YAML
    And that file should contain "one:"

  Scenario: Avro to YAML
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.yaml`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.yaml"
    And the file "$TEMPDIR/userdata5.yaml" should exist
    And that file should be valid YAML
    And that file should contain "id:"
    And that file should contain "first_name:"

  Scenario: ORC to JSON
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5.json --json-pretty`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5.json"
    And the file "$TEMPDIR/userdata5.json" should exist
    And the file "$TEMPDIR/userdata5.json" should be valid JSON

  Scenario: ORC to YAML
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5.yaml`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5.yaml"
    And the file "$TEMPDIR/userdata5.yaml" should exist
    And that file should be valid YAML
    And that file should contain "id:"
    And that file should contain "first_name:"

  Scenario: Parquet to YAML with --select
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_select.yaml --select two,four`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_select.yaml"
    And the file "$TEMPDIR/table_select.yaml" should exist
    And that file should be valid YAML
    And that file should contain "two:"
    And that file should contain "four:"

  Scenario: Parquet to YAML with --limit
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_limit.yaml --limit 2`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_limit.yaml"
    And the file "$TEMPDIR/table_limit.yaml" should exist
    And that file should be valid YAML

  Scenario: Avro to YAML with .yml extension
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.yml`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.yml"
    And the file "$TEMPDIR/userdata5.yml" should exist
    And that file should be valid YAML
    And that file should contain "email:"

  Scenario: Parquet to XLSX
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table.xlsx`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table.xlsx"
    And the file "$TEMPDIR/table.xlsx" should exist

  Scenario: Avro to XLSX
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.xlsx`
    Then the command should succeed
    And the output should contain "Converted fixtures/userdata5.avro to $TEMPDIR/userdata5.xlsx"
    And the file "$TEMPDIR/userdata5.xlsx" should exist

  Scenario: ORC to CSV with --select
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name,email --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5_select.csv --select id,first_name,email`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5_select.csv"
    And the file "$TEMPDIR/userdata5_select.csv" should exist
    And the first line of that file should contain "id,first_name,email"

  Scenario: ORC to XLSX
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5.xlsx`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5.xlsx"
    And the file "$TEMPDIR/userdata5.xlsx" should exist

  Scenario: ORC to Parquet with --limit
    Given a file "fixtures/userdata5.avro"
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu convert $TEMPDIR/userdata5.orc $TEMPDIR/userdata5_limit.parquet --limit 5`
    Then the command should succeed
    And the output should contain "Converted $TEMPDIR/userdata5.orc to $TEMPDIR/userdata5_limit.parquet"
    And the file "$TEMPDIR/userdata5_limit.parquet" should exist

  Scenario: Parquet to XLSX with --select
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_select.xlsx --select two,four`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_select.xlsx"
    And the file "$TEMPDIR/table_select.xlsx" should exist

  Scenario: Parquet to XLSX with --limit
    Given a file "fixtures/table.parquet"
    When I run `datu convert fixtures/table.parquet $TEMPDIR/table_limit.xlsx --limit 2`
    Then the command should succeed
    And the output should contain "Converted fixtures/table.parquet to $TEMPDIR/table_limit.xlsx"
    And the file "$TEMPDIR/table_limit.xlsx" should exist

  Scenario: CSV to Parquet with --metadata using a colon
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_colon.parquet --metadata source:unit-test`
    Then the command should succeed
    And the file "$TEMPDIR/meta_colon.parquet" should have Parquet metadata "source" = "unit-test"

  Scenario: CSV to Parquet with --metadata using an equals sign and repeated options
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_equals.parquet --metadata source=unit-test --metadata url=http://example.com:8080/a=b`
    Then the command should succeed
    And the file "$TEMPDIR/meta_equals.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_equals.parquet" should have Parquet metadata "url" = "http://example.com:8080/a=b"

  Scenario: --metadata without a separator fails
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_bad.parquet --metadata novalue`
    Then the command should fail

  Scenario: CSV to Parquet with --metadata-file in JSON
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_json.parquet --metadata-file fixtures/metadata/flat.json`
    Then the command should succeed
    And the file "$TEMPDIR/meta_json.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_json.parquet" should have Parquet metadata "version" = "2"
    And the file "$TEMPDIR/meta_json.parquet" should have Parquet metadata "released" = "true"

  Scenario: CSV to Parquet with --metadata-file in YAML
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_yaml.parquet --metadata-file fixtures/metadata/flat.yaml`
    Then the command should succeed
    And the file "$TEMPDIR/meta_yaml.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_yaml.parquet" should have Parquet metadata "version" = "2"

  Scenario: CSV to Parquet with --metadata-file in .properties format
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_props.parquet --metadata-file fixtures/metadata/flat.properties`
    Then the command should succeed
    And the file "$TEMPDIR/meta_props.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_props.parquet" should have Parquet metadata "version" = "2"
    And the file "$TEMPDIR/meta_props.parquet" should have Parquet metadata "released" = "true"

  Scenario: --metadata overrides a key from --metadata-file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_override.parquet --metadata-file fixtures/metadata/flat.json --metadata source:cli`
    Then the command should succeed
    And the file "$TEMPDIR/meta_override.parquet" should have Parquet metadata "source" = "cli"
    And the file "$TEMPDIR/meta_override.parquet" should have Parquet metadata "version" = "2"

  Scenario: --metadata-file rejects nested JSON
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_nested_json.parquet --metadata-file fixtures/metadata/nested.json`
    Then the command should fail

  Scenario: --metadata-file rejects nested YAML
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_nested_yaml.parquet --metadata-file fixtures/metadata/nested.yaml`
    Then the command should fail

  Scenario: --metadata-file with an unknown extension fails
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_txt.parquet --metadata-file fixtures/metadata/flat.txt`
    Then the command should fail

  Scenario: --metadata is rejected for output formats without metadata support
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_unsupported.json --metadata source:unit-test`
    Then the command should fail

  Scenario: Parquet to Parquet keeps the metadata of the input file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_first.parquet --metadata source:unit-test --metadata version:1`
    And I run `datu convert $TEMPDIR/meta_first.parquet $TEMPDIR/meta_second.parquet`
    Then the command should succeed
    And the file "$TEMPDIR/meta_second.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_second.parquet" should have Parquet metadata "version" = "1"

  Scenario: --metadata overrides one key and keeps the rest of the input metadata
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_a.parquet --metadata source:unit-test --metadata version:1`
    And I run `datu convert $TEMPDIR/meta_a.parquet $TEMPDIR/meta_b.parquet --metadata version:2`
    Then the command should succeed
    And the file "$TEMPDIR/meta_b.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_b.parquet" should have Parquet metadata "version" = "2"

  Scenario: --metadata-file replaces all metadata of the input file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_c.parquet --metadata old:1 --metadata source:old`
    And I run `datu convert $TEMPDIR/meta_c.parquet $TEMPDIR/meta_d.parquet --metadata-file fixtures/metadata/flat.json`
    Then the command should succeed
    And the file "$TEMPDIR/meta_d.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_d.parquet" should not have Parquet metadata "old"

  Scenario: CSV to Avro with --metadata
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta.avro --metadata source:unit-test --metadata url=http://example.com:8080/a=b`
    Then the command should succeed
    And the file "$TEMPDIR/meta.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta.avro" should have Avro metadata "url" = "http://example.com:8080/a=b"
    And the file "$TEMPDIR/meta.avro" should be a valid Avro file with codec "none"

  Scenario: CSV to Avro with --metadata and a compression codec
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_snappy.avro --metadata source:unit-test --output-avro-compression snappy`
    Then the command should succeed
    And the file "$TEMPDIR/meta_snappy.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_snappy.avro" should be a valid Avro file with codec "snappy"

  Scenario: CSV to Avro with --metadata-file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_file.avro --metadata-file fixtures/metadata/flat.yaml`
    Then the command should succeed
    And the file "$TEMPDIR/meta_file.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_file.avro" should have Avro metadata "version" = "2"

  Scenario: --metadata keys that start with avro. are rejected for Avro output
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_reserved.avro --metadata avro.schema:x`
    Then the command should fail

  Scenario: Parquet to Avro keeps the metadata of the Parquet file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_p.parquet --metadata source:unit-test`
    And I run `datu convert $TEMPDIR/meta_p.parquet $TEMPDIR/meta_p.avro --metadata version:3`
    Then the command should succeed
    And the file "$TEMPDIR/meta_p.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_p.avro" should have Avro metadata "version" = "3"

  Scenario: Avro to Parquet keeps the metadata of the Avro file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_a.avro --metadata source:unit-test`
    And I run `datu convert $TEMPDIR/meta_a.avro $TEMPDIR/meta_a.parquet`
    Then the command should succeed
    And the file "$TEMPDIR/meta_a.parquet" should have Parquet metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_a.parquet" should not have Parquet metadata "avro.schema"

  Scenario: Avro to Avro keeps the metadata, and --metadata overrides one key
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_b.avro --metadata source:unit-test --metadata version:1`
    And I run `datu convert $TEMPDIR/meta_b.avro $TEMPDIR/meta_c.avro --metadata version:2`
    Then the command should succeed
    And the file "$TEMPDIR/meta_c.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_c.avro" should have Avro metadata "version" = "2"

  Scenario: --metadata-file replaces all metadata of an Avro input file
    Given a file "fixtures/table.csv"
    When I run `datu convert fixtures/table.csv $TEMPDIR/meta_d.avro --metadata old:1 --metadata source:old`
    And I run `datu convert $TEMPDIR/meta_d.avro $TEMPDIR/meta_e.avro --metadata-file fixtures/metadata/flat.json`
    Then the command should succeed
    And the file "$TEMPDIR/meta_e.avro" should have Avro metadata "source" = "unit-test"
    And the file "$TEMPDIR/meta_e.avro" should not have Avro metadata "old"
