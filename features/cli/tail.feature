Feature: Tail
  Print the last N rows of a Parquet, Avro, CSV, JSON, or ORC file as CSV.

  Scenario: Tail Parquet default (10 lines)
    When I run `datu tail fixtures/table.parquet`
    Then the command should succeed
    And the first line of the output should contain "one"

  Scenario: Tail Parquet with -n 2
    When I run `datu tail fixtures/table.parquet -n 2`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the first line of the output should contain "two"

  Scenario: Tail CSV default
    When I run `datu tail fixtures/table.csv`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the first line of the output should contain "two"

  Scenario: Tail CSV with -n 2
    When I run `datu tail fixtures/table.csv -n 2`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the output should contain "baz"

  Scenario: Tail JSON default
    When I run `datu tail fixtures/table.json`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the first line of the output should contain "two"

  Scenario: Tail JSON Lines default
    When I run `datu tail fixtures/table.jsonl`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the output should contain "baz"

  Scenario: Tail newline-delimited file named .json
    When I run `datu tail fixtures/table_lines.json`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the output should contain "baz"

  Scenario: Tail JSON with -n 2
    When I run `datu tail fixtures/table.json -n 2`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the output should contain "baz"

  Scenario: Tail Avro default (10 lines)
    When I run `datu tail fixtures/userdata5.avro`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "first_name"

  Scenario: Tail Avro with -n 3
    When I run `datu tail fixtures/userdata5.avro -n 3`
    Then the command should succeed
    And the first line of the output should contain "email"

  Scenario: Tail Parquet with --select
    When I run `datu tail fixtures/table.parquet -n 2 --select two,four`
    Then the command should succeed
    And the first line of the output should contain "two"
    And the first line of the output should contain "four"

  Scenario: Tail Avro with --select
    When I run `datu tail fixtures/userdata5.avro -n 2 --select id,email`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "email"

  Scenario: Tail ORC default (10 lines)
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "first_name"

  Scenario: Tail ORC with -n 3
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc -n 3`
    Then the command should succeed
    And the first line of the output should contain "id"

  Scenario: Tail ORC with --select
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc -n 2 --select id,first_name`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "first_name"

  Scenario: Tail ORC with --output csv
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc -n 2 --output csv`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "first_name"

  Scenario: Tail ORC with --output json
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc -n 2 --output json`
    Then the command should succeed
    And the output should be valid JSON
    And the output should contain "["
    And the output should contain "id"

  Scenario: Tail ORC with --output yaml
    When I run `datu convert fixtures/userdata5.avro $TEMPDIR/userdata5.orc --select id,first_name --limit 10`
    Then the command should succeed
    When I run `datu tail $TEMPDIR/userdata5.orc -n 2 --output yaml`
    Then the command should succeed
    And the output should be valid YAML
    And the output should contain "id"
    And the output should contain "first_name"

  Scenario: Tail Parquet with --output csv
    When I run `datu tail fixtures/table.parquet -n 2 --output csv`
    Then the command should succeed
    And the first line of the output should contain "one"
    And the first line of the output should contain "two"

  Scenario: Tail Parquet with --output json
    When I run `datu tail fixtures/table.parquet -n 2 --output json`
    Then the command should succeed
    And the output should be valid JSON
    And the output should contain "["
    And the output should contain "one"

  Scenario: Tail Avro with --output csv
    When I run `datu tail fixtures/userdata5.avro -n 2 --output csv`
    Then the command should succeed
    And the first line of the output should contain "id"
    And the first line of the output should contain "first_name"

  Scenario: Tail Avro with --output json
    When I run `datu tail fixtures/userdata5.avro -n 2 --output json`
    Then the command should succeed
    And the output should be valid JSON
    And the output should contain "["
    And the output should contain "email"

  Scenario: Tail Parquet with --output yaml
    When I run `datu tail fixtures/table.parquet -n 2 --output yaml`
    Then the command should succeed
    And the output should be valid YAML
    And the output should contain "one"
    And the output should contain "two"

  Scenario: Tail Avro with --output yaml
    When I run `datu tail fixtures/userdata5.avro -n 2 --output yaml`
    Then the command should succeed
    And the output should be valid YAML
    And the output should contain "id"
    And the output should contain "email"

  Scenario: Tail Parquet to CSV file
    Given a file "fixtures/table.parquet"
    When I run `datu tail fixtures/table.parquet $TEMPDIR/tail.csv -n 2`
    Then the command should succeed
    And the output should contain "Wrote tail of fixtures/table.parquet to $TEMPDIR/tail.csv"
    And the file "$TEMPDIR/tail.csv" should exist
    And the first line of that file should contain "one,two"
    And that file should have 3 lines

  Scenario: Tail Avro to Parquet file
    Given a file "fixtures/userdata5.avro"
    When I run `datu tail fixtures/userdata5.avro $TEMPDIR/tail.parquet -n 5`
    Then the command should succeed
    And the output should contain "Wrote tail of fixtures/userdata5.avro to $TEMPDIR/tail.parquet"
    And the file "$TEMPDIR/tail.parquet" should exist
    And that file should be a valid Parquet file
    And that file should have 5 records
