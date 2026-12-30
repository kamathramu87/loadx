# Input validation

loadx checks the input before it writes, so bad data cannot silently change your history. These
are the rules for SCD2 loads. To look up an error, see [common problems](common-problems.md).

## Rows

- Business keys and dates must not be null.
- Each key can have one row per snapshot date. Exact duplicates are collapsed. Rows with the
  same key and date but different values are rejected, because loadx cannot know which is right.
- The source must not be empty.

## Dates

`date_column` can be a Spark date, timestamp, timestamp without time zone, or string. All of
them become `TimestampType`, in the snapshot column and in the validity dates. Only
`validity_type="date"` stores the validity dates as `DateType`.

- **Dates** become midnight in the Spark session time zone (`spark.sql.session.timeZone`).
- **Strings** are parsed by Spark, for example `2024-01-01` or
  `2024-01-01T12:30:00.123456+05:30`. Without an offset, they use the session time zone. A
  string that cannot be parsed raises `DataValidationError`, with ANSI mode on or off.
- **Numbers**, such as epoch values, are rejected. Convert them first.

Two strings for the same moment count as the same snapshot. Microseconds are kept. A naive
`open_end_date` also uses the session time zone.

`validity_type="date"` needs dates without a time of day, and `validity_end="inclusive"` with
timestamps needs [whole seconds](../load/scd2.md#dates-timestamps-and-overlap).

## Columns

- Source columns must not use the names of [output columns](output-columns.md), such as
  `valid_from`, or names loadx uses internally, such as `deleted`. Rename them, list them in
  `non_copy_fields`, or rename the output columns with `scd_columns`.
- Output column names must be unique.
- Columns in `ignore_columns` and `non_copy_fields` must exist in the source.
- `date_column` cannot be a business key. `non_copy_fields` cannot hold either of them.

## Types

When a table exists, every loader converts the source to the types of its columns:

- Struct fields are matched by name, in any order. The names must be the same, but in an
  append or overwrite the source may lack some, which become null.
- A value must fit. 10.0 can go into an integer column, but 10.7, `'abc'` and `'007'` raise
  `DataValidationError`. So does a time of day in a date column.
- Decimal and float columns round fractions to their own precision, except in business keys.

If a value might not fit, this reads the source once more. [Generated SQL](../guides/generate-sql.md#limits)
cannot convert types and rejects them instead.

## Options

`source_type` must be `"full"`, `"incremental"` or a `SourceType` member. `validity_type` must be
`"timestamp"`, `"date"` or a `ValidityType` member, and `validity_end` must be `"exclusive"`,
`"inclusive"` or a `ValidityEnd` member.

If you call `transform()` with a target, it must follow the
[target contract](../guides/transform.md#target-contract).
