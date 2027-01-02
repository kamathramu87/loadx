# Common problems

Search this page for the text of your error. Column names and dates in the messages will
differ. None of these errors changes rows in the table, so you can fix the
cause and run the load again.

<div class="problems" markdown>

## Snapshots and dates

| Error or symptom | Cause | Fix |
|---|---|---|
| `Source data (...) is older than target data (...)` | The table was already loaded with a later snapshot. | Load snapshots in date order. To add older history, [rebuild the table](../guides/history-load.md#rebuild-a-table). |
| `full_history replaces the whole table, but the source starts at ...` | The source lacks the table's first snapshots, for example because a daily job ran with `full_history=True`. | Pass every snapshot, or remove `full_history` to add new ones. |
| `Missing required columns: ['snapshot_date']` | The source has no column with the default date name, or a business key is misspelled. | Pass your column's name as `date_column`. If the data has no date, add one: `df.withColumn("snapshot_date", f.current_date())`, with `f` from `import pyspark.sql.functions as f`. |
| `contains a value that cannot be parsed as a timestamp` | The date is a string in a format such as `31/01/2024`. | Parse it first: `f.to_date("snapshot_date", "dd/MM/yyyy")`. |
| `was already loaded with different rows` | That date already started new versions, and the rows sent now differ from the table. | Send the correction with a later snapshot date. |
| A corrected row does not appear, and there is no error | Rows dated before the latest `valid_from` in the table are ignored. | Send the correction with a later snapshot date, or [rebuild the table](../guides/history-load.md#rebuild-a-table). |
| `more than max_delete_fraction=... allows` | Too many keys are missing from the snapshot. | Check that the extract is complete. If the deletions are real, load once with a higher limit. |
| `has other values than when the source was validated` | The snapshot dates of the source changed while it was loaded, for example because they are made from the current time. | Write the source to a table first, or use fixed dates. |
| `has a time of day, but validity_type is 'date'` | Two snapshots on one day would get the same `valid_from`. | Pass whole dates: `df.withColumn("snapshot_date", f.to_date("snapshot_date"))`, or use timestamps. |
| `has fractions of a second, but validity_end 'inclusive'` | Versions end one second before the next, so they need whole seconds. | Truncate: `f.date_trunc("second", "snapshot_date")`. |

## Keys and duplicates

| Error or symptom | Cause | Fix |
|---|---|---|
| Every row is there twice | `AppendLoader` ran twice for the same data. | Remove the extra rows, and use a [strategy that can be repeated](../load/append.md). |
| `have conflicting rows with different values` | One key has several different rows for the same snapshot date. | Keep one row per key and date, or add the column that tells the rows apart to `business_keys`. |
| `Source has different rows for the same business key` | `SCD1Loader` found several different rows for one key. | Pass only the latest row for each key. |
| `have a null value in business keys or date_column` | A key or date is empty. | Fix or filter out those rows. |
| `Different changes have the same business key and sequence` | `CDCLoader` cannot tell which of two changes came last. | Add a column to `sequence_columns` that orders them, such as a log position. |
| `Changes differ from the stored ...` with the same sequence or time | A change arrived in a later batch than another one with the same sequence. | Load all changes that share a sequence value in one batch. |
| `Target has more than one active record for business key(s)` | The table was changed outside loadx, two loads ran at once, or the key was changed. | Close the extra versions, use the original `business_keys`, and run one load at a time per table. |

## Columns and options

| Error or symptom | Cause | Fix |
|---|---|---|
| `Target DataFrame is missing columns: [...]` | The source has a new column. | Pass `add_new_columns=True` to `load()` to [add it to the table](../guides/new-columns.md), or list it in `non_copy_fields` to leave it out. After adding it, keys with a value in the new column get a new version. |
| `Target DataFrame is missing columns: ['latest_record_flag']` | `enable_latest_record_flag` was switched on after the first load. | Leave it off, or rebuild the table with it on. |
| `Merge source is missing target columns: [...]` | The table has a column that the source no longer has. | Add it back to the source, for example as nulls: `df.withColumn("city", f.lit(None).cast("string"))`. Keys that had a value get a new version. |
| `delete_flag` is reported missing | `source_type` differs from earlier loads. | Use the same `source_type` for every load of a table. |
| `Source columns use names reserved for ...` | A source column is called, for example, `valid_from`. | Rename it, or rename the output column with `scd_columns`. |
| `Unknown scd_columns keys: [...]` | A key in the `scd_columns` dict is misspelled. | Use one of the valid keys listed in the message. |
| `Source has values that do not fit the table` | A value would lose information in the table's type, such as 10.7 or `'007'` in an integer column. | Fix the value, or change the column's type in the table. |
| `Source column types do not match the table` | The types cannot be converted, or a struct has other fields. | Convert the column to the table's type. Generated SQL needs structs with the same field order too. |
| `Map columns cannot be compared for changes: [...]` | Spark cannot compare maps or remove duplicate rows that contain them. | Convert the column, for example with `f.to_json("tags")`, or for SCD2 list it in `non_copy_fields` to leave it out. |
| `Target has rows with active_flag = true whose valid_until differs from open_end_date` | `open_end_date` or the Spark session time zone differs from earlier loads. | Use the values the table was written with. |
| `Versions in the target do not end the way validity_end ... says` | Earlier loads used the other `validity_end`. | Use the same value for every load. |
| `has a time of day, but the target stores validity dates without one` | The table was created with `validity_type="date"` or has date columns. | Convert the source to a date and pass `validity_type="date"`. |
| `Target column valid_from is a ..., but validity_type is ...` | The table was created with the other `validity_type`. | Use the same value for every load, or rebuild the table. |
| `Unknown values in operation column` | The change feed uses codes loadx does not know. | Describe them with `CDCOperations`. |
| `Source and target columns differ` | `SCD1Loader`, `OverwriteLoader`, `AppendLoader` or `CDCLoader.load_scd1()` got different columns from the table's. | Make the column names match. The order does not matter. For new source columns, pass `add_new_columns=True`. |
| `Source has rows that do not match replace_where` | Some source rows are outside the slice being replaced. | Filter the source with the same condition. |

## Spark and tables

| Error or symptom | Cause | Fix |
|---|---|---|
| `'LoadSummary' object has no attribute 'show'`, or another DataFrame method | Since 0.5.0, loads return a [summary](../load/index.md#see-what-a-load-did) instead of a DataFrame. | Use `summary.table` where you used the result of `load()`. |
| `Failed to find the data source: delta` | The Spark session has no Delta support. | Run on Databricks, or [set up Delta](https://docs.delta.io/latest/quick-start.html) in your session. |
| `SCHEMA_NOT_FOUND` | loadx creates tables but not schemas. | Run `CREATE SCHEMA` first, or check the name. |
| `must be an unquoted table identifier` | The table name has backticks, an empty part or more than three parts. | Pass `catalog.schema.table` without backticks. |
| `Empty dataframe, exiting ... load` | The source has no rows. | Check the filter or path that produced it. To skip empty batches, catch `EmptyDataExceptionError`. |
| `TABLE_OR_VIEW_NOT_FOUND` when running `script.preview` | The preview reads the target table, which does not exist yet. | Run the first statement of the script to create it, or run the full load. |
| `AMBIGUOUS_ALIAS_IN_NESTED_CTE` from `run_sql_files()` | On Spark 3.5, a file has a `WITH` step with the same name as an earlier file or its view. | Rename the `WITH` step. |
| `loadx: ...` when running generated SQL | The script found invalid source or target data. | The text after `loadx:` names the problem. The causes are the same as above. |

</div>
