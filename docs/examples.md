# Databricks examples

The [`examples`](https://github.com/kamathramu87/loadx/tree/main/examples) folder has one Databricks
notebook per scenario. Each one works on its own: it installs loadx, makes a little data, loads it,
and stops with an error if the result is not as expected.

## Run them

1. In Databricks, open **Workspace** and choose **Create** > **Git folder**.
2. Paste `https://github.com/kamathramu87/loadx` and create the folder.
3. Open a notebook in `examples` and choose **Run all**. Serverless compute works.

To run them all and see which ones pass, open `run_all`.

The tables go to the schema `workspace.loadx_examples`, which is created if it is missing. To use
another one, type `catalog.schema` in the box at the top of the notebook.

!!! note "Table names start with `example_`"

    Each run first drops the tables that the same notebook made before. To clean up, drop the
    schema.

## Keep history

| Notebook | Scenario |
|---|---|
| `scd2/daily_snapshots` | A complete list arrives every day, with changed, missing and returning rows |
| `scd2/changed_rows_only` | The source holds only new and changed rows |
| `scd2/ignore_columns` | A column such as `updated_at` changes on every run |
| `scd2/composite_key` | The key has several columns |
| `scd2/incomplete_extract` | An extract broke off halfway |
| `scd2/latest_version` | Find the last known version of deleted rows too |
| `scd2/validity_dates` | Dates instead of timestamps, with or without overlap |
| `scd2/column_names` | Your own column names and end date |
| `scd2/past_snapshots` | Load all past snapshots at once (needs loadx 0.8.0) |
| `scd2/rebuild_history` | Add older snapshots to a table that exists (needs loadx 0.8.0) |
| `scd2/merge_yourself` | Get the changes and write the merge yourself |

## Latest values, overwrite and append

| Notebook | Scenario |
|---|---|
| `scd1/update_in_place` | Update changed rows and add new ones |
| `scd1/several_days_at_once` | The source has several days, and the newest row wins |
| `overwrite/whole_table` | Replace a small table |
| `overwrite/one_day` | Replace one day, safe to repeat |
| `append/events` | Add events, and what happens if a job runs twice |

## Change feeds

| Notebook | Scenario |
|---|---|
| `cdc/latest_values` | Apply inserts, updates and deletes |
| `cdc/full_history` | The same, with every version kept |
| `cdc/operation_codes` | The feed uses other codes, such as SQL Server's |
| `cdc/start_from_snapshot` | Start from a snapshot, continue with changes |
| `cdc/delta_change_data_feed` | Copy a Delta table from its change data feed |
| `cdc/delta_stream` | The same as a stream |

## Pipelines

| Notebook | Scenario |
|---|---|
| `pipelines/build_in_steps` | Build a table in SQL and PySpark steps |
| `pipelines/every_strategy` | `@loadx.table` with each strategy |
| `pipelines/sql_files` | Run a list of SQL files |
| `pipelines/generate_sql` | Write a load as SQL and run it |

## When the source changes or is wrong

| Notebook | Scenario |
|---|---|
| `problems/new_columns` | The source gets a new column |
| `problems/bad_data` | Late, duplicate, empty and invalid data |
