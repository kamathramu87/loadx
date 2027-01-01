<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/kamathramu87/loadx/main/docs/assets/logo/logo-dark.svg">
    <img src="https://raw.githubusercontent.com/kamathramu87/loadx/main/docs/assets/logo/logo-light.svg" alt="loadx" height="64">
  </picture>
</h1>

**Load dimension tables with PySpark.** Hand loadx a DataFrame and a key. It creates the
Delta table, works out what changed and merges it.

[Documentation](https://kamathramu87.github.io/loadx/) ·
[Quickstart](https://kamathramu87.github.io/loadx/quickstart/) ·
[Changelog](https://github.com/kamathramu87/loadx/blob/main/HISTORY.md)

## Install

```bash
pip install loadx
```

In a Databricks notebook, use `%pip install --no-deps loadx`, so that pip does not install
another Spark over the one Databricks provides.

You need Python 3.11 or later, and PySpark 3.5 (from 3.5.6) or 4. See
[installation](https://kamathramu87.github.io/loadx/installation/) for uv, Poetry and setting
up Delta outside Databricks.

## Use it

With a Delta-enabled Spark session named `spark`:

```python
from datetime import datetime

from loadx import SCD2Loader

columns = ["employee_id", "department", "snapshot_date"]
day1 = spark.createDataFrame([(1, "Engineering", datetime(2024, 1, 1))], columns)
day2 = spark.createDataFrame([(1, "Marketing", datetime(2024, 1, 2))], columns)

loader = SCD2Loader(spark)
loader.load(day1, "dim_employee", business_keys="employee_id")
loader.load(day2, "dim_employee", business_keys="employee_id")
```

The first load creates the table. The second closes the old version and adds the new one:

| employee_id | department | valid_from | valid_until | active_flag |
|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `false` |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `true` |

## Pick how to load

| You want to | Use |
|---|---|
| Keep every version of a row | [`SCD2Loader`](https://kamathramu87.github.io/loadx/load/scd2/) |
| Keep only the latest values | [`SCD1Loader`](https://kamathramu87.github.io/loadx/load/scd1/) |
| Replace a table or a slice of it | [`OverwriteLoader`](https://kamathramu87.github.io/loadx/load/overwrite/) |
| Add rows and keep the existing ones | [`AppendLoader`](https://kamathramu87.github.io/loadx/load/append/) |
| Apply insert, update and delete records | [`CDCLoader`](https://kamathramu87.github.io/loadx/load/cdc/) |
| Declare a table on a function | [`@loadx.table`](https://kamathramu87.github.io/loadx/load/declare/) |
| Load the result of SQL files | [`run_sql_files()`](https://kamathramu87.github.io/loadx/guides/sql-files/) |
| Write a load as SQL | [`generate_sql()`](https://kamathramu87.github.io/loadx/guides/generate-sql/) |

To try these in Databricks, open the
[example notebooks](https://kamathramu87.github.io/loadx/examples/), one per scenario.

If a load fails, look up the error under
[common problems](https://kamathramu87.github.io/loadx/reference/common-problems/). To work on
loadx itself, see
[CONTRIBUTING.md](https://github.com/kamathramu87/loadx/blob/main/CONTRIBUTING.md).
