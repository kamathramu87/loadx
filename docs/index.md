---
hide:
  - toc
---

# ![loadx](assets/logo/logo-light.svg#only-light)![loadx](assets/logo/logo-dark.svg#only-dark) { #loadx .loadx-logo }

**Load dimension tables with PySpark.** Hand loadx a DataFrame and a key. It creates the
Delta table, works out what changed and merges it.

```python
from loadx import SCD2Loader

SCD2Loader(spark).load(df_employees, "gold.dim_employee", "employee_id")
```

Run it again with tomorrow's snapshot, and the table keeps both versions of every row that
changed:

<div class="data" markdown>

| employee_id | department | valid_from | valid_until | active_flag |
|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `false` |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `true` |

</div>

[Get started](quickstart.md){ .md-button .md-button--primary }
[Install](installation.md){ .md-button }

## Pick how to load

<div class="grid cards" data-loadx-home markdown>

-   **[Keep history (SCD2)](load/scd2.md)**

    Every change becomes a new version with its own dates.

-   **[Update in place (SCD1)](load/scd1.md)**

    One row per key, always the latest values.

-   **[Overwrite](load/overwrite.md)**

    Replace a whole table, or one slice of it.

-   **[Append](load/append.md)**

    Add new rows, such as events, to the existing ones.

-   **[Apply a change feed (CDC)](load/cdc.md)**

    Insert, update and delete records, with or without history.

</div>

Not sure? See [choose a strategy](load/index.md).

## What you get

- **One call per load.** The first call creates the table and later calls merge into it.
- **Safe to repeat.** Loading the same snapshot twice changes nothing. Only
  [append](load/append.md) adds the rows again.
- **Bad data stops early.** Null keys, conflicting rows and late snapshots raise an error
  before any row is written.
- **Your SQL files work as they are.** loadx can [run a flow of temporary views](guides/sql-files.md)
  and load the result.
- **No Python needed to run it.** loadx can [write a load as SQL](guides/generate-sql.md).
