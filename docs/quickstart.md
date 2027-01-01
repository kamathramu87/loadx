# Quickstart

Build an employee table that remembers every change. You need
[loadx installed](installation.md) and a Spark session named `spark` with Delta support.

## 1. Load the first snapshot

```python
from datetime import datetime

from loadx import SCD2Loader

columns = ["employee_id", "name", "department", "snapshot_date"]

day1 = spark.createDataFrame(
    [
        (1, "Alice", "Engineering", datetime(2024, 1, 1)),
        (2, "Bob", "Sales", datetime(2024, 1, 1)),
    ],
    columns,
)

loader = SCD2Loader(spark)
loader.load(day1, "dim_employee", business_keys="employee_id")
```

The table does not exist yet, so loadx creates it.

## 2. Load the next day

Alice moves to Marketing, Bob stays where he is, and Carol joins:

```python
day2 = spark.createDataFrame(
    [
        (1, "Alice", "Marketing", datetime(2024, 1, 2)),
        (2, "Bob", "Sales", datetime(2024, 1, 2)),
        (3, "Carol", "Finance", datetime(2024, 1, 2)),
    ],
    columns,
)

summary = loader.load(day2, "dim_employee", business_keys="employee_id")

summary.rows_inserted  # 2: a new version of Alice, and Carol
summary.rows_updated   # 1: the old version of Alice, now closed
```

## 3. Look at the history

The [summary](load/index.md#see-what-a-load-did) also has the complete table:

```python
summary.table.select(
    "employee_id", "name", "department", "valid_from", "valid_until", "active_flag"
).orderBy("employee_id", "valid_from").show()
```

<div class="data" markdown>

| employee_id | name | department | valid_from | valid_until | active_flag |
|---|---|---|---|---|---|
| 1 | Alice | Engineering | 2024-01-01 | 2024-01-02 | `false` |
| 1 | Alice | Marketing | 2024-01-02 | 9999-12-31 | `true` |
| 2 | Bob | Sales | 2024-01-01 | 9999-12-31 | `true` |
| 3 | Carol | Finance | 2024-01-02 | 9999-12-31 | `true` |

</div>

Alice has two versions. Bob did not change, so he still has one.

## 4. Query it

Current employees:

```python
spark.sql("SELECT * FROM dim_employee WHERE active_flag")
```

Employees as they were on 1 January:

```python
spark.sql(
    """
    SELECT * FROM dim_employee
    WHERE valid_from <= '2024-01-01' AND valid_until > '2024-01-01'
    """
)
```

## What's next

- [Databricks examples](examples.md): one notebook per scenario.
- [Keep history](load/scd2.md): deletions, partial snapshots and options.
- [Choose a strategy](load/index.md) if you do not need history.
- [Load past snapshots](guides/history-load.md) in one call.
