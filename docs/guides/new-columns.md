# Add new columns

By default, a load stops when the source has a column that the table lacks. Set
`add_new_columns=True` to add the column instead:

```python
loader.load(day3, "dim_employee", business_keys="employee_id", add_new_columns=True)
```

Every loader has this option. Existing rows get nulls in the new column.

## With history

A key that has a value in the new column gets a new version, because its row changed. That
can be every key in the table.

To avoid it, list the column in `ignore_columns`. It is then filled in only when another
change starts a version.

## What it does not do

- **Columns are only added.** A column missing from the source is still an error, and types
  never change.
- **Names must differ by more than case.** `City` next to `city` is an error.
- **Only top-level columns are added**, not new fields inside a struct.
- **Generated SQL does not add columns.** Run `ALTER TABLE ... ADD COLUMNS` before using a
  [script](generate-sql.md) with a new column.

!!! note "Permission and failures"

    The load needs permission to alter the table (`MODIFY` in Unity Catalog). Columns are
    added after all checks have passed. If the write itself then fails, the empty columns
    stay, and loading again is safe.
