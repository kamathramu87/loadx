# Output columns

SCD2 loads add these columns to yours:

| Column | What it holds |
|---|---|
| `valid_from` | When the version became active |
| `valid_until` | When it was replaced, or `9999-12-31` if it is still active |
| `active_flag` | `true` for the current version |
| `delete_flag` | `true` if the row was deleted in the source. Not present with `SourceType.INCREMENTAL` |
| `row_hash` | SHA-256 hash of the columns checked for changes. See [stored hashes](../guides/transform.md#stored-hashes) |
| `insert_date` | When this version was first written. Closing the version keeps it |
| `latest_record_flag` | `true` for the most recent version of each key. Only with `enable_latest_record_flag=True` |
| `upsert_flag` | `I` for insert, `U` for update. Only in the result of [`transform()`](../guides/transform.md) |

`valid_from` and `valid_until` are timestamps, or dates with
[`validity_type="date"`](../load/scd2.md#dates-timestamps-and-overlap).

## Find the version on a date

By default, a version is valid from `valid_from` up to, but not including, `valid_until`:

```sql
WHERE valid_from <= '2024-01-01' AND valid_until > '2024-01-01'
```

With `validity_end="inclusive"`, `valid_until` is the last day or second of the version, so
include it:

```sql
WHERE '2024-01-01' BETWEEN valid_from AND valid_until
```

Inclusive timestamps leave the last second before a change uncovered: `23:59:59.5` matches no
version. Look up whole seconds, or keep the exclusive end.

## Other names

To use other names, see [rename the added columns](../load/scd2.md#rename-the-added-columns).

SCD1, overwrite and append loads add no columns.
