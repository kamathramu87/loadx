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

A version is valid from `valid_from` up to, but not including, `valid_until`.

To use other names, see [rename the added columns](../load/scd2.md#rename-the-added-columns).

SCD1, overwrite and append loads add no columns.
