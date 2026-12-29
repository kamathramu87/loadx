# Exceptions

| Exception | Raised when |
|---|---|
| `EmptyDataExceptionError` | The source has no rows |
| `OldDataExceptionError` | The source is older than the last load |
| `BusinessKeysEmptyError` | No business keys are given |
| `ConfigurationError` | An option is invalid, such as an unknown `source_type` |
| `DataValidationError` | The source or target data is invalid, such as null keys or conflicting rows |

All of them inherit from `SCD2Error`. The last three are also `ValueError`s.

To fix an error, see [common problems](../reference/common-problems.md).

::: loadx.exceptions
