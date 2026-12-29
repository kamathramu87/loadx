from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pyspark.sql.functions as f
from pyspark.sql.types import DateType, StringType, TimestampNTZType, TimestampType
from pyspark.sql.window import Window

from loadx.exceptions import (
    BusinessKeysEmptyError,
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
    OldDataExceptionError,
)
from loadx.scd2.config import (
    COL_DATE_LEAD,
    COL_DELETE_FLAG,
    COL_DELETED,
    COL_NEXT_CHANGE,
    COL_NEXT_DATE_AVAILABLE,
    COL_ORIG_INSERT_DATE,
    COL_ORIG_VALID_FROM,
    COL_ORIG_VALID_UNTIL,
    COL_ROW_HASH_CHANGED,
    COL_ROW_HASH_CHANGED_LAG,
    COL_ROW_NUM,
    SNAPSHOT_DATE_SUFFIX,
    UPSERT_FLAG_COLUMN,
    SourceType,
    internal_columns,
)
from loadx.utils.delta import quote_identifier, validate_no_map_columns

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame
    from pyspark.sql.types import StructType
    from pyspark.sql.window import WindowSpec

    from loadx.scd2.config import SCD2Config

logger = logging.getLogger(__name__)


def col(name: str) -> Column:
    """Column with exactly this name; f.col would read a dot as a struct field."""
    return f.col(quote_identifier(name))


def cols(names: list[str]) -> list[Column]:
    return [col(name) for name in names]


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


MAX_REPORTED_CONFLICTS = 5


def validate_config(config: SCD2Config) -> None:
    if not config.business_keys:
        raise BusinessKeysEmptyError
    if not config.date_column:
        raise ConfigurationError("date_column cannot be empty")
    try:
        SourceType(config.source_type)
    except ValueError:
        valid = [s.value for s in SourceType]
        raise ConfigurationError(
            f"source_type must be one of {valid}, got {config.source_type!r}"
        ) from None
    limit = config.max_delete_fraction
    if limit is not None and config.source_type != "full":
        raise ConfigurationError(
            "max_delete_fraction needs source_type 'full', because other sources "
            "never delete rows"
        )
    if limit is not None and not 0 <= limit <= 1:
        raise ConfigurationError(
            f"max_delete_fraction must be between 0 and 1, got {limit!r}"
        )
    if config.date_column in config.business_keys:
        raise ConfigurationError(
            f"date_column {config.date_column!r} cannot also be a business key"
        )
    dropped_keys = [
        c
        for c in [*config.business_keys, config.date_column]
        if c in (config.non_copy_fields or [])
    ]
    if dropped_keys:
        raise ConfigurationError(
            f"non_copy_fields cannot include business keys or date_column: {dropped_keys}"
        )
    _validate_output_column_names(config)


def _validate_output_column_names(config: SCD2Config) -> None:
    names = [*config.scd_columns.column_list(), UPSERT_FLAG_COLUMN]
    lowered = [n.lower() for n in names]
    duplicates = sorted({n for n in names if lowered.count(n.lower()) > 1})
    if duplicates:
        raise ConfigurationError(f"Duplicate output column names: {duplicates}")

    # The default delete_flag output name is shared with the internal column that feeds it.
    reserved = internal_columns(config.date_column)
    if config.scd_columns.delete_flag == COL_DELETE_FLAG:
        reserved = reserved - {COL_DELETE_FLAG}
    collisions = _reserved_names(names, reserved)
    if collisions:
        raise ConfigurationError(
            f"Output column names collide with internal columns: {collisions}"
        )


def _reserved_names(names: list[str], reserved: set[str]) -> list[str]:
    """Names that Spark and Delta would treat as a reserved one, ignoring case."""
    lowered = {r.lower() for r in reserved}
    return sorted({n for n in names if n.lower() in lowered})


def validate_required_columns(
    columns: list[str], business_keys: list[str], date_column: str
) -> None:
    missing = [col for col in [*business_keys, date_column] if col not in columns]
    if missing:
        raise DataValidationError(f"Missing required columns: {missing}")


def validate_source_columns(df_src: DataFrame, config: SCD2Config) -> None:
    validate_column_names(df_src.columns, config)
    validate_no_map_columns(df_src.drop(*(config.non_copy_fields or [])).schema)


def validate_column_names(columns: list[str], config: SCD2Config) -> None:
    for param, cols in (
        ("ignore_columns", config.ignore_columns),
        ("non_copy_fields", config.non_copy_fields),
    ):
        unknown = [c for c in cols or [] if c not in columns]
        if unknown:
            raise DataValidationError(
                f"{param} not found in source DataFrame: {unknown}"
            )

    # Any source column with one of these names would be overwritten or dropped silently.
    reserved = (
        internal_columns(config.date_column)
        | set(config.scd_columns.column_list())
        | {UPSERT_FLAG_COLUMN}
    )
    kept = [c for c in columns if c not in (config.non_copy_fields or [])]
    collisions = _reserved_names(kept, reserved)
    if collisions:
        raise DataValidationError(
            f"Source columns use names reserved for SCD2 output or processing: {collisions}. "
            "Rename them, list them in non_copy_fields, or rename the SCD2 output "
            "columns via scd_columns."
        )


def normalize_snapshot_dates(df_src: DataFrame, date_column: str) -> DataFrame:
    """Normalize supported snapshot dates to Spark's TimestampType."""
    return df_src.withColumn(date_column, snapshot_timestamp(df_src, date_column))


def snapshot_timestamp(df_src: DataFrame, date_column: str) -> Column:
    """Validate the snapshot dates and return them as a timestamp expression.

    Reject unsupported types and malformed strings before null and duplicate-row
    validation, including with ANSI mode enabled.
    """
    normalized = timestamp_expression(df_src.schema, date_column)
    if (
        isinstance(df_src.schema[date_column].dataType, StringType)
        and not df_src.filter(
            col(date_column).isNotNull() & normalized.isNull()
        ).isEmpty()
    ):
        raise _unparsed_date_error(date_column)
    return normalized


def timestamp_expression(schema: StructType, date_column: str) -> Column:
    """The snapshot date as a timestamp; strings that cannot be parsed become null.

    Accept dates, timestamps (with or without a time zone), and strings parsed
    by Spark's timestamp cast. Dates, naive strings and timestamp_ntz values
    use the session time zone.
    """
    date_type = schema[date_column].dataType
    if not isinstance(
        date_type, DateType | TimestampType | TimestampNTZType | StringType
    ):
        raise DataValidationError(
            f"Snapshot date column {date_column!r} must be date, timestamp, "
            f"timestamp_ntz or string; got {date_type.simpleString()}"
        )
    if isinstance(date_type, TimestampType):
        return col(date_column)
    if isinstance(date_type, StringType):
        # TRY_CAST returns null on parse failure regardless of ANSI settings.
        return f.expr(f"try_cast({quote_identifier(date_column)} AS TIMESTAMP_LTZ)")
    return col(date_column).cast(TimestampType())


def _unparsed_date_error(date_column: str) -> DataValidationError:
    return DataValidationError(
        f"Snapshot date column {date_column!r} contains a value that "
        "cannot be parsed as a timestamp"
    )


@dataclass(frozen=True)
class SourceSummary:
    """What one pass over the source finds, so that later steps need not read it again."""

    first_snapshot: int  # epoch microseconds
    last_snapshot: int
    has_duplicates: bool  # exact copies of a row


def validate_source_rows(df_src: DataFrame, config: SCD2Config) -> SourceSummary:
    """Reject an empty source, unusable dates, null keys and conflicting rows.

    Rows conflict if they share business key + snapshot date but differ. Exact
    duplicate rows are allowed; they are collapsed later in the pipeline.

    Reads the source once, and only the keys and dates of it. Whole rows are compared
    in a second pass, only if some key has several rows for one date.
    """
    date_column = config.date_column
    keys = [*config.business_keys, date_column]
    snapshot_date = timestamp_expression(df_src.schema, date_column)
    unparsed_column = temporary_column(keys, "_validation_unparsed")
    count_column = temporary_column(keys, "_validation_count")
    unparsed = col(date_column).isNotNull() & snapshot_date.isNull()
    groups = (
        df_src.select(
            *cols(config.business_keys),
            snapshot_date.alias(date_column),
            unparsed.alias(unparsed_column),
        )
        .groupBy(*cols(keys))
        .agg(
            f.count(f.lit(1)).alias(count_column),
            f.max(unparsed_column).alias(unparsed_column),
        )
    )
    has_null = f.greatest(*[c.isNull() for c in cols(keys)], f.lit(False))
    stats = groups.agg(
        f.max(unparsed_column).alias("unparsed"),
        f.sum(f.when(has_null, f.col(count_column)).otherwise(0)).alias("null_rows"),
        f.max(f.col(count_column) > 1).alias("repeated"),
        _micros(f.min(col(date_column))).alias("first_snapshot"),
        _micros(f.max(col(date_column))).alias("last_snapshot"),
    ).first()
    # Without rows, every aggregate is null.
    if stats is None or stats["null_rows"] is None:
        raise EmptyDataExceptionError
    if stats["unparsed"]:
        raise _unparsed_date_error(date_column)
    if stats["null_rows"]:
        raise DataValidationError(
            f"{stats['null_rows']} source row(s) have a null value in business keys "
            f"or date_column {keys}"
        )
    if stats["repeated"]:
        _reject_conflicting_rows(
            df_src.withColumn(date_column, snapshot_date), config, keys
        )
    return SourceSummary(
        first_snapshot=stats["first_snapshot"],
        last_snapshot=stats["last_snapshot"],
        has_duplicates=stats["repeated"],
    )


def _reject_conflicting_rows(
    df_src: DataFrame, config: SCD2Config, keys: list[str]
) -> None:
    count_column = temporary_column(keys, "_validation_count")
    conflicts = (
        df_src.drop(*(config.non_copy_fields or []))
        .distinct()
        .groupBy(*cols(keys))
        .agg(f.count(f.lit(1)).alias(count_column))
        .filter(f.col(count_column) > 1)
        .select(*cols(keys))
    )
    count = conflicts.count()
    if count:
        sample = [r.asDict() for r in conflicts.limit(MAX_REPORTED_CONFLICTS).collect()]
        raise DataValidationError(
            f"{count} business key + {config.date_column} combination(s) "
            f"have conflicting rows with different values, e.g. {sample}. Deduplicate "
            "the source so each key has at most one row per snapshot."
        )


def validate_target(
    df_tgt: DataFrame, config: SCD2Config, source_columns: list[str]
) -> None:
    required = [
        *source_columns,
        config.scd_columns.valid_from,
        config.scd_columns.valid_until,
    ]
    if config.enable_latest_record_flag:
        required = list(dict.fromkeys([*required, *output_scd_columns(config)]))
    missing = [c for c in required if c not in df_tgt.columns]
    if missing:
        raise DataValidationError(f"Target DataFrame is missing columns: {missing}")
    _validate_target_open_end_date(df_tgt, config)

    count_column = temporary_column(config.business_keys, "_validation_count")
    duplicated = (
        active_target_rows(df_tgt, config)
        .groupBy(*cols(config.business_keys))
        .agg(f.count(f.lit(1)).alias(count_column))
        .filter(f.col(count_column) > 1)
        .select(*cols(config.business_keys))
        .limit(MAX_REPORTED_CONFLICTS)
        .collect()
    )
    if duplicated:
        raise DataValidationError(
            "Target has more than one active record for business key(s) "
            f"{[r.asDict() for r in duplicated]}"
        )


def _validate_target_open_end_date(df_tgt: DataFrame, config: SCD2Config) -> None:
    """Reject targets whose active rows would not be recognised as active.

    Every key would otherwise look new and be inserted a second time.
    """
    active_flag = config.scd_columns.active_flag
    if active_flag not in df_tgt.columns:
        return
    unrecognised = df_tgt.filter(col(active_flag) & ~is_active(config))
    if not unrecognised.isEmpty():
        raise DataValidationError(
            f"Target has rows with {active_flag} = true whose "
            f"{config.scd_columns.valid_until} differs from open_end_date "
            f"({config.open_end_date}). Use the open_end_date and Spark session time "
            "zone the target was written with. A time-zone-aware open_end_date "
            "matches an exact instant."
        )


def validate_data_freshness(
    latest_snapshot: int,
    df_tgt: DataFrame,
    config: SCD2Config,
    last_loaded_snapshot: int | None = None,
) -> tuple[int, int]:
    """Reject a source older than the last snapshot known to be in the target.

    `valid_from` alone does not advance when a load only closes versions, so closed
    `valid_until` values count too. A load without any changes leaves no trace in the
    rows; only `last_loaded_snapshot` covers that case.

    Returns the latest `valid_from` and the last known snapshot in epoch microseconds.
    """
    row = df_tgt.agg(
        _micros(f.max(col(config.scd_columns.valid_from))).alias("valid_from"),
        _micros(
            f.max(f.when(~is_active(config), col(config.scd_columns.valid_until)))
        ).alias("closed"),
    ).first()
    if row is None or row["valid_from"] is None:
        raise DataValidationError(
            f"Target has no value in {config.scd_columns.valid_from}"
        )
    known = (row["valid_from"], row["closed"], last_loaded_snapshot)
    last_snapshot = max(value for value in known if value is not None)
    if latest_snapshot < last_snapshot:
        raise OldDataExceptionError(
            _format_micros(latest_snapshot), _format_micros(last_snapshot)
        )
    return row["valid_from"], last_snapshot


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------


def _micros(timestamp: Column) -> Column:
    """A timestamp as epoch microseconds.

    Collecting a timestamp converts it to the Python process time zone, which is
    ambiguous around daylight saving changes; an integer is exact.
    """
    return f.unix_micros(timestamp.cast(TimestampType()))


def _format_micros(micros: int) -> str:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    return (epoch + timedelta(microseconds=micros)).isoformat()


def open_end_timestamp(config: SCD2Config) -> Column:
    """`open_end_date` as a Spark timestamp.

    Spark converts naive datetime literals using the Python process time zone, so the
    same value would change with the machine. Casting text uses the session time zone,
    like snapshot dates.
    """
    value = config.open_end_date
    if value is None or getattr(value, "tzinfo", None) is not None:
        return f.lit(value).cast(TimestampType())
    # str() also covers a plain date, which has no tzinfo.
    return f.lit(str(value)).cast(TimestampType())


def is_active(config: SCD2Config) -> Column:
    return col(config.scd_columns.valid_until).eqNullSafe(open_end_timestamp(config))


def temporary_column(columns: list[str], prefix: str) -> str:
    """Choose an aggregation alias without shadowing a grouping column."""
    existing = {c.lower() for c in columns}
    while prefix.lower() in existing:
        prefix += "_"
    return prefix


def output_scd_columns(config: SCD2Config) -> list[str]:
    """SCD2 columns emitted for this config, honouring optional flags and source type."""
    return [
        c
        for c in config.scd_columns.column_list()
        if (
            config.enable_latest_record_flag
            or c != config.scd_columns.latest_record_flag
        )
        and (config.source_type == "full" or c != config.scd_columns.delete_flag)
    ]


def active_target_rows(df_tgt: DataFrame, config: SCD2Config) -> DataFrame:
    return df_tgt.filter(is_active(config))


# ---------------------------------------------------------------------------
# Transformations
# ---------------------------------------------------------------------------


def prepare_source_data(df_src: DataFrame, config: SCD2Config) -> DataFrame:
    df = df_src.drop(*config.non_copy_fields) if config.non_copy_fields else df_src
    for name in (COL_ORIG_VALID_FROM, COL_ORIG_VALID_UNTIL, COL_ORIG_INSERT_DATE):
        df = df.withColumn(name, f.lit(None).cast(TimestampType()))
    return df


def active_versions(
    df_tgt: DataFrame, config: SCD2Config, version_date: Column
) -> DataFrame:
    """Active target rows in the pipeline's layout, dated `version_date`.

    `version_date` may refer to `COL_ORIG_VALID_FROM`, the start of each version.
    """
    # Targets of transform() may lack this column.
    insert_date = config.scd_columns.insert_date
    orig_insert_date = (
        col(insert_date) if insert_date in df_tgt.columns else f.current_timestamp()
    )
    return (
        active_target_rows(df_tgt, config)
        .withColumn(COL_ORIG_INSERT_DATE, orig_insert_date.cast(TimestampType()))
        .withColumnRenamed(config.scd_columns.valid_from, COL_ORIG_VALID_FROM)
        .withColumnRenamed(config.scd_columns.valid_until, COL_ORIG_VALID_UNTIL)
        .drop(*config.scd_columns.column_list())
        .withColumn(config.date_column, version_date)
    )


def handle_incremental_load(
    df_src: DataFrame,
    df_tgt: DataFrame,
    config: SCD2Config,
    source_columns: list[str],
    source: SourceSummary,
    last_loaded_snapshot: int | None = None,
) -> DataFrame:
    logger.info("Processing incremental load")
    tgt_max_micros, last_snapshot_micros = validate_data_freshness(
        source.last_snapshot, df_tgt, config, last_loaded_snapshot
    )
    tgt_max_date = f.timestamp_micros(f.lit(tgt_max_micros))
    if source.first_snapshot <= tgt_max_micros:
        _reject_changed_snapshot(df_src, df_tgt, config, source_columns, tgt_max_micros)
    last_snapshot_date = f.timestamp_micros(f.lit(last_snapshot_micros))

    # Closed history rows never change; merging them would tie on tgt_max_date
    # in the date-ordered windows and corrupt the active version.
    df_tgt_base = active_versions(df_tgt, config, tgt_max_date)

    # The last snapshot date itself stays eligible: a corrected snapshot can be
    # re-sent for a date that opened no version yet.
    snapshot_date = col(config.date_column)
    return df_src.filter(
        (snapshot_date > tgt_max_date) & (snapshot_date >= last_snapshot_date)
    ).union(df_tgt_base.select(*cols(df_src.columns)))


def _reject_changed_snapshot(
    df_src: DataFrame,
    df_tgt: DataFrame,
    config: SCD2Config,
    source_columns: list[str],
    snapshot_micros: int,
) -> None:
    """Reject a snapshot that differs from what the target holds for its date.

    Applies to the date of the newest version, whose rows are otherwise skipped as
    already loaded. Changing them would mean rewriting versions instead of adding.
    """
    snapshot_date = f.timestamp_micros(f.lit(snapshot_micros))
    names = config.scd_columns
    keys = config.business_keys

    def hashes(df: DataFrame, side: str) -> DataFrame:
        hashed = apply_hash_columns(
            df.withColumn(COL_DELETED, f.lit(False)), config, source_columns
        )
        return hashed.select(
            *[c.alias(f"key_{i}") for i, c in enumerate(cols(keys))],
            f.lit(side).alias("side"),
            col(names.row_hash).alias("hash"),
        )

    resent = df_src.filter(col(config.date_column) == snapshot_date)
    if resent.isEmpty():
        return
    stored = df_tgt.filter(
        (col(names.valid_from) <= snapshot_date)
        & (is_active(config) | (col(names.valid_until) > snapshot_date))
    )
    new, old = (
        f.max(f.when(f.col("side") == side, f.col("hash"))) for side in ("new", "old")
    )
    changed = ~f.col("new").eqNullSafe(f.col("old"))
    if config.source_type != "full":
        changed = changed & f.col("new").isNotNull()
    key_names = [f"key_{i}" for i in range(len(keys))]
    rows = (
        hashes(resent, "new")
        .unionByName(hashes(stored, "old"))
        .groupBy(*key_names)
        .agg(new.alias("new"), old.alias("old"))
        .filter(changed)
        .select(*key_names)
        .limit(MAX_REPORTED_CONFLICTS)
        .collect()
    )
    if rows:
        examples = [dict(zip(keys, row, strict=True)) for row in rows]
        raise DataValidationError(
            f"The snapshot of {_format_micros(snapshot_micros)} was already loaded with "
            f"different rows, e.g. for {examples}. Send corrections with a later "
            f"{config.date_column}."
        )


def apply_hash_columns(
    df: DataFrame, config: SCD2Config, source_columns: list[str]
) -> DataFrame:
    excluded = {*config.business_keys, *(config.ignore_columns or [])}
    hashable = sorted(c for c in source_columns if c not in excluded)
    # JSON preserves field boundaries, types and null positions; sorting makes
    # the hash independent of the source DataFrame's column order.
    payload = f.to_json(
        f.struct(*cols(hashable)),
        options={
            "ignoreNullFields": "false",
            "timeZone": "UTC",
            "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
            "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
        },
    )
    return df.withColumn(
        config.scd_columns.row_hash,
        f.sha2(payload, 256),
    ).withColumn(
        COL_ROW_HASH_CHANGED,
        f.sha2(
            f.to_json(
                f.struct(
                    col(config.scd_columns.row_hash).alias("row_hash"),
                    f.col(COL_DELETED).alias("deleted"),
                )
            ),
            256,
        ),
    )


def filter_for_changes(
    df: DataFrame, config: SCD2Config, window: WindowSpec
) -> DataFrame:
    return (
        df.withColumn(
            COL_ROW_HASH_CHANGED_LAG, f.lag(COL_ROW_HASH_CHANGED).over(window)
        )
        .filter(
            f.col(COL_ROW_HASH_CHANGED_LAG).isNull()
            | (f.col(COL_ROW_HASH_CHANGED_LAG) != f.col(COL_ROW_HASH_CHANGED))
        )
        .drop(COL_ROW_HASH_CHANGED_LAG, COL_ROW_HASH_CHANGED)
        .withColumn(COL_NEXT_CHANGE, f.lead(col(config.date_column)).over(window))
        .withColumn(COL_DELETE_FLAG, f.lead(COL_DELETED).over(window))
    )


def process_deletions(
    df: DataFrame, config: SCD2Config, source: SourceSummary
) -> DataFrame:
    """Add a `COL_DELETED` row at the first snapshot date that a key is missing from."""
    date_col = config.date_column
    date = col(date_col)
    last_snapshot = f.timestamp_micros(f.lit(source.last_snapshot))

    if source.first_snapshot == source.last_snapshot:
        # Any earlier rows are target versions, which all have one date.
        df = df.withColumn(
            COL_NEXT_DATE_AVAILABLE, f.when(date < last_snapshot, last_snapshot)
        )
    else:
        df = _with_next_snapshot_date(df, date_col)

    window = Window.partitionBy(*cols(config.business_keys)).orderBy(date)
    df = df.withColumn(COL_DATE_LEAD, f.lead(date).over(window))
    is_missing = (f.col(COL_NEXT_DATE_AVAILABLE) != f.col(COL_DATE_LEAD)) | (
        f.col(COL_DATE_LEAD).isNull() & (date != last_snapshot)
    )

    # One pass that gives each row once or twice; a union would compute `df` twice.
    def event(event_date: Column, deleted: bool) -> Column:
        return f.struct(event_date.alias(date_col), f.lit(deleted).alias(COL_DELETED))

    row = event(date, False)
    deletion = event(f.col(COL_NEXT_DATE_AVAILABLE), True)
    events = f.when(is_missing, f.array(row, deletion)).otherwise(f.array(row))
    others = [
        c
        for c in df.columns
        if c not in (date_col, COL_NEXT_DATE_AVAILABLE, COL_DATE_LEAD)
    ]
    return df.select(*cols(others), f.inline(events))


def _with_next_snapshot_date(df: DataFrame, date_col: str) -> DataFrame:
    date_col_r = f"{date_col}{SNAPSHOT_DATE_SUFFIX}"
    snapshot_dates = (
        df.select(col(date_col).alias(date_col_r))
        .distinct()
        .withColumn(
            COL_NEXT_DATE_AVAILABLE,
            f.lead(col(date_col_r)).over(Window.orderBy(col(date_col_r))),
        )
    )
    return df.join(snapshot_dates, col(date_col) == col(date_col_r), "left").drop(
        date_col_r
    )


def validate_deletions(df: DataFrame, config: SCD2Config) -> None:
    """Reject a snapshot that lacks too many of the keys in the one before it.

    `df` holds the active target versions as one earlier snapshot, so the first new
    snapshot is compared with the table and later ones with each other.
    """
    limit = config.max_delete_fraction
    by_date = Window.orderBy("snapshot")
    worst = (
        df.groupBy(col(config.date_column).alias("snapshot"))
        .agg(
            f.count(f.when(~f.col(COL_DELETED), 1)).alias("present"),
            f.count(f.when(f.col(COL_DELETED), 1)).alias("missing"),
        )
        .withColumn("before", f.lag("present").over(by_date))
        .filter(f.col("missing") / f.col("before") > f.lit(float(limit or 0)))
        .select(_micros(f.col("snapshot")).alias("snapshot"), "missing", "before")
        .orderBy("snapshot")
        .first()
    )
    if worst is not None:
        raise DataValidationError(
            f"The snapshot of {_format_micros(worst['snapshot'])} lacks "
            f"{worst['missing']} of the {worst['before']} keys active before it, more "
            f"than max_delete_fraction={limit} allows. Check that it is complete."
        )


def add_support_columns(df: DataFrame, config: SCD2Config) -> DataFrame:
    result = (
        df.filter(~f.col(COL_DELETED))
        .withColumn(
            config.scd_columns.valid_from,
            f.coalesce(
                df[COL_ORIG_VALID_FROM], col(config.date_column).cast(TimestampType())
            ),
        )
        .withColumn(
            config.date_column,
            f.coalesce(df[COL_ORIG_VALID_FROM], col(config.date_column)),
        )
        .withColumn(
            config.scd_columns.valid_until,
            f.coalesce(df[COL_NEXT_CHANGE], open_end_timestamp(config)),
        )
        .withColumn(
            config.scd_columns.active_flag,
            is_active(config),
        )
        .withColumn(
            UPSERT_FLAG_COLUMN,
            f.when(df[COL_ORIG_VALID_FROM].isNull(), "I").otherwise("U"),
        )
        .withColumn(
            config.scd_columns.insert_date,
            f.when(df[COL_ORIG_VALID_FROM].isNull(), f.current_timestamp()).otherwise(
                df[COL_ORIG_INSERT_DATE]
            ),
        )
    )

    if config.source_type == "full":
        result = result.withColumn(
            config.scd_columns.delete_flag,
            f.coalesce(result[COL_DELETE_FLAG], f.lit(False)),
        )

    if config.enable_latest_record_flag:
        latest_window = Window.partitionBy(*cols(config.business_keys)).orderBy(
            col(config.scd_columns.valid_from).desc()
        )
        result = (
            result.withColumn(COL_ROW_NUM, f.row_number().over(latest_window))
            .withColumn(
                config.scd_columns.latest_record_flag,
                f.when(f.col(COL_ROW_NUM) == 1, True).otherwise(False),
            )
            .drop(COL_ROW_NUM)
        )

    return result


def finalize_output(df: DataFrame, config: SCD2Config) -> DataFrame:
    internal_cols = {
        COL_ORIG_VALID_FROM,
        COL_ORIG_VALID_UNTIL,
        COL_ORIG_INSERT_DATE,
        COL_NEXT_CHANGE,
        COL_DELETED,
        COL_DELETE_FLAG,
        UPSERT_FLAG_COLUMN,
        *config.scd_columns.column_list(),
    }
    source_columns = [c for c in df.columns if c not in internal_cols]

    scd_output = output_scd_columns(config)

    # Null-safe: with open_end_date=None both sides can be null, and a plain !=
    # would evaluate to null and drop the update closing an active version.
    valid_until_changed = ~f.coalesce(
        df[COL_ORIG_VALID_UNTIL], open_end_timestamp(config)
    ).eqNullSafe(col(config.scd_columns.valid_until))

    return df.filter(valid_until_changed | df[COL_ORIG_VALID_FROM].isNull()).select(
        *cols([*source_columns, *scd_output, UPSERT_FLAG_COLUMN])
    )


def clear_previous_latest_flags(
    changes: DataFrame, df_tgt: DataFrame, config: SCD2Config
) -> DataFrame:
    """Clear the latest flag on closed versions of keys that reappear.

    Preserve the historical row's dates, attributes and audit metadata. Active
    versions already receive their flag update through the normal pipeline.
    """
    columns = config.scd_columns
    inserted_keys = changes.filter(f.col(UPSERT_FLAG_COLUMN) == "I").select(
        *cols(config.business_keys)
    )
    closed_latest = df_tgt.filter(
        col(columns.latest_record_flag) & ~is_active(config)
    ).join(inserted_keys, on=config.business_keys, how="left_semi")
    if config.date_column not in closed_latest.columns:
        closed_latest = closed_latest.withColumn(
            config.date_column, col(columns.valid_from)
        )
    updates = closed_latest.withColumn(
        columns.latest_record_flag, f.lit(False)
    ).withColumn(UPSERT_FLAG_COLUMN, f.lit("U"))
    return changes.unionByName(updates.select(*cols(changes.columns)))


def build_changes(
    df: DataFrame,
    df_tgt: DataFrame | None,
    config: SCD2Config,
    source_columns: list[str],
) -> DataFrame:
    """Turn dated rows marked with `COL_DELETED` into merge operations.

    A row with `COL_DELETED` set closes the version before it and is not output.
    """
    window = Window.partitionBy(*cols(config.business_keys)).orderBy(
        col(config.date_column)
    )
    df = apply_hash_columns(df, config, source_columns)
    df = filter_for_changes(df, config, window)
    df = add_support_columns(df, config)
    changes = finalize_output(df, config)
    if df_tgt is not None and config.enable_latest_record_flag:
        changes = clear_previous_latest_flags(changes, df_tgt, config)
    return changes
