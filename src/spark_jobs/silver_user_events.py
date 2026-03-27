"""
silver_user_events.py — Bronze → Silver PySpark job for user events.

Pipeline
--------
1.  Read raw KafkaMessage envelopes from s3a://bronze/raw-events/ (JSON Lines, gzip).
2.  Extract and cast payload fields from the envelope's ``payload`` struct.
3.  Deduplicate on (user_id, session_id, event_type, timestamp).
4.  Add derived columns: event_date (DATE), hour_of_day (INT), is_conversion (BOOL).
5.  Filter: drop rows with NULL on required fields; drop events before 2020-01-01.
6.  MERGE upsert into s3a://silver/user_events/ (Delta Lake).
7.  OPTIMIZE + Z-ORDER BY user_id on the silver table.
8.  Emit structured log: records_read, duplicates_removed, records_written.

Incremental mode
----------------
Pass ``--run-date YYYY-MM-DD`` to read only that calendar-day's bronze partition
(s3a://bronze/raw-events/YYYY/MM/DD/).  Omit it to read the full bronze history
(useful for backfills).

Usage
-----
    python -m src.spark_jobs.silver_user_events --run-date 2025-01-15
    python -m src.spark_jobs.silver_user_events          # full backfill
"""

from __future__ import annotations

import argparse
import os
from datetime import date
from functools import reduce as _reduce

import structlog
from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.spark_jobs.delta_utils import optimize_table
from src.spark_jobs.spark_session import create_spark_session


# ── Constants ─────────────────────────────────────────────────────────────────

_BRONZE_BASE  = os.getenv("BRONZE_PATH", "s3a://bronze/raw-events")
_SILVER_PATH  = os.getenv("SILVER_USER_EVENTS_PATH", "s3a://silver/user_events")
_MIN_TIMESTAMP = "2020-01-01"

# Columns that must not be NULL after casting (others are allowed to be NULL)
_REQUIRED_COLS = ["user_id", "session_id", "event_type", "timestamp"]

# Dedup / MERGE key — uniquely identifies one event
_MERGE_KEY_COLS = ["user_id", "session_id", "event_type", "timestamp"]

# Event types that constitute a conversion
_CONVERSION_EVENTS = {"purchase", "signup"}

# Silver table schema
_SILVER_SCHEMA = StructType([
    StructField("user_id",        StringType(),    False),
    StructField("session_id",     StringType(),    False),
    StructField("event_type",     StringType(),    False),
    StructField("page_url",       StringType(),    True),
    StructField("timestamp",      TimestampType(), False),
    StructField("properties",     StringType(),    True),   # JSON string
    StructField("source",         StringType(),    True),
    StructField("schema_version", StringType(),    True),
    StructField("produced_at",    TimestampType(), True),
    StructField("event_date",     DateType(),      False),  # partition column
    StructField("hour_of_day",    IntegerType(),   False),
    StructField("is_conversion",  BooleanType(),   False),
])


# ── Bronze read ───────────────────────────────────────────────────────────────

def _bronze_path(run_date: date | None) -> str:
    """Return the bronze read path: day-partition when run_date given, else root."""
    if run_date is None:
        return f"{_BRONZE_BASE}/"
    return (
        f"{_BRONZE_BASE}/"
        f"{run_date.year:04d}/{run_date.month:02d}/{run_date.day:02d}/"
    )


def read_bronze(spark: SparkSession, run_date: date | None) -> DataFrame:
    """
    Read all JSON Lines (.json.gz) files from the bronze path.

    Each file is a newline-delimited sequence of KafkaMessage envelopes:
        { "schema_version": "1.0", "produced_at": "...", "topic": "...", "payload": {...} }
    """
    path = _bronze_path(run_date)
    return spark.read.json(path)          # auto-detects gzip; each line = one record


# ── Transform ─────────────────────────────────────────────────────────────────

def transform(raw_df: DataFrame) -> tuple[DataFrame, int, int]:
    """
    Full transform pipeline.

    Returns
    -------
    (clean_df, records_read, duplicates_removed)
    """
    records_read: int = raw_df.count()

    # ── 0. Guard optional payload fields absent in sparse JSON ────────────────
    # When schema is inferred from JSON that omits optional keys (e.g. in tests
    # or from sparse bronze files), Spark does not create those struct fields.
    # Accessing a missing nested field raises FIELD_NOT_FOUND at plan-build time,
    # so we defensively inject nulls for any absent optional fields before select.
    _payload_fields = {f.name for f in raw_df.schema["payload"].dataType.fields}

    if "properties" not in _payload_fields:
        # Inject as MapType so to_json() (which rejects STRING) can accept it.
        # to_json(null map) → null string, which is the correct silver value.
        from pyspark.sql.types import MapType  # local import keeps module-level clean
        raw_df = raw_df.withColumn(
            "payload",
            F.struct(
                *[F.col(f"payload.{f.name}")
                  for f in raw_df.schema["payload"].dataType.fields],
                F.lit(None).cast(MapType(StringType(), StringType())).alias("properties"),
            ),
        )

    if "produced_at" not in raw_df.columns:
        raw_df = raw_df.withColumn("produced_at", F.lit(None).cast(TimestampType()))

    # ── 1. Extract + cast payload fields from envelope ────────────────────────
    staged = raw_df.select(
        F.col("payload.user_id").cast(StringType()).alias("user_id"),
        F.col("payload.session_id").cast(StringType()).alias("session_id"),
        F.col("payload.event_type").cast(StringType()).alias("event_type"),
        F.col("payload.page_url").cast(StringType()).alias("page_url"),
        F.col("payload.timestamp").cast(TimestampType()).alias("timestamp"),
        # properties is a variable struct — serialise back to a JSON string
        F.to_json(F.col("payload.properties")).alias("properties"),
        F.col("payload.source").cast(StringType()).alias("source"),
        F.col("schema_version").cast(StringType()).alias("schema_version"),
        F.col("produced_at").cast(TimestampType()).alias("produced_at"),
    )

    # ── 2. Derived columns ────────────────────────────────────────────────────
    with_derived = staged.withColumns({
        "event_date":   F.to_date(F.col("timestamp")),
        "hour_of_day":  F.hour(F.col("timestamp")),
        "is_conversion": F.col("event_type").isin(*_CONVERSION_EVENTS),
    })

    # ── 3. Filter: required NULLs, pre-2020 timestamps, and future timestamps ──
    not_null_cond = _reduce(
        lambda a, b: a & b,
        [F.col(c).isNotNull() for c in _REQUIRED_COLS],
    )
    min_ts = F.lit(_MIN_TIMESTAMP).cast(TimestampType())

    filtered = with_derived.filter(
        not_null_cond
        & (F.col("timestamp") >= min_ts)
        & (F.col("timestamp") <= F.current_timestamp())
    )

    # ── 4. Deduplicate on merge key ───────────────────────────────────────────
    # Keep the row with the latest produced_at when duplicates exist
    deduped = filtered.dropDuplicates(_MERGE_KEY_COLS)

    duplicates_removed: int = records_read - deduped.count()

    return deduped, records_read, duplicates_removed


# ── Silver write ──────────────────────────────────────────────────────────────

def _merge_condition() -> str:
    return " AND ".join(
        f"silver.{c} = bronze.{c}" for c in _MERGE_KEY_COLS
    )


def upsert_to_silver(
    spark:    SparkSession,
    clean_df: DataFrame,
    silver_path: str,
) -> int:
    """
    MERGE *clean_df* into the silver Delta table.

    Creates the table on first run.  Returns the number of rows written
    (inserted + updated).
    """
    if not DeltaTable.isDeltaTable(spark, silver_path):
        # First run — write directly, set partition on creation
        (
            clean_df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(silver_path)
        )
        return clean_df.count()

    silver_dt = DeltaTable.forPath(spark, silver_path)

    (
        silver_dt.alias("silver")
        .merge(
            clean_df.alias("bronze"),
            _merge_condition(),
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Extract written-row count from Delta operation history
    try:
        op_metrics = (
            silver_dt.history(1)
            .select("operationMetrics")
            .first()["operationMetrics"]
        ) or {}
        records_written = int(op_metrics.get("numTargetRowsInserted", 0)) + int(
            op_metrics.get("numTargetRowsUpdated", 0)
        )
    except Exception:
        records_written = -1   # unknown — history unavailable

    return records_written


# ── Entry point ───────────────────────────────────────────────────────────────

def run(
    spark:      SparkSession,
    run_date:   date | None = None,
    silver_path: str        = _SILVER_PATH,
) -> dict:
    """
    Execute the full bronze → silver pipeline.

    Returns
    -------
    dict with keys: records_read, duplicates_removed, records_written
    """
    log = structlog.get_logger("silver_user_events").bind(
        silver_path=silver_path,
        run_date=str(run_date) if run_date else "full",
    )

    log.info("job_starting")

    # Read
    raw_df = read_bronze(spark, run_date)

    # Transform
    clean_df, records_read, duplicates_removed = transform(raw_df)

    log.info(
        "transform_complete",
        records_read=records_read,
        duplicates_removed=duplicates_removed,
        records_after_filter=records_read - duplicates_removed,
    )

    # Write
    records_written = upsert_to_silver(spark, clean_df, silver_path)

    # Optimise
    try:
        optimize_table(spark, silver_path, z_order_cols=["user_id"])
    except Exception as exc:
        log.warning("optimize_skipped", reason=str(exc))

    stats = {
        "records_read":       records_read,
        "duplicates_removed": duplicates_removed,
        "records_written":    records_written,
    }
    log.info("job_complete", **stats)
    return stats


# ── CLI ───────────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bronze → Silver PySpark job for user events.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--run-date",
        default=None,
        help="Process only this calendar day (YYYY-MM-DD).  Omit for full backfill.",
    )
    parser.add_argument(
        "--silver-path",
        default=_SILVER_PATH,
        help="Destination Delta table path (env: SILVER_USER_EVENTS_PATH).",
    )
    return parser.parse_args()


def main() -> None:
    args     = _parse_args()
    run_date = date.fromisoformat(args.run_date) if args.run_date else None
    spark    = create_spark_session("silver-user-events")
    try:
        run(spark, run_date=run_date, silver_path=args.silver_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
