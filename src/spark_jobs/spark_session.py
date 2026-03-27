"""
spark_session.py — SparkSession factory configured for Delta Lake on MinIO (S3A).

Configuration applied
---------------------
Delta Lake
  * Package:  io.delta:delta-spark_2.12:3.2.0  (Spark 3.5.x compatible)
    NOTE: delta-core was renamed to delta-spark starting with Delta 3.0.
    delta-core_2.12:2.4.0 targets Spark 3.4.x and will fail at runtime on 3.5.x.
  * Extensions: io.delta.sql.DeltaSparkSessionExtension
  * Catalog:    org.apache.spark.sql.delta.catalog.DeltaCatalog

S3A / MinIO
  * Path-style access (required for MinIO)
  * Endpoint override from MINIO_ENDPOINT env var (default http://localhost:9000)
  * Credentials from MINIO_ROOT_USER / MINIO_ROOT_PASSWORD env vars

Adaptive Query Execution (AQE)
  * spark.sql.adaptive.enabled = true
  * spark.sql.adaptive.coalescePartitions.enabled = true
  * spark.sql.adaptive.skewJoin.enabled = true

Usage
-----
    from src.spark_jobs.spark_session import get_spark_session

    spark = get_spark_session("my-job")
    spark = get_spark_session("my-job", master="spark://spark-master:7077")
"""

from __future__ import annotations

import os
from typing import Any

from pyspark.sql import SparkSession


# ── Package coordinates ───────────────────────────────────────────────────────

# Delta 3.2.0 is the latest release that targets Spark 3.5.x.
# hadoop-aws 3.3.4 matches the Hadoop version bundled with apache/spark:3.5.3.
_DELTA_PACKAGE    = "io.delta:delta-spark_2.12:3.2.0"
_HADOOP_AWS       = "org.apache.hadoop:hadoop-aws:3.3.4"
_AWS_SDK_BUNDLE   = "com.amazonaws:aws-java-sdk-bundle:1.12.262"

_DELTA_EXTENSION  = "io.delta.sql.DeltaSparkSessionExtension"
_DELTA_CATALOG    = "org.apache.spark.sql.delta.catalog.DeltaCatalog"
_S3A_IMPL         = "org.apache.hadoop.fs.s3a.S3AFileSystem"


def get_spark_session(
    app_name: str,
    *,
    master: str = "local[*]",
    extra_conf: dict[str, Any] | None = None,
    minio_endpoint:   str | None = None,
    minio_access_key: str | None = None,
    minio_secret_key: str | None = None,
) -> SparkSession:
    """
    Build and return a SparkSession configured for Delta Lake + MinIO.

    Parameters
    ----------
    app_name:
        Spark application name shown in the UI.
    master:
        Spark master URL.  Defaults to ``local[*]`` for local development.
        Pass ``spark://spark-master:7077`` when targeting the Docker cluster.
    extra_conf:
        Optional dict of additional Spark config overrides applied last.
    minio_endpoint:
        MinIO / S3-compatible endpoint.  Falls back to ``MINIO_ENDPOINT``
        env var, then ``http://localhost:9000``.
    minio_access_key:
        Falls back to ``MINIO_ROOT_USER`` env var.
    minio_secret_key:
        Falls back to ``MINIO_ROOT_PASSWORD`` env var.

    Returns
    -------
    pyspark.sql.SparkSession
        A fully configured SparkSession with Delta Lake support.
    """
    endpoint   = minio_endpoint   or os.getenv("MINIO_ENDPOINT",      "http://localhost:9000")
    access_key = minio_access_key or os.getenv("MINIO_ROOT_USER",     "minioadmin")
    secret_key = minio_secret_key or os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

    packages = ",".join([_DELTA_PACKAGE, _HADOOP_AWS, _AWS_SDK_BUNDLE])

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        # ── Maven packages ────────────────────────────────────────────────────
        .config("spark.jars.packages", packages)
        # ── Delta Lake ────────────────────────────────────────────────────────
        .config("spark.sql.extensions",       _DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", _DELTA_CATALOG)
        # ── Adaptive Query Execution ──────────────────────────────────────────
        .config("spark.sql.adaptive.enabled",                      "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled",   "true")
        .config("spark.sql.adaptive.skewJoin.enabled",             "true")
        # ── S3A / MinIO ───────────────────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.impl",                _S3A_IMPL)
        .config("spark.hadoop.fs.s3a.endpoint",            endpoint)
        .config("spark.hadoop.fs.s3a.access.key",          access_key)
        .config("spark.hadoop.fs.s3a.secret.key",          secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access",   "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Faster credential resolution — avoids AWS EC2 metadata calls in Docker
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # ── Performance tweaks ────────────────────────────────────────────────
        .config("spark.sql.shuffle.partitions",            "8")   # low for dev
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )

    if extra_conf:
        for key, value in extra_conf.items():
            builder = builder.config(key, str(value))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_spark_session(app_name: str) -> SparkSession:
    """
    SparkSession factory with Delta Lake, MinIO/S3A, and AQE.

    Reads credentials from environment variables:
        MINIO_ENDPOINT    — e.g. http://localhost:9000
        MINIO_ACCESS_KEY  — MinIO access key
        MINIO_SECRET_KEY  — MinIO secret key
    """
    endpoint   = os.getenv("MINIO_ENDPOINT",   "http://localhost:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
    secret_key = os.getenv("MINIO_SECRET_KEY",  "minioadmin")

    packages = ",".join([
        "io.delta:delta-core_2.12:2.4.0",
        _HADOOP_AWS,
        _AWS_SDK_BUNDLE,
    ])

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", packages)
        # ── Delta Lake ────────────────────────────────────────────────────────
        .config("spark.sql.extensions",           _DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", _DELTA_CATALOG)
        # ── Adaptive Query Execution ──────────────────────────────────────────
        .config("spark.sql.adaptive.enabled",                    "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled",           "true")
        # ── S3A / MinIO ───────────────────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.impl",              _S3A_IMPL)
        .config("spark.hadoop.fs.s3a.endpoint",          endpoint)
        .config("spark.hadoop.fs.s3a.access.key",        access_key)
        .config("spark.hadoop.fs.s3a.secret.key",        secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
