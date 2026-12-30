from __future__ import annotations

import os
import time
from datetime import datetime
from uuid import uuid4

import pyspark
import pytest
from delta import configure_spark_with_delta_pip
from filelock import FileLock
from pyspark.errors import PySparkRuntimeError
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def start(builder):
    """Start Spark, which downloads the Delta jars. Maven Central fails at times."""
    for seconds in (10, 30):
        try:
            return builder.getOrCreate()
        except PySparkRuntimeError:  # Java stopped, for example without the jars
            time.sleep(seconds)
    return builder.getOrCreate()


@pytest.fixture(scope="session", autouse=True)
def spark(tmp_path_factory, worker_id):
    # Delta settings are static, so this must be the first session created: autouse
    # keeps tests that call SCD2Loader() directly from creating a plain one.
    # Set for the tests that also run on Spark Connect, as in `make test-connect`.
    remote = os.environ.get("LOADX_TEST_REMOTE")
    builder = (
        SparkSession.builder.remote(remote)
        if remote
        else SparkSession.builder.master("local[1]")
    )
    builder = (
        builder.config("spark.port.maxRetries", "1000")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config(
            "spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("spark-warehouse"))
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    # PySpark 4 comes with the server of Spark Connect.
    server = f"org.apache.spark:spark-connect_2.12:{pyspark.__version__}"
    extra = [server] if remote and pyspark.__version__ < "4" else []
    builder = configure_spark_with_delta_pip(builder, extra)
    if worker_id == "master":  # not running in parallel
        return start(builder)

    # Starting Spark downloads the Delta jars into a shared cache, which must not
    # happen twice at once. After the first worker, the others can start together.
    shared = tmp_path_factory.getbasetemp().parent
    downloaded = shared / "delta-jars-downloaded"
    with FileLock(shared / "delta-jars.lock"):
        if not downloaded.exists():
            session = start(builder)
            downloaded.touch()
            return session
    return builder.getOrCreate()


@pytest.fixture
def table(spark):
    """Name of a table that does not exist yet and is dropped after the test."""
    name = f"loadx_{uuid4().hex}"
    yield name
    spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture(scope="session")
def spark_session(spark):
    """Alias for spark fixture to maintain compatibility with existing tests."""
    return spark


@pytest.fixture(scope="session")
def scd2_schema():
    target_schema = StructType(
        [
            StructField("country", StringType(), True),
            StructField("employee_id", LongType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("place", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_until", TimestampType(), True),
            StructField("active_flag", BooleanType(), False),
            StructField("delete_flag", BooleanType(), False),
            StructField("row_hash", StringType(), True),
            StructField("upsert_flag", StringType(), False),
        ]
    )
    return target_schema


@pytest.fixture(scope="session")
def primary_key():
    return "employee_id"


@pytest.fixture(scope="session")
def date_attribute():
    return "snapshot_date"


@pytest.fixture(scope="session")
def expected_data_null_end_date():
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.port.maxRetries", "1000")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    target_schema = StructType(
        [
            StructField("country", StringType(), True),
            StructField("employee_id", LongType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("place", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_until", TimestampType(), True),
            StructField("active_flag", BooleanType(), False),
            StructField("delete_flag", BooleanType(), False),
            StructField("row_hash", StringType(), True),
            StructField("upsert_flag", StringType(), False),
        ]
    )

    data_expected = [
        {
            "employee_id": 100,
            "first_name": "ramu",
            "last_name": "kamath",
            "place": "voorburg",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-01", "%Y-%m-%d"),
            "valid_until": None,
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "f747576f601c091be365c57383bb895cecaf3f696ef23e9b002a4420667e115c",
            "upsert_flag": "I",
        },
        {
            "employee_id": 200,
            "first_name": "deena",
            "last_name": "mehroof",
            "place": "amsterdam",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-02", "%Y-%m-%d"),
            "valid_until": None,
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "c2c3a3aaaa2c7fea619fd38f2f175ab1d76203016193ef5eba764a503d97bead",
            "upsert_flag": "I",
        },
    ]
    df = spark.createDataFrame(data_expected, schema=target_schema)
    return df


@pytest.fixture(scope="session")
def expected_data_open_end_date():
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.port.maxRetries", "1000")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    target_schema = StructType(
        [
            StructField("country", StringType(), True),
            StructField("employee_id", LongType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("place", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_until", TimestampType(), False),
            StructField("active_flag", BooleanType(), False),
            StructField("delete_flag", BooleanType(), False),
            StructField("row_hash", StringType(), True),
            StructField("upsert_flag", StringType(), False),
        ]
    )

    data_expected = [
        {
            "employee_id": 100,
            "first_name": "ramu",
            "last_name": "kamath",
            "place": "voorburg",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-01", "%Y-%m-%d"),
            "valid_until": datetime.strptime("9999-12-31", "%Y-%m-%d"),
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "f747576f601c091be365c57383bb895cecaf3f696ef23e9b002a4420667e115c",
            "upsert_flag": "I",
        },
        {
            "employee_id": 200,
            "first_name": "deena",
            "last_name": "mehroof",
            "place": "amsterdam",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-02", "%Y-%m-%d"),
            "valid_until": datetime.strptime("9999-12-31", "%Y-%m-%d"),
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "c2c3a3aaaa2c7fea619fd38f2f175ab1d76203016193ef5eba764a503d97bead",
            "upsert_flag": "I",
        },
    ]
    df = spark.createDataFrame(data_expected, schema=target_schema)
    return df


@pytest.fixture(scope="session")
def expected_data_catchup_one_day():
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.port.maxRetries", "1000")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    target_schema = StructType(
        [
            StructField("country", StringType(), True),
            StructField("employee_id", LongType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("place", StringType(), True),
            StructField("valid_from", TimestampType(), True),
            StructField("valid_until", TimestampType(), False),
            StructField("active_flag", BooleanType(), False),
            StructField("delete_flag", BooleanType(), False),
            StructField("row_hash", StringType(), True),
            StructField("upsert_flag", StringType(), False),
        ]
    )

    data_expected = [
        {
            "employee_id": 100,
            "first_name": "ramu",
            "last_name": "kamath",
            "place": "voorburg",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-01", "%Y-%m-%d"),
            "valid_until": datetime.strptime("2022-01-03", "%Y-%m-%d"),
            "active_flag": False,
            "delete_flag": True,
            "row_hash": "f747576f601c091be365c57383bb895cecaf3f696ef23e9b002a4420667e115c",
            "upsert_flag": "U",
        },
        {
            "employee_id": 200,
            "first_name": "deena",
            "last_name": "mehroof",
            "place": "amsterdam",
            "country": "netherlands",
            "valid_from": datetime.strptime("2022-01-02", "%Y-%m-%d"),
            "valid_until": datetime.strptime("2022-01-03", "%Y-%m-%d"),
            "active_flag": False,
            "delete_flag": False,
            "row_hash": "c2c3a3aaaa2c7fea619fd38f2f175ab1d76203016193ef5eba764a503d97bead",
            "upsert_flag": "U",
        },
        {
            "employee_id": 200,
            "first_name": "deena",
            "last_name": "mehroof",
            "place": "mangalore",
            "country": "india",
            "valid_from": datetime.strptime("2022-01-03", "%Y-%m-%d"),
            "valid_until": datetime.strptime("9999-12-31", "%Y-%m-%d"),
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "bbbbac539154f0fc817ed6365c9fd794a50424156c8a10c3ed0c70cfc427d1db",
            "upsert_flag": "I",
        },
        {
            "employee_id": 300,
            "first_name": "akansha",
            "last_name": "sahoo",
            "place": "bangalore",
            "country": "india",
            "valid_from": datetime.strptime("2022-01-03", "%Y-%m-%d"),
            "valid_until": datetime.strptime("9999-12-31", "%Y-%m-%d"),
            "active_flag": True,
            "delete_flag": False,
            "row_hash": "e6fd0c58d77528622c3cd33dcd567d6046256bd87d55d5de675015b11abed6ee",
            "upsert_flag": "I",
        },
    ]
    df = spark.createDataFrame(data_expected, schema=target_schema)
    return df
