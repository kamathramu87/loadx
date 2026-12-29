# Installation

You need Python 3.11 or later, and PySpark 3.5 (from 3.5.6) or 4.

=== "pip"

    ```bash
    pip install loadx
    ```

=== "uv"

    ```bash
    uv add loadx
    ```

    In an existing virtual environment, use `uv pip install loadx`.

=== "Poetry"

    ```bash
    poetry add loadx
    ```

    If Poetry reports that loadx is forbidden, limit your project's Python version to
    below 4, for example `requires-python = ">=3.11,<4"`.

=== "Databricks"

    Run this in its own notebook cell:

    ```python
    %pip install --no-deps loadx
    ```

    Databricks provides Spark. `--no-deps` keeps pip from installing another version
    over it.

## Set up Delta

loadx writes to Delta tables. Databricks supports them already, so you can skip this step
there.

Elsewhere, install the `delta-spark` release that matches your PySpark version:

| PySpark | delta-spark | Java |
|---|---|---|
| 3.5 | 3.x | 8, 11 or 17 |
| 4 | 4.x | 17 or later |

Then create a session with Delta switched on:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

## Upgrade from 0.1.1

`slowly_changing_dimension()` is now `transform()`, and change hashes are calculated
differently. Read the
[changelog](https://github.com/kamathramu87/loadx/blob/main/HISTORY.md) and
[stored hashes](guides/transform.md#stored-hashes) first.

## Next step

Load your first table in the [quickstart](quickstart.md).
