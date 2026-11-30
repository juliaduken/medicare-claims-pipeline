"""Bronze ingest: raw DE-SynPUF CSVs -> Delta tables, with load metadata.

Bronze keeps every column as a string, exactly as CMS wrote it. Typing,
date parsing and cleanup happen in silver.
"""

from __future__ import annotations

from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

SCHEMA_DIR = Path(__file__).resolve().parents[2] / "config" / "schemas"
TABLES = ["beneficiary", "carrier", "inpatient", "outpatient", "pde"]


def load_spec(table: str, schema_dir: Path = SCHEMA_DIR) -> dict:
    """Read one table's schema file from config/schemas/<table>.yaml."""
    with open(schema_dir / f"{table}.yaml") as f:
        return yaml.safe_load(f)


def build_schema(columns: list[str]) -> StructType:
    """Build an all-string Spark schema from an ordered list of column names."""
    return StructType([StructField(c, StringType(), True) for c in columns])


def read_raw(spark: SparkSession, path: str, columns: list[str]) -> DataFrame:
    """Read raw CSVs with an explicit schema.

    enforceSchema=False makes Spark check each file's header against the
    schema, so a renamed or missing column fails loudly instead of shifting data.
    """
    return (
        spark.read.option("header", True)
        .option("enforceSchema", False)
        .schema(build_schema(columns))
        .csv(path)
    )


def add_load_metadata(df: DataFrame) -> DataFrame:
    """Add the source file name and load time to every row."""
    return df.withColumn("_source_file", F.col("_metadata.file_name")).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def ingest_table(
    spark: SparkSession,
    table: str,
    raw_dir: str,
    catalog: str = "medicare",
    schema_dir: Path = SCHEMA_DIR,
) -> int:
    """Load one file type into <catalog>.bronze.<table>. Returns the row count."""
    spec = load_spec(table, schema_dir)
    df = add_load_metadata(read_raw(spark, f"{raw_dir}/{spec['file_glob']}", spec["columns"]))
    target = f"{catalog}.bronze.{table}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(target)
    return spark.table(target).count()


def ingest_all(spark: SparkSession, raw_dir: str, catalog: str = "medicare") -> dict[str, int]:
    """Load every DE-SynPUF file type. Returns {table: row_count}."""
    return {t: ingest_table(spark, t, raw_dir, catalog) for t in TABLES}
