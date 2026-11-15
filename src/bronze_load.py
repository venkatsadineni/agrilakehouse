"""Load raw landing files into bronze Delta tables with Auto Loader.

Every column is kept as a string (no type inference) so odd source values never break a load.
Metadata columns: _source_file, _ingested_at.

Note: with schemaEvolutionMode=addNewColumns, the first run that sees a new column fails once
after recording it in the schema; simply rerun the stage.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from common import CATALOG, CHECKPOINT_ROOT, LANDING_ROOT, get_spark, log

SOURCES = {
    "nass": "raw_nass",
    "drought": "raw_drought",
    "noaa": "raw_noaa",
    "ssurgo": "raw_ssurgo",
}


def load_source(spark, source: str, table: str) -> None:
    landing_path = f"{LANDING_ROOT}/{source}/"
    ckpt = f"{CHECKPOINT_ROOT}/{source}"
    target = f"{CATALOG}.bronze.{table}"
    log.info("Bronze load: %s -> %s", landing_path, target)

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation", f"{ckpt}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("recursiveFileLookup", "true")
        .load(landing_path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        stream.writeStream.option("checkpointLocation", f"{ckpt}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target)
        .awaitTermination()
    )
    spark.sql(
        f"COMMENT ON TABLE {target} IS 'Raw {source} records loaded with Auto Loader. All columns are strings.'"
    )


def main() -> None:
    spark = get_spark()
    for source, table in SOURCES.items():
        load_source(spark, source, table)


if __name__ == "__main__":
    main()
