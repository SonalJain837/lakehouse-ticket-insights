from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FILE_DATE = r"tickets_(\d{4}-\d{2}-\d{2})\.json$"


def read_exports(spark: SparkSession, folder: str) -> DataFrame:
    """Keep every line exactly as received, with where and when it arrived."""
    return (
        spark.read.text(folder, pathGlobFilter="tickets_*.json")
        .where(F.trim("value") != "")
        .select(
            F.col("value").alias("raw"),
            F.col("_metadata.file_name").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
        .withColumn("batch_date", F.to_date(F.regexp_extract("source_file", FILE_DATE, 1)))
        .where("batch_date IS NOT NULL")
    )
