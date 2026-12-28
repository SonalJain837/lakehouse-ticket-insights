from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class Storage:
    """Reads and writes pipeline tables as Delta (default) or Parquet."""

    spark: SparkSession
    root: str
    format: str = "delta"

    def path(self, table: str) -> str:
        return f"{self.root.rstrip('/')}/{table}"

    def read(self, table: str) -> DataFrame:
        return self.spark.read.format(self.format).load(self.path(table))

    def overwrite(self, table: str, frame: DataFrame) -> None:
        frame.write.format(self.format).mode("overwrite").save(self.path(table))

    def replace_partitions(self, table: str, frame: DataFrame, column: str) -> None:
        """Replace only the partitions present in the frame, so a rerun adds no duplicates."""
        (
            frame.write.format(self.format)
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy(column)
            .save(self.path(table))
        )
