from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _metrics() -> list[F.Column]:
    return [
        F.count("*").alias("tickets"),
        F.count("response_minutes").alias("answered"),
        F.round(F.expr("percentile(response_minutes, 0.5)"), 1).alias("median_response_minutes"),
        F.round(F.avg(F.col("sla_breached").cast("double")), 4).alias("breach_rate"),
    ]


def daily_metrics(tickets: DataFrame) -> DataFrame:
    return tickets.groupBy("created_date", "category").agg(*_metrics())


def weekly_comparison(tickets: DataFrame, week_end: date) -> DataFrame:
    """Compare the seven days ending on week_end with the seven days before."""
    age = F.date_diff(F.lit(week_end), F.col("created_date"))
    weekly = (
        tickets.where(age.between(0, 13))
        .withColumn("period", F.when(age < 7, "current").otherwise("previous"))
        .groupBy("category", "period")
        .agg(*_metrics())
    )
    columns = ["tickets", "median_response_minutes", "breach_rate"]

    def side(period: str) -> DataFrame:
        return weekly.where(F.col("period") == period).select(
            "category", *[F.col(name).alias(f"{period}_{name}") for name in columns]
        )

    return (
        side("current")
        .join(side("previous"), "category", "full")
        .fillna(0, ["current_tickets", "previous_tickets"])
        .withColumn("week_end", F.lit(week_end))
        .withColumn(
            "breach_change",
            F.round(F.col("current_breach_rate") - F.col("previous_breach_rate"), 4),
        )
    )
