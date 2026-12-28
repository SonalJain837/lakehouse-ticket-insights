from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

SLA_MINUTES = {"low": 1440, "medium": 480, "high": 120, "urgent": 30}
CATEGORIES = ["billing", "delivery", "login", "product", "other"]
TIMESTAMPS = ["created_at", "first_response_at", "updated_at"]
FIELDS = ["ticket_id", "category", "priority", *TIMESTAMPS]

# customer_email is left out on purpose. Nothing downstream needs it.
RAW_SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FIELDS])


def _problems() -> F.Column:
    """List every rule a row breaks, so one look at the quarantine explains it."""
    checks = {
        "invalid_json": F.col("record").isNull()
        | F.forall(
            F.array(*[F.col(f"record.{name}") for name in FIELDS]), lambda value: value.isNull()
        ),
        "missing_ticket_id": F.coalesce(F.trim("record.ticket_id"), F.lit("")) == "",
        "unknown_category": ~F.coalesce(F.col("category").isin(CATEGORIES), F.lit(False)),
        "unknown_priority": ~F.coalesce(F.col("priority").isin(list(SLA_MINUTES)), F.lit(False)),
        "invalid_created_at": F.col("created_at").isNull(),
        "invalid_updated_at": F.col("updated_at").isNull(),
        "invalid_first_response_at": F.col("record.first_response_at").isNotNull()
        & F.col("first_response_at").isNull(),
        "response_before_creation": F.coalesce(
            F.col("first_response_at") < F.col("created_at"), F.lit(False)
        ),
    }
    return F.filter(
        F.array(*[F.when(check, F.lit(name)) for name, check in checks.items()]),
        lambda name: name.isNotNull(),
    )


def split_bronze(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (clean tickets, quarantined rows with reasons)."""
    parsed = bronze.withColumn("record", F.from_json("raw", RAW_SCHEMA))
    for name in ("category", "priority"):
        parsed = parsed.withColumn(name, F.lower(F.trim(f"record.{name}")))
    for name in TIMESTAMPS:
        parsed = parsed.withColumn(name, F.try_to_timestamp(F.col(f"record.{name}")))
    checked = parsed.withColumn("problems", _problems())

    quarantine = checked.where(F.size("problems") > 0).select(
        "batch_date", "source_file", "raw", "problems"
    )

    latest = Window.partitionBy("ticket_id").orderBy(
        F.desc("updated_at"), F.desc("batch_date"), F.desc("raw")
    )
    sla = F.create_map(*[F.lit(x) for pair in SLA_MINUTES.items() for x in pair])
    tickets = (
        checked.where(F.size("problems") == 0)
        .withColumn("ticket_id", F.trim("record.ticket_id"))
        .withColumn("position", F.row_number().over(latest))
        .where("position = 1")
        .withColumn(
            "response_minutes",
            F.timestamp_diff("SECOND", F.col("created_at"), F.col("first_response_at")) / 60,
        )
        .withColumn("sla_minutes", sla[F.col("priority")])
        .select(
            "ticket_id",
            "category",
            "priority",
            "created_at",
            F.to_date("created_at").alias("created_date"),
            "first_response_at",
            "response_minutes",
            # Unanswered tickets stay null: neither met nor missed yet.
            (F.col("response_minutes") > F.col("sla_minutes")).alias("sla_breached"),
        )
    )
    return tickets, quarantine
