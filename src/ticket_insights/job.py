import argparse
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import anthropic
from pyspark.sql import SparkSession

from . import bronze, gold, report, silver
from .generate import write_exports
from .storage import Storage
from .summary import ClaudeSummarizer, Summarizer, TemplateSummarizer, build_facts


class QualityGateError(RuntimeError):
    pass


def run(
    storage: Storage,
    exports: str,
    week_end: date,
    summarizer: Summarizer,
    max_quarantine_rate: float = 0.1,
) -> str:
    """Run every layer and return the HTML report."""
    storage.replace_partitions(
        "bronze_tickets", bronze.read_exports(storage.spark, exports), "batch_date"
    )

    source = storage.read("bronze_tickets")
    tickets, quarantine = silver.split_bronze(source)
    storage.overwrite("quarantine_tickets", quarantine)
    total = source.count()
    quarantined = storage.read("quarantine_tickets").count()
    # Stop before replacing good tables when an export is mostly broken.
    if total == 0 or quarantined / total > max_quarantine_rate:
        raise QualityGateError(f"{quarantined} of {total} rows failed quality checks")
    storage.overwrite("silver_tickets", tickets)

    clean = storage.read("silver_tickets")
    storage.overwrite("gold_daily_metrics", gold.daily_metrics(clean))
    storage.overwrite("gold_weekly_comparison", gold.weekly_comparison(clean, week_end))

    weekly = storage.read("gold_weekly_comparison").orderBy("category").collect()
    facts = build_facts([row.asDict() for row in weekly])
    return report.render(facts, summarizer.write(facts), week_end, quarantined)


def get_spark(table_format: str) -> SparkSession:
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("ticket-insights")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config(
                "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
            ).config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
    return builder.getOrCreate()


def build_summarizer(model: str) -> Summarizer:
    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        return TemplateSummarizer()
    return ClaudeSummarizer(anthropic.Anthropic(api_key=api_key, timeout=60), model)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build ticket metrics and a weekly report")
    parser.add_argument("--exports", default="data/exports")
    parser.add_argument("--output", default="data/lakehouse")
    parser.add_argument("--report", default="data/report.html")
    parser.add_argument("--format", choices=["delta", "parquet"], default="delta")
    parser.add_argument("--week-end", type=date.fromisoformat)
    parser.add_argument("--model", default="claude-sonnet-5-6")
    parser.add_argument("--demo", action="store_true", help="Create fictional exports first")
    args = parser.parse_args()

    # The last complete day, so that a partial day never looks like a quiet one.
    week_end = args.week_end or datetime.now(UTC).date() - timedelta(days=1)
    if args.demo:
        write_exports(Path(args.exports), week_end)

    storage = Storage(get_spark(args.format), args.output, args.format)
    html = run(storage, args.exports, week_end, build_summarizer(args.model))
    target = Path(args.report)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(html, encoding="utf-8")
    print(f"Report written to {target}")


if __name__ == "__main__":
    main()
