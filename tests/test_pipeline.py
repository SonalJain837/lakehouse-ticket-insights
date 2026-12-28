import json
from datetime import date

import pytest
from pyspark.sql import functions as F

from ticket_insights import silver
from ticket_insights.generate import write_exports
from ticket_insights.job import QualityGateError, run
from ticket_insights.storage import Storage
from ticket_insights.summary import TemplateSummarizer

END = date(2026, 3, 14)
GOOD = {
    "ticket_id": "1",
    "category": "Billing ",
    "priority": "high",
    "created_at": "2026-03-14T10:00:00",
    "first_response_at": "2026-03-14T12:00:01",
    "updated_at": "2026-03-14T12:00:01",
    "customer_email": "someone@example.com",
}


def split(spark, *rows):
    raw = [(row if isinstance(row, str) else json.dumps(row), "f.json", END) for row in rows]
    return silver.split_bronze(
        spark.createDataFrame(raw, "raw string, source_file string, batch_date date")
    )


def test_ticket_is_cleaned_and_measured(spark):
    ticket = split(spark, GOOD)[0].first()
    assert ticket.category == "billing"
    assert ticket.response_minutes == pytest.approx(120 + 1 / 60)
    assert ticket.sla_breached is True
    assert "customer_email" not in ticket.asDict()


def test_unanswered_ticket_is_neither_met_nor_missed(spark):
    ticket = split(spark, GOOD | {"first_response_at": None})[0].first()
    assert ticket.sla_breached is None


@pytest.mark.parametrize(
    ("row", "problem"),
    [
        ("{not json", "invalid_json"),
        (GOOD | {"ticket_id": " "}, "missing_ticket_id"),
        (GOOD | {"priority": "asap"}, "unknown_priority"),
        (GOOD | {"category": None}, "unknown_category"),
        (GOOD | {"created_at": "yesterday"}, "invalid_created_at"),
        (GOOD | {"first_response_at": "soon"}, "invalid_first_response_at"),
        (GOOD | {"first_response_at": "2026-03-01T00:00:00"}, "response_before_creation"),
    ],
)
def test_bad_rows_are_quarantined_with_a_reason(spark, row, problem):
    tickets, quarantine = split(spark, row)
    assert tickets.count() == 0
    assert problem in quarantine.first().problems


def test_latest_version_of_a_ticket_wins(spark):
    newer = GOOD | {"category": "login", "updated_at": "2026-03-14T18:00:00"}
    tickets = split(spark, newer, GOOD)[0].collect()
    assert [t.category for t in tickets] == ["login"]


def test_pipeline_is_repeatable(spark, table_format, tmp_path):
    exports = tmp_path / "exports"
    write_exports(exports, END, days=14, per_day=40)
    storage = Storage(spark, str(tmp_path / "lake"), table_format)
    first = run(storage, str(exports), END, TemplateSummarizer())
    counts = {t: storage.read(t).count() for t in ("bronze_tickets", "silver_tickets")}
    second = run(storage, str(exports), END, TemplateSummarizer())

    # 14 files with 40 tickets, four defect rows and one line that is not JSON.
    assert counts == {"bronze_tickets": 14 * 45, "silver_tickets": 14 * 40}
    assert storage.read("bronze_tickets").count() == counts["bronze_tickets"]
    assert storage.read("quarantine_tickets").count() == 14 * 4
    assert first == second
    assert "Delivery needs attention" in first
    daily = storage.read("gold_daily_metrics").agg(F.sum("tickets")).first()[0]
    assert daily == 14 * 40


def test_new_file_keeps_earlier_history(spark, table_format, tmp_path):
    storage = Storage(spark, str(tmp_path / "lake"), table_format)
    for name, end in (("a", date(2026, 3, 13)), ("b", END)):
        write_exports(tmp_path / name, end, days=1, per_day=60)
        run(storage, str(tmp_path / name), end, TemplateSummarizer())
    assert storage.read("silver_tickets").count() == 120


def test_mostly_broken_export_does_not_replace_good_tables(spark, table_format, tmp_path):
    storage = Storage(spark, str(tmp_path / "lake"), table_format)
    good, bad = tmp_path / "good", tmp_path / "bad"
    write_exports(good, END, days=1, per_day=60)
    run(storage, str(good), END, TemplateSummarizer())
    bad.mkdir()
    (bad / "tickets_2026-03-15.json").write_text("broken\n" * 50)
    with pytest.raises(QualityGateError):
        run(storage, str(bad), END, TemplateSummarizer())
    assert storage.read("silver_tickets").count() == 60
