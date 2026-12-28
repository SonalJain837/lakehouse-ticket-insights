"""Create fictional ticket exports, including the kinds of bad rows real exports have."""

import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

CATEGORIES = {"billing": 0.30, "delivery": 0.25, "login": 0.20, "product": 0.15, "other": 0.10}
PRIORITIES = ["low", "medium", "high", "urgent"]
TYPICAL_MINUTES = {"low": 700, "medium": 260, "high": 70, "urgent": 22}


def generate_day(day: date, count: int, seed: int = 7, slow_category: str | None = None) -> list:
    rng = random.Random(f"{seed}-{day.isoformat()}")
    rows = []
    for index in range(count):
        created = datetime(day.year, day.month, day.day) + timedelta(seconds=rng.randrange(80_000))
        category = rng.choices(list(CATEGORIES), CATEGORIES.values())[0]
        priority = rng.choices(PRIORITIES, [3, 4, 2, 1])[0]
        minutes = TYPICAL_MINUTES[priority] * rng.lognormvariate(0, 0.6)
        if category == slow_category:
            minutes *= 2.5
        rows.append(
            {
                "ticket_id": f"{day:%Y%m%d}-{index:04d}",
                "category": category,
                "priority": priority,
                "created_at": created.isoformat(),
                "first_response_at": (created + timedelta(minutes=minutes)).isoformat(),
                "updated_at": (created + timedelta(minutes=minutes + 5)).isoformat(),
                "customer_email": f"customer{rng.randrange(500)}@example.com",
            }
        )
    # Defects: a resent row, a missing id, an unknown priority, and a reply before creation.
    rows.append(rows[0] | {"category": "other", "updated_at": f"{day.isoformat()}T23:59:59"})
    rows.append(rows[1] | {"ticket_id": None})
    rows.append(rows[2] | {"ticket_id": f"{day:%Y%m%d}-bad1", "priority": "asap"})
    rows.append(
        rows[3] | {"ticket_id": f"{day:%Y%m%d}-bad2", "first_response_at": "2020-01-01T00:00:00"}
    )
    return rows


def write_exports(folder: Path, end: date, days: int = 14, per_day: int = 120) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for offset in range(days):
        day = end - timedelta(days=days - 1 - offset)
        # Delivery replies slow down in the latest week, which the report should notice.
        rows = generate_day(day, per_day, slow_category="delivery" if offset >= days - 7 else None)
        lines = [json.dumps(row) for row in rows] + ["{not json"]
        (folder / f"tickets_{day.isoformat()}.json").write_text("\n".join(lines) + "\n")
