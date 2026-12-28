from datetime import date
from html import escape

STYLE = """
:root { font: 16px/1.5 system-ui, sans-serif; color: #0b0b0b; background: #fcfcfb; }
body { max-width: 860px; margin: 48px auto; padding: 0 24px; }
h1 { font-size: 1.75rem; line-height: 1.2; margin: 0; }
h2 { font-size: 1.125rem; margin: 40px 0 12px; }
.muted { color: #52514e; margin: 4px 0 0; }
.summary { font-size: 1.1875rem; max-width: 62ch; margin: 24px 0 0; }
.row { display: grid; grid-template-columns: 90px 1fr; align-items: center; gap: 12px; height: 34px; }
.track { display: flex; align-items: center; gap: 8px; border-left: 1px solid #c3c2b7; }
.bar { height: 18px; border-radius: 0 4px 4px 0; background: #2a78d6; flex-shrink: 0; }
table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
th, td { padding: 8px 0; border-bottom: 1px solid #e1e0d9; text-align: right; }
th { color: #52514e; font-weight: 500; font-size: 0.875rem; }
th:first-child, td:first-child { text-align: left; }
"""


def _show(value: float | None, suffix: str = "") -> str:
    return "n/a" if value is None else f"{value:,}{suffix}"


def render(facts: list[dict], summary: str, week_end: date, quarantined: int) -> str:
    largest = max((fact["late_percent"] or 0 for fact in facts), default=0) or 1
    by_rate = sorted(facts, key=lambda fact: fact["late_percent"] or 0, reverse=True)
    bars = "".join(
        f'<div class="row"><span>{escape(f["category"].capitalize())}</span>'
        f'<div class="track"><div class="bar" style="width:{(f["late_percent"] or 0) / largest * 85:.1f}%">'
        f"</div><span>{_show(f['late_percent'], '%')}</span></div></div>"
        for f in by_rate
    )
    rows = "".join(
        f"<tr><td>{escape(f['category'].capitalize())}</td><td>{_show(f['tickets'])}</td>"
        f"<td>{_show(f['median_response_minutes'])}</td><td>{_show(f['late_percent'], '%')}</td>"
        f"<td>{_show(f['late_percent_previous_week'], '%')}</td></tr>"
        for f in by_rate
    )
    return f"""<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Support summary, week ending {week_end}</title><style>{STYLE}</style></head>
<body>
<h1>Weekly support summary</h1>
<p class="muted">Week ending {week_end:%d %B %Y}. {quarantined:,} rows failed quality checks and are not counted.</p>
<p class="summary">{escape(summary)}</p>
<h2>Share of answered tickets that were late, this week</h2>
{bars}
<h2>Details</h2>
<table><thead><tr><th>Category</th><th>Tickets</th><th>Median minutes to reply</th>
<th>Late</th><th>Late, week before</th></tr></thead><tbody>{rows}</tbody></table>
</body></html>
"""
