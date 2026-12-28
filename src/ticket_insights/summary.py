import json
import re
from typing import Protocol

import anthropic

NUMBER = re.compile(r"\d+(?:\.\d+)?")

SYSTEM_PROMPT = """Write a weekly support summary for a team lead.

- Use only the figures in the JSON, written exactly as given. Do not calculate new ones.
- Start with the change that most needs attention.
- Two to four short sentences, no headings, no lists.
- Do not suggest causes, because the data does not show them."""


class Summarizer(Protocol):
    def write(self, facts: list[dict]) -> str: ...


def build_facts(rows: list[dict]) -> list[dict]:
    """Turn weekly rows into the only figures a summary may use. No customer data."""

    def percent(value: float | None) -> float | None:
        return None if value is None else round(value * 100, 1)

    facts = [
        {
            "category": row["category"],
            "tickets": row["current_tickets"],
            "median_response_minutes": row["current_median_response_minutes"],
            "late_percent": percent(row["current_breach_rate"]),
            "late_percent_previous_week": percent(row["previous_breach_rate"]),
        }
        for row in rows
    ]

    def change(fact: dict) -> float:
        current, previous = fact["late_percent"], fact["late_percent_previous_week"]
        return 0.0 if current is None or previous is None else current - previous

    return sorted(facts, key=change, reverse=True)


def unsupported_numbers(text: str, facts: list[dict]) -> set[str]:
    """Numbers in the text that do not appear in the facts."""
    allowed = {
        float(value) for fact in facts for value in fact.values() if isinstance(value, (int, float))
    }
    return {n for n in NUMBER.findall(text.replace(",", "")) if float(n) not in allowed}


class TemplateSummarizer:
    def write(self, facts: list[dict]) -> str:
        if not facts:
            return "There were no tickets in this period."
        sentences = []
        top = facts[0]
        now, before = top["late_percent"], top["late_percent_previous_week"]
        if now is not None and before is not None and now > before:
            sentences.append(
                f"{top['category'].capitalize()} needs attention: {now}% of answered tickets "
                f"were late, up from {before}% the week before."
            )
        else:
            sentences.append("No category had more late replies than the week before.")
        busiest = max(facts, key=lambda fact: fact["tickets"])
        sentences.append(
            f"{busiest['category'].capitalize()} had the most tickets, with {busiest['tickets']}."
        )
        return " ".join(sentences)


class ClaudeSummarizer:
    """Uses Claude, and falls back to the template if a figure cannot be traced."""

    def __init__(self, client: anthropic.Anthropic, model: str) -> None:
        self._client = client
        self._model = model
        self._fallback = TemplateSummarizer()

    def write(self, facts: list[dict]) -> str:
        if not facts:
            return self._fallback.write(facts)
        try:
            message = self._client.messages.create(
                model=self._model,
                max_tokens=400,
                system=SYSTEM_PROMPT,
                messages=[{"role": "user", "content": json.dumps(facts)}],
            )
        except anthropic.APIError as error:
            # The metrics are already saved. A summary is not worth failing the job for.
            print(f"Claude is unavailable, using the template: {type(error).__name__}")
            return self._fallback.write(facts)
        text = "".join(block.text for block in message.content if block.type == "text").strip()
        invented = unsupported_numbers(text, facts)
        if not text or invented:
            print(f"Rejected the generated summary. Untraceable figures: {sorted(invented)}")
            return self._fallback.write(facts)
        return text
