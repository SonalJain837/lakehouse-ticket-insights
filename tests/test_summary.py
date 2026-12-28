import anthropic
import httpx2

from ticket_insights.summary import ClaudeSummarizer, TemplateSummarizer, build_facts

ROWS = [
    {
        "category": name,
        "current_tickets": tickets,
        "current_median_response_minutes": 90.5,
        "current_breach_rate": now,
        "previous_breach_rate": before,
    }
    for name, tickets, now, before in [("login", 80, 0.1, 0.12), ("delivery", 60, 0.4, 0.105)]
]
FACTS = build_facts(ROWS)


def summarizer(status: int, text: str = "") -> ClaudeSummarizer:
    body = {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "test",
        "content": [{"type": "text", "text": text}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
    transport = httpx2.MockTransport(lambda _request: httpx2.Response(status, json=body))
    client = anthropic.Anthropic(
        api_key="test", max_retries=0, http_client=httpx2.Client(transport=transport)
    )
    return ClaudeSummarizer(client, "test")


def test_biggest_increase_comes_first():
    assert FACTS[0]["category"] == "delivery"
    assert "40.0%" in TemplateSummarizer().write(FACTS)
    assert "10.5%" in TemplateSummarizer().write(FACTS)


def test_summary_with_traceable_figures_is_kept():
    text = "Delivery was late on 40% of tickets, up from 10.5%."
    assert summarizer(200, text).write(FACTS) == text


def test_summary_with_invented_figures_is_replaced():
    result = summarizer(200, "Delivery got 281% worse.").write(FACTS)
    assert result == TemplateSummarizer().write(FACTS)


def test_api_failure_still_gives_a_summary():
    assert summarizer(500).write(FACTS) == TemplateSummarizer().write(FACTS)


def test_missing_rates_and_empty_weeks_are_handled():
    row = ROWS[0] | {"current_breach_rate": None, "previous_breach_rate": None}
    assert "No category" in TemplateSummarizer().write(build_facts([row]))
    assert TemplateSummarizer().write([]) == "There were no tickets in this period."
