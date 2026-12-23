import json

import pandas as pd
import pytest

from app.generator import ReplaySettings, build_replay, write_replay
from app.verify import (
    DbState,
    compare_states,
    compute_expected,
    load_replay,
    parse_valid_event,
)

START = 1_767_225_600_000  # 2026-01-01T00:00:00Z, aligned to 120 s windows
WINDOW_MS = 120_000
LATENESS_MS = 60_000


def payload(event_id, event_ts_ms, value, entity_id="sensor-001"):
    return json.dumps(
        {
            "event_id": event_id,
            "entity_id": entity_id,
            "event_ts": event_ts_ms,
            "value": value,
        },
        separators=(",", ":"),
    )


def replay_frame(payloads):
    return pd.DataFrame(
        [
            {"publish_at_ms": index, "key": "sensor-001", "payload": text}
            for index, text in enumerate(payloads)
        ]
    )


def test_expected_state_handles_out_of_order_within_allowance_and_late():
    frame = replay_frame(
        [
            payload("e1", START, 1.0),
            payload("e3", START + 170_000, 10.0),
            # Late by watermark (watermark = 110 s) but window [0, 120 s) is
            # still open because max_event_ts (170 s) < 120 s + 60 s.
            payload("e2", START + 50_000, 3.0),
            payload("e4", START + 250_000, 5.0),
            # Window [0, 120 s) is closed now: max_event_ts (250 s) >= 180 s.
            payload("e5", START + 100_000, 7.0),
            "not json",
        ]
    )
    expected = compute_expected(frame, WINDOW_MS, LATENESS_MS)

    assert expected.total_rows == 6
    assert expected.valid_rows == 5
    assert expected.malformed_rows == 1
    assert expected.late_event_ids == frozenset({"e5"})

    windows = expected.windows.set_index(["entity_id", "window_start_ms"])
    first = windows.loc[("sensor-001", START)]
    assert first["event_count"] == 2
    assert first["value_sum"] == pytest.approx(4.0)
    assert first["value_avg"] == pytest.approx(2.0)

    second = windows.loc[("sensor-001", START + 120_000)]
    assert second["event_count"] == 1
    assert second["value_avg"] == pytest.approx(10.0)

    third = windows.loc[("sensor-001", START + 240_000)]
    assert third["event_count"] == 1
    assert third["value_avg"] == pytest.approx(5.0)
    assert len(expected.windows) == 3


def test_closure_is_at_end_plus_allowance_exactly():
    frame = replay_frame(
        [
            payload("e1", START, 1.0),
            payload("e2", START + 180_000, 2.0),
            payload("e3", START + 60_000, 3.0),
        ]
    )
    expected = compute_expected(frame, WINDOW_MS, LATENESS_MS)
    assert expected.late_event_ids == frozenset({"e3"})
    windows = expected.windows.set_index(["entity_id", "window_start_ms"])
    assert windows.loc[("sensor-001", START)]["event_count"] == 1
    assert windows.loc[("sensor-001", START + 120_000)]["event_count"] == 1


def test_duplicate_event_id_is_ignored_once():
    frame = replay_frame(
        [
            payload("e1", START, 1.0),
            payload("e1", START, 1.0),
        ]
    )
    expected = compute_expected(frame, WINDOW_MS, LATENESS_MS)
    assert expected.malformed_rows == 0
    assert len(expected.windows) == 1
    assert expected.windows.iloc[0]["event_count"] == 1


def test_parse_valid_event_rejects_bad_payloads():
    assert parse_valid_event("not json") is None
    assert parse_valid_event(None) is None
    assert parse_valid_event("[]") is None
    assert parse_valid_event(
        '{"event_id":"e","entity_id":"x","event_ts":1,"value":NaN}'
    ) is None
    assert parse_valid_event(
        '{"event_id":"e","entity_id":"x","event_ts":true,"value":1}'
    ) is None
    assert parse_valid_event(
        '{"event_id":"e","entity_id":"","event_ts":1767225600000,"value":1}'
    ) is None
    parsed = parse_valid_event(payload("e", START, 2.5))
    assert parsed == ("e", "sensor-001", START, 2.5)


def test_compare_states_accepts_matching_state():
    expected = compute_expected(
        replay_frame(
            [
                payload("e1", START, 1.0),
                payload("e2", START + 170_000, 2.0),
                "not json",
            ]
        ),
        WINDOW_MS,
        LATENESS_MS,
    )
    actual = DbState(
        windows=expected.windows.copy(),
        late_event_ids=expected.late_event_ids,
        dead_letter_payloads=expected.dead_letter_payloads,
    )
    assert compare_states(expected, actual) == []


def test_compare_states_reports_a_tampered_window_and_missing_late_event():
    expected = compute_expected(
        replay_frame(
            [
                payload("e1", START, 1.0),
                payload("e2", START + 190_000, 2.0),
                payload("e3", START + 10_000, 3.0),
            ]
        ),
        WINDOW_MS,
        LATENESS_MS,
    )
    tampered = expected.windows.copy()
    tampered.loc[0, "event_count"] = 99
    tampered.loc[0, "value_avg"] = 99.0
    actual = DbState(
        windows=tampered,
        late_event_ids=frozenset(),
        dead_letter_payloads=(),
    )
    failures = compare_states(expected, actual)
    assert any("count 99" in failure for failure in failures)
    assert any("value_avg" in failure for failure in failures)
    assert any("expected late events are missing" in failure for failure in failures)


def test_compare_states_reports_dead_letter_mismatch():
    expected = compute_expected(
        replay_frame([payload("e1", START, 1.0), "not json"]),
        WINDOW_MS,
        LATENESS_MS,
    )
    actual = DbState(
        windows=expected.windows.copy(),
        late_event_ids=frozenset(),
        dead_letter_payloads=(),
    )
    failures = compare_states(expected, actual)
    assert any("dead_letters payloads differ" in failure for failure in failures)


def test_expected_state_from_generated_replay_file(tmp_path):
    settings = ReplaySettings(
        seed=42,
        start_ts_ms=1_767_225_600_000,
        horizon_seconds=300,
        entities=("sensor-001", "sensor-002"),
        events_per_entity_per_second=1,
        window_size_ms=WINDOW_MS,
        allowed_lateness_ms=LATENESS_MS,
        malformed_fraction=0.01,
        late_fraction=0.05,
        late_beyond_share=0.5,
    )
    plan = build_replay(settings)
    replay_file = tmp_path / "events.jsonl"
    manifest_file = tmp_path / "manifest.json"
    write_replay(
        plan,
        settings,
        replay_file,
        manifest_file,
        "M2026200728",
    )

    frame = load_replay(replay_file)
    expected = compute_expected(frame, WINDOW_MS, LATENESS_MS)
    assert len(frame) == plan.stats.total_messages
    assert expected.malformed_rows == plan.stats.malformed
    assert len(expected.late_event_ids) == plan.stats.late_after_allowance
    assert not expected.windows.empty
