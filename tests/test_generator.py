import hashlib
import json
import math

import pytest

from app.config import DEFAULT_ENTITIES
from app.generator import ReplaySettings, build_replay, write_replay
from app.validation import validate_payload
from app.windowing import assign_window, is_window_closed


def make_settings(**overrides):
    values = {
        "seed": 42,
        "start_ts_ms": 1_767_225_600_000,
        "horizon_seconds": 3600,
        "entities": DEFAULT_ENTITIES,
        "events_per_entity_per_second": 1,
        "window_size_ms": 120_000,
        "allowed_lateness_ms": 60_000,
        "malformed_fraction": 0.01,
        "late_fraction": 0.05,
        "late_beyond_share": 0.5,
    }
    values.update(overrides)
    return ReplaySettings(**values)


def test_same_seed_produces_the_same_replay():
    settings = make_settings()
    first = build_replay(settings)
    second = build_replay(settings)
    assert first.records == second.records
    assert first.stats == second.stats


def test_different_seed_changes_the_stream():
    first = build_replay(make_settings(seed=42))
    second = build_replay(make_settings(seed=43))
    assert first.records != second.records


def test_default_settings_meet_fault_floors():
    settings = make_settings()
    plan = build_replay(settings)
    total = settings.horizon_seconds * len(settings.entities) * settings.events_per_entity_per_second

    assert plan.stats.total_messages == total
    assert plan.stats.malformed >= math.ceil(total * 0.01)
    assert plan.stats.late >= math.ceil(total * 0.05)
    assert plan.stats.valid_events == total - plan.stats.malformed
    assert plan.stats.late == (
        plan.stats.late_within_allowance + plan.stats.late_after_allowance
    )
    assert plan.stats.late_within_allowance > 0
    assert plan.stats.late_after_allowance > 0


def test_source_counts_equal_declared_fault_counts():
    plan = build_replay(make_settings())
    sources = [record.source for record in plan.records]
    assert sources.count("malformed") == plan.stats.malformed
    assert sources.count("late_within") == plan.stats.late_within_allowance
    assert sources.count("late_beyond") == plan.stats.late_after_allowance
    assert sources.count("normal") == (
        plan.stats.total_messages
        - plan.stats.malformed
        - plan.stats.late
    )


def test_publish_order_is_non_decreasing():
    plan = build_replay(make_settings())
    publish_times = [record.publish_at_ms for record in plan.records]
    assert publish_times == sorted(publish_times)


def test_keys_are_entity_ids():
    settings = make_settings()
    plan = build_replay(settings)
    keys = {record.key for record in plan.records}
    assert keys == set(settings.entities)


def test_message_ids_are_unique_including_malformed_events():
    plan = build_replay(make_settings())
    message_ids = [record.message_id for record in plan.records]
    assert len(message_ids) == plan.stats.total_messages
    assert len(set(message_ids)) == plan.stats.total_messages


def test_malformed_payloads_are_all_rejected():
    plan = build_replay(make_settings())
    malformed_records = [r for r in plan.records if r.source == "malformed"]
    assert malformed_records
    for record in malformed_records:
        result = validate_payload(record.payload.encode("utf-8"))
        assert not result.is_valid, record.payload


def test_generator_classification_matches_declared_counts():
    settings = make_settings()
    plan = build_replay(settings)
    max_event_ts_by_entity: dict[str, int] = {}
    malformed = 0
    valid = 0
    late_beyond = 0
    late_within = 0
    for record in plan.records:
        result = validate_payload(record.payload.encode("utf-8"))
        if not result.is_valid:
            malformed += 1
            continue
        valid += 1
        event = result.event
        previous_max = max_event_ts_by_entity.get(event.entity_id)
        new_max = (
            event.event_ts_ms
            if previous_max is None
            else max(previous_max, event.event_ts_ms)
        )
        window = assign_window(event.event_ts_ms, settings.window_size_ms)
        if is_window_closed(
            window, new_max, settings.allowed_lateness_ms
        ):
            late_beyond += 1
        elif event.event_ts_ms < new_max - settings.allowed_lateness_ms:
            late_within += 1
        max_event_ts_by_entity[event.entity_id] = new_max

    assert malformed == plan.stats.malformed
    assert valid == plan.stats.valid_events
    assert late_beyond == plan.stats.late_after_allowance
    assert late_within == plan.stats.late_within_allowance


def test_custom_fault_shares_are_configurable():
    settings = make_settings(
        seed=7,
        horizon_seconds=300,
        entities=("a", "b"),
        malformed_fraction=0.1,
        late_fraction=0.2,
    )
    plan = build_replay(settings)
    assert plan.stats.total_messages == 600
    assert plan.stats.malformed == 60
    assert plan.stats.late == 120
    assert plan.stats.late_within_allowance == 60
    assert plan.stats.late_after_allowance == 60


def test_fractions_must_leave_normal_events():
    with pytest.raises(ValueError):
        build_replay(
            make_settings(malformed_fraction=0.5, late_fraction=0.5)
        )


def test_write_replay_and_manifest(tmp_path):
    settings = make_settings()
    plan = build_replay(settings)
    replay_file = tmp_path / "replay" / "events.jsonl"
    manifest_file = tmp_path / "replay" / "manifest.json"

    manifest = write_replay(
        plan,
        settings,
        replay_file,
        manifest_file,
        "M2026200728",
    )

    lines = replay_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == plan.stats.total_messages
    first = json.loads(lines[0])
    assert set(first) == {"publish_at_ms", "message_id", "key", "payload"}
    assert isinstance(first["payload"], str)
    message_ids = [json.loads(line)["message_id"] for line in lines]
    assert len(message_ids) == len(set(message_ids))

    digest = hashlib.sha256(replay_file.read_bytes()).hexdigest()
    on_disk = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert manifest["sha256"] == digest
    assert on_disk["sha256"] == digest
    assert on_disk["student_id"] == "M2026200728"
    assert on_disk["counts"]["total_messages"] == plan.stats.total_messages
    assert on_disk["counts"]["late"] == plan.stats.late
    assert on_disk["window_size_seconds"] == 120.0
    assert on_disk["allowed_lateness_seconds"] == 60.0
