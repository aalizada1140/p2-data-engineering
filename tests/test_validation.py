import json

from app.validation import validate_payload


def valid_document(**overrides):
    document = {
        "event_id": "evt-1",
        "entity_id": "sensor-001",
        "event_ts": 1_767_225_600_000,
        "value": 42.5,
    }
    document.update(overrides)
    return document


def test_valid_payload_is_parsed():
    result = validate_payload(
        json.dumps(valid_document(), separators=(",", ":")).encode()
    )
    assert result.is_valid
    assert result.reasons == ()
    assert result.event is not None
    assert result.event.event_id == "evt-1"
    assert result.event.entity_id == "sensor-001"
    assert result.event.event_ts_ms == 1_767_225_600_000
    assert result.event.value == 42.5


def test_extra_fields_are_ignored():
    document = valid_document(extra="field")
    result = validate_payload(json.dumps(document).encode())
    assert result.is_valid


def test_invalid_json_is_rejected():
    result = validate_payload(b'{"event_id": "evt-1"')
    assert not result.is_valid
    assert result.reasons == ("invalid_json",)


def test_not_an_object_is_rejected():
    result = validate_payload(b"[1, 2, 3]")
    assert not result.is_valid
    assert result.reasons == ("not_a_json_object",)


def test_invalid_utf8_is_rejected():
    result = validate_payload(b"\xff\xfe\x00")
    assert not result.is_valid
    assert result.reasons == ("invalid_utf8",)


def test_missing_fields_are_all_reported():
    result = validate_payload(b"{}")
    assert not result.is_valid
    assert result.reasons == (
        "missing_event_id",
        "missing_entity_id",
        "missing_event_ts",
        "missing_value",
    )


def test_wrong_types_are_rejected():
    payload = json.dumps(
        valid_document(value="not-a-number", event_ts="1700000000000")
    ).encode()
    result = validate_payload(payload)
    assert not result.is_valid
    assert result.reasons == ("invalid_event_ts", "invalid_value")


def test_boolean_is_not_a_number():
    result = validate_payload(json.dumps(valid_document(value=True)).encode())
    assert not result.is_valid
    assert result.reasons == ("invalid_value",)

    result = validate_payload(json.dumps(valid_document(event_ts=True)).encode())
    assert not result.is_valid
    assert "invalid_event_ts" in result.reasons


def test_nan_and_infinity_are_rejected():
    nan_payload = b'{"event_id":"e","entity_id":"x","event_ts":1767225600000,"value":NaN}'
    result = validate_payload(nan_payload)
    assert not result.is_valid
    assert result.reasons == ("non_finite_value",)

    infinity_payload = (
        b'{"event_id":"e","entity_id":"x","event_ts":1767225600000,"value":Infinity}'
    )
    result = validate_payload(infinity_payload)
    assert not result.is_valid
    assert result.reasons == ("non_finite_value",)


def test_empty_ids_are_rejected():
    result = validate_payload(
        json.dumps(valid_document(event_id="", entity_id="")).encode()
    )
    assert not result.is_valid
    assert result.reasons == ("invalid_event_id", "invalid_entity_id")


def test_ids_longer_than_limit_are_rejected():
    result = validate_payload(
        json.dumps(valid_document(event_id="x" * 129)).encode()
    )
    assert not result.is_valid
    assert result.reasons == ("invalid_event_id",)


def test_timestamp_outside_sanity_range_is_rejected():
    result = validate_payload(
        json.dumps(valid_document(event_ts=-1)).encode()
    )
    assert not result.is_valid
    assert result.reasons == ("event_ts_out_of_range",)
