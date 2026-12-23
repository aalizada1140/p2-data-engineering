import pytest

from app.windowing import (
    Window,
    aggregate_values,
    assign_window,
    is_window_closed,
    parameters_for_student_id,
    watermark_ms,
    window_closes_at_ms,
)


@pytest.mark.parametrize(
    ("student_id", "expected"),
    [
        ("999", (30, 10)),  # remainder 0
        ("1000", (60, 30)),  # remainder 1
        ("1001", (120, 60)),  # remainder 2
        ("M2026200728", (120, 60)),  # 2026200728 % 3 == 2
    ],
)
def test_student_parameters(student_id, expected):
    assert parameters_for_student_id(student_id) == expected


def test_student_id_without_digits_is_rejected():
    with pytest.raises(ValueError):
        parameters_for_student_id("M-unknown")


def test_window_assignment_is_half_open_and_epoch_anchored():
    assert assign_window(0, 120_000) == Window(0, 120_000)
    assert assign_window(119_999, 120_000) == Window(0, 120_000)
    assert assign_window(120_000, 120_000) == Window(120_000, 240_000)
    assert assign_window(120_001, 120_000) == Window(120_000, 240_000)


def test_window_assignment_rejects_bad_size():
    with pytest.raises(ValueError):
        assign_window(0, 0)


def test_watermark_is_max_event_time_minus_allowance():
    assert watermark_ms(500_000, 60_000) == 440_000
    assert watermark_ms(500_000, 0) == 500_000
    with pytest.raises(ValueError):
        watermark_ms(500_000, -1)


def test_window_closes_at_end_plus_allowed_lateness():
    window = Window(120_000, 240_000)
    assert window_closes_at_ms(window, 60_000) == 300_000
    assert is_window_closed(window, 299_999, 60_000) is False
    assert is_window_closed(window, 300_000, 60_000) is True
    assert is_window_closed(window, 300_001, 60_000) is True


def test_zero_lateness_closes_at_window_end():
    window = Window(0, 120_000)
    assert is_window_closed(window, 119_999, 0) is False
    assert is_window_closed(window, 120_000, 0) is True


def test_window_cannot_close_itself_from_its_own_event():
    # An event in [0, 120000) always has ts < 120000, so it can never make
    # max_event_ts >= 120000 + lateness.  The window stays open for its own event.
    window = assign_window(119_999, 120_000)
    assert is_window_closed(window, 119_999, 60_000) is False


def test_aggregate_values():
    aggregate = aggregate_values([1.0, 2.0, 3.0, 4.0])
    assert aggregate.event_count == 4
    assert aggregate.value_sum == pytest.approx(10.0)
    assert aggregate.value_avg == pytest.approx(2.5)


def test_aggregate_values_rejects_empty_window():
    with pytest.raises(ValueError):
        aggregate_values([])
