from datetime import datetime, timedelta, timezone

from scripts.audit import _scan_bounds


def test_scan_bounds_are_loose_superset_of_window():
    start = datetime(2026, 12, 18, 16, 0, 0, 500000, tzinfo=timezone.utc)
    end = start + timedelta(hours=24)
    lo, hi = _scan_bounds(start, end)
    # Python's isoformat() omits '.000000', so compare both shapes.
    inside = [
        "2026-12-18T16:00:00Z",
        "2026-12-18T16:00:00.499999Z",
        "2026-12-18T16:00:00.500000Z",
        "2026-12-18T16:00:00.500001Z",
        "2026-12-19T16:00:00Z",
        "2026-12-19T16:00:00.499999Z",
    ]
    outside = [
        "2026-12-18T15:59:59.999999Z",
        "2026-12-18T15:59:59Z",
        "2026-12-19T16:00:01Z",
        "2026-12-19T16:00:02.000001Z",
        "2026-12-20T00:00:00Z",
    ]
    assert all(lo <= s < hi for s in inside)
    assert all(not (lo <= s < hi) for s in outside)
