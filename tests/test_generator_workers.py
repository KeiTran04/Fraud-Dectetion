from generator.model import resolve_workers, split_cards


def test_auto_workers_one_per_500_tps_and_at_least_one():
    assert resolve_workers(0, 500, 100_000) == 1
    assert resolve_workers(0, 501, 100_000) == 2
    assert resolve_workers(0, 2000, 1_000_000) == 4
    assert resolve_workers(0, 1, 100) == 1


def test_worker_override_is_capped_by_card_count():
    assert resolve_workers(3, 500, 100) == 3
    assert resolve_workers(5, 500, 2) == 2
    assert resolve_workers(-1, 500, 100) == 1
    assert resolve_workers(4, 2000, 0) == 1


def test_cards_are_partitioned_without_overlap():
    cards = [f"CARD_{i:06d}" for i in range(10)]
    parts = [split_cards(cards, wid, 3) for wid in range(3)]
    assert parts == [
        ["CARD_000000", "CARD_000003", "CARD_000006", "CARD_000009"],
        ["CARD_000001", "CARD_000004", "CARD_000007"],
        ["CARD_000002", "CARD_000005", "CARD_000008"],
    ]
    assert sorted(c for part in parts for c in part) == cards
