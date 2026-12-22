import random
from datetime import datetime, timezone

from generator.model import FIELDS, iso, new_txn, next_balance, parse_iso


def test_balance_never_goes_negative():
    balances = {"C1": 20_000_000}
    old, new = next_balance(balances, "C1", 15_000_000, rng=random.Random(0))
    assert old == 20_000_000
    assert new == 5_000_000
    assert balances["C1"] == new


def test_balance_is_topped_up_when_low():
    balances = {"C1": 100}
    old, new = next_balance(balances, "C1", 2_000_000, rng=random.Random(0))
    assert old >= 5_000_000
    assert new == old - 2_000_000


def test_large_swipe_tops_up_instead_of_overdrafting():
    # A 9M swipe on a 1M card must top up first, not clamp a hidden overdraft
    # to zero (that produced new_balance == 0 on a card that "overspent").
    balances = {"C1": 1_000_000}
    old, new = next_balance(balances, "C1", 9_000_000, rng=random.Random(0))
    assert old >= 9_000_000
    assert new == old - 9_000_000
    assert new >= 0


def test_txn_carries_the_ground_truth_label():
    txn = new_txn("CARD_000001", 1_000, 0, label=1,
                  old_balance=10_000_000, new_balance=9_999_000)
    assert txn["is_fraud_label"] == 1
    assert txn["old_balance"] == 10_000_000
    assert txn["new_balance"] == 9_999_000


def test_txn_schema_is_stable():
    txn = new_txn("CARD_000001", 1_000, 0, label=0,
                  old_balance=10_000_000, new_balance=9_999_000)
    assert set(txn) == set(FIELDS)


def test_fields_are_the_single_source_of_transaction_shape():
    # lake_writer derives its Parquet schema from FIELDS; changing this order
    # or set must be deliberate and touch that type map too.
    assert FIELDS == (
        "transaction_id", "account_id", "card_id", "amount", "currency",
        "merchant_id", "merchant_category", "channel", "country", "city",
        "latitude", "longitude", "device_id", "ip_address", "old_balance",
        "new_balance", "transaction_time", "ingested_at", "is_fraud_label",
    )


def test_parse_iso_reads_z_suffix_as_utc():
    assert parse_iso("2026-12-19T12:34:56.789000Z") == datetime(
        2026, 12, 19, 12, 34, 56, 789000, tzinfo=timezone.utc
    )


def test_parse_iso_roundtrips_iso_output():
    ms = 1_700_000_000_123
    assert parse_iso(iso(ms)) == datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def test_parse_iso_returns_none_for_none():
    assert parse_iso(None) is None
