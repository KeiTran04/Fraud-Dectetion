import random

from generator.model import FIELDS, new_txn, next_balance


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


def test_new_balance_is_clamped_at_zero():
    balances = {"C1": 1_000_000}
    _, new = next_balance(balances, "C1", 9_000_000, rng=random.Random(0))
    assert new == 0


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
