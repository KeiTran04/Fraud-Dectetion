"""Transaction shape and per-card balance. Stdlib only, so it is testable.

Balances were a fixed 20M before; new_balance could go negative. Any audit or
Phase-A feature built on balances read garbage. `next_balance` now carries a
per-card balance and tops a card up before a swipe it cannot cover, so the
balance never goes negative and never hides an overdraft as a clamped zero.
"""
import math
import random
from datetime import datetime, timezone

CITIES = [("Ho Chi Minh", 10.7769, 106.7009), ("Ha Noi", 21.0278, 105.8342),
          ("Da Nang", 16.0544, 108.2022), ("Can Tho", 10.0452, 105.7469)]
CATEGORIES = ["online_retail", "pos", "atm", "transfer"]
CHANNELS = ["POS", "ATM", "Online"]

FIELDS = (
    "transaction_id", "account_id", "card_id", "amount", "currency",
    "merchant_id", "merchant_category", "channel", "country", "city",
    "latitude", "longitude", "device_id", "ip_address", "old_balance",
    "new_balance", "transaction_time", "ingested_at", "is_fraud_label",
)


def resolve_workers(requested, tps, cards):
    """0 = auto: one worker per 500 TPS, clamped to [1, cards]."""
    cards = max(1, int(cards))
    if requested and requested > 0:
        workers = int(requested)
    else:
        workers = math.ceil(max(tps, 1) / 500)
    return max(1, min(cards, workers))


def split_cards(cards, wid, workers):
    """Disjoint card slices: each card has exactly one owner worker."""
    return cards[wid::workers]


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso(value):
    """ISO-8601 UTC string ('Z' or '+00:00') -> aware datetime, or None."""
    if value is None:
        return None
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def next_balance(balances, card_id, amount, rng=random):
    """old/new balance for one swipe. A card that cannot cover the swipe is
    topped up first, so it never overdrafts and never hides an overdraft as a
    clamped zero (a 9M swipe on a 1M card used to read new_balance == 0)."""
    old = balances.get(card_id)
    if old is None or old < amount:
        floor = max(amount, 5_000_000)
        old = rng.randint(floor, max(floor, 50_000_000))
    new = old - amount
    balances[card_id] = new
    return old, new


def new_txn(card_id, amount, ts_ms, label, old_balance, new_balance):
    city, lat, lon = random.choice(CITIES)
    return {
        "transaction_id": f"txn_{random.getrandbits(64):016x}",
        "account_id": f"ACC_{int(card_id.split('_')[1]) % 5000:05d}",
        "card_id": card_id,
        "amount": int(amount),
        "currency": "VND",
        "merchant_id": f"MER_{random.randrange(500):03d}",
        "merchant_category": random.choice(CATEGORIES),
        "channel": random.choice(CHANNELS),
        "country": "VN",
        "city": city,
        "latitude": lat,
        "longitude": lon,
        "device_id": f"DEV_{random.randrange(5000):04d}",
        "ip_address": f"113.161.{random.randrange(256)}.{random.randrange(256)}",
        "old_balance": int(old_balance),
        "new_balance": int(new_balance),
        "transaction_time": iso(ts_ms),
        "ingested_at": iso(int(datetime.now(tz=timezone.utc).timestamp() * 1000)),
        "is_fraud_label": int(label),
    }
