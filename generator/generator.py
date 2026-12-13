"""Synthetic transaction stream, keyed by card_id.

card_id is the Kafka key so one card always lands on one partition: R1 needs to
see the small swipe before the large one.

Fraud is injected on purpose (default 2%, PaySim's real rate is ~0.13%) so there
is something to measure against. 5% of records are produced with a timestamp
30s in the past to exercise the late-data path.
"""
import heapq
import json
import logging
import random
import time
from datetime import datetime, timezone

import numpy as np

from common import ensure_topics, new_producer
from settings import cfg

log = logging.getLogger("generator")

CITIES = [("Ho Chi Minh", 10.7769, 106.7009), ("Ha Noi", 21.0278, 105.8342),
          ("Da Nang", 16.0544, 108.2022), ("Can Tho", 10.0452, 105.7469)]
CATEGORIES = ["online_retail", "pos", "atm", "transfer"]
CHANNELS = ["POS", "ATM", "Online"]


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def txn(card_id, amount, ts_ms):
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
        "old_balance": 20_000_000,
        "new_balance": 20_000_000 - int(amount),
        "transaction_time": iso(ts_ms),
        "ingested_at": iso(int(time.time() * 1000)),
    }


def send(producer, card_id, amount, ts_ms):
    """Kafka key keeps per-card order; the record timestamp carries event time."""
    producer.send(
        cfg.topic_transactions,
        key=card_id,
        value=txn(card_id, amount, ts_ms),
        timestamp_ms=ts_ms,
    )


def main():
    ensure_topics([cfg.topic_transactions])
    producer = new_producer()
    cards = [f"CARD_{i:06d}" for i in range(cfg.cards)]
    scheduled = []  # (due_ms, card_id, kind) — completes an R1 pattern later
    batch = max(1, cfg.tps // 10)
    sent = 0
    ticks = 0

    log.info("emitting %d TPS across %d cards", cfg.tps, cfg.cards)
    while True:
        started = time.time()
        now = int(started * 1000)

        for _ in range(batch):
            card = random.choice(cards)

            while scheduled and scheduled[0][0] <= now:
                _, pending_card, _kind = heapq.heappop(scheduled)
                send(producer, pending_card, 15_000_000, now)
                sent += 1

            roll = random.random()
            if roll < cfg.fraud_rate / 2:
                # R1: 20k probe now, 15M swipe 30-50s later on the same card
                send(producer, card, 20_000, now)
                heapq.heappush(scheduled, (now + random.randint(30_000, 50_000), card, "R1"))
            elif roll < cfg.fraud_rate:
                # R2: a burst of swipes inside one minute
                for i in range(7):
                    send(producer, card, random.randint(50_000, 900_000), now + i)
            else:
                amount = int(np.random.gamma(2.0, 400_000)) + 1_000
                ts = now - 30_000 if random.random() < cfg.late_rate else now
                send(producer, card, amount, ts)
            sent += 1

        ticks += 1
        if ticks % 10 == 0:  # let the producer batch for ~1s before forcing a flush
            producer.flush()
        if ticks % 100 == 0:
            log.info("%d transactions sent", sent)
        time.sleep(max(0.0, 0.1 - (time.time() - started)))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
