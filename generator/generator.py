"""Synthetic transaction stream, keyed by card_id.

card_id is the Kafka key so one card always lands on one partition: R1 needs to
see the small swipe before the large one.

Fraud is injected on purpose (default 2%, PaySim's real rate is ~0.13%) and is
labelled with `is_fraud_label` so an offline join (alert.transaction_id -> lake)
can measure precision/recall. The job strips the label before any rule sees it.
5% of records are produced 30s late to exercise the late-data path.
"""
import heapq
import logging
import random
import time

import numpy as np

from common import ensure_topics, new_producer
from generator.model import new_txn, next_balance
from settings import cfg

log = logging.getLogger("generator")


def send(producer, balances, card_id, amount, ts_ms, label):
    """Kafka key keeps per-card order; the record timestamp carries event time."""
    old, new = next_balance(balances, card_id, amount)
    producer.send(
        cfg.topic_transactions,
        key=card_id,
        value=new_txn(card_id, amount, ts_ms, label, old, new),
        timestamp_ms=ts_ms,
    )


def main():
    ensure_topics([cfg.topic_transactions])
    producer = new_producer()
    cards = [f"CARD_{i:06d}" for i in range(cfg.cards)]
    balances = {}
    scheduled = []  # (due_ms, card_id) — completes an R1 pattern later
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
                _, pending_card = heapq.heappop(scheduled)
                send(producer, balances, pending_card, 15_000_000, now, 1)
                sent += 1

            roll = random.random()
            if roll < cfg.fraud_rate / 2:
                # R1: 20k setup charge now, 15M swipe 30-50s later on the same card
                send(producer, balances, card, 20_000, now, 0)
                heapq.heappush(scheduled, (now + random.randint(30_000, 50_000), card))
                sent += 1
            elif roll < cfg.fraud_rate:
                # R2: a burst of swipes inside one minute
                for i in range(7):
                    send(producer, balances, card, random.randint(50_000, 900_000), now + i, 1)
                sent += 7
            else:
                amount = int(np.random.gamma(2.0, 400_000)) + 1_000
                ts = now - 30_000 if random.random() < cfg.late_rate else now
                send(producer, balances, card, amount, ts, 0)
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
