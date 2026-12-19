"""Synthetic transaction stream, keyed by card_id.

card_id is the Kafka key so one card always lands on one partition: R1 needs to
see the small swipe before the large one. Each card is owned by exactly one
generator worker (`cards[wid::workers]`), so per-card order, balances and the
scheduled R1 follow-up stay inside that worker. `GENERATOR_WORKERS=0` starts
ceil(TPS / 500) processes, each with its own producer and RNG seed.

Fraud is injected on purpose (default 2%, PaySim's real rate is ~0.13%) and is
labelled with `is_fraud_label` so an offline join (alert.transaction_id -> lake)
can measure precision/recall. The job strips the label before any rule sees it.
5% of records are produced 30s late to exercise the late-data path.
"""
import heapq
import logging
import multiprocessing
import random
import secrets
import signal
import time

import numpy as np

from common import ensure_topics, new_producer
from generator.model import (
    new_txn,
    next_balance,
    resolve_workers,
    split_cards,
)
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


def run_worker(wid, workers, tps, seed):
    """Own `cards[wid::workers]` and emit `tps / workers` TPS forever."""
    random.seed(seed + wid)
    np.random.seed((seed + wid) % (2**32))
    all_cards = [f"CARD_{i:06d}" for i in range(cfg.cards)]
    cards = split_cards(all_cards, wid, workers)
    if not cards:
        return
    producer = new_producer()
    balances = {}
    scheduled = []  # (due_ms, card_id) — completes an R1 pattern later
    worker_tps = tps / workers
    batch = max(1, int(round(worker_tps / 10)))
    sent = 0
    ticks = 0

    log.info(
        "worker %d/%d emitting %.0f TPS over %d cards",
        wid, workers, worker_tps, len(cards),
    )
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
            log.info("worker %d: %d transactions sent", wid, sent)
        time.sleep(max(0.0, 0.1 - (time.time() - started)))


def main():
    ensure_topics([cfg.topic_transactions])
    workers = resolve_workers(cfg.generator_workers, cfg.tps, cfg.cards)
    seed = secrets.randbits(32)
    if workers == 1:
        run_worker(0, 1, cfg.tps, seed)
        return

    ctx = multiprocessing.get_context("spawn")
    procs = []
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True
        for proc in procs:
            if proc.is_alive():
                proc.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info("starting %d generator workers for %d TPS", workers, cfg.tps)
    unexpected_exit = False
    try:
        for wid in range(workers):
            proc = ctx.Process(
                target=run_worker,
                args=(wid, workers, cfg.tps, seed),
                name=f"generator-{wid}",
            )
            proc.start()
            procs.append(proc)
        while not stopping:
            time.sleep(1)
            dead = [proc for proc in procs if not proc.is_alive()]
            if dead:
                unexpected_exit = True
                for proc in dead:
                    log.error(
                        "generator worker %s exited unexpectedly (code %s)",
                        proc.name, proc.exitcode,
                    )
                break
    finally:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
        for proc in procs:
            proc.join(timeout=10)
            if proc.is_alive():
                proc.kill()
                proc.join()
    if unexpected_exit:
        raise SystemExit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
