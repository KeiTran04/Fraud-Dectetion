import json

import pytest

from scripts.replay_sample import (
    normalise,
    parse_event_time_ms,
    read_rows,
    replay,
)


def source_row(**overrides):
    row = {
        "transaction_id": "txn_a",
        "account_id": "ACC_1",
        "card_id": "CARD_000007",
        "amount": "150000",
        "currency": "VND",
        "merchant_id": "MER_001",
        "merchant_category": "pos",
        "channel": "POS",
        "country": "VN",
        "city": "Ho Chi Minh",
        "latitude": "10.5",
        "longitude": "106.7",
        "device_id": "DEV_1",
        "ip_address": "1.2.3.4",
        "old_balance": "1000000",
        "new_balance": "850000",
        "transaction_time": "2026-01-01T00:00:10.000Z",
        "ingested_at": "2026-01-01T00:00:11.000Z",
        "is_fraud_label": "1",
    }
    row.update(overrides)
    return row


T0 = parse_event_time_ms("2026-01-01T00:00:10.000Z")


def test_parse_event_time_accepts_iso_and_numeric_epochs():
    assert parse_event_time_ms("1970-01-01T00:00:01.000Z") == 1000
    assert parse_event_time_ms("1970-01-01T00:00:01+00:00") == 1000
    assert parse_event_time_ms(1.5) == 1500
    assert parse_event_time_ms(1_700_000_000_000) == 1_700_000_000_000
    with pytest.raises(ValueError):
        parse_event_time_ms("not a time")


def test_normalise_maps_csv_strings_to_the_19_field_schema():
    txn, event_ms = normalise(
        source_row(), seq=0, t0_ms=T0, run_start_ms=5_000_000,
        speed=1, now_ms=5_000_100,
    )
    assert event_ms == 5_000_000
    assert txn["card_id"] == "CARD_000007"
    assert txn["amount"] == 150_000
    assert txn["latitude"] == 10.5
    assert txn["old_balance"] == 1_000_000
    assert txn["is_fraud_label"] == 1
    assert txn["ingested_at"] == "1970-01-01T01:23:20.100000Z"
    assert len(txn) == 19


def test_speed_compresses_event_time_and_anchors_first_row_to_now():
    first, first_ms = normalise(
        source_row(), seq=0, t0_ms=None, run_start_ms=5_000_000,
        speed=10, now_ms=5_000_000,
    )
    later, later_ms = normalise(
        source_row(transaction_id="txn_b",
                   transaction_time="2026-01-01T00:00:20.000Z"),
        seq=1, t0_ms=T0, run_start_ms=5_000_000, speed=10, now_ms=5_000_000,
    )
    assert first_ms == 5_000_000
    assert later_ms == 5_001_000  # 10 source seconds at 10x = 1 second
    assert first["transaction_time"] == "1970-01-01T01:23:20Z"
    assert later["transaction_time"] == "1970-01-01T01:23:21Z"


def test_default_transaction_id_is_unique_per_run():
    row = source_row(transaction_id=None)
    kwargs = dict(seq=3, t0_ms=None, run_start_ms=5_000_000, speed=1, now_ms=5_000_000)
    first, _ = normalise(row, run_id="abcd1234", **kwargs)
    second, _ = normalise(row, run_id="1234abcd", **kwargs)
    legacy, _ = normalise(row, **kwargs)
    assert first["transaction_id"] == "replay_abcd1234_00000003"
    assert second["transaction_id"] == "replay_1234abcd_00000003"
    assert legacy["transaction_id"] == "replay_00000003"


def test_replay_forwards_run_id_to_default_transaction_ids():
    rows = [{"card_id": "CARD_1", "amount": 20000,
             "transaction_time": "2026-01-01T00:00:00Z"}]
    sent = []
    replay(rows, speed=1, sender=lambda txn, ms: sent.append(txn),
           clock=lambda: 0.0, wait=lambda s: None, run_id="r1")
    assert sent[0]["transaction_id"] == "replay_r1_00000000"


def test_replay_sorts_rows_by_event_time_before_sending():
    rows = [
        source_row(transaction_id="large", amount="15000000",
                   transaction_time="2026-01-01T00:00:05.000Z"),
        source_row(transaction_id="small", amount="20000",
                   transaction_time="2026-01-01T00:00:00.000Z"),
    ]
    now = [1_000_000]
    sent, waits = [], []

    def clock():
        return now[0] / 1000

    def wait(seconds):
        waits.append(seconds)
        now[0] += int(seconds * 1000)

    count = replay(rows, speed=1,
                   sender=lambda txn, ms: sent.append((txn["transaction_id"], ms)),
                   clock=clock, wait=wait)
    assert count == 2
    assert [s[0] for s in sent] == ["small", "large"]
    assert [s[1] for s in sent] == [1_000_000, 1_005_000]
    assert waits == [0, 5]


def test_replay_rejects_missing_event_time_with_row_number():
    rows = [
        {"card_id": "C1", "amount": 1, "transaction_time": "2026-01-01T00:00:00Z"},
        {"card_id": "C2", "amount": 1},
    ]
    with pytest.raises(ValueError, match="row 1 missing required field 'transaction_time'"):
        replay(rows, speed=1, sender=lambda txn, ms: None,
               clock=lambda: 0.0, wait=lambda s: None)


def test_missing_optional_fields_are_filled_and_label_stays_null():
    minimal = {
        "card_id": "CARD_000001",
        "amount": 20_000,
        "transaction_time": "2026-01-01T00:00:00Z",
    }
    txn, _ = normalise(
        minimal, seq=3, t0_ms=None, run_start_ms=5_000_000,
        speed=1, now_ms=5_000_000,
    )
    assert txn["transaction_id"] == "replay_00000003"
    assert txn["is_fraud_label"] is None
    assert txn["new_balance"] == txn["old_balance"] - 20_000
    assert set(txn) == set(source_row())


def test_missing_required_field_is_rejected():
    with pytest.raises(ValueError):
        normalise({"amount": 1, "transaction_time": "2026-01-01T00:00:00Z"},
                  seq=0, t0_ms=None, run_start_ms=0, speed=1, now_ms=0)
    with pytest.raises(ValueError):
        normalise({"card_id": "C", "transaction_time": "2026-01-01T00:00:00Z"},
                  seq=0, t0_ms=None, run_start_ms=0, speed=1, now_ms=0)


def test_read_rows_supports_csv_and_parquet(tmp_path):
    rows = [source_row(), source_row(transaction_id="txn_b", card_id="CARD_2")]
    csv_path = tmp_path / "sample.csv"
    csv_path.write_text(
        ",".join(rows[0]) + "\n" + "\n".join(
            ",".join(str(r[k]) for k in r) for r in rows
        ) + "\n",
        encoding="utf-8",
    )
    assert list(read_rows(csv_path)) == rows
    assert list(read_rows(csv_path, limit=1)) == rows[:1]

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except (ImportError, OSError):
        pytest.skip("pyarrow parquet unavailable on this host")
    parquet_path = tmp_path / "sample.parquet"
    table = pa.Table.from_pylist([
        {"transaction_id": "t1", "card_id": "C1", "amount": 10,
         "transaction_time": "2026-01-01T00:00:00Z"},
        {"transaction_id": "t2", "card_id": "C2", "amount": 20,
         "transaction_time": "2026-01-01T00:00:01Z"},
    ])
    pq.write_table(table, parquet_path)
    got = list(read_rows(parquet_path, limit=2))
    assert [r["transaction_id"] for r in got] == ["t1", "t2"]
    assert [r["amount"] for r in got] == [10, 20]


def test_replay_waits_for_compressed_timeline_and_sends_keys():
    rows = [
        source_row(transaction_id="t1"),
        source_row(transaction_id="t2",
                   transaction_time="2026-01-01T00:00:11.000Z"),
    ]
    now = [1_000_000]
    waits = []
    sent = []

    def clock():
        return now[0] / 1000

    def wait(seconds):
        waits.append(seconds)
        now[0] += int(seconds * 1000)

    def sender(txn, event_ms):
        sent.append((txn["transaction_id"], txn["transaction_time"], event_ms))

    count = replay(rows, speed=10, sender=sender, clock=clock, wait=wait)
    assert count == 2
    assert [s[0] for s in sent] == ["t1", "t2"]
    assert sent[1][2] - sent[0][2] == 100
    assert waits == [0, 0.1]
    json.dumps([s[0] for s in sent])  # payload remains JSON-serialisable
