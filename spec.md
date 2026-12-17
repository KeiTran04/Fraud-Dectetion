# Spec: Streaming Fraud Detection — Near Real-time Lakehouse (POC 500 TPS, sẵn sàng 2k TPS)

> Ngày: 2026-10-10 | Môi trường: Laptop i7-13620H (10C/16T), 16GB RAM, Docker | Ngôn ngữ: Python (PyFlink) | Dashboard: Grafana | Tiền tệ: VND | Trạng thái: LOCKED — duyệt để sang triển khai

---

## 1. Mục tiêu & phạm vi

### 1.1. Mục tiêu POC (gần production, không phải demo học tập)
- Chứng minh pipeline **đúng + không mất + nhanh** ở 500 TPS giả lập, thiết kế sẵn sàng scale lên 2k TPS mà không đổi code (chỉ đổi config).
- Bài toán lõi: **giám sát giao dịch thẻ và tự động khóa thẻ** khi phát hiện gian lận (mức nghiêm ngặt nhất: không được mất alert, không được trùng bừa).
- Triết lý: **lean, chống OOM trên 16GB**. Mọi component nặng để Phase A (scale VM). Phase C1 chỉ giữ đường critical.

### 1.2. Ngoài phạm vi Phase C1 (để Phase A)
- CDC Debezium/Postgres nguồn (để sẵn flag `SOURCE=generator|cdc`, chưa bật).
- Iceberg REST Catalog + Trino cluster (thay bằng Parquet trên MinIO + DuckDB audit offline).
- ML scoring tầng 3 (chỉ làm khi Iceberg có >1 tháng label).
- K8s/Kind, JM-HA, multi-VM (chỉ mô phỏng kill-TM + delay mạng trên laptop).

### 1.3. Tài liệu & repo tham khảo (độ tin cậy cao)
- Docs gốc chọn Flink: `Fraud Detection with the DataStream API v2.2` (TransactionSource → keyBy(accountId) → KeyedProcessFunction ValueState + Timer 1p → AlertSink).
- `afedulov/fraud-detection-demo` (350 stars/155 forks, tác giả Flink committer): học dynamic rules (Control topic + BroadcastState), custom window. Chạy được với 4 CPU/8GB.
- `abeltavares/real-time-data-pipeline` (79 stars): học lakehouse `Kafka → Flink SQL → Iceberg/MinIO → Trino`, RocksDB + checkpoint, yêu cầu 16GB.
- `ifnesi/flink-fraud-detection` (Confluent, Apache-2.0): học Flink SQL geo-velocity (impossible travel).
- `Mohamed-ELakhal/Real-Time-Fraud-Detection` (0 star nhưng khớp 100% stack PyFlink 1.18 + Kafka Strimzi + Iceberg REST + MinIO + Trino): học 2 bẫy thực tế — phải dùng `StatementSet.execute()` mới submit 3 sinks chung graph, và Kafka sink `EXACTLY_ONCE` gây `InstanceAlreadyExistsException` JMX khi restart → phải để `AT_LEAST_ONCE` + dedup theo `transaction_id`.
- Paper `Event-driven Fraud Detection (Kafka + ksqlDB + Flink, 11/2025)`: TPR 94.2%, latency <500ms với rule + CEP + ML.
- Uber Mastermind, Ververica (<10ms inline ML): tham khảo 3 tầng pipeline.

---

## 2. SLO (chốt)

| SLO | Định nghĩa đo | Mục tiêu 500 TPS | Mục tiêu burst 2k TPS/10p | Fail khi |
|---|---|---|---|---|
| SLO1 — Alert khóa thẻ (critical) | `detection_ts - transaction_time` (event-time), đo p50/p95/p99 trên Postgres `processed_alerts` | p50 <3s, p95 <8s, p99 <15s | p95 <12s, không OOM | Mất alert khi kill TM; duplicate không dedup được |
| SLO2 — Lake queryable (Phase A) | `parquet_visible_time - transaction_time` (C1, DuckDB); `trino_selectable_time - transaction_time` (Phase A) | <2 phút | <2 phút | >500 small files/h trên MinIO |
| SLO3 — Scale readiness | Cùng code, tăng partitions/parallelism | Chạy ổn định 500 TPS 1h | Burst 2k TPS 10p, lag Flink <10k | OOM hoặc checkpoint timeout liên tục |

> Watermark `bounded-out-of-orderness = 10s`. Late >10s không auto-khóa, đẩy `sideOutputLateData` review tay.
> Vì sao SLO p50<3s (không phải <2s): sink transactional chỉ visible sau commit checkpoint → delay visible ~U(0,interval). Interval 3s → p50 ≈1.5+0.5=2s, p95 ≈2.85+1=3.85s — pass có margin. Đây là hiệu chỉnh theo vật lý, không phải nới bừa.

---

## 3. Kiến trúc

### 3.1. Phase C1 (triển khai ngay, single Docker)

```
[Generator live 500 TPS, key=card_id] ──┐
[Replay ULB/PaySim mẫu, key=card_id]  ──┴─→ Kafka (KRaft, 1 broker) topic `transactions` (6 parts, rf=1)
                                   │
                                   ▼
                           PyFlink Job1 (critical, EOS)
                           keyBy(card_id) → R1 (state+timer) + R2 (sliding window)
                           watermark 10s, RocksDB, checkpoint 3s → MinIO (Job1 fresh, xem 4.2)
                                    │
                                    ▼ (1 sink duy nhất, transactional EXACTLY_ONCE, blocker read_committed)
                           Kafka topic `fraud.alerts` (6 parts, rf=1, key=card_id)
                            ├─→ Blocker-service (`enable.auto.commit=false`, commit offset sau khi insert Postgres): consume toàn bộ fraud.alerts → dedup Postgres `processed_alerts` → gọi khóa (mirror alert vào Postgres cho Grafana)
                            ├─→ Grafana: chỉ đọc Postgres (alert list/review queue + panel p50/p95 từ transaction_time/detection_ts) + Prometheus (lag/checkpoint/time-since-last-checkpoint qua Flink reporter + kafka-exporter). Không đọc Kafka trực tiếp.
                            └─→ Flink Job2-lite: consume `transactions` (raw zone, không phải alerts) → ghi Parquet lên MinIO (eventual, AT_LEAST_ONCE, checkpoint 30s, rolling-policy 60s)
                                   └─→ DuckDB audit offline (thay Trino)
```

### 3.2. Phase A (scale VM phân tán + lakehouse, để dành)

```
Postgres (wal_level=logical) → Flink CDC Source (Debezium embedded, không dựng Kafka Connect riêng)
  → Flink Job1 (giữ nguyên logic, đổi SOURCE=cdc)
  → Kafka fraud.alerts (rf=3, 6–12 parts, 3 brokers trên 3 VM)
   ├─→ khóa thẻ (như C1)
   └─→ Flink Job2: Kafka → Iceberg 1.5 REST Catalog on MinIO (tier 30s) → Trino (1 coord + workers) → Superset/Grafana analyst
+ Prometheus federated + NTP monitor + JM-HA (2 JM) + 2–3 TM
```

### 3.3. Vì sao tách 2 jobs, không gộp StatementSet 3 sinks?
- 1 job 3 sinks chung checkpoint: 1 nhánh fail (ví dụ Iceberg commit chậm) kéo cả nhánh alert restart theo → restart loop + OOM trên 16GB (đúng lỗi repo Mohamed ghi).
- Tách ra: Job1 nhẹ, giữ EOS thật; Job2 nặng, fail không ảnh hưởng khóa thẻ.

---

## 4. Exactly-once scope (phân tích chốt)

### 4.1. Vì sao 2 sinks không thể atomic?
- Flink EOS = `checkpoint + 2-phase commit (2PC)` với **1 hệ thống ngoài**.
  - `Kafka → Flink`: được (replay từ offset trong checkpoint).
  - `Flink → Kafka (1 sink)`: được (ghi tạm transaction, commit khi checkpoint OK).
  - `Flink → Iceberg (1 sink)`: gần-được (ghi file tạm, commit snapshot khi checkpoint OK).
- `Flink → Kafka + Iceberg cùng lúc`: CheckpointCoordinator không thể commit nguyên tử 2 hệ thống khác nhau. Fail giữa chừng → 1 nhánh đã commit, 1 nhánh chưa → trùng/thiếu 1 bên. Đây là giới hạn lý thuyết distributed transaction, không phải stack chọn sai. Spark Streaming cũng vậy.

### 4.2. Hướng chốt (Single transactional sink + fan-out + idempotence)
- **EOS thật ở Job1:** `Kafka transactions → Flink → Kafka fraud.alerts` (1 sink duy nhất, `delivery-guarantee=EXACTLY_ONCE`, checkpoint Job1 **3s**, min-pause 1–2s, timeout 60s; blocker-service `isolation.level=read_committed`, `enable.auto.commit=false` + commit offset sau insert Postgres). State 500 TPS chỉ vài MB nên RocksDB incremental flush ~100ms, MinIO local chịu được 3s.
  - Lý do 3s thay vì 30s/5s: sink transactional buffer tới khi checkpoint mới cho downstream thấy → delay visible ~U(0,interval). Interval 5s → p50≈3s/p95≈5.7s (vỡ SLO cũ); interval 3s → p50≈2s/p95≈3.85s (pass SLO mới có margin).
  - Degradation plan (ghi trước): nếu `checkpoint_duration p95>2s` ở burst 2k → nâng Job1 lên 10s + nới SLO burst p95<12s (đã chốt ở mục 2), thay vì để fail bất ngờ. Grafana thêm panel `time-since-last-checkpoint` để giải thích latency khi bị hỏi.
- **Eventual + idempotent ở Job2/lake:** `AT_LEAST_ONCE` + dedup/upsert:
  - `alert_id = sha1(card_id + '|' + rule_id + '|' + window_start_ms + '|' + trigger_txn_id)` deterministic (thêm trigger_txn_id để 2 alert khác txn cùng window không collide; redelivery cùng txn vẫn dedup đúng). Kafka key = `card_id`.
  - Postgres `processed_alerts(alert_id PK)` — insert `ON CONFLICT DO NOTHING`, chỉ khóa khi insert thành công → chống double-block khi 2 TM cùng fire.
  - Iceberg/Parquet upsert/merge theo `transaction_id`.
- Đối soát cuối ngày (DuckDB C1 / Trino Phase A): `COUNT lake vs COUNT alerts GROUP BY rule_id`, lệch >0.1% báo động.
- Fallback đã ghi nhận từ repo Mohamed: nếu gặp lỗi JMX `InstanceAlreadyExistsException` ở `EXACTLY_ONCE` trên JVM reuse → hạ Job1 về `AT_LEAST_ONCE` + giữ dedup, khi đó đổi claim thành “effectively-once qua idempotence” (không còn EOS thật), kill-TM test vẫn pass. Mặc định giữ EXACTLY_ONCE + checkpoint 3s.

---

## 5. Logic gian lận 3 tầng — vì sao C1 chỉ làm 2 tầng

### 5.1. Ba tầng chuẩn production
- **T1 — Rule-based / velocity:** `small → large`, `count>5/5p`, blacklist, impossible travel (CEP). Giải thích được 1 câu, latency thấp nhất.
- **T2 — Rolling features:** `txn_count_5m, sum_amount_1h, distinct_merchant_24h, time_since_last_txn`. Vừa để đánh rule, vừa ghi lake để train sau.
- **T3 — ML scoring:** XGBoost/IsolationForest/BERT chạy inline (Ververica) hoặc Async I/O gọi model server. Cần drift monitoring, explainability.

### 5.2. Vì sao C1 chỉ T1+T2?
1. **Giải thích được để khóa thẻ:** khóa nhầm mà trả lời “model cho 0.94” là không bảo vệ được. Rule `6 gd/5p` nói 1 câu xong.
2. **RAM + latency:** T1+T2 chạy trong JVM Flink, p95 <5s ở 500 TPS. T3 thêm model server 2–4GB + 50–200ms Async I/O → OOM 16GB chắc chắn (đúng overrate cần tránh; repo `AjayAlluri` vẽ XGBoost+BERT+GNN nhưng 3 stars vì không ai reproduce nổi).
3. **Data chưa đủ:** bạn chưa có data, ML với <1 tháng label sẽ overfit, khóa nhầm nhiều hơn rule tune tốt (paper 2025 rule đã 94%+).

### 5.3. Khi nào cần T3?
Khi đồng thời: (a) rule bão hòa — fraudster lách (chia nhỏ amount né 12tr, đổi IP né geo), TPR tụt <85% dù đã tune; (b) Iceberg có >1–3 tháng data + label đối soát thật. Lúc đó T3 chỉ chạy cho 5–10% event T1+T2 nghi ngờ, không phải 100%.

---

## 6. Schema 19 fields (VND, live + replay)

> Câu trích dẫn báo cáo: “Dữ liệu vận hành là synthetic streaming, phân bố và schema hiệu chuẩn từ ULB (amount), PaySim gốc 0.13% (generator inject 2% để đủ mẫu test), IEEE-CIS (card/device), logic sinh dùng Gamma + travel model của Sparkov.”
> Quy ước tiền: `BIGINT đơn vị đồng` (không dùng DOUBLE để tránh lỗi float khi sum/compare).

| # | Field | Kiểu Flink/Kafka JSON | Nguồn tham khảo | Ghi chú |
|---|---|---|---|---|
| 1 | transaction_id | STRING uuid | Sparkov MD5 + PaySim | PK, dedup lake |
| 2 | account_id | STRING `ACC_xxxxx` | IEEE card1 + PaySim nameOrig | Flink keyBy phụ |
| 3 | card_id | STRING `CARD_xxx` | IEEE card1-6 + Sparkov cc_num | Flink keyBy chính, khóa theo này |
| 4 | amount | BIGINT (đồng) | ULB Amount (Gamma) | R1: small <25000, large >12000000 |
| 5 | currency | STRING | PaySim | `VND` mặc định |
| 6 | merchant_id | STRING | Sparkov merchant | — |
| 7 | merchant_category | STRING | Sparkov + IEEE ProductCD | online_retail/pos/atm/transfer |
| 8 | channel | STRING | Bổ sung cho review (POS/ATM/Online) | Input analyst, xem 14.4 |
| 9 | country | STRING | PaySim + Sparkov | `VN` 95%, nước lạ để test unusual_country Phase A |
| 10 | city | STRING | PaySim | HN/HCM/ĐN… |
| 11 | latitude | DOUBLE | Sparkov lat + travel prob | Để dành impossible travel |
| 12 | longitude | DOUBLE | Sparkov lon + travel prob | Để dành impossible travel |
| 13 | device_id | STRING | IEEE DeviceInfo | — |
| 14 | ip_address | STRING | IEEE id/device | — |
| 15 | old_balance | BIGINT (đồng) | PaySim oldbalance | Audit TRANSFER+CASH-OUT |
| 16 | new_balance | BIGINT (đồng) | PaySim newbalance | Audit |
| 17 | transaction_time | TIMESTAMP(3) event-time | Sparkov unix_time + PaySim step | Watermark theo này; generator `= now()`; `hour_of_day` suy từ đây |
| 18 | ingested_at | TIMESTAMP(3) | CDC op_ts | Đo e2e latency |
| 19 | is_fraud_label | INT 0/1 (nullable, chỉ replay) | ULB Class + PaySim isFraud | **Job strip/drop ngay sau source, không feed vào rule (tránh leakage lên T3 ML)** |

Ví dụ JSON:
```json
{
  "transaction_id": "txn_9f3a1c",
  "account_id": "ACC_00174",
  "card_id": "CARD_881201",
  "amount": 15500000,
  "currency": "VND",
  "merchant_id": "MER_042",
  "merchant_category": "online_retail",
  "channel": "Online",
  "country": "VN",
  "city": "Ho Chi Minh",
  "latitude": 10.7769,
  "longitude": 106.7009,
  "device_id": "DEV_5521",
  "ip_address": "113.161.22.18",
  "old_balance": 20000000,
  "new_balance": 4500000,
  "transaction_time": "2026-10-10T07:00:12.000Z",
  "ingested_at": "2026-10-10T07:00:12.150Z",
  "is_fraud_label": 1
}
```

Alert schema (`fraud.alerts`):
```json
{
  "alert_id": "sha1(CARD_881201|R1_SMALL_LARGE|1728534012000|txn_9f3a1c)",
  "transaction_id": "txn_9f3a1c",
  "card_id": "CARD_881201",
  "account_id": "ACC_00174",
  "rule_id": "R1_SMALL_LARGE",
  "risk_score": 0.95,
  "fraud_reasons": ["small_large_60s"],
  "amount": 15500000,
  "window_start_ms": 1728534012000,
  "detection_ts": 1728534014500
}
```

> `alert_id` gồm `trigger_txn_id` để 2 alert khác txn cùng window không collide; redelivery cùng txn vẫn dedup đúng.

---

## 7. Rules chi tiết (VND, BIGINT đồng)

### R1 — Mồi nhử (small → large trong 60s) → risk 0.95 → AUTO-BLOCK
- Điều kiện: `amount < 25000` sau đó `amount > 12000000` cùng `card_id` trong 60s event-time.
- Triển khai PyFlink `KeyedProcessFunction` (port từ docs Java bạn dẫn, đổi `processingTimeTimer` → `eventTimeTimer`):
  - `flagState: ValueState[bool]` + `timerState: ValueState[long]`, cả 2 đặt TTL 24h để không phình vô hạn.
  - 2 branches song song sau source: `branch R1 (KeyedProcessFunction) + branch R2 (window)` → `union alerts`. Không gộp 2 API vào 1 hàm.
  - Gặp small → `flag=True`, đăng ký event-timer `transaction_time + 60s`, lưu timer.
  - Gặp large mà flag set → emit alert (risk 0.95), `cleanUp` (xóa timer + flag).
  - `onTimer` → xóa flag (hết pattern).
  - Late > watermark 10s → side output, không auto-khóa.
  - Limitation đã biết (P2-9): flag một chiều miss case large→small ngược thứ tự do out-of-order; POC ghi nhận, backlog Phase A mới làm symmetric 2 flags.
- Ví dụ: quẹt 20000 thử → 45s sau quẹt 15000000 → khóa.

### R2 — Quẹt dồn (velocity) → risk 0.7–0.89 → REVIEW (không auto-block)
- Điều kiện: `COUNT(*) > 5 trong sliding window 5p (slide 1p), keyBy card_id`.
- Công thức score: `base 0.7 + 0.05 mỗi gd vượt 5, cap 0.89` (luôn rơi vào REVIEW vì velocity nhiễu cao, tránh khóa nhầm giờ cao điểm). Chỉ R1 = 0.95 mới auto-block.
- Triển khai: `SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1))` + watermark 10s. `allowedLateness = 0`, late → side output audit.
- Ví dụ: thẻ thường 1–2 gd/ngày, nay 6 gd/5p → score 0.75 → REVIEW.

> R-geo (impossible travel HN–HCM <10p) và amount-spike (`>3*AVG 7d`) để Phase A (cần join lịch sử + CEP, tốn state RAM).

---

## 8. Tech stack & config vừa 16GB (C1)

| Component | Version | Config chốt | RAM ước tính |
|---|---|---|---|
| Python generator | Python 3.10 + NumPy | 500 TPS default, cấu hình qua env `TPS` (không có CLI flag); `key=card_id` bắt buộc (giữ order theo thẻ, tránh out-of-order giả làm R1 miss); fraud inject 2% (gốc PaySim ~0.13%) và gắn `is_fraud_label` để đo precision/recall offline; late 5%; **C1: live đơn process** — replay (`replay_sample.py`) và multiprocessing để đạt 2k TPS **chưa làm** | 300MB |
| Kafka | 3.4.0 KRaft (không ZK) | 1 broker, `transactions` 6 parts rf=1, `fraud.alerts` 6 parts rf=1, `dead-letter` 1 part; **retention laptop `log.retention.ms=6h` + `retention.bytes=10GB` (lấy min, ~11GB)** — ghi rõ khác production 7d; scope C1 chỉ đảm bảo không mất khi chết TM (replay từ Kafka còn sống), không đảm bảo chết broker (rf=1); producer `enable.idempotence=true` | 2GB |
| Flink | 1.18.1 (PyFlink), Hadoop S3A | JM 1GB, TM 3GB (heap) + RocksDB disk; parallelism 6 (`_python_worker_execution_mode=process`, vì local mặc định loopback = 1 GIL, trần ~530 tx/s); `CARDS=100000` mặc định — xem §10; **checkpoint Job1 `EXACTLY_ONCE`, interval 3s, min-pause 1–2s, timeout 60s**, dir `s3://fraud-checkpoints/flink`; Job2 lake `AT_LEAST_ONCE` interval 30s + rolling-policy 60s (240 files/h ở p=4, 480/h ở p=8 < ngưỡng 500; 60s+30s=90s < SLO2 120s); state backend RocksDB incremental; watermark 10s; state TTL 24h | 4.5GB |
| Postgres | 16.3 | DB `fraud`, pool 20; DDL: `processed_alerts(alert_id TEXT PK, card_id TEXT, rule_id TEXT, window_start_ms BIGINT, trigger_txn_id TEXT, risk DOUBLE, transaction_time TIMESTAMPTZ, detection_ts TIMESTAMPTZ, amount BIGINT, fraud_reasons TEXT[], alert JSONB, status TEXT DEFAULT 'PENDING', decision TEXT, analyst TEXT, reviewed_at TIMESTAMPTZ, hold_ref TEXT, ts TIMESTAMPTZ DEFAULT now())` + index `(status, ts)`; `cards_state(card_id PK, status, blocked_at, reason)`; `audit_log(id SERIAL PK, alert_id, actor, action, note, ts)` | 800MB |
| MinIO | RELEASE.2024-05-28T17-19-04Z | 2 buckets `fraud-warehouse`, `fraud-checkpoints`; user `admin/password` local (ghi rõ không dùng prod); path-style access | 500MB |
| Grafana | 10.4 + Prometheus 2.53 + kafka-exporter | Datasource Postgres + Prometheus (Flink reporter :9249 + kafka-exporter); panels: p50/p95 latency, TPS in/out, consumer lag, checkpoint duration/size, alert rate by rule/country | 800MB |
| DuckDB | 0.10.2 embedded | Đọc Parquet/MinIO audit, 3 query mẫu (recent frauds, rate by country, account profile) | 300MB |
| **Tổng** | | | **~9GB, chừa ~5GB cho OS/Docker overhead** |

> Code C1 thực tế (xem `sql/001_schema.sql`): bảng `alerts` thay cho `processed_alerts`;
> `cards_state` thêm `released_at` + `reason_alert_id`; `audit_log` dùng `created_at` thay
> `ts`. Không có Prometheus/kafka-exporter — Grafana chỉ đọc Postgres và thiếu panel
> lag/checkpoint/TPS.
>
> Bổ sung vận hành ngoài spec: broker tắt `auto.create.topics.enable`, service one-shot
> `topics` tạo topic đúng `PARTITIONS` và `ensure_topics` từ chối topic sai số partition;
> blocker commit offset theo batch sau khi transaction Postgres commit, có `/health` và
> vòng reconnect; `ALERT_RETENTION_HOURS` (mặc định 24, 0 = tắt) xoá `alerts`/`audit_log` cũ
> mỗi 10 phút (index `created_at` trên hai bảng). P1: `REVIEW_RISK` (mặc định 0.60) → risk
> dưới ngưỡng là PASS không ghi Postgres; `LATE_DATA` luôn PENDING để review tay; API
> blocker yêu cầu `X-API-Key` (`BLOCKER_API_KEY`, thiếu env → 503, sai/thiếu key → 401) cho
> mọi endpoint trừ `/health`.

Env chuẩn (để scale VM không đổi code):
```
KAFKA_BROKERS=kafka:9092
SOURCE=generator
FLINK_PARALLELISM=4
CHECKPOINT_DIR=s3://fraud-checkpoints/flink
WATERMARK_SEC=10
MINIO_ENDPOINT=http://minio:9000
POSTGRES_DSN=postgresql://fraud:fraud@postgres:5432/fraud
REVIEW_RISK=0.60
BLOCKER_API_KEY=local-dev-key
```

Docker services C1: `kafka, flink-jobmanager, flink-taskmanager, postgres, minio (+mc init), grafana, prometheus, kafka-exporter, generator, blocker-service`. Không `trino, iceberg-rest, debezium, k8s` ở C1.

DLQ: producer là Flink `DeserializationSchema fail → sideOutput → DLQ sink riêng (AT_LEAST_ONCE đủ)` tới topic `dead-letter`, payload `{raw, error, transaction_id nếu parse được, ts}`.

---

## 9. Data: tự sinh live + replay đối chứng

- **Vì sao phải tự sinh:** real-time cần stream trôi liên tục để đo latency/watermark/checkpoint. File CSV tĩnh không có late/burst/replay offset → vô nghĩa cho streaming.
- **Live (đã làm):** generator tự sinh (NumPy Gamma theo VND, BIGINT đồng), fraud profiles R1/R2, điều chỉnh bằng env `TPS`, `CARDS`, `FRAUD_RATE`, `LATE_RATE`; đơn process.
- **Replay (đã chốt "Có" nhưng CHƯA làm):** ý định là `replay_sample.py` đọc 10k rows ULB/PaySim, ánh xạ 19 fields, bơm Kafka với `transaction_time` nén 10x. Khi làm: giữ `is_fraud_label` trong lake để tính precision/recall; job đã strip label ngay sau source.
- Dữ liệu trích dẫn: ULB top-2 Kaggle, IEEE-CIS 1.35GB, PaySim 6.3M rows (EMSS 2016), Sparkov 169 stars MIT.

---

## 10. Tính toán TPS 500 → 2k (chống OOM)

- Payload ~1KB → 500 TPS = 0.5MB/s, 2k TPS = 2MB/s. Producer `key=card_id` bắt buộc để cùng thẻ vào cùng partition (giữ order small→large cho R1). 6 parts từ đầu (2k/6 ≈ 333 TPS/part).
- State window 5p ở 2k TPS = 600k events trong RocksDB (spill disk, không để HashMap heap); **mặc định C1 `CARDS=100000`**: ~1.6 giao dịch/thẻ/5 phút, R2 (>5) còn ~15 alert/s (3% TPS), 10x ít hơn 10k thẻ (~166/s) nhưng vẫn ồn — muốn R2 thật sự hiếm phải nâng `R2_MAX_COUNT` hoặc giảm TPS. State 100k thẻ nên chạy RocksDB khi demo dài.
- Checkpoint tách đôi: **Job1 interval 3s** (state vài MB flush ~100ms, không backpressure) để giữ SLO1; **Job2 interval 30s + rolling 60s** để small-files 240/h (p=4) / 480/h (p=8) < ngưỡng 500, tổng 90s < SLO2 120s. Degradation: nếu `checkpoint_duration p95>2s` ở burst → nâng Job1 lên 10s + nới SLO burst p95<12s.
- Lên 2k chỉ tăng `FLINK_PARALLELISM=6–8` + thêm TM, không đổi job. Lên VM đổi `rf=1→3`, `CHECKPOINT_DIR` giữ nguyên S3 API.

---

## 11. Validation (12 check trong `scripts/verify.py`)

`python -m scripts.verify` chạy các check sau (đỏ → exit 1):

1. Kafka `transactions` + `fraud.alerts` có đúng `PARTITIONS` partition.
2. Generator emit-rate ≥ 70% `TPS` (đo 5s) — tránh đo nhầm trần generator.
3. R1 alerts đang chảy: topic tăng + có row `R1_SMALL_LARGE` trong 5 phút.
4. **Blocker dedup + re-block:** gửi 1 alert 2 lần → 1 row; unblock thẻ → alert fraud mới phải khoá lại.
5. Không có AUTO_BLOCKED alert nào (tạo sau lần release cuối) còn để thẻ ACTIVE.
6. p95 latency R1-only < 8s, đo trên alert tươi 60s (loại backlog khi restart).
7. R2 alert rate < 50/s trong 5 phút (10k thẻ bắn ~166/s; 100k thẻ đo được ~15/s).
8. Parquet trên lake có file mới < 180s.
9. Review queue + `audit_log` ghi được.
10. Late data vào review queue: alert `LATE_DATA` tươi gần nhất toàn bộ `PENDING`.
11. PASS không lưu: alert tổng hợp risk < `REVIEW_RISK` không tạo `alerts`/`cards_state`.
12. API auth: `/health` mở 200; `/alerts`, `/docs` thiếu/sai `X-API-Key` → 401, đúng key → 200.

Test thủ công / chưa tự động hoá: Flink job `RUNNING` qua REST; live-injection R1 ≤10s;
late 30s → `LATE_DATA` PENDING (review tay); kill-TM + restore; burst 2k 10 phút; retention 6h/10GB.

> Code dùng bảng `alerts` (dedup theo `alert_id`) thay cho `processed_alerts` của spec cũ,
> và **không có `dead-letter`/DLQ** — record hỏng bị log rồi bỏ.

---

## 12. Lộ trình

- **C0 (0.5 ngày):** chạy tutorial Flink docs gốc (Java archetype) hiểu `keyBy + ValueState + Timer`.
- **C1 (2–3 ngày, spec này):** generator → Kafka → PyFlink Job1 → Kafka alerts → Postgres dedup → Grafana + DuckDB. Đo SLO1.
- **A (sau C1 xanh):** bật `SOURCE=cdc` (Flink CDC embedded Debezium, Postgres `wal_level=logical`), thêm Job2 → Iceberg REST → Trino, Prometheus full, test kill-VM/partition mạng/skew 500ms.

---

## 13. Rủi ro & quyết định đã chốt để tránh

- Không atomic 2 sinks → đã chốt single-sink EOS + fan-out (mục 4).
- Trino dư cho C1 (2–4GB) → đã chốt DuckDB + đọc Postgres trực tiếp; Trino để Phase A.
- Debezium nặng → đã chốt C1 không dùng, Phase A dùng Flink CDC embedded.
- ML overrate (XGBoost/BERT/GNN) → đã chốt T1+T2 trước, T3 khi có lake 1 tháng + TPR rule <85%.
- Throughput ảo trên laptop → đã chốt đo latency/correctness/fault-tolerance thật, throughput chỉ burst giới hạn + ghi rõ.

---

*Duyệt spec này là đủ để viết `docker-compose.yml`, PyFlink `fraud_job.py` (R1+R2 event-time), `generator.py` (live VND), `blocker-service` (dedup Postgres), Grafana dashboards và script validation 9 checks.*

---

## 14. Nghiệp vụ ngân hàng (bổ sung)

### 14.1. Vòng đời 1 giao dịch thẻ — POC chặn ở đâu
```
1. Authorization (real-time 1–2s): KH quẹt POS/online → Acquirer → Visa/MC → Issuer CBS → approve/decline + hold tiền
2. Clearing (cuối ngày, batch): merchant gửi lô, đối soát hold vs capture
3. Settlement (T+1/T+2): tiền thật issuer → acquirer → merchant
4. Dispute/Chargeback (30–120 ngày): KH khiếu nại → đòi tiền
```
POC này làm **hậu kiểm real-time sau auth 3–5s**: giao dịch đã hold/trừ, Flink phát hiện → khóa thẻ để chặn quẹt tiếp theo + giữ tiền chờ review. Không làm decline ngay ở bước 1.

### 14.2. Các bên & vai trò
- **Cardholder:** chủ thẻ, chịu phiền nếu khóa nhầm.
- **Issuer (ta đóng vai):** quyết định block/unblock, giữ tiền, SMS.
- **Acquirer + Merchant:** nơi quẹt; `merchant_category` rủi ro khác nhau (casino/crypto/online số cao; siêu thị/điện nước thấp).
- **Visa/MC:** rule network riêng, ngoài scope.
- **Fraud analyst:** review alert mức vừa, bấm block/false-positive, mở lại thẻ.
- **Risk engine (pipeline này):** chấm điểm thay issuer.

### 14.3. Flow nghiệp vụ C1 (tới mock API, không chỉ ghi DB)
```
Kafka transactions → Flink chấm risk_score
 ├─ score >=0.9 (R1 rõ): AUTO-BLOCK
 │    ├─ insert processed_alerts (ON CONFLICT DO NOTHING)
 │    ├─ POST /cards/{card_id}/block {reason, alert_id} (CBS mock)
 │    ├─ giữ tiền (HOLD) giao dịch đó
 │    └─ SMS mock: "The *8812 tam khoa do GD 15tr bat thuong, goi *123 de mo"
 ├─ score 0.6–0.9 (R2 velocity): REVIEW
 │    ├─ Grafana hàng đợi status=PENDING
 │    ├─ analyst xử lý <15p: Approve-block / False-positive
 │    └─ quá 15p không review → giữ tiền, không block (tránh khóa nhầm đêm)
 └─ score <0.6: PASS, chỉ ghi lake
Unblock: KH gọi tổng đài xác minh → analyst POST /unblock + SMS mở + audit who/when/why/alert_id.
```

Mock API tối thiểu (blocker-service, Python FastAPI):
```
POST /cards/{card_id}/block   {alert_id, rule_id, reason} → 200 {status: BLOCKED} / 409 {status: ALREADY_BLOCKED}
POST /cards/{card_id}/unblock {alert_id, analyst, note} → 200 {status: ACTIVE}
GET  /alerts?status=PENDING → list review
POST /alerts/{alert_id}/review {decision: block|fp, analyst}
```

### 14.4. Phân khúc để rule có nghĩa
- **Theo thẻ:** thẻ lương (<20tr) quẹt 12tr = bất thường; thẻ private (>500tr) quẹt 12tr = bình thường → Phase A thay ngưỡng tuyệt đối bằng `amount > 3*AVG_7d(card)`.
- **Theo giờ/kênh:** 2h sáng + Online + nước lạ = risk x3 so với 10h sáng POS siêu thị → generator sinh `hour_of_day + channel (POS/ATM/Online)`.
- **Theo merchant:** `online_gambling/crypto + unusual_country` cộng risk (T2 features).

### 14.5. KPIs nghiệp vụ (ngoài p95 kỹ thuật)
| KPI | Công thức | Mục tiêu | Đo ở đâu |
|---|---|---|---|
| Fraud loss rate | fraud_amount/total_amount (bps) | giảm 50% vs không chặn (replay) | DuckDB lake |
| Precision | true_block/total_block | >80% | label replay ULB/PaySim |
| False block rate | false_block/total_legit | <2% | replay |
| Time-to-block | detection_ts - transaction_time | p95 <5s | Kafka alert |
| Review SLA | xử lý PENDING | <15p | Postgres status |
| Complaint rate | KH gọi mở/total_block | <10% | blocker log |

### 14.6. Compliance tối thiểu
- Không log full PAN/CVV/PIN — chỉ `CARD_****8812` / `card_id` hash.
- Mọi block/unblock ghi audit `who/when/why/alert_id`, không xóa.
- Tiền giữ có trạng thái `HOLD → CAPTURE/BLOCK → RELEASE`.

---

## 15. Vì sao KHÔNG chọn hướng sát ngân hàng nhất?

Hướng sát nhất nghĩa là: cắm vào **auth switch/CBS thật, decline ngay trong 1–2s ở bước authorization**, đồng bộ hold tiền, tích hợp Visa/MC simulator, HSM mã PIN, PCI-DSS full, HA đa-DC. Không chọn vì 5 lý do:

1. **SLO <1–2s không khả thi trên laptop 16GB + PyFlink.** Auth decline yêu cầu p99 <1s end-to-end gồm cả CBS. PyFlink qua gRPC Beam + RocksDB + checkpoint đã 2–4s p95 ở 500 TPS. Cố decline-sync sẽ fail SLO và OOM, mất luôn số đo POC. Hậu kiểm 3–5s + khóa chặn quẹt tiếp theo là đủ giảm thiệt hại 90% mà vẫn đo được.
2. **Tích hợp CBS/auth switch là hệ closed, không có trên laptop.** CBS thật (T24, Way4) không có bản Docker để gọi hold/capture. Phải mock API như mục 14.3. Cố “sát nhất” mà mock sai thì còn tệ hơn nói rõ là mock.
3. **Compliance + data thật chặn đường.** Dùng PAN/CVV thật, log full thẻ là vi phạm PCI-DSS; data thật không được phép ra khỏi bank. POC buộc dùng synthetic + mask, nên không thể “sát” ở tầng data.
4. **Chi phí phân tán thật vượt scope POC.** Auth HA cần 2 DC, 3 brokers rf=3, JM-HA, HSM, Visa simulator — cần ≥3 VM 8GB + network riêng. Laptop chỉ chứng minh được logic + fault-tolerance 1 node (kill-TM). Cố dựng sẽ OOM và số đo sai (đúng triết lý lean đã chốt: Trino/Debezium/K8s để Phase A).
5. **Nghiệp vụ thật cần người + quy trình, không chỉ code.** Review 15p, tổng đài xác minh, dispute 30–120 ngày, phân khúc VIP — cần analyst + quy trình vận hành. POC chỉ giả lập bằng 3 nhánh auto-block/review/pass + 6 KPIs là đủ để bảo vệ, không cần dựng tổng đài thật.

> Kết luận: POC chọn **hậu kiểm khóa nhanh (3–5s) + giữ tiền + review**, thay vì **decline đồng bộ (1s)**. Vẫn chứng minh được state/watermark/checkpoint/EOS/dedup — là lõi distributed streaming — mà không vỡ SLO, không OOM, không vi phạm compliance. Hướng sát ngân hàng nhất để dành khi có VM phân tán + CBS sandbox + data label 1 tháng (Phase A + T3 ML).
