# Streaming fraud detection — POC

Kafka 3 broker KRaft (rf=3) → PyFlink (R1 small→large, R2 velocity) → Kafka alerts
→ blocker → Postgres/Grafana. Raw transactions cũng ghi Parquet lên S3 (SeaweedFS)
để audit offline bằng DuckDB; Prometheus + kafka-exporter đẩy metric vào Grafana
dashboard `ops`; checkpoint Flink nằm trên S3, state backend mặc định RocksDB.

Thiết kế gốc: `spec.md`. File này giải thích **cách code được tổ chức** và **những chỗ
code cố ý khác spec**.

## Chạy

```bash
docker compose up -d --build          # lần đầu ~5 phút (tải apache-flink)
docker compose logs -f flink          # đợi thấy "restoring from .../chk-N/_metadata" hoặc im lặng = job đang chạy
```

| Thứ | Ở đâu |
|---|---|
| Grafana (dashboard tự nạp: `fraud`, `ops`) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Flink REST + web UI | http://localhost:8081 |
| Blocker API + `/docs` | http://localhost:8000/docs |
| S3 API (SeaweedFS, không có console) | http://localhost:8333 |
| Postgres | `localhost:5432` (`fraud`/`fraud`) |
| kafka-exporter | http://localhost:9308/metrics |

Mọi endpoint trừ `/health` cần header `X-API-Key` (kể cả `/docs`, `/openapi.json`).
Chưa có `.env` thì key mặc định của compose là `local-dev-key`; đổi bằng
`BLOCKER_API_KEY` trong `.env` khi expose ra ngoài. Thiếu env trong code → 503 (fail closed).

```bash
curl -H "X-API-Key: local-dev-key" http://localhost:8000/alerts
```

Kiểm tra toàn bộ (17 check thật, thoát code 1 nếu đỏ):

```bash
docker compose exec blocker python -m scripts.verify
docker compose exec blocker python -m scripts.audit   # DuckDB đối soát lake, mặc định 2h
```

`scripts.audit` đọc `AUDIT_WINDOW_HOURS` (mặc định **2**), in coverage alert → lake,
top card, volume theo merchant category, và precision / `txn_recall` / `incident_recall`
theo rule; `LATE_DATA` bị loại khỏi metric detection và alert thiếu transaction được
đếm ở cột `missing_txn` (không bị ẩn). Thoát 1 nếu 1000 alert mới nhất trong cửa sổ
(đã quá grace 150s) thiếu transaction trong lake.

Replay một file CSV/Parquet (cột tối thiểu `card_id`, `amount`, `transaction_time`;
thiếu `transaction_id` thì sinh `replay_{run_id}_{seq:08d}` riêng mỗi lần chạy; sort
theo `transaction_time` trước khi gửi):

```bash
docker compose exec blocker python -m scripts.replay_sample --source /tmp/sample.csv --speed 10
```

Test logic rule, không cần Docker:

```bash
python -m pytest
```

Trên host không có `duckdb`/`pyarrow` thì test audit/replay-arrow tự skip; trong
container blocker chạy đủ 67 test.

## Cấu trúc

```
rules/        logic rule thuần Python — test được trong 0.2s, không import Flink
  alert.py    alert_id = sha1(card_id|rule_id|window_start|txn_id) → khoá dedup của cả hệ
  r1.py r2.py mỗi rule là 1 class, state là dict, không singleton, không registry
jobs/
  fraud_job.py  chỉ nối dây Flink: source → watermark → keyBy → Detector → sink EOS
  events.py     parse + late-check thuần stdlib (test được, không cần Flink)
  checkpoints.py chọn checkpoint hoàn chỉnh mới nhất để restore (stdlib, có test riêng)
  lake_writer.py consumer → parquet trên S3 (đường không critical, at-least-once)
blocker/main.py consumer (batch-commit, reconnect loop, `/health`, purge thread), API key middleware + API vận hành
blocker/logic.py quyết định chặn/review/PASS, SQL khoá thẻ, consume_batch, purge_old (stdlib thuần, test được)
generator/    sinh 500 TPS, key=card_id, inject 2% lần sinh fraud (~7,5% giao dịch có nhãn), 5% late
  model.py    shape 19 field + balance theo thẻ (stdlib, test được)
  generator.py nhiều worker process (`GENERATOR_WORKERS=0` → ceil(TPS/500)), mỗi worker sở hữu tập thẻ riêng
sql/          schema Postgres (alerts, cards_state, audit_log)
scripts/
  verify.py    17 check thật
  audit.py     DuckDB đối soát lake + precision/recall
  replay_sample.py đọc CSV/Parquet, sort event time, nén timeline theo `--speed`
  bootstrap.py one-shot tạo topic (đúng partitions/rf) + bucket S3 trước khi Flink chạy
prometheus/   scrape Flink :9249 + kafka-exporter :9308
grafana/      datasource + dashboard provisioning (`fraud` và `ops`)
settings.py   toàn bộ config đọc từ env, một chỗ duy nhất
common.py     4 thứ dùng chung: topics, consumer, producer, Postgres
```

Quy ước: **logic không biết Flink, Flink không biết SQL, SQL không biết rule.**
Muốn thêm rule R3 = thêm `rules/r3.py` + 2 dòng trong `Detector`. Không sửa gì khác.

Chính sách alert ở blocker: risk ≥ `AUTO_BLOCK_RISK` (0.90) → `AUTO_BLOCKED`;
`REVIEW_RISK` (0.60) ≤ risk < 0.90 → `PENDING` review; risk < 0.60 → `PASS`, **không ghi
Postgres** (raw transaction đã nằm ở lake). Riêng `LATE_DATA` (risk 0.0) luôn `PENDING` để
analyst review tay, không bao giờ auto-block. Rule hiện chỉ sinh risk ≥ 0.70 (R1 0.95,
R2 0.70–0.89) nên nhánh PASS là phòng vệ cho rule/ngưỡng sau này; `verify.py` test bằng
alert tổng hợp risk 0.59. Mọi lần `block_card` thành công đều ghi audit `BLOCK`, kể cả
re-block một alert đã có trong Postgres.

## Cố ý khác spec (và vì sao)

| Spec | Code | Lý do |
|---|---|---|
| blocker insert alert rồi mới khoá thẻ | khoá + alert trong **cùng 1 transaction Postgres**, khoá trước | insert xong mới khoá thì Postgres chậm là mất block vĩnh viễn |
| late data do `KeyedProcessFunction` tự bỏ | so `ctx.timestamp()` với `current_watermark()` trước khi chấm điểm | Flink **không** tự bỏ late; không so thì rule chấm cả dữ liệu đã trễ |
| không nói gì về partition im lặng | `with_idleness(30s)` | 1 partition không có event giữ watermark → alert cuối không bao giờ bắn |
| `tolerable-failed-checkpoints=0` (mặc định) | `3` | 1 lần S3 chậm không nên kill job đang chạy đúng |
| Job2 = PyFlink Parquet sink | consumer Python + pyarrow | đường lake không cần EOS; bỏ được mớ jar S3/Parquet |
| alert có `key=card_id` | alert không có Kafka key | PyFlink 1.18 chỉ nhận serializer phía Java; blocker idempotent theo `alert_id` nên thứ tự theo thẻ không cần |
| event-time lấy từ field JSON | watermark theo **timestamp của Kafka record** (generator set `timestamp_ms`); rule chấm `ts_ms` parse từ `transaction_time` | PyFlink 1.18 bỏ qua Python timestamp assigner trong `from_source`; generator giữ 2 giá trị bằng nhau, replay phải set `timestamp_ms` khớp `transaction_time` |
| `CARDS` 5k–10k để tính state | `CARDS=100000` | 500 TPS / 10k thẻ = 15 giao dịch/5 phút/thẻ → R2 (>5) bắn ~99.7% số thẻ, ~166 alert/s, ngập review queue. 100k thẻ ≈ 1.6 giao dịch/5 phút → R2 còn ~15 alert/s (3% TPS) |
| chạy nhiều worker Python | `_python_worker_execution_mode=process` trong compose | PyFlink local mặc định bật loopback: mọi Python operator thành **thread trong 1 process, chung 1 GIL** → trần ~530 tx/s, 6 subtask cũng không nhanh hơn. Process mode cho 6 worker process thật; generator cũng tự chia nhiều process |
| JM + TM riêng | 1 container MiniCluster | cùng code job, đổi sang session cluster khi cần > 1 máy |
| MinIO cho lake | SeaweedFS (`chrislusf/seaweedfs`) sau cùng S3 API, cùng tên env `MINIO_*` | MinIO đã rút image community khỏi Docker Hub và trả 410 ở `dl.min.io`; SeaweedFS không cần container tạo bucket |
| checkpoint `s3://fraud-checkpoints/flink` | mặc định S3 + `flink-s3-fs-hadoop` + RocksDB (image cài sẵn jar) | state 100k thẻ ghi mỗi 3s; S3 bền ngoài container, RocksDB giảm heap; vẫn override `CHECKPOINT_DIR` sang đĩa local khi chạy host-only |
| Kafka 1 broker | 3 broker KRaft, `REPLICATION_FACTOR=3`, `min.insync.replicas=2` | chịu mất 1 broker; topic do one-shot `topics` tạo với đúng rf, auto-create tắt |
| observability/audit ngoài Grafana cũ | Flink Prometheus reporter + kafka-exporter + Grafana `ops`; `scripts.audit` tính precision/recall | có số đo vận hành và chất lượng rule thật |

Thêm vào: `alerts` có `rule_id` + `transaction_time` nên đo p95 và đối soát được
(spec thiếu, khiến query đối soát ở §4.2 không chạy được).

## Đã kiểm chứng trên máy này

Chạy thật, không mock. Lần đo lại **2026-12-19**, Docker Desktop trên Windows,
12 service `Up` + one-shot `topics` exit 0, 3 broker KRaft `rf=3`/`isr=3`:

| Hạng mục | Kết quả |
|---|---|
| `scripts/verify.py` | **17/17 PASS** (gồm dedup + re-block, late review, PASS, API auth, REST/RUNNING, Prometheus, Kafka lag, checkpoint) |
| `pytest` | **67 passed** trong container blocker (host: 62 passed + 5 skipped vì thiếu `duckdb`/`pyarrow`) |
| generator | 527 tx/s (target 500) |
| R1 detection latency p95 | 2.39s trên 276 alert R1 mới (SLO1 < 8s) |
| R2 alert rate | 15.3 alert/s trên 5 phút (limit 50) |
| kafka topics | `transactions` + `fraud.alerts` 6 partition, rf=3, isr=3, min.isr=2 |
| blocker dedup + re-block | gửi trùng 2 lần → 1 row; unblock → redeliver alert cũ → `BLOCKED`, `blocks=2` audit; alert mới cũng `BLOCKED` |
| no lost blocks | 0 |
| lake parquet fresh | 84 file, file mới nhất 18s (SLO2 < 120s + flush) |
| review + audit | `audit_log` nhận write và dọn dòng test (`PING`) sau khi kiểm |
| late data | 2937/2937 alert `LATE_DATA` gần nhất ở `PENDING` review |
| PASS | alert tổng hợp risk 0.59 (R2) → 0 row `alerts`, 0 row `cards_state` |
| API auth | `/health` 200; thiếu/sai key → 401; đúng key → 200; `/docs` cũng cần key |
| Flink REST + checkpoint | `fraud-job=RUNNING`; restore/checkpoint S3 `s3://fraud-checkpoints/flink/.../chk-1339/_metadata`, `lastCheckpointDuration=949ms` |
| Prometheus + dashboard `ops` | targets `flink`/`kafka-exporter` up; 18 consumer group có `kafka_consumergroup_lag`; 7 panel `ops` có dữ liệu (TPS in/out, lag, checkpoint duration/size/completed-failed/id, alert rate Postgres) |
| replay 2 lần cùng file | cùng CSV 5 dòng replay 2 lần → **10 row, 10 distinct** `transaction_id` trong lake (`replay_<run_id>_<seq>`) |
| `scripts.audit` (2h) | exit 0; **1.12s**, **347.5MB max RSS**; 1.000/1.000 alert mới nhất có transaction trong lake (coverage 100%); cửa sổ có 1.116.920 row lake; 50.512 alert `LATE_DATA` bỏ khỏi metric |
| audit precision/recall | R1: precision 100.0%, txn_recall 12.1%, incident_recall 49.6%; R2: 35.8% / 12.9% / 57.1%; ALL: 52.0% / 24.5% / 99.9%; `missing_txn` 41 (alert cũ lúc 03:00:15, báo đúng chứ không ẩn) |

Vẫn đúng từ các lần đo trước (không đổi code liên quan): alert trùng `alert_id` = 0;
auto-block mất thẻ = 0; late alert review qua API `decision=block` → `AUTO_BLOCKED`,
thẻ `BLOCKED`; purge xoá đúng alert/audit cũ; kill/restart Flink tự restore checkpoint
hoàn chỉnh, chạy tiếp không trùng/không mất block.

## Giới hạn đã biết

- **R2 vẫn là rule ồn nhất.** 500 TPS / 100k thẻ ≈ 1.6 giao dịch/thẻ/5 phút, ngưỡng 5:
  đuôi Poisson của traffic thường đã cho ~10 alert/s, cộng burst fraud 2% (~5/s) → **~15/s,
  ~3% TPS**; burst fraud 7 lệnh/phút thì chắc chắn bắn. Nếu giảm `CARDS` về 10k, mỗi thẻ
  ~15 lệnh/5 phút → R2 bắn gần như mọi khách (~166/s) và làm ngập review queue; khi đó tăng
  `R2_MAX_COUNT` hoặc giữ `CARDS` lớn. `verify.py` check "R2 alert rate sane" (<50 alert/s)
  canh đúng việc này. State 100k thẻ vẫn nhỏ về RAM nhưng checkpoint hashmap ghi 100k entry
  mỗi 3s; demo dài dùng `STATE_BACKEND=rocksdb`.
- `shortcut:` R2 giữ timestamp trong list, không pre-aggregate như sliding window. Đủ cho
  ~2 event/thẻ/5 phút; nếu một thẻ có hàng nghìn event/cửa sổ thì đổi sang `MATCH_RECOGNIZE`.
- Lake là at-least-once, không dedup: query phải dedup theo `transaction_id` (audit đang
  gộp bằng `max` theo `transaction_id` trong cửa sổ).
- **Replay:** `scripts/replay_sample.py` đọc CSV/Parquet, sort toàn bộ rows trong RAM
  (`shortcut: --limit hoặc sort ngoài nếu file lớn hơn RAM`), chạy đơn process; không kèm
  dataset mẫu. Generator live đã chia nhiều worker process tự động (`GENERATOR_WORKERS=0`
  → ceil(TPS/500)); replay chưa có mode live và chưa đo trần 2k TPS.
- **Đo chất lượng:** generator gắn `is_fraud_label` (1 = giao dịch lừa); `FRAUD_RATE=2%` là
  tỷ lệ **lần sinh** fraud (R1 1% sinh 2 giao dịch, 1 gắn nhãn; R2 1% sinh 7 giao dịch đều
  gắn nhãn) nên ~**7,5% giao dịch** có nhãn. Job strip label trước khi chấm nên rule không
  thấy nhãn; parquet trên lake vẫn giữ label. `scripts/audit.py` join alert với lake để tính
  precision, `txn_recall`, `incident_recall` trên cửa sổ 2h, bỏ `LATE_DATA`, grace 150s.
  R2 `txn_recall` có trần cấu trúc ~1/7 (cả 7 giao dịch burst đều gắn nhãn nhưng rule bắn
  1 alert ở giao dịch thứ 6); đọc `incident_recall` để biết có bắt được vụ hay không.
  `missing_txn` là alert thật có transaction không nằm trong lake cửa sổ; coverage chỉ kiểm
  1000 alert mới nhất. Memory audit chủ yếu do PyArrow/DuckDB quét lake (~1,1M dòng/2h),
  không phải alert: đo được 347.5MB RSS, chưa đạt mục tiêu 200MB (thời gian 1.12s, đạt <30s).
- Không có DLQ: record hỏng bị log và bỏ (generator luôn đúng schema).
- **Health endpoint chỉ đo sức sống của vòng poll**, không đo broker: khi Kafka chết,
  `consumer.poll()` vẫn trả rỗng mỗi giây nên `/health` còn 200 (thấy rõ qua
  `last_alert_at` đứng yên); thread chết hoặc poll treo > 30s mới 503. Consumer tự retry +
  reconnect 5s; Postgres lỗi thì rollback, seek lại message lỗi, thử lại. Alert batch
  commit một transaction Postgres, offset Kafka commit sau khi Postgres commit (crash giữa
  hai bước → redeliver, idempotent theo `alert_id`).
- **Retention:** `ALERT_RETENTION_HOURS` (mặc định 24, `0` = giữ mãi); thread purge chạy
  mỗi 10 phút, xoá `alerts` và `audit_log` cũ hơn ngưỡng (không đổi `cards_state`, thẻ đang
  khoá vẫn khoá). Index `created_at` cho hai bảng nằm trong `sql/001_schema.sql` — volume
  Postgres cũ phải `docker compose down -v` hoặc tự `CREATE INDEX`. Khoảng trước lần purge
  đầu (và 10 phút giữa các lần) bảng vẫn phình theo lưu lượng.
- Kill-TM test = `docker compose restart flink`; job tự restore checkpoint **hoàn chỉnh** mới
  nhất (checkpoint dở dang không có `_metadata` nên bị bỏ qua — đây là bug đã gặp và đã fix).
  Sau restart, job replay backlog; `verify.py` sẽ báo p95 cao cho tới khi đuổi kịp (~1–3 phút
  ở 500 TPS), nên chạy verify sau khi `docker compose logs flink` im lặng trở lại.
  Sau khi sửa code mà job crashloop: `RESTORE_CHECKPOINT=0 docker compose up -d flink`
  hoặc `docker compose down -v` để xoá checkpoint cũ.
- **Trần throughput:** ở mode loopback mặc định, trần là ~530 tx/s (1 core Python, GIL).
  `_python_worker_execution_mode=process` gỡ trần đó (6 worker process chạy song song);
  generator nhiều worker; chưa đo lại trần 2k TPS. Nếu backlog quá lớn (job chết lâu), thời
  gian đuổi kịp tỉ lệ với backlog.

## Lên 2k TPS / lên VM

Đổi env, không sửa code: `TPS`, `CARDS`, `PARTITIONS`, `FLINK_PARALLELISM` (nên bằng
`PARTITIONS`), `REPLICATION_FACTOR`, `MIN_INSYNC_REPLICAS`, `CHECKPOINT_MS`,
`STATE_BACKEND=rocksdb`, `CHECKPOINT_DIR=s3://...`, `GENERATOR_WORKERS`,
`AUDIT_WINDOW_HOURS`, các biến `R1_*`/`R2_*`/`AUTO_BLOCK_RISK`. Service one-shot `topics`
tạo topic đúng partitions/rf và bucket S3 trước khi Flink subscribe; compose mặc định đã là
3 broker KRaft rf=3/isr=2. Khi đổi `PARTITIONS` hoặc `REPLICATION_FACTOR` trên volume cũ,
xoá topic/volume trước (hoặc `docker compose down -v`) để bootstrap tạo lại.

**Chưa kiểm chứng 2k TPS.** Trần loopback cũ ~530 tx/s; sau khi bật process mode cho Flink
và multi-worker cho generator chưa đo trần mới, nên 2k cần đo lại. Mỗi event vẫn phải
pickle state sang Python nên nếu trần thấp, chuyển phần chấm điểm sang Java/Table API.
Trước khi tin số đo ở môi trường mới: `verify.py` phải xanh và check #2 phải đạt `TPS`.
