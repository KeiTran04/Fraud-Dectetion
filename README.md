# Streaming fraud detection — POC

Kafka → PyFlink (R1 small→large, R2 velocity) → Kafka alerts → blocker → Postgres/Grafana.
Raw transactions also land as Parquet on S3 (SeaweedFS) for offline audit with DuckDB.

Thiết kế gốc: `spec.md`. File này giải thích **cách code được tổ chức** và **những chỗ code cố ý khác spec**.

## Chạy

```bash
docker compose up -d --build          # lần đầu ~5 phút (tải apache-flink)
docker compose logs -f flink          # đợi thấy "restoring from .../chk-N/_metadata" hoặc im lặng = job đang chạy
```

| Thứ | Ở đâu |
|---|---|
| Grafana (dashboard tự nạp) | http://localhost:3000 |
| Blocker API + `/docs` | http://localhost:8000/docs |
| S3 API (SeaweedFS, không có console) | http://localhost:8333 |
| Postgres | `localhost:5432` (`fraud`/`fraud`) |

Mọi endpoint trừ `/health` cần header `X-API-Key` (kể cả `/docs`, `/openapi.json`).
Chưa có `.env` thì key mặc định của compose là `local-dev-key`; đổi bằng
`BLOCKER_API_KEY` trong `.env` khi expose ra ngoài. Thiếu env trong code → 503 (fail closed).

```bash
curl -H "X-API-Key: local-dev-key" http://localhost:8000/alerts
```

Kiểm tra toàn bộ (12 check thật, thoát code 1 nếu đỏ):

```bash
docker compose exec blocker python -m scripts.verify
docker compose exec blocker python -m scripts.audit   # DuckDB đối soát lake
```

Test logic rule, không cần Docker:

```bash
python -m pytest
```

## Cấu trúc

```
rules/        logic rule thuần Python — test được trong 0.2s, không import Flink
  alert.py    alert_id = sha1(card_id|rule_id|window_start|txn_id) → khoá dedup của cả hệ
  r1.py r2.py mỗi rule là 1 class, state là dict, không singleton, không registry
jobs/
  fraud_job.py  chỉ nối dây Flink: source → watermark → keyBy → Detector → sink EOS
  events.py     parse + late-check thuần stdlib (test được, không cần Flink)
  checkpoints.py chọn checkpoint hoàn chỉnh mới nhất để restore (stdlib, có test riêng)
  lake_writer.py consumer → parquet trên S3 (đường không critical)
blocker/main.py consumer (batch-commit, reconnect loop, `/health`, purge thread), API key middleware + API vận hành
blocker/logic.py quyết định chặn/review/PASS, SQL khoá thẻ, consume_batch, purge_old (stdlib thuần, test được)
generator/    sinh 500 TPS, key=card_id, inject 2% fraud có nhãn, 5% late
  model.py    shape 19 field + balance theo thẻ (stdlib, test được)
sql/          schema Postgres (alerts, cards_state, audit_log)
scripts/      verify.py (12 check), audit.py (DuckDB)
grafana/      datasource + dashboard provisioning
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
alert tổng hợp risk 0.59.

## Cố ý khác spec (và vì sao)

| Spec | Code | Lý do |
|---|---|---|
| blocker insert alert rồi mới khoá thẻ | khoá + alert trong **cùng 1 transaction Postgres**, khoá trước | insert xong mới khoá thì Postgres chậm là mất block vĩnh viễn |
| late data do `KeyedProcessFunction` tự bỏ | so `ctx.timestamp()` với `current_watermark()` trước khi chấm điểm | Flink **không** tự bỏ late; không so thì rule chấm cả dữ liệu đã trễ |
| không nói gì về partition im lặng | `with_idleness(30s)` | 1 partition không có event giữ watermark → alert cuối không bao giờ bắn |
| `tolerable-failed-checkpoints=0` (mặc định) | `3` | 1 lần S3 chậm không nên kill job đang chạy đúng |
| Job2 = PyFlink Parquet sink | consumer Python + pyarrow | đường lake không cần EOS; bỏ được mớ jar S3/Parquet |
| alert có `key=card_id` | alert không có Kafka key | PyFlink 1.18 chỉ nhận serializer phía Java; blocker idempotent theo `alert_id` nên thứ tự theo thẻ không cần |
| event-time lấy từ field JSON | watermark theo **timestamp của Kafka record** (generator set `timestamp_ms`); rule chấm `ts_ms` parse từ `transaction_time` | PyFlink 1.18 bỏ qua Python timestamp assigner trong `from_source`; generator giữ 2 giá trị bằng nhau, replay tương lai phải set `timestamp_ms` khớp `transaction_time` |
| `CARDS` 5k–10k để tính state | `CARDS=100000` | 500 TPS / 10k thẻ = 15 giao dịch/5 phút/thẻ → R2 (>5) bắn ~99.7% số thẻ, ~166 alert/s, ngập review queue. 100k thẻ ≈ 1.6 giao dịch/5 phút → R2 còn ~15 alert/s (3% TPS) |
| chạy nhiều worker Python | `_python_worker_execution_mode=process` trong compose | PyFlink local mặc định bật loopback: mọi Python operator thành **thread trong 1 process, chung 1 GIL** → trần ~530 tx/s, 6 subtask cũng không nhanh hơn. Process mode cho 6 worker process thật |
| JM + TM riêng | 1 container MiniCluster | cùng code job, đổi sang session cluster khi cần > 1 máy |
| MinIO cho lake | SeaweedFS (`chrislusf/seaweedfs`) sau cùng S3 API, cùng tên env `MINIO_*` | MinIO đã rút image community khỏi Docker Hub và trả 410 ở `dl.min.io`; SeaweedFS không cần container tạo bucket |
| checkpoint `s3://fraud-checkpoints` | volume `file:///checkpoints` | s3 cần plugin `flink-s3-fs-hadoop`; bật khi đã có cluster thật |

Thêm vào: `alerts` có `rule_id` + `transaction_time` nên đo p95 và đối soát được
(spec thiếu, khiến query đối soát ở §4.2 không chạy được).

## Đã kiểm chứng trên máy này

Chạy thật, không mock. Lần đo lại **2026-12-17**, Docker Desktop trên Windows, 8 service `Up`:

| Hạng mục | Kết quả |
|---|---|
| `scripts/verify.py` | **12/12 PASS** (gồm dedup + re-block, late review, PASS, API auth thật) |
| `pytest` | **41 passed** |
| generator | 530 tx/s (mục tiêu 500) |
| R1 detection latency p95 | 2.2s (SLO1 < 8s); trước khi bật process mode là 9.6–28s |
| R2 alert rate | 15–17 alert/s trên 5 phút, ổn định (limit 50) |
| kafka topics | `transactions` + `fraud.alerts` đúng 6 partition |
| blocker dedup + re-block | gửi trùng 2 lần → 1 row; unblock → alert mới khoá lại `BLOCKED` |
| no lost blocks | 0 |
| lake parquet fresh | 18 file, file mới nhất 13s (SLO2 < 120s + flush) |
| blocker lag | ~2600 alert/phút, alert mới nhất trễ ~6s (chủ yếu chờ checkpoint commit) |
| topics | broker tắt auto-create; service one-shot `topics` tạo `transactions` + `fraud.alerts` 6 partition rồi thoát 0, Flink chỉ start sau đó |
| blocker resilience | `docker compose stop kafka` → health vẫn 200 vì poll rỗng đều (xem giới hạn); `start kafka` → consumer gặp `CommitFailedError`, tự reconnect sau 5s, tiêu thụ tiếp, chạy lại `verify.py` PASS (9/9 lúc đó) |
| purge | chèn alert + audit row `created_at` 50h trước → `purge_old(conn, 24)` xoá đúng (1,1), alert thật không bị xoá |
| late data | 2892/2892 alert `LATE_DATA` tạo trong 2 phút gần nhất ở trạng thái `PENDING`; alert late tổng hợp review qua API `decision=block` → `AUTO_BLOCKED`, thẻ `BLOCKED` |
| PASS | alert tổng hợp risk 0.59 (R2) → 0 row `alerts`, 0 row `cards_state` |
| API auth | `/health` 200; `/alerts`, `/docs`, POST `/cards/.../block` thiếu/sai key → 401; đúng key → 200; `BLOCKER_API_KEY=""` → 503 |

Đo 2026-12-13 (trước thay đổi `CARDS`/nhãn/process mode), vẫn đúng phần lớn:

| Hạng mục | Kết quả |
|---|---|
| alert trùng `alert_id` | 0 |
| auto-block mất thẻ | 0 |
| lake ↔ alert | 1.000/1.000 alert cũ có transaction trong parquet (100%) |
| lake freshness | flush 60s, file mới nhất 14–40s |
| kill/restart Flink | tự restore checkpoint, alert chạy tiếp, 0 trùng, 0 mất block |

## Giới hạn đã biết

- **R2 vẫn là rule ồn nhất.** 500 TPS / 100k thẻ ≈ 1.6 giao dịch/thẻ/5 phút, ngưỡng 5:
  đuôi Poisson của traffic thường đã cho ~10 alert/s, cộng burst fraud 2% (~5/s) → **~15/s,
  ~3% TPS**; burst fraud 7 lệnh/phút thì chắc chắn bắn. Nếu giảm `CARDS` về 10k, mỗi thẻ
  ~15 lệnh/5 phút → R2 bắn gần như mọi khách (~166/s) và làm ngập review queue; khi đó tăng
  `R2_MAX_COUNT` hoặc giữ `CARDS` lớn. `verify.py` check "R2 alert rate sane" (<50 alert/s)
  canh đúng việc này. State 100k thẻ vẫn nhỏ về RAM nhưng checkpoint hashmap ghi 100k entry
  mỗi 3s; demo dài nên `STATE_BACKEND=rocksdb`.
- `shortcut:` R2 giữ timestamp trong list, không pre-aggregate như sliding window. Đủ cho
  ~2 event/thẻ/5 phút; nếu một thẻ có hàng nghìn event/cửa sổ thì đổi sang `MATCH_RECOGNIZE`.
- Lake là at-least-once, không dedup: query phải `row_number() over (partition by transaction_id)`.
- **Replay chưa làm:** spec §9 mô tả `replay_sample.py`, `--mode live|replay` và
  multiprocessing; code hiện chỉ có generator live, đơn process. Chạy 2k TPS cần thêm worker.
- **Đo chất lượng:** generator gắn `is_fraud_label` (1 = giao dịch lừa); job strip label
  trước khi chấm nên rule không thấy nhãn; parquet trên lake vẫn giữ label. Muốn
  precision/recall: join `alerts.transaction_id` với parquet rồi so `is_fraud_label`
  (thêm query vào `scripts/audit.py`). Hiện chưa có query này.
- Không có DLQ: record hỏng bị log và bỏ (generator luôn đúng schema).
- Không có Prometheus/kafka-exporter (Grafana chỉ đọc Postgres).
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
  chưa đo lại trần mới. Nếu backlog quá lớn (job chết lâu), thời gian đuổi kịp tỉ lệ với
  backlog.

## Lên 2k TPS / lên VM

Đổi env, không sửa code: `TPS`, `CARDS`, `PARTITIONS`, `FLINK_PARALLELISM` (nên bằng
`PARTITIONS`), `CHECKPOINT_MS`, `STATE_BACKEND=rocksdb`, `CHECKPOINT_DIR=s3://...`.
Lên nhiều broker thì phải sửa replication factor (C1 cố định `rf=1` trong
`common.ensure_topics` và `docker-compose.yml`) — chưa đưa ra env.

**Chưa kiểm chứng 2k TPS.** Trần loopback cũ ~530 tx/s; sau khi bật process mode chưa đo
trần, nên 2k cần đo lại. Mỗi event vẫn phải pickle state sang Python nên nếu trần thấp,
chuyển phần chấm điểm sang Java/Table API. Trước khi tin số đo ở môi trường mới:
`verify.py` phải xanh và check #2 phải đạt `TPS`.
