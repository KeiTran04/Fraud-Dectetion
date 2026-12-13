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

Kiểm tra toàn bộ (8 check thật, thoát code 1 nếu đỏ):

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
  checkpoints.py chọn checkpoint hoàn chỉnh mới nhất để restore (stdlib, có test riêng)
  lake_writer.py consumer → parquet trên S3 (đường không critical)
blocker/main.py consumer + API vận hành (block/unblock/review) trong 1 process
generator/    sinh 500 TPS, key=card_id, inject 2% fraud, 5% late
sql/          schema Postgres (alerts, cards_state, audit_log)
scripts/      verify.py (8 check), audit.py (DuckDB)
grafana/      datasource + dashboard provisioning
settings.py   toàn bộ config đọc từ env, một chỗ duy nhất
common.py     4 thứ dùng chung: topics, consumer, producer, Postgres
```

Quy ước: **logic không biết Flink, Flink không biết SQL, SQL không biết rule.**
Muốn thêm rule R3 = thêm `rules/r3.py` + 2 dòng trong `Detector`. Không sửa gì khác.

## Cố ý khác spec (và vì sao)

| Spec | Code | Lý do |
|---|---|---|
| blocker insert alert rồi mới khoá thẻ | khoá + alert trong **cùng 1 transaction Postgres**, khoá trước | insert xong mới khoá thì Postgres chậm là mất block vĩnh viễn |
| late data do `KeyedProcessFunction` tự bỏ | so `ctx.timestamp()` với `current_watermark()` trước khi chấm điểm | Flink **không** tự bỏ late; không so thì rule chấm cả dữ liệu đã trễ |
| không nói gì về partition im lặng | `with_idleness(30s)` | 1 partition không có event giữ watermark → alert cuối không bao giờ bắn |
| `tolerable-failed-checkpoints=0` (mặc định) | `3` | 1 lần S3 chậm không nên kill job đang chạy đúng |
| Job2 = PyFlink Parquet sink | consumer Python + pyarrow | đường lake không cần EOS; bỏ được mớ jar S3/Parquet |
| alert có `key=card_id` | alert không có Kafka key | PyFlink 1.18 chỉ nhận serializer phía Java; blocker idempotent theo `alert_id` nên thứ tự theo thẻ không cần |
| event-time lấy từ field JSON | lấy từ **timestamp của Kafka record** (generator set `timestamp_ms`) | PyFlink 1.18 bỏ qua Python timestamp assigner trong `from_source`; replay phải set `timestamp_ms` |
| JM + TM riêng | 1 container MiniCluster | cùng code job, đổi sang session cluster khi cần > 1 máy |
| MinIO cho lake | SeaweedFS (`chrislusf/seaweedfs`) sau cùng S3 API, cùng tên env `MINIO_*` | MinIO đã rút image community khỏi Docker Hub và trả 410 ở `dl.min.io`; SeaweedFS không cần container tạo bucket |
| checkpoint `s3://fraud-checkpoints` | volume `file:///checkpoints` | s3 cần plugin `flink-s3-fs-hadoop`; bật khi đã có cluster thật |

Thêm vào: `alerts` có `rule_id` + `transaction_time` nên đo p95 và đối soát được
(spec thiếu, khiến query đối soát ở §4.2 không chạy được).

## Đã kiểm chứng trên máy này

Chạy thật, không mock. Số đo 2026-12-13, Docker Desktop trên Windows, 8 core:

| Hạng mục | Kết quả |
|---|---|
| `scripts/verify.py` | **8/8 PASS** |
| generator | 525–535 tx/s (mục tiêu 500) |
| p95 detection latency | 4.8–5.8s (SLO1 < 8s) |
| alert trùng `alert_id` | 0 |
| auto-block mất thẻ | 0 |
| lake ↔ alert | 1.000/1.000 alert cũ có transaction trong parquet (100%) |
| lake freshness | flush 60s, file mới nhất 14–40s |
| kill/restart Flink | tự restore checkpoint, alert chạy tiếp, 0 trùng, 0 mất block |
| throughput trần của job | ~750 tx/s ở `FLINK_PARALLELISM=6` trên máy này |

## Giới hạn đã biết

- **R2 sẽ bắn rất nhiều**: 500 TPS / 10k thẻ = ~3 giao dịch/phút/thẻ = 15 giao dịch/5 phút,
  vượt ngưỡng 5. Đây đúng là rủi ro R-02 của spec, không phải bug. Chạy demo dài thì
  nâng `R2_MAX_COUNT` (vd 50) hoặc tăng `CARDS`.
- `shortcut:` R2 giữ timestamp trong list, không pre-aggregate như sliding window. Đủ cho
  ~15 event/thẻ/5 phút; nếu một thẻ có hàng nghìn event/cửa sổ thì đổi sang `MATCH_RECOGNIZE`.
- Lake là at-least-once, không dedup: query phải `row_number() over (partition by transaction_id)`.
- Không có DLQ: record hỏng bị log và bỏ (generator luôn đúng schema).
- Không có auth trên API, không Prometheus/kafka-exporter (Grafana chỉ đọc Postgres).
- Kill-TM test = `docker compose restart flink`; job tự restore checkpoint **hoàn chỉnh** mới
  nhất (checkpoint dở dang không có `_metadata` nên bị bỏ qua — đây là bug đã gặp và đã fix).
  Sau restart, job replay backlog; `verify.py` sẽ báo p95 cao cho tới khi đuổi kịp (~1–3 phút
  ở 500 TPS), nên chạy verify sau khi `docker compose logs flink` im lặng trở lại.
  Sau khi sửa code mà job crashloop: `RESTORE_CHECKPOINT=0 docker compose up -d flink`
  hoặc `docker compose down -v` để xoá checkpoint cũ.
- Job chỉ nhanh hơn nguồn ~40% (750 vs 525 tx/s) ở 6 parallelism. Nếu backlog quá lớn
  (job chết lâu), thời gian đuổi kịp tỉ lệ với backlog; đây là giới hạn thật của máy,
  không phải của kiến trúc.

## Lên 2k TPS / lên VM

Chỉ đổi env, không sửa code: `TPS`, `PARTITIONS`, `FLINK_PARALLELISM` (nên bằng
`PARTITIONS`), `CHECKPOINT_MS`, `STATE_BACKEND=rocksdb`, `CHECKPOINT_DIR=s3://...`.

**Chưa kiểm chứng 2k TPS.** Trần đo được ở đây là ~750 tx/s với 6 parallelism, nên 2k cần
thêm core hoặc chuyển phần chấm điểm sang Java/Table API (mỗi event hiện phải pickle state
sang Python). Trước khi tin số đo ở môi trường mới: `verify.py` phải xanh và check #2 phải
đạt `TPS`.
