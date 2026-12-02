# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đỗ Quốc Khánh
- MSSV: 2A202603823
- Lớp: L3L4 - Track 2
- Repo bài nộp: https://github.com/dqk2210/K5-L3L4-Track2-DAY18-DoQuocKhanh-2A202603823-Data-Pipelines.git
- Commit được nộp: `cf4920b628f4f8b1a429568622463363764eb79c` (code M1–M5 & log `pytest`; commit cập nhật báo cáo đi kèm ngay sau trên nhánh `main`)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10, Windows (PowerShell), `pytest==8.4.2`

## 2. Tóm tắt cách làm

Trong Lab 18, mình hoàn thiện 7 hàm TODO cho 5 checkpoint (M1–M5) trên bộ dữ liệu LogiX-VN:

- **Luồng CDC → Outbox → Sink:** Bắt đầu từ việc đối chiếu đọc batch truyền thống với đọc WAL qua replication slot (M1), sau đó xử lý bài toán ghi đồng bộ hai bảng nghiệp vụ và outbox trong một ACID transaction rồi định tuyến qua `EventRouter` theo khóa `aggregateid` (M2). Ở phía consumer (M3), dữ liệu CDC được đọc theo thứ tự LSN, ghi xuống sink trước khi commit offset (at-least-once) để kiểm chứng khả năng chịu crash và replay của Merge sink so với Append sink. Cuối cùng là bài tập giữ vệ sinh replication slot khi connector tạm dừng (M4) và kiểm tra tương thích schema chiều `BACKWARD` (M5).
- **Bốn lượt đối chứng M3:** Chạy tách biệt 4 tổ hợp (Merge không crash, Merge crash+replay, Append không crash, Append crash+replay) để tách riêng sai số vốn có của bảng Append với phần dòng bị nhân bản thêm do replay.
- **Giới hạn mô phỏng:** Toàn bộ `SourceDatabase`, `wal_log`, `replication_slots`, `LocalKafkaBroker` và `LocalSchemaRegistry` trong `pipeline_engine.py` chạy bằng SQLite in-memory và cấu trúc Python thuần. Mô hình này giúp kiểm soát thứ tự LSN, mô phỏng crash và tính SHA-256 ổn định trên máy cá nhân nhưng không thay thế được việc vận hành cụm Postgres (`pgoutput`), Kafka KRaft, Debezium Connect hay Confluent Schema Registry thực tế.

## 3. Kết quả và bằng chứng

- Code bài làm: `../../lab/src/template.py`
- Log autograder (10/10 passed): `../../lab/results/pytest-core.txt`
- Log edge cases & FROZEN (18/18 passed): `../../lab/results/pytest-edge.txt`
- Kiểm tra file khóa: `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (2/2 PASSED, xem tổng hợp trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát:**
  - Khi chạy `extract_nightly_batch(since_ts_ms=0)`, bảng `cod_shipments` chỉ còn 9 vận đơn (`LX-1001` đến `LX-1008` và `LX-HOP-001`). Vận đơn `LX-DEL-001` bị xóa cứng nên `batch_saw_delete = False`. Vận đơn `LX-HOP-001` chỉ hiện trạng thái cuối `COD_COLLECTED` nên `batch_saw_intermediate_failed = False`.
  - Khi đọc qua `read_cdc_events("logix_m1_slot", include_tombstones=True)`, luồng CDC ghi nhận đủ lịch sử `cdc_hop_statuses = ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`, sự kiện xóa `op='d'` tại `lsn=14` kèm `before` của `LX-DEL-001`, và 1 bản ghi tombstone (`key='LX-DEL-001'`, `value=None`).
  - Trong code phải kiểm tra `isinstance(e["value"], dict)` trước khi đọc `op` hoặc `after` để không bị `TypeError` khi gặp tombstone.

### M2 — Transactional Outbox

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` (3/3 PASSED, trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát:**
  - Khi `fail_after_order=False`, `write_order_and_outbox_atomic` dùng `with db.transaction():` để insert cả `cod_shipments` và `outbox_events` rồi commit cùng lúc, hai bảng đều có 1 dòng.
  - Khi `fail_after_order=True`, `RuntimeError` được ném ra ngay sau `insert_shipment` làm transaction rollback toàn bộ, kết quả cả `cod_shipments` lẫn `outbox_events` đều 0 dòng, tránh được lỗi dual write.
  - `route_outbox_event` gửi sự kiện vào topic `logix.outbox.event.Shipment` với `key = aggregateid` (`LX-KEY-99`), payload được parse từ JSON string sang dict và giữ nguyên `headers` (`event_id`, `event_type`). Nhờ key cố định, 3 sự kiện liên tiếp (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) đều rơi vào cùng 1 partition và giữ đúng thứ tự.

### M3 — Crash-and-Replay Proof

- **Lệnh kiểm tra:**
  - `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (2/2 PASSED, trong `../../lab/results/pytest-core.txt`)
  - `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` (5/5 PASSED, trong `../../lab/results/pytest-edge.txt`)
- **Bảng đối chứng 4 lượt trên `logix_cod_events.jsonl` (`crash_after_n=4`):**

| Lượt đối chứng | Kiểu sink | Crash / Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | Merge (upsert) | Không crash | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | Merge (upsert) | Crash sau 4 msg, replay | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | Append (insert) | Không crash | 12 | 7,850,000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | Append (insert) | Crash sau 4 msg, replay | 16 | 10,900,000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích:**
  - Ở lượt Merge, consumer ghi sink trước rồi mới commit offset; khi crash ở thông điệp thứ 4, offset chưa được commit nên lần chạy lại đọc từ đầu. Nhờ upsert theo `shipment_id` kết hợp LSN guard và delete watermark trong `CodSinkTable`, dữ liệu sau replay khớp 100% Golden Run (`5` dòng, `2,650,000` đồng, cùng SHA-256).
  - Ở lượt Append, ngay cả khi không crash (Baseline) bảng đã có `12` dòng và tổng `7,850,000` đồng vì mọi lệnh `u` đều chèn thêm dòng mới và lệnh `d` bị bỏ qua. Khi crash ở thông điệp thứ 4 và replay, 4 sự kiện đầu bị ghi lặp lại khiến tổng số dòng tăng từ `12` lên `16` (`replay_extra_rows = 4`) và tổng COD đội lên `10,900,000` đồng.

### M4 — Replication Slot Hygiene

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` (1/1 PASSED, trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát:**
  - Khi gọi `pause_connector("logix_cod_slot")` và ghi 12 sự kiện nhiễu vào `audit_noise` (bảng không thuộc publication), slot không xác nhận tiến lên nên WAL bị giữ lại tăng lên `lag_while_paused_bytes = 50918` (> ngưỡng `32768`, `alert_triggered = True`).
  - Khi khôi phục theo cách A (`resume_connector` + `emit_heartbeat`), `confirmed_flush_lsn` được đẩy qua các LSN nhiễu, đưa `lag_after_heartbeat_bytes` về `0`.
  - Khi dừng dài hạn theo cách B (`drop_replication_slot` + `reclaim_wal`), `retained_wal_after_drop_bytes` giảm về `0`.

### M5 — Schema Evolution BACKWARD

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` (2/2 PASSED, trong `../../lab/results/pytest-core.txt`).
- **Kết quả quan sát:**
  - `v1_baseline`: đăng ký thành công (`compatible=True, registered_version=1`).
  - `v2_additive_with_default`: thêm `cod_fee_vnd` (`required=False, default=0`) nên tương thích (`compatible=True, registered_version=2`).
  - `v3_breaking_required_no_default`: thêm `customs_clearance_code` (`required=True`, không có `default`) → bị từ chối (`compatible=False, registered_version=None, breaking_fields=['customs_clearance_code']`).
  - `v4_breaking_type_change`: đổi kiểu `cod_amount_vnd` từ `int` sang `string` → bị từ chối (`compatible=False, registered_version=None, breaking_fields=['cod_amount_vnd']`).
  - Lưu ý đây là tập quy tắc `BACKWARD` giản lược cho bài lab (chỉ kiểm thêm trường bắt buộc thiếu default và đổi type), không đại diện cho toàn bộ quy tắc Avro/Protobuf trên Schema Registry production.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Đã đọc qua các file cấu hình mẫu trong `../../docs/references/docker/`:
  - `docker-compose.yml` cấu hình Postgres 18 với `wal_level=logical`, `max_slot_wal_keep_size=2GB` và Kafka 4.3.0 chạy chế độ KRaft (không dùng ZooKeeper).
  - `debezium-postgres-connector.json` dùng `pgoutput`, bật `tombstones.on.delete`, `heartbeat.action.query` ghi định kỳ vào bảng thuộc publication (`public.debezium_heartbeat`) để đẩy `confirmed_flush_lsn` vượt qua các WAL phát sinh từ bảng ngoài publication, và SMT `EventRouter` định tuyến outbox theo `aggregatetype` + `aggregateid`.
  - `dbt_fct_cod_settlement.sql` dùng `incremental_strategy='merge'`, `on_schema_change='append_new_columns'`, lọc `where op is not null` để bỏ tombstone và dùng `row_number()` theo `lsn desc` để lấy bản ghi mới nhất trước khi merge.

## 4. Quyết định kỹ thuật

- **Quyết định chọn cơ chế ghi sink trước khi commit offset kết hợp Idempotent Merge (M3):**
  - *Đầu vào / Đầu ra:* Đầu vào là luồng sự kiện Kafka đọc theo thứ tự LSN từ `logix_cod_events.jsonl`; đầu ra là bảng `cod_settlement` với trạng thái cuối cùng chính xác cho từng `shipment_id`.
  - *Đánh đổi:* Không commit offset trước khi ghi sink (vì nếu crash sẽ mất dữ liệu — at-most-once). Chọn at-least-once chấp nhận việc thông điệp có thể bị xử lý lặp lại khi replay, đổi lại phải thiết kế sink có khả năng idempotent (upsert theo khóa chính `shipment_id` + kiểm tra `lsn` tăng dần + giữ watermark xóa để không làm sống lại dòng đã delete).
  - *Khác biệt với production:* Trong môi trường thực tế, việc deduplicate và giữ LSN watermark thường đặt trong warehouse/lakehouse (ví dụ model incremental merge của dbt hoặc Delta/Iceberg MERGE), đồng thời cần quan tâm thêm đến dead-letter queue và retention của Kafka topic thay vì chỉ một vòng lặp Python trên bộ nhớ.

## 5. Khó khăn và cách xử lý

- **Lỗi push Git ban đầu:** Lúc chạy `git remote add origin` gặp lỗi `remote origin already exists` và `403` do `origin` mặc định vẫn trỏ về repo đề bài `VinUni-AI20k/...`. Đã xử lý bằng `git remote set-url origin <url-repo-ca-nhan>` và kiểm tra lại bằng `git remote -v`.
- **Xử lý tombstone và `commit_offset` trong M3:** Ban đầu cần chú ý nếu bỏ qua tombstone mà không cộng biến đếm `processed` hoặc không cập nhật `max_offset_by_partition` thì batch chỉ chứa tombstone sẽ không commit offset (gây fail ở `test_tombstone_only_batch_does_not_crash_consumer`). Đã tách rõ bước cập nhật offset và bước xử lý payload (`if msg.value is not None:`), đồng thời chỉ commit offset sau khi vòng lặp chạy hết không crash.

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo `docs/RUBRIC.md`:**
  - CP1 / M1 (15/15): Đã hoàn thành, pass 2/2 test, giải thích rõ Batch vs CDC.
  - CP2 / M2 (20/20): Đã hoàn thành, pass 3/3 test, chứng minh rollback và partition ordering.
  - CP3 / M3 (35/35): Đã hoàn thành, pass 2/2 test autograder và 5/5 test edge cases, đủ 4 lượt đối chứng.
  - CP4 / M4 (15/15): Đã hoàn thành, pass 1/1 test, kiểm chứng heartbeat và drop slot.
  - CP5 / M5 (15/15): Đã hoàn thành, pass 2/2 test, kiểm chứng đủ v1–v4.
  - Tổng tự đánh giá: **100/100** (đủ điều kiện đạt ≥ 75 và qua cả 2 tiêu chí M3).
- **Sử dụng AI:** Có dùng AI để hỏi khái niệm CDC/Outbox/Schema Evolution, rà soát yêu cầu đề bài và tham khảo gợi ý triển khai các hàm TODO trong `template.py`. Toàn bộ code, file khóa (`check_frozen.py`) và các bộ test `pytest` đều được tự chạy kiểm chứng trực tiếp trên máy cá nhân, đối chiếu số liệu thực tế trước khi lưu log vào `lab/results/` và tự hoàn thiện báo cáo.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và cấu hình tham khảo trong repo: `README.md`, `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/references/README.md`, `docs/references/docker/`.
