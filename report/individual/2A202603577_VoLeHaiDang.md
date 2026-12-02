# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Võ Lê Hải Đăng
- **MSSV:** `2A202603577`
- **Lớp:** `L3`
- **Repo bài nộp:** `https://github.com/HDang3825/K5-L3L4-Track2-DAY18-VoLehaiDang-2A202603577-Data-Pipelines.git`
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Hệ điều hành: Windows (`win32`)
  - Python: `3.11.4` 
  - Pytest: `8.4.2` 

---

## 2. Tóm tắt cách làm

Lab 18 mô phỏng vòng đời của pipeline **CDC (Change Data Capture) → Transactional Outbox → Idempotent Sink** trên môi trường cục bộ, bao gồm:

1. **Luồng CDC → Outbox → Sink:**
   - **CDC (M1):** Ghi nhận đầy đủ các sự kiện `INSERT`, `UPDATE`, `DELETE` và tombstone (`payload=None`) từ WAL, giúp giữ lại các trạng thái trung gian (như `DELIVERY_FAILED`) và bản ghi bị xóa cứng (`LX-DEL-001`) mà batch snapshot truyền thống bỏ sót.
   - **Transactional Outbox (M2):** Ghi bảng nghiệp vụ (`orders`) và bảng `outbox` trong cùng một transaction SQLite để đảm bảo tính nguyên tử (atomic), tránh lỗi dual-write. Sau đó, router định tuyến sự kiện ra đúng topic, gắn `key = aggregateid` để đảm bảo thứ tự theo partition và kèm đầy đủ headers.
   - **Idempotent Sink & Crash/Replay (M3):** Consumer đọc batch sự kiện và áp dụng vào sink theo cơ chế `merge` upsert/delete có kiểm tra LSN watermark để tránh ghi đè dữ liệu cũ hoặc hồi sinh bản ghi đã xóa, đối chứng với sink `append`. Thực hiện 4 lượt đối chứng crash/replay:
     - Lượt 1: Chạy bình thường không crash.
     - Lượt 2: Crash giữa chừng trước khi commit offset, sau đó replay lại các thông điệp chưa commit trên `merge` sink.
     - Lượt 3: Replay nhiều lần (multiple crashes) để kiểm chứng tính idempotent.
     - Lượt 4: Chạy trên `append` sink để chứng minh việc replay gây trùng lặp dữ liệu.
   - **Replication Slot Hygiene (M4):** Theo dõi `lag` của replication slot khi có hoạt động ghi nhưng consumer không tiến triển, gửi `heartbeat` để kéo `lag` về `0`, và thực hiện `drop slot` + `reclaim` để giải phóng `retained WAL` về `0`.
   - **Schema Evolution BACKWARD (M5):** Kiểm tra tính tương thích ngược (`BACKWARD`) khi nâng cấp schema qua các phiên bản `v1 → v2 → v3 → v4`.

2. **Giới hạn mô phỏng cục bộ:**
   - Engine của Lab 18 mô phỏng SQLite, Kafka topic/partition/offset, và PostgreSQL WAL/replication slot hoàn toàn trong bộ nhớ/cục bộ bằng Python, không có network latency thật, không có broker Kafka phân tán hay cơ chế lock/MVCC thực sự của PostgreSQL.

---

## 3. Kết quả và bằng chứng

- Mã nguồn chính: [`lab/src/template.py`](../../lab/src/template.py)
- Log kiểm thử lõi (10/10 passed): [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- Log kiểm thử mở rộng & frozen (18/18 passed): [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

- **Hàm triển khai:** `run_delete_visibility_drill` trong [`lab/src/template.py`](../../lab/src/template.py)
- **Lệnh kiểm tra:** `pytest -c lab/config/pytest.ini lab/tests/autograder/test_lab.py -k m1` (đã chạy toàn bộ trong `pytest-core.txt`)
- **Bằng chứng log:**
  - `test_m1_batch_misses_hard_delete_and_intermediate_state` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L8))
  - `test_m1_cdc_captures_delete_tombstone_and_intermediate_hops` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L9))
- **Giải thích kết quả:**
  - Batch snapshot chỉ đọc trạng thái cuối cùng tại thời điểm query nên không thấy đơn hàng `LX-DEL-001` và bỏ sót trạng thái trung gian `DELIVERY_FAILED`.
  - Luồng CDC đọc trực tiếp từ log thay đổi nên ghi nhận đầy đủ sự kiện `DELETE`, thông điệp tombstone đi kèm, và toàn bộ các bước chuyển trạng thái trung gian.

### M2 — Transactional Outbox

- **Hàm triển khai:** `write_order_and_outbox_atomic`, `route_outbox_event` trong [`lab/src/template.py`](../../lab/src/template.py)
- **Lệnh kiểm tra:** `pytest -c lab/config/pytest.ini lab/tests/autograder/test_lab.py -k m2` (đã chạy toàn bộ trong `pytest-core.txt`)
- **Bằng chứng log:**
  - `test_m2_outbox_atomic_commit_writes_both_tables` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L10))
  - `test_m2_outbox_rolls_back_both_on_failure_preventing_dual_write` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L11))
  - `test_m2_outbox_router_keys_by_aggregateid_for_partition_ordering` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L12))
- **Giải thích kết quả:**
  - Khi transaction thành công, cả hai bảng `orders` và `outbox` đều có dữ liệu.
  - Khi xảy ra lỗi giữa chừng, transaction rollback toàn bộ nên cả hai bảng đều rỗng, loại bỏ hoàn toàn tình trạng dual-write không nhất quán.
  - Router ánh xạ sự kiện đúng `topic`, gán `key` bằng `aggregateid` để đảm bảo các sự kiện cùng một thực thể luôn vào cùng partition và giữ đúng thứ tự, đồng thời gắn đầy đủ `headers`.

### M3 — Crash-and-Replay Proof

- **Hàm triển khai:** `consume_batch_with_sink`, `run_crash_and_replay_proof` trong [`lab/src/template.py`](../../lab/src/template.py)
- **Lệnh kiểm tra:** `pytest -c lab/config/pytest.ini lab/tests/autograder/test_lab.py -k m3` và `lab/tests/test_edge_cases.py`
- **Bằng chứng log:**
  - `test_m3_crash_and_replay_merge_sink_matches_golden_checksum` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L13))
  - `test_m3_crash_and_replay_detects_append_sink_corruption` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L14))
  - Các test edge cases về stale LSN, tombstone-only batch, multiple crashes, delete watermark đều `PASSED` ([`pytest-edge.txt`](../../lab/results/pytest-edge.txt#L8-L12))
- **Giải thích kết quả:**
  - Trên `merge` sink, sau khi crash và replay lại các thông điệp chưa commit offset, kết quả cuối cùng khớp hoàn toàn với golden dataset: **5 dòng**, tổng giá trị **2.650.000 đồng**, và **cùng mã băm SHA-256**.
  - Trên `append` sink, việc replay **4 thông điệp** làm số dòng tăng từ **12 lên 16 dòng**, chứng minh `append` thuần túy không có tính idempotent và sẽ làm sai lệch dữ liệu khi có crash/replay.

### M4 — Replication Slot Hygiene

- **Hàm triển khai:** `run_slot_hygiene_drill` trong [`lab/src/template.py`](../../lab/src/template.py)
- **Lệnh kiểm tra:** `pytest -c lab/config/pytest.ini lab/tests/autograder/test_lab.py -k m4`
- **Bằng chứng log:**
  - `test_m4_slot_hygiene_alerts_on_wal_growth_and_recovers` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L15))
- **Giải thích kết quả:**
  - Khi slot không được tiêu thụ, `lag` tăng vượt ngưỡng **32.768 byte** và kích hoạt cảnh báo.
  - Gửi `heartbeat` giúp cập nhật vị trí LSN của slot, đưa `lag` về **0**.
  - Thực hiện `drop slot` và `reclaim` giúp giải phóng `retained WAL` về **0**.

### M5 — Schema Evolution BACKWARD

- **Hàm triển khai:** `check_schema_evolution_backward` trong [`lab/src/template.py`](../../lab/src/template.py)
- **Lệnh kiểm tra:** `pytest -c lab/config/pytest.ini lab/tests/autograder/test_lab.py -k m5`
- **Bằng chứng log:**
  - `test_m5_schema_backward_accepts_additive_column_with_default` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L16))
  - `test_m5_schema_backward_rejects_required_column_without_default_and_type_change` — `PASSED` ([`pytest-core.txt`](../../lab/results/pytest-core.txt#L17))
- **Giải thích kết quả:**
  - `v1` và `v2` (thêm cột mới có giá trị `default`) được **chấp nhận** vì consumer dùng schema mới vẫn đọc được dữ liệu cũ.
  - `v3` (thêm trường bắt buộc không có `default`) và `v4` (thay đổi kiểu dữ liệu trường hiện có) bị **từ chối** kèm lý do và tên trường vi phạm cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua phần thực hành Docker/dbt stretch; tập trung hoàn thiện 5 milestone chính (M1–M5) và bộ test edge cases.

---

## 4. Quyết định kỹ thuật

- **Quyết định:** Áp dụng **LSN watermark** (bao gồm cả delete watermark) trong `consume_batch_with_sink` cho `merge` sink.
- **Đầu vào / Đầu ra:**
  - Đầu vào: Batch sự kiện CDC gồm `lsn`, `op` (`c`/`u`/`d`), `aggregateid`, và `payload` (hoặc `None` đối với tombstone).
  - Đầu ra: Trạng thái bảng đích tại sink được cập nhật nhất quán, không bị ghi đè bởi sự kiện có `lsn` cũ hơn hoặc bằng.
- **Đánh đổi:** Tốn thêm bộ nhớ/cột lưu `last_lsn` cho mỗi khóa (và watermark cho khóa đã xóa) để đổi lấy tính idempotent tuyệt đối khi crash/replay hoặc nhận sự kiện out-of-order.
- **Phân biệt Production vs Mô phỏng:** Trong production (như Debezium + Kafka Connect JDBC Sink / dbt), LSN đến từ PostgreSQL WAL thật và sink thường dùng bảng staging kết hợp `MERGE INTO` hoặc transaction trên DB đích; còn trong Lab 18, trạng thái sink và LSN được mô phỏng bằng cấu trúc dữ liệu Python trong bộ nhớ.

---

## 5. Khó khăn và cách xử lý

- **Khó khăn:** Khi xử lý các edge case của M3 (`test_delete_watermark_blocks_stale_and_equal_lsn_resurrection` và `test_tombstone_only_batch_does_not_crash_consumer`), nếu chỉ xóa bản ghi khỏi dictionary của `merge` sink mà không lưu lại LSN của thao tác xóa, thì khi replay lại một sự kiện `INSERT`/`UPDATE` cũ hơn (hoặc bằng LSN), bản ghi sẽ bị "hồi sinh" sai quy tắc. Ngoài ra, batch chỉ chứa tombstone (`payload=None`) dễ gây lỗi `AttributeError` hoặc `TypeError` nếu không kiểm tra `None`.
- **Cách xử lý:**
  1. Lưu riêng `delete_watermarks[key] = lsn` mỗi khi xử lý sự kiện `DELETE` để chặn mọi sự kiện có `lsn <= delete_watermarks[key]`.
  2. Thêm bước kiểm tra `payload is None` (tombstone) để bỏ qua cập nhật dữ liệu mà không làm crash consumer.
  3. Chạy lại toàn bộ `lab/tests/test_edge_cases.py` và `lab/tests/autograder/test_lab.py` để xác nhận 100% test pass.

---

## 6. Tự đánh giá và sử dụng AI

### Đối chiếu với `docs/RUBRIC.md`

| Tiêu chí | Tự đánh giá | Bằng chứng |
|---|---|---|
| CP1 / M1 — Delete Visibility (15đ) | Đạt 15/15 | `pytest-core.txt` (2/2 test M1 pass) |
| CP2 / M2 — Transactional Outbox (20đ) | Đạt 20/20 | `pytest-core.txt` (3/3 test M2 pass) |
| CP3 / M3 — Crash-and-Replay Proof (35đ) | Đạt 35/35 | `pytest-core.txt` (2/2 test M3 pass) + `pytest-edge.txt` |
| CP4 / M4 — Replication Slot Hygiene (15đ) | Đạt 15/15 | `pytest-core.txt` (1/1 test M4 pass) |
| CP5 / M5 — Schema Evolution BACKWARD (15đ) | Đạt 15/15 | `pytest-core.txt` (2/2 test M5 pass) |
| **Tổng điểm dự kiến** | **100/100** | Không sửa file trong `FROZEN.sha256` (`test_frozen.py` pass 13/13) |

### Sử dụng AI

- **Công cụ:** Trợ lý AI trong IDE.
- **Mục đích:** Hỗ trợ rà soát yêu cầu các milestone, kiểm tra edge cases 
- **Tự kiểm chứng:** Đã tự chạy toàn bộ test suite (`pytest-core.txt` đạt 10/10, `pytest-edge.txt` đạt 18/18), kiểm tra tính toàn vẹn `FROZEN.sha256` và đối chiếu từng con số trong báo cáo với log thực tế và làm cái báo nàyy

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và rubric nội bộ của Lab 18 (`docs/RUBRIC.md`)

