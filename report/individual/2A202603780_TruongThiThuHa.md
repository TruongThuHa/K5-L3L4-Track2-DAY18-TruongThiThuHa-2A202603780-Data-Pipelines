# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trương Thị Thu Hà
- MSSV: 2A202603780
- Lớp: K5 L3B, Track2
- Repo bài nộp: https://github.com/TruongThuHa/K5-L3L4-Track2-DAY18-TruongThiThuHa-2A202603780-Data-Pipelines
- Commit được nộp: `426aa21` (code `lab/src/template.py` + log `lab/results/`); báo cáo ở commit kế tiếp
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.17, macOS 26.2, pytest 8.4.2 (pluggy 1.7.0)

## 2. Tóm tắt cách làm

Bài lab mô phỏng việc chép dữ liệu tiền thu hộ (COD) của LogiX-VN một cách an toàn: dữ liệu đi từ DB gốc → WAL (nhật ký mọi thay đổi) → CDC → Kafka → consumer → bảng đối soát. Mục tiêu là chứng minh bằng số liệu rằng đường ống không làm rơi đơn nào và không nhân đôi tiền, kể cả khi consumer bị sập giữa chừng. Em đã hoàn thành đủ CP0 và M1–M5 bằng cách viết 7 hàm trong `lab/src/template.py`; M3 có bốn lượt đối chứng: merge không crash, merge crash + replay, append không crash, append crash + replay.

Giới hạn mô phỏng: engine dùng SQLite trong RAM để mô phỏng WAL, replication slot, Kafka và Schema Registry; không phải một lượt vận hành Postgres / Kafka / Debezium thật.

## 3. Kết quả và bằng chứng

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) → `10 passed`; [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) → `18 passed`
- Commit: `426aa21`
- Trước khi làm TODO: `FROZEN OK: 17/17`, autograder `10 failed`. Sau khi làm: `FROZEN OK: 17/17`, autograder `10 passed`.

### M1 — Delete Visibility

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` → `2 passed`
- Kết quả quan sát:

| Luồng đọc | Kết quả |
|---|---|
| Batch đêm | 9 đơn: LX-1001 … LX-1008, LX-HOP-001; không có LX-DEL-001 |
| Batch thấy đơn bị xoá? | False |
| Batch thấy DELIVERY_FAILED? | False |
| CDC, chuỗi trạng thái LX-HOP-001 | CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED |
| CDC, tin xoá / tombstone của LX-DEL-001 | 1 tin `op = "d"` / 1 tombstone (`value = None`) |

Giải thích: batch đêm chỉ chụp trạng thái cuối cùng lúc nửa đêm. Đơn LX-DEL-001 đã bị xoá cứng nên không còn để chụp, còn trạng thái trung gian DELIVERY_FAILED của LX-HOP-001 đã bị ghi đè bởi COD_COLLECTED. CDC đọc WAL, tức nhật ký mọi thay đổi, nên thấy đủ lịch sử, gồm cả tin xoá. Tombstone là tin rỗng (`value = None`) đi kèm sau tin xoá để báo đơn đó đã bị xoá; vì vậy code phải kiểm tra `value` khác `None` trước khi đọc `op`.

### M2 — Transactional Outbox

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` → `3 passed`
- Kết quả quan sát:

| Tình huống | Bảng đơn | Bảng outbox |
|---|---:|---:|
| Ghi bình thường | 1 | 1 |
| Giả lập lỗi giữa 2 lần ghi (`Simulated mid-tx failure`) | 0 | 0 |

- Routing: topic `logix.outbox.event.Shipment`, key `LX-TEST`, partition 2, headers `{'event_id': 'evt-1', 'event_type': 'ShipmentCreated'}`

Giải thích: dual write là lỗi ghi đơn xong nhưng chưa ghi được sự kiện (hoặc ngược lại), làm hai bên bị lệch nhau. Transactional outbox ghi đơn và lá thư sự kiện vào bảng `outbox_events` trong cùng một transaction, nên hai lần ghi cùng commit hoặc cùng rollback; bảng kết quả cho thấy khi giả lập lỗi, cả hai bảng đều trống. Key là `aggregateid` (mã đơn) để mọi sự kiện của cùng một đơn đi vào cùng một partition, giữ đúng thứ tự.

### M3 — Crash-and-Replay Proof

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` → `2 passed`
- Bốn lượt đối chứng (crash sau 4 tin, trước khi commit offset):

| Lượt | Số dòng | Tổng COD (đ) | SHA-256 |
|---|---:|---:|---|
| 1. Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454…` |
| 2. Merge, crash + replay | 5 | 2.650.000 | `f5f296713454…` |
| 3. Append, không crash (baseline) | 12 | 7.850.000 | `36500a95a427…` |
| 4. Append, crash + replay | 16 | 10.900.000 | `dee53df504e0…` |

- `merge_matches_golden = true`, `append_corrupted = true`, `replay_extra_rows = 16 − 12 = 4`

Giải thích, tách hai nguyên nhân:

- **Sai do kiểu ghi append** (lượt 3, chưa cần crash): append thêm một dòng cho mọi tin, nên giữ cả bản cũ của LX-2001, giữ đơn đã bị xoá LX-2003 và giữ dòng LX-2002 bị gửi trùng → 12 dòng, 7.850.000 đ.
- **Sai thêm do replay** (lượt 4 so với lượt 3): consumer sập sau 4 tin khi chưa commit offset, nên khi chạy lại phải xử lý lại 4 tin đầu → thêm 4 dòng, lên 16 dòng.
- **Merge khớp golden**: mỗi mã đơn chỉ có 1 dòng, cộng với chốt LSN, nên chạy lại bao nhiêu lần cũng ra cùng kết quả (idempotent): 5 dòng, 2.650.000 đ, cùng SHA-256 với golden.

### M4 — Replication Slot Hygiene

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` → `1 passed`

| Chỉ số | Giá trị |
|---|---:|
| `lag_while_paused_bytes` (ngưỡng 32.768) | 50.918 |
| `alert_triggered` | true |
| `lag_after_heartbeat_bytes` | 0 |
| `retained_wal_after_drop_bytes` | 0 |

Giải thích: replication slot giữ vị trí mà connector đã đọc tới. Khi connector dừng mà slot vẫn còn, phần WAL phía sau vị trí đó bị giữ lại, nên lag tăng lên 50.918 byte, vượt ngưỡng 32.768 và báo động được bật. Heartbeat dùng khi connector vẫn còn cần: nó dời vị trí đã xác nhận tới mới nhất nên lag về 0. Drop slot kèm reclaim WAL dùng khi không cần CDC đó nữa: xoá slot và giải phóng WAL, nên lượng WAL bị giữ về 0.

### M5 — Schema Evolution BACKWARD

- Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` → `2 passed`

| Phiên bản | Kết quả | Version | Trường gây lỗi |
|---|---|---:|---|
| v1 baseline | Nhận | 1 | — |
| v2 thêm `cod_fee_vnd` có default 0 | Nhận | 2 | — |
| v3 thêm trường bắt buộc không default | Từ chối | — | `customs_clearance_code` |
| v4 đổi kiểu int → string | Từ chối | — | `cod_amount_vnd` |

Giải thích: BACKWARD nghĩa là người đọc dùng schema mới vẫn đọc được dữ liệu cũ. v2 thêm cột `cod_fee_vnd` có default 0, nên dữ liệu cũ thiếu cột này vẫn đọc được. v3 thêm cột bắt buộc `customs_clearance_code` không có default, nên dữ liệu cũ không có giá trị cho cột này. v4 đổi `cod_amount_vnd` từ int sang string, nên người đọc đang chờ một con số lại nhận về chữ. Version chỉ tăng khi schema được nhận. Đây là bộ kiểm giản lược của bài, không phải toàn bộ luật của Schema Registry thật.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện phần tham khảo Docker/dbt.

## 4. Quyết định kỹ thuật

Quyết định: commit offset **sau khi** ghi vào sink (at-least-once).

- Đầu vào: các tin CDC trên Kafka topic `logix.public.cod_shipments`. Đầu ra: bảng đối soát `cod_settlement`.
- Được: consumer sập giữa chừng cũng không mất tin, vì offset chưa được commit nên lần sau đọc lại từ chỗ cũ.
- Mất (đánh đổi): có thể nhận trùng tin, nên bảng đích phải idempotent (merge + chốt LSN). Không được commit offset trong khối `finally`, vì như vậy replay sẽ bỏ qua các tin chưa ghi.
- Phân biệt: trong production, offset do Kafka consumer group lưu; trong bài, `LocalKafkaBroker` mô phỏng việc này.

## 5. Khó khăn và cách xử lý

- Lỗi: em lỡ chạy lại lệnh `mkdir -p ~/AI20K/day18 && cd ~/AI20K/day18` nên Terminal lùi ra thư mục cha; `.venv` bị tạo nhầm ở `day18` và báo lỗi `No such file or directory: 'lab/config/requirements.txt'`.
- Cách xử lý: xoá `.venv` nhầm, `cd ~/AI20K/day18/lab18`, tạo lại `.venv` và cài lại pytest.
- Kiểm tra lại: `python lab/tools/check_frozen.py` báo `FROZEN OK: 17/17`, autograder `10 passed`.

## 6. Tự đánh giá và sử dụng AI

| Checkpoint | Điểm tối đa | Bằng chứng | Tự đánh giá |
|---|---:|---|---|
| M1 Delete Visibility | 15 | `-k m1` 2 passed + bảng M1 | Đạt |
| M2 Transactional Outbox | 20 | `-k m2` 3 passed + bảng M2 | Đạt |
| M3 Crash-and-Replay | 35 | `-k m3` 2 passed + 4 lượt đối chứng | Đạt cả 2 ý |
| M4 Slot Hygiene | 15 | `-k m4` 1 passed + bảng M4 | Đạt |
| M5 Schema BACKWARD | 15 | `-k m5` 2 passed + bảng M5 | Đạt |

Phần chưa làm: Stretch Docker/dbt (không bắt buộc).

Sử dụng AI: em dùng Claude để giải thích khái niệm, gợi ý code cho 7 hàm trong `template.py` và hướng dẫn từng bước chạy lệnh. Do đau tay không gõ được, Claude điền sẵn phần số liệu và bảng, soạn câu hỏi trắc nghiệm cho phần giải thích; em chọn đáp án và Claude ghép các đáp án em chọn thành văn bản báo cáo. Em tự kiểm chứng bằng autograder 10/10, test biên + FROZEN 18/18, `check_frozen.py` 17/17 và các lệnh in số liệu cho từng milestone.

## 7. Tài liệu tham khảo

- `docs/references/README.md`: PostgreSQL logical decoding; Debezium Outbox Event Router
- `docs/student_guide.md`, `docs/RUBRIC.md` của đề bài
