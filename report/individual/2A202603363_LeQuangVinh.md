# Báo cáo cá nhân — Lab 18: CDC, outbox và khôi phục sau crash

## 1. Thông tin bài nộp

**LeQuangVinh** · MSSV **2A202603363** · K5-L3A · Track 2. Bài chạy trên Windows 11 build 26200 với Python 3.12.10 và pytest 8.4.2. Bản nộp trên nhánh `main` mang thông điệp commit `Complete Day 18 Track 2 Data Pipelines assignment`. [Repository cá nhân](https://github.com/lequangvinh21/K5-L3L4-Track2-DAY18-LeQuangVinh-03363-Data-Pipelines)

## 2. Cách làm

Bài dùng dữ liệu vận đơn LogiX-VN và engine SQLite cục bộ. M1 đọc cùng một chuỗi thay đổi qua snapshot và WAL. M2 ghi vận đơn cùng sự kiện outbox rồi định tuyến sự kiện vào broker theo mã vận đơn. M3 dùng luồng CDC riêng từ JSONL để bốn lượt đối chứng có đầu vào giống nhau. M4 đo lượng WAL bị giữ khi connector dừng. M5 kiểm tra schema mới với phiên bản gần nhất đã được chấp nhận. [Mã triển khai](../../lab/src/template.py)

## 3. Kết quả và bằng chứng

### M1 — Khả năng quan sát thao tác xóa

Slot bắt đầu ở LSN 0 trước khi nạp dữ liệu nên đọc được cả lịch sử. Snapshot cuối còn 9 vận đơn, thiếu vận đơn đã xóa `LX-DEL-001`. CDC ghi sự kiện xóa ở LSN 14 với ảnh trước khi xóa, tiếp đến là tombstone có cùng key và value bằng null. Với `LX-HOP-001`, snapshot chỉ thấy COD_COLLECTED. CDC ghi đủ CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED. [Số đo M1](../../lab/results/milestone-evidence.json)

### M2 — Tính nguyên tử của outbox

Hai lần ghi dùng chung một transaction. Tiêm lỗi sau khi ghi vận đơn khiến SQLite rollback, để lại 0 vận đơn và 0 sự kiện outbox. Lượt commit thành công tạo 1 dòng ở mỗi bảng. Router chọn topic theo loại aggregate và dùng aggregate ID làm key để các cập nhật của cùng vận đơn vào cùng partition. Sự kiện đo được vào topic `logix.outbox.event.Shipment`, key `LX-PROOF`, partition 5, với headers `event_id=evt-proof` và `event_type=ShipmentCreated`. [Số đo M2](../../lab/results/milestone-evidence.json)

### M3 — Crash trước khi commit offset

Mỗi lượt dùng broker và sink mới. Ở hai lượt có lỗi, consumer đã xử lý bốn thông điệp khi bị dừng trước khi commit offset. Consumer chạy lại trên cùng broker và sink của lượt đó.

| Sink | Lượt chạy | Số dòng cuối | Tổng COD (đồng) |
|---|---|---:|---:|
| Merge | Golden, chạy liền mạch | 5 | 2.650.000 |
| Merge | Crash rồi replay | 5 | 2.650.000 |
| Append | Chạy liền mạch | 12 | 7.850.000 |
| Append | Crash rồi replay | 16 | 10.900.000 |

Hai lượt merge cùng có SHA-256 `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56`. Checksum kiểm tra cả nội dung snapshot, kể cả khi hai tổng tiền tình cờ bằng nhau. Append lưu thêm dòng cho mỗi lần ghi và giữ các dòng lịch sử sau delete. Ngay ở lượt chạy liền mạch, append đã cao hơn golden 7 dòng và 5.200.000 đồng. So hai lượt append cho thấy **riêng replay làm tăng 4 dòng và 3.050.000 đồng**. [Số đo và checksum của bốn lượt](../../lab/results/milestone-evidence.json)

### M4 — Replication slot và WAL

Khi connector tạm dừng, 12 lần ghi ngoài publication làm lag tăng lên 50.918 byte, vượt ngưỡng cảnh báo 32.768 byte. Khi connector tiếp tục, heartbeat đẩy vị trí xác nhận về cuối WAL, đưa lag về 0 byte. Khi kết thúc luồng đọc, drop slot rồi reclaim giải phóng WAL còn giữ, còn 0 byte. Bỏ slot cũng bỏ vị trí đọc đã lưu cho connector. [Số đo M4](../../lab/results/milestone-evidence.json)

### M5 — Tương thích schema BACKWARD

Registry nhận v1 và v2. V2 thêm `cod_fee_vnd` với default 0 để consumer mới đọc được bản ghi cũ thiếu trường này. Registry từ chối v3 vì trường bắt buộc mới `customs_clearance_code` thiếu default, và từ chối v4 vì `cod_amount_vnd` đổi từ int sang string. Cả hai lần từ chối đều không đăng ký version, nên v2 vẫn là mốc so sánh. [Số đo M5](../../lab/results/milestone-evidence.json)

## 4. Quyết định kỹ thuật và giới hạn

Consumer xử lý theo LSN, ghi sink trước, rồi mới commit offset tiếp theo của từng partition sau khi cả batch hoàn tất. Cách này cho phép giao lại thông điệp đã ghi nếu crash. Merge upsert theo mã vận đơn và kiểm tra LSN để sự kiện cũ không ghi đè trạng thái mới. Khi xóa, sink lưu LSN của lần xóa để chặn sự kiện cũ hoặc cùng LSN tạo lại vận đơn. Vì vậy replay cùng dữ liệu giữ nguyên trạng thái cuối của merge. Tombstone vẫn được tính vào offset dù không tạo dòng trong sink. [Consumer](../../lab/src/template.py) · [Cơ chế merge và xóa](../../lab/src/pipeline_engine.py)

Kết quả chứng minh tính idempotent của merge với cơ chế giao ít nhất một lần trong kịch bản consumer crash của lab. Broker, slot và registry đều được mô phỏng cục bộ. Phần Docker/dbt tùy chọn nằm ngoài phạm vi thực nghiệm.

## 5. Lỗi quan sát được và cách kiểm tra lại

Ở bản starter, test batch chỉ chứa tombstone thất bại vì consumer trả về 0 thông điệp đã xử lý. Bản hoàn thiện bỏ qua thao tác ghi khi value bằng null, vẫn đếm thông điệp và commit offset cuối batch. Test biên xác nhận consumer xử lý 1 thông điệp, sink còn 0 dòng và lần poll sau rỗng. Các test khác kiểm cả LSN cũ sau delete và replay tại nhiều vị trí crash. [Test biên](../../lab/tests/test_edge_cases.py) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

## 6. Tự đánh giá và sử dụng AI

Ước tính M1 đạt 15/15, M2 đạt 20/20, M3 đạt 35/35, M4 đạt 15/15 và M5 đạt 15/15. Tổng dự kiến **100/100** dựa trên các tiêu chí hành vi và bằng chứng ở mục 3. Điểm chính thức do TA đánh giá. [Rubric](../../docs/RUBRIC.md)

Codex trực tiếp triển khai 7 TODO, chạy kiểm thử, thu số đo và viết báo cáo từ code, log và evidence thực tế. Việc kiểm chứng do Codex thực hiện bằng checker FROZEN, starter smoke, autograder, bộ edge/FROZEN và toàn bộ suite. Hai log bắt buộc ghi nhận 10 test core và 18 test edge/FROZEN đạt. Toàn bộ suite có 33 test đạt, gồm thêm 5 test kiểm tra tài liệu và cấu hình. [Log core](../../lab/results/pytest-core.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

## 7. Tài liệu tham khảo

Yêu cầu triển khai và cách kiểm chứng lấy từ tài liệu trong repo. [Checkpoints](../../docs/CHECKPOINTS.md) · [Bài tập](../../docs/exercises.md) · [Hướng dẫn học viên](../../docs/student_guide.md) · [Quy định nộp bài](../../docs/SUBMISSION.md)
