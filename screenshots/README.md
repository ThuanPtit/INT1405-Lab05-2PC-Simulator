# Ảnh minh chứng — LAB 05 — Two-Phase Commit (2PC) Simulator

Thư mục này đang **trống** (chưa có ảnh thực tế). Chụp trên máy của bạn rồi lưu đúng tên dưới đây.

| Tệp | Cách chụp | Phải thấy gì |
|---|---|---|
| `demo-results.png` | Trong `lab5_2pc_simulator` chạy `python run_demo.py`; chụp 6 dòng cuối terminal | 4 dòng `Kết quả demo1..demo4 ... PASS = True` và dòng `Đã ghi demo/results.json: 4/4 kịch bản PASS` |
| `test-scenario.png` | Chạy `python test_scenario.py`; chụp dòng cuối terminal | Dòng `═══ KẾT QUẢ: 32/32 ca PASS ═══` |
| `demo3-trace.png` | Mở `demo\demo3_participant_reboot\trace.txt` bằng Notepad; chụp phần phục hồi | Thấy các dòng `CRASH`, `RECOVERY`, `QUERY_DECISION`, `GLOBAL_COMMIT` |
| `design-report.png` | Mở `BaoCao_2PC_Simulator.docx`, chụp trang có mục 3.1/3.2 | Mục `3.1. Phân tích độ phức tạp thông điệp` và `3.2. Các trường hợp biên` |

## Cách chụp nhanh trên Windows

1. `Win + Shift + S` → chọn vùng → lưu vào thư mục này với tên đúng bảng trên.
2. Hoặc `Win + PrtSc` (chụp toàn màn hình, ảnh vào `Pictures\Screenshots`), rồi copy sang đây và đổi tên.
3. Sau khi có ảnh: mở `../README.md`, mục 11, thay ghi chú bằng `![mô tả](screenshots/<tên>.png)` v.v.

Không dùng ảnh từ Internet hoặc ảnh dựng lại từ kết quả không chạy.
