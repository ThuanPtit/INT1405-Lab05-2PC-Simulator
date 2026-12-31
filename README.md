# LAB 05 — Two-Phase Commit (2PC) Simulator (Sockets + WAL)

## 1. Thông tin trường, khoa và sinh viên

- **Khoa:** Công nghệ Thông tin 2
- **Trường:** Học viện Công nghệ Bưu chính Viễn thông – Phân hiệu Thành phố Hồ Chí Minh
- **Mã sinh viên:** N23DCCN059
- **Họ và tên:** Lê Bá Thuần
- **Email:** n23dccn059@student.ptithcm.edu.vn

## 2. Thông tin học phần

- **Mã học phần:** INT1405
- **Tên học phần:** Hệ thống Phân tán (Distributed Systems)

## 3. Bài giảng

Lecture 05 – Transaction Management, Concurrency Control, Recovery & Fault Tolerance.

## 4. Chương sách và phần/slide liên quan

- **Sách:** Tanenbaum & van Steen – **Chương 8** (Fault Tolerance).
- **Phần / Slide liên quan:** Module 3 & 4 (Slides 17–34: Distributed Commit Protocols & Recovery/WAL) và Module 5 (Slides 35–40: Lab).

## 5. Chủ đề kiến thức

Giao thức Two-Phase Commit (2PC), máy trạng thái Coordinator/Participant, stable storage (Write-Ahead Log — WAL), tiêm lỗi (crash) và phục hồi sau khi tiến trình chết.

## 6. Mô tả bài tập được giao

**Đề bài:** 1 Coordinator + 3 Participant socket servers with synchronous Write-Ahead Logging (WAL) and abort/reboot recovery.

Yêu cầu:

- Coordinator và 3 participant chạy như các tiến trình/socket server riêng.
- Giao thức 2PC đầy đủ: `VOTE_REQUEST` → `VOTE_COMMIT`/`VOTE_ABORT` → `GLOBAL_COMMIT`/`GLOBAL_ABORT` → `ACK`.
- Mọi thay đổi trạng thái được ghi **đồng bộ xuống WAL rồi fsync** trước khi gửi thông điệp ra mạng.
- Tiêm lỗi: participant bỏ phiếu `VOTE_ABORT` (xung đột khoá), participant chết sau khi đã bỏ phiếu (in-doubt) rồi khởi động lại, coordinator chết sau khi đã ghi quyết định nhưng trước khi multicast.
- Có báo cáo thiết kế khoảng 2 trang, phân tích độ phức tạp thông điệp và các trường hợp biên.

**Sản phẩm cần nộp:** mã nguồn coordinator & participant, file WAL, trace tiêm lỗi, báo cáo thiết kế.

**Rubric:**

- 2PC Protocol & State Machines (40%): đúng `VOTE_REQUEST`, `GLOBAL_COMMIT`, `GLOBAL_ABORT` và các chuyển trạng thái.
- Stable Storage Write-Ahead Logging (30%): ghi đồng bộ (append + fsync) trạng thái vào file WAL cục bộ trước khi gửi thông điệp.
- Failure Injection & Log Recovery Test (20%): mô phỏng participant `VOTE_ABORT` và crash/reboot phục hồi từ WAL.
- Design Report (10%): báo cáo thiết kế 2 trang, có độ phức tạp thông điệp và trường hợp biên.

## 7. Mục tiêu bài tập

- Cài đặt 2PC bằng socket thật (TCP) trên 4 tiến trình riêng, mỗi node có file WAL riêng (`wal/*.wal`).
- Đảm bảo nguyên tắc **write-ahead**: ghi WAL + fsync _trước_ khi gửi thông điệp.
- Chứng minh phục hồi đúng sau khi tiến trình chết ở các thời điểm khác nhau (participant in-doubt, coordinator trước khi multicast).
- Chứng minh giao thức chịu được thông điệp gửi lặp (idempotent khi nhận lại quyết định).

## 8. Công nghệ sử dụng

| Thành phần     | Công nghệ                                                                     |
| -------------- | ----------------------------------------------------------------------------- |
| Ngôn ngữ       | Python 3 (chỉ thư viện chuẩn, đã chạy trên Python 3.11, Windows 11)           |
| Giao tiếp      | TCP socket dạng JSON theo dòng (`net.py`)                                     |
| Bền vững       | Write-Ahead Log dạng JSON-lines: `flush()` + `os.fsync()` (`wal.py`)          |
| Tiêm lỗi       | Cờ dòng lệnh: `--conflict-tx`, `--crash-after-vote`, `--crash-after-decision` |
| Thư viện ngoài | **Không có**                                                                  |

| File                                        | Vai trò                                                                              |
| ------------------------------------------- | ------------------------------------------------------------------------------------ |
| `coordinator.py`                            | Tiến trình Coordinator: điều phối 2PC, ghi WAL, phục hồi sau crash                   |
| `participant.py`                            | Tiến trình Participant: bỏ phiếu, giữ khoá, ghi WAL, phục hồi in-doubt               |
| `client.py`                                 | Gửi yêu cầu giao dịch từ bên ngoài tới coordinator (`--start <tx>`, `--status`)      |
| `wal.py`                                    | Lớp đọc/ghi Write-Ahead Log (append + fsync)                                         |
| `net.py`                                    | Khung truyền thông điệp JSON qua TCP socket                                          |
| `harness.py`                                | Tiện ích chạy kịch bản demo (spawn tiến trình, gom trace)                            |
| `run_demo.py`                               | Chạy 4 kịch bản demo, sinh `demo/results.json` + trace từng kịch bản                 |
| `test_scenario.py`                          | 32 ca kiểm thử tự động (PASS/FAIL)                                                   |
| `build_report_spec.py` + `spec_baocao.json` | Sinh spec báo cáo Word từ số liệu chạy thật                                          |
| `BaoCao_2PC_Simulator.docx`                 | Báo cáo thiết kế (~4 trang, có mục 3.1 độ phức tạp thông điệp & 3.2 trường hợp biên) |
| `demo/`                                     | Kết quả chạy thật: `results.json` + `demo1..demo4` (trace + WAL)                     |
| `trace_output.log`                          | Log console của lần chạy demo                                                        |
| `run_test.bat`                              | Chạy nhanh trên Windows                                                              |

## 9. Hướng dẫn cài đặt môi trường

1. Cài Python 3.10+ và mở PowerShell mới:

   ```powershell
   python --version
   ```

2. Không cần cài thư viện ngoài.

## 10. Hướng dẫn thực thi chương trình

Chạy từ thư mục `lab5_2pc_simulator` (PowerShell):

```powershell
cd D:\HocPhan_2026-2027\CacHeThongPhanTan\giuaKy\lab5_2pc_simulator

python run_demo.py          # chạy 4 kịch bản, sinh trace + demo/results.json
python run_demo.py --only 1 # chỉ chạy kịch bản 1
python test_scenario.py     # 32 ca kiểm thử tự động (PASS/FAIL)
```

Chạy tay từng node (mở 4 terminal) để xem trực tiếp:

```powershell
python coordinator.py --port 5010 --participants 6011,6012,6013 --wal wal/coordinator.wal
python participant.py --id 1 --port 6011 --wal wal/participant1.wal
python participant.py --id 2 --port 6012 --wal wal/participant2.wal
python participant.py --id 3 --port 6013 --wal wal/participant3.wal --conflict-tx 101
python client.py --port 5010 --start 101     # khởi động giao dịch 101 từ bên ngoài
python client.py --port 5010 --status        # xem trạng thái WAL của coordinator
```

Cờ tiêm lỗi: `participant.py --conflict-tx <tx>` (gây Lock Conflict → `VOTE_ABORT`), `participant.py --crash-after-vote <tx>` (chết ngay sau khi bỏ phiếu), `coordinator.py --crash-after-decision <tx>` (chết ngay sau khi ghi quyết định, trước khi multicast).

**Kết quả mong đợi khi thành công:**

```plaintext
── Kết quả demo1_abort: quyết định = GLOBAL_ABORT | ACK = [1, 2, 3] | PASS = True
── Kết quả demo2_commit: quyết định = GLOBAL_COMMIT | ACK = [1, 2, 3] | PASS = True
── Kết quả demo3_participant_reboot: quyết định = GLOBAL_COMMIT | ACK = [1, 2, 3] | PASS = True
── Kết quả demo4_coordinator_recovery: quyết định = GLOBAL_COMMIT | ACK = [1, 2, 3] | PASS = True
Đã ghi demo/results.json: 4/4 kịch bản PASS
...
═══ KẾT QUẢ: 32/32 ca PASS ═══
```

**Lỗi thường gặp:**

| Triệu chứng                                  | Cách xử lý                                                     |
| -------------------------------------------- | -------------------------------------------------------------- |
| `OSError: [WinError 10048]` (port đang dùng) | Chạy lại sau vài giây hoặc đổi `--port`                        |
| `demo\results.json` không có                 | Chạy `python run_demo.py` từ đúng thư mục `lab5_2pc_simulator` |
| Còn file `demo/` cũ                          | Chạy lại `run_demo.py` sẽ ghi đè kết quả mới                   |
| Console lỗi font tiếng Việt                  | `chcp 65001`                                                   |

## 11. Kết quả thực thi và ảnh chụp màn hình

Chương trình đã chạy thật trên máy (Python 3.11, Windows 11), ảnh chụp nằm trong `screenshots/`:

| Ảnh | Chạy lệnh gì | Kết quả thấy trong ảnh | File sinh ra |
| --- | --- | --- | --- |
| `screenshots/demoLab5.png` | `python run_demo.py` (terminal trong VS Code) | Cuối **demo4_coordinator_recovery**: `[COORD] P2 hỏi lại quyết định Tx 104 -> GLOBAL_COMMIT`, `[P2] Recv GLOBAL_COMMIT -> Write COMMIT to WAL -> Reply ACK`, `[SYSTEM] Tx 104 Committed Cleanly (sau khi coordinator khôi phục).`; dòng kết quả **`Kết quả demo4_coordinator_recovery: quyết định = GLOBAL_COMMIT | ACK = [1, 2, 3] | PASS = True`** và **`Đã ghi ...\demo\results.json: 4/4 kịch bản PASS`** | `demo/results.json`, `demo/demo1_abort/`, `demo/demo2_commit/`, `demo/demo3_participant_reboot/`, `demo/demo4_coordinator_recovery/` (mỗi thư mục có `trace.txt` + WAL) |
| `screenshots/demo-results.png` | `python run_demo.py | Select-Object -Last 18` (chụp bổ sung trong console riêng) | 18 dòng cuối: 4 dòng `Kết quả demo1_abort / demo2_commit / demo3_participant_reboot / demo4_coordinator_recovery | quyết định = ... | PASS = True` và `Đã ghi demo/results.json: 4/4 kịch bản PASS` | (dùng lại file của lần chạy trên) |
| `screenshots/test-scenario.png` | `python test_scenario.py | Select-Object -Last 15` | Các dòng `PASS` của bộ 32 ca, kết thúc **`KẾT QUẢ: 32/32 ca PASS`** | `test_run/` (WAL + trace của bộ test) |

- `trace_output.log`: log console của lần chạy `run_demo.py`.
- `demo/results.json`: tổng hợp 4 kịch bản (quyết định, danh sách ACK, PASS/FAIL, đường dẫn trace).
- `demo/demo*/wal/*.wal`: Write-Ahead Log thật của coordinator và participant; `demo/demo*/trace.txt`: trace từng kịch bản (demo3 có các dòng `CRASH`, `RECOVERY`, `QUERY_DECISION`, `GLOBAL_COMMIT`).

## 12. Dữ liệu mẫu, file sinh ra và kết quả kiểm tra

Đã chạy lại khi hoàn thiện: `python test_scenario.py` → **`KẾT QUẢ: 32/32 ca PASS`**. `python run_demo.py` đã chạy trước đó → **`4/4 kịch bản PASS`** (log `demo/results.json`, ảnh `screenshots/demoLab5.png`).

| File / thư mục | Dữ liệu mẫu | Sinh ra khi chạy | Có trên GitHub |
| --- | --- | --- | --- |
| `run_demo.py` | 4 kịch bản mẫu: `demo1_abort` (P3 vote ABORT), `demo2_commit` (cả 3 commit), `demo3_participant_reboot` (P3 chết rồi khởi động lại, hỏi lại coordinator), `demo4_coordinator_recovery` (coordinator chết sau khi commit, participant P2 hỏi lại quyết định) | Tự chạy 4 tiến trình socket (coordinator + 3 participant), ghi `demo/results.json` và từng thư mục `demo/demo1..4/{trace.txt, wal/*.wal}` | Có |
| `test_scenario.py` | 32 ca kiểm thử gồm các trường hợp thường + biên (ABORT, commit, mất ACK, idempotent, presumed abort, WAL hỏng...) | Ghi `test_run/tc*/{trace.txt, wal}` | Có |
| `harness.py`, `net.py`, `coordinator.py`, `participant.py`, `client.py`, `wal.py` | — | Chạy thật qua TCP socket, WAL ghi xuống đĩa | Có |
| `spec_baocao.json`, `build_report_spec.py` | **File dữ liệu mẫu** để dựng báo cáo Word (`BaoCao_2PC_Simulator.docx`) từ bảng + sơ đồ | `build_report_spec.py` sinh lại `spec_baocao.json` và file `.docx` | `spec_baocao.json` có; `.docx.tmp` bị `.gitignore` |
| `trace_output.log`, `demo/results.json`, `demo/`, `test_run/` | — | Kết quả các lần chạy thật | Có |

Muốn xem kết quả mẫu: mở `demo/results.json` (4 kịch bản) hoặc `test_run/` (WAL + trace của 32 ca).
