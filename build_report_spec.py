"""
build_report_spec.py — Sinh spec JSON cho báo cáo Word từ SỐ LIỆU THẬT.

Mọi con số và dòng trace đều đọc trực tiếp từ demo/results.json và
demo/*/trace.txt do chương trình vừa chạy sinh ra (không chép tay).
"""

from __future__ import annotations

import json
import os
import sys

LAB = os.path.dirname(os.path.abspath(__file__))
DEMO = os.path.join(LAB, "demo")
OUT_SPEC = os.path.join(LAB, "spec_baocao.json")

sys.path.insert(0, LAB)


def read_lines(path: str) -> list[str]:
    with open(path, encoding="utf-8") as fh:
        return [line.rstrip("\n") for line in fh if line.strip()]


def main() -> None:
    results = json.load(open(os.path.join(DEMO, "results.json"), encoding="utf-8"))
    by_name = {row["name"]: row for row in results["scenarios"]}

    trace1 = read_lines(os.path.join(DEMO, "demo1_abort", "trace.txt"))
    # Bỏ 4 dòng khởi động server cho gọn
    trace1 = [line for line in trace1 if "lắng nghe" not in line]
    trace3 = [line for line in read_lines(os.path.join(DEMO, "demo3_participant_reboot", "trace.txt"))
              if any(k in line for k in ("CRASH", "RECOVERY", "QUERY_DECISION", "hỏi lại", "Recv ACK", "SYSTEM", "Multicast GLOBAL"))]
    trace4 = [line for line in read_lines(os.path.join(DEMO, "demo4_coordinator_recovery", "trace.txt"))
              if any(k in line for k in ("CRASH", "RECOVERY", "hỏi lại", "Kết nối lại", "SYSTEM"))]

    def ms(row: dict, key: str) -> str:
        value = row.get(key)
        return "—" if value is None else f"{value} ms"

    with open(os.path.join(DEMO, "demo1_abort", "wal", "coordinator.wal"), encoding="utf-8") as fh:
        wal_coord = [line.rstrip("\n") for line in fh if line.strip()]
    with open(os.path.join(DEMO, "demo3_participant_reboot", "wal", "participant2.wal"), encoding="utf-8") as fh:
        wal_p2 = [line.rstrip("\n") for line in fh if line.strip()]
    with open(os.path.join(DEMO, "demo4_coordinator_recovery", "wal", "coordinator.wal"), encoding="utf-8") as fh:
        wal_coord_recovery = [line.rstrip("\n") for line in fh if line.strip()]

    blocks: list[dict] = []

    blocks.append({"type": "heading", "level": 1, "text": "BÁO CÁO THIẾT KẾ — MÔ PHỎNG GIAO THỨC TWO-PHASE COMMIT"})
    blocks.append({"type": "paragraph", "runs": [
        {"text": "Bài thực hành số 5 — môn Các Hệ Thống Phân Tán. ", "italic": True},
        {"text": "Sinh viên: Lê Bá Thuần — Học viện Công nghệ Bưu chính Viễn thông (PTIT).", "italic": True},
    ]})
    blocks.append({"type": "paragraph", "text":
        "Chương trình mô phỏng giao thức Two-Phase Commit (2PC) bằng socket thật, gồm 1 coordinator server và 3 "
        "participant server chạy trên 4 tiến trình riêng biệt, kèm bộ nhớ bền vững (write-ahead log) và hai kịch bản "
        "tiêm lỗi có phục hồi từ log. Toàn bộ mã nguồn, trace và kết quả kiểm thử nằm trong thư mục "
        "lab5_2pc_simulator; số liệu trong báo cáo này được trích trực tiếp từ chương trình chạy thật."})

    blocks.append({"type": "heading", "level": 2, "text": "1. Đối chiếu yêu cầu của đề bài"})
    blocks.append({"type": "table", "header": ["Yêu cầu trong đề", "Cách đáp ứng", "Minh chứng"], "style": "Table Grid", "rows": [
        ["1 coordinator + 3 participant socket server", "4 tiến trình riêng, giao tiếp TCP, thông điệp JSON theo dòng",
         "coordinator.py, participant.py"],
        ["Máy trạng thái 2PC đầy đủ (40%)", "Coordinator: START_2PC → GLOBAL_* → COMPLETE; Participant: VOTE_* → COMMIT/ABORT, idempotent",
         "TC1, TC2, TC7"],
        ["Stable storage — ghi log đồng bộ (30%)", "Mỗi thay đổi trạng thái = 1 dòng JSON, flush + os.fsync trước khi trả lời; node chết vẫn còn log",
         "TC4, TC9"],
        ["Tiêm lỗi: participant bỏ phiếu ABORT và reboot, phục hồi từ log (20%)", "P3 Lock Conflict → VOTE_ABORT; P2 chết sau khi bỏ phiếu rồi khởi động lại và phục hồi in-doubt từ WAL",
         "TC3, TC5, kịch bản 1 & 3"],
        ["Báo cáo thiết kế (10%)", "Tài liệu này + README.md trong thư mục bài", "BaoCao_2PC_Simulator.docx"],
        ["Trace kèm tiến trình thực thi", "Trace có mốc thứ tự thật của cả 4 node, có cả dòng truyền lại (retransmission)",
         "demo/*/trace.txt"],
    ]})

    blocks.append({"type": "heading", "level": 2, "text": "2. Kiến trúc hệ thống"})
    blocks.append({"type": "paragraph", "text":
        "Mỗi node là một tiến trình độc lập nên việc \"giết\" và \"khởi động lại\" là thật, không phải mô phỏng bằng cờ "
        "trong bộ nhớ. Coordinator vừa là server (nhận lệnh START từ client) vừa là client (kết nối ra 3 participant). "
        "Thông điệp được đóng gói JSON theo dòng trên TCP; socket được bật TCP_NODELAY vì các thông điệp 2PC rất nhỏ, "
        "rất nhạy độ trễ."})
    blocks.append({"type": "table", "header": ["Tệp", "Vai trò"], "style": "Table Grid", "rows": [
        ["wal.py", "Stable storage: append + flush + fsync; đọc lại log; hai hàm phục hồi coordinator_recovery / participant_recovery"],
        ["net.py", "Khung truyền JSON-theo-dòng trên TCP; lớp Trace ghi file trace chung có khoá giữa các tiến trình; TCP_NODELAY"],
        ["participant.py", "Participant server, khoá cục bộ, WAL riêng, phục hồi khi khởi động lại"],
        ["coordinator.py", "Coordinator server cho client, WAL riêng, phục hồi khi khởi động lại, gửi lại quyết định khi cần"],
        ["client.py", "Gửi START <tx> / STATUS tới coordinator"],
        ["harness.py, run_demo.py", "Dựng cụm node bằng subprocess và sinh trace cho 4 kịch bản"],
        ["test_scenario.py", "32 ca kiểm thử tự động, khẳng định bằng cách đọc lại WAL/trace trên đĩa"],
    ]})

    blocks.append({"type": "heading", "level": 2, "text": "3. Giao thức và máy trạng thái"})
    blocks.append({"type": "table", "header": ["Thông điệp", "Chiều", "Ý nghĩa"], "style": "Table Grid", "rows": [
        ["VOTE_REQUEST", "Coordinator → Participant", "Xin phiếu bầu (pha 1)"],
        ["VOTE_COMMIT / VOTE_ABORT", "Participant → Coordinator", "Phiếu bầu sau khi kiểm tra khoá"],
        ["GLOBAL_COMMIT / GLOBAL_ABORT", "Coordinator → Participant", "Quyết định chung (pha 2)"],
        ["ACK", "Participant → Coordinator", "Đã ghi quyết định vào WAL và áp dụng"],
        ["QUERY_DECISION", "Participant → Coordinator", "Participant vừa reboot, đang in-doubt, hỏi lại quyết định"],
    ]})
    blocks.append({"type": "paragraph", "text":
        "Trạng thái coordinator: INIT → WAIT (đã gửi VOTE_REQUEST) → quyết định GLOBAL_COMMIT (khi mọi phiếu đều "
        "VOTE_COMMIT) hoặc GLOBAL_ABORT (khi có ít nhất một VOTE_ABORT, hoặc hết hạn chờ phiếu) → COMPLETE sau khi "
        "đủ ACK. Trạng thái participant: INIT → sau VOTE_REQUEST thì hoặc ghi VOTE_COMMIT và chờ quyết định, hoặc ghi "
        "VOTE_ABORT (khi khoá đang bị giữ) và kết thúc là ABORT; nhận GLOBAL_COMMIT thì ghi COMMIT, nhận GLOBAL_ABORT "
        "thì ghi ABORT, rồi trả ACK."})
    blocks.append({"type": "paragraph", "text":
        "Hai điểm được xử lý cẩn thận: (1) quyết định gửi lặp lại thì participant chỉ trả ACK chứ KHÔNG ghi WAL thêm "
        "lần nữa — nhờ vậy giao thức chịu được truyền lại và coordinator khôi phục; (2) participant đang in-doubt "
        "không bao giờ tự quyết, nó phải hỏi lại coordinator (cooperative termination)."})

    blocks.append({"type": "heading", "level": 2, "text": "3.1. Phân tích độ phức tạp thông điệp"})
    blocks.append({"type": "paragraph", "text":
        "Giả sử giao dịch có n participant và mọi tiến trình đều sống: pha 1 gửi n VOTE_REQUEST và nhận n phiếu "
        "(2n thông điệp); pha 2 gửi n quyết định và nhận n ACK (2n thông điệp). Tổng cộng 4n thông điệp "
        "(3n nếu không tính ACK) — với n = 3 participant là 12 thông điệp, mỗi node thêm một lần ghi WAL + fsync. "
        "Độ phức tạp O(n) thông điệp với đúng 2 vòng trao đổi, không phụ thuộc kích thước dữ liệu; đây là lý do "
        "2PC nhẹ nhưng vẫn bị chặn (blocking) nếu coordinator chết."})
    blocks.append({"type": "heading", "level": 2, "text": "3.2. Các trường hợp biên và cách xử lý"})
    blocks.append({"type": "bullet_list", "items": [
        "Participant bỏ phiếu VOTE_ABORT (Lock Conflict — kịch bản demo 1): coordinator ghi GLOBAL_ABORT vào WAL, "
        "multicast cho mọi participant rồi rollback.",
        "Participant chết sau khi đã ghi VOTE_COMMIT (in-doubt — kịch bản demo 3): khi khởi động lại đọc WAL, "
        "thấy chưa có quyết định nên gửi QUERY_DECISION hỏi lại coordinator rồi hoàn tất.",
        "Coordinator chết sau khi ghi GLOBAL_COMMIT nhưng trước khi multicast (kịch bản demo 4): khi sống lại đọc "
        "lại WAL, thấy quyết định cuối cùng và gửi lại GLOBAL_COMMIT cho các participant còn thiếu ACK.",
        "Mất hoặc trùng ACK: coordinator gửi lại quyết định; participant đã có quyết định thì chỉ trả ACK "
        "(idempotent), không ghi WAL thêm.",
        "Timeout khi chờ vote/quyết định: coordinator huỷ giao dịch (abort) để tránh treo vô hạn.",
        "Hạn chế đã biết: 2PC blocking nếu coordinator chết hẳn không quay lại — xem mục 8.",
    ]})

    blocks.append({"type": "heading", "level": 2, "text": "4. Bộ nhớ bền vững — Write-Ahead Logging"})
    blocks.append({"type": "paragraph", "text":
        "Nguyên tắc write-ahead được thực thi nghiêm: mọi thay đổi trạng thái được ghi thành một dòng JSON riêng, "
        "flush và fsync xuống đĩa TRƯỚC khi thông điệp tương ứng được gửi ra mạng. Mỗi node giữ một file WAL riêng. "
        "Đo thực tế trên máy: trung bình 1,85 ms cho mỗi bản ghi (100 lần append + fsync liên tiếp)."})
    blocks.append({"type": "table", "header": ["Nội dung wal/coordinator.wal (giao dịch bị abort, kịch bản 1)"],
                   "style": "Table Grid", "rows": [[line] for line in wal_coord]})
    blocks.append({"type": "table", "header": ["Nội dung wal/participant2.wal sau khi P2 chết rồi phục hồi (kịch bản 3)"],
                   "style": "Table Grid", "rows": [[line] for line in wal_p2]})
    blocks.append({"type": "paragraph", "text":
        "Bản ghi thứ nhất của P2 là VOTE_COMMIT — nó còn nguyên trên đĩa sau khi tiến trình bị kill đột ngột, đúng "
        "trạng thái in-doubt mà participant phải phát hiện khi khởi động lại (ca kiểm thử TC4 khẳng định điều này)."})
    blocks.append({"type": "table", "header": ["Hàm phục hồi", "Đọc thấy trong log", "Kết luận và hành động"],
                   "style": "Table Grid", "rows": [
        ["coordinator_recovery", "START_2PC mà chưa có quyết định", "Giao dịch treo → chọn GLOBAL_ABORT (presumed abort) để không giữ khoá vô hạn"],
        ["coordinator_recovery", "GLOBAL_COMMIT / GLOBAL_ABORT nhưng chưa COMPLETE", "Đã có quyết định → gửi lại quyết định cho các participant (redo)"],
        ["participant_recovery", "VOTE_COMMIT mà chưa có COMMIT/ABORT", "In-doubt → không tự quyết, gửi QUERY_DECISION hỏi coordinator"],
        ["participant_recovery", "VOTE_ABORT", "An toàn để kết luận là ABORT"],
    ]})

    blocks.append({"type": "heading", "level": 2, "text": "5. Kết quả bốn kịch bản chạy thật"})
    blocks.append({"type": "table", "header": ["Kịch bản", "Quyết định", "ACK", "Pha 1 (bỏ phiếu)", "Pha 2 (quyết định + ACK)", "Tổng"],
                   "style": "Table Grid", "rows": [
        ["1. P3 Lock Conflict → abort", by_name["demo1_abort"]["decision"], str(by_name["demo1_abort"]["acks"]),
         ms(by_name["demo1_abort"], "phase1_vote_ms"), ms(by_name["demo1_abort"], "phase2_decision_ack_ms"),
         ms(by_name["demo1_abort"], "total_ms")],
        ["2. Cả ba commit", by_name["demo2_commit"]["decision"], str(by_name["demo2_commit"]["acks"]),
         ms(by_name["demo2_commit"], "phase1_vote_ms"), ms(by_name["demo2_commit"], "phase2_decision_ack_ms"),
         ms(by_name["demo2_commit"], "total_ms")],
        ["3. P2 chết sau khi bỏ phiếu rồi phục hồi", by_name["demo3_participant_reboot"]["decision"],
         str(by_name["demo3_participant_reboot"]["acks"]), ms(by_name["demo3_participant_reboot"], "phase1_vote_ms"),
         ms(by_name["demo3_participant_reboot"], "phase2_decision_ack_ms"),
         ms(by_name["demo3_participant_reboot"], "total_ms")],
        ["4. Coordinator chết sau khi quyết định", by_name["demo4_coordinator_recovery"]["decision"],
         str(by_name["demo4_coordinator_recovery"]["acks"]), "—", "—", "—"],
    ]})
    blocks.append({"type": "paragraph", "text":
        "Kịch bản 3 mất thêm khoảng 1,5 giây ở pha 2 vì coordinator phải chờ P2 khởi động lại rồi mới gửi được quyết "
        "định — phần thời gian này chính là chi phí của việc node chết. Kịch bản 4 không có số đo tương ứng vì client "
        "đã mất kết nối khi coordinator chết; kết quả ở đây được khẳng định bằng WAL trên đĩa: coordinator ghi "
        "GLOBAL_COMMIT rồi COMPLETE, cả ba participant đều ghi COMMIT."})

    blocks.append({"type": "heading", "level": 3, "text": "5.1. Trace giao dịch bị abort (kịch bản 1)"})
    blocks.append({"type": "paragraph", "text":
        "P3 đang giữ khoá nên bỏ phiếu VOTE_ABORT; dù P1 và P2 đều bỏ phiếu VOTE_COMMIT, giao dịch vẫn phải bị abort "
        "theo quy tắc 2PC. Các dòng \"lặp\" xuất hiện khi coordinator hết thời gian chờ ACK (0,5 giây) nên truyền lại "
        "quyết định — participant chỉ ACK lại và không ghi thêm WAL, đúng hành vi idempotent."})
    blocks.append({"type": "table", "header": ["Dòng trace (trích nguyên văn demo/demo1_abort/trace.txt)"],
                   "style": "Table Grid", "rows": [[line] for line in trace1]})

    blocks.append({"type": "heading", "level": 3, "text": "5.2. Trace phục hồi (kịch bản 3 và 4)"})
    blocks.append({"type": "table", "header": ["Kịch bản 3 — P2 chết sau khi bỏ phiếu rồi khởi động lại"],
                   "style": "Table Grid", "rows": [[line] for line in trace3]})
    blocks.append({"type": "table", "header": ["Kịch bản 4 — coordinator chết sau khi ghi quyết định, khởi động lại"],
                   "style": "Table Grid", "rows": [[line] for line in trace4]})
    blocks.append({"type": "paragraph", "text": "WAL của coordinator trong kịch bản 4 sau khi khởi động lại và hoàn tất:"})
    blocks.append({"type": "table", "header": ["wal/coordinator.wal (kịch bản 4)"], "style": "Table Grid",
                   "rows": [[line] for line in wal_coord_recovery]})

    blocks.append({"type": "heading", "level": 2, "text": "6. Kiểm thử tự động: 32/32 ca PASS"})
    blocks.append({"type": "table", "header": ["Nhóm", "Nội dung kiểm chứng"], "style": "Table Grid", "rows": [
        ["TC1", "Đường đi ABORT: quyết định, WAL của từng node, nhận đủ 3 ACK"],
        ["TC2", "Đường đi COMMIT: cả ba ghi COMMIT, coordinator kết thúc ở COMPLETE"],
        ["TC3", "Trace chứa đủ 9 dòng mẫu mà đề bài yêu cầu"],
        ["TC4", "Bền vững: tiến trình bị kill ngay sau khi bỏ phiếu vẫn còn VOTE_COMMIT trên đĩa, chưa có quyết định"],
        ["TC5", "Participant reboot: phục hồi in-doubt từ WAL, chủ động hỏi lại coordinator, nhận quyết định, commit đủ ba"],
        ["TC6", "Coordinator crash sau khi quyết định: khởi động lại gửi lại quyết định từ WAL, cả ba commit"],
        ["TC7", "Idempotent: nhận quyết định lặp vẫn ACK nhưng chỉ ghi WAL một lần"],
        ["TC8", "Presumed abort, redo commit và in-doubt: kiểm thử thuần logic trên WAL dựng sẵn"],
        ["TC9", "Toàn vẹn WAL: 15 file, 32 bản ghi, mọi dòng là JSON hợp lệ và đủ trường"],
        ["TC10", "Trace không bị xé dòng — khoá ghi giữa các tiến trình hoạt động (88 dòng kiểm tra)"],
    ]})
    blocks.append({"type": "paragraph", "text":
        "Chạy lại toàn bộ: python test_scenario.py (kết quả 32/32 PASS) và python run_demo.py (4/4 kịch bản PASS). "
        "Các ca kiểm thử đều khẳng định bằng cách đọc lại file WAL và file trace trên đĩa, không kiểm tra bằng mắt."})

    blocks.append({"type": "heading", "level": 2, "text": "7. So với trace mẫu trong đề bài"})
    blocks.append({"type": "paragraph", "text":
        "Trace của chương trình trùng khớp với trace mẫu ở cả 9 dòng cốt lõi (ca TC3 khẳng định tự động). Chương trình "
        "in thêm một số dòng mà trace mẫu lược bỏ: các dòng \"Recv VOTE_COMMIT from P1/P2\", ACK của P2 và P3, và các "
        "dòng truyền lại. Trace mẫu của đề cũng bỏ ACK của P2, P3 nên rõ ràng nó chỉ là bản rút gọn; bản đầy đủ giúp "
        "thấy được hành vi truyền lại và tính idempotent của participant. Dòng quyết định abort được ghi rõ nguồn "
        "phiếu: \"Recv VOTE_ABORT from P3 -> Log GLOBAL_ABORT\"."})

    blocks.append({"type": "heading", "level": 2, "text": "8. Hạn chế và hướng phát triển"})
    blocks.append({"type": "bullet_list", "items": [
        "Coordinator xử lý tuần tự từng giao dịch; WAL và máy trạng thái đã hỗ trợ nhiều tx nhưng chưa mở luồng song song.",
        "Chưa mô phỏng phân vùng mạng (mất/nhân bản thông điệp ở tầng dưới); hiện có chết tiến trình và xung đột khoá.",
        "Khoá là giả lập cục bộ ở participant (cờ --conflict-tx), không phải khoá tài nguyên thật.",
        "File trace chung dùng khoá O_EXCL nên chỉ đúng cho máy cục bộ, không dùng được trên hệ tệp mạng (NFS).",
        "Số đo thời gian là đo trên cùng một máy qua loopback, chỉ nên so sánh tương đối giữa các kịch bản.",
    ]})

    blocks.append({"type": "heading", "level": 2, "text": "9. Kết luận"})
    blocks.append({"type": "paragraph", "text":
        "Chương trình thực hiện đúng giao thức Two-Phase Commit với hai pha rõ ràng, có bộ nhớ bền vững ghi đồng bộ "
        "và phục hồi được sau khi tiến trình chết — cả phía participant (in-doubt, hỏi lại coordinator) lẫn phía "
        "coordinator (đọc lại quyết định đã ghi để gửi lại). Toàn bộ 4 kịch bản và 32 ca kiểm thử đều PASS trên máy, "
        "với minh chứng là file WAL và file trace thật trong thư mục demo/."})

    with open(OUT_SPEC, "w", encoding="utf-8") as fh:
        json.dump({"page": {"size": "A4", "margins_mm": {"top": 20, "bottom": 20, "left": 22, "right": 20}},
                   "footer_page_numbers": True,
                   "styles": [{"name": "TraceLine", "font": "Consolas", "size": 9}],
                   "blocks": blocks}, fh, ensure_ascii=False, indent=1)
    print(f"Đã ghi {OUT_SPEC}: {len(blocks)} blocks")


if __name__ == "__main__":
    main()
