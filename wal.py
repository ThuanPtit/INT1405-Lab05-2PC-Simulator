"""
wal.py — Stable storage cho bài lab 2PC.

Nguyên tắc write-ahead: KHÔNG gửi thông điệp nào ra mạng trước khi trạng thái
tương ứng đã nằm trên đĩa. Mỗi bản ghi được ghi thành MỘT dòng JSON, rồi
flush + fsync ngay — nếu tiến trình bị kill đột ngột, dữ liệu vẫn còn.

Mỗi nút (coordinator, từng participant) có một file WAL riêng:
    wal/coordinator.wal
    wal/participant1.wal
"""

from __future__ import annotations

import json
import os
import time

# ── Các trạng thái hợp lệ (dùng chung cho state machine và thống kê) ──────────
COORD_STATES = ("START_2PC", "GLOBAL_COMMIT", "GLOBAL_ABORT", "COMPLETE")
PARTICIPANT_STATES = ("VOTE_COMMIT", "VOTE_ABORT", "COMMIT", "ABORT")

# Trạng thái mà người ta KHÔNG thể quyết định một mình (in-doubt)
PARTICIPANT_IN_DOUBT = "VOTE_COMMIT"


class WriteAheadLog:
    """Append-only log, ghi đồng bộ xuống đĩa trước mỗi lần trả lời."""

    def __init__(self, path: str, node: str) -> None:
        self.path = os.path.abspath(path)
        self.node = node
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._fh = open(self.path, "a", encoding="utf-8")

    def append(self, tx: int, state: str, **extra) -> dict:
        """Ghi 1 bản ghi rồi fsync. Trả về bản ghi để in ra trace."""
        record = {"ts": round(time.time(), 4), "node": self.node, "tx": tx, "state": state}
        record.update(extra)
        self._fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())  # điểm mấu chốt: bền vững trước khi gửi đi
        return record

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.close()

    # ── Đọc lại log (dùng cho recovery và cho kiểm thử) ──────────────────────
    @staticmethod
    def read(path: str) -> list[dict]:
        """Đọc toàn bộ bản ghi. Dòng hỏng bị bỏ qua kèm cảnh báo."""
        if not os.path.exists(path):
            return []
        records: list[dict] = []
        with open(path, encoding="utf-8") as fh:
            for lineno, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    print(f"[WAL] CẢNH BÁO: dòng {lineno} trong {path} không phải JSON hợp lệ")
        return records

    @staticmethod
    def state_map(path: str) -> dict[int, str]:
        """Trạng thái cuối cùng của từng giao dịch có trong log."""
        states: dict[int, str] = {}
        for rec in WriteAheadLog.read(path):
            states[int(rec["tx"])] = rec["state"]
        return states

    @staticmethod
    def states_of(path: str, tx: int) -> list[str]:
        """Chuỗi trạng thái của MỘT giao dịch, theo đúng thứ tự đã ghi xuống log."""
        return [rec["state"] for rec in WriteAheadLog.read(path) if int(rec["tx"]) == tx]

    @staticmethod
    def dump(path: str) -> str:
        """Bản in gọn của file WAL để dán vào báo cáo."""
        return "\n".join(json.dumps(r, ensure_ascii=False) for r in WriteAheadLog.read(path))


# ── Recovery: đọc log và cho biết phải làm gì tiếp ───────────────────────────
def coordinator_recovery(path: str) -> dict[int, str]:
    """
    Coordinator đọc lại WAL của mình khi khởi động:
      - START_2PC nhưng chưa có quyết định  → giao dịch treo, theo giao thức
        "presumed abort" thì chọn GLOBAL_ABORT.
      - GLOBAL_COMMIT/GLOBAL_ABORT nhưng chưa COMPLETE → đã quyết định rồi,
        phải gửi lại quyết định cho các participant (redo).
    Trả về: {tx: hành động cần làm} với hành động ∈ {"ABORT_UNDECIDED", "REDO_COMMIT", "REDO_ABORT"}
    """
    states = WriteAheadLog.state_map(path)
    todo: dict[int, str] = {}
    for tx, state in states.items():
        if state == "START_2PC":
            todo[tx] = "ABORT_UNDECIDED"
        elif state == "GLOBAL_COMMIT":
            todo[tx] = "REDO_COMMIT"
        elif state == "GLOBAL_ABORT":
            todo[tx] = "REDO_ABORT"
    return todo


def participant_recovery(path: str) -> dict[int, str]:
    """
    Participant đọc lại WAL của mình khi khởi động lại:
      - VOTE_COMMIT mà chưa có COMMIT/ABORT → IN-DOUBT: không được tự quyết,
        phải hỏi coordinator (cooperative termination).
      - VOTE_ABORT → kết thúc là abort (presumed abort, an toàn).
      - COMMIT/ABORT → đã xong.
    Trả về: {tx: "IN_DOUBT" | "DONE_COMMIT" | "DONE_ABORT" | "ABORTED_EARLY"}
    """
    states = WriteAheadLog.state_map(path)
    result: dict[int, str] = {}
    for tx, state in states.items():
        if state == PARTICIPANT_IN_DOUBT:
            result[tx] = "IN_DOUBT"
        elif state == "VOTE_ABORT":
            result[tx] = "ABORTED_EARLY"
        elif state == "COMMIT":
            result[tx] = "DONE_COMMIT"
        elif state == "ABORT":
            result[tx] = "DONE_ABORT"
    return result
