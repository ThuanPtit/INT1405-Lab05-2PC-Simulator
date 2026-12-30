"""
participant.py — Participant server của giao thức Two-Phase Commit (2PC).

Máy trạng thái của participant:
    INIT ──VOTE_REQUEST──> (kiểm tra khoá)
                             ├─ không xung đột ─> VOTE_COMMIT ──GLOBAL_COMMIT──> COMMIT
                             │                                └─GLOBAL_ABORT───> ABORT
                             └─ có xung đột ────> VOTE_ABORT  ──(luôn)────────> ABORT

Mọi thay đổi trạng thái đều được ghi WAL + fsync TRƯỚC khi trả lời coordinator.
Chạy:  python participant.py --id 1 --port 6011 --wal wal/participant1.wal
"""

from __future__ import annotations

import argparse
import os
import socket
import threading

from net import LineReader, Trace, make_server, send, tune_socket
from wal import WriteAheadLog, participant_recovery


class Participant:
    def __init__(
        self,
        pid: int,
        port: int,
        wal_path: str,
        trace: Trace,
        conflict_txs: set[int] | None = None,
        crash_after_vote_txs: set[int] | None = None,
        host: str = "127.0.0.1",
    ) -> None:
        self.pid = pid
        self.host = host
        self.port = port
        self.tag = f"P{pid}"
        self.wal = WriteAheadLog(wal_path, self.tag)
        self.trace = trace
        # Tiêm lỗi: giao dịch này bị "Lock Conflict!" → bỏ phiếu ABORT
        self.conflict_txs = conflict_txs or set()
        # Tiêm lỗi: sau khi bỏ phiếu xong thì "chết" để thử phục hồi từ log
        self.crash_after_vote_txs = crash_after_vote_txs or set()
        self.state: dict[int, str] = {}          # trạng thái trong bộ nhớ
        self.in_doubt: set[int] = set()          # tx đã VOTE_COMMIT, chưa có quyết định
        self.lock = threading.Lock()
        self.recovered = self._recover()

    # ── Khôi phục sau khi khởi động lại ──────────────────────────────────────
    def _recover(self) -> dict[int, str]:
        outcome = participant_recovery(self.wal.path)
        for tx, kind in sorted(outcome.items()):
            if kind == "IN_DOUBT":
                self.state[tx] = "VOTE_COMMIT"
                self.in_doubt.add(tx)
                self.trace.line(self.tag, f"RECOVERY: Tx {tx} in-doubt (đã VOTE_COMMIT, chưa có quyết định) → sẽ hỏi lại coordinator")
            elif kind == "ABORTED_EARLY":
                self.state[tx] = "VOTE_ABORT"
                self.trace.line(self.tag, f"RECOVERY: Tx {tx} đã VOTE_ABORT → kết thúc là ABORT (presumed abort)")
            else:
                self.state[tx] = "COMMIT" if kind == "DONE_COMMIT" else "ABORT"
                self.trace.line(self.tag, f"RECOVERY: Tx {tx} đã kết thúc ({self.state[tx]}) — không cần làm gì")
        return outcome

    # ── Xử lý thông điệp từ coordinator ──────────────────────────────────────
    def handle(self, message: dict, conn: socket.socket) -> None:
        msg_type = message.get("type")
        tx = int(message.get("tx", 0))

        if msg_type == "VOTE_REQUEST":
            self._on_vote_request(tx, conn)
        elif msg_type in ("GLOBAL_COMMIT", "GLOBAL_ABORT"):
            self._on_decision(tx, msg_type, conn)
        else:
            self.trace.line(self.tag, f"Bỏ qua thông điệp lạ: {msg_type}")

    def _on_vote_request(self, tx: int, conn: socket.socket) -> None:
        with self.lock:
            if self.state.get(tx) in ("VOTE_COMMIT", "VOTE_ABORT", "COMMIT", "ABORT"):
                # Đã từng bỏ phiếu (ví dụ sau khi reboot) → gửi lại đúng phiếu cũ
                vote = self.state[tx] if self.state[tx] in ("VOTE_COMMIT", "VOTE_ABORT") else "VOTE_COMMIT"
                self.trace.line(self.tag, f"VOTE_REQUEST lặp cho Tx {tx} → gửi lại {vote}")
                send(conn, {"type": vote, "tx": tx, "pid": self.pid, "replayed": True})
                return

            if tx in self.conflict_txs:
                # ── Kịch bản lỗi có chủ đích: tài nguyên đang bị khoá ─────────
                self.wal.append(tx, "VOTE_ABORT", reason="lock_conflict")
                self.state[tx] = "VOTE_ABORT"
                self.trace.line(self.tag, f"Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT")
                send(conn, {"type": "VOTE_ABORT", "tx": tx, "pid": self.pid, "reason": "lock_conflict"})
                return

            self.wal.append(tx, "VOTE_COMMIT")
            self.state[tx] = "VOTE_COMMIT"
            self.in_doubt.add(tx)
            self.trace.line(self.tag, f"Log VOTE_COMMIT -> Reply VOTE_COMMIT")
            send(conn, {"type": "VOTE_COMMIT", "tx": tx, "pid": self.pid})

        # ── Kịch bản lỗi có chủ đích: chết ngay sau khi bỏ phiếu ─────────────
        if tx in self.crash_after_vote_txs:
            self.trace.line(self.tag, f"*** MÔ PHỎNG CRASH sau VOTE_COMMIT (Tx {tx}) — tiến trình thoát đột ngột ***")
            self.wal.close()
            os._exit(1)  # thoát tức thì, không dọn dẹp → đúng nghĩa crash

    def _on_decision(self, tx: int, msg_type: str, conn: socket.socket) -> None:
        with self.lock:
            new_state = "COMMIT" if msg_type == "GLOBAL_COMMIT" else "ABORT"
            if self.state.get(tx) == new_state:
                # Quyết định gửi lại (coordinator khôi phục / mạng trùng) → chỉ ACK lại
                self.trace.line(self.tag, f"Recv {msg_type} (lặp) -> đã ở trạng thái {new_state} -> Reply ACK")
                send(conn, {"type": "ACK", "tx": tx, "pid": self.pid, "duplicate": True})
                return

            if new_state == "COMMIT":
                # Quyết định COMMIT phải ghi xuống đĩa TRƯỚC khi ACK, nếu không sẽ
                # vi phạm tính bền vững khi node chết ngay sau khi trả lời.
                self.wal.append(tx, "COMMIT")
                self.state[tx] = "COMMIT"
                self.in_doubt.discard(tx)
                self.trace.line(self.tag, f"Recv GLOBAL_COMMIT -> Write COMMIT to WAL -> Reply ACK")
            else:
                self.wal.append(tx, "ABORT", reason="global_abort")
                self.state[tx] = "ABORT"
                self.in_doubt.discard(tx)
                self.trace.line(self.tag, f"Recv GLOBAL_ABORT -> Rollback -> Reply ACK")
            send(conn, {"type": "ACK", "tx": tx, "pid": self.pid})

    def _ask_in_doubt(self, conn: socket.socket) -> None:
        """
        Cooperative termination: sau khi reboot, participant không được tự quyết
        các giao dịch in-doubt — nó chủ động hỏi lại coordinator.
        """
        for tx in sorted(self.in_doubt):
            self.trace.line(self.tag, f"Tx {tx} in-doubt → gửi QUERY_DECISION hỏi coordinator")
            send(conn, {"type": "QUERY_DECISION", "tx": tx, "pid": self.pid})

    # ── Vòng lặp server ──────────────────────────────────────────────────────
    def serve_forever(self) -> None:
        server = make_server(self.host, self.port)
        self.trace.line(self.tag, f"Server đang lắng nghe tại {self.host}:{self.port} (WAL: {os.path.basename(self.wal.path)})")
        while True:
            conn, _addr = server.accept()
            tune_socket(conn)
            threading.Thread(target=self._serve_connection, args=(conn,), daemon=True).start()

    def _serve_connection(self, conn: socket.socket) -> None:
        reader = LineReader(conn)
        try:
            # Coordinator vừa (kết nối lại) tới: nếu ta đang in-doubt thì hỏi ngay
            self._ask_in_doubt(conn)
            while True:
                message = reader.read_message()
                if message is None:
                    break
                if message.get("type") == "HELLO":
                    continue
                self.handle(message, conn)
        except (ConnectionError, OSError):
            pass
        finally:
            conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Participant server cho giao thức 2PC")
    parser.add_argument("--id", type=int, required=True, help="số hiệu participant (1, 2, 3)")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--wal", required=True, help="đường dẫn file WAL của participant này")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--trace-file", default=None, help="ghi chung vào file trace để ghép dòng thời gian")
    parser.add_argument("--conflict-tx", type=int, action="append", default=[], help="tiêm lỗi: tx này sẽ Lock Conflict → VOTE_ABORT")
    parser.add_argument("--crash-after-vote", type=int, action="append", default=[], help="tiêm lỗi: chết ngay sau khi bỏ phiếu")
    args = parser.parse_args()

    trace = Trace(args.trace_file)
    participant = Participant(
        pid=args.id,
        port=args.port,
        wal_path=args.wal,
        trace=trace,
        conflict_txs=set(args.conflict_tx),
        crash_after_vote_txs=set(args.crash_after_vote),
        host=args.host,
    )
    participant.serve_forever()


if __name__ == "__main__":
    main()
