"""
coordinator.py — Coordinator server của giao thức Two-Phase Commit (2PC).

Máy trạng thái của coordinator:
    INIT ──> WAIT (đã gửi VOTE_REQUEST, chờ phiếu)
              ├─ mọi phiếu VOTE_COMMIT ─> GLOBAL_COMMIT ─> COMPLETE
              └─ có ít nhất một VOTE_ABORT ─> GLOBAL_ABORT ─> COMPLETE

Quyết định được ghi WAL + fsync TRƯỚC khi multicast, nên nếu coordinator chết
ngay sau khi quyết định, khi khởi động lại nó đọc log và gửi lại quyết định
(redo) — participant in-doubt sẽ được giải phóng.

Cổng:
    * PORT lắng nghe "client" điều khiển: {"command": "START", "tx": 101}
    * Coordinator chủ động kết nối tới 3 participant server (6011, 6012, 6013)

Chạy:  python coordinator.py --port 5010 --participants 6011,6012,6013 --wal wal/coordinator.wal
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time

from net import LineReader, Trace, connect_with_retry, make_server, send, tune_socket
from wal import WriteAheadLog, coordinator_recovery

VOTE_TIMEOUT_S = 10.0   # thời gian chờ phiếu bầu
ACK_TIMEOUT_S = 25.0    # thời gian chờ ACK (đủ rộng để một participant kịp reboot)
RETRY_INTERVAL_S = 0.5


class Link:
    """Một kết nối TCP từ coordinator tới một participant."""

    def __init__(self, pid: int, port: int, host: str = "127.0.0.1") -> None:
        self.pid = pid
        self.host = host
        self.port = port
        self.sock = None
        self.reader: LineReader | None = None

    @property
    def connected(self) -> bool:
        return self.sock is not None

    def connect(self) -> bool:
        if self.connected:
            return True
        try:
            self.sock = connect_with_retry(self.host, self.port, attempts=3, delay=0.2)
            self.reader = LineReader(self.sock)
            send(self.sock, {"type": "HELLO", "pid": 0, "role": "coordinator"})
            return True
        except (ConnectionError, OSError):
            self.close()
            return False

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
        self.sock = None
        self.reader = None


class Coordinator:
    def __init__(self, port: int, participant_ports: list[int], wal_path: str, trace: Trace,
                 crash_after_decision_tx: int | None = None, host: str = "127.0.0.1") -> None:
        self.host = host
        self.port = port
        self.wal = WriteAheadLog(wal_path, "COORD")
        self.trace = trace
        self.crash_after_decision_tx = crash_after_decision_tx
        self.links = {pid: Link(pid, port) for pid, port in enumerate(participant_ports, start=1)}

        self.cond = threading.Condition()
        self.votes: dict[int, dict[int, str]] = {}   # tx -> {pid: VOTE_*}
        self.acks: dict[int, set[int]] = {}          # tx -> {pid}
        self.decided: dict[int, str] = {}            # tx -> GLOBAL_COMMIT | GLOBAL_ABORT

    # ── Kết nối ──────────────────────────────────────────────────────────────
    def connect_all(self) -> None:
        for pid, link in self.links.items():
            if link.connect():
                self.trace.line("COORD", f"Đã kết nối tới P{pid} tại {link.host}:{link.port}")
                self._spawn_reader(pid, link)
            else:
                self.trace.line("COORD", f"Chưa kết nối được P{pid} (sẽ thử lại khi cần)")

    def _spawn_reader(self, pid: int, link: Link) -> None:
        """Mỗi kết nối có đúng một luồng đọc, gắn cứng với socket của nó."""
        threading.Thread(target=self._reader_loop, args=(pid, link.reader, link.sock), daemon=True).start()

    def ensure_link(self, pid: int) -> bool:
        link = self.links[pid]
        if link.connected:
            return True
        if link.connect():
            self.trace.line("COORD", f"Kết nối lại P{pid} thành công")
            self._spawn_reader(pid, link)
            return True
        return False

    def _reader_loop(self, pid: int, reader: LineReader, sock) -> None:
        link = self.links[pid]
        while True:
            try:
                message = reader.read_message()
            except (ConnectionError, OSError):
                message = None
            if message is None:
                # Chỉ báo "mất kết nối" nếu đây vẫn là kết nối đang dùng; luồng cũ
                # của một socket đã chết không được phép đụng vào socket mới.
                if link.reader is reader:
                    link.close()
                    self.trace.line("COORD", f"Mất kết nối tới P{pid}")
                return
            with self.cond:
                self._on_participant_message(pid, message, sock)
                self.cond.notify_all()

    def _on_participant_message(self, pid: int, message: dict, sock=None) -> None:
        msg_type = message.get("type")
        tx = int(message.get("tx", 0))
        if msg_type in ("VOTE_COMMIT", "VOTE_ABORT"):
            self.votes.setdefault(tx, {})[pid] = msg_type
            reason = " (lock conflict)" if message.get("reason") == "lock_conflict" else ""
            self.trace.line("COORD", f"Recv {msg_type} from P{pid}{reason}")
        elif msg_type == "ACK":
            self.acks.setdefault(tx, set()).add(pid)
            note = " (lặp)" if message.get("duplicate") else ""
            self.trace.line("COORD", f"Recv ACK from P{pid}{note}")
        elif msg_type == "QUERY_DECISION":
            # Participant in-doubt hỏi lại quyết định → trả lời bằng WAL của coordinator
            decision = self.decided.get(tx) or self._decision_from_wal(tx)
            if decision:
                self.trace.line("COORD", f"P{pid} hỏi lại quyết định Tx {tx} → trả lời {decision}")
                send(sock or self.links[pid].sock, {"type": decision, "tx": tx})
            else:
                self.trace.line("COORD", f"P{pid} hỏi lại quyết định Tx {tx} nhưng coordinator chưa có quyết định")

    def _decision_from_wal(self, tx: int) -> str | None:
        state = WriteAheadLog.state_map(self.wal.path).get(tx)
        if state == "GLOBAL_COMMIT":
            return "GLOBAL_COMMIT"
        if state == "GLOBAL_ABORT":
            return "GLOBAL_ABORT"
        return None

    # ── Giao dịch ────────────────────────────────────────────────────────────
    def run_transaction(self, tx: int) -> dict:
        t0 = time.monotonic()
        self.trace.line("COORD", f"Tx {tx} Started >> Log START_2PC")
        self.wal.append(tx, "START_2PC")
        with self.cond:
            self.votes[tx] = {}
            self.acks[tx] = set()

        self.connect_all()
        self.trace.line("COORD", "Multicast VOTE_REQUEST")
        for pid, link in self.links.items():
            if link.connected:
                send(link.sock, {"type": "VOTE_REQUEST", "tx": tx})

        # ── Pha 1: chờ phiếu bầu ─────────────────────────────────────────────
        deadline = time.monotonic() + VOTE_TIMEOUT_S
        with self.cond:
            while len(self.votes[tx]) < len(self.links) and time.monotonic() < deadline:
                self.cond.wait(timeout=0.2)
            votes = dict(self.votes[tx])
        t_voted = time.monotonic()

        all_commit = len(votes) == len(self.links) and all(v == "VOTE_COMMIT" for v in votes.values())
        if all_commit:
            self.wal.append(tx, "GLOBAL_COMMIT")
            self.decided[tx] = "GLOBAL_COMMIT"
            self.trace.line("COORD", "Recv VOTE_COMMIT from tất cả -> Log GLOBAL_COMMIT")
            decision = "GLOBAL_COMMIT"
        else:
            aborts = [pid for pid, vote in votes.items() if vote == "VOTE_ABORT"]
            missing = [pid for pid in self.links if pid not in votes]
            why = f"from P{aborts[0]}" if aborts else f"timeout (thiếu phiếu từ {missing})"
            self.wal.append(tx, "GLOBAL_ABORT", reason="vote_abort" if aborts else "vote_timeout")
            self.decided[tx] = "GLOBAL_ABORT"
            self.trace.line("COORD", f"Recv VOTE_ABORT {why} -> Log GLOBAL_ABORT")
            decision = "GLOBAL_ABORT"

        # ── Tiêm lỗi: chết ngay sau khi ghi quyết định, trước khi multicast ──
        if self.crash_after_decision_tx == tx:
            self.trace.line("COORD", f"*** MÔ PHỎNG CRASH sau khi ghi {decision} vào WAL, TRƯỚC khi multicast ***")
            self.wal.close()
            os._exit(1)

        # ── Pha 2: multicast quyết định, chờ ACK ─────────────────────────────
        self.trace.line("COORD", f"Multicast {decision}")
        self._broadcast_decision(tx, decision)
        missing = self._wait_for_acks(tx)

        self.wal.append(tx, "COMPLETE")
        t_done = time.monotonic()
        if missing:
            self.trace.system(f"Tx {tx} kết thúc với cảnh báo: thiếu ACK từ {missing}")
        elif decision == "GLOBAL_COMMIT":
            self.trace.system(f"Tx {tx} Committed Cleanly.")
        else:
            self.trace.system(f"Tx {tx} Aborted Cleanly.")
        return {
            "tx": tx,
            "decision": decision,
            "acks": sorted(self.acks[tx]),
            "missing_acks": missing,
            "phase1_vote_ms": round((t_voted - t0) * 1000, 1),
            "phase2_decision_ack_ms": round((t_done - t_voted) * 1000, 1),
            "total_ms": round((t_done - t0) * 1000, 1),
        }

    def _broadcast_decision(self, tx: int, decision: str) -> None:
        for pid, link in self.links.items():
            if self.ensure_link(pid):
                send(link.sock, {"type": decision, "tx": tx})

    def _wait_for_acks(self, tx: int) -> list[int]:
        deadline = time.monotonic() + ACK_TIMEOUT_S
        while time.monotonic() < deadline:
            with self.cond:
                if all(pid in self.acks[tx] for pid in self.links):
                    return []
                self.cond.wait(timeout=RETRY_INTERVAL_S)
                # Tính lại SAU khi chờ: ACK có thể đã về trong lúc chờ, không được
                # dùng danh sách cũ (nếu không sẽ gửi lại thừa cho người đã ACK).
                missing = [pid for pid in self.links if pid not in self.acks[tx]]
            if not missing:
                return []
            decision = self.decided.get(tx) or self._decision_from_wal(tx)
            for pid in missing:
                if self.ensure_link(pid):
                    send(self.links[pid].sock, {"type": decision, "tx": tx})
                    self.trace.line("COORD", f"Gửi lại {decision} cho P{pid} (chưa nhận ACK)")
        with self.cond:
            return [pid for pid in self.links if pid not in self.acks[tx]]

    # ── Khôi phục khi coordinator khởi động lại ───────────────────────────────
    def recover_on_startup(self) -> None:
        todo = coordinator_recovery(self.wal.path)
        if not todo:
            return
        for tx, action in sorted(todo.items()):
            if action == "ABORT_UNDECIDED":
                self.trace.line("COORD", f"RECOVERY: Tx {tx} đang treo (START_2PC, chưa quyết định) → chọn GLOBAL_ABORT (presumed abort)")
                self.wal.append(tx, "GLOBAL_ABORT", reason="presumed_abort")
                self.decided[tx] = "GLOBAL_ABORT"
            else:
                decision = "GLOBAL_COMMIT" if action == "REDO_COMMIT" else "GLOBAL_ABORT"
                self.decided[tx] = decision
                self.trace.line("COORD", f"RECOVERY: Tx {tx} đã quyết định {decision} nhưng chưa hoàn tất → gửi lại quyết định cho các participant")
        threading.Thread(target=self._resume_pending, daemon=True).start()

    def _resume_pending(self) -> None:
        for tx, decision in sorted(self.decided.items()):
            with self.cond:
                self.acks[tx] = set()
            self._broadcast_decision(tx, decision)
            missing = self._wait_for_acks(tx)
            self.wal.append(tx, "COMPLETE")
            if missing:
                self.trace.system(f"Tx {tx} (khôi phục) vẫn thiếu ACK từ {missing}")
            elif decision == "GLOBAL_COMMIT":
                self.trace.system(f"Tx {tx} Committed Cleanly (sau khi coordinator khôi phục).")
            else:
                self.trace.system(f"Tx {tx} Aborted Cleanly (sau khi coordinator khôi phục).")

    # ── Nhận lệnh từ client ──────────────────────────────────────────────────
    def serve_client_commands(self) -> None:
        server = make_server(self.host, self.port)
        self.trace.line("COORD", f"Server lắng nghe client tại {self.host}:{self.port}")
        while True:
            conn, _addr = server.accept()
            tune_socket(conn)
            threading.Thread(target=self._serve_client, args=(conn,), daemon=True).start()

    def _serve_client(self, conn) -> None:
        reader = LineReader(conn)
        while True:
            message = reader.read_message()
            if message is None:
                return
            command = message.get("command")
            if command == "START":
                result = self.run_transaction(int(message["tx"]))
                send(conn, {"type": "RESULT", **result})
            elif command == "STATUS":
                send(conn, {"type": "STATUS",
                            "decided": self.decided,
                            "wal_states": {str(k): v for k, v in WriteAheadLog.state_map(self.wal.path).items()}})
            elif command == "QUIT":
                send(conn, {"type": "BYE"})
                return
            else:
                send(conn, {"type": "ERROR", "message": f"lệnh không hỗ trợ: {command}"})


def main() -> None:
    parser = argparse.ArgumentParser(description="Coordinator server cho giao thức 2PC")
    parser.add_argument("--port", type=int, default=5010)
    parser.add_argument("--participants", required=True, help="danh sách cổng participant, ví dụ 6011,6012,6013")
    parser.add_argument("--wal", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--trace-file", default=None)
    parser.add_argument("--crash-after-decision", type=int, default=None,
                        help="tiêm lỗi: ghi quyết định xong thì chết, trước khi multicast")
    args = parser.parse_args()

    trace = Trace(args.trace_file)
    coordinator = Coordinator(
        port=args.port,
        participant_ports=[int(p) for p in args.participants.split(",")],
        wal_path=args.wal,
        trace=trace,
        crash_after_decision_tx=args.crash_after_decision,
        host=args.host,
    )
    coordinator.recover_on_startup()
    coordinator.serve_client_commands()


if __name__ == "__main__":
    main()
