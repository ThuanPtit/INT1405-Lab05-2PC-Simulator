"""
test_scenario.py — Kịch bản kiểm thử tự động cho lab 2PC.

Chạy:  python test_scenario.py

Mỗi ca kiểm thử (TC) tự dựng tiến trình thật, chạy giao thức, rồi ĐỌC LẠI WAL
trên đĩa và file trace để khẳng định — không kiểm tra bằng mắt.

  TC1  Abort vì lock conflict: quyết định, WAL từng node, đủ 3 ACK
  TC2  Commit: cả ba bỏ phiếu COMMIT → COMMIT, WAL từng node, đủ 3 ACK
  TC3  Trace khớp đúng các dòng mẫu trong đề bài
  TC4  Bền vững của WAL: tiến trình bị kill ngay sau khi bỏ phiếu vẫn còn VOTE_COMMIT trên đĩa
  TC5  Participant reboot: phục hồi từ WAL, hỏi lại coordinator, nhận quyết định
  TC6  Coordinator crash sau khi ghi quyết định: khởi động lại gửi lại quyết định từ WAL
  TC7  Idempotent: nhận quyết định lặp chỉ ghi WAL một lần nhưng vẫn ACK lại
  TC8  Presumed abort: WAL có START_2PC mà chưa quyết định → coordinator khôi phục chọn ABORT
  TC9  Toàn vẹn WAL: mọi dòng JSON hợp lệ, mỗi thay đổi trạng thái là một dòng riêng
  TC10 Trace không bị xé dòng (khoá ghi giữa các tiến trình hoạt động)
"""

from __future__ import annotations

import json
import os
import re
import socket
import sys
import threading
import time

import harness as h
from client import send_command
from net import LineReader, connect_with_retry, send
from wal import WriteAheadLog, coordinator_recovery, participant_recovery

BASE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(BASE, "test_run")

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(ok), detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f" — {detail}" if detail else ""), flush=True)


def _setup(index: int, name: str, conflict_txs=None, conflict_pids=(3,),
           crash_after_vote=None, crash_pids=(2,), crash_after_decision=None):
    """Dựng một cụm 3 participant + 1 coordinator cho một ca kiểm thử."""
    out = h.fresh_dir(os.path.join(WORK, name))
    wal_dir = os.path.join(out, "wal")
    os.makedirs(wal_dir, exist_ok=True)
    trace = os.path.join(out, "trace.txt")
    coord_port = 5410 + index * 10
    ports = [5510 + index * 10, 5511 + index * 10, 5512 + index * 10]
    participants = [
        h.start_participant(pid, port, os.path.join(wal_dir, f"participant{pid}.wal"), trace,
                            conflict_txs=conflict_txs if pid in conflict_pids else None,
                            crash_after_vote=crash_after_vote if pid in crash_pids else None)
        for pid, port in enumerate(ports, start=1)
    ]
    coordinator = h.start_coordinator(coord_port, ports, os.path.join(wal_dir, "coordinator.wal"),
                                      trace, crash_after_decision=crash_after_decision)
    for port in ports + [coord_port]:
        h.wait_port(port)
    return {"wal_dir": wal_dir, "trace": trace, "coord_port": coord_port, "ports": ports,
            "participants": participants, "coordinator": coordinator}


def _state(wal_dir: str, node: str, tx: int) -> str | None:
    return WriteAheadLog.state_map(os.path.join(wal_dir, f"{node}.wal")).get(tx)


# ── TC1/TC2: hai đường đi cơ bản của giao thức ───────────────────────────────
def tc1_abort_path() -> None:
    tx = 201
    ctx = _setup(0, "tc1_abort", conflict_txs=[tx])
    reply = send_command(ctx["coord_port"], {"command": "START", "tx": tx}, timeout=60)
    check("TC1.1 quyết định là GLOBAL_ABORT", reply.get("decision") == "GLOBAL_ABORT", str(reply.get("decision")))
    check("TC1.2 coordinator WAL: START_2PC → GLOBAL_ABORT → COMPLETE",
          (_state(ctx["wal_dir"], "coordinator", tx)) == "COMPLETE"
          and "GLOBAL_ABORT" in WriteAheadLog.states_of(os.path.join(ctx["wal_dir"], "coordinator.wal"), tx),
          str(WriteAheadLog.states_of(os.path.join(ctx["wal_dir"], "coordinator.wal"), tx)))
    check("TC1.3 P3 bỏ phiếu VOTE_ABORT (lock conflict) rồi ABORT",
          "VOTE_ABORT" in WriteAheadLog.states_of(os.path.join(ctx["wal_dir"], "participant3.wal"), tx)
          and _state(ctx["wal_dir"], "participant3", tx) == "ABORT")
    check("TC1.4 P1/P2 bỏ phiếu COMMIT nhưng vẫn phải ABORT theo quyết định chung",
          _state(ctx["wal_dir"], "participant1", tx) == "ABORT"
          and _state(ctx["wal_dir"], "participant2", tx) == "ABORT")
    check("TC1.5 nhận đủ ACK từ cả ba participant", sorted(reply.get("acks") or []) == [1, 2, 3], str(reply.get("acks")))
    h.stop(*ctx["participants"], ctx["coordinator"])

    # TC3: trace khớp trace mẫu của đề bài
    lines = h.read_trace(ctx["trace"])
    expected = [
        "[COORD] Tx 201 Started >> Log START_2PC".replace("201", str(tx)),
        "[COORD] Multicast VOTE_REQUEST",
        "[P1] Log VOTE_COMMIT -> Reply VOTE_COMMIT",
        "[P2] Log VOTE_COMMIT -> Reply VOTE_COMMIT",
        "[P3] Lock Conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT",
        "[COORD] Recv VOTE_ABORT from P3 -> Log GLOBAL_ABORT",
        "[COORD] Multicast GLOBAL_ABORT",
        "[P1] Recv GLOBAL_ABORT -> Rollback -> Reply ACK",
        f"[SYSTEM] Tx {tx} Aborted Cleanly.",
    ]
    missing = [line for line in expected if line not in lines]
    check("TC3 trace chứa đủ các dòng mẫu của đề bài", not missing, f"thiếu: {missing}")


def tc2_commit_path() -> None:
    tx = 202
    ctx = _setup(1, "tc2_commit")
    reply = send_command(ctx["coord_port"], {"command": "START", "tx": tx}, timeout=60)
    check("TC2.1 quyết định là GLOBAL_COMMIT", reply.get("decision") == "GLOBAL_COMMIT", str(reply.get("decision")))
    check("TC2.2 cả ba participant đều COMMIT trong WAL",
          all(_state(ctx["wal_dir"], f"participant{pid}", tx) == "COMMIT" for pid in (1, 2, 3)),
          str([_state(ctx["wal_dir"], f"participant{pid}", tx) for pid in (1, 2, 3)]))
    check("TC2.3 coordinator WAL kết thúc ở COMPLETE", _state(ctx["wal_dir"], "coordinator", tx) == "COMPLETE")
    check("TC2.4 đủ 3 ACK", sorted(reply.get("acks") or []) == [1, 2, 3], str(reply.get("acks")))
    check("TC2.5 trace có dòng Committed Cleanly",
          any(f"[SYSTEM] Tx {tx} Committed Cleanly." == line for line in h.read_trace(ctx["trace"])))
    h.stop(*ctx["participants"], ctx["coordinator"])


# ── TC4: bền vững của WAL khi tiến trình bị kill ─────────────────────────────
def tc4_wal_durability() -> None:
    tx = 204
    ctx = _setup(2, "tc4_durability", crash_after_vote=[tx])
    sink: dict = {}

    def drive():
        try:
            sink.update(send_command(ctx["coord_port"], {"command": "START", "tx": tx}, timeout=60))
        except Exception as exc:
            sink["error"] = str(exc)

    thread = threading.Thread(target=drive, daemon=True)
    thread.start()
    h.wait_for_trace_line(ctx["trace"], "MÔ PHỎNG CRASH", timeout=25)
    ctx["participants"][1].wait(timeout=10)
    codes = ctx["participants"][1].returncode
    wal_path = os.path.join(ctx["wal_dir"], "participant2.wal")
    states = WriteAheadLog.states_of(wal_path, tx)
    check("TC4.1 tiến trình chết đột ngột (mã thoát != 0)", codes == 1, f"returncode={codes}")
    check("TC4.2 WAL vẫn còn VOTE_COMMIT trên đĩa sau khi chết (đã fsync)",
          states == ["VOTE_COMMIT"], str(states))
    check("TC4.3 chưa hề có quyết định nào trong WAL của P2 (đúng trạng thái in-doubt)",
          "COMMIT" not in states and "ABORT" not in states, str(states))
    thread.join(timeout=60)
    h.stop(*ctx["participants"], ctx["coordinator"])


# ── TC5/TC6: hai kịch bản tiêm lỗi có phục hồi từ log ────────────────────────
def tc5_participant_reboot() -> None:
    import run_demo
    row = run_demo.scenario_participant_reboot()
    check("TC5.1 P2 chết sau khi bỏ phiếu (quan sát được trong trace)", row.get("crash_observed") is True)
    check("TC5.2 P2 phục hồi được trạng thái in-doubt từ WAL", row.get("recovery_line") is True)
    check("TC5.3 P2 chủ động hỏi lại coordinator (QUERY_DECISION)", row.get("query_line") is True)
    check("TC5.4 sau phục hồi giao dịch vẫn COMMIT đủ cả ba", sorted(row.get("acks") or []) == [1, 2, 3],
          str(row.get("acks")))
    check("TC5.5 WAL P2 có đúng chuỗi VOTE_COMMIT → COMMIT",
          row.get("wal_states", {}).get("participant2", {}).get("103") == "COMMIT",
          str(row.get("wal_states", {}).get("participant2")))


def tc6_coordinator_recovery() -> None:
    import run_demo
    row = run_demo.scenario_coordinator_recovery()
    check("TC6.1 coordinator chết sau khi ghi quyết định", row.get("coordinator_exit_code") == 1,
          str(row.get("coordinator_exit_code")))
    check("TC6.2 khởi động lại và hoàn tất giao dịch từ WAL", row.get("recovery_completed") is True)
    check("TC6.3 quyết định đọc từ WAL là GLOBAL_COMMIT", row.get("decision") == "GLOBAL_COMMIT",
          str(row.get("decision")))
    check("TC6.4 cả ba participant áp dụng quyết định sau phục hồi", sorted(row.get("acks") or []) == [1, 2, 3],
          str(row.get("acks")))
    check("TC6.5 WAL coordinator kết thúc ở COMPLETE",
          row.get("wal_states", {}).get("coordinator", {}).get("104") == "COMPLETE")


# ── TC7: tính idempotent của pha 2 ───────────────────────────────────────────
def tc7_idempotent_decision() -> None:
    tx = 207
    out = h.fresh_dir(os.path.join(WORK, "tc7_idempotent"))
    wal_dir = os.path.join(out, "wal")
    os.makedirs(wal_dir, exist_ok=True)
    trace = os.path.join(out, "trace.txt")
    port = 5590
    participant = h.start_participant(1, port, os.path.join(wal_dir, "participant1.wal"), trace)
    h.wait_port(port)

    sock = connect_with_retry("127.0.0.1", port, attempts=10, delay=0.2)
    reader = LineReader(sock)
    send(sock, {"type": "VOTE_REQUEST", "tx": tx})
    vote = reader.read_message()
    send(sock, {"type": "GLOBAL_COMMIT", "tx": tx})
    ack1 = reader.read_message()
    send(sock, {"type": "GLOBAL_COMMIT", "tx": tx})   # gửi lặp
    ack2 = reader.read_message()
    sock.close()

    states = WriteAheadLog.states_of(os.path.join(wal_dir, "participant1.wal"), tx)
    check("TC7.1 bỏ phiếu VOTE_COMMIT", vote.get("type") == "VOTE_COMMIT", str(vote))
    check("TC7.2 ACK cả hai lần gửi", ack1.get("type") == "ACK" and ack2.get("type") == "ACK", f"{ack1} {ack2}")
    check("TC7.3 WAL chỉ ghi COMMIT MỘT lần dù nhận quyết định hai lần",
          states == ["VOTE_COMMIT", "COMMIT"], str(states))
    h.stop(participant)


# ── TC8: presumed abort ở phía coordinator ───────────────────────────────────
def tc8_presumed_abort() -> None:
    out = h.fresh_dir(os.path.join(WORK, "tc8_presumed_abort"))
    os.makedirs(out, exist_ok=True)
    wal_path = os.path.join(out, "coordinator.wal")
    with open(wal_path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": 1.0, "node": "COORD", "tx": 301, "state": "START_2PC"}) + "\n")
    check("TC8.1 WAL treo (START_2PC, chưa quyết định) → presumed abort",
          coordinator_recovery(wal_path) == {301: "ABORT_UNDECIDED"}, str(coordinator_recovery(wal_path)))

    with open(wal_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": 2.0, "node": "COORD", "tx": 302, "state": "START_2PC"}) + "\n")
        fh.write(json.dumps({"ts": 2.1, "node": "COORD", "tx": 302, "state": "GLOBAL_COMMIT"}) + "\n")
    check("TC8.2 quyết định COMMIT nhưng chưa COMPLETE → phải redo commit",
          coordinator_recovery(wal_path).get(302) == "REDO_COMMIT", str(coordinator_recovery(wal_path)))

    p_path = os.path.join(out, "participant.wal")
    with open(p_path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": 1.0, "node": "P1", "tx": 401, "state": "VOTE_COMMIT"}) + "\n")
    check("TC8.3 participant đã VOTE_COMMIT mà chưa có quyết định → in-doubt",
          participant_recovery(p_path).get(401) == "IN_DOUBT", str(participant_recovery(p_path)))


# ── TC9/TC10: chất lượng file log ────────────────────────────────────────────
def tc9_wal_integrity() -> None:
    bad: list[str] = []
    files = 0
    records = 0
    required = {"ts", "node", "tx", "state"}
    for root, _dirs, names in os.walk(WORK):
        for name in names:
            if not name.endswith(".wal"):
                continue
            files += 1
            with open(os.path.join(root, name), "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    records += 1
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        bad.append(f"{name}: {line[:60]}")
                        continue
                    if not required.issubset(record):
                        bad.append(f"{name}: thiếu trường {required - set(record)}")
    check("TC9.1 mọi dòng WAL là JSON hợp lệ, đủ trường (mỗi dòng = một bản ghi)",
          not bad and records > 0, f"{files} file, {records} bản ghi, lỗi: {bad[:3]}")


def tc10_trace_not_torn() -> None:
    pattern = re.compile(r"^\[[A-Z0-9]+\] .+$")
    bad: list[str] = []
    checked = 0
    for root, _dirs, names in os.walk(WORK):
        for name in names:
            if name != "trace.txt":
                continue
            for line in h.read_trace(os.path.join(root, name)):
                checked += 1
                if not pattern.match(line):
                    bad.append(line[:80])
    check("TC10 trace không có dòng bị xé/thiếu tiền tố", not bad and checked > 0,
          f"{checked} dòng, dòng lỗi: {bad[:3]}")


def main() -> None:
    only = sys.argv[1:] or None
    os.makedirs(WORK, exist_ok=True)
    groups = {
        "TC1": (tc1_abort_path, True), "TC2": (tc2_commit_path, True), "TC4": (tc4_wal_durability, True),
        "TC5": (tc5_participant_reboot, True), "TC6": (tc6_coordinator_recovery, True),
        "TC7": (tc7_idempotent_decision, True), "TC8": (tc8_presumed_abort, True),
        "TC9": (tc9_wal_integrity, False), "TC10": (tc10_trace_not_torn, False),
    }
    print("═══ KỊCH BẢN KIỂM THỬ LAB 2PC ═══")
    for key, (fn, _) in groups.items():
        if only and key not in only:
            continue
        print(f"\n── {key} ──")
        fn()
        time.sleep(0.3)

    passed = sum(1 for _n, ok, _d in RESULTS if ok)
    print(f"\n═══ KẾT QUẢ: {passed}/{len(RESULTS)} ca PASS ═══")
    for name, ok, detail in RESULTS:
        if not ok:
            print(f"  FAIL  {name} — {detail}")
    sys.exit(0 if passed == len(RESULTS) else 1)


if __name__ == "__main__":
    main()
