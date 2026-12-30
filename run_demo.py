"""
run_demo.py — Chạy 4 kịch bản và lưu dấu vết thực thi (trace) cho báo cáo.

    Kịch bản 1 — ABORT: P3 gặp "Lock Conflict!" nên bỏ phiếu ABORT (giống trace mẫu của đề).
    Kịch bản 2 — COMMIT: cả ba bỏ phiếu COMMIT, kết thúc commit.
    Kịch bản 3 — FAILURE INJECTION: P2 chết ngay sau khi bỏ phiếu, khởi động lại
                 và phục hồi từ WAL (in-doubt → hỏi lại coordinator).
    Kịch bản 4 — FAILURE INJECTION: coordinator chết sau khi đã ghi quyết định vào WAL,
                 khởi động lại và gửi lại quyết định (redo log recovery).

Kết quả từng kịch bản được ghi vào demo/results.json.

Chạy:  python run_demo.py            # cả 4 kịch bản
       python run_demo.py --only 1   # chỉ kịch bản 1
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time

import harness as h
from client import send_command

BASE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(BASE, "demo")


def _ports(index: int) -> tuple[int, list[int]]:
    """Mỗi kịch bản dùng một dải cổng riêng để không đụng nhau."""
    coord = 5100 + index * 10
    participants = [5200 + index * 10, 5201 + index * 10, 5202 + index * 10]
    return coord, participants


def _start_all(index: int, name: str, conflict_txs=None, conflict_pids=(3,),
               crash_after_vote=None, crash_pids=(2,), crash_after_decision=None) -> dict:
    """
    `conflict_pids` là các participant sẽ gặp "Lock Conflict!" — mặc định chỉ P3,
    đúng như trace mẫu của đề bài (P1, P2 bỏ phiếu COMMIT).
    `crash_pids` là các participant sẽ chết sau khi bỏ phiếu (kịch bản 3) — chỉ P2.
    """
    out = h.fresh_dir(os.path.join(OUT_DIR, name))
    wal_dir = os.path.join(out, "wal")
    os.makedirs(wal_dir, exist_ok=True)
    trace = os.path.join(out, "trace.txt")
    coord_port, ports = _ports(index)

    participants = []
    for pid, port in enumerate(ports, start=1):
        participants.append(h.start_participant(
            pid, port, os.path.join(wal_dir, f"participant{pid}.wal"), trace,
            conflict_txs=conflict_txs if pid in conflict_pids else None,
            crash_after_vote=crash_after_vote if pid in crash_pids else None,
        ))
    coordinator = h.start_coordinator(coord_port, ports, os.path.join(wal_dir, "coordinator.wal"),
                                      trace, crash_after_decision=crash_after_decision)
    for port in ports + [coord_port]:
        h.wait_port(port)
    return {"out": out, "wal_dir": wal_dir, "trace": trace, "coord_port": coord_port,
            "ports": ports, "participants": participants, "coordinator": coordinator}


def _start_tx(coord_port: int, tx: int, sink: dict) -> threading.Thread:
    def drive() -> None:
        try:
            sink.update(send_command(coord_port, {"command": "START", "tx": tx}, timeout=70))
        except Exception as exc:  # coordinator crash là kịch bản hợp lệ
            sink["error"] = f"{type(exc).__name__}: {exc}"
    thread = threading.Thread(target=drive, daemon=True)
    thread.start()
    return thread


def _wal_states(wal_dir: str) -> dict:
    from wal import WriteAheadLog
    states = {"coordinator": {str(k): v for k, v in WriteAheadLog.state_map(os.path.join(wal_dir, "coordinator.wal")).items()}}
    for pid in (1, 2, 3):
        states[f"participant{pid}"] = {
            str(k): v for k, v in WriteAheadLog.state_map(os.path.join(wal_dir, f"participant{pid}.wal")).items()
        }
    return states


def _report(index: int, name: str, title: str, tx: int, expectation: str, result: dict, ctx: dict) -> dict:
    states = _wal_states(ctx["wal_dir"])
    decision = result.get("decision")
    passed = expectation in ("GLOBAL_COMMIT", "GLOBAL_ABORT") and decision == expectation
    row = {
        "index": index,
        "name": name,
        "title": title,
        "tx": tx,
        "expected_decision": expectation,
        "decision": decision,
        "acks": result.get("acks"),
        "missing_acks": result.get("missing_acks"),
        "phase1_vote_ms": result.get("phase1_vote_ms"),
        "phase2_decision_ack_ms": result.get("phase2_decision_ack_ms"),
        "total_ms": result.get("total_ms"),
        "error": result.get("error"),
        "wal_states": states,
        "trace_file": os.path.relpath(ctx["trace"], BASE),
        "pass": passed,
    }
    print(f"\n  ── Kết quả {name}: quyết định = {decision} | ACK = {result.get('acks')} | "
          f"PASS = {passed} | trace: {row['trace_file']}")
    return row


# ── Kịch bản 1: ABORT do lock conflict (giống trace mẫu của đề bài) ───────────
def scenario_abort() -> dict:
    tx = 101
    ctx = _start_all(0, "demo1_abort", conflict_txs=[tx])
    print("\n═══ KỊCH BẢN 1 — P3 LOCK CONFLICT → GLOBAL_ABORT (Tx 101) ═══")
    sink: dict = {}
    thread = _start_tx(ctx["coord_port"], tx, sink)
    thread.join(timeout=70)
    row = _report(0, "demo1_abort", "P3 lock conflict → abort", tx, "GLOBAL_ABORT", sink, ctx)
    h.stop(*ctx["participants"], ctx["coordinator"])
    return row


# ── Kịch bản 2: COMMIT cả ba ─────────────────────────────────────────────────
def scenario_commit() -> dict:
    tx = 102
    ctx = _start_all(1, "demo2_commit")
    print("\n═══ KỊCH BẢN 2 — CẢ BA BỎ PHIẾU COMMIT (Tx 102) ═══")
    sink: dict = {}
    thread = _start_tx(ctx["coord_port"], tx, sink)
    thread.join(timeout=70)
    row = _report(1, "demo2_commit", "Ba phiếu commit → commit", tx, "GLOBAL_COMMIT", sink, ctx)
    h.stop(*ctx["participants"], ctx["coordinator"])
    return row


# ── Kịch bản 3: participant chết sau khi bỏ phiếu rồi phục hồi từ WAL ────────
def scenario_participant_reboot() -> dict:
    tx = 103
    ctx = _start_all(2, "demo3_participant_reboot", crash_after_vote=[tx])
    print("\n═══ KỊCH BẢN 3 — P2 CHẾT SAU KHI BỎ PHIẾU, REBOOT & PHỤC HỒI (Tx 103) ═══")
    sink: dict = {}
    thread = _start_tx(ctx["coord_port"], tx, sink)

    crashed = h.wait_for_trace_line(ctx["trace"], "MÔ PHỎNG CRASH", timeout=25)
    print(f"  → Đã thấy P2 crash trong trace: {crashed}")
    ctx["participants"][1].wait(timeout=10)
    time.sleep(1.0)

    print("  → Khởi động lại P2 (cùng cổng, cùng file WAL)…")
    p2_restarted = h.start_participant(2, ctx["ports"][1],
                                       os.path.join(ctx["wal_dir"], "participant2.wal"), ctx["trace"])
    h.wait_port(ctx["ports"][1])

    thread.join(timeout=70)
    row = _report(2, "demo3_participant_reboot", "Participant crash + WAL recovery", tx,
                  "GLOBAL_COMMIT", sink, ctx)
    row["crash_observed"] = crashed
    row["recovery_line"] = any("RECOVERY: Tx 103 in-doubt" in line for line in h.read_trace(ctx["trace"]))
    row["query_line"] = any("QUERY_DECISION" in line for line in h.read_trace(ctx["trace"]))
    row["pass"] = bool(row["pass"] and crashed and row["recovery_line"])
    h.stop(*ctx["participants"], p2_restarted, ctx["coordinator"])
    return row


# ── Kịch bản 4: coordinator chết sau khi ghi quyết định, phục hồi từ WAL ─────
def scenario_coordinator_recovery() -> dict:
    tx = 104
    ctx = _start_all(3, "demo4_coordinator_recovery", crash_after_decision=tx)
    print("\n═══ KỊCH BẢN 4 — COORDINATOR CHẾT SAU KHI GHI QUYẾT ĐỊNH (Tx 104) ═══")
    sink: dict = {}
    thread = _start_tx(ctx["coord_port"], tx, sink)

    ctx["coordinator"].wait(timeout=20)
    died = ctx["coordinator"].returncode
    print(f"  → Coordinator đã chết như kịch bản, mã thoát = {died}")
    thread.join(timeout=15)
    time.sleep(0.5)

    print("  → Khởi động lại coordinator (không bật tiêm lỗi) → phải đọc WAL và gửi lại quyết định…")
    coordinator2 = h.start_coordinator(ctx["coord_port"], ctx["ports"],
                                       os.path.join(ctx["wal_dir"], "coordinator.wal"), ctx["trace"])
    h.wait_port(ctx["coord_port"])
    recovered = h.wait_for_trace_line(ctx["trace"], "khôi phục)", timeout=40)
    time.sleep(0.5)

    result = {"decision": None, "acks": None, "missing_acks": None, "error": sink.get("error")}
    # Nguồn sự thật là WAL trên đĩa, không phải câu trả lời của client (client đã
    # mất kết nối khi coordinator chết):
    from wal import WriteAheadLog
    states = WriteAheadLog.state_map(os.path.join(ctx["wal_dir"], "coordinator.wal"))
    planned = [s for s in WriteAheadLog.read(os.path.join(ctx["wal_dir"], "coordinator.wal"))
               if s.get("tx") == tx and s.get("state") in ("GLOBAL_COMMIT", "GLOBAL_ABORT")]
    result["decision"] = planned[-1]["state"] if planned else None
    result["acks"] = [pid for pid in (1, 2, 3)
                      if WriteAheadLog.state_map(os.path.join(ctx["wal_dir"], f"participant{pid}.wal")).get(tx)
                      == ("COMMIT" if result["decision"] == "GLOBAL_COMMIT" else "ABORT")]
    print(f"  → WAL coordinator: {states.get(tx)} | participant đã áp dụng quyết định: {result['acks']}")
    row = _report(3, "demo4_coordinator_recovery", "Coordinator crash + log recovery", tx,
                  "GLOBAL_COMMIT", result, ctx)
    row["coordinator_exit_code"] = died
    row["recovery_completed"] = recovered
    row["pass"] = bool(row["pass"] and died == 1 and recovered)
    h.stop(*ctx["participants"], coordinator2)
    return row


SCENARIOS = {
    1: scenario_abort,
    2: scenario_commit,
    3: scenario_participant_reboot,
    4: scenario_coordinator_recovery,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Sinh trace cho các kịch bản 2PC")
    parser.add_argument("--only", type=int, choices=sorted(SCENARIOS), default=None)
    args = parser.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    selected = [args.only] if args.only else sorted(SCENARIOS)
    rows = [SCENARIOS[i]() for i in selected]

    results_path = os.path.join(OUT_DIR, "results.json")
    payload = {"scenarios": rows, "passed": sum(1 for r in rows if r["pass"]), "total": len(rows)}
    with open(results_path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
    print(f"\n  Đã ghi {results_path}: {payload['passed']}/{payload['total']} kịch bản PASS")


if __name__ == "__main__":
    main()
