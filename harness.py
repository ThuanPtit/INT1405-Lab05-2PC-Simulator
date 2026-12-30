"""
harness.py — Hàm dùng chung để dựng kịch bản có tiêm lỗi.

Mỗi node là MỘT TIẾN TRÌNH THẬT (subprocess), không phải thread — nhờ vậy mới
"giết" và "khởi động lại" được thật, đúng yêu cầu failure injection của đề bài.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PYTHON = sys.executable


def fresh_dir(path: str) -> str:
    """Xoá sạch rồi tạo lại thư mục (WAL và trace của mỗi kịch bản để riêng)."""
    if os.path.exists(path):
        shutil.rmtree(path)
    os.makedirs(path, exist_ok=True)
    return path


def port_open(port: int, host: str = "127.0.0.1") -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.2)
        return sock.connect_ex((host, port)) == 0


def wait_port(port: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_open(port):
            return True
        time.sleep(0.05)
    return False


def start_participant(pid: int, port: int, wal_path: str, trace_file: str,
                      conflict_txs: list[int] | None = None,
                      crash_after_vote: list[int] | None = None) -> subprocess.Popen:
    cmd = [PYTHON, os.path.join(HERE, "participant.py"),
           "--id", str(pid), "--port", str(port), "--wal", wal_path, "--trace-file", trace_file]
    for tx in conflict_txs or []:
        cmd += ["--conflict-tx", str(tx)]
    for tx in crash_after_vote or []:
        cmd += ["--crash-after-vote", str(tx)]
    return subprocess.Popen(cmd, cwd=HERE)


def start_coordinator(port: int, participant_ports: list[int], wal_path: str,
                      trace_file: str, crash_after_decision: int | None = None) -> subprocess.Popen:
    cmd = [PYTHON, os.path.join(HERE, "coordinator.py"),
           "--port", str(port), "--participants", ",".join(str(p) for p in participant_ports),
           "--wal", wal_path, "--trace-file", trace_file]
    if crash_after_decision is not None:
        cmd += ["--crash-after-decision", str(crash_after_decision)]
    return subprocess.Popen(cmd, cwd=HERE)


def stop(*processes: subprocess.Popen | None) -> None:
    for proc in processes:
        if proc is not None and proc.poll() is None:
            proc.terminate()
    for proc in processes:
        if proc is not None and proc.poll() is None:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def read_trace(trace_file: str) -> list[str]:
    if not os.path.exists(trace_file):
        return []
    with open(trace_file, encoding="utf-8") as fh:
        return [line.rstrip("\n") for line in fh if line.strip()]


def wait_for_trace_line(trace_file: str, needle: str, timeout: float = 20.0) -> bool:
    """Chờ cho tới khi trace chung có dòng chứa `needle` (dò theo thời gian thực)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if any(needle in line for line in read_trace(trace_file)):
            return True
        time.sleep(0.05)
    return False
