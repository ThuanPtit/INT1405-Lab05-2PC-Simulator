"""
net.py — Khung truyền thông: JSON theo dòng (newline-delimited JSON) trên TCP.

Kèm hai tiện ích dùng chung cho cả lab:
  * Trace  — in ra màn hình ĐỒNG THỜI ghi vào một file trace chung, để các
             tiến trình khác nhau ghép lại thành một dòng thời gian duy nhất.
  * Socket helpers — send/recv có khung, connect có thử lại.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time


# ── UTF-8 cho console Windows ────────────────────────────────────────────────
# Console mặc định của Windows là cp1252/cp437 nên không in được tiếng Việt và
# các ký tự khung (═, →, …) — chương trình sẽ chết với UnicodeEncodeError ngay
# dòng đầu. net.py được mọi tiến trình (coordinator/participant/client/harness/
# test) import, nên chuẩn hóa stdout/stderr ở đây là đủ cho cả cụm.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError, OSError):
        pass


# ── Trace: một dòng thời gian duy nhất cho nhiều tiến trình ──────────────────
class Trace:
    """
    Ghi vào file chung bằng os.write + O_APPEND, có KHOÁ giữa các tiến trình:
    nhiều node cùng ghi một file nên nếu không khoá, dòng có thể bị xé đôi
    (đã quan sát thấy thật khi chạy thử). Khoá dùng file .lock tạo bằng O_EXCL,
    kèm cơ chế dọn khoá cũ nếu tiến trình giữ khoá bị crash.
    """

    def __init__(self, path: str | None = None, prefix: str = "") -> None:
        self.fd: int | None = None
        self.prefix = prefix
        self.path = os.path.abspath(path) if path else None
        if self.path:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            self.fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            self.lock_path = self.path + ".lock"
        else:
            self.lock_path = None

    def _acquire(self) -> bool:
        """Lấy khoá ghi. Trả về False nếu phải ghi không khoá (khoá cũ không dọn được)."""
        for _ in range(400):
            try:
                fd = os.open(self.lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.close(fd)
                return True
            except FileExistsError:
                try:
                    if time.time() - os.path.getmtime(self.lock_path) > 2.0:
                        os.unlink(self.lock_path)  # tiến trình giữ khoá đã chết
                        continue
                except OSError:
                    pass
                time.sleep(0.002)
            except OSError:
                return False
        return False

    def line(self, tag: str, message: str, echo: bool = True) -> str:
        text = f"[{tag}] {message}"
        if self.fd is not None:
            locked = self._acquire()
            try:
                os.write(self.fd, (text + "\n").encode("utf-8"))
            finally:
                if locked:
                    try:
                        os.unlink(self.lock_path)
                    except OSError:
                        pass
        if echo:
            print(text, flush=True)
        return text

    def system(self, message: str) -> str:
        return self.line("SYSTEM", message)

    def close(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


# ── Khung thông điệp ─────────────────────────────────────────────────────────
def encode(message: dict) -> bytes:
    return (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")


def send(sock: socket.socket, message: dict) -> None:
    sock.sendall(encode(message))


class LineReader:
    """Đọc socket và trả về từng dict JSON hoàn chỉnh theo dòng."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.buffer = b""

    def read_message(self, timeout: float | None = None) -> dict | None:
        """None = kết nối đã đóng."""
        if timeout is not None:
            self.sock.settimeout(timeout)
        while b"\n" not in self.buffer:
            try:
                chunk = self.sock.recv(4096)
            except (socket.timeout, TimeoutError):
                return None
            if not chunk:
                return None
            self.buffer += chunk
        line, _, self.buffer = self.buffer.partition(b"\n")
        if not line.strip():
            return self.read_message(timeout)
        return json.loads(line.decode("utf-8"))


def tune_socket(sock: socket.socket) -> socket.socket:
    """
    Tắt Nagle (TCP_NODELAY). Thông điệp của 2PC rất nhỏ và cần đi ngay; nếu để
    Nagle bật, nó chờ gộp gói và mỗi lượt phải chịu thêm ~200–500 ms do tương
    tác với delayed-ACK — đã quan sát thấy đúng hiện tượng này khi chạy thử.
    """
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass
    return sock


def connect_with_retry(host: str, port: int, attempts: int = 20, delay: float = 0.25) -> socket.socket:
    """Kết nối tới một server vừa được khởi động (chờ cổng mở)."""
    last_error: Exception | None = None
    for _ in range(attempts):
        try:
            sock = socket.create_connection((host, port), timeout=5)
            sock.settimeout(None)
            return tune_socket(sock)
        except OSError as exc:
            last_error = exc
            time.sleep(delay)
    raise ConnectionError(f"Không kết nối được {host}:{port} — {last_error}")


def make_server(host: str, port: int, backlog: int = 8) -> socket.socket:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(backlog)
    return server
