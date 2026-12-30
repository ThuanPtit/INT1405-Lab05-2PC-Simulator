"""
client.py — Client điều khiển coordinator.

Coordinator là một socket server, nên giao dịch được khởi động từ bên ngoài:

    python client.py --port 5010 --start 101
    python client.py --port 5010 --status
"""

from __future__ import annotations

import argparse
import json
import socket

from net import LineReader, connect_with_retry, send


def send_command(port: int, command: dict, host: str = "127.0.0.1", timeout: float = 60.0) -> dict:
    """Gửi 1 lệnh tới coordinator và đọc trả lời (dùng cho cả demo và kiểm thử)."""
    sock = connect_with_retry(host, port, attempts=10, delay=0.2)
    sock.settimeout(timeout)
    reader = LineReader(sock)
    try:
        send(sock, command)
        reply = reader.read_message(timeout=timeout)
        if reply is None:
            raise ConnectionError("Coordinator đóng kết nối mà không trả lời (có thể đã crash — đúng như kịch bản tiêm lỗi)")
        return reply
    finally:
        sock.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Client điều khiển coordinator 2PC")
    parser.add_argument("--port", type=int, default=5010)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--start", type=int, default=None, help="bắt đầu giao dịch với mã tx này")
    parser.add_argument("--status", action="store_true")
    args = parser.parse_args()

    if args.start is not None:
        reply = send_command(args.port, {"command": "START", "tx": args.start}, args.host)
        print(json.dumps(reply, ensure_ascii=False, indent=2))
    elif args.status:
        reply = send_command(args.port, {"command": "STATUS"}, args.host)
        print(json.dumps(reply, ensure_ascii=False, indent=2))
    else:
        parser.error("cần --start <tx> hoặc --status")


if __name__ == "__main__":
    main()
