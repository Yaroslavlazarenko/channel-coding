#!/usr/bin/env python3
"""TCP echo server and client for the Channel Coding practicum."""

import argparse
import logging
import signal
import socket
import sys
import threading
import time
from typing import Iterator, Optional

BUF_SIZE = 4096
POLL_SEC = 0.25


def setup_logging(verbose: bool) -> None:
    """Configure stderr logging so stdout stays clean for echoed data."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )


def valid_port(raw: str) -> int:
    """Validate TCP port number in range 1..65535."""
    port = int(raw)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be 1..65535")
    return port


def read_chunks(message: Optional[str]) -> Iterator[bytes]:
    """Yield byte chunks from --message, TTY lines, or piped stdin."""
    if message is not None:
        yield message.encode("utf-8")
        return
    reader = (
        sys.stdin.buffer.readline
        if sys.stdin.isatty()
        else lambda: sys.stdin.buffer.read(BUF_SIZE)
    )
    while chunk := reader():
        yield chunk


def recv_exact(sock: socket.socket, size: int) -> bytes:
    """Receive up to `size` bytes until complete or connection closes."""
    parts = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(min(remaining, BUF_SIZE))
        if not chunk:
            break
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)


def serve_client(
    conn: socket.socket, peer: tuple[str, int], stop: threading.Event
) -> int:
    """Echo incoming TCP bytes from one client until EOF or stop."""
    total = 0
    conn.settimeout(POLL_SEC)
    logging.info("accepted %s:%d", *peer)
    with conn:
        while not stop.is_set():
            try:
                data = conn.recv(BUF_SIZE)
            except socket.timeout:
                continue
            if not data:
                break
            conn.sendall(data)
            total += len(data)
            logging.debug("echoed %d B to %s:%d", len(data), *peer)
    logging.info("closed %s:%d (%d B)", *peer, total)
    return total


def accept_loop(
    srv: socket.socket, stop: threading.Event
) -> tuple[int, int]:
    """Accept and serve TCP clients until stop event is set."""
    conns, total_bytes = 0, 0
    while not stop.is_set():
        try:
            conn, peer = srv.accept()
        except socket.timeout:
            continue
        conns += 1
        total_bytes += serve_client(conn, peer, stop)
    return conns, total_bytes


def run_server(bind: str, port: int, stop: threading.Event) -> int:
    """Listen for TCP connections and echo incoming streams."""
    started = time.monotonic()
    conns, total_bytes = 0, 0
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind((bind, port))
            srv.listen()
            srv.settimeout(POLL_SEC)
            logging.info("TCP server listening on %s:%d", bind, port)
            conns, total_bytes = accept_loop(srv, stop)
    except KeyboardInterrupt:
        pass
    except OSError as exc:
        logging.error("socket error: %s", exc)
        return 1
    elapsed = time.monotonic() - started
    logging.info(
        "summary: %d conn(s), %d B, %.2fs", conns, total_bytes, elapsed
    )
    return 130


def stream_echo(sock: socket.socket, message: Optional[str]) -> tuple[int, int]:
    """Send input chunks over TCP and write echoed bytes to stdout."""
    sent_bytes = recv_bytes = 0
    for chunk in read_chunks(message):
        sock.sendall(chunk)
        sent_bytes += len(chunk)
        reply = recv_exact(sock, len(chunk))
        recv_bytes += len(reply)
        sys.stdout.buffer.write(reply)
        sys.stdout.buffer.flush()
        if len(reply) < len(chunk):
            break
    return sent_bytes, recv_bytes


def run_client(
    host: str, port: int, timeout: float, message: Optional[str]
) -> int:
    """Connect to TCP echo server, send input, and print replies."""
    sent_bytes = recv_bytes = 0
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout)
            sock.connect((host, port))
            sent_bytes, recv_bytes = stream_echo(sock, message)
    except KeyboardInterrupt:
        logging.info("summary: sent=%d B recv=%d B", sent_bytes, recv_bytes)
        return 130
    except OSError as exc:
        logging.error("socket error: %s", exc)
        return 1
    logging.info("summary: sent=%d B recv=%d B", sent_bytes, recv_bytes)
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build CLI parser with server and client subcommands."""
    p = argparse.ArgumentParser(description="TCP echo server and client.")
    p.add_argument("-v", "--verbose", action="store_true", help="Debug logs.")
    sub = p.add_subparsers(dest="cmd", required=True)

    srv = sub.add_parser("server", help="Run TCP echo server.")
    srv.add_argument("port", type=valid_port, help="TCP port to bind.")
    srv.add_argument("--bind", default="0.0.0.0", help="Local bind IP.")

    cli = sub.add_parser("client", help="Run TCP echo client.")
    cli.add_argument("host", help="Server host or IP.")
    cli.add_argument("port", type=valid_port, help="Server TCP port.")
    cli.add_argument(
        "--timeout", type=float, default=5.0, help="Socket timeout (s)."
    )
    cli.add_argument("-m", "--message", help="Send one UTF-8 message.")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Parse CLI arguments and run server or client."""
    args = build_parser().parse_args(argv)
    setup_logging(args.verbose)
    try:
        if args.cmd == "server":
            stop = threading.Event()
            signal.signal(signal.SIGINT, lambda *_: stop.set())
            return run_server(args.bind, args.port, stop)
        return run_client(args.host, args.port, args.timeout, args.message)
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())