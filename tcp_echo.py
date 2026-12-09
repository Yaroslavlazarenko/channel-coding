#!/usr/bin/env python3
"""
tcp_echo.py — TCP echo server and client with logging and graceful SIGINT.

Subcommands
-----------
server : listen on a TCP port and echo accepted streams back unchanged
client : connect to server, send stdin/file/--message, print echoed bytes

Exit codes
----------
0   success
1   socket or OS error
2   CLI or validation error
130 interrupted by SIGINT (Ctrl-C)
"""

import argparse
import logging
import os
import select
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass
from typing import Optional

POLL_SEC = 0.25
DEFAULT_CHUNK = 4096


def configure_logging(verbosity: int = 1, quiet: bool = False) -> None:
    """Configure stderr logging (-q=WARNING, default/-v=INFO, -vv=DEBUG)."""
    if quiet:
        level = logging.WARNING
    elif verbosity >= 2:
        level = logging.DEBUG
    else:
        level = logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s — %(message)s",
        datefmt="%H:%M:%S",
    )


def port_type(raw: str) -> int:
    """Validate TCP port number in range 1..65535."""
    try:
        port = int(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("port must be an integer")
    if not (1 <= port <= 65535):
        raise argparse.ArgumentTypeError("port must be 1..65535")
    return port


def positive_float(raw: str) -> float:
    """Validate strictly positive floating-point value."""
    try:
        val = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("value must be a number")
    if val <= 0:
        raise argparse.ArgumentTypeError("value must be > 0")
    return val


def chunk_type(raw: str) -> int:
    """Validate TCP chunk size in range 1..65536 bytes."""
    try:
        size = int(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("chunk size must be an integer")
    if not (1 <= size <= 65536):
        raise argparse.ArgumentTypeError("chunk must be 1..65536")
    return size


def read_stdin_chunk(chunk_size: int, stop_event: threading.Event) -> bytes:
    """Read next line (TTY) or binary chunk (pipe/file) with SIGINT check."""
    if not sys.stdin.isatty():
        return sys.stdin.buffer.read(chunk_size)
    while not stop_event.is_set():
        if os.name == "posix":
            ready, _, _ = select.select([sys.stdin.buffer], [], [], POLL_SEC)
            if not ready:
                continue
        return sys.stdin.buffer.readline()
    return b""


@dataclass
class ServerConfig:
    bind: str
    port: int


@dataclass
class ClientConfig:
    host: str
    port: int
    timeout: float = 5.0
    chunk_size: int = DEFAULT_CHUNK
    message: Optional[str] = None


class TCPEchoServer:
    """Accept TCP connections and echo all received bytes back unchanged."""

    def __init__(self, cfg: ServerConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("TCPEchoServer")
        self.connections = 0
        self.bytes_echoed = 0
        self.started = 0.0

    def _serve_client(self, conn: socket.socket, peer: tuple[str, int]) -> None:
        conn.settimeout(POLL_SEC)
        self.connections += 1
        self.log.info("client connected from %s:%d", *peer)
        with conn:
            while not self.stop_event.is_set():
                try:
                    data = conn.recv(DEFAULT_CHUNK)
                except socket.timeout:
                    continue
                if not data:
                    break
                conn.sendall(data)
                self.bytes_echoed += len(data)
                self.log.debug("echoed %d bytes to %s:%d", len(data), *peer)
        self.log.info("client disconnected %s:%d", *peer)

    def _accept_loop(self, srv_sock: socket.socket) -> int:
        while not self.stop_event.is_set():
            try:
                conn, peer = srv_sock.accept()
            except socket.timeout:
                continue
            try:
                self._serve_client(conn, peer)
            except OSError as exc:
                self.log.warning("client %s:%d error: %s", *peer, exc)
        return 130

    def _log_summary(self) -> None:
        elapsed = time.monotonic() - self.started
        self.log.info(
            "summary: %d connection(s), %d bytes echoed, %.2fs",
            self.connections,
            self.bytes_echoed,
            elapsed,
        )

    def run(self) -> int:
        self.started = time.monotonic()
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind((self.cfg.bind, self.cfg.port))
                sock.listen(5)
                sock.settimeout(POLL_SEC)
                self.log.info(
                    "listening on %s:%d", self.cfg.bind, self.cfg.port
                )
                rc = self._accept_loop(sock)
                self._log_summary()
                return rc
        except KeyboardInterrupt:
            self._log_summary()
            return 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1


class TCPEchoClient:
    """Connect over TCP, transmit data, and write echoed bytes to stdout."""

    def __init__(self, cfg: ClientConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("TCPEchoClient")
        self.bytes_sent = 0
        self.bytes_recv = 0

    def _recv_exact(self, sock: socket.socket, expected: int) -> bytes:
        chunks: list[bytes] = []
        remaining = expected
        while remaining > 0 and not self.stop_event.is_set():
            part = sock.recv(remaining)
            if not part:
                break
            chunks.append(part)
            remaining -= len(part)
        return b"".join(chunks)

    def _exchange(self, sock: socket.socket, payload: bytes) -> bool:
        sock.sendall(payload)
        self.bytes_sent += len(payload)
        reply = self._recv_exact(sock, len(payload))
        self.bytes_recv += len(reply)
        if reply:
            sys.stdout.buffer.write(reply)
            sys.stdout.buffer.flush()
        if len(reply) < len(payload):
            self.log.warning("server closed connection early")
            return False
        return True

    def _run_stream(self, sock: socket.socket) -> int:
        if self.cfg.message is not None:
            ok = self._exchange(sock, self.cfg.message.encode("utf-8"))
            return 0 if ok else 1
        while not self.stop_event.is_set():
            chunk = read_stdin_chunk(self.cfg.chunk_size, self.stop_event)
            if not chunk:
                break
            if not self._exchange(sock, chunk):
                return 1
        return 130 if self.stop_event.is_set() else 0

    def _log_summary(self) -> None:
        self.log.info(
            "summary: sent=%d bytes, received=%d bytes",
            self.bytes_sent,
            self.bytes_recv,
        )

    def run(self) -> int:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(self.cfg.timeout)
                sock.connect((self.cfg.host, self.cfg.port))
                self.log.info(
                    "connected to %s:%d", self.cfg.host, self.cfg.port
                )
                rc = self._run_stream(sock)
                self._log_summary()
                return rc
        except KeyboardInterrupt:
            self._log_summary()
            return 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1


def _add_server_parser(sub: argparse._SubParsersAction) -> None:
    srv = sub.add_parser("server", help="Run TCP echo server.")
    srv.add_argument("port", type=port_type, help="TCP port to listen on.")
    srv.add_argument(
        "--bind",
        default="0.0.0.0",
        help="Local IP address to bind.",
    )
    srv.set_defaults(handler="server")


def _add_client_parser(sub: argparse._SubParsersAction) -> None:
    cli = sub.add_parser("client", help="Run TCP echo client.")
    cli.add_argument("host", help="Server host/IP address.")
    cli.add_argument("port", type=port_type, help="Server TCP port.")
    cli.add_argument(
        "--timeout",
        type=positive_float,
        default=5.0,
        help="Socket connect/read timeout in seconds.",
    )
    cli.add_argument(
        "--chunk-size",
        type=chunk_type,
        default=DEFAULT_CHUNK,
        help="Max payload bytes per write for piped/file input.",
    )
    cli.add_argument(
        "-m",
        "--message",
        help="Send a single UTF-8 message instead of reading stdin.",
    )
    cli.set_defaults(handler="client")


def build_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser with server and client subcommands."""
    parser = argparse.ArgumentParser(
        prog="tcp_echo.py",
        description="TCP echo server and client.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="count",
        default=1,
        help="Increase verbosity (-v=INFO, -vv=DEBUG).",
    )
    parser.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Warnings only (overrides -v).",
    )
    parser.add_argument("--version", action="version", version="tcp_echo 1.0")
    sub = parser.add_subparsers(dest="cmd", required=True)
    _add_server_parser(sub)
    _add_client_parser(sub)
    return parser


def install_signal_handlers(stop_event: threading.Event) -> None:
    """Set stop_event on SIGINT for graceful shutdown."""
    log = logging.getLogger("signal")

    def _on_sigint(_signum: int, _frame) -> None:
        log.info("Received SIGINT; stopping...")
        stop_event.set()

    signal.signal(signal.SIGINT, _on_sigint)


def main(argv: Optional[list[str]] = None) -> int:
    """Entry point for CLI execution."""
    args = build_parser().parse_args(argv)
    configure_logging(verbosity=args.verbose, quiet=args.quiet)
    stop_event = threading.Event()
    install_signal_handlers(stop_event)
    try:
        if args.handler == "server":
            cfg = ServerConfig(bind=args.bind, port=args.port)
            return TCPEchoServer(cfg, stop_event).run()
        cfg = ClientConfig(
            host=args.host,
            port=args.port,
            timeout=args.timeout,
            chunk_size=args.chunk_size,
            message=args.message,
        )
        return TCPEchoClient(cfg, stop_event).run()
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
