#!/usr/bin/env python3
"""TCP echo server and client (0 ok, 1 OS err, 2 CLI err, 130 SIGINT)."""

import argparse
import logging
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
    level = logging.WARNING if quiet else (
        logging.DEBUG if verbosity >= 2 else logging.INFO
    )
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-7s %(name)s — %(message)s",
        datefmt="%H:%M:%S",
    )


def int_range(lo: int, hi: int, label: str):
    """Return an argparse type validator for integers in [lo, hi]."""
    def _parse(raw: str) -> int:
        try:
            val = int(raw)
        except ValueError:
            raise argparse.ArgumentTypeError(f"{label} must be an integer")
        if not (lo <= val <= hi):
            raise argparse.ArgumentTypeError(f"{label} must be {lo}..{hi}")
        return val
    return _parse


def positive_float(raw: str) -> float:
    """Validate a strictly positive float."""
    try:
        val = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("timeout must be a number")
    if val <= 0:
        raise argparse.ArgumentTypeError("timeout must be > 0")
    return val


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
    """Accept TCP connections and echo received bytes back unchanged."""

    def __init__(self, cfg: ServerConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("TCPEchoServer")
        self.connections = self.bytes_echoed = 0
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

    def _accept_loop(self, srv_sock: socket.socket) -> None:
        while not self.stop_event.is_set():
            try:
                conn, peer = srv_sock.accept()
            except socket.timeout:
                continue
            try:
                self._serve_client(conn, peer)
            except OSError as exc:
                self.log.warning("client %s:%d error: %s", *peer, exc)

    def _log_summary(self) -> None:
        dt = time.monotonic() - self.started
        self.log.info(
            "summary: %d connection(s), %d bytes echoed, %.2fs",
            self.connections, self.bytes_echoed, dt,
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
                self._accept_loop(sock)
        except KeyboardInterrupt:
            pass
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1
        self._log_summary()
        return 130


class TCPEchoClient:
    """Connect over TCP, send data, and write echoed bytes to stdout."""

    def __init__(self, cfg: ClientConfig):
        self.cfg = cfg
        self.log = logging.getLogger("TCPEchoClient")
        self.bytes_sent = self.bytes_recv = 0

    def _recv_exact(self, sock: socket.socket, expected: int) -> bytes:
        chunks: list[bytes] = []
        remaining = expected
        while remaining > 0:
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
        tty = sys.stdin.isatty()
        read_next = (
            sys.stdin.buffer.readline if tty
            else lambda: sys.stdin.buffer.read(self.cfg.chunk_size)
        )
        while chunk := read_next():
            if not self._exchange(sock, chunk):
                return 1
        return 0

    def _log_summary(self) -> None:
        self.log.info(
            "summary: sent=%d bytes, received=%d bytes",
            self.bytes_sent, self.bytes_recv,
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
        except KeyboardInterrupt:
            self._log_summary()
            return 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1
        self._log_summary()
        return rc


def build_parser() -> argparse.ArgumentParser:
    """Create CLI parser with server and client subcommands."""
    p = argparse.ArgumentParser(
        prog="tcp_echo.py",
        description="TCP echo server and client.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("-v", "--verbose", action="count", default=1,
                   help="Verbosity (-v=INFO, -vv=DEBUG).")
    p.add_argument("-q", "--quiet", action="store_true", help="Warnings only.")
    p.add_argument("--version", action="version", version="tcp_echo 1.0")
    sub = p.add_subparsers(dest="cmd", required=True)
    srv = sub.add_parser("server", help="Run TCP echo server.")
    srv.add_argument("port", type=int_range(1, 65535, "port"), help="TCP port.")
    srv.add_argument("--bind", default="0.0.0.0", help="Local bind IP.")
    cli = sub.add_parser("client", help="Run TCP echo client.")
    cli.add_argument("host", help="Server host/IP.")
    cli.add_argument("port", type=int_range(1, 65535, "port"), help="TCP port.")
    cli.add_argument("--timeout", type=positive_float, default=5.0,
                     help="Socket timeout in seconds.")
    cli.add_argument("--chunk-size", type=int_range(1, 65536, "chunk"),
                     default=DEFAULT_CHUNK, help="Max bytes per write.")
    cli.add_argument("-m", "--message", help="Send a single UTF-8 message.")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Parse arguments and run TCP server or client."""
    args = build_parser().parse_args(argv)
    configure_logging(verbosity=args.verbose, quiet=args.quiet)
    try:
        if args.cmd == "server":
            stop_event = threading.Event()
            signal.signal(signal.SIGINT, lambda *_: stop_event.set())
            cfg = ServerConfig(bind=args.bind, port=args.port)
            return TCPEchoServer(cfg, stop_event).run()
        cfg = ClientConfig(
            args.host, args.port, args.timeout, args.chunk_size, args.message
        )
        return TCPEchoClient(cfg).run()
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
