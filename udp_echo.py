#!/usr/bin/env python3
"""
udp_echo.py — UDP echo server and client with logging and graceful SIGINT.

Subcommands
-----------
server : bind a UDP port and echo incoming datagrams back unchanged
client : send typed input, stdin pipe/file, or --message and print echoes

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
UDP_BUF_SIZE = 65535
UDP_MAX_SAFE = 65507
DEFAULT_CHUNK = 1400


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
    """Validate TCP/UDP port number in range 1..65535."""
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
    """Validate UDP chunk size in range 1..65507 bytes."""
    try:
        size = int(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("chunk size must be an integer")
    if not (1 <= size <= UDP_MAX_SAFE):
        raise argparse.ArgumentTypeError(f"chunk must be 1..{UDP_MAX_SAFE}")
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
    timeout: float = 2.0
    chunk_size: int = DEFAULT_CHUNK
    message: Optional[str] = None


class UDPEchoServer:
    """Receive UDP datagrams and immediately echo them back unchanged."""

    def __init__(self, cfg: ServerConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("UDPEchoServer")
        self.packets = 0
        self.bytes_echoed = 0
        self.peers: set[tuple[str, int]] = set()
        self.started = 0.0

    def _handle_once(self, sock: socket.socket) -> None:
        try:
            data, peer = sock.recvfrom(UDP_BUF_SIZE)
        except socket.timeout:
            return
        try:
            sock.sendto(data, peer)
        except OSError as exc:
            self.log.warning("send to %s failed: %s", peer, exc)
            return
        self.packets += 1
        self.bytes_echoed += len(data)
        self.peers.add(peer)
        self.log.debug("echoed %d bytes to %s:%d", len(data), *peer)

    def _log_summary(self) -> None:
        elapsed = time.monotonic() - self.started
        self.log.info(
            "summary: %d packet(s), %d bytes, %d peer(s), %.2fs",
            self.packets,
            self.bytes_echoed,
            len(self.peers),
            elapsed,
        )

    def run(self) -> int:
        self.started = time.monotonic()
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.bind((self.cfg.bind, self.cfg.port))
                sock.settimeout(POLL_SEC)
                self.log.info(
                    "listening on %s:%d", self.cfg.bind, self.cfg.port
                )
                while not self.stop_event.is_set():
                    self._handle_once(sock)
                self._log_summary()
                return 130
        except KeyboardInterrupt:
            self._log_summary()
            return 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1


class UDPEchoClient:
    """Send UDP datagrams and write echoed responses to stdout."""

    def __init__(self, cfg: ClientConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("UDPEchoClient")
        self.sent = 0
        self.echoed = 0
        self.lost = 0
        self.bytes_sent = 0
        self.bytes_recv = 0

    def _exchange(self, sock: socket.socket, payload: bytes) -> None:
        sock.send(payload)
        self.sent += 1
        self.bytes_sent += len(payload)
        try:
            reply = sock.recv(UDP_BUF_SIZE)
        except socket.timeout:
            self.lost += 1
            self.log.warning("echo timeout after %.2fs", self.cfg.timeout)
            return
        self.echoed += 1
        self.bytes_recv += len(reply)
        sys.stdout.buffer.write(reply)
        sys.stdout.buffer.flush()

    def _run_stream(self, sock: socket.socket) -> int:
        if self.cfg.message is not None:
            self._exchange(sock, self.cfg.message.encode("utf-8"))
            return 0
        while not self.stop_event.is_set():
            chunk = read_stdin_chunk(self.cfg.chunk_size, self.stop_event)
            if not chunk:
                break
            self._exchange(sock, chunk)
        return 130 if self.stop_event.is_set() else 0

    def _log_summary(self) -> None:
        self.log.info(
            "summary: sent=%d echoed=%d lost=%d (%d/%d bytes)",
            self.sent,
            self.echoed,
            self.lost,
            self.bytes_sent,
            self.bytes_recv,
        )

    def run(self) -> int:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.settimeout(self.cfg.timeout)
                sock.connect((self.cfg.host, self.cfg.port))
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
    srv = sub.add_parser("server", help="Run UDP echo server.")
    srv.add_argument("port", type=port_type, help="UDP port to bind.")
    srv.add_argument(
        "--bind",
        default="0.0.0.0",
        help="Local IP address to bind.",
    )
    srv.set_defaults(handler="server")


def _add_client_parser(sub: argparse._SubParsersAction) -> None:
    cli = sub.add_parser("client", help="Run UDP echo client.")
    cli.add_argument("host", help="Server host/IP address.")
    cli.add_argument("port", type=port_type, help="Server UDP port.")
    cli.add_argument(
        "--timeout",
        type=positive_float,
        default=2.0,
        help="Echo wait timeout in seconds.",
    )
    cli.add_argument(
        "--chunk-size",
        type=chunk_type,
        default=DEFAULT_CHUNK,
        help="Max payload bytes per datagram for piped/file input.",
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
        prog="udp_echo.py",
        description="UDP echo server and client.",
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
    parser.add_argument("--version", action="version", version="udp_echo 1.0")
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
            return UDPEchoServer(cfg, stop_event).run()
        cfg = ClientConfig(
            host=args.host,
            port=args.port,
            timeout=args.timeout,
            chunk_size=args.chunk_size,
            message=args.message,
        )
        return UDPEchoClient(cfg, stop_event).run()
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
