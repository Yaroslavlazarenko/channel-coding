#!/usr/bin/env python3
"""UDP echo server and client (0 ok, 1 OS err, 2 CLI err, 130 SIGINT)."""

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
UDP_BUF_SIZE = 65535
DEFAULT_CHUNK = 1400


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
    timeout: float = 2.0
    chunk_size: int = DEFAULT_CHUNK
    message: Optional[str] = None


class UDPEchoServer:
    """Receive UDP datagrams and echo them back unchanged."""

    def __init__(self, cfg: ServerConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("UDPEchoServer")
        self.packets = self.bytes_echoed = 0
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
        dt = time.monotonic() - self.started
        self.log.info(
            "summary: %d packet(s), %d bytes, %d peer(s), %.2fs",
            self.packets, self.bytes_echoed, len(self.peers), dt,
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
        except KeyboardInterrupt:
            pass
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1
        self._log_summary()
        return 130


class UDPEchoClient:
    """Send UDP datagrams and write echoed responses to stdout."""

    def __init__(self, cfg: ClientConfig):
        self.cfg = cfg
        self.log = logging.getLogger("UDPEchoClient")
        self.sent = self.echoed = self.bytes_sent = self.bytes_recv = 0

    def _exchange(self, sock: socket.socket, payload: bytes) -> None:
        sock.send(payload)
        self.sent += 1
        self.bytes_sent += len(payload)
        try:
            reply = sock.recv(UDP_BUF_SIZE)
        except socket.timeout:
            self.log.warning("echo timeout after %.2fs", self.cfg.timeout)
            return
        self.echoed += 1
        self.bytes_recv += len(reply)
        sys.stdout.buffer.write(reply)
        sys.stdout.buffer.flush()

    def _run_stream(self, sock: socket.socket) -> None:
        if self.cfg.message is not None:
            self._exchange(sock, self.cfg.message.encode("utf-8"))
            return
        tty = sys.stdin.isatty()
        read_next = (
            sys.stdin.buffer.readline if tty
            else lambda: sys.stdin.buffer.read(self.cfg.chunk_size)
        )
        while chunk := read_next():
            self._exchange(sock, chunk)

    def _log_summary(self) -> None:
        lost = self.sent - self.echoed
        self.log.info(
            "summary: sent=%d echoed=%d lost=%d (%d/%d bytes)",
            self.sent, self.echoed, lost, self.bytes_sent, self.bytes_recv,
        )

    def run(self) -> int:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.settimeout(self.cfg.timeout)
                sock.connect((self.cfg.host, self.cfg.port))
                self._run_stream(sock)
        except KeyboardInterrupt:
            self._log_summary()
            return 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1
        self._log_summary()
        return 0


def build_parser() -> argparse.ArgumentParser:
    """Create CLI parser with server and client subcommands."""
    p = argparse.ArgumentParser(
        prog="udp_echo.py",
        description="UDP echo server and client.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("-v", "--verbose", action="count", default=1,
                   help="Verbosity (-v=INFO, -vv=DEBUG).")
    p.add_argument("-q", "--quiet", action="store_true", help="Warnings only.")
    p.add_argument("--version", action="version", version="udp_echo 1.0")
    sub = p.add_subparsers(dest="cmd", required=True)
    srv = sub.add_parser("server", help="Run UDP echo server.")
    srv.add_argument("port", type=int_range(1, 65535, "port"), help="UDP port.")
    srv.add_argument("--bind", default="0.0.0.0", help="Local bind IP.")
    cli = sub.add_parser("client", help="Run UDP echo client.")
    cli.add_argument("host", help="Server host/IP.")
    cli.add_argument("port", type=int_range(1, 65535, "port"), help="UDP port.")
    cli.add_argument("--timeout", type=positive_float, default=2.0,
                     help="Echo wait timeout in seconds.")
    cli.add_argument("--chunk-size", type=int_range(1, 65507, "chunk"),
                     default=DEFAULT_CHUNK, help="Max bytes per datagram.")
    cli.add_argument("-m", "--message", help="Send a single UTF-8 message.")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Parse arguments and run UDP server or client."""
    args = build_parser().parse_args(argv)
    configure_logging(verbosity=args.verbose, quiet=args.quiet)
    try:
        if args.cmd == "server":
            stop_event = threading.Event()
            signal.signal(signal.SIGINT, lambda *_: stop_event.set())
            cfg = ServerConfig(bind=args.bind, port=args.port)
            return UDPEchoServer(cfg, stop_event).run()
        cfg = ClientConfig(
            args.host, args.port, args.timeout, args.chunk_size, args.message
        )
        return UDPEchoClient(cfg).run()
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
