#!/usr/bin/env python3
"""
udp_echo.py — Pure OOP UDP echo server and client.

Exit codes: 0 success, 1 socket/OS error, 2 CLI error, 130 SIGINT.
"""

import argparse
import logging
import signal
import socket
import sys
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Iterator, Optional


class Constants:
    """Application-wide protocol and polling constants."""

    POLL_SEC = 0.25
    UDP_BUF_SIZE = 65535
    DEFAULT_CHUNK = 1400
    MAX_UDP_PAYLOAD = 65507


class IntRangeValidator:
    """Callable argparse validator for integers within [lo, hi]."""

    def __init__(self, lo: int, hi: int, label: str) -> None:
        self.lo = lo
        self.hi = hi
        self.label = label

    def __call__(self, raw: str) -> int:
        try:
            val = int(raw)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(
                f"{self.label} must be an integer"
            ) from exc
        if not (self.lo <= val <= self.hi):
            raise argparse.ArgumentTypeError(
                f"{self.label} must be {self.lo}..{self.hi}"
            )
        return val


class PositiveFloatValidator:
    """Callable argparse validator for strictly positive floats."""

    def __init__(self, label: str = "timeout") -> None:
        self.label = label

    def __call__(self, raw: str) -> float:
        try:
            val = float(raw)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(
                f"{self.label} must be a number"
            ) from exc
        if val <= 0:
            raise argparse.ArgumentTypeError(f"{self.label} must be > 0")
        return val


class LoggingConfigurator:
    """Configures stderr logging according to verbosity flags."""

    def __init__(self, verbosity: int = 1, quiet: bool = False) -> None:
        self.verbosity = verbosity
        self.quiet = quiet

    def resolve_level(self) -> int:
        if self.quiet:
            return logging.WARNING
        if self.verbosity >= 2:
            return logging.DEBUG
        return logging.INFO

    def configure(self) -> None:
        logging.basicConfig(
            level=self.resolve_level(),
            format="%(asctime)s %(levelname)-7s %(name)s — %(message)s",
            datefmt="%H:%M:%S",
        )


@dataclass(frozen=True)
class ServerConfig:
    bind: str
    port: int


@dataclass(frozen=True)
class ClientConfig:
    host: str
    port: int
    timeout: float = 2.0
    chunk_size: int = Constants.DEFAULT_CHUNK
    message: Optional[str] = None


@dataclass
class ServerStats:
    packets: int = 0
    bytes_echoed: int = 0
    peers: set[tuple[str, int]] = field(default_factory=set)
    started: float = 0.0

    def start(self) -> None:
        self.started = time.monotonic()

    def record(self, size: int, peer: tuple[str, int]) -> None:
        self.packets += 1
        self.bytes_echoed += size
        self.peers.add(peer)

    @property
    def elapsed(self) -> float:
        return time.monotonic() - self.started


@dataclass
class ClientStats:
    sent: int = 0
    echoed: int = 0
    bytes_sent: int = 0
    bytes_recv: int = 0

    def record_sent(self, size: int) -> None:
        self.sent += 1
        self.bytes_sent += size

    def record_recv(self, size: int) -> None:
        self.echoed += 1
        self.bytes_recv += size

    @property
    def lost(self) -> int:
        return self.sent - self.echoed


class PayloadSource(ABC):
    """Strategy interface for producing outgoing UDP payloads."""

    @abstractmethod
    def chunks(self) -> Iterator[bytes]:
        """Yield byte payloads to send."""


class SingleMessageSource(PayloadSource):
    """Produces a single UTF-8 encoded message."""

    def __init__(self, message: str) -> None:
        self.message = message

    def chunks(self) -> Iterator[bytes]:
        yield self.message.encode("utf-8")


class TtyLineSource(PayloadSource):
    """Reads interactive lines from stdin."""

    def chunks(self) -> Iterator[bytes]:
        while line := sys.stdin.buffer.readline():
            yield line


class StreamChunkSource(PayloadSource):
    """Reads fixed-size chunks from piped or redirected stdin."""

    def __init__(self, chunk_size: int) -> None:
        self.chunk_size = chunk_size

    def chunks(self) -> Iterator[bytes]:
        while chunk := sys.stdin.buffer.read(self.chunk_size):
            yield chunk


class PayloadSourceFactory:
    """Selects the appropriate PayloadSource strategy for ClientConfig."""

    @staticmethod
    def create(cfg: ClientConfig) -> PayloadSource:
        if cfg.message is not None:
            return SingleMessageSource(cfg.message)
        if sys.stdin.isatty():
            return TtyLineSource()
        return StreamChunkSource(cfg.chunk_size)


class UDPEndpoint(ABC):
    """Template base class for UDP server and client endpoints."""

    def __init__(self) -> None:
        self.log = logging.getLogger(self.__class__.__name__)

    def run(self) -> int:
        self._before_run()
        exit_code = self._default_exit_code()
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                self._configure_socket(sock)
                self._execute(sock)
        except KeyboardInterrupt:
            exit_code = 130
        except OSError as exc:
            self.log.error("socket error: %s", exc)
            return 1

        self._log_summary()
        return exit_code

    def _before_run(self) -> None:
        """Hook executed before socket creation."""

    @abstractmethod
    def _default_exit_code(self) -> int:
        """Return exit code when execution finishes normally."""

    @abstractmethod
    def _configure_socket(self, sock: socket.socket) -> None:
        """Bind or connect and set timeout on the UDP socket."""

    @abstractmethod
    def _execute(self, sock: socket.socket) -> None:
        """Run main I/O loop."""

    @abstractmethod
    def _log_summary(self) -> None:
        """Log execution statistics."""


class UDPEchoServer(UDPEndpoint):
    """Receives UDP datagrams and echoes them back unchanged."""

    def __init__(
        self,
        cfg: ServerConfig,
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        super().__init__()
        self.cfg = cfg
        self.stop_event = stop_event or threading.Event()
        self.stats = ServerStats()

    def request_stop(self, *_args: object) -> None:
        """Signal handler callback to stop the server gracefully."""
        self.stop_event.set()

    def _before_run(self) -> None:
        self.stats.start()

    def _default_exit_code(self) -> int:
        return 130

    def _configure_socket(self, sock: socket.socket) -> None:
        sock.bind((self.cfg.bind, self.cfg.port))
        sock.settimeout(Constants.POLL_SEC)
        self.log.info("listening on %s:%d", self.cfg.bind, self.cfg.port)

    def _execute(self, sock: socket.socket) -> None:
        while not self.stop_event.is_set():
            self._handle_once(sock)

    def _handle_once(self, sock: socket.socket) -> None:
        try:
            data, peer = sock.recvfrom(Constants.UDP_BUF_SIZE)
        except socket.timeout:
            return
        try:
            sock.sendto(data, peer)
        except OSError as exc:
            self.log.warning("send to %s failed: %s", peer, exc)
            return

        self.stats.record(len(data), peer)
        self.log.debug("echoed %d bytes to %s:%d", len(data), *peer)

    def _log_summary(self) -> None:
        self.log.info(
            "summary: %d packet(s), %d bytes, %d peer(s), %.2fs",
            self.stats.packets,
            self.stats.bytes_echoed,
            len(self.stats.peers),
            self.stats.elapsed,
        )


class UDPEchoClient(UDPEndpoint):
    """Sends UDP datagrams and writes echoed responses to stdout."""

    def __init__(self, cfg: ClientConfig, source: PayloadSource) -> None:
        super().__init__()
        self.cfg = cfg
        self.source = source
        self.stats = ClientStats()

    def _default_exit_code(self) -> int:
        return 0

    def _configure_socket(self, sock: socket.socket) -> None:
        sock.settimeout(self.cfg.timeout)
        sock.connect((self.cfg.host, self.cfg.port))

    def _execute(self, sock: socket.socket) -> None:
        for payload in self.source.chunks():
            self._exchange(sock, payload)

    def _exchange(self, sock: socket.socket, payload: bytes) -> None:
        sock.send(payload)
        self.stats.record_sent(len(payload))
        try:
            reply = sock.recv(Constants.UDP_BUF_SIZE)
        except socket.timeout:
            self.log.warning("echo timeout after %.2fs", self.cfg.timeout)
            return

        self.stats.record_recv(len(reply))
        sys.stdout.buffer.write(reply)
        sys.stdout.buffer.flush()

    def _log_summary(self) -> None:
        self.log.info(
            "summary: sent=%d echoed=%d lost=%d (%d/%d bytes)",
            self.stats.sent,
            self.stats.echoed,
            self.stats.lost,
            self.stats.bytes_sent,
            self.stats.bytes_recv,
        )


class CLIParser:
    """Builds and executes the command-line argument parser."""

    def __init__(self) -> None:
        self._parser = self._build()

    def parse(self, argv: Optional[list[str]] = None) -> argparse.Namespace:
        return self._parser.parse_args(argv)

    def _build(self) -> argparse.ArgumentParser:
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
        self._add_server_args(sub)
        self._add_client_args(sub)
        return parser

    def _add_server_args(self, sub: argparse._SubParsersAction) -> None:
        srv = sub.add_parser("server", help="Run UDP echo server.")
        srv.add_argument(
            "port",
            type=IntRangeValidator(1, 65535, "port"),
            help="UDP port to bind.",
        )
        srv.add_argument("--bind", default="0.0.0.0", help="Local bind IP.")

    def _add_client_args(self, sub: argparse._SubParsersAction) -> None:
        cli = sub.add_parser("client", help="Run UDP echo client.")
        cli.add_argument("host", help="Server host/IP address.")
        cli.add_argument(
            "port",
            type=IntRangeValidator(1, 65535, "port"),
            help="Server UDP port.",
        )
        cli.add_argument(
            "--timeout",
            type=PositiveFloatValidator("timeout"),
            default=2.0,
            help="Echo wait timeout in seconds.",
        )
        cli.add_argument(
            "--chunk-size",
            type=IntRangeValidator(1, Constants.MAX_UDP_PAYLOAD, "chunk"),
            default=Constants.DEFAULT_CHUNK,
            help="Max payload bytes per datagram for piped/file input.",
        )
        cli.add_argument(
            "-m",
            "--message",
            help="Send a single UTF-8 message instead of reading stdin.",
        )


class UDPEchoApplication:
    """Top-level application coordinator."""

    def __init__(self, parser: Optional[CLIParser] = None) -> None:
        self.parser = parser or CLIParser()

    def run(self, argv: Optional[list[str]] = None) -> int:
        args = self.parser.parse(argv)
        LoggingConfigurator(verbosity=args.verbose, quiet=args.quiet).configure()
        endpoint = self._create_endpoint(args)
        try:
            return endpoint.run()
        except BrokenPipeError:
            return 0

    def _create_endpoint(self, args: argparse.Namespace) -> UDPEndpoint:
        if args.cmd == "server":
            cfg = ServerConfig(bind=args.bind, port=args.port)
            server = UDPEchoServer(cfg)
            signal.signal(signal.SIGINT, server.request_stop)
            return server

        cfg = ClientConfig(
            host=args.host,
            port=args.port,
            timeout=args.timeout,
            chunk_size=args.chunk_size,
            message=args.message,
        )
        source = PayloadSourceFactory.create(cfg)
        return UDPEchoClient(cfg, source)


if __name__ == "__main__":
    raise SystemExit(UDPEchoApplication().run())