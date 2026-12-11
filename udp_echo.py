#!/usr/bin/env python3
"""UDP echo server and client for the Channel Coding practicum."""

import argparse
import logging
import signal
import socket
import sys
import threading
import time
from typing import Iterator, Optional

BUF_SIZE = 65535
CHUNK_SIZE = 1400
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
    """Validate UDP port number in range 1..65535."""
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
        else lambda: sys.stdin.buffer.read(CHUNK_SIZE)
    )
    while chunk := reader():
        yield chunk


def echo_once(sock: socket.socket) -> Optional[int]:
    """Receive one datagram and echo it back; return size or None."""
    try:
        data, peer = sock.recvfrom(BUF_SIZE)
    except socket.timeout:
        return None
    sock.sendto(data, peer)
    logging.debug("echoed %d B to %s:%d", len(data), *peer)
    return len(data)


def run_server(bind: str, port: int, stop: threading.Event) -> int:
    """Listen for UDP datagrams and echo each back to its sender."""
    started = time.monotonic()
    packets, total_bytes = 0, 0
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind((bind, port))
            sock.settimeout(POLL_SEC)
            logging.info("UDP server listening on %s:%d", bind, port)
            while not stop.is_set():
                size = echo_once(sock)
                if size is not None:
                    packets += 1
                    total_bytes += size
    except KeyboardInterrupt:
        pass
    except OSError as exc:
        logging.error("socket error: %s", exc)
        return 1
    elapsed = time.monotonic() - started
    logging.info("summary: %d pkt(s), %d B, %.2fs", packets, total_bytes, elapsed)
    return 130


def exchange_once(sock: socket.socket, chunk: bytes, timeout: float) -> bool:
    """Send one datagram and write echoed reply to stdout."""
    sock.send(chunk)
    try:
        reply = sock.recv(BUF_SIZE)
    except socket.timeout:
        logging.warning("timeout after %.2fs", timeout)
        return False
    sys.stdout.buffer.write(reply)
    sys.stdout.buffer.flush()
    return True


def run_client(
    host: str, port: int, timeout: float, message: Optional[str]
) -> int:
    """Send UDP datagrams and write echoed responses to stdout."""
    sent = echoed = 0
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(timeout)
            sock.connect((host, port))
            for chunk in read_chunks(message):
                sent += 1
                if exchange_once(sock, chunk, timeout):
                    echoed += 1
    except KeyboardInterrupt:
        logging.info("summary: sent=%d echoed=%d", sent, echoed)
        return 130
    except OSError as exc:
        logging.error("socket error: %s", exc)
        return 1
    logging.info("summary: sent=%d echoed=%d", sent, echoed)
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build CLI parser with server and client subcommands."""
    p = argparse.ArgumentParser(description="UDP echo server and client.")
    p.add_argument("-v", "--verbose", action="store_true", help="Debug logs.")
    sub = p.add_subparsers(dest="cmd", required=True)

    srv = sub.add_parser("server", help="Run UDP echo server.")
    srv.add_argument("port", type=valid_port, help="UDP port to bind.")
    srv.add_argument("--bind", default="0.0.0.0", help="Local bind IP.")

    cli = sub.add_parser("client", help="Run UDP echo client.")
    cli.add_argument("host", help="Server host or IP.")
    cli.add_argument("port", type=valid_port, help="Server UDP port.")
    cli.add_argument(
        "--timeout", type=float, default=2.0, help="Echo timeout (s)."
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