#!/usr/bin/env python3
"""
udpsay.py — One-way UDP sender/receiver with simple logging & SIGINT.

Subcommands
-----------
recv : bind a UDP port, receive one datagram, write payload to stdout
send : send one UDP datagram from --message or stdin

Exit codes
----------
0   success
1   generic socket/OS error
2   CLI/validation error
124 overall timeout (recv)
130 interrupted by signal (SIGINT)
"""

import argparse
import logging
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass
from typing import Optional

UDP_MAX_SAFE = 65507  # practical IPv4 payload limit


# -------- Logging (simple) --------
def configure_logging(verbosity: int = 1, quiet: bool = False) -> None:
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


# -------- Helpers --------
def read_payload(message_opt: Optional[str]) -> bytes:
    return (
        message_opt.encode("utf-8")
        if message_opt is not None
        else sys.stdin.buffer.read()
    )


def port_type(s: str) -> int:
    try:
        p = int(s)
    except ValueError:
        raise argparse.ArgumentTypeError("port must be an integer")
    if not (1 <= p <= 65535):
        raise argparse.ArgumentTypeError("port must be 1..65535")
    return p


# -------- Configs & classes --------
@dataclass
class RecvConfig:
    bind: str
    port: int
    timeout: Optional[float] = None


@dataclass
class SendConfig:
    host: str
    port: int
    message: Optional[str] = None


class UDPReceiver:
    def __init__(self, cfg: RecvConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("UDPReceiver")

    def run(self) -> int:
        poll = 0.25  # seconds
        deadline = (time.monotonic() + self.cfg.timeout) if self.cfg.timeout else None
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.bind((self.cfg.bind, self.cfg.port))
                sock.settimeout(poll)
                self.log.info("listening on %s:%d", self.cfg.bind, self.cfg.port)
                while not self.stop_event.is_set():
                    if deadline is not None and time.monotonic() >= deadline:
                        self.log.warning("timed out after %.3fs", self.cfg.timeout)
                        return 124
                    try:
                        data, peer = sock.recvfrom(65535)
                    except socket.timeout:
                        continue
                    except OSError as e:
                        self.log.error("socket error: %s", e)
                        return 1
                    self.log.info("received %d bytes from %s", len(data), peer)
                    try:
                        sys.stdout.buffer.write(data)
                        sys.stdout.buffer.flush()
                    except BrokenPipeError:
                        return 0
                    return 0
                self.log.info("stopped by signal before any datagram arrived")
                return 130
        except KeyboardInterrupt:
            return 130


class UDPSender:
    def __init__(self, cfg: SendConfig):
        self.cfg = cfg
        self.log = logging.getLogger("UDPSender")

    def run(self) -> int:
        payload = read_payload(self.cfg.message)
        if len(payload) > UDP_MAX_SAFE:
            self.log.error(
                "payload %d > UDP safe limit %d; use smaller input",
                len(payload),
                UDP_MAX_SAFE,
            )
            return 2
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sent = sock.sendto(payload, (self.cfg.host, self.cfg.port))
                self.log.info(
                    "sent %d bytes to %s:%d", sent, self.cfg.host, self.cfg.port
                )
                return 0
        except KeyboardInterrupt:
            return 130
        except OSError as e:
            self.log.error("socket error: %s", e)
            return 1


# -------- CLI --------
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="udpsay",
        description="One-way UDP sender/receiver with simple logging & SIGINT.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        "-v",
        "--verbose",
        action="count",
        default=1,
        help="Increase verbosity (-v=INFO, -vv=DEBUG).",
    )
    p.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Warnings only (overrides -v).",
    )
    p.add_argument("--version", action="version", version="udpsay 1.0")

    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("recv", help="Receive one UDP datagram and print it.")
    r.add_argument("port", type=port_type, help="Local UDP port to bind.")
    r.add_argument(
        "--bind",
        default="127.0.0.1",
        help="Local address to bind (e.g., 0.0.0.0).",
    )
    r.add_argument(
        "--timeout",
        type=float,
        help="Overall wait limit in seconds (default: wait forever).",
    )
    r.set_defaults(handler="recv")

    s = sub.add_parser("send", help="Send one UDP datagram.")
    s.add_argument("host", help="Receiver host/IP.")
    s.add_argument("port", type=port_type, help="Receiver UDP port.")
    s.add_argument(
        "--message",
        help="If omitted, read bytes from stdin until EOF.",
    )
    s.set_defaults(handler="send")

    return p


def install_signal_handlers(stop_event: threading.Event) -> None:
    log = logging.getLogger("signal")

    def _h(signum, _):
        log.info("Received SIGINT; stopping...")
        stop_event.set()

    signal.signal(signal.SIGINT, _h)


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging(verbosity=args.verbose, quiet=args.quiet)

    stop_event = threading.Event()
    install_signal_handlers(stop_event)

    try:
        if args.handler == "recv":
            cfg = RecvConfig(bind=args.bind, port=args.port, timeout=args.timeout)
            return UDPReceiver(cfg, stop_event).run()
        elif args.handler == "send":
            cfg = SendConfig(host=args.host, port=args.port, message=args.message)
            return UDPSender(cfg).run()
        else:
            logging.getLogger("udpsay").error("unknown subcommand")
            return 2
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())