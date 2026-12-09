#!/usr/bin/env python3
"""
udpfile_server.py — receive one file over UDP (stop-and-wait ARQ + CRC32).

Usage
-----
    python udpfile_server.py 7777 --bind 0.0.0.0 --outdir received -v

Protocol: see udpfile_proto.py. The server accepts a single transfer from the
first client that sends a valid START packet, ignores everyone else, verifies
size and SHA-256 at the end and only then renames "<name>.part" to "<name>".

Exit codes (same convention as udpsay.py)
-----------------------------------------
0   file received and verified
1   socket/OS error, or transfer aborted (bad name, file exists, hash mismatch, ...)
2   CLI/validation error
124 timeout (no transfer started in --timeout, or silence longer than --idle-timeout)
130 interrupted by SIGINT
"""

import argparse
import hashlib
import logging
import os
import signal
import socket
import sys
import threading
import time
from dataclasses import dataclass
from typing import Optional, Tuple

from udpfile_proto import (
    SHA256_LEN,
    T_ACK,
    T_DATA,
    T_END,
    T_ERR,
    T_START,
    pack,
    unpack,
    unpack_start_payload,
)

POLL = 0.25  # seconds; short socket timeout keeps Ctrl+C responsive
LINGER = 2.0  # seconds to keep re-ACKing END after success (the last ACK may be lost)
DEFAULT_MAX_SIZE = 1 << 30  # 1 GiB


# -------- Logging --------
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
def port_type(s: str) -> int:
    try:
        p = int(s)
    except ValueError:
        raise argparse.ArgumentTypeError("port must be an integer")
    if not (1 <= p <= 65535):
        raise argparse.ArgumentTypeError("port must be 1..65535")
    return p


def safe_name(raw: str) -> Optional[str]:
    """Reduce a client-supplied name to a plain file name (no directories)."""
    name = os.path.basename(raw.replace("\\", "/")).strip()
    if name in ("", ".", "..") or "\x00" in name:
        return None
    return name


# -------- Config & receiver --------
@dataclass
class ServerConfig:
    bind: str
    port: int
    outdir: str = "."
    timeout: Optional[float] = None  # wait for transfer start; None = forever
    idle_timeout: float = 10.0  # max silence once the transfer has started
    overwrite: bool = False
    max_size: int = DEFAULT_MAX_SIZE


class FileReceiver:
    def __init__(self, cfg: ServerConfig, stop_event: threading.Event):
        self.cfg = cfg
        self.stop_event = stop_event
        self.log = logging.getLogger("FileReceiver")

        self.sock: Optional[socket.socket] = None
        self.peer: Optional[Tuple[str, int]] = None
        self.fh = None
        self.part_path: Optional[str] = None
        self.final_path: Optional[str] = None
        self.size = 0
        self.received = 0
        self.expected = 0  # next sequence number we want
        self.hasher = hashlib.sha256()
        self.done_at: Optional[float] = None  # set once the file is finalized

    # ---- low level ----
    def _send(self, ptype: int, seq: int, payload: bytes = b"") -> None:
        assert self.sock is not None and self.peer is not None
        self.sock.sendto(pack(ptype, seq, payload), self.peer)

    def _discard(self) -> None:
        if self.fh is not None:
            self.fh.close()
            self.fh = None
        if self.part_path and os.path.exists(self.part_path):
            os.remove(self.part_path)
        self.part_path = None

    def _abort(self, seq: int, reason: str) -> int:
        self.log.error("%s", reason)
        try:
            self._send(T_ERR, seq, reason.encode("utf-8")[:200])
        except OSError:
            pass
        self._discard()
        return 1

    # ---- packet handlers: return an exit code to stop, or None to go on ----
    def _on_start(self, seq: int, payload: bytes) -> Optional[int]:
        if seq != 0:
            return None
        meta = unpack_start_payload(payload)
        if meta is None:
            return None
        size, raw_name = meta
        name = safe_name(raw_name)
        if name is None:
            return self._abort(seq, f"invalid file name {raw_name!r}")
        if size > self.cfg.max_size:
            return self._abort(seq, f"file too large: {size} > {self.cfg.max_size}")

        self.final_path = os.path.join(self.cfg.outdir, name)
        if os.path.exists(self.final_path) and not self.cfg.overwrite:
            return self._abort(seq, f"{name} already exists (use --overwrite)")

        os.makedirs(self.cfg.outdir, exist_ok=True)
        self.part_path = self.final_path + ".part"
        self.fh = open(self.part_path, "wb")
        self.size = size
        self.expected = 1
        self.log.info("receiving %r (%d bytes) from %s:%d", name, size, *self.peer)
        self._send(T_ACK, 0)
        return None

    def _on_data(self, seq: int, payload: bytes) -> Optional[int]:
        if seq < self.expected:
            # duplicate: our ACK was lost, repeat it
            self.log.debug("duplicate DATA seq=%d, re-ACK", seq)
            self._send(T_ACK, seq)
            return None
        if seq > self.expected:
            self.log.debug("out-of-order DATA seq=%d (expected %d), ignored", seq, self.expected)
            return None
        if self.received + len(payload) > self.size:
            return self._abort(seq, "received more data than announced")
        self.fh.write(payload)
        self.hasher.update(payload)
        self.received += len(payload)
        self.expected += 1
        self.log.debug("DATA seq=%d ok (%d/%d bytes)", seq, self.received, self.size)
        self._send(T_ACK, seq)
        return None

    def _on_end(self, seq: int, payload: bytes) -> Optional[int]:
        if self.done_at is not None:
            # client missed our final ACK
            self._send(T_ACK, seq)
            return None
        if seq != self.expected or len(payload) != SHA256_LEN:
            return None
        if self.received != self.size:
            return self._abort(seq, f"size mismatch: got {self.received}, expected {self.size}")
        if self.hasher.digest() != payload:
            return self._abort(seq, "SHA-256 mismatch, file is corrupt")

        self.fh.close()
        self.fh = None
        os.replace(self.part_path, self.final_path)
        self.part_path = None
        self.log.info("saved %s (%d bytes, sha256 %s)", self.final_path, self.size, payload.hex()[:16])
        self._send(T_ACK, seq)
        self.done_at = time.monotonic()
        return None

    # ---- main loop ----
    def run(self) -> int:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                self.sock = sock
                sock.bind((self.cfg.bind, self.cfg.port))
                sock.settimeout(POLL)
                self.log.info("listening on %s:%d, saving to %r", self.cfg.bind, self.cfg.port, self.cfg.outdir)
                return self._loop(sock)
        except KeyboardInterrupt:
            self._discard()
            return 130
        except OSError as e:
            self.log.error("socket/file error: %s", e)
            self._discard()
            return 1

    def _loop(self, sock: socket.socket) -> int:
        started = time.monotonic()
        last_rx = started
        while not self.stop_event.is_set():
            now = time.monotonic()
            if self.done_at is not None:
                if now - self.done_at >= LINGER:
                    return 0
            elif self.peer is None:
                if self.cfg.timeout is not None and now - started >= self.cfg.timeout:
                    self.log.warning("no transfer started within %.3fs", self.cfg.timeout)
                    return 124
            elif now - last_rx >= self.cfg.idle_timeout:
                self.log.warning("client silent for %.1fs, aborting", self.cfg.idle_timeout)
                self._discard()
                return 124

            try:
                datagram, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue

            pkt = unpack(datagram)
            if pkt is None:
                self.log.debug("dropped corrupt/short datagram from %s", addr)
                continue
            ptype, seq, payload = pkt

            if self.peer is None:
                if ptype != T_START:
                    continue
                self.peer = addr
            elif addr != self.peer:
                self.log.debug("ignoring datagram from other peer %s", addr)
                continue
            last_rx = time.monotonic()

            if ptype == T_START:
                if self.fh is None and self.done_at is None:
                    rc = self._on_start(seq, payload)
                else:
                    self._send(T_ACK, 0)  # duplicate START
                    rc = None
            elif ptype == T_DATA and self.fh is not None:
                rc = self._on_data(seq, payload)
            elif ptype == T_END and (self.fh is not None or self.done_at is not None):
                rc = self._on_end(seq, payload)
            else:
                rc = None
            if rc is not None:
                return rc

        self.log.info("stopped by signal")
        self._discard()
        return 130


# -------- CLI --------
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="udpfile_server",
        description="Receive one file over UDP (stop-and-wait ARQ, CRC32, SHA-256).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("port", type=port_type, help="Local UDP port to bind.")
    p.add_argument("--bind", default="127.0.0.1", help="Local address to bind (e.g., 0.0.0.0).")
    p.add_argument("--outdir", default=".", help="Directory for received files.")
    p.add_argument("--timeout", type=float, help="Max wait for a transfer to start (default: forever).")
    p.add_argument("--idle-timeout", type=float, default=10.0, help="Abort if the client is silent this long.")
    p.add_argument("--overwrite", action="store_true", help="Overwrite an existing file.")
    p.add_argument("--max-size", type=int, default=DEFAULT_MAX_SIZE, help="Reject files larger than this (bytes).")
    p.add_argument("-v", "--verbose", action="count", default=1, help="-v=INFO, -vv=DEBUG (per packet).")
    p.add_argument("-q", "--quiet", action="store_true", help="Warnings only (overrides -v).")
    p.add_argument("--version", action="version", version="udpfile_server 1.0")
    return p


def install_signal_handlers(stop_event: threading.Event) -> None:
    log = logging.getLogger("signal")

    def _h(signum, _):
        log.info("Received SIGINT; stopping...")
        stop_event.set()

    signal.signal(signal.SIGINT, _h)


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(verbosity=args.verbose, quiet=args.quiet)

    stop_event = threading.Event()
    install_signal_handlers(stop_event)

    cfg = ServerConfig(
        bind=args.bind,
        port=args.port,
        outdir=args.outdir,
        timeout=args.timeout,
        idle_timeout=args.idle_timeout,
        overwrite=args.overwrite,
        max_size=args.max_size,
    )
    try:
        return FileReceiver(cfg, stop_event).run()
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
