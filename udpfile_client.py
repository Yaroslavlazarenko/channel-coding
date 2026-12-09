#!/usr/bin/env python3
"""
udpfile_client.py — minimal test client for udpfile_server.py (stop-and-wait ARQ).

Usage
-----
    python udpfile_client.py FILE HOST PORT [--loss 0.2] [--rto 0.3] [--retries 20]

--loss P simulates an unreliable channel: every outgoing packet and every
incoming ACK is dropped with probability P.

Exit codes: 0 ok, 1 error (server ERR, retries exhausted, OS error), 2 CLI error.
"""

import argparse
import hashlib
import logging
import os
import random
import socket
import sys
import time
from typing import Optional

from udpfile_proto import (
    DEFAULT_CHUNK,
    T_ACK,
    T_DATA,
    T_END,
    T_ERR,
    T_START,
    pack,
    pack_start_payload,
    unpack,
)

log = logging.getLogger("client")


class TransferError(Exception):
    pass


class Channel:
    """Stop-and-wait sender over a (possibly lossy) UDP socket."""

    def __init__(self, sock, addr, loss: float, rto: float, retries: int):
        self.sock, self.addr = sock, addr
        self.loss, self.rto, self.retries = loss, rto, retries
        self.sent = 0
        self.retransmissions = 0

    def _lost(self) -> bool:
        return self.loss > 0 and random.random() < self.loss

    def send_reliable(self, ptype: int, seq: int, payload: bytes = b"") -> None:
        datagram = pack(ptype, seq, payload)
        for attempt in range(self.retries + 1):
            if attempt:
                self.retransmissions += 1
                log.debug("retransmit type=%d seq=%d (attempt %d)", ptype, seq, attempt)
            if not self._lost():
                self.sock.sendto(datagram, self.addr)
            self.sent += 1
            deadline = time.monotonic() + self.rto
            while (left := deadline - time.monotonic()) > 0:
                self.sock.settimeout(left)
                try:
                    data, peer = self.sock.recvfrom(65535)
                except socket.timeout:
                    break
                if peer != self.addr or self._lost():
                    continue
                pkt = unpack(data)
                if pkt is None:
                    continue
                rtype, rseq, rpayload = pkt
                if rtype == T_ERR:
                    raise TransferError("server error: " + rpayload.decode("utf-8", "replace"))
                if rtype == T_ACK and rseq == seq:
                    return
        raise TransferError(f"no ACK for seq={seq} after {self.retries} retries")


def send_file(path: str, host: str, port: int, chunk: int, loss: float, rto: float, retries: int) -> int:
    size = os.path.getsize(path)
    sha = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            sha.update(block)

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        ch = Channel(sock, (host, port), loss, rto, retries)
        t0 = time.monotonic()
        ch.send_reliable(T_START, 0, pack_start_payload(size, os.path.basename(path)))
        seq = 1
        with open(path, "rb") as f:
            while block := f.read(chunk):
                ch.send_reliable(T_DATA, seq, block)
                seq += 1
        ch.send_reliable(T_END, seq, sha.digest())
        dt = time.monotonic() - t0
    log.info(
        "sent %d bytes in %.2fs (%d packets, %d retransmissions)",
        size, dt, ch.sent, ch.retransmissions,
    )
    return 0


def main(argv: Optional[list] = None) -> int:
    p = argparse.ArgumentParser(prog="udpfile_client", description="Test client for udpfile_server.")
    p.add_argument("file")
    p.add_argument("host")
    p.add_argument("port", type=int)
    p.add_argument("--chunk", type=int, default=DEFAULT_CHUNK, help="Payload bytes per DATA packet.")
    p.add_argument("--loss", type=float, default=0.0, help="Simulated loss probability 0..1.")
    p.add_argument("--rto", type=float, default=0.3, help="Retransmission timeout, seconds.")
    p.add_argument("--retries", type=int, default=20)
    p.add_argument("-v", "--verbose", action="count", default=1)
    args = p.parse_args(argv)
    if not (0 <= args.loss < 1) or not (1 <= args.chunk <= 60000) or not os.path.isfile(args.file):
        p.error("check --loss (0..1), --chunk (1..60000) and that FILE exists")
        return 2

    logging.basicConfig(
        level=logging.DEBUG if args.verbose >= 2 else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s — %(message)s",
        datefmt="%H:%M:%S",
    )
    try:
        return send_file(args.file, args.host, args.port, args.chunk, args.loss, args.rto, args.retries)
    except TransferError as e:
        log.error("%s", e)
        return 1
    except OSError as e:
        log.error("socket error: %s", e)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
