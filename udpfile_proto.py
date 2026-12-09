"""
udpfile_proto.py — wire format shared by udpfile_server.py and udpfile_client.py.

Datagram layout (all integers big-endian)
-----------------------------------------
    0       4       5          9
    +-------+-------+----------+------------------+
    | CRC32 | type  |   seq    |     payload      |
    +-------+-------+----------+------------------+
    CRC32 covers everything after the first 4 bytes (type + seq + payload).
    A datagram with a wrong CRC is silently dropped (the sender retransmits).

Packet types
------------
    START (1)  client -> server   seq=0, payload = file size (u64) + file name (UTF-8)
    DATA  (2)  client -> server   seq=1..N, payload = file chunk
    END   (3)  client -> server   seq=N+1, payload = SHA-256 of the whole file (32 bytes)
    ACK   (4)  server -> client   seq echoes the acknowledged packet
    ERR   (5)  server -> client   payload = UTF-8 reason; transfer is aborted

Reliability: stop-and-wait ARQ. The client sends one packet and waits for the
matching ACK; on timeout it retransmits. The server re-ACKs duplicates.
"""

import struct
import zlib
from typing import Optional, Tuple

T_START = 1
T_DATA = 2
T_END = 3
T_ACK = 4
T_ERR = 5

HEADER_LEN = 9  # crc32 (4) + type (1) + seq (4)
DEFAULT_CHUNK = 1024  # payload bytes per DATA packet (stays below typical MTU)
SHA256_LEN = 32

_CRC = struct.Struct("!I")
_META = struct.Struct("!BI")
_SIZE = struct.Struct("!Q")


def pack(ptype: int, seq: int, payload: bytes = b"") -> bytes:
    body = _META.pack(ptype, seq) + payload
    return _CRC.pack(zlib.crc32(body)) + body


def unpack(datagram: bytes) -> Optional[Tuple[int, int, bytes]]:
    """Return (type, seq, payload), or None if the datagram is short or corrupt."""
    if len(datagram) < HEADER_LEN:
        return None
    (crc,) = _CRC.unpack_from(datagram, 0)
    body = datagram[4:]
    if zlib.crc32(body) != crc:
        return None
    ptype, seq = _META.unpack_from(body, 0)
    return ptype, seq, body[_META.size:]


def pack_start_payload(size: int, name: str) -> bytes:
    return _SIZE.pack(size) + name.encode("utf-8")


def unpack_start_payload(payload: bytes) -> Optional[Tuple[int, str]]:
    if len(payload) < _SIZE.size:
        return None
    (size,) = _SIZE.unpack_from(payload, 0)
    return size, payload[_SIZE.size:].decode("utf-8", "replace")
