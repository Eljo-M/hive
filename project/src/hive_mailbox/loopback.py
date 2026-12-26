"""One HLF1 exchange per connected IPv4 loopback TCP socket.

Only for trusted local peers. The caller owns the socket and must close it
even after an exception. Both sides half-close after a single record.
"""
from contextlib import contextmanager
from math import isfinite
import socket
import struct
from time import monotonic

from . import _frame, _rpc
from ._mailbox import nothing
from ._outbox import deliver, read_request, single_frame
from .codec import check


@contextmanager
def _channel(sock, timeout):
    check(sock.family == socket.AF_INET and sock.type == socket.SOCK_STREAM and
          sock.getsockname()[0] == sock.getpeername()[0] == "127.0.0.1",
          "connected IPv4 loopback TCP required")
    check(type(timeout) in (int, float) and 0 < timeout <= 3600 and isfinite(timeout),
          "invalid timeout")
    previous = sock.gettimeout()
    try:
        yield monotonic() + timeout
    finally:
        sock.settimeout(previous)


def _arm(sock, deadline):
    left = deadline - monotonic()
    if left <= 0:
        raise TimeoutError("exchange deadline")
    sock.settimeout(left)


def _read(sock, count, deadline):
    buf = bytearray(count)
    tail = memoryview(buf)
    while tail:
        _arm(sock, deadline)
        received = sock.recv_into(tail)
        if not received:
            raise EOFError("incomplete HLF1 record")
        tail = tail[received:]
    return bytes(buf)


def _record(sock, deadline, *, reply):
    header = _read(sock, _frame.HDR_LEN, deadline)
    magic, serial, size = struct.unpack(_frame.HDR_FMT, header)
    check(magic == _frame.MAGIC and serial == 0, "invalid HLF1 header")
    check(size == _rpc.REPLY_LEN if reply else _rpc.PREFIX.size <= size <= _rpc.REQUEST_MAX,
          "invalid HLF1 length")
    record = header + _read(sock, size + _frame.CRC_LEN, deadline)
    _arm(sock, deadline)
    check(sock.recv(1) == b"", "trailing HLF1 data")
    return record


def _write(sock, record, deadline):
    _arm(sock, deadline)
    sock.sendall(record)
    sock.shutdown(socket.SHUT_WR)


def exchange(sock, packet, *, timeout=10):
    """Send reserved bytes and return a checked reply for Sender.receive.

    Transport errors leave the outcome unknown. Inspect the sender and
    reserve a fresh epoch before retrying on a new connection.
    """
    with _channel(sock, timeout) as deadline:
        request = read_request(packet)
        _write(sock, packet, deadline)
        reply = _record(sock, deadline, reply=True)
        _rpc.parse_reply(single_frame(reply, reply=True), request)
        return reply


def serve_one(sock, receiver, codec, *, timeout=10, hook=nothing):
    """Apply one complete request, send its committed reply and return its status."""
    with _channel(sock, timeout) as deadline:
        packet = _record(sock, deadline, reply=False)
        reply = deliver(packet, receiver, codec, hook=hook)
        _write(sock, reply, deadline)
        return _rpc.parse_reply(single_frame(reply, reply=True), read_request(packet)).status
