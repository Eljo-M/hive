"""Bounded HLF1 records. The connection serial is separate from the durable request ID."""
from __future__ import annotations

from dataclasses import dataclass
from struct import Struct

from .codec import check, MAX_WIRE, integer
from ._mailbox import Request, DATA, CANCEL, STATUS
from ._frame import HDR_LEN, CRC_LEN

MAGIC = b"HD19"
PREFIX = Struct("!4sB16sQI32s")
TRAILER = Struct("!BQQ")
REQUEST_MAX = PREFIX.size + MAX_WIRE
REPLY_LEN = PREFIX.size + TRAILER.size
HLF_OVERHEAD = HDR_LEN + CRC_LEN


def prefix(r):
    return PREFIX.pack(MAGIC,r.op,r.stream,r.seq,r.epoch,r.identity)


def request_body(r):
    return prefix(r)+r.wire


def parse_request(raw):
    check(type(raw) is bytes and PREFIX.size<=len(raw)<=REQUEST_MAX, "request length")
    magic,op,stream,seq,epoch,identity = PREFIX.unpack_from(raw)
    check(magic==MAGIC,"request version")
    return Request(stream,seq,epoch,op,identity,raw[PREFIX.size:])


def reply_body(r,status,decode_ns,commit_ns):
    check(status in STATUS and integer(decode_ns) and integer(commit_ns),"reply fields")
    return prefix(r)+TRAILER.pack(STATUS.index(status),decode_ns,commit_ns)


@dataclass(frozen=True)
class Result:
    status: str
    decode_ns: int
    transaction_ns: int


def parse_reply(raw,r):
    check(type(raw) is bytes and len(raw)==REPLY_LEN and raw[:PREFIX.size]==prefix(r), "ack identity")
    code,dec,tx = TRAILER.unpack_from(raw,PREFIX.size)
    check(code<len(STATUS),"unknown ACK status")
    status = STATUS[code]
    check((r.op==DATA and status!="CANCELLED")
          or (r.op==CANCEL and status not in ("ACK","DUPLICATE","CAPACITY","BAD_WIRE")),
          "ACK operation mismatch")
    return Result(status,dec,tx)
