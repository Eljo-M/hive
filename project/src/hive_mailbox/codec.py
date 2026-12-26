"""HVFP v2 binding for fixed-shape CPU K/V pairs."""
from __future__ import annotations

from hashlib import sha256
import sys
import numpy as np
from . import _fast_path as fp

SHAPE = (4, 256, 64)
DTYPE = np.dtype("<f2")
N = 2 * int(np.prod(SHAPE)) * DTYPE.itemsize
MAX_WIRE = N + fp.FRAME_OVERHEAD_BYTES
MAX_FRAMES = 64
OFFER = fp.NegotiationOffer("HVFP", (2,), frozenset(("crc32", "zlib1")))
SESSION = fp.negotiate_protocol(OFFER, OFFER)


def check(condition, label):
    if not condition:
        raise ValueError(label)


def integer(v, low=0, high=(1 << 64) - 1):
    return type(v) is int and low <= v <= high


def digest(k, v):
    h = sha256(memoryview(k).cast("B"))
    h.update(memoryview(v).cast("B"))
    return h.digest()


def valid(a):
    return (type(a) is np.ndarray and a.shape == SHAPE and a.dtype == DTYPE
            and a.flags.c_contiguous)


class Codec:
    def __init__(self):
        check(sys.byteorder == "little", "Little endian CPU required")
        self.name = "python"

    def encode(self, k, v, seq, compress):
        check(valid(k) and valid(v) and integer(seq) and type(compress) is bool, "encoder input")
        return fp.encode_kv_frame(k, v, session=SESSION, seq_id=seq, compress=compress,
                                  max_frame_bytes=MAX_WIRE, max_payload_bytes=N)

    def decode(self, wire, seq):
        decoded = fp.decode_kv_frame(wire, session=SESSION, max_frame_bytes=MAX_WIRE,
                                      max_payload_bytes=N)
        if decoded.seq_id != seq:
            raise fp.MalformedFrameError("HVFP sequence mismatch")
        k, v = decoded.k, decoded.v
        if not (valid(k) and valid(v)):
            raise fp.MalformedFrameError("Unexpected K/V layout")
        return k, v
