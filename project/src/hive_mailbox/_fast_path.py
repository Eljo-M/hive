"""HVFP v2 in-memory tensor and paired K/V framing."""
from __future__ import annotations

from dataclasses import dataclass
import math
import struct
from typing import FrozenSet, List, Optional, Tuple
import zlib
import numpy as np

PROTOCOL_ID = "HVFP"
MAGIC = b"HVFP"
HVFP_VERSION = 2
SUPPORTED_VERSIONS: Tuple[int, ...] = (HVFP_VERSION,)
KNOWN_CAPABILITIES: FrozenSet[str] = frozenset({"crc32", "zlib1"})

FLAG_COMPRESSED = 0x01
ALLOWED_FLAGS = FLAG_COMPRESSED

DTYPE_FP16 = 1
DTYPE_FP32 = 2
DTYPE_UINT16 = 3

_DTYPE_TO_CODE = {
    np.dtype("<f2"): DTYPE_FP16,
    np.dtype("<f4"): DTYPE_FP32,
    np.dtype("<u2"): DTYPE_UINT16,
}
_CODE_TO_DTYPE = {
    DTYPE_FP16: np.dtype("<f2"),
    DTYPE_FP32: np.dtype("<f4"),
    DTYPE_UINT16: np.dtype("<u2"),
}

# Header body (40 B): magic(4s) ver(B) flags(B) dtype(B) ndim(B) seq_id(Q)
#                     raw_len(I) wire_len(I) dim0..dim3(4I)
HEADER_BODY_FMT = "<4sBBBBQIIIIII"
HEADER_BODY_SIZE = struct.calcsize(HEADER_BODY_FMT)  # 40
HEADER_CRC_SIZE = 4
HEADER_SIZE = HEADER_BODY_SIZE + HEADER_CRC_SIZE     # 44
TRAILER_SIZE = 4
FRAME_OVERHEAD_BYTES = HEADER_SIZE + TRAILER_SIZE    # 48

DEFAULT_MAX_FRAME_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_PAYLOAD_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_BUFFER_BYTES = 32 * 1024 * 1024
MAX_U32 = 0xFFFFFFFF


class FastPathError(ValueError):
    """Base error for HVFP v2 fast-path operations."""


class ProtocolNegotiationError(FastPathError):
    """Raised when sender and receiver disagree on protocol, version, or capabilities."""


class ProtocolVersionMismatchError(ProtocolNegotiationError):
    """Raised when a received frame's version disagrees with the negotiated session."""


class MalformedFrameError(FastPathError):
    """Raised on structural, enum, flag, shape, or trailing-byte violations."""


class TruncatedFrameError(FastPathError):
    """Raised when a frame or stream ends prematurely."""


class IntegrityCheckError(FastPathError):
    """Raised when header CRC32 or payload CRC32 fails."""


class RamLimitExceededError(FastPathError):
    """Raised when wire, decompressed payload, or stream buffer exceeds RAM caps."""


class DuplicateSeqConflictError(FastPathError):
    """The same sequence number has a different tensor identity."""


class ExpiredReplayError(DuplicateSeqConflictError):
    """The sequence is finalized and its exact identity has expired."""


def _bounded_view(wire, limit):
    # A read-only memoryview can still alias a mutable exporter. Verify and
    # return the *same* bytes, even if the caller later changes that exporter.
    view = memoryview(wire)
    if type(limit) is not int or limit <= 0 or view.nbytes > limit:
        raise RamLimitExceededError("Invalid or exceeded wire limit")
    return view if type(wire) is bytes else memoryview(bytes(view))


@dataclass(frozen=True)
class NegotiationOffer:
    protocol_id: str
    supported_versions: Tuple[int, ...]
    required_capabilities: FrozenSet[str] = frozenset({"crc32"})
    optional_capabilities: FrozenSet[str] = frozenset()


@dataclass(frozen=True)
class NegotiatedSession:
    protocol_id: str
    negotiated_version: int
    agreed_capabilities: FrozenSet[str]


@dataclass(frozen=True)
class DecodedTensorFrame:
    seq_id: int
    version: int
    compressed: bool
    wire_bytes: int
    raw_payload_bytes: int
    tensor: np.ndarray


@dataclass(frozen=True)
class DecodedKVFrame:
    seq_id: int
    version: int
    compressed: bool
    wire_bytes: int
    raw_payload_bytes: int
    k: np.ndarray
    v: np.ndarray


def negotiate_protocol(
    local_offer: NegotiationOffer,
    remote_offer: NegotiationOffer,
) -> NegotiatedSession:
    """Explicit two-sided protocol/version/capability negotiation; refuses on disagreement."""
    if local_offer.protocol_id != PROTOCOL_ID or remote_offer.protocol_id != PROTOCOL_ID:
        raise ProtocolNegotiationError(
            f"Protocol ID disagreement: local={local_offer.protocol_id!r}, "
            f"remote={remote_offer.protocol_id!r}, expected={PROTOCOL_ID!r}"
        )
    if local_offer.protocol_id != remote_offer.protocol_id:
        raise ProtocolNegotiationError("Mismatched protocol IDs")

    common_versions = (
        set(local_offer.supported_versions)
        & set(remote_offer.supported_versions)
        & set(SUPPORTED_VERSIONS)
    )
    if not common_versions:
        raise ProtocolNegotiationError(
            f"No common supported version: local={local_offer.supported_versions}, "
            f"remote={remote_offer.supported_versions}, runtime={SUPPORTED_VERSIONS}"
        )
    chosen_version = max(common_versions)

    local_all = local_offer.required_capabilities | local_offer.optional_capabilities
    remote_all = remote_offer.required_capabilities | remote_offer.optional_capabilities
    unknown = (local_all | remote_all) - KNOWN_CAPABILITIES
    if unknown:
        raise ProtocolNegotiationError(f"Unknown capabilities requested: {sorted(unknown)}")

    if not local_offer.required_capabilities.issubset(remote_all):
        missing = sorted(local_offer.required_capabilities - remote_all)
        raise ProtocolNegotiationError(f"Remote lacks required capabilities: {missing}")
    if not remote_offer.required_capabilities.issubset(local_all):
        missing = sorted(remote_offer.required_capabilities - local_all)
        raise ProtocolNegotiationError(f"Local lacks required capabilities: {missing}")

    agreed = frozenset(local_all & remote_all)
    if "crc32" not in agreed:
        raise ProtocolNegotiationError("Integrity capability 'crc32' is mandatory")

    return NegotiatedSession(
        protocol_id=PROTOCOL_ID,
        negotiated_version=chosen_version,
        agreed_capabilities=agreed,
    )


def _check_session(session: NegotiatedSession, compress: bool = False) -> None:
    if not isinstance(session, NegotiatedSession):
        raise ProtocolNegotiationError("Explicit NegotiatedSession is required")
    if session.protocol_id != PROTOCOL_ID:
        raise ProtocolNegotiationError(f"Unsupported protocol_id={session.protocol_id!r}")
    if type(session.negotiated_version) is not int or session.negotiated_version not in SUPPORTED_VERSIONS:
        raise ProtocolVersionMismatchError(
            f"Unsupported negotiated_version={session.negotiated_version}"
        )
    if type(session.agreed_capabilities) is not frozenset or not session.agreed_capabilities <= KNOWN_CAPABILITIES:
        raise ProtocolNegotiationError("Invalid or unsupported session capabilities")
    if "crc32" not in session.agreed_capabilities:
        raise ProtocolNegotiationError("Session missing mandatory 'crc32' capability")
    if compress and "zlib1" not in session.agreed_capabilities:
        raise ProtocolNegotiationError("Compression requested without negotiated 'zlib1' capability")


def _as_le_contiguous(arr: np.ndarray) -> Tuple[np.ndarray, int]:
    if not isinstance(arr, np.ndarray):
        raise MalformedFrameError(f"Expected numpy.ndarray, got {type(arr).__name__}")
    le_dtype = arr.dtype.newbyteorder("<")
    code = _DTYPE_TO_CODE.get(le_dtype)
    if code is None:
        raise MalformedFrameError(f"Unsupported dtype={arr.dtype}; supported: float16, float32, uint16")
    if arr.ndim < 1 or arr.ndim > 4:
        raise MalformedFrameError(f"Expected 1 <= ndim <= 4, got ndim={arr.ndim}")
    if any(d <= 0 or d > MAX_U32 for d in arr.shape):
        raise MalformedFrameError(f"Invalid tensor shape={arr.shape}")
    if arr.flags["C_CONTIGUOUS"] and arr.dtype == le_dtype:
        return arr, code
    return np.ascontiguousarray(arr, dtype=le_dtype), code


def _pack_frame_from_views(
    views: Tuple[memoryview, ...],
    shape: Tuple[int, ...],
    dtype_code: int,
    session: NegotiatedSession,
    seq_id: int,
    compress: bool,
    max_frame_bytes: int,
    max_payload_bytes: int,
) -> bytes:
    _check_session(session, compress=compress)
    if type(max_frame_bytes) is not int or max_frame_bytes <= FRAME_OVERHEAD_BYTES:
        raise ValueError(f"max_frame_bytes={max_frame_bytes} must exceed overhead {FRAME_OVERHEAD_BYTES}")
    if type(max_payload_bytes) is not int or max_payload_bytes <= 0:
        raise ValueError(f"max_payload_bytes={max_payload_bytes} must be positive")
    if type(seq_id) is not int or seq_id < 0 or seq_id > 0xFFFFFFFFFFFFFFFF:
        raise MalformedFrameError(f"seq_id out of uint64 range: {seq_id}")

    raw_len = sum(len(v) for v in views)
    if raw_len > max_payload_bytes or raw_len > MAX_U32:
        raise RamLimitExceededError(
            f"raw_payload_bytes={raw_len} exceeds max_payload_bytes={max_payload_bytes}"
        )

    # Full end-to-end CRC32 over uncompressed payload bytes
    payload_crc = 0
    for v in views:
        payload_crc = zlib.crc32(v, payload_crc)
    payload_crc &= 0xFFFFFFFF

    flags = 0
    wire_views: Tuple[memoryview, ...] = views
    wire_len = raw_len

    if compress:
        comp = zlib.compressobj(level=1)
        chunks = [comp.compress(v) for v in views]
        chunks.append(comp.flush())
        comp_bytes = b"".join(chunks)
        # Bounded worst-case expansion: only emit compressed payload if strictly smaller
        if len(comp_bytes) < raw_len:
            flags = FLAG_COMPRESSED
            wire_views = (memoryview(comp_bytes),)
            wire_len = len(comp_bytes)

    total_len = HEADER_SIZE + wire_len + TRAILER_SIZE
    if total_len > max_frame_bytes:
        raise RamLimitExceededError(
            f"total_frame_bytes={total_len} exceeds max_frame_bytes={max_frame_bytes}"
        )

    dims = list(shape) + [0] * (4 - len(shape))
    hdr_body = struct.pack(
        HEADER_BODY_FMT,
        MAGIC,
        session.negotiated_version,
        flags,
        dtype_code,
        len(shape),
        seq_id,
        raw_len,
        wire_len,
        dims[0],
        dims[1],
        dims[2],
        dims[3],
    )
    hdr_crc = zlib.crc32(hdr_body) & 0xFFFFFFFF

    out = bytearray(total_len)
    out[0:HEADER_BODY_SIZE] = hdr_body
    struct.pack_into("<I", out, HEADER_BODY_SIZE, hdr_crc)
    pos = HEADER_SIZE
    for v in wire_views:
        end = pos + len(v)
        out[pos:end] = v
        pos = end
    struct.pack_into("<I", out, pos, payload_crc)
    return bytes(out)


def encode_tensor_frame(
    arr: np.ndarray,
    *,
    session: NegotiatedSession,
    seq_id: int = 0,
    compress: bool = False,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> bytes:
    """Encode a 1D-4D tensor with HVFP v2 error-detecting checksums."""
    c_arr, code = _as_le_contiguous(arr)
    mv = memoryview(c_arr).cast("B")
    return _pack_frame_from_views(
        views=(mv,),
        shape=c_arr.shape,
        dtype_code=code,
        session=session,
        seq_id=seq_id,
        compress=compress,
        max_frame_bytes=max_frame_bytes,
        max_payload_bytes=max_payload_bytes,
    )


def encode_kv_frame(
    k: np.ndarray,
    v: np.ndarray,
    *,
    session: NegotiatedSession,
    seq_id: int = 0,
    compress: bool = False,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> bytes:
    """Encode a 3D (H, T, D) K/V pair into a single HVFP v2 frame with zero stack copy."""
    ck, k_code = _as_le_contiguous(k)
    cv, v_code = _as_le_contiguous(v)
    if ck.ndim != 3 or cv.ndim != 3:
        raise MalformedFrameError(f"Expected 3D (H, T, D) K/V tensors, got {ck.ndim}D and {cv.ndim}D")
    if ck.shape != cv.shape or k_code != v_code:
        raise MalformedFrameError(
            f"K/V shape or dtype mismatch: K={ck.shape}/{ck.dtype}, V={cv.shape}/{cv.dtype}"
        )
    return _pack_frame_from_views(
        views=(memoryview(ck).cast("B"), memoryview(cv).cast("B")),
        shape=(2, ck.shape[0], ck.shape[1], ck.shape[2]),
        dtype_code=k_code,
        session=session,
        seq_id=seq_id,
        compress=compress,
        max_frame_bytes=max_frame_bytes,
        max_payload_bytes=max_payload_bytes,
    )


def _parse_and_validate_header(
    mv: memoryview,
    *,
    session: NegotiatedSession,
    max_frame_bytes: int,
    max_payload_bytes: int,
) -> Tuple[int, int, np.dtype, Tuple[int, ...], int, int, int]:
    """Validate 44-byte header BEFORE trusting lengths or allocating payload."""
    _check_session(session, compress=False)
    if type(max_frame_bytes) is not int or type(max_payload_bytes) is not int:
        raise RamLimitExceededError("Byte limits must be integers")
    if len(mv) < HEADER_SIZE:
        raise TruncatedFrameError(f"Incomplete header: {len(mv)} < {HEADER_SIZE}")

    (
        magic,
        version,
        flags,
        dtype_code,
        ndim,
        seq_id,
        raw_len,
        wire_len,
        d0,
        d1,
        d2,
        d3,
    ) = struct.unpack_from(HEADER_BODY_FMT, mv, 0)

    if magic != MAGIC:
        raise MalformedFrameError(f"Invalid magic {magic!r}, expected {MAGIC!r}")
    if version != session.negotiated_version:
        raise ProtocolVersionMismatchError(
            f"Frame version {version} disagrees with negotiated version {session.negotiated_version}"
        )

    expected_hdr_crc = struct.unpack_from("<I", mv, HEADER_BODY_SIZE)[0]
    actual_hdr_crc = zlib.crc32(mv[:HEADER_BODY_SIZE]) & 0xFFFFFFFF
    if actual_hdr_crc != expected_hdr_crc:
        raise IntegrityCheckError(
            f"Header CRC32 mismatch: expected=0x{expected_hdr_crc:08x}, got=0x{actual_hdr_crc:08x}"
        )

    if flags & ~ALLOWED_FLAGS:
        raise MalformedFrameError(f"Unknown reserved flag bits set: 0x{flags:02x}")
    compressed = bool(flags & FLAG_COMPRESSED)
    if compressed and "zlib1" not in session.agreed_capabilities:
        raise ProtocolNegotiationError("Received compressed frame on session without 'zlib1'")

    dtype = _CODE_TO_DTYPE.get(dtype_code)
    if dtype is None:
        raise MalformedFrameError(f"Unknown dtype_code={dtype_code}")
    if ndim < 1 or ndim > 4:
        raise MalformedFrameError(f"Invalid ndim={ndim}")

    all_dims = (d0, d1, d2, d3)
    if any(x != 0 for x in all_dims[ndim:]):
        raise MalformedFrameError(f"Non-zero unused dims for ndim={ndim}: {all_dims}")
    shape = all_dims[:ndim]
    if any(x <= 0 for x in shape):
        raise MalformedFrameError(f"Zero dimension in active shape={shape}")

    expected_raw = dtype.itemsize
    for dim in shape:
        expected_raw *= dim
    if expected_raw != raw_len:
        raise MalformedFrameError(
            f"Shape byte length mismatch: shape={shape}*{dtype.itemsize}={expected_raw} != raw_len={raw_len}"
        )

    total_frame_bytes = HEADER_SIZE + wire_len + TRAILER_SIZE
    if total_frame_bytes > max_frame_bytes:
        raise RamLimitExceededError(
            f"total_frame_bytes={total_frame_bytes} exceeds max_frame_bytes={max_frame_bytes}"
        )
    if raw_len > max_payload_bytes:
        raise RamLimitExceededError(
            f"raw_payload_bytes={raw_len} exceeds max_payload_bytes={max_payload_bytes}"
        )
    if not compressed and wire_len != raw_len:
        raise MalformedFrameError(
            f"Uncompressed wire_len={wire_len} != raw_len={raw_len}"
        )
    if compressed and wire_len >= raw_len:
        raise MalformedFrameError(
            f"Compressed wire_len={wire_len} >= raw_len={raw_len} violates bounded expansion"
        )

    return version, flags, dtype, shape, seq_id, raw_len, wire_len


def _extract_verified_raw_payload(
    mv: memoryview,
    *,
    flags: int,
    raw_len: int,
    wire_len: int,
) -> memoryview:
    wire_payload = mv[HEADER_SIZE : HEADER_SIZE + wire_len]
    expected_crc = struct.unpack_from("<I", mv, HEADER_SIZE + wire_len)[0]

    if flags & FLAG_COMPRESSED:
        dobj = zlib.decompressobj()
        try:
            # Decompress with strict cap (raw_len + 1) to defeat lying-header bombs
            raw_bytes = dobj.decompress(wire_payload, raw_len + 1)
            if len(raw_bytes) > raw_len or dobj.unconsumed_tail:
                raise RamLimitExceededError(
                    f"Decompressed payload exceeded declared raw_len={raw_len} (bomb rejected)"
                )
            # flush(length) only sets an initial allocation, not an output cap.
            if not dobj.eof or dobj.unused_data:
                raise MalformedFrameError("Corrupt or trailing data in compressed stream")
        except zlib.error as exc:
            raise MalformedFrameError(f"Corrupt zlib stream: {exc}") from exc
        if len(raw_bytes) != raw_len:
            raise MalformedFrameError(
                f"Decompressed length {len(raw_bytes)} != declared raw_len={raw_len}"
            )
        raw_mv = memoryview(raw_bytes)
    else:
        raw_mv = wire_payload

    actual_crc = zlib.crc32(raw_mv) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise IntegrityCheckError(
            f"Payload CRC32 mismatch: expected=0x{expected_crc:08x}, got=0x{actual_crc:08x}"
        )
    return raw_mv


def decode_tensor_frame(
    wire: bytes | bytearray | memoryview,
    *,
    session: NegotiatedSession,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> DecodedTensorFrame:
    """Decode and strictly validate a single complete HVFP v2 tensor frame."""
    mv = _bounded_view(wire, max_frame_bytes)
    version, flags, dtype, shape, seq_id, raw_len, wire_len = _parse_and_validate_header(
        mv,
        session=session,
        max_frame_bytes=max_frame_bytes,
        max_payload_bytes=max_payload_bytes,
    )
    total_len = HEADER_SIZE + wire_len + TRAILER_SIZE
    if len(mv) < total_len:
        raise TruncatedFrameError(f"Truncated frame: {len(mv)} < {total_len}")
    if len(mv) > total_len:
        raise MalformedFrameError(f"Trailing surplus bytes: {len(mv) - total_len}")

    raw_mv = _extract_verified_raw_payload(mv, flags=flags, raw_len=raw_len, wire_len=wire_len)
    arr = np.frombuffer(raw_mv, dtype=dtype).reshape(shape).copy()
    return DecodedTensorFrame(
        seq_id=seq_id,
        version=version,
        compressed=bool(flags & FLAG_COMPRESSED),
        wire_bytes=total_len,
        raw_payload_bytes=raw_len,
        tensor=arr,
    )


def decode_kv_frame(
    wire: bytes | bytearray | memoryview,
    *,
    session: NegotiatedSession,
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    max_payload_bytes: int = DEFAULT_MAX_PAYLOAD_BYTES,
) -> DecodedKVFrame:
    """Decode and strictly validate a single HVFP v2 KV-pair frame."""
    mv = _bounded_view(wire, max_frame_bytes)
    version, flags, dtype, shape, seq_id, raw_len, wire_len = _parse_and_validate_header(
        mv,
        session=session,
        max_frame_bytes=max_frame_bytes,
        max_payload_bytes=max_payload_bytes,
    )
    if len(shape) != 4 or shape[0] != 2:
        raise MalformedFrameError(f"Expected KV frame shape (2, H, T, D), got {shape}")
    total_len = HEADER_SIZE + wire_len + TRAILER_SIZE
    if len(mv) < total_len:
        raise TruncatedFrameError(f"Truncated frame: {len(mv)} < {total_len}")
    if len(mv) > total_len:
        raise MalformedFrameError(f"Trailing surplus bytes: {len(mv) - total_len}")

    raw_mv = _extract_verified_raw_payload(mv, flags=flags, raw_len=raw_len, wire_len=wire_len)
    half = raw_len // 2
    sub_shape = shape[1:]
    k = np.frombuffer(raw_mv[:half], dtype=dtype).reshape(sub_shape).copy()
    v = np.frombuffer(raw_mv[half:], dtype=dtype).reshape(sub_shape).copy()
    return DecodedKVFrame(
        seq_id=seq_id,
        version=version,
        compressed=bool(flags & FLAG_COMPRESSED),
        wire_bytes=total_len,
        raw_payload_bytes=raw_len,
        k=k,
        v=v,
    )
