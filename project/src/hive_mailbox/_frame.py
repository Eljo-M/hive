"""HLF1 single-record encoder."""
import struct
import zlib

MAGIC = b"HLF1"
HDR_FMT = "!4sQI"       # big-endian: magic(4), seq_id(u64), payload_len(u32)
HDR_LEN = struct.calcsize(HDR_FMT)  # 16 bytes
CRC_FMT = "!I"          # big-endian: crc32(u32)
CRC_LEN = struct.calcsize(CRC_FMT)  # 4 bytes


def encode_hlf1(seq_id: int, payload: bytes) -> bytes:
    """Encode one big-endian HLF1 frame and its checksum."""
    if (type(seq_id) is not int or not 0 <= seq_id < 1 << 64 or
            type(payload) is not bytes or len(payload) >= 1 << 32):
        raise ValueError("Invalid HLF1 frame")
    hdr = struct.pack(HDR_FMT, MAGIC, seq_id, len(payload))
    body = hdr + payload
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + struct.pack(CRC_FMT, crc)
