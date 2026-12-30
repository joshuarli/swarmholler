"""Shared experimental JSONL display block layout."""

import struct
import zlib
from typing import BinaryIO

from metadata import unpack_display

BLOCK = struct.Struct("<QI")


def write_block(offsets: BinaryIO, data: BinaryIO, raw: bytes, limit: int) -> None:
    compressed = zlib.compress(raw, 3)
    if offsets.tell() + BLOCK.size + data.tell() + len(compressed) > limit:
        raise OSError("compact display limit exceeded")
    offsets.write(BLOCK.pack(data.tell(), len(compressed)))
    data.write(compressed)


def read_block(offsets: BinaryIO, data: BinaryIO, block: int, limit: int) -> bytes:
    if block < 0 or limit <= 0:
        raise ValueError("Invalid block or byte limit")
    offsets.seek(BLOCK.size * block)
    entry = offsets.read(BLOCK.size)
    if len(entry) != BLOCK.size:
        raise ValueError("Truncated display index")
    start, size = BLOCK.unpack(entry)
    if size > 2 * limit + 32 or start > (1 << 63) - 1 - size:
        raise ValueError("Invalid display bounds")
    data.seek(start)
    packed = data.read(size)
    if len(packed) != size:
        raise ValueError("Truncated display data")
    return unpack_display(packed, limit)
